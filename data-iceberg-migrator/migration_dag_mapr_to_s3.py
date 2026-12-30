"""
DAG 1: MapR/HDFS to S3 Migration

Orchestrates migration of Hive tables from MapR or HDFS to S3:
- Excel config from S3 (only DAG parameter)
- SSH operations for MapR or Kerberos authentication, discovery, DistCp (24h timeout)
- PySpark tasks for Hive table creation
- Incremental support (DistCp -update, table repair)
- Comprehensive validation (row counts, partitions, schema)

Excel columns: database | table | dest database | bucket | endpoint
"""

import base64
import hashlib
import json
import logging
import os
import re
import shlex
import sys
import time
import uuid
from datetime import datetime, timedelta
from html import escape as html_escape  # aliased: generate_html_report binds a local `html`
from pathlib import Path
from urllib.parse import quote

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.providers.ssh.hooks.ssh import SSHHook
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))

from migrator_utils.migrations.partition_utils import (
    partitions_to_where_clause as _partitions_to_where_clause,
)
from migrator_utils.migrations.shared import (
    _BATCH_BUDGET_FRACTION,
    DISTCP_CHECK_CMD,
    PORTAL_DAG_SUFFIX,
    SSH_COMMAND_TIMEOUT,
    _cluster_auth_check_cmd,
    _hive_scratch_dir,
    _login_shell,
    build_s3_opts,
    cluster_login,
    distcp_batching_mode,
    distcp_job_size,
    distcp_jvm_opts,
    distcp_pool,
    distcp_sizing_mode,
    effective_source_metrics,
    ensure_tracking_columns,
    estimate_distcp_cost,
    execute_with_iceberg_retry,
    find_destination_conflicts,
    get_config,
    hive_type_to_spark_ddl,
    normalize_s3,
    pack_tables_into_batches,
    permanent_fail,
    resolve_batch_cap,
    resolve_task_retries,
    source_relative_dest_path,
    sql_quote,
    track_duration,
    validate_bucket_endpoint_pairs,
)

_dag_stem = Path(__file__).stem
logger = logging.getLogger(__name__)

_dag_dir = Path(__file__).resolve().parent
_config_dir = str(_dag_dir / "migrator_utils" / "migration_configs")
if os.path.isdir(_config_dir):
    load_dotenv(os.path.join(_config_dir, "env.shared"))
    load_dotenv(os.path.join(_config_dir, f"env.{_dag_stem}"), override=True)
else:
    logger.warning(
        f"Config directory {_config_dir} not found — env files not loaded, using Airflow Variables / defaults"
    )

# Source-state outcomes, not discovery failures: skipped by every downstream phase,
# reported as-is, and never abort the whole database.
# DAG 2 spells the same physical condition DATA_PATH_MISSING (REASON_LABELS in
# migration_dag_iceberg.py), so cross-DAG queries need both names.
SKIPPABLE_DISCOVERY_ERRORS = (
    "TABLE_NOT_FOUND",
    "DATABASE_NOT_FOUND",
    "SOURCE_PATH_NOT_FOUND",
    "TABLE_CORRUPTED",
    "DESTINATION_PATH_INVALID",
    "SKIPPED_VIEW",
)

# Spark's HiveExternalCatalog raises this when the spark.sql.sources.schema.* table
# properties are missing or incomplete. Any read of the table — even SHOW TBLPROPERTIES —
# fails the same way, so a retry cannot help; the owner has to repair the table.
_CORRUPTED_SCHEMA_MARKERS = (
    "could not read schema from the hive metastore because it is corrupted",
)

# "Not allowed to see it" is not "not there". Belt-and-braces: an ACL problem
# normally throws, leaving source_path_exists None, which aborts anyway.
_PERMISSION_DENIED_MARKERS = (
    "permission denied",
    "accesscontrolexception",
    "access denied",
    "not authorized",
)

_SKIPPABLE_STATUS_SQL_IN = ", ".join(f"'{s}'" for s in SKIPPABLE_DISCOVERY_ERRORS)


def _slice_clause(partition_filter) -> str:
    """WHERE fragment scoping a tracking-row UPDATE to one partition-filter slice.

    One table can be migrated in several slices in a run (one Excel row per filter), and
    record_discovered_tables inserts one tracking row per slice. An UPDATE keyed only on
    (run, database, table, dest database) rewrites every slice's row. Escaped exactly like
    the INSERT, so the comparison matches the stored value.
    """
    value = sql_quote(partition_filter or "")
    if value:
        return f"AND partition_filter = '{value}'"
    return "AND (partition_filter IS NULL OR partition_filter = '')"


def _distcp_checkpoint_identity(record: dict) -> str:
    identity = [
        record.get("source_database"),
        record.get("source_table"),
        record.get("dest_database"),
        record.get("partition_filter"),
    ]
    payload = json.dumps(identity, ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _distcp_checkpoint_prefix(root: str, discovery: dict) -> str:
    mapping_identity = [
        discovery.get("source_database"),
        discovery.get("dest_database"),
        discovery.get("dest_bucket"),
        discovery.get("dest_endpoint"),
        sorted({t.get("partition_filter") or "" for t in discovery.get("tables", [])}),
    ]
    payload = json.dumps(mapping_identity, ensure_ascii=True, separators=(",", ":"))
    mapping_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return (
        f"{root.rstrip('/')}/{quote(str(discovery['run_id']), safe='')}/"
        f"{quote(str(discovery['source_database']), safe='')}/{mapping_hash}"
    )


def _distcp_checkpoint_path(prefix: str, record: dict) -> str:
    attempt = int(record["distcp_attempt"])
    return f"{prefix}/{_distcp_checkpoint_identity(record)}/attempt-{attempt}.json"


def _read_edge_distcp_checkpoints(
    ssh, prefix: str, s3_opts: str, cluster_type: str
) -> list[dict]:
    command = f"""set -o pipefail
hadoop fs{s3_opts} -mkdir -p {shlex.quote(prefix)}
hadoop fs{s3_opts} -ls -R {shlex.quote(prefix)} | awk '$1 ~ /^-/ {{print $NF}}' | while IFS= read -r checkpoint; do
    hadoop fs{s3_opts} -cat "$checkpoint" || exit $?
    printf '\\n'
done
"""
    with ssh.get_conn() as client:
        _, stdout, stderr = client.exec_command(
            _login_shell(command, cluster_type), timeout=SSH_COMMAND_TIMEOUT
        )
        output = stdout.read().decode()
        error_output = stderr.read().decode()
        exit_code = stdout.channel.recv_exit_status()
    if exit_code != 0:
        raise RuntimeError(
            f"Could not read DistCp checkpoints (exit={exit_code}): "
            f"{error_output[-1000:]}"
        )
    return [json.loads(line) for line in output.splitlines() if line.strip()]


def _write_edge_distcp_checkpoint(
    ssh,
    record: dict,
    checkpoint_path: str,
    s3_opts: str,
    temp_dir: str,
    cluster_type: str,
) -> None:
    remote_path = f"{temp_dir.rstrip('/')}/.distcp-checkpoint-{uuid.uuid4().hex}.json"
    payload = json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n"
    parent = checkpoint_path.rsplit("/", 1)[0]
    command = f"""hadoop fs{s3_opts} -mkdir -p {shlex.quote(parent)}
mkdir_status=$?
if [ "$mkdir_status" -eq 0 ]; then
    hadoop fs{s3_opts} -put -f {shlex.quote(remote_path)} {shlex.quote(checkpoint_path)}
    put_status=$?
else
    put_status=$mkdir_status
fi
rm -f {shlex.quote(remote_path)}
exit "$put_status"
"""
    with ssh.get_conn() as client:
        sftp = client.open_sftp()
        try:
            with sftp.file(remote_path, "wb") as checkpoint_file:
                checkpoint_file.write(payload.encode("utf-8"))
            _, stdout, stderr = client.exec_command(
                _login_shell(command, cluster_type), timeout=60
            )
            output = stdout.read().decode()
            error_output = stderr.read().decode()
            exit_code = stdout.channel.recv_exit_status()
        finally:
            sftp.close()
    if exit_code != 0:
        raise RuntimeError(
            f"Could not persist DistCp checkpoint (exit={exit_code}): "
            f"{(error_output or output)[-1000:]}"
        )


def _read_spark_distcp_checkpoints(spark, prefix: str) -> list[dict]:
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI(prefix), hadoop_conf
    )
    checkpoint_glob = f"{prefix}/*/attempt-*.json"
    # An S3A mkdir -p (the edge retry read) leaves an empty prefix that spark.read.json rejects.
    if not fs.globStatus(spark._jvm.org.apache.hadoop.fs.Path(checkpoint_glob)):
        return []
    return [
        row.asDict(recursive=True)
        for row in spark.read.json(checkpoint_glob).collect()
    ]


_RUN_ID_PATTERN = re.compile(r"^run_\d{8}_\d{6}_[0-9a-f]{8}$")


def _checkpoint_run_prefixes(config: dict, run_id) -> list[str]:
    # An empty run_id would make the prefix the checkpoint root itself.
    if not isinstance(run_id, str) or not _RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError(f"Refusing to derive checkpoint prefixes for run_id {run_id!r}")
    roots = [config["distcp_checkpoint_location"]]
    discovery_root = (config.get("discovery_checkpoint_location") or "").strip()
    if discovery_root:
        roots.append(discovery_root)
    prefixes = []
    for root in roots:
        prefix = f"{normalize_s3(root).rstrip('/')}/{quote(run_id, safe='')}"
        if prefix not in prefixes:
            prefixes.append(prefix)
    return prefixes


def _delete_spark_checkpoint_prefixes(spark, prefixes: list[str]) -> None:
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    errors = []
    for prefix in prefixes:
        try:
            fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(prefix), hadoop_conf)
            fs.delete(jvm.org.apache.hadoop.fs.Path(prefix), True)
        except Exception as e:
            errors.append(f"{prefix}: {e}")
    if errors:
        raise RuntimeError(f"Could not delete checkpoints: {'; '.join(errors)}")


def _discovery_checkpoint_identity(record: dict) -> str:
    """SHA256 identity of one discovered table.

    Includes dest_bucket and dest_endpoint on top of DistCp's 4-tuple: parse_excel
    groups discovery tasks by (src_db, dest_db, bucket, endpoint, partition_filter),
    so two Excel rows differing only by bucket produce separate tasks that MUST
    produce separate checkpoint files. The DistCp identity leaves bucket out
    (its prefix carries a mapping_hash that provides the same scoping); here we
    put it in the identity so cache hits can't return a record pointing at the
    wrong bucket's s3_location even if a prefix check is ever skipped.
    """
    identity = [
        record.get("source_database"),
        record.get("source_table"),
        record.get("dest_database"),
        record.get("dest_bucket"),
        record.get("dest_endpoint"),
        record.get("partition_filter"),
    ]
    payload = json.dumps(identity, ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _discovery_checkpoint_prefix(root: str, db_config: dict) -> str:
    """Prefix for one discovery task's checkpoints.

    Mirrors _distcp_checkpoint_prefix: a short mapping_hash tail disambiguates
    sibling tasks that share (run_id, src_db) but target different
    (dest_db, bucket, endpoint, partition_filter). Without it, two concurrent
    discovery tasks for the same source database could overwrite each other's
    cache; whichever retried would pick up the other's dest_bucket pointing at
    the wrong S3 location.
    """
    mapping_identity = [
        db_config.get("source_database"),
        db_config.get("dest_database"),
        db_config.get("dest_bucket"),
        db_config.get("dest_endpoint"),
        db_config.get("partition_filter"),
    ]
    payload = json.dumps(mapping_identity, ensure_ascii=True, separators=(",", ":"))
    mapping_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return (
        f"{root.rstrip('/')}/{quote(str(db_config['run_id']), safe='')}/"
        f"{quote(str(db_config['source_database']), safe='')}/{mapping_hash}"
    )


def _read_edge_discovery_checkpoints(
    ssh, prefix: str, s3_opts: str, cluster_type: str
) -> list[dict]:
    """Batched read: one SSH session, one `hadoop fs -cat` for the whole batch.

    DistCp's per-file cat (see _read_edge_distcp_checkpoints) is one hadoop
    invocation per checkpoint — 500 cached discoveries would spawn 500 JVMs
    (~15 minutes just to read). Here `hadoop fs -cat` is called ONCE with every
    file as an argument, so the whole set reads in ~a second. Each checkpoint
    ends in '\\n' so the concatenated stream is newline-delimited JSON.
    """
    command = f"""set -o pipefail
hadoop fs{s3_opts} -mkdir -p {shlex.quote(prefix)} >/dev/null 2>&1 || true
files=$(hadoop fs{s3_opts} -ls {shlex.quote(prefix)} 2>/dev/null | awk '$1 ~ /^-/ {{print $NF}}')
if [ -z "$files" ]; then
    exit 0
fi
hadoop fs{s3_opts} -cat $files
"""
    with ssh.get_conn() as client:
        _, stdout, stderr = client.exec_command(
            _login_shell(command, cluster_type), timeout=SSH_COMMAND_TIMEOUT
        )
        output = stdout.read().decode()
        error_output = stderr.read().decode()
        exit_code = stdout.channel.recv_exit_status()
    if exit_code != 0:
        raise RuntimeError(
            f"Could not read discovery checkpoints (exit={exit_code}): "
            f"{error_output[-1000:]}"
        )
    records = []
    for line in output.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            records.append(json.loads(line))
        except Exception as e:
            logger.warning(f"[Discovery] Ignoring unparseable checkpoint line: {e}")
    return records


def _write_edge_discovery_checkpoints(
    ssh,
    records_by_identity: dict,
    checkpoint_prefix: str,
    s3_opts: str,
    temp_dir: str,
    cluster_type: str,
) -> None:
    """Batched write: one SSH session, SFTP all records to a staging dir, then
    a single `hadoop fs -put -f` for the whole batch.

    DistCp's per-record _write_edge_distcp_checkpoint opens one SSH session
    and spawns one `hadoop fs` JVM per call. For discovery's 500-record scale
    that's ~25 min of pure overhead. Here the JVM starts twice (mkdir + put)
    regardless of batch size.
    """
    if not records_by_identity:
        return
    import contextlib
    staging_dir = f"{temp_dir.rstrip('/')}/.discovery-checkpoints-{uuid.uuid4().hex}"
    with ssh.get_conn() as client:
        sftp = client.open_sftp()
        try:
            with contextlib.suppress(IOError):
                sftp.mkdir(staging_dir)  # mkdir races are benign here
            for identity, record in records_by_identity.items():
                payload = (
                    json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n"
                )
                remote = f"{staging_dir}/{identity}.json"
                with sftp.file(remote, "wb") as f:
                    f.write(payload.encode("utf-8"))
        finally:
            sftp.close()

        command = (
            f"hadoop fs{s3_opts} -mkdir -p {shlex.quote(checkpoint_prefix)} && "
            f"hadoop fs{s3_opts} -put -f {shlex.quote(staging_dir)}/*.json "
            f"{shlex.quote(checkpoint_prefix.rstrip('/') + '/')} ; "
            f"rc=$? ; rm -rf {shlex.quote(staging_dir)} ; exit $rc"
        )
        _, stdout, stderr = client.exec_command(
            _login_shell(command, cluster_type), timeout=SSH_COMMAND_TIMEOUT
        )
        output = stdout.read().decode()
        error_output = stderr.read().decode()
        exit_code = stdout.channel.recv_exit_status()
    if exit_code != 0:
        raise RuntimeError(
            f"Could not persist discovery checkpoints (exit={exit_code}): "
            f"{(error_output or output)[-1000:]}"
        )


# Later phases roll up their own outcome but must not overwrite a skipped table's
# status, which already says why it was never copied.
_PRESERVE_SKIPPABLE_STATUS_SQL = (
    f"WHEN overall_status IN ({_SKIPPABLE_STATUS_SQL_IN}) THEN overall_status"
)

# Last-resort guard on one batch. The soft deadline inside run_distcp_ssh is the
# real stuck-detector; this only catches a stall in paramiko's stdout.read(),
# which sits below the shell where neither the deadline nor `timeout` can reach.
# A constant, not config, because operator attributes are set at DAG parse and
# test_dag_integrity forbids new parse-time Variable reads. flatten_and_batch
# warns when a computed budget outgrows it.
_DISTCP_EXECUTION_TIMEOUT = timedelta(hours=8)


def _classify_discovery_error(error: str, source_path_exists: bool | None) -> str:
    """Refine the remote script's blanket FAILED into a skippable status when the
    table's LOCATION root is verifiably gone (orphaned metastore entry), or when its
    metastore schema is corrupted.

    Corruption is keyed off the exception wording: Spark fails before the location is
    read, so source_path_exists is None, and the message is specific enough to trust.

    A missing root is keyed off the remote fs.exists() on the root, not the exception wording, which
    cannot tell the root being gone from a path *under* it being gone — Spark's file
    index names leaf files, so a compaction or one missing partition raises the same
    FileNotFoundException on a table that is still migratable.

    None means the lookup could not be made: unknown, not absent, so discovery aborts.

    Blind spot: a table whose partitions live outside the root reads as absent. DistCp
    copies from the root, so it was already unmigratable — now it is flagged as such."""
    err = (error or "").lower()
    if any(marker in err for marker in _CORRUPTED_SCHEMA_MARKERS):
        return "TABLE_CORRUPTED"
    if source_path_exists is not False:
        return "FAILED"
    if any(marker in err for marker in _PERMISSION_DENIED_MARKERS):
        return "FAILED"
    return "SOURCE_PATH_NOT_FOUND"


def _int_setting(config: dict, key: str, default: int, lo: int, hi: int) -> int:
    """Integer config value, falling back to the default when blank or invalid."""
    try:
        v = int(str(config.get(key, "")).strip())
    except ValueError:
        return default
    return min(max(v, lo), hi)


def _duration_setting(config: dict, key: str, default: str) -> str:
    """Hadoop time value like '600s'; anything else falls back, so it is safe in the script."""
    v = str(config.get(key) or "").strip()
    return v if re.fullmatch(r"\d+(ms|s|m|h)?", v) else default


def _edge_spark_master(config: dict) -> str:
    """Spark master for the edge-node pyspark jobs (discovery, source counts);
    local[*] unless configured (e.g. yarn)."""
    v = str(config.get("edge_spark_master") or "").strip()
    return v if re.fullmatch(r"[A-Za-z0-9_\[\]*:.,/-]+", v) else "local[*]"


def _yarn_queue_flag(config: dict, master: str) -> str:
    """` --queue <q>` for a pyspark job on YARN, else "".

    Discovery, the source counts and DistCp share one YARN queue,
    migration_yarn_queue_name (validated in get_config). A local master runs
    on the edge node and never reaches YARN, so it gets no flag.
    """
    queue = str(config.get("yarn_queue_name") or "").strip()
    if not queue or not master.lower().startswith("yarn"):
        return ""
    return f" --queue {shlex.quote(queue)}"


_SPARK_MEMORY_RE = r"\d+[kmgtKMGT]?[bB]?"

# Marks one per-table result line in the source count job's stdout.
_COUNT_RESULT_MARKER = "===COUNT_RESULT==="


def _source_count_spark_flags(config: dict) -> str:
    """pyspark flags for the post-copy source count job.

    Master, driver memory and queue are the settings every edge job shares;
    executor flags are emitted only when set. With no source_count_* key set
    this is the same command discovery runs. An invalid value is dropped with
    a warning rather than reaching the remote shell.
    """
    master = _edge_spark_master(config)
    flags = [f"--master {shlex.quote(master)}"]

    def _add(flag: str, key: str, pattern: str) -> None:
        value = str(config.get(key) or "").strip()
        if not value:
            return
        if not re.fullmatch(pattern, value):
            logger.warning(f"[SourceCounts] Ignoring invalid {key}={value!r}")
            return
        flags.append(f"{flag} {shlex.quote(value)}")

    _add("--driver-memory", "edge_spark_driver_memory", _SPARK_MEMORY_RE)
    _add("--num-executors", "source_count_num_executors", r"[1-9]\d*")
    _add("--executor-cores", "source_count_executor_cores", r"[1-9]\d*")
    _add("--executor-memory", "source_count_executor_memory", _SPARK_MEMORY_RE)
    return " " + " ".join(flags) + _yarn_queue_flag(config, master)


def _parse_count_results(text: str, marker: str | None = None) -> list[dict]:
    """Per-table count results from the results file (one JSON object per line)
    or from stdout (lines carrying ``marker``). Unparseable lines are skipped: a
    line cut off by a kill is just a table without a result."""
    results = []
    for line in (text or "").splitlines():
        if marker:
            pos = line.find(marker)
            if pos == -1:
                continue
            line = line[pos + len(marker):]
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if isinstance(record, dict) and record.get("source_table"):
            results.append(record)
    return results


def _read_remote_text(sftp, path: str) -> str:
    """Contents of a remote file, or '' when it does not exist yet."""
    try:
        with sftp.file(path, "r") as f:
            data = f.read()
    except IOError:
        return ""
    if isinstance(data, bytes):
        return data.decode("utf-8", "replace")
    return data if isinstance(data, str) else ""


def _skippable_discovery_message(table: dict) -> str:
    """Reason a table was skipped; the fallback only covers an empty exception str()."""
    return table.get("error") or "Skipped during discovery"


def _apply_source_relative_paths(
    tables: list[dict], dest_bucket: str, strip_prefixes: list[str]
) -> None:
    """Point each healthy table's s3_location at its source path, in place.

    Overrides include_db_in_path. A table whose source path cannot be turned
    into a destination is skipped and reported, not failed, so one bad
    location does not abort the whole database.
    """
    logger.info(
        "[SourceRelativePath] enabled: destination is {bucket}/{source path}; "
        f"include_db_in_path is ignored; strip prefixes={strip_prefixes or 'none'}"
    )
    for t in tables:
        if "error" in t:
            continue
        try:
            t["s3_location"] = source_relative_dest_path(
                t.get("source_location", ""), dest_bucket, strip_prefixes
            )
        except ValueError as exc:
            t["error_type"] = "DESTINATION_PATH_INVALID"
            t["error"] = f"Cannot derive destination from source path: {exc}"


def _resolve_dag_owner() -> str:
    """Owner shown in Airflow, and the task pod's HADOOP_USER_NAME.

    A pod_mutation_hook in nx1-full-package turns the dag.owners column this
    feeds into HADOOP_USER_NAME/SPARK_USER, so this is the principal Ranger
    authorizes. Blank or comma-bearing values fall through to the literal
    deploy.py rewrites via --owner -- the hook splits dag.owners on ','.

    Never reads an nx1_ key: parse time has no dag_run to identify an origin
    by. One value per DAG, refreshed each parse; the per-run owner is separate,
    resolved by get_config() into spark.sql.kyuubi.session.user.
    """
    try:
        from airflow.models import Variable
        owner = (Variable.get('migration_dag_owner', default_var='') or '').strip()
        if owner and ',' not in owner:
            return owner
    except Exception:
        pass
    return 'data-migration'


def _env_int(env_var: str, default: int) -> int:
    """Read a parse-time integer from the environment only.

    Deliberately not get_config(): these values are needed while the DAG file is
    parsed, and test_dag_integrity's parse-time Variable allowlist costs a
    metadata-DB round trip per scheduler parse loop for each read.
    load_dotenv has already run at import (:64-65), so a value in the deployed
    env.shared is visible here.

    For a knob that must be tunable from the Airflow UI without a redeploy,
    use _var_or_env_int instead and add the Variable name to the allowlist in
    test_parse_path_variable_reads_are_in_the_allowlist.

    Never raises: a bad value must not drop the DAG from Airflow.
    """
    raw = str(os.getenv(env_var) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning(f"{env_var}={raw!r} is not an integer — using {default}")
        return default
    if value <= 0:
        logger.warning(f"{env_var}={value} is not positive — using {default}")
        return default
    return value


# This file's dag_id before any deploy suffix. Only `dag_id="..."` is renamed at
# deploy (deploy.py, and nx1-aiapi's upload), so this literal stays the base.
_BASE_DAG_ID = "source_to_s3_migration"


def _var_or_env_int(
    var_name: str, env_var: str, default: int, dag_id: str | None = None
) -> int:
    """Resolve a positive int with precedence Airflow Variable > env > default.

    The portal's copy of the DAG (dag_id = base + PORTAL_DAG_SUFFIX) reads the
    Variable as nx1_<var_name>, which nx1-aiapi's Performance Tuning page owns,
    and never the plain name a hand-deployed copy reads. Parse time has no run to
    tell the origin by (see PORTAL_OWNED_KEYS), so the DAG id decides.

    Use for parse-time operator attributes where UI tunability outweighs the
    per-scheduler-parse metadata-DB round trip. Each call site must be
    allowlisted in test_parse_path_variable_reads_are_in_the_allowlist, so
    adding one is a deliberate decision rather than an accident.

    Delegates env/default handling to _env_int for one source of truth. Any
    Variable-side failure (DB unreachable at parse, non-integer value, zero or
    negative) silently falls through to env; the DAG must never fail to parse
    because of a bad or missing Variable.
    """
    try:
        from airflow.models import Variable
        if dag_id == _BASE_DAG_ID + PORTAL_DAG_SUFFIX:
            var_name = f"nx1_{var_name}"
        raw = (Variable.get(var_name, default_var='') or '').strip()
        if raw:
            try:
                value = int(raw)
                if value > 0:
                    return value
                logger.warning(
                    f"Variable {var_name}={value} is not positive — falling back to env"
                )
            except ValueError:
                logger.warning(
                    f"Variable {var_name}={raw!r} is not an integer — falling back to env"
                )
    except Exception:
        pass
    return _env_int(env_var, default)


# A stuck copy should die in minutes; a healthy 5 TB copy needs hours. A flat
# timeout cannot serve both, so each call gets a multiple of its own estimate.
_CALL_TIMEOUT_MULTIPLIER = 3
_CALL_TIMEOUT_FLOOR_SECONDS = 1800

# Attempts run_distcp_with_retry makes, so the SSH read window can be sized
# from the same number the generated shell uses.
_DISTCP_RETRY_ATTEMPTS = 3

# Margin on top of the shell's own bound for the parts of the script no
# `timeout` wraps — the before/after metrics scans and the retry sleeps.
_SSH_READ_SLACK_SECONDS = 1800

# Error text for a table the batch soft-deadline stopped before it started.
_BUDGET_EXHAUSTED_ERROR = "batch budget exhausted before this table started"
# Distinct string: the in-shell deadline can also stop a table that already
# started. Deliberately does not claim bytes moved — if the budget ran out
# during the pre-copy metrics scan, every partition is skipped and nothing was
# copied. The row's own byte counts carry that detail.
_BUDGET_PARTIAL_ERROR = "batch budget exhausted while copying this table"


def _call_timeout_seconds(estimate_secs: float, config: dict) -> int:
    """Seconds to allow one `hadoop distcp` invocation."""
    ceiling = int(config["distcp_call_timeout_max_seconds"])
    scaled = estimate_secs * _CALL_TIMEOUT_MULTIPLIER
    return int(max(_CALL_TIMEOUT_FLOOR_SECONDS, min(scaled, ceiling)))


def _ssh_read_timeout(call_timeout: int) -> int:
    """Paramiko read window for one table's generated script.

    Local override for the blanket 24h SSH_COMMAND_TIMEOUT: a stall in the
    unwrapped metrics scans would otherwise be caught only by the batch's 8h
    execution_timeout, which discards the XCom and drags every sibling table
    into reconcile as FAILED. Bounded per table, the stall fails that table and
    the siblings still report.

    Sized so the shell's own `timeout` always fires first. This matters: the
    read window is paramiko's per-recv timeout and both output-capturing
    branches hide the copy inside a command substitution, so a healthy copy is
    silent for up to _DISTCP_RETRY_ATTEMPTS x call_timeout. Giving up earlier
    would abandon a live DistCp whose YARN id was never read, leaving nothing to
    kill before the retry starts a second writer under the same prefix.
    """
    bound = call_timeout * _DISTCP_RETRY_ATTEMPTS + _SSH_READ_SLACK_SECONDS
    return int(min(SSH_COMMAND_TIMEOUT, bound))


_LS_FIELDS_AWK = (
    "for (i = 3; i <= NF; i++) if ($i ~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]$/) break; "
    "if (i > NF) next; size = $(i - 1); p = $0; for (k = 0; k <= i; k++) sub(/^[^ ]+ +/, \"\", p);"
)


def _s3_metrics_shell(s3_opts: str, metrics_timeout: int, heartbeat_seconds: int = 60) -> str:
    """calculate_s3_metrics_hadoop: file count and bytes under one S3 prefix.

    `hadoop fs -count` walks the prefix once and returns both numbers; the old
    `-ls -R` piped through wc plus a separate `-du -s` walked it twice and, on a
    170k-file table, held the session silent long enough for it to be dropped.
    The recursive listing stays as the fallback for clients whose -count prints
    nothing parsable. Each walk is capped at metrics_timeout seconds; a capped or
    failed walk reports 0 with S3_METRICS_OK=0 and a log line rather than hanging.
    While a walk runs, a "still counting" line goes to stderr every heartbeat_seconds
    so the SSH session is never silent; SSH keepalive packets alone do not stop an
    edge node from closing an idle terminal session.
    """
    heartbeat_seconds = max(1, int(heartbeat_seconds))
    return f"""
S3_METRICS_TIMEOUT={int(metrics_timeout)}
if command -v timeout >/dev/null 2>&1; then
    S3_METRICS_TIMEOUT_PREFIX="timeout -k 30s $S3_METRICS_TIMEOUT"
else
    S3_METRICS_TIMEOUT_PREFIX="s3_metrics_capped"
fi

s3_metrics_capped() {{
    local pid watcher rc started
    started=$(date +%s)
    "$@" &
    pid=$!
    ( sleep "$S3_METRICS_TIMEOUT"; kill -TERM "$pid" 2>/dev/null; sleep 30; kill -KILL "$pid" 2>/dev/null ) >/dev/null 2>&1 &
    watcher=$!
    wait "$pid"
    rc=$?
    kill "$watcher" 2>/dev/null
    wait "$watcher" 2>/dev/null
    if [ $(( $(date +%s) - started )) -ge "$S3_METRICS_TIMEOUT" ] && [ "$rc" -ne 0 ]; then
        rc=124
    fi
    return $rc
}}

s3_metrics_heartbeat_start() {{
    local location=$1 started
    started=$(date +%s)
    ( trap 'kill $sp 2>/dev/null; exit 0' TERM
      while :; do sleep {heartbeat_seconds} & sp=$!; wait $sp; echo "  [S3 metrics] still counting $location ($(( $(date +%s) - started ))s)"; done ) >&2 &
    S3_METRICS_HB_PID=$!
}}

s3_metrics_heartbeat_stop() {{
    if [ -n "$S3_METRICS_HB_PID" ]; then
        kill "$S3_METRICS_HB_PID" 2>/dev/null
        wait "$S3_METRICS_HB_PID" 2>/dev/null
        S3_METRICS_HB_PID=""
    fi
}}

calculate_s3_metrics_hadoop() {{
    local location=$1 counted rc
    if ! hadoop fs{s3_opts} -test -d "$location" 2>/dev/null; then
        echo "S3_FILE_COUNT=0"
        echo "S3_TOTAL_SIZE=0"
        echo "S3_METRICS_OK=1"
        return
    fi
    echo "  [S3 metrics] counting $location (limit ${{S3_METRICS_TIMEOUT}}s via ${{S3_METRICS_TIMEOUT_PREFIX%% *}}, heartbeat every {heartbeat_seconds}s)" >&2
    s3_metrics_heartbeat_start "$location"
    counted=$($S3_METRICS_TIMEOUT_PREFIX hadoop fs{s3_opts} -count "$location" 2>/dev/null)
    rc=$?
    FILE_COUNT=$(printf '%s\\n' "$counted" | awk 'NF >= 4 && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ {{print $2; exit}}')
    TOTAL_SIZE=$(printf '%s\\n' "$counted" | awk 'NF >= 4 && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ {{print $3; exit}}')
    if [ -z "$FILE_COUNT" ] && [ "$rc" -ne 124 ]; then
        echo "  [S3 metrics] hadoop fs -count gave no usable output for $location (rc=$rc), falling back to -ls -R" >&2
        counted=$($S3_METRICS_TIMEOUT_PREFIX hadoop fs{s3_opts} -ls -R "$location" 2>/dev/null | awk '/^-/ {{ {_LS_FIELDS_AWK} n++; b += size }} END {{printf "%d %.0f\\n", n, b}}'; exit ${{PIPESTATUS[0]}})
        rc=$?
        if [ "$rc" -ne 124 ]; then
            FILE_COUNT=${{counted% *}}
            TOTAL_SIZE=${{counted#* }}
        fi
    fi
    s3_metrics_heartbeat_stop
    if [ -z "$FILE_COUNT" ] || [ -z "$TOTAL_SIZE" ]; then
        echo "  [S3 metrics] could not measure $location within ${{S3_METRICS_TIMEOUT}}s (rc=$rc); recording 0" >&2
        echo "S3_FILE_COUNT=0"
        echo "S3_TOTAL_SIZE=0"
        echo "S3_METRICS_OK=0"
        return
    fi
    echo "S3_FILE_COUNT=$FILE_COUNT"
    echo "S3_TOTAL_SIZE=$TOTAL_SIZE"
    echo "S3_METRICS_OK=1"
}}
"""


def _distcp_shell_prelude(
    s3_opts: str,
    deadline_epoch: int,
    elapsed_secs: float = 0.0,
    metrics_timeout: int = 1800,
) -> str:
    """Shell helpers shared by all three DistCp paths.

    A function rather than a constant because calculate_s3_metrics_hadoop
    interpolates the per-bucket s3_opts.

    run_distcp_with_retry preserves the child's exit code so the caller can tell
    a timeout (124) from a genuine failure, and never retries a timeout: three
    attempts at a multi-hour ceiling would blow the batch budget on its own.

    It also cuts every attempt short at a hard stop _SSH_READ_SLACK_SECONDS before
    execution_timeout, measured from elapsed_secs into the batch. The soft budget
    only stops new tables from starting; without the hard stop a copy started
    late runs into the kill, which discards the batch's XCom and leaves the
    copy's YARN job writing while the retry starts a second writer.
    """
    hard_stop_in = int(
        _DISTCP_EXECUTION_TIMEOUT.total_seconds() - elapsed_secs - _SSH_READ_SLACK_SECONDS
    )
    return f"""
{_s3_metrics_shell(s3_opts, metrics_timeout)}
if command -v timeout >/dev/null 2>&1; then
    TIMEOUT_PREFIX="timeout -k 60s"
else
    echo "  [DistCp] WARNING: coreutils timeout not found — copies run unbounded"
    TIMEOUT_PREFIX=""
fi

DISTCP_DEADLINE_EPOCH={deadline_epoch}

# Set from this node's clock, so skew against the Airflow worker cannot move it.
DISTCP_HARD_STOP_EPOCH=$(( $(date +%s) + {hard_stop_in} ))

# Reported back in the metrics block: the per-partition script exits 0 whether
# or not the deadline cut it short, so this counter is Python's only way to
# tell a complete copy from a partial one.
DEADLINE_SKIPPED=0

deadline_ok() {{
    [ "$DISTCP_DEADLINE_EPOCH" -eq 0 ] && return 0
    [ "$(date +%s)" -lt "$DISTCP_DEADLINE_EPOCH" ]
}}

run_distcp_with_retry() {{
    local secs=$1; shift
    local max_attempts={_DISTCP_RETRY_ATTEMPTS}
    local delay=30
    local attempt=1
    local rc=0
    while [ $attempt -le $max_attempts ]; do
        local left=$((DISTCP_HARD_STOP_EPOCH - $(date +%s)))
        if [ $left -lt $secs ]; then secs=$left; fi
        if [ $secs -le 0 ]; then
            echo "  [DistCp] TIMED OUT — no time left before execution_timeout, not starting attempt $attempt"
            return 124
        fi
        # Never echo "$@": it carries -Dfs.s3a.secret.key, and this output is
        # logged verbatim by the task. The -log flag records the command.
        echo "  [DistCp] Attempt $attempt/$max_attempts (timeout ${{secs}}s)"
        if [ -n "$TIMEOUT_PREFIX" ]; then
            $TIMEOUT_PREFIX "${{secs}}" "$@" && rc=0 || rc=$?
        else
            "$@" && rc=0 || rc=$?
        fi
        [ $rc -eq 0 ] && return 0
        if [ $rc -eq 124 ]; then
            echo "  [DistCp] TIMED OUT after ${{secs}}s — not retrying"
            return 124
        fi
        echo "  [DistCp] Attempt $attempt/$max_attempts failed (rc=$rc)"
        attempt=$((attempt + 1))
        if [ $attempt -le $max_attempts ]; then
            echo "  [DistCp] Retrying in ${{delay}}s..."
            sleep $delay
        fi
    done
    echo "  [DistCp] All $max_attempts attempts failed (rc=$rc)"
    return $rc
}}
"""


_DISTCP_DONE_MARKER = "===DISTCP_DONE==="
_DISTCP_DONE_RE = re.compile(re.escape(_DISTCP_DONE_MARKER) + r"((?:[ \t]+\w+=\S*)*)")
_S3_BEFORE_MARKER = "===S3_BEFORE==="
_S3_BEFORE_RE = re.compile(re.escape(_S3_BEFORE_MARKER) + r" files=(\d+) bytes=(\d+)")
_RECOUNT_RE = re.compile(r"RECOUNT files=(\d+) bytes=(\d+) ok=(\d)")
_YARN_ACTIVE_STATES = {"NEW", "NEW_SAVING", "SUBMITTED", "ACCEPTED", "RUNNING"}
_YARN_POLL_SECONDS = 60


def _enable_ssh_keepalive(client, config: dict) -> None:
    """Send SSH keepalives so a firewall does not reap a session that is quiet while DistCp lists or scans."""
    try:
        seconds = int(config.get("ssh_keepalive_seconds") or 30)
        transport = client.get_transport()
        if transport is not None:
            transport.set_keepalive(seconds)
    except Exception as e:
        logger.warning(f"[DistCp] Could not enable SSH keepalive: {e}")


def _parse_distcp_done(output: str) -> dict | None:
    """Fields of the last DISTCP_DONE marker, or None when DistCp never returned."""
    matches = list(_DISTCP_DONE_RE.finditer(output or ""))
    if not matches:
        return None
    fields = {}
    for pair in matches[-1].group(1).split():
        key, _, val = pair.partition("=")
        fields[key] = val
    return fields


def _parse_s3_before(output: str) -> tuple[int, int]:
    match = _S3_BEFORE_RE.search(output or "")
    return (int(match.group(1)), int(match.group(2))) if match else (0, 0)


def _parse_yarn_status(text: str) -> tuple[str | None, str | None]:
    """(State, Final-State) from `yarn application -status` output."""
    state = re.search(r"^\s*State\s*:\s*([A-Z_]+)", text or "", re.MULTILINE)
    final = re.search(r"^\s*Final-State\s*:\s*([A-Z_]+)", text or "", re.MULTILINE)
    return (state.group(1) if state else None, final.group(1) if final else None)


def _yarn_application_status(ssh, config: dict, app_id: str) -> tuple[str | None, str | None]:
    command = f"yarn application -status {shlex.quote(app_id)} 2>&1"
    with ssh.get_conn() as client:
        _enable_ssh_keepalive(client, config)
        _, stdout, stderr = client.exec_command(
            _login_shell(command, config.get("cluster_type", "MapR")), timeout=120
        )
        text = stdout.read().decode(errors="replace") + "\n" + stderr.read().decode(errors="replace")
        stdout.channel.recv_exit_status()
    return _parse_yarn_status(text)


def _wait_for_yarn_app(ssh, config: dict, app_id: str, label: str, max_wait_secs: float) -> str | None:
    """Final-State of app_id once it leaves the active states, polling up to max_wait_secs.

    Returns None when YARN cannot be read, and "RUNNING" when the application is
    still active at the end of the wait, so the caller can kill it rather than let
    a retry start a second writer under the same prefix.
    """
    deadline = time.monotonic() + max(0.0, max_wait_secs)
    while True:
        try:
            state, final = _yarn_application_status(ssh, config, app_id)
        except Exception as e:
            logger.warning(f"[DistCp] {label}: could not read YARN status of {app_id}: {e}")
            return None
        if state not in _YARN_ACTIVE_STATES:
            logger.info(f"[DistCp] {label}: YARN application {app_id} state={state} final={final}")
            return final
        if time.monotonic() + _YARN_POLL_SECONDS > deadline:
            logger.warning(f"[DistCp] {label}: YARN application {app_id} still {state} after waiting")
            return "RUNNING"
        logger.info(f"[DistCp] {label}: YARN application {app_id} is {state}; waiting for it to finish")
        time.sleep(_YARN_POLL_SECONDS)


def _recount_s3(
    ssh, config: dict, s3_opts: str, locations: list[str], metrics_timeout: int, label: str
) -> tuple[int, int] | None:
    """(files, bytes) under locations from a fresh SSH session; None if any scan did not complete."""
    quoted = " ".join(shlex.quote(loc) for loc in locations)
    command = (
        _s3_metrics_shell(s3_opts, metrics_timeout)
        + f"""
total_f=0
total_s=0
ok=1
for p in {quoted}; do
    r=$(calculate_s3_metrics_hadoop "$p")
    printf '%s\\n' "$r" | grep -q '^S3_METRICS_OK=1$' || ok=0
    pf=$(printf '%s\\n' "$r" | sed -n 's/^S3_FILE_COUNT=//p')
    ps=$(printf '%s\\n' "$r" | sed -n 's/^S3_TOTAL_SIZE=//p')
    total_f=$((total_f + ${{pf:-0}}))
    total_s=$((total_s + ${{ps:-0}}))
done
echo "RECOUNT files=$total_f bytes=$total_s ok=$ok"
"""
    )
    try:
        with ssh.get_conn() as client:
            _enable_ssh_keepalive(client, config)
            _, stdout, stderr = client.exec_command(
                _login_shell(command, config.get("cluster_type", "MapR")),
                timeout=len(locations) * 2 * metrics_timeout + 300,
            )
            out = stdout.read().decode(errors="replace")
            stderr.read()
            rc = stdout.channel.recv_exit_status()
    except Exception as e:
        logger.warning(f"[DistCp] {label}: S3 re-count failed: {e}")
        return None
    match = _RECOUNT_RE.search(out)
    if rc != 0 or not match or match.group(3) != "1":
        logger.warning(f"[DistCp] {label}: S3 re-count did not complete (exit {rc})")
        return None
    return int(match.group(1)), int(match.group(2))


_PRECHECK_LINE_RE = re.compile(r"^(SRC|DST)\t(.*)\t(\d+)\t(\d+)\s*$")
_PRECHECK_DONE_RE = re.compile(r"PRECHECK_DONE src_rc=(\d+) dst_rc=(\d+)")


def _location_path(location: str) -> str:
    """Path part of a URI (maprfs:/a/b, s3a://bucket/a/b, /a/b) without scheme, authority or trailing slash."""
    rest = location.split("://", 1)[1].split("/", 1)[-1] if "://" in location else location.split(":", 1)[-1]
    return "/" + rest.strip("/")


def _skip_existing_precheck_shell(source_loc: str, s3_loc: str, s3_opts: str, metrics_timeout: int) -> str:
    """List source and destination once each and print files/bytes per directory that holds files."""
    awk = (
        "awk -v tag=\"$2\" -v root=\"$3\" '/^-/ {{ " + _LS_FIELDS_AWK + " "
        "at = index(p, root \"/\"); if (!at) next; rel = substr(p, at + length(root) + 1); "
        "n = split(rel, a, \"/\"); d = (n > 1) ? substr(rel, 1, length(rel) - length(a[n]) - 1) : \"\"; "
        "c[d]++; b[d] += size }} END {{ for (d in c) printf \"%s\\t%s\\t%d\\t%.0f\\n\", tag, d, c[d], b[d] }}'"
    )
    return f"""
{_s3_metrics_shell(s3_opts, metrics_timeout)}
list_dirs() {{
    $S3_METRICS_TIMEOUT_PREFIX hadoop fs$4 -ls -R "$1" 2>/dev/null | {awk}
    return ${{PIPESTATUS[0]}}
}}
if ! hadoop fs{s3_opts} -test -d {shlex.quote(s3_loc)} 2>/dev/null; then
    echo "PRECHECK_DEST_MISSING"
    exit 0
fi
set +e
s3_metrics_heartbeat_start {shlex.quote(source_loc)}
list_dirs {shlex.quote(source_loc)} SRC {shlex.quote(_location_path(source_loc))} ""
src_rc=$?
s3_metrics_heartbeat_stop
s3_metrics_heartbeat_start {shlex.quote(s3_loc)}
list_dirs {shlex.quote(s3_loc)} DST {shlex.quote(_location_path(s3_loc))} {shlex.quote(s3_opts)}
dst_rc=$?
s3_metrics_heartbeat_stop
echo "PRECHECK_DONE src_rc=$src_rc dst_rc=$dst_rc"
"""


def _parse_skip_existing_precheck(output: str) -> dict | None:
    """Directories still to copy from the precheck listing, or None when it is unusable."""
    if "PRECHECK_DEST_MISSING" in (output or ""):
        return None
    done = _PRECHECK_DONE_RE.search(output or "")
    if not done or done.group(1) != "0" or done.group(2) != "0":
        return None
    listing = {"SRC": {}, "DST": {}}
    for line in output.splitlines():
        match = _PRECHECK_LINE_RE.match(line.rstrip("\r"))
        if match:
            tag, rel, files, size = match.groups()
            listing[tag][rel] = (int(files), int(size))
    src, dst = listing["SRC"], listing["DST"]
    if not src:
        return None
    pending = sorted(rel for rel, counts in src.items() if dst.get(rel) != counts)
    return {
        "pending": pending,
        "pending_files": {rel: src[rel][0] for rel in pending},
        "pending_bytes": {rel: src[rel][1] for rel in pending},
        "skipped": len(src) - len(pending),
        "source_dirs": len(src),
        "extra_on_destination": sorted(set(dst) - set(src)),
    }


def _skip_existing_plan(
    ssh, config: dict, source_loc: str, s3_loc: str, s3_opts: str, metrics_timeout: int, label: str
) -> dict | None:
    """Run the skip-existing precheck over its own SSH session; None means copy the whole table as before."""
    command = _skip_existing_precheck_shell(source_loc, s3_loc, s3_opts, metrics_timeout)
    try:
        with ssh.get_conn() as client:
            _enable_ssh_keepalive(client, config)
            _, stdout, stderr = client.exec_command(
                _login_shell(command, config.get("cluster_type", "MapR")),
                timeout=2 * metrics_timeout + 300,
            )
            output = stdout.read().decode(errors="replace")
            stderr.read()
            stdout.channel.recv_exit_status()
    except Exception as e:
        logger.warning(f"[SkipExisting] {label}: precheck failed ({e}); copying the whole table")
        return None
    plan = _parse_skip_existing_precheck(output)
    if plan is None:
        logger.info(f"[SkipExisting] {label}: no usable precheck (first copy or listing failed); copying the whole table")
        return None
    logger.info(
        f"[SkipExisting] {label}: {plan['skipped']}/{plan['source_dirs']} director(ies) already match "
        f"in S3, {len(plan['pending'])} to copy"
    )
    if plan["extra_on_destination"]:
        logger.warning(
            f"[SkipExisting] {label}: {len(plan['extra_on_destination'])} director(ies) exist only in S3 "
            f"and are left in place (e.g. {plan['extra_on_destination'][:3]})"
        )
    return plan


def _recover_dropped_distcp(
    ssh,
    config: dict,
    output: str,
    app_ids: list[str],
    single_job: bool,
    s3_opts: str,
    locations: list[str],
    metrics_timeout: int,
    max_wait_secs: float,
    label: str,
) -> dict | None:
    """Metrics for a copy whose SSH session dropped after DistCp succeeded, else None.

    Proof of success is the DISTCP_DONE marker the script prints once every copy
    returned, or, for a single-job copy only, the last YARN application ending
    SUCCEEDED. A per-partition copy is never judged by YARN: its last job says
    nothing about the partitions after it, which the dropped shell never ran.
    An application still running at the end of the wait is killed, as a timeout
    is, so the Airflow retry does not start a second writer.
    """
    done = _parse_distcp_done(output)
    if done is not None:
        if done.get("exit") != "0":
            return None
        how = "the DISTCP_DONE marker"
    elif single_job and app_ids:
        final = _wait_for_yarn_app(ssh, config, app_ids[-1], label, max_wait_secs)
        if final == "RUNNING":
            _kill_yarn_apps(ssh, [app_ids[-1]], config, label)
            return None
        if final != "SUCCEEDED":
            return None
        how = f"YARN application {app_ids[-1]} final state SUCCEEDED"
        done = {}
    else:
        return None

    def _field(key: str, fallback: int = 0) -> int:
        try:
            return int(done.get(key) or fallback)
        except ValueError:
            return fallback

    before_files, before_bytes = _parse_s3_before(output)
    files_before = _field("s3_files_before", before_files)
    size_before = _field("s3_bytes_before", before_bytes)
    logger.warning(
        f"[DistCp] {label}: SSH session dropped after DistCp finished ({how}); "
        f"not failing the table, re-counting S3 over a fresh session"
    )
    recount = _recount_s3(ssh, config, s3_opts, locations, metrics_timeout, label)
    if recount is None:
        files_after, size_after = 0, 0
        logger.warning(f"[DistCp] {label}: S3 re-count failed; AFTER metrics recorded as 0")
    else:
        files_after, size_after = recount
    return {
        "is_incremental": done.get("incremental", "false").lower() == "true",
        "bytes_copied": _field("bytes"),
        "files_copied": _field("files"),
        "s3_files_before": files_before,
        "s3_size_before": size_before,
        "s3_files_after": files_after,
        "s3_size_after": size_after,
        "s3_files_transferred": files_after - files_before if recount else 0,
        "s3_bytes_transferred": size_after - size_before if recount else 0,
        "deadline_skipped": _field("deadline_skipped"),
    }


def _kill_yarn_apps(ssh, app_ids: list[str], config: dict, label: str) -> None:
    """Kill DistCp YARN applications left behind by a timed-out client.

    `timeout` kills the `hadoop` wrapper, not the MapReduce job it submitted, so
    without this a timed-out copy keeps writing to the destination while the
    Airflow retry starts a second writer under the same prefix — and the plain
    path runs -update -delete.
    """
    if not app_ids:
        logger.warning(
            f"[DistCp] {label} timed out with no YARN application id to kill"
        )
        return
    cmd = " ; ".join(f"yarn application -kill {a}" for a in app_ids)
    try:
        with ssh.get_conn() as client:
            _, stdout, stderr = client.exec_command(
                _login_shell(cmd, config.get("cluster_type", "MapR")), timeout=300
            )
            kill_output = stdout.read().decode(errors="replace")
            kill_error = stderr.read().decode(errors="replace")
            exit_code = stdout.channel.recv_exit_status()
    except Exception as e:
        logger.error(
            f"[DistCp] {label} timed out and killing YARN app(s) {app_ids} failed: {e}"
        )
        return

    if exit_code == 0:
        logger.warning(f"[DistCp] {label} timed out — killed YARN app(s): {app_ids}")
        return

    # Every scraped id is passed, including apps that ended on their own, and
    # `;` chaining reports only the last kill's status — so a non-zero code is
    # not by itself proof that a live application survived.
    combined = f"{kill_output}\n{kill_error}".strip()
    if "already finished" in combined.lower() or "not found" in combined.lower():
        logger.warning(
            f"[DistCp] {label}: YARN reports some of {app_ids} already finished "
            f"(exit {exit_code}) — nothing live left to kill"
        )
    else:
        logger.error(
            f"[DistCp] {label}: 'yarn application -kill' exited {exit_code} for "
            f"{app_ids} — an orphaned DistCp may still be writing to the "
            f"destination while the Airflow retry starts a second writer under "
            f"the same prefix. Check YARN and kill it by hand. {combined[:500]}"
        )


default_args = {
    "owner": _resolve_dag_owner(),
    "depends_on_past": False,
    "retries": resolve_task_retries(),
    "retry_delay": timedelta(minutes=5),
}


def _is_iceberg_table(spark, full_name: str) -> bool:
    """True if ``full_name`` (``db.table``) is an Iceberg table.

    Detected via ``DESCRIBE FORMATTED`` (Iceberg sets ``Provider = iceberg``),
    mirroring the check DAG 2 uses. Used by ``create_hive_tables`` to REFUSE
    dropping an Iceberg table during a recreate: a DAG 2 in-place migration
    converts the DAG 1 Hive table to Iceberg under the SAME name, and dropping it
    here would destroy it. Run the ``iceberg_cleanup`` remediation script first.

    Returns False when the table cannot be described (treated as non-Iceberg;
    other code paths handle a genuinely missing table).
    """
    try:
        rows = spark.sql(f"DESCRIBE FORMATTED {full_name}").collect()
    except Exception:
        return False
    for r in rows:
        col = (r.col_name or "").strip().lower()
        val = (r.data_type or "").strip().lower()
        if col == "provider" and "iceberg" in val:
            return True
        # Some bundles surface the format only via table properties.
        if col.startswith("table properties") and "iceberg" in val:
            return True
    return False


def _table_location(spark, full_name: str) -> str | None:
    """The table's storage location from DESCRIBE FORMATTED, normalized for comparison
    (s3a:// scheme, no trailing slash). None when it cannot be read."""
    try:
        rows = spark.sql(f"DESCRIBE FORMATTED {full_name}").collect()
    except Exception:
        return None
    for r in rows:
        if (r.col_name or "").strip().lower() == "location":
            value = (r.data_type or "").strip()
            return normalize_s3(value).rstrip("/") if value else None
    return None


def _compare_partition_schemas(src_partition_schema, dest_partition_schema):
    """Compare source vs destination partition-column schemas (name -> type).

    Returns ``(match: bool, differences: list[str])``.

    An empty source partition schema means there is nothing to compare — either
    the table is not partitioned, or it was discovered by an older DAG version
    that did not capture partition-column types. This is treated as a match so
    re-runs against pre-existing discovery metadata don't produce false failures.
    """
    if not src_partition_schema:
        return True, []

    src = {
        (c.get("name") or "").lower(): (c.get("type") or "").lower()
        for c in src_partition_schema
        if c.get("name")
    }
    dest = {
        (c.get("name") or "").lower(): (c.get("type") or "").lower()
        for c in dest_partition_schema
        if c.get("name")
    }

    diffs = []
    for name, stype in src.items():
        if name not in dest:
            diffs.append(f"Missing partition column: {name}")
        elif dest[name] != stype:
            diffs.append(
                f"Partition type mismatch for {name}: {stype} vs {dest[name]}"
            )
    for name in dest:
        if name not in src:
            diffs.append(f"Extra partition column in dest: {name}")

    return (len(diffs) == 0), diffs

# =============================================================================
# DAG 1: SOURCE (MapR or HDP) TO S3 MIGRATION TASKS
# =============================================================================


@task
def validate_prerequisites(run_id: str) -> dict:
    """Comprehensive pre-dag validation of all required components."""
    config = get_config()
    validation_results = {
        "ssh_connectivity": False,
        "cluster_auth": False,
        "pyspark_available": False,
        "hive_available": False,
        "hadoop_distcp_available": False,
        "hadoop_fs_available": False,
        "errors": [],
    }

    auth_method = config.get("auth_method", "mapr")
    mapr_user = config.get("service_account_user_id", "")

    logger.info("=" * 60)
    logger.info("STARTING PRE-DAG VALIDATION")
    logger.info("=" * 60)

    logger.info(
        f"[validate_prerequisites] tenant={config.get('tenant') or 'default'} "
        f"ssh_conn_id={config['ssh_conn_id']} mapr_user={mapr_user} "
        f"auth_method={auth_method} mapr_ticketfile_location={config.get('mapr_ticketfile_location', '')}"
    )

    try:
        ssh = SSHHook(ssh_conn_id=config["ssh_conn_id"])
        with ssh.get_conn() as client:

            # 1. SSH Connectivity
            logger.info("[1/5] Testing SSH connectivity...")
            _, stdout, stderr = client.exec_command(
                _login_shell('echo "SSH_TEST_OK"', config.get("cluster_type", "MapR")),
                timeout=30,
            )
            output = stdout.read().decode()
            stderr.read()
            exit_code = stdout.channel.recv_exit_status()

            if exit_code == 0 and "SSH_TEST_OK" in output:
                validation_results["ssh_connectivity"] = True
                logger.info("SSH connectivity: PASSED")
            else:
                error_msg = f"SSH command failed with exit code {exit_code}"
                validation_results["errors"].append(f"SSH: {error_msg}")
                logger.error(f"SSH connectivity: FAILED - {error_msg}")

            # 2. Cluster authentication: a MapR ticket or Kerberos TGT for the
            # service account (none: skipped)
            logger.info(
                f"[2/5] Testing cluster authentication (auth_method={auth_method})..."
            )
            inner_cmd = _cluster_auth_check_cmd(auth_method, mapr_user)

            _, stdout, stderr = client.exec_command(
                _login_shell(inner_cmd, config.get("cluster_type", "MapR")), timeout=30
            )
            output = stdout.read().decode()
            stderr.read()
            exit_code = stdout.channel.recv_exit_status()

            if exit_code == 0 and "CLUSTER_AUTH_OK" in output:
                validation_results["cluster_auth"] = True
                logger.info(f"Cluster auth ({auth_method}): PASSED")
                if auth_method == "kinit":
                    logger.info(f"TGT info: {output.strip()[:300]}")
            else:
                error_msg = (
                    output.replace("CLUSTER_AUTH_FAIL: ", "").strip()
                    or f"Auth check failed (exit={exit_code})"
                )
                validation_results["errors"].append(f"Cluster auth: {error_msg}")
                logger.error(f"Cluster auth ({auth_method}): FAILED - {error_msg}")

            # 3. PySpark + Hive metastore
            # Runs a real SparkSession with enableHiveSupport() + SHOW DATABASES.
            logger.info(
                "[3/5] Testing PySpark with Hive metastore support (enableHiveSupport + SHOW DATABASES)..."
            )
            hive_scratch_dir = _hive_scratch_dir(config)
            pyspark_inner = f"""
pyspark --master local[*] << 'PYSPARK_VALIDATION_EOF'
from pyspark.sql import SparkSession
spark = (
    SparkSession.builder
    .config("spark.hadoop.hive.exec.scratchdir", "{hive_scratch_dir}")
    .config("spark.hadoop.hive.exec.local.scratchdir", "{hive_scratch_dir}")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
spark.sql("SHOW DATABASES").collect()
spark.stop()
print("PYSPARK_HIVE_OK")
PYSPARK_VALIDATION_EOF
"""
            _, stdout, stderr = client.exec_command(
                _login_shell(pyspark_inner, config.get("cluster_type", "MapR")),
                timeout=180,
                get_pty=True,
            )
            output = stdout.read().decode()
            stderr.read()
            exit_code = stdout.channel.recv_exit_status()

            if exit_code == 0 and "PYSPARK_HIVE_OK" in output:
                validation_results["pyspark_available"] = True
                validation_results["hive_available"] = True
                logger.info("PySpark + Hive metastore: PASSED")
            else:
                error_msg = f"PySpark/Hive check failed (exit={exit_code}). Output: {output[-400:]}"
                validation_results["errors"].append(f"PySpark/Hive: {error_msg}")
                logger.error(f"PySpark + Hive metastore: FAILED - {error_msg}")

            # 4. Hadoop DistCp, which run_distcp_ssh needs for every copy
            logger.info("[4/5] Testing hadoop distcp availability...")
            _, stdout, stderr = client.exec_command(
                _login_shell(DISTCP_CHECK_CMD, config.get("cluster_type", "MapR")),
                timeout=60,
            )
            output = stdout.read().decode()
            stderr.read()
            stdout.channel.recv_exit_status()

            if "DISTCP_OK" in output:
                validation_results["hadoop_distcp_available"] = True
                logger.info("Hadoop DistCp: PASSED")
            else:
                error_msg = "hadoop distcp not found or not executable"
                validation_results["errors"].append(f"DistCp: {error_msg}")
                logger.error(f"Hadoop DistCp: FAILED - {error_msg}")

            # 5. Hadoop FS access (works for both MapR-FS and HDFS sources)
            # For HDFS HA clusters set hdfs_nameservice; MapR/non-HA uses / directly.
            logger.info("[5/5] Testing Hadoop FS access...")
            hdfs_nameservice = config.get("hdfs_nameservice", "")
            fs_root = f"hdfs://{hdfs_nameservice}/" if hdfs_nameservice else "/"
            hadoop_inner = f"""
if hadoop fs -ls {fs_root} > /dev/null 2>&1; then
    echo "HADOOP_FS_OK"
else
    echo "HADOOP_FS_FAIL: hadoop fs -ls returned non-zero"
fi
"""
            _, stdout, stderr = client.exec_command(
                _login_shell(hadoop_inner, config.get("cluster_type", "MapR")),
                timeout=60,
            )
            output = stdout.read().decode()
            stderr.read()
            exit_code = stdout.channel.recv_exit_status()

            if "HADOOP_FS_OK" in output:
                validation_results["hadoop_fs_available"] = True
                logger.info("Hadoop FS: PASSED")
            else:
                error_msg = (
                    output.replace("HADOOP_FS_FAIL: ", "").strip()
                    or f"Hadoop FS access failed (exit={exit_code})"
                )
                validation_results["errors"].append(f"Hadoop FS: {error_msg}")
                logger.error(f"Hadoop FS: FAILED - {error_msg}")

    except Exception as e:
        error_msg = f"SSH connection failed: {str(e)}"
        if not validation_results["ssh_connectivity"]:
            validation_results["errors"].append(f"SSH: {error_msg}")
            logger.error(f"SSH connectivity: FAILED - {error_msg}")
        if not validation_results["cluster_auth"]:
            validation_results["errors"].append(
                "Cluster auth: Skipped due to SSH failure"
            )
            logger.warning("Cluster auth: SKIPPED (SSH failed)")
        if not validation_results["pyspark_available"]:
            validation_results["errors"].append(
                "PySpark/Hive: Skipped due to SSH failure"
            )
            logger.warning("PySpark/Hive: SKIPPED (SSH failed)")
        if not validation_results["hadoop_distcp_available"]:
            validation_results["errors"].append("DistCp: Skipped due to SSH failure")
            logger.warning("Hadoop DistCp: SKIPPED (SSH failed)")
        if not validation_results["hadoop_fs_available"]:
            validation_results["errors"].append("Hadoop FS: Skipped due to SSH failure")
            logger.warning("Hadoop FS: SKIPPED (SSH failed)")

    # Final validation check
    logger.info("\n" + "=" * 60)
    logger.info("VALIDATION SUMMARY")
    logger.info("=" * 60)

    all_passed = all(
        [
            validation_results["ssh_connectivity"],
            validation_results["cluster_auth"],
            validation_results["pyspark_available"],
            validation_results["hive_available"],
            validation_results["hadoop_distcp_available"],
            validation_results["hadoop_fs_available"],
        ]
    )

    if all_passed:
        logger.info("ALL PRE-DAG CHECKS PASSED")
        logger.info("=" * 60)
        return validation_results
    else:
        logger.error("SOME PRE-DAG CHECKS FAILED")
        logger.warning("\nFailed checks:")
        for error in validation_results["errors"]:
            logger.warning(f"  - {error}")
        logger.info("=" * 60)

        raise Exception(
            f"Pre-DAG validation failed. "
            f"{len(validation_results['errors'])} check(s) failed:\n"
            + "\n".join(f"  - {e}" for e in validation_results["errors"])
        )


@task.pyspark(conn_id="spark_default")
def init_tracking_tables(spark) -> dict:
    """Create Iceberg tracking tables if they don't exist."""
    config = get_config()
    tracking_db = config["tracking_database"]
    tracking_loc = config["tracking_location"]

    # Create database
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {tracking_db} LOCATION '{tracking_loc}'")

    # Migration runs Iceberg table
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tracking_db}.migration_runs (
            run_id STRING,
            dag_run_id STRING,
            excel_file_path STRING,
            started_at TIMESTAMP,
            completed_at TIMESTAMP,
            status STRING,
            total_tables INT,
            successful_tables INT,
            failed_tables INT,
            config_json STRING,
            service_account_user_id STRING,
            service_account_source STRING
        )
        USING iceberg
        LOCATION '{tracking_loc}/migration_runs'
    """)

    # Table-level tracking Iceberg table
    spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {tracking_db}.migration_table_status (
                run_id STRING,
                source_database STRING,
                source_table STRING,
                dest_database STRING,
                dest_bucket STRING,
                dest_location STRING,
                source_location STRING,
                file_format STRING,
                partition_count INT,
                is_partitioned BOOLEAN,
                schema_json STRING,
                partitions_json STRING,
                partition_columns STRING,
                table_type STRING,
                source_row_count BIGINT,
                source_total_size_bytes BIGINT,
                source_file_count BIGINT,
                s3_total_size_bytes_before BIGINT,
                s3_file_count_before BIGINT,
                s3_total_size_bytes_after BIGINT,
                s3_file_count_after BIGINT,
                s3_bytes_transferred BIGINT,
                s3_files_transferred BIGINT,
                file_size_match BOOLEAN,
                file_count_match BOOLEAN,
                partition_filter STRING,
                filtered_partition_count INT,
                empty_partition_names STRING,
                full_table_row_count BIGINT,
                full_table_partition_count INT,
                discovery_status STRING,
                discovery_completed_at TIMESTAMP,
                discovery_duration_seconds DOUBLE,
                distcp_status STRING,
                distcp_started_at TIMESTAMP,
                distcp_completed_at TIMESTAMP,
                distcp_duration_seconds DOUBLE,
                distcp_is_incremental BOOLEAN,
                distcp_bytes_copied BIGINT,
                distcp_files_copied BIGINT,
                distcp_mappers INT,
                distcp_bandwidth_mbps INT,
                yarn_application_id STRING,
                table_create_status STRING,
                table_create_completed_at TIMESTAMP,
                table_create_duration_seconds DOUBLE,
                table_already_existed BOOLEAN,
                validation_status STRING,
                validation_completed_at TIMESTAMP,
                validation_duration_seconds DOUBLE,
                dest_hive_row_count BIGINT,
                source_partition_count INT,
                unregistered_partitions BOOLEAN,
                dest_partition_count INT,
                row_count_match BOOLEAN,
                partition_count_match BOOLEAN,
                schema_match BOOLEAN,
                schema_differences STRING,
                partition_schema_json STRING,
                partition_schema_match BOOLEAN,
                partition_schema_differences STRING,
                overall_status STRING,
                error_message STRING,
                updated_at TIMESTAMP
            )
            USING iceberg
            PARTITIONED BY (source_database)
            LOCATION '{tracking_loc}/migration_table_status'
        """)

    # CREATE TABLE IF NOT EXISTS above leaves a table made by an earlier DAG
    # version as it was; add the columns this version writes.
    ensure_tracking_columns(spark, f"{tracking_db}.migration_table_status", (
        ("partition_schema_json", "STRING"),
        ("partition_schema_match", "BOOLEAN"),
        ("partition_schema_differences", "STRING"),
        ("empty_partition_names", "STRING"),
        ("distcp_mappers", "INT"),
        ("distcp_bandwidth_mbps", "INT"),
        ("source_count_status", "STRING"),
        ("source_count_phase", "STRING"),
        ("source_count_error", "STRING"),
    ))
    ensure_tracking_columns(spark, f"{tracking_db}.migration_runs", (
        ("service_account_user_id", "STRING"),
        ("service_account_source", "STRING"),
    ))

    return {"status": "initialized", "database": tracking_db}


@task.pyspark(conn_id="spark_default")
def create_migration_run(excel_file_path: str, dag_run_id: str, spark) -> str:
    """Create migration run record in Iceberg tracking table."""
    import uuid
    from datetime import datetime

    config = get_config()
    tracking_db = config["tracking_database"]

    run_id = f"run_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"

    sa_user = str(config.get("service_account_user_id") or "").strip()
    sa_source = "config:service_account_user_id" if sa_user else "pending (.profile fallback)"
    logger.info(
        f"[create_migration_run] run_id={run_id} | configured service account: "
        f"{sa_user or '(not configured)'}"
    )

    spark.sql(f"""
        INSERT INTO {tracking_db}.migration_runs
        VALUES (
            '{run_id}',
            '{dag_run_id}',
            '{excel_file_path}',
            current_timestamp(),
            NULL,
            'RUNNING',
            0, 0, 0,
            '{sql_quote(json.dumps(config))}',
            '{sql_quote(sa_user)}',
            '{sa_source}'
        )
        """
    )

    return run_id


@task.pyspark(conn_id="spark_default")
def parse_excel(excel_file_path: str, run_id: str, spark) -> list:
    """Read Excel config from S3 using pandas.read_excel."""
    import math
    from io import BytesIO

    import pandas as ps

    config = get_config()
    binary_df = spark.read.format("binaryFile").load(excel_file_path)
    row = binary_df.select("content").first()
    excel_bytes = bytes(row.content)
    # A read error above may be transient and keeps its retries; a file that does
    # not parse, or lacks a required column, fails the same way on every retry.
    try:
        df = ps.read_excel(BytesIO(excel_bytes), engine="openpyxl")
    except Exception as e:
        permanent_fail("parse_excel", e)

    # Normalize column names
    df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")
    required_columns = ["database", "table", "dest_database", "bucket"]
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        permanent_fail("parse_excel", ValueError(
            f"Missing required Excel columns(s): {','.join(missing_columns)}"
        ))
    # Convert to list of dicts
    grouped = {}
    for _, row in df.iterrows():
        src_db = str(row.get("database", "") or "").strip()
        if not src_db:
            continue

        raw_pf = row.get("partition_filter", "")
        partition_filter = None
        if raw_pf is not None and not (
            isinstance(raw_pf, float) and math.isnan(raw_pf)
        ):
            stripped = str(raw_pf).strip()
            if stripped and stripped.lower() not in ("", "nan", "none"):
                partition_filter = stripped

        raw_cell_val = row.get("table", "")
        raw_cell = (
            "*"
            if (
                raw_cell_val is None
                or (
                    isinstance(raw_cell_val, float)
                    and __import__("math").isnan(raw_cell_val)
                )
                or str(raw_cell_val).strip().lower() in ("", "nan")
            )
            else str(raw_cell_val).strip() or "*"
        )
        dest_db_val = row.get("dest_database", "")
        dest_db = (
            src_db
            if (
                dest_db_val is None
                or (
                    isinstance(dest_db_val, float)
                    and __import__("math").isnan(dest_db_val)
                )
                or str(dest_db_val).strip().lower() in ("", "nan")
            )
            else str(dest_db_val).strip() or src_db
        )
        raw_bucket_val = row.get("bucket", "")
        raw_bucket = (
            ""
            if (
                raw_bucket_val is None
                or (
                    isinstance(raw_bucket_val, float)
                    and __import__("math").isnan(raw_bucket_val)
                )
                or str(raw_bucket_val).strip().lower() == "nan"
            )
            else str(raw_bucket_val).strip()
        )
        bucket_val = (
            normalize_s3(raw_bucket) if raw_bucket else config["default_s3_bucket"]
        )

        raw_endpoint_val = row.get("endpoint", "")
        endpoint_val = (
            ""
            if (
                raw_endpoint_val is None
                or (
                    isinstance(raw_endpoint_val, float)
                    and __import__("math").isnan(raw_endpoint_val)
                )
                or str(raw_endpoint_val).strip().lower() in ("", "nan")
            )
            else str(raw_endpoint_val).strip()
        )

        exclude_row = []
        if raw_cell.lower().startswith("exclude:"):
            exclude_row = [t.strip() for t in raw_cell[len("exclude:"):].split(",") if t.strip()]
            raw_cell = ""

        if "*" in [t.strip() for t in raw_cell.split(",")] and partition_filter:
            logger.warning(
                f"[ParseExcel] Wildcard '*' combined with partition_filter='{partition_filter}' "
                f"in {src_db}. Wildcard will be expanded per-table with filter applied to each."
            )

        # Warn if comma-separated tables used with a filter
        tokens_in_row = [t.strip() for t in raw_cell.split(",") if t.strip()]
        if len(tokens_in_row) > 1 and partition_filter:
            logger.warning(
                f"[ParseExcel] Comma-separated tables {tokens_in_row} combined with "
                f"partition_filter='{partition_filter}' in {src_db}. "
                f"Each table will inherit the same filter."
            )

        # Grouping key includes endpoint so same bucket on different tenants gets separate task instances
        key = (src_db, dest_db, bucket_val, endpoint_val, partition_filter)
        if key not in grouped:
            grouped[key] = {
                "bucket": bucket_val,
                "endpoint": endpoint_val,
                "tokens": [],
                "exclude_tokens": [],
                "partition_filter": partition_filter,
            }

        grouped[key]["exclude_tokens"].extend(exclude_row)
        for tok in raw_cell.split(","):
            tok = tok.strip()
            if tok:
                grouped[key]["tokens"].append(tok)

    validate_bucket_endpoint_pairs(grouped, config)
    configs = []

    for (
        src_db,
        dest_db,
        bucket_val,
        endpoint_val,
        partition_filter,
    ), group in grouped.items():
        unique_tokens = list(dict.fromkeys(group["tokens"]))
        unique_excludes = list(dict.fromkeys(group["exclude_tokens"]))
        if unique_excludes and not unique_tokens:
            unique_tokens = ["*"]
        if "*" in unique_tokens:
            unique_tokens = ["*"]

        bucket_val = group["bucket"]
        endpoint_val = group["endpoint"]
        partition_filter = group["partition_filter"]

        logger.info(
            f"[ParseExcel] {src_db} -> dest={dest_db} | bucket={bucket_val}"
            + (f" | endpoint={endpoint_val}" if endpoint_val else "")
            + (f" | partition_filter={partition_filter}" if partition_filter else "")
            + f" | tokens={unique_tokens[:10]}"
            + (" ..." if len(unique_tokens) > 10 else "")
            + (f" | exclude={unique_excludes[:10]}" if unique_excludes else "")
        )

        configs.append(
            {
                "source_database": src_db,
                "table_tokens": unique_tokens,
                "exclude_tokens": unique_excludes,
                "dest_database": dest_db,
                "dest_bucket": bucket_val,
                "dest_endpoint": endpoint_val,
                "run_id": run_id,
                "partition_filter": partition_filter,
            }
        )

    logger.info(f"[ParseExcel] Total database configs emitted: {len(configs)}")
    return configs


@task
def cluster_login_setup(run_id: str) -> dict:
    """SSH to edge, perform cluster login (MapR or Kerberos), create temp dir."""
    return cluster_login(run_id)


@task
@track_duration
def discover_tables_via_spark_ssh(db_config: dict, **context) -> dict:
    """Use Spark SQL via SSH on edge node to discover tables and metadata."""
    import json
    import re

    config = get_config()
    ssh = SSHHook(ssh_conn_id=config["ssh_conn_id"])
    include_db_in_path = config.get("include_db_in_path", True)

    run_id = db_config["run_id"]
    src_db = db_config["source_database"]
    raw_tokens = db_config.get("table_tokens") or []
    if not raw_tokens:
        pattern_str = db_config.get("table_pattern", "*")
        raw_tokens = [t.strip() for t in pattern_str.split(",") if t.strip()] or ["*"]
    dest_db = db_config["dest_database"]
    dest_bucket = db_config["dest_bucket"]
    dest_endpoint = db_config.get("dest_endpoint", "")
    tokens_json = json.dumps(raw_tokens)
    exclude_tokens_json = json.dumps(db_config.get("exclude_tokens") or [])
    partition_filter = db_config.get("partition_filter") or ""

    dest_bucket_slug = re.sub(r"[^a-zA-Z0-9_-]", "_", dest_bucket)
    if dest_endpoint:
        dest_endpoint_slug = re.sub(r"[^a-zA-Z0-9_-]", "_", dest_endpoint)
        dest_bucket_slug = f"{dest_bucket_slug}_{dest_endpoint_slug}"

    if partition_filter:
        pf_slug = re.sub(r"[^a-zA-Z0-9_-]", "_", partition_filter)[:40]
        dest_bucket_slug = f"{dest_bucket_slug}_{pf_slug}"

    # Compute paths and read checkpoints OUTSIDE the main SSH session.
    # _read_edge_discovery_checkpoints opens its own `with ssh.get_conn()`,
    # and paramiko's SSHClient.__exit__ closes the underlying transport —
    # which would invalidate a parent `with ssh.get_conn()` block's cached
    # client reference and crash the next client.open_sftp() with
    # 'NoneType has no open_sftp_client'. Running the read first and the
    # main session second keeps every connection's lifetime cleanly scoped.
    discovery_root = str(config.get("edge_discovery_temp_path") or "/tmp").rstrip("/") or "/tmp"
    if "$" in discovery_root or discovery_root.startswith("~"):
        raise ValueError(
            f"cluster_edge_discovery_temp_path must be a literal path, got: {discovery_root}"
        )
    temp_dir = f"{discovery_root}/discovery_{run_id}_{src_db}_{dest_db}_{dest_bucket_slug}"

    # Per-run, per-source-db, per-mapping checkpoint prefix. run_id scopes to
    # this DAG run (no cross-run contamination); the mapping_hash tail (sha256
    # of src_db + dest_db + bucket + endpoint + partition_filter) scopes to
    # this exact mapped task so sibling discovery tasks for the same src_db
    # targeting different buckets don't share a prefix. Empty
    # discovery_checkpoint_location in config disables checkpointing entirely
    # (read is skipped, write is a no-op).
    _ckpt_root = str(config.get("discovery_checkpoint_location") or "").strip()
    if _ckpt_root:
        _ckpt_root_normalized = normalize_s3(_ckpt_root).rstrip("/")
        checkpoint_prefix = _discovery_checkpoint_prefix(
            _ckpt_root_normalized, db_config
        )
        # Build S3 opts for the TRACKING bucket (where checkpoints live), not
        # the per-mapping destination bucket. Matches DistCp's pattern.
        checkpoint_s3_opts = build_s3_opts(_ckpt_root_normalized, config)
    else:
        checkpoint_prefix = ""
        checkpoint_s3_opts = ""

    # Load existing checkpoints BEFORE launching pyspark so we can inject them
    # into the script. Each hit is one table that will be skipped at the top of
    # discover_one_table rather than re-DESCRIBE'd.
    cached_by_identity = {}
    if checkpoint_prefix:
        try:
            cached_records = _read_edge_discovery_checkpoints(
                ssh,
                checkpoint_prefix,
                checkpoint_s3_opts,
                config.get("cluster_type", "MapR"),
            )
            for record in cached_records:
                identity = _discovery_checkpoint_identity(record)
                cached_by_identity[identity] = record
            logger.info(
                f"[Discovery] Loaded {len(cached_by_identity)} checkpoint(s) "
                f"from {checkpoint_prefix}"
            )
        except Exception as e:
            # A checkpoint read failure must never block discovery — fall back
            # to a cold run; writes below will repopulate the cache.
            logger.warning(
                f"[Discovery] Could not load checkpoints at "
                f"{checkpoint_prefix}: {e}"
            )

    cached_metadata_json = json.dumps(
        cached_by_identity, ensure_ascii=True, separators=(",", ":")
    )

    with ssh.get_conn() as client:
        _, cmd_stdout, _ = client.exec_command(f"mkdir -p {temp_dir}", timeout=60)
        cmd_stdout.channel.recv_exit_status()

        pyspark_script = """# -*- coding: utf-8 -*-
import base64
import contextlib
import hashlib
import json
import sys
import fnmatch
import time
# multiprocessing.dummy is a thread-backed Pool (despite the name). Prefer it
# over concurrent.futures.ThreadPoolExecutor because MapR and hadoop edges run
# Python 2.7 (see dev-tools/*/Dockerfile) where concurrent.futures requires the
# `futures` backport pip package — not installed on those images. Pool.map has
# the same submission-order semantics for I/O-bound work; the only extra care
# needed is close()/join() since Py2's Pool has no __enter__/__exit__.
from multiprocessing.dummy import Pool as ThreadPool
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException
sys.path.insert(0, "{temp_dir}")
from partition_utils import apply_partition_filter, partitions_to_where_clause

# FAIR scheduler so the per-table threadpool below doesn't FIFO queries behind
# each other — default FIFO would serialize concurrent spark.sql calls and
# negate the threadpool. Supported since Spark 1.0, including MapR Spark 2.3.
spark = SparkSession.builder \\
    .appName("table_discovery_{run_id}_{src_db}_{dest_db}_{dest_bucket_slug}") \\
    .config("spark.scheduler.mode", "FAIR") \\
    .config("spark.hadoop.hive.exec.scratchdir", "{hive_scratch_dir}") \\
    .config("spark.hadoop.hive.exec.local.scratchdir", "{hive_scratch_dir}") \\
    .config("spark.hadoop.hive.metastore.client.socket.timeout", "{metastore_socket_timeout}") \\
    .config("spark.hadoop.hive.metastore.client.connect.retry.delay", "5s") \\
    .config("spark.hadoop.hive.metastore.failure.retries", "{metastore_failure_retries}") \\
    .enableHiveSupport() \\
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

src_db = "{src_db}"
dest_db = "{dest_db}"
dest_bucket = "{dest_bucket}"
dest_endpoint = "{dest_endpoint_escaped}"

tokens = json.loads('{tokens_json_escaped}')
exclude_tokens = json.loads('{exclude_tokens_json_escaped}')
filter_expr = "{filter_expr_escaped}"
# Row counts are never taken here: collect_source_counts_ssh counts after the copy.
COUNT_DEFAULT = None

# Per-table discovery checkpoints: on retry, skip tables whose record has
# already been loaded. The dict is pre-populated by the Airflow task (which
# owns S3 credentials — see _read_edge_discovery_checkpoints in the driver)
# and injected as base64-encoded JSON here. Keys are SHA256(src_db, src_table,
# dest_db, dest_bucket, dest_endpoint, partition_filter) — bucket and endpoint
# are in the identity (unlike DistCp's) because sibling discovery tasks for
# the same src_db targeting different buckets must not share cached records.
# Empty dict = cold run; everything will be rediscovered and the driver writes
# checkpoints after this subprocess completes.
# Base64 (not raw JSON string-escaping) so cached exception text with newlines,
# quotes, or control chars like \\u0001 (TEXTFILE field delimiters!) survives
# the Python-literal processing that happens before json.loads runs.
CHECKPOINTED = json.loads(base64.b64decode('{cached_metadata_b64}').decode('utf-8'))
if CHECKPOINTED:
    print("INFO: resumed {{0}} table(s) from discovery checkpoints".format(len(CHECKPOINTED)))

def _checkpoint_identity(_src_db, _src_table, _dest_db, _dest_bucket, _dest_endpoint, _partition_filter):
    payload = json.dumps(
        [_src_db, _src_table, _dest_db, _dest_bucket, _dest_endpoint, _partition_filter],
        ensure_ascii=True, separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()

def _s3_location_for(tbl):
    if {include_db_in_path}:
        return dest_bucket + "/" + dest_db + "/" + tbl
    return dest_bucket + "/" + tbl

def _root_cause(e):
    # The Py4J message leads with the Iceberg wrapper; the useful part is the last "Caused by".
    msg = str(e)
    idx = msg.rfind("Caused by:")
    cause = msg[idx:idx + 300] if idx != -1 else ""
    return (msg[:250] + " ... " + cause) if cause else msg[:500]

def _default_metadata_record(tbl):
    return {{
        "source_database": src_db,
        "source_table": tbl,
        "dest_database": dest_db,
        "dest_bucket": dest_bucket,
        # Carried on every record so the driver's _discovery_checkpoint_identity
        # (which includes dest_endpoint in the hash) matches what pyspark hashed.
        "dest_endpoint": dest_endpoint,
        "source_location": "",
        "s3_location": _s3_location_for(tbl),
        "file_format": "UNKNOWN",
        "schema": [],
        "partition_schema": [],
        "partitions": [],
        "partition_columns": "",
        "partition_count": 0,
        "row_count": COUNT_DEFAULT,
        "is_partitioned": False,
        "unregistered_partitions": False,
        "table_type": "UNKNOWN",
        "source_total_size_bytes": 0,
        "source_file_count": 0,
        "serde_properties": {{}},
        "partition_filter": filter_expr or None,
        "filtered_partitions": [],
        "partition_filter_active": False,
        "filtered_row_count": COUNT_DEFAULT,
        "filtered_source_size_bytes": 0,
        "filtered_file_count": 0,
        "full_table_row_count": COUNT_DEFAULT,
        "full_table_partition_count": 0,
        "partition_file_counts": {{}},
    }}

def database_exists(spark, db):
    try:
        rows = spark.sql("SHOW DATABASES LIKE '{{0}}'".format(db)).collect()
    except AnalysisException as e:
        print("WARNING: SHOW DATABASES LIKE '{{0}}' failed with AnalysisException ({{1}}). Assuming database exists.".format(db, str(e)[:200]))
        return True
    db_lower = db.lower()
    # SHOW DATABASES LIKE returns a single column; field name varies across Spark versions
    # (databaseName in Spark 2.x, namespace in Spark 3.x), so read positionally.
    for r in rows:
        if r[0] and r[0].lower() == db_lower:
            return True
    return False

def resolve_tokens(spark, db, tokens):
    try:
        existing_rows = spark.sql("SHOW TABLES IN {{0}}".format(db)).collect()
        existing_lower = {{r.tableName.lower(): r.tableName for r in existing_rows}}
    except AnalysisException as e:
        # Only a missing database (Spark 2 "not found", Spark 3.4+ "cannot be found") means the
        # tokens are missing. Any other failure (metastore down, NameNode in safe mode) aborts so
        # the task retries; the marker is needed because a raise in stdin-fed pyspark doesn't stop it.
        if not any(m in str(e).lower() for m in ("not found", "cannot be found", "nosuchdatabase")):
            print("===DISCOVERY_ABORT=== SHOW TABLES IN {{0}} failed: {{1}}".format(db, str(e)[:500]))
            raise
        print("WARNING: SHOW TABLES IN {{0}} failed with AnalysisException ({{1}}). Treating all explicit tokens as missing.".format(db, str(e)[:200]))
        existing_lower = {{}}

    resolved = []
    missing = []
    seen = set()

    for tok in tokens:
        if tok == '*':
            for low, canonical in existing_lower.items():
                if low not in seen:
                    seen.add(low)
                    resolved.append(canonical)
        elif '*' in tok:
            tok_lower = tok.lower()
            matched = 0
            for low, canonical in existing_lower.items():
                if fnmatch.fnmatch(low, tok_lower):
                    if low not in seen:
                        seen.add(low)
                        resolved.append(canonical)
                        matched += 1
            if matched == 0:
                print("WARNING: wildcard token '{{0}}' matched no existing tables in {{1}}".format(tok, db))
        else:
            tok_lower = tok.lower()
            if tok_lower in seen:
                continue
            seen.add(tok_lower)
            if tok_lower in existing_lower:
                resolved.append(existing_lower[tok_lower])
            else:
                missing.append(tok)

    return resolved, missing

metadata = []

if not database_exists(spark, src_db):
    print("WARNING: source database '{{0}}' does not exist on the cluster. Emitting DATABASE_NOT_FOUND records for all tokens.".format(src_db))
    for tok in tokens:
        record = _default_metadata_record(tok)
        record["error"] = "Source database '{{0}}' does not exist on the cluster".format(src_db)
        record["error_type"] = "DATABASE_NOT_FOUND"
        metadata.append(record)
    table_list = []
    missing_tables = []
else:
    table_list, missing_tables = resolve_tokens(spark, src_db, tokens)

if exclude_tokens:
    exclude_lower = [e.lower() for e in exclude_tokens]
    explicit_lower = set(t.lower() for t in tokens if '*' not in t)
    excluded_names = []
    kept = []
    matched_excludes = set()
    for tbl in table_list:
        low = tbl.lower()
        hit = [e for e in exclude_lower if low == e or fnmatch.fnmatch(low, e)]
        if hit:
            excluded_names.append(tbl)
            matched_excludes.update(hit)
            if low in explicit_lower:
                print("WARNING: table '{{0}}' is both an explicit token and excluded; it will be excluded".format(tbl))
        else:
            kept.append(tbl)
    table_list = kept
    still_missing = []
    for tbl in missing_tables:
        low = tbl.lower()
        hit = [e for e in exclude_lower if low == e or fnmatch.fnmatch(low, e)]
        if hit:
            matched_excludes.update(hit)
            print("WARNING: table '{{0}}' is both an explicit token and excluded; it will be excluded".format(tbl))
        else:
            still_missing.append(tbl)
    missing_tables = still_missing
    print("INFO: excluded by config: {{0}}".format(", ".join(excluded_names)))
    for e in exclude_lower:
        if e not in matched_excludes:
            print("WARNING: exclude token '{{0}}' matched no tables in {{1}}".format(e, src_db))

for tbl in missing_tables:
    record = _default_metadata_record(tbl)
    record["error"] = "Table '{{0}}' not found in source database '{{1}}'".format(tbl, src_db)
    record["error_type"] = "TABLE_NOT_FOUND"
    metadata.append(record)

def discover_one_table(tbl):
    # Runs under ThreadPoolExecutor below; SparkSession.sql() is thread-safe
    # (Spark 2.0+). All early-exit paths return a record — never append — so
    # the caller's main thread owns metadata.append and we need no lock.
    # Checkpoint fast-path: if this (src_db, tbl, dest_db, filter) was already
    # discovered in this run_id, return the cached record untouched — the whole
    # point of checkpointing is that retries skip the metastore + FS work.
    # Deliberately do NOT rebind filter_expr inside this function: any local
    # assignment would make Python treat it as local throughout, and this read
    # (before any such assignment) would raise UnboundLocalError on every
    # cold-run table. filter_expr is set at module scope and never changes.
    # dest_endpoint and filter_expr normalisation mirrors _default_metadata_record
    # (where dest_endpoint is stored as-is, partition_filter as `filter_expr or None`),
    # so the pyspark hash matches _discovery_checkpoint_identity in the driver.
    _identity = _checkpoint_identity(
        src_db, tbl, dest_db, dest_bucket, dest_endpoint, filter_expr or None
    )
    _cached = CHECKPOINTED.get(_identity)
    if _cached is not None:
        return _cached
    loc = None
    # None = could not determine; the driver reads that as unknown, not absent.
    source_path_exists = None
    table_type = "UNKNOWN"
    input_format = None
    serde_properties = {{}}
    in_serde_section = False
    row_count = COUNT_DEFAULT
    filtered_partitions = []
    partition_filter_active = False
    filtered_source_size = 0
    filtered_file_count = 0
    full_row_count = COUNT_DEFAULT
    full_partition_count = 0
    # Race window: a table dropped between SHOW TABLES and DESCRIBE here is
    # classified FAILED (not TABLE_NOT_FOUND). Tolerable; retry resolves it.
    try:
        # Large tables can make the metastore fetch time out or drop; retry before failing.
        for _attempt in range({metastore_retry_attempts}):
            try:
                desc_rows = spark.sql(
                    "DESCRIBE FORMATTED {{0}}.{{1}}".format(src_db, tbl)
                ).collect()
                break
            except Exception as _e:
                if _attempt >= {metastore_retry_attempts} - 1 or "Failed to get table info from metastore" not in str(_e):
                    raise
                print("WARNING: metastore read for {{0}}.{{1}} failed (attempt {{2}}), retrying".format(
                    src_db, tbl, _attempt + 1))
                time.sleep({metastore_retry_backoff_seconds} * (_attempt + 1))

        for row in desc_rows:
            col_name = (row.col_name or "").strip().rstrip(":").lower()
            data_type = (row.data_type or "").strip()

            if col_name == "location":
                loc = data_type
            elif col_name in ("type", "table type"):
                table_type = data_type.replace("_TABLE", "")
            elif col_name == "inputformat":
                input_format = data_type
            elif col_name in (
                "storage properties",
                "storage desc params",
                "serde library",
                "serialization lib",
                "parameters",
            ):
                raw = data_type.strip("[]")
                for pair in raw.split(", "):
                    if "=" in pair:
                        k, _, v = pair.partition("=")
                        k = k.strip()
                        v = v.strip()
                        if k in ("field.delim", "escape.delim", "null.format", "field delimiter"):
                            serde_properties[k] = v

        # Views aren't backed by storage, so DistCp has nothing to copy.
        # Mark here (upfront, before the FS probe and SELECT COUNT(*)) so the
        # row flows through the SKIPPABLE_DISCOVERY_ERRORS plumbing: DistCp,
        # create, and validation skip it, and finalize_run doesn't fail the run
        # because of it. VIRTUAL_VIEW is standard Hive view; MATERIALIZED_VIEW
        # could technically have storage, but we still don't migrate it through
        # this DAG.
        if table_type.upper() in ("VIRTUAL_VIEW", "MATERIALIZED_VIEW", "VIEW"):
            record = _default_metadata_record(tbl)
            record["table_type"] = table_type
            record["error"] = "'{{0}}.{{1}}' is a {{2}} and will not be migrated".format(
                src_db, tbl, table_type
            )
            record["error_type"] = "SKIPPED_VIEW"
            return record

        source_total_size = 0
        source_file_count = 0
        fs = None
        if loc:
            try:
                from py4j.java_gateway import java_import
                java_import(spark._jvm, "org.apache.hadoop.fs.*")

                fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
                    spark._jvm.java.net.URI(loc),
                    spark._jsc.hadoopConfiguration()
                )
                path = spark._jvm.org.apache.hadoop.fs.Path(loc)

                source_path_exists = bool(fs.exists(path))
                if source_path_exists:
                    content_summary = fs.getContentSummary(path)
                    source_total_size = int(content_summary.getLength())
                    source_file_count = int(content_summary.getFileCount())
            except Exception as e:
                # None here aborts the whole database, so say why.
                print("WARNING: filesystem probe for {{0}}.{{1}} at '{{2}}' failed ({{3}}). source_path_exists={{4}}".format(
                    src_db, tbl, loc, str(e)[:200], source_path_exists))

        file_format = "PARQUET"
        if input_format:
            if "parquet" in input_format.lower():
                file_format = "PARQUET"
            elif "orc" in input_format.lower():
                file_format = "ORC"
            elif "avro" in input_format.lower():
                file_format = "AVRO"
            elif "text" in input_format.lower():
                file_format = "TEXTFILE"

        row_count = COUNT_DEFAULT

        partition_cols_from_describe = []
        in_partition_section = False
        for row in desc_rows:
            col_name = (row.col_name or "").strip()
            if col_name == "# Partition Information":
                in_partition_section = True
                continue
            if in_partition_section and col_name == "# col_name":
                continue
            if in_partition_section and col_name.startswith("#"):
                break
            if in_partition_section and col_name:
                partition_cols_from_describe.append(col_name)

        partition_definition = len(partition_cols_from_describe) > 0
        partition_columns = ",".join(partition_cols_from_describe)

        metastore_partitions = []
        registered_partition_count = 0
        filtered_partitions = []
        partition_filter_active = False
        filtered_source_size = source_total_size
        filtered_file_count  = source_file_count
        full_row_count = row_count
        full_partition_count = 0
        try:
            parts_df = spark.sql(
                "SHOW PARTITIONS {{0}}.{{1}}".format(src_db, tbl)
            )
            metastore_partitions = [row.partition.strip() for row in parts_df.collect()]
            registered_partition_count = len(metastore_partitions)
        except Exception:
            pass

        # Apply partition filter
        full_partition_count = len(metastore_partitions)
        full_row_count = row_count

        if filter_expr and partition_definition and loc:
            fs_partitions = []
            target_depth = len(partition_cols_from_describe)

            def list_fs_partitions(base_path_str, current_depth, rel_prefix=""):
                if fs is None:
                    return
                try:
                    path = spark._jvm.org.apache.hadoop.fs.Path(base_path_str)
                    if not fs.exists(path):
                        return
                    statuses = fs.listStatus(path)
                    for status in statuses:
                        if status.isDirectory():
                            dir_name = status.getPath().getName()
                            if "=" not in dir_name:
                                continue  # skip non-partition dirs
                            rel = (rel_prefix + "/" + dir_name).lstrip("/").strip()
                            if current_depth == target_depth:
                                fs_partitions.append(rel)
                            else:
                                list_fs_partitions(
                                    base_path_str + "/" + dir_name,
                                    current_depth + 1,
                                    rel
                                )
                except Exception:
                    pass

            list_fs_partitions(loc, 1)

            # Apply filter against filesystem-discovered partitions
            filtered_partitions = apply_partition_filter(fs_partitions, filter_expr)
            partition_filter_active = bool(filter_expr) and len(filtered_partitions) < len(fs_partitions)

        else:
            filtered_partitions = metastore_partitions
            partition_filter_active = False

        # Edge case: filter expr given but table has no partition definition
        if filter_expr and not partition_definition:
            partition_filter_active = False
            filtered_partitions = metastore_partitions

        # Filtered size and file count
        partition_file_counts = {{}}
        if partition_filter_active and filtered_partitions and loc:
            filtered_source_size = 0
            filtered_file_count  = 0
            for part_str in filtered_partitions:
                try:
                    part_path = spark._jvm.org.apache.hadoop.fs.Path(loc + "/" + part_str)
                    if fs.exists(part_path):
                        cs = fs.getContentSummary(part_path)
                        part_size  = int(cs.getLength())
                        part_files = int(cs.getFileCount())
                    else:
                        part_size, part_files = 0, 0
                except Exception:
                    part_size, part_files = 0, 0
                partition_file_counts[part_str] = part_files
                filtered_source_size += part_size
                filtered_file_count  += part_files

        is_partitioned = partition_definition
        unregistered_partitions = partition_definition and registered_partition_count == 0

        # Use spark.table().schema instead of DESCRIBE to avoid Spark's
        # simpleString() truncation (default maxToStringFields=25) which
        # renders wide structs as "struct<f1:t1,...N more fields>" — a
        # literal string that is not valid DDL and causes PARSE_SYNTAX_ERROR
        # downstream in create_hive_tables.
        # simpleString() returns the full colon-separated Hive catalog
        # notation (e.g. struct<a:int,b:string>) and is available on all
        # PySpark versions. catalogString() is equivalent but was added to
        # the Python DataType API only in newer PySpark releases.
        # hive_type_to_spark_ddl() in create_hive_tables converts the
        # colon-separated notation to space-separated Spark SQL DDL.
        tbl_schema = spark.table("{{0}}.{{1}}".format(src_db, tbl)).schema
        schema = [
            {{"name": f.name, "type": f.dataType.simpleString()}}
            for f in tbl_schema.fields
            if f.name not in partition_cols_from_describe
        ]
        # Partition columns are excluded from `schema` above, so capture their
        # types separately (spark.table().schema DOES include partition columns
        # with their real Hive types). Order follows the DESCRIBE FORMATTED
        # partition section so the PARTITIONED BY clause is emitted in the
        # correct column order downstream. Without this, create_hive_tables
        # defaults every partition column to STRING (e.g. date -> string).
        schema_type_by_name = {{
            f.name: f.dataType.simpleString() for f in tbl_schema.fields
        }}
        partition_schema = [
            {{"name": pc, "type": schema_type_by_name.get(pc, "string")}}
            for pc in partition_cols_from_describe
        ]

        record = _default_metadata_record(tbl)
        record.update({{
            "source_location": loc or "",
            "file_format": file_format,
            "schema": schema,
            "partition_schema": partition_schema,
            "partitions": filtered_partitions,
            "partition_columns": partition_columns,
            "partition_count": len(metastore_partitions),
            "row_count": row_count,
            "is_partitioned": is_partitioned,
            "unregistered_partitions": unregistered_partitions,
            "table_type": table_type,
            "source_total_size_bytes": source_total_size,
            "serde_properties": serde_properties,
            "source_file_count": source_file_count,
            "filtered_partitions": filtered_partitions,
            "partition_filter_active": partition_filter_active,
            "filtered_row_count": row_count,
            "filtered_source_size_bytes": filtered_source_size,
            "filtered_file_count": filtered_file_count,
            "full_table_row_count": full_row_count,
            "full_table_partition_count": full_partition_count,
            "partition_file_counts": partition_file_counts,
            "source_path_exists": source_path_exists,
        }})
        return record

    except Exception as e:
        record = _default_metadata_record(tbl)
        record.update({{
            # Carried on failure too: this is what lets the driver tell an orphaned
            # metastore entry from an unrelated read failure.
            "source_location": loc or "",
            "source_path_exists": source_path_exists,
            "serde_properties": serde_properties,
            "filtered_partitions": filtered_partitions,
            "partition_filter_active": partition_filter_active,
            "filtered_row_count": row_count,
            "filtered_source_size_bytes": filtered_source_size,
            "filtered_file_count": filtered_file_count,
            "full_table_row_count": full_row_count,
            "full_table_partition_count": full_partition_count,
            "error": _root_cause(e),
            "error_type": "FAILED",
        }})
        return record

# Thread-safety: SparkSession.sql / spark.table / py4j FileSystem reads are
# documented thread-safe (Spark 2.0+). metadata.append is only called in the
# main thread as pool.map yields, so no lock is needed. pool.map preserves
# submission order and propagates exceptions — but discover_one_table catches
# everything and returns a FAILED record, so pool.map never raises.
# contextlib.closing adapts Py2's Pool (no __enter__/__exit__) to `with`.
with contextlib.closing(ThreadPool({per_table_parallelism})) as pool:
    for record in pool.map(discover_one_table, table_list):
        metadata.append(record)

print ("===JSON_START===")
sys.stdout.flush()
print (json.dumps(metadata))
sys.stdout.flush()
print ("===JSON_END===")
sys.stdout.flush()

spark.stop()
""".format(
            run_id=run_id,
            src_db=src_db,
            tokens_json_escaped=tokens_json.replace("'", "\\'"),
            exclude_tokens_json_escaped=exclude_tokens_json.replace("'", "\\'"),
            dest_db=dest_db,
            dest_bucket=dest_bucket,
            # Lands inside a double-quoted literal (`dest_endpoint = "..."`), so
            # escape backslashes first then double quotes. Empty string is fine.
            dest_endpoint_escaped=dest_endpoint.replace("\\", "\\\\").replace('"', '\\"'),
            dest_bucket_slug=dest_bucket_slug,
            filter_expr_escaped=partition_filter.replace("'", "\\'").replace(
                '"', '\\"'
            ),
            temp_dir=temp_dir,
            include_db_in_path=include_db_in_path,
            hive_scratch_dir=_hive_scratch_dir(config),
            metastore_retry_attempts=_int_setting(config, "metastore_retry_attempts", 4, 1, 10),
            metastore_retry_backoff_seconds=_int_setting(
                config, "metastore_retry_backoff_seconds", 15, 0, 300
            ),
            metastore_failure_retries=_int_setting(config, "metastore_failure_retries", 5, 0, 20),
            metastore_socket_timeout=_duration_setting(config, "metastore_socket_timeout", "600s"),
            per_table_parallelism=_int_setting(
                config, "discovery_per_table_parallelism", 8, 1, 64
            ),
            # Base64 so cached JSON (which may contain newlines, quotes, and
            # control chars like \\u0001 inside Spark exception strings or
            # TEXTFILE field delimiters) survives Python's string-literal
            # escape processing before it reaches json.loads. The base64
            # alphabet is pure ASCII with no characters special to Python
            # string literals, safe to drop into any quote style.
            cached_metadata_b64=base64.b64encode(
                cached_metadata_json.encode("utf-8")
            ).decode("ascii"),
        )

        script_path = f"{temp_dir}/discover_tables.py"
        sftp = client.open_sftp()
        with sftp.file(script_path, "w") as f:
            f.write(pyspark_script)
        local_utils = (
            Path(__file__).resolve().parent
            / "migrator_utils"
            / "migrations"
            / "partition_utils.py"
        )
        sftp.put(str(local_utils), f"{temp_dir}/partition_utils.py")
        sftp.close()

        # local[*] runs executors inside the driver JVM, so --driver-memory is the only heap knob.
        _drv_mem = str(config.get("edge_spark_driver_memory") or "").strip()
        _drv_flag = f" --driver-memory {shlex.quote(_drv_mem)}" if _drv_mem else ""

        _raw_master = _edge_spark_master(config)
        _master = shlex.quote(_raw_master)
        _queue_flag = _yarn_queue_flag(config, _raw_master)

        # Use pyspark < script.py instead of spark-submit
        cmd = f"""
cd {temp_dir}
pyspark --master {_master}{_drv_flag}{_queue_flag} < {script_path} 2>&1 | tee discovery_{run_id}_{src_db}_{dest_db}_{dest_bucket_slug}.log
"""
        _, stdout, stderr = client.exec_command(
            _login_shell(cmd, config.get("cluster_type", "MapR")),
            timeout=3600,
            get_pty=True,
        )
        output = stdout.read().decode()
        error_output = stderr.read().decode()
        exit_code = stdout.channel.recv_exit_status()

        logger.info("=== Spark Discovery Output ===")
        logger.info(output[-1000:])

        # client.exec_command(f"rm -rf {temp_dir}", timeout=60)

        if exit_code != 0:
            logger.error("=== Spark Discovery Errors ===")
            logger.error(error_output)
            raise Exception(
                f"Table discovery Spark job failed with exit code {exit_code}\n"
                f"Error: {error_output[:1000]}\n"
                f"Output: {output[-500:]}"
            )

        abort_at = output.find("===DISCOVERY_ABORT===")
        if abort_at != -1:
            reason = output[abort_at:].splitlines()[0]
            raise Exception(f"Table discovery for {src_db} aborted: {reason}")

        json_start = output.find("===JSON_START===")
        json_end = output.find("===JSON_END===")

        if json_start == -1 or json_end == -1:
            raise Exception(f"Could not find JSON markers in output: {output}")

        json_str = output[json_start + len("===JSON_START===") : json_end].strip()
        metadata = json.loads(json_str)

    if config.get("use_source_relative_path"):
        _apply_source_relative_paths(
            metadata, dest_bucket, config.get("source_path_strip_prefixes") or []
        )

    for t in metadata:
        if t.get("error_type") == "FAILED":
            t["error_type"] = _classify_discovery_error(
                t.get("error", ""), t.get("source_path_exists")
            )
        elif not t.get("error_type") and t.get("source_path_exists") is False:
            # An orphan only throws for converted Parquet; a TEXTFILE/Avro schema comes
            # from the catalog. Without this it reaches DistCp with 0 files and reports
            # EMPTY_SOURCE, which finalize_run counts as successful.
            t["error_type"] = _classify_discovery_error("", False)
            t["error"] = (
                f"Source data path does not exist: {t.get('source_location', '')}"
            )

    # Persist checkpoints for everything in a terminal non-FAILED state (success
    # and every SKIPPABLE_DISCOVERY_ERRORS variant — including the FAILED → *
    # reclassifications above, which are deterministic and worth caching).
    # Writes happen BEFORE the raise-on-failures gate below so an intermediate
    # retry can skip these on its next attempt. Already-cached identities are
    # skipped to avoid rewriting unchanged records.
    if checkpoint_prefix:
        to_checkpoint = {}
        for t in metadata:
            if t.get("error_type") == "FAILED":
                continue
            identity = _discovery_checkpoint_identity(t)
            if identity in cached_by_identity:
                continue
            to_checkpoint[identity] = t
        if to_checkpoint:
            try:
                _write_edge_discovery_checkpoints(
                    ssh,
                    to_checkpoint,
                    checkpoint_prefix,
                    checkpoint_s3_opts,
                    temp_dir,
                    config.get("cluster_type", "MapR"),
                )
                logger.info(
                    f"[Discovery] Persisted {len(to_checkpoint)} new checkpoint(s) "
                    f"to {checkpoint_prefix}"
                )
            except Exception as e:
                # A checkpoint write failure must never fail the task — the
                # metadata is already in memory and will be returned normally.
                logger.warning(
                    f"[Discovery] Could not persist checkpoints to "
                    f"{checkpoint_prefix}: {e}"
                )

    logger.info(
        f"Discovery complete for database '{src_db}': {len(metadata)} table(s) found"
    )
    for t in metadata:
        if "error" not in t:
            logger.info(
                f"  Discovered: {src_db}.{t['source_table']} | format={t['file_format']} | partitions={t['partition_count']} | rows={t['row_count'] if t['row_count'] is not None else 'not collected'} | size={t.get('source_total_size_bytes',0)/(1024**2):.1f} MB"
            )
        elif t.get("error_type") == "TABLE_NOT_FOUND":
            logger.warning(
                f"  Table not found on source: {src_db}.{t['source_table']} — will be skipped in downstream phases"
            )
        elif t.get("error_type") == "DATABASE_NOT_FOUND":
            logger.warning(
                f"  Source database not found: {src_db} (token='{t['source_table']}') — will be skipped in downstream phases"
            )
        elif t.get("error_type") == "SOURCE_PATH_NOT_FOUND":
            # error, not warning: the only line flagging an unmigrated table on an
            # otherwise green run.
            logger.error(
                f"  Source data path missing for {src_db}.{t['source_table']} — orphaned "
                f"metastore entry, will be skipped in downstream phases | "
                f"error={t.get('error', '')[:200]}"
            )
        elif t.get("error_type") == "DESTINATION_PATH_INVALID":
            logger.error(
                f"  Destination path problem for {src_db}.{t['source_table']} — "
                f"will be skipped in downstream phases | error={t.get('error', '')[:200]}"
            )
        elif t.get("error_type") == "TABLE_CORRUPTED":
            logger.error(
                f"  Table metadata corrupted for {src_db}.{t['source_table']} — the "
                f"table owner must repair it; will be skipped in downstream phases | "
                f"error={t.get('error', '')[:200]}"
            )
        elif t.get("error_type") == "SKIPPED_VIEW":
            logger.info(
                f"  Skipping view {src_db}.{t['source_table']} "
                f"(table_type={t.get('table_type', 'UNKNOWN')}) — views are not migrated"
            )
        else:
            # source_path_exists says why this was not skippable: True = data is
            # there, None = the probe could not answer.
            logger.error(
                f"  Discovery FAILED: {src_db}.{t['source_table']} "
                f"| source_path_exists={t.get('source_path_exists')} "
                f"| error={t.get('error','')[:800]}"
            )

    real_failures = [
        t for t in metadata
        if "error" in t and t.get("error_type") not in SKIPPABLE_DISCOVERY_ERRORS
    ]
    if real_failures:
        failed_count = len(real_failures)
        total_count = len(metadata)
        failed_names = ", ".join([t["source_table"] for t in real_failures[:3]])

        ti = context.get("ti")
        task_obj = context.get("task") or getattr(ti, "task", None)
        max_tries = (getattr(task_obj, "retries", 0) or 0) + 1
        is_final_attempt = ti is not None and (ti.try_number or 0) >= max_tries
        if not is_final_attempt:
            raise Exception(
                f"Discovery failed for {failed_count}/{total_count} table(s) in {src_db}: {failed_names}. "
            )
        logger.error(
            f"Final attempt: discovery failed for {failed_count}/{total_count} table(s) in {src_db}: "
            f"{', '.join(t['source_table'] for t in real_failures)}. "
            f"Continuing with remaining tables; failed tables will be recorded as FAILED."
        )
        for t in real_failures:
            t["error_type"] = "FAILED"

    return {
        "run_id": run_id,
        "source_database": src_db,
        "dest_database": dest_db,
        "dest_bucket": dest_bucket,
        "dest_endpoint": dest_endpoint,
        "tables": metadata,
    }


@task.pyspark(conn_id="spark_default")
def record_discovered_tables(discovery: dict, spark, **context) -> dict:
    """Record discovered tables in Iceberg tracking table."""

    if not isinstance(discovery, dict) or "tables" not in discovery:
        logger.warning(
            f"[record_discovered_tables] Skipping invalid/failed upstream input: {type(discovery)}"
        )
        return {}

    config = get_config()
    tracking_db = config["tracking_database"]
    run_id = discovery["run_id"]

    discovery_duration = discovery.get("_task_duration", 0.0)

    discovery_failed = []
    for t in discovery["tables"]:
        error_type = t.get("error_type")
        is_missing = error_type in SKIPPABLE_DISCOVERY_ERRORS
        is_failed = error_type == "FAILED"
        disc_status = (
            error_type if is_missing else "FAILED" if is_failed else "COMPLETED"
        )
        if is_failed:
            discovery_failed.append(t["source_table"])
            err_msg_escaped = sql_quote(t.get("error") or "", 2000)
            overall_status_insert = overall_status_update = "'FAILED'"
            error_msg_insert = error_msg_update = f"'{err_msg_escaped}'"
        elif is_missing:
            err_msg_escaped = sql_quote(_skippable_discovery_message(t), 2000)
            overall_status_insert = f"'{error_type}'"
            error_msg_insert = f"'{err_msg_escaped}'"
            overall_status_update = f"'{error_type}'"
            error_msg_update = f"'{err_msg_escaped}'"
        else:
            overall_status_insert = "NULL"
            error_msg_insert = "NULL"
            overall_status_update = "NULL"
            error_msg_update = "NULL"

        source_location_escaped = sql_quote(t.get("source_location") or "")

        parts = t.get("partitions", [])
        if isinstance(parts, str):
            parts = [p for p in parts.split(",") if p]

        schema_json = sql_quote(json.dumps(t.get("schema", [])))
        partition_schema_json = sql_quote(json.dumps(t.get("partition_schema", [])))
        parts_json = sql_quote(json.dumps(parts))
        table_type = t.get("table_type", "UNKNOWN")
        partition_filter_active = t.get("partition_filter_active", False)
        if partition_filter_active:
            tracking_row_count = t.get("filtered_row_count", 0)
            tracking_partition_count = len(t.get("filtered_partitions", []))
            tracking_size_bytes = t.get("filtered_source_size_bytes", 0)
            tracking_file_count = t.get("filtered_file_count", 0)
        else:
            tracking_row_count = t.get("row_count", 0)
            tracking_partition_count = t.get("partition_count", 0)
            tracking_size_bytes = t.get("source_total_size_bytes", 0)
            tracking_file_count = t.get("source_file_count", 0)

        full_table_row_count = t.get("full_table_row_count", t.get("row_count", 0))
        counts_present = tracking_row_count is not None and full_table_row_count is not None
        tracking_row_count = "NULL" if tracking_row_count is None else tracking_row_count
        full_table_row_count = (
            "NULL" if full_table_row_count is None else full_table_row_count
        )
        count_phase_sql = "post_copy" if config.get("source_count_enabled", True) else "skip"
        count_status_sql = "COLLECTED" if counts_present else "NOT_COLLECTED"
        full_table_partition_count = t.get(
            "full_table_partition_count", t.get("partition_count", 0)
        )
        partition_filter_val = sql_quote(t.get("partition_filter") or "")
        filtered_partition_count = (
            len(t.get("filtered_partitions", [])) if partition_filter_active else None
        )
        filtered_partition_count_sql = (
            str(filtered_partition_count)
            if filtered_partition_count is not None
            else "NULL"
        )

        pf_check_clause = _slice_clause(t.get("partition_filter"))

        existing = spark.sql(f"""
            SELECT COUNT(*) as cnt
            FROM {tracking_db}.migration_table_status
            WHERE run_id = '{run_id}'
              AND source_database = '{t['source_database']}'
              AND source_table = '{t['source_table']}'
              AND dest_database = '{t['dest_database']}'
              {pf_check_clause}
        """).collect()[0]["cnt"]

        if existing > 0:
            execute_with_iceberg_retry(
                spark,
                f"""
                UPDATE {tracking_db}.migration_table_status
                SET discovery_status = '{disc_status}',
                    discovery_completed_at = current_timestamp(),
                    discovery_duration_seconds = {discovery_duration},
                    source_location = '{source_location_escaped}',
                    file_format = '{t['file_format']}',
                    table_type = '{table_type}',
                    source_row_count = {tracking_row_count},
                    source_total_size_bytes = {tracking_size_bytes},
                    source_file_count = {tracking_file_count},
                    source_partition_count = {tracking_partition_count},
                    unregistered_partitions = {str(t.get('unregistered_partitions', False)).lower()},
                    partition_filter = '{partition_filter_val}',
                    filtered_partition_count = {filtered_partition_count_sql},
                    full_table_row_count = {full_table_row_count},
                    full_table_partition_count = {full_table_partition_count},
                    partition_schema_json = '{partition_schema_json}',
                    source_count_phase = '{count_phase_sql}',
                    source_count_status = '{count_status_sql}',
                    overall_status = {overall_status_update},
                    error_message = {error_msg_update},
                    updated_at = current_timestamp()
                WHERE run_id = '{run_id}'
                  AND source_database = '{t['source_database']}'
                  AND source_table = '{t['source_table']}'
                  AND dest_database = '{t['dest_database']}'
                  {pf_check_clause}
            """,
                task_label=f"record_discovered_tables:{t['source_table']}",
            )
        else:
            execute_with_iceberg_retry(
                spark,
                f"""
                INSERT INTO {tracking_db}.migration_table_status (
                    run_id, source_database, source_table, dest_database, dest_bucket,
                    dest_location, source_location, file_format,
                    partition_count, is_partitioned, schema_json, partitions_json,
                    partition_columns, table_type, source_row_count,
                    source_total_size_bytes, source_file_count,
                    source_partition_count, unregistered_partitions,
                    s3_total_size_bytes_before, s3_file_count_before,
                    s3_total_size_bytes_after, s3_file_count_after,
                    s3_bytes_transferred, s3_files_transferred,
                    file_size_match, file_count_match,
                    discovery_status, discovery_completed_at, discovery_duration_seconds,
                    distcp_status, distcp_started_at, distcp_completed_at, distcp_duration_seconds,
                    distcp_is_incremental, distcp_bytes_copied, distcp_files_copied,
                    distcp_mappers, distcp_bandwidth_mbps,
                    table_create_status, table_create_completed_at, table_create_duration_seconds,
                    table_already_existed,
                    validation_status, validation_completed_at, validation_duration_seconds,
                    dest_hive_row_count, dest_partition_count,
                    row_count_match, partition_count_match, schema_match,
                    schema_differences,
                    overall_status, error_message,
                    updated_at, partition_filter, filtered_partition_count, full_table_row_count, full_table_partition_count,
                    yarn_application_id,
                    partition_schema_json, partition_schema_match, partition_schema_differences,
                    empty_partition_names, source_count_phase, source_count_status, source_count_error
                ) VALUES (
                    '{run_id}', '{t['source_database']}', '{t['source_table']}',
                    '{t['dest_database']}', '{t['dest_bucket']}', '{t['s3_location']}',
                    '{source_location_escaped}', '{t['file_format']}',
                    {t.get('partition_count', 0)}, {str(t.get('is_partitioned', False)).lower()},
                    '{schema_json}', '{parts_json}', '{t.get('partition_columns', '')}',
                    '{table_type}', {tracking_row_count},
                    {tracking_size_bytes}, {tracking_file_count},
                    {tracking_partition_count}, {str(t.get('unregistered_partitions', False)).lower()},
                    NULL, NULL, NULL, NULL, NULL, NULL,
                    NULL, NULL,
                    '{disc_status}', current_timestamp(), {discovery_duration},
                    NULL, NULL, NULL, NULL,
                    NULL, NULL, NULL,
                    NULL, NULL,
                    NULL, NULL, NULL,
                    NULL,
                    NULL, NULL, NULL,
                    NULL, NULL,
                    NULL, NULL, NULL,
                    NULL,
                    {overall_status_insert}, {error_msg_insert},
                    current_timestamp(), '{partition_filter_val}', {filtered_partition_count_sql}, {full_table_row_count}, {full_table_partition_count},
                    NULL,
                    '{partition_schema_json}', NULL, NULL,
                    NULL, '{count_phase_sql}', '{count_status_sql}', NULL
                )
            """,
                task_label=f"record_discovered_tables:{t['source_table']}",
            )

    # Stamped here because the batch descriptors downstream must address their
    # group by map index: the reduce sequence they are built from omits map
    # indexes whose task instance died, so list position is not the index.
    return {
        **discovery,
        "tables": [t for t in discovery["tables"] if t.get("error_type") != "FAILED"],
        "_discovery_failed": discovery_failed,
        "_map_index": context["ti"].map_index,
    }


@task
def flatten_and_batch(discoveries, **context) -> list[dict]:
    """Re-key the copy stage from one task per group to one task per batch.

    Takes record_discovered_tables' per-group output and returns one lightweight
    descriptor per batch. Descriptors carry table *identities*, never table
    metadata: Airflow resolves a mapped argument by deserializing the whole
    upstream value and then indexing it, so a descriptor holding schemas and
    partition lists would make all 500+ tables' metadata land in every batch
    instance.

    Packing runs per group and never mixes source databases, because
    update_distcp_status and validate_destination_tables both read
    source_database at group level.
    """
    config = get_config()

    groups = []
    for d in discoveries:
        if not isinstance(d, dict) or "tables" not in d:
            logger.warning(
                f"[Batching] Skipping invalid/failed group discovery: {type(d)}"
            )
            continue
        if d.get("_map_index") is None:
            raise ValueError(
                "[Batching] a group discovery has no _map_index, so its batches "
                "could resolve to the wrong group. Redeploy the DAG so "
                "record_discovered_tables stamps it."
            )
        groups.append(d)

    if not groups:
        logger.warning("[Batching] no usable group discoveries — no batches planned")
        return []

    total_cost = sum(
        estimate_distcp_cost(t, config) for g in groups for t in g["tables"]
    )
    backstop = _DISTCP_EXECUTION_TIMEOUT.total_seconds()
    # Same precedence as the parse-time cap: Variable > env > default. Keeps
    # batch sizing in sync with the operator concurrency when a user tunes
    # migration_distcp_copy_max_concurrent from the Airflow UI.
    ti = context.get("ti")
    lanes = _var_or_env_int(
        "migration_distcp_copy_max_concurrent",
        "MIGRATION_DISTCP_COPY_MAX_CONCURRENT",
        3,
        dag_id=getattr(ti, "dag_id", None),
    )
    cap = resolve_batch_cap(total_cost, lanes, backstop)
    logger.info(f"[Batching] {distcp_batching_mode(cap, lanes, backstop, config)}")
    logger.info(
        f"[Batching] {sum(len(g['tables']) for g in groups)} table(s) in "
        f"{len(groups)} group(s), estimated {total_cost:.0f}s total, "
        f"cap {cap:.0f}s per batch"
    )

    bins = []
    for g in groups:
        for bin_cost, bin_tables in pack_tables_into_batches(g["tables"], cap, config):
            bins.append((bin_cost, g, bin_tables))
    bins.sort(key=lambda b: b[0], reverse=True)

    descriptors = []
    for batch_index, (bin_cost, g, bin_tables) in enumerate(bins):
        # The budget guards only against execution_timeout SIGKILLing the task,
        # which would discard the XCom before any FAILED row is written. It is
        # not scaled to the estimate: the cost model ignores YARN queueing and
        # SSH/scan overhead, so an estimate-sized budget ran out mid-batch and
        # skipped healthy tables. A stuck copy is caught per table by
        # _call_timeout_seconds instead.
        budget = _BATCH_BUDGET_FRACTION * backstop
        if bin_cost > budget:
            logger.warning(
                f"[Batching] batch {batch_index} estimates {bin_cost:.0f}s but "
                f"is budgeted {budget:.0f}s, the most that can fire before the "
                f"{backstop:.0f}s execution_timeout. It will need more than one "
                f"attempt; -update makes each retry resume where the last "
                f"stopped. Tables: {[t['source_table'] for t in bin_tables]}"
            )
        descriptors.append(
            {
                "group_map_index": g["_map_index"],
                "table_keys": [
                    [t["source_table"], t.get("partition_filter") or ""]
                    for t in bin_tables
                ],
                "batch_index": batch_index,
                "batch_cost_secs": bin_cost,
                "batch_budget_secs": budget,
                "run_id": g["run_id"],
                "source_database": g["source_database"],
            }
        )
        logger.info(
            f"[Batching] batch {batch_index}: {g['source_database']} "
            f"(group {g['_map_index']}), {len(bin_tables)} table(s), "
            f"est {bin_cost:.0f}s, budget {budget:.0f}s — "
            f"{[t['source_table'] for t in bin_tables]}"
        )

    return descriptors


@task
@track_duration
def run_distcp_ssh(
    batch: dict, cluster_setup: dict, source_task_id: str, **context
) -> dict:
    """Run DistCp via SSH for one batch of tables. Uses -update for incremental."""
    config = get_config()
    ssh = SSHHook(ssh_conn_id=config["ssh_conn_id"])

    if not isinstance(batch, dict) or "table_keys" not in batch:
        logger.warning(
            f"[run_distcp_ssh] Skipping invalid/failed upstream input: {type(batch)}"
        )
        return {}

    # The batch carries identities, not metadata, so the group's discovery is
    # read straight from its own XCom row: one row per batch instead of the
    # whole run's metadata materialized in every batch.
    group = context["ti"].xcom_pull(
        task_ids=source_task_id, map_indexes=batch["group_map_index"]
    )
    if not isinstance(group, dict) or "tables" not in group:
        raise ValueError(
            f"[run_distcp_ssh] batch {batch.get('batch_index')} could not read group "
            f"discovery at map index {batch['group_map_index']} from {source_task_id}"
        )
    if (group.get("run_id"), group.get("source_database")) != (
        batch.get("run_id"),
        batch.get("source_database"),
    ):
        raise ValueError(
            f"[run_distcp_ssh] group at map index {batch['group_map_index']} is "
            f"{group.get('source_database')}/{group.get('run_id')}, expected "
            f"{batch.get('source_database')}/{batch.get('run_id')} — refusing to copy "
            f"the wrong tables"
        )

    wanted = {(str(k[0]), str(k[1] or "")) for k in batch["table_keys"]}
    tables = [
        t
        for t in group["tables"]
        if (str(t.get("source_table")), str(t.get("partition_filter") or "")) in wanted
    ]
    if len(tables) != len(wanted):
        logger.warning(
            f"[run_distcp_ssh] batch {batch.get('batch_index')} matched "
            f"{len(tables)} of {len(wanted)} table key(s) in group "
            f"{group.get('source_database')} — unmatched tables will be marked "
            f"unprocessed by reconcile_unprocessed_tables"
        )

    discovery = {**group, "tables": tables}
    temp_dir = cluster_setup["temp_dir"]
    distcp_log_dir = cluster_setup.get("distcp_log_dir") or temp_dir
    preserve_delete = config.get("distcp_preserve_delete", True)
    # Once per task: every job of this task gets the same -m/-bandwidth, and the
    # pool is what keeps the budget's concurrency across runs.
    logger.info(
        f"[DistCp] Sizing mode: {distcp_sizing_mode(config)} | "
        f"pool={getattr(context.get('task'), 'pool', 'unknown')}"
    )
    jvm_opts = distcp_jvm_opts(config)
    metrics_timeout = int(config.get("distcp_s3_metrics_timeout_seconds") or 1800)
    # shlex.quote leaves a bare word like 'dynamic' untouched, so the default
    # command is byte-identical to the pre-branch hardcoded -strategy dynamic.
    strategy = shlex.quote(config["distcp_strategy"])
    crc_flag = " -skipcrccheck" if config.get("distcp_skip_crc", True) else ""
    client_java_opts = str(config.get("distcp_client_java_opts") or "").strip()
    client_opts_export = (
        f"export HADOOP_CLIENT_OPTS={shlex.quote(client_java_opts)}\n"
        if client_java_opts
        else ""
    )

    s3_opts = build_s3_opts(
        discovery["dest_bucket"], config, discovery.get("dest_endpoint", "")
    )
    checkpoint_location = normalize_s3(config["distcp_checkpoint_location"]).rstrip("/")
    checkpoint_prefix = _distcp_checkpoint_prefix(checkpoint_location, discovery)
    checkpoint_s3_opts = build_s3_opts(checkpoint_location, config)
    task_instance = context["ti"]
    try:
        attempt_number = int(task_instance.try_number)
    except (AttributeError, TypeError, ValueError):
        attempt_number = 1

    task_instance.xcom_push(
        key="return_value",
        value={**discovery, "distcp_results": [], "_partial": True},
    )

    previous_results = {}
    if attempt_number > 1:
        checkpoint_records = _read_edge_distcp_checkpoints(
            ssh,
            checkpoint_prefix,
            checkpoint_s3_opts,
            config.get("cluster_type", "MapR"),
        )
        for record in sorted(
            checkpoint_records,
            key=lambda item: int(item.get("distcp_attempt", 0)),
        ):
            previous_results[_distcp_checkpoint_identity(record)] = record

    def persist_checkpoint(result: dict) -> None:
        record = {
            **result,
            "run_id": discovery["run_id"],
            "distcp_attempt": attempt_number,
        }
        _write_edge_distcp_checkpoint(
            ssh,
            record,
            _distcp_checkpoint_path(checkpoint_prefix, record),
            checkpoint_s3_opts,
            temp_dir,
            config.get("cluster_type", "MapR"),
        )

    def mark_running(t: dict, started_at: str, mappers: int, bandwidth: int) -> None:
        persist_checkpoint(
            {
                "source_database": t["source_database"],
                "source_table": t["source_table"],
                "dest_database": t["dest_database"],
                "partition_filter": t.get("partition_filter"),
                "status": "RUNNING",
                "distcp_started_at": started_at,
                "mappers": mappers,
                "bandwidth_mbps": bandwidth,
            }
        )

    # Soft budget: stop starting new work rather than being killed mid-table by
    # execution_timeout, which would discard this batch's XCom and leave every
    # table it already copied with no tracking row.
    budget_secs = float(batch.get("batch_budget_secs") or 0)
    batch_started_at = time.monotonic()

    results = []
    for t in tables:
        previous_result = previous_results.get(_distcp_checkpoint_identity(t))
        if previous_result and previous_result.get("status") in (
            "COMPLETED",
            "EMPTY_SOURCE",
        ):
            resumed_result = dict(previous_result)
            resumed_result["resumed_from_attempt"] = previous_result.get(
                "distcp_attempt"
            )
            results.append(resumed_result)
            logger.info(
                f"[DistCp] Resuming {t['source_database']}.{t['source_table']} "
                f"from completed attempt {resumed_result['resumed_from_attempt']}"
            )
            continue

        if t.get("error_type") in SKIPPABLE_DISCOVERY_ERRORS:
            results.append(
                {
                    "source_database": t["source_database"],
                    "source_table": t["source_table"],
                    "dest_database": t["dest_database"],
                    "partition_filter": t.get("partition_filter"),
                    "status": t["error_type"],
                }
            )
            continue
        if t.get("error"):
            results.append(
                {
                    "source_database": t["source_database"],
                    "source_table": t["source_table"],
                    "dest_database": t["dest_database"],
                    "partition_filter": t.get("partition_filter"),
                    "status": "SKIPPED",
                }
            )
            continue

        if (
            t.get("partition_filter_active")
            and len(t.get("filtered_partitions", [])) == 0
        ):
            logger.warning(
                f"[DistCp] SKIPPED {t['source_database']}.{t['source_table']} — "
                f"partition_filter '{t.get('partition_filter')}' matched 0 partitions. "
                f"Full partition list: {t.get('partitions', [])[:20]}"
            )
            results.append(
                {
                    "source_database": t["source_database"],
                    "source_table": t["source_table"],
                    "dest_database": t["dest_database"],
                    "partition_filter": t.get("partition_filter"),
                    "status": "SKIPPED",
                    "error": f"partition_filter matched 0 partitions: {t.get('partition_filter')}",
                }
            )
            continue

        if budget_secs and (time.monotonic() - batch_started_at) >= budget_secs:
            logger.warning(
                f"[DistCp] SKIPPED {t['source_database']}.{t['source_table']} "
                f"(batch {batch.get('batch_index')}) — reason: batch budget of "
                f"{budget_secs:.0f}s exhausted after "
                f"{time.monotonic() - batch_started_at:.0f}s; starting it would "
                f"risk the {_DISTCP_EXECUTION_TIMEOUT.total_seconds():.0f}s "
                f"execution_timeout. Marked FAILED; the batch retry resumes it "
                f"with -update."
            )
            # FAILED (unlike SKIPPED above) is not in update_distcp_status's
            # skip-list, so this row is read by direct key indexing there —
            # it must carry the same full shape as the exception-catch block
            # below, not just the fields that look relevant at a glance.
            from datetime import datetime as _dt

            _skip_at = _dt.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            results.append(
                {
                    "source_database": t["source_database"],
                    "source_table": t["source_table"],
                    "dest_database": t["dest_database"],
                    "status": "FAILED",
                    "distcp_started_at": _skip_at,
                    "distcp_completed_at": _skip_at,
                    "distcp_duration_secs": 0.0,
                    "is_incremental": False,
                    "bytes_copied": 0,
                    "files_copied": 0,
                    "s3_total_size_bytes_before": 0,
                    "s3_file_count_before": 0,
                    "s3_total_size_bytes_after": 0,
                    "s3_file_count_after": 0,
                    "s3_bytes_transferred": 0,
                    "s3_files_transferred": 0,
                    "partition_filter_active": t.get("partition_filter_active", False),
                    "partitions_requested": (
                        len(t.get("filtered_partitions", []))
                        if t.get("partition_filter_active")
                        else None
                    ),
                    "empty_partitions": [],
                    "error": _BUDGET_EXHAUSTED_ERROR,
                    "yarn_application_id": None,
                    "yarn_application_ids": [],
                    "partition_filter": t.get("partition_filter"),
                }
            )
            continue

        elapsed = time.monotonic() - batch_started_at
        if budget_secs:
            remaining = budget_secs - elapsed
            deadline_epoch = int(time.time() + max(0.0, remaining))
        else:
            deadline_epoch = 0

        # Shared with estimate_distcp_cost so the plan cannot describe a copy
        # different from the one this loop runs.
        effective_size, effective_file_count = effective_source_metrics(t)

        mappers, bandwidth = distcp_job_size(config)
        table_estimate = estimate_distcp_cost(t, config)
        call_timeout = _call_timeout_seconds(table_estimate, config)
        logger.info(
            f"[DistCp] Sized {t['source_database']}.{t['source_table']}: "
            f"{mappers} mappers x {bandwidth} MB/s "
            f"(= {mappers * bandwidth} MB/s aggregate) for "
            f"{effective_size} bytes / {effective_file_count} files"
        )

        if effective_file_count == 0:
            logger.warning(
                f"[DistCp] EMPTY_SOURCE: {t['source_database']}.{t['source_table']} "
                f"has 0 source files (source_file_count={t.get('source_file_count', 0)}, "
                f"partition_filter_active={t.get('partition_filter_active', False)}). "
                f"Skipping DistCp — will create S3 prefix so downstream tasks can proceed."
            )
            from datetime import datetime as _dt

            distcp_started_at = _dt.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            mark_running(
                t,
                distcp_started_at,
                mappers,
                bandwidth,
            )

            (
                t.get("filtered_partitions", [])
                if t.get("partition_filter_active")
                else []
            )

            all_partitions = t.get("filtered_partitions", [])
            # One -mkdir with every path: FsShell tries them all and fails if any failed.
            prefixes = [f"{t['s3_location']}/{p}" for p in all_partitions] or [t['s3_location']]
            mkdir_cmds = f"hadoop fs{s3_opts} -mkdir -p " + " ".join(f"'{p}'" for p in prefixes)
            try:
                with ssh.get_conn() as client:
                    _, stdout, stderr = client.exec_command(
                        _login_shell(mkdir_cmds, config.get("cluster_type", "MapR")),
                        timeout=_ssh_read_timeout(call_timeout),
                    )
                    mkdir_out = stdout.read().decode(errors="replace")
                    mkdir_err = stderr.read().decode(errors="replace")
                    exit_code = stdout.channel.recv_exit_status()
                if exit_code == 0:
                    logger.info(f"[DistCp] Created S3 prefix: {t['s3_location']}")
                else:
                    logger.warning(
                        f"[DistCp] Could not create S3 prefix for {t['s3_location']} "
                        f"(exit {exit_code}): {(mkdir_err or mkdir_out).strip()[-500:]}"
                    )
            except Exception as _me:
                logger.warning(
                    f"[DistCp] Could not create S3 prefix for {t['s3_location']}: {_me}"
                )

            _end_dt = _dt.utcnow()
            distcp_completed_at = _end_dt.strftime("%Y-%m-%d %H:%M:%S")
            distcp_duration_secs = (
                _end_dt - _dt.strptime(distcp_started_at, "%Y-%m-%d %H:%M:%S")
            ).total_seconds()
            results.append(
                {
                    "source_database": t["source_database"],
                    "source_table": t["source_table"],
                    "dest_database": t["dest_database"],
                    "status": "EMPTY_SOURCE",
                    "distcp_started_at": distcp_started_at,
                    "distcp_duration_secs": distcp_duration_secs,
                    "distcp_completed_at": distcp_completed_at,
                    "mappers": mappers,
                    "bandwidth_mbps": bandwidth,
                    "is_incremental": False,
                    "bytes_copied": 0,
                    "files_copied": 0,
                    "s3_total_size_bytes_before": 0,
                    "s3_file_count_before": 0,
                    "s3_total_size_bytes_after": 0,
                    "s3_file_count_after": 0,
                    "s3_bytes_transferred": 0,
                    "s3_files_transferred": 0,
                    "partition_filter_active": t.get("partition_filter_active", False),
                    "partitions_requested": 0,
                    "error": None,
                    "yarn_application_id": None,
                    "yarn_application_ids": [],
                    "partition_filter": t.get("partition_filter"),
                }
            )
            persist_checkpoint(results[-1])
            continue

        src_db = t["source_database"]
        tbl = t["source_table"]
        dest_db_for_table = t["dest_database"]
        source_loc = t["source_location"]
        s3_loc = t["s3_location"]

        partition_filter_active = t.get("partition_filter_active", False)
        filtered_partitions = t.get("filtered_partitions", [])
        empty_partitions = []

        logger.info(f"[DistCp] Starting copy for {src_db}.{tbl}")
        logger.info(f"[DistCp]   Source : {source_loc}")
        logger.info(f"[DistCp]   Dest   : {s3_loc}")
        logger.info(f"[DistCp]   Mappers: {mappers} | Bandwidth: {bandwidth} MB/s")

        if partition_filter_active:
            logger.info(
                f"[DistCp]   Partition mode: "
                f"{'per-partition with delete preservation' if preserve_delete else 'path-list additive copy (delete disabled)'}"
            )

        skip_plan = None
        skip_existing_jobs = False
        if partition_filter_active and filtered_partitions:
            dest_part_paths_quoted = ' '.join(
                shlex.quote(f"{s3_loc}/{p}") for p in filtered_partitions
            )
            if preserve_delete:
                partition_file_counts = t.get("partition_file_counts", {})
                non_empty_partitions = [
                    p
                    for p in filtered_partitions
                    if partition_file_counts.get(p, 1) > 0
                ]
                empty_partitions = [
                    p
                    for p in filtered_partitions
                    if partition_file_counts.get(p, 1) == 0
                ]

                if empty_partitions:
                    logger.info(
                        f"[DistCp] {len(empty_partitions)} empty partition(s) in "
                        f"{src_db}.{tbl} will use mkdir instead of distcp: "
                        f"{empty_partitions[:5]}"
                    )

                partition_copy_pairs = [
                    (f"{source_loc}/{p}", f"{s3_loc}/{p}") for p in non_empty_partitions
                ]

                mkdir_calls = "\n".join(
                    f'hadoop fs{s3_opts} -mkdir -p "{s3_loc}/{p}" 2>/dev/null || true'
                    for p in empty_partitions
                )

                distcp_calls = ""
                for part_idx, (part_name, (src_part, dst_part)) in enumerate(
                    zip(non_empty_partitions, partition_copy_pairs, strict=True)
                ):
                    # Every partition job gets the same budget share as any other
                    # job. Its size is only apportioned for its own call timeout.
                    part_files = partition_file_counts.get(part_name, 0)
                    part_size = (
                        effective_size * part_files // effective_file_count
                        if part_files > 0 and effective_file_count > 0
                        else 0
                    )
                    part_mappers, part_bandwidth = mappers, bandwidth
                    # Debug, not info: a 200-partition table would flood the log.
                    logger.debug(
                        f"[DistCp]   Partition {part_name}: {part_mappers} mappers "
                        f"x {part_bandwidth} MB/s for {part_size} bytes / "
                        f"{part_files} files"
                    )
                    # Sized on this partition alone so one stuck partition dies on
                    # its own scale, not the whole table's.
                    part_timeout = _call_timeout_seconds(
                        estimate_distcp_cost(
                            {
                                **t,
                                "partition_filter_active": True,
                                "filtered_partitions": [part_name],
                                "filtered_file_count": part_files,
                                "filtered_source_size_bytes": part_size,
                                "partition_file_counts": {part_name: part_files},
                            },
                            config,
                        ),
                        config,
                    )
                    distcp_calls += f"""
echo "=== Copying partition: {src_part} -> {dst_part} ==="
if deadline_ok; then
run_distcp_with_retry {part_timeout} hadoop distcp{s3_opts}{jvm_opts} -update{crc_flag} -delete -m {part_mappers} -bandwidth {part_bandwidth} -strategy {strategy} \\
    -log {distcp_log_dir}/distcp_{tbl}_part{part_idx}.log \\
    "{src_part}" "{dst_part}"
else
echo "=== DEADLINE reached — skipping partition {part_name} ==="
DEADLINE_SKIPPED=$((DEADLINE_SKIPPED + 1))
fi
"""

                cmd = f"""set -e
{client_opts_export}

{_distcp_shell_prelude(s3_opts, deadline_epoch, elapsed, metrics_timeout)}
INCR=false
hadoop fs{s3_opts} -test -d {s3_loc} 2>/dev/null && INCR=true

DEST_PART_PATHS=({dest_part_paths_quoted})

sum_s3_metrics_over_paths() {{
    local fc=0 ts=0 pfc pts result
    for path in "$@"; do
        result=$(calculate_s3_metrics_hadoop "$path")
        pfc=$(echo "$result" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
        pts=$(echo "$result" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
        [ -z "$pfc" ] && pfc=0
        [ -z "$pts" ] && pts=0
        fc=$((fc + pfc))
        ts=$((ts + pts))
    done
    echo "S3_FILE_COUNT=$fc"
    echo "S3_TOTAL_SIZE=$ts"
}}

echo "=== Calculating S3 metrics BEFORE distcp (scoped to filtered partitions) ==="
S3_BEFORE=$(sum_s3_metrics_over_paths "${{DEST_PART_PATHS[@]}}")
S3_FILE_COUNT_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_BEFORE" ] && S3_FILE_COUNT_BEFORE=0
[ -z "$S3_TOTAL_SIZE_BEFORE" ] && S3_TOTAL_SIZE_BEFORE=0
echo "{_S3_BEFORE_MARKER} files=$S3_FILE_COUNT_BEFORE bytes=$S3_TOTAL_SIZE_BEFORE"

echo "=== Creating empty partition directories ==="
{mkdir_calls}

echo "=== Running distcp per-partition ==="
{distcp_calls}
echo "{_DISTCP_DONE_MARKER} exit=0 incremental=$INCR bytes=0 files=0 s3_files_before=$S3_FILE_COUNT_BEFORE s3_bytes_before=$S3_TOTAL_SIZE_BEFORE deadline_skipped=$DEADLINE_SKIPPED"

echo "=== Calculating S3 metrics AFTER distcp (scoped to filtered partitions) ==="
S3_AFTER=$(sum_s3_metrics_over_paths "${{DEST_PART_PATHS[@]}}")
S3_FILE_COUNT_AFTER=$(echo "$S3_AFTER" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_AFTER=$(echo "$S3_AFTER" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_AFTER" ] && S3_FILE_COUNT_AFTER=0
[ -z "$S3_TOTAL_SIZE_AFTER" ] && S3_TOTAL_SIZE_AFTER=0

S3_FILES_TRANSFERRED=$((S3_FILE_COUNT_AFTER - S3_FILE_COUNT_BEFORE))
S3_BYTES_TRANSFERRED=$((S3_TOTAL_SIZE_AFTER - S3_TOTAL_SIZE_BEFORE))

echo "===DISTCP_METRICS_START==="
echo "INCREMENTAL=$INCR"
echo "BYTES_COPIED=0"
echo "FILES_COPIED=0"
echo "S3_FILE_COUNT_BEFORE=$S3_FILE_COUNT_BEFORE"
echo "S3_TOTAL_SIZE_BEFORE=$S3_TOTAL_SIZE_BEFORE"
echo "S3_FILE_COUNT_AFTER=$S3_FILE_COUNT_AFTER"
echo "S3_TOTAL_SIZE_AFTER=$S3_TOTAL_SIZE_AFTER"
echo "S3_FILES_TRANSFERRED=$S3_FILES_TRANSFERRED"
echo "S3_BYTES_TRANSFERRED=$S3_BYTES_TRANSFERRED"
echo "DEADLINE_SKIPPED_PARTITIONS=$DEADLINE_SKIPPED"
echo "===DISTCP_METRICS_END==="
echo "PARTITIONS_REQUESTED={len(filtered_partitions)}"
exit 0
"""
            else:
                partition_file_counts = t.get("partition_file_counts", {})
                non_empty_partitions = [
                    p
                    for p in filtered_partitions
                    if partition_file_counts.get(p, 1) > 0
                ]
                empty_partitions = [
                    p
                    for p in filtered_partitions
                    if partition_file_counts.get(p, 1) == 0
                ]

                if empty_partitions:
                    logger.info(
                        f"[DistCp] {len(empty_partitions)} empty partition(s) in "
                        f"{src_db}.{tbl} will use mkdir instead of distcp: "
                        f"{empty_partitions[:5]}"
                    )

                mkdir_calls = "\n".join(
                    f'hadoop fs{s3_opts} -mkdir -p "{s3_loc}/{p}" 2>/dev/null || true'
                    for p in empty_partitions
                )
                pathlist_entries = "\n".join(
                    f"{source_loc}/{p}" for p in non_empty_partitions
                )

                cmd = f"""set -e
{client_opts_export}
{_distcp_shell_prelude(s3_opts, deadline_epoch, elapsed, metrics_timeout)}
INCR=false
hadoop fs{s3_opts} -test -d {s3_loc} 2>/dev/null && INCR=true
PATHLIST="{temp_dir}/distcp_{tbl}_sources.txt"

cat > "$PATHLIST" <<'EOF'
{pathlist_entries}
EOF

DEST_PART_PATHS=({dest_part_paths_quoted})

sum_s3_metrics_over_paths() {{
    local fc=0 ts=0 pfc pts result
    for path in "$@"; do
        result=$(calculate_s3_metrics_hadoop "$path")
        pfc=$(echo "$result" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
        pts=$(echo "$result" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
        [ -z "$pfc" ] && pfc=0
        [ -z "$pts" ] && pts=0
        fc=$((fc + pfc))
        ts=$((ts + pts))
    done
    echo "S3_FILE_COUNT=$fc"
    echo "S3_TOTAL_SIZE=$ts"
}}

echo "=== Calculating S3 metrics BEFORE distcp (scoped to filtered partitions) ==="
S3_BEFORE=$(sum_s3_metrics_over_paths "${{DEST_PART_PATHS[@]}}")
S3_FILE_COUNT_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_BEFORE" ] && S3_FILE_COUNT_BEFORE=0
[ -z "$S3_TOTAL_SIZE_BEFORE" ] && S3_TOTAL_SIZE_BEFORE=0
echo "{_S3_BEFORE_MARKER} files=$S3_FILE_COUNT_BEFORE bytes=$S3_TOTAL_SIZE_BEFORE"

echo "=== Creating empty partition directories ==="
{mkdir_calls}

echo "=== Running distcp using source path list (delete disabled) ==="
set +e
exec 3>&1
DISTCP_OUTPUT=$(run_distcp_with_retry {call_timeout} hadoop distcp{s3_opts}{jvm_opts} -update{crc_flag} -m {mappers} -bandwidth {bandwidth} -strategy {strategy} \\
    -log {distcp_log_dir}/distcp_{tbl}.log -f "$PATHLIST" "{s3_loc}" 2>&1 | while IFS= read -r _l || [ -n "$_l" ]; do printf '%s\\n' "$_l" >&3; printf '%s\\n' "$_l"; done; exit ${{PIPESTATUS[0]}})
DISTCP_EXIT=$?
exec 3>&-
set -e
rm -f "$PATHLIST"

BYTES_COPIED=$(echo "$DISTCP_OUTPUT" | grep -i "Bytes Copied" | grep -oE '[0-9,]+' | tail -1 | tr -d ',')
FILES_COPIED=$(echo "$DISTCP_OUTPUT" | grep -iE "Files Copied|Number of files copied" | grep -oE '[0-9,]+' | tail -1 | tr -d ',')
[ -z "$BYTES_COPIED" ] && BYTES_COPIED=0
[ -z "$FILES_COPIED" ] && FILES_COPIED=0
echo "{_DISTCP_DONE_MARKER} exit=$DISTCP_EXIT incremental=$INCR bytes=$BYTES_COPIED files=$FILES_COPIED s3_files_before=$S3_FILE_COUNT_BEFORE s3_bytes_before=$S3_TOTAL_SIZE_BEFORE deadline_skipped=0"

echo "=== Calculating S3 metrics AFTER distcp (scoped to filtered partitions) ==="
S3_AFTER=$(sum_s3_metrics_over_paths "${{DEST_PART_PATHS[@]}}")
S3_FILE_COUNT_AFTER=$(echo "$S3_AFTER" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_AFTER=$(echo "$S3_AFTER" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_AFTER" ] && S3_FILE_COUNT_AFTER=0
[ -z "$S3_TOTAL_SIZE_AFTER" ] && S3_TOTAL_SIZE_AFTER=0

S3_FILES_TRANSFERRED=$((S3_FILE_COUNT_AFTER - S3_FILE_COUNT_BEFORE))
S3_BYTES_TRANSFERRED=$((S3_TOTAL_SIZE_AFTER - S3_TOTAL_SIZE_BEFORE))

echo "===DISTCP_METRICS_START==="
echo "INCREMENTAL=$INCR"
echo "BYTES_COPIED=$BYTES_COPIED"
echo "FILES_COPIED=$FILES_COPIED"
echo "S3_FILE_COUNT_BEFORE=$S3_FILE_COUNT_BEFORE"
echo "S3_TOTAL_SIZE_BEFORE=$S3_TOTAL_SIZE_BEFORE"
echo "S3_FILE_COUNT_AFTER=$S3_FILE_COUNT_AFTER"
echo "S3_TOTAL_SIZE_AFTER=$S3_TOTAL_SIZE_AFTER"
echo "S3_FILES_TRANSFERRED=$S3_FILES_TRANSFERRED"
echo "S3_BYTES_TRANSFERRED=$S3_BYTES_TRANSFERRED"
echo "===DISTCP_METRICS_END==="
echo "PARTITIONS_REQUESTED={len(filtered_partitions)}"

[ "$DISTCP_EXIT" -ne 0 ] && exit $DISTCP_EXIT
exit 0
"""
        else:
            skip_plan = None
            if config.get("distcp_skip_existing_partitions"):
                skip_plan = _skip_existing_plan(
                    ssh, config, source_loc, s3_loc, s3_opts, metrics_timeout, f"{src_db}.{tbl}"
                )
            max_skip_jobs = int(config.get("distcp_skip_existing_max_partition_jobs") or 25)
            if skip_plan is not None and skip_plan["pending"] and (
                "" in skip_plan["pending"] or len(skip_plan["pending"]) > max_skip_jobs
            ):
                logger.info(
                    f"[SkipExisting] {src_db}.{tbl}: {len(skip_plan['pending'])} director(ies) to copy "
                    f"(limit {max_skip_jobs}, or files at the table root); one whole-table copy instead"
                )
                skip_plan = None
        if skip_plan is not None:
            skip_existing_jobs = True
            skip_calls = ""
            for job_idx, rel in enumerate(skip_plan["pending"]):
                job_timeout = _call_timeout_seconds(
                    estimate_distcp_cost(
                        {
                            **t,
                            "partition_filter_active": True,
                            "filtered_partitions": [rel],
                            "filtered_file_count": skip_plan["pending_files"][rel],
                            "filtered_source_size_bytes": skip_plan["pending_bytes"][rel],
                            "partition_file_counts": {rel: skip_plan["pending_files"][rel]},
                        },
                        config,
                    ),
                    config,
                )
                src_dir = shlex.quote(f"{source_loc}/{rel}")
                dst_dir = shlex.quote(f"{s3_loc}/{rel}")
                skip_calls += f"""
echo "=== Copying partition: {src_dir} -> {dst_dir} ==="
if deadline_ok; then
run_distcp_with_retry {job_timeout} hadoop distcp{s3_opts}{jvm_opts} -update{crc_flag} -delete -m {mappers} -bandwidth {bandwidth} -strategy {strategy} \\
    -log {distcp_log_dir}/distcp_{tbl}_skip{job_idx}.log \\
    {src_dir} {dst_dir}
else
echo "=== DEADLINE reached — skipping partition {shlex.quote(rel)} ==="
DEADLINE_SKIPPED=$((DEADLINE_SKIPPED + 1))
fi
"""
            cmd = f"""set -e
{client_opts_export}
{_distcp_shell_prelude(s3_opts, deadline_epoch, elapsed, metrics_timeout)}
INCR=true

echo "=== Calculating S3 metrics BEFORE distcp ==="
S3_BEFORE=$(calculate_s3_metrics_hadoop "{s3_loc}")
S3_FILE_COUNT_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_BEFORE" ] && S3_FILE_COUNT_BEFORE=0
[ -z "$S3_TOTAL_SIZE_BEFORE" ] && S3_TOTAL_SIZE_BEFORE=0
echo "{_S3_BEFORE_MARKER} files=$S3_FILE_COUNT_BEFORE bytes=$S3_TOTAL_SIZE_BEFORE"

echo "=== Skip-existing: {skip_plan["skipped"]}/{skip_plan["source_dirs"]} director(ies) already in S3, copying {len(skip_plan["pending"])} ==="
echo "=== Running distcp per-directory (skip-existing) ==="
{skip_calls}
echo "{_DISTCP_DONE_MARKER} exit=0 incremental=$INCR bytes=0 files=0 s3_files_before=$S3_FILE_COUNT_BEFORE s3_bytes_before=$S3_TOTAL_SIZE_BEFORE deadline_skipped=$DEADLINE_SKIPPED"

echo "=== Calculating S3 metrics AFTER distcp ==="
S3_AFTER=$(calculate_s3_metrics_hadoop "{s3_loc}")
S3_FILE_COUNT_AFTER=$(echo "$S3_AFTER" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_AFTER=$(echo "$S3_AFTER" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_AFTER" ] && S3_FILE_COUNT_AFTER=0
[ -z "$S3_TOTAL_SIZE_AFTER" ] && S3_TOTAL_SIZE_AFTER=0

S3_FILES_TRANSFERRED=$((S3_FILE_COUNT_AFTER - S3_FILE_COUNT_BEFORE))
S3_BYTES_TRANSFERRED=$((S3_TOTAL_SIZE_AFTER - S3_TOTAL_SIZE_BEFORE))

echo "===DISTCP_METRICS_START==="
echo "INCREMENTAL=$INCR"
echo "BYTES_COPIED=0"
echo "FILES_COPIED=0"
echo "S3_FILE_COUNT_BEFORE=$S3_FILE_COUNT_BEFORE"
echo "S3_TOTAL_SIZE_BEFORE=$S3_TOTAL_SIZE_BEFORE"
echo "S3_FILE_COUNT_AFTER=$S3_FILE_COUNT_AFTER"
echo "S3_TOTAL_SIZE_AFTER=$S3_TOTAL_SIZE_AFTER"
echo "S3_FILES_TRANSFERRED=$S3_FILES_TRANSFERRED"
echo "S3_BYTES_TRANSFERRED=$S3_BYTES_TRANSFERRED"
echo "DEADLINE_SKIPPED_PARTITIONS=$DEADLINE_SKIPPED"
echo "===DISTCP_METRICS_END==="
exit 0
"""
        elif not (partition_filter_active and filtered_partitions):
            cmd = f"""set -e
{client_opts_export}
{_distcp_shell_prelude(s3_opts, deadline_epoch, elapsed, metrics_timeout)}
INCR=false
hadoop fs{s3_opts} -test -d {s3_loc} 2>/dev/null && INCR=true

echo "=== Calculating S3 metrics BEFORE distcp ==="
S3_BEFORE=$(calculate_s3_metrics_hadoop "{s3_loc}")
S3_FILE_COUNT_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_BEFORE=$(echo "$S3_BEFORE" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_BEFORE" ] && S3_FILE_COUNT_BEFORE=0
[ -z "$S3_TOTAL_SIZE_BEFORE" ] && S3_TOTAL_SIZE_BEFORE=0
echo "{_S3_BEFORE_MARKER} files=$S3_FILE_COUNT_BEFORE bytes=$S3_TOTAL_SIZE_BEFORE"

echo "=== Running distcp ==="
set +e
exec 3>&1
DISTCP_OUTPUT=$(run_distcp_with_retry {call_timeout} hadoop distcp{s3_opts}{jvm_opts} -update{crc_flag} -delete -m {mappers} -bandwidth {bandwidth} -strategy {strategy} \\
    -log {distcp_log_dir}/distcp_{tbl}.log "{source_loc}" "{s3_loc}" 2>&1 | while IFS= read -r _l || [ -n "$_l" ]; do printf '%s\\n' "$_l" >&3; printf '%s\\n' "$_l"; done; exit ${{PIPESTATUS[0]}})
DISTCP_EXIT=$?
exec 3>&-
set -e

BYTES_COPIED=$(echo "$DISTCP_OUTPUT" | grep -i "Bytes Copied" | grep -oE '[0-9,]+' | tail -1 | tr -d ',')
FILES_COPIED=$(echo "$DISTCP_OUTPUT" | grep -iE "Files Copied|Number of files copied" | grep -oE '[0-9,]+' | tail -1 | tr -d ',')
[ -z "$BYTES_COPIED" ] && BYTES_COPIED=0
[ -z "$FILES_COPIED" ] && FILES_COPIED=0
echo "{_DISTCP_DONE_MARKER} exit=$DISTCP_EXIT incremental=$INCR bytes=$BYTES_COPIED files=$FILES_COPIED s3_files_before=$S3_FILE_COUNT_BEFORE s3_bytes_before=$S3_TOTAL_SIZE_BEFORE deadline_skipped=0"

echo "=== Calculating S3 metrics AFTER distcp ==="
S3_AFTER=$(calculate_s3_metrics_hadoop "{s3_loc}")
S3_FILE_COUNT_AFTER=$(echo "$S3_AFTER" | grep "^S3_FILE_COUNT=" | cut -d'=' -f2)
S3_TOTAL_SIZE_AFTER=$(echo "$S3_AFTER" | grep "^S3_TOTAL_SIZE=" | cut -d'=' -f2)
[ -z "$S3_FILE_COUNT_AFTER" ] && S3_FILE_COUNT_AFTER=0
[ -z "$S3_TOTAL_SIZE_AFTER" ] && S3_TOTAL_SIZE_AFTER=0

S3_FILES_TRANSFERRED=$((S3_FILE_COUNT_AFTER - S3_FILE_COUNT_BEFORE))
S3_BYTES_TRANSFERRED=$((S3_TOTAL_SIZE_AFTER - S3_TOTAL_SIZE_BEFORE))

echo "===DISTCP_METRICS_START==="
echo "INCREMENTAL=$INCR"
echo "BYTES_COPIED=$BYTES_COPIED"
echo "FILES_COPIED=$FILES_COPIED"
echo "S3_FILE_COUNT_BEFORE=$S3_FILE_COUNT_BEFORE"
echo "S3_TOTAL_SIZE_BEFORE=$S3_TOTAL_SIZE_BEFORE"
echo "S3_FILE_COUNT_AFTER=$S3_FILE_COUNT_AFTER"
echo "S3_TOTAL_SIZE_AFTER=$S3_TOTAL_SIZE_AFTER"
echo "S3_FILES_TRANSFERRED=$S3_FILES_TRANSFERRED"
echo "S3_BYTES_TRANSFERRED=$S3_BYTES_TRANSFERRED"
echo "===DISTCP_METRICS_END==="

[ "$DISTCP_EXIT" -ne 0 ] && exit $DISTCP_EXIT
exit 0
"""
        from datetime import datetime as _dt

        distcp_started_at = _dt.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        mark_running(
            t,
            distcp_started_at,
            mappers,
            bandwidth,
        )
        try:
            yarn_application_ids = []
            yarn_application_id = None
            with ssh.get_conn() as client:
                _enable_ssh_keepalive(client, config)
                _, stdout, stderr = client.exec_command(
                    _login_shell(cmd, config.get("cluster_type", "MapR")),
                    timeout=_ssh_read_timeout(call_timeout),
                    get_pty=True,
                )
                output = stdout.read().decode()
                error_output = stderr.read().decode()
                exit_code = stdout.channel.recv_exit_status()

                logger.info(f"=== DistCp for {src_db}.{tbl} (FULL output) ===")
                logger.info(output)
                if error_output.strip():
                    logger.info(f"=== DistCp for {src_db}.{tbl} (FULL stderr) ===")
                    logger.info(error_output)

                combined_output = output + "\n" + error_output

                # Extract all YARN application IDs (ordered)
                yarn_application_ids = re.findall(
                    r"application_\d+_\d+", combined_output
                )

                # Deduplicate while preserving order
                yarn_application_ids = list(dict.fromkeys(yarn_application_ids))

                # Last app ID
                yarn_application_id = (
                    yarn_application_ids[-1] if yarn_application_ids else None
                )

                if yarn_application_ids:
                    logger.info(
                        f"[DistCp] YARN Application IDs for {src_db}.{tbl}: {yarn_application_ids}"
                    )
                    logger.info(
                        f"[DistCp] Last YARN Application ID for {src_db}.{tbl}: {yarn_application_id}"
                    )
                else:
                    logger.warning(
                        f"[DistCp] No YARN Application ID found for {src_db}.{tbl}"
                    )
                is_incr = False
                bytes_copied = 0
                files_copied = 0
                s3_size_before = 0
                s3_files_before = 0
                s3_size_after = 0
                s3_files_after = 0
                s3_bytes_transferred = 0
                s3_files_transferred = 0
                deadline_skipped = 0

                m_start = output.find("===DISTCP_METRICS_START===")
                m_end = output.find("===DISTCP_METRICS_END===")
                if m_start != -1 and m_end != -1:
                    metrics = {
                        "INCREMENTAL": "false",
                        "BYTES_COPIED": 0,
                        "FILES_COPIED": 0,
                        "S3_FILE_COUNT_BEFORE": 0,
                        "S3_TOTAL_SIZE_BEFORE": 0,
                        "S3_FILE_COUNT_AFTER": 0,
                        "S3_TOTAL_SIZE_AFTER": 0,
                        "S3_FILES_TRANSFERRED": 0,
                        "S3_BYTES_TRANSFERRED": 0,
                        "DEADLINE_SKIPPED_PARTITIONS": 0,
                    }
                    metrics_block = output[
                        m_start + len("===DISTCP_METRICS_START===") : m_end
                    ]
                    for line in metrics_block.splitlines():
                        line = line.strip()
                        if "=" not in line:
                            continue
                        key, _, val = line.partition("=")
                        key = key.strip()
                        if key not in metrics:
                            continue
                        val = val.strip()
                        if key == "INCREMENTAL":
                            metrics[key] = val
                        else:
                            try:
                                metrics[key] = int(val or 0)
                            except ValueError:
                                logger.warning(
                                    f"[DistCp] Could not parse metric '{key}={val}' for {src_db}.{tbl}"
                                )
                    is_incr = metrics["INCREMENTAL"].lower() == "true"
                    bytes_copied = metrics["BYTES_COPIED"]
                    files_copied = metrics["FILES_COPIED"]
                    s3_size_before = metrics["S3_TOTAL_SIZE_BEFORE"]
                    s3_files_before = metrics["S3_FILE_COUNT_BEFORE"]
                    s3_size_after = metrics["S3_TOTAL_SIZE_AFTER"]
                    s3_files_after = metrics["S3_FILE_COUNT_AFTER"]
                    s3_bytes_transferred = metrics["S3_BYTES_TRANSFERRED"]
                    s3_files_transferred = metrics["S3_FILES_TRANSFERRED"]
                    deadline_skipped = metrics["DEADLINE_SKIPPED_PARTITIONS"]
                else:
                    logger.warning(
                        f"[DistCp] Metrics block not found in output for {src_db}.{tbl} — all metrics will be 0"
                    )
                    if exit_code == -1:
                        per_partition_copy = skip_existing_jobs or bool(
                            partition_filter_active and filtered_partitions and preserve_delete
                        )
                        recovered = _recover_dropped_distcp(
                            ssh,
                            config,
                            output,
                            yarn_application_ids,
                            single_job=not per_partition_copy,
                            s3_opts=s3_opts,
                            locations=(
                                [f"{s3_loc}/{p}" for p in filtered_partitions]
                                if partition_filter_active and filtered_partitions
                                else [s3_loc]
                            ),
                            metrics_timeout=metrics_timeout,
                            max_wait_secs=min(
                                call_timeout,
                                _DISTCP_EXECUTION_TIMEOUT.total_seconds()
                                - (time.monotonic() - batch_started_at)
                                - _SSH_READ_SLACK_SECONDS,
                            ),
                            label=f"{src_db}.{tbl}",
                        )
                        if recovered is not None:
                            is_incr = recovered["is_incremental"]
                            bytes_copied = recovered["bytes_copied"]
                            files_copied = recovered["files_copied"]
                            s3_size_before = recovered["s3_size_before"]
                            s3_files_before = recovered["s3_files_before"]
                            s3_size_after = recovered["s3_size_after"]
                            s3_files_after = recovered["s3_files_after"]
                            s3_bytes_transferred = recovered["s3_bytes_transferred"]
                            s3_files_transferred = recovered["s3_files_transferred"]
                            deadline_skipped = recovered["deadline_skipped"]
                            exit_code = 0

                if exit_code != 0:
                    # get_pty=True merges stderr into stdout, so stderr is usually empty.
                    failure_detail = error_output[:1000] or output[-1000:]
                    if exit_code == -1:
                        failure_detail = (
                            "SSH channel closed without an exit status (session dropped or "
                            "remote process killed)\n" + failure_detail
                        )
                    logger.error(f"=== DistCp Error for {src_db}.{tbl} ===")
                    logger.error(failure_detail)
                    if exit_code == 124 or "TIMED OUT" in combined_output:
                        _kill_yarn_apps(
                            ssh, yarn_application_ids, config, f"{src_db}.{tbl}"
                        )
                        raise Exception(
                            f"DistCp timed out for {src_db}.{tbl} after "
                            f"{call_timeout}s (estimate was {table_estimate:.0f}s)"
                        )
                    raise Exception(
                        f"DistCp failed for {src_db}.{tbl} with exit code {exit_code}\n"
                        f"Error: {failure_detail}"
                    )
                _end_dt = _dt.utcnow()
                distcp_completed_at = _end_dt.strftime("%Y-%m-%d %H:%M:%S")
                distcp_duration_secs = (
                    _end_dt - _dt.strptime(distcp_started_at, "%Y-%m-%d %H:%M:%S")
                ).total_seconds()
                logger.info(
                    f"[DistCp] cost estimate {table_estimate:.0f}s vs actual "
                    f"{distcp_duration_secs:.0f}s for {src_db}.{tbl}"
                )
                # The per-partition script exits 0 even when the in-shell
                # deadline skipped partitions, so exit code alone would record
                # an incomplete copy as COMPLETED. FAILED is what raises after
                # the XCom push and earns the batch an Airflow retry, where
                # -update makes the partitions already copied near-free.
                if deadline_skipped:
                    logger.warning(
                        f"[DistCp] PARTIAL: {src_db}.{tbl} — the batch deadline "
                        f"skipped {deadline_skipped} partition(s); recording FAILED "
                        f"so the retry can finish the copy"
                    )
                else:
                    logger.info(
                        f"[DistCp] COMPLETED: {src_db}.{tbl} | incremental={is_incr} | bytes_copied={bytes_copied} | files_copied={files_copied}"
                    )

                results.append(
                    {
                        "source_database": src_db,
                        "source_table": tbl,
                        "dest_database": dest_db_for_table,
                        "status": "FAILED" if deadline_skipped else "COMPLETED",
                        "distcp_started_at": distcp_started_at,
                        "distcp_duration_secs": distcp_duration_secs,
                        "distcp_completed_at": distcp_completed_at,
                        "mappers": mappers,
                        "bandwidth_mbps": bandwidth,
                        "is_incremental": is_incr,
                        "bytes_copied": bytes_copied,
                        "files_copied": files_copied,
                        "s3_total_size_bytes_before": s3_size_before,
                        "s3_file_count_before": s3_files_before,
                        "s3_total_size_bytes_after": s3_size_after,
                        "s3_file_count_after": s3_files_after,
                        "s3_bytes_transferred": s3_bytes_transferred,
                        "s3_files_transferred": s3_files_transferred,
                        "partition_filter_active": partition_filter_active,
                        "partitions_requested": (
                            len(filtered_partitions)
                            if partition_filter_active
                            else None
                        ),
                        "empty_partitions": empty_partitions,
                        "error": _BUDGET_PARTIAL_ERROR if deadline_skipped else None,
                        "yarn_application_id": yarn_application_id,
                        "yarn_application_ids": yarn_application_ids,
                        "partition_filter": t.get("partition_filter"),
                    }
                )
        except Exception as e:
            error_msg = f"DistCp failed for {src_db}.{tbl}: {str(e)[:2000]}"
            _fail_dt = _dt.utcnow()
            results.append(
                {
                    "source_database": src_db,
                    "source_table": tbl,
                    "dest_database": dest_db_for_table,
                    "status": "FAILED",
                    "distcp_started_at": distcp_started_at,
                    "distcp_completed_at": _fail_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "distcp_duration_secs": (
                        _fail_dt - _dt.strptime(distcp_started_at, "%Y-%m-%d %H:%M:%S")
                    ).total_seconds(),
                    "mappers": mappers,
                    "bandwidth_mbps": bandwidth,
                    "is_incremental": False,
                    "bytes_copied": 0,
                    "files_copied": 0,
                    "s3_total_size_bytes_before": 0,
                    "s3_file_count_before": 0,
                    "s3_total_size_bytes_after": 0,
                    "s3_file_count_after": 0,
                    "s3_bytes_transferred": 0,
                    "s3_files_transferred": 0,
                    "partition_filter_active": partition_filter_active,
                    "partitions_requested": (
                        len(filtered_partitions) if partition_filter_active else None
                    ),
                    "empty_partitions": empty_partitions,
                    "error": str(e)[:2000],
                    "yarn_application_id": yarn_application_id,
                    "yarn_application_ids": yarn_application_ids,
                    "partition_filter": t.get("partition_filter"),
                }
            )
            logger.error(f"ERROR: {error_msg}")
            persist_checkpoint(results[-1])
        else:
            persist_checkpoint(results[-1])

    failed_tables = [r for r in results if r["status"] == "FAILED"]
    has_failures = len(failed_tables) > 0

    result_dict = {
        **discovery,
        "distcp_results": results,
        "yarn_application_ids": list(
            dict.fromkeys(
                app_id
                for r in results
                for app_id in (r.get("yarn_application_ids") or [])
            )
        ),
        "_has_failures": has_failures,
        "_failure_summary": (
            f"S3 copy failed for {len(failed_tables)}/{len(results)} table(s)"
            if has_failures
            else None
        ),
    }

    context["ti"].xcom_push(key="return_value", value=result_dict)

    if has_failures:
        raise Exception(
            f"DistCp failed — {result_dict['_failure_summary']}. Per-table errors in tracking."
        )

    return result_dict


@task.pyspark(conn_id="spark_default")
def update_distcp_status(distcp_result: dict, spark) -> dict:
    """Update Iceberg tracking with DistCp results."""

    if not isinstance(distcp_result, dict) or "run_id" not in distcp_result:
        logger.warning(
            f"[update_distcp_status] Skipping invalid input: {type(distcp_result)}"
        )
        return {}

    config = get_config()
    tracking_db = config["tracking_database"]
    run_id = distcp_result["run_id"]
    src_db = distcp_result["source_database"]
    checkpoint_prefix = _distcp_checkpoint_prefix(
        normalize_s3(config["distcp_checkpoint_location"]).rstrip("/"),
        distcp_result,
    )
    checkpoint_records = _read_spark_distcp_checkpoints(spark, checkpoint_prefix)
    merged_results = {
        _distcp_checkpoint_identity(result): result
        for result in distcp_result.get("distcp_results", [])
    }
    latest_attempts = {
        identity: int(result.get("distcp_attempt", 0))
        for identity, result in merged_results.items()
    }
    for record in checkpoint_records:
        identity = _distcp_checkpoint_identity(record)
        attempt = int(record.get("distcp_attempt", 0))
        if record.get("status") == "RUNNING":
            completed_at = datetime.utcnow()
            started_at = record.get("distcp_started_at") or completed_at.strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            try:
                duration = (
                    completed_at - datetime.strptime(started_at, "%Y-%m-%d %H:%M:%S")
                ).total_seconds()
            except ValueError:
                duration = 0.0
            record = {
                **record,
                "status": "FAILED",
                "distcp_started_at": started_at,
                "distcp_completed_at": completed_at.strftime("%Y-%m-%d %H:%M:%S"),
                "distcp_duration_secs": duration,
                "is_incremental": record.get("is_incremental", False),
                "bytes_copied": record.get("bytes_copied", 0),
                "files_copied": record.get("files_copied", 0),
                "s3_total_size_bytes_before": record.get("s3_total_size_bytes_before", 0),
                "s3_file_count_before": record.get("s3_file_count_before", 0),
                "s3_total_size_bytes_after": record.get("s3_total_size_bytes_after", 0),
                "s3_file_count_after": record.get("s3_file_count_after", 0),
                "s3_bytes_transferred": record.get("s3_bytes_transferred", 0),
                "s3_files_transferred": record.get("s3_files_transferred", 0),
                "yarn_application_ids": record.get("yarn_application_ids", []),
                "error": (
                    f"DistCp attempt {attempt} was interrupted before a terminal "
                    "checkpoint was written"
                ),
            }
        if attempt >= latest_attempts.get(identity, -1):
            merged_results[identity] = record
            latest_attempts[identity] = attempt
    distcp_result = {
        **distcp_result,
        "distcp_results": list(merged_results.values()),
    }

    # Normalize: a COMPLETED distcp against a source with zero rows is
    # functionally an EMPTY_SOURCE. Keyed on row_count rather than
    # source_file_count because getContentSummary().getFileCount() includes
    # _SUCCESS/.crc markers — using files-count makes the normalization flip
    # with marker presence, which is the original flake source.
    # partition_filter is part of the row identity (multi-slice runs emit
    # several discovery entries differing only by filter), so key on it too.
    _tables_by_key = {}
    for t in distcp_result.get("tables", []):
        key = (
            t.get("source_database"),
            t.get("source_table"),
            t.get("dest_database"),
            t.get("partition_filter"),
        )
        if None in (key[0], key[1], key[2]):
            continue
        _tables_by_key[key] = t
    for r in distcp_result.get("distcp_results", []):
        if r.get("status") != "COMPLETED":
            continue
        key = (
            r.get("source_database"),
            r.get("source_table"),
            r.get("dest_database"),
            r.get("partition_filter"),
        )
        src_t = _tables_by_key.get(key)
        if src_t is None:
            continue
        # Zero bytes copied alone proves nothing on an incremental copy whose files are
        # already at the destination, and a source with unregistered partitions counts 0
        # rows while holding data, so the source must also be empty on disk.
        if src_t.get("partition_filter_active"):
            src_size = src_t.get("filtered_source_size_bytes", src_t.get("source_total_size_bytes", 0))
        else:
            src_size = src_t.get("source_total_size_bytes", 0)
        if (
            (src_t.get("row_count") or 0) == 0
            and not src_size
            and r.get("bytes_copied", 0) == 0
            and r.get("files_copied", 0) == 0
        ):
            r["status"] = "EMPTY_SOURCE"

    for r in distcp_result.get("distcp_results", []):
        if r.get("status") in ("SKIPPED", "EMPTY_SOURCE", *SKIPPABLE_DISCOVERY_ERRORS):
            continue
        overall = "COPIED" if r["status"] == "COMPLETED" else "FAILED"
        error_msg = sql_quote(r.get("error", "")) if r.get("error") else ""
        distcp_duration = r.get("distcp_duration_secs", 0.0)
        started_at = r.get("distcp_started_at", "")
        completed_at = r.get("distcp_completed_at", "")

        s3_size_before = r.get("s3_total_size_bytes_before", 0)
        s3_files_before = r.get("s3_file_count_before", 0)
        s3_size_after = r.get("s3_total_size_bytes_after", 0)
        s3_files_after = r.get("s3_file_count_after", 0)
        s3_bytes_transfer = r.get("s3_bytes_transferred", 0)
        s3_files_transfer = r.get("s3_files_transferred", 0)
        yarn_app_id = sql_quote(",".join(
            r.get("yarn_application_ids")
            or ([r["yarn_application_id"]] if r.get("yarn_application_id") else [])
        ))
        empty_partitions = r.get("empty_partitions") or []
        empty_partition_names_sql = (
            "'" + sql_quote(", ".join(empty_partitions), 4000) + "'"
            if empty_partitions else "NULL"
        )

        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET distcp_status = '{r['status']}',
                distcp_started_at = CAST('{started_at}' AS TIMESTAMP),
                distcp_completed_at = CAST('{completed_at}' AS TIMESTAMP),
                distcp_duration_seconds = {distcp_duration},
                distcp_is_incremental = {str(r['is_incremental']).lower()},
                distcp_bytes_copied = {r.get('bytes_copied', 0)},
                distcp_files_copied = {r.get('files_copied', 0)},
                distcp_mappers = {r.get('mappers') if r.get('mappers') is not None else 'NULL'},
                distcp_bandwidth_mbps = {r.get('bandwidth_mbps') if r.get('bandwidth_mbps') is not None else 'NULL'},
                yarn_application_id = '{yarn_app_id}',
                s3_total_size_bytes_before = {s3_size_before},
                s3_file_count_before = {s3_files_before},
                s3_total_size_bytes_after = {s3_size_after},
                s3_file_count_after = {s3_files_after},
                s3_bytes_transferred = {s3_bytes_transfer},
                s3_files_transferred = {s3_files_transfer},
                file_count_match = (source_file_count = {s3_files_after}),
                file_size_match  = (source_total_size_bytes = {s3_size_after}),
                overall_status = '{overall}',
                error_message = CASE WHEN '{r['status']}' = 'FAILED' THEN '{error_msg}' ELSE error_message END,
                empty_partition_names = {empty_partition_names_sql},
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{r['source_database']}'
              AND source_table = '{r['source_table']}'
              AND dest_database='{r['dest_database']}'
              {_slice_clause(r.get('partition_filter'))}
        """,
            task_label=f"update_distcp_status:{r['source_table']}",
        )

    for r in distcp_result.get("distcp_results", []):
        if r.get("status") == "FAILED" and r.get("error"):
            per_table_error = sql_quote(str(r["error"])[:2000])
            execute_with_iceberg_retry(
                spark,
                f"""
                UPDATE {tracking_db}.migration_table_status
                SET distcp_status = 'FAILED',
                    distcp_mappers = {r.get('mappers') if r.get('mappers') is not None else 'NULL'},
                    distcp_bandwidth_mbps = {r.get('bandwidth_mbps') if r.get('bandwidth_mbps') is not None else 'NULL'},
                    overall_status = CASE
                        WHEN overall_status = 'EMPTY_SOURCE'       THEN 'EMPTY_SOURCE'
                        {_PRESERVE_SKIPPABLE_STATUS_SQL}
                        ELSE 'FAILED'
                    END,
                    error_message = '{per_table_error}',
                    updated_at = current_timestamp()
                WHERE run_id = '{run_id}'
                  AND source_database = '{r['source_database']}'
                  AND source_table = '{r['source_table']}'
                  AND dest_database = '{r['dest_database']}'
                  {_slice_clause(r.get('partition_filter'))}
                  AND distcp_status IS NULL
            """,
                task_label=f"update_distcp_status:failure_patch:{r['source_table']}",
            )

    # A slice whose filter matched no partitions gets no copy, but it was processed:
    # leaving distcp_status NULL made reconcile_unprocessed_tables mark it FAILED.
    for r in distcp_result.get("distcp_results", []):
        if r.get("status") != "SKIPPED":
            continue
        skip_reason = str(r.get("error") or "skipped by DistCp")[:2000].replace("'", "''")
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET distcp_status = 'SKIPPED',
                error_message = COALESCE(error_message, '{skip_reason}'),
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{r['source_database']}'
              AND source_table = '{r['source_table']}'
              AND dest_database = '{r['dest_database']}'
              AND distcp_status IS NULL
        """,
            task_label=f"update_distcp_status:skipped:{r['source_table']}",
        )

    for r in distcp_result.get("distcp_results", []):
        if r.get("status") != "EMPTY_SOURCE":
            continue
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET distcp_status = 'EMPTY_SOURCE',
                distcp_started_at = CAST('{r['distcp_started_at']}' AS TIMESTAMP),
                distcp_completed_at = CAST('{r['distcp_completed_at']}' AS TIMESTAMP),
                distcp_duration_seconds = 0,
                distcp_is_incremental = false,
                distcp_bytes_copied = 0,
                distcp_files_copied = 0,
                distcp_mappers = {r.get('mappers') if r.get('mappers') is not None else 'NULL'},
                distcp_bandwidth_mbps = {r.get('bandwidth_mbps') if r.get('bandwidth_mbps') is not None else 'NULL'},
                s3_total_size_bytes_before = 0,
                s3_file_count_before = 0,
                s3_total_size_bytes_after = 0,
                s3_file_count_after = 0,
                s3_bytes_transferred = 0,
                s3_files_transferred = 0,
                file_size_match = true,
                file_count_match = true,
                overall_status = 'EMPTY_SOURCE',
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{r['source_database']}'
              AND source_table = '{r['source_table']}'
              AND dest_database = '{r['dest_database']}'
              {_slice_clause(r.get('partition_filter'))}
              AND distcp_status IS NULL
        """,
            task_label=f"update_distcp_status:empty_source:{r['source_table']}",
        )

    _distcp_processed_dbs = set(
        r.get("dest_database", distcp_result["dest_database"])
        for r in distcp_result.get("distcp_results", [])
    )
    # Keyed by (dest database, partition filter): each slice of a table has its own row.
    _distcp_processed = {
        (r["source_table"], r.get("partition_filter") or "")
        for r in distcp_result.get("distcp_results", [])
    }

    from collections import defaultdict

    _slot_tables_by_db = defaultdict(set)
    for t in distcp_result.get("tables", []):
        _slot_tables_by_db[
            (t.get("dest_database", distcp_result["dest_database"]), t.get("partition_filter") or "")
        ].add(t["source_table"])
    if not _slot_tables_by_db:
        _slot_tables_by_db[(distcp_result["dest_database"], "")] = set()

    for (_pddb, _slot_pf), _slot_tbls in _slot_tables_by_db.items():
        _slot_in = (
            ", ".join(f"'{t}'" for t in _slot_tbls) if _slot_tbls else "'__no_tables__'"
        )
        _slot_done = {tbl for tbl, pf in _distcp_processed if pf == _slot_pf}
        _distcp_not_in = (
            ", ".join(f"'{t}'" for t in _slot_done) if _slot_done else "'__no_tables__'"
        )
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET distcp_status='FAILED',
                overall_status = CASE
                    WHEN overall_status = 'EMPTY_SOURCE'       THEN 'EMPTY_SOURCE'
                    {_PRESERVE_SKIPPABLE_STATUS_SQL}
                    ELSE 'FAILED'
                END,
                error_message=COALESCE(error_message,'S3 copy task did not process this table'),
                updated_at=current_timestamp()
            WHERE run_id='{run_id}' AND source_database='{src_db}'
              AND dest_database='{_pddb}'
              {_slice_clause(_slot_pf)}
              AND source_table IN ({_slot_in})
              AND source_table NOT IN ({_distcp_not_in})
              AND distcp_status IS NULL AND discovery_status='COMPLETED'
        """,
            task_label=f"update_distcp:catchall:{_pddb}",
        )

    return distcp_result


@task.pyspark(conn_id="spark_default")
@track_duration
def create_hive_tables(distcp_result: dict, spark, **context) -> dict:
    """Create external Hive tables via Spark. Handles incremental (repairs partitions).

    When the ``migration_recreate_tables`` Airflow Variable is true, any
    destination table that already exists is DROPPED and recreated from scratch.
    The destination tables are EXTERNAL, so DROP TABLE removes only the
    Hive/Iceberg metadata — the underlying S3 data is preserved. This lets a user
    fix tables created by an older DAG version (e.g. partition columns wrongly
    typed as STRING) without manually dropping them.
    """

    if not isinstance(distcp_result, dict) or "tables" not in distcp_result:
        logger.warning(
            f"[create_hive_tables] Skipping invalid input: {type(distcp_result)}"
        )
        return {}

    recreate_requested = get_config().get("recreate_tables", False)
    if recreate_requested:
        logger.info(
            "[create_hive_tables] recreate_tables=True — existing destination tables "
            "will be DROPPED (metadata only; EXTERNAL tables keep their S3 data) and "
            "recreated from scratch."
        )

    tables = distcp_result["tables"]

    results = []
    created_dbs = set()

    for t in tables:
        tbl = t["source_table"]
        dest_db = t.get("dest_database") or distcp_result["dest_database"]

        if t.get("error_type") in SKIPPABLE_DISCOVERY_ERRORS:
            results.append(
                {
                    "source_table": tbl,
                    "dest_database": dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": t["error_type"],
                    "action": "skipped_not_found",
                    "existed": False,
                    "error": None,
                }
            )
            continue

        if dest_db not in created_dbs:
            try:
                spark.sql(f"CREATE DATABASE IF NOT EXISTS {dest_db}")
            except Exception as _dbe:
                # Batches from one source database now run concurrently, and
                # IF NOT EXISTS is not atomic in every metastore.
                if "already exists" not in str(_dbe).lower():
                    raise
                logger.info(
                    f"[HiveTable] {dest_db} was created concurrently by another batch"
                )
            created_dbs.add(dest_db)

        table_partition_filter = t.get("partition_filter")
        distcp_entry = next(
            (
                r
                for r in distcp_result.get("distcp_results", [])
                if r["source_table"] == tbl
                and r.get("dest_database") == dest_db
                and r.get("partition_filter") == table_partition_filter
            ),
            None,
        )
        if distcp_entry is None:
            distcp_entry = next(
                (
                    r
                    for r in distcp_result.get("distcp_results", [])
                    if r["source_table"] == tbl and r.get("dest_database") == dest_db
                ),
                None,
            )

        distcp_status = distcp_entry["status"] if distcp_entry else "UNKNOWN"
        if distcp_status in ("FAILED", "SKIPPED", "UNKNOWN"):
            results.append(
                {
                    "source_table": t["source_table"],
                    "dest_database": dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": "SKIPPED",
                    "error": f"DistCp status was {distcp_status}",
                    "existed": False,
                }
            )
            continue

        tbl = t["source_table"]
        s3_loc = t["s3_location"]
        fmt = t.get("file_format", "PARQUET")
        schema_list = t.get("schema", [])
        part_cols_str = t.get("partition_columns", "")
        is_part = t.get("is_partitioned", False)
        serde_props = t.get("serde_properties", {})
        full_name = f"{dest_db}.{tbl}"

        logger.info(
            f"[HiveTable] Processing {full_name} | format={fmt} | partitioned={is_part}"
        )

        try:
            exists = False
            try:
                spark.sql(f"DESCRIBE {full_name}")
                exists = True
            except Exception:
                pass

            was_recreated = False
            if exists and recreate_requested:
                # SAFETY: never drop an Iceberg table. A DAG 2 in-place migration
                # converts this destination table to Iceberg under the same name;
                # dropping it here would destroy the Iceberg table (metadata +
                # snapshots). Refuse and direct the user to the remediation script.
                if _is_iceberg_table(spark, full_name):
                    msg = (
                        f"Refusing to drop {full_name}: it is an ICEBERG table "
                        f"(likely a DAG 2 in-place migration). Dropping it would "
                        f"destroy the Iceberg table. Run the iceberg_cleanup "
                        f"remediation script for this table first, then re-run this "
                        f"DAG with migration_recreate_tables=true."
                    )
                    logger.error(f"[HiveTable] {msg}")
                    results.append(
                        {
                            "source_table": tbl,
                            "dest_database": dest_db,
                            "partition_filter": t.get("partition_filter"),
                            "status": "FAILED",
                            "action": "skipped_iceberg",
                            "existed": True,
                            "error": msg,
                        }
                    )
                    continue
                # EXTERNAL table → DROP removes metadata only; S3 data is kept.
                # Falls through to the create path below to rebuild the schema
                # (including correctly-typed partition columns) from discovery.
                spark.sql(f"DROP TABLE IF EXISTS {full_name}")
                logger.info(
                    f"[HiveTable] recreate_tables=True — dropped existing {full_name} "
                    f"(EXTERNAL: S3 data preserved), will recreate from scratch"
                )
                exists = False
                was_recreated = True

            if exists:
                # Repairing registers whatever lives under the existing table's own location.
                # If that is not where this run copied the data (another user's table with
                # the same name, or an older layout), the repair would validate someone else's
                # files and leave this copy unregistered. Fail instead; recreate_tables is the
                # explicit way to take the table over.
                existing_location = _table_location(spark, full_name)
                copy_location = normalize_s3(s3_loc).rstrip("/")
                if existing_location and existing_location != copy_location:
                    msg = (
                        f"{full_name} already exists at {existing_location}, but this run "
                        f"copied the data to {copy_location}. Repairing it would register the "
                        f"other location's files, not this copy. Drop or rename the existing "
                        f"table, or re-run with migration_recreate_tables=true to replace it."
                    )
                    logger.error(f"[HiveTable] {msg}")
                    results.append(
                        {
                            "source_table": tbl,
                            "dest_database": dest_db,
                            "partition_filter": t.get("partition_filter"),
                            "status": "FAILED",
                            "action": "location_mismatch",
                            "existed": True,
                            "error": msg,
                        }
                    )
                    continue
                if is_part:
                    if t.get("partition_filter_active") and t.get(
                        "filtered_partitions"
                    ):
                        for part_str in t["filtered_partitions"]:
                            part_kv = {}
                            for segment in part_str.split("/"):
                                if "=" in segment:
                                    k, _, v = segment.partition("=")
                                    part_kv[k.strip()] = v.strip()
                            partition_spec = ", ".join(
                                f"{k}='{v}'" for k, v in part_kv.items()
                            )
                            part_location = f"{s3_loc}/{part_str}"
                            try:
                                spark.sql(
                                    f"ALTER TABLE {full_name} ADD IF NOT EXISTS "
                                    f"PARTITION ({partition_spec}) LOCATION '{part_location}'"
                                )
                            except Exception as add_e:
                                logger.warning(
                                    f"[HiveTable] Could not add partition {partition_spec} "
                                    f"to {full_name}: {str(add_e)[:200]}"
                                )
                    # EMPTY_SOURCE wrote nothing to S3 — MSCK REPAIR would FileNotFound on
                    # the missing prefix; register partitions explicitly (empty list = no-op).
                    elif distcp_status == "EMPTY_SOURCE":
                        for part_str in (t.get("partitions") or []):
                            part_kv = {}
                            for segment in part_str.split("/"):
                                if "=" in segment:
                                    k, _, v = segment.partition("=")
                                    part_kv[k.strip()] = v.strip()
                            if not part_kv:
                                continue
                            partition_spec = ", ".join(
                                f"{k}='{v}'" for k, v in part_kv.items()
                            )
                            part_location = f"{s3_loc}/{part_str}"
                            try:
                                spark.sql(
                                    f"ALTER TABLE {full_name} ADD IF NOT EXISTS "
                                    f"PARTITION ({partition_spec}) LOCATION '{part_location}'"
                                )
                            except Exception as add_e:
                                logger.warning(
                                    f"[HiveTable] Could not add partition {partition_spec} "
                                    f"to {full_name}: {str(add_e)[:200]}"
                                )
                    else:
                        # SYNC (not plain REPAIR): also DROP partitions whose dirs no
                        # longer exist, so a re-run into an existing dest table doesn't
                        # leave stale partitions that later break reads (e.g. SELECT COUNT(*)).
                        spark.sql(f"MSCK REPAIR TABLE {full_name} SYNC PARTITIONS")
                spark.sql(f"REFRESH TABLE {full_name}")
                logger.info(f"[HiveTable] REPAIRED (already existed): {full_name}")
                results.append(
                    {
                        "source_table": tbl,
                        "dest_database": dest_db,
                        "partition_filter": t.get("partition_filter"),
                        "status": "COMPLETED",
                        "action": "repaired",
                        "existed": True,
                        "error": None,
                    }
                )
            else:
                part_col_list = [
                    p.strip() for p in part_cols_str.split(",") if p.strip()
                ]

                if schema_list:
                    cols = [
                        f"`{c['name']}` {hive_type_to_spark_ddl(c['type'])}"
                        for c in schema_list
                        if c.get("name") and c["name"] not in part_col_list
                    ]
                    col_def = ", ".join(cols)
                else:
                    if distcp_status == "EMPTY_SOURCE":
                        logger.warning(
                            f"[HiveTable] SKIPPING {full_name} — EMPTY_SOURCE table has no "
                            f"schema from discovery. Cannot infer schema from empty S3 prefix."
                        )
                        results.append(
                            {
                                "source_table": tbl,
                                "dest_database": dest_db,
                                "partition_filter": t.get("partition_filter"),
                                "status": "SKIPPED",
                                "action": "skipped_no_schema",
                                "existed": False,
                                "error": "EMPTY_SOURCE table has no schema from discovery; cannot infer schema from empty S3 prefix",
                            }
                        )
                        continue
                    df = spark.read.format(fmt.lower()).load(s3_loc)
                    col_def = ", ".join(
                        [
                            f"`{f.name}` {f.dataType.simpleString()}"
                            for f in df.schema.fields
                            if f.name not in part_col_list
                        ]
                    )

                part_clause = ""
                if is_part and part_col_list:
                    # Partition-column types come from discovery's partition_schema
                    # (captured from spark.table().schema, which preserves the real
                    # Hive types). schema_list never contains partition columns, so
                    # relying on it would silently default every partition column to
                    # STRING (e.g. a date partition key becomes string on the dest).
                    part_type_by_name = {
                        c["name"]: c["type"]
                        for c in (schema_list + t.get("partition_schema", []))
                        if c.get("name")
                    }
                    pdefs = []
                    for pc in part_col_list:
                        raw_ptype = part_type_by_name.get(pc, "STRING")
                        ptype = hive_type_to_spark_ddl(raw_ptype)
                        pdefs.append(f"`{pc}` {ptype}")
                    part_clause = f"PARTITIONED BY ({', '.join(pdefs)})"

                row_format_clause = ""
                tbl_properties_clause = ""
                if fmt == "TEXTFILE" and serde_props:
                    field_delim = serde_props.get("field.delim") or serde_props.get(
                        "field delimiter", ""
                    )
                    escape_delim = serde_props.get("escape.delim", "")
                    null_format = serde_props.get("null.format", "")

                    if field_delim:
                        row_format_clause = (
                            f"ROW FORMAT DELIMITED FIELDS TERMINATED BY '{field_delim}'"
                        )
                        if escape_delim:
                            row_format_clause += f" ESCAPED BY '{escape_delim}'"
                    if null_format:
                        tbl_properties_clause = f"TBLPROPERTIES ('serialization.null.format'='{null_format}')"

                ddl = f"""
                    CREATE EXTERNAL TABLE IF NOT EXISTS {full_name} ({col_def})
                    {part_clause}
                    {row_format_clause}
                    STORED AS {fmt}
                    LOCATION '{s3_loc}'
                    {tbl_properties_clause}
                """
                spark.sql(ddl)

                if is_part:
                    if t.get("partition_filter_active") and t.get(
                        "filtered_partitions"
                    ):
                        for part_str in t["filtered_partitions"]:
                            part_kv = {}
                            for segment in part_str.split("/"):
                                if "=" in segment:
                                    k, _, v = segment.partition("=")
                                    part_kv[k.strip()] = v.strip()
                            partition_spec = ", ".join(
                                f"{k}='{v}'" for k, v in part_kv.items()
                            )
                            part_location = f"{s3_loc}/{part_str}"
                            try:
                                spark.sql(
                                    f"ALTER TABLE {full_name} ADD IF NOT EXISTS "
                                    f"PARTITION ({partition_spec}) LOCATION '{part_location}'"
                                )
                            except Exception as add_e:
                                logger.warning(
                                    f"[HiveTable] Could not add partition {partition_spec} "
                                    f"to {full_name}: {str(add_e)[:200]}"
                                )
                    # EMPTY_SOURCE wrote nothing to S3 — MSCK REPAIR would FileNotFound on
                    # the missing prefix; register partitions explicitly (empty list = no-op).
                    elif distcp_status == "EMPTY_SOURCE":
                        for part_str in (t.get("partitions") or []):
                            part_kv = {}
                            for segment in part_str.split("/"):
                                if "=" in segment:
                                    k, _, v = segment.partition("=")
                                    part_kv[k.strip()] = v.strip()
                            if not part_kv:
                                continue
                            partition_spec = ", ".join(
                                f"{k}='{v}'" for k, v in part_kv.items()
                            )
                            part_location = f"{s3_loc}/{part_str}"
                            try:
                                spark.sql(
                                    f"ALTER TABLE {full_name} ADD IF NOT EXISTS "
                                    f"PARTITION ({partition_spec}) LOCATION '{part_location}'"
                                )
                            except Exception as add_e:
                                logger.warning(
                                    f"[HiveTable] Could not add partition {partition_spec} "
                                    f"to {full_name}: {str(add_e)[:200]}"
                                )
                    else:
                        # SYNC (not plain REPAIR): also DROP partitions whose dirs no
                        # longer exist, so a re-run into an existing dest table doesn't
                        # leave stale partitions that later break reads (e.g. SELECT COUNT(*)).
                        spark.sql(f"MSCK REPAIR TABLE {full_name} SYNC PARTITIONS")
                spark.sql(f"REFRESH TABLE {full_name}")

                logger.info(
                    f"[HiveTable] {'RECREATED' if was_recreated else 'CREATED'}: "
                    f"{full_name} | location={s3_loc}"
                )
                results.append(
                    {
                        "source_table": tbl,
                        "dest_database": dest_db,
                        "partition_filter": t.get("partition_filter"),
                        "status": "COMPLETED",
                        "action": "recreated" if was_recreated else "created",
                        "existed": was_recreated,
                        "error": None,
                    }
                )
        except Exception as e:
            error_msg = f"Table creation failed for {dest_db}.{tbl}: {str(e)[:2000]}"
            results.append(
                {
                    "source_table": tbl,
                    "dest_database": dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": "FAILED",
                    "action": "error",
                    "existed": False,
                    "error": str(e),
                }
            )
            logger.error(f"ERROR: {error_msg}")

    failed_tables = [r for r in results if r["status"] == "FAILED"]
    has_failures = len(failed_tables) > 0

    result_dict = {
        **distcp_result,
        "table_results": results,
        "_has_failures": has_failures,
        "_failure_summary": (
            f"Table creation failed for {len(failed_tables)}/{len(results)} table(s): "
            if has_failures
            else None
        ),
    }

    context["ti"].xcom_push(key="return_value", value=result_dict)

    if has_failures:
        raise Exception(
            f"Hive table creation failed — {result_dict['_failure_summary']}. Per-table errors in tracking."
        )

    return result_dict


@task.pyspark(conn_id="spark_default")
def update_table_create_status(table_result: dict, spark) -> dict:
    """Update Iceberg tracking with table creation results."""

    if not isinstance(table_result, dict) or "run_id" not in table_result:
        logger.warning(
            f"[update_table_create_status] Skipping invalid input: {type(table_result)}"
        )
        return {}

    config = get_config()
    tracking_db = config["tracking_database"]
    run_id = table_result["run_id"]
    src_db = table_result["source_database"]

    table_duration = table_result.get("_task_duration", 0.0)

    for r in table_result.get("table_results", []):
        if r.get("status") in SKIPPABLE_DISCOVERY_ERRORS:
            continue
        per_table_dest_db = r.get("dest_database", table_result["dest_database"])
        overall = (
            "TABLE_CREATED"
            if r["status"] == "COMPLETED"
            else ("FAILED" if r["status"] == "FAILED" else "SKIPPED")
        )
        error_msg = sql_quote(r.get("error", "") or "", 2000)

        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET table_create_status = '{r['status']}',
                table_create_completed_at = current_timestamp(),
                table_create_duration_seconds = {table_duration},
                table_already_existed = {str(r.get('existed', False)).lower()},
                overall_status = CASE
                    WHEN overall_status = 'FAILED' THEN overall_status
                    WHEN overall_status = 'EMPTY_SOURCE' THEN overall_status
                    {_PRESERVE_SKIPPABLE_STATUS_SQL}
                    ELSE '{overall}'
                END,
                error_message = CASE WHEN '{r['status']}' = 'FAILED' THEN '{error_msg}' ELSE error_message END,
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{src_db}'
              AND dest_database = '{per_table_dest_db}'
              AND source_table = '{r['source_table']}'
              {_slice_clause(r.get('partition_filter'))}
        """,
            task_label=f"update_table_create_status:{r['source_table']}",
        )

    for r in table_result.get("table_results", []):
        if r.get("status") == "FAILED" and r.get("error"):
            per_table_dest_db = r.get("dest_database", table_result["dest_database"])
            per_table_error = sql_quote(str(r["error"])[:2000])
            execute_with_iceberg_retry(
                spark,
                f"""
                UPDATE {tracking_db}.migration_table_status
                SET table_create_status = 'FAILED',
                    overall_status = CASE
                        WHEN overall_status = 'EMPTY_SOURCE'       THEN 'EMPTY_SOURCE'
                        {_PRESERVE_SKIPPABLE_STATUS_SQL}
                        ELSE 'FAILED'
                    END,
                    error_message = '{per_table_error}',
                    updated_at = current_timestamp()
                WHERE run_id = '{run_id}'
                  AND source_database = '{src_db}'
                  AND dest_database = '{per_table_dest_db}'
                  AND source_table = '{r['source_table']}'
                  {_slice_clause(r.get('partition_filter'))}
                  AND table_create_status IS NULL
            """,
                task_label=f"update_table_create_status:failure_patch:{r['source_table']}",
            )

    # Keyed by (dest database, partition filter): each slice of a table has its own row.
    _tbl_processed = {
        (r["source_table"], r.get("partition_filter") or "")
        for r in table_result.get("table_results", [])
    }
    from collections import defaultdict

    _tbl_slot_tables_by_db = defaultdict(set)
    for t in table_result.get("tables", []):
        _tbl_slot_tables_by_db[
            (t.get("dest_database", table_result["dest_database"]), t.get("partition_filter") or "")
        ].add(t["source_table"])
    if not _tbl_slot_tables_by_db:
        _tbl_slot_tables_by_db[(table_result["dest_database"], "")] = set()
    for (_pddb, _slot_pf), _slot_tbls in _tbl_slot_tables_by_db.items():
        _slot_in = (
            ", ".join(f"'{t}'" for t in _slot_tbls) if _slot_tbls else "'__no_tables__'"
        )
        _slot_done = {tbl for tbl, pf in _tbl_processed if pf == _slot_pf}
        _tbl_not_in = (
            ", ".join(f"'{t}'" for t in _slot_done) if _slot_done else "'__no_tables__'"
        )
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET table_create_status = 'FAILED',
                overall_status = CASE
                    WHEN overall_status = 'EMPTY_SOURCE'       THEN 'EMPTY_SOURCE'
                    {_PRESERVE_SKIPPABLE_STATUS_SQL}
                    ELSE 'FAILED'
                END,
                error_message = COALESCE(error_message, 'Table creation task did not process this table'),
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{src_db}'
              AND dest_database = '{_pddb}'
              {_slice_clause(_slot_pf)}
              AND source_table IN ({_slot_in})
              AND source_table NOT IN ({_tbl_not_in})
              AND table_create_status IS NULL
              AND discovery_status = 'COMPLETED'
        """,
            task_label=f"update_table_create_status:catchall:{_pddb}",
        )

    return table_result


@task
@track_duration
def collect_source_counts_ssh(table_result: dict, cluster_setup: dict, **context) -> dict:
    """Run the source row counts that discovery skipped, after copy and table creation.

    Off when migration_source_count_enabled is false: every table keeps no
    source count and validation reports its row count as not checked.

    One pyspark job per batch on the edge node, with the shared edge Spark
    master, driver memory and YARN queue and the ``source_count_*`` executor
    settings. Inside it, tables run largest first on a
    thread pool, and each result is appended to a results file on the edge as
    soon as that table finishes. A retry of this task instance reads that file
    and only counts what is still missing; a result is reused only while the
    table's DistCp completion time is unchanged, so a re-copy is re-counted.
    """
    config = get_config()
    # Local override: a MIGRATION_SOURCE_COUNT_* env value beats the Airflow Variable
    # for this task only. Empty env values are ignored, so the Variable still applies.
    for _key_name in list(config):
        if _key_name.startswith("source_count_"):
            _env_val = os.environ.get("MIGRATION_" + _key_name.upper(), "").strip()
            if _env_val and isinstance(config[_key_name], bool):
                config[_key_name] = _env_val.lower() in ("1", "true", "yes", "y", "on")
            elif _env_val:
                config[_key_name] = _env_val
    if not isinstance(table_result, dict) or "tables" not in table_result:
        return table_result
    if not config.get("source_count_enabled", True):
        logger.info(
            "[SourceCounts] Skipped: migration_source_count_enabled is false, "
            "so row counts will be reported as not checked."
        )
        return table_result

    def _key(item: dict) -> tuple:
        return (str(item.get("source_table")), str(item.get("partition_filter") or ""))

    copied_at = {
        _key(r): str(r.get("distcp_completed_at") or "")
        for r in table_result.get("distcp_results", [])
        if r.get("status") == "COMPLETED"
    }
    created = {
        _key(r)
        for r in table_result.get("table_results", [])
        if r.get("status") == "COMPLETED"
    }
    eligible = [
        t
        for t in table_result["tables"]
        if _key(t) in copied_at and _key(t) in created and t.get("row_count") is None
    ]
    if not eligible:
        return table_result

    def _size(t: dict) -> int:
        if t.get("partition_filter_active"):
            return t.get("filtered_source_size_bytes") or 0
        return t.get("source_total_size_bytes") or 0

    # Largest first: the biggest table bounds the batch, so it must not start last.
    eligible.sort(key=_size, reverse=True)

    run_id = table_result["run_id"]
    src_db = table_result["source_database"]

    ti = context.get("ti")
    task_obj = context.get("task") or getattr(ti, "task", None)
    max_tries = (getattr(task_obj, "retries", 0) or 0) + 1
    is_final_attempt = ti is not None and (ti.try_number or 0) >= max_tries
    map_index = getattr(ti, "map_index", None)
    map_index = map_index if isinstance(map_index, int) and map_index >= 0 else 0

    ssh = SSHHook(ssh_conn_id=config["ssh_conn_id"])
    slug = re.sub(r"[^a-zA-Z0-9_-]", "_", f"{run_id}_{src_db}")
    # Stable across retries of this mapped instance, so a retry finds the results
    # file the previous attempt left behind.
    state_dir = f"{cluster_setup['temp_dir']}/source_counts_{slug}_m{map_index}"
    results_path = f"{state_dir}/count_results.jsonl"

    counted: dict = {}

    def _take(records: list[dict], reused: bool) -> None:
        for rec in records:
            key = _key(rec)
            if key not in copied_at:
                continue
            if reused and (
                rec.get("count_status") != "COLLECTED"
                or str(rec.get("copied_at") or "") != copied_at[key]
            ):
                continue
            counted[key] = dict(rec, reused=reused)

    inputs = [
        {
            "source_database": t.get("source_database", src_db),
            "source_table": t["source_table"],
            "partition_filter": t.get("partition_filter"),
            "partition_filter_active": bool(t.get("partition_filter_active")),
            "filtered_partitions": t.get("filtered_partitions") or [],
            "copied_at": copied_at[_key(t)],
        }
        for t in eligible
    ]

    pyspark_script = """# -*- coding: utf-8 -*-
import contextlib
import json
import os
import sys
import time
from multiprocessing.dummy import Pool as ThreadPool
from pyspark.sql import SparkSession
sys.path.insert(0, "{state_dir}")
from partition_utils import partitions_to_where_clause

AGGREGATE_PUSHDOWN = {aggregate_pushdown}
COUNT_FULL_TABLE = {count_full_table}
RESULTS_PATH = "{results_path}"

spark = SparkSession.builder \\
    .appName("source_counts_{slug}") \\
    .config("spark.scheduler.mode", "FAIR") \\
    .config("spark.hadoop.hive.exec.scratchdir", "{hive_scratch_dir}") \\
    .config("spark.hadoop.hive.exec.local.scratchdir", "{hive_scratch_dir}") \\
    .config("spark.hadoop.hive.metastore.client.socket.timeout", "{metastore_socket_timeout}") \\
    .config("spark.hadoop.hive.metastore.client.connect.retry.delay", "5s") \\
    .config("spark.hadoop.hive.metastore.failure.retries", "{metastore_failure_retries}") \\
    .enableHiveSupport() \\
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
if AGGREGATE_PUSHDOWN:
    # COUNT(*) on Parquet/ORC is answered from file footers; other formats scan as before.
    spark.conf.set("spark.sql.parquet.aggregatePushdown", "true")
    spark.conf.set("spark.sql.orc.aggregatePushdown", "true")

with open("{state_dir}/count_input.json") as f:
    entries = json.load(f)

def _err(e):
    try:
        return str(e)[:500]
    except Exception:
        return repr(e)[:500]

def _count(sql):
    return spark.sql(sql).collect()[0].c

def count_one(e):
    out = {{
        "source_database": e["source_database"],
        "source_table": e["source_table"],
        "partition_filter": e.get("partition_filter"),
        "copied_at": e.get("copied_at"),
        "row_count": None,
        "full_table_row_count": None,
        "count_status": "FAILED",
        "count_error": None,
        "count_seconds": None,
    }}
    t0 = time.time()
    try:
        name = "{{0}}.{{1}}".format(e["source_database"], e["source_table"])
        full_sql = "SELECT COUNT(*) as c FROM " + name
        if e.get("partition_filter_active") and e.get("filtered_partitions"):
            # Only the migrated partitions are scanned (partition pruning).
            where_clause = partitions_to_where_clause(e["filtered_partitions"])
            row_count = _count(full_sql + " WHERE " + where_clause)
            full_count = _count(full_sql) if COUNT_FULL_TABLE else None
        else:
            row_count = _count(full_sql)
            full_count = row_count
        out["row_count"] = row_count
        out["full_table_row_count"] = full_count
        out["count_status"] = "COLLECTED"
    except Exception as ex:
        out["count_error"] = _err(ex)
    out["count_seconds"] = round(time.time() - t0, 1)
    return out

def emit(result):
    line = json.dumps(result)
    # Appended and synced per table, so a kill or timeout keeps every finished count.
    with open(RESULTS_PATH, "a") as f:
        f.write(line + "\\n")
        f.flush()
        os.fsync(f.fileno())
    print ("{marker}" + line)
    sys.stdout.flush()

# chunksize 1: each idle thread takes the next-largest table, in order.
with contextlib.closing(ThreadPool({per_table_parallelism})) as pool:
    for result in pool.imap_unordered(count_one, entries, 1):
        emit(result)

spark.stop()
""".format(
        state_dir=state_dir,
        results_path=results_path,
        slug=slug,
        marker=_COUNT_RESULT_MARKER,
        aggregate_pushdown=bool(config.get("source_count_aggregate_pushdown")),
        count_full_table=bool(config.get("source_count_full_table")),
        hive_scratch_dir=_hive_scratch_dir(config),
        metastore_failure_retries=_int_setting(config, "metastore_failure_retries", 5, 0, 20),
        metastore_socket_timeout=_duration_setting(config, "metastore_socket_timeout", "600s"),
        per_table_parallelism=_int_setting(config, "discovery_per_table_parallelism", 8, 1, 64),
    )

    try:
        with ssh.get_conn() as client:
            _, cmd_stdout, _ = client.exec_command(
                f"mkdir -p {shlex.quote(state_dir)}", timeout=60
            )
            cmd_stdout.channel.recv_exit_status()

            script_path = f"{state_dir}/collect_source_counts.py"
            sftp = client.open_sftp()
            try:
                _take(_parse_count_results(_read_remote_text(sftp, results_path)), reused=True)
                pending = [i for i in inputs if _key(i) not in counted]
                if pending:
                    with sftp.file(script_path, "w") as f:
                        f.write(pyspark_script)
                    with sftp.file(f"{state_dir}/count_input.json", "w") as f:
                        f.write(json.dumps(pending))
                    local_utils = (
                        Path(__file__).resolve().parent
                        / "migrator_utils"
                        / "migrations"
                        / "partition_utils.py"
                    )
                    sftp.put(str(local_utils), f"{state_dir}/partition_utils.py")
            finally:
                sftp.close()

            if counted:
                logger.info(
                    f"[SourceCounts] Reusing {len(counted)} count(s) from an earlier attempt; "
                    f"{len(pending)} table(s) left to count"
                )

            if pending:
                cmd = f"""
cd {shlex.quote(state_dir)}
pyspark{_source_count_spark_flags(config)} < {shlex.quote(script_path)} 2>&1 | tee source_counts_{slug}.log
"""
                _, stdout, stderr = client.exec_command(
                    _login_shell(cmd, config.get("cluster_type", "MapR")),
                    timeout=_int_setting(config, "source_count_timeout_seconds", 3600, 60, 86400),
                    get_pty=True,
                )
                output = stdout.read().decode()
                error_output = stderr.read().decode()
                exit_code = stdout.channel.recv_exit_status()

                logger.info("=== Source Counts Output ===")
                logger.info(output[-1000:])
                _take(_parse_count_results(output, _COUNT_RESULT_MARKER), reused=False)

                if exit_code != 0:
                    raise Exception(
                        f"Source count Spark job failed with exit code {exit_code}\n"
                        f"Error: {error_output[:1000]}\n"
                        f"Output: {output[-500:]}"
                    )
                missing = [i for i in pending if _key(i) not in counted]
                if missing:
                    raise Exception(
                        f"Source count job returned no result for {len(missing)} table(s) "
                        f"(e.g. {missing[0]['source_table']}). Output: {output[-500:]}"
                    )
    except Exception as e:
        if not is_final_attempt:
            raise
        # The stdout read may have died mid-job (timeout); the results file still
        # holds every table that finished before that.
        try:
            with ssh.get_conn() as client:
                sftp = client.open_sftp()
                try:
                    _take(_parse_count_results(_read_remote_text(sftp, results_path)), reused=True)
                finally:
                    sftp.close()
        except Exception as read_err:
            logger.warning(f"[SourceCounts] Could not read {results_path}: {read_err}")
        unfinished = [t for t in eligible if _key(t) not in counted]
        logger.error(
            f"Final attempt: source counts failed for {src_db}: {e}. "
            f"Marking {len(unfinished)} of {len(eligible)} table(s) FAILED."
        )
        for t in unfinished:
            counted[_key(t)] = {
                "row_count": None,
                "full_table_row_count": None,
                "count_status": "FAILED",
                "count_error": str(e)[:500],
            }

    for t in eligible:
        c = counted.get(_key(t)) or {
            "row_count": None,
            "full_table_row_count": None,
            "count_status": "FAILED",
            "count_error": "no count returned",
        }
        t["row_count"] = c.get("row_count")
        t["filtered_row_count"] = c.get("row_count")
        t["full_table_row_count"] = c.get("full_table_row_count")
        t["source_count_status"] = c.get("count_status")
        t["source_count_error"] = c.get("count_error")
        t["source_count_seconds"] = c.get("count_seconds")
        logger.info(
            f"[SourceCounts] {t.get('source_database', src_db)}.{t['source_table']}"
            f"{' [' + t['partition_filter'] + ']' if t.get('partition_filter') else ''}: "
            f"status={c.get('count_status')} rows={c.get('row_count')} "
            f"size_bytes={_size(t)} secs={c.get('count_seconds')} "
            f"reused={bool(c.get('reused'))}"
        )
    return table_result


@task.pyspark(conn_id="spark_default")
def update_source_counts(table_result: dict, spark) -> dict:
    """Write the post-copy source counts into the tracking table."""
    config = get_config()
    if not isinstance(table_result, dict) or "tables" not in table_result:
        return table_result

    tracking_db = config["tracking_database"]
    run_id = table_result["run_id"]
    src_db = table_result["source_database"]

    def _num(v) -> str:
        return "NULL" if v is None else str(int(v))

    for t in table_result["tables"]:
        status = t.get("source_count_status")
        if not status:
            continue
        per_table_dest_db = t.get("dest_database", table_result.get("dest_database"))
        pf_val = sql_quote(t.get("partition_filter") or "")
        pf_clause = (
            f"AND partition_filter = '{pf_val}'"
            if pf_val
            else "AND (partition_filter IS NULL OR partition_filter = '')"
        )
        error = t.get("source_count_error")
        error_sql = "NULL" if error is None else f"'{sql_quote(str(error), 2000)}'"
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET source_row_count = {_num(t.get('row_count'))},
                full_table_row_count = {_num(t.get('full_table_row_count'))},
                source_count_status = '{sql_quote(str(status))}',
                source_count_error = {error_sql},
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{t.get('source_database', src_db)}'
              AND dest_database = '{per_table_dest_db}'
              AND source_table = '{t['source_table']}'
              {pf_clause}
        """,
            task_label=f"update_source_counts:{t['source_table']}",
        )

    return table_result


@task.pyspark(conn_id="spark_default")
@track_duration
def validate_destination_tables(source_validation: dict, spark, **context) -> dict:
    """Validate destination Hive tables: row counts, partition counts, schema comparison."""

    if not isinstance(source_validation, dict) or "tables" not in source_validation:
        logger.warning(
            f"[validate_destination_tables] Skipping invalid input: {type(source_validation)}"
        )
        return {}

    # The destination row count is scoped to the copied partitions. Spark pushes that
    # predicate to the Hive metastore for partition pruning, and the tenant metastore
    # rejects it with a MetaException on a DATE partition key, failing validation of every
    # filtered DATE-partitioned table. The fallback lists the partitions and filters them
    # in Spark instead.
    spark.conf.set("spark.sql.hive.metastorePartitionPruningFallbackOnException", "true")

    config = get_config()
    tracking_db = config["tracking_database"]

    run_id = source_validation["run_id"]
    src_db = source_validation["source_database"]
    dest_db = source_validation["dest_database"]
    tables = source_validation["tables"]

    validation_results = []

    for t in tables:
        tbl = t["source_table"]
        per_table_dest_db = t.get("dest_database", dest_db)
        dest_tbl = f"{per_table_dest_db}.{tbl}"

        if t.get("error_type") in SKIPPABLE_DISCOVERY_ERRORS:
            validation_results.append(
                {
                    "source_table": tbl,
                    "dest_database": per_table_dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": t["error_type"],
                    "error": _skippable_discovery_message(t),
                }
            )
            continue

        pf_val_upstream = sql_quote(t.get("partition_filter") or "")
        pf_clause_upstream = (
            f"AND partition_filter = '{pf_val_upstream}'"
            if pf_val_upstream
            else "AND (partition_filter IS NULL OR partition_filter = '')"
        )

        upstream = spark.sql(f"""
            SELECT distcp_status, table_create_status, overall_status, error_message
            FROM {tracking_db}.migration_table_status
            WHERE run_id = '{run_id}'
              AND source_database = '{src_db}'
              AND dest_database = '{per_table_dest_db}'
              AND source_table = '{tbl}'
              {pf_clause_upstream}
        """).collect()

        if upstream:
            row = upstream[0]
            # EMPTY_SOURCE is a successful terminal state; check it before the
            # upstream-failure branch so a stray overall_status='FAILED' set by
            # a catchall UPDATE doesn't drown out a valid empty-source result.
            # But only take the shortcut if create_hive_tables actually ran —
            # otherwise the destination shell wasn't created and reporting
            # schema_match=True would be a lie.
            if row["distcp_status"] == "EMPTY_SOURCE" and row["table_create_status"] not in ("FAILED", "SKIPPED"):
                source_partition_count = t.get("partition_count", 0)
                dest_partition_count = 0
                try:
                    dest_parts = spark.sql(f"SHOW PARTITIONS {dest_tbl}").collect()
                    dest_partition_count = len(dest_parts)
                except Exception:
                    pass

                partition_count_match = source_partition_count == dest_partition_count

                src_schema = t.get("schema", [])
                src_partition_schema = t.get("partition_schema", [])
                partition_cols = set(
                    c.strip().lower() for c in (t.get("partition_columns") or "").split(",") if c.strip()
                )
                schema_match = True
                schema_diffs = []
                partition_schema_match = True
                partition_schema_diffs = []
                try:
                    dest_fields = spark.table(dest_tbl).schema.fields
                    dest_schema = [
                        {"name": f.name, "type": f.dataType.simpleString()}
                        for f in dest_fields
                        if f.name.lower() not in partition_cols
                    ]
                    dest_partition_schema = [
                        {"name": f.name, "type": f.dataType.simpleString()}
                        for f in dest_fields
                        if f.name.lower() in partition_cols
                    ]
                    src_cols = {c["name"].lower(): c["type"] for c in src_schema}
                    dest_cols = {c["name"].lower(): c["type"] for c in dest_schema}
                    for col_name, col_type in src_cols.items():
                        if col_name not in dest_cols:
                            schema_match = False
                            schema_diffs.append(f"Missing column: {col_name}")
                        elif dest_cols[col_name] != col_type:
                            schema_match = False
                            schema_diffs.append(f"Type mismatch for {col_name}: {col_type} vs {dest_cols[col_name]}")
                    for col_name in dest_cols:
                        if col_name not in src_cols:
                            schema_match = False
                            schema_diffs.append(f"Extra column in dest: {col_name}")

                    partition_schema_match, partition_schema_diffs = (
                        _compare_partition_schemas(src_partition_schema, dest_partition_schema)
                    )
                except Exception as e:
                    schema_match = False
                    schema_diffs.append(f"Schema check failed: {str(e)[:200]}")

                validation_results.append({
                    "source_table": tbl,
                    "dest_database": per_table_dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": "COMPLETED",
                    "source_row_count": 0,
                    "dest_hive_row_count": 0,
                    "source_partition_count": source_partition_count,
                    "dest_partition_count": dest_partition_count,
                    "row_count_match": True,
                    "partition_count_match": partition_count_match,
                    "schema_match": schema_match,
                    "schema_differences": "; ".join(schema_diffs) if schema_diffs else "",
                    "partition_schema_match": partition_schema_match,
                    "partition_schema_differences": (
                        "; ".join(partition_schema_diffs) if partition_schema_diffs else ""
                    ),
                    "error": None if (partition_count_match and schema_match and partition_schema_match) else
                             "; ".join([
                                 f"Partition count mismatch: source={source_partition_count}, dest={dest_partition_count}"
                                 if not partition_count_match else "",
                                 "; ".join(schema_diffs[:3]) if not schema_match else "",
                                 "; ".join(partition_schema_diffs[:3]) if not partition_schema_match else ""
                             ]).strip("; "),
                })
                continue

            if (
                row["distcp_status"] == "FAILED"
                or row["table_create_status"] in ("FAILED", "SKIPPED")
                or row["overall_status"] == "FAILED"
            ):
                validation_results.append(
                    {
                        "source_table": tbl,
                        "dest_database": per_table_dest_db,
                        "partition_filter": t.get("partition_filter"),
                        "status": "SKIPPED",
                        "error": f"Skipped validation — upstream failure: {row['error_message']}",
                    }
                )
                continue

        logger.info(f"[Validation] Starting validation for {per_table_dest_db}.{tbl}")

        try:
            pf_val = sql_quote(t.get("partition_filter") or "")
            pf_clause = (
                f"AND partition_filter = '{pf_val}'"
                if pf_val
                else "AND (partition_filter IS NULL OR partition_filter = '')"
            )
            source_metrics = spark.sql(f"""
                SELECT source_row_count, source_partition_count, partition_filter
                FROM {tracking_db}.migration_table_status
                WHERE run_id = '{run_id}'
                  AND source_database = '{src_db}'
                  AND source_table = '{tbl}'
                  AND dest_database = '{per_table_dest_db}'
                  {pf_clause}
            """).collect()

            if not source_metrics:
                validation_results.append(
                    {
                        "source_table": tbl,
                        "dest_database": per_table_dest_db,
                        "partition_filter": t.get("partition_filter"),
                        "status": "SKIPPED",
                        "error": "Source metrics not found in tracking table",
                    }
                )
                continue

            source_row_count = source_metrics[0]["source_row_count"]
            source_partition_count = source_metrics[0][
                "source_partition_count"
            ] or t.get("partition_count", 0)

            partition_filter = (
                source_metrics[0]["partition_filter"] if source_metrics else None
            )
            if partition_filter:
                logger.info(
                    f"[Validation] {per_table_dest_db}.{tbl} — partition filter active: '{partition_filter}'. "
                    f"Comparing against filtered baseline: {source_row_count} rows, "
                    f"{source_partition_count} partitions."
                )

            # Get destination row count — scope to filtered partitions if a filter was active
            if partition_filter:
                filtered_parts = t.get("filtered_partitions", [])
                if filtered_parts:
                    where_clause = _partitions_to_where_clause(filtered_parts)
                    dest_row_count = spark.sql(
                        f"SELECT COUNT(*) as c FROM {dest_tbl} WHERE {where_clause}"
                    ).collect()[0]["c"]
                else:
                    # Filter matched 0 partitions — nothing was copied, dest scope is 0
                    dest_row_count = 0
            else:
                dest_row_count = spark.sql(
                    f"SELECT COUNT(*) as c FROM {dest_tbl}"
                ).collect()[0]["c"]

            # Get destination partition count — scope to filtered partitions if a filter was active
            dest_partition_count = 0
            try:
                if partition_filter:
                    filtered_parts = t.get("filtered_partitions", [])
                    dest_partition_count = len(filtered_parts)
                else:
                    dest_partitions_df = spark.sql(f"SHOW PARTITIONS {dest_tbl}")
                    dest_partition_count = dest_partitions_df.count()
            except Exception:
                pass

            logger.info(
                f"[Validation] {per_table_dest_db}.{tbl} | source_rows={source_row_count} | dest_rows={dest_row_count} | source_parts={source_partition_count} | dest_parts={dest_partition_count}"
            )

            # Schema comparison — use spark.table().schema to avoid DESCRIBE truncation,
            # and exclude partition columns (DESCRIBE includes them; source schema does not)
            src_schema = t.get("schema", [])
            src_partition_schema = t.get("partition_schema", [])
            partition_cols = set(
                c.strip().lower()
                for c in (t.get("partition_columns") or "").split(",")
                if c.strip()
            )
            dest_fields = spark.table(dest_tbl).schema.fields
            dest_schema = [
                {"name": f.name, "type": f.dataType.simpleString()}
                for f in dest_fields
                if f.name.lower() not in partition_cols
            ]
            # Partition columns are validated separately: the non-partition schema
            # comparison excludes them, so without this a wrongly-typed partition
            # column (e.g. a source date landing as string) would go unnoticed.
            dest_partition_schema = [
                {"name": f.name, "type": f.dataType.simpleString()}
                for f in dest_fields
                if f.name.lower() in partition_cols
            ]

            # Compare schemas
            schema_match = True
            schema_diffs = []

            src_cols = {c["name"].lower(): c["type"] for c in src_schema}
            dest_cols = {c["name"].lower(): c["type"] for c in dest_schema}

            for col_name, col_type in src_cols.items():
                if col_name not in dest_cols:
                    schema_match = False
                    schema_diffs.append(f"Missing column: {col_name}")
                elif dest_cols[col_name] != col_type:
                    schema_match = False
                    schema_diffs.append(
                        f"Type mismatch for {col_name}: {col_type} vs {dest_cols[col_name]}"
                    )

            for col_name in dest_cols:
                if col_name not in src_cols:
                    schema_match = False
                    schema_diffs.append(f"Extra column in dest: {col_name}")

            # Compare partition-column schemas (name + type)
            partition_schema_match, partition_schema_diffs = _compare_partition_schemas(
                src_partition_schema, dest_partition_schema
            )

            # Validations
            row_count_match = (
                None if source_row_count is None else source_row_count == dest_row_count
            )
            partition_count_match = source_partition_count == dest_partition_count

            match_summary = (
                f"rows={'?' if row_count_match is None else '✓' if row_count_match else '✗'} "
                f"partitions={'✓' if partition_count_match else '✗'} "
                f"schema={'✓' if schema_match else '✗'} "
                f"partition_schema={'✓' if partition_schema_match else '✗'}"
            )
            logger.info(
                f"[Validation] DONE: {per_table_dest_db}.{tbl} | {match_summary}"
            )
            if schema_diffs:
                logger.warning(
                    f"[Validation] Schema diffs for {per_table_dest_db}.{tbl}: {'; '.join(schema_diffs[:5])}"
                )
            if partition_schema_diffs:
                logger.warning(
                    f"[Validation] Partition schema diffs for {per_table_dest_db}.{tbl}: "
                    f"{'; '.join(partition_schema_diffs[:5])}"
                )

            mismatch_parts = []
            if row_count_match is None:
                mismatch_parts.append("Row count not checked: source count not collected")
            elif not row_count_match:
                mismatch_parts.append(
                    f"Row count mismatch: source={source_row_count}, dest={dest_row_count}"
                )
            if not partition_count_match:
                mismatch_parts.append(
                    f"Partition count mismatch: source={source_partition_count}, dest={dest_partition_count}"
                )
            if not schema_match and schema_diffs:
                mismatch_parts.append(
                    f"Schema differences: {'; '.join(schema_diffs[:3])}"
                )
            if not partition_schema_match and partition_schema_diffs:
                mismatch_parts.append(
                    f"Partition schema differences: {'; '.join(partition_schema_diffs[:3])}"
                )

            mismatch_error = "; ".join(mismatch_parts) if mismatch_parts else None

            validation_results.append(
                {
                    "source_table": tbl,
                    "dest_database": per_table_dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": "COMPLETED",
                    "source_row_count": source_row_count,
                    "dest_hive_row_count": dest_row_count,
                    "source_partition_count": source_partition_count,
                    "dest_partition_count": dest_partition_count,
                    "row_count_match": row_count_match,
                    "partition_count_match": partition_count_match,
                    "schema_match": schema_match,
                    "schema_differences": (
                        "; ".join(schema_diffs) if schema_diffs else ""
                    ),
                    "partition_schema_match": partition_schema_match,
                    "partition_schema_differences": (
                        "; ".join(partition_schema_diffs) if partition_schema_diffs else ""
                    ),
                    "error": mismatch_error,
                }
            )

        except Exception as e:
            error_msg = f"Validation failed for {dest_db}.{tbl}: {str(e)[:2000]}"
            validation_results.append(
                {
                    "source_table": tbl,
                    "dest_database": per_table_dest_db,
                    "partition_filter": t.get("partition_filter"),
                    "status": "FAILED",
                    "error": str(e)[:2000],
                }
            )
            logger.error(f"ERROR: {error_msg}")

    failed_validations = [v for v in validation_results if v["status"] == "FAILED"]
    warned_count_checks = [
        v
        for v in validation_results
        if v.get("status") == "COMPLETED"
        and (
            not v.get("row_count_match", True)
            or not v.get("partition_count_match", True)
        )
    ]

    if warned_count_checks:
        for v in warned_count_checks:
            warn_parts = []
            if "row_count_match" in v and v["row_count_match"] is None:
                warn_parts.append("row count not checked (source count not collected)")
            elif not v.get("row_count_match", True):
                warn_parts.append(
                    f"row count mismatch (source={v.get('source_row_count')}, dest={v.get('dest_hive_row_count')})"
                )
            if not v.get("partition_count_match", True):
                warn_parts.append(
                    f"partition count mismatch (source={v.get('source_partition_count')}, dest={v.get('dest_partition_count')}) — Stale partitions on source, Run MSCK"
                )
            logger.warning(
                f"[Validation] WARNING for {v['source_table']}: {'; '.join(warn_parts)}"
            )

    has_failures = len(failed_validations) > 0

    result_dict = {
        **source_validation,
        "validation_results": validation_results,
        "_has_failures": has_failures,
        "_failure_summary": (
            f"Validation failed for {len(failed_validations)}/{len(validation_results)} table(s)"
            if has_failures
            else None
        ),
    }

    context["ti"].xcom_push(key="return_value", value=result_dict)

    if has_failures:
        raise Exception(
            f"Destination validation failed — {result_dict['_failure_summary']}. Per-table errors in tracking."
        )

    return result_dict


@task.pyspark(conn_id="spark_default")
def update_validation_status(validation_result: dict, spark) -> dict:
    """Update Iceberg tracking with validation results."""

    if not isinstance(validation_result, dict) or "run_id" not in validation_result:
        logger.warning(
            f"[update_validation_status] Skipping invalid input: {type(validation_result)}"
        )
        return {}

    config = get_config()
    tracking_db = config["tracking_database"]

    run_id = validation_result["run_id"]
    dest_db = validation_result["dest_database"]
    src_db = validation_result.get("source_database", "")

    validation_duration = validation_result.get("_task_duration", 0.0)

    for v in validation_result.get("validation_results", []):
        if v["status"] != "COMPLETED":
            continue

        per_val_dest_db = v.get("dest_database", dest_db)
        error_msg = sql_quote(v.get("error", "") or "", 2000)
        schema_diffs = sql_quote(v.get("schema_differences", "") or "", 2000)
        partition_schema_match = v.get("partition_schema_match", True)
        partition_schema_diffs = (
            sql_quote(v.get("partition_schema_differences", "") or "", 2000)
        )

        is_validated = (
            v.get("row_count_match", False)
            and v.get("partition_count_match", False)
            and v.get("schema_match", False)
            and partition_schema_match
        )
        rcm = v.get("row_count_match", True)
        has_mismatch_only = (
            not is_validated
            and v["status"] == "COMPLETED"
            and (
                rcm is False
                or not v.get("partition_count_match", True)
                or (rcm is None and v.get("schema_match", False) and partition_schema_match)
            )
        )
        final_overall_status = (
            "VALIDATED"
            if is_validated
            else (
                "VALIDATED_WITH_WARNINGS" if has_mismatch_only else "VALIDATION_FAILED"
            )
        )
        # A zero-row table is EMPTY_SOURCE whether or not DistCp copied a schema-only file.
        # update_distcp_status normalizes only when nothing was copied, so the first run into
        # an empty destination ended VALIDATED and every re-run EMPTY_SOURCE. Zero rows on
        # both sides is the run-independent test; a source with unregistered partitions
        # counts 0 in the metastore but its destination does not, so it stays as it was.
        if (
            is_validated
            and v.get("source_row_count") == 0
            and v.get("dest_hive_row_count") == 0
        ):
            final_overall_status = "EMPTY_SOURCE"

        if v["status"] == "FAILED":
            error_message_sql = f"'{error_msg}'"
        elif not is_validated and v.get("error"):
            mismatch_msg = sql_quote(str(v["error"]), 2000)
            error_message_sql = f"'{mismatch_msg}'"
        elif is_validated:
            error_message_sql = "NULL"
        else:
            error_message_sql = "error_message"

        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET validation_status = '{v['status']}',
                validation_completed_at = current_timestamp(),
                validation_duration_seconds = {validation_duration},
                source_row_count = {'NULL' if v.get('source_row_count', 0) is None else v.get('source_row_count', 0)},
                dest_hive_row_count = {v.get('dest_hive_row_count', 0)},
                source_partition_count = {v.get('source_partition_count', 0)},
                dest_partition_count = {v.get('dest_partition_count', 0)},
                row_count_match = {'NULL' if v.get('row_count_match', False) is None else str(v.get('row_count_match', False)).lower()},
                partition_count_match = {str(v.get('partition_count_match', False)).lower()},
                schema_match = {str(v.get('schema_match', False)).lower()},
                schema_differences = '{schema_diffs}',
                partition_schema_match = {str(partition_schema_match).lower()},
                partition_schema_differences = '{partition_schema_diffs}',
                overall_status = CASE
                    WHEN overall_status = 'FAILED' THEN overall_status
                    WHEN overall_status = 'EMPTY_SOURCE' THEN overall_status
                    {_PRESERVE_SKIPPABLE_STATUS_SQL}
                    ELSE '{final_overall_status}'
                END,
                error_message = CASE
                    WHEN overall_status = 'FAILED' THEN error_message
                    WHEN overall_status IN ({_SKIPPABLE_STATUS_SQL_IN}) THEN error_message
                    ELSE {error_message_sql}
                END,
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{src_db}'
              AND dest_database = '{per_val_dest_db}'
              AND source_table = '{v['source_table']}'
              {_slice_clause(v.get('partition_filter'))}
        """,
            task_label=f"update_validation_status:{v['source_table']}",
        )

    for v in validation_result.get("validation_results", []):
        if v.get("status") == "FAILED" and v.get("error"):
            per_table_error = sql_quote(str(v["error"])[:2000])
            per_val_dest_db = v.get("dest_database", dest_db)
            execute_with_iceberg_retry(
                spark,
                f"""
                UPDATE {tracking_db}.migration_table_status
                SET validation_status = 'FAILED',
                    overall_status = 'VALIDATION_FAILED',
                    error_message = '{per_table_error}',
                    updated_at = current_timestamp()
                WHERE run_id = '{run_id}'
                  AND source_database = '{src_db}'
                  AND dest_database = '{per_val_dest_db}'
                  AND source_table = '{v['source_table']}'
                  {_slice_clause(v.get('partition_filter'))}
                  AND validation_status IS NULL
            """,
                task_label=f"update_validation_status:failure_patch:{v['source_table']}",
            )

    # Keyed by (dest database, partition filter): each slice of a table has its own row.
    _val_processed = {
        (v["source_table"], v.get("partition_filter") or "")
        for v in validation_result.get("validation_results", [])
    }

    from collections import defaultdict

    _slot_tables_by_db = defaultdict(set)
    for t in validation_result.get("tables", []):
        _slot_tables_by_db[
            (t.get("dest_database", dest_db), t.get("partition_filter") or "")
        ].add(t["source_table"])
    if not _slot_tables_by_db:
        _slot_tables_by_db[(dest_db, "")] = set()
    for (_vpddb, _slot_pf), _slot_tbls in _slot_tables_by_db.items():
        _slot_in = (
            ", ".join(f"'{t}'" for t in _slot_tbls) if _slot_tbls else "'__no_tables__'"
        )
        _slot_done = {tbl for tbl, pf in _val_processed if pf == _slot_pf}
        _val_not_in = (
            ", ".join(f"'{t}'" for t in _slot_done) if _slot_done else "'__no_tables__'"
        )
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_table_status
            SET validation_status = 'SKIPPED',
                overall_status = CASE
                    WHEN overall_status = 'FAILED' THEN 'FAILED'
                    WHEN overall_status = 'EMPTY_SOURCE' THEN 'EMPTY_SOURCE'
                    {_PRESERVE_SKIPPABLE_STATUS_SQL}
                    ELSE 'VALIDATION_FAILED'
                END,
                error_message = COALESCE(error_message, 'Validation task did not process this table'),
                updated_at = current_timestamp()
            WHERE run_id = '{run_id}'
              AND source_database = '{src_db}'
              AND dest_database = '{_vpddb}'
              {_slice_clause(_slot_pf)}
              AND source_table IN ({_slot_in})
              AND source_table NOT IN ({_val_not_in})
              AND table_create_status = 'COMPLETED'
              AND validation_status IS NULL
        """,
            task_label=f"update_validation_status:catchall:{_vpddb}",
        )

    return validation_result


def _report_ticket_file_line(config: dict) -> str:
    """The report header's MapR ticket-file line; empty unless the run used MapR auth."""
    if config.get('auth_method', 'mapr') != 'mapr':
        return ''
    return f"            Mapr Ticket File: <strong>{config.get('mapr_ticketfile_location', '')}</strong><br>\n"


@task.pyspark(conn_id="spark_default")
def reconcile_unprocessed_tables(run_id: str, spark) -> dict:
    """Mark tables that no batch ever reported on.

    Fan-out lets a batch vanish without reporting: killed by execution_timeout
    before its XCom push, or its group's discovery XCom lost. The per-element
    catch-all in update_distcp_status cannot cover those tables because it is
    scoped to its own element's table list, so without this they would stay NULL
    and invisible for the whole run.
    """
    config = get_config()
    tracking_db = config["tracking_database"]

    unprocessed = spark.sql(f"""
        SELECT COUNT(*) AS cnt
        FROM {tracking_db}.migration_table_status
        WHERE run_id = '{run_id}'
          AND discovery_status = 'COMPLETED'
          AND distcp_status IS NULL
    """).collect()[0]["cnt"]

    if unprocessed == 0:
        logger.info("[reconcile] every discovered table has a copy status")
        return {"run_id": run_id, "unprocessed": 0}

    logger.warning(
        f"[reconcile] {unprocessed} table(s) were never processed by any batch "
        f"— marking FAILED"
    )
    execute_with_iceberg_retry(
        spark,
        f"""
        UPDATE {tracking_db}.migration_table_status
        SET distcp_status = 'FAILED',
            overall_status = CASE
                WHEN overall_status = 'EMPTY_SOURCE' THEN 'EMPTY_SOURCE'
                {_PRESERVE_SKIPPABLE_STATUS_SQL}
                ELSE 'FAILED'
            END,
            error_message = COALESCE(error_message, 'not processed by any batch'),
            updated_at = current_timestamp()
        WHERE run_id = '{run_id}'
          AND discovery_status = 'COMPLETED'
          AND distcp_status IS NULL
    """,
        task_label="reconcile_unprocessed_tables",
    )
    return {"run_id": run_id, "unprocessed": unprocessed}


@task.pyspark(conn_id="spark_default")
def generate_html_report(run_id: str, spark, cluster_setup: dict = None, **context) -> str:
    """Generate comprehensive HTML migration report."""
    from datetime import datetime

    config = get_config()
    tracking_db = config["tracking_database"]
    report_location = config["report_output_location"]

    # Get migration run info
    run_info = spark.sql(f"""
        SELECT * FROM {tracking_db}.migration_runs
        WHERE run_id = '{run_id}'
    """).collect()[0]

    # Service account actually used for this run. Prefer the value resolved on the
    # edge node during cluster_login_setup; fall back to the tracking row, then config.
    if isinstance(cluster_setup, dict):
        sa_user = str(cluster_setup.get("service_account_user_id") or "").strip()
        sa_source = str(cluster_setup.get("service_account_source") or "").strip()
    else:
        sa_user, sa_source = "", ""
    if not sa_user:
        sa_user = str(getattr(run_info, "service_account_user_id", "") or "").strip()
        sa_source = str(getattr(run_info, "service_account_source", "") or "").strip()
    if not sa_user:
        sa_user = str(config.get("service_account_user_id") or "").strip()
        sa_source = "config:service_account_user_id" if sa_user else "unknown"
    sa_display = sa_user or "not configured"
    sa_source = sa_source or "unknown"

    # Get table status
    table_status = spark.sql(f"""
        SELECT * FROM {tracking_db}.migration_table_status
        WHERE run_id = '{run_id}'
        ORDER BY source_database, source_table
    """).collect()

    # Calculate summary stats
    total_tables = len(table_status)
    successful_tables = sum(
        1
        for t in table_status
        if t.overall_status
        in ["VALIDATED", "VALIDATED_WITH_WARNINGS", "TABLE_CREATED", "EMPTY_SOURCE"]
    )
    failed_tables = sum(1 for t in table_status if "FAILED" in (t.overall_status or ""))
    not_found_tables = sum(1 for t in table_status if t.overall_status == "TABLE_NOT_FOUND")
    db_not_found_tables = sum(1 for t in table_status if t.overall_status == "DATABASE_NOT_FOUND")
    path_not_found_tables = sum(
        1 for t in table_status if t.overall_status == "SOURCE_PATH_NOT_FOUND"
    )
    corrupted_tables = sum(1 for t in table_status if t.overall_status == "TABLE_CORRUPTED")
    invalid_dest_tables = sum(
        1 for t in table_status if t.overall_status == "DESTINATION_PATH_INVALID"
    )
    # Views are an expected non-migration category, not a "missing" one. Count
    # them separately so the summary card and `_not_found_row` branch below
    # don't lump them under TABLE_NOT_FOUND.
    views_skipped_tables = sum(
        1 for t in table_status if t.overall_status == "SKIPPED_VIEW"
    )

    # Non-blocking advisory: tables whose destinations overlap (exact or nested).
    # Reported here only; migration proceeds. Downstream maintenance (orphan
    # cleanup, snapshot expiration) can affect multiple tables at once, so ops
    # needs to know.
    advisory_candidates = [
        {
            "source_database": t.source_database,
            "source_table": t.source_table,
            "source_location": getattr(t, "source_location", "") or "",
            "s3_location": getattr(t, "dest_location", "") or "",
        }
        for t in table_status
        if t.overall_status not in SKIPPABLE_DISCOVERY_ERRORS
        and (getattr(t, "dest_location", "") or "")
    ]
    destination_overlaps = find_destination_conflicts(advisory_candidates)
    for (db, tbl), message in destination_overlaps.items():
        logger.warning(f"[Advisory] {db}.{tbl}: {message}")
    total_data_gb = sum(t.s3_total_size_bytes_after or 0 for t in table_status) / (
        1024**3
    )
    total_files = sum(t.s3_file_count_after or 0 for t in table_status)
    total_rows = sum(t.source_row_count or 0 for t in table_status)
    incremental_runs = sum(1 for t in table_status if t.distcp_is_incremental)

    cluster_type = config.get("cluster_type", "MapR")

    # Generate HTML
    html = f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{cluster_type} to S3 Migration Report - {run_id}</title>
    <style>
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            margin: 0;
            padding: 20px;
            background-color: #f5f5f5;
        }}
        .container {{
            max-width: 1400px;
            margin: 0 auto;
            background-color: white;
            padding: 30px;
            border-radius: 8px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.1);
        }}
        h1 {{
            color: #2c3e50;
            border-bottom: 3px solid #3498db;
            padding-bottom: 10px;
        }}
        h2 {{
            color: #34495e;
            margin-top: 30px;
            border-bottom: 2px solid #ecf0f1;
            padding-bottom: 8px;
        }}
        .summary-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
            gap: 20px;
            margin: 20px 0;
        }}
        .summary-card {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 20px;
            border-radius: 8px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
        }}
        .summary-card.success {{
            background: linear-gradient(135deg, #11998e 0%, #38ef7d 100%);
        }}
        .summary-card.warning {{
            background: linear-gradient(135deg, #f093fb 0%, #f5576c 100%);
        }}
        .summary-card.info {{
            background: linear-gradient(135deg, #4facfe 0%, #00f2fe 100%);
        }}
        .summary-card h3 {{
            margin: 0 0 10px 0;
            font-size: 14px;
            opacity: 0.9;
        }}
        .summary-card .value {{
            font-size: 32px;
            font-weight: bold;
            margin: 0;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin: 20px 0;
            font-size: 14px;
        }}
        th {{
            background-color: #34495e;
            color: white;
            padding: 12px;
            text-align: left;
            position: sticky;
            top: 0;
        }}
        td {{
            padding: 10px 12px;
            border-bottom: 1px solid #ecf0f1;
        }}
        tr:hover {{
            background-color: #f8f9fa;
        }}
        .status-badge {{
            padding: 4px 12px;
            border-radius: 12px;
            font-size: 12px;
            font-weight: bold;
            display: inline-block;
        }}
        .status-completed {{
            background-color: #d4edda;
            color: #155724;
        }}
        .status-failed {{
            background-color: #f8d7da;
            color: #721c24;
        }}
        .status-skipped {{
            background-color: #fff3cd;
            color: #856404;
        }}
        .status-empty {{
            background-color: #e8f4fd;
            color: #1a6fa3;
        }}
        .status-not-found {{
            background-color: #e2e3e5;
            color: #6c757d;
        }}
        .status-db-not-found {{
            background-color: #ffe0b2;
            color: #8a4b00;
        }}
        .status-path-not-found {{
            background-color: #f3e5f5;
            color: #6a1b9a;
        }}
        .status-corrupted {{
            background-color: #fce4ec;
            color: #ad1457;
        }}
        .status-conflict {{
            background-color: #fff0d6;
            color: #9a5b00;
        }}
        .status-view-skipped {{
            background-color: #e0e7ff;
            color: #3730a3;
        }}
        .status-warning {{
            background-color: #fff3cd;
            color: #856404;
        }}
        .metric {{
            font-weight: bold;
            color: #2980b9;
        }}
        .duration {{
            color: #7f8c8d;
            font-size: 12px;
        }}
        .validation-pass {{
            color: #27ae60;
            font-weight: bold;
        }}
        .validation-fail {{
            color: #e74c3c;
            font-weight: bold;
        }}
        .validation-warn {{
            color: #856404;
            background-color: #fff3cd;
            font-weight: bold;
            padding: 2px 6px;
            border-radius: 4px;
        }}
        .timestamp {{
            color: #95a5a6;
            font-size: 12px;
        }}
        .compact-table th {{
            padding: 8px 6px;
            font-size: 11px;
        }}
        .compact-table td {{
            padding: 7px 6px;
            font-size: 12px;
        }}
        .section-divider {{
            margin: 40px 0;
            border-top: 2px dashed #ecf0f1;
        }}
        .advisory-box {{
            border-left: 4px solid #ffb300;
            background-color: #fff8e1;
            padding: 15px 20px;
            margin: 20px 0;
            border-radius: 4px;
        }}
        .advisory-box p {{
            margin: 0 0 10px 0;
            color: #6b4a00;
        }}
        .advisory-box table {{
            width: 100%;
            border-collapse: collapse;
            margin-top: 10px;
            background: white;
        }}
        .advisory-box th, .advisory-box td {{
            padding: 8px 10px;
            border: 1px solid #ffe0a3;
            text-align: left;
            font-size: 12px;
            vertical-align: top;
        }}
        .advisory-box th {{
            background-color: #ffecb3;
            color: #5a3d00;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>{cluster_type} to S3 Migration Report</h1>

        <div class="timestamp">
            Generated: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC<br>
            Run ID: <strong>{run_id}</strong><br>
            DAG Run: <strong>{run_info.dag_run_id}</strong><br>
            Tenant: <strong>{config.get('tenant') or 'default'}</strong><br>
            Service Account: <strong>{sa_display}</strong> <span style="opacity:0.7">({sa_source})</span><br>
{_report_ticket_file_line(config)}"""

    html += f"""
        </div>

        <h2>Migration Summary</h2>
        <div class="summary-grid">
            <div class="summary-card">
                <h3>TOTAL TABLES</h3>
                <p class="value">{total_tables}</p>
            </div>
            <div class="summary-card success">
                <h3>SUCCESSFUL</h3>
                <p class="value">{successful_tables}</p>
            </div>
            <div class="summary-card warning">
                <h3>FAILED</h3>
                <p class="value">{failed_tables}</p>
            </div>
            <div class="summary-card">
                <h3>NOT FOUND ON SOURCE</h3>
                <p class="value">{not_found_tables}</p>
            </div>
            <div class="summary-card">
                <h3>DATABASE NOT FOUND</h3>
                <p class="value">{db_not_found_tables}</p>
            </div>
            <div class="summary-card">
                <h3>SOURCE PATH MISSING</h3>
                <p class="value">{path_not_found_tables}</p>
            </div>
            <div class="summary-card">
                <h3>TABLE CORRUPTED</h3>
                <p class="value">{corrupted_tables}</p>
            </div>
            <div class="summary-card">
                <h3>INVALID DESTINATION PATH</h3>
                <p class="value">{invalid_dest_tables}</p>
            </div>
            <div class="summary-card">
                <h3>VIEWS SKIPPED</h3>
                <p class="value">{views_skipped_tables}</p>
            </div>
            <div class="summary-card info">
                <h3>TOTAL DATA</h3>
                <p class="value">{total_data_gb:.6f} GB</p>
            </div>
            <div class="summary-card info">
                <h3>TOTAL FILES</h3>
                <p class="value">{total_files:,}</p>
            </div>
            <div class="summary-card info">
                <h3>TOTAL ROWS</h3>
                <p class="value">{total_rows:,}</p>
            </div>
            <div class="summary-card">
                <h3>INCREMENTAL RUNS</h3>
                <p class="value">{incremental_runs}</p>
            </div>
        </div>

        <div class="section-divider"></div>
"""

    if destination_overlaps:
        own_dest = {
            (c["source_database"], c["source_table"]): c["s3_location"].rstrip("/")
            for c in advisory_candidates
        }
        own_source = {
            (c["source_database"], c["source_table"]): c["source_location"]
            for c in advisory_candidates
        }
        advisory_rows = ""
        for (db, tbl) in sorted(destination_overlaps):
            peers_text = destination_overlaps[(db, tbl)].split("conflicts with: ", 1)[-1]
            advisory_rows += f"""
                <tr>
                    <td>{html_escape(db)}</td>
                    <td><strong>{html_escape(tbl)}</strong></td>
                    <td>{html_escape(own_source.get((db, tbl), ""))}</td>
                    <td>{html_escape(own_dest.get((db, tbl), ""))}</td>
                    <td>{html_escape(peers_text)}</td>
                </tr>"""
        html += f"""
        <h2>Advisories</h2>
        <div class="advisory-box">
            <p><strong>{len(destination_overlaps)} table(s) have destinations that overlap with another table's destination.</strong>
            Migration proceeded as configured; the source layout already contains these overlaps.
            Downstream maintenance (orphan-file cleanup, snapshot expiration, path listing) can affect
            multiple tables at once — coordinate accordingly.</p>
            <table>
                <thead>
                    <tr>
                        <th>Database</th>
                        <th>Table</th>
                        <th>Source Path</th>
                        <th>Destination</th>
                        <th>Overlaps With</th>
                    </tr>
                </thead>
                <tbody>{advisory_rows}
                </tbody>
            </table>
        </div>

        <div class="section-divider"></div>
"""

    validation_summary_data = spark.sql(f"""
        SELECT
            COUNT(*) as total_tables_validated,
            SUM(CASE WHEN row_count_match = true AND partition_count_match = true AND schema_match = true THEN 1 ELSE 0 END) as tables_passed_validation,
            SUM(CASE WHEN row_count_match = false OR partition_count_match = false OR schema_match = false THEN 1 ELSE 0 END) as tables_failed_validation,
            SUM(CASE WHEN row_count_match = false THEN 1 ELSE 0 END) as total_row_count_mismatches,
            SUM(CASE WHEN partition_count_match = false THEN 1 ELSE 0 END) as total_partition_count_mismatches,
            SUM(CASE WHEN schema_match = false OR partition_schema_match = false THEN 1 ELSE 0 END) as total_schema_mismatches
        FROM {tracking_db}.migration_table_status
        WHERE run_id = '{run_id}'
          AND validation_status = 'COMPLETED'
    """).collect()

    file_metrics_data = spark.sql(f"""
        SELECT
            SUM(CASE WHEN file_size_match = true THEN 1 ELSE 0 END)  as tables_size_match,
            SUM(CASE WHEN file_size_match = false THEN 1 ELSE 0 END) as tables_size_mismatch,
            SUM(CASE WHEN file_count_match = true THEN 1 ELSE 0 END)  as tables_file_count_match,
            SUM(CASE WHEN file_count_match = false THEN 1 ELSE 0 END) as tables_file_count_mismatch,
            SUM(source_total_size_bytes) as total_source_bytes,
            SUM(s3_total_size_bytes_after) as total_dest_bytes
        FROM {tracking_db}.migration_table_status
        WHERE run_id = '{run_id}'
          AND distcp_status = 'COMPLETED'
    """).collect()

    fm = file_metrics_data[0] if file_metrics_data else None

    if validation_summary_data and validation_summary_data[0]["total_tables_validated"]:
        vs = validation_summary_data[0]

        size_match_count = (fm.tables_size_match or 0) if fm else 0
        size_mismatch_count = (fm.tables_size_mismatch or 0) if fm else 0
        fcount_match_count = (fm.tables_file_count_match or 0) if fm else 0
        fcount_mismatch_count = (fm.tables_file_count_mismatch or 0) if fm else 0
        total_src_gb = (fm.total_source_bytes or 0) / (1024**3) if fm else 0.0
        total_dest_gb = (fm.total_dest_bytes or 0) / (1024**3) if fm else 0.0
        size_diff_pct = (
            abs(total_src_gb - total_dest_gb) / total_src_gb * 100
            if total_src_gb > 0
            else 0.0
        )

        html += f"""
    <div class="section-divider"></div>
    <h2>Metadata Validation Summary</h2>
    <div class="summary-grid">
        <div class="summary-card info">
            <h3>TABLES VALIDATED</h3>
            <p class="value">{vs.total_tables_validated}</p>
        </div>
        <div class="summary-card success">
            <h3>PASSED VALIDATION</h3>
            <p class="value">{vs.tables_passed_validation}</p>
        </div>
        <div class="summary-card warning">
            <h3>FAILED VALIDATION</h3>
            <p class="value">{vs.tables_failed_validation}</p>
        </div>
        <div class="summary-card warning">
            <h3>ROW COUNT MISMATCHES</h3>
            <p class="value">{vs.total_row_count_mismatches}</p>
        </div>
        <div class="summary-card warning">
            <h3>PARTITION MISMATCHES</h3>
            <p class="value">{vs.total_partition_count_mismatches}</p>
        </div>
        <div class="summary-card warning">
            <h3>SCHEMA MISMATCHES</h3>
            <p class="value">{vs.total_schema_mismatches}</p>
        </div>
    </div>

    <h2>Data Validation Summary</h2>
    <div class="summary-grid">
        <div class="summary-card {'success' if size_mismatch_count == 0 else 'warning'}">
            <h3>SIZE MATCH</h3>
            <p class="value">{size_match_count} / {size_match_count + size_mismatch_count}</p>
        </div>
        <div class="summary-card {'success' if fcount_mismatch_count == 0 else 'warning'}">
            <h3>FILE COUNT MATCH</h3>
            <p class="value">{fcount_match_count} / {fcount_match_count + fcount_mismatch_count}</p>
        </div>
        <div class="summary-card info">
            <h3>SOURCE SIZE</h3>
            <p class="value">{total_src_gb:.6f} GB</p>
        </div>
        <div class="summary-card info">
            <h3>DEST SIZE</h3>
            <p class="value">{total_dest_gb:.6f} GB</p>
        </div>
        <div class="summary-card {'success' if size_diff_pct < 1.0 else 'warning'}">
            <h3>SIZE DELTA</h3>
            <p class="value">{size_diff_pct:.2f}%</p>
        </div>
    </div>
"""
    else:
        html += """
        <p style="color: #95a5a6; font-style: italic;">No validation summary available for this run.</p>
"""

    html += """
        <div class="section-divider"></div>

        <h2>Table Migration Details</h2>
        <table>
            <thead>
                <tr>
                    <th>Database</th>
                    <th>Table</th>
                    <th>Status</th>
                    <th>Partition Filter</th>
                    <th>Discovery</th>
                    <th>DistCp</th>
                    <th>Table Create</th>
                    <th>Validation</th>
                    <th>Format</th>
                    <th>Total Duration</th>
                </tr>
            </thead>
            <tbody>
"""

    for t in table_status:
        status = t.overall_status or ""
        if status == "TABLE_NOT_FOUND":
            status_class = "status-not-found"
            status_label = status
        elif status == "DATABASE_NOT_FOUND":
            status_class = "status-db-not-found"
            status_label = status
        elif status == "SOURCE_PATH_NOT_FOUND":
            status_class = "status-path-not-found"
            status_label = status
        elif status == "TABLE_CORRUPTED":
            status_class = "status-corrupted"
            status_label = status
        elif status == "DESTINATION_PATH_INVALID":
            status_class = "status-conflict"
            status_label = status
        elif status == "SKIPPED_VIEW":
            status_class = "status-view-skipped"
            status_label = status
        elif "VALIDATED_WITH_WARNINGS" in status:
            status_class = "status-warning"
            status_label = status
        elif "EMPTY_SOURCE" in status:
            status_class = "status-empty"
            status_label = status
        elif "VALIDATED" in status or "TABLE_CREATED" in status:
            status_class = "status-completed"
            status_label = status
        elif status == "SKIPPED":
            status_class = "status-skipped"
            status_label = status
        else:
            status_class = "status-failed"
            status_label = status

        discovery_dur = (
            f"{t.discovery_duration_seconds:.1f}s"
            if t.discovery_duration_seconds
            else "N/A"
        )
        distcp_dur = (
            f"{t.distcp_duration_seconds:.1f}s" if t.distcp_duration_seconds else "N/A"
        )
        distcp_detail = (
            f"<br><small>{t.distcp_bytes_copied/(1024**2):.1f} MB, {t.distcp_files_copied:,} files</small>"
            if t.distcp_bytes_copied
            else ""
        )
        _distcp_mappers = getattr(t, "distcp_mappers", None)
        _distcp_bandwidth = getattr(t, "distcp_bandwidth_mbps", None)
        if _distcp_mappers is not None and _distcp_bandwidth is not None:
            distcp_detail += (
                f"<br><small style='color:#7f8c8d;'>{_distcp_mappers} mappers "
                f"&times; {_distcp_bandwidth} MB/s</small>"
            )
        if t.distcp_is_incremental:
            distcp_dur += " <span style='background-color: #fff3cd; padding: 2px 6px; border-radius: 4px; font-size: 10px;'>INCREMENTAL</span>"
        yarn_app_id_val = getattr(t, "yarn_application_id", None) or ""
        _yarn_ids = [x for x in yarn_app_id_val.split(",") if x]
        if len(_yarn_ids) > 1:
            _yarn_list = "".join(
                f"<div style='font-family:monospace;color:#666;font-size:11px;'>{i}</div>"
                for i in _yarn_ids
            )
            yarn_app_detail = f"<br><details style='font-size:11px;color:#666;'><summary style='cursor:pointer;color:#2980b9;'>{len(_yarn_ids)} YARN app IDs</summary>{_yarn_list}</details>"
        elif _yarn_ids:
            yarn_app_detail = f"<br><small style='font-family:monospace;color:#666;'>{_yarn_ids[0]}</small>"
        else:
            yarn_app_detail = ""
        table_dur = (
            f"{t.table_create_duration_seconds:.1f}s"
            if t.table_create_duration_seconds
            else "N/A"
        )
        val_dur = (
            f"{t.validation_duration_seconds:.1f}s"
            if t.validation_duration_seconds
            else "N/A"
        )

        total_dur = (
            (t.discovery_duration_seconds or 0)
            + (t.distcp_duration_seconds or 0)
            + (t.table_create_duration_seconds or 0)
            + (t.validation_duration_seconds or 0)
        )

        pf_display = t.partition_filter or ""
        if pf_display:
            fpc = t.filtered_partition_count
            pf_display = f"<span style='background-color:#e8f4fd;color:#1a6fa3;padding:2px 6px;border-radius:4px;font-size:11px;font-weight:bold;'>{pf_display}</span>"
            if fpc is not None:
                pf_display += f"<br><small style='color:#7f8c8d;'>({fpc} partition{'s' if fpc != 1 else ''})</small>"
        else:
            pf_display = "<span style='color:#bdc3c7;font-size:11px;'>—</span>"

        _empty_names_raw = (getattr(t, "empty_partition_names", None) or "").strip()
        if _empty_names_raw:
            _empty_list = [p for p in _empty_names_raw.split(", ") if p]
            _empty_preview = ", ".join(_empty_list[:3]) + (" ..." if len(_empty_list) > 3 else "")
            _empty_safe = _empty_names_raw.replace("<", "&lt;").replace(">", "&gt;")
            _empty_preview_safe = _empty_preview.replace("<", "&lt;").replace(">", "&gt;")
            pf_display += (
                f"<br><small style='color:#c0392b;' title='{_empty_safe}'>"
                f"{len(_empty_list)} empty: {_empty_preview_safe}</small>"
            )

        html += f"""
                <tr>
                    <td>{t.source_database}</td>
                    <td><strong>{t.source_table}</strong></td>
                    <td><span class="status-badge {status_class}">{status_label}</span></td>
                    <td>{pf_display}</td>
                    <td class="duration">{discovery_dur}</td>
                    <td class="duration">{distcp_dur}{distcp_detail}{yarn_app_detail}</td>
                    <td class="duration">{table_dur}</td>
                    <td class="duration">{val_dur}</td>
                    <td>{t.file_format or 'N/A'}</td>
                    <td class="metric">{total_dur:.1f}s</td>
                </tr>
"""

    html += """
            </tbody>
        </table>

        <div class="section-divider"></div>

        <h2>Metadata Validation Results</h2>
        <table>
            <thead>
                <tr>
                    <th>Database</th>
                    <th>Table</th>
                    <th>Partition Filter</th>
                    <th>Source Rows</th>
                    <th>Dest Hive Rows</th>
                    <th>Row Count Match</th>
                    <th>Source Partitions</th>
                    <th>Dest Partitions</th>
                    <th>Partition Match</th>
                    <th>Schema Match</th>
                </tr>
            </thead>
            <tbody>
"""

    def _not_found_row(t, colspan):
        pf = t.partition_filter or '<span style="color:#bdc3c7;font-size:11px;">—</span>'
        if t.overall_status == "DATABASE_NOT_FOUND":
            badge_class = "status-db-not-found"
            badge_label = "DATABASE_NOT_FOUND"
        elif t.overall_status == "SOURCE_PATH_NOT_FOUND":
            badge_class = "status-path-not-found"
            badge_label = "SOURCE_PATH_NOT_FOUND"
        elif t.overall_status == "TABLE_CORRUPTED":
            badge_class = "status-corrupted"
            badge_label = "TABLE_CORRUPTED"
        elif t.overall_status == "DESTINATION_PATH_INVALID":
            badge_class = "status-conflict"
            badge_label = t.overall_status
        elif t.overall_status == "SKIPPED_VIEW":
            badge_class = "status-view-skipped"
            badge_label = "SKIPPED_VIEW"
        else:
            badge_class = "status-not-found"
            badge_label = "TABLE_NOT_FOUND"
        # The location is the actionable detail here; error_message is the full
        # (possibly multi-line) Spark exception.
        detail = ""
        if t.overall_status == "SOURCE_PATH_NOT_FOUND":
            reason = t.source_location or t.error_message or ""
            if reason:
                detail = (
                    ' <span style="color:#6c757d;font-size:11px;">'
                    f"{html_escape(str(reason))}</span>"
                )
        elif (
            t.overall_status in ("TABLE_CORRUPTED", "DESTINATION_PATH_INVALID")
            and t.error_message
        ):
            # The message names the missing schema part (corrupted) or the
            # unusable path, which the owner needs to act on.
            detail = (
                ' <span style="color:#6c757d;font-size:11px;">'
                f"{html_escape(str(t.error_message))}</span>"
            )
        elif t.overall_status == "SKIPPED_VIEW":
            # Views aren't an error — show their type so the reader knows this
            # is intentional (VIRTUAL_VIEW vs MATERIALIZED_VIEW).
            tt = getattr(t, "table_type", "") or ""
            if tt:
                detail = (
                    ' <span style="color:#6c757d;font-size:11px;">'
                    f"{html_escape(str(tt))}</span>"
                )
        return f"""
                    <tr>
                        <td>{t.source_database}</td>
                        <td><strong>{t.source_table}</strong></td>
                        <td>{pf}</td>
                        <td colspan="{colspan}">
                            <span class="status-badge {badge_class}">{badge_label}</span>{detail}
                        </td>
                    </tr>
    """

    for t in table_status:
        if t.overall_status in SKIPPABLE_DISCOVERY_ERRORS:
            html += _not_found_row(t, 7)
            continue
        if not t.validation_status:
            html += f"""
                    <tr>
                        <td>{t.source_database}</td>
                        <td><strong>{t.source_table}</strong></td>
                        <td>{t.partition_filter or '<span style="color:#bdc3c7;font-size:11px;">—</span>'}</td>
                        <td colspan="7" style="color:#7f8c8d;font-style:italic;font-size:12px;">
                            Skipped: {t.error_message or 'upstream task did not complete'}
                        </td>
                    </tr>
    """
            continue

        if t.row_count_match is None or t.source_row_count is None:
            row_match_class = "validation-warn"
            row_match_icon = "not checked"
        elif t.row_count_match:
            row_match_class = "validation-pass"
            row_match_icon = "✓ PASS"
        elif not t.partition_count_match:
            row_match_class = "validation-warn"
            row_match_icon = "⚠ WARN: Data mismatch. Check source data accuracy."
        else:
            row_match_class = "validation-warn"
            row_match_icon = "⚠ WARN: Data mismatch. Check source data accuracy."

        part_match_class = (
            "validation-pass" if t.partition_count_match else "validation-warn"
        )
        if t.partition_count_match:
            part_match_icon = "✓ PASS"
        elif t.row_count_match:
            part_match_icon = "⚠ WARN: Stale partitions on source, Run MSCK"
        else:
            part_match_icon = "⚠ WARN: Data mismatch. Check source data accuracy."

        # Schema Match covers BOTH the non-partition columns (schema_match) and the
        # partition columns (partition_schema_match). partition_schema_match is NULL
        # for older runs / non-partitioned tables — treated as "no mismatch".
        part_schema_match_val = getattr(t, "partition_schema_match", None)
        part_schema_diffs_val = getattr(t, "partition_schema_differences", "") or ""
        schema_ok = bool(t.schema_match) and (part_schema_match_val is not False)
        if schema_ok:
            schema_match_class = "validation-pass"
            schema_match_icon = "✓ PASS"
        else:
            schema_match_class = "validation-fail"
            schema_match_icon = "✗ FAIL"
            if part_schema_match_val is False and part_schema_diffs_val:
                schema_match_icon += (
                    f"<br><small style='color:#7f8c8d;'>{part_schema_diffs_val[:120]}</small>"
                )

        html += f"""
                <tr>
                    <td>{t.source_database}</td>
                    <td><strong>{t.source_table}</strong></td>
                    <td>{t.partition_filter or '<span style="color:#bdc3c7;font-size:11px;">—</span>'}</td>
                    <td class="metric">{'not checked' if t.source_row_count is None else format(t.source_row_count, ',')}</td>
                    <td class="metric">{(t.dest_hive_row_count or 0):,}</td>
                    <td class="{row_match_class}">{row_match_icon}</td>
                    <td class="metric">{t.source_partition_count or 0}</td>
                    <td class="metric">{t.dest_partition_count or 0}</td>
                    <td class="{part_match_class}">{part_match_icon}</td>
                    <td class="{schema_match_class}">{schema_match_icon}</td>
                </tr>
"""
    html += f"""
            </tbody>
        </table>

        <div class="section-divider"></div>

        <h2>Data Validation Results</h2>
        <table class="compact-table">
            <thead>
                <tr>
                    <th>Database</th>
                    <th>Table</th>
                    <th>Partition Filter</th>
                    <th>{cluster_type}<br>Size (GB)</th>
                    <th>S3 Size<br>Before (GB)</th>
                    <th>S3 Size<br>After (GB)</th>
                    <th>S3 Size<br>Transferred (GB)</th>
                    <th>Size<br>Match</th>
                    <th>{cluster_type}<br>Files</th>
                    <th>S3 Files<br>Before</th>
                    <th>S3 Files<br>After</th>
                    <th>S3 Files<br>Transferred</th>
                    <th>File Count<br>Match</th>
                </tr>
            </thead>
            <tbody>
"""

    for t in table_status:
        if t.overall_status in SKIPPABLE_DISCOVERY_ERRORS:
            html += _not_found_row(t, 10)
            continue
        if not t.distcp_status or t.distcp_status == "SKIPPED":
            html += f"""
                    <tr>
                        <td>{t.source_database}</td>
                        <td><strong>{t.source_table}</strong></td>
                        <td>{t.partition_filter or '<span style="color:#bdc3c7;font-size:11px;">—</span>'}</td>
                        <td colspan="10" style="color:#7f8c8d;font-style:italic;font-size:12px;">
                            Skipped: {t.error_message or 'partition filter matched 0 partitions or upstream failure'}
                        </td>
                    </tr>
    """
            continue
        if t.distcp_status == "EMPTY_SOURCE":
            html += f"""
                <tr>
                    <td>{t.source_database}</td>
                    <td><strong>{t.source_table}</strong></td>
                    <td>{t.partition_filter or '<span style="color:#bdc3c7;font-size:11px;">—</span>'}</td>
                    <td colspan="10" style="color:var(--color-text-secondary);font-style:italic;font-size:12px;">
                        Empty source: No data transferred
                    </td>
                </tr>
"""
            continue

        source_total_size_gb = (t.source_total_size_bytes or 0) / (1024**3)
        s3_size_before_gb = (t.s3_total_size_bytes_before or 0) / (1024**3)
        s3_size_after_gb = (t.s3_total_size_bytes_after or 0) / (1024**3)
        s3_transferred_gb = (t.s3_bytes_transferred or 0) / (1024**3)

        size_match_class = "validation-pass" if t.file_size_match else "validation-fail"
        size_match_icon = "✓ PASS" if t.file_size_match else "✗ FAIL"

        count_match_class = (
            "validation-pass" if t.file_count_match else "validation-fail"
        )
        count_match_icon = "✓ PASS" if t.file_count_match else "✗ FAIL"

        html += f"""
                <tr>
                    <td>{t.source_database}</td>
                    <td><strong>{t.source_table}</strong></td>
                    <td>{t.partition_filter or '<span style="color:#bdc3c7;font-size:11px;">—</span>'}</td>
                    <td class="metric">{source_total_size_gb:.6f}</td>
                    <td class="metric">{s3_size_before_gb:.6f}</td>
                    <td class="metric">{s3_size_after_gb:.6f}</td>
                    <td class="metric">{s3_transferred_gb:.6f}</td>
                    <td class="{size_match_class}">{size_match_icon}</td>
                    <td class="metric">{(t.source_file_count or 0):,}</td>
                    <td class="metric">{(t.s3_file_count_before or 0):,}</td>
                    <td class="metric">{(t.s3_file_count_after or 0):,}</td>
                    <td class="metric">{(t.s3_files_transferred or 0):,}</td>
                    <td class="{count_match_class}">{count_match_icon}</td>
                </tr>
"""

    html += """
            </tbody>
        </table>

        <div class="section-divider"></div>

        <h2>Performance Metrics</h2>
        <table>
            <thead>
                <tr>
                    <th>Database</th>
                    <th>Table</th>
                    <th>Data Volume</th>
                    <th>DistCp Speed</th>
                    <th>Rows/Second</th>
                    <th>End-to-End Duration</th>
                </tr>
            </thead>
            <tbody>
"""

    for t in table_status:
        if t.overall_status in SKIPPABLE_DISCOVERY_ERRORS:
            continue
        data_gb = (t.s3_total_size_bytes_after or 0) / (1024**3)
        distcp_speed = (
            (t.s3_total_size_bytes_after or 0)
            / (1024**2)
            / (t.distcp_duration_seconds or 1)
        )

        total_dur = (
            (t.discovery_duration_seconds or 0)
            + (t.distcp_duration_seconds or 0)
            + (t.table_create_duration_seconds or 0)
            + (t.validation_duration_seconds or 0)
        )

        rows_per_sec = (t.source_row_count or 0) / (total_dur or 1)

        html += f"""
                <tr>
                    <td>{t.source_database}</td>
                    <td><strong>{t.source_table}</strong></td>
                    <td class="metric">{data_gb:.6f} GB</td>
                    <td class="metric">{distcp_speed:.6f} MB/s</td>
                    <td class="metric">{rows_per_sec:,.0f}</td>
                    <td class="metric">{total_dur:.1f}s ({total_dur/60:.1f}m)</td>
                </tr>
"""

    html += f"""
            </tbody>
        </table>

        <div style="margin-top: 50px; padding-top: 20px; border-top: 1px solid #ecf0f1; color: #95a5a6; font-size: 12px;">
            <p>This report was automatically generated by the {cluster_type} to S3 Migration DAG.</p>
        </div>
    </div>
</body>
</html>
"""

    # Write HTML to S3
    portal_run_id = context.get('params', {}).get('run_id') or run_id
    report_filename = f"{portal_run_id}_report.html"
    report_path = f"{report_location}/{report_filename}"

    # Use Spark to write HTML
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI(report_path), hadoop_conf
    )

    output_path = spark._jvm.org.apache.hadoop.fs.Path(report_path)
    output_stream = fs.create(output_path, True)
    output_stream.write(html.encode("utf-8"))
    output_stream.close()

    return {
        "report_path": report_path,
        "destination_overlap_count": len(destination_overlaps),
    }


@task.pyspark(conn_id="spark_default")
def cleanup_checkpoints(run_id: str, spark) -> dict:
    """Delete this run's DistCp and discovery checkpoints; best-effort, never raises.

    Only task retries and update_distcp_status read them, so they stop being useful when the run ends.
    """
    try:
        config = get_config()
        prefixes = _checkpoint_run_prefixes(config, run_id)
        _delete_spark_checkpoint_prefixes(spark, prefixes)
        logger.info(f"[cleanup_checkpoints] Deleted {prefixes}")
        return {"run_id": run_id, "deleted": prefixes}
    except Exception as e:
        logger.warning(f"[cleanup_checkpoints] Could not delete checkpoints for {run_id}: {e}")
        return {"run_id": run_id, "deleted": [], "error": str(e)}


@task.pyspark(conn_id="spark_default")
def finalize_run(run_id: str, spark, cluster_setup: dict = None) -> dict:
    """Finalize migration run - update stats in Iceberg tracking."""
    config = get_config()
    tracking_db = config["tracking_database"]

    stats = {"total": 0, "successful": 0, "failed": 0, "not_found": 0, "views_skipped": 0}
    final_status = "FAILED"

    try:
        # not_found covers every SKIPPABLE_DISCOVERY_ERRORS variant EXCEPT
        # SKIPPED_VIEW: views are an expected non-migration category, so having
        # them alone shouldn't flip the run to COMPLETED_WITH_MISSING.
        stats_result = spark.sql(f"""
            SELECT
                COUNT(*) as total,
                SUM(CASE WHEN overall_status IN ('VALIDATED', 'VALIDATED_WITH_WARNINGS', 'TABLE_CREATED', 'EMPTY_SOURCE', {_SKIPPABLE_STATUS_SQL_IN}) THEN 1 ELSE 0 END) as successful,
                SUM(CASE WHEN overall_status IN ('FAILED', 'VALIDATION_FAILED') THEN 1 ELSE 0 END) as failed,
                SUM(CASE WHEN overall_status IN ({_SKIPPABLE_STATUS_SQL_IN}) AND overall_status != 'SKIPPED_VIEW' THEN 1 ELSE 0 END) as not_found,
                SUM(CASE WHEN overall_status = 'SKIPPED_VIEW' THEN 1 ELSE 0 END) as views_skipped
            FROM {tracking_db}.migration_table_status
            WHERE run_id = '{run_id}'
        """).collect()

        if not stats_result or stats_result[0]["total"] == 0:
            logger.warning(
                f"[finalize_run] No table records found for run_id '{run_id}'. "
                f"Upstream tasks (discover/distcp) likely failed before writing any records."
            )
            final_status = "FAILED"
        else:
            stats = {
                "total": stats_result[0]["total"] or 0,
                "successful": stats_result[0]["successful"] or 0,
                "failed": stats_result[0]["failed"] or 0,
                "not_found": stats_result[0]["not_found"] or 0,
                "views_skipped": stats_result[0]["views_skipped"] or 0,
            }
            if stats["failed"] > 0:
                final_status = "COMPLETED_WITH_FAILURES"
            elif stats["not_found"] > 0:
                final_status = "COMPLETED_WITH_MISSING"
            else:
                final_status = "COMPLETED"

    except Exception as e:
        logger.error(f"[finalize_run] Failed to query migration_table_status: {str(e)}")
        final_status = "FAILED"

    try:
        execute_with_iceberg_retry(
            spark,
            f"""
            UPDATE {tracking_db}.migration_runs
            SET status = '{final_status}',
                completed_at = current_timestamp(),
                total_tables = {stats['total']},
                successful_tables = {stats['successful']},
                failed_tables = {stats['failed']}
            WHERE run_id = '{run_id}'
        """,
            task_label="finalize_run:update_migration_runs",
        )

        if isinstance(cluster_setup, dict) and cluster_setup.get("service_account_user_id"):
            _sa = sql_quote(str(cluster_setup["service_account_user_id"]))
            _sa_src = sql_quote(str(cluster_setup.get("service_account_source") or "unknown"))
            execute_with_iceberg_retry(
                spark,
                f"""
                UPDATE {tracking_db}.migration_runs
                SET service_account_user_id = '{_sa}',
                    service_account_source = '{_sa_src}'
                WHERE run_id = '{run_id}'
            """,
                task_label="finalize_run:update_service_account",
            )
            logger.info(f"[finalize_run] Service account recorded: {_sa} ({_sa_src})")

        logger.info(
            f"[finalize_run] Run '{run_id}' finalized with status '{final_status}'. "
            f"total={stats['total']}, successful={stats['successful']}, failed={stats['failed']}"
        )

    except Exception as e:
        logger.error(
            f"[finalize_run] Failed to update migration_runs for run_id '{run_id}': {str(e)}"
        )
        raise

    discovery_failed_rows = spark.sql(f"""
        SELECT source_table
        FROM {tracking_db}.migration_table_status
        WHERE run_id = '{run_id}' AND discovery_status = 'FAILED'
        ORDER BY source_table
    """).collect()
    if len(discovery_failed_rows) > 0:
        from airflow.exceptions import AirflowFailException

        names = ", ".join(r["source_table"] for r in discovery_failed_rows[:10])
        raise AirflowFailException(
            f"Discovery failed for {len(discovery_failed_rows)} table(s): {names}. "
            f"All other tables were processed; see report."
        )

    return {
        "run_id": run_id,
        "status": final_status,
        "total": stats["total"],
        "successful": stats["successful"],
        "failed": stats["failed"],
    }


# Disabled for now as logs must remain in temp_dir for validation checks.
# Can be revisited as a future enhancement.
'''
@task
def cleanup_edge(cluster_setup: dict, run_id: str) -> dict:
    """Clean up temp files on edge node."""
    config = get_config()
    ssh = SSHHook(ssh_conn_id=config['ssh_conn_id'])
    temp_dir = cluster_setup.get('temp_dir', '')

    if temp_dir:
        try:
            with ssh.get_conn() as client:
                _, stdout, _ = client.exec_command(f"rm -rf {temp_dir}", timeout=60)
                stdout.channel.recv_exit_status()
        except Exception:
            pass

    return {'cleaned': temp_dir}
'''


@task.pyspark(conn_id="spark_default")
def send_migration_report_email(report_result: dict, run_id: str, spark) -> dict:
    """Send HTML migration report via email using SMTP."""

    config = get_config()
    smtp_conn_id = config.get("smtp_conn_id", "smtp_default")
    recipients_str = config.get("email_recipients", "")

    if not recipients_str:
        logger.warning(
            "[Email] No recipients configured in 'migration_email_recipients' variable. Skipping email."
        )
        return {"sent": False, "reason": "no_recipients"}

    recipients = [r.strip() for r in recipients_str.split(",") if r.strip()]
    report_path = report_result.get("report_path", "")
    overlap_count = int(report_result.get("destination_overlap_count") or 0)

    try:
        import os
        import tempfile

        from airflow.utils.email import send_email

        logger.info(f"[Email] Reading HTML report from S3: {report_path}")
        hadoop_conf = spark._jsc.hadoopConfiguration()
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI(report_path), hadoop_conf
        )
        s3_path_obj = spark._jvm.org.apache.hadoop.fs.Path(report_path)
        reader = spark._jvm.java.io.BufferedReader(
            spark._jvm.java.io.InputStreamReader(fs.open(s3_path_obj), "UTF-8")
        )
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
        reader.close()
        html_content = "\n".join(lines)

        tmp = tempfile.NamedTemporaryFile(
            mode="w", suffix=".html", prefix=f"{run_id}_report_", delete=False
        )
        tmp.write(html_content)
        tmp.close()

        subject = f"Migration Report - {run_id}"
        advisory_html = ""
        if overlap_count:
            subject += f" (advisories: {overlap_count})"
            advisory_html = (
                f'<p style="padding:10px;border-left:4px solid #ffb300;background:#fff8e1;">'
                f"<strong>Advisories:</strong> {overlap_count} table(s) have destinations that "
                "overlap with another table's destination. See the <em>Advisories</em> section "
                "of the attached report for details.</p>"
            )
        send_email(
            to=recipients,
            subject=subject,
            html_content=(
                f"<p>Please find the migration report for run <strong>{run_id}</strong> attached.</p>"
                f"{advisory_html}"
            ),
            files=[tmp.name],
            conn_id=smtp_conn_id,
        )
        os.unlink(tmp.name)
        logger.info(f"[Email] Report sent successfully to: {recipients}")
        return {"sent": True, "recipients": recipients, "report_path": report_path}
    except Exception as e:
        logger.error(f"[Email] Failed to send report: {str(e)}")
        raise Exception(f"Failed to send migration report email: {str(e)}") from e


# =============================================================================
# DAG 1 DEFINITION: MAPR TO S3 MIGRATION
# =============================================================================

with DAG(
    dag_id="source_to_s3_migration",
    default_args=default_args,
    description="Migrate Hive tables from source cluster (MapR/HDP) to S3",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=5,
    tags=["migration", "source-cluster", "s3", "hive"],
    params={
        "excel_file_path": Param(
            default="s3a://config-bucket/migration.xlsx",
            type="string",
            description="S3 path to Excel config file",
        ),
        "tenant": Param(
            default=None,
            type=["null", "string"],
            description=(
                "Tenant/environment key from the migration_tenant_profiles Variable "
                "(e.g. tenant_1, tenant_2). Blank = use the global cluster_* Variables."
            ),
        ),
    },
    render_template_as_native_obj=True,
) as dag_mapr_to_s3:

    # Initialize
    t_validate = validate_prerequisites(run_id="{{ run_id }}")
    t_init = init_tracking_tables()
    t_run_id = create_migration_run(
        excel_file_path="{{ params.excel_file_path }}", dag_run_id="{{ run_id }}"
    )
    t_excel = parse_excel(
        excel_file_path="{{ params.excel_file_path }}", run_id=t_run_id
    )
    t_cluster = cluster_login_setup(run_id=t_run_id)

    # Per-database processing (dynamic task mapping)
    t_discover = discover_tables_via_spark_ssh.expand(db_config=t_excel)
    # Each discovery is a local[*] pyspark driver on the edge node; uncapped, one per
    # Excel database row, they OOM-killed a small edge node mid-run.
    # Tunable from Airflow UI via Variable migration_discovery_max_concurrent;
    # the env var is the deployed-env fallback.
    t_discover.operator.max_active_tis_per_dagrun = _var_or_env_int(
        "migration_discovery_max_concurrent", "MIGRATION_DISCOVERY_MAX_CONCURRENT", 3,
        dag_id=dag_mapr_to_s3.dag_id,
    )
    t_record = record_discovered_tables.expand(discovery=t_discover)
    t_record.operator.trigger_rule = "all_done"
    t_batches = flatten_and_batch(discoveries=t_record)
    t_batches.operator.trigger_rule = "all_done"
    t_distcp = run_distcp_ssh.override(
        pool=distcp_pool(dag_mapr_to_s3.dag_id, "source_to_s3_migration")
    ).partial(
        cluster_setup=t_cluster, source_task_id="record_discovered_tables"
    ).expand(batch=t_batches)
    t_distcp.operator.trigger_rule = "all_done"
    # The edge node and YARN queue are shared, and no Pool is available without
    # an infra change, so this caps per run only: total concurrent copies is
    # this times max_active_runs (5).
    # Tunable from Airflow UI via Variable migration_distcp_copy_max_concurrent;
    # the env var is the deployed-env fallback.
    t_distcp.operator.max_active_tis_per_dagrun = _var_or_env_int(
        "migration_distcp_copy_max_concurrent", "MIGRATION_DISTCP_COPY_MAX_CONCURRENT", 3,
        dag_id=dag_mapr_to_s3.dag_id,
    )
    t_distcp.operator.execution_timeout = _DISTCP_EXECUTION_TIMEOUT
    t_distcp_status = update_distcp_status.expand(distcp_result=t_distcp)
    t_distcp_status.operator.trigger_rule = "all_done"
    # One Iceberg writer per batch, and the batch count is no longer bounded by
    # a config ceiling. Reuses the copy lane count: a status write is far
    # cheaper than a copy and never needs more lanes than the stage feeding it.
    t_distcp_status.operator.max_active_tis_per_dagrun = _var_or_env_int(
        "migration_distcp_copy_max_concurrent", "MIGRATION_DISTCP_COPY_MAX_CONCURRENT", 3,
        dag_id=dag_mapr_to_s3.dag_id,
    )
    t_tables = create_hive_tables.expand(distcp_result=t_distcp_status)
    t_tables.operator.trigger_rule = "all_done"
    t_tbl_status = update_table_create_status.expand(table_result=t_tables)
    t_tbl_status.operator.trigger_rule = "all_done"

    t_counts = collect_source_counts_ssh.partial(cluster_setup=t_cluster).expand(
        table_result=t_tbl_status
    )
    t_counts.operator.trigger_rule = "all_done"
    t_counts.operator.max_active_tis_per_dagrun = _var_or_env_int(
        "migration_source_count_max_concurrent", "MIGRATION_SOURCE_COUNT_MAX_CONCURRENT", 3,
        dag_id=dag_mapr_to_s3.dag_id,
    )
    t_counts_status = update_source_counts.expand(table_result=t_counts)
    t_counts_status.operator.trigger_rule = "all_done"

    # Validation tasks
    t_dest_validation = validate_destination_tables.expand(
        source_validation=t_counts_status
    )
    t_dest_validation.operator.max_active_tis_per_dagrun = _env_int(
        "MIGRATION_VALIDATION_MAX_CONCURRENT", 3
    )
    t_dest_validation.operator.trigger_rule = "all_done"
    t_val_status = update_validation_status.expand(validation_result=t_dest_validation)
    t_val_status.operator.trigger_rule = "all_done"

    t_reconcile = reconcile_unprocessed_tables(run_id=t_run_id)
    t_reconcile.operator.trigger_rule = "all_done"

    # Report generation
    t_report = generate_html_report(
        run_id=t_run_id, cluster_setup=t_cluster, params="{{ params }}"
    )
    t_report.operator.trigger_rule = "all_done"

    # Email report
    t_email = send_migration_report_email(run_id=t_run_id, report_result=t_report)
    t_email.operator.trigger_rule = "all_done"

    # Placed before finalize_run so that task stays the only leaf and still decides the DAG run state.
    t_checkpoint_cleanup = cleanup_checkpoints(run_id=t_run_id)
    t_checkpoint_cleanup.operator.trigger_rule = "all_done"

    # Finalize
    t_final = finalize_run(run_id=t_run_id, cluster_setup=t_cluster)
    t_final.operator.trigger_rule = "all_done"
    # t_cleanup = cleanup_edge(cluster_setup=t_cluster, run_id=t_run_id)
    # t_cleanup.operator.trigger_rule = 'all_done'

    # Dependencies
    t_validate >> t_init >> t_run_id >> t_excel >> t_cluster >> t_discover >> t_record
    t_record >> t_batches >> t_distcp >> t_distcp_status >> t_tables >> t_tbl_status
    t_tbl_status >> t_counts >> t_counts_status >> t_dest_validation >> t_val_status >> t_reconcile
    t_reconcile >> t_report >> t_email >> t_checkpoint_cleanup >> t_final  # >> t_cleanup
