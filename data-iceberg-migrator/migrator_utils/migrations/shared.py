"""
Shared utilities for all migration DAGs.

Contains configuration, S3 helpers, retry logic, and constants
used across mapr_to_s3, iceberg, folder_copy, and s3_metadata DAGs.
"""

import json
import logging
import math
import os
import random
import re
import shlex
import time
from functools import wraps

from airflow.models import Variable

logger = logging.getLogger(__name__)


_MAX_TASK_RETRIES = 10


def resolve_task_retries(default: int = 1) -> int:
    for source, read in (
        ('Variable migration_task_retries', lambda: Variable.get('migration_task_retries', default_var='')),
        ('env MIGRATION_TASK_RETRIES', lambda: os.environ.get('MIGRATION_TASK_RETRIES', '')),
    ):
        try:
            raw = str(read() or '').strip()
        except Exception as exc:
            logger.warning("%s could not be read (%s) — falling through", source, exc)
            continue
        if not raw:
            continue
        try:
            value = int(raw)
        except ValueError:
            logger.warning("%s=%r is not an integer — falling through", source, raw)
            continue
        if value < 0:
            logger.warning("%s=%d is negative — falling through", source, value)
            continue
        if value > _MAX_TASK_RETRIES:
            logger.warning("%s=%d exceeds the cap — using %d", source, value, _MAX_TASK_RETRIES)
            return _MAX_TASK_RETRIES
        return value
    return min(max(default, 0), _MAX_TASK_RETRIES)

# dag_run.conf['triggered_by'] value the portal sends. Gates access to the
# nx1_-prefixed Airflow Variables the portal owns.
PORTAL_TRIGGER = "portal"

# Config keys the portal owns. A portal-triggered run resolves these only from
# the nx1_ namespace; a hand-launched run only from plain Variables and env
# files. Neither can see the other's value. Anything not listed here is
# deployment baseline and resolves the same way for both — see _var.
PORTAL_OWNED_KEYS = frozenset({
    'auth_method',
    # nx1-aiapi's Infrastructure Config writes the cluster paths as
    # nx1_cluster_*, so a plain value set by hand must not reach a portal run.
    'cluster_distcp_log_root',
    'cluster_edge_discovery_temp_path',
    'cluster_edge_temp_path',
    'cluster_hive_scratch_dir',
    'cluster_ssh_conn_id',
    'mapr_ticketfile_location',
    'migration_dag_owner',
    'migration_default_s3_bucket',
    'migration_distcp_bandwidth',
    'migration_distcp_call_timeout_max_seconds',
    'migration_distcp_client_java_opts',
    'migration_distcp_concurrent_jobs',
    'migration_distcp_default_bandwidth',
    'migration_distcp_default_mappers',
    'migration_distcp_map_java_opts',
    'migration_distcp_map_memory_mb',
    'migration_distcp_mappers',
    'migration_distcp_max_tables_per_batch',
    'migration_distcp_queue_name',
    'migration_distcp_total_bandwidth_mbps',
    'migration_distcp_total_mappers',
    'migration_discovery_per_table_parallelism',
    'migration_edge_spark_driver_memory',
    'migration_email_recipients',
    'migration_report_location',
    'migration_smtp_conn_id',
    'migration_source_count_enabled',
    'migration_spark_conn_id',
    'migration_tracking_database',
    'migration_tracking_location',
    's3_access_key',
    's3_endpoint',
    's3_secret_key',
    # Owned, though the portal has no field for it: it is the live identity key
    # now that mapr_user has no reader, so an unowned plain value set by hand
    # would reach a portal run.
    'service_account_user_id',
})

# Config key → the nx1_ Variable name the portal stores it under, where the two
# differ. Airflow's REST API masks the value of any Variable whose key contains a
# sensitive keyword ('service_account' among them), so the portal could never
# read nx1_service_account_user_id back: it came out as '***' and was
# resubmitted as the identity. Applies to portal-marked runs only; a
# hand-launched run still reads the plain service_account_user_id. Must stay in
# step with PORTAL_VARIABLE_ALIASES in nx1-aiapi's migration_service.py.
PORTAL_VARIABLE_ALIASES = {
    'service_account_user_id': 'service_acc_user_id',
}

# What Airflow's REST API returns for a masked Variable. Runs created from a
# masked prefill stored it literally as their identity.
_AIRFLOW_MASKED_VALUE = '***'

# Retired keys: the calibration-free batching change's cost keys, then the
# auto-sizing keys the DistCp queue budget replaced. Warned about rather than
# ignored: a value here means someone deliberately set it and is owed an
# explanation.
_RETIRED_DISTCP_KEYS = {
    'migration_distcp_cost_mbps': 'throughput is a fixed constant',
    'migration_distcp_cost_seconds_per_job': 'per-job cost is a fixed constant',
    'migration_distcp_cost_seconds_per_path_scan':
        'per-path-scan cost is a fixed constant',
    'migration_distcp_batch_target_cost_seconds':
        'the batch cap derives from execution_timeout',
    'migration_distcp_max_batches':
        'the batch cap derives from execution_timeout',
    **{
        key: 'replaced by the DistCp queue budget (migration_distcp_total_mappers, '
             '_total_bandwidth_mbps, _concurrent_jobs)'
        for key in (
            'migration_distcp_enable_auto_sizing',
            'migration_distcp_target_bytes_per_mapper',
            'migration_distcp_min_mappers',
            'migration_distcp_max_mappers',
            'migration_distcp_target_aggregate_mbps',
            'migration_distcp_max_mapper_bandwidth',
        )
    },
}

_TRUE_VALUES = ('1', 'true', 'yes', 'y', 'on')
_FALSE_VALUES = ('0', 'false', 'no', 'n', 'off')


def _source_count_enabled(value, legacy_phase) -> bool:
    """Whether the post-copy source counts run (migration_source_count_enabled).

    Defaults to on. migration_source_counts_phase is the key this one replaced:
    it is read only while the new key is unset, so a tenant that turned counts
    off with phase=skip keeps them off instead of silently counting again.
    """
    value = str(value or '').strip().lower()
    if value in _TRUE_VALUES:
        return True
    if value in _FALSE_VALUES:
        return False
    if value:
        logger.warning(
            f"[Config] migration_source_count_enabled={value!r} is not a boolean; "
            f"source counts stay on."
        )
        return True
    legacy = str(legacy_phase or '').strip().lower()
    if legacy:
        logger.warning(
            f"[Config] migration_source_counts_phase={legacy!r} is deprecated; "
            f"set migration_source_count_enabled to "
            f"{'false' if legacy == 'skip' else 'true'} and remove it."
        )
    return legacy != 'skip'

__all__ = [
    "PORTAL_DAG_SUFFIX",
    "PORTAL_TRIGGER",
    "PORTAL_OWNED_KEYS",
    "SSH_COMMAND_TIMEOUT",
    "_login_shell",
    "build_s3_opts",
    "cell_str",
    "cluster_login",
    "compute_dest_path",
    "distcp_batching_mode",
    "distcp_jvm_opts",
    "distcp_budget",
    "distcp_pool",
    "distcp_job_size",
    "distcp_sizing_mode",
    "effective_source_metrics",
    "estimate_distcp_cost",
    "execute_with_iceberg_retry",
    "get_config",
    "hive_type_to_spark_ddl",
    "is_permanent_error",
    "normalize_s3",
    "pack_tables_into_batches",
    "permanent_fail",
    "resolve_batch_cap",
    "track_duration",
    "validate_bucket_endpoint_pairs",
]

# =============================================================================
# Hive → Spark SQL DDL type converter
# =============================================================================
def hive_type_to_spark_ddl(hive_type: str) -> str:
    """
    Convert a Hive metastore type string to the Spark SQL DDL notation.

    Hive's DESCRIBE returns struct fields in colon-separated format:
        struct<field_name:type,...>
    Spark SQL DDL requires space-separated format:
        struct<field_name type,...>

    The regex replaces every colon that is surrounded by word characters
    (i.e., inside struct field definitions at any nesting depth) with a
    space.  Primitives and map<k,v>/array<t> contain no colons, so they
    are returned unchanged.  Parameterised types such as decimal(18,4)
    and varchar(255) contain no colons either, so they pass through
    correctly without any parenthesis-depth tracking.
    """
    import re
    return re.sub(r"(?<=\w):(?=\w)", " ", hive_type)


# =============================================================================
# Duration tracking decorator using XCom
# =============================================================================
def track_duration(func):
    """Decorator to automatically track task duration via result dict."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        from datetime import datetime as dt
        start_time = dt.utcnow()
        result = func(*args, **kwargs)
        end_time = dt.utcnow()
        duration = (end_time - start_time).total_seconds()

        if isinstance(result, dict):
            result['_task_duration'] = duration

        return result

    return wrapper

# Substrings that identify a transient Iceberg commit conflict in the wrapped
# PySpark exception message. Other errors (schema mismatches, INSERT arity bugs,
# parse errors, permission denials, etc.) are permanent — retrying them just
# wastes minutes and obscures the real failure.
_ICEBERG_COMMIT_CONFLICT_MARKERS = (
    "CommitFailedException",
    "Cannot commit:",
    # Row-level UPDATE/MERGE/DELETE validation against a concurrent writer. Iceberg raises a
    # ValidationException, not CommitFailedException, when another task committed files to the
    # same partition first; the retry re-reads the table and succeeds.
    "Found conflicting files",
    "Found conflicting deleted files",
    "Found new conflicting delete files",
)


def _is_iceberg_commit_conflict(exc: Exception) -> bool:
    msg = str(exc)
    return any(marker in msg for marker in _ICEBERG_COMMIT_CONFLICT_MARKERS)


def execute_with_iceberg_retry(spark, sql: str, max_retries: int = 6, task_label: str = ""):
    """Execute Spark SQL with retry logic, scoped to Iceberg commit conflicts only."""
    status = False
    counter = 0
    last_exception = None

    while not status and counter < max_retries:
        try:
            spark.sql(sql)
            status = True
        except Exception as e:
            # Permanent errors fail immediately — retrying won't help.
            if not _is_iceberg_commit_conflict(e):
                logger.error(
                    f"[IcebergRetry] {task_label} non-retryable error (no commit conflict marker): {str(e)[:300]}"
                )
                raise
            last_exception = e
            counter += 1
            if counter < max_retries:
                sleep_secs = random.choice([10, 20, 30, 40, 50])
                logger.warning(
                    f"[IcebergRetry] {task_label} hit commit conflict "
                    f"(attempt {counter}/{max_retries}). Retrying in {sleep_secs}s... Error: {str(e)[:200]}"
                )
                time.sleep(sleep_secs)
            else:
                logger.error(f"[IcebergRetry] {task_label} failed after {max_retries} attempts.")

    if not status:
        raise last_exception


def _describe_column_names(spark, table: str) -> set[str] | None:
    """Lower-cased column names of `table`, or None if DESCRIBE can't be read.

    DESCRIBE lists the columns, then a blank row and the partitioning section;
    only the part before the blank row is columns.
    """
    try:
        rows = spark.sql(f"DESCRIBE {table}").collect()
    except Exception as exc:
        logger.warning(f"[TrackingSchema] Could not DESCRIBE {table}: {exc}")
        return None
    names = set()
    for row in rows:
        name = str(row['col_name']).strip()
        if not name or name.startswith('#'):
            break
        names.add(name.lower())
    return names


def ensure_tracking_columns(spark, table: str, columns, attempts: int = 3,
                            backoff_seconds: float = 5.0) -> list[str]:
    """Add the `(name, type)` columns an existing tracking table lacks.

    CREATE TABLE IF NOT EXISTS leaves a table made by an older DAG version as it
    was, so its new columns have to be added here. A failed ADD COLUMN used to be
    swallowed, and the run then failed much later, in the INSERT that names the
    column, after the copy had already run. Now a failure is retried and, if the
    column is still missing, the task fails here with the reason.

    An ADD COLUMN that didn't raise is taken as done, so a Spark without a usable
    DESCRIBE (the task-test mocks) still works. Returns the names added.
    """
    present = _describe_column_names(spark, table)
    todo = [(n, t) for n, t in columns if present is None or n.lower() not in present]
    added: list[str] = []
    errors: dict[str, Exception] = {}
    for attempt in range(1, attempts + 1):
        failed = []
        for name, col_type in todo:
            try:
                spark.sql(f"ALTER TABLE {table} ADD COLUMN {name} {col_type}")
                added.append(name)
                logger.info(f"[TrackingSchema] Added column {name} to {table}")
            except Exception as exc:
                if 'already exists' in str(exc).lower():
                    continue
                errors[name] = exc
                failed.append((name, col_type))
        if not failed:
            return added
        present = _describe_column_names(spark, table)
        if present is None:
            # Without DESCRIBE there is no way to confirm, so don't fail the
            # task on a guess.
            logger.warning(
                f"[TrackingSchema] ADD COLUMN on {table} refused for "
                f"{', '.join(n for n, _ in failed)}; assuming they already exist"
            )
            return added
        todo = [(n, t) for n, t in failed if n.lower() not in present]
        if not todo:
            return added
        for name, _ in todo:
            logger.warning(
                f"[TrackingSchema] ADD COLUMN {name} on {table} failed "
                f"(attempt {attempt}/{attempts}): {errors[name]}"
            )
        if attempt < attempts:
            time.sleep(backoff_seconds * attempt)
    detail = '; '.join(f"{n}: {errors[n]}" for n, _ in todo)
    raise RuntimeError(
        f"Tracking table {table} is missing column(s) {', '.join(n for n, _ in todo)} "
        f"after {attempts} attempts to add them — {detail}"
    )


def compute_dest_path(source_location: str, dest_database: str, table_name: str,
                      dest_bucket: str, source_s3_prefix: str, dest_s3_prefix: str) -> str:
    """ Compute the destination S3 path for a table. """
    if source_s3_prefix and dest_s3_prefix and source_location.startswith(source_s3_prefix):
        relative = source_location[len(source_s3_prefix):].lstrip('/')
        return f"{dest_s3_prefix.rstrip('/')}/{relative}"
    return f"{dest_bucket.rstrip('/')}/{dest_database}/{table_name}"


def parse_strip_prefixes(raw) -> list[str]:
    """Split a comma-separated prefix list into normalised path prefixes.

    Blank entries are dropped and a bare '/' is ignored, since stripping it would
    be a no-op that only hides a typo.
    """
    prefixes = []
    for item in str(raw or "").split(","):
        prefix = normalize_source_path(item)
        if prefix and prefix not in prefixes:
            prefixes.append(prefix)
    return prefixes


def normalize_source_path(location: str) -> str:
    """Drop the scheme/authority and collapse duplicate or trailing slashes.

    'hdfs://nn:8020/data//x/' and 'maprfs:///data/x' both become '/data/x'.
    A bare '/' (or nothing) normalises to ''.
    """
    path = (location or "").strip()
    path = re.sub(r"^[A-Za-z][A-Za-z0-9+.\-]*:(?://[^/]*)?(?=/|$)", "", path)
    segments = [seg for seg in path.split("/") if seg]
    return "/" + "/".join(segments) if segments else ""


def source_relative_dest_path(source_location: str, dest_bucket: str,
                              strip_prefixes: list[str]) -> str:
    """Destination for a table that keeps its source path: {bucket}/{relative path}.

    The longest strip prefix that matches on a path-segment boundary is removed;
    a path matching none is used as is. Raises ValueError when there is no
    source path, or nothing is left after stripping.
    """
    path = normalize_source_path(source_location)
    if not path:
        raise ValueError(f"Source location is empty or unusable: {source_location!r}")
    matches = [
        p for p in strip_prefixes if path == p or path.startswith(p + "/")
    ]
    if matches:
        path = path[len(max(matches, key=len)):]
    relative = path.strip("/")
    if not relative:
        raise ValueError(
            f"Source location {source_location!r} is empty after stripping its prefix"
        )
    return f"{dest_bucket.rstrip('/')}/{relative}"


def find_destination_conflicts(tables: list[dict]) -> dict[tuple[str, str], str]:
    """Map (source_database, source_table) to a message for every table whose
    destination equals, or sits inside or above, another table's destination.

    Tables that already carry an error are ignored. Rows for the same source
    table (for example one per partition filter) share a destination on purpose
    and never conflict with each other. Comparison is case-sensitive, as S3 is.
    """
    owners: dict[str, set[tuple[str, str]]] = {}
    sources: dict[tuple[str, str], str] = {}
    for t in tables:
        if t.get("error") or not t.get("s3_location"):
            continue
        key = (t.get("source_database", ""), t["source_table"])
        dest = t["s3_location"].rstrip("/")
        owners.setdefault(dest, set()).add(key)
        sources[key] = t.get("source_location") or ""

    dests = sorted(owners)
    conflicts: dict[tuple[str, str], set[str]] = {}
    own_dest: dict[tuple[str, str], str] = {
        key: dest for dest, keys in owners.items() for key in keys
    }
    for i, dest in enumerate(dests):
        cluster_keys = set(owners[dest]) if len(owners[dest]) > 1 else set()
        cluster_dests = {dest} if cluster_keys else set()
        for other in dests[i + 1:]:
            if other.startswith(dest + "/"):
                cluster_keys |= owners[dest] | owners[other]
                cluster_dests |= {dest, other}
        if not cluster_keys:
            continue
        for key in cluster_keys:
            conflicts.setdefault(key, set()).update(cluster_dests)
    result = {}
    for key, involved in conflicts.items():
        peers = sorted(
            f"{db}.{tbl} ({sources[(db, tbl)]})"
            for dest in involved
            for db, tbl in owners[dest]
            if (db, tbl) != key
        )
        peers = list(dict.fromkeys(peers))
        result[key] = (
            f"Destination {own_dest[key]} overlaps with another table's destination; "
            f"conflicts with: {', '.join(peers)}"
        )
    return result


def cell_str(val, default=''):
    """Safely convert a pandas cell value to a stripped string, handling NaN/None."""
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return default
    return str(val).strip() or default


def sql_quote(value, limit=None) -> str:
    """Escape text for a single-quoted Spark SQL string literal.

    Spark 3.x reads \\' as an escaped quote but '' as two adjacent literals, which it
    concatenates, silently dropping the quote (dt>='2024-01-15' was stored as
    dt>=2024-01-15). Backslashes are doubled first so a value's own backslash cannot
    start an escape. `limit` truncates before escaping, so an escape is never cut in half.
    """
    text = "" if value is None else str(value)
    if limit is not None:
        text = text[:limit]
    return text.replace("\\", "\\\\").replace("'", "\\'")


def normalize_s3(path: str) -> str:
    """Normalize S3 path prefixes to s3a://."""
    if not path:
        return path
    if path.startswith('s3n://'):
        return 's3a://' + path[6:]
    if path.startswith('s3://'):
        return 's3a://' + path[5:]
    if not path.startswith('s3a://'):
        return 's3a://' + path
    return path

# =============================================================================
# SHARED CONFIGURATION
# =============================================================================

TENANT_PROFILE_KEYS = frozenset({
    'ssh_conn_id',
    'mapr_ticketfile_location',
    'auth_method',
    'cluster_type',
    'edge_temp_path',
    'hive_scratch_dir',
    'service_account_user_id',
    'hdfs_nameservice',
})


def _load_tenant_profile(tenant: str, portal_run: bool) -> dict:
    """ Load one tenant's settings, from the Variable the run's origin owns.

    A portal-marked run reads ``nx1_migration_tenant_profiles``; a
    hand-launched run reads the plain ``migration_tenant_profiles``, exactly
    as before this split existed. Neither falls back to the other — this
    mirrors the origin rule ``_var`` applies to PORTAL_OWNED_KEYS, checked
    here directly because this Variable is read outside `_var`'s tier chain
    (see `_endpoint_credentials` for the other case that does the same).

    The env fallback stays hand-launched-only too: the portal never had an
    env file to fall back to for anything it owns, so a portal run with
    nothing written to `nx1_migration_tenant_profiles` yet simply gets an
    empty profile, same as any other never-written portal field.
    """
    var_name = (
        'nx1_migration_tenant_profiles' if portal_run else 'migration_tenant_profiles'
    )
    if portal_run:
        raw = Variable.get(var_name, default_var='{}')
    else:
        raw = Variable.get(
            var_name,
            default_var=os.getenv('MIGRATION_TENANT_PROFILES', '{}'),
        )
    try:
        profiles = raw if isinstance(raw, dict) else json.loads(raw or '{}')
    except (ValueError, TypeError) as exc:
        raise ValueError(
            f"Airflow Variable {var_name!r} is not valid JSON: {exc}"
        ) from exc

    if not isinstance(profiles, dict):
        raise ValueError(
            f"Airflow Variable {var_name!r} must be a JSON object "
            "keyed by tenant name."
        )

    if tenant not in profiles:
        known = ', '.join(sorted(profiles)) or '<none defined>'
        raise ValueError(
            f"tenant={tenant!r} not found in {var_name!r}. "
            f"Known tenants: {known}"
        )

    profile = profiles[tenant] or {}
    if not isinstance(profile, dict):
        raise ValueError(
            f"Profile for tenant={tenant!r} must be a JSON object, got {type(profile).__name__}."
        )

    unknown = set(profile) - TENANT_PROFILE_KEYS
    if unknown:
        raise ValueError(
            f"Profile for tenant={tenant!r} has unsupported key(s): "
            f"{', '.join(sorted(unknown))}. Allowed: {', '.join(sorted(TENANT_PROFILE_KEYS))}."
        )

    logger.info(f"[get_config] Loaded tenant profile {tenant!r}: {sorted(profile)}")
    return profile

def get_config() -> dict:
    """Shared configuration for all migration DAGs."""
    try:
        from airflow.operators.python import get_current_context
        _ctx = get_current_context()
        _dag_run = _ctx.get("dag_run")
        # PythonOperator merges op_kwargs into the context, so a task with a `run_id`
        # argument (the migration run id) shadows context["run_id"]; the DagRun doesn't.
        _run_id = getattr(_dag_run, "run_id", None) or _ctx["run_id"]
        _dag_run_conf = (_dag_run.conf if _dag_run and hasattr(_dag_run, 'conf') else {}) or {}
    except Exception:
        _run_id = None
        _dag_run_conf = {}
        logger.warning(
            "[get_config] Task context unavailable — resolving this run as "
            "hand-launched (manual), not portal-triggered."
        )

    # The portal stamps every run it triggers. DAGs deployed and launched by hand
    # carry no stamp, which is what keeps them out of the nx1_ namespace below.
    _portal_run = (
        str(_dag_run_conf.get('triggered_by', '')).strip().lower() == PORTAL_TRIGGER
    )

    _tenant = str(_dag_run_conf.get('tenant') or '').strip()
    _profile = _load_tenant_profile(_tenant, _portal_run) if _tenant else {}

    def _var(base_key: str, env_var: str, default: str, conf_key: str | None = None) -> str:
        """Resolve one config value from the tier chain its origin allows.

        A ``conf_key`` value, when the caller passes one, outranks everything
        below: it comes from this run's own ``dag_run.conf`` or from the tenant
        profile named by ``conf['tenant']``.

        Below that, the chain depends on two things: whether this run carries
        the portal's marker, and whether the key is in PORTAL_OWNED_KEYS.

                              portal-marked run            hand-launched run
        portal-owned key      nx1_<key>__<run_id>          <key>
                              nx1_<key>                    env_var
                              default                      default

        anything else         <key> / env_var / default    <key> / env_var / default

        The two columns share no name, so neither origin can read or write what
        the other resolves. Keys nobody owns are deployment baseline and stay
        common to both. Portal-owned but never written by the portal — see
        service_account_user_id — is simply absent for a portal run.

        A key in PORTAL_VARIABLE_ALIASES is stored by the portal under another
        name. For a portal run, each nx1_ tier above tries that name first and
        then the key's own name: service_account_user_id reads
        nx1_service_acc_user_id[__<run_id>] before
        nx1_service_account_user_id[__<run_id>]. The hand-launched column is
        unaffected.

        The tenant profile itself is origin-split too: a portal-marked run
        reads ``nx1_migration_tenant_profiles``, a hand-launched run reads
        the plain ``migration_tenant_profiles`` (see `_load_tenant_profile`).
        So for the keys that pass a conf_key, the profile sits *above* the
        Variable tiers below but still inside the same namespace its origin
        owns — it can no longer cross between origins.

        Tier 1 matches on **presence**, every other tier on **truthiness**:

        * The portal writes a run-scoped Variable only for a field the user
          actually filled in, so an empty one is a deliberate "no value" — an
          operator who cleared the report mailing list wants no mail, not the
          tenant list. Falling through would override that.
        * Anywhere else an empty value means unset. Airflow reports a Variable
          set to '' as present, so a Variable cleared in the UI rather than
          deleted would otherwise mask the env file.

        A lookup failure is not caught. ``default_var=None`` already covers the
        missing-key case, so the only thing left to swallow would be a genuine
        Airflow fault — and resolving a bucket or credential to its hardcoded
        default because the metadata DB hiccuped is how data ends up in the
        wrong place. Better to fail the task.
        """
        if conf_key:
            for _source in (_dag_run_conf, _profile):
                if conf_key in _source:
                    _val = _source.get(conf_key)
                    if _val is not None and str(_val).strip():
                        return str(_val).strip()

        if base_key in PORTAL_OWNED_KEYS and _portal_run:
            # An aliased key is read under its new name first, then under the
            # pre-rename name, which still holds everything saved before the
            # rename (prod settings and in-flight runs). '***' is skipped for
            # it: that is Airflow's mask, never a real identity. Unaliased keys
            # resolve exactly as before.
            alias = PORTAL_VARIABLE_ALIASES.get(base_key)
            names = [alias, base_key] if alias else [base_key]

            def _usable(value):
                return not (alias and value == _AIRFLOW_MASKED_VALUE)

            if _run_id:
                for name in names:
                    scoped = Variable.get(f"nx1_{name}__{_run_id}", default_var=None)
                    if scoped is not None and _usable(scoped):
                        return scoped
            for name in names:
                value = Variable.get(f"nx1_{name}", default_var=None)
                if value and _usable(value):
                    return value
            return default

        # Unchanged from before the origin split: a hand-launched run resolves
        # exactly as it always did, including an empty Variable masking the env
        # file. Only the branch above is new.
        return Variable.get(base_key, default_var=os.getenv(env_var, default))

    def _int_var(base_key: str, env_var: str, default: str) -> int:
        """Resolve one integer config value, treating an empty value as unset.

        Airflow reports a Variable cleared in the UI as present-but-empty, so ''
        means unset and falls through to the default rather than blowing up. A
        value that is set but is not a positive integer raises here, at config
        resolution, rather than producing a malformed DistCp command mid-copy.

        Zero and negatives are rejected, not just non-numerics: every knob this
        resolves is a divisor in DistCp sizing, so 0 would surface
        as a ZeroDivisionError inside the DistCp task, after discovery has run.
        """
        raw = str(_var(base_key, env_var, default) or '').strip()
        value = int(raw or default)
        if value <= 0:
            raise ValueError(
                f"{base_key} must be a positive integer, got {value!r}. "
                f"Set it above zero or unset it to use the default ({default})."
            )
        return value

    def _opt_int_var(base_key: str, env_var: str) -> int | None:
        """Like _int_var, but unset (or cleared to '') means None, not a default."""
        raw = str(_var(base_key, env_var, '') or '').strip()
        if not raw:
            return None
        try:
            value = int(raw)
        except ValueError:
            raise ValueError(f"{base_key} must be a positive integer, got {raw!r}.") from None
        if value <= 0:
            raise ValueError(f"{base_key} must be a positive integer, got {value!r}.")
        return value

    _budget = {
        name: _opt_int_var(f'migration_distcp_{name}', f'MIGRATION_DISTCP_{name.upper()}')
        for name in ('total_mappers', 'total_bandwidth_mbps', 'concurrent_jobs')
    }
    _validate_distcp_budget(_budget)

    for _retired_key, _reason in _RETIRED_DISTCP_KEYS.items():
        if str(_var(_retired_key, _retired_key.upper(), '') or '').strip():
            logger.warning(
                f"[Config] {_retired_key} is set but no longer used — "
                f"{_reason}. Remove it to silence this."
            )

    def _renamed_var(new_key: str, new_env: str, old_key: str, old_env: str, default: str = '') -> str:
        """A setting renamed to a name shared by several jobs.

        The new name wins. The old one is still read while the new one is unset,
        with a warning, so a deployment that already set it keeps its value.
        """
        value = str(_var(new_key, new_env, '') or '').strip()
        if value:
            return value
        legacy = str(_var(old_key, old_env, '') or '').strip()
        if legacy:
            logger.warning(
                f"[Config] {old_key} is deprecated: set {new_key} instead, "
                f"which applies to every job that uses it."
            )
            return legacy
        return default

    # The portal stores the queue under its own name, nx1_migration_distcp_queue_name
    # (a PORTAL_OWNED_KEYS entry), so a portal run reads only that. The shared
    # name is for hand-launched runs; reading it for a portal run would let a
    # plain Variable set by hand reach it.
    if _portal_run:
        _yarn_queue = str(_var('migration_distcp_queue_name', 'MIGRATION_DISTCP_QUEUE_NAME', '') or '').strip()
    else:
        _yarn_queue = _renamed_var(
            'migration_yarn_queue_name', 'MIGRATION_YARN_QUEUE_NAME',
            'migration_distcp_queue_name', 'MIGRATION_DISTCP_QUEUE_NAME',
        )

    dag_owner = _var('migration_dag_owner', 'MIGRATION_DAG_OWNER', '') \
                or _dag_run_conf.get('dag_owner', '') \
                or _dag_run_conf.get('spark_user', '') \
                or 'data-migration'

    config = {
        'tenant': _tenant or None,
        # SSH Configuration (for MapR migration)
        'ssh_conn_id': _var('cluster_ssh_conn_id','CLUSTER_SSH_CONN_ID', 'cluster_edge_ssh', conf_key='ssh_conn_id'),
        'edge_temp_path': _var('cluster_edge_temp_path', 'CLUSTER_EDGE_TEMP_PATH', '/tmp/migration', conf_key='edge_temp_path'),
        'edge_discovery_temp_path': _var('cluster_edge_discovery_temp_path', 'CLUSTER_EDGE_DISCOVERY_TEMP_PATH', '/tmp'),
        'hive_scratch_dir': _var('cluster_hive_scratch_dir', 'CLUSTER_HIVE_SCRATCH_DIR', '/tmp/hive', conf_key='hive_scratch_dir'),
        'distcp_log_root': _var('cluster_distcp_log_root', 'CLUSTER_DISTCP_LOG_ROOT', '/tmp'),

        # S3 Configuration
        'default_s3_bucket': _var('migration_default_s3_bucket', 'MIGRATION_DEFAULT_S3_BUCKET', 's3a://data-lake'),
        's3_endpoint': _var('s3_endpoint', 'S3_ENDPOINT', ''),
        's3_access_key': _var('s3_access_key', 'S3_ACCESS_KEY', ''),
        's3_secret_key': _var('s3_secret_key', 'S3_SECRET_KEY', ''),

        # DistCp sizing. With the queue budget (all three of total mappers,
        # total bandwidth and concurrent jobs) every job gets an equal share; see
        # distcp_job_size. Without it, every job gets fixed values: the forced
        # pair below if both are set, otherwise the defaults.
        'distcp_total_mappers': _budget['total_mappers'],
        'distcp_total_bandwidth_mbps': _budget['total_bandwidth_mbps'],
        'distcp_concurrent_jobs': _budget['concurrent_jobs'],
        'distcp_mappers': _var('migration_distcp_mappers', 'MIGRATION_DISTCP_MAPPERS', ''),
        'distcp_bandwidth': _var('migration_distcp_bandwidth', 'MIGRATION_DISTCP_BANDWIDTH', ''),
        'distcp_default_mappers': _int_var(
            'migration_distcp_default_mappers', 'MIGRATION_DISTCP_DEFAULT_MAPPERS', '50'
        ),
        'distcp_default_bandwidth': _int_var(
            'migration_distcp_default_bandwidth', 'MIGRATION_DISTCP_DEFAULT_BANDWIDTH', '100'
        ),

        # JVM / MapReduce knobs. Empty means emit nothing at all.
        # Strategy is the exception: DistCp needs a value, and shlex.quote('')
        # would emit a literal -strategy '' that it rejects with a usage error.
        # A Variable cleared in the UI reads back as present-but-empty, so treat
        # empty as unset the way _int_var does.
        'distcp_strategy': (
            str(_var('migration_distcp_strategy', 'MIGRATION_DISTCP_STRATEGY', 'dynamic') or '').strip()
            or 'dynamic'
        ),
        'distcp_map_memory_mb': _var('migration_distcp_map_memory_mb', 'MIGRATION_DISTCP_MAP_MEMORY_MB', ''),
        'distcp_map_java_opts': _var('migration_distcp_map_java_opts', 'MIGRATION_DISTCP_MAP_JAVA_OPTS', ''),
        'distcp_client_java_opts': _var('migration_distcp_client_java_opts', 'MIGRATION_DISTCP_CLIENT_JAVA_OPTS', ''),
        # One Spark master and driver memory for every pyspark job run on the edge
        # node (discovery and the source counts).
        'edge_spark_master': _renamed_var(
            'migration_edge_spark_master', 'MIGRATION_EDGE_SPARK_MASTER',
            'migration_discovery_spark_master', 'MIGRATION_DISCOVERY_SPARK_MASTER', 'local[*]',
        ),
        # A portal run never falls back to the pre-rename names: they are not
        # portal-owned, so a plain value set by hand would reach it.
        'edge_spark_driver_memory': (
            str(_var('migration_edge_spark_driver_memory', 'MIGRATION_EDGE_SPARK_DRIVER_MEMORY', '') or '').strip()
            or '8g'
        ) if _portal_run else _renamed_var(
            'migration_edge_spark_driver_memory', 'MIGRATION_EDGE_SPARK_DRIVER_MEMORY',
            'migration_discovery_driver_memory', 'MIGRATION_DISCOVERY_DRIVER_MEMORY',
            '8g',
        ),
        'discovery_per_table_parallelism': _var(
            'migration_discovery_per_table_parallelism',
            'MIGRATION_DISCOVERY_PER_TABLE_PARALLELISM',
            '8',
        ),
        # Source row counts run after the copy, in collect_source_counts_ssh;
        # discovery never counts. The count job uses edge_spark_master,
        # edge_spark_driver_memory and yarn_queue_name like every other job; the
        # executor settings below are its own and are left off the command when
        # empty.
        'source_count_enabled': _source_count_enabled(
            _var('migration_source_count_enabled', 'MIGRATION_SOURCE_COUNT_ENABLED', ''),
            '' if _portal_run else _var('migration_source_counts_phase', 'MIGRATION_SOURCE_COUNTS_PHASE', ''),
        ),
        'source_count_num_executors': _var('migration_source_count_num_executors', 'MIGRATION_SOURCE_COUNT_NUM_EXECUTORS', ''),
        'source_count_executor_cores': _var('migration_source_count_executor_cores', 'MIGRATION_SOURCE_COUNT_EXECUTOR_CORES', ''),
        'source_count_executor_memory': _var('migration_source_count_executor_memory', 'MIGRATION_SOURCE_COUNT_EXECUTOR_MEMORY', ''),
        'source_count_timeout_seconds': _var('migration_source_count_timeout_seconds', 'MIGRATION_SOURCE_COUNT_TIMEOUT_SECONDS', '3600'),
        # Parquet/ORC COUNT(*) from file footers instead of a row scan. Off until
        # a sample run shows the footer counts equal a full scan.
        'source_count_aggregate_pushdown': str(
            _var('migration_source_count_aggregate_pushdown', 'MIGRATION_SOURCE_COUNT_AGGREGATE_PUSHDOWN', 'false')
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),
        # A partition-filtered table is counted over its filtered partitions only.
        # True also scans the whole table for full_table_row_count, which nothing
        # validates against, so it is off by default.
        'source_count_full_table': str(
            _var('migration_source_count_full_table', 'MIGRATION_SOURCE_COUNT_FULL_TABLE', 'false')
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),
        'metastore_retry_attempts': _var('migration_metastore_retry_attempts', 'MIGRATION_METASTORE_RETRY_ATTEMPTS', '4'),
        'metastore_retry_backoff_seconds': _var('migration_metastore_retry_backoff_seconds', 'MIGRATION_METASTORE_RETRY_BACKOFF_SECONDS', '15'),
        'metastore_socket_timeout': _var('migration_metastore_socket_timeout', 'MIGRATION_METASTORE_SOCKET_TIMEOUT', '600s'),
        'metastore_failure_retries': _var('migration_metastore_failure_retries', 'MIGRATION_METASTORE_FAILURE_RETRIES', '5'),
        'distcp_extra_hadoop_opts': _var('migration_distcp_extra_hadoop_opts', 'MIGRATION_DISTCP_EXTRA_HADOOP_OPTS', ''),
        # One YARN queue for DistCp, discovery and the source counts.
        'yarn_queue_name': _queue_name(_yarn_queue),
        'distcp_skip_crc': (
            str(_var('migration_distcp_skip_crc', 'MIGRATION_DISTCP_SKIP_CRC', 'true') or '').strip().lower() or 'true'
        ) in ('1', 'true', 'yes', 'y', 'on'),
        'distcp_preserve_delete': str(
            _var(
                'migration_distcp_preserve_delete',
                'MIGRATION_DISTCP_PRESERVE_DELETE', 'true'
            )
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),

        'distcp_max_tables_per_batch': _int_var(
            'migration_distcp_max_tables_per_batch',
            'MIGRATION_DISTCP_MAX_TABLES_PER_BATCH', '25'
        ),
        'distcp_call_timeout_max_seconds': _int_var(
            'migration_distcp_call_timeout_max_seconds',
            'MIGRATION_DISTCP_CALL_TIMEOUT_MAX_SECONDS', '21600'
        ),

        # Spark Configuration
        'spark_conn_id': _var('migration_spark_conn_id', 'MIGRATION_SPARK_CONN_ID', 'spark_default'),

        # Tracking Configuration
        'tracking_database': _var('migration_tracking_database', 'MIGRATION_TRACKING_DATABASE', 'migration_tracking'),
        'tracking_location': _var('migration_tracking_location', 'MIGRATION_TRACKING_LOCATION', 's3a://data-lake/migration_tracking'),
        'report_output_location': _var('migration_report_location', 'MIGRATION_REPORT_LOCATION', 's3a://data-lake/migration_reports'),

        # Cluster type: report label and S3A committer choice ('MapR', 'HDP' or 'CDP')
        'cluster_type': _var('cluster_type', 'CLUSTER_TYPE', 'MapR', conf_key='cluster_type'),
        # Cluster Authentication ('mapr', 'kinit', or 'none')
        'auth_method': _var('auth_method', 'AUTH_METHOD', 'mapr', conf_key='auth_method'),  # 'mapr' or 'kinit'
        'service_account_user_id': _var('service_account_user_id', 'SERVICE_ACCOUNT_USER_ID', '', conf_key='service_account_user_id').strip(),
        'mapr_ticketfile_location': _var('mapr_ticketfile_location', 'MAPR_TICKETFILE_LOCATION', '/tmp/maprticket_${USER}', conf_key='mapr_ticketfile_location'),
        # HDFS nameservice (required for HDFS HA clusters; leave empty for MapR)
        'hdfs_nameservice': _var('hdfs_nameservice', 'HDFS_NAMESERVICE', '', conf_key='hdfs_nameservice'),

        # Listing tool
        's3_listing_tool': Variable.get('s3_listing_tool', default_var=os.getenv('S3_LISTING_TOOL', 'hadoop')),

        # Email / SMTP Configuration
        'smtp_conn_id': _var('migration_smtp_conn_id', 'MIGRATION_SMTP_CONN_ID', 'smtp_default'),
        'email_recipients': _var('migration_email_recipients', 'MIGRATION_EMAIL_RECIPIENTS', ''),

        # Path structure: when True (default), dest path is {bucket}/{database}/{table}.
        # When False, dest path is {bucket}/{table} (database folder omitted).
        'include_db_in_path': str(
            _var('migration_include_db_in_path', 'MIGRATION_INCLUDE_DB_IN_PATH', 'true')
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),

        # When True, dest path is {bucket}/{source path} instead of
        # {bucket}/{database}/{table}; include_db_in_path is then ignored.
        'use_source_relative_path': str(
            _var('migration_use_source_relative_path', 'MIGRATION_USE_SOURCE_RELATIVE_PATH',
                 'false', conf_key='use_source_relative_path')
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),
        # Comma-separated source path prefixes removed from the destination path.
        'source_path_strip_prefixes': parse_strip_prefixes(
            _var('migration_source_path_strip_prefixes', 'MIGRATION_SOURCE_PATH_STRIP_PREFIXES',
                 '', conf_key='source_path_strip_prefixes')
        ),

        'iceberg_drop_backup': str(
            _dag_run_conf.get(
                'iceberg_drop_backup',
                _var('migration_iceberg_drop_backup', 'MIGRATION_ICEBERG_DROP_BACKUP', 'false')
            )
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),

        'iceberg_inplace_text_ctas': str(
            _dag_run_conf.get(
                'iceberg_inplace_text_ctas',
                _var('migration_iceberg_inplace_text_ctas',
                     'MIGRATION_ICEBERG_INPLACE_TEXT_CTAS', 'true')
            )
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),

        # When true, create_hive_tables DROPS an existing destination table
        # (metadata only — EXTERNAL tables keep their S3 data) and recreates it
        # from scratch, instead of MSCK-repair-only. Used to fix tables created
        # by an older DAG version with wrongly-typed partition columns.
        'recreate_tables': str(
            _var('migration_recreate_tables', 'MIGRATION_RECREATE_TABLES', 'false')
        ).strip().lower() in ('1', 'true', 'yes', 'y', 'on'),

        'owner': dag_owner,

        # build_s3_opts and validate_bucket_endpoint_pairs resolve per-endpoint
        # credentials outside _var and need to know which namespace to read.
        'portal_run': _portal_run,
    }
    checkpoint_location = _var(
        'migration_distcp_checkpoint_location',
        'MIGRATION_DISTCP_CHECKPOINT_LOCATION',
        '',
    ).strip()
    config['distcp_checkpoint_location'] = checkpoint_location or (
        f"{config['tracking_location'].rstrip('/')}/_distcp_checkpoints"
    )
    # Discovery checkpoints let a retry skip tables already walked. Default
    # sits next to the DistCp checkpoints under tracking_location so both share
    # the same bucket and credentials.
    discovery_checkpoint_location = _var(
        'migration_discovery_checkpoint_location',
        'MIGRATION_DISCOVERY_CHECKPOINT_LOCATION',
        '',
    ).strip()
    config['discovery_checkpoint_location'] = discovery_checkpoint_location or (
        f"{config['tracking_location'].rstrip('/')}/_discovery_checkpoints"
    )

    if dag_owner and dag_owner != 'data-migration':
        try:
            from pyspark.sql import SparkSession
            spark = SparkSession.getActiveSession()
            if spark:
                spark.conf.set('spark.sql.kyuubi.session.user', dag_owner)
                logger.debug(f"[get_config] Set spark.sql.kyuubi.session.user={dag_owner}")
        except Exception:
            pass

    logger.info(
        f"[get_config] run_id={_run_id!r} tenant={_tenant or None!r} "
        f"ssh_conn_id={config['ssh_conn_id']!r} "
        f"service_account_user_id={config['service_account_user_id']!r} edge_temp_path={config['edge_temp_path']!r} "
        f"dag_owner={dag_owner!r}"
    )
    return config

# SSH timeout: 24 hours
SSH_COMMAND_TIMEOUT = 86400


def _login_shell(cmd: str, cluster_type: str = 'MapR') -> str:
    """Wrap a shell command for execution over SSH.

    - MapR: sources ``~/.profile`` directly (customer-tested approach).
    - HDP (and any non-MapR cluster): uses ``bash -l`` (login shell) so
      /etc/profile.d/*.sh is sourced, ensuring JAVA_HOME, SPARK_HOME,
      HADOOP_HOME, HADOOP_CONF_DIR and PATH are set.

    The command runs in a subshell so its `set -e` can't reach an EXIT trap the
    profile sets (e.g. `trap clear EXIT`, which fails without a TERM and would
    otherwise become the session's exit code).
    """
    cmd = f"(\n{cmd}\n)"
    if cluster_type.upper() == 'MAPR':
        return f"source ~/.profile 2>/dev/null || true\n{cmd}"
    return f"bash -l <<'__LOGIN_SHELL_EOF__'\n{cmd}\n__LOGIN_SHELL_EOF__\n"


def _cluster_auth_check_cmd(auth_method: str, expected_user: str) -> str:
    """Shell check for the edge node's cluster login, shared by the DAG pre-checks.

    Prints CLUSTER_AUTH_OK, or prints CLUSTER_AUTH_FAIL: <reason> and exits 1.
    MapR needs a `maprlogin print` ticket for expected_user; Kerberos needs a valid
    TGT whose principal is expected_user (the login user when empty for both);
    anything else needs nothing.
    """
    if auth_method == 'mapr':
        return f"""
EXPECTED_USER={shlex.quote(expected_user)}
if [ -z "$EXPECTED_USER" ]; then EXPECTED_USER=$(id -un); fi
if maprlogin print 2>/dev/null | grep -qF -- "$EXPECTED_USER"; then
    echo "CLUSTER_AUTH_OK"
else
    echo "CLUSTER_AUTH_FAIL: No valid MapR ticket found for user '$EXPECTED_USER'. Run maprlogin on the edge node."
    exit 1
fi
"""
    if auth_method == 'kinit':
        return f"""
EXPECTED_USER={shlex.quote(expected_user)}
if [ -z "$EXPECTED_USER" ]; then EXPECTED_USER=$(id -un); fi
if ! klist -s 2>/dev/null; then
    echo "CLUSTER_AUTH_FAIL: No valid Kerberos TGT found. Ensure ~/.profile runs kinit or a valid ticket exists."
    exit 1
fi
# MIT prints "Default principal:", Heimdal "Principal:".
PRINCIPAL=$(klist 2>/dev/null | sed -n -e 's/^Default principal: //p' -e 's/^[[:space:]]*Principal: //p' | head -1)
# Bare lowercase name, like Hadoop's default auth_to_local. Also applied to the expected
# user, which can be DOMAIN\\user or user@domain on AD-joined hosts.
_bare_user() {{ u=${{1##*\\\\}}; u=${{u%%@*}}; u=${{u%%/*}}; printf '%s' "$u" | tr '[:upper:]' '[:lower:]'; }}
TICKET_USER=$(_bare_user "$PRINCIPAL")
if [ -z "$TICKET_USER" ] || [ "$TICKET_USER" != "$(_bare_user "$EXPECTED_USER")" ]; then
    echo "CLUSTER_AUTH_FAIL: Kerberos ticket is for '$PRINCIPAL', expected service account '$EXPECTED_USER'. Run kinit as the service account on the edge node, or set service_account_user_id."
    exit 1
fi
echo "CLUSTER_AUTH_OK"
klist 2>/dev/null | head -4
"""
    return 'echo "CLUSTER_AUTH_OK"'


# `hadoop distcp` with no arguments prints its usage and exits non-zero, so match the
# usage line itself: a missing DistCp class also prints "distcp" in its error. hadoop
# stays out of the pipeline so a profile's pipefail/errexit can't turn usage into a fail.
DISTCP_CHECK_CMD = """DISTCP_USAGE=$(hadoop distcp 2>&1 || true)
if printf '%s\\n' "$DISTCP_USAGE" | grep -i '^usage: distcp' >/dev/null; then echo DISTCP_OK; else echo DISTCP_FAIL; fi"""

def _edge_path_template(path: str) -> str:
    if not path:
        return path
    p = path.replace('${USER}', '${MIG_USER}').replace('$USER', '${MIG_USER}').replace('{user}', '${MIG_USER}')
    if p.startswith('~'):
        p = '/user/${MIG_USER}' + p[1:]
    p = p.rstrip('/')
    return p or '/'


def _hive_scratch_dir(config: dict) -> str:
    """Resolve the Hive scratch dir for edge-node PySpark sessions.

    Rejects shell/format placeholders: the value is interpolated into a Python
    script that is written over SFTP, which does not expand shell variables.
    """
    path = str(config.get('hive_scratch_dir') or '/tmp/hive').strip().rstrip('/') or '/tmp/hive'
    if '$' in path or '{' in path or path.startswith('~'):
        raise ValueError(
            f"cluster_hive_scratch_dir must be a literal path, got: {path}"
        )
    return path


def cluster_login(run_id: str) -> dict:
    """SSH to edge node, perform cluster login (MapR or Kerberos), create temp dir.

    This is the core logic — DAG files wrap it with @task to make it an Airflow task.
    """
    from airflow.providers.ssh.hooks.ssh import SSHHook

    config = get_config()
    ssh = SSHHook(ssh_conn_id=config['ssh_conn_id'])
    temp_dir = f"{_edge_path_template(config['edge_temp_path'])}/{run_id}"
    distcp_log_root = str(config.get('distcp_log_root') or '/tmp').rstrip('/') or '/tmp'

    logger.info(
        f"[cluster_login] run_id={run_id} tenant={config.get('tenant') or 'default'} "
        f"ssh_conn_id={config['ssh_conn_id']} edge_temp_path={config['edge_temp_path']} "
        f"mapr_ticketfile_location={config.get('mapr_ticketfile_location', '')}"
    )

    auth_method = config.get('auth_method', 'mapr')
    sa_user = str(config.get('service_account_user_id') or '').strip()
    mapr_ticketfile = _edge_path_template(config.get('mapr_ticketfile_location', '/tmp/maprticket_${USER}'))

    auth_script_parts = []

    auth_script_parts.append(f"""

CONFIGURED_SA_USER={shlex.quote(sa_user)}
if [ -n "$CONFIGURED_SA_USER" ]; then
    MIG_USER="$CONFIGURED_SA_USER"
    MIG_USER_SOURCE="config:service_account_user_id"
else
    MIG_USER=$(id -un)
    MIG_USER_SOURCE="login shell (.profile)"
fi
export MIG_USER

echo "=== Cluster Authentication ({auth_method}) ==="

if [ "{auth_method}" = "mapr" ]; then
    MAPR_TICKETFILE_LOCATION="{mapr_ticketfile}"
    export MAPR_TICKETFILE_LOCATION

    if maprlogin print 2>/dev/null | grep -qF -- "$MIG_USER"; then
        echo "Using existing valid MapR ticket"
    else
        echo "ERROR: No valid MapR ticket found"
        echo "Please ensure a valid MapR ticket exists before running this DAG"
        exit 1
    fi

elif [ "{auth_method}" = "kinit" ]; then
    echo "Kerberos authentication handled via login shell"

elif [ "{auth_method}" = "none" ]; then
    echo "No authentication required (auth_method=none)"

else
    echo "ERROR: Unknown auth_method: {auth_method}"
    exit 1
fi

echo "Authentication successful"
""")

    auth_script_parts.append(f"""
if [ -z "$CONFIGURED_SA_USER" ]; then
    if [ "{auth_method}" = "mapr" ]; then
        TICKET_USER=$(maprlogin print 2>/dev/null | sed -n 's/.*user = \\([^,]*\\),.*/\\1/p' | head -1)
        if [ -n "$TICKET_USER" ]; then
            MIG_USER="$TICKET_USER"
            MIG_USER_SOURCE="active MapR ticket"
        fi
    fi
    export MIG_USER
    echo "WARNING: service_account_user_id is not configured. Falling back to"
    echo "WARNING: '$MIG_USER' from $MIG_USER_SOURCE. Set service_account_user_id"
    echo "WARNING: explicitly so temp and log paths do not depend on .profile."
fi
echo "EFFECTIVE_USER=$MIG_USER"
echo "SERVICE_ACCOUNT_SOURCE=$MIG_USER_SOURCE"

echo "=== Creating temp directory ==="
RESOLVED_TEMP_DIR="{temp_dir}"
mkdir -p "$RESOLVED_TEMP_DIR"
chmod 755 "$RESOLVED_TEMP_DIR"

echo "=== Creating DistCp log directory on cluster FS ==="
RESOLVED_DISTCP_LOG_DIR="{distcp_log_root}/$MIG_USER/distcp_logs/{run_id}"
hadoop fs -mkdir -p "$RESOLVED_DISTCP_LOG_DIR"
hadoop fs -chmod 700 "$RESOLVED_DISTCP_LOG_DIR" || true

echo "CLUSTER_LOGIN_SUCCESS"
echo "TEMP_DIR=$RESOLVED_TEMP_DIR"
echo "DISTCP_LOG_DIR=$RESOLVED_DISTCP_LOG_DIR"
""")
    full_script = "set -e\n" + "\n".join(auth_script_parts)
    with ssh.get_conn() as client:
        _, stdout, stderr = client.exec_command(
            _login_shell(full_script, config.get('cluster_type', 'MapR')), timeout=300
        )
        output = stdout.read().decode()
        error = stderr.read().decode()
        exit_code = stdout.channel.recv_exit_status()

        logger.info("=== Cluster Login Output ===")
        logger.info(output)

        if exit_code != 0:
            logger.error("=== Cluster Login Errors ===")
            logger.error(error)
            raise Exception(
                f"Cluster login setup failed with exit code {exit_code}\n"
                f"Error: {error}\n"
                f"Output: {output[-500:]}"
            )

        if "CLUSTER_LOGIN_SUCCESS" not in output:
            raise Exception(
                f"Cluster login setup incomplete - success marker not found\n"
                f"Output: {output[-500:]}"
            )

    resolved_sa_user = sa_user
    resolved_sa_source = ('config:service_account_user_id' if sa_user else 'login shell (.profile)')
    resolved = temp_dir
    resolved_log_dir = f"{distcp_log_root}/{sa_user or 'migration'}/distcp_logs/{run_id}"
    for line in output.splitlines():
        if line.startswith("TEMP_DIR="):
            val = line.split("=", 1)[1].strip()
            if val:
                resolved = val
        elif line.startswith("DISTCP_LOG_DIR="):
            val = line.split("=", 1)[1].strip()
            if val:
                resolved_log_dir = val
        elif line.startswith(("EFFECTIVE_USER=", "MAPR_EFFECTIVE_USER=")):
            val = line.split("=", 1)[1].strip()
            if val:
                resolved_sa_user = val
        elif line.startswith("SERVICE_ACCOUNT_SOURCE="):
            val = line.split("=", 1)[1].strip()
            if val:
                resolved_sa_source = val

    logger.info("=== Service Account ===")
    logger.info(f"[cluster_login] Service account user : {resolved_sa_user}")
    logger.info(f"[cluster_login] Resolved from        : {resolved_sa_source}")
    logger.info(f"[cluster_login] Edge temp dir        : {resolved}")
    logger.info(f"[cluster_login] DistCp log dir       : {resolved_log_dir}")
    if not sa_user:
        logger.warning(
            "[cluster_login] service_account_user_id is not configured — paths were "
            "derived from the edge node's .profile identity. Set it explicitly so "
            "temp and log paths are predictable per tenant."
        )

    return {
        'temp_dir': resolved,
        'run_id': run_id,
        'distcp_log_dir': resolved_log_dir,
        'service_account_user_id': resolved_sa_user,
        'service_account_source': resolved_sa_source,
    }


def _s3a_committer_opts(config: dict) -> str:
    """Return S3A magic-committer JVM flags for HDP and CDP clusters.

    MapR has its own S3 connector and doesn't use FileOutputCommitter, so no
    flags are needed there. HDP 3.x and CDP 7.x use vanilla S3A whose default v1
    committer tries an atomic rename on S3 (unsupported), causing
    CommitterEventHandler failures. The magic committer bypasses that with S3
    multipart uploads.
    """
    if config.get('cluster_type', 'MapR').upper() in ('HDP', 'CDP'):
        return (
            " -Dmapreduce.outputcommitter.factory.scheme.s3a="
            "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory"
            " -Dfs.s3a.committer.name=magic"
        )
    return ""


def _endpoint_credentials(ep_hostname: str, config: dict) -> tuple[str, str]:
    """Credentials for a row that names its own S3 endpoint.

    These key names are built from a hostname at run time, so they cannot live
    in PORTAL_OWNED_KEYS — the origin is checked here instead. A hand-launched
    run reads the per-host Variable then the per-host env var; a portal run
    reads only nx1_<host>_*, so a per-host value set in the Airflow UI can no
    longer outrank the credential the portal supplied for this run. Either
    origin falls back to the resolved global pair.
    """
    if config.get('portal_run'):
        access_key = Variable.get(f'nx1_{ep_hostname}_access_key', default_var='')
        secret_key = Variable.get(f'nx1_{ep_hostname}_secret_key', default_var='')
    else:
        env_slug = ep_hostname.upper().replace('.', '_').replace('-', '_')
        access_key = Variable.get(f'{ep_hostname}_access_key',
                                  default_var=os.getenv(f'{env_slug}_ACCESS_KEY', ''))
        secret_key = Variable.get(f'{ep_hostname}_secret_key',
                                  default_var=os.getenv(f'{env_slug}_SECRET_KEY', ''))
    # Both-or-neither: falling back one half at a time would sign with this
    # host's access key and the tenant's global secret, which S3 rejects as
    # SignatureDoesNotMatch rather than as a missing credential.
    if access_key and secret_key:
        return access_key, secret_key
    return (config.get('s3_access_key') or '', config.get('s3_secret_key') or '')


_BUDGET_KEYS = {
    'total_mappers': 'migration_distcp_total_mappers',
    'total_bandwidth_mbps': 'migration_distcp_total_bandwidth_mbps',
    'concurrent_jobs': 'migration_distcp_concurrent_jobs',
}


# A YARN queue name or dotted path (root.etl.migration). The name reaches a
# bash heredoc over SSH, where shlex quoting doesn't stop a newline from ending
# the heredoc, so anything else is refused rather than quoted.
_QUEUE_NAME = re.compile(r'[A-Za-z0-9_.-]{1,255}')


def _queue_name(queue: str) -> str:
    if queue and not _QUEUE_NAME.fullmatch(queue):
        raise ValueError(
            "The YARN queue (migration_yarn_queue_name, or the portal's "
            "migration_distcp_queue_name) must be a YARN queue name: letters, digits, "
            f"dots, dashes and underscores, at most 255 characters (got {queue[:40]!r})."
        )
    return queue


def _validate_distcp_budget(budget: dict) -> None:
    """Refuse a budget that is half set or can't give every job a mapper and 1 MB/s."""
    missing = [_BUDGET_KEYS[k] for k, v in budget.items() if v is None]
    if missing and len(missing) < len(_BUDGET_KEYS):
        raise ValueError(
            f"The DistCp queue budget is half set: {', '.join(missing)} "
            f"{'is' if len(missing) == 1 else 'are'} missing. Set all three, or none."
        )
    if missing:
        return
    total_mappers, total_bandwidth, concurrent = (
        budget['total_mappers'], budget['total_bandwidth_mbps'], budget['concurrent_jobs'])
    if total_mappers < concurrent:
        raise ValueError(
            f"migration_distcp_total_mappers ({total_mappers}) must be at least "
            f"migration_distcp_concurrent_jobs ({concurrent}): every job needs a mapper."
        )
    if total_bandwidth < concurrent * (total_mappers // concurrent):
        raise ValueError(
            f"migration_distcp_total_bandwidth_mbps ({total_bandwidth}) must be at least "
            f"{concurrent * (total_mappers // concurrent)}: every mapper needs 1 MB/s."
        )


def distcp_budget(config: dict) -> tuple[int, int, int] | None:
    """(total_mappers, total_bandwidth_mbps, concurrent_jobs), or None when no budget is set."""
    values = (config.get('distcp_total_mappers'), config.get('distcp_total_bandwidth_mbps'),
              config.get('distcp_concurrent_jobs'))
    return None if None in values else values


def distcp_job_size(config: dict) -> tuple[int, int]:
    """(mappers, bandwidth MB/s per mapper) for every DistCp job of this run.

    With a budget each job gets an equal share; DistCp itself never launches
    more maps than its copy listing has entries, so a small input uses less.
    Without one, the forced pair if both halves are set, else the defaults.
    """
    budget = distcp_budget(config)
    if budget:
        total_mappers, total_bandwidth, concurrent = budget
        mappers = total_mappers // concurrent
        return mappers, total_bandwidth // (concurrent * mappers)

    forced_m = str(config.get('distcp_mappers') or '').strip()
    forced_b = str(config.get('distcp_bandwidth') or '').strip()
    if forced_m and forced_b:
        return int(forced_m), int(forced_b)
    if forced_m or forced_b:
        missing = 'migration_distcp_bandwidth' if forced_m else 'migration_distcp_mappers'
        raise ValueError(
            f"DistCp fixed sizing is half-configured: {missing} is not set. "
            f"Set both migration_distcp_mappers and migration_distcp_bandwidth, or neither."
        )
    return int(config['distcp_default_mappers']), int(config['distcp_default_bandwidth'])


PORTAL_DAG_SUFFIX = '_nx1'
DEFAULT_POOL = 'default_pool'
DISTCP_POOL_PREFIX = 'migration_distcp'


def distcp_pool(dag_id: str, base_dag_id: str) -> str:
    """The Airflow pool this copy's DistCp task runs in. Called at DAG parse time.

    The pool is named after the copy's suffix (`migration_distcp_nx1` for the
    portal's copy, `migration_distcp_<suffix>` for one deployed by deploy.py),
    so DAG 1 and the folder copy of one copy share it. Airflow 3 never schedules
    a task whose pool doesn't exist, so a pool is only used where something
    guarantees it: aiapi ensures the portal's, and a hand copy only uses its
    own once a budget is set for it (the operator creates the pool first).
    Never raises: the DAG must parse whatever the Variables say.
    """
    suffix = dag_id[len(base_dag_id):] if dag_id.startswith(base_dag_id) else ''
    pool = DISTCP_POOL_PREFIX + suffix
    if suffix == PORTAL_DAG_SUFFIX:
        return pool
    raw = ''
    try:
        from airflow.models import Variable
        raw = str(Variable.get('migration_distcp_concurrent_jobs', default_var='') or '').strip()
    except Exception:
        raw = ''
    if not raw:
        raw = os.getenv('MIGRATION_DISTCP_CONCURRENT_JOBS', '').strip()
    try:
        return pool if int(raw) > 0 else DEFAULT_POOL
    except ValueError:
        return DEFAULT_POOL


def distcp_sizing_mode(config: dict) -> str:
    """Where this run's DistCp numbers come from, for the task log."""
    mappers, bandwidth = distcp_job_size(config)
    budget = distcp_budget(config)
    if budget:
        total_mappers, total_bandwidth, concurrent = budget
        return (f"BUDGET — every job gets -m {mappers} -bandwidth {bandwidth}: "
                f"{total_mappers} mappers and {total_bandwidth} MB/s shared by "
                f"{concurrent} concurrent DistCp jobs.")
    if str(config.get('distcp_mappers') or '').strip():
        return (f"FIXED — forced pair: every job gets -m {mappers} -bandwidth {bandwidth} "
                f"(migration_distcp_mappers/migration_distcp_bandwidth). No budget is set.")
    return (f"FIXED — defaults: every job gets -m {mappers} -bandwidth {bandwidth} "
            f"(migration_distcp_default_mappers/_default_bandwidth). No budget is set.")


# =============================================================================
# DistCp batch planning
# =============================================================================
# Cost weights. Deliberately module constants rather than config keys: the
# ratios between them are what the packer consumes, and a 30x error in the
# assumed throughput costs under 5% makespan (see the design doc's Evidence),
# so exposing them bought tuning guidance for terms that do not move the plan.
_COST_MBPS = 150
_COST_SECONDS_PER_JOB = 45
_COST_SECONDS_PER_PATH_SCAN = 12
_COST_BASE_SECONDS = 30
_COST_SECONDS_PER_FILE = 0.002
_COST_MKDIR_SECONDS_PER_PATH = 2
# A batch is allowed a quarter more than its plan before the deadline bites.
_BUDGET_SLACK = 1.25
# The largest share of execution_timeout a batch budget may claim, so the soft
# budget always fires before Airflow's SIGKILL discards the batch's XCom.
_BATCH_BUDGET_FRACTION = 0.9
# Batch-count floor per concurrency lane, so a small run still spreads out.
_BATCHES_PER_LANE = 2


def effective_source_metrics(table: dict) -> tuple[int, int]:
    """Return (size_bytes, file_count) DistCp will actually move for one table.

    A partition filter narrows the copy, so the filtered totals are the real
    input. run_distcp_ssh and estimate_distcp_cost must agree on this rule or
    the plan describes a copy that never happens.
    """
    if table.get('partition_filter_active'):
        size = table.get('filtered_source_size_bytes',
                         table.get('source_total_size_bytes', 0))
        files = table.get('filtered_file_count',
                          table.get('source_file_count', 0))
    else:
        size = table.get('source_total_size_bytes', 0)
        files = table.get('source_file_count', 0)
    return int(size or 0), int(files or 0)


def _cost_mbps(config: dict, files_per_job: int | None = None) -> int:
    """Copy rate the estimate assumes: 150 MB/s, or what a job's budget share allows.

    Under a budget each map is capped at the per-mapper bandwidth, and DistCp
    runs at most one map per file, so a job copies at most
    per_mapper_bw * min(per_job_mappers, files) — far below 150 MB/s for a
    one-file table. Estimating faster would set call timeouts that kill healthy
    copies (timeouts are never retried). Without a budget the rate stays 150.
    """
    if not distcp_budget(config):
        return _COST_MBPS
    mappers, per_mapper_bw = distcp_job_size(config)
    if files_per_job is not None:
        mappers = min(mappers, max(files_per_job, 1))
    return min(_COST_MBPS, mappers * per_mapper_bw)


def estimate_distcp_cost(table: dict, config: dict) -> float:
    """Estimated wall-clock seconds to copy one table.

    Mirrors the three shell paths in run_distcp_ssh rather than size alone.
    With preserve_delete on (the default) a partition-filtered copy submits one
    DistCp job per non-empty partition and scans every partition path twice, so
    for those tables partition count dominates bytes.

    Weights are fixed constants, not config: see the design doc. Calibrated for
    a full first copy. Every copy runs -update, so on a re-run the real cost is
    dominated by the before/after directory scans and this overestimates —
    relative ordering survives, which is what the packer needs.
    """
    if table.get('error') or table.get('error_type'):
        return 0.0

    size_bytes, file_count = effective_source_metrics(table)
    filtered = bool(table.get('partition_filter_active'))
    partitions = list(table.get('filtered_partitions') or []) if filtered else []

    if filtered and not partitions:
        # The loop SKIPs a filter that matched nothing before any copy work.
        return float(_COST_BASE_SECONDS)

    paths = len(partitions) if filtered else 1

    if file_count == 0:
        # Empty source: one SSH call of mkdir -p, no job and no metrics scans.
        return float(_COST_BASE_SECONDS + paths * _COST_MKDIR_SECONDS_PER_PATH)

    if filtered and config.get('distcp_preserve_delete'):
        counts = table.get('partition_file_counts') or {}
        # .get(p, 1) mirrors the shell: an absent count means "assume non-empty".
        jobs = sum(1 for p in partitions if counts.get(p, 1) > 0)
    else:
        jobs = 1

    return (
        _COST_BASE_SECONDS
        + size_bytes / (_cost_mbps(config, max(1, file_count // jobs)) * 1024 * 1024)
        + jobs * _COST_SECONDS_PER_JOB
        + paths * _COST_SECONDS_PER_PATH_SCAN * 2
        + file_count * _COST_SECONDS_PER_FILE
    )


def _cap_ceiling(backstop_seconds: float) -> float:
    """Largest per-batch cost whose budget can still fire before the SIGKILL.

    Shared by resolve_batch_cap and distcp_batching_mode so the cap and the
    label describing which term produced it cannot disagree.
    """
    return _BATCH_BUDGET_FRACTION * backstop_seconds / _BUDGET_SLACK


def resolve_batch_cap(
    total_cost: float, lanes: int, backstop_seconds: float
) -> float:
    """Per-batch cost ceiling in seconds. No knobs, two terms.

    The backstop term is the largest batch whose budget can still fire before
    Airflow's execution_timeout SIGKILLs the task; a cap above it produces
    batches that die without writing their FAILED rows, which is what the
    retired migration_distcp_max_batches actively caused at 500 tables.

    The lane term is a floor on batch count, so a small run spreads across the
    concurrency available to it instead of collapsing into a single task. It
    only binds below roughly lanes * _BATCHES_PER_LANE * ceiling of total work.

    backstop_seconds is a parameter, not a constant, because it belongs to the
    DAG (_DISTCP_EXECUTION_TIMEOUT) and shared.py must not import the DAG.
    """
    ceiling = _cap_ceiling(backstop_seconds)
    if lanes <= 0:
        return ceiling
    return min(ceiling, total_cost / (lanes * _BATCHES_PER_LANE))


def pack_tables_into_batches(
    tables: list[dict], cap_seconds: float, config: dict
) -> list[tuple[float, list[dict]]]:
    """First-fit-decreasing pack of one group's tables into cost-capped bins.

    Returns (bin_cost, bin_tables) sorted by cost descending, so the caller can
    give the expensive batches the low map indexes and let Airflow start them
    first.

    Never drops a table: one costing more than the cap gets a bin to itself, and
    max_tables_per_batch is a hard cap that wins over the cost cap. Zero-cost
    skippable tables are packed too — their SKIPPED status is written by
    update_distcp_status from whichever element they belong to.
    """
    max_tables = int(config['distcp_max_tables_per_batch'])
    costed = sorted(
        ((estimate_distcp_cost(t, config), t) for t in tables),
        key=lambda pair: pair[0],
        reverse=True,
    )

    bins: list[list] = []  # [cost, tables]
    for cost, table in costed:
        for b in bins:
            if len(b[1]) < max_tables and b[0] + cost <= cap_seconds:
                b[0] += cost
                b[1].append(table)
                break
        else:
            bins.append([cost, [table]])

    bins.sort(key=lambda b: b[0], reverse=True)
    return [(b[0], b[1]) for b in bins]


def distcp_batching_mode(
    cap_seconds: float, lanes: int, backstop_seconds: float, config: dict
) -> str:
    """Describe the derived batch plan, for the task log.

    Naming which term bound the cap is the point: without it a plan of one
    giant batch reads identically whether the backstop ceiling bound or the
    lane floor did.
    """
    ceiling = _cap_ceiling(backstop_seconds)
    bound_by = (
        'execution_timeout backstop' if cap_seconds >= ceiling
        else f'{lanes}-lane floor'
    )
    return (
        f"DERIVED-CAP — cap {cap_seconds:.0f}s/batch (bound by the "
        f"{bound_by}), at most {config['distcp_max_tables_per_batch']} "
        f"tables/batch; weights fixed at {_COST_MBPS} MB/s, "
        f"{_COST_SECONDS_PER_JOB}s/job, {_COST_SECONDS_PER_PATH_SCAN}s/"
        f"path-scan (not configurable)"
    )


_XMX_RE = re.compile(r'-Xmx(\d+)([kKmMgG]?)(?=\s|$)')
_HEAP_FRACTION = 0.8
_CONTAINER_STEP_MB = 512
_CONTAINER_KILL_RE = re.compile(
    r'running beyond physical memory limits\. Current usage: ([\d.]+ [KMGT]?B) of '
    r'([\d.]+ [KMGT]?B) physical memory used'
)


def parse_heap_mb(java_opts: str) -> int | None:
    """Return the last -Xmx in a JVM options string, in MB, or None when absent."""
    matches = _XMX_RE.findall(java_opts or '')
    if not matches:
        return None
    value, unit = matches[-1]
    size = int(value)
    unit = unit.lower()
    if unit == 'g':
        return size * 1024
    if unit == 'k':
        return max(1, math.ceil(size / 1024))
    if unit == 'm':
        return size
    return max(1, math.ceil(size / (1024 * 1024)))


def container_mb_for_heap(heap_mb: int) -> int:
    """Smallest YARN container that holds heap_mb at the usual 80% heap share, rounded up to 512 MB."""
    needed = math.ceil(heap_mb / _HEAP_FRACTION)
    return math.ceil(needed / _CONTAINER_STEP_MB) * _CONTAINER_STEP_MB


def effective_distcp_map_memory_mb(config: dict) -> str:
    """mapreduce.map.memory.mb to send, raised to fit the -Xmx heap when it would otherwise be killed."""
    map_memory = str(config.get('distcp_map_memory_mb') or '').strip()
    heap_mb = parse_heap_mb(str(config.get('distcp_map_java_opts') or ''))
    if heap_mb is None:
        return map_memory
    try:
        configured = int(map_memory) if map_memory else None
    except ValueError:
        configured = None
    if configured is not None and configured >= heap_mb:
        if configured < container_mb_for_heap(heap_mb):
            logger.warning(
                f"[DistCp] migration_distcp_map_memory_mb={configured} leaves little room above "
                f"the -Xmx{heap_mb}m heap; mappers may be killed for exceeding the container"
            )
        return map_memory
    derived = container_mb_for_heap(heap_mb)
    logger.warning(
        f"[DistCp] migration_distcp_map_java_opts sets -Xmx{heap_mb}m but "
        f"migration_distcp_map_memory_mb is {map_memory or 'not set'}; YARN would kill every "
        f"mapper that grows past its container, so using mapreduce.map.memory.mb={derived}. "
        f"Set migration_distcp_map_memory_mb explicitly to silence this"
    )
    return str(derived)


def distcp_container_kill_hint(output: str) -> str:
    """One-line reason when DistCp mappers were killed for exceeding their YARN container, else ''."""
    matches = _CONTAINER_KILL_RE.findall(output or '')
    if not matches:
        return ''
    used, limit = matches[-1]
    return (
        f"Mapper container killed for exceeding its memory limit ({used} used of {limit}, "
        f"{len(matches)} task attempt(s)). Raise migration_distcp_map_memory_mb and keep "
        f"the -Xmx in migration_distcp_map_java_opts at about 80% of it"
    )


def distcp_jvm_opts(config: dict) -> str:
    """Build the leading-space-prefixed -D block that follows build_s3_opts in a DistCp command."""
    opts = ''

    map_memory = effective_distcp_map_memory_mb(config)
    if map_memory:
        opts += f" -Dmapreduce.map.memory.mb={map_memory}"

    map_java_opts = str(config.get('distcp_map_java_opts') or '').strip()
    if map_java_opts:
        opts += f" -Dmapreduce.map.java.opts={shlex.quote(map_java_opts)}"

    queue = str(config.get('yarn_queue_name') or '').strip()
    if queue:
        opts += f" -Dmapreduce.job.queuename={shlex.quote(queue)}"

    # Deliberately unquoted: this is a raw flag string, so it must already be
    # -D-formatted and it reaches the shell unescaped. Trusted input only.
    extra = str(config.get('distcp_extra_hadoop_opts') or '').strip()
    if extra:
        opts += f" {extra}"

    return opts


def build_s3_opts(dest_bucket_url: str, config: dict, dest_endpoint: str = '') -> str:
    """Build per-bucket Hadoop S3A JVM options scoped to the destination bucket name.

    Resolution order:
      Case 1 — dest_endpoint is provided (from the Excel 'endpoint' column):
        - Endpoint  : used directly from dest_endpoint.
        - Credentials: looked up via Airflow Variable '<endpoint-hostname>_access_key/secret_key'
                       or env var '<ENDPOINT_HOSTNAME>_ACCESS_KEY/SECRET_KEY'.
        - Emitted as fs.s3a.bucket.<name>.* so multi-tenant rows in one DistCp command
          carry isolated credentials per bucket.
        The endpoint hostname is used as the credential slug so that two buckets with the
        same name on different tenant managers are always disambiguated by their endpoint.

      Case 2 — no dest_endpoint (original single-tenant behaviour, unchanged):
        - Uses the global config keys s3_endpoint / s3_access_key / s3_secret_key.
        - Emitted as unscoped fs.s3a.* properties, exactly as before this feature.
        - If those are also empty, Hadoop uses its own credential chain (e.g. IAM role).

    Credential Variable naming (Case 1):
      Slug = hostname of dest_endpoint, lowercased, e.g. "s3.tenant-a.example.com"
      Hyphens and dots are kept in the Airflow Variable name; env var uses underscores.

      Airflow Variable (manual)                 Airflow Variable (portal run)
      ----------------------------------------- -------------------------------------------
      s3.tenant-a.example.com_access_key        nx1_s3.tenant-a.example.com_access_key
      s3.tenant-a.example.com_secret_key        nx1_s3.tenant-a.example.com_secret_key

      A hand-launched run falls through further, to an env var, when neither
      Variable above is set: S3_TENANT_A_EXAMPLE_COM_ACCESS_KEY / _SECRET_KEY
      for this slug. A portal run has no env var fallback — nx1_<host>_*
      resolves straight to the global instead.
    """
    from urllib.parse import urlparse

    raw = (dest_bucket_url or '').strip()
    for prefix in ('s3a://', 's3n://', 's3://'):
        if raw.startswith(prefix):
            raw = raw[len(prefix):]
            break
    bucket_name = urlparse(f's3a://{raw}').netloc.lower().strip()

    if not bucket_name:
        logger.warning(f"[build_s3_opts] Could not extract bucket name from '{dest_bucket_url}' — falling back to global credentials")

    endpoint = (dest_endpoint or '').strip()

    if endpoint and bucket_name:
        ep_hostname = urlparse(endpoint).hostname or urlparse(endpoint).netloc or endpoint
        ep_hostname = ep_hostname.lower().strip()

        access_key, secret_key = _endpoint_credentials(ep_hostname, config)

        s3_opts = f" -Dfs.s3a.bucket.{bucket_name}.endpoint={endpoint}"
        if access_key:
            s3_opts += f" -Dfs.s3a.bucket.{bucket_name}.access.key={access_key}"
        if secret_key:
            s3_opts += f" -Dfs.s3a.bucket.{bucket_name}.secret.key={secret_key}"
        s3_opts += _s3a_committer_opts(config)
        return s3_opts

    global_endpoint   = config.get('s3_endpoint')   or ''
    global_access_key = config.get('s3_access_key') or ''
    global_secret_key = config.get('s3_secret_key') or ''

    s3_opts = ""
    if global_endpoint:
        s3_opts += f" -Dfs.s3a.endpoint={global_endpoint}"
    if global_access_key:
        s3_opts += f" -Dfs.s3a.access.key={global_access_key}"
    if global_secret_key:
        s3_opts += f" -Dfs.s3a.secret.key={global_secret_key}"
    s3_opts += _s3a_committer_opts(config)
    return s3_opts


def validate_bucket_endpoint_pairs(grouped: dict, config: dict) -> None:
    """Pre-flight check: verify each (bucket, endpoint) pair in the Excel config is reachable"""
    try:
        from urllib.parse import urlparse as _urlparse

        import boto3
        from botocore.exceptions import ClientError
    except ImportError:
        logger.warning(
            "[ValidateBucketEndpoint] boto3 not available — skipping pre-flight validation"
        )
        return

    errors = []
    checked: set = set()

    for (src_db, _dest_db, bucket_val, endpoint_val, _partition_filter), _group in grouped.items():
        if not endpoint_val:
            continue

        pair = (bucket_val, endpoint_val)
        if pair in checked:
            continue
        checked.add(pair)

        raw = bucket_val.strip()
        for prefix in ('s3a://', 's3n://', 's3://'):
            if raw.startswith(prefix):
                raw = raw[len(prefix):]
                break
        bucket_name = _urlparse(f's3a://{raw}').netloc.lower().strip()

        if not bucket_name:
            errors.append(
                f"  - src_db={src_db}: could not extract bucket name from '{bucket_val}'"
            )
            continue

        ep_hostname = (
            _urlparse(endpoint_val).hostname
            or _urlparse(endpoint_val).netloc
            or endpoint_val
        )
        ep_hostname = ep_hostname.lower().strip()

        access_key, secret_key = _endpoint_credentials(ep_hostname, config)

        try:
            s3 = boto3.client(
                's3',
                endpoint_url=endpoint_val,
                aws_access_key_id=access_key or None,
                aws_secret_access_key=secret_key or None,
            )
            s3.head_bucket(Bucket=bucket_name)
            logger.info(
                f"[ValidateBucketEndpoint] ✓ bucket='{bucket_name}' "
                f"reachable at endpoint='{endpoint_val}'"
            )
        except ClientError as exc:
            code = exc.response.get('Error', {}).get('Code', '')
            if code in ('403', 'AccessDenied'):
                logger.warning(
                    f"[ValidateBucketEndpoint] bucket='{bucket_name}' at "
                    f"endpoint='{endpoint_val}' returned 403 — bucket exists but "
                    f"credentials may lack full access. Proceeding."
                )
            elif code in ('404', 'NoSuchBucket'):
                errors.append(
                    f"  - src_db={src_db}: bucket='{bucket_name}' does NOT exist at "
                    f"endpoint='{endpoint_val}' (HTTP 404) — "
                    f"likely a bucket/endpoint mismatch in the Excel config"
                )
            else:
                errors.append(
                    f"  - src_db={src_db}: bucket='{bucket_name}' at "
                    f"endpoint='{endpoint_val}' returned unexpected S3 error "
                    f"{code}: {exc}"
                )
        except Exception as exc:
            errors.append(
                f"  - src_db={src_db}: could not reach endpoint='{endpoint_val}' "
                f"for bucket='{bucket_name}': {exc}"
            )

    if errors:
        raise Exception(
            f"[ParseExcel] Bucket/endpoint validation failed for {len(errors)} "
            f"pair(s). Fix the Excel config and re-trigger the DAG:\n"
            + "\n".join(errors)
        )



def _list_iceberg_tables(spark, base_path):
    """List subdirectories under base_path that contain a metadata/ folder."""
    try:
        from py4j.java_gateway import java_import

        java_import(spark._jvm, 'org.apache.hadoop.fs.*')
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI(base_path),
            spark._jsc.hadoopConfiguration()
        )
        base = spark._jvm.org.apache.hadoop.fs.Path(base_path)
        if not fs.exists(base):
            return []

        status_list = fs.listStatus(base)
        tables = []
        for i in range(len(status_list)):
            if not status_list[i].isDirectory():
                continue
            name = status_list[i].getPath().getName()
            metadata_dir = spark._jvm.org.apache.hadoop.fs.Path(
                f"{base_path}/{name}/metadata"
            )
            if fs.exists(metadata_dir):
                tables.append(name)
        return sorted(tables)
    except Exception as e:
        logger.warning(f"[iceberg_helpers] Could not list tables at {base_path}: {e}")
        return []


def _match_tokens(table_names, tokens):
    """Match table names against token patterns using fnmatch."""
    import fnmatch as _fnmatch

    if '*' in tokens:
        return table_names
    seen = set()
    matched = []
    for tok in tokens:
        for t in table_names:
            if t not in seen and _fnmatch.fnmatch(t, tok):
                seen.add(t)
                matched.append(t)
    return matched

def _parse_transform(transform_str):
    """Parse an Iceberg partition transform string into (transform, param)."""
    if '[' in transform_str:
        name, rest = transform_str.split('[', 1)
        param = int(rest.rstrip(']'))
        return name, param
    return transform_str, None


def _extract_partition_spec(metadata):
    """Extract partition spec from Iceberg metadata.

    Returns (spec_fields, is_partitioned) where spec_fields is a list of dicts:
        {'source_column': str, 'transform': str, 'name': str, 'param': int | None}
    """
    default_spec_id = metadata.get('default-spec-id', 0)
    specs = metadata.get('partition-specs', [])

    spec = None
    for s in specs:
        if s.get('spec-id') == default_spec_id:
            spec = s
            break
    if spec is None and specs:
        spec = specs[-1]

    if not spec or not spec.get('fields'):
        return [], False

    current_schema_id = metadata.get('current-schema-id', 0)
    schemas = metadata.get('schemas', [])
    schema = None
    for s in schemas:
        if s.get('schema-id') == current_schema_id:
            schema = s
            break
    if schema is None and schemas:
        schema = schemas[-1]

    field_id_to_name = {}
    if schema:
        for f in schema.get('fields', []):
            field_id_to_name[f['id']] = f['name']

    spec_fields = []
    for pf in spec.get('fields', []):
        source_id = pf.get('source-id')
        source_column = field_id_to_name.get(source_id, f'field_{source_id}')
        transform, param = _parse_transform(pf.get('transform', 'identity'))
        spec_fields.append({
            'source_column': source_column,
            'transform': transform,
            'name': pf.get('name', source_column),
            'param': param,
        })

    return spec_fields, len(spec_fields) > 0


def _extract_row_count(metadata):
    """Extract total row count from the current snapshot summary."""
    current_snapshot_id = metadata.get('current-snapshot-id')
    if current_snapshot_id is None:
        return 0

    for snap in metadata.get('snapshots', []):
        if snap.get('snapshot-id') == current_snapshot_id:
            summary = snap.get('summary', {})
            return int(summary.get('total-records', 0))

    return 0


def _read_iceberg_metadata(spark, table_path):
    """Read and parse the latest Iceberg metadata.json from S3."""
    import json as _json

    from py4j.java_gateway import java_import

    java_import(spark._jvm, 'org.apache.hadoop.fs.*')

    metadata_file = _resolve_metadata_file(spark, table_path)
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI(table_path),
        spark._jsc.hadoopConfiguration()
    )

    reader = spark._jvm.java.io.BufferedReader(
        spark._jvm.java.io.InputStreamReader(
            fs.open(spark._jvm.org.apache.hadoop.fs.Path(metadata_file)), "UTF-8"
        )
    )
    try:
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
    finally:
        reader.close()

    return _json.loads('\n'.join(lines))


def _extract_schema(metadata):
    """Extract schema from Iceberg metadata as list of {name, type} dicts."""
    current_schema_id = metadata.get('current-schema-id', 0)
    schemas = metadata.get('schemas', [])

    schema = None
    for s in schemas:
        if s.get('schema-id') == current_schema_id:
            schema = s
            break
    if schema is None and schemas:
        schema = schemas[-1]
    if schema is None:
        return []

    return [
        {'name': field['name'], 'type': _map_iceberg_type(field['type'])}
        for field in schema.get('fields', [])
    ]

def _rebase_table_path(table_path: str, from_prefix: str, to_prefix: str) -> str:
    """Return table_path with its leading from_prefix replaced by to_prefix.

    Raises ValueError if table_path does not start with from_prefix, which
    would indicate a misconfigured Excel row (dest path outside dest_prefix).
    """
    base = from_prefix.rstrip('/')
    if not table_path.startswith(base):
        raise ValueError(
            f"table_path {table_path!r} does not start with prefix {base!r} — "
            "check that source_s3_prefix / dest_s3_prefix in the Excel config "
            "match the actual table locations"
        )
    return to_prefix.rstrip('/') + table_path[len(base):]


def _resolve_metadata_file(spark, table_path):
    """Resolve the path to the latest Iceberg metadata.json file for a table."""
    from py4j.java_gateway import java_import

    java_import(spark._jvm, 'org.apache.hadoop.fs.*')

    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI(table_path),
        spark._jsc.hadoopConfiguration()
    )

    metadata_dir = f"{table_path}/metadata"
    hint_path = spark._jvm.org.apache.hadoop.fs.Path(
        f"{metadata_dir}/version-hint.text"
    )

    if fs.exists(hint_path):
        reader = spark._jvm.java.io.BufferedReader(
            spark._jvm.java.io.InputStreamReader(fs.open(hint_path))
        )
        version = reader.readLine().strip()
        reader.close()
        return f"{metadata_dir}/v{version}.metadata.json"

    status_list = fs.listStatus(
        spark._jvm.org.apache.hadoop.fs.Path(metadata_dir)
    )
    metadata_files = []
    for i in range(len(status_list)):
        name = status_list[i].getPath().getName()
        if name.endswith('.metadata.json'):
            metadata_files.append(name)
    if not metadata_files:
        raise FileNotFoundError(f"No metadata.json files found in {metadata_dir}")
    import re as _re

    def _version_key(name):
        # handles v{N}.metadata.json and {N:05d}-{uuid}.metadata.json
        m = _re.match(r'(?:v)?(\d+)', name)
        return int(m.group(1)) if m else -1

    latest = sorted(metadata_files, key=_version_key)[-1]
    return f"{metadata_dir}/{latest}"

# =============================================================================
# Iceberg metadata helpers
# =============================================================================

ICEBERG_TYPE_MAP = {
    'boolean': 'BOOLEAN',
    'int': 'INT',
    'long': 'BIGINT',
    'float': 'FLOAT',
    'double': 'DOUBLE',
    'date': 'DATE',
    'time': 'STRING',
    'timestamp': 'TIMESTAMP',
    'timestamptz': 'TIMESTAMP',
    'string': 'STRING',
    'binary': 'BINARY',
    'uuid': 'STRING',
}


def _map_iceberg_type(iceberg_type):
    """Map an Iceberg type to a Spark SQL type string.

    Handles primitives plus nested struct / list / map recursively, emitting
    the same forms Spark's DESCRIBE returns for an Iceberg-backed table:
      STRUCT<a:INT,b:STRING>   ←  iceberg struct<a:int,b:string>
      ARRAY<INT>               ←  iceberg list<int>
      MAP<STRING,INT>          ←  iceberg map<string,int>

    Casing doesn't matter because validate_dest_tables lowercases both sides
    before comparison; the structural form must match exactly or every
    complex-typed column flags a false schema mismatch.
    """
    if isinstance(iceberg_type, dict):
        kind = str(iceberg_type.get('type', '')).lower()
        if kind == 'struct':
            inner = ','.join(
                f"{f['name']}:{_map_iceberg_type(f['type'])}"
                for f in iceberg_type.get('fields', [])
            )
            return f"STRUCT<{inner}>"
        if kind == 'list':
            return f"ARRAY<{_map_iceberg_type(iceberg_type.get('element', 'string'))}>"
        if kind == 'map':
            key_t = _map_iceberg_type(iceberg_type.get('key', 'string'))
            val_t = _map_iceberg_type(iceberg_type.get('value', 'string'))
            return f"MAP<{key_t},{val_t}>"
        return 'STRING'

    t = str(iceberg_type).lower()
    if t in ICEBERG_TYPE_MAP:
        return ICEBERG_TYPE_MAP[t]
    if t.startswith('decimal'):
        return t.upper()
    if t.startswith('fixed'):
        return 'BINARY'
    return 'STRING'

# =============================================================================
# ERROR CLASSIFICATION — permanent vs transient
# =============================================================================

_PERMANENT_ERROR_MARKERS: dict[str, tuple[str, ...]] = {

    # ── migrate_tables_to_iceberg ─────────────────────────────────────────
    # Iceberg CommitFailedException → transient (handled inside execute_with_iceberg_retry).
    # Corrupt data / unreadable files → permanent.
    "iceberg_migrate": (
        "corrupt parquet",
        "corruptrecordexception",
        "parquet.io.parquetdecodingexception",
        "footer is missing",
        "invalid parquet file",
        "not a parquet file",
        "could not read footer",
        "table_or_view_not_found",
        "cannot be found. verify the spelling",
    ),

    # ── send_*_report_email ──────────────────────────────────────────────
    # SMTP transient timeout → retried (not listed). Bad creds / missing
    # report file → permanent.
    "send_email": (
        "no recipients configured",
        "no such key",
        "smtpauthenticationerror",
        "authentication failed",
    ),
}


def is_permanent_error(task_category: str, exc: Exception) -> bool:
    """ Return True if *exc* matches a known permanent-failure pattern. """
    markers = _PERMANENT_ERROR_MARKERS.get(task_category, ())
    if not markers:
        return False
    msg = str(exc).lower()
    return any(m.lower() in msg for m in markers)


def permanent_fail(task_label: str, exc: Exception) -> None:
    """ Raise AirflowFailException so Airflow marks the task FAILED immediately without consuming remaining retries. """
    from airflow.exceptions import AirflowFailException

    logger.error(
        "[PermanentFail] %s — permanent error, retries suppressed: %s: %s",
        task_label, type(exc).__name__, str(exc)[:400],
    )
    raise AirflowFailException(
        f"{task_label} failed permanently ({type(exc).__name__}): {str(exc)[:400]}"
    ) from exc
