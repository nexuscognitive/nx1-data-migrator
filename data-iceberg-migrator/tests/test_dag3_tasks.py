"""DAG 3 Task Tests: folder_only_data_copy pipeline."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import migration_dag_folder_copy as m
import pandas as pd
import pytest

from .helpers import make_excel_bytes, pool_wiring, setup_spark_excel
from .helpers import mock_ssh_stdout as _raw_mock_ssh_stdout


def wire_channel(stdout, stderr=None):
    """Feed a mock's `read()` payload through the channel API that the DAG drains.

    `_read_remote_command` loops on channel.recv_ready()/recv(). A bare MagicMock
    channel reports ready forever, so every stream must be wired explicitly.
    """
    def _payload(mock):
        value = mock.read.return_value if mock is not None else None
        return value if isinstance(value, (bytes, bytearray)) else b''

    state = {'out': False, 'err': False}

    def out_ready():
        return not state['out'] and bool(_payload(stdout))

    def out_recv(_size=65536):
        state['out'] = True
        return _payload(stdout)

    def err_ready():
        return not state['err'] and bool(_payload(stderr))

    def err_recv(_size=65536):
        state['err'] = True
        return _payload(stderr)

    stdout.channel.recv_ready.side_effect = out_ready
    stdout.channel.recv.side_effect = out_recv
    stdout.channel.recv_stderr_ready.side_effect = err_ready
    stdout.channel.recv_stderr.side_effect = err_recv
    return stdout


def mock_ssh_stdout(exit_code=0, output=b''):
    """Build a wired SSH stdout mock (see wire_channel)."""
    return wire_channel(_raw_mock_ssh_stdout(exit_code, output))


@pytest.fixture
def mock_ssh_hook(mock_ssh_hook):
    """Override conftest's fixture so every stdout/stderr mock drains via the channel API.

    Payloads are read at call time, so tests can still set `.read.return_value`
    after the fixture is built.
    """
    hook, client, stdout_mock, stderr_mock = mock_ssh_hook
    wire_channel(stdout_mock, stderr_mock)
    return hook, client, stdout_mock, stderr_mock


EXPECTED_SCHEMA_ADDITIONS = (
    ('data_copy_status', (
        ('yarn_application_id', 'STRING'),
        ('distcp_started_at', 'TIMESTAMP'),
        ('distcp_completed_at', 'TIMESTAMP'),
        ('distcp_duration_seconds', 'DOUBLE'),
        ('distcp_bytes_copied', 'BIGINT'),
        ('distcp_files_copied', 'BIGINT'),
        ('throughput_mbps', 'DOUBLE'),
        ('parent_source_path', 'STRING'),
        ('failure_phase', 'STRING'),
        ('yarn_app_created', 'BOOLEAN'),
        ('script_exit_code', 'INT'),
        ('s3_list_before_seconds', 'DOUBLE'),
        ('source_scan_seconds', 'DOUBLE'),
        ('s3_list_after_seconds', 'DOUBLE'),
        ('validation_listing_seconds', 'DOUBLE'),
        ('diagnostics_json', 'STRING'),
    )),
    ('data_copy_runs', (
        ('dag_run_id', 'STRING'),
        ('service_account_user_id', 'STRING'),
        ('service_account_source', 'STRING'),
        ('skipped_folders', 'INT'),
    )),
)


class TestValidatePrerequisitesFolderCopy:

    @staticmethod
    def _responses(auth_exit=0, auth_out=b'CLUSTER_AUTH_OK', write_exit=0,
                   write_out=b'DISTCP_WRITE_OK: ok'):
        responses = [
            (MagicMock(), mock_ssh_stdout(0, b'SSH_TEST_OK'), MagicMock()),
            (MagicMock(), mock_ssh_stdout(auth_exit, auth_out), MagicMock()),
            (MagicMock(), mock_ssh_stdout(0, b'DISTCP_OK'), MagicMock()),
            (MagicMock(), mock_ssh_stdout(0, b'HADOOP_FS_OK'), MagicMock()),
            (MagicMock(), mock_ssh_stdout(write_exit, write_out), MagicMock()),
        ]
        for r in responses:
            r[2].read.return_value = b''
        return responses

    def test_all_checks_pass(self, mock_ssh_hook):
        hook, client, stdout_mock, stderr_mock = mock_ssh_hook
        client.exec_command.side_effect = self._responses()

        result = m.validate_prerequisites_folder_copy.function()
        assert result['ssh_connectivity'] is True
        assert result['cluster_auth'] is True
        assert result['hadoop_distcp_available'] is True
        assert result['hadoop_fs_available'] is True

    def test_missing_kerberos_ticket_fails_the_precheck(self, mock_ssh_hook):
        hook, client, _, _ = mock_ssh_hook
        client.exec_command.side_effect = self._responses(
            auth_exit=1, auth_out=b'CLUSTER_AUTH_FAIL: No valid Kerberos TGT found.'
        )
        config = {**m.get_config(), 'auth_method': 'kinit'}

        with patch.object(m, 'get_config', return_value=config), \
                pytest.raises(Exception, match='Cluster auth: No valid Kerberos TGT found'):
            m.validate_prerequisites_folder_copy.function()
        auth_cmd = client.exec_command.call_args_list[1][0][0]
        assert 'klist -s' in auth_cmd

    def test_kerberos_check_expects_the_service_account(self, mock_ssh_hook):
        hook, client, _, _ = mock_ssh_hook
        client.exec_command.side_effect = self._responses()
        config = {**m.get_config(), 'auth_method': 'kinit', 'service_account_user_id': 'svc_wf'}

        with patch.object(m, 'get_config', return_value=config):
            m.validate_prerequisites_folder_copy.function()
        auth_cmd = client.exec_command.call_args_list[1][0][0]
        assert 'EXPECTED_USER=svc_wf' in auth_cmd

    def test_distcp_check_uses_the_shared_command(self, mock_ssh_hook):
        hook, client, _, _ = mock_ssh_hook
        client.exec_command.side_effect = self._responses()

        m.validate_prerequisites_folder_copy.function()
        assert m.DISTCP_CHECK_CMD in client.exec_command.call_args_list[2][0][0]


class TestInitFolderCopyTrackingTables:

    def test_creates_database_and_tables(self, mock_spark):
        result = m.init_folder_copy_tracking_tables.function(spark=mock_spark)
        assert result == {'status': 'initialized', 'database': 'migration_tracking'}
        sql = ' '.join(str(c) for c in mock_spark.sql.call_args_list).lower()
        assert 'data_copy_runs' in sql
        assert 'data_copy_status' in sql
        assert 'using iceberg' in sql

    def test_alter_table_issued_for_every_schema_addition(self, mock_spark):
        m.init_folder_copy_tracking_tables.function(spark=mock_spark)
        sql = ' '.join(str(c) for c in mock_spark.sql.call_args_list)
        for table, columns in EXPECTED_SCHEMA_ADDITIONS:
            for col, col_type in columns:
                assert f"ALTER TABLE migration_tracking.{table} ADD COLUMN {col} {col_type}" in sql

    def test_a_column_that_cannot_be_added_fails_the_init_task(self, mock_spark):
        # Failing here, before anything is copied, instead of in
        # record_data_copy_statuses after the copy (seen on es-tenant-2).
        def _sql(stmt, *a, **kw):
            if 'ADD COLUMN throughput_mbps' in stmt:
                raise Exception("CommitFailedException: Cannot commit, metadata changed")
            return MagicMock()

        mock_spark.sql.side_effect = _sql
        with patch('migrator_utils.migrations.shared.time.sleep'), \
                pytest.raises(RuntimeError, match=r'data_copy_status.*throughput_mbps'):
            m.init_folder_copy_tracking_tables.function(spark=mock_spark)

    def test_no_missing_column_warning_when_describe_lists_everything(self, mock_spark):
        expected = {c for _t, cols in EXPECTED_SCHEMA_ADDITIONS for c, _ in cols}

        def _sql(stmt, *a, **kw):
            df = MagicMock()
            if stmt.strip().startswith('DESCRIBE'):
                df.collect.return_value = [{'col_name': c} for c in expected]
            else:
                df.collect.return_value = []
            return df

        mock_spark.sql.side_effect = _sql
        with patch.object(m.logger, 'warning') as warn:
            m.init_folder_copy_tracking_tables.function(spark=mock_spark)
        assert not [c for c in warn.call_args_list if 'missing' in str(c[0][0])]

    def test_alter_table_already_exists_error_is_swallowed(self, mock_spark):
        def _sql(stmt, *a, **kw):
            if stmt.strip().startswith('ALTER TABLE'):
                raise Exception("AnalysisException: Cannot add column, name already exists")
            return MagicMock()

        mock_spark.sql.side_effect = _sql
        result = m.init_folder_copy_tracking_tables.function(spark=mock_spark)
        assert result == {'status': 'initialized', 'database': 'migration_tracking'}


class TestCreateDataCopyRun:

    def test_creates_run_with_running_status(self, mock_spark):
        run_id = m.create_data_copy_run.function(
            excel_file_path='s3a://bucket/fc.xlsx', spark=mock_spark,
        )
        assert run_id.startswith('folder_run_')
        assert 'RUNNING' in ' '.join(str(c) for c in mock_spark.sql.call_args_list)


class TestParseFolderCopyExcel:

    def test_basic_row_parsing(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 'my-bucket', 'dest_folder': 'sales_copy'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/fc.xlsx', sample_folder_run_id, spark=mock_spark)
        assert len(configs) == 1
        assert configs[0]['source_path'] == '/data/sales'
        assert configs[0]['dest_bucket'] == 's3a://my-bucket'
        assert configs[0]['dest_folder'] == 'sales_copy'

    @pytest.mark.parametrize("raw_bucket,expected", [
        ('s3://b', 's3a://b'),
        ('s3n://b', 's3a://b'),
        ('b', 's3a://b'),
        ('s3a://b', 's3a://b'),
    ])
    def test_normalizes_s3_bucket_prefix(self, mock_spark, sample_folder_run_id, raw_bucket, expected):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/x', 'target_bucket': raw_bucket, 'dest_folder': 'out'},
        ]))
        result = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert result[0]['dest_bucket'] == expected

    def test_skips_rows_with_missing_target_bucket(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '', 'target_bucket': '', 'dest_folder': ''},
        ]))
        fake_df = pd.DataFrame([
            {'source_path': '/data/no_bucket',   'target_bucket': None,        'dest_folder': 'x'},
            {'source_path': '/data/with_bucket', 'target_bucket': 's3a://bkt', 'dest_folder': 'y'},
        ])
        with patch('pandas.read_excel', return_value=fake_df):
            configs = m.parse_folder_copy_excel.function(
                's3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark,
            )
        assert len(configs) == 1
        assert configs[0]['source_path'] == '/data/with_bucket'

    def test_raises_when_no_valid_rows(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '', 'target_bucket': '', 'dest_folder': ''},
        ]))
        with pytest.raises(ValueError, match="No valid rows"):
            m.parse_folder_copy_excel.function(
                's3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark,
            )

    def test_multiple_rows_all_parsed(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/a', 'target_bucket': 's3a://bkt', 'dest_folder': 'a'},
            {'source_path': '/data/b', 'target_bucket': 's3a://bkt', 'dest_folder': 'b'},
            {'source_path': '/data/c', 'target_bucket': 's3a://bkt', 'dest_folder': 'c'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert len(configs) == 3

    def test_trailing_slash_stripped_from_source_path_basename(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/mydir/', 'target_bucket': 's3a://bkt', 'dest_folder': 'mydir'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_folder'] == 'mydir'

    @pytest.mark.parametrize("empty_val", [None, float('nan')])
    def test_empty_dest_folder_defaults_to_source_basename(self, mock_spark, sample_folder_run_id, empty_val):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/mapr/cluster1/data/raw/sales', 'target_bucket': 's3a://bkt', 'dest_folder': empty_val},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_folder'] == 'sales'

    def test_dest_folder_with_only_whitespace_defaults_to_source_basename(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/raw/reports/', 'target_bucket': 's3a://bkt', 'dest_folder': '   '},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_folder'] == 'reports'

    def test_leading_slash_stripped_from_dest_folder(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt', 'dest_folder': '/temp'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_folder'] == 'temp'

    def test_strips_bare_s3_scheme_prefix(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 'S3:nx1poc-bucket/raw',
             'dest_folder': 'sales'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_bucket'] == 's3a://nx1poc-bucket/raw'

    def test_strips_trailing_slash_from_bucket(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt/raw/',
             'dest_folder': 'sales'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_bucket'] == 's3a://bkt/raw'
        assert configs[0]['dest_folder'] == 'sales'

    def test_collapses_doubled_separators(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt//raw//zone',
             'dest_folder': 'sales'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_bucket'] == 's3a://bkt/raw/zone'

    def test_does_not_duplicate_dest_folder_already_in_bucket(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt/raw/sales',
             'dest_folder': 'sales'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        c = configs[0]
        assert c['dest_bucket'] == 's3a://bkt/raw'
        assert f"{c['dest_bucket']}/{c['dest_folder']}" == 's3a://bkt/raw/sales'

    def test_dest_folder_leading_slash_is_stripped(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt',
             'dest_folder': '/raw/sales'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        c = configs[0]
        assert c['dest_folder'] == 'raw/sales'
        assert f"{c['dest_bucket']}/{c['dest_folder']}" == 's3a://bkt/raw/sales'

    def test_endpoint_emitted_when_present(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt', 'dest_folder': 'sales',
            'endpoint': 'https://s3.tenant-a.example.com'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_endpoint'] == 'https://s3.tenant-a.example.com'

    def test_endpoint_defaults_to_empty_when_absent(self, mock_spark, sample_folder_run_id):
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/sales', 'target_bucket': 's3a://bkt', 'dest_folder': 'sales'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert configs[0]['dest_endpoint'] == ''

    def test_each_row_independent_regardless_of_matching_bucket(self, mock_spark, sample_folder_run_id):
        """Two rows with same bucket but different endpoints must both appear as separate jobs."""
        setup_spark_excel(mock_spark, make_excel_bytes([
            {'source_path': '/data/a', 'target_bucket': 's3a://data-lake',
            'endpoint': 'https://s3.tenant-a.example.com'},
            {'source_path': '/data/b', 'target_bucket': 's3a://data-lake',
            'endpoint': 'https://s3.tenant-b.example.com'},
        ]))
        configs = m.parse_folder_copy_excel.function('s3a://b/f.xlsx', sample_folder_run_id, spark=mock_spark)
        assert len(configs) == 2
        endpoints = {c['dest_endpoint'] for c in configs}
        assert endpoints == {'https://s3.tenant-a.example.com', 'https://s3.tenant-b.example.com'}


# ===========================================================================
# run_folder_distcp_ssh
# ===========================================================================
class TestRunFolderDistcpSsh:

    def _success_output(self, incr=False, src_files=20, src_size=52428800,
                         s3_after_files=20, s3_after_size=52428800):
        return '\n'.join([
            f"INCREMENTAL={'true' if incr else 'false'}",
            f"SRC_FILE_COUNT={src_files}", f"SRC_TOTAL_SIZE={src_size}",
            "S3_FILE_COUNT_BEFORE=0", "S3_TOTAL_SIZE_BEFORE=0", "DISTCP_EXIT_CODE=0",
            f"S3_FILE_COUNT_AFTER={s3_after_files}", f"S3_TOTAL_SIZE_AFTER={s3_after_size}",
        ]).encode()

    def test_successful_copy(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = self._success_output(
            incr=True, src_files=42, src_size=1_000_000,
            s3_after_files=42, s3_after_size=1_000_000,
        )
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['status'] == 'COMPLETED'
        assert result['is_incremental'] is True
        assert result['source_file_count'] == 42
        assert result['file_count_match'] is True

    def _run_with_only_the_distcp_response(self, mock_ssh_hook, sample_folder_config, config_overrides=None):
        """One SSH response, for the DistCp script: a size probe before it would exhaust the list."""
        hook, client, _, _ = mock_ssh_hook
        distcp_stdout = MagicMock()
        distcp_stdout.channel.recv_exit_status.return_value = 0
        distcp_stdout.read.return_value = self._success_output()
        distcp_stderr = MagicMock()
        distcp_stderr.read.return_value = b''
        wire_channel(distcp_stdout, distcp_stderr)
        client.exec_command.side_effect = [(MagicMock(), distcp_stdout, distcp_stderr)]
        cfg = {**m.get_config(), **(config_overrides or {})}
        with patch.object(m, 'get_config', return_value=cfg):
            result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        commands = [call.args[0] for call in client.exec_command.call_args_list]
        return result, commands

    def test_folder_job_gets_the_budget_share(self, mock_ssh_hook, sample_folder_config):
        result, commands = self._run_with_only_the_distcp_response(
            mock_ssh_hook, sample_folder_config,
            {'distcp_total_mappers': 8, 'distcp_total_bandwidth_mbps': 80, 'distcp_concurrent_jobs': 2},
        )
        assert result['status'] == 'COMPLETED'
        assert '-m 4 -bandwidth 10' in commands[0]

    def test_folder_copy_no_longer_probes_size(self, mock_ssh_hook, sample_folder_config):
        result, commands = self._run_with_only_the_distcp_response(mock_ssh_hook, sample_folder_config)
        assert result['status'] == 'COMPLETED'
        assert len(commands) == 1

    def test_without_budget_folder_job_uses_the_fixed_pair(self, mock_ssh_hook, sample_folder_config):
        """MOCK_VARIABLES carries the forced pair (10, 50)."""
        _, commands = self._run_with_only_the_distcp_response(mock_ssh_hook, sample_folder_config)
        assert '-m 10 -bandwidth 50' in commands[0]

    def test_file_count_mismatch(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = self._success_output(src_files=20, s3_after_files=18)
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['file_count_match'] is False

    def test_distcp_failure_pushes_xcom_and_raises(self, mock_ssh_hook, sample_folder_config):
        hook, client, _, _ = mock_ssh_hook
        fail_stderr = MagicMock()
        fail_stderr.read.return_value = b'DistCp failed'
        client.exec_command.return_value = (
            MagicMock(), mock_ssh_stdout(1, b'DISTCP_EXIT_CODE=1\n'), fail_stderr,
        )
        ti = MagicMock()

        with pytest.raises(Exception, match="DistCp failed"):
            m.run_folder_distcp_ssh.function(folder_config=sample_folder_config, ti=ti)

        result = ti.xcom_push.call_args[1]['value']
        assert ti.xcom_push.call_args[1]['key'] == 'return_value'
        assert result['status'] == 'FAILED'
        assert 'DistCp failed' in result['error']
        for key in ('distcp_duration_seconds', 'distcp_bytes_copied',
                    'distcp_files_copied', 'throughput_mbps'):
            assert key in result
        assert result['distcp_bytes_copied'] == 0
        assert result['distcp_files_copied'] == 0
        assert result['throughput_mbps'] == 0.0
        assert result['yarn_application_id'] is None

    def test_ssh_exception_pushes_xcom_and_raises(self, mock_ssh_hook, sample_folder_config):
        hook, _, _, _ = mock_ssh_hook
        hook.get_conn.side_effect = Exception("SSH timeout")
        ti = MagicMock()

        with pytest.raises(Exception, match="SSH timeout"):
            m.run_folder_distcp_ssh.function(folder_config=sample_folder_config, ti=ti)

        result = ti.xcom_push.call_args[1]['value']
        assert result['status'] == 'FAILED'
        assert 'SSH timeout' in result['error']
        assert result['yarn_application_ids'] == []

    def test_yarn_ids_extracted_from_stdout_and_stderr_deduped(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, stderr_mock = mock_ssh_hook
        stdout_mock.read.return_value = (
            b"Submitted application_1700000000000_0001\n"
            b"Retry: application_1700000000000_0001\n"
            b"Submitted application_1700000000000_0002\n"
            + self._success_output()
        )
        stdout_mock.channel.recv_exit_status.return_value = 0
        stderr_mock.read.return_value = b"tracking application_1700000000000_0003\n"

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['yarn_application_ids'] == [
            'application_1700000000000_0001',
            'application_1700000000000_0002',
            'application_1700000000000_0003',
        ]
        assert result['yarn_application_id'] == 'application_1700000000000_0003'

    def test_yarn_ids_empty_when_none_present(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = self._success_output()
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['yarn_application_ids'] == []
        assert result['yarn_application_id'] is None

    def test_metrics_block_parsed_and_malformed_value_defaults(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = '\n'.join([
            "noise before block",
            "===DISTCP_METRICS_START===",
            "INCREMENTAL=true",
            "SRC_FILE_COUNT=10",
            "SRC_TOTAL_SIZE=1048576",
            "S3_FILE_COUNT_BEFORE=0",
            "S3_TOTAL_SIZE_BEFORE=0",
            "S3_FILE_COUNT_AFTER=10",
            "S3_TOTAL_SIZE_AFTER=1048576",
            "BYTES_COPIED=not_a_number",
            "FILES_COPIED=10",
            "===DISTCP_METRICS_END===",
        ]).encode()
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['status'] == 'COMPLETED'
        assert result['is_incremental'] is True
        assert result['source_file_count'] == 10
        assert result['dest_size_bytes'] == 1048576
        assert result['distcp_bytes_copied'] == 0
        assert result['distcp_files_copied'] == 10

    def test_source_not_found(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = (
            b"SOURCE_TEST_RC=1\nSOURCE_NOT_FOUND=true\n"
            b"===DISTCP_METRICS_START===\nINCREMENTAL=false\n===DISTCP_METRICS_END===\n"
        )
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['status'] == 'SOURCE_NOT_FOUND'
        assert 'does not exist' in result['error']
        assert result['source_file_count'] == 0
        assert result['distcp_bytes_copied'] == 0

    @pytest.mark.parametrize("rc", [255, 2])
    def test_source_test_error_is_failed_not_not_found(self, mock_ssh_hook,
                                                       sample_folder_config, rc):
        hook, client, stdout_mock, stderr_mock = mock_ssh_hook
        stdout_mock.read.return_value = (
            f"SOURCE_TEST_RC={rc}\n"
            f"SOURCE_TEST_ERROR=Kerberos ticket expired while connecting to namenode\n"
        ).encode()
        stdout_mock.channel.recv_exit_status.return_value = rc
        stderr_mock.read.return_value = b''
        ti = MagicMock()

        with pytest.raises(Exception, match="DistCp failed"):
            m.run_folder_distcp_ssh.function(folder_config=sample_folder_config, ti=ti)

        result = ti.xcom_push.call_args[1]['value']
        assert result['status'] == 'FAILED'
        assert f"Source existence check failed (exit {rc})" in result['error']
        assert 'Kerberos ticket expired' in result['error']

    def test_source_test_rc_zero_proceeds_to_distcp(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = (
            b"SOURCE_TEST_RC=0\n" + self._success_output(src_files=8, s3_after_files=8)
        )
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['status'] == 'COMPLETED'
        assert result['source_file_count'] == 8

    def test_source_test_command_captures_rc_and_stderr(self, mock_ssh_hook,
                                                        sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = self._success_output()
        stdout_mock.channel.recv_exit_status.return_value = 0

        m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        sent_cmd = client.exec_command.call_args[0][0]
        assert 'SRC_TEST_ERR=$(hadoop fs -test -d "/data/sales/raw" 2>&1)' in sent_cmd
        assert 'SRC_TEST_RC=$?' in sent_cmd
        assert 'echo "SOURCE_TEST_RC=$SRC_TEST_RC"' in sent_cmd
        assert 'SOURCE_EXISTS' not in sent_cmd

    def test_empty_source(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = '\n'.join([
            "SOURCE_EXISTS=true",
            "EMPTY_SOURCE=true",
            "===DISTCP_METRICS_START===",
            "INCREMENTAL=false",
            "SRC_FILE_COUNT=0",
            "SRC_TOTAL_SIZE=0",
            "S3_FILE_COUNT_BEFORE=0",
            "S3_TOTAL_SIZE_BEFORE=0",
            "S3_FILE_COUNT_AFTER=0",
            "S3_TOTAL_SIZE_AFTER=0",
            "BYTES_COPIED=0",
            "FILES_COPIED=0",
            "===DISTCP_METRICS_END===",
        ]).encode()
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['status'] == 'EMPTY_SOURCE'
        assert result['error'] is None
        assert result['files_copied'] == 0

    def test_distcp_log_flag_uses_cluster_setup_log_dir(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = self._success_output()
        stdout_mock.channel.recv_exit_status.return_value = 0

        m.run_folder_distcp_ssh.function(
            folder_config=sample_folder_config,
            cluster_setup={'distcp_log_dir': '/tmp/logs/run1', 'temp_dir': '/tmp/run1'},
        )
        sent_cmd = client.exec_command.call_args[0][0]
        assert '-log /tmp/logs/run1/distcp_raw.log' in sent_cmd
        assert client.exec_command.call_args[1]['get_pty'] is True

    def test_delete_flag_absent_by_default(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = self._success_output()
        stdout_mock.channel.recv_exit_status.return_value = 0

        m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert ' -delete ' not in client.exec_command.call_args[0][0]

    def test_failed_distcp_retains_parsed_metrics(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, stderr_mock = mock_ssh_hook
        stdout_mock.read.return_value = '\n'.join([
            "===DISTCP_METRICS_START===",
            "INCREMENTAL=false",
            "SRC_FILE_COUNT=10",
            "SRC_TOTAL_SIZE=2097152",
            "S3_FILE_COUNT_BEFORE=0",
            "S3_TOTAL_SIZE_BEFORE=0",
            "S3_FILE_COUNT_AFTER=4",
            "S3_TOTAL_SIZE_AFTER=1048576",
            "BYTES_COPIED=1048576",
            "FILES_COPIED=4",
            "===DISTCP_METRICS_END===",
        ]).encode()
        stdout_mock.channel.recv_exit_status.return_value = 1
        stderr_mock.read.return_value = b'partial failure'
        ti = MagicMock()

        with pytest.raises(Exception, match="DistCp failed"):
            m.run_folder_distcp_ssh.function(folder_config=sample_folder_config, ti=ti)

        result = ti.xcom_push.call_args[1]['value']
        assert result['status'] == 'FAILED'
        assert result['distcp_bytes_copied'] == 1048576
        assert result['distcp_files_copied'] == 4
        assert result['source_file_count'] == 10
        assert result['dest_file_count'] == 4
        assert result['bytes_copied'] == 1048576

    def test_throughput_matches_bytes_over_duration(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = '\n'.join([
            "===DISTCP_METRICS_START===",
            "INCREMENTAL=false",
            "SRC_FILE_COUNT=4",
            "SRC_TOTAL_SIZE=4194304",
            "S3_FILE_COUNT_BEFORE=0",
            "S3_TOTAL_SIZE_BEFORE=0",
            "S3_FILE_COUNT_AFTER=4",
            "S3_TOTAL_SIZE_AFTER=4194304",
            "BYTES_COPIED=4194304",
            "FILES_COPIED=4",
            "===DISTCP_METRICS_END===",
        ]).encode()
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        duration = result['distcp_duration_seconds']
        expected = (4194304 / 1048576.0 / duration) if duration > 0 else 0.0
        assert result['throughput_mbps'] == pytest.approx(expected)

    def test_throughput_zero_when_no_bytes_copied(self, mock_ssh_hook, sample_folder_config):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = b"SOURCE_EXISTS=false\nSOURCE_NOT_FOUND=true\n"
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.run_folder_distcp_ssh.function(folder_config=sample_folder_config)
        assert result['throughput_mbps'] == 0.0


class TestRecordDataCopyStatus:

    def test_inserts_completed(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry):
        m.record_data_copy_statuses.function(distcp_results=[sample_folder_distcp_result], spark=mock_spark)
        sql = mock_iceberg_retry.call_args[0][1]
        assert 'COMPLETED' in sql
        assert '/data/sales/raw' in sql

    def test_inserts_failed(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry):
        failed = {
            **sample_folder_distcp_result,
            'status': 'FAILED', 'error': 'exit 1',
            'source_path': '/bad', 'dest_path': 'x',
        }
        m.record_data_copy_statuses.function(distcp_results=[failed], spark=mock_spark)
        assert 'FAILED' in mock_iceberg_retry.call_args[0][1]

    def test_persists_new_metric_columns(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry):
        enriched = {
            **sample_folder_distcp_result,
            'yarn_application_ids': ['application_1_1', 'application_1_2'],
            'yarn_application_id': 'application_1_2',
            'distcp_duration_seconds': 12.5,
            'distcp_bytes_copied': 1048576,
            'distcp_files_copied': 7,
            'throughput_mbps': 0.08,
        }
        m.record_data_copy_statuses.function(distcp_results=[enriched], spark=mock_spark)
        sql = mock_iceberg_retry.call_args[0][1]
        assert 'yarn_application_id' in sql
        assert 'application_1_1,application_1_2' in sql
        assert '12.5' in sql
        assert 'throughput_mbps' in sql

    def test_many_folders_share_one_insert(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry):
        rows = [{**sample_folder_distcp_result, 'source_path': f'/data/f{i}'} for i in range(5)]
        result = m.record_data_copy_statuses.function(distcp_results=rows, spark=mock_spark)
        assert mock_iceberg_retry.call_count == 1
        sql = mock_iceberg_retry.call_args[0][1]
        assert all(f'/data/f{i}' in sql for i in range(5))
        assert result == rows

    def test_chunks_by_batch_size(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry, monkeypatch):
        monkeypatch.setattr(m, 'TRACKING_WRITE_BATCH_SIZE', 2)
        rows = [{**sample_folder_distcp_result, 'source_path': f'/data/f{i}'} for i in range(5)]
        m.record_data_copy_statuses.function(distcp_results=rows, spark=mock_spark)
        assert mock_iceberg_retry.call_count == 3

    def test_skips_invalid_entries(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry):
        result = m.record_data_copy_statuses.function(
            distcp_results=[None, {'x': 1}, sample_folder_distcp_result], spark=mock_spark,
        )
        assert result == [sample_folder_distcp_result]
        assert mock_iceberg_retry.call_count == 1

    def test_returns_empty_list_for_invalid_input(self, mock_spark, mock_iceberg_retry):
        assert m.record_data_copy_statuses.function(distcp_results=[None, {'x': 1}], spark=mock_spark) == []
        assert m.record_data_copy_statuses.function(distcp_results=None, spark=mock_spark) == []
        mock_iceberg_retry.assert_not_called()


class TestValidateDataCopy:

    def test_validated_when_counts_match(self, mock_ssh_hook, sample_folder_distcp_result):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = b"DEST_EXISTS=true\nDEST_FILE_COUNT=20\nDEST_TOTAL_SIZE=52428800\n"
        stdout_mock.channel.recv_exit_status.return_value = 0

        result = m.validate_data_copy.function(copy_status=sample_folder_distcp_result)
        assert result['validation_status'] == 'VALIDATED'
        assert result['file_count_match'] is True

    def test_failed_when_dest_missing(self, mock_ssh_hook, sample_folder_distcp_result):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = b"DEST_EXISTS=false\nDEST_FILE_COUNT=0\nDEST_TOTAL_SIZE=0\n"
        stdout_mock.channel.recv_exit_status.return_value = 0
        ti = MagicMock()

        with pytest.raises(Exception, match="VALIDATION_FAILED"):
            m.validate_data_copy.function(copy_status=sample_folder_distcp_result, ti=ti)
        assert ti.xcom_push.call_args[1]['key'] == 'return_value'
        assert ti.xcom_push.call_args[1]['value']['validation_status'] == 'VALIDATION_FAILED'

    def test_failed_on_file_count_mismatch(self, mock_ssh_hook, sample_folder_distcp_result):
        hook, client, stdout_mock, _ = mock_ssh_hook
        stdout_mock.read.return_value = b"DEST_EXISTS=true\nDEST_FILE_COUNT=15\nDEST_TOTAL_SIZE=52428800\n"
        stdout_mock.channel.recv_exit_status.return_value = 0
        ti = MagicMock()

        with pytest.raises(Exception, match="file count or size mismatch"):
            m.validate_data_copy.function(copy_status=sample_folder_distcp_result, ti=ti)
        result = ti.xcom_push.call_args[1]['value']
        assert result['validation_status'] == 'VALIDATION_FAILED'
        assert result['file_count_match'] is False
        assert 'file count or size mismatch' in result['validation_error']

    def test_upstream_failed_pushes_xcom_and_raises(self, mock_ssh_hook,
                                                    sample_folder_distcp_result):
        ti = MagicMock()
        copy_status = {**sample_folder_distcp_result, 'status': 'FAILED'}
        with pytest.raises(Exception, match="upstream copy FAILED"):
            m.validate_data_copy.function(copy_status=copy_status, ti=ti)
        assert ti.xcom_push.call_args[1]['value']['validation_status'] == 'VALIDATION_SKIPPED'

    @pytest.mark.parametrize("upstream,expected", [
        ('SOURCE_NOT_FOUND', 'SOURCE_NOT_FOUND'),
        ('EMPTY_SOURCE', 'EMPTY_SOURCE'),
        ('SKIPPED', 'SKIPPED'),
    ])
    def test_passthrough_statuses_do_not_raise(self, mock_ssh_hook, sample_folder_distcp_result,
                                               upstream, expected):
        copy_status = {**sample_folder_distcp_result, 'status': upstream}
        result = m.validate_data_copy.function(copy_status=copy_status, ti=MagicMock())
        assert result['validation_status'] == expected

    def test_returns_empty_dict_for_invalid_input(self):
        assert m.validate_data_copy.function(copy_status=None) == {}
        assert m.validate_data_copy.function(copy_status={'source_path': '/x'}) == {}


class TestUpdateDataCopyValidation:

    def test_merges_validated(self, mock_spark, sample_folder_validation_result, mock_iceberg_retry):
        m.update_data_copy_validations.function(
            validation_results=[sample_folder_validation_result], spark=mock_spark,
        )
        sql = mock_iceberg_retry.call_args[0][1]
        assert 'MERGE INTO' in sql
        assert 'VALIDATED' in sql

    def test_merges_failed_with_error(self, mock_spark, sample_folder_distcp_result, mock_iceberg_retry):
        failed = {
            **sample_folder_distcp_result,
            'validation_status': 'VALIDATION_FAILED',
            'dest_file_count': 0, 'dest_size_bytes': 0,
            'file_count_match': False, 'size_match': False,
            'validation_error': 'Destination missing',
        }
        m.update_data_copy_validations.function(validation_results=[failed], spark=mock_spark)
        sql = mock_iceberg_retry.call_args[0][1]
        assert 'VALIDATION_FAILED' in sql
        assert 'Destination missing' in sql

    def test_one_merge_for_many_folders(self, mock_spark, sample_folder_validation_result, mock_iceberg_retry):
        rows = [{**sample_folder_validation_result, 'source_path': f'/data/f{i}'} for i in range(5)]
        result = m.update_data_copy_validations.function(validation_results=rows, spark=mock_spark)
        assert mock_iceberg_retry.call_count == 1
        assert result == rows

    def test_duplicate_folder_keeps_last_result(self, mock_spark, sample_folder_validation_result,
                                                mock_iceberg_retry):
        first = {**sample_folder_validation_result, 'validation_status': 'VALIDATION_FAILED'}
        last = {**sample_folder_validation_result, 'validation_status': 'VALIDATED'}
        m.update_data_copy_validations.function(validation_results=[first, last], spark=mock_spark)
        sql = mock_iceberg_retry.call_args[0][1]
        assert 'VALIDATION_FAILED' not in sql
        assert 'VALIDATED' in sql

    def test_returns_empty_list_for_invalid_input(self, mock_spark, mock_iceberg_retry):
        assert m.update_data_copy_validations.function(validation_results=[None], spark=mock_spark) == []
        mock_iceberg_retry.assert_not_called()


class TestFinalizeDataCopyRun:

    def _make_stats_row(self, total=2, successful=2, failed=0, skipped=0, not_found=0):
        row = MagicMock()
        row.__getitem__ = lambda self, k: {
            'total_folders': total, 'successful_folders': successful,
            'failed_folders': failed, 'skipped_folders': skipped,
            'not_found_folders': not_found,
        }[k]
        return row

    def test_completed_when_no_failures(self, mock_spark, sample_folder_run_id, mock_iceberg_retry):
        mock_spark.sql.return_value.collect.return_value = [self._make_stats_row(2, 2, 0)]
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        assert result['status'] == 'COMPLETED'
        assert 'data_copy_runs' in mock_iceberg_retry.call_args[0][1]

    def test_completed_with_errors_when_failures(self, mock_spark, sample_folder_run_id, mock_iceberg_retry):
        mock_spark.sql.return_value.collect.return_value = [self._make_stats_row(3, 2, 1)]
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        assert result['status'] == 'COMPLETED_WITH_ERRORS'
        assert result['failed_folders'] == 1

    def test_counts_new_statuses_and_writes_skipped(self, mock_spark, sample_folder_run_id,
                                                    mock_iceberg_retry):
        row = MagicMock()
        row.__getitem__ = lambda self, k: {
            'total_folders': 5, 'successful_folders': 3,
            'failed_folders': 1, 'skipped_folders': 1, 'not_found_folders': 0,
        }[k]
        mock_spark.sql.return_value.collect.return_value = [row]
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        query = mock_spark.sql.call_args[0][0]
        assert 'EMPTY_SOURCE' in query
        assert 'SOURCE_NOT_FOUND' in query
        assert result['skipped_folders'] == 1
        assert 'skipped_folders    = 1' in mock_iceberg_retry.call_args[0][1]

    def test_source_not_found_counts_as_successful_and_stays_completed(
        self, mock_spark, sample_folder_run_id, mock_iceberg_retry,
    ):
        mock_spark.sql.return_value.collect.return_value = [
            self._make_stats_row(total=3, successful=3, failed=0, skipped=0, not_found=1)
        ]
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        assert result['status'] == 'COMPLETED'
        assert result['successful_folders'] == 3
        assert result['failed_folders'] == 0
        assert result['not_found_folders'] == 1

    def test_stats_query_counts_source_not_found_as_successful(
        self, mock_spark, sample_folder_run_id, mock_iceberg_retry,
    ):
        mock_spark.sql.return_value.collect.return_value = [self._make_stats_row()]
        m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        query = mock_spark.sql.call_args[0][0]
        assert "'VALIDATED', 'EMPTY_SOURCE', 'SOURCE_NOT_FOUND'" in query
        assert "'FAILED', 'VALIDATION_FAILED', 'VALIDATION_SKIPPED'" in query

    def test_failed_when_no_folder_records(self, mock_spark, sample_folder_run_id, mock_iceberg_retry):
        mock_spark.sql.return_value.collect.return_value = []
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        assert result['status'] == 'FAILED'
        assert result['total_folders'] == 0

    def test_failed_when_total_folders_is_zero(self, mock_spark, sample_folder_run_id,
                                               mock_iceberg_retry):
        mock_spark.sql.return_value.collect.return_value = [self._make_stats_row(0, 0, 0)]
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        assert result['status'] == 'FAILED'

    def test_failed_when_stats_query_raises(self, mock_spark, sample_folder_run_id,
                                            mock_iceberg_retry):
        mock_spark.sql.side_effect = Exception("table not found")
        result = m.finalize_data_copy_run.function(run_id=sample_folder_run_id, spark=mock_spark)
        assert result['status'] == 'FAILED'
        assert 'FAILED' in mock_iceberg_retry.call_args[0][1]

    def test_writes_service_account_when_cluster_setup_supplies_one(
        self, mock_spark, sample_folder_run_id, mock_iceberg_retry,
    ):
        mock_spark.sql.return_value.collect.return_value = [self._make_stats_row(2, 2, 0)]
        m.finalize_data_copy_run.function(
            run_id=sample_folder_run_id, spark=mock_spark,
            cluster_setup={
                'service_account_user_id': 'svc_migration',
                'service_account_source': 'active MapR ticket',
            },
        )
        assert mock_iceberg_retry.call_count == 2
        sql = mock_iceberg_retry.call_args_list[1][0][1]
        assert "service_account_user_id = 'svc_migration'" in sql
        assert "service_account_source  = 'active MapR ticket'" in sql

    def test_skips_service_account_update_when_absent(self, mock_spark, sample_folder_run_id,
                                                      mock_iceberg_retry):
        mock_spark.sql.return_value.collect.return_value = [self._make_stats_row(2, 2, 0)]
        m.finalize_data_copy_run.function(
            run_id=sample_folder_run_id, spark=mock_spark, cluster_setup={'temp_dir': '/tmp/x'},
        )
        assert mock_iceberg_retry.call_count == 1


class TestGenerateDataCopyHtmlReport:

    def test_generates_report_and_writes_to_s3(self, mock_spark, sample_folder_run_id, sample_folder_finalize_result):
        run_row = SimpleNamespace(
            run_id=sample_folder_run_id, status='COMPLETED',
            excel_file_path='s3a://bucket/fc.xlsx',
            started_at='2025-01-01 12:00:00', completed_at='2025-01-01 12:10:00',
        )
        folder_row = SimpleNamespace(
            run_id=sample_folder_run_id, source_path='/data/sales/raw',
            dest_bucket='s3a://test-bucket', dest_path='raw',
            status='VALIDATED', is_incremental=False,
            source_file_count=20, dest_file_count=20, file_count_match=True,
            source_size_bytes=52428800, dest_size_bytes=52428800, size_match=True,
            bytes_copied=52428800, files_copied=20, error_message=None,
        )
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        result = m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
        )
        assert result['report_path'].endswith('.html')
        assert 'data_copy_report' in result['report_path']

    def _report_rows(self, run_id, sa_user='', sa_source='', status='VALIDATED'):
        run_row = SimpleNamespace(
            run_id=run_id, status='COMPLETED',
            excel_file_path='s3a://bucket/fc.xlsx',
            started_at='2025-01-01 12:00:00', completed_at='2025-01-01 12:10:00',
            dag_run_id='manual__2025-01-01T12:00:00',
            service_account_user_id=sa_user, service_account_source=sa_source,
        )
        folder_row = SimpleNamespace(
            run_id=run_id, source_path='/data/sales/raw',
            dest_bucket='s3a://test-bucket', dest_path='raw',
            status=status, is_incremental=False,
            source_file_count=0, dest_file_count=0, file_count_match=False,
            source_size_bytes=0, dest_size_bytes=0, size_match=False,
            bytes_copied=0, files_copied=0, error_message=None,
            distcp_duration_seconds=0.0, throughput_mbps=0.0, yarn_application_id='',
        )
        return run_row, folder_row

    def _written_html(self, mock_spark):
        fs = mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value
        return fs.create.return_value.write.call_args[0][0].decode('utf-8')

    def test_cluster_setup_service_account_wins_over_run_row(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        run_row, folder_row = self._report_rows(
            sample_folder_run_id, sa_user='row_user', sa_source='row_source',
        )
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
            cluster_setup={
                'service_account_user_id': 'edge_user',
                'service_account_source': 'active MapR ticket',
            },
        )
        html = self._written_html(mock_spark)
        assert 'edge_user' in html
        assert 'active MapR ticket' in html
        assert 'row_user' not in html

    def test_falls_back_to_run_row_service_account(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        run_row, folder_row = self._report_rows(
            sample_folder_run_id, sa_user='row_user', sa_source='row_source',
        )
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
        )
        html = self._written_html(mock_spark)
        assert 'row_user' in html
        assert 'row_source' in html

    def test_not_configured_when_no_service_account_anywhere(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        run_row, folder_row = self._report_rows(sample_folder_run_id)
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
        )
        html = self._written_html(mock_spark)
        assert 'not configured' in html
        assert 'unknown' in html

    def _render(self, mock_spark, run_id, finalize_result, status='VALIDATED',
                error_message=None):
        run_row, folder_row = self._report_rows(run_id, status=status)
        folder_row.error_message = error_message
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=run_id, finalize_result=finalize_result, spark=mock_spark,
        )
        return self._written_html(mock_spark)

    @pytest.mark.parametrize("status,badge_cls", [
        ('VALIDATED', 'status-completed'),
        ('COMPLETED', 'status-completed'),
        ('EMPTY_SOURCE', 'status-empty'),
        ('SOURCE_NOT_FOUND', 'status-not-found'),
        ('WEIRD_STATUS', 'status-warning'),
    ])
    def test_status_badge_class_mapping(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
        status, badge_cls,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result, status=status,
        )
        assert f'<span class="status-badge {badge_cls}">' in html

    def test_plain_skipped_is_not_rendered_as_failed(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result, status='SKIPPED',
        )
        assert 'status-badge status-failed' not in html

    @pytest.mark.parametrize("status", ['EMPTY_SOURCE', 'SOURCE_NOT_FOUND'])
    def test_colspan_row_rendered_for_non_copied_statuses(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result, status,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result, status=status,
        )
        assert 'colspan="6"' in html
        assert 'colspan="10"' in html

    @pytest.mark.parametrize("status", ['FAILED', 'VALIDATION_FAILED', 'VALIDATION_SKIPPED',
                                        'SKIPPED'])
    def test_failure_rows_render_as_full_rows(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result, status,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result, status=status,
        )
        assert 'colspan="6"' not in html
        assert 'colspan="10"' not in html
        assert 'Skipped:' not in html

    @pytest.mark.parametrize("status", ['FAILED', 'VALIDATION_FAILED'])
    def test_failure_row_shows_badge_metrics_and_reason(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result, status,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result,
            status=status, error_message='DistCp exit 1: permission denied',
        )
        assert '<span class="status-badge status-failed"' in html
        assert 'title="DistCp exit 1: permission denied"' in html
        assert '<div class="status-reason">DistCp exit 1: permission denied</div>' in html
        assert '<td class="status-cell">' in html
        assert '✗ FAIL' in html

    def test_failure_row_without_error_has_no_reason_div(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result, status='FAILED',
        )
        assert '<span class="status-badge status-failed">FAILED</span>' in html
        assert '<div class="status-reason">' not in html

    def test_status_reason_truncated_to_200_chars(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        long_error = 'x' * 500
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result,
            status='FAILED', error_message=long_error,
        )
        assert f'<div class="status-reason">{"x" * 200}</div>' in html

    def test_no_failures_section(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result, status='FAILED',
        )
        assert '<h2>Failures</h2>' not in html
        assert 'neutral-cell' not in html
        assert '<th>Error</th>' not in html

    def test_expected_section_headings_in_order(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render(mock_spark, sample_folder_run_id, sample_folder_finalize_result)
        headings = [
            '<h2>Copy Summary</h2>',
            '<h2>Data Validation Summary</h2>',
            '<h2>Folder Copy Details</h2>',
            '<h2>Data Validation Results</h2>',
            '<h2>Performance Metrics</h2>',
        ]
        positions = [html.find(h) for h in headings]
        assert all(p != -1 for p in positions)
        assert positions == sorted(positions)

    @pytest.mark.parametrize("status", ['EMPTY_SOURCE', 'SOURCE_NOT_FOUND', 'SKIPPED'])
    def test_validation_summary_excludes_non_distcp_rows(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result, status,
    ):
        run_row, folder_row = self._report_rows(sample_folder_run_id, status=status)
        folder_row.source_size_bytes = 5 * 1024 ** 3
        folder_row.dest_size_bytes = 0
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
        )
        html = self._written_html(mock_spark)
        assert '<h3>SIZE MATCH</h3>\n            <p class="value">0 / 0</p>' in html
        assert '<h3>SOURCE SIZE</h3>\n            <p class="value">0.000000 GB</p>' in html

    def test_validation_summary_counts_copied_rows(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        run_row, folder_row = self._report_rows(sample_folder_run_id, status='VALIDATED')
        folder_row.size_match = True
        folder_row.file_count_match = True
        folder_row.source_size_bytes = 1024 ** 3
        folder_row.dest_size_bytes = 1024 ** 3
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
        )
        html = self._written_html(mock_spark)
        assert '<h3>SIZE MATCH</h3>\n            <p class="value">1 / 1</p>' in html
        assert '✓ PASS' in html

    def _render_row(self, mock_spark, run_id, finalize_result, **row_overrides):
        run_row, folder_row = self._report_rows(run_id, status='VALIDATED')
        for key, val in row_overrides.items():
            setattr(folder_row, key, val)
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=run_id, finalize_result=finalize_result, spark=mock_spark,
        )
        return self._written_html(mock_spark)

    def test_total_duration_uses_started_and_completed(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render_row(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result,
            distcp_duration_seconds=10.0,
            started_at=datetime(2025, 1, 1, 12, 0, 0),
            completed_at=datetime(2025, 1, 1, 12, 5, 0),
        )
        assert '<td class="metric">300.0s</td>' in html
        assert '<td class="duration">10.0s</td>' in html
        assert '300.0s (5.0m)' in html

    @pytest.mark.parametrize("started,completed", [
        (None, datetime(2025, 1, 1, 12, 5, 0)),
        (datetime(2025, 1, 1, 12, 0, 0), None),
        (None, None),
    ])
    def test_total_duration_falls_back_when_timestamp_missing(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
        started, completed,
    ):
        html = self._render_row(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result,
            distcp_duration_seconds=12.0, started_at=started, completed_at=completed,
        )
        assert '<td class="metric">12.0s</td>' in html
        assert '12.0s (0.2m)' in html

    def test_total_duration_clamps_inverted_timestamps(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render_row(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result,
            distcp_duration_seconds=9.0,
            started_at=datetime(2025, 1, 1, 12, 5, 0),
            completed_at=datetime(2025, 1, 1, 12, 0, 0),
        )
        assert '<td class="metric">0.0s</td>' in html
        assert '0.0s (0.0m)' in html

    def test_performance_speed_uses_stored_throughput(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        html = self._render_row(
            mock_spark, sample_folder_run_id, sample_folder_finalize_result,
            throughput_mbps=7.5, distcp_duration_seconds=10.0,
            dest_size_bytes=1024 ** 3, dest_file_count=20,
        )
        assert '<td class="metric">7.500000 MB/s</td>' in html
        assert '102.400000 MB/s' not in html

    def test_incremental_pill_appears_in_duration_cell(
        self, mock_spark, sample_folder_run_id, sample_folder_finalize_result,
    ):
        run_row, folder_row = self._report_rows(sample_folder_run_id, status='VALIDATED')
        folder_row.is_incremental = True
        folder_row.distcp_duration_seconds = 42.9
        mock_spark.sql.side_effect = [
            MagicMock(collect=MagicMock(return_value=[run_row])),
            MagicMock(collect=MagicMock(return_value=[folder_row])),
        ]
        m.generate_data_copy_html_report.function(
            run_id=sample_folder_run_id,
            finalize_result=sample_folder_finalize_result,
            spark=mock_spark,
        )
        html = self._written_html(mock_spark)
        assert '42.9s <span style=\'background-color: #fff3cd;' in html
        assert 'INCREMENTAL</span>' in html
        assert '42.9s (0.7m)' in html


class TestFolderCopyDagFailureCallback:

    def _context(self, run_id_xcom=None, has_ti=True):
        dag_run = MagicMock()
        dag_run.run_id = 'manual__2025-01-01T12:00:00'
        if has_ti:
            ti = MagicMock()
            ti.xcom_pull.return_value = run_id_xcom
            dag_run.get_task_instance.return_value = ti
        else:
            dag_run.get_task_instance.return_value = None
        return {'dag_run': dag_run, 'task_instance': MagicMock(task_id='run_folder_distcp_ssh')}

    def test_logs_run_id_when_found(self, mock_iceberg_retry):
        ctx = self._context(run_id_xcom='folder_run_20250101_120000_abcd1234')
        with patch.object(m.logger, 'warning') as warn:
            m._folder_copy_dag_failure_callback(ctx)
        messages = [str(c[0][0]) for c in warn.call_args_list]
        assert any('folder_run_20250101_120000_abcd1234' in msg for msg in messages)
        assert any('RUNNING' in msg for msg in messages)
        mock_iceberg_retry.assert_not_called()

    def test_logs_when_run_id_missing(self, mock_iceberg_retry):
        with patch.object(m.logger, 'warning') as warn:
            m._folder_copy_dag_failure_callback(self._context(has_ti=False))
        messages = [str(c[0][0]) for c in warn.call_args_list]
        assert any('no tracking run_id' in msg for msg in messages)
        mock_iceberg_retry.assert_not_called()

    def test_swallows_xcom_lookup_error(self, mock_iceberg_retry):
        dag_run = MagicMock()
        dag_run.get_task_instance.side_effect = Exception("no such task")
        with patch.object(m.logger, 'warning') as warn:
            m._folder_copy_dag_failure_callback(
                {'dag_run': dag_run, 'task_instance': MagicMock()}
            )
        messages = [str(c[0][0]) for c in warn.call_args_list]
        assert any('could not read the tracking run_id XCom' in msg for msg in messages)
        mock_iceberg_retry.assert_not_called()

    def test_swallows_broken_context(self, mock_iceberg_retry):
        m._folder_copy_dag_failure_callback(None)
        mock_iceberg_retry.assert_not_called()


class TestSendDataCopyReportEmail:

    def test_skips_when_no_recipients(self, mock_spark, sample_folder_run_id):
        with patch('migration_dag_folder_copy.get_config') as cfg:
            cfg.return_value = {'smtp_conn_id': 'smtp_default', 'email_recipients': ''}
            result = m.send_data_copy_report_email.function(
                report_result={'report_path': 's3a://b/r.html', 'html_content': '<html/>'},
                run_id=sample_folder_run_id, spark=mock_spark,
            )
        assert result == {'sent': False, 'reason': 'no_recipients'}


# ===========================================================================
# Subfolder splitting (expand_folder_subfolders and its listing helpers)
# ===========================================================================
def _ls_ssh(output: str, rc: int = 0):
    """SSH hook whose `hadoop fs -ls` returns `output`."""
    client = MagicMock()
    stdout, stderr = MagicMock(), MagicMock()
    stdout.read.return_value = output.encode()
    stderr.read.return_value = b''
    stdout.channel.recv_exit_status.return_value = rc
    wire_channel(stdout, stderr)
    client.exec_command.return_value = (None, stdout, stderr)
    ssh = MagicMock()
    ssh.get_conn.return_value.__enter__.return_value = client
    return ssh


class TestLsLineParsing:

    def test_owner_and_group_with_spaces_match(self):
        line = 'drwxr-xr-x   - jdoe domain users  3 2024-01-15 10:22 /data/b'
        match = m._LS_LINE_RE.match(line)
        assert match is not None
        assert match.group('kind') == 'd'
        assert match.group('path') == '/data/b'

    def test_file_with_space_in_name(self):
        match = m._LS_LINE_RE.match('-rw-r--r--+  3 jdoe hdfs 1024 2024-01-15 10:22:33 /data/my file.csv')
        assert match.group('kind') == '-'
        assert match.group('size') == '1024'
        assert match.group('path') == '/data/my file.csv'

    def test_symlink_is_classified_not_dropped(self):
        match = m._LS_LINE_RE.match('lrwxrwxrwx   - jdoe hdfs 5 2024-01-15 10:22 /data/link')
        assert match.group('kind') == 'l'


class TestListImmediateChildren:

    def test_parses_dirs_and_files_with_space_owner(self):
        out = '\n'.join([
            'Found 2 items',
            'drwxr-xr-x   - jdoe domain users  0 2024-01-15 10:22 /data/a',
            '-rw-r--r--   3 jdoe domain users 99 2024-01-15 10:22 /data/top.csv',
        ])
        dirs, files = m._list_immediate_children(_ls_ssh(out), {'cluster_type': 'MapR'}, '/data')
        assert dirs == ['/data/a']
        assert files == [('/data/top.csv', 99)]

    def test_header_count_mismatch_raises(self):
        out = '\n'.join([
            'Found 3 items',
            'drwxr-xr-x   - jdoe hdfs 0 2024-01-15 10:22 /data/a',
        ])
        with pytest.raises(ValueError, match='reported 3 items but 1 were parsed'):
            m._list_immediate_children(_ls_ssh(out), {}, '/data')

    def test_unrecognised_line_raises(self):
        out = 'Found 1 items\nthis is not an ls entry'
        with pytest.raises(ValueError, match='unrecognised'):
            m._list_immediate_children(_ls_ssh(out), {}, '/data')

    def test_symlink_raises_so_folder_is_copied_whole(self):
        out = 'Found 1 items\nlrwxrwxrwx   - jdoe hdfs 5 2024-01-15 10:22 /data/link'
        with pytest.raises(ValueError, match='non-regular entry'):
            m._list_immediate_children(_ls_ssh(out), {}, '/data')

    def test_snapshot_dir_skipped_but_counted(self):
        out = '\n'.join([
            'Found 2 items',
            'drwxr-xr-x   - jdoe hdfs 0 2024-01-15 10:22 /data/.snapshot',
            'drwxr-xr-x   - jdoe hdfs 0 2024-01-15 10:22 /data/a',
        ])
        dirs, _ = m._list_immediate_children(_ls_ssh(out), {}, '/data')
        assert dirs == ['/data/a']


class TestSettingHelpers:

    @pytest.mark.parametrize('value', [True, 1.0, '1.0', 'TRUE', ' yes ', 1])
    def test_truthy_accepts_excel_and_string_forms(self, value):
        assert m._truthy(value) is True

    @pytest.mark.parametrize('value', [False, 0.0, 'nan', 'no', None, ''])
    def test_truthy_rejects_false_like_values(self, value):
        assert m._truthy(value) is False

    @pytest.mark.parametrize('raw, expected', [('2', 2), ('2.0', 2), (' 3 ', 3)])
    def test_int_setting_parses_valid_values(self, raw, expected):
        with patch.object(m, '_resolve_setting', return_value=raw):
            assert m._int_setting('split_depth', {}, default=1, minimum=1) == expected

    @pytest.mark.parametrize('raw', ['2.5', 'abc', '0', 'nan', ''])
    def test_int_setting_falls_back_to_default_with_warning(self, raw):
        with patch.object(m, '_resolve_setting', return_value=raw), \
             patch.object(m.logger, 'warning') as warn:
            assert m._int_setting('split_depth', {}, default=1, minimum=1) == 1
        warn.assert_called_once()

    def test_allow_delete_reads_config_key_first(self):
        assert m._allow_delete({'folder_copy_allow_delete': 'true'}) is True
        assert m._allow_delete({'folder_copy_allow_delete': 'false'}) is False

    def test_diagnostics_json_stays_valid_when_long(self):
        import json
        diag = {'edge_groups': 'grp ' * 2000, 'failure_phase': 'distcp', 'edge_host': 'edge1'}
        text = m._diagnostics_json(diag)
        assert len(text) <= 4000
        parsed = json.loads(text)
        assert parsed['edge_host'] == 'edge1'

    def test_diagnostics_json_unchanged_when_short(self):
        import json
        diag = {'edge_groups': 'a,b', 'failure_phase': None}
        assert json.loads(m._diagnostics_json(diag)) == diag


class TestExpandFolderSubfolders:

    @pytest.fixture
    def settings(self):
        """Stub the DAG Param/Variable/env lookups; tests set values by name."""
        values = {}
        def _resolve(name, context=None, default=None):
            return values.get(name, default)
        with patch.object(m, '_resolve_setting', side_effect=_resolve), \
             patch.object(m, '_airflow_map_limit', return_value=1024):
            yield values

    @pytest.fixture
    def cfg(self):
        config = {'ssh_conn_id': 'ssh_conn', 'distcp_preserve_delete': False}
        with patch.object(m, 'get_config', return_value=config):
            yield config

    @staticmethod
    def _folder(path, split=True):
        return {
            'run_id': 'r', 'source_path': path, 'dest_bucket': 's3a://b',
            'dest_folder': path.strip('/').split('/')[-1], 'dest_endpoint': '',
            'split_subfolders': split,
        }

    @staticmethod
    def _entries(folder, n):
        return [{**folder, 'source_path': f"{folder['source_path']}/s{i}"} for i in range(n)]

    def test_not_requested_returns_input_unchanged(self, settings, cfg):
        folders = [self._folder('/data/a', split=False)]
        with patch.object(m, '_split_folder_config') as split:
            assert m.expand_folder_subfolders.function(folders) == folders
        split.assert_not_called()

    def test_delete_on_copies_folder_whole_without_listing(self, settings, cfg):
        cfg['distcp_preserve_delete'] = True
        cfg['folder_copy_allow_delete'] = True
        folders = [self._folder('/data/a')]
        with patch.object(m, '_split_folder_config') as split:
            result = m.expand_folder_subfolders.function(folders)
        assert result == folders
        split.assert_not_called()

    def test_delete_flag_off_still_splits(self, settings, cfg):
        cfg['distcp_preserve_delete'] = True
        cfg['folder_copy_allow_delete'] = False
        folder = self._folder('/data/a')
        with patch.object(m, '_split_folder_config', return_value=self._entries(folder, 2)):
            result = m.expand_folder_subfolders.function([folder])
        assert len(result) == 2

    def test_map_limit_copies_later_folder_whole_when_total_would_exceed(self, settings, cfg):
        first, second = self._folder('/data/a'), self._folder('/data/b')
        with patch.object(m, '_airflow_map_limit', return_value=3), \
             patch.object(m, '_split_folder_config', side_effect=[
                 self._entries(first, 2), self._entries(second, 2)]):
            result = m.expand_folder_subfolders.function([first, second])
        # first: 2 entries, 0 remaining -> 2 <= 3, split.
        # second: 2 + 2 already used, 0 remaining -> 4 > 3, copied whole.
        assert len(result) == 3
        assert result[-1] is second

    def test_map_limit_reserves_slot_for_unprocessed_rows(self, settings, cfg):
        first, second = self._folder('/data/a'), self._folder('/data/b', split=False)
        with patch.object(m, '_airflow_map_limit', return_value=2), \
             patch.object(m, '_split_folder_config', return_value=self._entries(first, 2)) as split:
            result = m.expand_folder_subfolders.function([first, second])
        # first: 2 entries + 1 reserved for the unsplit second row = 3 > 2, so it is copied whole.
        assert split.called
        assert result == [first, second]
        with patch.object(m, '_airflow_map_limit', return_value=3), \
             patch.object(m, '_split_folder_config', return_value=self._entries(first, 2)):
            result = m.expand_folder_subfolders.function([first, second])
        # With room for the reserved slot, the first row splits and the second is kept.
        assert len(result) == 3
        assert result[-1] is second

    def test_split_error_copies_folder_whole(self, settings, cfg):
        folder = self._folder('/data/a')
        with patch.object(m, '_split_folder_config', side_effect=ValueError('bad listing')):
            result = m.expand_folder_subfolders.function([folder])
        assert result == [folder]

    def test_invalid_split_depth_falls_back_to_one(self, settings, cfg):
        settings['split_depth'] = 'two'
        folder = self._folder('/data/a', split=None)
        settings['split_subfolders'] = True
        with patch.object(m, '_split_folder_config', return_value=self._entries(folder, 1)) as split:
            m.expand_folder_subfolders.function([folder])
        assert split.call_args.args[3] == 1


class TestListingStrategySetting:
    """listing_strategy is an admin setting (Variable / env), not a DAG Param."""

    @pytest.fixture
    def variables(self, monkeypatch):
        values = {}
        monkeypatch.delenv('FOLDER_COPY_LISTING_STRATEGY', raising=False)
        with patch('airflow.models.Variable.get',
                   side_effect=lambda key, default_var=None: values.get(key, default_var)):
            yield values

    def test_defaults_to_ls_r(self, variables):
        assert m._resolve_listing_strategy() == 'ls_r'

    def test_reads_airflow_variable(self, variables):
        variables['folder_copy_listing_strategy'] = 'count'
        assert m._resolve_listing_strategy() == 'count'

    def test_reads_env_var_when_variable_unset(self, variables, monkeypatch):
        monkeypatch.setenv('FOLDER_COPY_LISTING_STRATEGY', 'count')
        assert m._resolve_listing_strategy() == 'count'

    def test_variable_wins_over_env_var(self, variables, monkeypatch):
        variables['folder_copy_listing_strategy'] = 'ls_r'
        monkeypatch.setenv('FOLDER_COPY_LISTING_STRATEGY', 'count')
        assert m._resolve_listing_strategy() == 'ls_r'

    def test_value_ignores_case_and_whitespace(self, variables):
        variables['folder_copy_listing_strategy'] = ' COUNT '
        assert m._resolve_listing_strategy() == 'count'

    def test_unknown_value_falls_back_to_ls_r_with_warning(self, variables):
        variables['folder_copy_listing_strategy'] = 'fast'
        with patch.object(m.logger, 'warning') as warn:
            assert m._resolve_listing_strategy() == 'ls_r'
        warn.assert_called_once()

    def test_not_exposed_as_dag_param(self):
        assert 'listing_strategy' not in m.dag_folder_copy.params

class TestFolderDistcpPoolWiring:

    def test_folder_distcp_task_is_in_the_copies_pool(self):
        assert pool_wiring('migration_dag_folder_copy.py', 'run_folder_distcp_ssh') == (
            'dag_folder_copy', 'folder_only_data_copy')
