"""DAG 1: S3 metrics scans, SSH-drop recovery and skip-existing partitions for DistCp."""

import shutil
import subprocess
import textwrap
from unittest.mock import MagicMock, patch

import migration_dag_mapr_to_s3 as m
import pytest

from .helpers import distcp_call, mock_ssh_stdout

_HAS_SHELL = bool(shutil.which('bash') and shutil.which('timeout'))


def _fake_hadoop(tmp_path, body):
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir(exist_ok=True)
    script = bin_dir / 'hadoop'
    script.write_text('#!/usr/bin/env bash\n' + textwrap.dedent(body))
    script.chmod(0o755)
    return bin_dir


def _metrics(tmp_path, hadoop_body, location='s3a://b/t', timeout_secs=30):
    bin_dir = _fake_hadoop(tmp_path, hadoop_body)
    shell = m._s3_metrics_shell('', timeout_secs)
    proc = subprocess.run(
        ['bash', '-c', f'set -e\n{shell}\nR=$(calculate_s3_metrics_hadoop "{location}")\necho "$R"'],
        capture_output=True,
        text=True,
        timeout=60,
        env={'PATH': f'{bin_dir}:/usr/bin:/bin'},
    )
    values = dict(line.split('=', 1) for line in proc.stdout.splitlines() if '=' in line)
    return proc.returncode, values, proc.stderr


@pytest.mark.skipif(not _HAS_SHELL, reason='needs bash and coreutils timeout')
class TestS3MetricsShell:
    def test_count_gives_files_and_bytes_in_one_walk(self, tmp_path):
        rc, values, _ = _metrics(
            tmp_path,
            """
            case "$2" in
              -test) exit 0 ;;
              -count) echo "          12        2057        91673432562 s3a://b/t" ;;
              *) echo "unexpected $*" >&2; exit 9 ;;
            esac
            """,
        )
        assert rc == 0
        assert values == {'S3_FILE_COUNT': '2057', 'S3_TOTAL_SIZE': '91673432562', 'S3_METRICS_OK': '1'}

    def test_missing_prefix_is_zero_and_ok(self, tmp_path):
        rc, values, _ = _metrics(tmp_path, 'exit 1\n')
        assert rc == 0
        assert values == {'S3_FILE_COUNT': '0', 'S3_TOTAL_SIZE': '0', 'S3_METRICS_OK': '1'}

    def test_unparsable_count_falls_back_to_recursive_listing(self, tmp_path):
        rc, values, err = _metrics(
            tmp_path,
            """
            case "$2" in
              -test) exit 0 ;;
              -count) echo "count: not supported" ;;
              -ls)
                echo "drwxrwxrwx   - u g          0 2026-12-27 10:00 s3a://b/t/d=1"
                echo "-rw-rw-rw-   1 u g        100 2026-12-27 10:00 s3a://b/t/d=1/a"
                echo "-rw-rw-rw-   1 u g        250 2026-12-27 10:00 s3a://b/t/d=1/b" ;;
            esac
            """,
        )
        assert rc == 0
        assert values == {'S3_FILE_COUNT': '2', 'S3_TOTAL_SIZE': '350', 'S3_METRICS_OK': '1'}
        assert 'falling back to -ls -R' in err

    def test_a_hung_scan_is_cut_off_and_reported(self, tmp_path):
        rc, values, err = _metrics(
            tmp_path,
            """
            case "$2" in
              -test) exit 0 ;;
              *) sleep 30 ;;
            esac
            """,
            timeout_secs=1,
        )
        assert rc == 0
        assert values == {'S3_FILE_COUNT': '0', 'S3_TOTAL_SIZE': '0', 'S3_METRICS_OK': '0'}
        assert 'could not measure' in err

    def test_prelude_carries_the_configured_timeout(self):
        assert 'S3_METRICS_TIMEOUT=900' in m._distcp_shell_prelude('', 0, metrics_timeout=900)
        assert 'S3_METRICS_TIMEOUT=1800' in m._distcp_shell_prelude('', 0)


_HADOOP_DISPATCH = """
sub="$1"; shift
if [ "$sub" = distcp ]; then
    echo "26/12/27 13:16:49 INFO impl.YarnClientImpl: Submitted application application_1798002965528_34247"
    echo "26/12/27 13:16:54 INFO mapreduce.Job:  map 100% reduce 0%"
    if [ -n "$FAKE_DISTCP_FAIL" ]; then
        echo "Job failed as tasks failed. failedMaps:1 failedReduces:0"
        exit 1
    fi
    echo "26/12/27 13:20:00 INFO mapreduce.Job: Job job_1798002965528_34247 completed successfully"
    echo "		Bytes Copied=1048576"
    echo "		Number of files copied=4"
    exit 0
fi
op=""
for a in "$@"; do case "$a" in -test|-count|-ls|-du|-mkdir) op=$a; break ;; esac; done
case "$op" in
  -test) [ -n "$FAKE_DEST_EXISTS" ] ;;
  -count) echo "           1           4            1048576 s3a://dest" ;;
  *) exit 0 ;;
esac
"""


@pytest.fixture
def _no_checkpoint_io():
    with (
        patch.object(m, '_read_edge_distcp_checkpoints', return_value=[]),
        patch.object(m, '_write_edge_distcp_checkpoint'),
    ):
        yield


def _generated_script(mock_ssh_hook, discovery):
    _, client, _, _ = mock_ssh_hook
    stderr = MagicMock()
    stderr.read.return_value = b''
    client.exec_command.return_value = (MagicMock(), mock_ssh_stdout(0, b''), stderr)
    m.run_distcp_ssh.function.__wrapped__(**distcp_call(discovery))
    for call in client.exec_command.call_args_list:
        if 'hadoop distcp' in call.args[0]:
            return call.args[0]
    raise AssertionError('No DistCp command was executed')


def _run_script(tmp_path, script, **env):
    bin_dir = _fake_hadoop(tmp_path, _HADOOP_DISPATCH)
    script = script.replace('local delay=30', 'local delay=0')
    return subprocess.run(
        ['bash', '-c', script],
        capture_output=True,
        text=True,
        timeout=120,
        env={'PATH': f'{bin_dir}:/usr/bin:/bin', 'HOME': str(tmp_path), **env},
    )


@pytest.mark.skipif(not _HAS_SHELL, reason='needs bash and coreutils timeout')
@pytest.mark.usefixtures('_no_checkpoint_io')
class TestGeneratedScriptMarkers:
    def test_successful_copy_streams_output_then_prints_done_marker(
        self, tmp_path, mock_ssh_hook, sample_discovery
    ):
        proc = _run_script(tmp_path, _generated_script(mock_ssh_hook, sample_discovery))
        out = proc.stdout
        assert proc.returncode == 0, proc.stderr
        assert out.index('Submitted application application_1798002965528_34247') < out.index('===DISTCP_DONE===')
        assert out.count('Submitted application') == 1
        done = m._parse_distcp_done(out)
        assert done['exit'] == '0'
        assert done['bytes'] == '1048576'
        assert done['files'] == '4'
        assert m._parse_s3_before(out) == (0, 0)
        assert '===DISTCP_METRICS_START===' in out

    def test_failed_copy_marks_the_exit_code_and_fails_the_script(
        self, tmp_path, mock_ssh_hook, sample_discovery
    ):
        proc = _run_script(
            tmp_path, _generated_script(mock_ssh_hook, sample_discovery), FAKE_DISTCP_FAIL='1'
        )
        assert proc.returncode == 1
        assert m._parse_distcp_done(proc.stdout)['exit'] == '1'
        assert proc.stdout.count('Submitted application') == 3

    def test_before_marker_carries_existing_destination_counts(
        self, tmp_path, mock_ssh_hook, sample_discovery
    ):
        proc = _run_script(
            tmp_path, _generated_script(mock_ssh_hook, sample_discovery), FAKE_DEST_EXISTS='1'
        )
        assert proc.returncode == 0, proc.stderr
        assert m._parse_s3_before(proc.stdout) == (4, 1048576)
        assert m._parse_distcp_done(proc.stdout)['incremental'] == 'true'


class TestMarkerParsing:
    def test_last_done_marker_wins(self):
        out = (
            '===DISTCP_DONE=== exit=1 bytes=0\n'
            'retry\n'
            '===DISTCP_DONE=== exit=0 incremental=true bytes=10 files=2 s3_files_before=3 deadline_skipped=0\n'
        )
        assert m._parse_distcp_done(out) == {
            'exit': '0', 'incremental': 'true', 'bytes': '10', 'files': '2',
            's3_files_before': '3', 'deadline_skipped': '0',
        }

    def test_no_marker(self):
        assert m._parse_distcp_done('=== Running distcp ===\n') is None
        assert m._parse_distcp_done('') is None

    def test_yarn_status(self):
        text = (
            'Application Report : \n'
            '\tApplication-Id : application_1_2\n'
            '\tState : FINISHED\n'
            '\tFinal-State : SUCCEEDED\n'
        )
        assert m._parse_yarn_status(text) == ('FINISHED', 'SUCCEEDED')
        assert m._parse_yarn_status('Application not found') == (None, None)


def _recover(output, app_ids=('application_1_9',), single_job=True, **kw):
    return m._recover_dropped_distcp(
        MagicMock(), {}, output, list(app_ids), single_job=single_job, s3_opts='',
        locations=['s3a://b/t'], metrics_timeout=60, max_wait_secs=kw.pop('max_wait_secs', 600),
        label='db.t',
    )


class TestRecoverDroppedDistcp:
    @pytest.fixture(autouse=True)
    def _recount(self):
        with patch.object(m, '_recount_s3', return_value=(10, 5000)) as rc:
            self.recount = rc
            yield

    def test_done_marker_recovers_without_asking_yarn(self):
        out = (
            '===S3_BEFORE=== files=4 bytes=1000\n'
            '===DISTCP_DONE=== exit=0 incremental=true bytes=4000 files=6 '
            's3_files_before=4 s3_bytes_before=1000 deadline_skipped=0\n'
        )
        with patch.object(m, '_wait_for_yarn_app') as wait:
            got = _recover(out, single_job=False)
        wait.assert_not_called()
        assert got == {
            'is_incremental': True, 'bytes_copied': 4000, 'files_copied': 6,
            's3_files_before': 4, 's3_size_before': 1000,
            's3_files_after': 10, 's3_size_after': 5000,
            's3_files_transferred': 6, 's3_bytes_transferred': 4000,
            'deadline_skipped': 0,
        }

    def test_failed_done_marker_is_not_recovered(self):
        assert _recover('===DISTCP_DONE=== exit=25 bytes=0\n') is None
        self.recount.assert_not_called()

    def test_single_job_recovers_when_yarn_succeeded(self):
        with patch.object(m, '_wait_for_yarn_app', return_value='SUCCEEDED') as wait:
            got = _recover('===S3_BEFORE=== files=2 bytes=200\n=== Running distcp ===\n')
        assert wait.call_args.args[2] == 'application_1_9'
        assert got['s3_files_before'] == 2
        assert got['s3_files_transferred'] == 8
        assert got['s3_bytes_transferred'] == 4800

    def test_per_partition_copy_is_never_judged_by_yarn(self):
        with patch.object(m, '_wait_for_yarn_app') as wait:
            assert _recover('=== Copying partition: a -> b ===\n', single_job=False) is None
        wait.assert_not_called()

    @pytest.mark.parametrize('final', ['FAILED', 'KILLED', None])
    def test_yarn_not_succeeded_is_not_recovered(self, final):
        with patch.object(m, '_wait_for_yarn_app', return_value=final):
            assert _recover('') is None

    def test_still_running_application_is_killed(self):
        with (
            patch.object(m, '_wait_for_yarn_app', return_value='RUNNING'),
            patch.object(m, '_kill_yarn_apps') as kill,
        ):
            assert _recover('') is None
        assert kill.call_args.args[1] == ['application_1_9']

    def test_no_application_id_is_not_recovered(self):
        assert _recover('', app_ids=()) is None

    def test_recount_failure_keeps_the_copy_but_records_zero(self):
        self.recount.return_value = None
        got = _recover('===DISTCP_DONE=== exit=0 s3_files_before=4\n')
        assert got['s3_files_after'] == 0
        assert got['s3_files_transferred'] == 0


class TestWaitForYarnApp:
    def test_polls_until_the_application_finishes(self):
        states = iter([('RUNNING', 'UNDEFINED'), ('RUNNING', 'UNDEFINED'), ('FINISHED', 'SUCCEEDED')])
        with (
            patch.object(m, '_yarn_application_status', side_effect=lambda *a: next(states)),
            patch.object(m.time, 'sleep') as sleep,
        ):
            assert m._wait_for_yarn_app(MagicMock(), {}, 'application_1_2', 'db.t', 600) == 'SUCCEEDED'
        assert sleep.call_count == 2

    def test_gives_up_as_running_at_the_end_of_the_wait(self):
        with (
            patch.object(m, '_yarn_application_status', return_value=('RUNNING', 'UNDEFINED')),
            patch.object(m.time, 'sleep'),
        ):
            assert m._wait_for_yarn_app(MagicMock(), {}, 'application_1_2', 'db.t', 0) == 'RUNNING'

    def test_unreadable_status_returns_none(self):
        with patch.object(m, '_yarn_application_status', side_effect=OSError('ssh down')):
            assert m._wait_for_yarn_app(MagicMock(), {}, 'application_1_2', 'db.t', 600) is None


class TestKeepalive:
    def test_sets_the_configured_interval(self):
        client = MagicMock()
        m._enable_ssh_keepalive(client, {'ssh_keepalive_seconds': 45})
        client.get_transport.return_value.set_keepalive.assert_called_once_with(45)

    def test_a_failure_never_raises(self):
        client = MagicMock()
        client.get_transport.side_effect = RuntimeError('closed')
        m._enable_ssh_keepalive(client, {})


@pytest.mark.usefixtures('_no_checkpoint_io')
class TestRunDistcpRecoversDroppedSession:
    def _run(self, mock_ssh_hook, sample_discovery, output, exit_code=-1):
        _, client, _, _ = mock_ssh_hook
        stderr = MagicMock()
        stderr.read.return_value = b''
        client.exec_command.return_value = (MagicMock(), mock_ssh_stdout(exit_code, output.encode()), stderr)
        with patch.object(m, '_recount_s3', return_value=(5, 10485760)):
            result = m.run_distcp_ssh.function.__wrapped__(**distcp_call(sample_discovery))
        return client, result['distcp_results'][0]

    def test_session_dropped_after_done_marker_completes_the_table(self, mock_ssh_hook, sample_discovery):
        client, row = self._run(
            mock_ssh_hook,
            sample_discovery,
            'Submitted application application_1_7\n'
            '===DISTCP_DONE=== exit=0 incremental=false bytes=10485760 files=5 '
            's3_files_before=0 s3_bytes_before=0 deadline_skipped=0\n'
            '=== Calculating S3 metrics AFTER distcp ===\n',
        )
        assert row['status'] == 'COMPLETED'
        assert row['s3_file_count_after'] == 5
        assert row['bytes_copied'] == 10485760
        client.get_transport.return_value.set_keepalive.assert_called()

    def test_session_dropped_mid_copy_with_failed_yarn_app_still_fails(self, mock_ssh_hook, sample_discovery):
        with (
            patch.object(m, '_wait_for_yarn_app', return_value='FAILED') as wait,
            pytest.raises(Exception, match='S3 copy failed for 1/1'),
        ):
            self._run(mock_ssh_hook, sample_discovery, 'Submitted application application_1_7\nmap 40% reduce 0%\n')
        assert wait.call_args.args[2] == 'application_1_7'

    def test_clean_exit_is_untouched(self, mock_ssh_hook, sample_discovery):
        with patch.object(m, '_recover_dropped_distcp') as recover:
            _, row = self._run(mock_ssh_hook, sample_discovery, '', exit_code=0)
        recover.assert_not_called()
        assert row['status'] == 'COMPLETED'
