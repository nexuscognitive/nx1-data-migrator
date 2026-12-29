"""DAG 1: S3 metrics scans, SSH-drop recovery and skip-existing partitions for DistCp."""

import shutil
import subprocess
import textwrap

import migration_dag_mapr_to_s3 as m
import pytest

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
