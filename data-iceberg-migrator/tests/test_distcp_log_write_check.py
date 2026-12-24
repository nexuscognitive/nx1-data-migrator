"""Functional tests for the DistCp log folder write check and the exact MapR ticket match.

The shell snippets run under bash with fake `hadoop` and `maprlogin` commands on PATH,
so the real command logic is exercised without a cluster.
"""
import subprocess

import migrator_utils.migrations.shared as m
import pytest


def _write_fake(tmp_path, name, body):
    path = tmp_path / name
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)


class TestDistcpLogWriteCheck:
    """The check creates and deletes a marker only when the service account's folder exists."""

    ROOT = '/tmp/logs'
    USER = 'repro_sa_a'
    RUN_ID = 'manual__2026-12-22T11:42:22+00:00'

    @classmethod
    def _run(cls, tmp_path, exists, create_ok, delete_ok):
        log = tmp_path / 'hadoop.log'
        _write_fake(tmp_path, 'hadoop', (
            f'echo "$@" >> {log}\n'
            'case "$1 $2" in\n'
            f'  "fs -test") [ "{int(exists)}" = 1 ] ;;\n'
            f'  "fs -touchz") [ "{int(create_ok)}" = 1 ] ;;\n'
            f'  "fs -rm") [ "{int(delete_ok)}" = 1 ] ;;\n'
            'esac\n'
            'exit $?'
        ))
        cmd = m._distcp_log_write_check_cmd(cls.ROOT, cls.USER, cls.RUN_ID)
        result = subprocess.run(
            ['bash', '-c', cmd], capture_output=True, text=True,
            env={'PATH': f'{tmp_path}:/usr/bin:/bin'},
        )
        calls = log.read_text().splitlines() if log.exists() else []
        return result, calls

    def test_missing_folder_is_skipped_without_writing(self, tmp_path):
        r, calls = self._run(tmp_path, exists=False, create_ok=True, delete_ok=True)
        assert r.returncode == 0
        assert r.stdout.startswith('DISTCP_WRITE_SKIP')
        assert not any('touchz' in c for c in calls)

    def test_create_and_delete_pass(self, tmp_path):
        r, calls = self._run(tmp_path, exists=True, create_ok=True, delete_ok=True)
        assert r.returncode == 0
        assert r.stdout.startswith('DISTCP_WRITE_OK')
        assert any(c.startswith('fs -touchz') for c in calls)
        assert any(c.startswith('fs -rm -skipTrash') for c in calls)

    def test_marker_name_is_sanitised_and_per_run(self, tmp_path):
        _, calls = self._run(tmp_path, exists=True, create_ok=True, delete_ok=True)
        touch = next(c for c in calls if c.startswith('fs -touchz'))
        assert touch.endswith(f'/tmp/logs/{self.USER}/.validate_manual__2026-12-22T11_42_22_00_00')

    def test_create_failure_fails_and_does_not_try_to_delete(self, tmp_path):
        r, calls = self._run(tmp_path, exists=True, create_ok=False, delete_ok=True)
        assert r.returncode == 1
        assert r.stdout.startswith('DISTCP_WRITE_FAIL')
        assert f'{self.USER} cannot create files' in r.stdout
        assert not any('-rm' in c for c in calls)

    def test_delete_failure_fails_and_names_the_leftover_marker(self, tmp_path):
        r, _ = self._run(tmp_path, exists=True, create_ok=True, delete_ok=False)
        assert r.returncode == 1
        assert 'could not delete it' in r.stdout
        assert '/.validate_manual__2026-12-22T11_42_22_00_00' in r.stdout

    def test_passes_under_errexit_and_pipefail(self, tmp_path):
        _write_fake(tmp_path, 'hadoop', 'exit 0')
        cmd = m._distcp_log_write_check_cmd(self.ROOT, self.USER, self.RUN_ID)
        r = subprocess.run(
            ['bash', '-e', '-o', 'pipefail', '-c', cmd], capture_output=True, text=True,
            env={'PATH': f'{tmp_path}:/usr/bin:/bin'},
        )
        assert r.returncode == 0
        assert r.stdout.startswith('DISTCP_WRITE_OK')


class TestMaprTicketExactMatch:
    """The ticket user must equal the expected user, not just appear in the output."""

    @staticmethod
    def _run(tmp_path, expected_user, maprlogin_out):
        _write_fake(tmp_path, 'maprlogin', f"printf '%s\\n' '{maprlogin_out}'")
        cmd = m._cluster_auth_check_cmd('mapr', expected_user)
        return subprocess.run(
            ['bash', '-c', cmd], capture_output=True, text=True,
            env={'PATH': f'{tmp_path}:/usr/bin:/bin'},
        )

    TICKET = 'CLUSTER: demo.cluster.com  user = repro_sa_a, valid = 2026-12-23 10:00:00 GMT'

    def test_exact_ticket_user_passes(self, tmp_path):
        r = self._run(tmp_path, 'repro_sa_a', self.TICKET)
        assert r.returncode == 0
        assert r.stdout.startswith('CLUSTER_AUTH_OK')

    @pytest.mark.parametrize('expected', ['repro_sa', 'repro', 'sa_a', 'root'])
    def test_a_substring_of_the_ticket_user_fails(self, tmp_path, expected):
        r = self._run(tmp_path, expected, self.TICKET)
        assert r.returncode == 1
        assert r.stdout.startswith('CLUSTER_AUTH_FAIL')
        assert "active ticket user: 'repro_sa_a'" in r.stdout

    def test_no_ticket_fails_and_says_none(self, tmp_path):
        r = self._run(tmp_path, 'repro_sa_a', '')
        assert r.returncode == 1
        assert "active ticket user: 'none'" in r.stdout
