"""migration_distcp_ignore_failures adds DistCp -i in DAG 1 and DAG 3, and is off by default."""

from unittest.mock import patch

import migration_dag_folder_copy as folder
import migration_dag_mapr_to_s3 as mapr
import pytest
from migrator_utils.migrations.shared import warn_ignored_distcp_failures

from .helpers import distcp_call


def _distcp_lines(client):
    """Only the `hadoop distcp` lines: the scripts also use `grep -i` elsewhere."""
    return [
        line
        for call in client.exec_command.call_args_list
        for line in call.args[0].splitlines()
        if 'hadoop distcp' in line
    ]


class TestConfig:

    def test_off_when_variable_is_absent(self, monkeypatch):
        monkeypatch.delenv('MIGRATION_DISTCP_IGNORE_FAILURES', raising=False)
        assert mapr.get_config()['distcp_ignore_failures'] is False

    @pytest.mark.parametrize('raw, expected', [
        ('true', True), ('TRUE', True), ('false', False), ('', False),
    ])
    def test_values(self, monkeypatch, raw, expected):
        monkeypatch.setenv('MIGRATION_DISTCP_IGNORE_FAILURES', raw)
        assert mapr.get_config()['distcp_ignore_failures'] is expected


class TestDag1Commands:

    @pytest.mark.parametrize('enabled', [False, True])
    @pytest.mark.parametrize('filtered, preserve_delete, jobs', [
        (False, True, 1),   # full table
        (True, True, 2),    # one job per partition
        (True, False, 1),   # partition path list
    ])
    def test_flag(self, mock_ssh_hook, sample_discovery, enabled, filtered, preserve_delete, jobs):
        _, client, _, _ = mock_ssh_hook
        sample_discovery['tables'][0]['partition_filter_active'] = filtered
        config = {
            **mapr.get_config(),
            'distcp_ignore_failures': enabled,
            'distcp_preserve_delete': preserve_delete,
        }

        with patch.object(mapr, 'get_config', return_value=config):
            mapr.run_distcp_ssh.function(**distcp_call(sample_discovery))

        lines = _distcp_lines(client)
        assert len(lines) == jobs
        assert all((' -i ' in line) is enabled for line in lines)


class TestDag3Command:

    @pytest.mark.parametrize('enabled', [False, True])
    def test_flag(self, mock_ssh_hook, sample_folder_config, enabled):
        _, client, _, _ = mock_ssh_hook
        config = {**folder.get_config(), 'distcp_ignore_failures': enabled}

        with patch.object(folder, 'get_config', return_value=config):
            folder.run_folder_distcp_ssh.function(folder_config=sample_folder_config)

        lines = _distcp_lines(client)
        assert len(lines) == 1
        assert (' -i ' in lines[0]) is enabled


class TestFailedFileCount:

    def test_sums_every_job(self):
        output = '\tFiles Failed=2\n\tFiles Copied=5\n\tFiles Failed=1,000\n'
        assert warn_ignored_distcp_failures(output, 'db.tbl') == 1002

    def test_zero_when_not_reported(self):
        assert warn_ignored_distcp_failures('Files Copied=5', 'db.tbl') == 0
