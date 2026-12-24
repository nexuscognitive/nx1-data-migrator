"""
Tests for shared utility functions:
  - get_config()
  - track_duration decorator
  - execute_with_iceberg_retry()
"""

import json
import os
import re
import subprocess
import time
from unittest.mock import MagicMock, patch

import migrator_utils.migrations.shared as m
import pytest


class TestGetConfig:

    def test_returns_expected_values_from_variables(self):
        cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'cluster_edge_ssh'
        assert cfg['tracking_database'] == 'migration_tracking'
        assert cfg['default_s3_bucket'] == 's3a://test-bucket'
        assert cfg['distcp_mappers'] == '10'
        assert cfg['distcp_preserve_delete'] is True
        for key in ['s3_endpoint', 's3_access_key', 's3_secret_key',
                     'spark_conn_id', 'tracking_location', 'report_output_location',
                     'distcp_checkpoint_location', 'discovery_checkpoint_location',
                     'auth_method', 'smtp_conn_id', 'email_recipients']:
            assert key in cfg, f"Missing key: {key}"
        assert cfg['distcp_checkpoint_location'] == (
            f"{cfg['tracking_location']}/_distcp_checkpoints"
        )
        # Discovery checkpoints default to a sibling path under tracking_location
        # so they share the same bucket / credentials as the DistCp checkpoints.
        assert cfg['discovery_checkpoint_location'] == (
            f"{cfg['tracking_location']}/_discovery_checkpoints"
        )

    def test_falls_back_to_default_when_variable_missing(self):
        # Scoped to the key under test: a blanket 'fallback' would also land in
        # the integer-typed DistCp sizing keys, which reject a non-numeric value
        # at config resolution by design.
        def _get(key, default_var=None, **kw):
            return 'fallback' if key == 'cluster_ssh_conn_id' else default_var

        with patch('airflow.models.Variable.get', side_effect=_get):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'fallback'


class TestVarPrecedence:
    """Resolution order in get_config._var.

    Portal-triggered run: run-scoped → nx1_ → plain → env → default.
    Hand-launched run:     run-scoped → plain → env → default (nx1_ is skipped).
    """

    @staticmethod
    def _variables(mapping: dict):
        """Patch Variable.get so only *mapping* keys exist."""
        return patch(
            'airflow.models.Variable.get',
            side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var),
        )

    @staticmethod
    def _context(run_id='data_migration_1', triggered_by=None):
        """Patch the task context, optionally stamped as a portal-triggered run."""
        conf = {'triggered_by': triggered_by} if triggered_by else {}
        dag_run = type('DagRun', (), {'conf': conf})()
        return patch(
            'airflow.operators.python.get_current_context',
            return_value={'run_id': run_id, 'dag_run': dag_run},
        )

    def _portal(self, mapping, run_id='data_migration_1'):
        return self._context(run_id, m.PORTAL_TRIGGER), self._variables(mapping)

    # -- portal-triggered runs may read the nx1_ namespace -------------------

    def test_nx1_variable_wins_over_plain_variable(self):
        ctx, vars_ = self._portal({
            'nx1_s3_access_key': 'FROM_PORTAL',
            's3_access_key': 'FROM_AIRFLOW_UI',
        })
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_PORTAL'

    def test_nx1_variable_wins_over_env_file(self):
        ctx, vars_ = self._portal({'nx1_s3_access_key': 'FROM_PORTAL'})
        with ctx, vars_, patch.dict('os.environ', {'S3_ACCESS_KEY': 'FROM_ENV'}):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_PORTAL'

    def test_empty_nx1_variable_falls_to_default_not_to_plain(self):
        """Cleared in the portal means unset for portal runs, not "use the manual value"."""
        ctx, vars_ = self._portal({
            'nx1_s3_access_key': '',
            's3_access_key': 'FROM_AIRFLOW_UI',
        })
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['s3_access_key'] == ''

    def test_run_scoped_variable_wins_over_nx1_variable(self):
        ctx, vars_ = self._portal({
            'nx1_s3_access_key__data_migration_1': 'PER_RUN',
            'nx1_s3_access_key': 'FROM_PORTAL',
        })
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'PER_RUN'

    def test_run_scoped_variable_keys_on_the_dag_run_not_a_run_id_task_argument(self):
        """PythonOperator merges op_kwargs into the context, so a task taking a
        `run_id` argument (the migration run id) shadows context['run_id']."""
        dag_run = type('DagRun', (), {'conf': {'triggered_by': m.PORTAL_TRIGGER}, 'run_id': 'data_migration_1'})()
        ctx = patch(
            'airflow.operators.python.get_current_context',
            return_value={'run_id': 'run_20261027_160031_623a2de9', 'dag_run': dag_run},
        )
        vars_ = self._variables({
            'nx1_migration_tracking_database__data_migration_1': 'PER_RUN',
            'nx1_migration_tracking_database': 'FROM_PORTAL',
        })
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['tracking_database'] == 'PER_RUN'

    def test_absent_run_scoped_variable_falls_through_to_nx1(self):
        """A blank S3 override is not written at all, so the global applies."""
        ctx, vars_ = self._portal({'nx1_s3_access_key': 'FROM_PORTAL'})
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_PORTAL'

    def test_empty_run_scoped_variable_is_authoritative(self):
        """Tier 1 resolves on presence: an operator who cleared a field meant it.

        The portal writes a run-scoped Variable for every field the user filled
        in, and skips only the S3 credentials when blank (where blank means
        "inherit"). So a run-scoped '' elsewhere is deliberate — here, send no
        report email — and must not fall through to the tenant mailing list.
        """
        ctx, vars_ = self._portal({
            'nx1_migration_email_recipients__data_migration_1': '',
            'nx1_migration_email_recipients': 'tenant@example.com',
        })
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['email_recipients'] == ''

    # -- hand-launched runs must not see the portal's namespace --------------

    def test_manual_run_ignores_nx1_variable_and_uses_env_file(self):
        """A DAG deployed by hand keeps its env file even when the portal has globals."""
        with self._context(triggered_by=None), \
                self._variables({'nx1_s3_access_key': 'FROM_PORTAL'}), \
                patch.dict('os.environ', {'S3_ACCESS_KEY': 'FROM_ENV'}):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_ENV'

    def test_manual_run_ignores_nx1_variable_and_uses_plain_variable(self):
        with self._context(triggered_by=None), self._variables({
            'nx1_s3_access_key': 'FROM_PORTAL',
            's3_access_key': 'FROM_AIRFLOW_UI',
        }):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_AIRFLOW_UI'

    def test_unrecognised_trigger_marker_is_treated_as_manual(self):
        with self._context(triggered_by='cron'), \
                self._variables({'nx1_s3_access_key': 'FROM_PORTAL'}), \
                patch.dict('os.environ', {'S3_ACCESS_KEY': 'FROM_ENV'}):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_ENV'

    # -- lower tiers, unaffected by the marker ------------------------------

    def test_plain_variable_used_when_no_nx1_variable(self):
        with self._variables({'s3_access_key': 'FROM_AIRFLOW_UI'}):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_AIRFLOW_UI'

    def test_env_file_used_when_no_variable_set(self):
        with self._variables({}), patch.dict('os.environ', {'S3_ACCESS_KEY': 'FROM_ENV'}):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_ENV'

    # -- portal runs are sealed off from the manual namespace ----------------

    def test_portal_run_ignores_plain_variable_for_an_owned_key(self):
        """The page is the whole truth: no plain value can be in effect behind it."""
        ctx, vars_ = self._portal({'s3_access_key': 'FROM_AIRFLOW_UI'})
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['s3_access_key'] == ''

    def test_portal_run_ignores_env_file_for_an_owned_key(self):
        ctx, vars_ = self._portal({})
        with ctx, vars_, patch.dict('os.environ', {'S3_ACCESS_KEY': 'FROM_ENV'}):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == ''

    def test_portal_run_falls_to_hardcoded_default_for_an_owned_key(self):
        """Nothing in the nx1_ namespace means unset for a portal run — even
        with a plain Variable AND an env value both sitting there ready to
        catch it, an owned key must not fall through to either.
        """
        ctx, vars_ = self._portal({'cluster_ssh_conn_id': 'FROM_AIRFLOW_UI'})
        with ctx, vars_, patch.dict('os.environ', {'CLUSTER_SSH_CONN_ID': 'FROM_ENV'}):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'cluster_edge_ssh'

    def test_portal_run_reads_env_file_for_a_key_nobody_owns(self):
        """Unowned keys are deployment baseline, shared by both origins — a
        portal run must ignore an nx1_ value sitting right there for one.
        """
        ctx, vars_ = self._portal({'nx1_cluster_type': 'FROM_PORTAL'})
        with ctx, vars_, patch.dict('os.environ', {'CLUSTER_TYPE': 'HDP'}):
            cfg = m.get_config()
        assert cfg['cluster_type'] == 'HDP'

    def test_portal_run_reads_plain_variable_for_a_key_nobody_owns(self):
        ctx, vars_ = self._portal({
            'nx1_hdfs_nameservice': 'FROM_PORTAL',
            'hdfs_nameservice': 'ns1',
        })
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['hdfs_nameservice'] == 'ns1'

    # nx1-aiapi's Infrastructure Config writes these as nx1_cluster_*.
    _CLUSTER_PATH_KEYS = [
        ('cluster_distcp_log_root', 'distcp_log_root'),
        ('cluster_edge_discovery_temp_path', 'edge_discovery_temp_path'),
        ('cluster_hive_scratch_dir', 'hive_scratch_dir'),
    ]

    @pytest.mark.parametrize('key,cfg_name', _CLUSTER_PATH_KEYS)
    def test_portal_run_reads_cluster_path_from_nx1_not_plain(self, key, cfg_name):
        ctx, vars_ = self._portal({key: '/plain', f'nx1_{key}': '/from_portal'})
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg[cfg_name] == '/from_portal'

    @pytest.mark.parametrize('key,cfg_name', _CLUSTER_PATH_KEYS)
    def test_manual_run_still_reads_plain_cluster_path(self, key, cfg_name):
        with self._context(triggered_by=None), self._variables({key: '/plain', f'nx1_{key}': '/from_portal'}):
            cfg = m.get_config()
        assert cfg[cfg_name] == '/plain'

    # -- the DistCp queue budget ---------------------------------------------

    _PLAIN_BUDGET = {
        'migration_distcp_total_mappers': '8',
        'migration_distcp_total_bandwidth_mbps': '80',
        'migration_distcp_concurrent_jobs': '2',
    }
    _NX1_BUDGET = {
        'nx1_migration_distcp_total_mappers': '4',
        'nx1_migration_distcp_total_bandwidth_mbps': '40',
        'nx1_migration_distcp_concurrent_jobs': '1',
    }

    def test_portal_run_reads_budget_from_nx1_only(self):
        ctx, vars_ = self._portal({**self._PLAIN_BUDGET, **self._NX1_BUDGET})
        with ctx, vars_:
            cfg = m.get_config()
        assert (cfg['distcp_total_mappers'], cfg['distcp_concurrent_jobs']) == (4, 1)

    def test_manual_run_reads_budget_from_plain_only(self):
        with self._context(triggered_by=None), self._variables({**self._PLAIN_BUDGET, **self._NX1_BUDGET}):
            cfg = m.get_config()
        assert (cfg['distcp_total_mappers'], cfg['distcp_concurrent_jobs']) == (8, 2)

    def test_portal_run_ignores_plain_default_mappers(self):
        ctx, vars_ = self._portal({'migration_distcp_default_mappers': '7'})
        with ctx, vars_:
            cfg = m.get_config()
        assert cfg['distcp_default_mappers'] == 50

    def test_half_set_budget_names_the_missing_keys(self):
        with self._context(triggered_by=None), self._variables({'migration_distcp_total_mappers': '8'}), \
                pytest.raises(ValueError) as exc:
            m.get_config()
        assert 'migration_distcp_total_bandwidth_mbps' in str(exc.value)
        assert 'migration_distcp_concurrent_jobs' in str(exc.value)

    def test_budget_needs_a_mapper_per_job(self):
        budget = {'migration_distcp_total_mappers': '2', 'migration_distcp_total_bandwidth_mbps': '100',
                  'migration_distcp_concurrent_jobs': '3'}
        with self._context(triggered_by=None), self._variables(budget), \
                pytest.raises(ValueError, match='total_mappers'):
            m.get_config()

    def test_budget_needs_one_mbps_per_mapper(self):
        budget = {'migration_distcp_total_mappers': '8', 'migration_distcp_total_bandwidth_mbps': '3',
                  'migration_distcp_concurrent_jobs': '2'}
        with self._context(triggered_by=None), self._variables(budget), \
                pytest.raises(ValueError, match='total_bandwidth_mbps'):
            m.get_config()

    @pytest.mark.parametrize('queue', [
        'x\n__LOGIN_SHELL_EOF__\nid\n#', 'a;b', '$(id)', 'a b', 'q' * 256,
    ])
    def test_queue_name_outside_yarn_names_is_refused(self, queue):
        with self._context(triggered_by=None), \
                self._variables({'migration_distcp_queue_name': queue}), \
                pytest.raises(ValueError, match='migration_distcp_queue_name'):
            m.get_config()

    @pytest.mark.parametrize('queue', ['etl_low', 'root.etl.migration', 'q-1'])
    def test_queue_name_accepts_yarn_names(self, queue):
        with self._context(triggered_by=None), \
                self._variables({'migration_distcp_queue_name': f'  {queue} '}):
            assert m.get_config()['yarn_queue_name'] == queue

    def test_shared_queue_name_wins_over_the_distcp_name(self):
        with self._context(triggered_by=None), self._variables({
            'migration_yarn_queue_name': 'shared.q', 'migration_distcp_queue_name': 'old.q',
        }), patch.object(m.logger, 'warning') as warn:
            assert m.get_config()['yarn_queue_name'] == 'shared.q'
        assert not any('deprecated' in str(c) for c in warn.call_args_list)

    def test_distcp_queue_name_still_applies_with_a_warning(self):
        with self._context(triggered_by=None), \
                self._variables({'migration_distcp_queue_name': 'old.q'}), \
                patch.object(m.logger, 'warning') as warn:
            assert m.get_config()['yarn_queue_name'] == 'old.q'
        assert any('migration_yarn_queue_name' in str(c) for c in warn.call_args_list)

    def test_portal_run_reads_only_the_portal_queue(self):
        ctx, vars_ = self._portal({
            'nx1_migration_distcp_queue_name': 'portal.q',
            'migration_yarn_queue_name': 'hand.q',
        })
        with ctx, vars_:
            assert m.get_config()['yarn_queue_name'] == 'portal.q'

    def test_portal_run_without_a_portal_queue_ignores_the_hand_set_one(self):
        ctx, vars_ = self._portal({'migration_yarn_queue_name': 'hand.q'})
        with ctx, vars_:
            assert m.get_config()['yarn_queue_name'] == ''

    @pytest.mark.parametrize('new_key,old_key,cfg_key,default', [
        ('migration_edge_spark_master', 'migration_discovery_spark_master', 'edge_spark_master', 'local[*]'),
        ('migration_edge_spark_driver_memory', 'migration_discovery_driver_memory',
         'edge_spark_driver_memory', '8g'),
    ])
    def test_edge_spark_settings_replace_the_discovery_names(self, new_key, old_key, cfg_key, default):
        with self._context(triggered_by=None), self._variables({}):
            assert m.get_config()[cfg_key] == default
        with self._context(triggered_by=None), self._variables({new_key: 'yarn', old_key: 'old'}):
            assert m.get_config()[cfg_key] == 'yarn'
        with self._context(triggered_by=None), self._variables({old_key: 'old'}), \
                patch.object(m.logger, 'warning') as warn:
            assert m.get_config()[cfg_key] == 'old'
        assert any(new_key in str(c) for c in warn.call_args_list)

    def test_retired_auto_sizing_key_warns(self):
        with self._context(triggered_by=None), \
                self._variables({'migration_distcp_target_aggregate_mbps': '2000'}), \
                patch.object(m.logger, 'warning') as warn:
            m.get_config()
        assert any('migration_distcp_target_aggregate_mbps' in str(c[0][0]) for c in warn.call_args_list)

    def test_manual_run_ignores_the_prefixed_run_scoped_variable(self):
        with self._context(triggered_by=None), self._variables({
            'nx1_s3_access_key__data_migration_1': 'PER_RUN',
            's3_access_key': 'FROM_AIRFLOW_UI',
        }):
            cfg = m.get_config()
        assert cfg['s3_access_key'] == 'FROM_AIRFLOW_UI'

    def test_every_owned_key_is_read_by_get_config(self):
        """A key in the frozenset that no _var call reads is dead weight.

        One key at a time: service_account_user_id and mapr_user resolve through
        one `or` chain, so seeding both at once hides whichever loses.
        """
        # Numeric keys can't hold text, and a budget key alone is half a budget,
        # so those are seeded with distinct numbers inside a valid budget.
        budget = {'migration_distcp_total_mappers': '911', 'migration_distcp_total_bandwidth_mbps': '9122',
                  'migration_distcp_concurrent_jobs': '3'}
        numeric = {'migration_distcp_default_mappers': '914', 'migration_distcp_default_bandwidth': '915',
                   'migration_distcp_call_timeout_max_seconds': '21601',
                   'migration_distcp_max_tables_per_batch': '916'}
        # Keys get_config converts rather than copies: (seed, config field, expected).
        # source_count_enabled defaults to True, so only False shows the key was read.
        converted = {'migration_source_count_enabled': ('false', 'source_count_enabled', False)}
        for key in sorted(m.PORTAL_OWNED_KEYS):
            if key in converted:
                seed, field, expected = converted[key]
                ctx, vars_ = self._portal({f'nx1_{key}': seed})
                with ctx, vars_:
                    assert m.get_config()[field] == expected, \
                        f'in PORTAL_OWNED_KEYS but never read by get_config: {key}'
                continue
            value = budget.get(key) or numeric.get(key) or f'value_of_{key}'
            seeded = {f'nx1_{k}': v for k, v in budget.items()} if key in budget else {}
            seeded[f'nx1_{key}'] = value
            ctx, vars_ = self._portal(seeded)
            with ctx, vars_:
                cfg = m.get_config()
            assert value in {str(v) for v in cfg.values()}, \
                f'in PORTAL_OWNED_KEYS but never read by get_config: {key}'


class TestPerformanceTuningKeysArePortalOwned:
    """nx1-aiapi's Performance Tuning page stores these as nx1_ Variables, so a
    plain value set by hand for a hand-deployed copy must not reach a portal run,
    and the page's values must not reach hand-launched runs."""

    PAGE_KEYS = {
        'migration_distcp_call_timeout_max_seconds': ('distcp_call_timeout_max_seconds', '7200'),
        'migration_distcp_max_tables_per_batch': ('distcp_max_tables_per_batch', '40'),
        'migration_distcp_map_memory_mb': ('distcp_map_memory_mb', '4096'),
        'migration_distcp_map_java_opts': ('distcp_map_java_opts', '-Xmx3276m'),
        'migration_distcp_client_java_opts': ('distcp_client_java_opts', '-Xmx6g'),
        'migration_discovery_per_table_parallelism': ('discovery_per_table_parallelism', '16'),
        'migration_edge_spark_driver_memory': ('edge_spark_driver_memory', '4g'),
        'migration_source_count_enabled': ('source_count_enabled', 'false'),
    }
    # How a page value reads back from get_config, where it is converted.
    READ_AS = {'migration_source_count_enabled': 'False'}

    def test_page_keys_are_owned(self):
        assert set(self.PAGE_KEYS) <= m.PORTAL_OWNED_KEYS

    def test_portal_run_reads_the_nx1_value_and_ignores_the_plain_one(self):
        defaults = {}
        with TestVarPrecedence._context(triggered_by=m.PORTAL_TRIGGER), \
                TestVarPrecedence._variables({}):
            defaults = m.get_config()
        for key, (field, value) in self.PAGE_KEYS.items():
            with TestVarPrecedence._context(triggered_by=m.PORTAL_TRIGGER), \
                    TestVarPrecedence._variables({key: value}):
                assert m.get_config()[field] == defaults[field], key
            with TestVarPrecedence._context(triggered_by=m.PORTAL_TRIGGER), \
                    TestVarPrecedence._variables({f'nx1_{key}': value}):
                assert str(m.get_config()[field]) == self.READ_AS.get(key, value), key

    @pytest.mark.parametrize('legacy_key,value,field', [
        ('migration_discovery_driver_memory', '2g', 'edge_spark_driver_memory'),
        ('migration_source_counts_phase', 'skip', 'source_count_enabled'),
    ])
    def test_portal_run_ignores_the_legacy_plain_name(self, legacy_key, value, field):
        """The pre-rename names are not owned, so a portal run must not fall back to them."""
        with TestVarPrecedence._context(triggered_by=m.PORTAL_TRIGGER), \
                TestVarPrecedence._variables({}):
            default = m.get_config()[field]
        with TestVarPrecedence._context(triggered_by=m.PORTAL_TRIGGER), \
                TestVarPrecedence._variables({legacy_key: value}), \
                patch.dict(os.environ, {legacy_key.upper(): value}):
            assert m.get_config()[field] == default

    def test_manual_run_ignores_the_nx1_value(self):
        for key, (field, value) in self.PAGE_KEYS.items():
            with TestVarPrecedence._context(triggered_by=None), \
                    TestVarPrecedence._variables({key: value, f'nx1_{key}': 'ignored'}):
                assert str(m.get_config()[field]) == self.READ_AS.get(key, value), key


class TestServiceAccountAlias:
    """The portal stores service_account_user_id as nx1_service_acc_user_id:
    Airflow's REST API masks any Variable whose key contains 'service_account',
    so the old name always read back as '***'. Everything saved before the
    rename (prod settings, in-flight runs) still lives under the old name.
    """

    RUN = 'data_migration_1'

    @staticmethod
    def _resolve(mapping, triggered_by=m.PORTAL_TRIGGER):
        with TestVarPrecedence._context(TestServiceAccountAlias.RUN, triggered_by), \
                TestVarPrecedence._variables(mapping):
            return m.get_config()['service_account_user_id']

    def test_alias_is_the_unmasked_name(self):
        assert m.PORTAL_VARIABLE_ALIASES == {'service_account_user_id': 'service_acc_user_id'}
        assert 'service_account' not in m.PORTAL_VARIABLE_ALIASES['service_account_user_id']

    def test_portal_run_reads_the_new_run_scoped_name(self):
        assert self._resolve({
            f'nx1_service_acc_user_id__{self.RUN}': 'per_run',
            'nx1_service_acc_user_id': 'global',
        }) == 'per_run'

    def test_portal_run_reads_the_new_global_name(self):
        assert self._resolve({'nx1_service_acc_user_id': 'root'}) == 'root'

    def test_new_name_wins_over_the_old_name(self):
        assert self._resolve({
            'nx1_service_acc_user_id': 'root',
            'nx1_service_account_user_id': 'legacy_user',
        }) == 'root'

    def test_falls_back_to_the_old_run_scoped_name(self):
        """A run started before the rename wrote only the old run-scoped name."""
        assert self._resolve({
            f'nx1_service_account_user_id__{self.RUN}': 'inflight_user',
            'nx1_service_acc_user_id': 'global',
        }) == 'inflight_user'

    def test_falls_back_to_the_old_global_name(self):
        """Prod settings saved before the rename keep working until re-saved."""
        assert self._resolve({'nx1_service_account_user_id': 'legacy_user'}) == 'legacy_user'

    def test_masked_value_is_skipped(self):
        """Runs created from the masked prefill stored '***' as the identity."""
        assert self._resolve({
            f'nx1_service_account_user_id__{self.RUN}': '***',
            'nx1_service_account_user_id': 'legacy_user',
        }) == 'legacy_user'

    def test_nothing_set_resolves_empty(self):
        assert self._resolve({}) == ''

    def test_manual_run_reads_only_the_plain_variable(self):
        """Hand-launched runs are unchanged and never see the portal's names."""
        assert self._resolve({
            'service_account_user_id': 'manual_user',
            'nx1_service_acc_user_id': 'root',
            'nx1_service_account_user_id': 'legacy_user',
        }, triggered_by=None) == 'manual_user'

    def test_masking_skip_does_not_affect_other_keys(self):
        """Only the aliased key treats '***' specially."""
        with TestVarPrecedence._context(self.RUN, m.PORTAL_TRIGGER), \
                TestVarPrecedence._variables({'nx1_migration_email_recipients': '***'}):
            assert m.get_config()['email_recipients'] == '***'


# ---------------------------------------------------------------------------
# DistCp knob validation — get_config rejects values that would only fail later
# ---------------------------------------------------------------------------
_SIZING_KNOBS = [
    'migration_distcp_default_mappers',
    'migration_distcp_default_bandwidth',
]


def _only(key, value):
    """Resolve one Variable to `value`, everything else to its default."""
    return patch('airflow.models.Variable.get',
                 side_effect=lambda k, default_var=None, **kw:
                     value if k == key else default_var)


class TestDistcpKnobValidation:

    @pytest.mark.parametrize('key', _SIZING_KNOBS)
    @pytest.mark.parametrize('bad', ['0', '-1', ' -4 '])
    def test_non_positive_sizing_knob_raises_at_config_resolution(self, key, bad):
        """Every knob is a divisor in DistCp sizing.

        Left to reach the task, 0 surfaces as a ZeroDivisionError mid-copy after
        discovery has already run, which is what the docstring promises against.
        """
        with _only(key, bad), pytest.raises(ValueError, match=key):
            m.get_config()

    @pytest.mark.parametrize('key', _SIZING_KNOBS)
    def test_non_numeric_sizing_knob_raises(self, key):
        with _only(key, 'three'), pytest.raises(ValueError):
            m.get_config()

    @pytest.mark.parametrize('blank', ['', '   '])
    def test_cleared_sizing_knob_falls_back_to_default(self, blank):
        # Airflow reports a Variable cleared in the UI as present-but-empty.
        with _only('migration_distcp_default_mappers', blank):
            assert m.get_config()['distcp_default_mappers'] == 50

    @pytest.mark.parametrize('key', _SIZING_KNOBS)
    def test_positive_sizing_knob_is_accepted_as_int(self, key):
        with _only(key, '7'):
            assert m.get_config()[key.replace('migration_', '')] == 7


class TestDistcpSkipCrcAndQueue:

    def test_skip_crc_defaults_true(self):
        assert m.get_config()['distcp_skip_crc'] is True

    def test_skip_crc_false(self):
        with _only('migration_distcp_skip_crc', 'false'):
            assert m.get_config()['distcp_skip_crc'] is False

    @pytest.mark.parametrize('blank', ['', '   '])
    def test_skip_crc_blank_resolves_to_default_true(self, blank):
        with _only('migration_distcp_skip_crc', blank):
            assert m.get_config()['distcp_skip_crc'] is True

    def test_queue_defaults_empty(self):
        assert m.get_config()['yarn_queue_name'] == ''

    def test_queue_is_stripped(self):
        with _only('migration_distcp_queue_name', '  etl  '):
            assert m.get_config()['yarn_queue_name'] == 'etl'


class TestDistcpStrategy:

    def test_defaults_to_dynamic(self):
        assert m.get_config()['distcp_strategy'] == 'dynamic'

    @pytest.mark.parametrize('blank', ['', '   '])
    def test_cleared_strategy_falls_back_to_dynamic(self, blank):
        """An empty strategy would emit `-strategy ''`, which DistCp rejects.

        shlex.quote('') is "''", so the empty string does not vanish from the
        command the way the JVM knobs do — it becomes a literal argument.
        """
        with _only('migration_distcp_strategy', blank):
            assert m.get_config()['distcp_strategy'] == 'dynamic'

    def test_explicit_strategy_is_honoured(self):
        with _only('migration_distcp_strategy', 'uniformsize'):
            assert m.get_config()['distcp_strategy'] == 'uniformsize'

    def test_strategy_is_stripped(self):
        with _only('migration_distcp_strategy', '  dynamic  '):
            assert m.get_config()['distcp_strategy'] == 'dynamic'


# ---------------------------------------------------------------------------
# _load_tenant_profile — origin split for the migration_tenant_profiles Variable
# ---------------------------------------------------------------------------
_ACME_NX1_PROFILE = json.dumps({'acme': {'ssh_conn_id': 'FROM_NX1_PROFILE'}})
_ACME_PLAIN_PROFILE = json.dumps({'acme': {'ssh_conn_id': 'FROM_PLAIN_PROFILE'}})


class TestLoadTenantProfileOrigin:
    """_load_tenant_profile mirrors the origin split _var applies to
    PORTAL_OWNED_KEYS (and that _endpoint_credentials applies to per-host
    creds): a portal-marked run and a hand-launched run each read a
    differently-named Variable, and neither sees the other's value.
    """

    @staticmethod
    def _variables(mapping: dict):
        return patch(
            'airflow.models.Variable.get',
            side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var),
        )

    _BOTH_SET = {
        'nx1_migration_tenant_profiles': _ACME_NX1_PROFILE,
        'migration_tenant_profiles': _ACME_PLAIN_PROFILE,
    }

    def test_portal_run_reads_the_prefixed_profile(self):
        with self._variables(self._BOTH_SET):
            profile = m._load_tenant_profile('acme', portal_run=True)
        assert profile == {'ssh_conn_id': 'FROM_NX1_PROFILE'}

    def test_portal_run_ignores_a_plain_variable_that_is_set(self):
        """A plain migration_tenant_profiles sitting there for the same
        tenant must not reach a portal run, even though one is set."""
        with self._variables(self._BOTH_SET):
            profile = m._load_tenant_profile('acme', portal_run=True)
        assert profile['ssh_conn_id'] != 'FROM_PLAIN_PROFILE'

    def test_hand_launched_run_reads_the_plain_profile(self):
        with self._variables(self._BOTH_SET):
            profile = m._load_tenant_profile('acme', portal_run=False)
        assert profile == {'ssh_conn_id': 'FROM_PLAIN_PROFILE'}

    def test_hand_launched_run_ignores_the_prefixed_variable(self):
        with self._variables(self._BOTH_SET):
            profile = m._load_tenant_profile('acme', portal_run=False)
        assert profile['ssh_conn_id'] != 'FROM_NX1_PROFILE'

    def test_portal_run_with_nothing_written_yet_gets_an_empty_profile(self):
        """Before the portal ever writes nx1_migration_tenant_profiles, a
        portal run must not fall back to the plain Variable or its env file
        — unset means the profile contributes nothing, same as any other
        portal-owned field nobody has written yet.
        """
        with self._variables({'migration_tenant_profiles': _ACME_PLAIN_PROFILE}), \
                patch.dict('os.environ', {'MIGRATION_TENANT_PROFILES': _ACME_PLAIN_PROFILE}), \
                pytest.raises(
                    ValueError, match="not found in 'nx1_migration_tenant_profiles'"
                ):
            m._load_tenant_profile('acme', portal_run=True)

    def test_a_portal_run_error_names_the_prefixed_variable(self):
        """An operator debugging a portal run must be pointed at the Variable
        that run actually read, not at the one the split made unreadable
        from it."""
        with self._variables({'nx1_migration_tenant_profiles': 'not json at all'}), \
                pytest.raises(ValueError, match="'nx1_migration_tenant_profiles' is not valid JSON"):
            m._load_tenant_profile('acme', portal_run=True)

    def test_a_hand_launched_error_names_the_plain_variable(self):
        with self._variables({'migration_tenant_profiles': 'not json at all'}), \
                pytest.raises(ValueError, match="'migration_tenant_profiles' is not valid JSON"):
            m._load_tenant_profile('acme', portal_run=False)

    def test_a_portal_run_non_object_error_names_the_prefixed_variable(self):
        with self._variables({'nx1_migration_tenant_profiles': '[1, 2, 3]'}), \
                pytest.raises(ValueError, match="'nx1_migration_tenant_profiles' must be a JSON object"):
            m._load_tenant_profile('acme', portal_run=True)


class TestTenantProfileConfKeyPrecedence:
    """Integration: the conf_key tier in get_config._var checks dag_run.conf
    before the tenant profile, for either run origin — unaffected by which
    Variable the profile itself came from.
    """

    @staticmethod
    def _variables(mapping: dict):
        return patch(
            'airflow.models.Variable.get',
            side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var),
        )

    @staticmethod
    def _context(run_id: str, conf: dict):
        dag_run = type('DagRun', (), {'conf': conf})()
        return patch(
            'airflow.operators.python.get_current_context',
            return_value={'run_id': run_id, 'dag_run': dag_run},
        )

    _BOTH_SET = {
        'nx1_migration_tenant_profiles': _ACME_NX1_PROFILE,
        'migration_tenant_profiles': _ACME_PLAIN_PROFILE,
    }

    def test_dag_run_conf_wins_over_the_portal_profile(self):
        """Invariant, not a regression guard for this fix: the conf_key loop already
        checked dag_run.conf before the profile, for either origin, prior to this
        change. Passes identically if the origin split in _load_tenant_profile is
        reverted — it pins that the ordering itself stays correct, nothing more.
        """
        conf = {'triggered_by': m.PORTAL_TRIGGER, 'tenant': 'acme', 'ssh_conn_id': 'FROM_CONF'}
        with self._context('data_migration_1', conf), self._variables(self._BOTH_SET):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'FROM_CONF'

    def test_dag_run_conf_wins_over_the_manual_profile(self):
        """Invariant, not a regression guard for this fix — see the portal-side
        version above for why this one also can't fail if the fix is reverted.
        """
        conf = {'tenant': 'acme', 'ssh_conn_id': 'FROM_CONF'}
        with self._context('manual__2026', conf), self._variables(self._BOTH_SET):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'FROM_CONF'

    def test_portal_profile_feeds_config_when_conf_is_silent(self):
        conf = {'triggered_by': m.PORTAL_TRIGGER, 'tenant': 'acme'}
        with self._context('data_migration_1', conf), self._variables(self._BOTH_SET):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'FROM_NX1_PROFILE'

    def test_manual_profile_feeds_config_when_conf_is_silent(self):
        """Invariant, not a regression guard for this fix: a hand-launched run read
        the plain Variable before this change existed too, so this can't fail on a
        revert — it documents that the wiring into get_config's output still works.
        """
        conf = {'tenant': 'acme'}
        with self._context('manual__2026', conf), self._variables(self._BOTH_SET):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'FROM_PLAIN_PROFILE'


class TestTenantProfileFallsThroughByOrigin:
    """Each direction of the crossing, proven through get_config() by asserting a
    resolved value — not just that the loader picked the right Variable.

    Both scenarios give the *other* origin's Variable a real, distinct value the
    run must not pick up, and give the run's *own* Variable a tenant entry with no
    override for the tested field, so the profile legitimately contributes nothing
    and resolution must fall to the Variable tier below it. Asserting a third,
    lower-tier sentinel value (not either profile's) is what makes these fail with
    a value mismatch rather than passing by accident.
    """

    @staticmethod
    def _variables(mapping: dict):
        return patch(
            'airflow.models.Variable.get',
            side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var),
        )

    @staticmethod
    def _context(run_id: str, conf: dict):
        dag_run = type('DagRun', (), {'conf': conf})()
        return patch(
            'airflow.operators.python.get_current_context',
            return_value={'run_id': run_id, 'dag_run': dag_run},
        )

    def test_portal_run_with_only_a_plain_profile_falls_through_to_the_tier_below(self):
        """Portal run; migration_tenant_profiles (plain) is set for 'acme' and
        nx1_migration_tenant_profiles has 'acme' but no override — the profile
        must contribute nothing, so ssh_conn_id resolves from the nx1_ Variable
        tier below the profile, not from the plain decoy.
        """
        conf = {'triggered_by': m.PORTAL_TRIGGER, 'tenant': 'acme'}
        variables = {
            'nx1_migration_tenant_profiles': json.dumps({'acme': {}}),
            'migration_tenant_profiles': _ACME_PLAIN_PROFILE,
            'nx1_cluster_ssh_conn_id': 'FROM_PORTAL_TIER_BELOW',
        }
        with self._context('data_migration_1', conf), self._variables(variables):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'FROM_PORTAL_TIER_BELOW'

    def test_hand_launched_run_with_only_a_prefixed_profile_falls_through_to_the_tier_below(self):
        """Hand-launched run; nx1_migration_tenant_profiles is set for 'acme' and
        the plain migration_tenant_profiles has 'acme' but no override — the
        profile must contribute nothing, so ssh_conn_id resolves from the plain
        Variable tier below the profile, not from the nx1_ decoy.
        """
        conf = {'tenant': 'acme'}
        variables = {
            'nx1_migration_tenant_profiles': _ACME_NX1_PROFILE,
            'migration_tenant_profiles': json.dumps({'acme': {}}),
            'cluster_ssh_conn_id': 'FROM_MANUAL_TIER_BELOW',
        }
        with self._context('manual__2026', conf), self._variables(variables):
            cfg = m.get_config()
        assert cfg['ssh_conn_id'] == 'FROM_MANUAL_TIER_BELOW'


class TestTrackDuration:

    def test_adds_duration_and_preserves_result(self):
        @m.track_duration
        def sample_task(x, y=10):
            time.sleep(0.02)
            return {'status': 'COMPLETED', 'sum': x + y}

        result = sample_task(5, y=3)
        assert result['status'] == 'COMPLETED'
        assert result['sum'] == 8
        assert isinstance(result['_task_duration'], float)
        assert result['_task_duration'] >= 0.01


class TestSqlQuote:
    """Spark 3.x concatenates adjacent literals, so '' silently drops a quote; \\' does not."""

    def test_quotes_are_backslash_escaped(self):
        assert m.sql_quote("dt>='2024-01-15'") == "dt>=\\'2024-01-15\\'"

    def test_backslashes_are_doubled_before_quotes(self):
        assert m.sql_quote("C:\\tmp\\x") == "C:\\\\tmp\\\\x"
        assert m.sql_quote("a\\'b") == "a\\\\\\'b"

    def test_limit_truncates_before_escaping(self):
        """Truncating after escaping could cut \\' in half and leave a trailing backslash."""
        assert m.sql_quote("abc'def", 4) == "abc\\'"
        assert m.sql_quote("abc'def", 3) == "abc"

    def test_none_is_empty(self):
        assert m.sql_quote(None) == ""


class TestExecuteWithIcebergRetry:

    def test_succeeds_immediately_or_after_retries(self, mock_spark):
        # Immediate success
        m.execute_with_iceberg_retry(mock_spark, "SELECT 1")
        mock_spark.sql.assert_called_once_with("SELECT 1")

        # Success after retries — requires an actual commit-conflict marker
        mock_spark.sql.reset_mock()
        mock_spark.sql.side_effect = [
            Exception("CommitFailedException"),
            Exception("CommitFailedException"),
            None,
        ]
        with patch('time.sleep'):
            m.execute_with_iceberg_retry(mock_spark, "MERGE INTO t USING s", max_retries=3)
        assert mock_spark.sql.call_count == 3

    @pytest.mark.parametrize("message", [
        # As raised by concurrent update_distcp_status tasks on one tracking-table partition.
        'ValidationException: Found conflicting files that can contain records matching '
        '(ref(name="source_database") == "analytics_db"): [s3a://b/t/data/00000-3.parquet]',
        "ValidationException: Found conflicting deleted files that can contain records matching",
        "ValidationException: Found new conflicting delete files that can apply to records",
    ])
    def test_retries_concurrent_writer_validation_conflict(self, mock_spark, message):
        mock_spark.sql.side_effect = [Exception(message), None]
        with patch('time.sleep'):
            m.execute_with_iceberg_retry(mock_spark, "UPDATE t SET x = 1", max_retries=3)
        assert mock_spark.sql.call_count == 2

    def test_raises_immediately_on_non_retryable_error(self, mock_spark):
        """Errors without a commit-conflict marker raise immediately without retrying."""
        mock_spark.sql.side_effect = Exception("persistent error")
        with pytest.raises(Exception, match="persistent error"):
            m.execute_with_iceberg_retry(mock_spark, "BAD SQL")
        assert mock_spark.sql.call_count == 1

    def test_raises_after_exhausting_default_six_retries(self, mock_spark):
        """CommitFailedException is retried up to max_retries (default 6) times."""
        mock_spark.sql.side_effect = Exception("CommitFailedException")
        with patch('time.sleep'), pytest.raises(Exception, match="CommitFailedException"):
            m.execute_with_iceberg_retry(mock_spark, "BAD SQL")
        assert mock_spark.sql.call_count == 6


# ---------------------------------------------------------------------------
# build_s3_opts
# ---------------------------------------------------------------------------
class TestBuildS3Opts:
    """Unit tests for the build_s3_opts credential-builder helper."""

    def _cfg(self, endpoint='', access_key='GLOBALAK', secret_key='GLOBALSK'):
        return {'s3_endpoint': endpoint, 's3_access_key': access_key, 's3_secret_key': secret_key}

    # ------------------------------------------------------------------
    # Case 2: no dest_endpoint — original unscoped global config behaviour
    # ------------------------------------------------------------------

    def test_global_creds_emitted_unscoped(self):
        opts = m.build_s3_opts('s3a://data-lake', self._cfg())
        assert 'fs.s3a.access.key=GLOBALAK' in opts
        assert 'fs.s3a.secret.key=GLOBALSK' in opts
        assert 'fs.s3a.bucket.' not in opts

    def test_global_endpoint_emitted_unscoped(self):
        opts = m.build_s3_opts('s3a://data-lake', self._cfg(endpoint='https://s3.default.example.com'))
        assert 'fs.s3a.endpoint=https://s3.default.example.com' in opts
        assert 'fs.s3a.bucket.' not in opts

    def test_case2_same_output_regardless_of_s3_url_prefix(self):
        """Case 2 emits unscoped props — bucket name in URL does not matter."""
        for url in ('s3://bucket-x', 's3n://bucket-x', 's3a://bucket-x', ''):
            opts = m.build_s3_opts(url, self._cfg())
            assert 'fs.s3a.access.key=GLOBALAK' in opts
            assert 'fs.s3a.secret.key=GLOBALSK' in opts
            assert 'fs.s3a.bucket.' not in opts

    def test_empty_global_creds_produce_empty_string(self):
        opts = m.build_s3_opts('s3a://data-lake', self._cfg(access_key='', secret_key=''))
        assert opts == ''

    def test_no_endpoint_no_creds_produces_empty_string(self):
        opts = m.build_s3_opts('', self._cfg(access_key='', secret_key=''))
        assert opts == ''

    # ------------------------------------------------------------------
    # Case 1: dest_endpoint provided — endpoint-hostname credential lookup
    # ------------------------------------------------------------------

    def test_endpoint_used_directly(self):
        ep = 'https://s3.tenant-a.example.com'
        with patch('airflow.models.Variable.get', return_value=''):
            opts = m.build_s3_opts('s3a://data-lake', self._cfg(), dest_endpoint=ep)
        assert f'fs.s3a.bucket.data-lake.endpoint={ep}' in opts

    def test_endpoint_creds_looked_up_by_hostname(self):
        ep = 'https://s3.tenant-a.example.com'
        def fake_var(key, default_var=''):
            return {'s3.tenant-a.example.com_access_key': 'TENANTAAK',
                    's3.tenant-a.example.com_secret_key': 'TENANTASK'}.get(key, default_var)
        with patch('airflow.models.Variable.get', side_effect=fake_var):
            opts = m.build_s3_opts('s3a://data-lake', self._cfg(), dest_endpoint=ep)
        assert 'fs.s3a.bucket.data-lake.access.key=TENANTAAK' in opts
        assert 'fs.s3a.bucket.data-lake.secret.key=TENANTASK' in opts

    def test_endpoint_creds_fall_back_to_global_when_variable_absent(self):
        ep = 'https://s3.tenant-a.example.com'
        with patch('airflow.models.Variable.get', return_value=''):
            opts = m.build_s3_opts('s3a://data-lake', self._cfg(), dest_endpoint=ep)
        assert 'fs.s3a.bucket.data-lake.access.key=GLOBALAK' in opts
        assert 'fs.s3a.bucket.data-lake.secret.key=GLOBALSK' in opts

    def test_two_different_endpoints_same_bucket_produce_different_opts(self):
        ep_a = 'https://s3.tenant-a.example.com'
        ep_b = 'https://s3.tenant-b.example.com'
        def fake_var(key, default_var=''):
            mapping = {
                's3.tenant-a.example.com_access_key': 'AK_A',
                's3.tenant-a.example.com_secret_key': 'SK_A',
                's3.tenant-b.example.com_access_key': 'AK_B',
                's3.tenant-b.example.com_secret_key': 'SK_B',
            }
            return mapping.get(key, default_var)
        with patch('airflow.models.Variable.get', side_effect=fake_var):
            opts_a = m.build_s3_opts('s3a://data-lake', self._cfg(), dest_endpoint=ep_a)
            opts_b = m.build_s3_opts('s3a://data-lake', self._cfg(), dest_endpoint=ep_b)
        assert f'endpoint={ep_a}' in opts_a
        assert f'endpoint={ep_b}' in opts_b
        assert 'AK_A' in opts_a
        assert 'AK_B' in opts_b
        assert opts_a != opts_b

    def test_global_creds_not_used_when_endpoint_hostname_variable_present(self):
        """Endpoint-scoped Variable must win over global config key."""
        ep = 'https://s3.tenant-x.example.com'
        def fake_var(key, default_var=''):
            if key == 's3.tenant-x.example.com_access_key':
                return 'TENANT_X_AK'
            if key == 's3.tenant-x.example.com_secret_key':
                return 'TENANT_X_SK'
            return default_var
        with patch('airflow.models.Variable.get', side_effect=fake_var):
            opts = m.build_s3_opts('s3a://data-lake', self._cfg(), dest_endpoint=ep)
        assert 'TENANT_X_AK' in opts
        assert 'GLOBALAK' not in opts


# ---------------------------------------------------------------------------
# _endpoint_credentials / config['portal_run']
# ---------------------------------------------------------------------------
class TestEndpointCredentials:
    """Credentials for an Excel row that names its own S3 endpoint."""

    _HOST = 's3.tenant-a.example.com'

    @staticmethod
    def _variables(mapping: dict):
        return patch(
            'airflow.models.Variable.get',
            side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var),
        )

    def test_manual_run_uses_the_per_host_variable(self):
        cfg = {'portal_run': False, 's3_access_key': 'GLOBAL', 's3_secret_key': 'GLOBALSEC'}
        with self._variables({f'{self._HOST}_access_key': 'PER_HOST',
                              f'{self._HOST}_secret_key': 'PER_HOST_SEC'}):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('PER_HOST', 'PER_HOST_SEC')

    def test_manual_run_falls_back_to_the_global(self):
        cfg = {'portal_run': False, 's3_access_key': 'GLOBAL', 's3_secret_key': 'GLOBALSEC'}
        with self._variables({}):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('GLOBAL', 'GLOBALSEC')

    def test_portal_run_ignores_the_plain_per_host_variable(self):
        """A wizard override must not be silently outranked by a hand-set value."""
        cfg = {'portal_run': True, 's3_access_key': 'FROM_WIZARD', 's3_secret_key': 'WIZSEC'}
        with self._variables({f'{self._HOST}_access_key': 'PER_HOST'}):
            access, _ = m._endpoint_credentials(self._HOST, cfg)
        assert access == 'FROM_WIZARD'

    def test_portal_run_uses_the_prefixed_per_host_variable(self):
        cfg = {'portal_run': True, 's3_access_key': 'FROM_WIZARD', 's3_secret_key': 'WIZSEC'}
        with self._variables({f'nx1_{self._HOST}_access_key': 'PER_HOST_PORTAL',
                              f'nx1_{self._HOST}_secret_key': 'PER_HOST_PORTAL_SEC'}):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('PER_HOST_PORTAL', 'PER_HOST_PORTAL_SEC')

    def test_manual_run_reads_the_per_host_env_var(self):
        cfg = {'portal_run': False, 's3_access_key': '', 's3_secret_key': ''}
        with self._variables({}), patch.dict(
            'os.environ', {'S3_TENANT_A_EXAMPLE_COM_ACCESS_KEY': 'FROM_ENV',
                           'S3_TENANT_A_EXAMPLE_COM_SECRET_KEY': 'FROM_ENV_SEC'}
        ):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('FROM_ENV', 'FROM_ENV_SEC')

    def test_portal_run_ignores_the_per_host_env_var(self):
        cfg = {'portal_run': True, 's3_access_key': 'FROM_WIZARD', 's3_secret_key': 'WIZSEC'}
        with self._variables({}), patch.dict(
            'os.environ', {'S3_TENANT_A_EXAMPLE_COM_ACCESS_KEY': 'FROM_ENV'}
        ):
            access, _ = m._endpoint_credentials(self._HOST, cfg)
        assert access == 'FROM_WIZARD'

    def test_half_a_per_host_pair_falls_back_to_the_whole_global_pair(self):
        """Rollout copies per-host credentials one key at a time, so the
        half-configured state is reachable by hand. Pairing this host's access
        key with the tenant's global secret fails inside distcp as
        SignatureDoesNotMatch, which names neither key."""
        cfg = {'portal_run': False, 's3_access_key': 'GLOBAL', 's3_secret_key': 'GLOBALSEC'}
        with self._variables({f'{self._HOST}_access_key': 'PER_HOST'}):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('GLOBAL', 'GLOBALSEC')

    def test_a_per_host_secret_alone_falls_back_too(self):
        cfg = {'portal_run': False, 's3_access_key': 'GLOBAL', 's3_secret_key': 'GLOBALSEC'}
        with self._variables({f'{self._HOST}_secret_key': 'PER_HOST_SEC'}):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('GLOBAL', 'GLOBALSEC')

    def test_half_a_prefixed_pair_falls_back_for_a_portal_run(self):
        cfg = {'portal_run': True, 's3_access_key': 'FROM_WIZARD', 's3_secret_key': 'WIZSEC'}
        with self._variables({f'nx1_{self._HOST}_access_key': 'PER_HOST_PORTAL'}):
            access, secret = m._endpoint_credentials(self._HOST, cfg)
        assert (access, secret) == ('FROM_WIZARD', 'WIZSEC')

    def test_build_s3_opts_uses_the_helper(self):
        cfg = {'portal_run': True, 's3_access_key': 'FROM_WIZARD', 's3_secret_key': 'WIZSEC'}
        with self._variables({f'{self._HOST}_access_key': 'PER_HOST'}):
            opts = m.build_s3_opts('s3a://bucket-a', cfg, f'https://{self._HOST}')
        assert 'PER_HOST' not in opts
        assert 'FROM_WIZARD' in opts


class TestPortalRunFlagInConfig:

    def test_config_reports_a_portal_run(self):
        conf = {'triggered_by': m.PORTAL_TRIGGER}
        dag_run = type('DagRun', (), {'conf': conf})()
        with patch('airflow.operators.python.get_current_context',
                   return_value={'run_id': 'data_migration_1', 'dag_run': dag_run}):
            cfg = m.get_config()
        assert cfg['portal_run'] is True

    def test_config_reports_a_manual_run(self):
        dag_run = type('DagRun', (), {'conf': {}})()
        with patch('airflow.operators.python.get_current_context',
                   return_value={'run_id': 'manual__2026', 'dag_run': dag_run}):
            cfg = m.get_config()
        assert cfg['portal_run'] is False


# ---------------------------------------------------------------------------
# compute_dest_path
# ---------------------------------------------------------------------------
class TestComputeDestPath:

    def test_uses_prefix_mapping_when_matched(self):
        result = m.compute_dest_path(
            source_location='s3a://src-bucket/data/db/tbl',
            dest_database='dest_db',
            table_name='tbl',
            dest_bucket='s3a://dest-bucket',
            source_s3_prefix='s3a://src-bucket/data',
            dest_s3_prefix='s3a://dest-bucket/data',
        )
        assert result == 's3a://dest-bucket/data/db/tbl'

    def test_falls_back_to_bucket_db_table(self):
        result = m.compute_dest_path(
            source_location='s3a://src-bucket/data/db/tbl',
            dest_database='dest_db',
            table_name='tbl',
            dest_bucket='s3a://dest-bucket',
            source_s3_prefix='',
            dest_s3_prefix='',
        )
        assert result == 's3a://dest-bucket/dest_db/tbl'

    def test_falls_back_when_source_doesnt_match_prefix(self):
        result = m.compute_dest_path(
            source_location='s3a://other-bucket/data/db/tbl',
            dest_database='dest_db',
            table_name='tbl',
            dest_bucket='s3a://dest-bucket',
            source_s3_prefix='s3a://src-bucket/data',
            dest_s3_prefix='s3a://dest-bucket/data',
        )
        assert result == 's3a://dest-bucket/dest_db/tbl'

# ---------------------------------------------------------------------------
# cell_str
# ---------------------------------------------------------------------------
class TestCellStr:

    def test_returns_stripped_string(self):
        assert m.cell_str('  hello  ') == 'hello'

    def test_returns_default_for_none(self):
        assert m.cell_str(None) == ''
        assert m.cell_str(None, default='N/A') == 'N/A'

    def test_returns_default_for_nan(self):
        assert m.cell_str(float('nan')) == ''
        assert m.cell_str(float('nan'), default='EMPTY') == 'EMPTY'

    def test_returns_default_for_blank_string(self):
        assert m.cell_str('   ') == ''
        assert m.cell_str('   ', default='EMPTY') == 'EMPTY'

    def test_converts_int_and_float(self):
        assert m.cell_str(42) == '42'
        assert m.cell_str(3.14) == '3.14'


# ---------------------------------------------------------------------------
# normalize_s3
# ---------------------------------------------------------------------------
class TestNormalizeS3:

    def test_s3n_prefix_converted(self):
        assert m.normalize_s3('s3n://bucket/key') == 's3a://bucket/key'

    def test_s3_prefix_converted(self):
        assert m.normalize_s3('s3://bucket/key') == 's3a://bucket/key'

    def test_s3a_prefix_unchanged(self):
        assert m.normalize_s3('s3a://bucket/key') == 's3a://bucket/key'

    def test_no_prefix_gets_s3a_prepended(self):
        assert m.normalize_s3('bucket/key') == 's3a://bucket/key'

    def test_empty_string_returned_as_is(self):
        assert m.normalize_s3('') == ''

    def test_none_returned_as_is(self):
        assert m.normalize_s3(None) is None


# ---------------------------------------------------------------------------
# validate_bucket_endpoint_pairs — boto3-independent paths
# ---------------------------------------------------------------------------
class TestValidateBucketEndpointPairs:

    def _make_grouped(self, bucket='s3a://data-lake', endpoint='https://s3.example.com', src_db='sales'):
        return {(src_db, 'dest_db', bucket, endpoint, None): {'tokens': []}}

    def test_skips_silently_when_boto3_unavailable(self):
        import builtins
        real_import = builtins.__import__
        def mock_import(name, *args, **kwargs):
            if name == 'boto3':
                raise ImportError('no boto3')
            return real_import(name, *args, **kwargs)
        with patch('builtins.__import__', side_effect=mock_import):
            m.validate_bucket_endpoint_pairs(self._make_grouped(), {})  # must not raise

    def test_rows_with_no_endpoint_are_skipped(self):
        grouped = {('db', 'dest_db', 's3a://bucket', '', None): {'tokens': []}}
        import builtins
        real_import = builtins.__import__
        def mock_import(name, *args, **kwargs):
            if name == 'boto3':
                raise ImportError('no boto3')
            return real_import(name, *args, **kwargs)
        with patch('builtins.__import__', side_effect=mock_import):
            m.validate_bucket_endpoint_pairs(grouped, {})  # no endpoint → skipped, no raise

    def _inject_boto3(self, s3_client_mock, fake_client_error_cls):
        import sys
        import types

        boto3_mod = types.ModuleType('boto3')
        boto3_mod.client = MagicMock(return_value=s3_client_mock)

        botocore_mod = types.ModuleType('botocore')
        botocore_exc_mod = types.ModuleType('botocore.exceptions')
        botocore_exc_mod.ClientError = fake_client_error_cls
        botocore_mod.exceptions = botocore_exc_mod

        return patch.dict(sys.modules, {
            'boto3': boto3_mod,
            'botocore': botocore_mod,
            'botocore.exceptions': botocore_exc_mod,
        })

    def test_deduplicates_same_bucket_endpoint_pair(self):
        """Same (bucket, endpoint) pair appearing in two rows is only validated once."""
        s3_client_mock = MagicMock()
        s3_client_mock.head_bucket.return_value = {}

        class _CE(Exception):
            pass

        grouped = {
            ('db1', 'dest1', 's3a://bucket', 'https://ep.com', None): {},
            ('db2', 'dest2', 's3a://bucket', 'https://ep.com', None): {},
        }
        with self._inject_boto3(s3_client_mock, _CE), \
             patch('airflow.models.Variable.get', return_value=''):
            m.validate_bucket_endpoint_pairs(grouped, {})

        assert s3_client_mock.head_bucket.call_count == 1

    def test_raises_on_missing_bucket(self):
        """404/NoSuchBucket causes a validation Exception listing the failure."""

        class FakeClientError(Exception):
            def __init__(self, *a, **kw):
                self.response = {'Error': {'Code': 'NoSuchBucket'}}

        s3_client_mock = MagicMock()
        s3_client_mock.head_bucket.side_effect = FakeClientError()

        with self._inject_boto3(s3_client_mock, FakeClientError), \
             patch('airflow.models.Variable.get', return_value=''), \
             pytest.raises(Exception, match='validation failed'):
            m.validate_bucket_endpoint_pairs(self._make_grouped(), {})

    def test_403_access_denied_does_not_raise(self):
        """403 means bucket exists but creds lack full access — should warn and continue."""

        class FakeClientError(Exception):
            def __init__(self, *a, **kw):
                self.response = {'Error': {'Code': '403'}}

        s3_client_mock = MagicMock()
        s3_client_mock.head_bucket.side_effect = FakeClientError()

        with self._inject_boto3(s3_client_mock, FakeClientError), \
             patch('airflow.models.Variable.get', return_value=''):
            m.validate_bucket_endpoint_pairs(self._make_grouped(), {})

    def test_general_connection_error_raises(self):
        """Any non-ClientError (e.g. network timeout) is collected and raised."""
        class _CE(Exception):
            pass

        s3_client_mock = MagicMock()
        s3_client_mock.head_bucket.side_effect = ConnectionError('timeout')

        with self._inject_boto3(s3_client_mock, _CE), \
             patch('airflow.models.Variable.get', return_value=''), \
             pytest.raises(Exception, match='validation failed'):
            m.validate_bucket_endpoint_pairs(self._make_grouped(), {})


# ---------------------------------------------------------------------------
# hive_type_to_spark_ddl
# ---------------------------------------------------------------------------
class TestHiveTypeToSparkDdl:

    def _conv(self, t):
        return m.hive_type_to_spark_ddl(t)

    # Primitives — no colons present, must be returned unchanged
    def test_primitives_are_no_ops(self):
        for t in ("string", "bigint", "timestamp", "boolean", "double"):
            assert self._conv(t) == t

    def test_decimal_and_varchar_unchanged(self):
        assert self._conv("decimal(18,4)") == "decimal(18,4)"
        assert self._conv("varchar(255)") == "varchar(255)"

    # Simple structs
    def test_single_field_struct(self):
        assert self._conv("struct<a:int>") == "struct<a int>"

    def test_multi_field_struct(self):
        assert self._conv("struct<a:int,b:string>") == "struct<a int,b string>"

    # Arrays and maps
    def test_array_of_primitives_unchanged(self):
        assert self._conv("array<string>") == "array<string>"

    def test_array_of_struct(self):
        assert self._conv("array<struct<a:int>>") == "array<struct<a int>>"

    def test_map_of_primitives_unchanged(self):
        assert self._conv("map<string,int>") == "map<string,int>"

    def test_map_with_struct_value(self):
        assert self._conv("map<string,struct<a:int>>") == "map<string,struct<a int>>"

    # Deep nesting
    def test_deeply_nested(self):
        assert self._conv("struct<a:array<struct<b:map<string,int>>>>") == \
            "struct<a array<struct<b map<string,int>>>>"

    def test_array_of_array_of_struct(self):
        assert self._conv("array<array<struct<x:int>>>") == "array<array<struct<x int>>>"

    # Parameterised types inside structs (decimal/varchar — no colons → no-op on the type part)
    def test_decimal_inside_struct(self):
        assert self._conv("struct<amount:decimal(18,4),qty:int>") == \
            "struct<amount decimal(18,4),qty int>"

    def test_varchar_inside_struct(self):
        assert self._conv("struct<name:varchar(255),code:char(10)>") == \
            "struct<name varchar(255),code char(10)>"

    # Edge cases
    def test_idempotent_already_converted(self):
        already = "struct<a int,b string>"
        assert self._conv(already) == already

    def test_empty_string(self):
        assert self._conv("") == ""

    def test_mixed_case(self):
        assert self._conv("STRUCT<A:INT>") == "STRUCT<A INT>"

    def test_no_colon_struct_field_returned_unchanged(self):
        # Malformed but must not crash
        assert self._conv("struct<malformed>") == "struct<malformed>"


class TestMaprTicketCheckIdentity:
    """The MapR ticket check must never grep for an empty pattern.

    cluster_login built `grep -q "{sa_user}"` from the interpolated config
    value, so an identity that resolves empty produced `grep -q ""` — which
    matches any `maprlogin print` output and makes the "no valid MapR ticket"
    branch unable to fire. The script already resolves $MIG_USER (the
    configured identity, else the login shell's user), so the check greps that.
    """

    @staticmethod
    def _captured_script(config: dict) -> str:
        import sys
        from unittest.mock import MagicMock

        client = MagicMock()
        stdout, stderr = MagicMock(), MagicMock()
        stdout.read.return_value = b"CLUSTER_LOGIN_SUCCESS\nTEMP_DIR=/tmp/x\n"
        stderr.read.return_value = b""
        stdout.channel.recv_exit_status.return_value = 0
        client.exec_command.return_value = (MagicMock(), stdout, stderr)
        conn = MagicMock()
        conn.__enter__.return_value = client
        conn.__exit__.return_value = False
        hook = MagicMock()
        hook.get_conn.return_value = conn

        ssh_module = sys.modules["airflow.providers.ssh.hooks.ssh"]
        with patch.object(ssh_module, "SSHHook", MagicMock(return_value=hook)), \
                patch.object(m, "get_config", lambda: config):
            m.cluster_login("run_test")
        return client.exec_command.call_args[0][0]

    _BASE = {
        'ssh_conn_id': 'ssh1',
        'edge_temp_path': '/tmp/migration',
        'auth_method': 'mapr',
        'mapr_ticketfile_location': '/tmp/maprticket_x',
        'distcp_log_root': '/tmp/logs',
        'cluster_type': 'MapR',
    }

    def test_greps_the_shell_resolved_identity(self):
        script = self._captured_script(
            {**self._BASE, 'service_account_user_id': 'svc_migration'}
        )
        assert '"$MAPR_TICKET_OWNER" = "$MIG_USER"' in script
        assert 'CONFIGURED_SA_USER=svc_migration' in script

    def test_chmod_failure_warns_instead_of_being_silenced(self):
        script = self._captured_script({**self._BASE, 'service_account_user_id': 'svc_migration'})
        assert 'chmod 700 "$RESOLVED_DISTCP_LOG_DIR" || true' not in script
        assert 'if ! hadoop fs -chmod 700 "$RESOLVED_DISTCP_LOG_DIR"; then' in script
        assert 'WARNING: could not set 700 on $RESOLVED_DISTCP_LOG_DIR' in script

    def test_a_shell_metacharacter_in_the_identity_cannot_break_out(self):
        """The identity is operator-supplied and lands in a script run over SSH
        on the edge node, so it is quoted rather than interpolated into a quoted
        assignment."""
        payload = 'x";id > /tmp/pwn;#'
        script = self._captured_script(
            {**self._BASE, 'service_account_user_id': payload}
        )
        assert f"CONFIGURED_SA_USER='{payload}'" in script
        assert 'id > /tmp/pwn' not in script.replace(f"'{payload}'", '')

    def test_an_empty_identity_never_greps_for_nothing(self):
        script = self._captured_script({**self._BASE, 'service_account_user_id': ''})
        assert 'grep -q ""' not in script, (
            "an empty pattern matches any maprlogin output, so the missing-ticket "
            "branch could never fire"
        )
        assert '"$MAPR_TICKET_OWNER" = "$MIG_USER"' in script


class TestClusterTypePerRun:
    """cluster_type must be settable per run like ssh_conn_id and auth_method: a run
    pointed at a CDP edge node otherwise keeps a tenant-wide `cluster_type=MapR`
    Variable, so it gets MapR's shell wrapper and no S3A committer flags."""

    _VARIABLES = {'cluster_type': 'MapR', 'cluster_ssh_conn_id': 'mapr_edge', 'auth_method': 'mapr'}

    def _config(self, conf: dict, variables: dict):
        return TestTenantProfileConfKeyPrecedence._context('manual__2026', conf), \
            TestTenantProfileConfKeyPrecedence._variables(variables)

    def test_dag_run_conf_overrides_the_cluster_type_variable(self):
        conf = {'ssh_conn_id': 'cdp_edge', 'auth_method': 'kinit', 'cluster_type': 'CDP'}
        context, variables = self._config(conf, self._VARIABLES)
        with context, variables:
            cfg = m.get_config()
        assert (cfg['ssh_conn_id'], cfg['auth_method'], cfg['cluster_type']) == ('cdp_edge', 'kinit', 'CDP')

    def test_tenant_profile_can_set_cluster_type(self):
        profile = json.dumps({'cdp': {'ssh_conn_id': 'cdp_edge', 'auth_method': 'kinit', 'cluster_type': 'CDP'}})
        context, variables = self._config({'tenant': 'cdp'}, {**self._VARIABLES, 'migration_tenant_profiles': profile})
        with context, variables:
            cfg = m.get_config()
        assert cfg['cluster_type'] == 'CDP'

    def test_variable_still_applies_when_the_run_says_nothing(self):
        context, variables = self._config({}, self._VARIABLES)
        with context, variables:
            cfg = m.get_config()
        assert cfg['cluster_type'] == 'MapR'


class TestClusterLoginShellWrapper:
    """cluster_login must wrap its script like every other SSH call: bash -l for
    non-MapR clusters, `source ~/.profile` for MapR."""

    _BASE = {
        'ssh_conn_id': 'ssh1',
        'edge_temp_path': '/tmp/migration',
        'auth_method': 'kinit',
        'mapr_ticketfile_location': '/tmp/maprticket_x',
        'distcp_log_root': '/tmp/logs',
        'service_account_user_id': 'svc_migration',
    }

    @pytest.mark.parametrize('cluster_type', ['CDP', 'HDP'])
    def test_non_mapr_clusters_get_a_login_shell(self, cluster_type):
        script = TestMaprTicketCheckIdentity._captured_script({**self._BASE, 'cluster_type': cluster_type})
        assert script.startswith("bash -l <<'__LOGIN_SHELL_EOF__'")

    def test_mapr_keeps_sourcing_the_profile(self):
        script = TestMaprTicketCheckIdentity._captured_script(
            {**self._BASE, 'cluster_type': 'MapR', 'auth_method': 'mapr'}
        )
        assert script.startswith('source ~/.profile')

    def test_missing_cluster_type_defaults_to_mapr(self):
        script = TestMaprTicketCheckIdentity._captured_script(dict(self._BASE))
        assert script.startswith('source ~/.profile')


class TestLoginShellProfileExitTrap:
    """A login profile can set an EXIT trap that fails over SSH (e.g. `trap clear EXIT`
    with no TERM). Our scripts' `set -e` must not turn that into a failed command."""

    @staticmethod
    def _run(tmp_path, cmd, cluster_type):
        # bash -l reads ~/.bash_profile; the MapR wrapper sources ~/.profile.
        for name in ('.bash_profile', '.profile'):
            (tmp_path / name).write_text("trap 'false' EXIT\n")
        return subprocess.run(
            ['bash', '-c', m._login_shell(cmd, cluster_type)],
            capture_output=True, text=True,
            env={'HOME': str(tmp_path), 'PATH': '/usr/bin:/bin'},
        )

    @pytest.mark.parametrize('cluster_type', ['CDP', 'MapR'])
    def test_successful_errexit_script_exits_zero(self, tmp_path, cluster_type):
        r = self._run(tmp_path, 'set -e\necho DONE', cluster_type)
        assert r.returncode == 0
        assert r.stdout.strip() == 'DONE'

    @pytest.mark.parametrize('cluster_type', ['CDP', 'MapR'])
    def test_explicit_exit_zero_stays_zero(self, tmp_path, cluster_type):
        r = self._run(tmp_path, 'set -e\necho DONE\nexit 0', cluster_type)
        assert r.returncode == 0

    @pytest.mark.parametrize('cluster_type', ['CDP', 'MapR'])
    def test_failing_command_still_fails(self, tmp_path, cluster_type):
        r = self._run(tmp_path, 'set -e\nfalse\necho NEVER', cluster_type)
        assert r.returncode == 1
        assert 'NEVER' not in r.stdout

    @pytest.mark.parametrize('cluster_type', ['CDP', 'MapR'])
    def test_explicit_exit_code_is_kept(self, tmp_path, cluster_type):
        r = self._run(tmp_path, 'echo PARTIAL\nexit 3', cluster_type)
        assert r.returncode == 3
        assert r.stdout.strip() == 'PARTIAL'


class TestClusterAuthCheckCmd:

    def test_kinit_checks_for_a_valid_tgt(self):
        cmd = m._cluster_auth_check_cmd('kinit', '')
        assert 'klist -s' in cmd
        assert 'CLUSTER_AUTH_FAIL' in cmd

    def test_mapr_quotes_the_expected_user(self):
        cmd = m._cluster_auth_check_cmd('mapr', 'x";id;#')
        assert "EXPECTED_USER='x\";id;#'" in cmd
        assert 'maprlogin print' in cmd

    @pytest.mark.parametrize('auth_method', ['none', ''])
    def test_no_auth_always_passes(self, auth_method):
        assert m._cluster_auth_check_cmd(auth_method, '') == 'echo "CLUSTER_AUTH_OK"'

    @staticmethod
    def _run_kinit_check(tmp_path, expected_user, principal='svc_migration@CDP.LOCAL',
                         has_tgt=True, login_user='svc_migration',
                         principal_line='Default principal: {}', bash_opts=()):
        """Runs the kinit check against a fake klist (MIT format by default) and id."""
        klist = tmp_path / 'klist'
        klist.write_text(
            '#!/bin/sh\n'
            f'[ "$1" = "-s" ] && exit {0 if has_tgt else 1}\n'
            'echo "Ticket cache: FILE:/tmp/krb5cc_1000"\n'
            f"printf '%s\\n' '{principal_line.format(principal)}'\n"
        )
        id_cmd = tmp_path / 'id'
        id_cmd.write_text(f"#!/bin/sh\nprintf '%s\\n' '{login_user}'\n")
        for f in (klist, id_cmd):
            f.chmod(0o755)
        return subprocess.run(
            ['bash', *bash_opts, '-c', m._cluster_auth_check_cmd('kinit', expected_user)],
            capture_output=True, text=True, env={'PATH': f'{tmp_path}:/usr/bin:/bin'},
        )

    def test_kinit_quotes_the_expected_user(self):
        cmd = m._cluster_auth_check_cmd('kinit', 'x";id;#')
        assert "EXPECTED_USER='x\";id;#'" in cmd

    @pytest.mark.parametrize('principal', [
        'svc_migration@CDP.LOCAL',
        'SVC_MIGRATION@CORP.EXAMPLE.COM',
        'svc_migration/edge01.corp.example.com@CORP.EXAMPLE.COM',
    ])
    def test_kinit_passes_on_the_service_accounts_ticket(self, tmp_path, principal):
        r = self._run_kinit_check(tmp_path, 'svc_migration', principal=principal)
        assert r.returncode == 0
        assert r.stdout.startswith('CLUSTER_AUTH_OK')

    @pytest.mark.parametrize('principal', [
        'jdoe@CORP.EXAMPLE.COM',
        'svc_migration_old@CDP.LOCAL',
        'svc@CDP.LOCAL',
    ])
    def test_kinit_fails_on_another_principals_ticket(self, tmp_path, principal):
        r = self._run_kinit_check(tmp_path, 'svc_migration', principal=principal)
        assert r.returncode == 1
        assert r.stdout.startswith('CLUSTER_AUTH_FAIL')
        assert f"'{principal}'" in r.stdout
        assert "'svc_migration'" in r.stdout

    def test_kinit_failure_points_at_the_service_account_setting(self, tmp_path):
        r = self._run_kinit_check(tmp_path, 'svc_migration', principal='jdoe@CDP.LOCAL')
        assert 'service_account_user_id' in r.stdout

    @pytest.mark.parametrize('expected_user', [
        'svc_migration@CORP.EXAMPLE.COM',
        'CORP\\svc_migration',
        'svc_migration/edge01@CORP.EXAMPLE.COM',
    ])
    def test_kinit_accepts_a_qualified_service_account(self, tmp_path, expected_user):
        r = self._run_kinit_check(tmp_path, expected_user)
        assert r.returncode == 0

    def test_kinit_qualified_service_account_still_must_match(self, tmp_path):
        r = self._run_kinit_check(tmp_path, 'jdoe@CORP.EXAMPLE.COM')
        assert r.returncode == 1

    @pytest.mark.parametrize('login_user', ['svc_migration@corp.example.com', 'CORP\\svc_migration'])
    def test_kinit_accepts_a_domain_qualified_login_user(self, tmp_path, login_user):
        r = self._run_kinit_check(tmp_path, '', login_user=login_user)
        assert r.returncode == 0

    def test_kinit_reads_heimdal_klist(self, tmp_path):
        r = self._run_kinit_check(tmp_path, 'svc_migration', principal_line='        Principal: {}')
        assert r.returncode == 0

    def test_kinit_passes_under_errexit_and_pipefail(self, tmp_path):
        r = self._run_kinit_check(tmp_path, 'svc_migration', bash_opts=('-e', '-o', 'pipefail'))
        assert r.returncode == 0
        assert r.stdout.startswith('CLUSTER_AUTH_OK')

    def test_kinit_without_a_tgt_fails(self, tmp_path):
        r = self._run_kinit_check(tmp_path, 'svc_migration', has_tgt=False)
        assert r.returncode == 1
        assert r.stdout.startswith('CLUSTER_AUTH_FAIL: No valid Kerberos TGT found')

    @pytest.mark.parametrize('login_user, expected_rc', [('svc_migration', 0), ('jdoe', 1)])
    def test_kinit_without_a_service_account_expects_the_login_user(
            self, tmp_path, login_user, expected_rc):
        r = self._run_kinit_check(tmp_path, '', login_user=login_user)
        assert r.returncode == expected_rc


class TestDistcpCheckCmd:

    @staticmethod
    def _run(tmp_path, hadoop_output, hadoop_exit=255, bash_opts=()):
        fake = tmp_path / 'hadoop'
        fake.write_text(f"#!/bin/sh\nprintf '%s\\n' '{hadoop_output}'\nexit {hadoop_exit}\n")
        fake.chmod(0o755)
        return subprocess.run(
            ['bash', *bash_opts, '-c', m.DISTCP_CHECK_CMD],
            capture_output=True, text=True, env={'PATH': f'{tmp_path}:/usr/bin:/bin'},
        )

    def test_usage_text_passes(self, tmp_path):
        r = self._run(tmp_path, 'usage: distcp OPTIONS [source_path...] <target_path>')
        assert r.stdout.strip() == 'DISTCP_OK'

    def test_usage_text_passes_under_errexit_and_pipefail(self, tmp_path):
        r = self._run(tmp_path, 'usage: distcp OPTIONS [source_path...] <target_path>',
                      bash_opts=('-e', '-o', 'pipefail'))
        assert r.stdout.strip() == 'DISTCP_OK'

    @pytest.mark.parametrize('hadoop_output', [
        'Error: Could not find or load main class org.apache.hadoop.tools.DistCp',
        'ERROR: distcp is not COMMAND nor fully qualified CLASSNAME.',
    ])
    def test_missing_distcp_fails(self, tmp_path, hadoop_output):
        r = self._run(tmp_path, hadoop_output, hadoop_exit=1)
        assert r.stdout.strip() == 'DISTCP_FAIL'

    def test_missing_hadoop_fails(self, tmp_path):
        r = subprocess.run(
            ['bash', '-c', m.DISTCP_CHECK_CMD],
            capture_output=True, text=True, env={'PATH': f'{tmp_path}:/usr/bin:/bin'},
        )
        assert r.stdout.strip() == 'DISTCP_FAIL'


class TestClusterLoginUserFallback:
    """With no service_account_user_id, the user falls back to the SSH login user.
    The maprlogin lookup may only run on MapR."""

    _BASE = {
        'ssh_conn_id': 'ssh1',
        'edge_temp_path': '/tmp/migration',
        'mapr_ticketfile_location': '/tmp/maprticket_x',
        'distcp_log_root': '/tmp/logs',
        'cluster_type': 'CDP',
        'service_account_user_id': '',
    }

    def test_kinit_never_runs_the_maprlogin_lookup(self):
        script = TestMaprTicketCheckIdentity._captured_script({**self._BASE, 'auth_method': 'kinit'})
        fallback = script.index('if [ -z "$CONFIGURED_SA_USER" ]; then')
        guard = script.index('if [ "kinit" = "mapr" ]; then', fallback)
        assert guard < script.index('TICKET_USER=$(maprlogin print')
        assert 'echo "EFFECTIVE_USER=$MIG_USER"' in script

    def test_unset_user_falls_back_to_the_login_user(self):
        script = TestMaprTicketCheckIdentity._captured_script({**self._BASE, 'auth_method': 'kinit'})
        assert 'MIG_USER=$(id -un)' in script


class TestS3aCommitterOpts:
    """HDP and CDP both use vanilla S3A, so both get the magic-committer flags."""

    @pytest.mark.parametrize('cluster_type', ['HDP', 'hdp', 'CDP', 'cdp'])
    def test_vanilla_s3a_clusters_get_the_magic_committer(self, cluster_type):
        opts = m._s3a_committer_opts({'cluster_type': cluster_type})
        assert ' -Dfs.s3a.committer.name=magic' in opts
        assert 'S3ACommitterFactory' in opts

    @pytest.mark.parametrize('config', [{'cluster_type': 'MapR'}, {}])
    def test_mapr_gets_no_committer_flags(self, config):
        assert m._s3a_committer_opts(config) == ''


class TestSourceRelativePath:

    @pytest.mark.parametrize('raw, expected', [
        ('hdfs://nn:8020/data//x/', '/data/x'),
        ('maprfs:///data/x', '/data/x'),
        ('/data/x', '/data/x'),
        ('maprfs:/datalake/sales/x', '/datalake/sales/x'),
        ('hdfs:/data/x', '/data/x'),
        ('hdfs://nn:8020', ''),
        ('/', ''),
        ('', ''),
        (None, ''),
    ])
    def test_normalize_source_path(self, raw, expected):
        assert m.normalize_source_path(raw) == expected

    def test_parse_strip_prefixes_trims_dedupes_and_drops_blanks(self):
        raw = ' /mapr/prod/ , ,/warehouse/x,/mapr/prod, / '
        assert m.parse_strip_prefixes(raw) == ['/mapr/prod', '/warehouse/x']

    def test_no_prefixes_uses_full_path(self):
        assert m.source_relative_dest_path(
            'hdfs://nn/data/finance/orders', 's3a://b/', []
        ) == 's3a://b/data/finance/orders'

    def test_matching_prefix_is_stripped(self):
        assert m.source_relative_dest_path(
            'maprfs:///mapr/prod/data/orders', 's3a://b', ['/mapr/prod']
        ) == 's3a://b/data/orders'

    def test_non_matching_prefix_leaves_path_as_is(self):
        assert m.source_relative_dest_path(
            '/data/other/t1', 's3a://b', ['/mapr/prod']
        ) == 's3a://b/data/other/t1'

    def test_prefix_matches_on_segment_boundary_only(self):
        assert m.source_relative_dest_path(
            '/mapr/production/x', 's3a://b', ['/mapr/prod']
        ) == 's3a://b/mapr/production/x'

    def test_longest_prefix_wins_regardless_of_order(self):
        for prefixes in (['/mapr/prod', '/mapr/prod/data'],
                         ['/mapr/prod/data', '/mapr/prod']):
            assert m.source_relative_dest_path(
                '/mapr/prod/data/x', 's3a://b', prefixes
            ) == 's3a://b/x'

    def test_only_one_prefix_is_stripped(self):
        assert m.source_relative_dest_path(
            '/mapr/prod/warehouse/x/t', 's3a://b', ['/mapr/prod', '/warehouse']
        ) == 's3a://b/warehouse/x/t'

    def test_managed_warehouse_path(self):
        assert m.source_relative_dest_path(
            'hdfs://nn/warehouse/tablespace/managed/hive/sales.db/orders',
            's3a://b', ['/warehouse/tablespace/managed/hive'],
        ) == 's3a://b/sales.db/orders'

    @pytest.mark.parametrize('location, prefixes', [
        ('', []),
        (None, []),
        ('hdfs://nn:8020', []),
        ('/mapr/prod', ['/mapr/prod']),
    ])
    def test_unusable_or_fully_stripped_path_raises(self, location, prefixes):
        with pytest.raises(ValueError):
            m.source_relative_dest_path(location, 's3a://b', prefixes)


class TestSourceRelativePathConfig:

    def test_defaults_are_off_and_empty(self):
        cfg = m.get_config()
        assert cfg['use_source_relative_path'] is False
        assert cfg['source_path_strip_prefixes'] == []

    def test_variables_enable_the_mode_and_parse_prefixes(self):
        values = {
            'migration_use_source_relative_path': 'true',
            'migration_source_path_strip_prefixes': '/mapr/prod, /warehouse/managed',
        }

        def _get(key, default_var=None, **kw):
            return values.get(key, default_var)

        with patch('airflow.models.Variable.get', side_effect=_get):
            cfg = m.get_config()
        assert cfg['use_source_relative_path'] is True
        assert cfg['source_path_strip_prefixes'] == ['/mapr/prod', '/warehouse/managed']


# ---------------------------------------------------------------------------
# ensure_tracking_columns — schema evolution of existing tracking tables
# ---------------------------------------------------------------------------
class _FakeTrackingSpark:
    """A tracking table whose columns DESCRIBE reports and ALTER can add.

    `alter_failures` maps a column to how many ADD COLUMN attempts fail before
    one succeeds (a very large number means it never succeeds).
    """

    def __init__(self, columns, alter_failures=None, describe_fails=False, hidden_once=()):
        self.columns = list(columns)
        self.alter_failures = dict(alter_failures or {})
        self.describe_fails = describe_fails
        # Columns another writer adds between our first DESCRIBE and our ALTER.
        self.hidden_once = set(hidden_once)
        self.alters = []

    def sql(self, statement):
        statement = ' '.join(statement.split())
        if statement.startswith('DESCRIBE '):
            if self.describe_fails:
                raise RuntimeError('DESCRIBE unavailable')
            rows = [{'col_name': c, 'data_type': 'string'} for c in self.columns if c not in self.hidden_once]
            self.hidden_once = set()
            rows += [{'col_name': '', 'data_type': ''}, {'col_name': '# Partitioning', 'data_type': ''},
                     {'col_name': 'Part 0', 'data_type': 'run_id'}]
            result = MagicMock()
            result.collect.return_value = rows
            return result
        match = re.match(r'ALTER TABLE \S+ ADD COLUMN (\w+) (\w+)', statement)
        assert match, statement
        name = match.group(1)
        self.alters.append(name)
        if name in self.columns:
            raise RuntimeError(f'Cannot add column, because {name} already exists')
        if self.alter_failures.get(name, 0) > 0:
            self.alter_failures[name] -= 1
            raise RuntimeError(f'CommitFailedException: concurrent update while adding {name}')
        self.columns.append(name)
        return MagicMock()


class TestEnsureTrackingColumns:

    COLUMNS = (('a', 'STRING'), ('b', 'INT'))

    def _ensure(self, spark, **kw):
        with patch.object(m.time, 'sleep') as sleep:
            added = m.ensure_tracking_columns(spark, 'db.t', self.COLUMNS, **kw)
        return added, sleep

    def test_present_columns_are_left_alone(self):
        spark = _FakeTrackingSpark(['run_id', 'a', 'b'])
        added, _ = self._ensure(spark)
        assert added == []
        assert spark.alters == []

    def test_missing_columns_are_added(self):
        spark = _FakeTrackingSpark(['run_id', 'a'])
        added, _ = self._ensure(spark)
        assert added == ['b']
        assert 'b' in spark.columns

    def test_a_failed_add_is_retried(self):
        # The es-tenant-2 case: one ADD COLUMN failed among several that worked.
        spark = _FakeTrackingSpark(['run_id'], alter_failures={'b': 1})
        added, sleep = self._ensure(spark)
        assert added == ['a', 'b']
        assert spark.alters.count('b') == 2
        sleep.assert_called()

    def test_a_column_that_cannot_be_added_fails_loudly(self):
        spark = _FakeTrackingSpark(['run_id'], alter_failures={'b': 99})
        with pytest.raises(RuntimeError, match=r'db\.t.*\bb\b.*CommitFailedException'):
            self._ensure(spark, attempts=3)
        assert spark.alters.count('b') == 3

    def test_an_add_that_raced_another_writer_counts_once_describe_shows_it(self):
        # Our ALTER says "already exists" because another run added it first.
        spark = _FakeTrackingSpark(['run_id', 'a', 'b'], hidden_once={'b'})
        added, _ = self._ensure(spark)
        assert added == []
        assert spark.alters == ['b']

    def test_without_describe_it_still_adds_and_does_not_raise(self):
        # Spark mocks in the DAG task tests have no real DESCRIBE.
        spark = _FakeTrackingSpark(['run_id', 'a'], describe_fails=True)
        added, _ = self._ensure(spark)
        assert added == ['b']

    def test_already_exists_counts_as_present_even_if_describe_omits_it(self):
        # The refusal itself says the column is there, whatever DESCRIBE showed.
        spark = _AlwaysEmptyDescribeSpark()
        added, sleep = self._ensure(spark)
        assert added == []
        sleep.assert_not_called()


class _AlwaysEmptyDescribeSpark:
    """DESCRIBE lists nothing, every ADD COLUMN says the column already exists."""

    def sql(self, statement):
        result = MagicMock()
        result.collect.return_value = []
        if statement.strip().startswith('ALTER TABLE'):
            raise RuntimeError('AnalysisException: Cannot add column, name already exists')
        return result


class TestDistcpPool:
    """Which Airflow pool a copy's DistCp task uses (decided when the DAG is parsed)."""

    @staticmethod
    def _variables(mapping):
        return patch('airflow.models.Variable.get',
                     side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var))

    def test_portal_copy_always_gets_its_pool(self, monkeypatch):
        monkeypatch.delenv('MIGRATION_DISTCP_CONCURRENT_JOBS', raising=False)
        with self._variables({}):
            assert m.distcp_pool('source_to_s3_migration_nx1', 'source_to_s3_migration') == 'migration_distcp_nx1'

    def test_hand_copy_without_budget_stays_in_default_pool(self, monkeypatch):
        monkeypatch.delenv('MIGRATION_DISTCP_CONCURRENT_JOBS', raising=False)
        with self._variables({}):
            assert m.distcp_pool('source_to_s3_migration_aleks', 'source_to_s3_migration') == 'default_pool'

    def test_hand_copy_with_variable_budget_gets_its_pool(self, monkeypatch):
        monkeypatch.delenv('MIGRATION_DISTCP_CONCURRENT_JOBS', raising=False)
        with self._variables({'migration_distcp_concurrent_jobs': '2'}):
            assert m.distcp_pool('source_to_s3_migration_aleks', 'source_to_s3_migration') == 'migration_distcp_aleks'

    def test_hand_copy_with_env_budget_gets_its_pool(self, monkeypatch):
        monkeypatch.setenv('MIGRATION_DISTCP_CONCURRENT_JOBS', '2')
        with self._variables({}):
            assert m.distcp_pool('source_to_s3_migration_aleks', 'source_to_s3_migration') == 'migration_distcp_aleks'

    def test_unreadable_variable_falls_back_to_env(self, monkeypatch):
        monkeypatch.setenv('MIGRATION_DISTCP_CONCURRENT_JOBS', '2')
        with patch('airflow.models.Variable.get', side_effect=RuntimeError('metadata DB down')):
            assert m.distcp_pool('source_to_s3_migration_aleks', 'source_to_s3_migration') == 'migration_distcp_aleks'

    def test_a_bad_budget_value_does_not_break_parsing(self, monkeypatch):
        monkeypatch.setenv('MIGRATION_DISTCP_CONCURRENT_JOBS', 'two')
        with self._variables({}):
            assert m.distcp_pool('source_to_s3_migration_aleks', 'source_to_s3_migration') == 'default_pool'

    def test_dag3_and_dag1_of_a_copy_share_a_pool(self, monkeypatch):
        monkeypatch.setenv('MIGRATION_DISTCP_CONCURRENT_JOBS', '2')
        with self._variables({}):
            assert m.distcp_pool('folder_only_data_copy_aleks', 'folder_only_data_copy') == \
                m.distcp_pool('source_to_s3_migration_aleks', 'source_to_s3_migration')
