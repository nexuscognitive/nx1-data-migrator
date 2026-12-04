"""DAG integrity tests: verify DAG IDs and that all DAGs loaded without import errors."""

from unittest.mock import patch

import migration_dag_folder_copy as m3
import migration_dag_iceberg as m2
import migration_dag_mapr_to_s3 as m1
import migration_dag_parquet_hms as m4


class TestMaprToS3DagIntegrity:

    def test_dag_loads_with_correct_id(self):
        assert m1.dag_mapr_to_s3.dag_id == 'source_to_s3_migration'

    def test_excel_param_defined(self):
        assert 'excel_file_path' in m1.dag_mapr_to_s3.params

    def test_dag1_has_the_batching_and_reconcile_tasks(self):
        """Guards the DAG *body's* wiring, not just that the functions exist
        somewhere in the module: flatten_and_batch/reconcile_unprocessed_tables
        are also plain module-level functions, so a hasattr(module, name) check
        stays green even if the with DAG(...) block stopped calling them. The
        test suite stubs Airflow (conftest.py's _FakeDAG has no task_dict, and
        the @task stub never registers calls with the active DAG), so the
        parsed graph is not observable here — asserting on the DAG body's
        source text is what actually catches the wiring being dropped or the
        mapped keyword drifting back from `batch`.
        """
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()
        _, _, dag_body = source.partition('with DAG(')
        for needle in (
            'flatten_and_batch(discoveries=',
            'reconcile_unprocessed_tables(run_id=',
            '.expand(batch=t_batches)',
            't_record >> t_batches',
            '>> t_reconcile',
        ):
            assert needle in dag_body, needle

    def test_checkpoint_cleanup_runs_before_finalize(self):
        """Source-text check for the same reason as the test above."""
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()
        _, _, dag_body = source.partition('with DAG(')
        for needle in (
            'cleanup_checkpoints(run_id=t_run_id)',
            't_checkpoint_cleanup.operator.trigger_rule = "all_done"',
            't_email >> t_checkpoint_cleanup >> t_final',
        ):
            assert needle in dag_body, needle
        # finalize_run must stay the only leaf: it decides the DAG run state.
        assert 't_final >>' not in dag_body

    def test_distcp_status_writer_has_an_explicit_concurrency_cap(self):
        """t_distcp_status is one Iceberg writer per batch, and retiring
        migration_distcp_max_batches removed the implicit bound on batch count,
        so relying on Airflow's 16-slot default is no longer good enough. Source
        text, not the parsed graph: conftest stubs Airflow (see
        test_dag1_has_the_batching_and_reconcile_tasks)."""
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()
        _, _, dag_body = source.partition('with DAG(')
        # Anchor on each assignment and look just past it: a bare occurrence
        # count would pass for a hardcoded cap plus two unrelated mentions.
        for task_var in ('t_distcp', 't_distcp_status'):
            anchor = f'{task_var}.operator.max_active_tis_per_dagrun'
            assert anchor in dag_body, anchor
            window = dag_body[dag_body.index(anchor):][:200]
            assert 'MIGRATION_DISTCP_COPY_MAX_CONCURRENT' in window, task_var

    def test_edge_discovery_has_an_explicit_concurrency_cap(self):
        """Every discovery runs a pyspark driver on the edge node; with no cap, a
        30-database Excel started 30 at once and the edge pod was OOM-killed."""
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()
        _, _, dag_body = source.partition('with DAG(')
        anchor = 't_discover.operator.max_active_tis_per_dagrun'
        assert anchor in dag_body, anchor
        window = dag_body[dag_body.index(anchor):][:200]
        assert 'MIGRATION_DISCOVERY_MAX_CONCURRENT' in window

    def test_source_count_tasks_are_wired_in_order_with_caps(self):
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()
        _, _, dag_body = source.partition('with DAG(')
        assert hasattr(m1, 'collect_source_counts_ssh')
        assert hasattr(m1, 'update_source_counts')
        for needle in (
            'collect_source_counts_ssh.partial(cluster_setup=t_cluster).expand(',
            'table_result=t_tbl_status',
            'update_source_counts.expand(table_result=t_counts)',
            'source_validation=t_counts_status',
            't_tbl_status >> t_counts >> t_counts_status >> t_dest_validation',
            't_counts.operator.trigger_rule = "all_done"',
            't_counts_status.operator.trigger_rule = "all_done"',
        ):
            assert needle in dag_body, needle
        anchor = 't_counts.operator.max_active_tis_per_dagrun'
        assert anchor in dag_body
        window = dag_body[dag_body.index(anchor):][:200]
        assert 'MIGRATION_SOURCE_COUNT_MAX_CONCURRENT' in window

    def test_parse_path_variable_reads_are_in_the_allowlist(self):
        """Operator attributes are set at parse; every Variable.get() there costs
        a metadata-DB round trip per scheduler parse loop. Keep the set of
        parse-time Variable readers small and explicit — adding a new one is a
        deliberate decision, not an accident. If this test fails after a new
        helper is added, extend ALLOWLIST below once the trade-off is understood.
        """
        import ast
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()

        ALLOWLIST = {'_resolve_dag_owner', '_var_or_env_int'}

        tree = ast.parse(source)
        # Build parent links so we can walk back from a Variable.get call to
        # its enclosing FunctionDef.
        for parent in ast.walk(tree):
            for child in ast.iter_child_nodes(parent):
                child._parent = parent  # type: ignore[attr-defined]

        offenders = []
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Attribute)
                and node.attr == 'get'
                and isinstance(node.value, ast.Name)
                and node.value.id == 'Variable'
            ):
                continue
            enclosing = node
            while enclosing is not None and not isinstance(enclosing, ast.FunctionDef):
                enclosing = getattr(enclosing, '_parent', None)
            name = enclosing.name if enclosing else '<module>'
            if name not in ALLOWLIST:
                offenders.append(f'Variable.get at line {node.lineno} inside {name}')

        assert not offenders, (
            f'Variable.get calls outside allowlist {ALLOWLIST}: ' + '; '.join(offenders)
        )


class TestIcebergDagIntegrity:

    def test_dag_loads_with_correct_id(self):
        assert m2.dag_iceberg.dag_id == 'iceberg_migration'

    def test_excel_param_defined(self):
        assert 'excel_file_path' in m2.dag_iceberg.params

    def test_inplace_text_ctas_param_defined(self):
        assert 'iceberg_inplace_text_ctas' in m2.dag_iceberg.params


class TestFolderCopyDagIntegrity:

    def test_dag_loads_with_correct_id(self):
        assert m3.dag_folder_copy.dag_id == 'folder_only_data_copy'

    def test_excel_param_defined(self):
        assert 'excel_file_path' in m3.dag_folder_copy.params


class TestParquetHmsDagIntegrity:

    def test_dag_loads_with_correct_id(self):
        assert m4.dag_parquet_hms.dag_id == 'parquet_hms_registration'

    def test_excel_param_defined(self):
        assert 'excel_file_path' in m4.dag_parquet_hms.params

class TestDagOwnerResolution:
    """The owner literal is the task pod's HADOOP_USER_NAME, not just a UI label.

    A pod_mutation_hook in nx1-full-package reads the dag.owners column and
    injects it into every task pod as HADOOP_USER_NAME/SPARK_USER, so this is
    the principal Ranger authorizes for direct S3/HDFS access.
    """

    _MODULES = (
        'migration_dag_mapr_to_s3',
        'migration_dag_iceberg',
        'migration_dag_folder_copy',
        'migration_dag_parquet_hms',
        'migration_dag_iceberg_catalog',
    )

    def _resolve_all(self, **patch_kwargs):
        import importlib
        with patch('airflow.models.Variable.get', **patch_kwargs) as mock_get:
            resolved = {
                name: importlib.import_module(name)._resolve_dag_owner()
                for name in self._MODULES
            }
        return resolved, mock_get

    def test_reads_the_plain_migration_dag_owner_variable(self):
        resolved, _ = self._resolve_all(return_value='alice')
        assert resolved == dict.fromkeys(self._MODULES, 'alice')

    def test_never_reads_a_portal_namespaced_key(self):
        """Parse time has no run, so it must stay out of the nx1_ namespace."""
        _, mock_get = self._resolve_all(return_value='alice')
        read_keys = {call.args[0] for call in mock_get.call_args_list}
        assert read_keys == {'migration_dag_owner'}

    def test_strips_surrounding_whitespace(self):
        """A stray space would make a different Hadoop user."""
        resolved, _ = self._resolve_all(return_value='  alice  ')
        assert resolved == dict.fromkeys(self._MODULES, 'alice')

    def test_falls_back_to_literal_when_variable_is_blank(self):
        """Airflow reports a Variable cleared in the UI as present but empty."""
        resolved, _ = self._resolve_all(return_value='   ')
        assert resolved == dict.fromkeys(self._MODULES, 'data-migration')

    def test_falls_back_to_literal_when_owner_contains_a_comma(self):
        """The pod hook splits dag.owners on ',', so a comma silently truncates."""
        resolved, _ = self._resolve_all(return_value='alice,bob')
        assert resolved == dict.fromkeys(self._MODULES, 'data-migration')

    def test_falls_back_to_literal_when_the_lookup_fails(self):
        """Raising at parse time would drop the DAG from Airflow entirely."""
        resolved, _ = self._resolve_all(side_effect=RuntimeError('metadata db down'))
        assert resolved == dict.fromkeys(self._MODULES, 'data-migration')

    def test_keeps_the_literal_deploy_py_rewrites(self):
        """deploy.py swaps `return 'data-migration'` for the --owner value."""
        from pathlib import Path
        root = Path(__file__).resolve().parent.parent
        for name in self._MODULES:
            source = (root / f'{name}.py').read_text()
            assert "return 'data-migration'" in source, name


class TestEnvInt:

    def test_missing_env_var_uses_the_default(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.delenv('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', raising=False)
        assert m1._env_int('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', 3) == 3

    def test_valid_value_is_used(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', '8')
        assert m1._env_int('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', 3) == 8

    def test_garbage_falls_back_rather_than_breaking_dag_parse(self, monkeypatch):
        """Raising here would drop the DAG from Airflow entirely."""
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', 'lots')
        assert m1._env_int('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', 3) == 3

    def test_zero_and_negative_fall_back(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', '0')
        assert m1._env_int('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', 3) == 3
        monkeypatch.setenv('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', '-2')
        assert m1._env_int('MIGRATION_DISTCP_COPY_MAX_CONCURRENT', 3) == 3


class TestVarOrEnvInt:
    """Precedence: Airflow Variable > env var > default. A failure to read the
    Variable (DB blip at parse) must fall through to env, never crash the DAG."""

    _ENV = 'MIGRATION_DISTCP_COPY_MAX_CONCURRENT'
    _VAR = 'migration_distcp_copy_max_concurrent'

    def test_variable_wins_over_env_and_default(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv(self._ENV, '5')
        with patch('airflow.models.Variable.get', return_value='9') as mock_get:
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 9
        assert mock_get.call_args.args[0] == self._VAR

    def test_env_used_when_variable_is_empty(self, monkeypatch):
        """An Airflow Variable cleared in the UI reads back as present-but-empty.
        The default_var kwarg returns '' and the helper must treat that as unset."""
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv(self._ENV, '7')
        with patch('airflow.models.Variable.get', return_value=''):
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 7

    def test_default_used_when_both_unset(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.delenv(self._ENV, raising=False)
        with patch('airflow.models.Variable.get', return_value=''):
            assert m1._var_or_env_int(self._VAR, self._ENV, 4) == 4

    def test_non_integer_variable_falls_back_to_env(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv(self._ENV, '6')
        with patch('airflow.models.Variable.get', return_value='lots'):
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 6

    def test_non_positive_variable_falls_back_to_env(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv(self._ENV, '6')
        with patch('airflow.models.Variable.get', return_value='0'):
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 6
        with patch('airflow.models.Variable.get', return_value='-5'):
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 6

    def test_variable_db_error_falls_back_to_env_not_a_dag_crash(self, monkeypatch):
        """Scheduler parses every ~30s; a transient metadata-DB hiccup must not
        drop the DAG from Airflow — the fallback is what keeps it alive."""
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv(self._ENV, '5')
        with patch(
            'airflow.models.Variable.get',
            side_effect=RuntimeError('metadata db unreachable'),
        ):
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 5

    @staticmethod
    def _variables(mapping):
        return patch(
            'airflow.models.Variable.get',
            side_effect=lambda key, default_var=None, **kw: mapping.get(key, default_var),
        )

    def test_portal_copy_reads_the_nx1_name(self, monkeypatch):
        """nx1-aiapi's Performance Tuning page owns the portal copy's caps."""
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.delenv(self._ENV, raising=False)
        with self._variables({f'nx1_{self._VAR}': '8', self._VAR: '5'}):
            assert m1._var_or_env_int(
                self._VAR, self._ENV, 3, dag_id='source_to_s3_migration_nx1') == 8

    def test_portal_copy_never_reads_the_plain_name(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.delenv(self._ENV, raising=False)
        with self._variables({self._VAR: '5'}):
            assert m1._var_or_env_int(
                self._VAR, self._ENV, 3, dag_id='source_to_s3_migration_nx1') == 3

    def test_hand_copy_reads_the_plain_name(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.delenv(self._ENV, raising=False)
        with self._variables({f'nx1_{self._VAR}': '8', self._VAR: '5'}):
            assert m1._var_or_env_int(
                self._VAR, self._ENV, 3, dag_id='source_to_s3_migration_aleks') == 5

    def test_a_hand_copy_whose_suffix_ends_in_nx1_is_not_the_portal(self, monkeypatch):
        """deploy.py only refuses the suffix nx1 itself, so _test_nx1 is a hand copy."""
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.delenv(self._ENV, raising=False)
        with self._variables({f'nx1_{self._VAR}': '8', self._VAR: '5'}):
            assert m1._var_or_env_int(
                self._VAR, self._ENV, 3, dag_id='source_to_s3_migration_test_nx1') == 5

    def test_every_parse_time_cap_names_its_dag(self):
        """Without the dag_id a portal copy would read the hand copies' value."""
        from pathlib import Path
        source = (
            Path(__file__).resolve().parent.parent / 'migration_dag_mapr_to_s3.py'
        ).read_text()
        body = source[source.index('as dag_mapr_to_s3:'):]
        calls = body.split('_var_or_env_int(')[1:]
        assert len(calls) == 4
        for call in calls:
            assert 'dag_id=dag_mapr_to_s3.dag_id' in call[:200], call[:200]

    def test_whitespace_only_variable_is_treated_as_empty(self, monkeypatch):
        import migration_dag_mapr_to_s3 as m1
        monkeypatch.setenv(self._ENV, '7')
        with patch('airflow.models.Variable.get', return_value='   '):
            assert m1._var_or_env_int(self._VAR, self._ENV, 3) == 7


class TestResolveTaskRetries:
    """Precedence: Airflow Variable > env var > default. 0 is valid (no retries).
    Nothing here may raise, or a bad value would drop the DAGs from Airflow."""

    _ENV = 'MIGRATION_TASK_RETRIES'
    _VAR = 'migration_task_retries'

    def test_default_is_one(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.delenv(self._ENV, raising=False)
        with patch('airflow.models.Variable.get', return_value=''):
            assert resolve_task_retries() == 1

    def test_variable_wins_over_env(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '5')
        with patch('airflow.models.Variable.get', return_value='3') as mock_get:
            assert resolve_task_retries() == 3
        assert mock_get.call_args.args[0] == self._VAR

    def test_zero_is_accepted(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '5')
        with patch('airflow.models.Variable.get', return_value='0'):
            assert resolve_task_retries() == 0

    def test_zero_env_is_accepted(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '0')
        with patch('airflow.models.Variable.get', return_value=''):
            assert resolve_task_retries() == 0

    def test_empty_or_whitespace_variable_falls_to_env(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '4')
        for blank in ('', '   '):
            with patch('airflow.models.Variable.get', return_value=blank):
                assert resolve_task_retries() == 4

    def test_non_integer_variable_falls_through(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '4')
        with patch('airflow.models.Variable.get', return_value='lots'):
            assert resolve_task_retries() == 4
        monkeypatch.setenv(self._ENV, 'also-bad')
        with patch('airflow.models.Variable.get', return_value='2.5'):
            assert resolve_task_retries() == 1

    def test_negative_variable_falls_through(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '4')
        with patch('airflow.models.Variable.get', return_value='-1'):
            assert resolve_task_retries() == 4
        monkeypatch.setenv(self._ENV, '-3')
        with patch('airflow.models.Variable.get', return_value='-1'):
            assert resolve_task_retries() == 1

    def test_db_error_falls_through_not_a_dag_crash(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.setenv(self._ENV, '4')
        with patch(
            'airflow.models.Variable.get',
            side_effect=RuntimeError('metadata db unreachable'),
        ):
            assert resolve_task_retries() == 4

    def test_value_is_capped_at_ten(self, monkeypatch):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.delenv(self._ENV, raising=False)
        with patch('airflow.models.Variable.get', return_value='99'):
            assert resolve_task_retries() == 10
        monkeypatch.setenv(self._ENV, '50')
        with patch('airflow.models.Variable.get', return_value=''):
            assert resolve_task_retries() == 10

    def test_rejected_value_logs_a_warning(self, monkeypatch, caplog):
        from migrator_utils.migrations.shared import resolve_task_retries
        monkeypatch.delenv(self._ENV, raising=False)
        with caplog.at_level('WARNING'), patch('airflow.models.Variable.get', return_value='-2'):
            resolve_task_retries()
        assert any('-2' in r.getMessage() for r in caplog.records)

    def test_all_five_dags_default_to_one_retry(self):
        import migration_dag_iceberg_catalog as m5
        for module in (m1, m2, m3, m4, m5):
            assert module.default_args['retries'] == 1, module.__name__
