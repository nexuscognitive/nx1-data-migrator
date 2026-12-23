"""Tests for the standalone iceberg_cleanup remediation script."""

from unittest.mock import MagicMock

import iceberg_cleanup as ic
import pytest


def _row(col_name, data_type):
    r = MagicMock()
    r.col_name = col_name
    r.data_type = data_type
    return r


def _make_router(sql_calls, provider="iceberg", location="s3a://bucket/db/tbl",
                 describe_ok=True, drop_raises=False):
    def router(sql):
        sql_calls.append(sql)
        s = sql.strip().upper()
        df = MagicMock()
        if s.startswith("DESCRIBE FORMATTED"):
            rows = []
            if provider:
                rows.append(_row("Provider", provider))
            if location:
                rows.append(_row("Location", location))
            df.collect.return_value = rows
        elif s.startswith("DESCRIBE "):
            if not describe_ok:
                raise Exception("Table or view not found")
            df.collect.return_value = []
        elif s.startswith("DROP TABLE"):
            if drop_raises:
                raise Exception("drop failed")
            df.collect.return_value = []
        else:
            df.collect.return_value = []
        return df
    return router


class TestIsIcebergTable:

    def test_true_for_iceberg_provider(self, mock_spark):
        mock_spark.sql.side_effect = _make_router([], provider="iceberg")
        assert ic.is_iceberg_table(mock_spark, "db.tbl") is True

    def test_false_for_hive_table(self, mock_spark):
        mock_spark.sql.side_effect = _make_router([], provider="hive")
        assert ic.is_iceberg_table(mock_spark, "db.tbl") is False

    def test_false_when_describe_fails(self, mock_spark):
        mock_spark.sql.side_effect = Exception("boom")
        assert ic.is_iceberg_table(mock_spark, "db.tbl") is False


class TestResolveTables:

    def test_qualified_names_pass_through(self):
        assert ic.resolve_tables(None, "a.b, c.d") == ["a.b", "c.d"]

    def test_bare_names_qualified_with_database(self):
        assert ic.resolve_tables("db", "t1, t2") == ["db.t1", "db.t2"]

    def test_bare_name_without_database_raises(self):
        with pytest.raises(ValueError):
            ic.resolve_tables(None, "t1")


class TestCleanupTable:

    def test_skips_not_found(self, mock_spark):
        sql_calls = []
        mock_spark.sql.side_effect = _make_router(sql_calls, describe_ok=False)
        result = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False)
        assert result["status"] == "SKIPPED_NOT_FOUND"
        assert "DROP TABLE" not in " ".join(sql_calls).upper()

    def test_skips_non_iceberg(self, mock_spark):
        sql_calls = []
        mock_spark.sql.side_effect = _make_router(sql_calls, provider="hive")
        result = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False)
        assert result["status"] == "SKIPPED_NOT_ICEBERG"
        assert "DROP TABLE" not in " ".join(sql_calls).upper()

    def test_dry_run_makes_no_changes(self, mock_spark):
        sql_calls = []
        mock_spark.sql.side_effect = _make_router(sql_calls, provider="iceberg")
        result = ic.cleanup_table(mock_spark, "db.tbl", dry_run=True)
        assert result["status"] == "DRY_RUN"
        assert result["location"] == "s3a://bucket/db/tbl"
        assert "DROP TABLE" not in " ".join(sql_calls).upper()
        # metadata folder is not touched in dry run
        assert not mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value.delete.called

    def test_apply_drops_no_purge_and_deletes_metadata(self, mock_spark):
        sql_calls = []
        mock_spark.sql.side_effect = _make_router(sql_calls, provider="iceberg")
        result = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False)
        assert result["status"] == "CLEANED"
        joined = " ".join(sql_calls).upper()
        assert "DROP TABLE IF EXISTS DB.TBL" in joined
        assert "PURGE" not in joined  # metadata-only drop; data preserved
        # metadata/ folder deleted recursively
        fs = mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value
        assert fs.delete.called

    def test_apply_reports_failure(self, mock_spark):
        sql_calls = []
        mock_spark.sql.side_effect = _make_router(sql_calls, provider="iceberg", drop_raises=True)
        result = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False)
        assert result["status"] == "FAILED"
        assert result["error"]


class TestDeleteMetadataFolder:

    def test_deletes_metadata_path(self, mock_spark):
        fs = mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value
        fs.exists.return_value = True
        assert ic.delete_metadata_folder(mock_spark, "s3a://bucket/db/tbl") is True
        assert fs.delete.called

    def test_noop_when_no_metadata_folder(self, mock_spark):
        fs = mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value
        fs.exists.return_value = False
        assert ic.delete_metadata_folder(mock_spark, "s3a://bucket/db/tbl") is False
        assert not fs.delete.called


def _backup_router(sql_calls, existing, table_type="EXTERNAL", props="[]", drop_raises=False, live_provider=None):
    def router(sql):
        sql_calls.append(sql)
        s = sql.strip()
        df = MagicMock()
        name = s.split()[-1]
        if s.upper().startswith("DESCRIBE FORMATTED"):
            if name not in existing:
                raise Exception("not found")
            rows = [_row("Type", table_type), _row("Table Properties", props)]
            if name == "db.tbl" and live_provider:
                rows.append(_row("Provider", live_provider))
            df.collect.return_value = rows
        elif s.upper().startswith("DESCRIBE "):
            if name not in existing:
                raise Exception("not found")
            df.collect.return_value = []
        elif s.upper().startswith("DROP TABLE") and drop_raises:
            raise Exception("drop failed")
        else:
            df.collect.return_value = []
        return df
    return router


class TestDropBackups:

    def test_external_backup_dropped_without_purge_even_if_live_missing(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _backup_router(calls, existing={"db.tbl_backup_"})
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, drop_backups=True)
        assert r["status"] == "SKIPPED_NOT_FOUND"
        assert r["backup_results"] == [{"table": "db.tbl_backup_", "status": "DROPPED", "error": None}]
        joined = " ".join(calls).upper()
        assert "DROP TABLE IF EXISTS DB.TBL_BACKUP_" in joined
        assert "PURGE" not in joined

    def test_both_suffixes_checked(self, mock_spark):
        mock_spark.sql.side_effect = _backup_router([], existing={"db.tbl_backup_", "db.tbl__BACKUP__"})
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, drop_backups=True)
        assert [b["table"] for b in r["backup_results"]] == ["db.tbl_backup_", "db.tbl__BACKUP__"]

    def test_managed_backup_skipped(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _backup_router(calls, existing={"db.tbl_backup_"}, table_type="MANAGED")
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, drop_backups=True)
        assert r["backup_results"][0]["status"] == "SKIPPED_MANAGED_BACKUP"
        assert "DROP TABLE" not in " ".join(calls).upper()

    def test_purge_enabled_external_backup_skipped(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _backup_router(
            calls, existing={"db.tbl_backup_"}, props="[external.table.purge=true]"
        )
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, drop_backups=True)
        assert r["backup_results"][0]["status"] == "SKIPPED_MANAGED_BACKUP"
        assert "DROP TABLE" not in " ".join(calls).upper()

    def test_dry_run_does_not_drop(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _backup_router(calls, existing={"db.tbl_backup_"})
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=True, drop_backups=True)
        assert r["backup_results"][0]["status"] == "DRY_RUN"
        assert "DROP TABLE" not in " ".join(calls).upper()

    def test_flag_off_ignores_backups(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _backup_router(calls, existing={"db.tbl_backup_"})
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False)
        assert r["backup_results"] == []
        assert "BACKUP" not in " ".join(calls).upper()

    def test_backups_skipped_when_live_cleanup_failed(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _backup_router(
            calls, existing={"db.tbl", "db.tbl_backup_"}, live_provider="iceberg", drop_raises=True
        )
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, drop_backups=True)
        assert r["status"] == "FAILED"
        assert r["backup_results"] == []
        assert "TBL_BACKUP_" not in " ".join(c.upper() for c in calls if "DROP" in c.upper())

    def test_failed_backup_drop_fails_run(self, mock_spark, monkeypatch):
        mock_spark.sql.side_effect = _backup_router([], existing={"db.tbl_backup_"}, drop_raises=True)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, drop_backups=True)
        assert r["backup_results"][0]["status"] == "FAILED"
        monkeypatch.setattr(ic, "build_spark", lambda: mock_spark)
        monkeypatch.setattr(ic, "cleanup_tables", lambda *a, **k: [r])
        assert ic.main(["--tables", "db.tbl", "--apply", "--drop-backups"]) == 1


class TestCleanupTables:

    def test_processes_all_tables(self, mock_spark):
        mock_spark.sql.side_effect = _make_router([], provider="iceberg")
        results = ic.cleanup_tables(mock_spark, ["db.a", "db.b"], dry_run=True)
        assert [r["table"] for r in results] == ["db.a", "db.b"]
        assert all(r["status"] == "DRY_RUN" for r in results)


def _orphan_router(sql_calls, tables, databases=("db",), show_tables_raises=()):
    def router(sql):
        sql_calls.append(sql)
        s = sql.strip()
        up = s.upper()
        df = MagicMock()
        name = s.split()[-1].replace("`", "").replace("spark_catalog.", "")
        if up.startswith("SHOW DATABASES"):
            df.collect.return_value = [(d,) for d in databases]
        elif up.startswith("SHOW TABLES IN"):
            db = s.split()[3].replace("spark_catalog.", "").strip("`")
            tbl = s.split("'")[1]
            if db in show_tables_raises:
                raise Exception("Missing database in namespace: " + db)
            df.collect.return_value = [(db, tbl, False)] if f"{db}.{tbl}" in tables else []
        elif up.startswith("DESCRIBE FORMATTED"):
            if name not in tables:
                raise Exception("not found")
            provider, location = tables[name]
            df.collect.return_value = [_row("Provider", provider), _row("Location", location)]
        elif up.startswith("DESCRIBE "):
            if name not in tables:
                raise Exception("not found")
            df.collect.return_value = []
        else:
            df.collect.return_value = []
        return df
    return router


def _set_metadata_files(mock_spark, exists=True, names=("v1.metadata.json",)):
    fs = mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value
    fs.exists.return_value = exists
    statuses = []
    for n in names:
        st = MagicMock()
        st.getPath.return_value.getName.return_value = n
        statuses.append(st)
    fs.listStatus.return_value = statuses
    return fs


HIVE = {"db.tbl": ("hive", "s3a://bucket/db/tbl/")}


class TestRemoveOrphanMetadata:

    def test_flag_off_keeps_skipped_not_iceberg(self, mock_spark):
        fs = _set_metadata_files(mock_spark)
        mock_spark.sql.side_effect = _orphan_router([], HIVE)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "SKIPPED_NOT_ICEBERG"
        assert not fs.delete.called

    def test_dry_run(self, mock_spark):
        fs = _set_metadata_files(mock_spark)
        mock_spark.sql.side_effect = _orphan_router([], HIVE)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=True, remove_orphan_metadata=True)
        assert r["status"] == "DRY_RUN"
        assert not fs.delete.called

    def test_apply_deletes_only_metadata(self, mock_spark):
        calls = []
        fs = _set_metadata_files(mock_spark)
        mock_spark.sql.side_effect = _orphan_router(calls, HIVE)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "CLEANED_ORPHAN_METADATA"
        assert fs.delete.call_count == 1
        mock_spark._jvm.org.apache.hadoop.fs.Path.assert_any_call("s3a://bucket/db/tbl/metadata")
        assert "DROP TABLE" not in " ".join(calls).upper()

    def test_no_metadata_folder(self, mock_spark):
        fs = _set_metadata_files(mock_spark, exists=False)
        mock_spark.sql.side_effect = _orphan_router([], HIVE)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "SKIPPED_NO_ORPHAN_METADATA"
        assert not fs.delete.called

    def test_metadata_folder_without_metadata_json(self, mock_spark):
        fs = _set_metadata_files(mock_spark, names=("data.parquet",))
        mock_spark.sql.side_effect = _orphan_router([], HIVE)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "SKIPPED_NO_ORPHAN_METADATA"
        assert not fs.delete.called

    def test_unknown_location_fails(self, mock_spark):
        mock_spark.sql.side_effect = _make_router([], provider="hive", location=None)
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "FAILED"
        assert r["error"]

    def test_shared_location_blocks(self, mock_spark):
        fs = _set_metadata_files(mock_spark)
        tables = {**HIVE, "db2.tbl": ("iceberg", "s3a://bucket/db/tbl")}
        mock_spark.sql.side_effect = _orphan_router([], tables, databases=("db", "db2"))
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "SKIPPED_SHARED_LOCATION"
        assert r["error"] == "db2.tbl"
        assert not fs.delete.called

    def test_different_location_does_not_block(self, mock_spark):
        fs = _set_metadata_files(mock_spark)
        tables = {**HIVE, "db2.tbl": ("iceberg", "s3a://bucket/other/tbl")}
        mock_spark.sql.side_effect = _orphan_router([], tables, databases=("db", "db2"))
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "CLEANED_ORPHAN_METADATA"
        assert fs.delete.called

    def test_iceberg_table_path_unchanged(self, mock_spark):
        calls = []
        mock_spark.sql.side_effect = _make_router(calls, provider="iceberg")
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "CLEANED"
        assert "DROP TABLE IF EXISTS DB.TBL" in " ".join(calls).upper()

    def test_works_with_drop_backups(self, mock_spark):
        _set_metadata_files(mock_spark)
        mock_spark.sql.side_effect = _orphan_router([], HIVE)
        r = ic.cleanup_table(
            mock_spark, "db.tbl", dry_run=True, drop_backups=True, remove_orphan_metadata=True
        )
        assert r["status"] == "DRY_RUN"
        assert r["backup_results"] == []

    def test_parse_args_accepts_flag(self):
        assert ic.parse_args(["--tables", "db.t", "--remove-orphan-metadata"]).remove_orphan_metadata
        assert not ic.parse_args(["--tables", "db.t"]).remove_orphan_metadata


class TestSharedLocationRobustness:

    def test_empty_database_name_skipped(self, mock_spark):
        calls = []
        _set_metadata_files(mock_spark)
        mock_spark.sql.side_effect = _orphan_router(calls, HIVE, databases=("db", "", "  "))
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=True, remove_orphan_metadata=True)
        assert r["status"] == "DRY_RUN"
        assert not [c for c in calls if c.startswith("SHOW TABLES")]

    def test_failing_database_skipped_and_table_still_dry_run(self, mock_spark):
        _set_metadata_files(mock_spark)
        mock_spark.sql.side_effect = _orphan_router(
            [], HIVE, databases=("db", "bad"), show_tables_raises=("bad",)
        )
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=True, remove_orphan_metadata=True)
        assert r["status"] == "DRY_RUN"
        assert r["error"] is None

    def test_shared_table_detected_after_earlier_database_raised(self, mock_spark):
        fs = _set_metadata_files(mock_spark)
        tables = {**HIVE, "db3.tbl": ("iceberg", "s3a://bucket/db/tbl")}
        mock_spark.sql.side_effect = _orphan_router(
            [], tables, databases=("db", "bad", "db3"), show_tables_raises=("bad",)
        )
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "SKIPPED_SHARED_LOCATION"
        assert r["error"] == "db3.tbl"
        assert not fs.delete.called

    def test_identifiers_are_backtick_quoted(self, mock_spark):
        calls = []
        _set_metadata_files(mock_spark)
        tables = {**HIVE, "we`ird.tbl": ("iceberg", "s3a://bucket/other")}
        mock_spark.sql.side_effect = _orphan_router(calls, tables, databases=("db", "we`ird"))
        ic.cleanup_table(mock_spark, "db.tbl", dry_run=True, remove_orphan_metadata=True)
        assert any(c.startswith("SHOW TABLES IN spark_catalog.`we``ird` LIKE") for c in calls)
        assert not any(c.startswith("SHOW TABLES IN spark_catalog.`db`") for c in calls)

    def test_database_named_like_catalog_uses_spark_catalog(self, mock_spark):
        calls = []
        fs = _set_metadata_files(mock_spark)
        tables = {**HIVE, "iceberg.tbl": ("iceberg", "s3a://bucket/db/tbl")}
        mock_spark.sql.side_effect = _orphan_router(calls, tables, databases=("db", "iceberg"))
        r = ic.cleanup_table(mock_spark, "db.tbl", dry_run=False, remove_orphan_metadata=True)
        assert r["status"] == "SKIPPED_SHARED_LOCATION"
        assert r["error"] == "iceberg.tbl"
        assert any(c.startswith("SHOW TABLES IN spark_catalog.`iceberg` LIKE") for c in calls)
        assert any("spark_catalog.`iceberg`.`tbl`" in c for c in calls)
        assert not fs.delete.called
