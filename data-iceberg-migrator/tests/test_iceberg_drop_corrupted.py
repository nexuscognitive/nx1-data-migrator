"""Tests for the standalone iceberg_drop_corrupted script."""

from unittest.mock import MagicMock

import iceberg_drop_corrupted as idc
import pytest


def _table(props, location="s3a://bucket/db/tbl", table_type="EXTERNAL"):
    t = MagicMock()
    t.tableType.return_value.name.return_value = table_type
    t.properties.return_value.get.side_effect = lambda k: props.get(k)
    t.location.return_value.toString.return_value = location
    return t


def _spark(mock_spark, table=None, raises=None, metadata_exists=False, still_present=False):
    catalog = mock_spark._jsparkSession.sharedState.return_value.externalCatalog.return_value
    if raises:
        catalog.getTable.side_effect = raises
    else:
        after = table if still_present else None
        catalog.getTable.side_effect = [table] + [after] * 3
    fs = mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value
    fs.exists.return_value = metadata_exists
    return catalog, fs


ICE = {"table_type": "ICEBERG", "metadata_location": "s3a://bucket/db/tbl/metadata/00001.json"}


class TestDropCorruptedTable:

    def test_not_found(self, mock_spark):
        catalog, _ = _spark(mock_spark, raises=Exception("NoSuchTableException"))
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "SKIPPED_NOT_FOUND"
        assert not catalog.dropTable.called

    def test_spark4_not_found_after_drop_counts_as_dropped(self, mock_spark):
        catalog = mock_spark._jsparkSession.sharedState.return_value.externalCatalog.return_value
        gone = Exception("[TABLE_OR_VIEW_NOT_FOUND] The table or view `spark_catalog`.`db`.`tbl` cannot be found.")
        catalog.getTable.side_effect = [_table(ICE), gone, gone]
        mock_spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value.exists.return_value = False
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "DROPPED"

    def test_identifier_built_with_parse(self, mock_spark):
        _spark(mock_spark, table=_table(ICE))
        idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        ti = mock_spark._jvm.org.apache.iceberg.catalog.TableIdentifier
        ti.parse.assert_called_once_with("db.tbl")
        assert not ti.of.called

    def test_not_iceberg(self, mock_spark):
        catalog, _ = _spark(mock_spark, table=_table({"table_type": "HIVE"}))
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "SKIPPED_NOT_ICEBERG"
        assert not catalog.dropTable.called

    def test_metadata_present_is_skipped(self, mock_spark):
        catalog, _ = _spark(mock_spark, table=_table(ICE), metadata_exists=True)
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "SKIPPED_METADATA_PRESENT"
        assert not catalog.dropTable.called

    def test_dry_run_makes_no_changes(self, mock_spark):
        catalog, fs = _spark(mock_spark, table=_table(ICE))
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=True, delete_metadata=True)
        assert r["status"] == "DRY_RUN"
        assert not catalog.dropTable.called
        assert not fs.delete.called

    def test_apply_drops_via_hive_catalog_without_purge(self, mock_spark):
        catalog, fs = _spark(mock_spark, table=_table(ICE))
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "DROPPED"
        hive_catalog = mock_spark._jvm.org.apache.iceberg.hive.HiveCatalog.return_value
        args = hive_catalog.dropTable.call_args.args
        assert args[1] is False
        assert not catalog.dropTable.called
        assert not fs.delete.called

    def test_apply_falls_back_to_external_catalog(self, mock_spark):
        catalog, _ = _spark(mock_spark, table=_table(ICE))
        mock_spark._jvm.org.apache.iceberg.hive.HiveCatalog.return_value.dropTable.side_effect = Exception("x")
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "DROPPED"
        catalog.dropTable.assert_called_once_with("db", "tbl", False, False)

    def test_hive_catalog_false_triggers_fallback(self, mock_spark):
        catalog, _ = _spark(mock_spark, table=_table(ICE))
        mock_spark._jvm.org.apache.iceberg.hive.HiveCatalog.return_value.dropTable.return_value = False
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "DROPPED"
        catalog.dropTable.assert_called_once_with("db", "tbl", False, False)

    @pytest.mark.parametrize("props_extra,table_type", [
        ({"external.table.purge": "TRUE"}, "EXTERNAL"),
        ({}, "MANAGED"),
    ])
    def test_fallback_refused_when_it_would_delete_data(self, mock_spark, props_extra, table_type):
        catalog, _ = _spark(mock_spark, table=_table({**ICE, **props_extra}, table_type=table_type))
        mock_spark._jvm.org.apache.iceberg.hive.HiveCatalog.return_value.dropTable.return_value = False
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "FAILED"
        assert "manually" in r["error"]
        assert not catalog.dropTable.called

    def test_table_still_present_after_drop_fails(self, mock_spark):
        _spark(mock_spark, table=_table(ICE), still_present=True)
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "FAILED"
        assert "still exists" in r["error"]

    def test_uri_from_spark_conf(self, mock_spark):
        _spark(mock_spark, table=_table(ICE))
        mock_spark.conf.get.side_effect = lambda k, d=None: "thrift://ms:9083" if k == "spark.hadoop.hive.metastore.uris" else None
        idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        props = mock_spark._jvm.java.util.HashMap.return_value
        props.put.assert_called_once_with("uri", "thrift://ms:9083")

    def test_uri_falls_back_to_hadoop_conf(self, mock_spark):
        _spark(mock_spark, table=_table(ICE))
        mock_spark.conf.get.side_effect = lambda k, d=None: None
        mock_spark._jsc.hadoopConfiguration.return_value.get.return_value = "thrift://hc:9083"
        idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        mock_spark._jvm.java.util.HashMap.return_value.put.assert_called_once_with("uri", "thrift://hc:9083")

    def test_delete_metadata_folder_only(self, mock_spark):
        _, fs = _spark(mock_spark, table=_table(ICE))
        fs.exists.side_effect = [False, True]
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False, delete_metadata=True)
        assert r["status"] == "DROPPED"
        fs.delete.assert_called_once()
        deleted = mock_spark._jvm.org.apache.hadoop.fs.Path.call_args_list[-1].args[0]
        assert deleted == "s3a://bucket/db/tbl/metadata"

    def test_failure_reported(self, mock_spark):
        catalog, _ = _spark(mock_spark, table=_table(ICE))
        mock_spark._jvm.org.apache.iceberg.hive.HiveCatalog.return_value.dropTable.side_effect = Exception("x")
        catalog.dropTable.side_effect = Exception("boom")
        r = idc.drop_corrupted_table(mock_spark, "db.tbl", dry_run=False)
        assert r["status"] == "FAILED"
        assert "boom" in r["error"]


class TestResolveAndMain:

    def test_resolve_tables(self):
        assert idc.resolve_tables("db", "a, x.b") == ["db.a", "x.b"]
        with pytest.raises(ValueError):
            idc.resolve_tables(None, "a")

    def test_parse_args_defaults_to_dry_run(self):
        args = idc.parse_args(["--tables", "db.a"])
        assert args.apply is False
        assert args.delete_metadata_folder is False
