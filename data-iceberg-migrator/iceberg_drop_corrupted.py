"""
Iceberg corrupted-table drop script (standalone — NOT an Airflow DAG).

Drops Iceberg tables whose metastore entry still exists but whose current
``metadata_location`` file is missing, so Iceberg cannot load them and
``iceberg_cleanup.py`` cannot describe them. Data files are never deleted.

Tables whose metadata file is present are skipped: use ``iceberg_cleanup.py``.

USAGE
-----
    spark-submit iceberg_drop_corrupted.py --tables db1.tbl_a,db1.tbl_b            # dry run
    spark-submit iceberg_drop_corrupted.py --tables db1.tbl_a --apply              # execute
    spark-submit iceberg_drop_corrupted.py --database db1 --tables tbl_a --apply --delete-metadata-folder
"""

import argparse
import logging
import sys

logger = logging.getLogger("iceberg_drop_corrupted")


def get_metastore_table(spark, db: str, tbl: str):
    catalog = spark._jsparkSession.sharedState().externalCatalog()
    try:
        return catalog.getTable(db, tbl)
    except Exception as e:  # noqa: BLE001
        text = f"{type(e).__name__} {e}".lower()
        if any(m in text for m in ("nosuchtable", "table_or_view_not_found", "not found", "cannot be found")):
            return None
        raise


def _jmap_get(jmap, key):
    value = jmap.get(key)
    if value is None:
        return None
    if hasattr(value, "isDefined"):
        return value.get() if value.isDefined() else None
    return value


def _table_info(table):
    props = table.properties()
    table_type = _jmap_get(props, "table_type")
    metadata_location = _jmap_get(props, "metadata_location")
    location = None
    try:
        location = str(table.location().toString())
    except Exception:  # noqa: BLE001
        location = None
    return (
        str(table_type) if table_type else None,
        str(metadata_location) if metadata_location else None,
        location,
    )


def metadata_file_exists(spark, metadata_location: str) -> bool:
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(metadata_location), spark._jsc.hadoopConfiguration()
    )
    return bool(fs.exists(jvm.org.apache.hadoop.fs.Path(metadata_location)))


def _metastore_uri(spark) -> str | None:
    for key in ("spark.sql.catalog.spark_catalog.uri", "spark.hadoop.hive.metastore.uris"):
        try:
            value = spark.conf.get(key, None)
        except Exception:  # noqa: BLE001
            value = None
        if value:
            return str(value)
    value = spark._jsc.hadoopConfiguration().get("hive.metastore.uris")
    return str(value) if value else None


def _fallback_allowed(table) -> bool:
    if str(table.tableType().name()).upper() != "EXTERNAL":
        return False
    purge = _jmap_get(table.properties(), "external.table.purge")
    return str(purge).strip().lower() != "true"


def drop_table(spark, db: str, tbl: str, table=None) -> None:
    jvm = spark._jvm
    try:
        catalog = jvm.org.apache.iceberg.hive.HiveCatalog()
        catalog.setConf(spark._jsc.hadoopConfiguration())
        properties = jvm.java.util.HashMap()
        uri = _metastore_uri(spark)
        if uri:
            properties.put("uri", uri)
        catalog.initialize("hive", properties)
        identifier = jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"{db}.{tbl}")
        if catalog.dropTable(identifier, False) is False:
            raise RuntimeError("HiveCatalog.dropTable returned false")
        logger.info(f"[drop_corrupted] Dropped via HiveCatalog (no purge): {db}.{tbl}")
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[drop_corrupted] HiveCatalog drop failed for {db}.{tbl} ({e}); considering externalCatalog")
        if table is None or not _fallback_allowed(table):
            raise RuntimeError(
                f"HiveCatalog drop failed for {db}.{tbl} ({e}) and the externalCatalog fallback would "
                f"delete data files (table is managed or external.table.purge=true); drop the table manually"
            ) from e
        spark._jsparkSession.sharedState().externalCatalog().dropTable(db, tbl, False, False)
        logger.info(f"[drop_corrupted] Dropped via externalCatalog: {db}.{tbl}")
    if get_metastore_table(spark, db, tbl) is not None:
        raise RuntimeError(f"{db}.{tbl} still exists in the metastore after drop")


def delete_metadata_folder(spark, location: str) -> bool:
    metadata_path = location.rstrip("/") + "/metadata"
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(location), spark._jsc.hadoopConfiguration()
    )
    path = jvm.org.apache.hadoop.fs.Path(metadata_path)
    if not fs.exists(path):
        logger.info(f"[drop_corrupted] No metadata/ folder at {metadata_path} — nothing to delete")
        return False
    fs.delete(path, True)
    logger.info(f"[drop_corrupted] Deleted metadata folder: {metadata_path}")
    return True


def drop_corrupted_table(spark, full_name: str, dry_run: bool = True, delete_metadata: bool = False) -> dict:
    result = {
        "table": full_name,
        "status": None,
        "location": None,
        "metadata_location": None,
        "error": None,
    }
    db, tbl = full_name.split(".", 1)

    try:
        table = get_metastore_table(spark, db, tbl)
        if table is None:
            result["status"] = "SKIPPED_NOT_FOUND"
            logger.warning(f"[drop_corrupted] {full_name}: not found — skipping")
            return result

        table_type, metadata_location, location = _table_info(table)
        result["location"] = location
        result["metadata_location"] = metadata_location

        if (table_type or "").upper() != "ICEBERG":
            result["status"] = "SKIPPED_NOT_ICEBERG"
            logger.info(f"[drop_corrupted] {full_name}: not an Iceberg table — skipping")
            return result

        if metadata_location and metadata_file_exists(spark, metadata_location):
            result["status"] = "SKIPPED_METADATA_PRESENT"
            logger.info(
                f"[drop_corrupted] {full_name}: metadata file present at {metadata_location} — "
                f"table is not corrupted; use iceberg_cleanup.py instead"
            )
            return result

        if dry_run:
            result["status"] = "DRY_RUN"
            logger.info(
                f"[drop_corrupted] DRY RUN — would drop {full_name} (missing metadata "
                f"{metadata_location or '<none recorded>'})"
                + (f" and delete {location}/metadata" if delete_metadata else "")
            )
            return result

        drop_table(spark, db, tbl, table)
        if delete_metadata:
            if location:
                delete_metadata_folder(spark, location)
            else:
                logger.warning(f"[drop_corrupted] {full_name}: location unknown — metadata folder not deleted")
        result["status"] = "DROPPED"
    except Exception as e:  # noqa: BLE001
        result["status"] = "FAILED"
        result["error"] = str(e)[:2000]
        logger.error(f"[drop_corrupted] {full_name}: FAILED — {result['error']}")
    return result


def drop_corrupted_tables(spark, tables, dry_run: bool = True, delete_metadata: bool = False) -> list:
    return [drop_corrupted_table(spark, t, dry_run=dry_run, delete_metadata=delete_metadata) for t in tables]


def resolve_tables(database: str | None, tables_arg: str) -> list:
    names = [t.strip() for t in (tables_arg or "").split(",") if t.strip()]
    resolved = []
    for name in names:
        if "." in name:
            resolved.append(name)
        elif database:
            resolved.append(f"{database}.{name}")
        else:
            raise ValueError(f"Table '{name}' is not fully qualified (db.table) and no --database was provided")
    return resolved


def build_spark(app_name: str = "iceberg_drop_corrupted"):
    from pyspark.sql import SparkSession

    return SparkSession.builder.appName(app_name).enableHiveSupport().getOrCreate()


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description=(
            "Drop Iceberg tables whose metadata file is missing (corrupted). "
            "Data files are never deleted."
        )
    )
    parser.add_argument("--tables", required=True, help="Comma-separated table names (db.table, or bare with --database)")
    parser.add_argument("--database", default=None, help="Optional database to qualify bare table names")
    parser.add_argument("--apply", action="store_true", help="Actually drop tables (default: dry run)")
    parser.add_argument(
        "--delete-metadata-folder",
        action="store_true",
        help="After dropping, delete <location>/metadata only (requires --apply)",
    )
    return parser.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(sys.argv[1:] if argv is None else argv)
    dry_run = not args.apply

    tables = resolve_tables(args.database, args.tables)
    if not tables:
        logger.error("No tables to process")
        return 2

    logger.info(f"iceberg_drop_corrupted starting | mode={'DRY RUN' if dry_run else 'APPLY'} | tables={tables}")
    if dry_run:
        logger.info("DRY RUN — no changes will be made. Re-run with --apply to execute.")

    spark = build_spark()
    try:
        results = drop_corrupted_tables(
            spark, tables, dry_run=dry_run, delete_metadata=args.delete_metadata_folder
        )
    finally:
        spark.stop()

    logger.info("=" * 60)
    logger.info("iceberg_drop_corrupted summary")
    for r in results:
        logger.info(f"  {r['table']}: {r['status']}" + (f" — {r['error']}" if r.get("error") else ""))
    logger.info("=" * 60)

    return 1 if any(r["status"] == "FAILED" for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
