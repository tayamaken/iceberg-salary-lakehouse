"""Regression: PyIceberg commits must be visible to Spark's SQLite JDBC reader."""
import sys
from pathlib import Path
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from pipeline import fresh_reader, open_catalog, spark_session


def test_cross_engine_commits_and_tag(tmp_path):
    catalog = open_catalog(tmp_path / 'catalog.db', tmp_path / 'warehouse')
    for ns in ('bronze', 'silver', 'gold'):
        catalog.create_namespace(ns)
    data = pa.table({'value': [30]})
    bronze = catalog.create_table('bronze.sample', data.schema)
    bronze.append(data)
    spark = spark_session(tmp_path / 'catalog.db', tmp_path / 'warehouse')
    spark.sparkContext.setLogLevel('ERROR')
    try:
        assert spark.sql('SELECT value FROM lake.bronze.sample').first().value == 30
        silver = catalog.create_table('silver.sample', data.schema)
        silver.append(data)
        spark = fresh_reader(spark)
        assert spark.sql('SELECT value FROM lake.silver.sample').first().value == 30
        gold = catalog.create_table('gold.sample', data.schema)
        gold.append(data)
        with gold.manage_snapshots() as update:
            update.create_tag(gold.current_snapshot().snapshot_id, 'hw3')
        spark = fresh_reader(spark)
        assert spark.sql('SELECT value FROM lake.gold.sample').first().value == 30
        gold.overwrite(pa.table({'value': [10]}))
        spark = fresh_reader(spark)
        assert spark.sql('SELECT value FROM lake.gold.sample').first().value == 10
        assert spark.sql("SELECT value FROM lake.gold.sample VERSION AS OF 'hw3'").first().value == 30
    finally:
        spark.stop()
