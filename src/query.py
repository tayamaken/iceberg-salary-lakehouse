"""Read-only inspection of the completed lab through its shared Spark SQL catalog."""
import argparse
from pathlib import Path
from pipeline import spark_session

parser = argparse.ArgumentParser()
parser.add_argument('query', nargs='?', default='SELECT * FROM lake.gold.skill_salaries.refs')
args = parser.parse_args()
sql = args.query.strip()
if not sql.lower().startswith(('select ', 'show ', 'describe ', 'explain ')) or ';' in sql.rstrip(';'):
    raise SystemExit('Use a single SELECT, SHOW, DESCRIBE or EXPLAIN statement.')
spark = spark_session(Path('/app/lakehouse/catalog.db'), Path('/app/lakehouse/warehouse'))
spark.sparkContext.setLogLevel('WARN')
try:
    spark.sql(sql).show(100, truncate=False)
finally:
    spark.stop()
