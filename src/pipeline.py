"""HW6: CSV -> Iceberg/SQLite -> distributed PySpark -> versioned gold."""
import argparse
import csv
import hashlib
import json
import sqlite3
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.storagelevel import StorageLevel

ROLE = "Программист, разработчик"
TABLES = {layer: f"{layer}.{'skill_salaries' if layer == 'gold' else 'vacancies'}" for layer in ('bronze', 'silver', 'gold')}


def open_catalog(db, warehouse):
    catalog = load_catalog('lake', type='sql', uri=f'sqlite:///{db}?timeout=60', warehouse=warehouse.as_uri())
    # WAL permits PyIceberg commits while Spark retains a SQLite read transaction.
    connection = sqlite3.connect(db)
    try:
        connection.execute('PRAGMA journal_mode=WAL').fetchone()
    finally:
        connection.close()
    return catalog


def fresh_reader(spark):
    # A SQLite JDBC reader can retain its original WAL view in its connection pool.
    # A new SQL session creates a new catalog/pool without restarting SparkContext.
    return spark.newSession()


def spark_session(db, warehouse):
    return (SparkSession.builder.master('local[2]').appName('HW6 Java salary lakehouse')
            .config('spark.jars', '/opt/iceberg/iceberg.jar,/opt/iceberg/sqlite.jar')
            .config('spark.driver.memory', '640m')
            .config('spark.sql.shuffle.partitions', '4')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
            .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
            .config('spark.sql.catalog.lake.catalog-impl', 'org.apache.iceberg.jdbc.JdbcCatalog')
            .config('spark.sql.catalog.lake.uri', f'jdbc:sqlite:{db}')
            .config('spark.sql.catalog.lake.warehouse', warehouse.as_uri())
            .config('spark.sql.catalog.lake.jdbc.schema-version', 'V1')
            .config('spark.sql.catalog.lake.jdbc.busy_timeout', '60000')
            .config('spark.sql.catalog.lake.cache-enabled', 'false')
            .config('spark.ui.enabled', 'false').getOrCreate())


def number(column):
    return F.regexp_replace(F.regexp_replace(F.trim(F.col(column)), '[ \\u00a0]', ''), ',', '.').cast('double')


def clean(bronze, as_of):
    """All selection, casts, skill normalization and salary arithmetic run in Spark."""
    df = bronze.filter((F.instr(F.lower(F.trim('name')), 'java') > 0) & (F.trim('role') == ROLE))
    df = (df.withColumn('salary_from_raw', F.col('salary_from')).withColumn('salary_to_raw', F.col('salary_to'))
          .withColumn('salary_from', number('salary_from'))
          .withColumn('salary_to', number('salary_to'))
          .withColumn('published_at', F.to_date('published_at'))
          .withColumn('snapshot_date', F.to_date('snapshot_date'))
          .withColumn('gross_raw', F.lower(F.trim('gross')))
          .withColumn('currency', F.upper(F.trim('currency')))
          .withColumn('gross', F.when(F.col('gross_raw').isin('true', '1'), F.lit(True))
                      .when(F.col('gross_raw').isin('false', '0'), F.lit(False)))
          .withColumn('skills_raw', F.col('key_skills'))
          .withColumn('key_skills', F.array_sort(F.array_distinct(F.filter(
              F.transform(F.split(F.coalesce('key_skills', F.lit('')), ';'), lambda s: F.lower(F.trim(s))),
              lambda s: F.length(s) > 0))))
          .withColumn('salary_source', F.when(F.col('salary_from').isNotNull() & F.col('salary_to').isNotNull(),
                                            (F.col('salary_from') + F.col('salary_to')) / 2)
                      .otherwise(F.coalesce('salary_from', 'salary_to'))))

    # 1. Required fields identify a vacancy and its segment; empty IDs/names break traceability.
    required = (F.length(F.trim(F.coalesce('vacancy_id', F.lit('')))) > 0) & (F.length(F.trim(F.coalesce('name', F.lit('')))) > 0)
    # 2. Invalid/future publication dates would create meaningless monthly partitions.
    dates = F.col('published_at').isNotNull() & (F.col('published_at') <= F.lit(as_of).cast('date'))
    # 3. Empty tokens and repeated skills inflate combinations. No skills is allowed and counted separately.
    skills = (F.size('key_skills') == F.size(F.array_distinct('key_skills'))) & ~F.exists('key_skills', lambda s: F.length(s) == 0)
    # 4. Inverted, negative and non-finite salary bounds cannot be a legitimate interval.
    bounds = ((F.col('salary_from').isNull() | ((F.col('salary_from') >= 0) & ~F.isnan('salary_from') & (F.col('salary_from') < float('inf')))) &
              (F.col('salary_to').isNull() | ((F.col('salary_to') >= 0) & ~F.isnan('salary_to') & (F.col('salary_to') < float('inf')))) &
              (F.col('salary_from').isNull() | F.col('salary_to').isNull() | (F.col('salary_from') <= F.col('salary_to'))))
    # 5. Currency and tax flag are required only for a supplied salary. Unknown values stay out of RUB medians.
    known = F.col('salary_source').isNull() | (F.col('currency').isin('RUR', 'RUB') & F.col('gross').isNotNull())
    df = df.withColumn('salary_net', F.when(bounds & known & F.col('salary_source').isNotNull(),
                                          F.col('salary_source') * F.when(F.col('gross'), F.lit(0.87)).otherwise(F.lit(1.0))))
    # 6. Implausible net monthly salaries (unit mistakes/outliers) must not distort the median.
    salary_range = F.col('salary_net').isNull() | F.col('salary_net').between(10000, 2000000)
    # 7. A failed numeric cast must be distinguished from an absent salary bound.
    numeric = ((F.col('salary_from_raw').isNull() | (F.length(F.trim('salary_from_raw')) == 0) | F.col('salary_from').isNotNull()) &
               (F.col('salary_to_raw').isNull() | (F.length(F.trim('salary_to_raw')) == 0) | F.col('salary_to').isNotNull()))
    rules = {'required_fields': required, 'publication_date': dates, 'normalized_skills': skills,
             'salary_numeric': numeric,
             'salary_bounds': bounds, 'salary_currency_and_gross': known, 'salary_range': salary_range}
    for name, condition in rules.items():
        df = df.withColumn('dq_' + name, F.coalesce(condition, F.lit(False)))
    # Keep vacancies without salary, foreign currency or invalid salary: they still count in skill demand.
    # Anomalous salary is masked, whereas structurally invalid records are quarantined.
    return df.withColumn('salary_net', F.when(numeric & bounds & known & salary_range, F.col('salary_net'))).withColumn(
        'record_valid', F.col('dq_required_fields') & F.col('dq_publication_date') & F.col('dq_normalized_skills'))


def combinations(df):
    """Native Spark SQL index combinations; no Python UDF or driver-side combinatorial work."""
    base = df.select('vacancy_id', 'key_skills', 'salary_net')
    singles = base.select('vacancy_id', 'salary_net', F.posexplode('key_skills').alias('i', 's1'), 'key_skills')
    one = singles.select('vacancy_id', 'salary_net', F.array('s1').alias('skills'))
    pairs = singles.select('*', F.posexplode('key_skills').alias('j', 's2')).filter('i < j')
    two = pairs.select('vacancy_id', 'salary_net', F.array('s1', 's2').alias('skills'))
    three = (pairs.select('*', F.posexplode('key_skills').alias('k', 's3')).filter('j < k')
             .select('vacancy_id', 'salary_net', F.array('s1', 's2', 's3').alias('skills')))
    return one.unionByName(two).unionByName(three).withColumn('stack_size', F.size('skills'))


def aggregate(df):
    return combinations(df).groupBy('stack_size', 'skills').agg(
        F.count('*').alias('vacancy_count'), F.count('salary_net').alias('salary_count'),
        F.expr('percentile(salary_net, 0.5)').alias('exact_median'))


def mart(aggregated, minimum):
    return aggregated.select('stack_size', 'skills', 'vacancy_count', 'salary_count',
                             F.when(F.col('salary_count') >= minimum, F.col('exact_median')).alias('median_salary'),
                             F.lit(minimum).alias('min_salary_count'))


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')


def save_csv(df, path, order=None):
    rows = (df.orderBy(*order) if order else df).collect()
    with path.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=df.columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, list) else v for k, v in row.asDict().items()})


def arrow(df):
    """Bounded silver/gold driver bridge only; calculations have already completed in Spark."""
    schema = pa.schema([pa.field(f.name, T_ARROW[f.dataType.typeName()]) for f in df.schema])
    return pa.Table.from_pylist([r.asDict() for r in df.collect()], schema=schema)


T_ARROW = {'string': pa.string(), 'date': pa.date32(), 'boolean': pa.bool_(), 'double': pa.float64(),
           'long': pa.int64(), 'integer': pa.int32(), 'array': pa.list_(pa.string())}


def create_table(catalog, name, data, partition=False):
    # create_table accepts an Arrow schema and assigns stable Iceberg field IDs itself.
    table = catalog.create_table(name, schema=data.schema, properties={'format-version': '2', 'write.format.default': 'parquet'})
    if partition:
        with table.update_spec() as spec:
            spec.add_field('published_at', 'month', 'publication_month')
    table.append(data)
    return table


def compare_hw3(spark, raw_segment, baseline, results):
    """Reproduce the *actual* HW3 salary rules before explaining the new methodology."""
    old = (raw_segment.filter(F.upper(F.trim('currency')) == 'RUR')
           .withColumn('salary_net', F.when(F.col('salary_from').isNotNull() & F.col('salary_to').isNotNull(),
                                          (F.col('salary_from') + F.col('salary_to')) / 2)
                       .otherwise(F.coalesce('salary_from', 'salary_to')))
           .filter('dq_salary_bounds AND salary_net IS NOT NULL AND size(key_skills) > 0'))
    agg = aggregate(old).persist(StorageLevel.DISK_ONLY)
    save_csv(agg.select('stack_size', 'skills', F.col('salary_count').alias('hw3_salary_count'),
                       F.col('exact_median').alias('hw3_original_median')), results / 'hw3_salary_reproduced.csv')
    summary = {}
    for size, filename in [(1, 'skills_salary.csv'), (2, 'pairs_salary.csv'), (3, 'triples_salary.csv')]:
        expected = spark.read.option('header', True).option('escape', '"').option('inferSchema', True).csv(str(baseline / 'salary/skill_combinations' / filename))
        actual = (agg.filter((F.col('stack_size') == size) & (F.col('salary_count') >= 5))
                  .select(F.concat_ws(' + ', 'skills').alias('combination'), F.col('salary_count').alias('actual_count'),
                          F.round('exact_median', 2).alias('actual_median')))
        joined = expected.select('combination', 'vacancy_count', 'median_salary').join(actual, 'combination', 'full')
        mismatch = joined.filter(F.col('vacancy_count').isNull() | F.col('actual_count').isNull() |
                                 (F.col('vacancy_count') != F.col('actual_count')) |
                                 (F.abs(F.col('median_salary') - F.col('actual_median')) > 0.011))
        n = mismatch.count()
        if n:
            save_csv(mismatch, results / f'hw3_salary_mismatches_{size}.csv')
        top = (expected.orderBy(F.desc('median_salary'), F.desc('vacancy_count'), 'combination').limit(10)
               .join(actual, 'combination').orderBy(F.desc('median_salary'), F.desc('vacancy_count'), 'combination'))
        save_csv(top, results / f'hw3_salary_top10_{size}.csv')
        summary[str(size)] = {'expected_groups': expected.count(), 'reproduced_groups': actual.count(), 'mismatches': n}
    agg.unpersist()
    return summary


def run(args):
    started = time.monotonic()
    root = Path(args.root).resolve()
    lake = root / 'lakehouse'
    lake.mkdir(parents=True, exist_ok=True)
    db, warehouse = lake / 'catalog.db', lake / 'warehouse'
    if db.exists():
        raise SystemExit('Catalog already exists. Choose a new --root to preserve previous snapshots.')
    results = root / 'results'
    results.mkdir(parents=True, exist_ok=True)
    catalog = open_catalog(db, warehouse)
    for ns in TABLES:
        catalog.create_namespace(ns)
    spark = spark_session(db, warehouse)
    spark.sparkContext.setLogLevel('WARN')
    metrics = {'as_of': args.as_of, 'segment': {'name_contains': 'java', 'role': ROLE},
               'started_at': datetime.now(timezone.utc).isoformat(), 'versions': {}}
    import importlib.metadata
    metrics['versions'] = {name: importlib.metadata.version(name) for name in ['pyspark', 'pyiceberg', 'pyarrow']}
    source = Path(args.source).resolve()
    digest = hashlib.sha256()
    with source.open('rb') as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b''):
            digest.update(chunk)
    metrics['source'] = {'path': str(source), 'bytes': source.stat().st_size, 'sha256': digest.hexdigest()}
    with source.open(encoding='utf-8-sig', newline='') as stream:
        fields = next(csv.reader(stream))
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in fields])
    raw = (spark.read.schema(schema).option('header', True).option('multiLine', True)
           .option('quote', '"').option('escape', '"').option('mode', 'FAILFAST').csv(str(source)))
    staging = lake / 'bronze_parquet'
    raw.repartition(4).write.mode('error').parquet(str(staging))
    bronze_schema = pa.schema([pa.field(name, pa.string()) for name in fields])
    bronze_table = catalog.create_table(TABLES['bronze'], schema=bronze_schema,
                                        properties={'format-version': '2', 'write.format.default': 'parquet'})
    bronze_table.add_files([p.as_uri() for p in staging.glob('*.parquet')])
    # add_files references Parquet files retained under lakehouse; the archive includes them.
    bronze = spark.sql('SELECT * FROM lake.bronze.vacancies')
    metrics['bronze_rows'] = bronze.count()
    print('BRONZE', metrics['bronze_rows'], flush=True)
    typed = clean(bronze, args.as_of).persist(StorageLevel.DISK_ONLY)
    metrics['segment_rows'] = typed.count()
    dq_names = [c for c in typed.columns if c.startswith('dq_')]
    metrics['quality'] = typed.agg(*[F.sum((~F.col(c)).cast('long')).alias(c) for c in dq_names]).first().asDict()
    metrics['no_skills'] = typed.filter('size(key_skills) = 0').count()
    duplicates = typed.groupBy('vacancy_id').count().filter('count > 1')
    metrics['duplicate_ids'] = duplicates.count()
    if metrics['duplicate_ids']:
        raise ValueError('Duplicate vacancy IDs: define snapshot deduplication before continuing.')
    invalid = typed.filter('NOT record_valid')
    metrics['quarantined_rows'] = invalid.count()
    save_csv(invalid.select('vacancy_id', *dq_names), results / 'quarantine.csv')
    silver = typed.filter('record_valid').drop('record_valid', 'skills_raw', 'gross_raw', 'salary_from_raw', 'salary_to_raw', *dq_names)
    silver_table = create_table(catalog, TABLES['silver'], arrow(silver), partition=True)
    metrics['silver_rows'] = silver.count()
    metrics['salary_rows'] = silver.filter('salary_net IS NOT NULL').count()
    metrics['hw3_salary_comparison'] = compare_hw3(spark, typed, Path(args.baseline), results)
    print('SILVER', metrics['silver_rows'], 'DQ', metrics['quality'], flush=True)
    # Re-read the committed Iceberg silver table through Spark SQL (the selected extension).
    spark = fresh_reader(spark)
    committed = spark.sql('SELECT * FROM lake.silver.vacancies')
    ag = aggregate(committed).persist(StorageLevel.DISK_ONLY)
    metrics['gold_rows'] = ag.count()
    for size, filename in [(1, 'skills.csv'), (2, 'skill_pairs.csv'), (3, 'skill_triples.csv')]:
        old = spark.read.option('header', True).option('escape', '"').option('inferSchema', True).csv(str(Path(args.baseline) / 'mapreduce' / filename))
        skill_cols = ['skill'] if size == 1 else [f'skill_{i}' for i in range(1, size + 1)]
        old = old.select(F.array(*skill_cols).alias('skills'), F.col('vacancy_count').alias('old_count'))
        check = ag.filter(F.col('stack_size') == size).join(old, 'skills', 'full')
        mismatch = check.filter(F.col('vacancy_count').isNull() | F.col('old_count').isNull() | (F.col('vacancy_count') != F.col('old_count'))).count()
        metrics.setdefault('hw3_frequency_comparison', {})[str(size)] = {'groups': old.count(), 'mismatches': mismatch}
    gold30 = mart(ag, 30)
    gold_table = create_table(catalog, TABLES['gold'], arrow(gold30))
    old_id = gold_table.current_snapshot().snapshot_id
    with gold_table.manage_snapshots() as updates:
        updates.create_tag(old_id, 'hw3')
    # Actual overwrite of the same Iceberg table, preserving files referenced by the hw3 tag.
    gold_table.overwrite(arrow(mart(ag, 10)), snapshot_properties={'rule': 'salary_count >= 10'})
    new_id = gold_table.current_snapshot().snapshot_id
    with gold_table.manage_snapshots() as updates:
        updates.create_tag(new_id, 'threshold10')
    spark = fresh_reader(spark)
    old_df = spark.sql("SELECT * FROM lake.gold.skill_salaries VERSION AS OF 'hw3'")
    new_df = spark.sql('SELECT * FROM lake.gold.skill_salaries')
    legacy = spark.read.option('header', True).option('escape', '"').csv(str(results / 'hw3_salary_reproduced.csv'))
    legacy = legacy.select(F.col('stack_size').cast('int').alias('stack_size'),
                           F.from_json('skills', T.ArrayType(T.StringType())).alias('skills'),
                           F.col('hw3_salary_count').cast('long'), F.col('hw3_original_median').cast('double'))
    methodology = (new_df.join(legacy, ['stack_size', 'skills'], 'left')
                   .select('stack_size', 'skills', 'vacancy_count', 'hw3_salary_count', 'salary_count',
                           'hw3_original_median', 'median_salary'))
    save_csv(methodology, results / 'hw3_methodology_comparison.csv', ['stack_size', F.desc('vacancy_count'), 'skills'])
    changes = (new_df.alias('n').join(old_df.alias('o'), ['stack_size', 'skills'])
               .select('stack_size', 'skills', F.col('n.vacancy_count').alias('vacancy_count'),
                       F.col('n.salary_count').alias('salary_count'), F.col('o.median_salary').alias('median_hw3'),
                       F.col('n.median_salary').alias('median_threshold10')))
    newly = changes.filter('median_hw3 IS NULL AND median_threshold10 IS NOT NULL')
    save_csv(newly, results / 'newly_visible_medians.csv', ['stack_size', F.desc('salary_count'), 'skills'])
    metrics['versions_comparison'] = {'hw3_snapshot': old_id, 'current_snapshot': new_id, 'rows_hw3': old_df.count(),
                                      'rows_current': new_df.count(), 'newly_visible_medians': newly.count(),
                                      'changed_existing_medians': changes.filter('median_hw3 IS NOT NULL AND median_hw3 != median_threshold10').count(),
                                      'changed_counts': new_df.alias('n').join(old_df.alias('o'), ['stack_size', 'skills']).filter(
                                          '(n.vacancy_count != o.vacancy_count) OR (n.salary_count != o.salary_count)').count()}
    # Verify a second reader resolves the same tag and snapshot contents.
    tag_id = gold_table.refs()['hw3'].snapshot_id
    metrics['versions_comparison']['pyiceberg_tag_rows'] = gold_table.scan(snapshot_id=tag_id).count()
    save_csv(spark.sql('SELECT * FROM lake.gold.skill_salaries.snapshots'), results / 'snapshots.csv')
    save_csv(spark.sql('SELECT * FROM lake.gold.skill_salaries.history'), results / 'history.csv')
    save_csv(spark.sql('SELECT * FROM lake.gold.skill_salaries.refs'), results / 'refs.csv')
    save_csv(spark.sql('SELECT * FROM lake.silver.vacancies.partitions'), results / 'silver_partitions.csv')
    save_csv(spark.sql('SELECT file_path, file_format, record_count FROM lake.bronze.vacancies.files'), results / 'bronze_files.csv')
    for size in (1, 2, 3):
        for tag, df in [('hw3', old_df), ('threshold10', new_df)]:
            top = df.filter(F.col('stack_size') == size).orderBy(F.desc('vacancy_count'), 'skills').limit(10)
            save_csv(top, results / f'top10_frequency_{tag}_{size}.csv')
            top_salary = (df.filter((F.col('stack_size') == size) & F.col('median_salary').isNotNull())
                          .orderBy(F.desc('median_salary'), F.desc('salary_count'), 'skills').limit(10))
            save_csv(top_salary, results / f'top10_salary_{tag}_{size}.csv')
    save_csv(new_df, results / 'gold_threshold10.csv', ['stack_size', F.desc('vacancy_count'), 'skills'])
    metrics['by_stack_size'] = [r.asDict() for r in new_df.groupBy('stack_size').agg(
        F.count('*').alias('groups'), F.sum(F.col('median_salary').isNotNull().cast('int')).alias('medians10')).orderBy('stack_size').collect()]
    metrics['tables'] = {k: {'name': v, 'metadata': catalog.load_table(v).metadata_location,
                             'partition_spec': str(catalog.load_table(v).spec())} for k, v in TABLES.items()}
    metrics['elapsed_seconds'] = round(time.monotonic() - started, 2)
    write_json(results / 'run_summary.json', metrics)
    ag.unpersist()
    typed.unpersist()
    spark.stop()
    print(json.dumps(metrics, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', default='/app')
    parser.add_argument('--source', default='/input/it_vacancies_2024.csv')
    parser.add_argument('--baseline', default='/baseline')
    parser.add_argument('--as-of', default=date.today().isoformat())
    run(parser.parse_args())
