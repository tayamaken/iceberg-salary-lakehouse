"""Independent checks of committed Iceberg data and saved run evidence."""
import json
import csv
import hashlib
from pathlib import Path
from pyiceberg.catalog import load_catalog
from pyiceberg.types import StringType

root = Path('/app')
summary = json.loads((root / 'results/run_summary.json').read_text())
catalog = load_catalog('lake', type='sql', uri='sqlite:////app/lakehouse/catalog.db', warehouse='file:///app/lakehouse/warehouse')
bronze = catalog.load_table('bronze.vacancies')
silver = catalog.load_table('silver.vacancies')
gold = catalog.load_table('gold.skill_salaries')
checks = {}
checks['bronze_all_string'] = all(isinstance(f.field_type, StringType) for f in bronze.schema().fields)
checks['bronze_count'] = bronze.scan().count() == summary['bronze_rows']
checks['silver_count'] = silver.scan().count() == summary['silver_rows']
checks['silver_month_partition'] = str(silver.spec().fields[0].transform) == 'month'
checks['at_least_four_quality_rules'] = len(summary['quality']) >= 4
checks['hw3_salary_exact_reproduction'] = all(v['mismatches'] == 0 for v in summary['hw3_salary_comparison'].values())
checks['hw3_demand_exact_reproduction'] = all(v['mismatches'] == 0 for v in summary['hw3_frequency_comparison'].values())
old = gold.scan(snapshot_id=gold.refs()['hw3'].snapshot_id).to_arrow()
new = gold.scan().to_arrow()
checks['different_snapshots'] = gold.refs()['hw3'].snapshot_id != gold.current_snapshot().snapshot_id
checks['at_least_two_snapshots'] = len(gold.snapshots()) >= 2
def keyed(table):
    return {(r['stack_size'], tuple(r['skills'])): r for r in table.to_pylist()}
a, b = keyed(old), keyed(new)
checks['same_stacks'] = a.keys() == b.keys()
checks['same_counts'] = all((a[k]['vacancy_count'], a[k]['salary_count']) == (b[k]['vacancy_count'], b[k]['salary_count']) for k in a)
checks['threshold30'] = all((r['median_salary'] is not None) == (r['salary_count'] >= 30) for r in a.values())
checks['threshold10'] = all((r['median_salary'] is not None) == (r['salary_count'] >= 10) for r in b.values())
checks['old_medians_preserved'] = all(a[k]['median_salary'] == b[k]['median_salary'] for k in a if a[k]['median_salary'] is not None)
checks['new_medians_appear'] = any(a[k]['median_salary'] is None and b[k]['median_salary'] is not None for k in a)
baseline = root / 'baseline'
provenance = json.loads((baseline / 'provenance.json').read_text())
checks['baseline_checksums'] = all(hashlib.sha256((baseline / f['path']).read_bytes()).hexdigest() == f['sha256'] for f in provenance['files'])
for size, filename in [(1, 'skills.csv'), (2, 'skill_pairs.csv'), (3, 'skill_triples.csv')]:
    with (baseline / 'mapreduce' / filename).open(encoding='utf-8-sig', newline='') as stream:
        fields = ['skill'] if size == 1 else [f'skill_{i}' for i in range(1, size + 1)]
        expected = {tuple(row[f] for f in fields): int(row['vacancy_count']) for row in csv.DictReader(stream)}
    actual = {skills: row['vacancy_count'] for (n, skills), row in b.items() if n == size}
    checks[f'gold_vs_hw3_frequencies_{size}'] = actual == expected
data_paths = []
for table in (bronze, silver, gold):
    for snap in table.snapshots():
        data_paths.extend(task.file.file_path for task in table.scan(snapshot_id=snap.snapshot_id).plan_files())
checks['data_files_exist'] = all(Path(p.removeprefix('file://')).is_file() for p in data_paths)
checks['parquet_data_files'] = all(p.endswith('.parquet') for p in data_paths)
result = {'passed': all(checks.values()), 'checks': checks, 'unique_data_files': len(set(data_paths))}
(root / 'results/verification.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps(result, indent=2))
if not result['passed']:
    raise SystemExit(1)
