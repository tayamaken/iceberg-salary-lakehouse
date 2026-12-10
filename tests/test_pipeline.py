"""Semantic tests: null salary, tax, invalid bounds, true median and threshold edges."""
import sys
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from pipeline import aggregate, clean, mart


@pytest.fixture(scope='module')
def spark():
    session = (SparkSession.builder.master('local[1]').appName('hw6-tests')
               .config('spark.driver.memory', '512m')
               .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1').getOrCreate())
    session.sparkContext.setLogLevel('ERROR')
    yield session
    session.stop()


def test_silver_rules(spark):
    fields = ['vacancy_id', 'name', 'role', 'salary_from', 'salary_to', 'published_at', 'snapshot_date', 'gross', 'currency', 'key_skills']
    common = ['Java developer', 'Программист, разработчик']
    rows = [
        ['1', *common, '100 000', '200000', '2024-01-01', '2024-01-02', 'true', 'RUR', ' Java ; SQL;java;; '],
        ['2', *common, None, None, '2024-01-01', '2024-01-02', None, None, 'SQL'],
        ['3', *common, '200000', '100000', '2024-01-01', '2024-01-02', 'false', 'RUR', 'SQL'],
        ['4', *common, '100000', None, '2027-01-01', '2024-01-02', 'false', 'RUR', 'SQL'],
        ['5', *common, 'bad', '100000', '2024-01-01', '2024-01-02', 'false', 'RUR', 'SQL'],
        ['6', *common, '100000', None, '2024-01-01', '2024-01-02', 'false', 'USD', 'SQL'],
        ['7', *common, '5000', None, '2024-01-01', '2024-01-02', 'false', 'RUR', 'SQL'],
        ['8', *common, '100000', None, '2024-01-01', '2024-01-02', 'unknown', 'RUR', ''],
        ['9', 'Python developer', common[1], '100000', None, '2024-01-01', '2024-01-02', 'false', 'RUR', 'SQL'],
    ]
    result = {r.vacancy_id: r.asDict() for r in clean(spark.createDataFrame(rows, fields), '2026-12-10').collect()}
    assert len(result) == 8
    assert result['1']['salary_net'] == 130500
    assert result['1']['key_skills'] == ['java', 'sql']
    assert result['1']['published_at'] == date(2024, 1, 1)
    assert result['2']['record_valid'] and result['2']['salary_net'] is None
    assert not result['3']['dq_salary_bounds'] and result['3']['salary_net'] is None
    assert not result['4']['record_valid']
    assert not result['5']['dq_salary_numeric'] and result['5']['salary_net'] is None
    assert not result['6']['dq_salary_currency_and_gross'] and result['6']['salary_net'] is None
    assert not result['7']['dq_salary_range'] and result['7']['salary_net'] is None
    assert result['8']['key_skills'] == [] and result['8']['salary_net'] is None


def test_exact_median_counts_and_thresholds(spark):
    # 30 vacancies for java, only 10 known salaries: threshold uses salary_count, not demand.
    data = [(str(i), ['java', 'sql', 'spark'], float(i + 1) if i < 10 else None) for i in range(30)]
    ag = aggregate(spark.createDataFrame(data, 'vacancy_id string, key_skills array<string>, salary_net double')).cache()
    rows = ag.collect()
    assert len(rows) == 7  # C(3,1) + C(3,2) + C(3,3)
    assert all(r.vacancy_count == 30 and r.salary_count == 10 and r.exact_median == 5.5 for r in rows)
    assert all(r.median_salary is None for r in mart(ag, 30).collect())
    assert all(r.median_salary == 5.5 for r in mart(ag, 10).collect())
    assert all(r.median_salary is None for r in mart(ag, 11).collect())
    ag.unpersist()
