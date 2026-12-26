"""Bundled multi-industry sample datasets: in sync with the generator, valid for upload, sensible auto-targets."""

import json
import sys
from pathlib import Path

import pytest

from app.validation import SNIFF_BYTES, sniff_dataset, validate_filename
from spark_jobs.features import choose_default_target
from spark_jobs.ingest import read_dataset
from spark_jobs.supervised import infer_problem_type

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "data" / "sample"
sys.path.insert(0, str(ROOT / "scripts"))
from domain_datasets import DATASETS  # noqa: E402

# file -> (expected rows incl. duplicates, auto target, problem type)
EXPECTED = {
    "retail_sales.csv": (4080, "revenue", "regression"),
    "hospital_readmissions.csv": (3045, "readmitted", "classification"),
    "loan_applications.csv": (4040, "defaulted", "classification"),
    "house_prices.csv": (2550, "price", "regression"),
    "employee_attrition.csv": (2030, "attrition", "classification"),
    "energy_consumption.json": (5050, "energy_kwh", "regression"),
    "crop_yield.json": (1827, "yield_t_ha", "regression"),
    "machine_sensors.parquet": (5050, "machine_failure", "classification"),
    "sample_taxi.csv": (3075, "fare_amount", "regression"),
    "customer_churn.csv": (1530, "churn", "classification"),
    "customer_churn.json": (500, "churn", "classification"),
    "customer_churn.parquet": (1530, "churn", "classification"),
}


def test_every_sample_file_is_covered():
    files = {p.name for p in SAMPLES.iterdir() if p.suffix in (".csv", ".json", ".parquet")}
    assert files == set(EXPECTED)


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_committed_files_match_generator(name, tmp_path):
    """data/sample must be regenerated (`make sample-data`) whenever scripts/domain_datasets.py changes."""
    from make_sample_data import write_dataset

    generator, fmt = DATASETS[name]
    rows, columns = generator(seed=42)
    write_dataset(tmp_path / name, rows, columns, fmt)
    if fmt == "parquet":
        import pyarrow.parquet as pq

        assert pq.read_table(tmp_path / name).equals(pq.read_table(SAMPLES / name))
    else:
        assert (tmp_path / name).read_bytes() == (SAMPLES / name).read_bytes()


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_generators_are_deterministic_and_dirty(name):
    generator, _ = DATASETS[name]
    rows_a, cols = generator(seed=42)
    rows_b, _ = generator(seed=42)
    assert rows_a == rows_b
    assert len(cols) >= 10
    assert any(v is None for r in rows_a for v in r.values()), "needs missing values for the cleaning step"
    as_json = [json.dumps(r, sort_keys=True) for r in rows_a]
    assert len(set(as_json)) < len(as_json), "needs exact duplicates for the cleaning step"


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_samples_pass_upload_validation(name):
    path = SAMPLES / name
    safe, fmt = validate_filename(name)
    data = path.read_bytes()
    result = sniff_dataset(fmt, data[:SNIFF_BYTES], len(data), tail=data[-8:])
    assert safe == name
    if fmt != "parquet":
        assert len(result["columns"]) >= 9


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_samples_in_spark_auto_target(spark, name):
    rows, target, problem = EXPECTED[name]
    df = read_dataset(spark, str(SAMPLES / name))
    assert df.count() == rows
    assert choose_default_target(df) == target
    assert infer_problem_type(df.dropna(subset=[target]), target) == problem
