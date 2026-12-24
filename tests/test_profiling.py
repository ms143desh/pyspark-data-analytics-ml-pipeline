import pytest

from spark_jobs.profiling import profile_dataframe


@pytest.fixture
def small_df(spark):
    rows = [(1, 10.0, "a"), (2, None, "b"), (3, 30.0, None), (3, 30.0, None), (5, float("nan"), "a")]
    return spark.createDataFrame(rows, "id int, value double, cat string")


def test_profile_metrics(small_df):
    p = profile_dataframe(small_df)
    assert p["row_count"] == 5
    assert p["column_count"] == 3
    assert p["dtypes"] == {"id": "int", "value": "double", "cat": "string"}
    assert p["duplicate_rows"] == 1
    cols = {c["name"]: c for c in p["columns"]}
    assert cols["value"]["missing"] == 2  # null + NaN
    assert cols["cat"]["missing"] == 2
    assert cols["cat"]["missing_pct"] == 40.0
    assert cols["id"]["distinct"] == 4
    assert cols["id"]["min"] == 1 and cols["id"]["max"] == 5
    assert cols["id"]["mean"] == pytest.approx(2.8)
    assert p["total_missing"] == 4
    assert set(p["numeric_columns"]) == {"id", "value"}


def test_profile_has_at_least_five_metric_kinds(small_df):
    p = profile_dataframe(small_df)
    col = next(c for c in p["columns"] if c["name"] == "id")
    for key in ("type", "missing", "distinct", "min", "max", "mean", "std", "median"):
        assert key in col


def test_profile_taxi_sample(spark, taxi_csv):
    from spark_jobs.ingest import read_dataset

    p = profile_dataframe(read_dataset(spark, taxi_csv))
    assert p["row_count"] == 3075
    assert p["duplicate_rows"] == 75
    assert p["total_missing"] > 0
