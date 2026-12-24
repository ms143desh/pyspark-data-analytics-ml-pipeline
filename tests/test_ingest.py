import json

import pytest

from spark_jobs.ingest import DataValidationError, detect_format, read_dataset, sanitize_columns, validate_dataframe


@pytest.mark.parametrize(
    "path,expected",
    [
        ("a/b/data.csv", "csv"),
        ("gs://b/x.JSON", "json"),
        ("x.jsonl", "json"),
        ("y.parquet", "parquet"),
        ("z.pq", "parquet"),
    ],
)
def test_detect_format(path, expected):
    assert detect_format(path) == expected


@pytest.mark.parametrize("path", ["data.xlsx", "noext", "file.txt"])
def test_detect_format_rejects_unsupported(path):
    with pytest.raises(DataValidationError):
        detect_format(path)


def test_read_csv(spark, churn_csv):
    df = read_dataset(spark, churn_csv)
    assert df.count() == 1530
    assert "churn" in df.columns
    assert dict(df.dtypes)["tenure_months"] == "int"


def test_read_json_lines(spark, churn_json):
    df = read_dataset(spark, churn_json)
    assert df.count() == 500
    assert {"age", "churn", "contract"}.issubset(df.columns)


def test_read_multiline_json_array(spark, tmp_path):
    path = tmp_path / "array.json"
    path.write_text(json.dumps([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}], indent=2))
    df = read_dataset(spark, str(path))
    assert df.count() == 2
    assert sorted(df.columns) == ["a", "b"]


def test_read_parquet(spark, churn_parquet):
    df = read_dataset(spark, churn_parquet)
    assert df.count() == 1530


def test_missing_input_raises(spark, tmp_path):
    with pytest.raises(DataValidationError, match="not found"):
        read_dataset(spark, str(tmp_path / "missing.csv"))


def test_sanitize_columns(spark):
    df = spark.createDataFrame([(1, 2, 3, 4)], ["my col", "a.b", "1st", "my col!"])
    assert sanitize_columns(df).columns == ["my_col", "a_b", "c_1st", "my_col_1"]


def test_validate_ok(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["x", "y"])
    info = validate_dataframe(df, target="x")
    assert info["column_count"] == 2


def test_validate_failures(spark):
    one_col = spark.createDataFrame([(1,)], ["x"])
    with pytest.raises(DataValidationError, match="at least 2 columns"):
        validate_dataframe(one_col)
    df = spark.createDataFrame([(1, "a")], ["x", "y"])
    with pytest.raises(DataValidationError, match="Target column"):
        validate_dataframe(df, target="nope")
    with pytest.raises(DataValidationError, match="empty"):
        validate_dataframe(df.limit(0))
    nulls = spark.createDataFrame([(None, None)], "x int, y string")
    with pytest.raises(DataValidationError, match="All columns are null"):
        validate_dataframe(nulls)
