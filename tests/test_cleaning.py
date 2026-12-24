from pyspark.sql import functions as F

from spark_jobs.cleaning import clean_dataframe, derive_taxi_features
from spark_jobs.ingest import read_dataset


def test_generic_cleaning(spark):
    rows = [
        (1, 10.0, "a", None, 1.0),
        (1, 10.0, "a", None, 1.0),  # duplicate
        (2, None, "b", None, 2.0),  # numeric null -> median
        (3, 30.0, None, None, 3.0),  # string null -> unknown
        (4, 40.0, "c", "z", None),  # null target -> dropped
    ]
    df = spark.createDataFrame(rows, "id int, value double, cat string, sparse string, y double")
    clean, report = clean_dataframe(df, target="y")
    steps = {s["step"]: s for s in report["steps"]}
    assert steps["remove_duplicates"]["rows_removed"] == 1
    assert report["dropped_columns"] == ["sparse"]
    assert steps["drop_null_target"]["rows_removed"] == 1
    assert report["final_rows"] == 3
    assert "sparse" not in clean.columns
    assert clean.filter(F.col("value").isNull() | F.col("cat").isNull()).count() == 0
    assert clean.filter(F.col("cat") == "unknown").count() == 1
    assert clean.filter(F.col("id") == 2).first()["value"] == 10.0  # median of [10,30]


def test_integer_columns_keep_integer_fill(spark):
    df = spark.createDataFrame([(1, 1.0), (None, 2.0), (3, 3.0)], "n int, y double")
    clean, report = clean_dataframe(df, target="y")
    assert dict(clean.dtypes)["n"] == "int"
    assert isinstance(report["imputed_values"]["n"], int)


def test_taxi_features_and_filters(spark):
    def t(*parts):
        return "{:04d}-{:02d}-{:02d} {:02d}:{:02d}:00".format(*parts)

    rows = [
        (t(2024, 1, 6, 8, 0), t(2024, 1, 6, 8, 30), 1.0, 5.0, 20.0),  # valid, Saturday
        (t(2024, 1, 8, 9, 0), t(2024, 1, 8, 9, 10), 2.0, 2.0, -5.0),  # negative fare
        (t(2024, 1, 8, 9, 0), t(2024, 1, 8, 9, 10), 1.0, 0.0, 7.0),  # zero distance
        (t(2024, 1, 8, 9, 0), t(2024, 1, 8, 8, 50), 1.0, 1.0, 7.0),  # negative duration
        (t(2024, 1, 8, 9, 0), t(2024, 1, 8, 9, 12), None, 1.5, 9.0),  # null passengers -> imputed
        (t(2024, 1, 8, 9, 0), t(2024, 1, 8, 9, 12), 9.0, 1.5, 9.0),  # too many passengers
    ]
    schema = (
        "tpep_pickup_datetime string, tpep_dropoff_datetime string, passenger_count double, "
        "trip_distance double, fare_amount double"
    )
    df = spark.createDataFrame(rows, schema)
    for c in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        df = df.withColumn(c, F.to_timestamp(c))
    derived = derive_taxi_features(df).first()
    assert derived["trip_duration_min"] == 30.0
    assert derived["pickup_hour"] == 8
    assert derived["is_weekend"] == 1
    assert derived["speed_mph"] == 10.0

    clean, report = clean_dataframe(df, target="fare_amount")
    assert report["taxi_mode"] is True
    assert clean.count() == 2
    assert clean.filter(F.col("passenger_count").isNull()).count() == 0


def test_taxi_sample_cleaning(spark, taxi_csv):
    clean, report = clean_dataframe(read_dataset(spark, taxi_csv), target="fare_amount")
    assert report["initial_rows"] == 3075
    assert report["steps"][0]["rows_removed"] == 75
    assert clean.filter("fare_amount <= 0 OR trip_distance <= 0").count() == 0
    assert {"trip_duration_min", "pickup_hour", "pickup_dow"}.issubset(clean.columns)
    assert len(report["steps"]) >= 2
