from spark_jobs.aggregation import run_aggregations
from spark_jobs.cleaning import clean_dataframe
from spark_jobs.ingest import read_dataset


def test_taxi_aggregations(spark, taxi_csv):
    df, _ = clean_dataframe(read_dataset(spark, taxi_csv), target="fare_amount")
    res = run_aggregations(df)
    assert res["mode"] == "taxi"
    tables = res["tables"]
    assert set(tables) == {"by_hour", "by_weekday", "by_payment_type", "top_pickup_zones"}
    assert sum(r["trips"] for r in tables["by_hour"]) == df.count()
    assert len(tables["by_hour"]) == 24
    assert len(tables["top_pickup_zones"]) == 10
    revenues = [r["revenue"] for r in tables["top_pickup_zones"]]
    assert revenues == sorted(revenues, reverse=True)
    assert {r["payment"] for r in tables["by_payment_type"]} <= {"Credit card", "Cash", "No charge", "Dispute"}


def test_generic_aggregation_auto_groups(spark):
    df = spark.createDataFrame([("a", 1.0), ("a", 3.0), ("b", 5.0)], "grp string, v double")
    res = run_aggregations(df, target="v")
    rows = {r["grp"]: r for r in res["tables"]["by_grp"]}
    assert res["mode"] == "generic"
    assert rows["a"]["count"] == 2 and rows["a"]["avg_v"] == 2.0
    assert rows["b"]["max_v"] == 5.0


def test_generic_aggregation_explicit_group(spark):
    df = spark.createDataFrame([(1, "x", 2.0), (1, "y", 4.0), (2, "x", 6.0)], "g int, s string, v double")
    res = run_aggregations(df, group_by=["g"])
    assert set(res["tables"]) == {"by_g"}
    assert {r["g"]: r["count"] for r in res["tables"]["by_g"]} == {1: 2, 2: 1}


def test_generic_aggregation_overall_fallback(spark):
    df = spark.createDataFrame([(float(i), float(i * 2)) for i in range(10)], "a double, b double")
    res = run_aggregations(df)
    assert res["tables"]["overall"][0]["count"] == 10
