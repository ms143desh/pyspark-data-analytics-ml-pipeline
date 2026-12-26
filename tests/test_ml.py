import random

import pytest

from spark_jobs.clustering import run_kmeans
from spark_jobs.feature_analysis import run_feature_analysis
from spark_jobs.features import FeatureSet, choose_default_target, select_features
from spark_jobs.supervised import infer_problem_type, run_supervised


@pytest.fixture(scope="module")
def regression_df(spark):
    rng = random.Random(1)
    rows = []
    for _ in range(600):
        x1, x2 = rng.uniform(0, 10), rng.uniform(0, 5)
        cat = rng.choice(["a", "b", "c"])
        y = 3 * x1 - 2 * x2 + {"a": 0, "b": 5, "c": 10}[cat] + rng.gauss(0, 0.5)
        rows.append((x1, x2, cat, y))
    return spark.createDataFrame(rows, "x1 double, x2 double, cat string, y double")


@pytest.fixture(scope="module")
def blobs_df(spark):
    rng = random.Random(7)
    centers = [(0, 0), (10, 10), (0, 10)]
    rows = [(cx + rng.gauss(0, 0.5), cy + rng.gauss(0, 0.5)) for cx, cy in centers for _ in range(100)]
    return spark.createDataFrame(rows, "a double, b double")


def test_infer_problem_type(spark, regression_df):
    assert infer_problem_type(regression_df, "y") == "regression"
    assert infer_problem_type(regression_df, "cat") == "classification"
    ints = spark.createDataFrame([(i % 3, float(i)) for i in range(30)], "label int, f double")
    assert infer_problem_type(ints, "label") == "classification"


def test_select_features_generic(regression_df):
    fs = select_features(regression_df, target="y")
    assert fs.numeric == ["x1", "x2"]
    assert fs.categorical == ["cat"]


def test_select_features_skips_ids_and_constants(spark):
    df = spark.createDataFrame(
        [(i, 1.0, float(i % 7), float(i)) for i in range(20)], "customer_id int, const double, f double, y double"
    )
    assert select_features(df, target="y").numeric == ["f"]


def test_choose_default_target_rules(spark):
    # substring hint beats column order (JSON columns come back sorted alphabetically)
    df = spark.createDataFrame([(1.0, 2.0, "yes")], "energy_kwh double, floor_area double, solar string")
    assert choose_default_target(df) == "energy_kwh"
    # no hint: last column if it's a low-cardinality label, ids are ignored
    df = spark.createDataFrame([(1.0, "a", "x1"), (2.0, "b", "x2")], "f double, status string, record_id string")
    assert choose_default_target(df) == "status"
    # no hint, last column high-cardinality text -> last numeric column
    rows = [(float(i), i * 2, f"name{i}") for i in range(30)]
    assert choose_default_target(spark.createDataFrame(rows, "a double, b int, name string")) == "b"


def test_choose_default_target(spark):
    assert choose_default_target(spark.createDataFrame([(1.0, 2.0)], "fare_amount double, x double")) == "fare_amount"
    assert choose_default_target(spark.createDataFrame([(1.0, "y")], "x double, Churn string")) == "Churn"


def test_regression_quality(regression_df):
    res = run_supervised(regression_df, "y", FeatureSet(["x1", "x2"], ["cat"]), num_trees=20)
    assert res["problem_type"] == "regression"
    assert res["models"]["linear_regression"]["r2"] > 0.95
    assert res["models"]["random_forest"]["r2"] > 0.8
    assert res["train_rows"] + res["test_rows"] == 600
    assert {f["feature"] for f in res["feature_importance"]} == {"x1", "x2", "cat"}
    assert len(res["predictions_sample"]) > 0


def test_classification_quality(spark, churn_csv):
    from spark_jobs.cleaning import clean_dataframe
    from spark_jobs.ingest import read_dataset

    df, _ = clean_dataframe(read_dataset(spark, churn_csv), target="churn")
    res = run_supervised(df, "churn", select_features(df, target="churn"), num_trees=20)
    assert res["problem_type"] == "classification"
    assert sorted(res["class_labels"]) == ["no", "yes"]
    for model in ("random_forest", "logistic_regression"):
        assert res["models"][model]["accuracy"] > 0.6
        assert res["models"][model]["auc"] > 0.65
    assert {r["predicted"] for r in res["predictions_sample"]} <= {"no", "yes"}


def test_model_persistence(regression_df, tmp_path):
    path = str(tmp_path / "model")
    run_supervised(regression_df, "y", FeatureSet(["x1", "x2"]), num_trees=5, model_path=path)
    from pyspark.ml import PipelineModel

    assert PipelineModel.load(path) is not None


def test_kmeans_finds_blobs(blobs_df):
    res = run_kmeans(blobs_df, ["a", "b"], k=3)
    assert res["silhouette"] > 0.8
    assert sorted(s["size"] for s in res["cluster_sizes"]) == [100, 100, 100]
    assert len(res["cluster_profiles"]) == 3
    assert res["rows"] == 300


def test_kmeans_elbow(blobs_df):
    res = run_kmeans(blobs_df, ["a", "b"], k=3, elbow=True)
    best = max(res["elbow"], key=lambda e: e["silhouette"])
    assert best["k"] == 3


def test_kmeans_requires_two_features(blobs_df):
    with pytest.raises(ValueError):
        run_kmeans(blobs_df, ["a"], k=2)


def test_feature_analysis(spark):
    df = spark.createDataFrame(
        [(float(i), 2.0 * i, -float(i), float((i * 7) % 5)) for i in range(50)],
        "t double, pos double, neg double, noise double",
    )
    res = run_feature_analysis(df, ["pos", "neg", "noise"], target="t")
    assert res["columns"][0] == "t"
    tc = {r["feature"]: r["correlation"] for r in res["target_correlations"]}
    assert tc["pos"] == pytest.approx(1.0)
    assert tc["neg"] == pytest.approx(-1.0)
    assert abs(res["top_pairs"][0]["correlation"]) == pytest.approx(1.0)
    assert len(res["matrix"]) == 4


def test_feature_analysis_ignores_string_target(spark):
    df = spark.createDataFrame(
        [(float(i), float(i % 3), "yes" if i % 2 else "no") for i in range(30)], "a double, b double, label string"
    )
    res = run_feature_analysis(df, ["a", "b"], target="label")
    assert res["columns"] == ["a", "b"]
    assert res["target_correlations"] is None
