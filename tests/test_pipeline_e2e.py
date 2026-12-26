"""End-to-end runs of spark_jobs.main (the exact entrypoint Dataproc executes)."""

import json
from pathlib import Path

import pytest

from spark_jobs.main import main, parse_args

EXPECTED_FILES = [
    "profile.json",
    "cleaning_report.json",
    "supervised/metrics.json",
    "supervised/predictions_sample.csv",
    "supervised/feature_importance.csv",
    "kmeans/metrics.json",
    "kmeans/cluster_sizes.csv",
    "kmeans/cluster_profiles.csv",
    "features/correlations.json",
    "features/correlation_matrix.csv",
    "aggregation/results.json",
    "timings.json",
    "summary.json",
]


def test_parse_args_validation():
    args = parse_args(["--input", "x.csv", "--output", "o", "--tasks", "kmeans,profile"])
    assert args.task_list == ["profile", "kmeans"]
    for bad in (["--tasks", "nope"], ["--k", "1"], ["--sample-fraction", "0"]):
        with pytest.raises(SystemExit):
            parse_args(["--input", "x.csv", "--output", "o", *bad])


def test_full_pipeline_taxi(spark, taxi_csv, tmp_path):
    out = tmp_path / "taxi"
    summary = main(["--input", taxi_csv, "--output", str(out), "--job-id", "t1", "--num-trees", "10"], spark=spark)
    assert summary["status"] == "completed"
    assert all(v == "completed" for v in summary["task_status"].values())
    assert len(summary["task_status"]) == 6
    for rel in EXPECTED_FILES:
        assert (out / rel).exists(), rel
    assert (out / "cleaned").is_dir()
    assert list((out / "aggregation").glob("by_hour.csv"))
    saved = json.loads((out / "summary.json").read_text())
    assert saved["target"] == "fare_amount"
    assert saved["spark"]["application_id"] == spark.sparkContext.applicationId
    assert saved["supervised"]["problem_type"] == "regression"
    assert saved["supervised"]["models"]["random_forest"]["r2"] > 0.5
    assert saved["profile"]["row_count"] == 3075
    assert saved["cleaning"]["final_rows"] == saved["rows_for_analysis"]
    assert set(saved["timings"]) >= {"ingest", "profile", "clean", "supervised", "kmeans", "features", "aggregate"}


@pytest.mark.parametrize("fixture_name", ["churn_csv", "churn_json", "churn_parquet"])
def test_pipeline_all_formats(spark, tmp_path, request, fixture_name):
    path = request.getfixturevalue(fixture_name)
    out = tmp_path / fixture_name
    summary = main(
        [
            "--input",
            path,
            "--output",
            str(out),
            "--target",
            "churn",
            "--k",
            "3",
            "--num-trees",
            "10",
            "--no-save-cleaned",
        ],
        spark=spark,
    )
    assert summary["status"] == "completed"
    assert summary["supervised"]["problem_type"] == "classification"
    assert summary["task_status"]["kmeans"] == "completed"
    assert not (out / "cleaned").exists()


def test_subset_of_tasks(spark, churn_csv, tmp_path):
    summary = main(
        ["--input", churn_csv, "--output", str(tmp_path), "--tasks", "profile,aggregate", "--group-by", "contract"],
        spark=spark,
    )
    assert set(summary["task_status"]) == {"profile", "aggregate"}
    assert "by_contract" in summary["aggregation"]["tables"]
    assert summary["supervised"] is None


def test_task_failure_is_isolated(spark, tmp_path):
    csv_path = tmp_path / "one_numeric.csv"
    csv_path.write_text("name,score\n" + "\n".join(f"n{i % 4},{i}" for i in range(20)))
    summary = main(["--input", str(csv_path), "--output", str(tmp_path / "o"), "--target", "score"], spark=spark)
    assert summary["status"] == "completed"
    assert summary["task_status"]["kmeans"] == "failed"
    assert "K-Means" in summary["errors"]["kmeans"]
    assert summary["task_status"]["profile"] == "completed"


def test_invalid_dataset_writes_error(spark, tmp_path):
    bad = tmp_path / "bad.csv"
    bad.write_text("onlycolumn\n1\n2\n")
    out = tmp_path / "o"
    with pytest.raises(Exception, match="at least 2 columns"):
        main(["--input", str(bad), "--output", str(out)], spark=spark)
    error = json.loads((out / "error.json").read_text())
    assert error["status"] == "failed" and error["application_id"]
    assert json.loads((out / "summary.json").read_text())["status"] == "failed"


def test_missing_target_fails(spark, churn_csv, tmp_path):
    with pytest.raises(Exception, match="Target column"):
        main(["--input", churn_csv, "--output", str(tmp_path), "--target", "missing_col"], spark=spark)


@pytest.mark.parametrize("task", ["kmeans", "aggregate"])
def test_benchmark_mode(spark, taxi_csv, tmp_path, task):
    result = main(
        [
            "--input",
            taxi_csv,
            "--output",
            str(tmp_path),
            "--benchmark-task",
            task,
            "--repeats",
            "2",
            "--warmup",
            "1",
            "--config-label",
            "local",
            "--nodes",
            "1",
        ],
        spark=spark,
    )
    assert result["task"] == task
    assert len(result["times_s"]) == 2 and len(result["warmup_s"]) == 1
    assert result["avg_s"] > 0
    saved = json.loads(Path(tmp_path, f"{task}.json").read_text())
    assert saved["config"] == "local" and saved["nodes"] == 1
