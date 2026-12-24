import json

import pytest

from benchmark.analyze import compute_summary, to_markdown, write_outputs
from benchmark.run_benchmark import build_plan, parse_args
from benchmark.run_benchmark import main as run_main


def rec(task, nodes, times, config=None):
    return {"task": task, "nodes": nodes, "config": config or f"{nodes}n", "times_s": times, "rows": 1000}


RECORDS = [
    rec("kmeans", 1, [100, 102, 98]),
    rec("kmeans", 2, [52, 50, 48]),
    rec("kmeans", 4, [30, 30, 30]),
    rec("kmeans", 8, [20, 21, 19]),
    rec("aggregate", 1, [40, 40]),
    rec("aggregate", 2, [25, 25]),
]


def test_compute_summary_speedup_efficiency():
    rows = {(r["task"], r["nodes"]): r for r in compute_summary(RECORDS)}
    assert rows[("kmeans", 1)]["avg_s"] == 100 and rows[("kmeans", 1)]["speedup"] == 1.0
    assert rows[("kmeans", 2)]["speedup"] == 2.0 and rows[("kmeans", 2)]["efficiency"] == 1.0
    assert rows[("kmeans", 4)]["speedup"] == pytest.approx(3.333, abs=1e-3)
    assert rows[("kmeans", 8)]["efficiency"] == pytest.approx(0.625)
    assert rows[("kmeans", 1)]["std_s"] == 2.0 and rows[("kmeans", 1)]["runs"] == 3
    assert rows[("aggregate", 2)]["speedup"] == 1.6


def test_baseline_when_one_node_missing():
    rows = compute_summary([rec("kmeans", 2, [60]), rec("kmeans", 4, [30])])
    assert rows[1]["speedup"] == 2.0 and rows[1]["efficiency"] == 1.0


def test_markdown_and_outputs(tmp_path):
    rows = compute_summary(RECORDS)
    md = to_markdown(rows)
    assert "| kmeans | 8 | 3 | 20.00 | 1.00 | 5.00x | 62.5% |" in md
    summary = write_outputs(RECORDS, rows, tmp_path / "out", tmp_path / "docs", {"mode": "test", "rows": 1000})
    assert summary["available"] is True and len(summary["results"]) == 6
    for name in ("summary.csv", "benchmark_raw.csv", "benchmark_chart.png", "summary.json", "benchmark_table.md"):
        assert (tmp_path / "out" / name).exists()
    assert (tmp_path / "docs" / "benchmark_chart.png").stat().st_size > 10_000
    assert json.loads((tmp_path / "out" / "summary.json").read_text())["results"][0]["task"] == "aggregate"


def test_plan_clusters_mode():
    args = parse_args(
        [
            "--mode",
            "clusters",
            "--project",
            "p",
            "--bucket",
            "b",
            "--input",
            "gs://b/raw/x.parquet",
            "--run-id",
            "20260101-000000",
        ]
    )
    groups = build_plan(args)
    assert len(groups) == 4
    single = groups[0]
    assert "--single-node" in single[0].cmd
    assert any("--num-workers=8" in c for c in groups[3][0].cmd)
    assert len(single) == 4 and single[-1].cleanup  # create, 2 tasks, delete
    submit = single[1].cmd
    assert submit[:5] == ["gcloud", "dataproc", "jobs", "submit", "pyspark"]
    tail = submit[submit.index("--") + 1 :]
    assert tail[tail.index("--benchmark-task") + 1] == "kmeans"
    assert tail[tail.index("--output") + 1] == "gs://b/benchmarks/20260101-000000/1n"
    assert any(c.startswith("--properties=spark.sql.shuffle.partitions=") for c in submit)


def test_plan_executors_mode():
    args = parse_args(
        ["--mode", "executors", "--project", "p", "--bucket", "b", "--input", "gs://b/x.csv", "--configs", "1,2,4"]
    )
    (group,) = build_plan(args)
    assert any("--num-workers=4" in c for c in group[0].cmd)
    props = [c for s in group for c in s.cmd if c.startswith("--properties=")]
    assert (
        len(props) == 6 and "spark.executor.instances=1" in props[0] and "dynamicAllocation.enabled=false" in props[0]
    )


def test_cloud_mode_requires_project():
    with pytest.raises(SystemExit):
        parse_args(["--mode", "clusters", "--input", "gs://b/x.csv"])


def test_dry_run(capsys):
    assert run_main(["--mode", "local", "--input", "x.csv", "--configs", "1,2", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "local[2]" in out and "--benchmark-task" in out


def test_plan_standalone_mode():
    args = parse_args(
        [
            "--mode",
            "standalone",
            "--upload-input",
            "data/bench/x.csv",
            "--configs",
            "1,2,4,8",
            "--run-id",
            "r1",
            "--restore-workers",
            "2",
        ]
    )
    assert args.input == "s3a://sparkpulse/bench/x.csv" and args.output == "s3a://sparkpulse/benchmarks/r1"
    groups = build_plan(args)
    assert groups[0][0].func is not None  # upload step
    scale_cmds = [s.cmd for g in groups for s in g if s.cmd[:3] == ["docker", "compose", "up"]]
    assert [c[-2] for c in scale_cmds] == [
        "spark-worker=1",
        "spark-worker=2",
        "spark-worker=4",
        "spark-worker=8",
        "spark-worker=2",
    ]
    assert groups[-1][0].cleanup
    submit = next(s.cmd for s in groups[4] if "spark-submit" in s.cmd)
    assert "spark.cores.max=8" in submit and "spark://spark-master:7077" in submit
    assert submit[submit.index("--output") + 1] == "s3a://sparkpulse/benchmarks/r1/8w"


def test_standalone_requires_input():
    with pytest.raises(SystemExit):
        parse_args(["--mode", "standalone"])


def test_analyze_reads_and_uploads_s3(tmp_path, monkeypatch):
    import boto3
    from moto.server import ThreadedMotoServer

    from benchmark import analyze

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    monkeypatch.setenv("S3_PUBLIC_ENDPOINT_URL", f"http://{host}:{port}")
    try:
        client = analyze._s3_client()
        client.create_bucket(Bucket="bench-bk")
        for r in RECORDS:
            client.put_object(Bucket="bench-bk", Key=f"benchmarks/r/{r['config']}/{r['task']}.json", Body=json.dumps(r))
        code = analyze.main(
            [
                "--input",
                "s3a://bench-bk/benchmarks/r",
                "--out",
                str(tmp_path / "o"),
                "--docs",
                "",
                "--upload",
                "s3://bench-bk/benchmarks/summary.json",
            ]
        )
        assert code == 0
        summary = json.loads(client.get_object(Bucket="bench-bk", Key="benchmarks/summary.json")["Body"].read())
        assert len(summary["results"]) == 6
        assert boto3  # imported for moto
    finally:
        server.stop()
