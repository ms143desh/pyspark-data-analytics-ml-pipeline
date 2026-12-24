"""Aggregate benchmark JSON results: average time, speedup S(n)=T(base)/T(n), efficiency E(n)=S(n)/(n/base).

Usage
  python benchmark/analyze.py --input gs://BUCKET/benchmarks/<run_id> [--upload gs://BUCKET/benchmarks/summary.json]
  python benchmark/analyze.py --input benchmark/results/raw/<run_id> --publish-local local_data/storage
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _s3_client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_PUBLIC_ENDPOINT_URL", "http://localhost:8333"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "sparkpulse"),
        aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "sparkpulse-secret"),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
    )


def _split_s3(uri: str) -> tuple[str, str]:
    bucket, _, key = uri.split("://", 1)[1].partition("/")
    return bucket, key


def load_records(path: str) -> list[dict]:
    if path.startswith(("s3://", "s3a://")):
        bucket, prefix = _split_s3(path)
        client = _s3_client()
        tmp = Path(tempfile.mkdtemp(prefix="sparkpulse-bench-"))
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".json"):
                    target = tmp / obj["Key"]
                    target.parent.mkdir(parents=True, exist_ok=True)
                    client.download_file(bucket, obj["Key"], str(target))
        root = tmp
    elif path.startswith("gs://"):
        tmp = Path(tempfile.mkdtemp(prefix="sparkpulse-bench-"))
        subprocess.run(["gcloud", "storage", "cp", "-r", f"{path.rstrip('/')}/*", str(tmp)], check=True)
        root = tmp
    else:
        root = Path(path)
    records = []
    for f in sorted(root.rglob("*.json")):
        data = json.loads(f.read_text())
        if isinstance(data, dict) and "times_s" in data and "task" in data:
            records.append(data)
    if not records:
        raise SystemExit(f"No benchmark result files found under {path}")
    return records


def compute_summary(records: list[dict]) -> list[dict]:
    rows = []
    for task in sorted({r["task"] for r in records}):
        task_recs = sorted((r for r in records if r["task"] == task), key=lambda r: r["nodes"])
        by_nodes: dict[int, dict] = {}
        for r in task_recs:
            entry = by_nodes.setdefault(r["nodes"], {"times": [], "config": r.get("config", ""), "rows": r.get("rows")})
            entry["times"] += r["times_s"]
        base_nodes = min(by_nodes)
        base_avg = statistics.mean(by_nodes[base_nodes]["times"])
        for n, e in sorted(by_nodes.items()):
            avg = statistics.mean(e["times"])
            speedup = base_avg / avg if avg else 0.0
            rows.append(
                {
                    "task": task,
                    "nodes": n,
                    "config": e["config"],
                    "runs": len(e["times"]),
                    "avg_s": round(avg, 3),
                    "std_s": round(statistics.stdev(e["times"]), 3) if len(e["times"]) > 1 else 0.0,
                    "min_s": round(min(e["times"]), 3),
                    "max_s": round(max(e["times"]), 3),
                    "speedup": round(speedup, 3),
                    "efficiency": round(speedup / (n / base_nodes), 3),
                    "rows": e["rows"],
                }
            )
    return rows


def to_markdown(rows: list[dict]) -> str:
    lines = [
        "| Task | Nodes | Runs | Avg time (s) | Std (s) | Speedup | Efficiency |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    lines += [
        f"| {r['task']} | {r['nodes']} | {r['runs']} | {r['avg_s']:.2f} | {r['std_s']:.2f} | "
        f"{r['speedup']:.2f}x | {r['efficiency'] * 100:.1f}% |"
        for r in rows
    ]
    return "\n".join(lines)


def plot(rows: list[dict], path: Path, title: str = "") -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    tasks = sorted({r["task"] for r in rows})
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.5))
    for task in tasks:
        tr = [r for r in rows if r["task"] == task]
        nodes = [r["nodes"] for r in tr]
        axes[0].errorbar(
            nodes, [r["avg_s"] for r in tr], yerr=[r["std_s"] for r in tr], marker="o", capsize=4, label=task
        )
        axes[1].plot(nodes, [r["speedup"] for r in tr], marker="o", label=task)
        axes[2].plot(nodes, [r["efficiency"] for r in tr], marker="o", label=task)
    all_nodes = sorted({r["nodes"] for r in rows})
    base = all_nodes[0]
    axes[1].plot(all_nodes, [n / base for n in all_nodes], "--", color="grey", label="ideal")
    axes[2].axhline(1.0, ls="--", color="grey", label="ideal")
    for ax, (t, y) in zip(
        axes,
        [("Average execution time", "seconds"), ("Speedup", "T(1) / T(n)"), ("Efficiency", "S(n) / n")],
        strict=True,
    ):
        ax.set_title(t)
        ax.set_xlabel("worker nodes")
        ax.set_ylabel(y)
        ax.set_xticks(all_nodes)
        ax.grid(alpha=0.3)
        ax.legend()
    axes[2].set_ylim(0, 1.2)
    if title:
        fig.suptitle(title)
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130)
    plt.close(fig)


def write_outputs(records, rows, out_dir: Path, docs_dir: Path | None, meta: dict) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    import csv

    with (out_dir / "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    with (out_dir / "benchmark_raw.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["task", "nodes", "config", "run", "seconds", "rows", "executors"])
        for r in records:
            for i, t in enumerate(r["times_s"], 1):
                w.writerow([r["task"], r["nodes"], r.get("config", ""), i, t, r.get("rows"), r.get("executors")])
    title = f"SparkPulse benchmark ({meta['mode']}, {meta.get('rows') or '?'} rows)"
    plot(rows, out_dir / "benchmark_chart.png", title)
    summary = {
        "available": True,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        **meta,
        "results": rows,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2))
    md = to_markdown(rows)
    (out_dir / "benchmark_table.md").write_text(md + "\n")
    if docs_dir:
        docs_dir.mkdir(parents=True, exist_ok=True)
        plot(rows, docs_dir / "benchmark_chart.png", title)
        (docs_dir / "benchmark_summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="Folder (local or gs://) with <config>/<task>.json results")
    p.add_argument("--out", default=str(ROOT / "benchmark/results"))
    p.add_argument("--docs", default=str(ROOT / "docs"), help="Also write chart to docs/ ('' to skip)")
    p.add_argument("--mode", default="", help="Label, e.g. 'Dataproc clusters'")
    p.add_argument("--dataset", default="")
    p.add_argument("--upload", default="", help="gs:// URI to upload summary.json for the web UI")
    p.add_argument("--publish-local", default="", help="Local storage root of the dev app (e.g. local_data/storage)")
    args = p.parse_args(argv)

    records = load_records(args.input)
    rows = compute_summary(records)
    labels = {r.get("config", "") for r in records}
    mode = args.mode or (
        "Spark standalone workers"
        if any(lbl.endswith("w") for lbl in labels)
        else "local[n] threads"
        if any(lbl.startswith("local") for lbl in labels)
        else "Dataproc executors"
        if any(lbl.endswith("e") for lbl in labels)
        else "Dataproc clusters"
    )
    meta = {
        "mode": mode,
        "dataset": args.dataset or records[0].get("input", ""),
        "rows": records[0].get("rows"),
        "source": args.input,
        "repeats": max(len(r["times_s"]) for r in records),
    }
    summary = write_outputs(records, rows, Path(args.out), Path(args.docs) if args.docs else None, meta)
    print(to_markdown(rows))
    if args.upload.startswith(("s3://", "s3a://")):
        bucket, key = _split_s3(args.upload)
        _s3_client().upload_file(str(Path(args.out) / "summary.json"), bucket, key)
    elif args.upload:
        subprocess.run(["gcloud", "storage", "cp", str(Path(args.out) / "summary.json"), args.upload], check=True)
    if args.publish_local:
        target = Path(args.publish_local) / "benchmarks" / "summary.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
