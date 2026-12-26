"""SparkPulse pipeline entrypoint (Dataproc main_python_file_uri or `python -m spark_jobs.main`)."""

import argparse
import json
import math
import sys
import time
import traceback
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession

from spark_jobs.aggregation import run_aggregations
from spark_jobs.cleaning import clean_dataframe
from spark_jobs.clustering import fit_kmeans, run_kmeans
from spark_jobs.feature_analysis import run_feature_analysis
from spark_jobs.features import choose_default_target, select_features
from spark_jobs.ingest import detect_format, read_dataset, validate_dataframe
from spark_jobs.io_utils import join_path, write_csv, write_json
from spark_jobs.profiling import profile_dataframe
from spark_jobs.schema_utils import numeric_columns
from spark_jobs.supervised import run_supervised
from spark_jobs.timing import TaskTimer

ALL_TASKS = ("profile", "clean", "supervised", "kmeans", "features", "aggregate")
BENCHMARK_TASKS = ("kmeans", "aggregate", "supervised", "clean")


def _csv_list(value: str | None) -> list[str]:
    return [v.strip() for v in (value or "").split(",") if v.strip()]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="SparkPulse PySpark analytics & ML pipeline")
    p.add_argument("--input", required=True, help="Input file/folder (local path or gs:// URI)")
    p.add_argument("--format", choices=["csv", "json", "parquet"], help="Input format (default: from extension)")
    p.add_argument("--output", required=True, help="Output folder (local path or gs:// URI)")
    p.add_argument("--tasks", default=",".join(ALL_TASKS), help=f"Comma list from {ALL_TASKS}")
    p.add_argument("--target", help="Target column for supervised learning (auto if omitted)")
    p.add_argument("--k", type=int, default=5, help="Number of K-Means clusters")
    p.add_argument("--group-by", default="", help="Comma list of group-by columns for aggregation")
    p.add_argument("--features", default="", help="Comma list of feature columns (auto if omitted)")
    p.add_argument("--exclude", default="", help="Comma list of columns to exclude from features")
    p.add_argument("--sample-fraction", type=float, default=1.0, help="Sample input rows (0,1]")
    p.add_argument("--max-train-rows", type=int, default=1_000_000)
    p.add_argument("--num-trees", type=int, default=30)
    p.add_argument("--elbow", action="store_true", help="Run K-Means elbow analysis (k=2..8)")
    p.add_argument("--no-save-cleaned", action="store_true", help="Skip writing the cleaned dataset")
    p.add_argument("--save-model", action="store_true", help="Persist the best supervised model")
    p.add_argument("--shuffle-partitions", type=int, default=0, help="0 = auto (3 x default parallelism)")
    p.add_argument("--job-id", default="", help="Job id (for summary metadata)")
    # Benchmark mode
    p.add_argument("--benchmark-task", choices=BENCHMARK_TASKS, help="Run only this task, timed, N repeats")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--config-label", default="", help="Benchmark config label, e.g. 4w")
    p.add_argument("--nodes", type=int, default=0, help="Benchmark: number of worker nodes")
    args = p.parse_args(argv)
    tasks = _csv_list(args.tasks)
    unknown = set(tasks) - set(ALL_TASKS)
    if unknown:
        p.error(f"Unknown tasks: {sorted(unknown)}")
    if not 0 < args.sample_fraction <= 1:
        p.error("--sample-fraction must be in (0, 1]")
    if args.k < 2:
        p.error("--k must be >= 2")
    args.task_list = [t for t in ALL_TASKS if t in tasks]
    return args


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def build_spark(app_name: str = "sparkpulse") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def configure_partitions(spark: SparkSession, requested: int) -> int:
    partitions = requested or max(8, 3 * spark.sparkContext.defaultParallelism)
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    return partitions


def load_input(spark: SparkSession, args) -> DataFrame:
    fmt = args.format or detect_format(args.input)
    df = read_dataset(spark, args.input, fmt)
    if args.sample_fraction < 1:
        df = df.sample(fraction=args.sample_fraction, seed=42)
    return df


def run_pipeline(spark: SparkSession, args) -> dict:
    out = args.output
    timer = TaskTimer()
    started = time.perf_counter()
    summary: dict = {
        "job_id": args.job_id,
        "status": "running",
        "input": args.input,
        "format": args.format or detect_format(args.input),
        "output": out,
        "tasks": args.task_list,
        "task_status": {},
        "errors": {},
        "started_at": now_iso(),
        "spark": {
            "version": spark.version,
            "application_id": spark.sparkContext.applicationId,
            "default_parallelism": spark.sparkContext.defaultParallelism,
            "shuffle_partitions": configure_partitions(spark, args.shuffle_partitions),
        },
        "files": [],
    }

    def add_file(rel: str) -> str:
        summary["files"].append(rel)
        return join_path(out, rel)

    with timer.track("ingest"):
        raw = load_input(spark, args)
        target = args.target or choose_default_target(raw)
        summary["validation"] = validate_dataframe(raw, target=args.target)
    summary["target"] = target

    if "profile" in args.task_list:
        with timer.track("profile"):
            profile = profile_dataframe(raw)
        write_json(spark, add_file("profile.json"), profile)
        summary["profile"] = profile
        summary["task_status"]["profile"] = "completed"

    data = raw
    if "clean" in args.task_list:
        with timer.track("clean"):
            data, report = clean_dataframe(raw, target=target)
        write_json(spark, add_file("cleaning_report.json"), report)
        summary["cleaning"] = report
        summary["task_status"]["clean"] = "completed"
    data = data.cache()
    summary["rows_for_analysis"] = data.count()

    if "clean" in args.task_list and not args.no_save_cleaned:
        with timer.track("save_cleaned"):
            files = max(1, math.ceil(summary["rows_for_analysis"] / 2_000_000))
            data.coalesce(files).write.mode("overwrite").parquet(add_file("cleaned"))

    if target and target not in data.columns:
        target = None
    features = select_features(data, target=target, include=_csv_list(args.features), exclude=_csv_list(args.exclude))
    summary["features"] = {"numeric": features.numeric, "categorical": features.categorical}

    def run_task(name: str, fn):
        if name not in args.task_list:
            return None
        try:
            with timer.track(name):
                result = fn()
            summary["task_status"][name] = "completed"
            return result
        except Exception as exc:  # keep other tasks running, report the failure
            summary["task_status"][name] = "failed"
            summary["errors"][name] = f"{type(exc).__name__}: {exc}"
            print(f"[sparkpulse] task {name} failed:\n{traceback.format_exc()}", file=sys.stderr)
            return None

    def supervised_task():
        if not target:
            raise ValueError("No target column available for supervised learning")
        model_path = add_file("supervised/model") if args.save_model else None
        res = run_supervised(
            data, target, features, max_train_rows=args.max_train_rows, num_trees=args.num_trees, model_path=model_path
        )
        write_csv(spark, add_file("supervised/predictions_sample.csv"), res["predictions_sample"])
        write_csv(spark, add_file("supervised/feature_importance.csv"), res["feature_importance"])
        res = {k: v for k, v in res.items() if k != "predictions_sample"}
        write_json(spark, add_file("supervised/metrics.json"), res)
        return res

    def kmeans_task():
        km_features = features.numeric or numeric_columns(data, exclude=[target] if target else None)
        res = run_kmeans(data, km_features[:10], k=args.k, elbow=args.elbow)
        write_json(spark, add_file("kmeans/metrics.json"), res)
        write_csv(spark, add_file("kmeans/cluster_sizes.csv"), res["cluster_sizes"])
        write_csv(spark, add_file("kmeans/cluster_profiles.csv"), res["cluster_profiles"])
        return res

    def features_task():
        cols = list(dict.fromkeys(features.numeric + ([target] if target else [])))
        cols = [c for c in cols if c in numeric_columns(data)] or numeric_columns(data)
        res = run_feature_analysis(data, cols, target=target)
        sup = summary.get("supervised")
        if sup:
            res["feature_importance"] = sup["feature_importance"]
        write_json(spark, add_file("features/correlations.json"), res)
        write_csv(spark, add_file("features/correlation_matrix.csv"), res["matrix"], ["feature", *res["columns"]])
        return res

    def aggregate_task():
        res = run_aggregations(data, group_by=_csv_list(args.group_by), target=target)
        for name, rows in res["tables"].items():
            write_csv(spark, add_file(f"aggregation/{name}.csv"), rows)
        write_json(spark, add_file("aggregation/results.json"), res)
        return res

    summary["supervised"] = run_task("supervised", supervised_task)
    summary["kmeans"] = run_task("kmeans", kmeans_task)
    summary["feature_analysis"] = run_task("features", features_task)
    summary["aggregation"] = run_task("aggregate", aggregate_task)
    data.unpersist()

    summary["timings"] = timer.as_dict()
    write_json(spark, add_file("timings.json"), summary["timings"])
    summary["status"] = "completed"
    summary["finished_at"] = now_iso()
    summary["duration_s"] = round(time.perf_counter() - started, 3)
    summary["files"].append("summary.json")
    write_json(spark, join_path(out, "summary.json"), summary)
    return summary


def _executor_count(spark: SparkSession) -> int:
    try:
        return max(1, spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1)
    except Exception:
        return 1


def run_benchmark(spark: SparkSession, args) -> dict:
    """Time one task `warmup + repeats` times on the same cached, cleaned input."""
    partitions = configure_partitions(spark, args.shuffle_partitions)
    prep_start = time.perf_counter()
    raw = load_input(spark, args)
    target = args.target or choose_default_target(raw)
    if args.benchmark_task == "clean":
        data = raw
    else:
        data, _ = clean_dataframe(raw, target=target)
    # spread the cached input evenly so every core/node gets work (small files load as few partitions)
    data = data.repartition(partitions).cache()
    rows = data.count()
    prep_s = time.perf_counter() - prep_start
    features = select_features(data, target=target)

    def task():
        if args.benchmark_task == "kmeans":
            _, assigned = fit_kmeans(data, features.numeric[:10], k=args.k)
            assigned.select("cluster").groupBy("cluster").count().collect()
        elif args.benchmark_task == "aggregate":
            run_aggregations(data, group_by=_csv_list(args.group_by), target=target)
        elif args.benchmark_task == "supervised":
            run_supervised(data, target, features, max_train_rows=args.max_train_rows, num_trees=args.num_trees)
        else:
            clean_dataframe(data, target=target)

    def timed() -> float:
        start = time.perf_counter()
        task()
        return round(time.perf_counter() - start, 3)

    warmups = [timed() for _ in range(args.warmup)]
    times = [timed() for _ in range(args.repeats)]
    result = {
        "task": args.benchmark_task,
        "application_id": spark.sparkContext.applicationId,
        "config": args.config_label,
        "nodes": args.nodes,
        "rows": rows,
        "input": args.input,
        "prep_s": round(prep_s, 3),
        "warmup_s": warmups,
        "times_s": times,
        "avg_s": round(sum(times) / len(times), 3) if times else None,
        "executors": _executor_count(spark),
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions": partitions,
        "input_partitions": data.rdd.getNumPartitions(),
        "timestamp": now_iso(),
    }
    data.unpersist()
    write_json(spark, join_path(args.output, f"{args.benchmark_task}.json"), result)
    return result


def main(argv: list[str] | None = None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    spark = spark or build_spark(f"sparkpulse-{args.benchmark_task or 'pipeline'}-{args.job_id or 'adhoc'}")
    if args.benchmark_task:
        result = run_benchmark(spark, args)
        print(json.dumps(result))
        return result
    try:
        summary = run_pipeline(spark, args)
    except Exception as exc:
        error = {
            "job_id": args.job_id,
            "status": "failed",
            "error": f"{type(exc).__name__}: {exc}",
            "application_id": spark.sparkContext.applicationId,
            "traceback": traceback.format_exc(),
            "finished_at": now_iso(),
        }
        try:
            write_json(spark, join_path(args.output, "error.json"), error)
            write_json(spark, join_path(args.output, "summary.json"), {**error, "files": ["error.json"]})
        except Exception:
            traceback.print_exc()
        raise
    print(
        json.dumps({"status": summary["status"], "task_status": summary["task_status"], "timings": summary["timings"]})
    )
    return summary


if __name__ == "__main__":
    main()
