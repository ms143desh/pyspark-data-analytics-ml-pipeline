"""Analytics task 2: group-by aggregations (taxi KPIs or generic categorical breakdowns)."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs.io_utils import rows_to_dicts
from spark_jobs.schema_utils import is_taxi_dataset, low_cardinality_strings, numeric_columns

PAYMENT_TYPES = {1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute", 5: "Unknown", 6: "Voided"}


def _round_all(df: DataFrame, digits: int = 2) -> DataFrame:
    return df.select(
        *[F.round(F.col(c), digits).alias(c) if t in ("double", "float") else F.col(c) for c, t in df.dtypes]
    )


def taxi_aggregations(df: DataFrame) -> dict[str, list[dict]]:
    tip_pct = F.when(F.col("fare_amount") > 0, 100.0 * F.col("tip_amount") / F.col("fare_amount"))
    revenue_col = "total_amount" if "total_amount" in df.columns else "fare_amount"
    kpis = [
        F.count("*").alias("trips"),
        F.avg("fare_amount").alias("avg_fare"),
        F.avg("trip_distance").alias("avg_distance"),
        F.avg("trip_duration_min").alias("avg_duration_min"),
        F.sum(revenue_col).alias("revenue"),
    ]
    if "tip_amount" in df.columns:
        kpis.append(F.avg(tip_pct).alias("avg_tip_pct"))
    out = {
        "by_hour": df.groupBy("pickup_hour").agg(*kpis).orderBy("pickup_hour"),
        "by_weekday": df.groupBy("pickup_dow").agg(*kpis).orderBy("pickup_dow"),
    }
    if "payment_type" in df.columns:
        mapping = F.create_map(*[x for k, v in PAYMENT_TYPES.items() for x in (F.lit(k), F.lit(v))])
        out["by_payment_type"] = (
            df.withColumn("payment", F.coalesce(mapping[F.col("payment_type").cast("int")], F.lit("Other")))
            .groupBy("payment")
            .agg(*kpis)
            .orderBy(F.desc("trips"))
        )
    if "PULocationID" in df.columns:
        zone = df.groupBy("PULocationID").agg(*kpis)
        w = Window.orderBy(F.desc("revenue"))
        out["top_pickup_zones"] = zone.withColumn("rank", F.row_number().over(w)).filter("rank <= 10").orderBy("rank")
    return {name: rows_to_dicts(_round_all(frame).collect()) for name, frame in out.items()}


def generic_aggregations(
    df: DataFrame, group_by: list[str] | None = None, target: str | None = None, max_groups: int = 50
) -> dict[str, list[dict]]:
    numeric = numeric_columns(df)
    measures = list(dict.fromkeys(([target] if target in numeric else []) + numeric))[:5]
    groups = [g for g in (group_by or []) if g in df.columns] or low_cardinality_strings(df)[:2]
    if not groups:
        # fall back to the lowest-cardinality integer column
        ints = [c for c, t in df.dtypes if t in ("int", "bigint", "smallint", "tinyint")]
        if ints:
            counts = df.agg(*[F.approx_count_distinct(c).alias(c) for c in ints]).first().asDict()
            candidates = [c for c in ints if 2 <= counts[c] <= max_groups]
            groups = sorted(candidates, key=lambda c: counts[c])[:1]
    out: dict[str, list[dict]] = {}
    for g in groups:
        aggs = [F.count("*").alias("count")]
        for m in measures:
            if m != g:
                aggs += [F.avg(m).alias(f"avg_{m}"), F.min(m).alias(f"min_{m}"), F.max(m).alias(f"max_{m}")]
        frame = df.groupBy(g).agg(*aggs).orderBy(F.desc("count")).limit(max_groups)
        out[f"by_{g}"] = rows_to_dicts(_round_all(frame).collect())
    if not out:
        summary = df.agg(F.count("*").alias("count"), *[F.avg(m).alias(f"avg_{m}") for m in measures])
        out["overall"] = rows_to_dicts(_round_all(summary).collect())
    return out


def run_aggregations(df: DataFrame, group_by: list[str] | None = None, target: str | None = None) -> dict:
    if is_taxi_dataset(df) and "pickup_hour" in df.columns and not group_by:
        return {"mode": "taxi", "tables": taxi_aggregations(df)}
    return {"mode": "generic", "tables": generic_aggregations(df, group_by, target)}
