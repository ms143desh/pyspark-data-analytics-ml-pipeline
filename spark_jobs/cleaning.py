"""Cleaning operations: duplicate removal, null handling, invalid-row filtering, feature derivation."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_jobs.schema_utils import is_taxi_dataset, numeric_columns, string_columns

TAXI_RULES = {
    "fare_amount": (0.0, 500.0),
    "trip_distance": (0.0, 100.0),
    "trip_duration_min": (1.0, 180.0),
    "passenger_count": (1.0, 6.0),
}


def derive_taxi_features(df: DataFrame) -> DataFrame:
    pickup, dropoff = F.col("tpep_pickup_datetime"), F.col("tpep_dropoff_datetime")
    duration = (F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / 60.0
    df = (
        df.withColumn("trip_duration_min", F.round(duration, 2))
        .withColumn("pickup_hour", F.hour(pickup))
        .withColumn("pickup_dow", F.dayofweek(pickup))
        .withColumn("is_weekend", F.when(F.dayofweek(pickup).isin(1, 7), 1).otherwise(0))
    )
    return df.withColumn(
        "speed_mph",
        F.when(
            F.col("trip_duration_min") > 0, F.round(F.col("trip_distance") / (F.col("trip_duration_min") / 60.0), 2)
        ),
    )


def filter_taxi_rows(df: DataFrame) -> DataFrame:
    cond = F.lit(True)
    for col, (low, high) in TAXI_RULES.items():
        if col in df.columns:
            c = F.col(col)
            # passenger_count nulls are imputed later instead of dropped
            null_ok = c.isNull() if col == "passenger_count" else F.lit(False)
            in_range = ((c > low) if low == 0.0 else (c >= low)) & (c <= high)
            cond = cond & (null_ok | in_range)
    return df.filter(cond)


def clean_dataframe(
    df: DataFrame,
    target: str | None = None,
    null_column_threshold: float = 0.5,
    taxi_mode: bool | None = None,
) -> tuple[DataFrame, dict]:
    """Return (clean_df, report). Each step records rows/columns before and after."""
    steps: list[dict] = []
    initial_rows = df.count()
    current_rows = initial_rows

    def record(name: str, description: str, new_df: DataFrame, count: bool = True):
        nonlocal current_rows
        after = new_df.count() if count else current_rows
        steps.append(
            {
                "step": name,
                "description": description,
                "rows_before": current_rows,
                "rows_after": after,
                "rows_removed": current_rows - after,
                "columns_after": len(new_df.columns),
            }
        )
        current_rows = after
        return new_df

    # 1. Remove exact duplicate rows
    df = record("remove_duplicates", "Dropped exact duplicate rows", df.dropDuplicates())

    # 2. Drop columns that are mostly empty (never the target)
    null_counts = df.agg(*[F.sum(F.col(c).isNull().cast("long")).alias(c) for c in df.columns]).first().asDict()
    sparse_cols = [
        c
        for c, n in null_counts.items()
        if c != target and current_rows and (n or 0) / current_rows > null_column_threshold
    ]
    df = record(
        "drop_sparse_columns",
        f"Dropped columns with >{int(null_column_threshold * 100)}% nulls: {sparse_cols or 'none'}",
        df.drop(*sparse_cols),
        count=False,
    )

    # 3. Drop rows with missing target
    if target:
        df = record("drop_null_target", f"Dropped rows where target '{target}' is null", df.dropna(subset=[target]))

    # 4. Domain-specific derivation + filtering of invalid rows
    taxi_mode = is_taxi_dataset(df) if taxi_mode is None else taxi_mode
    if taxi_mode:
        df = derive_taxi_features(df)
        df = record(
            "filter_invalid_rows",
            "Derived trip features and removed invalid trips (fare<=0, distance outside (0,100], "
            "duration outside [1,180] min, passengers outside [1,6])",
            filter_taxi_rows(df),
        )

    # 5. Impute remaining nulls: numeric -> median, string -> 'unknown'
    numeric = numeric_columns(df, exclude=[target] if target else None)
    fill_values: dict = {}
    if numeric:
        medians = (
            df.agg(*[F.percentile_approx(F.col(c).cast("double"), 0.5, 1000).alias(c) for c in numeric])
            .first()
            .asDict()
        )
        for c in numeric:
            if medians[c] is not None:
                dtype = dict(df.dtypes)[c]
                fill_values[c] = (
                    medians[c]
                    if dtype in ("double", "float") or dtype.startswith("decimal")
                    else int(round(medians[c]))
                )
    strings = string_columns(df, exclude=[target] if target else None)
    fill_values.update({c: "unknown" for c in strings})
    if fill_values:
        df = df.fillna(fill_values)
    df = record(
        "impute_nulls",
        f"Filled nulls: {len(numeric)} numeric columns with median, {len(strings)} text columns with 'unknown'",
        df,
        count=False,
    )

    report = {
        "initial_rows": initial_rows,
        "final_rows": current_rows,
        "rows_removed": initial_rows - current_rows,
        "removed_pct": round(100.0 * (initial_rows - current_rows) / initial_rows, 2) if initial_rows else 0.0,
        "dropped_columns": sparse_cols,
        "taxi_mode": taxi_mode,
        "imputed_values": {k: v for k, v in fill_values.items()},
        "steps": steps,
    }
    return df, report
