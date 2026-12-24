"""Dataset profiling: rows, columns, data types, missing values, distinct counts and numeric stats."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_jobs.schema_utils import numeric_columns


def _null_condition(df: DataFrame, column: str):
    dtype = dict(df.dtypes)[column]
    cond = F.col(column).isNull()
    if dtype in ("double", "float"):
        cond = cond | F.isnan(F.col(column))
    return cond


def profile_dataframe(df: DataFrame, include_duplicates: bool = True) -> dict:
    columns = df.columns
    row_count = df.count()

    null_and_distinct = (
        df.agg(
            *[F.sum(_null_condition(df, c).cast("long")).alias(f"n__{c}") for c in columns],
            *[F.approx_count_distinct(F.col(c)).alias(f"d__{c}") for c in columns],
        )
        .first()
        .asDict()
    )

    numeric = numeric_columns(df)
    stats: dict[str, dict] = {}
    if numeric:
        aggs = []
        for c in numeric:
            col = F.col(c).cast("double")
            aggs += [
                F.min(col).alias(f"min__{c}"),
                F.max(col).alias(f"max__{c}"),
                F.mean(col).alias(f"mean__{c}"),
                F.stddev(col).alias(f"std__{c}"),
                F.percentile_approx(col, 0.5, 1000).alias(f"median__{c}"),
            ]
        values = df.agg(*aggs).first().asDict()
        for c in numeric:
            stats[c] = {k: values[f"{k}__{c}"] for k in ("min", "max", "mean", "std", "median")}

    column_profiles = []
    for name, dtype in df.dtypes:
        missing = int(null_and_distinct[f"n__{name}"] or 0)
        column_profiles.append(
            {
                "name": name,
                "type": dtype,
                "missing": missing,
                "missing_pct": round(100.0 * missing / row_count, 2) if row_count else 0.0,
                "distinct": int(null_and_distinct[f"d__{name}"] or 0),
                **stats.get(name, {}),
            }
        )

    duplicates = row_count - df.dropDuplicates().count() if include_duplicates else None
    total_missing = sum(c["missing"] for c in column_profiles)
    return {
        "row_count": row_count,
        "column_count": len(columns),
        "dtypes": {name: dtype for name, dtype in df.dtypes},
        "numeric_columns": numeric,
        "total_missing": total_missing,
        "missing_cells_pct": round(100.0 * total_missing / (row_count * len(columns)), 2) if row_count else 0.0,
        "duplicate_rows": duplicates,
        "columns": column_profiles,
    }
