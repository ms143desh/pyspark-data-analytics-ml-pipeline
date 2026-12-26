"""Feature selection shared by the ML tasks."""

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_jobs.schema_utils import is_taxi_dataset, low_cardinality_strings, numeric_columns, string_columns

TAXI_FEATURES = [
    "trip_distance",
    "trip_duration_min",
    "pickup_hour",
    "pickup_dow",
    "is_weekend",
    "passenger_count",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
    "payment_type",
]
ID_HINTS = ("id", "uuid", "index")
# typical label names across domains, in priority order (exact match first, then substring)
TARGET_HINTS = (
    "target",
    "label",
    "outcome",
    "class",
    "y",
    "churn",
    "attrition",
    "default",
    "fraud",
    "failure",
    "readmit",
    "revenue",
    "sales",
    "price",
    "yield",
    "kwh",
    "consumption",
    "income",
)


@dataclass
class FeatureSet:
    numeric: list[str]
    categorical: list[str] = field(default_factory=list)

    @property
    def all(self) -> list[str]:
        return self.numeric + self.categorical


def _looks_like_id(name: str) -> bool:
    lower = name.lower()
    return lower in ID_HINTS or (lower.endswith("_id") and not lower.endswith("locationid"))


def select_features(
    df: DataFrame,
    target: str | None = None,
    include: list[str] | None = None,
    exclude: list[str] | None = None,
    max_numeric: int = 20,
) -> FeatureSet:
    exclude = set(exclude or [])
    if target:
        exclude.add(target)
    if include:
        cols = [c for c in include if c in df.columns and c not in exclude]
        numeric_set = set(numeric_columns(df))
        return FeatureSet(
            numeric=[c for c in cols if c in numeric_set],
            categorical=[c for c in cols if c not in numeric_set],
        )
    if is_taxi_dataset(df) or set(TAXI_FEATURES[:3]).issubset(df.columns):
        numeric_set = set(numeric_columns(df))
        return FeatureSet(numeric=[c for c in TAXI_FEATURES if c in numeric_set and c not in exclude])

    numeric = [c for c in numeric_columns(df, exclude=list(exclude)) if not _looks_like_id(c)]
    # drop constant numeric columns
    if numeric:
        stds = df.agg(*[F.stddev(F.col(c).cast("double")).alias(c) for c in numeric]).first().asDict()
        numeric = [c for c in numeric if stds[c] not in (None, 0.0)]
    categorical = [c for c in low_cardinality_strings(df, exclude=list(exclude)) if not _looks_like_id(c)]
    return FeatureSet(numeric=numeric[:max_numeric], categorical=categorical[:10])


def choose_default_target(df: DataFrame) -> str | None:
    """Pick a sensible target when the user doesn't specify one."""
    if "fare_amount" in df.columns:
        return "fare_amount"
    candidates = [c for c in df.columns if not _looks_like_id(c)]
    for hint in TARGET_HINTS:  # exact names first ...
        for c in candidates:
            if c.lower() == hint:
                return c
    for hint in TARGET_HINTS:  # ... then names containing a hint (e.g. "defaulted", "energy_kwh")
        if len(hint) < 3:
            continue
        for c in candidates:
            if hint in c.lower():
                return c
    # datasets usually put the label last: use it if it is numeric or a low-cardinality text label
    last = next((c for c in reversed(df.columns) if not _looks_like_id(c)), None)
    if last in numeric_columns(df):
        return last
    if last in string_columns(df):
        distinct = df.select(last).distinct().limit(21).count()
        if 2 <= distinct <= 20:
            return last
    numeric = [c for c in numeric_columns(df) if not _looks_like_id(c)]
    return numeric[-1] if numeric else None
