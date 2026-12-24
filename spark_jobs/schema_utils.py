"""Helpers to classify columns for ML and analytics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

NUMERIC_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType)


def numeric_columns(df: DataFrame, exclude: list[str] | None = None) -> list[str]:
    exclude = set(exclude or [])
    return [f.name for f in df.schema.fields if isinstance(f.dataType, NUMERIC_TYPES) and f.name not in exclude]


def string_columns(df: DataFrame, exclude: list[str] | None = None) -> list[str]:
    exclude = set(exclude or [])
    return [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType) and f.name not in exclude]


def low_cardinality_strings(df: DataFrame, exclude: list[str] | None = None, max_distinct: int = 50) -> list[str]:
    cols = string_columns(df, exclude)
    if not cols:
        return []
    counts = df.agg(*[F.approx_count_distinct(c).alias(c) for c in cols]).first().asDict()
    return [c for c in cols if 2 <= (counts[c] or 0) <= max_distinct]


def is_taxi_dataset(df: DataFrame) -> bool:
    required = {"tpep_pickup_datetime", "tpep_dropoff_datetime", "fare_amount", "trip_distance"}
    return required.issubset(set(df.columns))
