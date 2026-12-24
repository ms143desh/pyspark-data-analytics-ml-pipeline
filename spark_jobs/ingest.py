"""Dataset ingestion and validation for CSV, JSON and Parquet inputs."""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SUPPORTED_FORMATS = ("csv", "json", "parquet")


class DataValidationError(ValueError):
    """Raised when an input dataset cannot be processed."""


def detect_format(path: str) -> str:
    ext = path.rsplit(".", 1)[-1].lower() if "." in path.rsplit("/", 1)[-1] else ""
    aliases = {"jsonl": "json", "ndjson": "json", "pq": "parquet"}
    fmt = aliases.get(ext, ext)
    if fmt not in SUPPORTED_FORMATS:
        raise DataValidationError(f"Unsupported file type '.{ext}'. Use one of: {', '.join(SUPPORTED_FORMATS)}")
    return fmt


def sanitize_columns(df: DataFrame) -> DataFrame:
    """Rename columns to Spark/ML friendly identifiers (no spaces, dots or special chars)."""
    seen: dict[str, int] = {}
    renamed = []
    for name in df.columns:
        clean = re.sub(r"[^0-9a-zA-Z_]+", "_", name.strip()).strip("_") or "col"
        if clean[0].isdigit():
            clean = f"c_{clean}"
        if clean in seen:
            seen[clean] += 1
            clean = f"{clean}_{seen[clean]}"
        else:
            seen[clean] = 0
        renamed.append(F.col(f"`{name}`").alias(clean))
    return df.select(renamed)


def read_dataset(spark: SparkSession, path: str, fmt: str | None = None) -> DataFrame:
    fmt = (fmt or detect_format(path)).lower()
    if fmt not in SUPPORTED_FORMATS:
        raise DataValidationError(f"Unsupported format '{fmt}'")
    try:
        if fmt == "csv":
            df = (
                spark.read.option("header", True)
                .option("inferSchema", True)
                .option("mode", "PERMISSIVE")
                .option("multiLine", False)
                .option("escape", '"')
                .csv(path)
            )
        elif fmt == "json":
            df = spark.read.json(path)
            if not df.columns or df.columns == ["_corrupt_record"]:
                df = spark.read.option("multiLine", True).json(path)
        else:
            df = spark.read.parquet(path)
    except Exception as exc:
        if "Path does not exist" in str(exc) or "FileNotFound" in type(exc).__name__:
            raise DataValidationError(f"Input not found: {path}") from exc
        raise
    if "_corrupt_record" in df.columns:
        df = df.drop("_corrupt_record")
    return sanitize_columns(df)


def validate_dataframe(df: DataFrame, target: str | None = None, min_columns: int = 2) -> dict:
    """Run structural checks and return basic facts; raise DataValidationError on problems."""
    if len(df.columns) < min_columns:
        raise DataValidationError(f"Dataset needs at least {min_columns} columns, found {len(df.columns)}")
    if target and target not in df.columns:
        raise DataValidationError(f"Target column '{target}' not found. Available: {', '.join(df.columns)}")
    if df.limit(1).count() == 0:
        raise DataValidationError("Dataset is empty (0 rows)")
    non_null = df.select([F.count(F.col(c)).alias(c) for c in df.columns]).first().asDict()
    if all(v == 0 for v in non_null.values()):
        raise DataValidationError("All columns are null")
    return {"columns": df.columns, "column_count": len(df.columns), "target": target}
