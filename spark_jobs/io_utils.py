"""Write small result files (JSON/CSV) through Hadoop FileSystem so the same code works for
local paths and gs:// URIs (Dataproc ships the GCS connector)."""

import csv
import io
import json
import math
from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession


def join_path(base: str, *parts: str) -> str:
    return "/".join([base.rstrip("/"), *[p.strip("/") for p in parts]])


def _json_default(value):
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def sanitize(value):
    """Make values JSON safe (NaN/Inf -> None, Decimal -> float, nested structures)."""
    if isinstance(value, float):
        return None if math.isnan(value) or math.isinf(value) else value
    if isinstance(value, Decimal):
        return sanitize(float(value))
    if isinstance(value, dict):
        return {str(k): sanitize(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [sanitize(v) for v in value]
    return value


def write_text(spark: SparkSession, path: str, text: str) -> None:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    fs.setWriteChecksum(False)
    stream = fs.create(hadoop_path, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def read_text(spark: SparkSession, path: str) -> str:
    return "\n".join(r.value for r in spark.read.text(path, wholetext=True).collect())


def write_json(spark: SparkSession, path: str, payload) -> None:
    write_text(spark, path, json.dumps(sanitize(payload), indent=2, default=_json_default))


def write_csv(spark: SparkSession, path: str, rows: list[dict], columns: list[str] | None = None) -> None:
    columns = columns or (list(rows[0].keys()) if rows else [])
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        writer.writerow({k: _json_default(v) if isinstance(v, datetime | date) else v for k, v in row.items()})
    write_text(spark, path, buffer.getvalue())


def rows_to_dicts(rows) -> list[dict]:
    return [sanitize(r.asDict()) for r in rows]
