"""Build a schema-consistent benchmark dataset from NYC TLC monthly Parquet files.

Monthly files drift in column types (e.g. passenger_count int vs double, airport_fee casing), so each file
is read on its own, cast to a canonical schema, unioned and optionally replicated to reach a target size.

  spark-submit prepare_data.py --inputs gs://B/raw/nyc-taxi/yellow_tripdata_2024-01.parquet,... \
      --output gs://B/bench/taxi --replicate 1
"""

import argparse
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CANONICAL = {
    "VendorID": "int",
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "double",
    "trip_distance": "double",
    "RatecodeID": "double",
    "store_and_fwd_flag": "string",
    "PULocationID": "int",
    "DOLocationID": "int",
    "payment_type": "int",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "congestion_surcharge": "double",
}


def canonicalize(df: DataFrame) -> DataFrame:
    lower = {c.lower(): c for c in df.columns}
    cols = []
    for name, dtype in CANONICAL.items():
        src = lower.get(name.lower())
        cols.append((F.col(src) if src else F.lit(None)).cast(dtype).alias(name))
    return df.select(cols)


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--inputs", required=True, help="Comma-separated parquet files")
    p.add_argument("--output", required=True)
    p.add_argument("--replicate", type=int, default=1, help="Union the data N times (scale-up for benchmarks)")
    p.add_argument("--partitions", type=int, default=0)
    args = p.parse_args(argv)
    spark = SparkSession.builder.appName("sparkpulse-prepare-data").getOrCreate()
    frames = [canonicalize(spark.read.parquet(path.strip())) for path in args.inputs.split(",") if path.strip()]
    df = reduce(DataFrame.unionByName, frames)
    if args.replicate > 1:
        df = reduce(DataFrame.unionByName, [df] * args.replicate)
    if args.partitions:
        df = df.repartition(args.partitions)
    df.write.mode("overwrite").parquet(args.output)
    written = spark.read.parquet(args.output).count()
    print(f"wrote {written} rows to {args.output}")


if __name__ == "__main__":
    main()
