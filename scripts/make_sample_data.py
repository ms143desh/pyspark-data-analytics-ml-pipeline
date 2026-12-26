"""Generate small deterministic sample datasets (with nulls, duplicates and invalid rows) for demos/tests.

Datasets: NYC-taxi-like trips, customer churn, plus multi-industry samples from scripts/domain_datasets.py
(retail, healthcare, finance, real estate, HR, energy, agriculture, manufacturing).

Usage: python scripts/make_sample_data.py [--out data/sample] [--taxi-rows 3000] [--churn-rows 1500] [--no-domains]
"""

import argparse
import csv
import json
import math
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from domain_datasets import DATASETS  # noqa: E402

TAXI_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
]


def taxi_rows(n: int, rng: random.Random) -> list[dict]:
    base = datetime(2024, 1, 1)
    rows = []
    for _ in range(n):
        pickup = base + timedelta(minutes=rng.randint(0, 31 * 24 * 60 - 1))
        distance = round(max(0.3, rng.lognormvariate(0.6, 0.8)), 2)
        hour_factor = 1.4 if pickup.hour in (7, 8, 9, 16, 17, 18) else 1.0
        duration = max(2.0, distance * rng.uniform(2.5, 4.5) * hour_factor + rng.uniform(0, 5))
        ratecode = 2 if rng.random() < 0.03 else 1
        fare = 70.0 if ratecode == 2 else round(3.0 + 2.5 * distance + 0.5 * duration, 2)
        payment = rng.choices([1, 2, 3, 4], weights=[70, 25, 3, 2])[0]
        tip = round(fare * rng.uniform(0.1, 0.25), 2) if payment == 1 else 0.0
        tolls = 6.94 if distance > 12 and rng.random() < 0.4 else 0.0
        total = round(fare + 1.0 + 0.5 + tip + tolls + 1.0 + 2.5, 2)
        rows.append(
            {
                "VendorID": rng.choice([1, 2]),
                "tpep_pickup_datetime": pickup.strftime("%Y-%m-%d %H:%M:%S"),
                "tpep_dropoff_datetime": (pickup + timedelta(minutes=duration)).strftime("%Y-%m-%d %H:%M:%S"),
                "passenger_count": rng.choices([1, 2, 3, 4, 5, 6], weights=[70, 15, 6, 4, 3, 2])[0],
                "trip_distance": distance,
                "RatecodeID": ratecode,
                "store_and_fwd_flag": rng.choices(["N", "Y"], weights=[98, 2])[0],
                "PULocationID": rng.randint(1, 265),
                "DOLocationID": rng.randint(1, 265),
                "payment_type": payment,
                "fare_amount": fare,
                "extra": 1.0,
                "mta_tax": 0.5,
                "tip_amount": tip,
                "tolls_amount": tolls,
                "improvement_surcharge": 1.0,
                "total_amount": total,
                "congestion_surcharge": 2.5,
            }
        )
    # Data quality issues
    for row in rng.sample(rows, k=n // 20):
        row["passenger_count"] = None
        row["RatecodeID"] = None
    for row in rng.sample(rows, k=n // 50):
        row["congestion_surcharge"] = None
    for row in rng.sample(rows, k=n // 100):
        row["fare_amount"] = -abs(row["fare_amount"])
    for row in rng.sample(rows, k=n // 100):
        row["trip_distance"] = 0.0
    for row in rng.sample(rows, k=n // 200):
        row["fare_amount"] = None
    rows += [dict(r) for r in rng.sample(rows, k=n // 40)]  # exact duplicates
    rng.shuffle(rows)
    return rows


def churn_rows(n: int, rng: random.Random) -> list[dict]:
    rows = []
    for i in range(n):
        tenure = rng.randint(1, 72)
        contract = rng.choices(["month-to-month", "one-year", "two-year"], weights=[55, 25, 20])[0]
        monthly = round(rng.uniform(20, 120), 2)
        support_calls = rng.randint(0, 9)
        internet = rng.choice(["dsl", "fiber", "none"])
        score = (
            -0.04 * tenure
            + 0.02 * monthly
            + 0.35 * support_calls
            + (1.2 if contract == "month-to-month" else -0.8)
            + (0.5 if internet == "fiber" else 0)
            - 1.5
        )
        churn = "yes" if rng.random() < 1 / (1 + math.exp(-score)) else "no"
        rows.append(
            {
                "customer_id": f"C{i:05d}",
                "age": rng.randint(18, 80),
                "tenure_months": tenure,
                "contract": contract,
                "internet_service": internet,
                "monthly_charges": monthly,
                "total_charges": round(monthly * tenure * rng.uniform(0.95, 1.05), 2),
                "support_calls": support_calls,
                "churn": churn,
            }
        )
    for row in rng.sample(rows, k=n // 25):
        row["total_charges"] = None
    for row in rng.sample(rows, k=n // 40):
        row["internet_service"] = None
    rows += [dict(r) for r in rng.sample(rows, k=n // 50)]
    rng.shuffle(rows)
    return rows


def write_csv(path: Path, rows: list[dict], columns: list[str]) -> None:
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        w.writerows(rows)


def write_parquet(path: Path, rows: list[dict]) -> bool:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        print(f"skipping {path.name}: pyarrow not installed")
        return False
    pq.write_table(pa.Table.from_pylist(rows), path)
    return True


def write_dataset(path: Path, rows: list[dict], columns: list[str], fmt: str) -> None:
    if fmt == "csv":
        write_csv(path, rows, columns)
    elif fmt == "jsonl":
        with path.open("w") as f:
            f.writelines(json.dumps(r) + "\n" for r in rows)
    elif fmt == "json-array":
        path.write_text(json.dumps(rows, indent=1))
    elif fmt == "parquet":
        write_parquet(path, rows)
    else:
        raise ValueError(fmt)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/sample")
    ap.add_argument("--taxi-rows", type=int, default=3000)
    ap.add_argument("--churn-rows", type=int, default=1500)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--no-domains", action="store_true", help="only taxi + churn (used for benchmark data)")
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.seed)
    taxi = taxi_rows(args.taxi_rows, rng)
    write_csv(out / "sample_taxi.csv", taxi, TAXI_COLUMNS)
    churn = churn_rows(args.churn_rows, rng)
    write_csv(out / "customer_churn.csv", churn, list(churn[0].keys()))
    with (out / "customer_churn.json").open("w") as f:
        for r in churn[:500]:
            f.write(json.dumps(r) + "\n")
    print(f"wrote {len(taxi)} taxi rows and {len(churn)} churn rows to {out}")
    if args.no_domains:
        return
    write_parquet(out / "customer_churn.parquet", churn)
    for name, (generator, fmt) in DATASETS.items():
        rows, columns = generator(seed=args.seed)
        write_dataset(out / name, rows, columns, fmt)
        print(f"wrote {name}: {len(rows)} rows x {len(columns)} columns ({fmt})")


if __name__ == "__main__":
    main()
