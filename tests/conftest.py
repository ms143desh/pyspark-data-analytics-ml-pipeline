import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = ROOT / "data" / "sample"
sys.path.insert(0, str(ROOT))


def _ensure_java_home():
    if os.environ.get("JAVA_HOME"):
        return
    try:
        home = subprocess.run(["/usr/libexec/java_home", "-v", "17"], capture_output=True, text=True, check=True)
        os.environ["JAVA_HOME"] = home.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        pass


_ensure_java_home()
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("sparkpulse-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def taxi_csv() -> str:
    return str(SAMPLE_DIR / "sample_taxi.csv")


@pytest.fixture(scope="session")
def churn_csv() -> str:
    return str(SAMPLE_DIR / "customer_churn.csv")


@pytest.fixture(scope="session")
def churn_json() -> str:
    return str(SAMPLE_DIR / "customer_churn.json")


@pytest.fixture(scope="session")
def churn_parquet() -> str:
    return str(SAMPLE_DIR / "customer_churn.parquet")
