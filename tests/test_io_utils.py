import csv
import json
import math
from decimal import Decimal

from spark_jobs.io_utils import join_path, sanitize, write_csv, write_json


def test_join_path():
    assert join_path("gs://b/out/", "/x/", "y.json") == "gs://b/out/x/y.json"


def test_sanitize():
    assert sanitize({"a": math.nan, "b": [math.inf, 1.5], "c": Decimal("2.5")}) == {
        "a": None,
        "b": [None, 1.5],
        "c": 2.5,
    }


def test_write_json_and_csv(spark, tmp_path):
    jp = str(tmp_path / "nested" / "r.json")
    write_json(spark, jp, {"x": 1, "nan": math.nan})
    assert json.loads(open(jp).read()) == {"x": 1, "nan": None}
    assert not list((tmp_path / "nested").glob(".*.crc"))

    cp = str(tmp_path / "t.csv")
    write_csv(spark, cp, [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}])
    with open(cp) as f:
        assert list(csv.DictReader(f)) == [{"a": "1", "b": "x"}, {"a": "2", "b": "y"}]


def test_write_csv_empty(spark, tmp_path):
    cp = str(tmp_path / "empty.csv")
    write_csv(spark, cp, [], ["a", "b"])
    assert open(cp).read().strip() == "a,b"
