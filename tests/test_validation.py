import json

import pytest

from app.validation import ValidationError, sniff_dataset, validate_filename, validate_size


@pytest.mark.parametrize(
    "name,expected",
    [
        ("data.csv", ("data.csv", "csv")),
        ("My Data (1).CSV", ("My_Data_1.csv", "csv")),
        ("../../etc/x.json", ("x.json", "json")),
        ("events.jsonl", ("events.jsonl", "json")),
        ("t.parquet", ("t.parquet", "parquet")),
    ],
)
def test_validate_filename(name, expected):
    assert validate_filename(name) == expected


@pytest.mark.parametrize("name", ["", "noext", "x.exe", "a.xlsx", "evil.csv.sh"])
def test_validate_filename_rejects(name):
    with pytest.raises(ValidationError):
        validate_filename(name)


def test_validate_size():
    validate_size(10, 100)
    for bad in (0, None, 101):
        with pytest.raises(ValidationError):
            validate_size(bad, 100)


def test_csv_ok():
    data = b"a,b,c\n1,2,3\n4,5,6\n"
    r = sniff_dataset("csv", data, len(data))
    assert r["columns"] == ["a", "b", "c"]
    assert r["preview"][0] == {"a": "1", "b": "2", "c": "3"}


def test_csv_truncated_head_ignores_partial_line():
    data = b"a,b\n1,2\n3,4\n5,"
    r = sniff_dataset("csv", data, len(data) + 1000)
    assert r["sampled_rows"] == 2


@pytest.mark.parametrize(
    "data,msg",
    [
        (b"a;b;c\n1;2;3\n", "comma-separated"),
        (b"single\n1\n", "at least 2 columns"),
        (b"a,a\n1,2\n", "duplicate"),
        (b"a,b\n", "no data rows"),
        (b"a,,c\n1,2,3\n", "empty column"),
        (b"a,b,c\n1\n2\n3,4,5\n", "do not match"),
    ],
)
def test_csv_errors(data, msg):
    with pytest.raises(ValidationError, match=msg):
        sniff_dataset("csv", data, len(data))


def test_json_lines_and_array():
    jl = b'{"a": 1, "b": 2}\n{"a": 3, "b": 4}\n'
    assert sniff_dataset("json", jl, len(jl))["layout"] == "json-lines"
    arr = json.dumps([{"a": 1, "b": 2}, {"a": 3, "c": 5}]).encode()
    r = sniff_dataset("json", arr, len(arr))
    assert r["columns"] == ["a", "b", "c"] and r["layout"] == "json-array"
    truncated = arr[:-10]
    assert sniff_dataset("json", truncated, len(arr))["columns"][0] == "a"


def test_json_multiline_object():
    data = json.dumps({"a": 1, "b": {"c": 2}}, indent=2).encode()
    assert sniff_dataset("json", data, len(data))["layout"] == "json-multiline"


@pytest.mark.parametrize(
    "data,msg",
    [
        (b"{not json", "Invalid JSON"),
        (b"[1, 2, 3]", "objects"),
        (b'{"only": 1}\n', "at least 2 fields"),
        (b"   ", "empty"),
    ],
)
def test_json_errors(data, msg):
    with pytest.raises(ValidationError, match=msg):
        sniff_dataset("json", data, len(data))


def test_parquet_magic(tmp_path):
    ok = b"PAR1" + b"\x00" * 20 + b"PAR1"
    assert sniff_dataset("parquet", ok[:8], len(ok), tail=ok[-8:])["columns"] is None
    with pytest.raises(ValidationError, match="Parquet"):
        sniff_dataset("parquet", b"hello world", 11, tail=b"world")
