"""Lightweight dataset validation done by the API before any Spark job runs."""

import csv
import io
import json
import re

EXTENSIONS = {"csv": "csv", "json": "json", "jsonl": "json", "ndjson": "json", "parquet": "parquet", "pq": "parquet"}
CONTENT_TYPES = {"csv": "text/csv", "json": "application/json", "parquet": "application/octet-stream"}
SNIFF_BYTES = 64 * 1024


class ValidationError(ValueError):
    pass


def validate_filename(filename: str) -> tuple[str, str]:
    """Return (safe_filename, format) or raise ValidationError."""
    name = (filename or "").replace("\\", "/").rsplit("/", 1)[-1].strip()
    if not name or "." not in name:
        raise ValidationError("File must have a .csv, .json or .parquet extension")
    stem, ext = name.rsplit(".", 1)
    fmt = EXTENSIONS.get(ext.lower())
    if not fmt:
        raise ValidationError(f"Unsupported file type '.{ext}'. Allowed: .csv, .json, .jsonl, .parquet")
    stem = re.sub(r"[^A-Za-z0-9_.-]+", "_", stem).strip("._") or "dataset"
    return f"{stem[:100]}.{ext.lower()}", fmt


def validate_size(size: int | None, max_bytes: int) -> None:
    if size is None or size <= 0:
        raise ValidationError("File is empty")
    if size > max_bytes:
        raise ValidationError(f"File is too large ({size / 1e6:.1f} MB). Limit is {max_bytes / 1e6:.0f} MB")


def _complete_lines(text: str, truncated: bool) -> list[str]:
    lines = text.splitlines()
    if truncated and lines:
        lines = lines[:-1]
    return [line for line in lines if line.strip()]


def sniff_csv(head: bytes, truncated: bool) -> dict:
    text = head.decode("utf-8-sig", errors="replace")
    lines = _complete_lines(text, truncated)
    if not lines:
        raise ValidationError("CSV file has no complete rows")
    rows = list(csv.reader(io.StringIO("\n".join(lines[:200]))))
    header = [h.strip() for h in rows[0]]
    if len(header) < 2:
        if any(d in lines[0] for d in (";", "\t", "|")):
            raise ValidationError("Only comma-separated CSV files are supported")
        raise ValidationError("CSV must have a header row with at least 2 columns")
    if len(set(header)) != len(header):
        raise ValidationError("CSV header contains duplicate column names")
    if any(not h for h in header):
        raise ValidationError("CSV header contains empty column names")
    data = rows[1:]
    if not data:
        raise ValidationError("CSV has a header but no data rows")
    bad = sum(1 for r in data if len(r) != len(header))
    if bad > len(data) / 2:
        raise ValidationError(f"{bad} of {len(data)} sampled rows do not match the header column count")
    preview = [dict(zip(header, r, strict=False)) for r in data[:5]]
    return {"columns": header, "preview": preview, "sampled_rows": len(data), "malformed_rows": bad}


def sniff_json(head: bytes, truncated: bool) -> dict:
    text = head.decode("utf-8-sig", errors="replace").strip()
    if not text:
        raise ValidationError("JSON file is empty")
    decoder = json.JSONDecoder()
    records: list = []
    layout = "json-lines"
    if text.startswith("["):
        layout = "json-array"
        if not truncated:
            try:
                data = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValidationError(f"Invalid JSON: {exc.msg} (line {exc.lineno})") from exc
            records = data[:5] if isinstance(data, list) else []
        else:
            pos = 1
            while len(records) < 5:
                while pos < len(text) and text[pos] in " \r\n\t,":
                    pos += 1
                try:
                    obj, pos = decoder.raw_decode(text, pos)
                except json.JSONDecodeError:
                    break
                records.append(obj)
    else:
        for line in _complete_lines(text, truncated)[:5]:
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                records = []
                break
        if not records:  # pretty-printed single object (multi-line JSON)
            layout = "json-multiline"
            try:
                obj, _ = decoder.raw_decode(text)
                records = [obj]
            except json.JSONDecodeError as exc:
                if not truncated:
                    raise ValidationError(f"Invalid JSON: {exc.msg} (line {exc.lineno})") from exc
                raise ValidationError("Could not parse the beginning of the JSON file") from exc
    if not records or not all(isinstance(r, dict) for r in records):
        raise ValidationError("JSON must contain objects (records), e.g. one object per line or an array of objects")
    columns = list(dict.fromkeys(k for r in records for k in r))
    if len(columns) < 2:
        raise ValidationError("JSON records must have at least 2 fields")
    return {"columns": columns, "preview": records[:5], "layout": layout}


def sniff_parquet(head: bytes, tail: bytes) -> dict:
    if head[:4] != b"PAR1" or tail[-4:] != b"PAR1":
        raise ValidationError("Not a valid Parquet file (missing PAR1 magic bytes)")
    return {"columns": None, "preview": [], "note": "Parquet schema is read by Spark at job time"}


def sniff_dataset(fmt: str, head: bytes, total_size: int, tail: bytes = b"") -> dict:
    truncated = total_size > len(head)
    if fmt == "csv":
        return sniff_csv(head, truncated)
    if fmt == "json":
        return sniff_json(head, truncated)
    if fmt == "parquet":
        return sniff_parquet(head, tail or head)
    raise ValidationError(f"Unsupported format {fmt}")
