"""Object storage abstraction: Google Cloud Storage in the cloud, local filesystem for development."""

import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol
from urllib.parse import quote


class Storage(Protocol):
    def uri(self, key: str) -> str: ...
    def upload_target(self, key: str, content_type: str) -> dict: ...
    def exists(self, key: str) -> bool: ...
    def size(self, key: str) -> int | None: ...
    def read_bytes(self, key: str, start: int = 0, end: int | None = None) -> bytes: ...
    def read_json(self, key: str) -> dict | None: ...
    def write_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None: ...
    def list(self, prefix: str) -> list[dict]: ...
    def download_url(self, key: str) -> str: ...


def _clean_key(key: str) -> str:
    key = key.lstrip("/")
    if ".." in key.split("/"):
        raise ValueError("Invalid object key")
    return key


class LocalStorage:
    """Stores objects under a local directory; uploads/downloads go through the API itself."""

    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, key: str) -> Path:
        p = (self.root / _clean_key(key)).resolve()
        if self.root not in p.parents and p != self.root:
            raise ValueError("Invalid object key")
        return p

    def uri(self, key: str) -> str:
        return str(self.path(key))

    def upload_target(self, key: str, content_type: str) -> dict:
        return {
            "url": f"/api/local/upload/{quote(_clean_key(key))}",
            "method": "PUT",
            "headers": {"Content-Type": content_type},
        }

    def exists(self, key: str) -> bool:
        return self.path(key).exists()

    def size(self, key: str) -> int | None:
        p = self.path(key)
        return p.stat().st_size if p.is_file() else None

    def read_bytes(self, key: str, start: int = 0, end: int | None = None) -> bytes:
        with self.path(key).open("rb") as f:
            f.seek(start)
            return f.read() if end is None else f.read(max(0, end - start))

    def read_json(self, key: str) -> dict | None:
        p = self.path(key)
        return json.loads(p.read_text()) if p.is_file() else None

    def write_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        p = self.path(key)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    def copy_in(self, src: str | Path, key: str) -> None:
        p = self.path(key)
        p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, p)

    def list(self, prefix: str) -> list[dict]:
        base = self.path(prefix)
        if not base.exists():
            return []
        items = [base] if base.is_file() else sorted(x for x in base.rglob("*") if x.is_file())
        return [
            {
                "key": str(x.relative_to(self.root)),
                "size": x.stat().st_size,
                "updated": datetime.fromtimestamp(x.stat().st_mtime, UTC).isoformat(timespec="seconds"),
            }
            for x in items
        ]

    def download_url(self, key: str) -> str:
        return f"/api/local/files/{quote(_clean_key(key))}"


class GCSStorage:
    """Google Cloud Storage with V4 signed URLs (works on Cloud Run via IAM signBlob)."""

    def __init__(self, bucket: str, project: str | None = None, url_minutes: int = 30, client=None, credentials=None):
        from google.cloud import storage

        if client is None:
            import google.auth

            credentials, detected_project = google.auth.default(
                scopes=["https://www.googleapis.com/auth/cloud-platform"]
            )
            client = storage.Client(project=project or detected_project, credentials=credentials)
        self.client = client
        self.credentials = credentials
        self.bucket_name = bucket
        self.bucket = client.bucket(bucket)
        self.url_minutes = url_minutes

    def uri(self, key: str) -> str:
        return f"gs://{self.bucket_name}/{_clean_key(key)}"

    def _signing_kwargs(self) -> dict:
        creds = self.credentials
        if creds is None:
            return {}
        from google.auth import credentials as ga_credentials
        from google.auth.transport.requests import Request

        if isinstance(creds, ga_credentials.Signing) and getattr(creds, "signer", None) is not None:
            return {"credentials": creds}
        if not creds.valid or not creds.token:
            creds.refresh(Request())
        email = getattr(creds, "service_account_email", None)
        if not email or email == "default":
            raise RuntimeError(
                "Signed URLs require service account credentials (run on Cloud Run or "
                "use `gcloud auth application-default login --impersonate-service-account`)"
            )
        return {"service_account_email": email, "access_token": creds.token}

    def _signed_url(self, key: str, method: str, content_type: str | None = None, filename: str | None = None):
        kwargs = {
            "version": "v4",
            "expiration": timedelta(minutes=self.url_minutes),
            "method": method,
            **self._signing_kwargs(),
        }
        if content_type:
            kwargs["content_type"] = content_type
        if filename:
            kwargs["response_disposition"] = f'attachment; filename="{filename}"'
        return self.bucket.blob(_clean_key(key)).generate_signed_url(**kwargs)

    def upload_target(self, key: str, content_type: str) -> dict:
        return {
            "url": self._signed_url(key, "PUT", content_type=content_type),
            "method": "PUT",
            "headers": {"Content-Type": content_type},
        }

    def exists(self, key: str) -> bool:
        return self.bucket.blob(_clean_key(key)).exists()

    def size(self, key: str) -> int | None:
        blob = self.bucket.get_blob(_clean_key(key))
        return blob.size if blob else None

    def read_bytes(self, key: str, start: int = 0, end: int | None = None) -> bytes:
        blob = self.bucket.blob(_clean_key(key))
        return blob.download_as_bytes(start=start, end=None if end is None else max(start, end - 1))

    def read_json(self, key: str) -> dict | None:
        blob = self.bucket.blob(_clean_key(key))
        try:
            return json.loads(blob.download_as_bytes())
        except Exception as exc:
            if type(exc).__name__ == "NotFound":
                return None
            raise

    def write_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        self.bucket.blob(_clean_key(key)).upload_from_string(data, content_type=content_type)

    def list(self, prefix: str) -> list[dict]:
        return [
            {"key": b.name, "size": b.size, "updated": b.updated.isoformat(timespec="seconds") if b.updated else None}
            for b in self.client.list_blobs(self.bucket_name, prefix=_clean_key(prefix))
        ]

    def download_url(self, key: str) -> str:
        return self._signed_url(key, "GET", filename=key.rsplit("/", 1)[-1])
