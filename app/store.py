"""Metadata store for datasets and jobs: Firestore in the cloud, JSON file locally."""

import copy
import json
import threading
from pathlib import Path
from typing import Protocol


class Store(Protocol):
    def put(self, kind: str, doc_id: str, doc: dict) -> dict: ...
    def update(self, kind: str, doc_id: str, fields: dict) -> dict | None: ...
    def get(self, kind: str, doc_id: str) -> dict | None: ...
    def list(self, kind: str, limit: int = 100) -> list[dict]: ...


class JsonFileStore:
    """Thread-safe store persisted to a JSON file (or memory only when path is None)."""

    def __init__(self, path: str | Path | None = None):
        self.path = Path(path) if path else None
        self.lock = threading.Lock()
        self.data: dict[str, dict[str, dict]] = {"datasets": {}, "jobs": {}}
        if self.path and self.path.exists():
            self.data.update(json.loads(self.path.read_text()))

    def _save(self):
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.data, indent=1, default=str))
            tmp.replace(self.path)

    def put(self, kind: str, doc_id: str, doc: dict) -> dict:
        with self.lock:
            self.data.setdefault(kind, {})[doc_id] = copy.deepcopy(doc)
            self._save()
        return doc

    def update(self, kind: str, doc_id: str, fields: dict) -> dict | None:
        with self.lock:
            doc = self.data.setdefault(kind, {}).get(doc_id)
            if doc is None:
                return None
            doc.update(copy.deepcopy(fields))
            self._save()
            return copy.deepcopy(doc)

    def get(self, kind: str, doc_id: str) -> dict | None:
        with self.lock:
            doc = self.data.get(kind, {}).get(doc_id)
            return copy.deepcopy(doc) if doc else None

    def list(self, kind: str, limit: int = 100) -> list[dict]:
        with self.lock:
            docs = sorted(self.data.get(kind, {}).values(), key=lambda d: d.get("created_at", ""), reverse=True)
            return copy.deepcopy(docs[:limit])


class FirestoreStore:
    def __init__(self, project_id: str | None = None, client=None, prefix: str = ""):
        if client is None:
            from google.cloud import firestore

            client = firestore.Client(project=project_id or None)
        self.client = client
        self.prefix = prefix

    def _col(self, kind: str):
        return self.client.collection(f"{self.prefix}{kind}")

    def put(self, kind: str, doc_id: str, doc: dict) -> dict:
        self._col(kind).document(doc_id).set(doc)
        return doc

    def update(self, kind: str, doc_id: str, fields: dict) -> dict | None:
        ref = self._col(kind).document(doc_id)
        ref.set(fields, merge=True)
        snap = ref.get()
        return snap.to_dict() if snap.exists else None

    def get(self, kind: str, doc_id: str) -> dict | None:
        snap = self._col(kind).document(doc_id).get()
        return snap.to_dict() if snap.exists else None

    def list(self, kind: str, limit: int = 100) -> list[dict]:
        from google.cloud import firestore

        query = self._col(kind).order_by("created_at", direction=firestore.Query.DESCENDING).limit(limit)
        return [d.to_dict() for d in query.stream()]


class SqlStore:
    """Document store on SQL: SQLite (sqlite:///path, stdlib) or PostgreSQL (postgresql://..., psycopg).

    One table `sparkpulse_documents(kind, id, created_at, data)`; documents are stored as JSON.
    """

    def __init__(self, url: str):
        self.url = url
        self.lock = threading.Lock()
        if url.startswith("sqlite:///"):
            import sqlite3

            path = url.removeprefix("sqlite:///")
            if path != ":memory:":
                Path(path).parent.mkdir(parents=True, exist_ok=True)
            self.conn = sqlite3.connect(path, check_same_thread=False)
            self.ph = "?"
            self.dialect = "sqlite"
        elif url.startswith(("postgresql://", "postgres://")):
            import psycopg

            self.conn = psycopg.connect(url, autocommit=False)
            self.ph = "%s"
            self.dialect = "postgresql"
        else:
            raise ValueError("DATABASE_URL must start with sqlite:/// or postgresql://")
        with self.lock, self._tx() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS sparkpulse_documents ("
                "kind VARCHAR(32) NOT NULL, id VARCHAR(64) NOT NULL, created_at VARCHAR(40), data TEXT NOT NULL, "
                "PRIMARY KEY (kind, id))"
            )
            cur.execute("CREATE INDEX IF NOT EXISTS ix_sparkpulse_created ON sparkpulse_documents (kind, created_at)")

    class _Tx:
        def __init__(self, conn):
            self.conn = conn

        def __enter__(self):
            self.cur = self.conn.cursor()
            return self.cur

        def __exit__(self, exc_type, *_):
            if exc_type:
                self.conn.rollback()
            else:
                self.conn.commit()
            self.cur.close()

    def _tx(self):
        if self.dialect == "postgresql" and self.conn.closed:
            import psycopg

            self.conn = psycopg.connect(self.url, autocommit=False)
        return self._Tx(self.conn)

    def _q(self, sql: str) -> str:
        return sql.replace("?", self.ph)

    def put(self, kind: str, doc_id: str, doc: dict) -> dict:
        sql = (
            "INSERT INTO sparkpulse_documents (kind, id, created_at, data) VALUES (?, ?, ?, ?) "
            "ON CONFLICT (kind, id) DO UPDATE SET created_at = excluded.created_at, data = excluded.data"
        )
        with self.lock, self._tx() as cur:
            cur.execute(self._q(sql), (kind, doc_id, doc.get("created_at", ""), json.dumps(doc, default=str)))
        return doc

    def update(self, kind: str, doc_id: str, fields: dict) -> dict | None:
        lock_clause = " FOR UPDATE" if self.dialect == "postgresql" else ""
        with self.lock, self._tx() as cur:
            cur.execute(
                self._q(f"SELECT data FROM sparkpulse_documents WHERE kind = ? AND id = ?{lock_clause}"), (kind, doc_id)
            )
            row = cur.fetchone()
            if not row:
                return None
            doc = {**json.loads(row[0]), **fields}
            cur.execute(
                self._q("UPDATE sparkpulse_documents SET data = ? WHERE kind = ? AND id = ?"),
                (json.dumps(doc, default=str), kind, doc_id),
            )
        return doc

    def get(self, kind: str, doc_id: str) -> dict | None:
        with self.lock, self._tx() as cur:
            cur.execute(self._q("SELECT data FROM sparkpulse_documents WHERE kind = ? AND id = ?"), (kind, doc_id))
            row = cur.fetchone()
        return json.loads(row[0]) if row else None

    def list(self, kind: str, limit: int = 100) -> list[dict]:
        with self.lock, self._tx() as cur:
            cur.execute(
                self._q("SELECT data FROM sparkpulse_documents WHERE kind = ? ORDER BY created_at DESC LIMIT ?"),
                (kind, limit),
            )
            rows = cur.fetchall()
        return [json.loads(r[0]) for r in rows]
