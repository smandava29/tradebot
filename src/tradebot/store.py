from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

from .models import JobRecord, JobStatus, json_value, utcnow


class StateStore:
    """SQLite persistence for the Go-equivalent top-level jobs and nested state."""

    def __init__(self, path: str | Path = "tradebot.sqlite3") -> None:
        self.path = Path(path)
        self._lock = asyncio.Lock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                uid TEXT PRIMARY KEY, kind TEXT NOT NULL, status TEXT NOT NULL,
                manual INTEGER NOT NULL, payload TEXT NOT NULL, updated_at TEXT NOT NULL
            )
        """)
        self._conn.commit()

    async def save(self, record: JobRecord) -> None:
        record.updated_at = utcnow()
        async with self._lock:
            self._conn.execute(
                "INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(uid) DO UPDATE SET "
                "kind=excluded.kind,status=excluded.status,manual=excluded.manual,"
                "payload=excluded.payload,updated_at=excluded.updated_at",
                (record.uid, record.kind, record.status, int(record.manual),
                 json.dumps(json_value(record.payload), sort_keys=True), record.updated_at.isoformat()),
            )
            self._conn.commit()

    async def load(self, uid: str) -> JobRecord:
        async with self._lock:
            row = self._conn.execute("SELECT uid,kind,status,manual,payload,updated_at FROM jobs WHERE uid=?", (uid,)).fetchone()
        if row is None:
            raise KeyError(uid)
        return JobRecord(row[0], row[1], JobStatus(row[2]), bool(row[3]), json.loads(row[4]), __import__("datetime").datetime.fromisoformat(row[5]))

    async def list(self) -> list[JobRecord]:
        async with self._lock:
            rows = self._conn.execute("SELECT uid,kind,status,manual,payload,updated_at FROM jobs ORDER BY updated_at").fetchall()
        return [JobRecord(row[0], row[1], JobStatus(row[2]), bool(row[3]), json.loads(row[4]), __import__("datetime").datetime.fromisoformat(row[5])) for row in rows]

    async def runnable(self) -> list[JobRecord]:
        return [job for job in await self.list() if not job.status.done and not job.manual]

    async def close(self) -> None:
        async with self._lock:
            self._conn.close()

