"""Durable event store on SQLite. Every state change is one transaction.

Event statuses:
    pending     accepted, due for its first delivery
    retrying    a delivery failed; waiting until next_attempt_at
    delivering  claimed by a worker until lease_until (a crashed worker's claim expires)
    delivered   the downstream system accepted it
    dead        failed for good (non-retryable error, or out of attempts); waits for a replay
"""

import sqlite3
import threading
from dataclasses import dataclass
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id               INTEGER PRIMARY KEY,
    idempotency_key  TEXT NOT NULL UNIQUE,
    source           TEXT NOT NULL,
    body             BLOB NOT NULL,
    body_sha256      TEXT NOT NULL,
    received_at      REAL NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('pending','retrying','delivering','delivered','dead')),
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_attempt_at  REAL NOT NULL,
    lease_until      REAL,
    last_error       TEXT,
    delivered_at     REAL,
    replays          INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS events_due ON events (status, next_attempt_at);
CREATE TABLE IF NOT EXISTS attempts (
    id          INTEGER PRIMARY KEY,   -- log order; attempt numbers restart at 1 after a replay
    event_id    INTEGER NOT NULL REFERENCES events(id),
    attempt     INTEGER NOT NULL,
    at          REAL NOT NULL,
    outcome     TEXT NOT NULL,
    detail      TEXT
);
CREATE INDEX IF NOT EXISTS attempts_event ON attempts (event_id, id);
"""


@dataclass(frozen=True)
class Event:
    id: int
    idempotency_key: str
    source: str
    body: bytes
    body_sha256: str
    received_at: float
    status: str
    attempts: int
    next_attempt_at: float
    lease_until: float | None
    last_error: str | None
    delivered_at: float | None
    replays: int


class Store:
    def __init__(self, path: str | Path):
        # One connection shared by the API's worker threads, serialized by a lock.
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.executescript(SCHEMA)

    def close(self) -> None:
        self._db.close()

    def _tx(self):
        return _Transaction(self._db, self._lock)

    def accept(self, key: str, source: str, body: bytes, body_sha256: str, now: float) -> tuple[Event, bool]:
        """Store a new event, or return the existing one for this key. Returns (event, created)."""
        with self._tx() as db:
            cursor = db.execute(
                "INSERT INTO events (idempotency_key, source, body, body_sha256, received_at, status, next_attempt_at)"
                " VALUES (?, ?, ?, ?, ?, 'pending', ?) ON CONFLICT (idempotency_key) DO NOTHING",
                (key, source, body, body_sha256, now, now))
            created = cursor.rowcount == 1
            row = db.execute("SELECT * FROM events WHERE idempotency_key = ?", (key,)).fetchone()
        return Event(**row), created

    def claim_due(self, now: float, lease_seconds: float, limit: int = 10) -> list[Event]:
        """Claim events that are due, plus any whose worker lease expired, for one delivery attempt each."""
        with self._tx() as db:
            rows = db.execute(
                "UPDATE events SET status = 'delivering', lease_until = ?"
                " WHERE id IN (SELECT id FROM events"
                "   WHERE (status IN ('pending','retrying') AND next_attempt_at <= ?)"
                "      OR (status = 'delivering' AND lease_until < ?)"
                "   ORDER BY next_attempt_at, id LIMIT ?)"
                " RETURNING *", (now + lease_seconds, now, now, limit)).fetchall()
        return sorted((Event(**row) for row in rows), key=lambda event: event.id)

    def finish(self, event_id: int, attempt: int, now: float, outcome: str, detail: str | None,
               status: str, next_attempt_at: float | None = None) -> None:
        """Record one attempt and move the event to its next status."""
        with self._tx() as db:
            db.execute("INSERT INTO attempts (event_id, attempt, at, outcome, detail) VALUES (?, ?, ?, ?, ?)",
                       (event_id, attempt, now, outcome, detail))
            db.execute(
                "UPDATE events SET status = ?, attempts = ?, lease_until = NULL, last_error = ?,"
                " next_attempt_at = COALESCE(?, next_attempt_at), delivered_at = CASE WHEN ? = 'delivered' THEN ? END"
                " WHERE id = ?",
                (status, attempt, None if status == "delivered" else detail, next_attempt_at, status, now, event_id))

    def replay(self, event_id: int, now: float) -> Event | None:
        """Requeue a dead event for delivery now, with a fresh attempt budget. None if it isn't dead."""
        with self._tx() as db:
            row = db.execute(
                "UPDATE events SET status = 'pending', attempts = 0, next_attempt_at = ?, lease_until = NULL,"
                " replays = replays + 1 WHERE id = ? AND status = 'dead' RETURNING *", (now, event_id)).fetchone()
        return Event(**row) if row else None

    def get(self, event_id: int) -> Event | None:
        with self._tx() as db:
            row = db.execute("SELECT * FROM events WHERE id = ?", (event_id,)).fetchone()
        return Event(**row) if row else None

    def events(self, status: str | None = None) -> list[Event]:
        with self._tx() as db:
            rows = (db.execute("SELECT * FROM events WHERE status = ? ORDER BY id", (status,)) if status
                    else db.execute("SELECT * FROM events ORDER BY id")).fetchall()
        return [Event(**row) for row in rows]

    def attempts(self, event_id: int) -> list[sqlite3.Row]:
        with self._tx() as db:
            return db.execute("SELECT * FROM attempts WHERE event_id = ? ORDER BY id", (event_id,)).fetchall()


class _Transaction:
    """BEGIN IMMEDIATE ... COMMIT (or ROLLBACK on error), holding the connection lock throughout."""

    def __init__(self, db: sqlite3.Connection, lock: threading.Lock):
        self._db, self._lock = db, lock

    def __enter__(self) -> sqlite3.Connection:
        self._lock.acquire()
        self._db.execute("BEGIN IMMEDIATE")
        return self._db

    def __exit__(self, kind, value, traceback) -> None:
        try:
            self._db.execute("ROLLBACK" if kind else "COMMIT")
        finally:
            self._lock.release()
