"""Single-host snapshot compare-and-swap. No transaction spans a handler call."""
from contextlib import closing
import math
from pathlib import Path
import sqlite3
import uuid

from .core import TaskState, _decode_snapshot, _decode_trace, compact_json, utc_ts, validate_snapshot


class SnapshotConflict(RuntimeError):
    """Discard this stale object. Reload and reconcile before any further writes."""


class SQLiteStore:
    """Use a dedicated database file on local disk. Traces are diagnostic only."""

    def __init__(self, path, *, timeout=5.0):
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.timeout = timeout
        self.last_skipped_trace_lines = 0
        with self._open() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS snapshots (
                    task_id TEXT PRIMARY KEY NOT NULL, revision TEXT NOT NULL, body TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY, task_id TEXT, body TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS task_events ON events(task_id, seq);
            """)

    def _open(self):
        # One statement per commit. Separate connections are safe across processes.
        return closing(sqlite3.connect(self.path, isolation_level=None, timeout=self.timeout))

    def exists(self, task_id):
        with self._open() as db:
            return db.execute("SELECT 1 FROM snapshots WHERE task_id=?", (task_id,)).fetchone() is not None

    def load(self, task_id):
        with self._open() as db:
            row = db.execute("SELECT revision,body FROM snapshots WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            raise FileNotFoundError("task not found")
        revision, body = row
        data = _decode_snapshot(body, task_id, self.path.name)
        task = TaskState.from_dict(data)
        # A store-local token. Excluded from public snapshots, responses and logs.
        task._sqlite_token = (self.path, task_id, revision)
        return task

    def save(self, task):
        if not isinstance(task.task_id, str) or not task.task_id:
            raise ValueError("invalid task id")
        token = getattr(task, "_sqlite_token", None)
        key = (self.path, task.task_id)
        if token is not None and token[:2] != key:
            raise SnapshotConflict("snapshot belongs to another task or database")
        task.updated_at = utc_ts()
        body = compact_json(validate_snapshot(task.to_dict(), task.task_id, self.path.name))
        revision = uuid.uuid4().hex
        with self._open() as db:
            if token is None:
                changed = db.execute(
                    "INSERT INTO snapshots(task_id, revision, body) VALUES(?,?,?) "
                    "ON CONFLICT(task_id) DO NOTHING", (task.task_id, revision, body))
            else:
                changed = db.execute(
                    "UPDATE snapshots SET revision=?, body=? WHERE task_id=? AND revision=?",
                    (revision, body, task.task_id, token[2]))
            if changed.rowcount != 1:
                raise SnapshotConflict("stale snapshot, reload and reconcile")
        task._sqlite_token = (*key, revision)

    def log_trace(self, event):
        with self._open() as db:
            db.execute("INSERT INTO events(task_id,body) VALUES(?,?)",
                       (event.get("task_id"), compact_json({"ts": utc_ts(), **event})))

    def read_trace(self, *, task_id=None, limit=None):
        if limit is not None and (type(limit) is not int or limit < 0):
            raise ValueError("expected a nonnegative integer limit")
        query = "SELECT body FROM events"
        args = []
        if task_id is not None:
            query += " WHERE task_id=?"
            args.append(task_id)
        query += " ORDER BY seq DESC LIMIT ?"
        args.append(-1 if limit is None else limit)
        with self._open() as db:
            # Decode per record so one malformed TEXT value cannot abort the cursor.
            db.text_factory = bytes
            events, self.last_skipped_trace_lines = _decode_trace(row[0] for row in db.execute(query, args))
        events.reverse()
        return events
