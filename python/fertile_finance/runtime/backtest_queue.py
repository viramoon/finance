"""SQLite contention handling shared by the worker and its supervised engine."""

from contextlib import closing
import os
from pathlib import Path
import sqlite3
import time


POLL_SECONDS = 0.1


def queue_busy(error: sqlite3.OperationalError) -> bool:
    # Extended result codes keep the primary SQLite code in their low byte.
    # LOCKED (e.g. a cursor on this connection) and I/O errors are not BUSY.
    return getattr(error, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_BUSY


def pinned_snapshot_row(queue: Path, digest: str, max_bytes: int):
    while True:
        try:
            with closing(
                sqlite3.connect(f"{queue.as_uri()}?mode=ro", uri=True, timeout=5)
            ) as db:
                return db.execute(
                    "SELECT CASE WHEN length(content) <= ? THEN content END "
                    "FROM strategy_backtest_snapshots WHERE snapshot_sha256=?",
                    (max_bytes, digest),
                ).fetchone()
        except sqlite3.OperationalError as exc:
            # Only the supervised engine has a deadline enforced by its parent.
            # Release the connection before retrying the same immutable digest.
            if not queue_busy(exc) or os.getenv("FINANCE_WORKER_PID") != str(
                os.getppid()
            ):
                raise
            time.sleep(POLL_SECONDS)
