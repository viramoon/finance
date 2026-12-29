"""Private ledger snapshots. Only typed counts, UTC times and dates may leave."""

from collections import Counter
from datetime import date
from pathlib import Path
import sqlite3
from time import monotonic

from ..core.source_events import LIMIT, ERRORS
from . import ingest_status


def _cause(state, reason, category):
    if category == "permission":
        return "permission"
    if reason in ERRORS or reason in {"unreported", "revision", "partial"}:
        return reason
    if reason in {"pacing", "throttled"}:
        return "rate_limit"
    if reason in {"invalid", "parameters", "contract", "oversized"}:
        return "rejected"
    if reason == "damaged":
        return "data_anomaly"
    if reason == "transport":
        return "network"
    if state == "not_reported":
        return "unreported"
    if category == "partial":
        return "partial"
    if category == "not_collected":
        return "waiting"
    return "unknown"


def state_for(state, reason, present, archived):
    """Use the archive gap taxonomy without importing the Parquet runtime."""
    if state == "closed":
        return "market_closed"
    if reason in ("not_entitled", "denied"):
        return "permission"
    if state == "sparse" and reason == "no_trade_confirmed" and not present:
        return "no_trade"
    # An empty work shard can also represent HTTP 472, absent Greeks or
    # unpublished OI. Only count an explicitly confirmed omission.
    if state == "empty":
        return "no_trade" if reason == "no_trade_confirmed" else "unknown"
    if state in ("complete", "done", "ready") or (
        state == "sparse" and reason == "settled_sparse"
    ):
        return "verified" if archived else "unverified"
    if present:
        return "partial"
    if state in ("waiting", "running", "pending") and not reason:
        return "not_collected"
    if state in ("retry", "blocked", "paused", "not_reported"):
        return "failed"
    return "unknown"


# The result is a snapshot of the *current* partition ledger. The last column
# counts terminal rows whose own recorded completion is in the UTC window.
_QUERIES = {
    "ib": """
        SELECT state,cause,actual>0,archive IS NOT NULL,count(*),
          min(CASE WHEN actual>0 THEN day END),max(CASE WHEN actual>0 THEN day END),
          max(CASE WHEN (actual>0 OR state='sparse') AND updated_ns < ?2 THEN updated_ns END),
          sum(CASE WHEN (state='complete' OR (state='sparse' AND
            cause IN ('settled_sparse','no_trade_confirmed')))
            AND updated_ns >= ?1 AND updated_ns < ?2 THEN 1 ELSE 0 END)
        FROM jobs WHERE source='ibkr' GROUP BY 1,2,3,4
    """,
    "options": """
        SELECT state,reason,rows>0,NULL,count(*),min(CASE WHEN rows>0 THEN day END),
          max(CASE WHEN rows>0 THEN day END),max(CASE WHEN completed_ns < ?2 THEN completed_ns END),
          sum(CASE WHEN state IN ('done','empty') AND completed_ns >= ?1 AND completed_ns < ?2
              THEN 1 ELSE 0 END)
        FROM work WHERE state <> 'split' GROUP BY 1,2,3,4
    """,
    "daily": """
        SELECT state,NULL,chain_count>0,chain_receipt IS NOT NULL AND oi_receipt IS NOT NULL,
          count(*),min(day),max(day),max(CASE WHEN oi_ns < ?2 THEN oi_ns WHEN chain_ns < ?2 THEN chain_ns END),
          sum(CASE WHEN state='ready' AND oi_ns >= ?1 AND oi_ns < ?2 THEN 1 ELSE 0 END)
        FROM snapshots GROUP BY 1,2,3,4
    """,
    "tape": """
        SELECT 'done',NULL,1,archive IS NOT NULL,count(*),min(day),max(day),
          max(CASE WHEN d.last_ns < ?1 THEN d.last_ns END),NULL FROM tape_series JOIN tape_days d USING(day) GROUP BY 4
    """,
    "events": """
        SELECT 'done',NULL,1,NULL,count(*),date(min(available)/1000000000,'unixepoch'),
          date(max(available)/1000000000,'unixepoch'),max(CASE WHEN recorded < ?2 THEN recorded END),
          sum(CASE WHEN recorded >= ?1 AND recorded < ?2 THEN 1 ELSE 0 END)
        FROM events
    """,
}


def _ms(timestamp, end_ms):
    if type(timestamp) is int and 0 < timestamp < end_ms * 1_000_000:
        return timestamp // 1_000_000
    return None


def _snapshot(path, kind, start, end, archive, research):
    states = Counter()
    causes = Counter()
    bounds = []
    observed = []
    expected = actual = pending = blocked = archived = completed = 0
    args = (
        (end * 1_000_000,) if kind == "tape" else (start * 1_000_000, end * 1_000_000)
    )
    with ingest_status._open_ro_sqlite(path) as db:
        # Keep a large or busy ledger from monopolizing a reporting process.
        deadline = monotonic() + 2
        db.set_progress_handler(lambda: int(monotonic() > deadline), 10_000)
        for (
            state,
            reason,
            present,
            verified,
            count,
            first,
            last,
            latest,
            done,
        ) in db.execute(_QUERIES[kind], args):
            if not count:
                continue
            category = state_for(state, reason, present, verified)
            states[category] += count
            if category in {
                "permission",
                "failed",
                "not_collected",
                "partial",
                "unknown",
            }:
                causes[_cause(state, reason, category)] += count
            expected += count
            if present:
                actual += count
            if verified:
                archived += count
            if state in ("waiting", "running", "pending", "retry"):
                pending += count
            if state in ("blocked", "paused"):
                blocked += count
            if done is not None:
                completed += done
            for day in (first, last):
                if day is not None:
                    bounds.append(date.fromisoformat(day).isoformat())
            timestamp = _ms(latest, end)
            if timestamp is not None:
                observed.append(timestamp)
    product = "options" if kind == "daily" else kind
    planned = kind in {"ib", "options", "daily"}
    latest_ms = max(observed, default=None)
    return {
        "product": product,
        "first_day": min(bounds, default=None),
        "last_day": max(bounds, default=None),
        "expected": expected if planned else None,
        "actual": actual,
        "pending": pending if planned else None,
        "blocked": blocked if planned else None,
        "archived": archived if kind in {"ib", "daily", "tape"} else None,
        "latest_data_ms": latest_ms,
        "verified_archive_ms": _ms(archive.get(product), end),
        "research_snapshot_ms": _ms(research.get(product), end),
        "freshness_ms": end - latest_ms if latest_ms is not None else None,
        "completed_in_window": completed if kind != "tape" else None,
        "states": dict(states),
        "causes": dict(causes),
        "statistical_validity": "not_evaluated",
    }


def collection(
    data_root: Path,
    start_ms: int,
    end_ms: int,
    *,
    history_cache_root=None,
    snapshot_state_dir=None,
    research_dev_root=None,
    macro_index_path=None,
) -> tuple[list[dict], int]:
    base = data_root / "market-radar"
    if not base.is_absolute() or base.resolve() != base:
        return [], 1
    archive = ingest_status._read_verified_archive_watermarks(
        history_cache_root, receipts_only=True
    )
    research = ingest_status._read_research_snapshot_watermarks(
        snapshot_state_dir=snapshot_state_dir, research_dev_root=research_dev_root
    )
    # A Theta work shard and a daily chain/OI root have different units, so
    # never add the two. Prefer the actual work ledger where configured.
    paths = {
        "ib": base / ingest_status.MINUTES,
        "tape": base / ingest_status.OPTIONS,
        "events": macro_index_path or base / "events-v1.sqlite",
    }
    options = base / ingest_status.OPTION_RESEARCH
    if options.exists():
        paths["options"] = options
    else:
        paths["daily"] = base / ingest_status.DAILY
    result = []
    failures = 0
    for kind, path in paths.items():
        try:
            if path.exists() or path.is_symlink():
                item = _snapshot(path, kind, start_ms, end_ms, archive, research)
                if any(type(x) is int and not 0 <= x <= LIMIT for x in item.values()):
                    raise ValueError("invalid ledger count")
                result.append(item)
        except (sqlite3.Error, OSError, TypeError, ValueError, OverflowError):
            failures += 1
    return result, failures
