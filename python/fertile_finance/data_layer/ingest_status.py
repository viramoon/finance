"""Read the staging ledger without contacting a provider or exposing a raw feed."""

from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime, timedelta
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from time import time_ns
from typing import Any
from zoneinfo import ZoneInfo

from ..core.historical_types import future_spec

MINUTE = 60_000_000_000
NY = ZoneInfo("America/New_York")
MINUTES = "minutes-v1.sqlite"
OPTIONS = "tape-v1.sqlite"
OPTION_RESEARCH = "options-v1.sqlite"
DAILY = "option-days-v1.sqlite"

PRODUCTION_SOURCES: tuple[str, ...] = ("ib", "options", "tape", "events")
MAX_SAFE_INT: int = (1 << 53) - 1
MIN_OBSERVED_NS: int = 946_684_800 * 1_000_000_000  # 2000-01-01T00:00:00Z
MAX_FUTURE_OBSERVED_SKEW_NS: int = 5 * 1_000_000_000
MAX_RETRY_HORIZON_NS: int = 366 * 86_400 * 1_000_000_000
MAX_CAUSE_BUCKETS: int = 32
MAX_SAMPLE_GAP_SYMBOLS: int = 32
MAX_SNAPSHOT_JSON_BYTES: int = 4 * 1024 * 1024

FORBIDDEN_CAUSE_SLUGS: frozenset[str] = frozenset(
    {
        "password",
        "api_key",
        "api_token",
        "access_token",
        "client_secret",
    }
)
_FORBIDDEN_CAUSE_SUBSTRINGS: tuple[str, ...] = (
    "password",
    "api_key",
    "api_token",
    "access_token",
    "client_secret",
    "catalog_key",
    "bearer",
    "secret",
)
_KNOWN_CAUSE_ALIASES: dict[str, str] = {
    "throttled": "pacing",
    "denied": "not_entitled",
}
_CAUSE_CHAR_RE = re.compile(r"^[a-z][a-z0-9_-]{0,47}$")
_GAP_SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.-]{0,23}$")
_IB_ACCOUNT_RE = re.compile(r"^(?:DU|U)[0-9]+$")


def valid_cause_slug(slug: str) -> bool:
    """Validate cause slug 1-to-1 with web/src/ops/production.rs::valid_cause_slug."""
    return (
        isinstance(slug, str)
        and 1 <= len(slug) <= 48
        and bool(_CAUSE_CHAR_RE.fullmatch(slug))
        and not slug.endswith(("_", "-"))
        and "__" not in slug
        and "--" not in slug
        and slug not in FORBIDDEN_CAUSE_SLUGS
    )


def normalize_cause_slug(raw: str | None, *, fallback: str = "other") -> str:
    """Sanitize raw ledger reason/state into a closed lowercase cause slug without leaking paths or secrets."""
    if not isinstance(raw, str) or not raw.strip():
        return fallback
    text = raw.strip()
    if "/" in text or "\\" in text or ":" in text or ".." in text:
        return fallback
    lowered = text.lower()
    if lowered in FORBIDDEN_CAUSE_SLUGS or any(
        token in lowered for token in _FORBIDDEN_CAUSE_SUBSTRINGS
    ):
        return fallback
    mapped = _KNOWN_CAUSE_ALIASES.get(lowered, lowered)
    cleaned = re.sub(r"[^a-z0-9_-]+", "_", mapped).strip("_-")
    while "__" in cleaned:
        cleaned = cleaned.replace("__", "_")
    while "--" in cleaned:
        cleaned = cleaned.replace("--", "-")
    cleaned = cleaned[:48].rstrip("_-")
    if not cleaned or not cleaned[0].islower() or not valid_cause_slug(cleaned):
        return fallback
    return cleaned


def valid_gap_symbol(symbol: str) -> bool:
    """Validate gap symbol/root 1-to-1 with web/src/ops/production.rs::valid_gap_symbol."""
    return (
        isinstance(symbol, str)
        and 1 <= len(symbol) <= 24
        and (bool(_GAP_SYMBOL_RE.fullmatch(symbol)) or future_spec(symbol) is not None)
        and not symbol.endswith((".", "-"))
        and ".." not in symbol
        and not _IB_ACCOUNT_RE.fullmatch(symbol)
    )


def sanitize_gap_symbols(
    candidates: Iterable[str],
    *,
    limit: int = MAX_SAMPLE_GAP_SYMBOLS,
    allow_futures: bool = True,
) -> list[str]:
    """Filter, deduplicate, and bound actionable gap tickers/option roots."""
    max_items = min(max(0, int(limit)), MAX_SAMPLE_GAP_SYMBOLS)
    if max_items == 0:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in candidates:
        if not isinstance(item, str) or not item:
            continue
        if "/" in item or "\\" in item or ".." in item:
            continue
        token = item.strip()
        if ":" in token:
            token = token.split(":", 1)[0]
        if not valid_gap_symbol(token) or token in seen:
            continue
        if not allow_futures and future_spec(token) is not None:
            continue
        seen.add(token)
        out.append(token)
        if len(out) >= max_items:
            break
    return out


def _clamp_safe_count(value: int | None) -> int:
    if value is None or value < 0:
        return 0
    return min(int(value), MAX_SAFE_INT)


def _ns_to_rfc3339_utc(ts_ns: int) -> str:
    seconds, rem_ns = divmod(int(ts_ns), 1_000_000_000)
    micros = rem_ns // 1_000
    dt = datetime.fromtimestamp(seconds, tz=UTC).replace(microsecond=micros)
    return dt.isoformat().replace("+00:00", "Z")


def format_observed_rfc3339(ts_ns: int | None, *, now_ns: int) -> str | None:
    """Format an observed watermark timestamp within [2000-01-01Z, now + 5s]."""
    if ts_ns is None:
        return None
    val = int(ts_ns)
    if val < MIN_OBSERVED_NS or val > now_ns + MAX_FUTURE_OBSERVED_SKEW_NS:
        return None
    return _ns_to_rfc3339_utc(val)


def format_retry_rfc3339(ts_ns: int | None, *, now_ns: int) -> str | None:
    """Format a retry schedule timestamp within [2000-01-01Z, now + 366d]."""
    if ts_ns is None:
        return None
    val = int(ts_ns)
    if val < MIN_OBSERVED_NS or val > now_ns + MAX_RETRY_HORIZON_NS:
        return None
    return _ns_to_rfc3339_utc(val)


def _day_close_fallback_ns(day_text: str | None) -> int | None:
    if not isinstance(day_text, str) or not day_text:
        return None
    try:
        d = date.fromisoformat(day_text)
    except ValueError:
        return None
    close_local = datetime(d.year, d.month, d.day, 16, 0, tzinfo=NY)
    return int(close_local.astimezone(UTC).timestamp() * 1_000_000_000)


@contextmanager
def _open_ro_sqlite(path: Path):
    if path.is_symlink():
        raise ValueError("refusing symlinked sqlite ledger")
    info = path.lstat()
    resolved = path.resolve(strict=True)
    if (
        resolved != path.absolute()
        or not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
    ):
        raise ValueError("unsafe sqlite ledger")
    with closing(
        sqlite3.connect(f"{resolved.as_uri()}?mode=ro", uri=True, timeout=2.0)
    ) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        yield db


def _has_table(db: sqlite3.Connection, table_name: str) -> bool:
    row = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,),
    ).fetchone()
    return row is not None


def _read_safe_json_file(path: Path) -> Any | None:
    try:
        if not path.exists() or path.is_symlink():
            return None
        info = path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_size > MAX_SNAPSHOT_JSON_BYTES
        ):
            return None
        raw = path.read_bytes()
        return json.loads(raw.decode("utf-8"), parse_float=str)
    except (OSError, UnicodeDecodeError, ValueError):
        return None


def _classify_history_series_to_source(series: str, key: str) -> str | None:
    for value in (series, key):
        token = value.lower().replace("/", ".")
        if token.startswith(
            ("thetadata.option.", "theta.option.", "thetadata.options.", "option.")
        ):
            return "tape" if ".trade_quote" in token else "options"
        if token.startswith("tape."):
            return "tape"
        if token.startswith("ibkr."):
            return "ib"
    return None


def _read_verified_archive_watermarks(
    history_cache_root: Path | None,
    *,
    receipts_only: bool = False,
) -> dict[str, int]:
    """Read dual-replica verified Receipt timestamps from history-v1/cache.sqlite3 without touching catalog_key."""
    watermarks: dict[str, int] = {}
    if history_cache_root is None:
        return watermarks
    candidates = (
        history_cache_root / "cache.sqlite3",
        history_cache_root / "history-v1" / "cache.sqlite3",
    )
    db_path = next((p for p in candidates if p.exists() and not p.is_symlink()), None)
    if db_path is None:
        return watermarks
    try:
        with _open_ro_sqlite(db_path) as db:
            if not _has_table(db, "cache"):
                return watermarks
            for row in db.execute(
                "SELECT key, series, day, receipt, touched FROM cache"
            ):
                src = _classify_history_series_to_source(
                    str(row["series"] or ""), str(row["key"] or "")
                )
                if src is None:
                    continue
                ts_ns: int | None = None
                receipt_raw = row["receipt"]
                if isinstance(receipt_raw, (bytes, bytearray)):
                    _, sep, body = bytes(receipt_raw).partition(b"\n")
                    payload_bytes = body if sep else bytes(receipt_raw)
                    try:
                        parsed = json.loads(
                            payload_bytes.decode("utf-8"), parse_float=str
                        )
                        if isinstance(parsed, Mapping) and isinstance(
                            parsed.get("available"), int
                        ):
                            ts_ns = int(parsed["available"])
                    except (UnicodeDecodeError, ValueError):
                        ts_ns = None
                if receipts_only and ts_ns is None:
                    # A cache access or an inferred close is not an observed receipt.
                    continue
                if ts_ns is None and isinstance(row["touched"], int):
                    ts_ns = int(row["touched"])
                if ts_ns is None:
                    ts_ns = _day_close_fallback_ns(row["day"])
                if ts_ns is not None and ts_ns > watermarks.get(src, 0):
                    watermarks[src] = ts_ns
    except (OSError, sqlite3.Error, ValueError):
        return watermarks
    return watermarks


def _record_kind_watermark(
    target: dict[str, int], kind: str, visibility: str, ts_ns: int | None
) -> None:
    if visibility != "dev" or ts_ns is None or ts_ns <= 0:
        return
    mapped_sources: tuple[str, ...]
    if kind == "dataset_bars":
        mapped_sources = ("ib",)
    elif kind == "dataset_options":
        mapped_sources = ("options", "tape")
    elif kind == "dataset_macro":
        mapped_sources = ("events",)
    else:
        return
    for src in mapped_sources:
        if ts_ns > target.get(src, 0):
            target[src] = int(ts_ns)


def _read_research_snapshot_watermarks(
    *,
    snapshot_state_dir: Path | None = None,
    research_dev_root: Path | None = None,
) -> dict[str, int]:
    """Read Drive dev research snapshot watermarks strictly from dev partition metadata (never holdout)."""
    watermarks: dict[str, int] = {}

    if snapshot_state_dir is not None:
        wm_db = snapshot_state_dir / "publish_watermarks.sqlite3"
        if wm_db.exists() and not wm_db.is_symlink():
            try:
                with _open_ro_sqlite(wm_db) as db:
                    if _has_table(db, "publish_watermarks"):
                        for row in db.execute(
                            """SELECT kind, visibility_partition,
                                      max(updated_at_ns) AS updated_ns,
                                      max(max_first_available_ts_ns) AS max_avail_ns
                               FROM publish_watermarks
                               WHERE visibility_partition = 'dev' AND object_id NOT LIKE 'feeds/%'
                               GROUP BY kind, visibility_partition"""
                        ):
                            ts = (
                                int(row["updated_ns"])
                                if row["updated_ns"] is not None
                                else (
                                    int(row["max_avail_ns"])
                                    if row["max_avail_ns"] is not None
                                    else None
                                )
                            )
                            _record_kind_watermark(
                                watermarks,
                                str(row["kind"]),
                                str(row["visibility_partition"]),
                                ts,
                            )
            except (OSError, sqlite3.Error, ValueError):
                pass

    if (
        research_dev_root is not None
        and research_dev_root.is_dir()
        and not research_dev_root.is_symlink()
    ):
        index_doc = _read_safe_json_file(
            research_dev_root / "research-dataset-index.v1.json"
        )
        if isinstance(index_doc, Mapping):
            entries = index_doc.get("datasets", index_doc.get("entries", ()))
            if isinstance(entries, Mapping):
                iterable_entries: Iterable[Any] = entries.values()
            elif isinstance(entries, Sequence) and not isinstance(
                entries, (str, bytes)
            ):
                iterable_entries = entries
            else:
                iterable_entries = ()
            for entry in iterable_entries:
                if not isinstance(entry, Mapping):
                    continue
                env = entry.get("envelope", entry)
                if not isinstance(env, Mapping):
                    continue
                ref = env.get("ref", entry.get("ref", {}))
                if isinstance(ref, Mapping) and str(ref.get("id", "")).startswith(
                    "feeds/"
                ):
                    continue
                kind = (
                    str(ref.get("kind", entry.get("kind", "")))
                    if isinstance(ref, Mapping)
                    else str(entry.get("kind", ""))
                )
                vis = str(
                    env.get(
                        "visibility_partition",
                        entry.get("visibility_partition", ""),
                    )
                )
                raw_ts = env.get(
                    "created_at_ns",
                    env.get("as_of_ns", entry.get("updated_at_ns")),
                )
                if isinstance(raw_ts, int):
                    _record_kind_watermark(watermarks, kind, vis, raw_ts)

        datasets_dir = research_dev_root / "datasets"
        if datasets_dir.is_dir() and not datasets_dir.is_symlink():
            for kind_name in ("dataset_bars", "dataset_options", "dataset_macro"):
                kind_dir = datasets_dir / kind_name
                if not kind_dir.is_dir() or kind_dir.is_symlink():
                    continue
                for manifest_path in sorted(
                    kind_dir.rglob("research-dataset-manifest.v1.json")
                ):
                    doc = _read_safe_json_file(manifest_path)
                    if not isinstance(doc, Mapping):
                        continue
                    env = doc.get("envelope")
                    if not isinstance(env, Mapping):
                        continue
                    ref = env.get("ref", {})
                    if isinstance(ref, Mapping) and str(ref.get("id", "")).startswith(
                        "feeds/"
                    ):
                        continue
                    vis = str(env.get("visibility_partition", ""))
                    raw_ts = env.get("created_at_ns", env.get("as_of_ns"))
                    if isinstance(raw_ts, int):
                        _record_kind_watermark(watermarks, kind_name, vis, raw_ts)

    return watermarks


def _finalize_backlog(raw_counts: Mapping[str, int]) -> dict[str, int]:
    merged: dict[str, int] = {}
    for raw_key, count in raw_counts.items():
        n = _clamp_safe_count(count)
        if n <= 0:
            continue
        slug = normalize_cause_slug(raw_key)
        merged[slug] = _clamp_safe_count(merged.get(slug, 0) + n)
    ordered = sorted(merged.items(), key=lambda kv: (-kv[1], kv[0]))[:MAX_CAUSE_BUCKETS]
    return {k: v for k, v in sorted(ordered, key=lambda kv: kv[0])}


def _format_source_record(
    *,
    product: str,
    first_day: str | None,
    last_day: str | None,
    completed: int,
    pending: int,
    gaps: int,
    blocked: int,
    archived: int,
    latest_data_ns: int | None,
    verified_archive_ns: int | None,
    research_snapshot_ns: int | None,
    next_retry_ns: int | None,
    backlog_counts: Mapping[str, int],
    gap_symbols: Iterable[str],
    now_ns: int,
    omit_none_optional: bool,
) -> dict[str, Any]:
    if first_day is None or last_day is None or first_day > last_day:
        norm_first: str | None = None
        norm_last: str | None = None
    else:
        norm_first = first_day
        norm_last = last_day

    record: dict[str, Any] = {
        "product": product,
        "first_day": norm_first,
        "last_day": norm_last,
        "completed": _clamp_safe_count(completed),
        "pending": _clamp_safe_count(pending),
        "gaps": _clamp_safe_count(gaps),
        "blocked": _clamp_safe_count(blocked),
        "archived": _clamp_safe_count(archived),
    }

    latest_at = format_observed_rfc3339(latest_data_ns, now_ns=now_ns)
    archive_at = format_observed_rfc3339(verified_archive_ns, now_ns=now_ns)
    snapshot_at = format_observed_rfc3339(research_snapshot_ns, now_ns=now_ns)
    retry_at = format_retry_rfc3339(next_retry_ns, now_ns=now_ns)
    backlog = _finalize_backlog(backlog_counts)
    symbols = sanitize_gap_symbols(gap_symbols, allow_futures=product == "ib")

    optional_fields: tuple[tuple[str, Any], ...] = (
        ("latest_data_at", latest_at),
        ("verified_archive_at", archive_at),
        ("research_snapshot_at", snapshot_at),
        ("next_retry_at", retry_at),
        ("backlog_by_cause", backlog if backlog else None),
        ("sample_gap_symbols", symbols if symbols else None),
    )
    for key, val in optional_fields:
        if val is not None or not omit_none_optional:
            record[key] = val
    return record


def _summarize_ib(
    ledger_dir: Path,
    *,
    verified_archive_hint_ns: int | None,
    research_snapshot_ns: int | None,
    now_ns: int,
    omit_none_optional: bool,
) -> dict[str, Any] | None:
    db_path = ledger_dir / MINUTES
    if not db_path.exists():
        return None
    with _open_ro_sqlite(db_path) as db:
        row = db.execute(
            """SELECT
                   min(CASE WHEN actual > 0 THEN day END) AS first_day,
                   max(CASE WHEN actual > 0 THEN day END) AS last_day,
                   sum(state = 'complete') AS completed,
                   sum(state IN ('waiting', 'running', 'retry')) AS pending,
                   sum(state IN ('retry', 'sparse')) AS gaps,
                   sum(state = 'blocked') AS blocked,
                   sum(archive IS NOT NULL) AS archived,
                   max(CASE WHEN actual > 0 OR (state = 'sparse' AND cause IN ('settled_sparse', 'no_trade_confirmed'))
                            THEN updated_ns END) AS latest_ns,
                   max(CASE WHEN archive IS NOT NULL THEN updated_ns END) AS archived_ns,
                   max(CASE WHEN archive IS NOT NULL THEN day END) AS archived_day,
                   min(CASE WHEN state IN ('waiting', 'running', 'retry') AND due_ms IS NOT NULL
                            THEN due_ms END) AS min_due_ms
               FROM jobs WHERE source = 'ibkr'"""
        ).fetchone()
        pause_row = (
            db.execute("SELECT pause_until FROM handoff WHERE id = 1").fetchone()
            if _has_table(db, "handoff")
            else None
        )
        pause_until_ms = (
            int(pause_row["pause_until"])
            if pause_row is not None and pause_row["pause_until"] is not None
            else 0
        )

        backlog_counts: dict[str, int] = {}
        for cause_row in db.execute(
            """SELECT coalesce(cause, state) AS slug, count(*) AS cnt
               FROM jobs
               WHERE source = 'ibkr' AND state != 'complete'
               GROUP BY coalesce(cause, state)"""
        ):
            backlog_counts[str(cause_row["slug"])] = int(cause_row["cnt"])

        gap_candidates = [
            str(sym_row["symbol"])
            for sym_row in db.execute(
                """SELECT symbol
                   FROM jobs
                   WHERE source = 'ibkr'
                     AND (state IN ('blocked', 'retry')
                          OR (state = 'sparse' AND coalesce(cause, '') NOT IN ('settled_sparse', 'no_trade_confirmed')))
                   ORDER BY CASE state WHEN 'blocked' THEN 0 WHEN 'retry' THEN 1 ELSE 2 END,
                            day DESC, symbol ASC
                   LIMIT 128"""
            )
        ]

    latest_ns = (
        int(row["latest_ns"])
        if row["latest_ns"] is not None
        else _day_close_fallback_ns(row["last_day"])
    )
    ledger_archive_ns = (
        int(row["archived_ns"])
        if row["archived_ns"] is not None
        else _day_close_fallback_ns(row["archived_day"])
    )
    archive_candidates = [
        ts for ts in (verified_archive_hint_ns, ledger_archive_ns) if ts is not None
    ]
    verified_archive_ns = max(archive_candidates) if archive_candidates else None

    next_retry_ns: int | None = None
    if row["min_due_ms"] is not None:
        effective_ms = max(int(row["min_due_ms"]), pause_until_ms)
        next_retry_ns = effective_ms * 1_000_000

    return _format_source_record(
        product="ib",
        first_day=row["first_day"],
        last_day=row["last_day"],
        completed=row["completed"] or 0,
        pending=row["pending"] or 0,
        gaps=row["gaps"] or 0,
        blocked=row["blocked"] or 0,
        archived=row["archived"] or 0,
        latest_data_ns=latest_ns,
        verified_archive_ns=verified_archive_ns,
        research_snapshot_ns=research_snapshot_ns,
        next_retry_ns=next_retry_ns,
        backlog_counts=backlog_counts,
        gap_symbols=gap_candidates,
        now_ns=now_ns,
        omit_none_optional=omit_none_optional,
    )


def _summarize_options(
    ledger_dir: Path,
    *,
    verified_archive_hint_ns: int | None,
    research_snapshot_ns: int | None,
    now_ns: int,
    omit_none_optional: bool,
) -> dict[str, Any] | None:
    opt_path = ledger_dir / OPTION_RESEARCH
    daily_path = ledger_dir / DAILY
    if not opt_path.exists() and not daily_path.exists():
        return None

    first_day: str | None = None
    last_day: str | None = None
    completed = 0
    pending = 0
    gaps = 0
    blocked = 0
    archived = 0
    latest_candidates: list[int] = []
    archive_candidates: list[int] = (
        [verified_archive_hint_ns] if verified_archive_hint_ns is not None else []
    )
    retry_candidates: list[int] = []
    backlog_counts: dict[str, int] = {}
    gap_candidates: list[str] = []

    if opt_path.exists():
        with _open_ro_sqlite(opt_path) as db:
            if _has_table(db, "work"):
                row = db.execute(
                    """SELECT
                           min(CASE WHEN state = 'done' THEN day END) AS first_day,
                           max(CASE WHEN state = 'done' THEN day END) AS last_day,
                           sum(state = 'done') AS completed,
                           sum(state IN ('waiting', 'running', 'retry')) AS pending,
                           sum(state IN ('retry', 'empty')) AS gaps,
                           sum(state = 'blocked') AS blocked,
                           max(CASE WHEN state IN ('done', 'empty') THEN completed_ns END) AS latest_ns,
                           min(CASE WHEN state IN ('waiting', 'retry') AND next_ns > 0 THEN next_ns END) AS next_retry_ns
                       FROM work"""
                ).fetchone()
                first_day = row["first_day"]
                last_day = row["last_day"]
                completed += int(row["completed"] or 0)
                pending += int(row["pending"] or 0)
                gaps += int(row["gaps"] or 0)
                blocked += int(row["blocked"] or 0)
                if row["latest_ns"] is not None:
                    latest_candidates.append(int(row["latest_ns"]))
                elif last_day is not None:
                    fb = _day_close_fallback_ns(last_day)
                    if fb is not None:
                        latest_candidates.append(fb)
                if row["next_retry_ns"] is not None:
                    retry_candidates.append(int(row["next_retry_ns"]))

                for c_row in db.execute(
                    """SELECT coalesce(reason, state) AS slug, count(*) AS cnt
                       FROM work
                       WHERE state IN ('waiting', 'running', 'retry', 'blocked', 'paused')
                       GROUP BY coalesce(reason, state)"""
                ):
                    slug = str(c_row["slug"])
                    backlog_counts[slug] = backlog_counts.get(slug, 0) + int(
                        c_row["cnt"]
                    )

                for s_row in db.execute(
                    """SELECT root
                       FROM work
                       WHERE state IN ('blocked', 'retry', 'paused') AND root != '*'
                       ORDER BY CASE state WHEN 'blocked' THEN 0 WHEN 'retry' THEN 1 ELSE 2 END,
                                day DESC, root ASC
                       LIMIT 128"""
                ):
                    gap_candidates.append(str(s_row["root"]))

            if _has_table(db, "option_bars"):
                bar_ts = db.execute(
                    "SELECT max(available_ns) FROM option_bars"
                ).fetchone()[0]
                if bar_ts is not None:
                    latest_candidates.append(int(bar_ts))

            if _has_table(db, "cold_study"):
                cold_cnt = db.execute("SELECT count(*) FROM cold_study").fetchone()[0]
                archived = max(archived, int(cold_cnt or 0))
            if _has_table(db, "restored"):
                restored_cnt, restored_day = db.execute(
                    "SELECT count(*), max(day) FROM restored"
                ).fetchone()
                if restored_cnt:
                    archived = max(archived, int(restored_cnt))
                    fb = _day_close_fallback_ns(restored_day)
                    if fb is not None:
                        archive_candidates.append(fb)

    if daily_path.exists():
        with _open_ro_sqlite(daily_path) as db:
            if _has_table(db, "snapshots"):
                s_row = db.execute(
                    """SELECT
                           min(day) AS first_day,
                           max(day) AS last_day,
                           sum(state IN ('ready', 'not_reported')) AS snap_done,
                           sum(state = 'pending') AS snap_pending,
                           sum(chain_receipt IS NOT NULL OR oi_receipt IS NOT NULL) AS snap_archived,
                           max(coalesce(oi_ns, chain_ns)) AS latest_ns,
                           max(CASE WHEN chain_receipt IS NOT NULL OR oi_receipt IS NOT NULL
                                    THEN coalesce(oi_ns, chain_ns) END) AS archived_ns,
                           min(CASE WHEN state = 'pending' AND next_ns > 0 THEN next_ns END) AS next_ns
                       FROM snapshots"""
                ).fetchone()
                if first_day is None and s_row["first_day"] is not None:
                    first_day = s_row["first_day"]
                    last_day = s_row["last_day"]
                    completed = int(s_row["snap_done"] or 0)
                pending += int(s_row["snap_pending"] or 0)
                archived = max(archived, int(s_row["snap_archived"] or 0))
                if s_row["latest_ns"] is not None:
                    latest_candidates.append(int(s_row["latest_ns"]))
                if s_row["archived_ns"] is not None:
                    archive_candidates.append(int(s_row["archived_ns"]))
                if s_row["next_ns"] is not None:
                    retry_candidates.append(int(s_row["next_ns"]))
                for p_row in db.execute(
                    "SELECT root FROM snapshots WHERE state = 'pending' ORDER BY day DESC, root ASC LIMIT 64"
                ):
                    gap_candidates.append(str(p_row["root"]))
            if _has_table(db, "directory_retry"):
                d_next = db.execute(
                    "SELECT min(next_ns) FROM directory_retry WHERE next_ns > 0"
                ).fetchone()[0]
                if d_next is not None:
                    retry_candidates.append(int(d_next))

    return _format_source_record(
        product="options",
        first_day=first_day,
        last_day=last_day,
        completed=completed,
        pending=pending,
        gaps=gaps,
        blocked=blocked,
        archived=archived,
        latest_data_ns=max(latest_candidates) if latest_candidates else None,
        verified_archive_ns=max(archive_candidates) if archive_candidates else None,
        research_snapshot_ns=research_snapshot_ns,
        next_retry_ns=min(retry_candidates) if retry_candidates else None,
        backlog_counts=backlog_counts,
        gap_symbols=gap_candidates,
        now_ns=now_ns,
        omit_none_optional=omit_none_optional,
    )


def _summarize_tape(
    ledger_dir: Path,
    *,
    verified_archive_hint_ns: int | None,
    research_snapshot_ns: int | None,
    now_ns: int,
    omit_none_optional: bool,
) -> dict[str, Any] | None:
    tape_path = ledger_dir / OPTIONS
    if not tape_path.exists():
        return None
    with _open_ro_sqlite(tape_path) as db:
        row = db.execute(
            """SELECT
                   min(day) AS first_day,
                   max(day) AS last_day,
                   count(*) AS completed,
                   sum(archive IS NULL) AS pending,
                   (SELECT count(*) FROM tape_days WHERE interruptions > 0 OR conflicts > 0 OR invalid > 0) AS gaps,
                   sum(archive IS NOT NULL) AS archived
               FROM tape_series"""
        ).fetchone()
        day_row = db.execute(
            """SELECT
                   max(last_ns) AS latest_ns,
                   sum(interruptions > 0) AS interrupted_days,
                   sum(conflicts > 0) AS conflict_days,
                   sum(invalid > 0) AS invalid_days
               FROM tape_days"""
        ).fetchone()
        arch_row = db.execute(
            """SELECT max(d.last_ns) AS archived_ns, max(s.day) AS archived_day
               FROM tape_series s
               JOIN tape_days d USING(day)
               WHERE s.archive IS NOT NULL"""
        ).fetchone()

        backlog_counts: dict[str, int] = {}
        unarchived = int(row["pending"] or 0)
        if unarchived > 0:
            backlog_counts["unarchived"] = unarchived
        if day_row["interrupted_days"]:
            backlog_counts["interrupted"] = int(day_row["interrupted_days"])
        if day_row["conflict_days"]:
            backlog_counts["print_conflict"] = int(day_row["conflict_days"])
        if day_row["invalid_days"]:
            backlog_counts["stream_invalid"] = int(day_row["invalid_days"])

        gap_candidates: list[str] = []
        if _has_table(db, "print_conflicts"):
            for c_row in db.execute(
                "SELECT DISTINCT symbol FROM print_conflicts ORDER BY day DESC, symbol ASC LIMIT 64"
            ):
                gap_candidates.append(str(c_row["symbol"]))
        for s_row in db.execute(
            """SELECT DISTINCT s.symbol
               FROM tape_series s
               JOIN tape_days d USING(day)
               WHERE s.archive IS NULL OR d.interruptions > 0 OR d.conflicts > 0
               ORDER BY s.day DESC, s.symbol ASC
               LIMIT 64"""
        ):
            gap_candidates.append(str(s_row["symbol"]))

    latest_ns = (
        int(day_row["latest_ns"])
        if day_row["latest_ns"] is not None
        else _day_close_fallback_ns(row["last_day"])
    )
    ledger_arch_ns = (
        int(arch_row["archived_ns"])
        if arch_row["archived_ns"] is not None
        else _day_close_fallback_ns(arch_row["archived_day"])
    )
    archive_candidates = [
        ts for ts in (verified_archive_hint_ns, ledger_arch_ns) if ts is not None
    ]

    return _format_source_record(
        product="tape",
        first_day=row["first_day"],
        last_day=row["last_day"],
        completed=row["completed"] or 0,
        pending=row["pending"] or 0,
        gaps=row["gaps"] or 0,
        blocked=0,
        archived=row["archived"] or 0,
        latest_data_ns=latest_ns,
        verified_archive_ns=max(archive_candidates) if archive_candidates else None,
        research_snapshot_ns=research_snapshot_ns,
        next_retry_ns=None,
        backlog_counts=backlog_counts,
        gap_symbols=gap_candidates,
        now_ns=now_ns,
        omit_none_optional=omit_none_optional,
    )


def _summarize_events(
    ledger_dir: Path,
    *,
    macro_index_path: Path | None,
    research_snapshot_ns: int | None,
    now_ns: int,
    omit_none_optional: bool,
) -> dict[str, Any] | None:
    candidates = []
    if macro_index_path is not None:
        candidates.append(macro_index_path)
    candidates.extend(
        (
            ledger_dir / "events-v1.sqlite",
            ledger_dir / "projection.sqlite",
        )
    )
    db_path = next((p for p in candidates if p.exists() and not p.is_symlink()), None)
    if db_path is None:
        return None

    with _open_ro_sqlite(db_path) as db:
        if not _has_table(db, "events"):
            return None
        cols = {
            str(r["name"]) for r in db.execute("PRAGMA table_info(events)").fetchall()
        }
        rec_expr = "max(recorded)" if "recorded" in cols else "max(available)"
        row = db.execute(
            f"""SELECT
                    date(min(available) / 1000000000, 'unixepoch') AS first_day,
                    date(max(available) / 1000000000, 'unixepoch') AS last_day,
                    count(*) AS completed,
                    max(available) AS latest_avail_ns,
                    {rec_expr} AS verified_rec_ns
                FROM events"""
        ).fetchone()
        backlog_counts: dict[str, int] = {}
        if _has_table(db, "quarantine_receipts"):
            q_cnt = db.execute("SELECT count(*) FROM quarantine_receipts").fetchone()[0]
            if q_cnt:
                backlog_counts["quarantined"] = int(q_cnt)

    total = int(row["completed"] or 0)
    latest_ns = (
        int(row["latest_avail_ns"]) if row["latest_avail_ns"] is not None else None
    )
    verified_ns = (
        int(row["verified_rec_ns"]) if row["verified_rec_ns"] is not None else latest_ns
    )
    return _format_source_record(
        product="events",
        first_day=row["first_day"] if total > 0 else None,
        last_day=row["last_day"] if total > 0 else None,
        completed=total,
        pending=0,
        gaps=backlog_counts.get("quarantined", 0),
        blocked=0,
        archived=total,
        latest_data_ns=latest_ns,
        verified_archive_ns=verified_ns,
        research_snapshot_ns=research_snapshot_ns,
        next_retry_ns=None,
        backlog_counts=backlog_counts,
        gap_symbols=(),
        now_ns=now_ns,
        omit_none_optional=omit_none_optional,
    )


def summarize_source_watermarks(
    source: str,
    ledger_dir: Path,
    *,
    history_cache_root: Path | None = None,
    macro_index_path: Path | None = None,
    snapshot_state_dir: Path | None = None,
    research_dev_root: Path | None = None,
    now_ns: int | None = None,
    omit_none_optional: bool = False,
) -> dict[str, Any] | None:
    """Summarize ingest, dual-replica archive, and Drive dev research snapshot watermarks for one source."""
    alias_map = {
        "ib": "ib",
        "ibkr": "ib",
        "options": "options",
        "theta": "options",
        "tape": "tape",
        "flow": "tape",
        "events": "events",
        "macro": "events",
    }
    canonical_source = alias_map.get(source)
    if canonical_source is None:
        raise ValueError(f"unsupported watermark source: {source!r}")

    effective_now = time_ns() if now_ns is None else int(now_ns)
    archive_hints = _read_verified_archive_watermarks(history_cache_root)
    snapshot_wms = _read_research_snapshot_watermarks(
        snapshot_state_dir=snapshot_state_dir,
        research_dev_root=research_dev_root,
    )

    if canonical_source == "ib":
        return _summarize_ib(
            ledger_dir,
            verified_archive_hint_ns=archive_hints.get("ib"),
            research_snapshot_ns=snapshot_wms.get("ib"),
            now_ns=effective_now,
            omit_none_optional=omit_none_optional,
        )
    if canonical_source == "options":
        return _summarize_options(
            ledger_dir,
            verified_archive_hint_ns=archive_hints.get("options"),
            research_snapshot_ns=snapshot_wms.get("options"),
            now_ns=effective_now,
            omit_none_optional=omit_none_optional,
        )
    if canonical_source == "tape":
        return _summarize_tape(
            ledger_dir,
            verified_archive_hint_ns=archive_hints.get("tape"),
            research_snapshot_ns=snapshot_wms.get("tape"),
            now_ns=effective_now,
            omit_none_optional=omit_none_optional,
        )
    return _summarize_events(
        ledger_dir,
        macro_index_path=macro_index_path,
        research_snapshot_ns=snapshot_wms.get("events"),
        now_ns=effective_now,
        omit_none_optional=omit_none_optional,
    )


def summarize_production_watermarks(
    ledger_dir: Path,
    *,
    history_cache_root: Path | None = None,
    macro_index_path: Path | None = None,
    snapshot_state_dir: Path | None = None,
    research_dev_root: Path | None = None,
    sources: Sequence[str] = PRODUCTION_SOURCES,
    now_ns: int | None = None,
    omit_none_optional: bool = True,
) -> list[dict[str, Any]]:
    """Project per-source coverage + v2 watermarks matching web/src/ops/production.rs 1-to-1."""
    effective_now = time_ns() if now_ns is None else int(now_ns)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for src in sources:
        summary = summarize_source_watermarks(
            src,
            ledger_dir,
            history_cache_root=history_cache_root,
            macro_index_path=macro_index_path,
            snapshot_state_dir=snapshot_state_dir,
            research_dev_root=research_dev_root,
            now_ns=effective_now,
            omit_none_optional=omit_none_optional,
        )
        if summary is not None and summary["product"] not in seen:
            seen.add(summary["product"])
            out.append(summary)
    return out


def summarize_watermarks_by_source(
    ledger_dir: Path,
    *,
    history_cache_root: Path | None = None,
    macro_index_path: Path | None = None,
    snapshot_state_dir: Path | None = None,
    research_dev_root: Path | None = None,
    now_ns: int | None = None,
) -> dict[str, dict[str, Any]]:
    """Return a source-keyed dictionary (`ib`, `options`, `tape`, `events`) with all v2 watermark keys present."""
    rows = summarize_production_watermarks(
        ledger_dir,
        history_cache_root=history_cache_root,
        macro_index_path=macro_index_path,
        snapshot_state_dir=snapshot_state_dir,
        research_dev_root=research_dev_root,
        sources=PRODUCTION_SOURCES,
        now_ns=now_ns,
        omit_none_optional=False,
    )
    return {str(item["product"]): item for item in rows}


def coverage(base: Path, start: date, end: date, *, symbol: str | None = None) -> dict:
    from .ingest_minutes import ledger, seed_checked, future_spec
    from .ingest_snapshots import daily_coverage
    from .ingest_universe import SYMBOL

    if (end - start).days not in range(367):
        raise ValueError("invalid date window")
    result: dict = {}
    params = (str(start), str(end))
    if (base / MINUTES).exists():
        with ledger(base, MINUTES) as db:
            now = time_ns()
            local = datetime.fromtimestamp(now // 1_000_000_000, NY)
            minute = local.hour * 60 + local.minute - int(local.second < 2)
            closed = max(0, minute - 570)
            trading_day = local.date() + timedelta(days=int(minute >= 18 * 60))
            elapsed = (minute + 6 * 60) % (24 * 60) if minute >= 0 else 359
            head = db.execute(
                """SELECT through_day,planned_through,roster_date,pause_until,imported_ns,digest,roster_digest,
                  (SELECT count(*) FROM listings WHERE until_day IS NULL) members FROM handoff WHERE id=1"""
            ).fetchone()
            window = {}
            for row in db.execute(
                """SELECT day,source,count(*) AS symbols,
                 sum(state='complete') AS complete, sum(actual) AS bars,sum(expected-actual) AS missing_minutes,
                 sum(max(0,case when asset='future' and expected>390 then
                   case when day<? then expected when day=? then min(?,expected) else 0 end
                   when day<? then expected when day=? then min(?,expected) else 0 end-actual)) AS missing_closed_minutes,
                 sum(state='blocked') AS blocked, sum(state='running') AS running,
                 sum(state='retry') AS retry,sum(state='waiting') AS waiting,
                 sum(state='sparse') AS seed_sparse,sum(tries) AS requests,sum(archive IS NOT NULL) AS archived
                 FROM jobs WHERE day BETWEEN ? AND ? GROUP BY day,source ORDER BY day,source""",
                (
                    str(trading_day),
                    str(trading_day),
                    elapsed,
                    str(local.date()),
                    str(local.date()),
                    closed,
                    *params,
                ),
            ):
                window[row["day"], row["source"]] = {**dict(row), "causes": {}}
            for row in db.execute(
                """SELECT day,source,cause,count(*) FROM jobs WHERE day BETWEEN ? AND ?
                   AND cause IS NOT NULL GROUP BY day,source,cause""",
                params,
            ):
                window[row[0], row[1]]["causes"][row[2]] = row[3]
            active = db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='reference_mode'"
            ).fetchone()
            result["minutes"] = {
                **dict(head),
                "seed_validation_required": not seed_checked(db),
                "seed": json.loads(
                    db.execute("SELECT seed_stats FROM handoff WHERE id=1").fetchone()[
                        0
                    ]
                ),
                "completed_last_hour": db.execute(
                    "SELECT count(*) FROM jobs WHERE source='ibkr' AND state='complete' AND updated_ns BETWEEN ? AND ?",
                    (now - 3600 * 10**9, now),
                ).fetchone()[0],
                "oldest_pending": db.execute(
                    """SELECT min(day) FROM jobs WHERE due_ms IS NOT NULL
                       AND source='ibkr' AND asset IN ('index','future')"""
                    if active
                    else "SELECT min(day) FROM jobs WHERE due_ms IS NOT NULL"
                ).fetchone()[0],
                "days": list(window.values()),
            }
            if symbol is not None:
                if not SYMBOL.fullmatch(symbol) and not future_spec(symbol):
                    raise ValueError("invalid listing identifier")
                result["minutes"]["listing"] = [
                    dict(r)
                    for r in db.execute(
                        """SELECT day,symbol,venue,asset,source,expected,actual,state,cause,tries,closed_tries,due_ms,
                      archive IS NOT NULL AS archived FROM jobs WHERE day BETWEEN ? AND ? AND symbol=? ORDER BY day""",
                        (*params, symbol),
                    )
                ]
    if (base / OPTIONS).exists():
        with ledger(base, OPTIONS) as db:
            result["options"] = [
                dict(row)
                for row in db.execute(
                    """SELECT d.*,count(s.symbol) symbols,coalesce(sum(trades),0) trades,
                  coalesce(sum(unpaired),0) unpaired,coalesce(sum(corrections),0) corrections,
                  min(first_ms) first_ms,max(last_ms) last_ms, sum(archive IS NOT NULL) archived
                  FROM tape_days d LEFT JOIN tape_series s USING(day) WHERE d.day BETWEEN ? AND ?
                  GROUP BY d.day ORDER BY d.day""",
                    params,
                )
            ]
    if (base / DAILY).exists():
        result["option_days"] = daily_coverage(base, start, end)
    if not result:
        raise ValueError("no local ingestion ledger")
    return result


def retry_blocked(base: Path, day: date, reason: str) -> dict:
    from .history_partitions import sessions
    from .ingest_minutes import (
        ledger,
        future_spec,
        reference_session,
        outside_lifecycle,
    )

    with ledger(base, MINUTES, write=True) as db, db:
        now = time_ns() // 1_000_000
        active = db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='reference_mode'"
        ).fetchone()
        scope = "0" if active else "asset IN ('stock','etf')"
        references = db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='reference_scope'"
        ).fetchone()
        if references:
            scope += """ OR EXISTS(SELECT 1 FROM reference_scope s
                WHERE s.symbol=jobs.symbol AND s.venue=jobs.venue AND s.since<=jobs.day)"""
        changed = db.execute(
            f"""UPDATE jobs SET state='retry',cause=CASE WHEN cause='calendar' THEN 'calendar_reviewed' ELSE 'reviewed' END,
            actual=CASE WHEN cause='damaged' THEN 0 ELSE actual END,
            bars=CASE WHEN cause='damaged' THEN NULL ELSE bars END,
            updated_ns=CASE WHEN cause='damaged' THEN NULL ELSE updated_ns END,
            due_ms=?
            WHERE day=? AND source='ibkr' AND state='blocked' AND cause=? AND ({scope})""",
            (now, str(day), reason),
        ).rowcount
        if reason == "calendar":
            # A mistaken full-day closure advanced the watermark without
            # creating any rows. Recover only this reviewed XNYS session.
            allowed = db.execute(
                "SELECT through_day<? FROM handoff WHERE planned_through>=?",
                (str(day),) * 2,
            ).fetchone()
            if (
                allowed
                and not active
                and (daily := sessions(day, day, allow_empty=True))
            ):
                session = daily[0]
                params = (
                    str(day),
                    (session.closes - session.opens) // MINUTE,
                    max(now, (session.opens + MINUTE) // 1_000_000 + 3000),
                )
                if allowed[0]:
                    changed += db.execute(
                        """INSERT OR IGNORE INTO jobs(day,symbol,venue,asset,con_id,source,expected,state,due_ms)
                        SELECT ?1,symbol,venue,asset,con_id,'ibkr',?2,'waiting',?3 FROM listings
                        WHERE since<=?1 AND (until_day IS NULL OR until_day>=?1)""",
                        params,
                    ).rowcount
            if references and allowed:
                for symbol, venue in db.execute(
                    "SELECT symbol,venue FROM reference_scope WHERE since<=?",
                    (str(day),),
                ):
                    spec = future_spec(symbol)
                    if spec and (
                        venue != spec[0]
                        or day >= spec[1]
                        or (
                            active
                            and outside_lifecycle(symbol, datetime.now(NY).date())
                        )
                    ):
                        continue
                    try:
                        session = reference_session(day, symbol)
                    except ValueError:
                        continue
                    changed += db.execute(
                        """INSERT OR IGNORE INTO jobs(day,symbol,venue,asset,source,expected,state,due_ms)
                           VALUES(?,?,?,?,'ibkr',?,'waiting',?)""",
                        (
                            str(day),
                            symbol,
                            venue,
                            "future" if spec else "index",
                            (session.closes - session.opens) // MINUTE,
                            max(now, (session.opens + MINUTE) // 1_000_000 + 3000),
                        ),
                    ).rowcount
    return {"requeued": changed}
