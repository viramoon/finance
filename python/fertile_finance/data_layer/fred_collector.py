"""One authorized FRED/ALFRED pass. No vendor client is constructed by replay."""

from collections.abc import Callable
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
import fcntl
from http.client import HTTPException, HTTPSConnection
import os
from pathlib import Path
import re
from time import sleep, time_ns
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from ..core.atomic_file import create_new
from ..core.macro_event import FIELDS, SECOND, day, decimal_value, eastern_next_day
from ..core.research_plan import check_digest, digest, encode
from .backfill import Deferred, ProviderError, dispatch
from .history_storage import directory, file_version, flush, private
from .macro_archive import MacroArchive, _commit
from .macro_delivery import stage_events
from .macro_seed import MIB, document


# Feed ID, published unit, original agency, frequency, seasonal adjustment.
_SERIES = {
    "PCEPILFE": ("index", "BEA", "monthly", "SA"),
    "CPIAUCSL": ("index", "BLS", "monthly", "SA"),
    "PAYEMS": ("thousands_of_persons", "BLS", "monthly", "SA"),
    "UNRATE": ("percent", "BLS", "monthly", "SA"),
    "DGS10": ("percent", "Federal Reserve", "daily", "NSA"),
}
_LIMITS = {
    "lookback_days": (0, 366),
    "page_size": (1, 1000),
    "requests_per_minute": (1, 120),
    "retries": (0, 5),
}
_SCHEMA = "fred-progress.v1"


def _validate(settings, archive, alias):
    if (
        set(settings)
        != set(_LIMITS)
        | {
            "schema",
            "source",
            "license",
            "series_id",
            "api_key_file",
            "enabled",
            "vintage_start",
            "observation_start",
            "retain_raw",
        }
        or settings["schema"] != "fred-collector.v1"
        or settings["series_id"] not in _SERIES
        or settings["source"] not in {"fred", "alfred", "fred-alfred"}
        or archive.source(alias) != settings["source"]
        or archive.license_id(alias) != settings["license"]
        or type(settings["retain_raw"]) is not bool
        or day(settings["vintage_start"]) < date(1970, 1, 1)
        or day(settings["observation_start"]) > day(settings["vintage_start"])
        or any(
            type(settings[k]) is not int or not low <= settings[k] <= high
            for k, (low, high) in _LIMITS.items()
        )
    ):
        raise ValueError("unapproved FRED series or collection settings")


@contextmanager
def _single_writer(path: Path):
    fd = os.open(path, os.O_NOFOLLOW | os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _request(endpoint: str, query: dict, key: str):
    # A fixed HTTPS origin. Never follow a redirect with the private query.
    conn = HTTPSConnection("api.stlouisfed.org", timeout=20)
    try:
        conn.request(
            "GET",
            f"/fred/series/{endpoint}?"
            + urlencode({**query, "api_key": key, "file_type": "json"}),
        )
        response = conn.getresponse()
        wait = response.getheader("Retry-After")
        if response.status == 200:
            raw = response.read(MIB + 1)
            length = response.getheader("Content-Length")
            if length is not None and length != str(len(raw)):
                raise ValueError("truncated FRED response")
            if len(raw) > MIB or key.encode() in raw or b"api_key" in raw.lower():
                raise ValueError("unsafe or oversized response")
            return raw
        if response.status not in {408, 429, 500, 502, 503, 504}:
            raise ProviderError("FRED request rejected", response.status)
        if wait is not None and (
            not re.fullmatch(r"[0-9]{1,3}", wait) or int(wait) > 300
        ):
            raise ProviderError("defer FRED request", response.status)
        raise _Retry(int(wait or 0), response.status)
    finally:
        conn.close()


class _Retry(Exception):
    def __init__(self, delay, status=None):
        self.status = status
        self.retry_after = delay
        super().__init__(delay)


class _Pages:
    def __init__(
        self, settings: dict, key: str, root: Path, authorize: Callable, sign: Callable
    ):
        self.settings = settings
        self.key = key
        self.root = root
        self.authorize = authorize
        self.sign = sign
        self.calls = 0
        self.page_receipts: list[str] = []

    def _fetch(self, endpoint, query):
        for attempt in range(self.settings["retries"] + 1):
            if self.calls:
                sleep(60 / self.settings["requests_per_minute"])
            self.authorize()
            try:
                with dispatch("fred"):
                    self.calls += 1
                    raw = _request(endpoint, query, self.key)
                break
            except Deferred as exc:
                exc.sent = self.calls > 0
                raise
            except (_Retry, HTTPException, OSError) as exc:
                if attempt == self.settings["retries"]:
                    raise ValueError("FRED retries exhausted") from None
                sleep(max(2**attempt, exc.args[0] if isinstance(exc, _Retry) else 0))
        else:
            raise ValueError("missing request")
        captured = str(time_ns())
        self.authorize()
        payload = document(raw)
        if self.key.encode() in encode(payload):
            raise ValueError("response contains credential")
        checksum = digest(raw)
        if self.settings["retain_raw"]:
            response = directory(self.root / "responses") / checksum
            if not response.exists():
                with create_new(response, authorize=self.authorize) as handle:
                    handle.write(raw)
                flush(response.parent)
            if digest(private(response)) != checksum:
                raise ValueError("FRED raw receipt damaged")
        receipt = self.sign(
            "fred-page.v1",
            {
                "endpoint": endpoint,
                "request": query,
                "captured_ns": captured,
                "sha256": checksum,
            },
        )
        _commit(directory(self.root / "receipts") / digest(receipt), receipt)
        self.page_receipts.append(digest(receipt))
        return payload

    def read(self, endpoint: str, start: str, end: str):
        self.page_receipts.clear()
        discover = endpoint == "vintagedates"
        key = "vintage_dates" if discover else "observations"
        limit = self.settings["page_size"]
        query = {
            "series_id": self.settings["series_id"],
            "realtime_start": start,
            "realtime_end": end,
            "limit": limit,
            "sort_order": "asc",
        }
        if not discover:
            query.update(
                observation_start=self.settings["observation_start"],
                observation_end=end,
                output_type=1,
                units="lin",
            )
        records = []
        total = None
        while total is None or len(records) < total:
            page = self._fetch(endpoint, {**query, "offset": len(records)})
            if (
                not isinstance(page.get(key), list)
                or any(
                    type(page.get(k)) is not int for k in ("offset", "count", "limit")
                )
                or page["offset"] != len(records)
                or page["limit"] != limit
                or not 0 <= page["count"] <= 100_000
                or (total is not None and page["count"] != total)
                or len(page[key]) != min(limit, page["count"] - len(records))
                or any(
                    page.get(k) != query[k]
                    for k in ("realtime_start", "realtime_end", "sort_order")
                )
                or (
                    not discover
                    and (
                        page.get("units") != "lin"
                        or page.get("output_type") != 1
                        or page.get("observation_start") != query["observation_start"]
                        or page.get("observation_end") != end
                    )
                )
            ):
                raise ValueError("partial or inconsistent FRED response")
            total = page["count"]
            records.extend(page[key])
        return records


def _levels(settings: dict, vintage: str, items: list) -> dict[str, str | None]:
    monthly = _SERIES[settings["series_id"]][2] == "monthly"
    levels = {}
    previous = None
    for item in items:
        if (
            not isinstance(item, dict)
            or not {"date", "realtime_start", "realtime_end", "value"} <= item.keys()
        ):
            raise ValueError("invalid FRED row")
        observed = day(item["date"])
        if (
            not day(settings["observation_start"]) <= observed <= day(vintage)
            or not day(item["realtime_start"])
            <= day(vintage)
            <= day(item["realtime_end"])
            or previous is not None
            and observed <= previous
            or monthly
            and observed.day != 1
        ):
            raise ValueError("invalid FRED period or vintage")
        previous = observed
        value = item["value"]
        if value != ".":
            decimal_value(value)
        period = item["date"][:7] if monthly else item["date"]
        levels[period] = None if value == "." else value
    if not levels:
        raise ValueError("no observations for discovered vintage")
    return levels


def _changes(settings, vintage, levels, previous):
    """Emit the first visible stock, revisions and explicit gaps, never an inferred first print."""
    series = settings["series_id"]
    unit, agency, frequency, seasonality = _SERIES[series]
    current = {("level", period): value for period, value in levels.items()}
    if series in {"PCEPILFE", "CPIAUCSL"}:
        for period, value in levels.items():
            prior = (day(period + "-01") - timedelta(days=1)).isoformat()[:7]
            base = levels.get(prior)
            result = None
            if base is not None and value is not None and Decimal(base) != 0:
                with localcontext(Context(prec=34, rounding=ROUND_HALF_EVEN)):
                    result = format(
                        (Decimal(value) - Decimal(base)) * 100 / Decimal(base), "f"
                    )
            if prior in levels:
                current[("derived_mom_percent", period)] = result
    if previous.keys() - current.keys():
        raise ValueError(
            "FRED snapshot omitted a known period without a missing marker"
        )
    events = []
    for (measure, period), value in sorted(current.items()):
        key = (measure, period)
        old = previous.get(key)
        if key in previous and old == value:
            continue
        if value is None:
            kind = "omitted"
        elif not previous:
            kind = "archive_baseline"
        elif key not in previous:
            kind = "new_period"
        elif old is None:
            kind = "resumed"
        else:
            kind = "revision"
        details = {
            "vintage_date": vintage,
            "publisher": agency,
            "frequency": frequency,
            "seasonal_adjustment": seasonality,
            "observation_date": period + "-01" if frequency == "monthly" else period,
        }
        if measure == "derived_mom_percent":
            details.update(
                formula="100*(level-lag1)/lag1", rounding="decimal34_half_even"
            )
        events.append(
            {
                "schema": "macro.v1",
                "source": settings["source"],
                "series": series,
                "period": period,
                "release_id": f"{series}-{vintage}",
                "measure": measure,
                "kind": kind,
                "evidence": "date_only",
                "available_ns": eastern_next_day(vintage),
                "value": value,
                "previous": old,
                "unit": unit if measure == "level" else "percent",
                "details": details,
            }
        )
    return events


def _known(archive, alias, checkpoint, series):
    if not checkpoint:
        return []
    return list(
        archive.read(
            alias,
            cutoff_ns=str(2**63 - 1),
            visibility="public",
            checkpoint=checkpoint,
            series=series,
        )
    )


def _lookback_floor(verified: str) -> str:
    return str(day(verified) - timedelta(days=_LIMITS["lookback_days"][1]))


def _prior_levels(repo, root, series, state):
    """Authenticate complete snapshots, including vintages that produced no rows."""
    verified = state.get("verified_vintage")
    refs = state.get("verified_receipts")
    folder = root / "verified"
    if refs is None:
        # Upgrade legacy cursors once. Subsequent passes read at most one proof
        # per date within the largest supported lookback, not all prior polls.
        names = [entry.name for entry in folder.iterdir()] if folder.exists() else []
    else:
        names = refs.values()
    levels, receipts = {}, {}
    floor = _lookback_floor(verified) if verified else None
    for name in names:
        raw = private(folder / check_digest(name))
        item = repo.decode(raw, "fred-vintage.v1")
        vintage = item["vintage_date"]
        day(vintage)
        if (
            digest(raw) != name
            or item["series_id"] != series
            or refs is not None
            and refs.get(vintage) != name
        ):
            raise ValueError("unexpected FRED vintage receipt")
        if floor and vintage < floor:
            continue
        checksum = check_digest(item["levels_sha256"])
        if levels.setdefault(vintage, checksum) != checksum:
            raise ValueError("ambiguous FRED vintage receipts")
        receipts[vintage] = name
    if verified and verified not in levels:
        raise ValueError("missing verified FRED receipt")
    return levels, receipts


def collect_fred(archive: MacroArchive, alias: str, settings_path: Path) -> dict:
    version = file_version(settings_path.lstat())
    settings = document(private(settings_path, expected_version=version))
    if settings.get("enabled") is not True:
        return {"status": "disabled", "rows": 0}
    _validate(settings, archive, alias)
    secret = Path(settings["api_key_file"])
    key_version = file_version(secret.lstat())
    key = private(secret, expected_version=key_version).decode("ascii").strip()
    if not re.fullmatch("[a-z0-9]{32}", key):
        raise ValueError("invalid FRED credential")
    repo = archive._open(alias)

    def authorize():
        repo.authorize()
        if (
            file_version(settings_path.lstat()) != version
            or file_version(secret.lstat()) != key_version
        ):
            raise ValueError("FRED authorization changed")

    series = settings["series_id"]
    identity = digest(
        encode(
            [
                series,
                settings["observation_start"],
                settings["vintage_start"],
                repo.version,
            ]
        )
    )
    root = directory(directory(repo.root / "fred") / identity)
    pages = _Pages(settings, key, root, authorize, repo.sign)
    cursor = root / "progress"
    with _single_writer(repo.root / "fred.lock"):
        authorize()
        state = repo.decode(private(cursor), _SCHEMA) if cursor.exists() else {}
        if state and state["identity"] != identity:
            raise ValueError("unexpected FRED progress")
        accepted, receipts = _prior_levels(repo, root, series, state)
        checkpoint = archive.resume(alias).get("checkpoint")
        if state.get("checkpoint"):
            archive.verify(alias, checkpoint=state["checkpoint"])
        if checkpoint and checkpoint != state.get("checkpoint"):
            archive.verify(alias, checkpoint=checkpoint)
        known = _known(archive, alias, checkpoint, series)
        start = settings["vintage_start"]
        verified = state.get("verified_vintage")
        if verified:
            start = max(
                start, str(day(verified) - timedelta(days=settings["lookback_days"]))
            )
        pinned = dict(state.get("pending_checksums", {}))
        pending = state.get("pending_vintage")
        if pending and state.get("pending_levels_sha256"):
            pinned[pending] = state["pending_levels_sha256"]
        for vintage, checksum in pinned.items():
            if accepted.setdefault(vintage, check_digest(checksum)) != checksum:
                raise ValueError("ambiguous pending FRED vintage")
        end = (
            datetime.fromtimestamp(time_ns() // SECOND, ZoneInfo("America/New_York"))
            .date()
            .isoformat()
        )
        for stamp in (*pinned, pending or start):
            if not day(settings["vintage_start"]) <= day(stamp) <= day(end):
                raise ValueError("invalid pending vintage")
            start = min(start, stamp)
        if end < start:
            raise ValueError("FRED clock before progress")
        dates = pages.read("vintagedates", start, end)
        if dates != sorted(set(dates)) or any(
            not day(start) <= day(d) <= day(end) for d in dates
        ):
            raise ValueError("invalid FRED vintage dates")
        if any(start <= v <= end for v in accepted.keys() - set(dates)):
            raise ValueError("missing previously verified FRED vintage")
        discovery = digest(encode(pages.page_receipts))
        if pending:
            # Retry the interrupted page set in vintage order. Earlier discoveries
            # determine the baseline of every successor, including zero deltas.
            dates = sorted(set(dates) | {pending})
        revisions = []
        proofs = []
        added = 0

        def save(pending_date, fetched_date):
            authorize()
            _commit(
                cursor,
                repo.sign(
                    _SCHEMA,
                    {
                        "identity": identity,
                        "verified_vintage": verified,
                        "verified_receipts": receipts,
                        "pending_levels_sha256": accepted.get(pending_date),
                        "pending_checksums": pinned,
                        "checkpoint": checkpoint,
                        "pending_vintage": pending_date,
                        "fetched_vintage": fetched_date,
                    },
                ),
            )

        fetched = state.get("fetched_vintage")
        for vintage in dates:
            save(vintage, fetched)
            items = pages.read("observations", vintage, vintage)
            levels = _levels(settings, vintage, items)
            checksum = digest(encode(levels))
            if vintage in accepted and accepted[vintage] != checksum:
                raise ValueError("ambiguous FRED vintage; quarantine the response")
            previous = {}
            existing = {}
            for row in sorted(known, key=lambda r: int(r["available_ns"])):
                stamp = row["details"].get("vintage_date")
                if (
                    not stamp
                    or row["measure"] not in {"level", "derived_mom_percent"}
                    or row["evidence"] != "date_only"
                ):
                    continue
                pair = (row["measure"], row["period"])
                if stamp < vintage:
                    previous[pair] = row["value"]
                elif stamp == vintage:
                    existing[pair] = row
            events = _changes(settings, vintage, levels, previous)
            # If a changed page now looks identical to the predecessor, an
            # empty delta must not silently erase the already captured revision.
            values = previous | {
                (r["measure"], r["period"]): r["value"] for r in events
            }
            if any(
                k not in values or values[k] != row["value"]
                for k, row in existing.items()
            ):
                raise ValueError("ambiguous FRED vintage; quarantine the response")
            # A late vintage may change the inferred predecessor of an already
            # published print. Retain the original recording and its old comparison.
            novel = []
            for event in events:
                stored = existing.get((event["measure"], event["period"]))
                if stored is None:
                    novel.append(event)
                elif any(
                    event[k] != stored[k]
                    for k in FIELDS
                    if k not in {"kind", "previous"}
                ):
                    raise ValueError("ambiguous FRED evidence; quarantine the response")
            # Pin the complete accepted page set before staging. A subsequent
            # retry must match even if publication stopped between replicas.
            fetched = vintage
            accepted[vintage] = checksum
            pinned[vintage] = checksum
            save(vintage, fetched)
            revisions.extend(novel)
            known.extend(novel)
            proofs.append((vintage, checksum, digest(encode(pages.page_receipts))))
            # A late insertion can invalidate previously empty successor deltas.
            # Keep those rows private until the complete already-verified prefix
            # has been replayed. One publication makes the correction visible.
            if revisions and verified and vintage < verified:
                continue
            authorize()
            if revisions:
                staged = stage_events(archive, alias, revisions)
                authorize()
                checkpoint = archive.publish(alias)["checkpoint"]
                added += staged["rows"]
            if not checkpoint:
                raise ValueError("no confirmed FRED history")
            for stamp, levels_hash, pages_hash in proofs:
                authorize()
                evidence = repo.sign(
                    "fred-vintage.v1",
                    {
                        "series_id": series,
                        "vintage_date": stamp,
                        "checkpoint": checkpoint,
                        "discovery_sha256": discovery,
                        "page_receipts_sha256": pages_hash,
                        "levels_sha256": levels_hash,
                    },
                )
                receipt = digest(evidence)
                _commit(directory(root / "verified") / receipt, evidence)
                receipts[stamp] = receipt
                pinned.pop(stamp, None)
            revisions.clear()
            proofs.clear()
            verified = max(vintage, verified or vintage)
            floor = _lookback_floor(verified)
            receipts = {v: ref for v, ref in receipts.items() if v >= floor}
            save(None, fetched)
        authorize()
        return {
            "status": "published" if added else "unchanged",
            "rows": added,
            "checkpoint": checkpoint,
            "verified_vintage": verified,
            "fetched_vintage": fetched,
            "requests": pages.calls,
        }
