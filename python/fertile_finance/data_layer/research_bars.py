"""Resolve a closed research session from authenticated History or local evidence.

No broker clients live here. Only a proven miss may enter the approved
paced acquisition lanes. The live option trade tape is not historical OHLC.
"""

from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
from pathlib import Path
from time import time_ns

from . import ingest_archive as equities
from . import ingest_continuity as continuity
from .history_archive import History
from .history_partitions import MINUTE, Partition, document, frames
from .ingest_index import Index
from .ingest_minutes import MINUTES, ledger, session_for, reference_session
from .option_history.store import (
    MS,
    Settings,
    midnight,
    research,
    root_name,
    study_present,
)
from .task_demands import (
    MAX_FAILURES,
    Blocked,
    Demand,
    ib_demand,
    ib_status,
    listing,
    market_symbol,
    has_table,
    option_bounds,
    reference,
    theta_demand,
)


class SyncPending(RuntimeError):
    """The writer or archive has not yet committed the complete evidence."""


@dataclass(frozen=True)
class Need:
    source: str
    symbol: str
    day: date
    frequency: str
    equity_dataset: str = "equs.summary"

    def __post_init__(self):
        if self.source == "thetadata":
            root_name(self.symbol)
        else:
            market_symbol(self.symbol)
        if self.equity_dataset not in ("equs.mini", "equs.summary") or (
            self.source == "databento" and reference(self.symbol)
        ):
            raise ValueError("invalid equity dataset or instrument")
        if self.source not in (
            "ibkr",
            "thetadata",
            "databento",
        ) or self.frequency not in (
            "1m",
            "1d",
        ):
            raise ValueError("invalid research series")
        reference_session(
            self.day, self.symbol
        ) if self.source == "ibkr" else session_for(self.day)

    @property
    def name(self):
        asset = (
            self.equity_dataset
            if self.source == "databento"
            else "underlying"
            if self.source == "ibkr"
            else "options"
        )
        return (
            f"{self.source}.{asset}.{self.frequency}/{self.symbol}/{self.day}.parquet"
        )

    @property
    def target(self):
        return str(self.day), self.symbol


@dataclass
class Evidence:
    metadata: dict
    rows: Iterable[dict]


@lru_cache(maxsize=2)
def _columns(kind):
    return continuity.columns(kind)


def _row(kind, table, row) -> dict:
    return dict(
        zip(_columns(kind)[table].split(","), continuity._decode(row), strict=True)
    )


def _ib_rows(need, observed, presence, available, asset):
    session = (
        reference_session(need.day, need.symbol)
        if asset == "future" and len(presence) > 390
        else session_for(need.day)
    )
    expected = (session.closes - session.opens) // MINUTE
    if (
        len(presence) != expected
        or presence
        != "".join("b" if i in observed else "n" for i in range(571, 571 + expected))
        or len(observed) != presence.count("b")
        or not session.closes <= available <= time_ns()
    ):
        raise Blocked("invalid")
    return Evidence(
        dict(
            asset=asset,
            expected=expected,
            observed=len(observed),
            presence=presence,
            status="complete"
            if len(observed) == expected
            else "settled_sparse"
            if observed
            else "no_trade_confirmed",
            first_available_ns=available,
            start_minute=570,
            end_minute=570 + expected,
            **(
                {
                    "session_open_ns": session.opens,
                    "session_close_ns": session.closes,
                    "minute_origin": 570,
                }
                if asset == "future"
                else {}
            ),
        ),
        (
            dict(minute=m - 1, available_ns=available, **values)
            for m, values in sorted(observed.items())
        ),
    )


def _equity(history, part, need, local):
    marker = local["archive"] if local else None
    history.ensure_copies(part, marker)
    with history.lease(part) as (path, receipt):
        records = tuple(frames(path, receipt.rows))
    observed, mask = equities.decode_session_frames(records)
    equities._validate_session_records(records, part, mask)
    asset = document(records[0])["asset_kind"]
    if local and local["asset"] != asset:
        raise Blocked("contract")
    return _ib_rows(need, observed, mask, receipt.available, asset)


def _reference(index, record, need):
    jobs = record["meta"]["jobs"]
    if len(jobs) != 1 or jobs[0][8] not in ("complete", "sparse"):
        return None
    if "shard" not in record:
        raise SyncPending
    items = continuity.read(index, *need.target, record=record)
    pages = [
        _row("minutes", "jobs", r["values"]) for r in items if r["table"] == "jobs"
    ]
    if len(pages) != 2:
        raise Blocked("invalid")
    row, meta = pages
    if (
        not ib_status(row)
        or row["asset"] != reference(need.symbol)
        or (row["day"], row["symbol"]) != need.target
        or {**row, "bars": None} != meta
    ):
        raise Blocked("contract")
    session = (
        reference_session(need.day, need.symbol)
        if row["asset"] == "future" and row["expected"] > 390
        else session_for(need.day)
    )
    expected = (session.closes - session.opens) // MINUTE
    observed = {int(k): v for k, v in document(bytes(row["bars"])).items()}
    if expected != row["expected"] or len(observed) != row["actual"]:
        raise Blocked("invalid")
    mask = equities._settled_sparse_presence(row, expected) or "b" * expected
    return _ib_rows(need, observed, mask, row["updated_ns"], row["asset"])


def settled_slices(work, bounds, *, archived=False):
    """Prove a disjoint, complete tiling by the leaves of any HTTP 570 splits."""
    lo, hi, due = bounds
    leaves = sorted(
        (r for r in work if r["kind"] == "ohlc" and r["state"] != "split"),
        key=lambda r: (r["lo"], r["hi"]),
    )
    if not leaves:
        return None
    waiting = False
    for row in leaves:
        state, reason = row["state"], row["reason"]
        if state in ("done", "empty"):
            continue
        if not archived:
            if state == "blocked":
                raise Blocked(
                    reason
                    if reason in ("denied", "parameters", "oversized")
                    else "invalid"
                )
            if state == "paused":
                raise Blocked("permission")
            if (
                state == "retry"
                and reason != "throttled"
                and row["attempts"] >= MAX_FAILURES
            ):
                raise Blocked("retry_exhausted")
        waiting = True
    if waiting:
        return None
    cursor = lo
    for row in leaves:
        if (
            row["lo"] != cursor
            or not cursor < row["hi"] <= hi
            or row["hi"] % 60000
            or type(row["completed_ns"]) is not int
            or not due <= row["completed_ns"] <= time_ns()
            or row["rows"] < 0
            or (row["state"] == "empty") != (row["rows"] == 0)
        ):
            raise Blocked("invalid")
        cursor = row["hi"]
    if cursor != hi:
        raise Blocked("invalid")
    return leaves


def _options(index, record, need, cfg, leaves):
    starts = [r["lo"] for r in leaves]
    expected = [r["rows"] for r in leaves]
    total = sum(expected)

    def values():
        counts = [0] * len(starts)
        previous = None
        for item in continuity.read(index, *need.target, record=record):
            if item["table"] != "option_bars":
                continue
            row = _row("study", "option_bars", item["values"])
            if row["provisional"]:
                if row["volume"]:
                    raise Blocked("unreported")
                continue
            key = row["expiry"], row["strike"], row["right"], row["minute"]
            ms = row["minute"] * 60000
            part = bisect_right(starts, ms) - 1
            if (
                (row["day"], row["root"]) != need.target
                or (previous and previous >= key)
                or part < 0
                or ms >= leaves[part]["hi"]
                or not midnight(need.day) + (ms + 60000) * MS
                <= row["available_ns"]
                <= leaves[part]["completed_ns"]
                or date.fromisoformat(row["expiry"]) < need.day
                or row["right"] not in ("C", "P")
                or type(row["strike"]) is not int
                or row["strike"] <= 0
            ):
                raise Blocked("invalid")
            previous = key
            counts[part] += 1
            yield row
        if counts != expected:
            raise Blocked("invalid")

    return Evidence(
        dict(
            asset="option",
            status="collected" if total else "empty",
            observed=total,
            start_minute=starts[0] // 60000,
            end_minute=leaves[-1]["hi"] // 60000,
            slices=len(leaves),
            first_available_ns=max(r["completed_ns"] for r in leaves),
        ),
        values(),
    )


class Sources:
    def __init__(
        self,
        base: Path,
        history: History,
        options: Settings | None,
        *,
        production: bool = False,
    ):
        self.base = base
        self.history = history
        self.options = options
        # Old, detached journals can replay their pre-existing assignments.
        # The production coordinator always pins new stock work to Databento.
        self.legacy = not production and not any(
            s.source == "databento" and s.product in ("equs.summary", "equs.mini")
            for s in history.series.values()
        )
        if self.legacy and (base / MINUTES).exists():
            with ledger(base, MINUTES) as db:
                self.legacy = not has_table(db, "reference_mode")

    def grant(self, need: Need):
        if need.source == "databento":
            matches = [
                (name, s)
                for name, s in self.history.series.items()
                if (s.source, s.product, s.channel, s.basis)
                == ("databento", need.equity_dataset, "bars.1m", "raw_unadjusted")
            ]
            if len(matches) != 1:
                raise Blocked("unconfigured")
            return matches[0]
        theta = need.source == "thetadata"
        if theta:
            if not self.options:
                raise Blocked("unconfigured")
            option_bounds(self.options, need.day, need.symbol)
        channel = "ingest.rows" if theta or reference(need.symbol) else "bars.1m"
        aliases = [
            name
            for name, s in self.history.series.items()
            if s.source == need.source
            and s.channel == channel
            and s.product == ("options" if theta else "underlying")
            and s.basis == ("native" if channel == "ingest.rows" else "split_adjusted")
        ]
        if len(aliases) != 1:
            raise Blocked("unconfigured")
        name = aliases[0]
        series = self.history.series[name]
        if theta and self.options and self.options.license != series.license:
            raise Blocked("permission")
        return name, series

    def _archived(self, index, need):
        record = index.find(*need.target)
        if not record:
            return None
        if (record["day"], record["symbol"]) != need.target:
            raise Blocked("invalid")
        if index.kind == "study":
            cfg = self.options
            if (
                cfg is None
                or index.position()[2]["option_owner"][0][3] != cfg.projection_version()
            ):
                raise Blocked("permission")
            work = [_row("study", "work", r) for r in record["meta"]["work"]]
            if any((r["day"], r["root"]) != need.target for r in work):
                raise Blocked("invalid")
            leaves = settled_slices(
                work, option_bounds(cfg, need.day, need.symbol), archived=True
            )
            if not leaves:
                return None
        elif record["meta"]["jobs"][0][8] not in ("complete", "sparse"):
            return None
        if "shard" in record:
            part = continuity.partition(index, record)
            self.history.ensure_copies(part, part.key + ":" + record["digest"])
        if index.kind == "study":
            return _options(index, record, need, cfg, leaves)
        return _reference(index, record, need)

    def ready_locally(self, need):
        """Cheap polling of already registered jobs. Never clear a lease or refusal."""
        _, series = self.grant(need)
        if need.source == "thetadata":
            cfg = self.options
            if cfg is None or not study_present(self.base):
                return False
            with research(self.base, cfg, write=False) as db:
                work = db.execute(
                    """SELECT * FROM work WHERE day=? AND root=? AND kind='ohlc'""",
                    need.target,
                )
                return bool(
                    settled_slices(work, option_bounds(cfg, need.day, need.symbol))
                )
        if need.source == "databento":
            from . import databento_store as databento

            return databento.ready(self.base, series, need.symbol, need.day)
        if not (self.base / MINUTES).exists():
            return False
        with ledger(self.base, MINUTES) as db:
            listing(db, need.day, need.symbol, series.license)
            row = db.execute(
                "SELECT * FROM jobs WHERE day=? AND symbol=?", need.target
            ).fetchone()
            return ib_status(row)

    def _archived_equity(self, need, series):
        # A restore may not have rebuilt minutes-v1 yet. Only the authenticated
        # dated owner can resolve the venue. Never guess a default exchange.
        aliases = [
            alias
            for alias, candidate in self.history.series.items()
            if candidate.source == "ibkr"
            and candidate.product == "underlying"
            and candidate.channel == "ingest.rows"
            and candidate.basis == "native"
            and candidate.license == series.license
        ]
        if len(aliases) != 1:
            raise SyncPending
        index = Index(self.history, aliases[0], "minutes")
        index.sync(repair=True)
        owner = index.position()[2]
        if not owner:
            raise SyncPending
        handoff = _row("minutes", "handoff", owner["handoff"][0])
        if (
            handoff["ib_license"] != series.license
            or str(need.day) <= handoff["through_day"]
        ):
            raise Blocked("outside_lifecycle")
        listings = (
            _row("minutes", "listings", r)
            for r in owner["listings"]
            if r[0] == need.symbol
        )
        matches = [
            r
            for r in listings
            if r["since"] <= str(need.day)
            and (r["until_day"] is None or str(need.day) <= r["until_day"])
        ]
        if len(matches) != 1:
            raise SyncPending
        member = matches[0]
        part = Partition(
            series, need.symbol + "." + member["venue"], session_for(need.day)
        )
        if not self.history.published(part):
            raise SyncPending
        return _equity(
            self.history, part, need, dict(archive=None, asset=member["asset"])
        )

    def resolve(self, need: Need, demand: Demand | None, now_ns: int):
        """Resolve a pool miss. A dispatch-time repair cannot enqueue new work."""
        alias, series = self.grant(need)
        session = (
            reference_session(need.day, need.symbol)
            if need.source == "ibkr"
            else session_for(need.day)
        )
        if session.closes > now_ns:
            return None
        if need.source == "databento":
            from . import databento_store as databento

            try:
                part = databento.resolve(
                    self.base, self.history, alias, need.symbol, need.day
                )
                if part is not None:
                    data = _equity(self.history, part, need, None)
                    data.metadata.update(
                        dataset=series.product,
                        basis=series.basis,
                        version=series.version,
                    )
                    return data
                if demand is not None:
                    databento.demand(
                        self.base,
                        series,
                        need.symbol,
                        need.day,
                        demand.priority,
                        task=demand.task,
                    )
                return None
            except ValueError as exc:
                if str(exc) in ("unlisted", "outside_lifecycle"):
                    raise Blocked(str(exc)) from None
                raise
        if series.channel == "bars.1m":
            if not (self.base / MINUTES).exists():
                return self._archived_equity(need, series)
            with ledger(self.base, MINUTES) as db:
                venue, asset, con_id = listing(
                    db, need.day, need.symbol, series.license
                )
                local = db.execute(
                    "SELECT * FROM jobs WHERE day=? AND symbol=?", need.target
                ).fetchone()
                if local and (
                    local["venue"] != venue
                    or local["asset"] != asset
                    or (con_id and local["con_id"] and local["con_id"] != con_id)
                ):
                    raise Blocked("contract")
            part = Partition(series, need.symbol + "." + venue, session)
            if self.history.published(part):
                return _equity(self.history, part, need, local)
            if ib_status(local):
                if not local["bars"] or local["archive"]:
                    raise SyncPending
                result = equities.publish(
                    self.base,
                    self.history,
                    alias,
                    limit=1,
                    start=need.day,
                    end=need.day,
                    only_symbol=need.symbol,
                )
                if result["errors"] or result["partitions"] != 1:
                    raise SyncPending
                return _equity(self.history, part, need, local)
        else:
            index = Index(
                self.history,
                alias,
                "study" if self.options and need.source == "thetadata" else "minutes",
            )
            index.sync(repair=True)
            existing = self._archived(index, need)
            if existing:
                return existing
            if self.ready_locally(need):
                continuity.checkpoint(self.base, index, target=(need.day, need.symbol))
                archived = self._archived(index, need)
                if not archived:
                    raise SyncPending
                return archived
        if demand is None:
            return None
        if need.source == "thetadata":
            if self.options is None:
                raise Blocked("unconfigured")
            theta_demand(self.base, self.options, demand, need.day, need.symbol, now_ns)
        else:
            if not self.legacy and not reference(need.symbol):
                raise Blocked("unconfigured")
            ib_demand(self.base, series.license, demand, need.day, need.symbol, now_ns)
        return None
