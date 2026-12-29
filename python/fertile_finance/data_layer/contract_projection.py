"""Read immutable, dual-verified coverage. The live ledger never changes here."""

from collections import defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import date
from functools import lru_cache
from pathlib import Path
import sqlite3
from typing import Any

from ..core.contract_spec import Unverified, canonical, fingerprint, require, time_ns
from ..core.option_contract import OptionContract
from .contract_catalog import ContractCatalog
from .contract_history import Archive, KINDS, MAX_ROWS, Sample
from .history_archive import History
from .history_partitions import MINUTE, document, frames
from .ingest_archive import _settled_sparse_presence
from .ingest_continuity import _decode, columns, partition
from .ingest_index import Index
from .ingest_minutes import reference_session

SOURCES = {
    "futures_1m": ("minutes", "ib-index", "ib-index", "jobs", "archive"),
    "indexes_1m": ("minutes", "ib-index", "ib-index", "jobs", "archive"),
    "options_prints": ("tape", "theta-index", "theta-tape", "tape_series", "archive"),
    "options_paired_quotes": (
        "tape",
        "theta-index",
        "theta-tape",
        "tape_series",
        "archive",
    ),
    "options_1m": (
        "tape",
        "theta-index",
        "theta-bars",
        "tape_series",
        "minute_archive",
    ),
    "options_chain": (
        "snapshots",
        "theta-index",
        "theta-chain",
        "snapshots",
        "chain_receipt",
    ),
    "options_oi": ("snapshots", "theta-index", "theta-oi", "snapshots", "oi_receipt"),
}


@lru_cache(maxsize=4)
def keys(kind):
    return {k: v.split(",") for k, v in columns(kind).items()}


def metadata(kind, table, values):
    return dict(zip(keys(kind)[table], _decode(values), strict=True))


def ib_rows(item, asset):
    """Preserve the owner's 571-based slot index and the actual exchange trade date."""
    require(
        item["asset"] == asset
        and item["source"] == "ibkr"
        and type(item["con_id"]) is int
        and item["con_id"] > 0,
        "invalid_reference",
    )
    name = item["symbol"]
    day = item["day"]
    window = reference_session(date.fromisoformat(day), name)
    count = (window.closes - window.opens) // MINUTE
    require(
        item["expected"] == count and item["updated_ns"] >= window.closes,
        "incomplete_session",
    )
    presence = _settled_sparse_presence(item, count)
    require(presence or item["state"] == "complete", "incomplete_session")
    bars = document(item["bars"])
    require(
        len(bars) == item["actual"] == (presence.count("b") if presence else count),
        "bar_count",
    )
    for slot in range(count):
        end = window.opens + (slot + 1) * MINUTE
        key = str(571 + slot)
        gap = bool(presence and presence[slot] == "n")
        require((key not in bars) == gap, "bar_gap")
        payload = {"reason": "no_trade_confirmed"} if gap else bars[key]
        yield Sample(
            day,
            name,
            end,
            item["updated_ns"],
            key,
            payload,
            str(item["con_id"]),
            "confirmed_gap" if gap else "closed",
        )


def option_rows(row, dataset, license_id, day, symbol):
    name = row["contract"]
    contract = OptionContract.from_native(name)
    source, _, channel = KINDS[dataset]
    require(
        row["source"] == source
        and row["product"] == "options"
        and row["channel"] == channel
        and row["license"] == license_id
        and row["instrument_id"] == symbol
        and symbol in (contract.root, contract.underlying),
        "wrong_listing",
    )
    payload = row["payload"]
    at = time_ns(int(row["exchange_ts"]))
    received = time_ns(int(row["first_available_ts"]))
    require(received >= at, "future_option")
    quality = "observed"
    sequence = "1"
    if channel == "option.trade_quote":
        contract.verify_payload(payload, require_identity=True)
        sequence = "/".join(
            str(payload[k]) for k in ("sequence", "exchange", "condition")
        )
        if dataset == "options_paired_quotes":
            if payload.get("quote_status") != "paired":
                return
            quote = time_ns(int(payload["quote_ts"]))
            require(quote <= at, "future_quote")
            # Paired observations can never satisfy a demand for independent tick NBBO.
            at = quote
            quality = "paired_quote"
        elif payload["correction"]:
            quality = "correction"
    elif channel == "option.1m":
        require(
            payload["basis"] == "observed_non_correction_trades", "wrong_minute_basis"
        )
    yield Sample(day, name, at, received, sequence, payload, name, quality)


class Projector:
    """Small restartable passes. Keep failures separate from completed receipts."""

    def __init__(
        self, history: History, archive: Archive, catalog: ContractCatalog, state: Path
    ):
        self.history, self.archive, self.catalog = history, archive, catalog
        self.dataset = archive.scope.dataset
        kind, alias, self.target, self.table, self.field = SOURCES[self.dataset]
        self.index = Index(history, alias, kind)
        self.kind = kind
        self.path = state
        require(state.resolve() == state.absolute(), "unsafe_journal")
        state.touch(mode=0o600, exist_ok=True)
        require(
            not state.stat().st_mode & 0o077 and state.stat().st_nlink == 1,
            "unsafe_journal",
        )
        with closing(sqlite3.connect(state)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS receipts(
                task TEXT PRIMARY KEY,dataset TEXT,day TEXT,symbol TEXT,stamp TEXT,status TEXT,
                attempts INTEGER DEFAULT 0,due INTEGER DEFAULT 0,body BLOB)""")

    def authorize(self):
        for visibility in self.archive.targets:
            self.archive.authorize(visibility)
        scope = self.archive.scope
        series = self.history.series[self.target]
        source, _, channel = KINDS[self.dataset]
        require(
            series.source == source
            and series.channel == channel
            and series.license == self.index.series.license == scope.license_id,
            "wrong_history_grant",
        )

    def parts(self, record, meta):
        if self.kind == "minutes":
            require("shard" in record, "no_verified_raw")
            part = partition(self.index, record)
            return part, f"{part.key}:{record['digest']}"
        marker = meta[self.field]
        require(marker, "no_verified_raw")
        day = date.fromisoformat(record["day"])
        symbol = record["symbol"]
        from ..core.option_contract import ALIASES

        for key in dict.fromkeys([symbol, ALIASES.get(symbol, symbol)]):
            (part,) = self.history.window(self.target, key, day, day)
            if marker.startswith(part.key + ":"):
                return part, marker
        raise Unverified("wrong_receipt")

    def export(self, record, meta):
        self.authorize()
        part, marker = self.parts(record, meta)
        self.history.verify_copies(part, marker)
        samples: dict[str, list[Sample]] = defaultdict(list)
        with self.history.lease(part, as_of=self.archive.now()) as (file, receipt):
            require(marker == f"{part.key}:{receipt.sha256}", "wrong_receipt")
            proof = fingerprint(
                dict(marker=marker, source=part.series.identity, rows=receipt.rows)
            )
            seen = 0
            for raw in frames(file, receipt.rows):
                row = document(raw)
                seen += 1
                if self.kind == "minutes":
                    require(
                        row["table"] == "jobs"
                        and row["day"] == record["day"]
                        and row["symbol"] == record["symbol"]
                        and seen == 1,
                        "wrong_reference",
                    )
                    item = metadata("minutes", "jobs", row["values"])
                    require({**item, "bars": None} == meta, "changed_reference")
                    samples[record["symbol"]].extend(
                        ib_rows(item, KINDS[self.dataset][1])
                    )
                else:
                    for point in option_rows(
                        row,
                        self.dataset,
                        self.archive.scope.license_id,
                        record["day"],
                        part.instrument,
                    ):
                        root = OptionContract.from_native(point.name).root
                        if self.kind == "snapshots" and root != record["symbol"]:
                            continue
                        samples[root].append(point)
            require(seen == receipt.rows and samples, "incomplete_source")
        if self.kind == "snapshots":
            expected = meta[
                "chain_count" if self.dataset == "options_chain" else "oi_count"
            ]
            require(sum(map(len, samples.values())) == expected, "snapshot_count")
        elif self.kind == "tape" and self.dataset == "options_prints":
            require(seen == meta["trades"], "print_count")
        self.authorize()
        receipts = []
        for group in samples.values():
            for i in range(0, len(group), MAX_ROWS):
                receipts.extend(
                    self.archive.project(self.catalog, group[i : i + MAX_ROWS], proof)
                )
        return receipts

    def tick(self, limit=8):
        self.authorize()
        require(0 < limit <= 128, "invalid_budget")
        now = self.archive.now()
        status: dict[str, Any] = {"checked": 0, "committed": 0, "blocked": []}
        revisions = {}
        source, asset, _ = KINDS[self.dataset]
        with closing(sqlite3.connect(self.path)) as db:
            for record in self.index.records():
                meta = metadata(self.kind, self.table, record["meta"][self.table][0])
                if self.kind == "minutes" and (
                    meta["asset"] != KINDS[self.dataset][1] or meta["source"] != "ibkr"
                ):
                    continue
                if self.kind == "tape":
                    day = metadata("tape", "tape_days", record["meta"]["tape_days"][0])
                    if not day["sealed"] or day["active"] or day["conflicts"]:
                        status["blocked"].append("unsealed_or_conflicted")
                        continue
                day_key = record["day"]
                if day_key not in revisions:
                    # Include the latest possible US session close, with DST slack.
                    end = (
                        date.fromisoformat(day_key) - date(1970, 1, 1)
                    ).days * 86400 + 36 * 3600
                    revisions[day_key] = self.catalog.generation(
                        asset, source, end * 10**9
                    )
                key = fingerprint(
                    [
                        asdict(self.archive.scope),
                        self.archive.cutoff,
                        record,
                        revisions[day_key],
                    ]
                )
                prior = db.execute(
                    "SELECT status,due,attempts FROM receipts WHERE task=?", (key,)
                ).fetchone()
                if prior and (prior[0] == "committed" or prior[1] > now):
                    continue
                status["checked"] += 1
                attempts = (prior[2] if prior else 0) + 1
                try:
                    result = self.export(record, meta)
                    state, due, body = "committed", 0, canonical(result)
                    status["committed"] += 1
                except (
                    ValueError,
                    KeyError,
                    TypeError,
                    OSError,
                    RuntimeError,
                    ArithmeticError,
                    sqlite3.Error,
                ) as error:
                    code = (
                        str(error)
                        if isinstance(error, Unverified)
                        else "archive_unverified"
                    )
                    state, due, body = (
                        "blocked",
                        now + min(3600, 2 ** min(attempts, 12)) * 10**9,
                        canonical(dict(reason=code)),
                    )
                    status["blocked"].append(code)
                with db:
                    db.execute(
                        "INSERT OR REPLACE INTO receipts VALUES(?,?,?,?,?,?,?,?,?)",
                        (
                            key,
                            self.dataset,
                            record["day"],
                            record["symbol"],
                            record.get("digest") or meta[self.field],
                            state,
                            attempts,
                            due,
                            body,
                        ),
                    )
                if status["checked"] >= limit:
                    break
        return status
