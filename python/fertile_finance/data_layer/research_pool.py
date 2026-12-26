"""Authenticated, immutable, plaintext research partitions on dedicated Drive."""

from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal, localcontext
from hashlib import sha256
import hmac
from io import BytesIO
from itertools import groupby
from typing import Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from ..core.market_protocol import DecimalText
from .history_partitions import canonical, document
from .ingest_minutes import _row, future_spec, reference_session
from .research_bars import Evidence, Need, Sources
from .research_validity import Partition
from .task_demands import Blocked

MAX_FILE = 256 * 1024**2
PRICES = ("open", "high", "low", "close")
CONTRACT = ("expiry", "strike", "right")
SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("day", pa.string()),
        ("minute", pa.int16()),
        *((key, pa.string()) for key in (*CONTRACT, *PRICES, "volume", "trades")),
        ("available_ns", pa.int64()),
    ]
)


@dataclass(frozen=True)
class Object:
    id: str
    data: bytes


class Remote(Protocol):
    def fetch_file(self, name: str, limit: int) -> Object | None: ...
    def store_file(self, name: str, data: bytes) -> Object: ...


def _minutes(need: Need, evidence: Evidence) -> Iterator[dict]:
    for row in evidence.rows:
        fields = {k: row[k] for k in PRICES}
        # Cash indices do not report share volume. The radar's internal
        # placeholder is not an observation (including at daily frequency).
        if need.source == "ibkr":
            _row(
                row,
                False,
                reference=need.symbol
                if evidence.metadata["asset"] == "index"
                else None,
            )
        if need.source == "ibkr" and evidence.metadata["asset"] == "index":
            volume = None
        elif need.source in ("ibkr", "databento"):
            volume = DecimalText(row["volume"])
        elif type(row["volume"]) is int:
            volume = DecimalText(str(row["volume"]))
        else:
            raise Blocked("invalid")
        if volume is not None and volume.decimal < 0:
            raise Blocked("invalid")
        if need.source == "thetadata":
            if (
                type(row["trades"]) is not int
                or not 0 <= row["trades"] <= row["volume"]
            ):
                raise Blocked("invalid")
            fields.update(
                expiry=row["expiry"],
                strike=f"{row['strike'] // 1000}.{row['strike'] % 1000:03d}",
                right=row["right"],
                trades=str(row["trades"]),
            )
            if not row["volume"]:
                if any(row[key] is not None for key in PRICES):
                    raise Blocked("invalid")
            elif not row["trades"]:
                raise Blocked("invalid")
        if need.source != "thetadata" or row["volume"]:
            for key in PRICES:
                DecimalText(row[key])
        yield dict(
            symbol=need.symbol,
            day=str(need.day),
            minute=row["minute"],
            available_ns=row["available_ns"],
            volume=volume,
            **fields,
        )


def _daily(need: Need, evidence: Evidence) -> Iterator[dict]:
    # Separate calls, puts, strikes, expiries and roots. Keep only the actual
    # observations, including a reported zero-volume option with null prices.
    def contract(r):
        return tuple(r.get(key) for key in CONTRACT)

    for _, rows in groupby(_minutes(need, evidence), contract):
        with localcontext() as ctx:
            ctx.prec = 96
            volume = Decimal(0)
            trades = 0
            result = None
            for row in rows:
                if result is None:
                    result = {
                        **row,
                        "minute": None,
                        "available_ns": evidence.metadata["first_available_ns"],
                    }
                if row["volume"] is not None:
                    volume += Decimal(row["volume"])
                if need.source == "thetadata":
                    trades += int(row["trades"])
                if row["open"] is not None:
                    if result["open"] is None:
                        result.update({k: row[k] for k in PRICES})
                    result["high"] = max(result["high"], row["high"], key=Decimal)
                    result["low"] = min(result["low"], row["low"], key=Decimal)
                    result["close"] = row["close"]
            if result is not None:
                if result["volume"] is not None:
                    result["volume"] = format(volume, "f")
                if need.source == "thetadata":
                    result["trades"] = str(trades)
                yield result


def parquet(need: Need, evidence: Evidence, basis: str):
    schema = SCHEMA.with_metadata(
        {
            b"schema": b"research-bars.v1",
            b"source": need.source.encode(),
            b"basis": basis.encode(),
            b"frequency": need.frequency.encode(),
            b"symbol": need.symbol.encode(),
            b"day": str(need.day).encode(),
            b"coverage": canonical(evidence.metadata),
            b"validity_flags": b"{}",
        }
    )
    out = BytesIO()
    rows = (
        _minutes(need, evidence) if need.frequency == "1m" else _daily(need, evidence)
    )
    with pq.ParquetWriter(out, schema, compression="zstd") as writer:
        batch = []
        for row in rows:
            batch.append(row)
            if len(batch) == 8192:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                batch.clear()
                if out.tell() > MAX_FILE:
                    raise Blocked("oversized")
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=schema))
    if out.tell() > MAX_FILE:
        raise Blocked("oversized")
    return out.getvalue()


class Pool:
    """Only controller-attested bytes can bypass both the archive and local ledger."""

    def __init__(self, remote: Remote, sources: Sources):
        self.remote = remote
        self.sources = sources
        self._key = hmac.digest(sources.history.secret, b"research-data.v1", "sha256")

    def _identity(self, need):
        _, series = self.sources.grant(need)
        options = self.sources.options
        profile: list[str | int] = [series.identity]
        if need.source == "ibkr" and future_spec(need.symbol):
            session = reference_session(need.day, need.symbol)
            profile.extend(("cmes-v1", session.opens, session.closes))
        if need.source == "thetadata" and options:
            profile.extend(options.bounds(need.day, need.symbol))
        return dict(
            schema="research-data.v1",
            path=need.name,
            profile=sha256(canonical(profile)).hexdigest(),
        )

    def _signature(self, body):
        return hmac.digest(self._key, canonical(body), "sha256").hex()

    def lookup(self, need: Need):
        identity = self._identity(need)
        pointer = self.remote.fetch_file(need.name + ".json", 4096)
        if pointer is None:
            return None
        entry = document(pointer.data)
        signature = entry.pop("signature", None)
        size = entry.get("size")
        if (
            not isinstance(signature, str)
            or not hmac.compare_digest(signature, self._signature(entry))
            or type(size) is not int
            or not 0 < size <= MAX_FILE
            or entry != {**identity, "size": size, "sha256": entry.get("sha256")}
        ):
            raise ValueError("unverified research metadata")
        obj = self.remote.fetch_file(need.name, size)
        if obj is None:
            return None
        return self._verified(need, obj, entry)

    def validity_partition(self, need: Need) -> Partition | None:
        """Bind cleaning to the currently authorized and rechecked bytes."""
        current = self.lookup(need)
        if current is None:
            return None
        return Partition(
            need.source, need.symbol, str(need.day), need.frequency, current["sha256"]
        )

    @staticmethod
    def _verified(need, obj, entry):
        if (
            len(obj.data) != entry["size"]
            or sha256(obj.data).hexdigest() != entry["sha256"]
        ):
            raise ValueError("invalid research partition digest")
        return dict(
            source=need.source,
            symbol=need.symbol,
            day=str(need.day),
            path=need.name,
            id=obj.id,
            sha256=entry["sha256"],
            size=entry["size"],
        )

    def publish(self, need: Need, evidence: Evidence):
        _, series = self.sources.grant(need)
        raw = parquet(need, evidence, series.basis)
        entry = dict(
            **self._identity(need), size=len(raw), sha256=sha256(raw).hexdigest()
        )
        # A crash between writes leaves a signed pointer only. A pointer
        # without its matching by-ID body is never a successful lookup.
        pointer = canonical(dict(**entry, signature=self._signature(entry)))
        if self.remote.store_file(need.name + ".json", pointer).data != pointer:
            raise ValueError("invalid research metadata readback")
        return self._verified(need, self.remote.store_file(need.name, raw), entry)
