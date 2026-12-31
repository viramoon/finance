"""A small, point-in-time daily panel. Parquet is read only by the publisher."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from importlib import import_module
import re

from ..core.research_plan import (
    MAX_MARKS,
    MAX_PART,
    Plan,
    decode,
    encode,
    exact,
    verify,
)


@dataclass(frozen=True)
class Session:
    decision: datetime
    closes: dict[str, Decimal]
    members: frozenset[str]

    @property
    def day(self) -> str:
        return self.decision.date().isoformat()


def _stamp(value: str) -> datetime:
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() != timedelta(0) or instant.isoformat() != value:
        raise ValueError("Expected canonical UTC ISO timestamp")
    return instant


def sessions(data: bytes, *, histories: dict | None = None) -> list[Session]:
    histories = {} if histories is None else histories
    if len(data) > MAX_PART:
        raise ValueError("Snapshot exceeds the per-part limit")
    result = []
    count = 0
    for timestamp, marks in decode(data):
        decision = _stamp(timestamp)
        if result and result[-1].decision.date() >= decision.date():
            raise ValueError("Duplicate or unordered session")
        closes, members = {}, set()
        for asset, price, observed, released, member, effective, published in marks:
            count += 1
            if count > MAX_MARKS:
                raise ValueError("Snapshot exceeds the panel limit")
            if asset in closes or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", asset):
                raise ValueError("Duplicate or invalid asset ID")
            when = _stamp(observed)
            if (
                when.date() != decision.date()
                or not when <= _stamp(released) <= decision
            ):
                raise ValueError("Close not available at decision time")
            if (
                type(member) is not bool
                or max(_stamp(effective), _stamp(published)) > decision
            ):
                raise ValueError("Membership not available at decision time")
            vintage = (_stamp(effective), _stamp(published))
            last = histories.get(asset)
            if last is not None and (
                vintage < last[0] or (vintage == last[0] and member != last[1])
            ):
                raise ValueError("Inconsistent membership vintage")
            histories[asset] = vintage, member
            close = exact(price)
            if close <= 0:
                raise ValueError("Expected positive close")
            closes[asset] = close
            if member:
                members.add(asset)
        if len(members) < 5 or (result and result[-1].closes.keys() != closes.keys()):
            raise ValueError(
                "Require a complete panel with at least five members per session"
            )
        result.append(Session(decision, closes, frozenset(members)))
    return result


def panel(
    plan: Plan, study: bytes, holdout: bytes | None = None
) -> tuple[list[Session], int, int]:
    histories = {}
    rows = sessions(verify(study, plan.study), histories=histories)
    days = [row.day for row in rows]
    training = days.index(plan.train_end) + 1
    validation = len(rows)
    if (
        training < max(plan.lookbacks) + 3
        or validation - training < 3
        or days[-1] != plan.validation_end
    ):
        raise ValueError("Invalid train/validation boundaries or insufficient warmup")
    if holdout is not None:
        unseen = sessions(verify(holdout, plan.holdout), histories=histories)
        if (
            len(unseen) < 3
            or unseen[0].day <= days[-1]
            or unseen[-1].day != plan.holdout_end
            or unseen[0].closes.keys() != rows[-1].closes.keys()
        ):
            raise ValueError("Holdout does not extend the development panel")
        rows.extend(unseen)
    return rows, training, validation


def synthetic(seed: int) -> list:
    """Generate a reproducible, cross-sectional fixture with changing membership."""
    rows = []
    day = date(2024, 1, 1)
    while len(rows) < 120:
        if day.weekday() < 5:
            stamp = datetime.combine(day, time(20), UTC).isoformat()
            marks = []
            n = len(rows)
            for i in range(12):
                noise = ((n + seed) * (i + 3) + n * n) % 101
                ticks = 10_000 + (i + 1) * n + noise
                marks.append(
                    [
                        f"SYN-{i:02}",
                        f"{ticks // 100}.{ticks % 100:02}",
                        stamp,
                        stamp,
                        i != (n // 10) % 12,
                        stamp,
                        stamp,
                    ]
                )
            rows.append([stamp, marks])
        day += timedelta(days=1)
    return rows


def parquet_panel(data: bytes) -> list:
    """Accept only an already-approved, as-of projection, never a live catalog."""
    pa = import_module("pyarrow")
    pq = import_module("pyarrow.parquet")
    stamp = pa.timestamp("us", tz="UTC")
    fields = {
        "decision_ts": stamp,
        "asset_id": pa.string(),
        "close": pa.decimal128(34, 16),
        "observation_ts": stamp,
        "first_available_ts": stamp,
        "is_member": pa.bool_(),
        "membership_effective_ts": stamp,
        "membership_available_ts": stamp,
    }
    with (
        pa.BufferReader(data) as reader,
        pq.ParquetFile(reader, pre_buffer=False) as parquet,
    ):
        schema = parquet.schema_arrow
        if (
            parquet.metadata.num_rows > MAX_MARKS
            or schema.names != list(fields)
            or any(schema.field(k).type != v for k, v in fields.items())
        ):
            raise ValueError("Unsupported Parquet schema or row count")
        rows = {}
        for batch in parquet.iter_batches(batch_size=1024, use_threads=False):
            for row in batch.to_pylist():
                if None in row.values():
                    raise ValueError("Null cells are not supported")
                decision = row["decision_ts"].isoformat()
                rows.setdefault(decision, []).append(
                    [
                        row["asset_id"],
                        format(row["close"], "f"),
                        row["observation_ts"].isoformat(),
                        row["first_available_ts"].isoformat(),
                        row["is_member"],
                        row["membership_effective_ts"].isoformat(),
                        row["membership_available_ts"].isoformat(),
                    ]
                )
    return [[stamp, sorted(marks)] for stamp, marks in sorted(rows.items())]


def parts(rows: list, train: int, validation: int) -> tuple[bytes, bytes]:
    boundary = train + validation
    if train < 1 or validation < 3 or len(rows) - boundary < 3:
        raise ValueError("Insufficient sessions for disjoint evaluation")
    return encode(rows[:boundary]), encode(rows[boundary:])
