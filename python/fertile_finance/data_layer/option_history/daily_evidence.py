"""Reuse authenticated daily directory and OI snapshots without querying Terminal."""

from datetime import date

from ...core.market_protocol import U64Text
from .. import ingest_snapshots as daily
from ..history_archive import PublicationBudget
from ..history_partitions import document, frames
from ..market_binding import Evidence
from ..demand_storage import Blocked
from .store import ALIASES, DAY, MS, midnight, prior


def _staged(sources, alias, need, group):
    """An unarchived local snapshot has to pass the normal dual publication first."""
    if not (sources.base / daily.NAME).exists():
        return
    stamp, root = need.target
    field = need.option_kind
    history = sources.history
    with daily._store(sources.base) as (db, license_id):
        if license_id != history.series[alias].license:
            raise Blocked("permission")
        rows = daily._daily_rows(db, stamp, group, field)
        if not any(
            r["root"] == root and r[field] is not None and r[field + "_receipt"] is None
            for r in rows
        ):
            return
        for part, batch in daily._daily_parts(
            history, alias, need.day, group, rows, field
        ):
            if any(r["root"] == root for r in batch):
                daily._publish_daily(
                    db, history, part, stamp, batch, field, False, PublicationBudget(1)
                )


def _row(frame, part, need):
    payload = frame["payload"]
    raw_root = frame["contract"].partition(":")[0]
    _, contract, identity = daily._identity(dict(payload, symbol=raw_root))
    if (
        frame["contract"] != contract
        or frame["instrument_id"] != part.instrument
        or any(
            frame[k] != getattr(part.series, k)
            for k in ("channel", "source", "product", "license")
        )
        or date.fromisoformat(identity["expiration"]) < need.day
    ):
        raise Blocked("identity_conflict")
    if raw_root != need.symbol:
        return None
    ts, available = int(frame["exchange_ts"]), int(frame["first_available_ts"])
    if available < ts:
        raise Blocked("invalid")
    if need.option_kind == "oi":
        offset = ts - midnight(need.day)
        if (
            not 0 <= offset < DAY * MS
            or offset % MS
            or str(ts) != payload["publication_timestamp"]
            or payload["business_date"] != str(prior(need.day))
        ):
            raise Blocked("invalid")
        fields = dict(
            open_interest=str(U64Text(payload["open_interest"])),
            business_date=payload["business_date"],
            publication_ms=offset // MS,
        )
    else:
        if ts != part.session.closes:
            raise Blocked("invalid")
        fields = {"quoted": True}
    strike = int(contract.split(":")[2])
    return dict(
        expiry=identity["expiration"],
        strike=f"{strike // 1000}.{strike % 1000:03d}",
        right=identity["right"],
        event=ts,
        available_ns=available,
        record_id=need.option_kind,
        payload=fields,
    )


def read(sources, binding):
    need = binding.need
    history = sources.history
    aliases = [
        alias
        for alias, series in history.series.items()
        if series.channel == "option." + need.option_kind
        and all(
            getattr(series, key) == getattr(binding.series, key)
            for key in ("source", "product", "license", "basis", "version")
        )
    ]
    if not aliases:
        return None
    if len(aliases) != 1:
        raise Blocked("ambiguous_source")
    alias = aliases[0]
    group = ALIASES.get(need.symbol, need.symbol)
    _staged(sources, alias, need, group)
    # Older writers used SPXW, later ones group under SPX. Never return
    # neighbouring roots, even though they share one authenticated file.
    for name in dict.fromkeys((need.symbol, group)):
        (part,) = history.window(alias, name, need.day, need.day)
        if not history.published(part):
            continue
        history.ensure_copies(part)
        rows = []
        with history.lease(part) as (path, receipt):
            for raw in frames(path, receipt.rows):
                row = _row(document(raw), part, need)
                if row:
                    rows.append(row)
        if rows:
            if len({(r["expiry"], r["strike"], r["right"]) for r in rows}) != len(rows):
                raise Blocked("identity_conflict")
            return Evidence(
                dict(
                    asset="option",
                    status="collected",
                    observed=len(rows),
                    slices=1,
                    first_available_ns=max(r["available_ns"] for r in rows),
                ),
                rows,
            )
    return None
