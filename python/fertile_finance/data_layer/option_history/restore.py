"""Rehydrate licensed native evidence through the existing verified archive."""

import json
from pathlib import Path

from ..history_archive import History

from ..ingest_continuity import hydrate
from ..history_partitions import frames
from ..ingest_minutes import OPTIONS, ledger
from .analysis import dirty, rebuild
from .collect import insert_sql, read_live, record_stream, tape_coverage
from .rows import EmptyTrade, count, dump, live
from .store import ALIASES, MS, midnight, require_space, verify_tape


def _native(frame, d, root):
    payload = frame["payload"]
    start = midnight(d)
    ms = count(payload["ms_of_day"])
    when = start + ms * MS
    received = count(payload["received_ns"])
    if count(frame["exchange_ts"]) != when or count(frame["first_available_ts"]) != max(
        received, when
    ):
        raise ValueError("archive clock mismatch")
    q = None
    if payload["quote_status"] in ("paired", "incomplete"):
        at = count(payload["quote_ts"]) - start
        if at < 0 or at > ms * MS or at % MS:
            raise ValueError("invalid archived book clock")
        q = {**payload, "ms_of_day": at // MS}
    elif payload["quote_status"] != "missing":
        raise ValueError("invalid archived book")
    row = dict(
        payload=dump({**payload, "quote": q}),
        contract=frame["contract"],
        day=str(d),
        ms=ms,
        received_ns=received,
        seq=payload["sequence"],
        exchange=payload["exchange"],
        condition=payload["condition"],
    )
    return live(row, d, root)


def restore(db, cfg, base, archive, alias, d, root, stop):
    series = archive.series[alias]
    if (
        series.source,
        series.product,
        series.channel,
        series.basis,
        series.license,
    ) != ("thetadata", "options", "option.trade_quote", "native", cfg.license):
        raise ValueError("requires licensed native trade archive")
    symbol = ALIASES.get(root, root)
    day = str(d)
    hydrate(db, cfg, day, root)
    (part,) = archive.window(alias, symbol, d, d)
    lo, hi = cfg.bounds(d, root)
    marker = None
    metadata = None
    if (base / OPTIONS).exists():
        with ledger(base, OPTIONS) as tape:
            verify_tape(tape, cfg)
            row, conflicts, released = tape_coverage(tape, day, root, symbol)
            if row:
                marker = row["archive"]
                if marker:
                    metadata = (row, conflicts, released)
                elif row["trades"]:
                    raise ValueError("unverified local partition")
    # Obtain the pinned receipt before taking the research transaction. The
    # archive can re-fetch a cold partition from an authorized replica.
    require_space(base, cfg)
    with archive.lease(part) as (path, receipt), db:
        if marker is not None and marker != f"{receipt.key}:{receipt.sha256}":
            raise ValueError("wrong archive revision")
        db.execute("BEGIN IMMEDIATE")
        old = db.execute(
            "SELECT partition_key,digest FROM restored WHERE day=? AND root=?",
            (day, root),
        ).fetchone()
        if old and tuple(old) != (receipt.key, receipt.sha256):
            raise ValueError("archive revision changed")
        if metadata is None:
            if (
                not old
                and db.execute(
                    "SELECT 1 FROM pairs WHERE day=? AND root=? AND live IS NOT NULL LIMIT 1",
                    (day, root),
                ).fetchone()
            ):
                raise ValueError(
                    "cannot bind existing native records to foreign archive"
                )
            db.execute("DELETE FROM source_days WHERE day=? AND root=?", (day, root))
            db.execute("DELETE FROM stream_status WHERE day=? AND root=?", (day, root))
        else:
            record_stream(db, day, root, *metadata)
        sql = insert_sql("live")
        inserted = 0
        rejected = 0
        require_space(base, cfg)
        for i, raw in enumerate(frames(path, receipt.rows)):
            if stop.is_set():
                raise InterruptedError
            if i % 16384 == 0:
                require_space(base, cfg)
            frame = json.loads(raw)
            if frame["instrument_id"] != symbol or frame["license"] != cfg.license:
                raise ValueError("wrong archive series")
            data = frame["payload"]
            if data["root"] != root or not lo <= data["ms_of_day"] < hi:
                continue
            try:
                key, body = _native(frame, d, root)
            except EmptyTrade:
                rejected += 1
                continue
            n = db.execute(sql, (day, root, *key, dump(body))).rowcount
            if not n:
                previous = db.execute(
                    """SELECT live FROM pairs WHERE day=? AND root=? AND ms=?
                AND expiry=? AND strike=? AND right=? AND seq=? AND exchange=? AND condition=?""",
                    (day, root, *key),
                ).fetchone()[0]
                if json.loads(previous) != body:
                    raise ValueError("conflicting native archive")
            inserted += n
        if inserted:
            rebuild(db, cfg, day, root, lo, hi)
        db.execute(
            "INSERT OR REPLACE INTO restored VALUES(?,?,?,?,?)",
            (day, root, receipt.key, receipt.sha256, rejected),
        )
        dirty(db, day, root)
    return inserted


def reconcile(db, cfg, base, d, root, stop):
    """Follow local revisions first. Reconcile released prints under their own grant."""
    if (
        cfg.archive_config
        and (base / OPTIONS).exists()
        and not db.execute(
            "SELECT 1 FROM restored WHERE day=? AND root=?", (str(d), root)
        ).fetchone()
    ):
        with ledger(base, OPTIONS) as tape:
            verify_tape(tape, cfg)
            _, _, released = tape_coverage(tape, str(d), root, ALIASES.get(root, root))
        if released:
            archive = History(Path(cfg.archive_config))
            aliases = [
                name
                for name, series in archive.series.items()
                if series.channel == "option.trade_quote"
                and series.license == cfg.license
                and series.source == "thetadata"
            ]
            if len(aliases) == 1:
                return restore(db, cfg, base, archive, aliases[0], d, root, stop)
    return read_live(db, cfg, base, d, root)
