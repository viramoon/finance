"""Rebuild missing staging receipts from pre-index, licensed History partitions.

Older stores use one-way partition names. An initial scan reads at most one
verified object at a time. Once checkpointed, recovery uses the index instead.
Never fabricate a tape connection, a quote, a complete day, or an old roster.
"""

from collections import Counter
from contextlib import ExitStack, closing
from datetime import datetime
from itertools import chain
import os
from pathlib import Path
import re
import sqlite3
from tempfile import TemporaryDirectory, TemporaryFile

from .history_archive import MAX_RECEIPT, Receipt
from .history_partitions import MINUTE, document, frames
from .history_storage import Drive, Mounted, digest, flush
from .ingest_auto import maintain
from .ingest_continuity import LEDGERS, schema
from .ingest_minutes import NY, closing_fd
from .ingest_universe import SYMBOL

CHANNELS = {
    "bars.1m": "minutes",
    "option.trade_quote": "tape",
    "option.1m": "tape",
    "option.chain": "snapshots",
    "option.oi": "snapshots",
}


def _receipts(volume, folder):
    pattern = re.compile(r"([0-9a-f]{2})/([0-9a-f]{64})\.json")
    if isinstance(volume, Mounted):
        for path in volume.root.glob("??/*.json"):
            if (
                pattern.fullmatch(path.relative_to(volume.root).as_posix())
                and volume.path(path.name) == path
            ):
                if path.lstat().st_size <= MAX_RECEIPT:
                    yield path.stem
    elif isinstance(volume, Drive):
        with TemporaryFile(dir=folder) as listing:
            volume._call(
                "lsf",
                volume.remote,
                "--recursive",
                "--max-depth",
                "2",
                "--files-only",
                "--include",
                "*.json",
                "--format",
                "ps",
                "--separator",
                "|",
                output=listing,
            )
            listing.seek(0)
            for line in listing:
                name, _, size = line.decode().rstrip().partition("|")
                match = pattern.fullmatch(name)
                if match and match[2].startswith(match[1]) and int(size) <= MAX_RECEIPT:
                    yield match[2]
    else:
        raise ValueError("unknown archive backend")


def _parts(history, selected, folder):
    primary, backup = history.volumes
    receipt, body = folder / "receipt", folder / "object"
    for key in _receipts(primary, folder):
        primary.fetch(key + ".json", receipt, MAX_RECEIPT)
        raw = receipt.read_bytes()
        # Macro heads and coverage batches share this folder and have
        # different schemas. They are handled by their own verifiers.
        if not raw[64:].startswith(b'\n{"available":'):
            continue
        item = Receipt.decode(raw, history.secret, key)
        if item.size > history.budget:
            raise ValueError("archive recovery needs a larger staging allowance")
        primary.fetch(item.object, body, item.size)
        if body.stat().st_size != item.size or digest(body) != item.sha256:
            raise ValueError("invalid archived object")
        with closing(frames(body, item.rows)) as source:
            first = document(next(source))
            if "instrument_id" not in first:
                continue
            for alias, series in selected.items():
                if any(
                    first.get(k) != getattr(series, k)
                    for k in ("source", "product", "channel", "license")
                ):
                    continue
                day = datetime.fromtimestamp(
                    int(first["exchange_ts"]) // 10**9, NY
                ).date()
                (part,) = history.window(alias, first["instrument_id"], day, day)
                if part.key != key:
                    continue
                if (
                    backup.checksum(key + ".json") != digest(receipt)
                    or backup.checksum(item.object) != item.sha256
                ):
                    raise ValueError("unverified legacy copies")
                yield part, item, chain([first], map(document, source))
                break
        body.unlink()


def _add(db, part, item, rows):
    day = str(part.session.day)
    symbol = part.instrument
    marker = item.key + ":" + item.sha256
    channel = part.series.channel
    if channel == "bars.1m":
        first = next(rows)
        name, _, venue = symbol.rpartition(".")
        if (
            part.series.basis != "split_adjusted"
            or not SYMBOL.fullmatch(name)
            or first["venue"] != venue
            or first["asset_kind"] not in ("stock", "etf")
            or item.rows != (part.session.closes - part.session.opens) // MINUTE
        ):
            raise ValueError("unexpected historical equity")
        db.execute(
            """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,updated_ns,archive)
              VALUES(?,?,?,?,'ibkr',?,?,'complete',?,?)""",
            (
                day,
                name,
                venue,
                first["asset_kind"],
                item.rows,
                item.rows,
                item.available,
                marker,
            ),
        )
    elif channel == "option.1m":
        db.execute("INSERT INTO minute_receipts VALUES(?,?,?)", (day, symbol, marker))
    elif channel == "option.trade_quote":
        missing = corrections = 0
        first_ms = last_ms = None
        for row in rows:
            payload = row["payload"]
            missing += int(payload.get("quote_status") == "missing")
            corrections += int(payload.get("correction") is True)
            last_ms = (
                int(row["exchange_ts"]) - part.session.opens + 570 * MINUTE
            ) // 10**6
            if first_ms is None:
                first_ms = last_ms
        db.execute("INSERT OR IGNORE INTO tape_days(day,sealed) VALUES(?,1)", (day,))
        db.execute(
            "INSERT INTO tape_series VALUES(?,?,?,?,?,?,?,?,NULL)",
            (day, symbol, item.rows, missing, corrections, first_ms, last_ms, marker),
        )
    else:
        field = "chain" if channel == "option.chain" else "oi"
        for root, count in Counter(r["contract"].split(":")[0] for r in rows).items():
            if not SYMBOL.fullmatch(root):
                raise ValueError("invalid legacy root")
            db.execute(
                "INSERT OR IGNORE INTO snapshots(day,root,state) VALUES(?,?,'pending')",
                (day, root),
            )
            if (
                db.execute(
                    f"""UPDATE snapshots SET {field}_count=?,{field}_ns=?,{field}_receipt=?
                      WHERE day=? AND root=? AND {field}_receipt IS NULL""",
                    (count, item.available, marker, day, root),
                ).rowcount
                != 1
            ):
                raise ValueError("ambiguous legacy root")


def recover_legacy(base, history, series, report):
    selected = {
        alias: grant
        for alias, grant in history.series.items()
        if (series.source, series.license, series.product)
        == (grant.source, grant.license, grant.product)
        and report.get(CHANNELS.get(grant.channel)) == "empty"
    }
    if not selected:
        return
    opened = {}
    with (
        TemporaryDirectory(dir=base) as temp,
        TemporaryDirectory(dir=history.root) as folder,
    ):
        stage = Path(temp)
        with ExitStack() as files:
            for part, item, rows in _parts(history, selected, Path(folder)):
                kind = CHANNELS[part.series.channel]
                if kind not in opened:
                    path = stage / LEDGERS[kind][0]
                    if kind == "minutes":
                        maintain(stage, series.license)
                    else:
                        path.touch(mode=0o600)
                    db = files.enter_context(closing(sqlite3.connect(path)))
                    db.executescript(schema(kind))
                    if kind == "tape":
                        db.execute(
                            "INSERT INTO tape_owner VALUES(1,1,?)", (series.license,)
                        )
                        db.execute(
                            "CREATE TEMP TABLE minute_receipts(day,symbol,id,PRIMARY KEY(day,symbol))"
                        )
                    if kind == "snapshots":
                        db.execute("INSERT INTO owner VALUES(1,?)", (series.license,))
                    opened[kind] = db
                _add(opened[kind], part, item, rows)
            for kind, db in opened.items():
                if kind == "tape":
                    db.execute("""UPDATE tape_series SET minute_archive=(SELECT id FROM minute_receipts
                       WHERE day=tape_series.day AND symbol=tape_series.symbol)""")
                if kind == "snapshots":
                    db.execute(
                        "UPDATE snapshots SET state='ready' WHERE oi_receipt IS NOT NULL"
                    )
                db.commit()
        if opened:
            with closing_fd(base):
                for kind in opened:
                    name = LEDGERS[kind][0]
                    with (stage / name).open("rb") as stream:
                        os.fsync(stream.fileno())
                    os.link(stage / name, base / name)
                    (stage / name).unlink()
                    report[kind] = "legacy"
                flush(base)
