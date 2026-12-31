"""Incremental, license-bound snapshots of the market ledgers, never service state.

The existing trade/chain/bar publishers remain authoritative for their formats.
Here we retain the roster, their receipts, queue progress and the additional
observations (e.g. VX, sparse minutes and historical trade/NBBO variants).
"""

from base64 import b64decode, b64encode
from contextlib import closing, contextmanager
from datetime import date, datetime
from hashlib import file_digest
import os
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory, TemporaryFile
from time import time_ns

from .history_partitions import canonical, document, frames, hot_since
from .history_archive import History, MAX_PARTITION, _locked
from .history_storage import external, flush
from .ingest_index import Index
from .history_partitions import MAX_FRAME, Partition
from .ingest_minutes import (
    MINUTES,
    OPTIONS,
    NY,
    ROOT,
    closing_fd,
    reference_session,
    session_for,
)
from .ingest_snapshots import NAME as DAILY, SCHEMA as DAILY_SQL
from .option_history.store import NAME as STUDY, SCHEMA as STUDY_SQL

# All column names come from the versioned SQL in this installation. Never run
# remote SQL or serialize a new table/column discovered in a local database.
LEDGERS = {
    "minutes": (MINUTES, "handoff", "ib_license", "jobs", "symbol"),
    "tape": (OPTIONS, "tape_owner", "license", "tape_series", "symbol"),
    "snapshots": (DAILY, "owner", "license", "snapshots", "root"),
    "study": (STUDY, "option_owner", "license", "work", "root"),
}
RAW = (
    "pairs",
    "greeks",
    "quoted_contracts",
    "contracts",
    "option_bars",
    "minutes",
    "cells",
    "checks",
    "rejected_history",
    "revisions",
    "source_days",
    "restored",
    "stream_status",
)
CATALOG_SQL = """CREATE TABLE IF NOT EXISTS directory_versions(
    produced TEXT PRIMARY KEY,digest TEXT NOT NULL,effective TEXT NOT NULL);"""
DATASETS = {"ibkr": ("minutes",), "thetadata": ("tape", "snapshots", "study")}


def schema(kind):
    if kind == "minutes":
        return (ROOT / "sql/market-minutes.sql").read_text() + CATALOG_SQL
    if kind == "tape":
        return (ROOT / "sql/market-options.sql").read_text()
    return DAILY_SQL if kind == "snapshots" else STUDY_SQL.read_text()


def columns(kind):
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(schema(kind))
        return {
            table: ",".join(r[1] for r in db.execute(f"PRAGMA table_info({table})"))
            for (table,) in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }


def _values(row):
    return [
        {"binary": b64encode(x).decode("ascii")} if isinstance(x, bytes) else x
        for x in row
    ]


def _decode(row):
    return [
        b64decode(x["binary"], validate=True) if isinstance(x, dict) else x for x in row
    ]


@contextmanager
def _open(base, index, write=False):
    name, table, field, _, _ = LEDGERS[index.kind]
    path = external(base / name)
    info = path.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
    ):
        raise ValueError("invalid market ledger")
    with closing(
        sqlite3.connect(
            f"{path.as_uri()}?mode={'rw' if write else 'ro'}", uri=True, timeout=5
        )
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        row = db.execute(f"SELECT {field} FROM {table} WHERE id=1").fetchone()
        if not row or row[0] != index.series.license:
            raise ValueError("incompatible history grant")
        yield db


def _watch(db, kind, *, recovered=False):
    """Coalesce writes without scanning historical rows on every network pass."""
    if db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='coverage_pending'"
    ).fetchone():
        return
    _, _, _, table, col = LEDGERS[kind]
    # A never-attempted IB job can be reproduced from its dated membership.
    where = {
        "minutes": "source='ibkr' AND (tries>0 OR state!='waiting' OR bars IS NOT NULL OR archive IS NOT NULL)",
        "tape": "archive IS NOT NULL",
        "snapshots": "chain_receipt IS NOT NULL OR oi_receipt IS NOT NULL",
        "study": "1",
    }[kind]
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE coverage_pending(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, day TEXT, symbol TEXT, revision INTEGER DEFAULT 1, captured_ns INTEGER,
            UNIQUE(day,symbol))""")
        if not recovered:
            db.execute(
                f"INSERT OR IGNORE INTO coverage_pending(day,symbol) SELECT day,{col} FROM {table} WHERE {where}"
            )
        watches = [(table, col)]
        if kind == "study":
            watches.append(("reports", "root"))
            if not recovered:
                db.execute(
                    "INSERT OR IGNORE INTO coverage_pending(day,symbol) SELECT day,root FROM reports"
                )
        for relation, key in watches:
            for op in ("INSERT", "UPDATE"):
                if kind == "tape" and op == "INSERT":
                    continue
                when = ""
                if kind == "minutes":
                    when = "WHEN NEW.source='ibkr' AND (NEW.tries>0 OR NEW.state!='waiting' OR NEW.bars IS NOT NULL OR NEW.archive IS NOT NULL)"
                if kind == "tape":
                    when = "WHEN NEW.archive IS NOT NULL"
                if kind == "snapshots":
                    when = "WHEN NEW.chain_receipt IS NOT NULL OR NEW.oi_receipt IS NOT NULL"
                db.execute(f"""CREATE TRIGGER coverage_{relation}_{op} AFTER {op} ON {relation}
                    {when} BEGIN
                    INSERT INTO coverage_pending(day,symbol) VALUES(NEW.day,NEW.{key})
                    ON CONFLICT(day,symbol) DO UPDATE SET revision=revision+1,captured_ns=NULL;
                    END""")


def _owner(db, index, fields):
    kind = index.kind
    table = LEDGERS[kind][1]
    tables = [table]
    if kind == "minutes":
        tables.append("listings")
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='directory_versions'"
        ).fetchone():
            tables.append("directory_versions")
    data = {
        t: [_values(r) for r in db.execute(f"SELECT {fields[t]} FROM {t}")]
        for t in tables
    }
    if kind == "minutes":
        # Pending dates are regenerated through the existing INSERT OR IGNORE
        # planner, which must not skip days that had no completed jobs yet.
        handoff = data[table][0]
        handoff[6] = handoff[5]
        if handoff[2] is not None:
            # The vendor's seed is a separate grant. Do not export its contents.
            handoff[11] = "{}"
    return data


def _row(db, kind, fields, day, symbol, out, budget, captured) -> dict | None:
    _, _, _, table, col = LEDGERS[kind]
    args = (day, symbol)
    rows = [
        _values(row)
        for row in db.execute(
            f"SELECT {fields[table]} FROM {table} WHERE day=? AND {col}=?", args
        )
    ]
    if not rows:
        return None
    meta = {table: rows}

    def emit(name, values):
        raw = (
            canonical(
                dict(
                    table=name,
                    day=day,
                    symbol=symbol,
                    values=values,
                    captured_ns=str(captured),
                )
            )
            + b"\n"
        )
        if len(raw) > MAX_FRAME or out.tell() + len(raw) > budget:
            raise ValueError("study evidence exceeds local staging allowance")
        out.write(raw)

    if kind == "minutes":
        row = rows[0]
        if row[5] != "ibkr":
            raise ValueError("unlicensed minute source")
        if row[14] is not None and row[15] is None:
            # Let the standard F1 publisher own complete and settled-sparse equity partitions.
            if (
                row[8] == "complete"
                or (
                    row[8] == "sparse"
                    and row[9] in ("settled_sparse", "no_trade_confirmed")
                )
            ) and row[3] in ("stock", "etf"):
                return None
            emit("jobs", row.copy())
        row[14] = None
    elif kind == "tape":
        if not rows[0][7]:
            return None
        meta["tape_days"] = [
            _values(r)
            for r in db.execute(
                f"SELECT {fields['tape_days']} FROM tape_days WHERE day=? AND sealed=1 AND active=0",
                (day,),
            )
        ]
        if not meta["tape_days"]:
            return None
    elif kind == "snapshots":
        row = rows[0]
        if not row[9] or (row[5] is not None and not row[10]):
            return None
        row[2] = row[5] = None
    else:
        if cold(db, day, symbol):
            return None
        if db.execute("SELECT 1 FROM dirty WHERE day=? AND root=?", args).fetchone():
            return None
        meta["reports"] = [
            _values(r)
            for r in db.execute(
                "SELECT day,root,body FROM reports WHERE day=? AND root=?", args
            )
        ]
        for name in RAW:
            if (
                name == "quoted_contracts"
                and not db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='quoted_contracts'"
                ).fetchone()
            ):
                continue  # A pre-upgrade study database has no directory membership.
            for item in db.execute(
                f"SELECT {fields[name]} FROM {name} WHERE day=? AND root=?", args
            ):
                emit(name, _values(item))
    return dict(day=day, symbol=symbol, meta=meta)


def partition(index, record):
    day = date.fromisoformat(record["day"])
    if index.kind == "minutes":
        job = record["meta"]["jobs"][0]
        if job[3] == "future" and job[6] > 390:
            return Partition(
                index.series, record["shard"], reference_session(day, record["symbol"])
            )
    (part,) = index.history.window(index.alias, record["shard"], day, day)
    return part


def read(index, day, symbol, *, hold=0, record=None):
    """Read the exact as-recorded study rows using one hot cache lease."""
    if record is None:
        record = index.find(day, symbol)
    if record is None or record["day"] != str(day) or record["symbol"] != symbol:
        raise ValueError("missing coverage")
    if "shard" in record:
        part = partition(index, record)
        with index.history.lease(part, hold=hold) as (path, receipt):
            if receipt.sha256 != record["digest"]:
                raise ValueError("mismatched research partition")
            for raw in frames(path, receipt.rows):
                row = document(raw)
                if row["day"] != str(day) or row["symbol"] != symbol:
                    raise ValueError("mismatched research row")
                yield row
    for table, rows in record["meta"].items():
        for values in rows:
            yield dict(table=table, day=str(day), symbol=symbol, values=values)


def checkpoint(
    base,
    index: Index,
    limit=128,
    *,
    release=False,
    target: tuple[date, str] | None = None,
):
    # The normal publisher and an on-demand snapshot must not append the same
    # revision out of order. Never hold the option writer's lock across Drive.
    with _locked(index.path.with_suffix(".checkpoint.lock"), blocking=target is None):
        return _checkpoint(base, index, limit, release, target)


def _checkpoint(
    base, index: Index, limit: int, release: bool, target: tuple[date, str] | None
):
    """Release each SQLite read snapshot before a potentially slow Drive call."""
    if not 1 <= limit <= 10000:
        raise ValueError("invalid batch size")
    kind = index.kind
    fields = columns(kind)
    changes, done = [], []
    cutoff = hot_since(index.series.hot_sessions, time_ns())
    with _open(base, index, write=True) as db:
        if not index.position()[0]:
            # A cache is replaceable. Read the existing owner before attempting
            # to publish anything under the same license on a replacement disk.
            index.sync(repair=True)
        with db:
            db.execute("BEGIN")
            owner = _owner(db, index, fields)
        old = index.position()[2]
        if old and kind == "minutes" and old["handoff"][0][4] != owner["handoff"][0][4]:
            raise ValueError("different history handoff")
        if old and kind == "study" and old["option_owner"] != owner["option_owner"]:
            prior = old["option_owner"]
            new = owner["option_owner"]
            if not (
                len(prior) == len(new) == 1
                and prior[0][:3] == new[0][:3]
                and canonical(["terms.v2", prior[0][3]]).decode() == new[0][3]
            ):
                raise ValueError("different study settings")
        _watch(db, kind)
        if target is None:
            pending = db.execute(
                """SELECT seq,day,symbol,revision FROM coverage_pending
                      WHERE day<? ORDER BY seq LIMIT ?""",
                (str(datetime.now(NY).date()), limit),
            ).fetchall()
        else:
            if (
                release
                or kind not in ("minutes", "study")
                or (
                    reference_session(*target)
                    if kind == "minutes"
                    else session_for(target[0])
                ).closes
                > time_ns()
            ):
                raise ValueError("expected retained, closed history")
            pending = db.execute(
                """SELECT seq,day,symbol,revision FROM coverage_pending
                WHERE day=? AND symbol=?""",
                (str(target[0]), target[1]),
            ).fetchall()
        for seq, day, symbol, revision in pending:
            with TemporaryFile(dir=index.history.root) as out:
                with db:
                    # Make the capture timestamp durable for this revision.
                    # Retries after publishing only one copy reuse the same key.
                    timestamp = db.execute(
                        """UPDATE coverage_pending SET captured_ns=coalesce(captured_ns,?)
                             WHERE seq=? AND revision=? RETURNING captured_ns""",
                        (time_ns(), seq, revision),
                    ).fetchone()
                if not timestamp:
                    continue
                with db:
                    db.execute("BEGIN")
                    if not db.execute(
                        "SELECT 1 FROM coverage_pending WHERE seq=? AND revision=?",
                        (seq, revision),
                    ).fetchone():
                        continue
                    if kind == "study" and cold(db, day, symbol):
                        done.append((seq, revision))
                        continue
                    record = _row(
                        db,
                        kind,
                        fields,
                        day,
                        symbol,
                        out,
                        min(index.history.budget, MAX_PARTITION),
                        timestamp[0],
                    )
                if not record:
                    # Rotate unavailable inputs so an incompletely archived day
                    # cannot starve independent records behind it.
                    with db:
                        db.execute(
                            """UPDATE coverage_pending SET seq=(SELECT max(seq)+1 FROM coverage_pending)
                                    WHERE seq=? AND revision=?""",
                            (seq, revision),
                        )
                    continue
                if kind == "minutes" and record["meta"]["jobs"][0][3] in (
                    "index",
                    "future",
                ):
                    marker = record["meta"]["jobs"][0][15]
                    if marker is not None:
                        prior = index.find(day, symbol)
                        if (
                            not prior
                            or "shard" not in prior
                            or marker
                            != partition(index, prior).key + ":" + prior["digest"]
                        ):
                            raise ValueError("unverified reference history")
                        done.append((seq, revision))
                        continue
                if out.tell():
                    out.seek(0)
                    record["shard"] = (
                        symbol + ".R" + file_digest(out, "sha256").hexdigest().upper()
                    )
                    out.seek(0)
                    receipt = index.history.publish(partition(index, record), out)
                    record["digest"] = receipt.sha256
                changes.append(record)
                done.append((seq, revision))
        index.sync(owner=owner, changes=changes, repair=True)
        with db:
            db.executemany(
                "DELETE FROM coverage_pending WHERE seq=? AND revision=?", done
            )
        if release and kind == "minutes":
            _release_references(db, index, cutoff, limit)
        if release and kind == "study":
            retry_cold(db, index, cutoff, limit)
    return len(done)


def _release_references(db, index, cutoff, limit):
    """Keep partial pages writable. Release only immutable closed references."""
    rows = db.execute(
        """SELECT day,symbol FROM (
             SELECT day,symbol FROM jobs INDEXED BY staged_minutes
             WHERE source='ibkr' AND state='complete' AND bars IS NOT NULL
             AND asset IN ('index','future') AND day<? AND archive IS NULL
             AND NOT EXISTS (SELECT 1 FROM coverage_pending p
               WHERE p.day=jobs.day AND p.symbol=jobs.symbol)
             UNION ALL
             SELECT day,symbol FROM jobs
             WHERE source='ibkr' AND state='sparse'
             AND cause IN ('settled_sparse','no_trade_confirmed') AND bars IS NOT NULL
             AND asset IN ('index','future') AND day<? AND archive IS NULL
             AND NOT EXISTS (SELECT 1 FROM coverage_pending p
               WHERE p.day=jobs.day AND p.symbol=jobs.symbol)
           ) ORDER BY day,symbol LIMIT ?""",
        (cutoff, cutoff, limit),
    ).fetchall()
    for day, symbol in rows:
        record = index.find(day, symbol)
        if not record or "shard" not in record:
            continue
        part = partition(index, record)
        marker = part.key + ":" + record["digest"]
        index.history.verify_copies(part, marker)
        with db:
            db.execute(
                """UPDATE jobs SET archive=?,bars=NULL
                 WHERE day=? AND symbol=? AND archive IS NULL
                 AND (state='complete' OR (state='sparse' AND cause IN ('settled_sparse','no_trade_confirmed')))
                 AND NOT EXISTS (SELECT 1 FROM coverage_pending p
                    WHERE p.day=jobs.day AND p.symbol=jobs.symbol)""",
                (marker, day, symbol),
            )


def _insert(db, fields, name, rows):
    columns = fields[name]
    params = ",".join("?" for _ in columns.split(","))

    def values():
        for row in rows:
            values = _decode(row)
            if name == "pairs":
                values[0] = None  # local row ids are not event identities
            yield values

    db.executemany(
        f"INSERT OR IGNORE INTO {name}({columns}) VALUES({params})", values()
    )


def resume(base: Path, index: Index):
    """Rebuild only an absent ledger. An existing writer always keeps its work."""
    kind = index.kind
    file, _, _, _, _ = LEDGERS[kind]
    target = external(base / file)
    if os.path.lexists(target):
        with _open(base, index) as db:
            if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
                raise ValueError("damaged market ledger")
        return "local"
    if not index.sync(repair=True):
        return "empty"
    fields = columns(kind)
    owner = index.position()[2]
    with closing_fd(base), TemporaryDirectory(dir=base) as stage:
        path = Path(stage) / file
        path.touch(mode=0o600)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("PRAGMA trusted_schema=OFF")
            db.executescript(schema(kind))
            for table, rows in owner.items():
                _insert(db, fields, table, rows)
            for record in index.records():
                meta = record["meta"]
                if kind == "minutes" and "shard" in record:
                    job = meta["jobs"][0]
                    if job[8] == "complete" or (
                        job[8] == "sparse"
                        and job[9] in ("settled_sparse", "no_trade_confirmed")
                    ):
                        job[15] = partition(index, record).key + ":" + record["digest"]
                    else:
                        # A partial page is still writable and must be merged,
                        # never turned into a false complete historical bar.
                        job[14] = next(read(index, *job[:2]))["values"][14]
                if kind == "study" and "shard" in record:
                    if any(
                        row[5] not in ("done", "empty", "expired", "split")
                        for row in meta["work"]
                    ):
                        for item in read(index, record["day"], record["symbol"]):
                            if item["table"] in RAW:
                                _insert(db, fields, item["table"], [item["values"]])
                    else:
                        _mark(db, record)
                for name, rows in meta.items():
                    _insert(db, fields, name, rows)
            if kind == "study":
                db.execute(
                    "UPDATE bar_sequence SET seq=coalesce((SELECT max(batch) FROM option_bars),0)"
                )
            db.commit()
            _watch(db, kind, recovered=True)
        with path.open("rb") as f:
            os.fsync(f.fileno())
        os.link(path, target)
        path.unlink()
        flush(base)
    return "restored"


def cold(db, day, root):
    return (
        db.execute("SELECT 1 FROM sqlite_master WHERE name='cold_study'").fetchone()
        and db.execute(
            "SELECT digest FROM cold_study WHERE day=? AND root=?", (day, root)
        ).fetchone()
    )


def _mark(db, record):
    db.execute("""CREATE TABLE IF NOT EXISTS cold_study(
        day TEXT,root TEXT,digest TEXT,PRIMARY KEY(day,root))""")
    db.execute(
        "INSERT INTO cold_study VALUES(?,?,?)",
        (record["day"], record["symbol"], record["digest"]),
    )


def _release(db, index, record):
    # Only terminal historical work is releasable. Reports, daily OI, derived
    # summaries and the local queue remain accessible while the raw data is cold.
    args = (record["day"], record["symbol"])
    if (
        cold(db, *args)
        or not record.get("shard")
        or not all(
            r[5] in ("done", "empty", "expired", "split")
            for r in record["meta"]["work"]
        )
    ):
        return
    part = partition(index, record)
    index.history.verify_copies(part, part.key + ":" + record["digest"])
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute(
            "SELECT 1 FROM coverage_pending WHERE day=? AND symbol=?", args
        ).fetchone():
            return
        if db.execute("SELECT 1 FROM dirty WHERE day=? AND root=?", args).fetchone():
            return
        # No concurrent read transaction can lose rows from its SQLite snapshot.
        for table in ("pairs", "option_bars", "greeks", "quoted_contracts"):
            if (
                table == "quoted_contracts"
                and not db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='quoted_contracts'"
                ).fetchone()
            ):
                continue
            db.execute(f"DELETE FROM {table} WHERE day=? AND root=?", args)
        _mark(db, record)


def retry_cold(db, index, cutoff, limit):
    # Walk the local, authenticated index in order. Never delete a remote object.
    for day, root in db.execute(
        """SELECT DISTINCT day,root FROM work
      WHERE day<? AND root!='*' AND NOT EXISTS(
        SELECT 1 FROM work w WHERE w.day=work.day AND w.root=work.root
        AND w.state NOT IN ('done','empty','expired','split'))
      AND NOT EXISTS(
        SELECT 1 FROM coverage_pending p WHERE p.day=work.day AND p.symbol=work.root)
      AND EXISTS(SELECT 1 FROM pairs p WHERE p.day=work.day AND p.root=work.root
        UNION ALL SELECT 1 FROM option_bars b WHERE b.day=work.day AND b.root=work.root
        UNION ALL SELECT 1 FROM greeks g WHERE g.day=work.day AND g.root=work.root)
      LIMIT ?""",
        (cutoff, limit),
    ).fetchall():
        record = index.find(day, root)
        if record:
            _release(db, index, record)


def hydrate(db, cfg, day, root):
    """Reopen cold input before a new job or revision touches this root."""
    marker = cold(db, day, root)
    if not marker:
        return
    if not cfg.archive_config:
        raise ValueError("missing study history configuration")
    history = History(Path(cfg.archive_config))
    (alias,) = [
        name
        for name, s in history.series.items()
        if s.channel == "ingest.rows"
        and s.source == "thetadata"
        and s.license == cfg.license
    ]
    index = Index(history, alias, "study")
    record = index.find(day, root)
    if not record or record.get("digest") != marker[0]:
        raise ValueError("wrong study receipt")
    fields = columns("study")
    with db:
        for item in read(index, day, root):
            if item["table"] in RAW:
                _insert(db, fields, item["table"], [item["values"]])
        db.execute(
            """UPDATE bar_sequence SET seq=max(seq,coalesce(
            (SELECT max(batch) FROM option_bars WHERE day=? AND root=?),0))""",
            (day, root),
        )
        if (
            db.execute(
                "DELETE FROM cold_study WHERE day=? AND root=? AND digest=?",
                (day, root, marker[0]),
            ).rowcount
            != 1
        ):
            raise ValueError("study changed during recovery")
