"""Invalidate only derived option amounts. Preserve prints, OI, corrections and receipts."""

from contextlib import closing
from datetime import date
from pathlib import Path
import sqlite3

from ...core.contract_spec import at_zone, fingerprint
from ..contract_catalog import ContractCatalog


def invalidate(db, generation, reason, root=None, start="0001-01-01", end="9999-12-31"):
    for table in ("reports", "cells", "pairs", "minutes", "contracts", "dirty"):
        db.execute(
            f"""INSERT OR IGNORE INTO amount_repairs
         SELECT DISTINCT day,root,?,?,NULL FROM {table} WHERE (? IS NULL OR root=?) AND day BETWEEN ? AND ?""",
            (generation, reason, root, root, start, end),
        )
    for day, symbol in db.execute(
        "SELECT day,root FROM amount_repairs WHERE generation=? AND completed_ns IS NULL",
        (generation,),
    ).fetchall():
        for table in ("reports", "cells", "minutes", "checks"):
            db.execute(f"DELETE FROM {table} WHERE day=? AND root=?", (day, symbol))
        db.execute(
            "UPDATE pairs SET unusual=0,cluster=NULL WHERE day=? AND root=?",
            (day, symbol),
        )
        db.execute("INSERT OR IGNORE INTO dirty VALUES(?,?)", (day, symbol))


def update(db, cfg, owner):
    if cfg.contract_catalog is None:
        return
    if owner == (cfg.license, cfg.legacy_version()):
        invalidate(db, fingerprint(owner), "legacy_root_multiplier")
        db.execute(
            "UPDATE option_owner SET settings=? WHERE id=1", (cfg.projection_version(),)
        )
    elif owner != (cfg.license, cfg.projection_version()):
        return
    path = Path(cfg.contract_catalog)
    prev = db.execute(
        "SELECT source,newest,count,version FROM amount_cursor WHERE id=1"
    ).fetchone()
    if not (
        cfg.contract_catalog
        and path.is_file()
        and path.resolve() == path.absolute()
        and not path.stat().st_mode & 0o077
    ):
        if prev or db.execute("SELECT 1 FROM amount_versions LIMIT 1").fetchone():
            invalidate(db, fingerprint(["missing", list(prev or ())]), "catalog_lost")
            db.execute("DELETE FROM amount_versions")
            db.execute("DELETE FROM amount_cursor")
        return
    info = path.stat()
    identity = fingerprint([info.st_dev, info.st_ino])
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    ) as source:
        source.execute("PRAGMA trusted_schema=OFF")
        source.execute("BEGIN")
        latest = source.execute(
            "SELECT rowid,version FROM contract_specs WHERE asset='option' ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        newest, version = latest or (0, "")
        if prev and (prev[0], prev[1], prev[3]) == (identity, newest, version):
            return
        count = source.execute(
            "SELECT count(*) FROM contract_specs WHERE asset='option'"
        ).fetchone()[0]
        incremental = (
            prev
            and prev[0] == identity
            and prev[1] < newest
            and prev[2] < count
            and (
                prev[1] == 0
                or source.execute(
                    "SELECT version FROM contract_specs WHERE rowid=?", (prev[1],)
                ).fetchone()
                == (prev[3],)
            )
        )
        cursor = prev[1] if incremental else 0
        if not incremental and prev:
            invalidate(
                db, fingerprint(["replace", list(prev), identity]), "catalog_lost"
            )
            db.execute("DELETE FROM amount_versions")
        # The terms catalog is append-only. Never rescan every contract body at every heartbeat.
        existing = bool(
            db.execute(
                "SELECT 1 FROM reports UNION ALL SELECT 1 FROM pairs LIMIT 1"
            ).fetchone()
        )
        for rev, body in source.execute(
            "SELECT version,body FROM contract_specs WHERE asset='option' AND rowid>? ORDER BY rowid",
            (cursor,),
        ):
            if not db.execute(
                "INSERT OR IGNORE INTO amount_versions VALUES(?)", (rev,)
            ).rowcount:
                continue
            spec = ContractCatalog._checked((rev, body))
            if not existing:
                continue
            start = at_zone(max(spec.available_ns, spec.valid_from), spec.zone).date()
            if start <= date.fromisoformat(spec.expiration):
                invalidate(
                    db,
                    rev,
                    "revised_terms",
                    spec.trading_class,
                    str(start),
                    spec.expiration,
                )
        db.execute(
            "INSERT OR REPLACE INTO amount_cursor VALUES(1,?,?,?,?)",
            (identity, newest, count, version),
        )
