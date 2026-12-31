"""Finite IB reference interest. Only the radar writer can seed and lease jobs."""

from contextlib import closing
from datetime import date, datetime
import json
from pathlib import Path
import sqlite3

from ..core.contract_spec import fingerprint
from ..core.market_identity import Asset, Blocked, reference
from ..core.market_policy import POLICY_ID
from .contract_catalog import ContractCatalog
from .ingest_minutes import (
    MINUTES,
    NY,
    ROOT,
    ledger,
    outside_lifecycle,
    reference_session,
)
from .demand_storage import Demand, has_table, ib_status, listing as static_listing

MS = 1_000_000
SECOND = 1_000_000_000


def _contract(base: Path, day: date, symbol: str, license_id: str, now_ns: int):
    """The current generation includes approved identities outside the 100 active slots."""
    path = base / "contracts.sqlite"
    if not path.exists() and not path.is_symlink():
        return None
    if (
        not path.is_file()
        or path.resolve() != path.absolute()
        or path.stat().st_nlink != 1
        or path.stat().st_mode & 0o077
    ):
        raise Blocked("catalog_missing")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        if not has_table(db, "owner_history"):
            raise Blocked("unconfigured")
        head = db.execute(
            """SELECT generation,body FROM market_head JOIN market_outbox USING(generation)
            WHERE length(body)<=1048576"""
        ).fetchone()
        if not head:
            raise Blocked("permission")
        plan = json.loads(head[1])
        if (
            fingerprint(plan) != head[0]
            or plan["schema"] != "reference-owner.v1"
            or plan["policy"] != POLICY_ID
            or not plan["asof"]
            <= now_ns
            < plan["expires"]
            <= plan["asof"] + 300 * SECOND
        ):
            raise Blocked("permission")
        rows = db.execute(
            """SELECT h.identity,h.version,h.source_id,c.body,r.payload
               FROM owner_history h JOIN contract_specs c USING(version)
               JOIN history_ranges r ON r.identity=h.identity AND r.version=h.version
                 AND r.symbol=h.name AND r.start=h.first AND r.end=h.last AND r.deadline=h.expires
               WHERE h.generation=? AND h.name=? AND h.first<=? AND h.last>=?
                 AND h.expires>? AND c.source='ibkr' AND c.identity=h.identity
                 AND c.source_id=h.source_id LIMIT 2""",
            (head[0], symbol, str(day), str(day), now_ns),
        ).fetchall()
    if not rows:
        raise Blocked("permission")
    if len(rows) != 1:
        raise Blocked("identity_conflict")
    uid, version, source_id, body, payload = rows[0]
    spec = ContractCatalog._checked((version, body))
    tag = json.loads(payload)
    if (
        spec.contract_id != uid
        or spec.source_id != source_id
        or spec.source != "ibkr"
        or spec.asset != reference(symbol)
        or spec.name != symbol
        or spec.available_ns > now_ns
        or tag["scope"] != license_id
        or tag["identity"] != uid
        or tag["product"] != "ibkr.minutes"
        or tag["data_type"] != "TRADES"
        or tag["granularity"] != "1m"
    ):
        raise Blocked("identity_conflict")
    return spec


def listing(base: Path, day: date, symbol: str, license_id: str, now_ns: int):
    if not reference(symbol):
        raise Blocked("contract")
    if not (base / MINUTES).is_file():
        raise Blocked("catalog_missing")
    with ledger(base, MINUTES) as db:
        if not db.execute(
            "SELECT 1 FROM handoff WHERE id=1 AND ib_license=?", (license_id,)
        ).fetchone():
            raise Blocked("permission")
        spec = _contract(base, day, symbol, license_id, now_ns)
        if spec is not None:
            return spec.venue, spec.asset, int(spec.source_id), spec.version
        venue, kind, con_id = static_listing(db, day, symbol, license_id)
    return venue, kind, con_id, Asset(kind, symbol, venue).id


def queue(
    base: Path,
    license_id: str,
    demand: Demand,
    day: date,
    symbol: str,
    now_ns: int,
    expires_ns: int,
    *,
    definition: str | None = None,
):
    if expires_ns // MS <= now_ns // MS:
        raise Blocked("expired")
    if outside_lifecycle(symbol, datetime.fromtimestamp(now_ns // SECOND, NY).date()):
        raise Blocked("outside_lifecycle")
    if reference_session(day, symbol).closes > now_ns:
        raise Blocked("as_of")
    venue, kind, con_id, version = listing(base, day, symbol, license_id, now_ns)
    if definition is not None and definition != version:
        raise Blocked("identity_conflict")
    key = str(day), symbol
    with ledger(base, MINUTES, write=True) as db, db:
        if not has_table(db, "reference_terms"):
            db.executescript((ROOT / "sql/market-minutes.sql").read_text())
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            """DELETE FROM task_demands WHERE (day,symbol,task_sha256) IN
            (SELECT day,symbol,task_sha256 FROM reference_terms WHERE expires_ms<=?)""",
            (now_ns // MS,),
        )
        row = db.execute("SELECT * FROM jobs WHERE day=? AND symbol=?", key).fetchone()
        if row and (
            row["asset"] != kind
            or row["venue"] != venue
            or con_id
            and row["con_id"]
            and row["con_id"] != con_id
        ):
            raise Blocked("contract")
        if ib_status(row):
            return
        if (
            has_table(db, "early_denials")
            and db.execute(
                """SELECT 1 FROM early_denials WHERE day=? AND symbol=? AND venue=?
               AND (? IS NULL OR con_id=?)""",
                (*key, venue, con_id, con_id),
            ).fetchone()
        ):
            raise Blocked("not_entitled")
        db.execute(
            """INSERT INTO task_demands VALUES(?,?,?,?,?)
            ON CONFLICT(day,symbol,task_sha256) DO UPDATE SET priority=excluded.priority""",
            (*key, demand.task, demand.priority, demand.created_ms),
        )
        db.execute(
            "INSERT OR REPLACE INTO reference_terms VALUES(?,?,?,?,?,?)",
            (*key, demand.task, version, con_id, expires_ns // MS),
        )


def release(base: Path, task: str):
    if not (base / MINUTES).is_file():
        return
    with ledger(base, MINUTES, write=True) as db, db:
        if has_table(db, "task_demands"):
            db.execute("DELETE FROM task_demands WHERE task_sha256=?", (task,))


def read(sources, need, now_ns: int, definition: str):
    """Require matching broker identity even for an already archived snapshot."""
    _, series = sources.grant(need)
    venue, kind, con_id, version = listing(
        sources.base, need.day, need.symbol, series.license, now_ns
    )
    if version != definition:
        raise Blocked("identity_conflict")
    evidence = sources.resolve(need, None, now_ns)
    if evidence is not None and (
        evidence.metadata["venue"] != venue
        or evidence.metadata["asset"] != kind
        or con_id
        and evidence.metadata["con_id"] != con_id
    ):
        raise Blocked("identity_conflict")
    return evidence


def identities(base: Path, day: date, as_of_ns: int) -> set[str]:
    """Enumerate approved reference names, including those waiting for a slot."""
    from time import time_ns

    if not (base / MINUTES).is_file():
        return set()
    path = base / "contracts.sqlite"
    with ledger(base, MINUTES) as db:
        scope = db.execute("SELECT ib_license FROM handoff WHERE id=1").fetchone()[0]
        if path.exists() and not path.is_symlink():
            with closing(
                sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
            ) as catalog:
                catalog.execute("PRAGMA trusted_schema=OFF")
                if not has_table(catalog, "owner_history"):
                    return set()
                names = catalog.execute(
                    """SELECT DISTINCT h.name FROM owner_history h
                       JOIN market_head USING(generation) JOIN contract_specs c USING(version)
                       WHERE c.available<=? AND h.first<=? AND h.last>=?""",
                    (as_of_ns, str(day), str(day)),
                ).fetchall()
        elif has_table(db, "reference_scope"):
            names = db.execute(
                "SELECT symbol FROM reference_scope WHERE since<=?", (str(day),)
            ).fetchall()
        else:
            return set()
    now = time_ns()
    result = set()
    for (symbol,) in names:
        try:
            venue, kind, _, _ = listing(base, day, symbol, scope, now)
            result.add(Asset(kind, symbol, venue).id)
        except Blocked:
            continue
    return result
