"""Initialize the reference ledger without fetching a cash directory."""

from datetime import date, datetime, timedelta
from hashlib import sha256
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from .history_partitions import canonical
from .ingest_minutes import MINUTES, NY, initialize, ledger
from .ingest_universe import refresh, roster


def download(path: Path):
    """Legacy offline directory replay hook. Never re-enable a Nasdaq download."""
    raise ValueError("automatic IBKR equity directories disabled")


def _references(base: Path, license_id: str):
    fresh = not os.path.lexists(base / MINUTES)
    if fresh:
        # The v1 handoff only partitions legacy cash rows. Reference dates
        # come from the separately approved reference_scope, never from this day.
        initialize(
            base,
            {},
            sha256(canonical({})).hexdigest(),
            datetime.now(NY).date() - timedelta(days=1),
            license_id,
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
    # A running serve-radar already holds the directory lock. A periodic
    # check must be read-only and must not attempt to take that lock.
    with ledger(base, MINUTES) as db:
        if (
            db.execute("SELECT ib_license FROM handoff WHERE id=1").fetchone()[0]
            != license_id
        ):
            raise ValueError("different broker grant")
    return {"initialized": fresh, "members": 0, "equities": "disabled"}


def maintain(base: Path, license_id: str, *, today: date | None = None):
    """One repeatable pass. A failure must leave the last good roster usable."""
    if today is None:
        return _references(base, license_id)
    # Dated v1 replay requires an injected offline directory reader.
    with TemporaryDirectory(dir=base) as temp:
        paths = [Path(temp) / name for name in ("nasdaqlisted.txt", "otherlisted.txt")]
        for path in paths:
            download(path)
        members, digest, stats = roster(None, *paths)
    produced = date.fromisoformat(str(stats["directory_day"]))
    if not today - timedelta(days=7) <= produced <= today + timedelta(days=1):
        raise ValueError("stale or future listings")
    fresh = not os.path.lexists(base / MINUTES)
    if fresh:
        # This is the existing planner's lower bound, not a claim about the
        # IPO date or the first bar available from IB. Plan in its usual batches.
        initialize(
            base,
            members,
            digest,
            date(2007, 1, 1),
            license_id,
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
    with ledger(base, MINUTES, write=True) as db:
        owner = db.execute("SELECT * FROM handoff WHERE id=1").fetchone()
        if owner["ib_license"] != license_id:
            raise ValueError("different broker grant")
        # Retain operator-confirmed identities when the venue and kind agree.
        current = db.execute(
            "SELECT symbol,venue,asset,con_id FROM listings WHERE until_day IS NULL AND con_id IS NOT NULL"
        )
        for symbol, venue, asset, con_id in current:
            entry = members.get(symbol)
            if entry and (entry.venue, entry.asset) == (venue, asset):
                members[symbol] = entry._replace(con_id=con_id)
        digest = sha256(canonical(members)).hexdigest()
        db.execute(
            "CREATE TABLE IF NOT EXISTS directory_versions(produced TEXT PRIMARY KEY,digest TEXT NOT NULL,effective TEXT NOT NULL)"
        )
        last = db.execute(
            "SELECT produced,digest FROM directory_versions ORDER BY produced DESC LIMIT 1"
        ).fetchone()
        if last and (
            last[0] > str(produced) or (last[0] == str(produced) and last[1] != digest)
        ):
            raise ValueError(
                "listing batch predates or contradicts an accepted version"
            )
        effective = date.fromisoformat(owner["roster_date"])
        if digest != owner["roster_digest"]:
            latest = db.execute("SELECT max(day) FROM jobs").fetchone()[0]
            effective = max(
                produced,
                date.fromisoformat(max(owner["planned_through"], latest or ""))
                + timedelta(days=1),
                effective + timedelta(days=1),
            )
            refresh(db, members, digest, effective)
        with db:
            db.execute(
                "INSERT OR IGNORE INTO directory_versions VALUES(?,?,?)",
                (str(produced), digest, str(effective)),
            )
        return {
            **stats,
            "initialized": fresh,
            "members": len(members),
            "effective": str(effective),
        }
