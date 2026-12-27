"""Synthetic v1 archive fixtures. No external command, connection or live reader."""

from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from fertile_finance.core.epoch import EPOCH
from fertile_finance.data_layer.historical_equity import (
    EQUITY_INSTRUMENTS,
    equity_sessions,
)
from fertile_finance.data_layer.historical_pull import (
    IBKR_MINUTE_PRECISION,
    NS_PER_DAY,
    NS_PER_MINUTE,
    NS_PER_SECOND,
    IbkrMinute,
    ceil_slot,
)
from fertile_finance.data_layer.history_partitions import canonical
from fertile_finance.data_layer.ingest_minutes import MINUTES, initialize, ledger
from fertile_finance.data_layer.ingest_universe import refresh, roster


class MinuteReplay:
    name = IbkrMinute.name
    spec = IbkrMinute.spec
    catalog_metadata = IbkrMinute.catalog_metadata
    window_ns = NS_PER_DAY

    def __init__(self, binary, root, *, run):
        self.binary = binary
        self.root = root
        self.run = run

    def instrument(self, symbol):
        return EQUITY_INSTRUMENTS[symbol]

    def expected(self, start, end):
        first = EPOCH + timedelta(days=start // NS_PER_DAY)
        last = EPOCH + timedelta(days=end // NS_PER_DAY)
        for _session, opens, closes in equity_sessions(first, last):
            first_close = max(opens + NS_PER_MINUTE, ceil_slot(start, NS_PER_MINUTE))
            yield from range(first_close, min(end, closes) + 1, NS_PER_MINUTE)

    def backfill(self, symbol, start, end):
        command = [
            self.binary,
            "historical-minute",
            "--allow-download",
            symbol,
            str((start - NS_PER_MINUTE) // NS_PER_SECOND),
            str(end // NS_PER_SECOND),
        ]
        env = {"FERTILE_DATA_ROOT": str(self.root)}
        result = self.run(
            command,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            check=True,
        )
        payload = json.loads(result.stdout)
        if (
            not isinstance(payload, dict)
            or payload.get("precision") != IBKR_MINUTE_PRECISION
        ):
            raise ValueError(
                "finance-ib historical-minute precision policy does not match this puller"
            )
        if not isinstance(payload.get("bars"), list):
            raise ValueError(
                "finance-ib historical-minute response must contain a bar array"
            )
        return payload["bars"]


def download(path: Path):
    raise AssertionError("missing synthetic listing")


def replay_directory(base: Path, license_id: str, *, today: date):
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
