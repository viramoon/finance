"""Durable finite-page queue. Registration, pacing, and physical lines are separate limits."""

from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import date
import json

from ..core.contract_spec import (
    SECOND,
    ContractSpec,
    canonical,
    fingerprint,
    require,
    time_ns,
)
from ..core.market_policy import POLICY
from .contract_catalog import ContractCatalog


@dataclass(frozen=True, kw_only=True)
class HistoryScope:
    license_id: str
    listing: date
    permitted: date
    earliest: date
    requested: date
    last: date
    valid_until: int
    query_until: int
    include_expired: bool
    product: str = "ibkr.minutes"
    session: str = "extended"
    granularity: str = "1m"
    data_type: str = "TRADES"

    def bounds(self, s: ContractSpec, now: int):
        require(
            self.license_id
            and self.product == "ibkr.minutes"
            and self.granularity == "1m"
            and self.data_type == "TRADES"
            and self.session in ("regular", "extended")
            and (s.asset == "index" or self.session == "extended")
            and s.source == "ibkr"
            and s.asset in ("index", "future")
            and s.listing_since
            and date.fromisoformat(s.listing_since) == self.listing,
            "invalid_history_scope",
        )
        require(time_ns(now) < time_ns(self.valid_until), "no_permission")
        require(
            now < time_ns(self.query_until)
            and (
                now < s.market_end
                or (s.asset == "future" and self.include_expired is True)
            ),
            "unavailable",
        )
        first = max(
            date(2007, 1, 3),
            self.listing,
            self.permitted,
            self.earliest,
            self.requested,
        )
        end = min(
            self.last,
            date.fromisoformat(s.name.split("-")[1])
            if s.asset == "future"
            else self.last,
        )
        require(first <= end, "empty_history")
        return first, end


class HistoryQueue:
    def __init__(self, catalog: ContractCatalog):
        self.catalog = catalog
        with closing(catalog.connect()) as db:
            db.executescript("""
              CREATE TABLE IF NOT EXISTS history_ranges(
                key TEXT PRIMARY KEY, identity TEXT NOT NULL, version TEXT NOT NULL,
                symbol TEXT NOT NULL, start TEXT NOT NULL, end TEXT NOT NULL, cursor TEXT NOT NULL,
                deadline INTEGER NOT NULL, priority INTEGER NOT NULL, state TEXT NOT NULL,
                due INTEGER NOT NULL, attempts INTEGER NOT NULL, payload BLOB NOT NULL);
              CREATE TABLE IF NOT EXISTS history_pacing(
                key TEXT NOT NULL, sent INTEGER NOT NULL, identity TEXT NOT NULL,
                PRIMARY KEY(key,sent));
              CREATE INDEX IF NOT EXISTS pacing_time ON history_pacing(sent);
              CREATE TABLE IF NOT EXISTS history_receipts(
                key TEXT NOT NULL, day TEXT NOT NULL, result TEXT NOT NULL, evidence TEXT NOT NULL,
                PRIMARY KEY(key,day));
            """)

    def enqueue(self, s: ContractSpec, scope: HistoryScope, at: int, *, urgent=False):
        start, end = scope.bounds(s, at)
        require(
            self.catalog.version(s.version) == s and s.available_ns <= at,
            "unknown_version",
        )
        tag = dict(
            product=scope.product,
            identity=s.contract_id,
            session=scope.session,
            granularity=scope.granularity,
            data_type=scope.data_type,
            scope=scope.license_id,
        )
        key = fingerprint(tag)
        with closing(self.catalog.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                "SELECT symbol,start,cursor,state,version FROM history_ranges WHERE key=?",
                (key,),
            ).fetchone()
            require(not existing or existing[0] == s.name, "conflicting_history_symbol")
            # Use the newest authorization as an exact interval. A prior grant is
            # not evidence that a narrowed start or an older deadline is still valid.
            cursor = start
            if existing and existing[1] <= str(start):
                cursor = max(cursor, date.fromisoformat(existing[2]))
            while (
                cursor <= end
                and db.execute(
                    "SELECT 1 FROM history_receipts WHERE key=? AND day=?",
                    (key, str(cursor)),
                ).fetchone()
            ):
                cursor = date.fromordinal(cursor.toordinal() + 1)
            state = "done" if cursor > end else "waiting"
            if (
                existing
                and existing[4] == s.version
                and existing[2] == str(cursor)
                and cursor <= end
                and existing[3] == "leased"
            ):
                state = "leased"
            db.execute(
                """INSERT INTO history_ranges VALUES(?,?,?,?,?,?,?,?,?,?,0,0,?)
                ON CONFLICT(key) DO UPDATE SET version=excluded.version,
                  start=excluded.start,end=excluded.end,cursor=excluded.cursor,
                  deadline=excluded.deadline,priority=excluded.priority,payload=excluded.payload,
                  state=excluded.state, due=CASE WHEN cursor=excluded.cursor THEN due ELSE 0 END,
                  attempts=CASE WHEN cursor=excluded.cursor THEN attempts ELSE 0 END""",
                (
                    key,
                    s.contract_id,
                    s.version,
                    s.name,
                    str(start),
                    str(end),
                    str(cursor),
                    min(scope.query_until, scope.valid_until),
                    int(urgent),
                    state,
                    canonical(tag),
                ),
            )
        return key

    def window(
        self, resident: Iterable[str], at: int, allowed: set[str], *, promotions=None
    ):
        """Keep waiting and inflight jobs outside the active symbol window intact."""
        allowed = set(allowed)
        with closing(self.catalog.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "UPDATE history_ranges SET state='waiting' WHERE state='leased' AND due<=?",
                (time_ns(at),),
            )
            db.execute(
                "UPDATE history_ranges SET state='unavailable' WHERE deadline<=? AND state!='done'",
                (at,),
            )
            rows = list(
                db.execute(
                    """SELECT key,identity,version,symbol,cursor,end,deadline,payload
                FROM history_ranges WHERE state IN ('waiting','leased') AND (due<=? OR state='leased')
                ORDER BY priority DESC,deadline,cursor,identity""",
                    (at,),
                )
            )
        # A conflicting identity may be anywhere in the authorized queue,
        # including after the last available slot. Resolve it before truncating.
        candidates = {}
        duplicates = set()
        for row in rows:
            key, uid, _, symbol, *_ = row
            if key not in allowed:
                continue
            if candidates.setdefault(symbol, row)[1] != uid:
                duplicates.add(symbol)
        for symbol in duplicates:
            del candidates[symbol]
        active = set(resident)
        ranked = sorted(candidates.values(), key=lambda row: row[1] not in active)
        limit = POLICY["capacity"]["history"]
        if promotions:
            # Versions bind immutable IDs. A stale date, revision or a denied
            # candidate cannot claim a registration slot. Keep a fifth of
            # a saturated window for the normal resident/background order.
            promoted = {}
            for row in ranked:
                for day, priority, created in promotions.get(row[2], ()):
                    if row[4] <= day <= row[5]:
                        promoted[row[0]] = (-priority, created, day)
                        break
            urgent = [row for row in ranked if row[0] in promoted]
            urgent.sort(key=lambda row: promoted[row[0]])
            ordinary = [row for row in ranked if row[0] not in promoted]
            reserved = min(len(ordinary), limit // 5)
            n = min(len(urgent), limit - reserved)
            ranked = urgent[:n] + ordinary + urgent[n:]
        window = ranked[:limit]
        waiting = {row[1] for row in ranked[limit:]}
        specs = self.catalog.versions(row[2] for row in window)
        selected = []
        for key, uid, version, symbol, start, end, deadline, body in window:
            spec = specs[version]
            require(
                (spec.name, spec.contract_id) == (symbol, uid), "corrupt_history_queue"
            )
            selected.append(
                dict(
                    key=key,
                    name=symbol,
                    identity=uid,
                    version=version,
                    con_id=int(spec.source_id),
                    root=spec.root,
                    venue=spec.venue,
                    symbol=spec.aliases[0] if spec.aliases else spec.root,
                    local=spec.original,
                    trading_class=spec.trading_class,
                    month=spec.month,
                    expiration=spec.expiration.replace("-", ""),
                    since=start,
                    until=end,
                    ends_ns=deadline,
                    expired=spec.market_end <= at,
                    scope=json.loads(body)["scope"],
                )
            )
        return selected, len(waiting), duplicates

    def lease(self, at: int, window: list[dict], *, slots: int, limit: int = 3):
        require(
            type(limit) is int and 1 <= limit <= 3 and type(slots) is int,
            "invalid_concurrency",
        )
        with closing(self.catalog.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "UPDATE history_ranges SET state='waiting' WHERE state='leased' AND due<=?",
                (time_ns(at),),
            )
            if (
                min(slots, limit)
                <= db.execute(
                    "SELECT count(*) FROM history_ranges WHERE state='leased'"
                ).fetchone()[0]
            ):
                return None
            recent = db.execute(
                "SELECT count(*),max(sent) FROM history_pacing WHERE sent>?",
                (at - 600 * SECOND,),
            ).fetchone()
            if recent[0] >= 60 or (recent[1] and recent[1] + 400_000_000 > at):
                return None
            for row in window:
                key = row["key"]
                query = db.execute(
                    """SELECT identity,cursor FROM history_ranges
                    WHERE key=? AND state='waiting' AND due<=? AND deadline>?""",
                    (key, at, at),
                ).fetchone()
                if not query:
                    continue
                uid, cursor = query
                page = fingerprint([key, cursor])
                if (
                    db.execute(
                        "SELECT count(*) FROM history_pacing WHERE identity=? AND sent>?",
                        (uid, at - 2 * SECOND),
                    ).fetchone()[0]
                    >= 5
                ):
                    continue
                if db.execute(
                    "SELECT 1 FROM history_pacing WHERE key=? AND sent>?",
                    (page, at - 15 * SECOND),
                ).fetchone():
                    continue
                db.execute("INSERT INTO history_pacing VALUES(?,?,?)", (page, at, uid))
                db.execute(
                    "UPDATE history_ranges SET due=?,state='leased',attempts=attempts+1 WHERE key=?",
                    (at + 120 * SECOND, key),
                )
                return key, cursor
        return None

    def finish(
        self, key: str, day: str, at: int, result: str, evidence: str, *, owner=False
    ):
        """Only a source-confirmed empty session advances like a complete page."""
        require(
            result
            in {
                "complete",
                "no_trades",
                "unpublished",
                "no_permission",
                "unavailable",
                "corrupt",
                "gap",
                "paced",
                "disconnected",
            }
            and evidence,
            "invalid_result",
        )
        with closing(self.catalog.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT result,evidence FROM history_receipts WHERE key=? AND day=?",
                (key, day),
            ).fetchone()
            if old:
                require(old == (result, evidence), "history_conflict")
                return
            row = db.execute(
                "SELECT cursor,end,state,attempts,deadline FROM history_ranges WHERE key=?",
                (key,),
            ).fetchone()
            require(
                row
                and row[0] == day
                and (row[2] == "leased" or (owner and row[2] == "waiting"))
                and time_ns(at) < row[4],
                "stale_page",
            )
            if result in ("complete", "no_trades"):
                db.execute(
                    "INSERT INTO history_receipts VALUES(?,?,?,?)",
                    (key, day, result, evidence),
                )
                cursor = date.fromordinal(
                    date.fromisoformat(day).toordinal() + 1
                ).isoformat()
                while (
                    cursor <= row[1]
                    and db.execute(
                        "SELECT 1 FROM history_receipts WHERE key=? AND day=?",
                        (key, cursor),
                    ).fetchone()
                ):
                    cursor = date.fromordinal(
                        date.fromisoformat(cursor).toordinal() + 1
                    ).isoformat()
                db.execute(
                    "UPDATE history_ranges SET cursor=?,state=?,due=0,attempts=0 WHERE key=?",
                    (cursor, "done" if cursor > row[1] else "waiting", key),
                )
            else:
                delay = max(60 if result == "paced" else 15, 2 ** min(12, row[3]))
                db.execute(
                    "UPDATE history_ranges SET due=?,state=? WHERE key=?",
                    (
                        at + delay * SECOND,
                        result
                        if result in ("no_permission", "unavailable")
                        else "waiting",
                        key,
                    ),
                )
