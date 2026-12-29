"""Persist a handover before the read-only radar consumes it. No trading gateway."""

from contextlib import closing
from dataclasses import asdict, dataclass
import json

from ..core.contract_spec import (
    SECOND,
    ContractSpec,
    canonical,
    fingerprint,
    require,
    time_ns,
)
from ..core.market_policy import POLICY_ID
from ..data_layer.contract_catalog import ContractCatalog
from ..domain.reference_plan import Selection


@dataclass(frozen=True)
class Receipt:
    identity: str
    version: str
    con_id: str
    state: str
    at: int
    session: str

    def valid(self, spec: ContractSpec, now: int, session: str, since: int) -> bool:
        return (
            self.identity == spec.contract_id
            and self.version == spec.version
            and self.con_id == spec.source_id
            and self.session == session
            and self.state == "realtime"
            and since <= self.at <= now
            and now - self.at <= 30 * SECOND
            and self.at < spec.market_end
        )


def _line(s: ContractSpec, grant_end: int):
    return dict(
        identity=s.contract_id,
        version=s.version,
        con_id=int(s.source_id),
        name=s.name,
        venue=s.venue,
        local=s.original,
        root=s.root,
        trading_class=s.trading_class,
        symbol=s.aliases[0] if s.aliases else s.root,
        month=s.month,
        expiration=s.expiration.replace("-", ""),
        ends_ns=min(s.market_end, grant_end),
    )


class Controller:
    """One owner per database. Atomic plan + outbox, with session-scoped acknowledgments."""

    def __init__(self, catalog: ContractCatalog):
        self.catalog = catalog
        with closing(catalog.connect()) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS market_outbox(
                    generation TEXT PRIMARY KEY, asof INTEGER, body BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS market_transition(
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),signature TEXT, generation TEXT);
                CREATE TABLE IF NOT EXISTS market_head(
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),generation TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS research_roll(
                    id TEXT PRIMARY KEY, decided INTEGER,effective INTEGER,body BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS market_observations(
                    id TEXT PRIMARY KEY, observed INTEGER,body BLOB NOT NULL);
            """)

    @staticmethod
    def _last(db):
        row = db.execute(
            "SELECT generation,body FROM market_head JOIN market_outbox USING(generation)"
        ).fetchone()
        if row is None:
            return {}
        data = json.loads(row[1])
        require(fingerprint(data) == row[0], "corrupt_plan")
        return data

    def current(self):
        with closing(self.catalog.connect()) as db:
            return self._last(db)

    def step(
        self,
        plan: Selection,
        *,
        at: int,
        session: str,
        observations: list[Receipt],
        grant_ends: dict[str, int],
        intent: str,
        roots: list[str],
        history: list[dict],
        max_age=90 * SECOND,
        disabled=False,
        history_slots=0,
    ):
        """An authoritative snapshot lists every line on this connection, including closing lines."""
        require(
            session
            and intent
            and 0 < max_age <= 300 * SECOND
            and len(history) <= 100
            and type(history_slots) is int
            and 0 <= history_slots <= 3,
            "invalid_plan",
        )
        time_ns(at)
        for uid, spec in plan.eligible.items():
            require(self.catalog.unique(at, contract_id=uid) == spec, "unknown_version")
        with closing(self.catalog.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = self._last(db)
            require(old.get("asof", 0) <= at, "clock_reversal")
            first = old.get("session") != session
            seen = {}
            for evidence in observations:
                if evidence.session != session or evidence.at > at:
                    continue
                require(evidence.identity not in seen, "duplicate_line")
                seen[evidence.identity] = evidence
            capacity = plan.capacity.resident
            permitted = {
                uid: s
                for uid, s in plan.eligible.items()
                if grant_ends.get(uid, 0) > at
                and (not disabled or uid in plan.monitors)
            }
            targets = [uid for uid in plan.desired if uid in permitted][:capacity]
            last = {line["identity"]: line for line in old.get("lines", [])}

            def confirmed(uid):
                proof = seen.get(uid)
                old_line = last.get(uid, {})
                return bool(
                    uid in permitted
                    and proof
                    and not first
                    and old_line
                    and old_line["version"] == permitted[uid].version
                    and proof.valid(
                        permitted[uid], at, session, old_line["requested_ns"]
                    )
                )

            # Keep compliant old lines for roots still wanted, even while rebuilding
            # an interrupted pre-subscription. A deleted root retains risk use only.
            retained = [
                uid
                for uid in old.get("active", [])
                if uid in permitted and (uid in targets or permitted[uid].root in roots)
            ]
            monitors = [uid for uid in targets if uid in plan.monitors]
            # Reuse existing lines before allocating any new ones.
            active = list(
                dict.fromkeys(
                    [
                        *monitors,
                        *(u for u in targets if u in retained),
                        *(u for u in retained if u not in targets),
                    ]
                )
            )[:capacity]
            requested = list(active)
            retiring = [uid for uid in active if uid not in targets]
            missing = [uid for uid in targets if uid not in active]
            need = max(0, len(missing) - len(retiring))
            if need:
                added = missing[:need]
                active.extend(added)
                requested.extend(added)
                missing = missing[need:]
            pending = None
            if retiring and missing:
                incoming = missing[0]
                outgoing = next(
                    (
                        uid
                        for uid in reversed(retiring)
                        if permitted[uid].root == permitted[incoming].root
                    ),
                    retiring[-1],
                )
                if confirmed(incoming):
                    active[active.index(outgoing)] = incoming
                    requested = list(active)
                elif (
                    len(set(requested) | set(seen) | {incoming})
                    <= plan.capacity.physical
                    and len(requested) < plan.capacity.physical
                ):
                    pending = incoming
                    requested.append(incoming)
            # Surplus far months after a true reduction have no replacement.
            surplus = max(0, len(retiring) - len(missing))
            if surplus:
                drop = [
                    u
                    for u in reversed(retiring)
                    if u in active and permitted[u].root not in plan.reasons
                ][:surplus]
                active = [u for u in active if u not in drop]
                requested = [u for u in requested if u not in drop]
            # Wait for positive cancellations before taking a physical seat. The
            # owner also closes before opening, including after a broker limit.
            busy = set(seen)
            lines = []
            for uid in requested:
                if uid not in busy and len(busy) >= plan.capacity.physical:
                    continue
                busy.add(uid)
                line = _line(permitted[uid], grant_ends[uid])
                prior = last.get(uid, {})
                line["requested_ns"] = (
                    prior["requested_ns"]
                    if not first and prior.get("version") == line["version"]
                    else at
                )
                lines.append(line)
            counts = dict.fromkeys(
                (
                    "requested",
                    "confirmed",
                    "realtime",
                    "realtime_futures",
                    "realtime_indexes",
                    "delayed",
                    "denied",
                    "silent",
                    "releasing",
                ),
                0,
            )
            for line in lines:
                uid = line["identity"]
                counts["requested"] += 1
                receipt = seen.get(uid)
                status = (
                    receipt.state
                    if receipt
                    and receipt.version == line["version"]
                    and receipt.con_id == str(line["con_id"])
                    and receipt.at >= line["requested_ns"]
                    else "silent"
                )
                if status in ("confirmed", "realtime", "delayed"):
                    counts["confirmed"] += 1
                if confirmed(uid):
                    counts["realtime"] += 1
                    counts[
                        "realtime_futures"
                        if permitted[uid].asset == "future"
                        else "realtime_indexes"
                    ] += 1
                elif status in ("denied", "delayed"):
                    counts[status] += 1
                else:
                    counts["silent"] += 1
            # A refusal is still an observation even when it removes the
            # candidate from this generation. Never count it as a live line.
            for uid in set(seen).difference(requested):
                receipt = seen[uid]
                prior = last.get(uid, {})
                if (
                    receipt.state in ("delayed", "denied", "silent")
                    and receipt.version == prior.get("version")
                    and receipt.con_id == str(prior.get("con_id"))
                    and receipt.at >= prior["requested_ns"]
                ):
                    counts[receipt.state] += 1
                else:
                    counts["releasing"] += 1
            payload = dict(
                schema="reference-owner.v1",
                policy=POLICY_ID,
                intent=intent,
                session=session,
                asof=at,
                expires=at + max_age,
                resident=capacity,
                ceiling=plan.capacity.physical,
                lines=lines,
                active=active,
                targets=targets,
                pending=pending,
                roots=sorted(set(roots)) if not disabled else [],
                history=history if not disabled else [],
                history_slots=history_slots if not disabled else 0,
                counts=counts,
                reasons=plan.reasons,
                coverage=plan.coverage,
                gaps=sorted(
                    set(targets).difference(u for u in targets if confirmed(u))
                ),
            )
            generation = fingerprint(payload)
            if old.get("asof") == at:
                require(payload == old, "concurrent_generation")
                return old
            # Keep every transition, including the proof of the first live tick,
            # plus the latest unchanged heartbeat. A TTL refresh is not a roll.
            signature = fingerprint(
                [
                    {k: v for k, v in payload.items() if k not in ("asof", "expires")},
                    [
                        {k: v for k, v in asdict(seen[u]).items() if k != "at"}
                        for u in sorted(seen)
                    ],
                ]
            )
            last_transition = db.execute(
                "SELECT signature,generation FROM market_transition WHERE singleton=1"
            ).fetchone()
            if last_transition:
                db.execute(
                    "DELETE FROM market_outbox WHERE generation=(SELECT generation FROM market_head) AND generation<>?",
                    (last_transition[1],),
                )
            if not last_transition or last_transition[0] != signature:
                db.execute(
                    "INSERT OR REPLACE INTO market_transition VALUES(1,?,?)",
                    (signature, generation),
                )
                for evidence in seen.values():
                    event = asdict(evidence)
                    db.execute(
                        "INSERT OR IGNORE INTO market_observations VALUES(?,?,?)",
                        (fingerprint(event), evidence.at, canonical(event)),
                    )
            db.execute(
                "INSERT OR IGNORE INTO market_outbox VALUES(?,?,?)",
                (generation, at, canonical(payload)),
            )
            db.execute("INSERT OR REPLACE INTO market_head VALUES(1,?)", (generation,))
            return payload

    def research_roll(
        self,
        old: ContractSpec,
        new: ContractSpec,
        *,
        decided: int,
        effective: int,
        inputs: str,
        method: str = "calendar",
        adjustment: str = "none",
    ):
        """Independent derived series only. Never a fill, price mark or position change."""
        require(
            method == "calendar"
            and adjustment in ("none", "difference", "ratio")
            and inputs
            and old.asset == new.asset == "future"
            and old.underlying_id == new.underlying_id
            and old.contract_id != new.contract_id
            and old.roll_ns == effective
            and time_ns(decided)
            <= time_ns(effective)
            <= old.market_end
            < new.market_end
            and old.visible(decided)
            and new.visible(decided),
            "invalid_research_roll",
        )
        require(
            all(
                self.catalog.unique(decided, contract_id=s.contract_id) == s
                for s in (old, new)
            ),
            "unknown_version",
        )
        body = dict(
            policy=POLICY_ID,
            method=method,
            adjustment=adjustment,
            old=old.version,
            new=new.version,
            decided=decided,
            effective=effective,
            inputs=inputs,
        )
        key = fingerprint([old.version, effective, method])
        with closing(self.catalog.connect()) as db, db:
            db.execute(
                "INSERT OR IGNORE INTO research_roll VALUES(?,?,?,?)",
                (key, decided, effective, canonical(body)),
            )
            require(
                db.execute(
                    "SELECT body FROM research_roll WHERE id=?", (key,)
                ).fetchone()[0]
                == canonical(body),
                "roll_conflict",
            )
        return key
