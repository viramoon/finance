"""Pure IBKR reference selection. A grant and a verified identity are independent inputs."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date

from ..core.contract_spec import ContractSpec, require, time_ns
from ..core.market_policy import FUTURES, INDEXES, POLICY

CAPACITY = POLICY["capacity"]


@dataclass(frozen=True, kw_only=True)
class Grant:
    account: str
    api: str
    venue: str
    source_id: str
    use: str
    observed_ns: int
    expires_ns: int
    evidence: str
    status: str

    def permits(
        self, spec: ContractSpec, account: str, api: str, use: str, at: int
    ) -> bool:
        return bool(
            self.evidence
            and self.account
            and self.api
            and self.status == "granted"
            and (self.account, self.api, self.venue, self.source_id, self.use)
            == (account, api, spec.venue, spec.source_id, use)
            and time_ns(self.observed_ns) <= time_ns(at) < time_ns(self.expires_ns)
        )


@dataclass(frozen=True)
class Capacity:
    total: int
    other_peak: int
    reserve: int = CAPACITY["reserve"]
    # A finite page is charged conservatively until the account has measured otherwise.
    transient: int = 0

    def __post_init__(self):
        require(
            all(
                type(x) is int and x >= 0
                for x in (self.total, self.other_peak, self.reserve, self.transient)
            ),
            "invalid_capacity",
        )

    @property
    def resident(self):
        return min(
            CAPACITY["resident"],
            max(
                0,
                self.total
                - max(
                    CAPACITY["reserve"],
                    self.reserve,
                    self.other_peak + self.transient + CAPACITY["overlap"],
                ),
            ),
        )

    @property
    def physical(self):
        return min(
            self.resident + CAPACITY["overlap"],
            max(0, self.total - self.other_peak - self.transient),
        )


@dataclass(frozen=True)
class Selection:
    desired: tuple[str, ...]
    eligible: dict[str, ContractSpec]
    reasons: dict[str, str]
    monitors: tuple[str, ...]
    depth: dict[str, int]
    capacity: Capacity

    @property
    def futures(self):
        return sum(self.eligible[c].asset == "future" for c in self.desired)

    @property
    def coverage(self):
        return dict(
            futures=self.futures,
            indexes=len(self.desired) - self.futures,
            breadth=0,
            free=max(
                0,
                self.capacity.total
                - self.capacity.other_peak
                - self.capacity.transient
                - len(self.desired),
            ),
        )


def _order(spec: ContractSpec):
    if spec.asset == "index":
        return (0, 0)
    rule = FUTURES[spec.root]
    month = date.fromisoformat(spec.month + "01")
    quarterly = month.month % 3 == 0
    model = rule["model"]
    if model == "quarter" and not quarterly:
        return None
    if model == "metal" and month.month not in rule["months"]:
        return None
    if model == "rate3m":
        return (0, date.fromisoformat(spec.reference_start).toordinal())
    return (int(model == "fx" and not quarterly), month.toordinal())


def authorized(
    specs: Iterable[ContractSpec],
    grants: Iterable[Grant],
    account: str,
    api: str,
    at: int,
    use: str,
) -> set[str]:
    # Last evidence wins. Conflicting simultaneous observations fail closed.
    latest: dict[tuple[str, str], Grant | None] = {}
    stamps: dict[tuple[str, str], int] = {}
    for grant in grants:
        if (grant.account, grant.api, grant.use) != (
            account,
            api,
            use,
        ) or grant.observed_ns > at:
            continue
        key = (grant.venue, grant.source_id)
        if stamps.get(key, 0) < grant.observed_ns:
            stamps[key] = grant.observed_ns
            latest[key] = grant
        elif stamps.get(key) == grant.observed_ns and latest.get(key) != grant:
            latest[key] = None
    return {
        s.contract_id
        for s in specs
        if (g := latest.get((s.venue, s.source_id)))
        and g.permits(s, account, api, use, at)
    }


def select(
    *,
    roots: Iterable[str],
    specs: Iterable[ContractSpec],
    grants: Iterable[Grant],
    account: str,
    api: str,
    at: int,
    capacity: Capacity,
    monitors: Iterable[str] = (),
    active: Iterable[str] = (),
    liquid: Iterable[str] = (),
    refused: Iterable[str] = (),
) -> Selection:
    """Rank dated contracts, never append a synthetic month or replace a failed root."""
    time_ns(at)
    wanted = set(roots)
    names = [
        s
        for s in specs
        if s.source == "ibkr"
        and s.asset in {"index", "future"}
        and s.visible(at)
        and s.market_end > at
    ]
    wanted_monitors = tuple(dict.fromkeys(monitors))
    positions = set(wanted_monitors)
    reasons = {
        root: "unsupported_root"
        for root in wanted
        if root not in INDEXES and not FUTURES.get(root, {}).get("depth")
    }
    active_set, quotes, denied = set(active), set(liquid), set(refused)
    readable = authorized(names, grants := tuple(grants), account, api, at, "realtime")
    risk = authorized(names, grants, account, api, at, "monitor")
    counts = Counter(s.source_id for s in names)
    actual = Counter(s.name for s in names)
    eligible: dict[str, ContractSpec] = {}
    groups: dict[str, dict[tuple[int, int], list[ContractSpec]]] = {}
    for spec in names:
        uid, root = spec.contract_id, spec.root
        if not (root in wanted or uid in positions or uid in active_set):
            continue
        if not (root in INDEXES or FUTURES.get(root, {}).get("depth")):
            reasons[uid] = "unsupported_family"
        elif counts[spec.source_id] != 1 or actual[spec.name] != 1:
            reasons[uid] = "ambiguous_identity"
        elif uid in denied:
            reasons[uid] = "awaiting_retry"
        elif uid not in readable and not (uid in positions and uid in risk):
            reasons[uid] = "unlicensed"
        elif spec.missing or (
            spec.asset == "future" and (not spec.ticks or not spec.multiplier)
        ):
            reasons[uid] = "incomplete_spec"
        else:
            eligible[uid] = spec
            if (
                uid not in readable
                or root not in wanted
                or (spec.roll_ns and at >= spec.roll_ns)
            ):
                continue
            rank = _order(spec)
            if rank is None:
                reasons[uid] = "wrong_month"
            elif FUTURES.get(root, {}).get("model") == "metal" and uid not in quotes:
                reasons[uid] = "missing_liquidity"
            else:
                groups.setdefault(root, {}).setdefault(rank, []).append(spec)
    queues: dict[str, list[str]] = {}
    for root, ranks in groups.items():
        queues[root] = []
        for _, group in sorted(ranks.items()):
            if len(group) > 1:
                reasons.update({s.contract_id: "ambiguous_month" for s in group})
            else:
                queues[root].append(group[0].contract_id)
    # Closest tier of every family before deeper tiers. Each fallback consumes a
    # distinct residual maturity. A removed root never triggers a substitute.
    depth = {
        r: 1 if r in INDEXES else v["depth"]
        for r, v in {**dict.fromkeys(INDEXES, {}), **FUTURES}.items()
        if r in wanted and (r in INDEXES or v["depth"])
    }
    priorities: dict[str, tuple[int, int, int, int]] = {}
    for i, (r, n) in enumerate(depth.items()):
        rows = queues.get(r, [])
        if len(rows) < n:
            reasons[r] = f"depth:{len(rows)}/{n}"
        for tier, uid in enumerate(rows[:n]):
            priorities[uid] = (0, tier, int(uid not in active_set), i)
    for fallback in POLICY["fallback"]:
        missing = fallback["missing"]
        if missing not in depth or queues.get(missing):
            continue
        for r, n in fallback["add"]:
            if r not in depth:
                continue
            additional = [uid for uid in queues.get(r, []) if uid not in priorities]
            for uid in additional[:n]:
                priorities[uid] = (1, len(priorities), 0, 0)
    protected = [uid for uid in wanted_monitors if uid in eligible and uid in risk]
    for uid in positions.difference(protected):
        reasons[uid] = "risk_monitor_unavailable"
    candidates = list(
        dict.fromkeys([*protected, *sorted(priorities, key=priorities.__getitem__)])
    )
    for uid in candidates[capacity.resident :]:
        reasons[uid] = "monitor_capacity" if uid in positions else "capacity"
    desired = tuple(candidates[: capacity.resident])
    return Selection(
        desired,
        eligible,
        reasons,
        tuple(protected),
        dict(Counter(eligible[uid].root for uid in desired)),
        capacity,
    )
