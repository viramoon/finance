"""Offline preflight: can these sources rebuild the factor, historically and live?

Requirements are rolled up along the factor DAG, then checked against the
source bound to each purpose (signal, fill, valuation) and role (historical,
live). Each purpose reads only its own binding, so depth visible to the fill
simulator never reaches the signal. The report lists the requirement, the
capability, the conversion steps, the source version, the coverage
denominator, the missing segments and what to do about each finding.
"""

from dataclasses import asdict, dataclass

from ..core.book_granularity import BOOK_RANK, PURPOSES, ROLES, Capability, Requirement
from ..core.research_plan import digest, encode

ADVICE = {
    "unbound": "为该用途绑定独立来源；不同用途之间不借用数据",
    "not_configured": "先在来源计划中配置该产品，再重新预检",
    "non_display_not_licensed": "取得非展示计算许可，或仅作展示、不参与计算",
    "insufficient_granularity": "换用更细粒度的来源，或另行版本化代理因子",
    "book_kind_mismatch": "按因子声明的数据类型选源，不跨类型推导",
    "insufficient_depth": "订阅或补录足够档数的逐价位数据",
    "duplicate_price_rows": "返回位置可能同价，需按价位聚合的来源",
    "snapshot_not_event": "定时快照不能冒充逐事件，换用逐事件来源",
    "missing_order_ids": "逐单因子需要带订单身份的 MBO",
    "missing_cancel_events": "逐单因子需要撤单事件，价位净变化不能代替",
    "venue_mismatch": "换用同场所来源；合并盘不能代替单一场所",
    "missing_fields": "补齐因子声明的字段",
    "latency_unknown": "实测并登记该来源的推送延迟",
    "latency_exceeded": "换用延迟更低的来源，或放宽并重新版本化因子",
    "basis_unknown": "确认复权口径后再使用",
    "basis_conflict": "统一复权口径，不混用原始与拆股调整数据",
    "volume_scope_unknown": "确认成交量覆盖的场所范围",
    "volume_scope_conflict": "统一成交量范围（单一场所或合并）",
    "no_coverage": "补录缺失时段，或显式允许排除并保留原分母",
}


@dataclass(frozen=True)
class Node:
    """One factor-DAG node. A proxy factor names the factor it approximates."""

    name: str
    version: str
    requirement: Requirement | None = None
    inputs: tuple[str, ...] = ()
    proxy_of: str | None = None


@dataclass(frozen=True)
class Segment:
    """One instrument over the half-open window ``[start_ns, end_ns)``."""

    instrument: str
    start_ns: int
    end_ns: int

    def __post_init__(self):
        if not self.instrument or not 0 <= self.start_ns < self.end_ns:
            raise ValueError("segment needs an instrument and a non-empty window")


def collect(target, nodes):
    """Merge every requirement reachable from ``target``; cycles are errors."""
    merged = Requirement()
    done = set()
    active = []

    def visit(name):
        nonlocal merged
        if name in active:
            raise ValueError(f"factor DAG cycle through {name}")
        if name in done:
            return
        node = nodes.get(name)
        if node is None:
            raise ValueError(f"unknown factor node {name}")
        if node.proxy_of is not None:
            original = nodes.get(node.proxy_of)
            if (
                original is None
                or original.name == node.name
                or original.version == node.version
            ):
                raise ValueError(f"proxy factor {name} needs its own version")
        active.append(name)
        for upstream in node.inputs:
            visit(upstream)
        active.pop()
        if node.requirement is not None:
            merged = merged.merge(node.requirement)
        done.add(name)

    visit(target)
    return merged


def _conversion(requirement, capability):
    """Evidence-backed steps from what the source holds to what the factor reads."""
    findings = []
    steps = []
    need, have = requirement.book, capability.book
    if need == "bar":
        if have != "bar":
            findings.append(
                ("book_kind_mismatch", f"{capability.label()} is not a bar series")
            )
    elif BOOK_RANK[have] < BOOK_RANK[need]:
        findings.append(
            (
                "insufficient_granularity",
                f"{capability.label()} cannot rebuild {requirement.label()}",
            )
        )
    elif need == "l1" and have != "l1":
        steps.append(f"{capability.label()} -> l1: keep the best price on each side")
    elif need == "mbp":
        if have == "mbo":
            steps.append(
                f"mbo -> mbp-{requirement.levels}: replay orders, aggregate by price, "
                f"keep the first {requirement.levels} distinct prices per side"
            )
        elif capability.levels < requirement.levels:
            findings.append(
                (
                    "insufficient_depth",
                    f"mbp-{capability.levels} < mbp-{requirement.levels}",
                )
            )
        elif not capability.distinct_levels:
            findings.append(
                ("duplicate_price_rows", f"{capability.levels} rows may repeat a price")
            )
        elif capability.levels > requirement.levels:
            steps.append(
                f"mbp-{capability.levels} -> mbp-{requirement.levels}: truncate"
            )
    if requirement.cadence == "event" and capability.cadence == "snapshot":
        findings.append(("snapshot_not_event", "periodic snapshots skip book changes"))
    elif requirement.cadence == "snapshot" and capability.cadence == "event":
        steps.append(
            "event -> snapshot: take the last visible state at each decision time"
        )
    return findings, steps


def check(requirement, capability, role):
    """Findings and conversion steps for one purpose/role binding."""
    if capability is None:
        return [("unbound", "no source bound")], []
    findings, steps = _conversion(requirement, capability)
    if not capability.configured:
        findings.insert(0, ("not_configured", capability.product))
    if "non_display" not in capability.usages:
        findings.append(
            ("non_display_not_licensed", ",".join(sorted(capability.usages)) or "none")
        )
    if requirement.order_ids and not capability.order_ids:
        findings.append(("missing_order_ids", "order identity absent"))
    if requirement.cancels and not capability.cancels:
        findings.append(("missing_cancel_events", "cancel events absent"))
    if requirement.venue is not None and capability.venue != requirement.venue:
        findings.append(
            (
                "venue_mismatch",
                f"{capability.venue or 'unscoped'} != {requirement.venue}",
            )
        )
    absent = sorted(requirement.fields - capability.fields)
    if absent:
        findings.append(("missing_fields", ",".join(absent)))
    if role == "live" and requirement.max_latency_ns is not None:
        if capability.latency_ns is None:
            findings.append(("latency_unknown", "latency not measured"))
        elif capability.latency_ns > requirement.max_latency_ns:
            findings.append(
                (
                    "latency_exceeded",
                    f"{capability.latency_ns} > {requirement.max_latency_ns} ns",
                )
            )
    if requirement.basis is not None:
        if capability.basis is None:
            findings.append(("basis_unknown", "adjustment basis not recorded"))
        elif capability.basis != requirement.basis:
            findings.append(
                ("basis_conflict", f"{capability.basis} != {requirement.basis}")
            )
    if requirement.volume_scope is not None:
        if capability.volume_scope == "unknown":
            findings.append(("volume_scope_unknown", "volume coverage not confirmed"))
        elif capability.volume_scope != requirement.volume_scope:
            findings.append(
                (
                    "volume_scope_conflict",
                    f"{capability.volume_scope} != {requirement.volume_scope}",
                )
            )
    return findings, steps


def _describe(findings):
    return [
        {"code": code, "detail": detail, "advice": ADVICE[code]}
        for code, detail in findings
    ]


def _capability(capability):
    if capability is None:
        return None
    data = asdict(capability)
    data["fields"] = sorted(capability.fields)
    data["usages"] = sorted(capability.usages)
    data["coverage"] = [list(window) for window in sorted(capability.coverage)]
    return data


def _requirement(requirement):
    data = asdict(requirement)
    data["fields"] = sorted(requirement.fields)
    data["label"] = requirement.label()
    return data


def _historical(requirement, capability, segments, findings):
    rows = []
    usable = 0
    for segment in segments:
        reasons = [code for code, _ in findings]
        if capability is not None and not capability.covers(
            segment.start_ns, segment.end_ns
        ):
            reasons.append("no_coverage")
        status = "usable" if not reasons else "missing"
        if (
            status == "missing"
            and requirement.missing == "exclude"
            and reasons == ["no_coverage"]
        ):
            status = "excluded"
        usable += status == "usable"
        rows.append({**asdict(segment), "status": status, "reasons": reasons})
    missing = [row for row in rows if row["status"] != "usable"]
    gaps = (
        []
        if findings or not missing
        else [("no_coverage", f"{len(missing)} segment(s)")]
    )
    passed = not findings and usable > 0
    if requirement.missing != "exclude":
        passed = passed and not missing
    return {
        "passed": passed,
        "denominator": len(segments),
        "usable": usable,
        "segments": rows,
        "gaps": _describe(gaps),
    }


def preflight(target, nodes, requirements, bindings, segments, *, strict=True):
    """Check every purpose against its own historical and live binding.

    ``requirements`` maps a purpose to its requirement; the signal purpose is
    rolled up from the factor DAG rooted at ``target``. ``bindings`` maps
    ``(purpose, role)`` to a ``Capability``. In strict mode a failing purpose
    blocks the backtest; an explicit ``exclude`` missing rule drops uncovered
    segments but keeps them in the denominator.
    """
    if target not in nodes:
        raise ValueError(f"unknown factor node {target}")
    needs = dict(requirements)
    needs["signal"] = collect(target, nodes)
    for purpose in needs:
        if purpose not in PURPOSES:
            raise ValueError(f"unknown purpose {purpose}")
    for key, capability in bindings.items():
        if (
            key[0] not in PURPOSES
            or key[1] not in ROLES
            or not isinstance(capability, Capability)
        ):
            raise ValueError(f"invalid binding {key}")
    segments = sorted(
        segments, key=lambda item: (item.instrument, item.start_ns, item.end_ns)
    )
    purposes = {}
    historical_ok = live_ok = True
    for purpose in sorted(needs):
        requirement = needs[purpose]
        entry = {"requirement": _requirement(requirement)}
        for role in ROLES:
            capability = bindings.get((purpose, role))
            findings, steps = check(requirement, capability, role)
            side = {
                "source": None if capability is None else capability.source,
                "version": None if capability is None else capability.version,
                "capability": _capability(capability),
                "steps": steps,
                "findings": _describe(findings),
            }
            if role == "historical":
                side.update(_historical(requirement, capability, segments, findings))
                historical_ok = historical_ok and side["passed"]
            else:
                side["passed"] = not findings
                live_ok = live_ok and side["passed"]
            entry[role] = side
        purposes[purpose] = entry
    node = nodes[target]
    report = {
        "factor": {
            "name": node.name,
            "version": node.version,
            "proxy_of": node.proxy_of,
        },
        "strict": strict,
        "historical_backtestable": historical_ok,
        "live_applicable": live_ok,
        "blocked": strict and not historical_ok,
        "purposes": purposes,
    }
    return report, digest(encode(report))
