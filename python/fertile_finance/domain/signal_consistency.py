"""Compare one factor's signal from two sources at shared decision times.

Each side keeps its own observations; nothing is stitched and no side is
switched in for the other. At a decision time ``T`` a side contributes only
the latest observation with ``visible_ns <= T``, so a late update or a later
correction never rewrites an earlier decision. An observation whose value is
``None`` (a gap, a book still warming up, a thin side) is missing on that
side. Missing on both sides is reported as such and is never agreement.
"""

from dataclasses import dataclass
from decimal import Decimal

from ..core.book_granularity import BASES, VOLUME_SCOPES
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import digest, encode

ZERO = Decimal(0)


@dataclass(frozen=True)
class Source:
    """The comparable definition of one side. Windows are half-open ns ranges."""

    name: str
    version: str
    start_ns: int
    end_ns: int
    session: str
    unit: str
    basis: str
    volume_scope: str

    def __post_init__(self):
        if not self.name or not self.version or not 0 <= self.start_ns < self.end_ns:
            raise ValueError("source needs a name, version and non-empty window")
        if self.basis not in BASES or self.volume_scope not in VOLUME_SCOPES:
            raise ValueError("unknown basis or volume scope")


@dataclass(frozen=True)
class Policy:
    """Declared by the strategy before the comparison is run."""

    min_common: int
    tolerance: Decimal
    threshold: Decimal = ZERO

    def __post_init__(self):
        if type(self.min_common) is not int or self.min_common < 1:
            raise ValueError("minimum common sample must be a positive integer")
        for value in (self.tolerance, self.threshold):
            if not isinstance(value, Decimal) or not value.is_finite():
                raise ValueError("tolerance and threshold must be finite Decimals")
        if self.tolerance < 0:
            raise ValueError("tolerance must be non-negative")


def as_of(observations, decision_ns):
    """The observation visible at ``decision_ns``; later arrivals win ties by order."""
    chosen = None
    for observation in observations:
        if observation.visible_ns <= decision_ns and (
            chosen is None or observation.visible_ns >= chosen.visible_ns
        ):
            chosen = observation
    return chosen


def signal(value, threshold=ZERO):
    if value is None:
        return None
    return 1 if value > threshold else -1 if value < threshold else 0


def _preconditions(a, b):
    reasons = []
    for name in ("session", "unit"):
        if getattr(a, name) != getattr(b, name):
            reasons.append(f"{name}_mismatch")
    if a.basis != b.basis:
        reasons.append("basis_conflict")
    if "unknown" in (a.volume_scope, b.volume_scope):
        reasons.append("volume_scope_unknown")
    elif a.volume_scope != b.volume_scope:
        reasons.append("volume_scope_conflict")
    return reasons


def _text(value):
    return None if value is None else str(value)


def compare(a, a_observations, b, b_observations, decisions, policy):
    """Report coverage, deviation, flips and the first divergence; returns (report, digest)."""
    low, high = max(a.start_ns, b.start_ns), min(a.end_ns, b.end_ns)
    decisions = sorted(set(decisions))
    names = (
        "outside_overlap",
        "common",
        "agree",
        "flips",
        "missing_a",
        "missing_b",
        "both_missing",
    )
    counts = {"decisions": len(decisions), **dict.fromkeys(names, 0)}
    report = {
        "sources": {
            side: {"name": item.name, "version": item.version}
            for side, item in (("a", a), ("b", b))
        },
        "policy": {
            "min_common": policy.min_common,
            "tolerance": str(policy.tolerance),
            "threshold": str(policy.threshold),
        },
        "overlap": [low, high] if low < high else None,
        "counts": counts,
        "max_deviation": None,
        "first_divergence": None,
        "rows": [],
    }
    reasons = _preconditions(a, b)
    if low >= high:
        reasons.append("no_overlap")
    if reasons:
        report.update(status="unverified", reasons=reasons)
        return report, digest(encode(report))
    widest = None
    for decision in decisions:
        if not low <= decision < high:
            counts["outside_overlap"] += 1
            continue
        left, right = as_of(a_observations, decision), as_of(b_observations, decision)
        va = None if left is None else left.value
        vb = None if right is None else right.value
        sa, sb = signal(va, policy.threshold), signal(vb, policy.threshold)
        row = {
            "decision_ns": decision,
            "a": _text(va),
            "b": _text(vb),
            "a_signal": sa,
            "b_signal": sb,
        }
        if va is None and vb is None:
            counts["both_missing"] += 1
            row["state"] = "both_missing"
        elif va is None:
            counts["missing_a"] += 1
            row["state"] = "missing_a"
        elif vb is None:
            counts["missing_b"] += 1
            row["state"] = "missing_b"
        else:
            counts["common"] += 1
            deviation = abs(RESEARCH_CONTEXT.subtract(va, vb))
            widest = deviation if widest is None else max(widest, deviation)
            row["deviation"] = str(deviation)
            if sa == sb:
                counts["agree"] += 1
                row["state"] = "agree" if deviation <= policy.tolerance else "deviates"
            else:
                counts["flips"] += 1
                row["state"] = "flip"
            if row["state"] != "agree" and report["first_divergence"] is None:
                report["first_divergence"] = dict(row)
        report["rows"].append(row)
    report["max_deviation"] = _text(widest)
    if counts["common"] < policy.min_common:
        report.update(status="unverified", reasons=["insufficient_common_sample"])
    elif report["first_divergence"] is not None:
        report.update(status="diverged", reasons=[])
    else:
        report.update(status="verified", reasons=[])
    return report, digest(encode(report))
