"""Paper observation gate on completed NY sessions. No trading actions."""

from decimal import Decimal as D
from fractions import Fraction
import json
from typing import TypedDict

from .analysis import TESTS, merge_audit, ratio
from .store import sessions

PAIRS = tuple(f"{a}_{b}" for a, b in TESTS)


class Report(TypedDict):
    passed: bool
    sessions: list[dict]
    minimum: int
    thresholds: dict[str, str]
    comparison: dict


def coverage_details(c):
    return dict(
        reverse_coverage=ratio(c["matched"], c["base"]),
        unmatched_base=c["base"] - c["matched"],
        unmatched_other=c["other"] - c["matched"],
    )


def meets(numerator, denominator, threshold):
    """Compare raw evidence exactly, independently of display rounding."""
    if numerator is None or denominator is None or D(denominator) <= 0:
        return False
    return Fraction(D(numerator)) >= Fraction(D(denominator)) * Fraction(threshold)


def check(
    db,
    root,
    start,
    end,
    pair,
    *,
    minimum=1,
    coverage="0.95",
    agreement="0.9",
    weighted="0.9",
) -> Report:
    limits = {
        "coverage": D(coverage),
        "agreement": D(agreement),
        "weighted": D(weighted),
    }
    if (
        not 1 <= minimum <= 1_000_000_000
        or pair not in PAIRS
        or any(not v.is_finite() or not 0 <= v <= 1 for v in limits.values())
    ):
        raise ValueError("invalid acceptance threshold")
    inspected = []
    for s in sessions(start, end):
        day = str(s.day)
        record = db.execute(
            """SELECT r.body,d.day IS NOT NULL FROM reports r
            LEFT JOIN dirty d USING(day,root) WHERE r.day=? AND r.root=?""",
            (day, root),
        ).fetchone()
        issues = []
        detail = {}
        if record is None:
            issues.append("missing_session")
        else:
            report = json.loads(record[0])
            if record[1]:
                issues.append("pending")
            c = next(row for row in report["comparisons"] if row["pair"] == pair)
            detail = dict(
                **coverage_details(c),
                base=c["base"],
                other=c["other"],
                matched=c["matched"],
                signed=c["signed"],
                effective=c["effective"],
                quote_rate=c["quote_rate"],
                interruptions=report["interruptions"],
                stream_open=report.get("stream_open"),
                stream_invalid=report.get("stream_invalid"),
                max_weight=c["max_weight"],
                unknown=report["trades"] - report["signed"],
                **{k: c[k] for k in limits},
            )
            for key in ("rejected", "conflicts", "source_conflicts", "interruptions"):
                if report[key]:
                    issues.append(key)
            for method in pair.split("_"):
                if method == "live":
                    if report["interruptions"] is None:
                        issues.append("unknown_interruptions")
                    if report.get("stream_open") is not False:
                        issues.append(
                            "unclosed_stream"
                            if report.get("stream_open")
                            else "unknown_stream"
                        )
                    if report.get("stream_invalid"):
                        issues.append("stream_invalid")
                    if not report["live"]:
                        issues.append("no_live")
                    continue
                task = next((r for r in report["sources"] if r["kind"] == method), None)
                if not task or task["ready"] + task["empty"] != task["total"]:
                    issues.append(f"{method}_incomplete")
            if not meets(c["matched"], c["base"], limits["coverage"]):
                issues.append("reverse_coverage")
            if c["signed"] < minimum:
                issues.append("insufficient_sample")
            counts = {
                "coverage": ("matched", "other"),
                "agreement": ("agreed", "signed"),
                "weighted": ("agreed_premium", "premium"),
            }
            for metric, (numerator, denominator) in counts.items():
                if c[metric] is None or not meets(
                    c.get(numerator), c.get(denominator), limits[metric]
                ):
                    issues.append(metric)
        inspected.append(dict(day=day, issues=issues, **detail))
    merged = merge_audit(
        json.loads(row[0])
        for row in db.execute(
            "SELECT body FROM checks WHERE root=? AND day BETWEEN ? AND ?",
            (root, str(start), str(end)),
        )
    )
    combined = next(x for x in merged["comparisons"] if x["pair"] == pair)
    return Report(
        passed=bool(inspected) and not any(day["issues"] for day in inspected),
        sessions=inspected,
        minimum=minimum,
        thresholds={k: str(v) for k, v in limits.items()},
        comparison={**combined, **coverage_details(combined)},
    )
