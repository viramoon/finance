"""Publisher-supplied cleaning counts and independent checks on the received data.

The optional report is a statement from the publisher of the approved object.
A matching hash binds its bytes. It does not by itself certify original sourcing.
"""

from ..lab_files import digest
from .data import PRICE, require, utc
from .cleaning import read_cleaning


def audit(q, *, require_cleaning=False, expected_cleaning=None, observations=False):
    """Audit the selected slice. Keep publisher totals distinct from selected counts."""
    e = q.manifest.envelope
    report = read_cleaning(q.transport, q.manifest)
    require(not require_cleaning or report is not None, "missing cleaning evidence")
    require(
        expected_cleaning is None or (report and digest(report) == expected_cleaning),
        "unexpected cleaning report",
    )
    observed = []
    facts = {}
    if (
        q.ref.kind == "dataset_bars"
        and q.manifest.frequency in ("1d", "1m")
        and (not observations or set(PRICE.values()) <= set(q.fields))
    ):
        minute = q.manifest.frequency == "1m"
        # Historical minute mirrors have always been inspectable. Certify
        # their clock explicitly while keeping late slices observation-only.
        q.sessions(
            audit=observed,
            facts=facts,
            minute=minute,
            observations=observations or minute,
        )
        facts["usage"] = (
            "observations_only"
            if observations or facts["late_for_next_open"]
            else "audit_before_backtest"
        )
        facts["checks"] = [
            "calendar",
            "ohlcv",
            "unique_sessions",
            "gaps",
            "price_basis",
            "clock_checked" if facts["late_for_next_open"] else "visible_before_open",
        ]
    else:
        observed = [(t, t, v, r["recorded_ts_ns"]) for t, v, r in q._read(q.fields)]
        facts["checks"] = ["event_time", "available_time", "recorded_time"]
        if observations:
            facts["usage"] = "observations_only"
    q.recheck()
    return dict(
        domain=q.ref.id,
        source=e.source,
        manifest=q.manifest.manifest_digest,
        digest=q.ref.digest,
        quality=e.quality_status,
        review=e.review_state,
        series=q.request.instrument,
        clock=q.request.clock,
        license=e.license.to_dict(),
        topics=list(e.topics),
        cleaning=report,
        cleaning_sha256=digest(report) if report else None,
        certificate="publisher_report" if report else "not_supplied",
        verified_slice=dict(
            **facts,
            rows=len(observed),
            start=utc(observed[0][0]),
            end=utc(observed[-1][0]),
            received_after_event=sum(r > t for t, _, _, r in observed),
            visible_before_receipt=sum(v < r for _, _, v, r in observed),
            last_received=utc(max(r for _, _, _, r in observed)),
            gap_summary=dict(q.manifest.gap_summary),
            as_of=utc(q.at),
        ),
    )


def cleaning_exhibits(queries):
    """Carry a pinned publisher receipt in a reviewed round without any input records."""
    from .forms import exhibit

    out = []
    for alias, q in queries.items():
        c = q.cleaning
        if c:
            out.append(
                [
                    alias,
                    c["input_rows"],
                    c["output_rows"],
                    sum(c["excluded"].values()),
                    "、".join(f"{k} {v}" for k, v in c["excluded"].items())[:500]
                    or "无",
                    len(c["checks"]),
                    q.request.cleaning_sha256,
                ]
            )
    if not out:
        return []
    return [
        exhibit(
            kind="table",
            title="清洗与复验凭据",
            description="列出已锁定的发布方清洗凭据。行数为开发对象全量，研究区间另计。文件摘要用于复验内容，无法单独证明来源。",
            columns=[
                ("别名", "text"),
                ("输入", "count"),
                ("发布", "count"),
                ("剔除", "count"),
                ("原因", "text"),
                ("规则数", "count"),
                ("凭据摘要", "text"),
            ],
            rows=out,
        )
    ]
