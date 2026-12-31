"""Publisher-supplied cleaning counts and independent checks on the received data.

The optional report is a statement from the publisher of the approved object.
A matching hash binds its bytes. It does not by itself certify original sourcing.
"""

from collections import Counter

from ...core.research_dataset import MONETARY_QUANTITY_ROLES
from ...data_layer.research_drive_snapshot import EXTENDED_GAP_STATUSES
from ..lab_files import digest
from . import option_observations
from .data import PRICE, require, utc
from .cleaning import read_cleaning


def _coverage(request, rows, fields, joint_fields, *, optional=()):
    """Describe visible events, not expected trading sessions or aligned signals."""
    gaps = Counter()
    counts = {name: dict(available=0, missing=0, null=0) for name in fields}
    joint = 0
    for _, _, row in rows:
        if "gap_status" in row:
            require(row["gap_status"] in EXTENDED_GAP_STATUSES, "unknown gap status")
            gaps[row["gap_status"]] += 1
        usable = row.get("gap_status", "bar") == "bar"
        if (
            joint_fields
            and usable
            and all(row.get(name) is not None for name in joint_fields)
        ):
            joint += 1
        for name, count in counts.items():
            # Only nested measurements may be absent. Physical projections stay strict.
            if name not in row and name in optional:
                continue
            if row[name] is None:
                count["null"] += 1
            elif usable:
                count["available"] += 1
    for count in counts.values():
        count["missing"] = len(rows) - count["available"]
    first = utc(rows[0][0])[:10]
    last = utc(rows[-1][0])[:10]
    return dict(
        gap_summary=dict(gaps),
        field_counts=counts,
        joint_counts=dict(
            fields=list(joint_fields), available=joint, missing=len(rows) - joint
        )
        if joint_fields
        else None,
        range_coverage=dict(
            requested_start=request.start,
            requested_end=request.end,
            event_start=first,
            event_end=last,
            starts_after_request=first > request.start,
            ends_before_request=last < request.end,
        ),
    )


def audit(
    q,
    *,
    require_cleaning=False,
    expected_cleaning=None,
    observations=False,
    coverage_fields=None,
):
    """Audit the selected slice. Keep publisher totals distinct from selected counts."""
    e = q.manifest.envelope
    report = read_cleaning(q.transport, q.manifest)
    require(not require_cleaning or report is not None, "missing cleaning evidence")
    require(
        expected_cleaning is None or (report and digest(report) == expected_cleaning),
        "unexpected cleaning report",
    )
    fields = [
        c.name
        for c in q.manifest.columns
        if c.name in q.fields and c.semantic_role in MONETARY_QUANTITY_ROLES
    ]
    dataset = option_observations.product(q.manifest)
    native = option_observations.FIELDS.get(dataset or "", ())
    measured = bool(native) and "payload_json" in q.fields and report is not None
    if measured:
        fields.extend(native)
    # Joint coverage is an explicit subset. It never changes how the source is read or checked.
    if coverage_fields is None:
        coverage_fields = ()
    require(
        isinstance(coverage_fields, (tuple, list))
        and len(coverage_fields) <= len(fields)
        and all(isinstance(name, str) and name in fields for name in coverage_fields)
        and len(set(coverage_fields)) == len(coverage_fields),
        "coverage_fields must contain unique projected numeric column names",
    )
    joint_fields = tuple(coverage_fields)
    facts = {}
    if dataset:
        facts["usage"] = "observations_only"
    if native:
        facts["option_dataset"] = dataset
    if (
        q.ref.kind == "dataset_bars"
        and q.manifest.frequency in ("1d", "1m")
        and (not observations or set(PRICE.values()) <= set(q.fields))
    ):
        minute = q.manifest.frequency == "1m"
        observations = observations or dataset == "option_ohlc"
        # Historical minute mirrors have always been inspectable. Certify
        # their clock explicitly while keeping late slices observation-only.
        rows = q._session_rows(
            minute=minute, observations=observations or minute, fields=fields
        )
        q._checked_sessions(
            rows,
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
        facts["checks"] = ["event_time", "available_time", "recorded_time"]
        if measured:
            rows = option_observations.measurements(q, dataset, report, fields)
            facts["checks"].append("option_payload")
        else:
            rows = q._read(q.fields)
        if observations:
            facts["usage"] = "observations_only"
    coverage = _coverage(q.request, rows, fields, joint_fields, optional=native)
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
            **coverage,
            rows=len(rows),
            start=utc(rows[0][0]),
            end=utc(rows[-1][0]),
            received_after_event=sum(r["recorded_ts_ns"] > t for t, _, r in rows),
            visible_before_receipt=sum(v < r["recorded_ts_ns"] for _, v, r in rows),
            last_received=utc(max(r["recorded_ts_ns"] for _, _, r in rows)),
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
