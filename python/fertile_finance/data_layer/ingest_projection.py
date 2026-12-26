"""One reviewed, receipt-bound research partition per source and session."""

from collections.abc import Iterable
from dataclasses import replace
from pathlib import Path
from time import time_ns

from ..core.market_protocol import BarClosed, Event, Gap
from ..core.research_dataset import EquityBarRecord
from .history_archive import History
from .ingest_archive import read_sessions
from .research_drive_snapshot import DriveResearchSnapshotPublisher, minute_notional
from .source_plan import Access, Candidate, Plan, grants_by_id, verify


def _project(record: bytes, item: Candidate) -> EquityBarRecord:
    event = Event.from_json(record)
    bar = event.payload
    if event.exchange_ts is None or not isinstance(bar, (Gap, BarClosed)):
        raise ValueError("expected a verified equity minute")
    fields = {}
    if isinstance(bar, BarClosed):
        fields = dict(
            open_px=bar.open.decimal,
            high_px=bar.high.decimal,
            low_px=bar.low.decimal,
            close_px=bar.close.decimal,
            volume_qty=bar.volume.decimal,
            amount_notional=minute_notional(bar.close.decimal, bar.volume.decimal),
        )
    return EquityBarRecord(
        instrument_id=item.key,
        listing_root=item.key.rpartition(".")[0],
        frequency="1m",
        timezone="America/New_York",
        calendar="XNYS",
        adjustment_basis=item.series.basis,
        corporate_action_revision="unverified",
        exchange_ts_ns=event.exchange_ts.integer,
        first_available_ts_ns=event.first_available_ts.integer,
        recorded_ts_ns=event.receive_ts.integer,
        gap_status="bar" if fields else "settled_sparse",
        **fields,
    )


def project_minutes(base: Path, history: History, plan: Plan, access: Iterable[Access]):
    """Stream one segment at a time. Never promote supplier corrections to PIT."""
    grants = tuple(access)
    items = verify(plan, grants, checked_ns=time_ns())
    req = plan.request
    pages = read_sessions(
        base,
        history,
        req.key,
        req.start,
        req.end,
        seed="",
        broker="",
        plan=plan,
        access=grants,
    )
    for item, (part, records) in zip(items, pages, strict=True):
        if item.receipt is None or item.window.day != part.session.day:
            raise ValueError("verify both archive replicas before projection")
        yield item, tuple(_project(raw, item) for raw in records)


def publish_minutes(
    base: Path,
    history: History,
    plan: Plan,
    access: Iterable[Access],
    *,
    publisher: DriveResearchSnapshotPublisher,
    export_target: str,
):
    """Explicit publication, separate from resolve/read. Return verified snapshot refs."""
    rights = grants_by_id(access)
    for item, records in project_minutes(base, history, plan, rights.values()):
        policy = rights[item.feed, item.series.license].policy
        report = publisher.publish_dataset(
            kind="dataset_bars",
            object_id=f"feeds/{item.feed.source}/{item.job_key}",
            version=item.ref.version,
            source=item.feed.source,
            license_policy=policy,
            dev_cutoff_ns=plan.request.cutoff_ns,
            rows=records,
            frequency="1m",
            export_target=export_target,
            dependencies=(item.ref,),
            topics=("minute_history", item.series.basis),
        )
        manifest = report.dev_manifest
        if (
            not manifest
            or report.dev_rows_published != len(records)
            or report.holdout_manifest
        ):
            raise ValueError("expected one verified visible research partition")
        yield replace(item, snapshot=manifest.envelope.ref)
