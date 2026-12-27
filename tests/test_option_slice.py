"""Offline: exact two-day slice versus the original zero-cache reader and replay."""

from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.research_dataset import HoldoutContaminationError
from fertile_finance.data_layer.option_slice import (
    Grant,
    Limits,
    Plan,
    Section,
    TaskSlices,
    Window,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    RemoteSnapshotIntegrityError,
    SnapshotLicenseGateError,
    option_quote_from_row,
    pull_research_partitions,
)
from fertile_finance.domain.option_replay import replay
from test_option_replay import A, B, C, T, NEXT, MS, SELL, SPEC, book, q, segment

TASK = "a" * 64
OTHER = replace(C, strike_millis=100125)
AT = B.closes + 10**9
EXPIRES = AT + 10**9
SCOPE = LicensePolicy("synthetic", False, False, True, True, EXPIRES)


def create(root, *, prefer=False, count=48, rows_per=7):
    dev = LocalDirectoryTransport(root / "dev", create=True)
    publisher = DriveResearchSnapshotPublisher(
        dev_transport=dev,
        holdout_transport=LocalDirectoryTransport(root / "hold", create=True),
        state_dir=root / "state",
        prefer_parquet=prefer,
        max_rows_per_partition=rows_per,
    )
    first = segment(
        q(),
        q(
            250,
            18,
            sequence_domain="syn",
            source_sequence=2,
            recorded_ts_ns=T + 300 * MS,
        ),
        q(
            250,
            28,
            sequence_domain="syn",
            source_sequence=1,
            recorded_ts_ns=T + 300 * MS,
        ),
        end=T + 500 * MS,
    )
    last = segment(
        q(0, 3, start=NEXT),
        q(250, 4, start=NEXT, bid_px=D("2.54")),
        session=B,
        start=NEXT,
    )
    rows = [*first.quotes, *last.quotes]
    for i in range(count):
        c = replace(OTHER, strike_millis=OTHER.strike_millis + i)
        rows.extend([q(contract=c), q(contract=c, start=NEXT)])
    result = publisher.publish_dataset(
        kind="dataset_options",
        object_id="synthetic/replay",
        version=2,
        source="synthetic",
        rows=rows[::-1],
        license_policy=SCOPE,
        created_at_ns=AT,
        dev_cutoff_ns=B.closes,
        export_target="local_worker",
        quality_status="synthetic",
    )
    m = result.dev_manifest
    assert m
    wins = tuple(
        Window(
            C,
            str(day.day),
            day.opens,
            day.opens + 10 * MS,
            day.closes + 1,
            (Section.freeze(C, span),),
        )
        for day, span in ((A, first), (B, last))
    )
    return (
        dev,
        m,
        Plan(
            m.envelope.ref,
            m.manifest_digest,
            m.revision_seq,
            m.envelope.source,
            "public",
            "b" * 64,
            wins,
        ),
    )


def authorize(task, plan):
    return Grant(task, plan.fingerprint(), "e" * 64, EXPIRES + 50, allow_full_scan=True)


def evaluate(timeline):
    first = replay(SPEC, timeline, (A,), (SELL,))
    if first.final.quantity == 0:
        return replay(SPEC, timeline, (A, B), (SELL,))
    retry = replace(
        SELL,
        order_id="retry",
        decision_ns=NEXT,
        priority=2,
        quantity=first.final.quantity,
        retry_of="exit",
    )
    return replay(SPEC, timeline, (A, B), (SELL, retry))


def reference(dev, plan):
    raw = pull_research_partitions(
        dev, plan.ref, at_ns=AT, execution_venue="local_worker"
    )
    spans = []
    for w in plan.windows:
        for section in w.sections:
            span = section.span
            rows = tuple(
                option_quote_from_row(row)
                for row in raw.rows
                if row["contract_id"] == C.contract_id
                and span.start <= row["quote_ts_ns"] < span.stop
            )
            spans.append(replace(span, quotes=rows))
    return evaluate(book(spans=tuple(spans), clock=plan.clock))


class SliceTest(unittest.TestCase):
    def root(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return Path(tmp.name)

    def test_entire_replay_matches_independent_full_scan_in_both_formats(self):
        for prefer in (False, True):
            dev, m, plan = create(self.root(), prefer=prefer)
            expected = reference(dev, plan)
            self.assertEqual(expected.final.quantity, 2)
            self.assertEqual(expected.unsettled_days, (A.day, B.day))
            with TaskSlices(
                TASK, dev, authorize, now=lambda: AT, limits=Limits(partition_rows=7)
            ) as local:
                full = local.read(plan, full_scan=True)
                cold = local.read(plan)
                warm = local.read(plan)
                for view in (full, cold, warm):
                    self.assertEqual(evaluate(view.books[C.contract_id]), expected)
                    self.assertEqual(
                        view.gaps, ((C.contract_id, T + 500 * MS, A.closes + 1),)
                    )
                    self.assertEqual(
                        view.receipt.output_sha256, cold.receipt.output_sha256
                    )
                    self.assertEqual(view.receipt.selected_rows, 5)
                    self.assertGreater(view.receipt.metadata_bytes, 0)
                    self.assertLessEqual(view.receipt.max_chunk_rows, 7)
                    self.assertIsNone(view.receipt.supplement()["cost_usd"])
                self.assertEqual(full.receipt.chunks, len(m.partitions))
                self.assertEqual(full.receipt.decoded_rows, 101)
                self.assertEqual(full.receipt.held_bytes, 0)
                self.assertGreater(cold.receipt.chunks, 1)
                self.assertGreater(cold.receipt.downloaded_bytes, 0)
                self.assertEqual(cold.receipt.held_bytes, warm.receipt.reused_bytes)
                self.assertEqual(
                    (
                        warm.receipt.mode,
                        warm.receipt.downloaded_bytes,
                        warm.receipt.decoded_rows,
                    ),
                    ("hit", 0, 0),
                )
                self.assertNotEqual(cold.receipt.attempt_id, warm.receipt.attempt_id)
                self.assertIsNotNone(cold.receipt.build_ns)
                self.assertIsNotNone(warm.receipt.reread_ns)
                # Returned timelines are independent. Never expose a mutable cached object.
                cold.books[C.contract_id].clock = "changed"
                self.assertEqual(local.read(plan).books[C.contract_id].clock, "public")
                self.assertEqual(reference(dev, plan), expected)
            with self.assertRaises(PermissionError):
                local.read(plan)

    def test_different_selections_revision_and_clock(self):
        dev, _, plan = create(self.root(), count=3)
        with TaskSlices(TASK, dev, authorize, now=lambda: AT) as task:
            task.read(plan)
            for changed in (
                replace(plan, clock="recorded"),
                replace(plan, quality_sha256="7" * 64),
            ):
                view = task.read(changed)
                self.assertEqual(view.receipt.mode, "build")
                self.assertEqual(
                    evaluate(view.books[C.contract_id]), reference(dev, changed)
                )
            # An uncovered different strike does not borrow a same-root quote.
            w = replace(plan.windows[0], contract=OTHER, sections=())
            other = task.read(replace(plan, windows=(w,)))
            self.assertEqual(other.receipt.mode, "build")
            self.assertEqual(set(other.books), {OTHER.contract_id})
            self.assertEqual(
                other.books[OTHER.contract_id].at(T, max_age_ns=MS).issue,
                "coverage_gap",
            )
            for drift in (
                replace(plan, revision=2),
                replace(plan, source="other"),
                replace(plan, manifest_digest="sha256:" + "5" * 64),
            ):
                with self.assertRaises(RemoteSnapshotIntegrityError):
                    task.read(drift)
            with self.assertRaises(HoldoutContaminationError):
                task.read(
                    replace(
                        plan, windows=(replace(plan.windows[1], stop_ns=B.closes + 2),)
                    )
                )
            first = plan.windows[0]
            partial = replace(first, sections=(replace(first.sections[0], count=2),))
            with self.assertRaises(RemoteSnapshotIntegrityError):
                task.read(replace(plan, windows=(partial,)))
            with self.assertRaises(ValueError):
                replace(plan, fields=("bid_px",))

    def test_batch_two_strikes_and_mismatched_quantity_at_equal_count(self):
        dev, _, plan = create(self.root(), count=6, rows_per=2)
        first = plan.windows[0]
        other = replace(
            first,
            contract=OTHER,
            sections=(Section.freeze(OTHER, segment(q(contract=OTHER))),),
        )
        batch = replace(plan, windows=(*plan.windows, other))
        with TaskSlices(TASK, dev, authorize, now=lambda: AT) as task:
            result = task.read(batch)
            self.assertEqual(set(result.books), {C.contract_id, OTHER.contract_id})
            self.assertEqual(result.receipt.selected_rows, 6)
            self.assertEqual(
                evaluate(result.books[C.contract_id]), reference(dev, plan)
            )
            wrong = replace(
                other,
                sections=(Section.freeze(OTHER, segment(q(size=18, contract=OTHER))),),
            )
            with self.assertRaises(RemoteSnapshotIntegrityError):
                task.read(replace(plan, windows=(*plan.windows, wrong)))
            self.assertEqual(task.read(batch).receipt.mode, "build")

    def test_revocation_expiration_restart_and_foreign_task(self):
        dev, _, plan = create(self.root(), count=2)
        grant = authorize(TASK, plan)
        now = AT

        def current(_, p):
            return grant

        with TaskSlices(TASK, dev, current, now=lambda: now) as task:
            task.read(plan)
            grant = replace(grant, generation_sha256="9" * 64)
            self.assertEqual(task.read(plan).receipt.mode, "build")
            grant = replace(grant, task_sha256="f" * 64)
            with self.assertRaises(PermissionError):
                task.read(plan)
            grant = authorize(TASK, plan)
            self.assertEqual(task.read(plan).receipt.mode, "build")
            with patch(
                "fertile_finance.data_layer.option_slice.os.getpid", return_value=-1
            ):
                with self.assertRaises(PermissionError):
                    task.read(plan)
            now = EXPIRES
            with self.assertRaises(SnapshotLicenseGateError):
                task.read(plan)
            now += 51
            with self.assertRaises(PermissionError):
                task.read(plan)
        with TaskSlices(TASK, dev, authorize, now=lambda: AT) as restart:
            self.assertEqual(restart.read(plan).receipt.mode, "build")
        grants = iter([authorize(TASK, plan), authorize(TASK, plan), None])
        with TaskSlices(TASK, dev, lambda *_: next(grants), now=lambda: AT) as revoked:
            with self.assertRaises(PermissionError):
                revoked.read(plan)
            assert revoked.last is not None
            self.assertEqual(revoked.last.status, "blocked")

    def test_chunk_and_retention_limits_and_digest_before_use(self):
        root = self.root()
        dev, m, plan = create(root, count=5)
        for limits in (
            Limits(partition_rows=2),
            Limits(partition_bytes=2),
            Limits(retained_rows=4),
            Limits(retained_bytes=8),
            Limits(windows=1),
        ):
            with TaskSlices(
                TASK, dev, authorize, now=lambda: AT, limits=limits
            ) as task:
                with self.assertRaises(MemoryError):
                    task.read(plan)
        restrict = replace(authorize(TASK, plan), allow_full_scan=False)
        with TaskSlices(TASK, dev, lambda *_: restrict, now=lambda: AT) as task:
            with self.assertRaises(PermissionError):
                task.read(plan, full_scan=True)
            task.read(plan)
            target = root / "dev" / m.partitions[0].relpath
            target.write_bytes(b"bad")
            with self.assertRaises(RemoteSnapshotIntegrityError):
                reference(dev, plan)
        with TaskSlices(TASK, dev, authorize, now=lambda: AT) as task:
            with self.assertRaises(RemoteSnapshotIntegrityError):
                task.read(plan)


def benchmark():
    """Equal work, one cold and two further attempts per path, including every replay."""
    from time import perf_counter_ns
    from fertile_finance.core.research_plan import encode

    with TemporaryDirectory() as tmp:
        dev, _, plan = create(Path(tmp), count=512, rows_per=64)
        expected = reference(dev, plan)
        for full in (True, False):
            total = 0
            attempts = []
            with TaskSlices(TASK, dev, authorize, now=lambda: AT) as task:
                for _ in range(3):
                    t0 = perf_counter_ns()
                    view = task.read(plan, full_scan=full)
                    t1 = perf_counter_ns()
                    if evaluate(view.books[C.contract_id]) != expected:
                        raise ValueError("account path changed")
                    t2 = perf_counter_ns()
                    total += t2 - t0
                    attempts.append(
                        dict(**view.receipt.supplement(), replay_and_verify_ns=t2 - t1)
                    )
            print(
                encode(
                    dict(
                        schema="synthetic-slice-comparison.v1",
                        total_ns=total,
                        attempts=attempts,
                    )
                ).decode()
            )


if __name__ == "__main__":
    benchmark()
