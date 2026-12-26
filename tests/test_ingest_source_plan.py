"""Local synthetic ledgers. No subscription, account or remote history service."""

import json
import sqlite3
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
from unittest.mock import patch

import test_market_ingest as fixture
from fertile_finance.core.market_protocol import AssetKind, Capability, Instrument
from fertile_finance.core.object_ref import LicensePolicy, ObjectRef
from fertile_finance.core.research_dataset import (
    PitLookaheadError,
    PitUniverseMembershipEntry,
    validate_pit_equity_slice,
)
from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_partitions import MINUTE, Series
from fertile_finance.data_layer.ingest_archive import (
    plan_minutes,
    publish,
    read_sessions,
)
from fertile_finance.data_layer.ingest_minutes import MINUTES, ledger, session_for
from fertile_finance.data_layer.ingest_projection import (
    project_minutes,
    publish_minutes,
)
from fertile_finance.data_layer.ingest_status import (
    _classify_history_series_to_source,
    _read_research_snapshot_watermarks,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    extract_minutes_ledger_bars,
)
from fertile_finance.data_layer.source_plan import (
    GLBX,
    MACRO,
    NQB,
    OPTION_OI,
    SEED,
    TRADES,
    UTP_CTA,
    Access,
    Candidate,
    Request,
    Window,
    coverage,
    equity_windows,
    plan_backfill,
    progress,
    read_synthetic,
    resolve,
    session_date,
    verify,
)


class SourceRegression(unittest.TestCase):
    def test_summer_ledger_cannot_be_promoted_to_point_in_time_split(self):
        day = date(2025, 7, 3)
        calendar = session_for(day)
        path = Path(self.enterContext(TemporaryDirectory())) / "minutes-v1.sqlite"
        bars = {
            str(i): dict(
                open="1.25", high="2", low="1", close="1.500000001", volume="5"
            )
            for i in range(571, 781)
        }
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("CREATE TABLE handoff (id INTEGER, imported_ns INTEGER)")
            db.execute("INSERT INTO handoff VALUES (1, ?)", (calendar.closes,))
            db.execute("""CREATE TABLE jobs (day TEXT, symbol TEXT, venue TEXT, source TEXT,
                state TEXT, cause TEXT, expected INTEGER, actual INTEGER, updated_ns INTEGER, daily TEXT, bars BLOB)""")
            db.execute(
                """INSERT INTO jobs VALUES (?, 'TEST', 'ARCA', 'ibkr', 'complete',
                           null, 210, 210, ?, null, ?)""",
                (str(day), calendar.closes, json.dumps(bars)),
            )
        records = extract_minutes_ledger_bars(path)
        self.assertEqual(records[0].adjustment_basis, "split_adjusted")
        self.assertEqual(records[-1].exchange_ts_ns, calendar.closes)
        member = PitUniverseMembershipEntry(
            "TEST.ARCA", "TEST", calendar.opens, calendar.opens, calendar.opens, True
        )
        with self.assertRaisesRegex(PitLookaheadError, "independent PIT"):
            validate_pit_equity_slice(
                records, cutoff_ns=calendar.closes, memberships=[member]
            )
        with self.assertRaises(ValueError):
            extract_minutes_ledger_bars(path, adjustment_basis="point_in_time_split")


def grant(feed):
    return Access(
        feed,
        LicensePolicy(feed.source + "-approved", False, False, False, True),
        True,
        True,
    )


class PlannerTests(unittest.TestCase):
    def setUp(self):
        self.day = date(2025, 7, 3)
        (self.window,) = equity_windows(self.day, self.day)
        self.close = self.window.spans[-1][1]
        self.req = Request(
            "SPY.ARCA",
            AssetKind.ETF,
            self.day,
            self.day,
            self.close,
            basis="raw_unadjusted",
        )
        self.access = tuple(
            map(grant, (TRADES, SEED, NQB, UTP_CTA, OPTION_OI, MACRO, GLBX))
        )

    def candidate(
        self,
        feed,
        *,
        kind="dataset_bars",
        request=None,
        window=None,
        payload=b"synthetic",
    ):
        req = request or self.req
        series = Series(
            feed.source,
            feed.product,
            req.channel,
            grant(feed).policy.license_id,
            "v1",
            None,
            req.basis,
        )
        ref = ObjectRef(
            kind,
            f"test/{feed.stream.lower()}",
            1,
            "sha256:" + sha256(payload).hexdigest(),
        )
        return Candidate(
            series,
            feed.stream,
            req.key,
            req.key.split(".")[0],
            req.asset,
            window or self.window,
            ref,
            req.cutoff_ns,
            req.cutoff_ns,
            synthetic=True,
        )

    def plan(self, req, *items, **kwargs):
        return resolve(req, items, self.access, checked_ns=self.close, **kwargs)

    def test_f1_identity_and_per_operation_rights(self):
        instrument = Instrument.from_dict(
            dict(
                schema_version="1.0",
                instrument_id="SPY.ARCA",
                asset_kind="etf",
                venue="ARCA",
                quote_currency="USD",
                tick_size="0.01",
                lot_size="1",
                contract_multiplier="1",
                settlement_kind="physical",
                settlement_currency="USD",
                calendar_id="XNYS",
                supplier_symbols=[
                    dict(source=NQB.source, product=NQB.product, symbol="SPY")
                ],
            )
        )
        capability = Capability.from_dict(
            dict(
                schema_version="1.0",
                source=NQB.source,
                product=NQB.product,
                message_kinds=["bar_closed"],
                max_depth=0,
                can_backfill=False,
                delay_tier="replay",
            )
        )
        req = Request.from_f1(
            instrument,
            capability,
            NQB,
            start=self.day,
            end=self.day,
            cutoff_ns=self.close,
            basis="raw_unadjusted",
        )
        part = self.candidate(NQB)
        self.assertEqual(self.plan(req, part).segments[0].selected, part)
        with self.assertRaisesRegex(ValueError, "supplier symbol"):
            self.plan(req, replace(part, vendor_symbol="OTHER"))
        with self.assertRaisesRegex(ValueError, "F1"):
            Request.from_f1(instrument, capability, SEED)
        only_live = replace(grant(NQB), operations=("live",))
        self.assertEqual(
            resolve(req, [part], [only_live], checked_ns=self.close).segments[0].gap,
            "unauthorized",
        )

    def test_explicit_and_preferred_streams_do_not_fall_back_or_sum_volume(self):
        local = self.candidate(NQB)
        combined = self.candidate(UTP_CTA)
        req = replace(self.req, volume="consolidated")
        self.assertEqual(self.plan(req, local).segments[0].gap, "coverage_mismatch")
        self.assertEqual(
            self.plan(self.req, local, combined).segments[0].gap, "ambiguous_source"
        )
        self.assertEqual(self.plan(req, local, combined).segments[0].selected, combined)
        plan = self.plan(replace(req, feed=UTP_CTA), local, combined, preferred=NQB)
        self.assertEqual(plan, self.plan(replace(req, feed=UTP_CTA), combined, local))
        self.assertEqual(plan.segments[0].selected, combined)
        self.assertEqual(
            self.plan(req, combined, preferred=NQB).segments[0].gap, "coverage_mismatch"
        )
        self.assertEqual(
            self.plan(self.req, local, combined, preferred=NQB).segments[0].selected,
            local,
        )
        self.assertEqual(
            read_synthetic(
                plan, self.access, {combined.ref: b"synthetic"}, checked_ns=self.close
            ),
            ((combined, b"synthetic"),),
        )
        with self.assertRaises(ValueError):
            read_synthetic(
                plan, self.access, {combined.ref: b"modified"}, checked_ns=self.close
            )
        broker_req = replace(self.req, basis="split_adjusted")
        broker = self.candidate(TRADES, request=broker_req)
        self.assertNotEqual(local.job_key, broker.job_key)
        self.assertEqual(
            self.plan(broker_req, broker, local).segments[0].selected, broker
        )
        with self.assertRaisesRegex(ValueError, "unsupported"):
            local.require_legacy_writer()
        with self.assertRaises(ValueError):
            replace(self.req, asset=AssetKind.INDEX)
        with self.assertRaises(ValueError):
            replace(self.req, version="current")

    def test_missing_partition_requires_eligible_product_and_immutable_version(self):
        item = self.candidate(SEED)
        with self.assertRaisesRegex(ValueError, "conflicting digests"):
            self.plan(
                self.req,
                item,
                replace(
                    self.candidate(SEED, payload=b"changed"),
                    recorded_ns=self.close + MINUTE,
                ),
            )
        req = replace(self.req, feed=SEED)
        inactive = resolve(req, [], [], checked_ns=self.close)
        self.assertEqual(
            plan_backfill(inactive), ((self.day, "review", "unauthorized"),)
        )
        self.assertEqual(
            self.plan(replace(req, version=2)).segments[0].gap, "version_unavailable"
        )
        self.assertEqual(
            self.plan(replace(req, feed=NQB)).segments[0].gap, "unsupported"
        )

    def test_visibility_version_and_grants_are_independent(self):
        one = self.candidate(NQB)
        two = replace(
            one, ref=replace(one.ref, version=2), recorded_ns=self.close + MINUTE
        )
        plan = self.plan(self.req, two, one)
        next_req = replace(self.req, cutoff_ns=self.close + MINUTE)
        self.assertEqual(self.plan(next_req, two, one).segments[0].selected, two)
        self.assertEqual(
            self.plan(replace(next_req, version=1), two, one).segments[0].selected, one
        )
        self.assertEqual(
            verify(plan, self.access, checked_ns=self.close + MINUTE), (one,)
        )
        self.assertEqual(
            self.plan(replace(next_req, version=1), one, two, preferred=SEED)
            .segments[0]
            .selected,
            one,
        )
        self.assertEqual(self.plan(self.req, two).segments[0].gap, "not_visible")
        self.assertEqual(
            self.plan(replace(self.req, visibility="public"), two).segments[0].selected,
            two,
        )
        active = grant(NQB)
        with patch("socket.socket.connect", side_effect=AssertionError) as network:
            for rule, reason in (
                (replace(active, configured=False), "disabled"),
                (replace(active, synthetic=False), "unsupported"),
                (
                    replace(active, policy=replace(active.policy, revoked=True)),
                    "unauthorized",
                ),
                (
                    replace(
                        active, policy=replace(active.policy, expires_at_ns=self.close)
                    ),
                    "unauthorized",
                ),
            ):
                check = resolve(self.req, [one], [rule], checked_ns=self.close)
                self.assertEqual(coverage(check)[0].gap, reason)
                with self.assertRaises(ValueError):
                    verify(plan, [rule], checked_ns=self.close)
            network.assert_not_called()

    def test_overnight_maintenance_and_independent_procurement(self):
        # Synthetic CME trade date. Two open intervals straddle midnight.
        opening = self.close - 24 * 60 * MINUTE
        overnight = Window(
            self.day,
            "xcme-test-v2",
            ((opening, opening + 900 * MINUTE), (opening + 960 * MINUTE, self.close)),
        )
        self.assertEqual(overnight.expected_minutes, 1380)
        self.assertFalse(overnight.contains_close(opening + 901 * MINUTE))
        self.assertTrue(overnight.contains_close(opening + MINUTE))
        self.assertEqual(session_date(opening + MINUTE, [overnight]), self.day)
        self.assertIsNone(session_date(opening + 901 * MINUTE, [overnight]))
        req = replace(
            self.req,
            key="ESZ25.XCME",
            asset=AssetKind.FUTURE,
            hours="overnight",
            feed=GLBX,
        )
        part = self.candidate(GLBX, request=req, window=overnight)
        self.assertEqual(
            self.plan(req, part, windows=[overnight]).segments[0].selected, part
        )
        with self.assertRaises(ValueError):
            part.require_legacy_writer()
        with self.assertRaises(ValueError):
            replace(req, key="VX.XCFE")
        with patch("socket.socket.connect", side_effect=AssertionError) as call:
            for mode, reason in (
                ("estimate", "unsupported"),
                ("backfill", "payment_required"),
            ):
                paid = replace(req, mode=mode, purpose="procurement")
                self.assertEqual(
                    self.plan(paid, part, windows=[overnight]).segments[0].gap, reason
                )
            call.assert_not_called()

    def test_t_plus_one_oi_and_weekend_events(self):
        oi = replace(
            self.req,
            asset=AssetKind.OPTION,
            feed=OPTION_OI,
            channel="option.oi",
            frequency="1d",
            basis="native",
        )
        next_day = self.close + 86_400_000_000_000
        interest = replace(
            self.candidate(OPTION_OI, kind="dataset_options", request=oi),
            available_ns=next_day,
            recorded_ns=next_day,
        )
        self.assertEqual(self.plan(oi, interest).segments[0].gap, "not_visible")
        self.assertEqual(
            self.plan(replace(oi, cutoff_ns=next_day), interest).segments[0].selected,
            interest,
        )
        saturday = date(2025, 7, 5)
        window = Window(saturday, "event-utc-v1", ())
        req = Request(
            "SERIES",
            None,
            saturday,
            saturday,
            next_day + 86_400_000_000_000,
            feed=MACRO,
            basis="native",
            hours="event",
            channel="macro.v1",
            frequency="event",
        )
        macro = self.candidate(MACRO, kind="dataset_macro", request=req, window=window)
        self.assertEqual(
            self.plan(req, macro, windows=[window]).segments[0].selected, macro
        )

    def test_legacy_watermark_classification_is_closed(self):
        for stream in (
            "thetadata/stocks/nqb",
            "thetadata/stocks/trade_quote",
            "thetadata/stocks/TAPE",
            "GLBX.MDP3/bars.1m",
            "databento/underlying",
        ):
            self.assertIsNone(_classify_history_series_to_source(stream, stream))


class BoundLedgerTests(unittest.TestCase):
    def setUp(self):
        base = fixture.MarketIngestTests()
        base.setUp()
        self.addCleanup(base.doCleanups)
        self.fixture = base
        self.base = base.base
        base.settings["series"]["broker"]["basis"] = "split_adjusted"
        base.config.write_text(json.dumps(base.settings))
        self.history = History(base.config)
        self.access = (grant(SEED), grant(TRADES))
        self.aliases: dict = dict(seed="seed", broker="broker")
        self.key = "TEST.B.NYSE"
        self.first = fixture.DAY
        self.next = date(2025, 12, 1)

    def insert_broker(self, sparse=False):
        count = 390 if not sparse else 1
        bars = {
            str(i): dict(open="1.25", high="2", low="1", close="1.75", volume="79")
            for i in range(571, 571 + count)
        }
        daily = dict(
            schema="settled-sparse.v1",
            expected=390,
            observed=1,
            confirmations=2,
            presence="b" + "n" * 389,
            observed_bar=bars["571"],
        )
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,source,con_id,expected,actual,state,cause,bars,updated_ns,daily)
                    VALUES(?,'TEST.B','NYSE','stock','ibkr',500,390,?,?,?,?,?,?)""",
                (
                    str(self.next),
                    count,
                    "sparse" if sparse else "complete",
                    "settled_sparse" if sparse else None,
                    json.dumps(bars).encode(),
                    time_ns(),
                    json.dumps(daily) if sparse else None,
                ),
            )

    def plan(self, **kwargs):
        options: dict = dict(basis="segmented", start=self.first, end=self.next)
        options.update(kwargs)
        return plan_minutes(
            self.base,
            self.history,
            Request(self.key, AssetKind.STOCK, cutoff_ns=time_ns(), **options),
            **self.aliases,
            access=self.access,
            checked_ns=time_ns(),
        )

    def read(self, plan):
        return list(
            read_sessions(
                self.base,
                self.history,
                self.key,
                plan.request.start,
                plan.request.end,
                seed="unused",
                broker="unused",
                plan=plan,
                access=self.access,
            )
        )

    def test_handoff_matches_real_reader_and_rejects_changes(self):
        self.fixture.init()
        self.insert_broker()
        original = list(
            read_sessions(
                self.base, self.history, self.key, self.first, self.next, **self.aliases
            )
        )
        with (
            patch.object(self.history, "published", side_effect=AssertionError),
            patch.object(self.history, "_fetch", side_effect=AssertionError),
        ):
            plan = self.plan()
            self.assertEqual(self.read(plan), original)
            self.assertEqual(
                [part.series.basis for part, _ in original],
                ["raw_unadjusted", "split_adjusted"],
            )
            self.assertEqual(len(coverage(self.plan(basis="raw_unadjusted"))), 1)
            self.assertEqual(len(coverage(self.plan(basis="split_adjusted"))), 1)
            with self.assertRaisesRegex(ValueError, "replicas"):
                list(project_minutes(self.base, self.history, plan, self.access))
            with ledger(self.base, MINUTES, write=True) as db, db:
                db.execute(
                    "UPDATE jobs SET updated_ns=updated_ns+1 WHERE source='ibkr'"
                )
            with self.assertRaises(ValueError):
                self.read(plan)

    def test_authorized_restore_is_not_upstream_backfill(self):
        self.fixture.init()
        self.assertEqual(
            publish(self.base, self.history, "seed", release=True)["released"], 1
        )
        plan = self.plan(end=self.first)
        original = self.read(plan)
        self.assertEqual(len(original[0][1]), 210)
        ((part, rows),) = project_minutes(self.base, self.history, plan, self.access)
        self.assertEqual(rows[0].open_px, Decimal("1.250000009"))
        self.assertEqual(rows[0].adjustment_basis, "raw_unadjusted")
        self.assertIsNotNone(part.receipt)
        self.assertEqual(progress(plan)[0].archive_receipt, part.receipt)
        root = self.fixture.root
        publisher = DriveResearchSnapshotPublisher(
            dev_transport=LocalDirectoryTransport(root / "dev"),
            holdout_transport=LocalDirectoryTransport(root / "holdout"),
            state_dir=root / "state",
            prefer_parquet=False,
        )
        (published,) = publish_minutes(
            self.base,
            self.history,
            plan,
            self.access,
            publisher=publisher,
            export_target="local_worker",
        )
        self.assertIsNotNone(published.snapshot)
        self.assertIsNone(progress(plan)[0].research_snapshot)
        updated = resolve(plan.request, [published], self.access, checked_ns=time_ns())
        self.assertEqual(progress(updated)[0].research_snapshot, published.snapshot)
        self.assertEqual(
            _read_research_snapshot_watermarks(
                snapshot_state_dir=root / "state", research_dev_root=root / "dev"
            ),
            {},
        )
        self.history.trim(all_cold=True)
        with patch.object(self.history, "_fetch", side_effect=AssertionError):
            cold = self.plan()
            self.assertEqual(
                plan_backfill(cold),
                (
                    (self.first, "restore", "restore_archive"),
                    (self.next, "request_backfill", "retryable_missing"),
                ),
            )
            with self.assertRaises(ValueError):
                self.read(plan)
        self.assertEqual(
            list(
                read_sessions(
                    self.base,
                    self.history,
                    self.key,
                    self.first,
                    self.first,
                    **self.aliases,
                )
            ),
            original,
        )
        self.assertEqual(self.read(plan), original)
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute("UPDATE jobs SET archive=substr(archive,1,65)||?", ("0" * 64,))
        with self.assertRaisesRegex(ValueError, "receipt mismatch"):
            self.plan()

    def test_no_seed_sparse_preserves_gaps(self):
        from fertile_finance.data_layer.ingest_minutes import initialize

        base = self.fixture
        initialize(
            self.base,
            base.members,
            base.digest,
            self.first,
            "ibkr-approved",
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
        self.insert_broker(sparse=True)
        self.assertEqual(
            self.plan(start=self.next).segments[0].gap, "sparse_not_approved"
        )
        plan = self.plan(start=self.next, allow_sparse=True)
        ((_, events),) = self.read(plan)
        self.assertEqual(json.loads(events[1])["kind"], "gap")
        self.assertEqual(
            json.loads(events[1])["payload"]["reason"], "no_trade_confirmed"
        )
        self.assertEqual(
            publish(self.base, self.history, "broker", release=True)["released"], 1
        )
        ((_, rows),) = project_minutes(
            self.base,
            self.history,
            self.plan(start=self.next, allow_sparse=True),
            self.access,
        )
        self.assertEqual(rows[1].gap_status, "settled_sparse")
        self.assertIsNone(rows[1].volume_qty)
        self.assertEqual(rows[0].adjustment_basis, "split_adjusted")
