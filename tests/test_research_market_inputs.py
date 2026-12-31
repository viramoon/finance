"""Offline, synthetic v4 market preflight and immutable Drive snapshots."""

from datetime import date
from decimal import Decimal
from time import time_ns
import unittest
from unittest.mock import patch

import test_ingest_databento as stock
from fertile_finance.core.epoch import EPOCH
from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.study_v4 import build_synthetic_v4_pair
from fertile_finance.data_layer import databento_store as storage
from fertile_finance.data_layer.market_requirements import (
    Catalog,
    Rule,
    requirements,
)
from fertile_finance.data_layer.research_bars import Sources
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    pull_research_partitions,
)
from fertile_finance.data_layer.source_plan import Access, SUMMARY_DAILY, MINI
from fertile_finance.runtime.research.agent_sdk import ResearchAgentSDK
from fertile_finance.runtime.research.market_inputs import (
    MarketPreparer,
    legacy_market_status,
)

ID = "etf:EXAMPLE:XNYS"
OTHER = "stock:SECOND:XNAS"


def line(freq="1m", asset=ID, start=stock.DAY, end=stock.DAY):
    return dict(
        instrument_id=asset, start_date=str(start), end_date=str(end), frequency=freq
    )


class Inputs(unittest.TestCase):
    def setUp(self):
        fixture = stock.Equities()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.fixture = fixture
        self.base = base = fixture.base
        definitions = base / "defs.csv"
        stock.write(
            definitions,
            definitions.read_text()
            + f"SECOND,XNAS,stock,2025-01-01,2025-07-03,{stock.SESSION.opens},d1\n",
        )
        self.policy = LicensePolicy("synthetic", True, True, False, True)
        self.sources = Sources(base, fixture.history, None, production=True)
        self.catalog = Catalog(
            self.sources,
            [
                Access(feed, self.policy, True, operations=("history", "backfill"))
                for feed in (MINI, SUMMARY_DAILY)
            ],
        )
        self.dev = LocalDirectoryTransport(base / "dev")
        self.publisher = DriveResearchSnapshotPublisher(
            dev_transport=self.dev,
            holdout_transport=LocalDirectoryTransport(base / "holdout"),
            state_dir=base / "publisher",
        )
        self.health = base / "health"
        self.refresh()
        with patch.object(
            stock.equity, "time_ns", return_value=stock.CLOSE + 3 * storage.DAY
        ):
            self.fixture.ingest()
        self.cutoff = time_ns()
        plan, _, _ = build_synthetic_v4_pair("factor_mining")
        self.draft = dict(
            plan.to_canonical_dict(),
            dataset_refs=[],
            execution_venue="hosted_colab",
            as_of_ns=str(self.cutoff),
        )
        self.draft["market_requirements"] = [
            line(),
            line("1d"),
            line("1d", OTHER),
            line(),
        ]
        self.draft["budget"]["priority"] = 7

    def refresh(self):
        now = time_ns() // 10**9
        stock.write(
            self.health,
            dict(
                schema="production-backfill.v1",
                observed=now,
                valid_until=now + 30,
                cpu_bps=0,
                load_bps=0,
                memory=10**10,
                swap=0,
                disk=10**10,
                cache_disk=10**10,
                io_ms=0,
                clock_error=0,
                ibkr_ready=False,
                theta_ready=False,
            ),
        )

    def ingest(self, alias, symbol="EXAMPLE", *, recorded_ns=None):
        daily = alias == "daily"
        rows = []
        for i in range(1 if daily else 210):
            row = stock.minute(i)
            if daily:
                row.update(ts_event=(stock.DAY - EPOCH).days * storage.DAY)
            row.update(
                dataset=self.fixture.history.series[alias].product.upper(),
                symbol=symbol,
                instrument_id=41 if symbol == "EXAMPLE" else 42,
            )
            rows.append(row)
        content = [",".join(rows[0]), *(",".join(map(str, r.values())) for r in rows)]
        self.fixture.cfg["files"] = [
            dict(
                series=alias,
                path=stock.write(
                    self.base / f"{alias}-{symbol}.csv", "\n".join(content)
                ),
            )
        ]
        if recorded_ns is None:
            recorded_ns = stock.CLOSE + 3 * storage.DAY
        with patch.object(stock.equity, "time_ns", return_value=recorded_ns):
            self.fixture.ingest()

    def preparer(self, rule=None):
        return MarketPreparer(
            self.catalog,
            self.publisher,
            private_dir=self.base / "journal",
            health=self.health,
            dev_cutoff_ns=self.cutoff,
            factor_rule=rule,
        )

    def interests(self):
        with storage.store(self.base) as db:
            return [
                tuple(r)
                for r in db.execute(
                    "SELECT feed,day,symbol,priority FROM interest ORDER BY priority"
                )
            ]

    def test_strict_equity_products_and_volume_hours(self):
        from fertile_finance.data_layer import source_plan
        from fertile_finance.data_layer.task_demands import Blocked

        for asset in (ID, OTHER):
            (minute,) = requirements([line(asset=asset)], strict=True)
            (daily,) = requirements([line("1d", asset)], strict=True)
            for part, product, volume in (
                (minute, MINI, "observed"),
                (daily, SUMMARY_DAILY, "consolidated"),
            ):
                bound = self.catalog.resolve(
                    part, Rule(), as_of_ns=self.cutoff, now_ns=self.cutoff
                )
                self.assertEqual((bound.access.feed, bound.volume), (product, volume))
            with self.assertRaisesRegex(ValueError, "unsupported"):
                requirements([dict(line(asset=asset), product="summary")], strict=True)
            with self.assertRaisesRegex(Blocked, "basis_conflict"):
                self.catalog.resolve(
                    minute,
                    Rule(volume="consolidated"),
                    as_of_ns=self.cutoff,
                    now_ns=self.cutoff,
                )

        self.ingest("mini")
        (part,) = requirements([line()], strict=True)
        bound = self.catalog.resolve(
            part, Rule(), as_of_ns=self.cutoff, now_ns=self.cutoff
        )
        rows = self.catalog.read(bound, self.cutoff)
        assert rows is not None
        self.assertEqual(len(list(rows.rows)), 210)
        self.catalog.access = tuple(a for a in self.catalog.access if a.feed != MINI)
        with self.assertRaisesRegex(Blocked, "permission"):
            self.catalog.resolve(part, Rule(), as_of_ns=self.cutoff, now_ns=self.cutoff)
        for spec in source_plan.CAPABILITIES:
            if spec.feed.product == "equs.summary":
                self.assertEqual(spec.feed, SUMMARY_DAILY)
                self.assertEqual(
                    (spec.hours, spec.volume_hours), ("regular", "extended")
                )
            if spec.feed == MINI:
                self.assertEqual(
                    (spec.hours, spec.volume_hours), ("regular", "regular")
                )

    def test_complete_distinct_frequencies_and_restart(self):
        self.ingest("mini")
        self.ingest("daily")
        self.ingest("daily", "SECOND")
        pre = self.preparer()
        initial = pre.prepare(self.draft)
        self.assertTrue(initial.status["ready"], initial.status)
        self.assertEqual(initial.status["partitions"], {"1m": 1, "1d": 2})
        self.assertEqual(self.interests(), [])
        assert initial.plan
        refs = initial.plan.dataset_refs
        self.assertEqual(len(refs), 3)
        data = [
            pull_research_partitions(self.dev, r, execution_venue="hosted_colab").rows
            for r in refs
        ]
        self.assertEqual(sorted(map(len, data)), [1, 1, 210])
        self.assertEqual(data[0][0]["open_px"], Decimal("12.000000001"))
        with patch.object(
            self.catalog,
            "read",
            side_effect=AssertionError("should reuse verified Drive snapshots"),
        ):
            self.assertEqual(self.preparer().prepare(self.draft), initial)
        self.assertFalse(self.draft["dataset_refs"])
        self.assertNotIn("market_requirements", initial.plan.to_canonical_dict())

    def test_partial_only_missing_shared_interest_and_resume(self):
        self.ingest("mini", "SECOND")
        self.ingest("daily")
        self.ingest("daily", "SECOND")
        pre = self.preparer()
        pending = pre.prepare(self.draft)
        self.assertIsNone(pending.plan)
        self.assertEqual(pending.status["verified"], 2, pending.status)
        self.assertEqual(pending.status["gaps"][0]["code"], "missing")
        self.assertEqual(self.preparer().prepare(self.draft), pending)
        self.assertEqual(
            self.interests(),
            [(self.fixture.mini.identity, str(stock.DAY), "EXAMPLE", 700)],
        )
        second = dict(
            self.draft,
            request_id="other-plan",
            budget=dict(self.draft["budget"], priority=9),
        )
        self.assertEqual(pre.prepare(second).status, pending.status)
        self.assertEqual([r[-1] for r in self.interests()], [700, 900])
        with storage.store(self.base) as db:
            request = stock.feed._next_request(
                db,
                self.fixture.history.secret,
                self.fixture.mini,
                date(2025, 7, 1),
                time_ns(),
            )
            self.assertIsNotNone(request)
            assert request
            self.assertEqual(stock.DAY, request[0])
            self.assertEqual(request[2]["symbol"], "EXAMPLE")
        self.assertFalse(self.dev.exists("research-dataset-index.v1.json"))
        self.ingest("mini")
        ready = pre.prepare(second)
        self.assertIsNotNone(ready.plan, ready.status)
        self.assertEqual(self.interests(), [])
        other = self.preparer().prepare(self.draft)
        assert other.plan and ready.plan
        self.assertEqual(other.plan.dataset_refs, ready.plan.dataset_refs)

    def test_status_mapper(self):
        old = dict(
            schema="colab-task.v1", frequency="1m", symbol_count=1, option_count=2
        )
        for state in (
            "PULLING_DATABENTO",
            "PULLING_BOTH",
            "PULLING_IBKR",
            "PULLING_THETADATA",
        ):
            status = legacy_market_status(
                old, dict(state=state, required=3, verified=1, reason="vendor:secret")
            )
            self.assertEqual(status["state"], "pending")
            self.assertNotIn(state, str(status))
            self.assertNotIn("secret", str(status))

    def test_catalog_and_mixed_windows(self):
        self.assertEqual(self.catalog.identities(stock.DAY, self.cutoff), (ID, OTHER))
        self.assertEqual(
            self.catalog.identities(stock.DAY, stock.SESSION.opens - 1), ()
        )
        self.assertEqual(self.catalog.identities(date(2025, 7, 7), self.cutoff), ())
        reqs = [line(), line("1d", OTHER, start=date(2025, 7, 2)), line("1d"), line()]
        self.assertEqual(len(requirements(reqs)), 4)
        self.assertEqual(
            len(requirements([line(), line(asset="option:EXAMPLE:OPRA")])), 2
        )
        for fields in (
            dict(dataset="unknown"),
            dict(source="unknown"),
            dict(priority=900),
            dict(instrument_id="EXAMPLE"),
        ):
            with self.assertRaises(ValueError):
                requirements([dict(line(), **fields)])
        self.draft["market_requirements"] = reqs
        self.assertEqual(self.preparer().prepare(self.draft).status["required"], 4)
        self.assertEqual(len(self.interests()), 4)

    def test_no_downgrades_or_side_effects_on_mismatch(self):
        for reason, row, rule in [
            ("unlisted", line(start=date(2025, 7, 7), end=date(2025, 7, 7)), Rule()),
            ("identity_conflict", line(asset="stock:EXAMPLE:XNYS"), Rule()),
            ("basis_conflict", line(), Rule(basis="split_adjusted")),
            ("insufficient_granularity", line("1d"), Rule(minimum="1m")),
            ("insufficient_granularity", line("trade"), Rule()),
            ("insufficient_granularity", line(), Rule(minimum="mbp-5")),
            (
                "insufficient_granularity",
                line("1d"),
                Rule(volume="observed", allow_daily_aggregation=False),
            ),
        ]:
            with self.subTest(reason=reason):
                draft = dict(self.draft, market_requirements=[row])
                result = self.preparer(lambda req, part: rule).prepare(draft)
                self.assertEqual(result.status["gaps"][0]["code"], reason)
                self.assertFalse(result.status["ready"])
                self.assertIsNone(result.plan)
                self.assertEqual(self.interests(), [])

    def test_unapproved_daily_cannot_be_replaced_by_mini(self):
        self.ingest("mini")
        self.catalog.access = tuple(
            a for a in self.catalog.access if a.feed != SUMMARY_DAILY
        )
        draft = dict(self.draft, market_requirements=[line("1d")])
        denied = self.preparer().prepare(draft)
        self.assertEqual(denied.status["gaps"][0]["code"], "permission")
        self.assertIsNone(denied.plan)
        self.assertFalse(self.interests())

    def test_exact_daily_aggregation_and_one_native_gap(self):
        draft = dict(self.draft, market_requirements=[line(), line("1d")])
        pre = self.preparer(lambda req, part: Rule(volume="observed"))
        pending = pre.prepare(draft)
        self.assertEqual(pending.status["gaps"][0]["count"], 2)
        self.assertEqual(len(self.interests()), 1)
        self.ingest("mini")
        complete = pre.prepare(draft)
        self.assertTrue(complete.status["ready"], complete.status)
        assert complete.plan
        rows = [
            pull_research_partitions(self.dev, ref, execution_venue="hosted_colab").rows
            for ref in complete.plan.dataset_refs
        ]
        self.assertEqual(sorted(map(len, rows)), [1, 210])
        single = next(r[0] for r in rows if len(r) == 1)
        self.assertEqual(single["volume_qty"], Decimal(7 * 210))
        self.assertEqual(single["close_px"], Decimal("12.000000003"))
        # Swapping to a different product after selection cannot repin a draft.
        self.assertEqual(
            self.preparer().prepare(draft).status["gaps"][0]["code"],
            "identity_conflict",
        )
        self.catalog.access = ()
        denied = pre.prepare(draft)
        self.assertEqual(denied.status["gaps"][0]["code"], "permission")
        self.assertIsNone(denied.plan)

    def test_health_and_cutoff_fail_closed(self):
        self.health.unlink()
        waiting = self.preparer().prepare(self.draft)
        self.assertEqual(waiting.status["gaps"][0]["code"], "deferred")
        self.assertEqual(self.interests(), [])
        self.refresh()
        self.ingest("mini")
        draft = dict(
            self.draft, market_requirements=[line()], as_of_ns=str(stock.CLOSE)
        )
        late = self.preparer().prepare(draft)
        self.assertEqual(late.status["gaps"][0]["code"], "as_of")
        self.assertEqual(self.interests(), [])

    def test_sdk_does_not_stage_partial_inputs_or_replace_frozen_plan(self):
        pre = self.preparer()
        draft = dict(self.draft, market_requirements=[line()])
        sdk = ResearchAgentSDK(self.base / "sdk", dev_transport=self.dev)
        out = sdk.submit(draft, market_preparer=pre, mode="draft")
        self.assertFalse(out["ok"])
        self.assertEqual(out["status"], "market_pending")
        self.assertNotIn("EXAMPLE", str(out))
        self.assertNotIn("databento", str(out))
        self.assertFalse(list((self.base / "sdk").rglob("*.json")))
        self.ingest("mini")
        ready = sdk.submit(draft, market_preparer=pre, mode="draft")
        self.assertTrue(ready["ok"], ready)
        self.assertTrue(ready["data"]["market_coverage"]["ready"])
        frozen = pre.prepare(draft).plan
        assert frozen
        self.assertEqual(ready["data"]["digest"], frozen.key)
        self.assertEqual(sdk.submit(frozen, mode="draft")["data"]["digest"], frozen.key)
        with self.assertRaises(ValueError):
            pre.prepare(
                dict(draft, dataset_refs=[r.to_dict() for r in frozen.dataset_refs])
            )

    def test_reuse_approved_projection_by_dependency(self):
        from fertile_finance.core.market_protocol import AssetKind
        from fertile_finance.data_layer.ingest_archive import plan_minutes
        from fertile_finance.data_layer.ingest_projection import project_minutes
        from fertile_finance.data_layer.source_plan import Request

        self.ingest("mini")
        query = Request(
            "EXAMPLE.XNYS",
            AssetKind.ETF,
            stock.DAY,
            stock.DAY,
            self.cutoff,
            feed=MINI,
            basis="raw_unadjusted",
        )
        selected = plan_minutes(
            self.base,
            self.fixture.history,
            query,
            access=self.catalog.access,
            checked_ns=time_ns(),
        )
        ((item, records),) = project_minutes(
            self.base, self.fixture.history, selected, self.catalog.access
        )
        report = self.publisher.publish_dataset(
            kind="dataset_bars",
            object_id=f"feeds/databento/{item.job_key[:32]}/{item.job_key[32:]}",
            version=1,
            source="databento",
            license_policy=self.policy,
            dev_cutoff_ns=self.cutoff,
            rows=records,
            frequency="1m",
            dependencies=(item.ref,),
            topics=("minute_history", item.series.basis),
        )
        self.assertIsNotNone(report.dev_manifest)
        with patch.object(
            self.catalog,
            "read",
            side_effect=AssertionError("dev projection was not reused"),
        ):
            prepared = self.preparer().prepare(
                dict(self.draft, market_requirements=[line()])
            )
        self.assertTrue(prepared.status["ready"], prepared.status)
        self.assertEqual(self.interests(), [])

    def test_mixed_reference_and_option_contracts(self):
        import test_ingest_drive_colab as legacy
        from fertile_finance.data_layer.market_requirements import OPTION
        from fertile_finance.data_layer.source_plan import TRADES

        sample = legacy.Ingest()
        self.addCleanup(sample.doCleanups)
        sample.setUp()
        day = legacy.DAY
        with legacy.ledger(sample.base, legacy.MINUTES, write=True) as db, db:
            db.execute(
                "CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT)"
            )
            db.execute(
                "INSERT INTO reference_scope VALUES(?,?,?)", ("SPX", str(day), "CBOE")
            )
        with patch.dict(legacy.SAMPLE, volume="0"):
            sample.job("SPX", full=True)
        need = legacy.Need("thetadata", "SYN", day, "1m")
        self.assertIsNone(sample.sources.resolve(need, legacy.DEMAND, time_ns()))
        terminal = legacy.Terminal(sample.base)
        with legacy.research(sample.base, sample.cfg, write=True) as db:
            legacy.plan_demands(db, sample.cfg, sample.base, time_ns())
            job = legacy.required(legacy.next_job(db, time_ns(), 0, prioritize=True))
            self.assertEqual(legacy.attempt(db, sample.cfg, terminal, job, day), "ok")
        self.cutoff = time_ns()
        self.catalog = Catalog(
            sample.sources,
            [
                Access(
                    feed,
                    LicensePolicy(feed.source + "-approved", True, True, False, True),
                    True,
                )
                for feed in (TRADES, OPTION)
            ],
            option_roots={"SYN": (day, day)},
        )
        self.assertEqual(
            self.catalog.identities(day, self.cutoff),
            ("index:SPX:CBOE", "option:SYN:OPRA"),
        )
        draft = dict(
            self.draft,
            as_of_ns=str(self.cutoff),
            market_requirements=[
                line(freq, asset, day, day)
                for asset in self.catalog.identities(day, self.cutoff)
                for freq in ("1d", "1m")
            ],
        )
        result = self.preparer().prepare(draft)
        self.assertTrue(result.status["ready"], result.status)
        assert result.plan
        records = [
            pull_research_partitions(self.dev, ref, execution_venue="hosted_colab").rows
            for ref in result.plan.dataset_refs
        ]
        self.assertEqual(sorted(map(len, records)), [1, 2, 2, 210])
        for rows in records:
            if len(rows) == 2:
                self.assertEqual({r["instrument_id"][-1] for r in rows}, {"C", "P"})
                self.assertTrue(all("125.375" in r["instrument_id"] for r in rows))
            else:
                self.assertIsNone(rows[0]["volume_qty"])

    def test_priority_over_newer_background_and_expiry(self):
        previous = date(2025, 7, 2)
        end = time_ns() // 10**9 + 300
        draft = dict(
            self.draft,
            budget=dict(self.draft["budget"], priority=0, expires_at=end),
            market_requirements=[line("1m", ID, previous, previous)],
        )
        pre = self.preparer()
        self.assertEqual(pre.prepare(draft).status["state"], "pending")
        with storage.store(self.base) as db:
            req = stock.feed._next_request(
                db,
                self.fixture.history.secret,
                self.fixture.mini,
                previous,
                time_ns(),
            )
            assert req
            self.assertEqual(req[0], previous)
            self.assertEqual(
                db.execute("SELECT expires FROM interest").fetchone()[0], end * 10**9
            )
        with patch(
            "fertile_finance.runtime.research.market_inputs.time_ns",
            return_value=end * 10**9,
        ):
            self.assertEqual(pre.prepare(draft).status["gaps"][0]["code"], "expired")
        self.assertEqual(self.interests(), [])
