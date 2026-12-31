"""Synthetic requests through the shared Terminal writer, both mirrors and publisher."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
import json
from time import time_ns
import unittest

import test_ingest_drive_colab as legacy
import test_option_history as examples
from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.data_layer.market_requirements import (
    Catalog,
    Rule,
    requirements,
    bar_rows,
)
from fertile_finance.data_layer.option_history import demands, market
from fertile_finance.data_layer.option_history.collect import (
    attempt,
    next_job,
    plan_demands,
)
from fertile_finance.data_layer.option_history.project import publish
from fertile_finance.data_layer.option_history.store import research
from fertile_finance.data_layer.source_plan import Access, Feed
from fertile_finance.data_layer.task_demands import Demand, Blocked, mailbox, release

DAY = legacy.DAY


class Terminal:
    def __init__(self, base):
        self.base = base
        self.calls = []

    @contextmanager
    def rows(self, path, params):
        self.calls.append((path, params))
        stamp = f"{DAY}T{params.get('start_time', '13:00:00.000')}"
        sample = {
            "list/contracts/quote": examples.CONTRACT,
            "history/open_interest": examples.oi(213),
            "history/greeks/eod": examples.greek(
                timestamp=stamp, underlying_timestamp=stamp
            ),
            "history/greeks/second_order": examples.greek(
                timestamp=stamp, underlying_timestamp=stamp, vanna="0.012"
            ),
            "history/trade_quote": examples.trade(
                trade_timestamp=stamp[:-3] + "022", quote_timestamp=stamp[:-3] + "015"
            ),
        }[path]
        yield [dict(sample, symbol=params["symbol"])], time_ns()


class ThetaRequest(unittest.TestCase):
    def setUp(self):
        owner = legacy.Ingest()
        owner.setUp()
        self.addCleanup(owner.doCleanups)
        self.base = owner.base
        self.cfg = replace(owner.cfg, all_roots=True, minutes=True)
        self.sources = owner.sources
        self.history = owner.sources.history
        self.sources.options = self.cfg
        policy = LicensePolicy(self.cfg.license, True, True, False, True)
        self.catalog = Catalog(
            self.sources,
            [
                Access(
                    Feed("thetadata", "options", stream),
                    policy,
                    True,
                    operations=("history", "backfill"),
                )
                for stream, _, _ in demands.PRODUCTS.values()
            ],
        )
        self.now = time_ns()
        self.expires = self.now // 10**9 + 3600
        self.request = Demand.for_request("b" * 64, 9, self.now, self.expires)

    def binding(self, dataset, root="TEMP"):
        freq = demands.PRODUCTS[dataset][2][0]
        (part,) = requirements(
            [
                dict(
                    instrument_id=f"option:{root}:OPRA",
                    dataset=dataset,
                    frequency=freq,
                    start_date=str(DAY),
                    end_date=str(DAY),
                )
            ],
            strict=True,
        )
        return self.catalog.resolve(
            part, Rule(), as_of_ns=self.now, now_ns=self.now, data_only=True
        )

    def enqueue(self, b, req=None):
        req = req or self.request
        assert req.expires_ms
        self.catalog.queue(b, req, self.now, req.expires_ms * 10**6)

    def test_every_native_stream_is_distinct_and_reusable(self):
        bindings = [self.binding(d) for d in demands.PRODUCTS if d != "option_ohlc"]
        terminal = Terminal(self.base)
        for b in bindings:
            self.assertIsNone(market.read(self.sources, b, self.now))
            self.enqueue(b)
            self.enqueue(b)
        with research(self.base, self.cfg, write=True) as db:
            self.assertTrue(plan_demands(db, self.cfg, self.base, self.now))
            self.assertEqual(
                db.execute("SELECT count(*) FROM theta_interest").fetchone()[0], 5
            )
            self.assertEqual(db.execute("SELECT count(*) FROM work").fetchone()[0], 45)
            for turn in range(45):
                job = legacy.required(next_job(db, time_ns(), turn, prioritize=True))
                self.assertEqual(
                    attempt(db, self.cfg, terminal, job, DAY + timedelta(days=3)),
                    "ok",
                    job,
                )
            self.assertIsNone(next_job(db, time_ns(), 0, prioritize=True))
            publish(db, self.cfg)
        self.assertEqual(len(terminal.calls), 45)
        self.assertTrue(
            all(
                params["exclusive"] == "true"
                for path, params in terminal.calls
                if path.endswith("trade_quote")
            )
        )
        for b in bindings:
            with self.subTest(kind=b.need.option_kind):
                data = legacy.required(market.read(self.sources, b, time_ns()))
                with self.assertRaisesRegex(Blocked, "as_of"):
                    list(bar_rows(b, data, self.now))
                result = list(bar_rows(b, data, time_ns()))
                self.assertEqual(
                    len(result), 21 if b.need.option_kind in ("strict", "minute") else 1
                )
                self.assertEqual(
                    set(result[0]),
                    {spec.name for spec in market.publication(b)["columns"]},
                )
                self.assertTrue(str(result[0]["instrument_id"]).endswith(":101.500:C"))
                payload = json.loads(str(result[0]["payload_json"]))
                self.assertEqual(payload["stream"], b.access.feed.stream)
                if b.need.option_kind == "oi":
                    self.assertEqual(payload["business_date"], examples.DAY_1)
                    self.assertEqual(payload["open_interest"], "213")
                if b.need.option_kind == "minute":
                    self.assertEqual(payload["vanna"], "0.012")
                if b.need.option_kind == "strict":
                    self.assertEqual(payload["price"], "1.000007")
                reread = legacy.required(market.read(self.sources, b, time_ns()))
                self.assertEqual(list(bar_rows(b, reread, time_ns())), result)

        # Real local Drive transport, schema, holdout cut and consumer pull.
        import test_research_market_inputs as inputs

        snapshot = inputs.Inputs()
        snapshot.setUp()
        self.addCleanup(snapshot.doCleanups)
        snapshot.catalog = self.catalog
        snapshot.cutoff = time_ns()
        draft = dict(
            snapshot.draft,
            as_of_ns=str(snapshot.cutoff),
            market_requirements=[
                dict(
                    inputs.line(b.part.frequency, b.part.asset.id, DAY, DAY),
                    dataset=b.part.dataset,
                )
                for b in bindings
            ],
        )
        result = snapshot.preparer().prepare(draft)
        self.assertTrue(result.status["ready"], result.status)
        assert result.plan
        self.assertEqual(len(result.plan.dataset_refs), 5)
        counts = []
        for ref in result.plan.dataset_refs:
            self.assertEqual(ref.kind, "dataset_options")
            records = inputs.pull_research_partitions(
                snapshot.dev, ref, execution_venue="hosted_colab"
            ).rows
            counts.append(len(records))
        self.assertEqual(sorted(counts), [1, 1, 1, 21, 21])

    def test_prior_daily_archives_are_reused_by_exact_listed_root(self):
        import test_ingest_recovery as recovery

        owner = recovery.IngestRecoveryTests()
        owner.setUp()
        self.addCleanup(owner.doCleanups)
        owner.seed_individual_roots(2)
        # Complete per-root archives work after the staging disk disappears.
        for dataset in ("option_chain", "option_oi"):
            b = self.binding(dataset, root="SPXW")
            self.sources.history = owner.f.history
            from fertile_finance.data_layer.option_history import daily_evidence

            evidence = legacy.required(daily_evidence.read(self.sources, b))
            (row,) = bar_rows(b, evidence, time_ns())
            self.assertEqual(
                row["instrument_id"], "option:SPXW:OPRA:2025-12-19:125.000:C"
            )
            self.sources.history = self.history

    def test_admission_priority_and_release(self):
        self.sources.options = replace(self.cfg, minutes=False)
        with self.assertRaisesRegex(Blocked, "permission"):
            self.binding("option_greeks_second_order")
        self.sources.options = self.cfg
        b = self.binding("option_oi")
        with self.assertRaisesRegex(Blocked, "as_of"):
            market.read(self.sources, b, market.due(b) - 1)
        no_right = replace(b, access=replace(b.access, operations=("history",)))
        with self.assertRaisesRegex(Blocked, "permission"):
            self.enqueue(no_right)
        low = Demand.for_request("c" * 64, 1, self.now, self.expires + 60)
        self.enqueue(b, low)
        self.enqueue(self.binding("option_chain"))
        with research(self.base, self.cfg, write=True) as db:
            plan_demands(db, self.cfg, self.base, self.now)
            self.assertEqual(
                legacy.required(next_job(db, self.now, 0, prioritize=True))[2], "chain"
            )
            release(self.base, self.request.task)
            release(self.base, self.request.task)
            self.assertEqual(
                legacy.required(next_job(db, self.now, 0, prioritize=True))[2], "oi"
            )
        with mailbox(self.base) as other:
            self.assertEqual(
                other.execute("SELECT task_sha256 FROM theta_requests").fetchall(),
                [(low.task,)],
            )
