"""End-to-end v2 exchanges with synthetic native archives and private local Drive."""

from dataclasses import replace
from datetime import timedelta
from threading import Event
from time import time, time_ns
import unittest
from unittest.mock import patch

import test_ingest_drive_colab as old
import test_research_market_inputs as fixture
import test_option_requests as theta
from fertile_finance.core.research_plan import digest, decode, encode
from fertile_finance.data_layer.research_drive_snapshot import (
    LocalDirectoryTransport as Volume,
)
from fertile_finance.data_layer.source_plan import TRADES, Feed, Access
from fertile_finance.runtime.lab_files import load, store
from fertile_finance.runtime.research.data_request import MarketRequest
from fertile_finance.runtime.research.drive_colab import Controller, market_inbox
from fertile_finance.runtime.research.market_requests import (
    process_requests,
    migrate_requests,
)
from fertile_finance.runtime.unified import Workspace, Source


class Exchange(unittest.TestCase):
    def setUp(self):
        self.f = f = fixture.Inputs()
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.inbox, self.outbox, self.state, self.work = [
            Volume(f.base / name) for name in ("input", "output", "state", "workspace")
        ]
        self.sdk = Workspace(self.work.root).data_requests(
            inbox=self.inbox, outbox=self.outbox, development=f.dev
        )
        self.day = str(fixture.stock.DAY)
        self.row = dict(
            instrument_id=fixture.ID,
            frequency="1m",
            product="mini",
            dataset="etf_bars",
        )

    def tick(self, **kw):
        return process_requests(
            self.f.preparer(), self.inbox, self.outbox, self.state.root, **kw
        )

    def submit(self, study, rows, **kw):
        return self.sdk.ensure(
            study, start_date=self.day, end_date=self.day, requirements=rows, **kw
        )["ticket"]

    def test_separate_defaults_priority_expiry_cancellation_and_restart(self):
        a = self.submit("one", [self.row, self.row])
        b = self.submit("two", [self.row], priority=9)
        self.assertNotEqual(a, b)
        events = []
        self.assertEqual(
            self.tick(
                default_priority=3, default_ttl_days=2, on_progress=events.append
            )["pending"],
            2,
        )
        self.assertEqual([r[-1] for r in self.f.interests()], [300, 900])
        self.assertTrue(all(e["required"] == 1 for e in events))
        progress = self.sdk.resume(a)
        self.assertEqual(progress["code"], "missing")
        self.assertGreater(progress["expires_at"], int(time()) + 86400)
        self.assertEqual(self.sdk.cancel(b)["code"], "cancelling")
        self.assertEqual(self.tick(default_priority=2)["blocked"], 1)
        self.assertEqual(self.sdk.resume(b)["code"], "cancelled")
        self.assertEqual([r[-1] for r in self.f.interests()], [300])
        self.assertEqual(self.tick(cancelled=lambda key: key == a)["blocked"], 1)
        self.assertFalse(self.f.interests())
        self.assertEqual(self.tick()["pending"], 0)

    def test_one_unavailable_provider_does_not_stop_the_other(self):
        missing = dict(
            instrument_id="option:SYN:OPRA", dataset="option_chain", frequency="1d"
        )
        key = self.submit("mixed", [missing, self.row])
        self.assertEqual(self.tick()["pending"], 1)
        item = self.sdk.resume(key)
        self.assertEqual(
            {r["code"] for r in item["datasets"]}, {"unconfigured", "missing"}
        )
        self.assertEqual(len(self.f.interests()), 1)
        self.f.ingest("mini")
        self.assertEqual(self.tick()["blocked"], 1)
        done = self.sdk.resume(key)
        self.assertEqual(done["verified"], 1)
        self.assertEqual(len([r for r in done["datasets"] if r["output"]]), 1)
        self.assertFalse(self.f.interests())

    def test_study_submits_only_data_and_reuses_independent_delivery(self):
        f = self.f
        draft = dict(
            f.draft,
            market_requirements=[fixture.line(), fixture.line("1d", fixture.OTHER)],
        )
        status, plan = self.sdk.prepare_study(draft)
        self.assertIsNone(plan)
        key = status["ticket"]
        body = decode(self.inbox.get_bytes(f"market/requests/{key}.json"))
        self.assertEqual(body["schema"], "market-request.v2")
        self.assertEqual(body["priority"], 7)
        self.assertFalse(
            set(body)
            & {
                "budget",
                "code",
                "execution_venue",
                "factor_refs",
                "request_id_of_study",
            }
        )
        other = self.submit("second", [self.row])
        self.assertEqual(self.tick()["pending"], 2)
        self.assertEqual(len(self.f.interests()), 3)
        self.f.ingest("mini")
        self.assertEqual(self.tick()["ready"], 1)
        self.assertEqual(self.sdk.resume(other)["state"], "ready")
        self.assertIsNone(self.sdk.prepare_study(draft)[1])
        f.ingest("daily", "SECOND")
        self.assertEqual(self.tick()["ready"], 1)
        status, plan = self.sdk.prepare_study(draft)
        self.assertEqual(status["ticket"], key)
        self.assertEqual(status["state"], "ready")
        assert plan
        self.assertEqual(len(plan.dataset_refs), 2)
        self.assertEqual(len(status["sources"]), 2)
        self.assertFalse(self.f.interests())
        self.assertEqual(self.sdk.prepare_study(draft)[1], plan)

    def test_pure_requests_require_a_supported_route_and_consistent_version(self):
        for row in (
            dict(self.row, product="mini", frequency="1d"),
            dict(self.row, product="summary"),
            dict(self.row, source="ibkr"),
            dict(self.row, dataset="option_greeks"),
            dict(self.row, credential="x"),
            {"instrument_id": "future:ES:CME", "frequency": "1m"},
            {
                "instrument_id": "option:SYN:OPRA",
                "dataset": "option_quote",
                "frequency": "event",
            },
        ):
            with self.assertRaises(ValueError):
                self.submit("unknown", [row])
        bad = self.submit("version", [dict(self.row, version="absent-v5")])
        self.assertEqual(self.tick()["blocked"], 1)
        self.assertEqual(self.sdk.resume(bad)["code"], "identity_conflict")
        self.assertFalse(self.f.interests())

    def test_source_checks_follow_verified_order_not_ticket_totals(self):
        key = self.submit("clocks", [self.row, fixture.line("1d", fixture.OTHER)])
        self.f.ingest("mini")
        self.assertEqual(self.tick()["pending"], 1)
        self.assertNotIn("source_checks", self.sdk.resume(key))
        self.f.ingest("daily", "SECOND")
        self.assertEqual(self.tick()["ready"], 1)
        result = self.sdk.resume(key)
        self.assertEqual(result["state"], "ready")
        self.assertEqual(result["rows"], 211)
        self.assertEqual(result["usage"], "observations_only")
        self.assertEqual(len(result["source_checks"]), 2)
        for source, receipt, check in zip(
            result["sources"], result["datasets"], result["source_checks"], strict=True
        ):
            minute = source["frequency"] == "1m"
            self.assertEqual(source["digest"], receipt["output"]["ref"]["digest"])
            self.assertEqual(
                check,
                dict(
                    digest=source["digest"],
                    rows=210 if minute else 1,
                    usage="observations_only" if minute else "audit_before_backtest",
                    received_after_event=210 if minute else 1,
                    late_for_next_open=209 if minute else 0,
                ),
            )
        self.assertNotIn("source_checks", self.sdk.list()[0])
        path = f"market/{key}.json"
        stored = self.work.get_bytes(path)
        self.assertNotIn(b"source_checks", stored)
        self.assertEqual(self.sdk.resume(key), result)
        self.assertEqual(self.work.get_bytes(path), stored)
        with patch.object(self.f.dev, "exists", side_effect=OSError):
            lost = self.sdk.resume(key)
        self.assertEqual(lost["code"], "offline")
        self.assertNotIn("source_checks", lost)
        self.assertEqual(self.sdk.resume(key), result)
        wrong = load(self.work.root / path)
        wrong["datasets"].reverse()
        store(self.work.root, path, wrong, replace=True)
        denied = self.sdk.resume(key)
        self.assertEqual(denied["code"], "verification_failed")
        self.assertNotIn("source_checks", denied)

    def test_mini_and_summary_are_not_interchangeable(self):
        key = self.submit(
            "products", [self.row, dict(self.row, product="summary", frequency="1d")]
        )
        self.assertEqual(self.tick()["pending"], 1)
        self.assertEqual(len(self.f.interests()), 2)
        self.f.ingest("mini")
        self.assertEqual(self.tick()["pending"], 1)
        self.assertEqual(self.sdk.resume(key)["verified"], 1)
        self.f.ingest("daily")
        self.assertEqual(self.tick()["ready"], 1)
        delivered = self.sdk.resume(key)
        self.assertEqual(
            {d["provenance"]["product"] for d in delivered["datasets"]},
            {"summary", "mini"},
        )
        self.assertEqual(len({d["digest"] for d in delivered["sources"]}), 2)

    def test_v1_migration_is_idempotent_and_preserves_receipts(self):
        now = int(time())
        active_ticket = ""
        for age in (0, 10, 200):
            raw = encode(
                dict(
                    schema="market-request.v1",
                    kind="data_only",
                    **fixture.line(),
                    priority=8,
                    created_at=now - age,
                    expires_at=now - age + 100,
                )
            )
            key = digest(raw)
            self.inbox.put_bytes(f"data-only/requests/{key}.json", raw)
            if age == 0:
                active_ticket = key
                store(
                    self.work.root,
                    f"data-only/{key}.json",
                    dict(
                        plan=decode(raw),
                        scope=self.sdk.scope,
                        state="waiting",
                        studies=["legacy"],
                    ),
                )
            if age == 10:
                self.outbox.put_bytes(f"data-only/receipts/{key}.json", b"old")
        desk = self.sdk.ws.data_requests(
            inbox=self.inbox, outbox=self.outbox, development=self.f.dev
        )
        self.assertEqual(desk.resume(active_ticket)["code"], "syncing")
        self.assertEqual(len(self.inbox.list_files()), 3)
        args = self.f.preparer(), self.inbox, self.outbox, self.state.root
        self.assertEqual(
            migrate_requests(*args),
            dict(complete=True, migrated=1, settled=2, remaining=0, invalid=0),
        )
        self.assertEqual(migrate_requests(*args)["migrated"], 0)
        self.assertEqual(len(self.inbox.list_files()), 4)
        self.assertEqual(len(self.outbox.list_files()), 1)
        self.assertEqual(self.tick()["pending"], 1)
        self.assertEqual(desk.resume(active_ticket)["code"], "missing")
        self.assertEqual(self.f.interests()[0][-1], 800)

    def test_cold_owner_verifies_dev_before_looking_up_native_history(self):
        f = self.f
        f.ingest("mini")
        draft = dict(f.draft, market_requirements=[fixture.line()])
        expected = f.preparer().prepare(draft)
        self.assertTrue(expected.plan)
        owner = fixture.MarketPreparer(
            f.catalog,
            f.publisher,
            private_dir=f.base / "new-owner",
            health=f.health,
            dev_cutoff_ns=f.cutoff,
        )
        with (
            patch.object(f.catalog, "read", side_effect=AssertionError),
            patch.object(f.catalog, "queue", side_effect=AssertionError),
        ):
            self.assertEqual(owner.prepare(draft), expected)
            self.assertEqual(owner.prepare(draft), expected)

    def test_three_sources_in_one_plan_and_option_sdk_rows(self):
        f = self.f
        sample = old.Ingest()
        sample.setUp()
        self.addCleanup(sample.doCleanups)
        f.ingest("mini")
        stock = old.document((f.base / "history").read_bytes())
        stock["series"].update(old.document(sample.config.read_bytes())["series"])
        stock["max_bytes"] = 64 * 1024**2
        (f.base / "history").write_bytes(encode(stock))
        sample.base = f.base
        old.initialize(
            f.base,
            {"SYN": old.Listing("SYN", "NASDAQ", "stock", 1)},
            "a" * 64,
            old.BEFORE,
            "ibkr-approved",
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
        day = old.DAY
        with old.ledger(f.base, old.MINUTES, write=True) as db, db:
            db.execute(
                "CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT)"
            )
            db.execute(
                "INSERT INTO reference_scope VALUES(?,?,?)", ("SPX", str(day), "CBOE")
            )
        with patch.dict(old.SAMPLE, volume="0"):
            sample.job("SPX", full=True)
        cfg = replace(sample.cfg, all_roots=True)
        with old.research(f.base, cfg, write=True):
            pass
        sources = old.Sources(
            f.base, old.History(f.base / "history"), cfg, production=True
        )
        grants = list(f.catalog.access)
        for feed in (
            TRADES,
            Feed("thetadata", "options", "chain"),
            Feed("thetadata", "options", "greeks_eod"),
        ):
            policy = fixture.LicensePolicy(
                feed.source + "-approved", True, True, False, True
            )
            grants.append(
                Access(feed, policy, True, operations=("history", "backfill"))
            )
        f.catalog = fixture.Catalog(sources, grants)
        f.health = sample.health
        tickers = [
            fixture.line(),
            fixture.line("1m", "index:SPX:CBOE", day, day),
            dict(
                fixture.line("1d", "option:TEMP:OPRA", day, day), dataset="option_chain"
            ),
            dict(
                fixture.line("1d", "option:TEMP:OPRA", day, day),
                dataset="option_greeks",
            ),
        ]
        # An unlicensed monitor cannot block registration of another source.
        permitted = f.catalog.access
        f.catalog.access = tuple(replace(a, operations=("history",)) for a in permitted)
        with (
            patch.object(f.catalog, "read", return_value=None),
            patch.object(f.catalog, "queue", side_effect=AssertionError),
        ):
            denied = f.preparer().prepare(dict(f.draft, market_requirements=tickers))
            self.assertIsNone(denied.plan)
            self.assertEqual(
                [row["code"] for row in denied.datasets], ["permission"] * 4
            )
        f.catalog.access = tuple(a for a in permitted if a.feed != TRADES)
        partial = f.preparer().prepare(dict(f.draft, market_requirements=tickers))
        self.assertIsNone(partial.plan)
        self.assertEqual(partial.status["verified"], 1)
        self.assertEqual(
            {g["code"] for g in partial.status["gaps"]}, {"permission", "missing"}
        )
        f.catalog.access = permitted
        ticket = self.sdk.ensure(
            "options", requirements=tickers[2:], start_date=str(day), end_date=str(day)
        )["ticket"]
        owner = f.preparer()
        owner.reserve_new_history = True

        def process():
            return process_requests(owner, self.inbox, self.outbox, self.state.root)

        self.assertEqual(process()["pending"], 1)
        terminal = theta.Terminal(f.base)
        with old.research(f.base, cfg, write=True) as db:
            old.plan_demands(db, cfg, f.base, time_ns())
            for i in range(2):
                job = old.required(old.next_job(db, time_ns(), i, prioritize=True))
                self.assertEqual(
                    old.attempt(db, cfg, terminal, job, day + timedelta(days=3)), "ok"
                )
            theta.publish(db, cfg)
        f.cutoff = time_ns()
        draft = dict(f.draft, market_requirements=tickers, as_of_ns=str(f.cutoff))
        prepared = f.preparer().prepare(draft)
        self.assertTrue(prepared.status["ready"], prepared.status)
        assert prepared.plan
        self.assertEqual(len(prepared.plan.dataset_refs), 4)
        self.assertEqual(len(terminal.calls), 2)
        with patch.object(f.catalog, "queue", side_effect=AssertionError):
            totals = process()
            self.assertEqual(totals["ready"], 1, (totals, self.sdk.resume(ticket)))
        status = self.sdk.resume(ticket)
        self.assertEqual(status["state"], "ready", status)
        self.assertEqual(len(status["sources"]), 2)
        for src in status["sources"]:
            query = self.sdk.ws.query(Source(**src))
            self.assertEqual(len(query.rows()), 1)
            self.assertTrue(
                query.rows()[0]["instrument_id"].startswith("option:TEMP:OPRA:")
            )

            # Reopen the same resolved receipt after hand-off, without synthesizing a contract ID.
            workspace = Workspace(self.work.root)
            original = Source(**src)
            options = dict(
                start=original.start, end=original.end, digest=original.digest
            )
            resolved = workspace.source(original.domain, original.instrument, **options)
            self.assertEqual(resolved, original)
            self.assertEqual(workspace.query(resolved).pin(), query.pin())
            self.assertEqual(workspace.query(resolved).estimate(), query.estimate())
            report = workspace.audit(
                resolved,
                require_cleaning=True,
                observations=True,
                expected_cleaning=original.cleaning_sha256,
            )
            self.assertEqual(report["verified_slice"]["usage"], "observations_only")
            self.assertEqual(report["verified_slice"]["rows"], 1)
            contract = query.rows()[0]["instrument_id"]
            one = workspace.source(original.domain, contract, **options)
            self.assertEqual(one.instrument, contract)
            self.assertEqual(workspace.query(one).rows(), query.rows())
            for symbol in (
                "TEMP",
                "option:TEM:OPRA",
                "option:TEMPW:OPRA",
                "option:TEMP:XNAS",
                contract + "0",
            ):
                with self.subTest(symbol=symbol), self.assertRaises(ValueError):
                    workspace.source(original.domain, symbol, **options)
            with self.assertRaises(ValueError):
                workspace.source(
                    original.domain, original.instrument, digest="sha256:" + "0" * 64
                )
            with self.assertRaises(ValueError):
                workspace.source(original.domain, original.instrument, version="9")
            with self.assertRaises(ValueError):
                workspace.source(original.domain, original.instrument, frequency="1m")


class Drain(unittest.TestCase):
    def setUp(self):
        self.old = o = old.Ingest()
        o.setUp()
        self.addCleanup(o.doCleanups)
        self.dest = Volume(o.root / "new")
        self.owner = Controller(
            o.tasks,
            o.pool,
            o.inbox,
            o.outbox,
            old.DriveColab(o.local, "a" * 64),
            o.health,
            Event(),
        )
        self.addCleanup(self.owner.close)

    def test_no_new_claims_and_retry_interrupted_copy(self):
        o = self.old
        task = o.submit(asset_type="option")
        self.assertTrue(self.owner.drain(self.dest)["complete"])
        self.assertFalse(o.tasks.known(task.sha))
        self.assertFalse(self.dest.list_files())
        o.tasks.discover(
            task, o.inbox.items["manifest-" + task.sha + ".json"], old.clock()
        )
        self.assertFalse(self.owner.drain()["complete"])
        with patch.object(self.dest, "put_bytes", side_effect=OSError):
            self.assertFalse(self.owner.drain(self.dest)["complete"])
        o.outbox.refuse = "receipt-"
        self.assertEqual(self.owner.drain(self.dest)["migrated"], 1)
        o.outbox.refuse = None
        self.assertTrue(self.owner.drain(self.dest)["complete"])
        self.assertEqual(len(self.dest.list_files()), 1)
        body = MarketRequest.parse(self.dest.get_bytes(self.dest.list_files()[0]))
        self.assertEqual(body.parts[0].dataset, "option_ohlc")
        self.assertNotIn(b"payload", body.encode())
        self.assertEqual(o.tasks.status(task.sha)["reason"], "migrated")
        self.assertFalse(o.tasks.active())

    def test_only_private_enabled_snapshot_can_bind_migration(self):
        cfg = self.old.root / "settings"
        cfg.touch(mode=0o600)
        cfg.write_bytes(
            encode(
                dict(
                    schema="production-research-snapshot.v1",
                    market_requests=dict(enabled=False),
                )
            )
        )
        self.assertIsNone(market_inbox(cfg))
        cfg.chmod(0o644)
        with self.assertRaises(ValueError):
            market_inbox(cfg)

    def test_recover_inflight_once_without_claiming_another(self):
        o = self.old
        o.setup_cli()
        o.job()
        task = o.submit()
        previous = o.owner()
        previous.poll()
        previous.executor.shutdown(wait=True)
        self.assertIsNotNone(o.tasks.active())
        other = o.submit(task_id="unclaimed")
        self.owner.machine = previous.machine
        self.owner.outbox = o.outbox
        self.assertTrue(self.owner.drain(self.dest)["complete"])
        self.assertEqual(o.tasks.status(task.sha)["state"], "COMPLETED")
        self.assertFalse(o.tasks.known(other.sha))
        self.assertFalse(self.dest.list_files())
        self.assertIn("receipt-" + task.sha + ".json", o.outbox.items)
        calls = (o.root / "calls").read_text().splitlines()
        self.assertEqual((calls.count("new"), calls.count("stop")), (1, 1))
