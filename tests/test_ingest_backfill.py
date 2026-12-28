"""Outbound counters and real locks, no credentials or external endpoints."""

from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Event
import time
import unittest
from unittest.mock import Mock, patch

import history_health as health
import test_ingest_databento as eq
import test_market_ingest as market
import test_nbbo_history as quotes
import test_option_history as options
from fertile_finance.data_layer import backfill, fred_collector, ingest_snapshots
from fertile_finance.data_layer.option_history import collect, runner
from fertile_finance.data_layer.option_history.terminal import Terminal


def fixture(case, cls):
    other = cls()
    case.addCleanup(other.doCleanups)
    other.setUp()
    return other


class Dispatch(unittest.TestCase):
    def setUp(self):
        self.path = health.supervisor(self)

    def test_nonblocking_shared_slot_survives_signal_replacement_and_worker_exit(self):
        command = [
            sys.executable,
            "-B",
            "-c",
            """from fertile_finance.data_layer.backfill import Deferred, dispatch
try:
    with dispatch('fred'):
        print('sent')
except Deferred as exc:
    print(str(exc))""",
        ]

        def other():
            return subprocess.check_output(command, timeout=15, text=True).strip()

        with backfill.dispatch("thetadata"):
            self.path.unlink()
            health.sample(self.path)
            self.assertEqual(other(), "busy")
            wait = self.path.parent / "history-slot/fred.waiting"
            self.assertTrue(wait.is_file())
        self.assertEqual(other(), "sent")
        self.assertFalse(wait.exists())
        self.assertEqual(other(), "sent")

    def test_clock_memory_io_and_source_checks_are_not_market_hours(self):
        for instant, changes, reason in (
            ("2026-06-09T14:00:00+00:00", {}, None),
            ("2026-06-09T22:00:00+00:00", {"cpu_bps": 7501}, "overloaded"),
            ("2026-06-09T22:00:00+00:00", {"realtime_ready": False}, "realtime"),
            ("2026-06-09T22:00:00+00:00", {}, None),
        ):
            now = int(datetime.fromisoformat(instant).timestamp())
            health.sample(self.path, observed=now, valid_until=now + 30, **changes)
            for source in backfill.HISTORY:
                self.assertEqual(backfill.reason(self.path, source, now), reason)
                self.assertEqual(backfill.reason(self.path, source, now + 30), "stale")
        for invalid in (
            dict(io_ms=51),
            dict(memory=1),
            dict(clock_error=2),
            dict(swap=2**30),
            dict(load_bps=8501),
            dict(cache_disk=0),
            dict(disk=0),
            dict(realtime_ready=1),
            dict(theta_ready="yes"),
            dict(extra=True),
        ):
            health.sample(self.path, **invalid)
            with self.assertRaises(backfill.Deferred), backfill.dispatch("databento"):
                self.fail("invalid admission")
        health.sample(self.path, databento_ready=False)
        with self.assertRaisesRegex(backfill.Deferred, "unavailable"):
            backfill.check("databento")
        backfill.check("thetadata")
        self.path.chmod(0o644)
        with self.assertRaisesRegex(backfill.Deferred, "invalid"):
            backfill.check("thetadata")

    def test_retry_after_provider_delay_rechecks_the_signal(self):
        pages = fred_collector._Pages(
            {"requests_per_minute": 60, "retries": 2},
            "",
            self.path.parent,
            Mock(),
            Mock(),
        )
        with (
            patch.object(
                fred_collector, "_request", side_effect=fred_collector._Retry(0)
            ) as http,
            patch.object(
                fred_collector,
                "sleep",
                side_effect=lambda _: self.path.unlink(missing_ok=True),
            ),
            self.assertRaisesRegex(backfill.Deferred, "missing") as wait,
        ):
            pages._fetch("observations", {})
        self.assertTrue(wait.exception.sent)
        self.assertEqual(http.call_count, 1)

    def test_research_promotion_on_v2_requires_its_own_ready_source(self):
        from test_research_market_inputs import Inputs, line

        inputs = fixture(self, Inputs)
        prepare = inputs.preparer()
        draft = dict(inputs.draft, market_requirements=[line(), line()])
        for change in (
            dict(databento_ready=False),
            dict(realtime_ready=False),
            dict(swap=2**31),
        ):
            health.sample(inputs.health, **change)
            report = prepare.prepare(draft)
            self.assertEqual(report.status["gaps"][0]["code"], "deferred")
            self.assertEqual(inputs.interests(), [])
        health.sample(inputs.health, ibkr_ready=False, theta_ready=False)
        for _ in range(2):
            self.assertEqual(prepare.prepare(draft).status["state"], "pending")
            self.assertEqual([item[-1] for item in inputs.interests()], [700])

    def test_sec_reports_do_not_authorize_company_facts_after_a_veto(self):
        import test_macro_archive
        from fertile_finance.runtime import official

        archive = fixture(self, test_macro_archive.MacroHistory)
        archive.grant["source"] = "sec"
        archive.reset_config()
        settings = self.path.parent / "settings.json"
        settings.touch(mode=0o600)
        settings.write_text(
            json.dumps(
                dict(
                    enabled=True,
                    license=archive.grant["license"],
                    source="sec",
                    cik="0000000001",
                    contact="fixture@example.invalid",
                )
            )
        )
        get = Mock(return_value=b"synthetic")
        with (
            patch.object(
                official,
                "sleep",
                side_effect=lambda _: health.sample(self.path, io_ms=51),
            ),
            self.assertRaisesRegex(backfill.Deferred, "overloaded") as wait,
        ):
            official.collect(archive.archive, "demo", settings, fetch=get)
        self.assertTrue(wait.exception.sent)
        self.assertEqual(get.call_count, 1)
        with self.assertRaises(backfill.Deferred) as blocked:
            official.collect(archive.archive, "demo", settings, fetch=get)
        self.assertFalse(blocked.exception.sent)
        self.assertEqual(get.call_count, 1)

    def test_rate_limit_is_local_across_restarts(self):
        with (
            self.assertRaises(ingest_snapshots.RequestError),
            backfill.dispatch("thetadata"),
        ):
            raise ingest_snapshots.RequestError(429)
        with (
            self.assertRaisesRegex(backfill.Deferred, "rate_limited"),
            backfill.dispatch("thetadata"),
        ):
            self.fail("throttled provider contacted")
        with backfill.dispatch("databento"):
            pass
        health.sample(
            self.path, observed=int(time.time()) + 61, valid_until=int(time.time()) + 85
        )
        with (
            patch.object(backfill.time, "time", return_value=time.time() + 61),
            backfill.dispatch("thetadata"),
        ):
            pass


class EquityDispatch(unittest.TestCase):
    def setUp(self):
        self.e = fixture(self, eq.Equities)
        self.path = Path(os.environ["FINANCE_BACKFILL_HEALTH"])
        self.e.cfg.update(
            credential=eq.write(self.e.base / "key", "synthetic"),
            history_start={name: str(eq.DAY) for name in ("mini", "summary", "daily")},
            unmetered_only=True,
        )
        self.enterContext(patch.object(eq.feed, "sdk"))
        self.client = self.enterContext(
            patch.object(eq.feed, "Historical")
        ).return_value
        self.client.cost.return_value = b"0"

    def test_live_lane_lag_and_recovery(self):
        from fertile_finance.data_layer.databento import _Guard, SECOND

        guard = _Guard()
        now = time.time_ns()
        with self.assertRaisesRegex(backfill.Deferred, "unavailable"):
            guard.realtime()
        guard.observed(Mock(rtype="mbp-1", ts_recv=now - 61 * SECOND), now)
        with self.assertRaisesRegex(backfill.Deferred, "realtime"):
            guard.realtime()
        guard.observed(Mock(rtype="ohlcv-1m", ts_event=now - 60 * SECOND), now)
        guard.realtime()
        guard.observed(Mock(rtype="system", code="slow_reader_warning"), now)
        with self.assertRaisesRegex(backfill.Deferred, "realtime"):
            guard.realtime()
        guard.observed(Mock(rtype="system", code="heartbeat"), now)
        guard.realtime()

    def test_all_products_reuse_batches_across_restarts_and_repeated_demands(self):
        for pressure in (
            dict(load_bps=9000),
            dict(realtime_ready=False),
            dict(databento_ready=False),
        ):
            health.sample(self.path, **pressure)
            self.e.ingest()
        self.path.unlink()
        self.e.ingest()
        with patch.dict(os.environ, FINANCE_BACKFILL_HEALTH=""):
            self.e.ingest()
        self.client.cost.assert_not_called()
        self.client.download.assert_not_called()
        with eq.storage.store(self.e.base) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM deferred").fetchone()[0], 0
            )
        health.sample(self.path, theta_ready=False, ibkr_ready=False)

        def rows(path, series, schema, request):
            data = dict(dataset=series.product.upper(), schema=schema)
            if schema == "ohlcv-1d":
                return [dict(eq.minute(0), **data, ts_event=request["start_ns"])]
            return [dict(eq.minute(i), **data) for i in range(210)]

        with patch.object(eq.feed, "dbn", side_effect=rows):
            for _ in range(2):
                for name in self.e.cfg["history_start"]:
                    series = self.e.history.series[name]
                    for key in ("one", "two", "two"):
                        eq.equity.demand(
                            self.e.base, series, "EXAMPLE", eq.DAY, 1000, key
                        )
                self.e.ingest()
        self.assertEqual(self.client.download.call_count, 3)
        self.assertEqual(self.client.cost.call_count, 3)
        self.assertEqual(
            [
                (r.args[1]["dataset"], r.args[1]["schema"])
                for r in self.client.download.call_args_list
            ],
            [
                ("EQUS.MINI", "ohlcv-1m"),
                ("EQUS.SUMMARY", "ohlcv-1m"),
                ("EQUS.SUMMARY", "ohlcv-1d"),
            ],
        )
        with eq.storage.store(self.e.base) as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM received WHERE archive IS NOT NULL"
                ).fetchone()[0],
                3,
            )

    def test_no_grant_or_refused_quote_never_starts_download(self):
        self.e.cfg.update(history_start={"mini": str(eq.DAY)}, unmetered_only=False)
        with self.assertRaisesRegex(ValueError, "unmetered"):
            self.e.ingest()
        self.client.cost.assert_not_called()
        self.e.cfg["unmetered_only"] = True
        self.client.cost.side_effect = backfill.ProviderError("denied", 403)
        with self.assertRaises(backfill.ProviderError):
            self.e.ingest()
        self.assertEqual(self.client.cost.call_count, 1)
        self.client.download.assert_not_called()
        receipt = json.loads(
            (self.path.parent / "history-slot/databento.json").read_bytes()
        )
        self.assertEqual(receipt["reason"], "not_entitled")
        with backfill.dispatch("thetadata"):
            pass

    def test_mid_quote_veto_is_not_a_failed_download(self):
        self.e.cfg["history_start"] = {"mini": str(eq.DAY)}

        def revoke(*_):
            health.sample(self.path, cpu_bps=9000)
            return b"0"

        self.client.cost.side_effect = revoke
        self.assertEqual(self.e.ingest()["waiting"], "overloaded")
        self.assertEqual(self.client.cost.call_count, 1)
        self.client.download.assert_not_called()
        health.sample(self.path)
        self.client.cost.side_effect = None
        # A changed price on recovery must be checked again.
        self.client.cost.return_value = b"0.000001"
        with self.assertRaisesRegex(ValueError, "payment_required"):
            self.e.ingest()
        self.client.download.assert_not_called()
        self.e.ingest()
        self.assertEqual(self.client.cost.call_count, 2)
        receipt = json.loads(
            (self.path.parent / "history-slot/databento.json").read_bytes()
        )
        self.assertEqual(receipt["reason"], "payment_required")
        self.assertEqual(receipt["completed"], 0)


class ThetaDispatch(unittest.TestCase):
    def test_existing_retry_is_not_charged_if_health_changes_after_selection(self):
        opt = fixture(self, options.Case)
        path = health.supervisor(self)
        with opt.db:
            collect.enqueue(opt.db, options.DAY, options.SYN, "oi")
            opt.db.execute("UPDATE work SET state='retry',attempts=2,reason='terminal'")

        def once():
            return runner.drain(
                opt.db, opt.cfg, opt.base, Event(), limit=1, follow=False, emit=Mock()
            )["attempted"]

        def choose(*args, **kwargs):
            job = collect.next_job(*args, **kwargs)
            path.unlink()
            return job

        with patch("http.client.HTTPConnection") as http:
            response = http.return_value.getresponse.return_value.__enter__.return_value
            response.status = 472
            with patch.object(runner, "next_job", side_effect=choose):
                self.assertEqual(once(), 0)
            self.assertEqual(once(), 0)
            self.assertEqual(
                tuple(
                    opt.db.execute("SELECT state,attempts,next_ns FROM work").fetchone()
                ),
                ("retry", 2, 0),
            )
            http.return_value.request.assert_not_called()
            health.sample(path)
            self.assertEqual(once(), 1)
            self.assertEqual(once(), 0)
            self.assertEqual(http.return_value.request.call_count, 1)

    def test_snapshot_directory_and_oi_resume_separately(self):
        f = fixture(self, market.MarketIngestTests)
        f.tape()
        path = f.health
        valid = "symbol,expiration,strike,right\nSYN,2025-12-19,100,C\n"
        port, calls = f.terminal([(200, valid), (472, "")])

        def one(stop):
            return ingest_snapshots.snapshot(
                f.base, port, market.DAY, limit=1, interval_ms=250, stop=stop
            )

        stop = Mock()
        stop.wait.side_effect = lambda _: health.sample(path, load_bps=9500)
        with self.assertRaisesRegex(backfill.Deferred, "overloaded"):
            one(stop)
        self.assertEqual(len(calls), 1)
        health.sample(path)
        self.assertEqual(one(Event())["pending"], 0)
        self.assertEqual(one(Event())["pending"], 0)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1][0], "/v3/option/history/open_interest")

    def test_nbbo_and_listing_denied_while_live_evidence_remains_available(self):
        q = fixture(self, quotes.HistoryTest)
        path = Path(os.environ["FINANCE_BACKFILL_HEALTH"])
        path.unlink()
        terminal = Terminal(q.home, q.cfg, Event())
        service = quotes.NbboHistory(q.db, terminal, lambda _: quotes.GRANT)
        with patch("http.client.HTTPConnection") as http:
            response = http.return_value.getresponse.return_value.__enter__.return_value
            response.status = 472
            self.assertEqual(service.read(quotes.W).status, "waiting")
            with (
                self.assertRaises(backfill.Deferred),
                terminal.rows("list/expirations", {}),
            ):
                self.fail("listing sent")
            http.return_value.request.assert_not_called()
            with terminal.live_rows("history/trade_quote", {}):
                pass
            self.assertEqual(http.return_value.request.call_count, 1)
            health.sample(path)
            self.assertEqual(service.read(quotes.W).status, "no_data")
            self.assertEqual(http.return_value.request.call_count, 2)
