"""One local, isolated Drive per actor, exact production ingest and publication."""

import asyncio
from decimal import Decimal
from dataclasses import replace
from pathlib import Path
import subprocess
import sys
from time import time, time_ns
import unittest
from unittest.mock import patch

import test_research_market_inputs as fixture
from fertile_finance.core.research_plan import decode, encode
from fertile_finance.data_layer.research_drive_snapshot import (
    LocalDirectoryTransport as Volume,
)
from fertile_finance.runtime.research.market_requests import process_requests
from fertile_finance.runtime.research.data_request import MarketRequest
from fertile_finance.runtime.unified import Workspace, Source
from fertile_finance.runtime.unified.cleaning import location, publish_cleaning
from fertile_finance.runtime.unified.data import INDEX, parse_utc
from fertile_finance.core.object_ref import ObjectRef


class PureData(unittest.TestCase):
    def setUp(self):
        self.inputs = f = fixture.Inputs()
        self.addCleanup(f.doCleanups)
        f.setUp()
        self.box, self.output, self.state, self.work = [
            Volume(f.base / name) for name in ("requests", "receipts", "state", "agent")
        ]
        self.owner = f.preparer()
        self.client = self.connect()
        self.line: dict = fixture.line()
        self.daily: dict = fixture.line("1d")

    def connect(self):
        return Workspace(self.work.root).data_requests(
            inbox=self.box, outbox=self.output, development=self.inputs.dev
        )

    def tick(self):
        return process_requests(self.owner, self.box, self.output, self.state.root)

    def test_resume_while_doing_other_work_and_no_compute_authority(self):
        f = self.inputs
        no_hosted = replace(f.policy, hosted_colab=False)
        f.catalog.access = tuple(replace(a, policy=no_hosted) for a in f.catalog.access)
        first = self.client.ensure("first", **self.line, priority=6)
        key = first["ticket"]
        self.assertEqual(self.connect().ensure("second", **self.line)["ticket"], key)
        self.assertEqual(len(self.box.list_files()), 1)
        self.assertEqual(self.tick()["pending"], 1)
        self.assertEqual(self.tick()["pending"], 1)
        self.assertEqual(len(f.interests()), 1)
        self.assertEqual(f.interests()[0][-1], 600)
        self.assertFalse(f.dev.exists(INDEX))
        self.assertEqual(self.client.resume(key)["code"], "missing")
        self.assertEqual(
            asyncio.run(self.client.wait(key, timeout=0))["state"], "waiting"
        )

        async def work():
            pending = asyncio.create_task(
                self.connect().wait(key, interval=1, timeout=10)
            )
            await asyncio.sleep(0)
            self.assertFalse(pending.done())
            another = self.client.ensure("independent", **self.daily)
            self.assertNotEqual(another["ticket"], key)
            f.ingest("summary")
            self.assertEqual(self.tick()["ready"], 1)
            return await pending

        ready = asyncio.run(work())
        self.assertEqual(ready["state"], "ready")
        self.assertEqual(ready["studies"], ["first", "second"])
        self.assertEqual(ready["rows"], 210)
        self.assertIsNone(ready["late_for_next_open"])
        self.assertEqual(ready["received_after_event"], 210)
        self.assertEqual(self.tick()["ready"], 0)
        revived = self.connect()
        again = revived.resume(key)
        self.assertEqual(again, ready)
        s = Source(**again["source"])
        self.assertEqual(
            revived.ws.query(s).rows()[0]["open_px"], Decimal("12.000000001")
        )
        self.assertTrue(revived.ws.audit(s, require_cleaning=True)["cleaning"])
        self.assertFalse(revived.ws.datasets()[0]["hosted_colab"])
        self.assertEqual({row["state"] for row in revived.list()}, {"ready", "waiting"})
        self.assertEqual(
            f.preparer()
            .prepare(dict(f.draft, market_requirements=[self.line]))
            .status["state"],
            "blocked",
        )
        self.assertTrue(
            all(
                n.startswith("market/")
                for n in self.box.list_files() + self.output.list_files()
            )
        )

    def test_daily_late_has_no_trading_authority_and_reuse_skips_request(self):
        # The next opening after the short July 3 session is Monday, not July 4.
        opening = parse_utc("2025-07-07T13:30:00Z")
        self.inputs.ingest("daily", recorded_ns=opening)
        key = self.client.ensure("a", **self.daily)["ticket"]
        self.assertEqual(self.tick()["ready"], 1)
        receipt = self.client.resume(key)
        self.assertEqual(receipt["usage"], "observations_only")
        self.assertEqual(receipt["late_for_next_open"], 1)
        src = Source(**receipt["source"])
        with self.assertRaisesRegex(ValueError, "too late"):
            self.client.ws.audit(src, require_cleaning=True)
        self.work = Volume(self.inputs.base / "another")
        self.assertEqual(self.connect().ensure("b", **self.daily)["state"], "ready")
        self.assertEqual(len(self.box.list_files()), 1)

    def test_holiday_delivery_is_timely_and_discovered_identity_can_be_reused(self):
        self.inputs.ingest("daily")  # July 6, before the next exchange open.
        key = self.client.ensure("first", **self.daily)["ticket"]
        self.assertEqual(self.tick()["ready"], 1)
        receipt = self.connect().resume(key)
        self.assertEqual(receipt["received_after_event"], 1)
        self.assertEqual(receipt["late_for_next_open"], 0)
        self.assertEqual(receipt["usage"], "audit_before_backtest")
        ws = self.client.ws
        (item,) = ws.datasets()
        (symbol,) = item["instruments"]
        self.assertEqual(symbol, self.daily["instrument_id"])
        src = ws.source(item["domain"], symbol, digest=item["digest"])
        self.assertEqual(src, Source(**receipt["source"]))
        report = ws.audit(src, require_cleaning=True)
        self.assertEqual(report["verified_slice"]["usage"], receipt["usage"])
        self.assertEqual(report["verified_slice"]["late_for_next_open"], 0)
        again = self.connect().ensure(
            "second", **dict(self.daily, instrument_id=symbol)
        )
        self.assertEqual(again["ticket"], key)
        self.assertEqual(len(self.box.list_files()), 1)

    def test_catalog_keeps_market_ids_usable_and_legacy_pins_readable(self):
        self.inputs.ingest("summary")
        key = self.client.ensure("first", **self.line)["ticket"]
        self.assertEqual(self.tick()["ready"], 1)
        ready = self.client.resume(key)
        src = Source(**ready["source"])
        ws = self.client.ws
        self.assertEqual(ws.datasets()[0]["instruments"], [src.instrument])
        old = replace(src, instrument=src.instrument.upper())
        legacy = ws.source(src.domain, old.instrument)
        self.assertEqual(ws.query(legacy).rows(), ws.query(src).rows())
        self.assertEqual(ws.query(old).pin()["instrument"], old.instrument)

    def test_preexisting_market_calendar_must_match_the_requested_session(self):
        from unified_fixture import seed

        day = "2025-01-13"
        future = "future:ES-20250321:CME"
        for i, (symbol, calendar, close, state, late) in enumerate(
            (
                (future, "CMES", "22", "ready", 1),
                (future, "UTC", "22", "blocked", None),
                (fixture.OTHER, "NASDAQ", "21", "ready", 0),
            )
        ):
            with self.subTest(calendar=calendar):

                def adjust(rows):
                    event = parse_utc(f"{day}T{close}:00:00Z")
                    rows[0].update(
                        calendar=calendar,
                        exchange_ts_ns=event,
                        first_available_ts_ns=event,
                        recorded_ts_ns=parse_utc(f"{day}T23:30:00Z"),
                    )

                root = self.inputs.base / f"prepublished-{i}"
                root.mkdir(mode=0o700)
                m = seed(
                    root,
                    n=1,
                    domain="feeds/market/" + "1" * 64,
                    instrument=symbol,
                    mutate=adjust,
                ).dev_manifest
                assert m is not None
                dev = Volume(root / "dev")
                publish_cleaning(
                    dev,
                    m,
                    input_rows=1,
                    excluded={},
                    checks=["synthetic"],
                    input_sha256="1" * 64,
                )
                ws = Workspace(Volume(root / "consumer").root)
                desk = ws.data_requests(
                    inbox=self.box, outbox=self.output, development=dev
                )
                receipt = desk.ensure(
                    "prepublished",
                    instrument_id=symbol,
                    start_date=day,
                    end_date=day,
                    frequency="1d",
                )
                self.assertEqual(receipt["state"], state)
                self.assertEqual(receipt.get("late_for_next_open"), late)
                self.assertEqual((ws.root / "dev" / INDEX).exists(), state == "ready")
                self.assertFalse(self.box.list_files())

    def test_tampered_cleaning_or_receipt_never_installs_index(self):
        f = self.inputs
        f.ingest("summary")
        key = self.client.ensure("a", **self.line)["ticket"]
        self.tick()
        path = f"market/receipts/{key}.json"
        saved = self.output.get_bytes(path)
        msg = decode(saved)
        ref = ObjectRef.from_dict(msg["datasets"][0]["output"]["ref"])
        for variant in (
            dict(msg, request="1" * 64),
            dict(msg, required=9, verified=9),
            dict(msg, command="anything"),
        ):
            self.output.put_bytes(path, encode(variant), immutable=False)
            self.assertEqual(self.client.resume(key)["state"], "blocked")
            self.assertFalse((self.work.root / "dev" / INDEX).exists())
        self.output.put_bytes(path, saved, immutable=False)
        f.dev.put_bytes(location(ref), b"{}", immutable=False)
        self.assertEqual(self.client.resume(key)["state"], "blocked")
        self.assertFalse((self.work.root / "dev" / INDEX).exists())

    def test_expiry_reclaims_interest_after_restart(self):
        key = self.client.ensure("a", ttl=60, **self.line)["ticket"]
        self.tick()
        self.assertTrue(self.inputs.interests())
        until = int(time()) + 62
        with patch(
            "fertile_finance.runtime.research.market_inputs.time_ns",
            return_value=until * 10**9,
        ):
            self.assertEqual(self.tick()["blocked"], 1)
        self.assertEqual(self.connect().resume(key)["code"], "expired")
        self.assertFalse(self.inputs.interests())

    def test_malformed_out_of_scope_and_unauthorized(self):
        f = self.inputs
        bad: tuple[dict, ...] = (
            dict(self.line, priority=True),
            dict(self.line, ttl=0),
            dict(self.line, frequency="trade"),
        )

        def invalid(row: dict):
            with self.assertRaises(ValueError):
                self.client.ensure("a", **row)

        for row in bad:
            invalid(row)
        raw = self.client.ensure("a", **self.line)
        task_path = self.box.list_files()[0]
        value = decode(self.box.get_bytes(task_path))
        for extra in (
            dict(kind="compute"),
            dict(program="test"),
            dict(role="controller"),
            dict(source="other"),
        ):
            with self.assertRaises(ValueError):
                MarketRequest.parse(encode(dict(value, **extra)))
        self.box.put_bytes("market/requests/" + "f" * 64 + ".json", b"{}")
        f.catalog.access = tuple(
            replace(a, operations=("history",)) for a in f.catalog.access
        )
        status = self.tick()
        self.assertEqual(status["blocked"], 1)
        self.assertEqual(status["invalid"], 1)
        self.assertEqual(self.client.resume(raw["ticket"])["code"], "permission")
        self.assertFalse(f.interests())

    def test_offline_after_put_is_idempotent(self):
        put = self.box.put_bytes

        def uncertain(*args, **kwargs):
            put(*args, **kwargs)
            raise OSError()

        with patch.object(self.box, "put_bytes", side_effect=uncertain):
            item = self.client.ensure("a", **self.line)
        self.assertEqual(item["code"], "offline")
        self.assertEqual(self.connect().resume(item["ticket"])["code"], "submitted")
        self.assertEqual(len(self.box.list_files()), 1)

    def test_separate_development_grant_for_new_history_cannot_reclassify_prior_rows(
        self,
    ):
        f = self.inputs
        self.owner.reserve_new_history = True
        self.owner.dev_cutoff_ns = fixture.stock.CLOSE + 10**9
        f.ingest("daily")
        already = self.client.ensure("a", **self.daily)
        self.assertEqual(self.tick()["blocked"], 1)
        self.assertEqual(self.client.resume(already["ticket"])["code"], "as_of")
        new = self.client.ensure("b", **self.line)
        self.assertEqual(self.tick()["pending"], 1)
        with patch.object(fixture.stock, "CLOSE", time_ns() - 3 * fixture.storage.DAY):
            f.ingest("summary")
        self.assertEqual(self.tick()["ready"], 1)
        self.assertEqual(self.client.resume(new["ticket"])["rows"], 210)
        self.assertFalse(Volume(f.base / "holdout").list_files())

    def test_feedback_cli_reads_real_progress_without_collector_dependencies(self):
        from fertile_finance.runtime.lab_files import encode as lab_bytes
        from fertile_finance.runtime.strategy_lab import dispatch

        ticket = self.client.ensure("cold-read", **self.line)["ticket"]
        # Start with the source tree and standard library only, like an isolated reader.
        reader = """
import sys
sys.path.insert(0, sys.argv.pop(1))
from fertile_finance.runtime.strategy_lab import main
code = main()
for module in ("fertile_finance.runtime.research.market_inputs", "exchange_calendars", "pyarrow", "pandas"):
    if module in sys.modules:
        raise RuntimeError(module)
sys.exit(code)
"""
        for state in ("pending", "ready"):
            if state == "ready":
                self.inputs.ingest("summary")
            result = process_requests(
                self.owner,
                self.box,
                self.output,
                self.state.root,
                lab_root=self.work.root,
            )
            self.assertEqual(result[state], 1)
            view = dispatch(self.work.root, "feedback", {})
            (transfer,) = view["transfers"]
            self.assertEqual((transfer["request"], transfer["state"]), (ticket, state))
            child = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-B",
                    "-S",
                    "-c",
                    reader,
                    str(Path(__file__).resolve().parents[1] / "python"),
                    "feedback",
                ],
                env={"FERTILE_LAB_ROOT": str(self.work.root)},
                cwd=self.work.root,
                input=b"{}",
                capture_output=True,
                timeout=30,
            )
            self.assertEqual(child.returncode, 0, child.stderr.decode())
            self.assertEqual(child.stdout, lab_bytes(view))

    def test_coverage_uses_the_verified_route_and_does_not_trust_arbitrary_fields(self):
        from fertile_finance.runtime.strategy_lab import dispatch
        from fertile_finance.runtime.unified.feedback import transfer
        from fertile_finance.runtime.lab_files import Refused, store

        now = int(time())
        plan = MarketRequest(
            self.line["start_date"],
            self.line["end_date"],
            [self.line],
            created_at=now,
            expires_at=now + 3600,
        )
        outcome = dict(
            request=plan.key, state="pending", code="missing", required=1, verified=0
        )
        transfer(self.work.root, plan, outcome)
        view = dispatch(self.work.root, "feedback", {})["transfers"][0]
        self.assertEqual(
            view["source_coverage"],
            [
                dict(
                    source="databento",
                    state="pending",
                    code="missing",
                    required=1,
                    verified=0,
                )
            ],
        )
        self.assertEqual(view["frequency"], "1m")
        self.assertEqual(view["start_date"], plan.start_date)
        self.assertEqual(view["end_date"], plan.end_date)
        self.assertNotIn(b"EXAMPLE", encode(view))
        path = f"market-progress/{plan.key}.json"
        for extra in [
            dict(source="EXAMPLE"),
            dict(code="model_name"),
            dict(verified=2),
            dict(state="ready"),
            dict(instrument_id="EXAMPLE"),
        ]:
            edited = dict(
                view, source_coverage=[dict(view["source_coverage"][0], **extra)]
            )
            store(self.work.root, path, edited, replace=True)
            with self.assertRaises(Refused):
                dispatch(self.work.root, "feedback", {})
        old = dict(outcome, expires_at=plan.expires_at)
        store(self.work.root, path, old, replace=True)
        self.assertEqual(dispatch(self.work.root, "feedback", {})["transfers"], [old])

    def test_feedback_reports_partitions_without_rewriting_or_trusting_stored_units(
        self,
    ):
        from fertile_finance.runtime.strategy_lab import dispatch
        from fertile_finance.runtime.unified.feedback import transfer
        from fertile_finance.runtime.lab_files import (
            Refused,
            decode as lab_decode,
            store,
        )

        day = self.line["start_date"]
        now = int(time())
        root = self.work.root
        option = "option:TEMP:OPRA"
        chain = dict(fixture.line("1d", option), dataset="option_chain")
        event = dict(fixture.line("event", option), dataset="option_trade_quote")
        index = fixture.line("1m", "index:SPX:CBOE")
        cases = [
            ([self.line], "1m", 1, False),
            ([self.daily], "1d", 1, False),
            ([self.line, fixture.line("1m", fixture.OTHER)], "1m", 2, True),
            ([chain, dict(chain, dataset="option_greeks")], "1d", 1, True),
            ([event], "event", 1, True),
            ([self.line, index, chain], "mixed", 3, True),
        ]
        for lines, frequency, count, extended in cases:
            with self.subTest(frequency=frequency, count=count):
                plan = MarketRequest(day, day, lines, now, now + 3600)
                rows = [
                    dict(state="ready", code="verified", required=1, verified=1)
                    for _ in plan.groups
                ]
                self.assertEqual(len(rows), len(lines))
                outcome = dict(
                    request=plan.key,
                    state="ready",
                    code="verified",
                    required=len(rows),
                    verified=len(rows),
                    datasets=rows,
                )
                transfer(root, plan, outcome)
                path = f"market-progress/{plan.key}.json"
                saved = (root / path).read_bytes()
                view = dispatch(root, "feedback", {})
                (item,) = [r for r in view["transfers"] if r["request"] == plan.key]
                self.assertEqual(item["instrument_count"], count)
                self.assertEqual(item["frequency"], frequency)
                self.assertEqual(item["verified"], len(lines))
                self.assertEqual((root / path).read_bytes(), saved)
                expected = lab_decode(saved)
                if extended:
                    expected["coverage_unit"] = "partition"
                self.assertEqual(item, expected)
                self.assertNotIn(b"TEMP", encode(view))
                self.assertNotIn(b"option_chain", encode(view))
        store(
            root, path, dict(lab_decode(saved), coverage_unit="partition"), replace=True
        )
        with self.assertRaises(Refused):
            dispatch(root, "feedback", {})
        store(root, path, dict(lab_decode(saved), instrument_count=1), replace=True)
        with self.assertRaises(Refused):
            dispatch(root, "feedback", {})

    def test_explicit_demand_resumes_same_ticket_without_promoting_backfill_to_trading(
        self,
    ):
        from fertile_finance.runtime.unified import (
            Evaluation,
            Demand,
            indicator,
            Result,
        )
        from unified_fixture import idea
        from test_unified_workflow import DECISION

        request = idea(
            data={"asset": Demand(**self.line)},
            steps=[indicator("trend", "change", "asset.close", period=3)],
            evaluate=Evaluation("trend", observations=True),
        )
        ws = self.client.ws
        with self.assertRaisesRegex(ValueError, "desk"):
            ws.test(request)
        self.assertFalse(self.box.list_files())
        status = ws.test(request, requests=self.client)
        assert isinstance(status, dict)
        self.assertEqual(status["state"], "waiting")
        ticket = status["requests"]["asset"]["ticket"]
        self.assertFalse((self.work.root / "studies").exists())
        self.assertEqual(self.tick()["pending"], 1)
        waiting = ws.test(request, requests=self.connect())
        assert isinstance(waiting, dict)
        self.assertEqual(waiting["requests"]["asset"]["ticket"], ticket)
        self.inputs.ingest("summary")
        self.assertEqual(self.tick()["ready"], 1)
        denied = ws.test(
            replace(request, evaluate=Evaluation("trend")), requests=self.client
        )
        assert isinstance(denied, dict)
        self.assertEqual(denied["state"], "blocked")
        self.assertEqual(denied["requests"]["asset"]["code"], "observations_only")
        result = ws.test(request, requests=self.connect())
        assert isinstance(result, Result)
        self.assertEqual(result.round["transfer_requests"], [ticket])
        self.assertEqual(result.round["trials"], [])
        self.assertEqual(result.round["data"]["frequency"], "1m")
        self.assertEqual(result.metrics["coverage"]["asset"]["observations"], 210)
        self.assertEqual(result.metrics["presentation"]["failures"], [])
        self.assertEqual(len(self.box.list_files()), 1)
        self.assertEqual(result.recompute(request), result.intermediate)
        result.review(**DECISION)
        ws.export_round("momentum", 1)

    def test_feedback_projection_does_not_grant_or_block_access(self):
        from fertile_finance.runtime.strategy_lab import dispatch

        f = self.inputs
        t = self.client.ensure("a", **self.line)

        def tick():
            return process_requests(
                self.owner,
                self.box,
                self.output,
                self.state.root,
                lab_root=self.work.root,
            )

        with patch(
            "fertile_finance.runtime.unified.feedback.transfer", side_effect=OSError()
        ):
            first = tick()
        self.assertEqual(first["projection_failed"], 1)
        self.assertEqual(self.client.resume(t["ticket"])["code"], "missing")
        self.assertEqual(tick()["pending"], 1)
        f.ingest("summary")
        self.assertEqual(tick()["ready"], 1)
        view = dispatch(self.work.root, "feedback", {})
        self.assertEqual(view["transfer_count"], 1)
        self.assertEqual(view["transfers"][0]["state"], "ready")
        self.assertNotIn(b"EXAMPLE", encode(view))
        self.assertNotIn(b"dataset", encode(view))
        with self.assertRaises(ValueError):
            process_requests(
                self.owner, self.box, Volume(f.base / "holdout"), self.state.root
            )

    def test_progress_must_match_the_ticket_and_report_a_waiting_reason(self):
        ticket = self.client.ensure("a", **self.line)["ticket"]
        self.assertEqual(self.tick()["pending"], 1)
        path = f"market/progress/{ticket}.json"
        row = decode(self.output.get_bytes(path))
        for changes in (dict(required=2), dict(code="permission"), dict(required=0)):
            self.output.put_bytes(path, encode(dict(row, **changes)), immutable=False)
            self.assertEqual(self.client.resume(ticket)["code"], "verification_failed")
        self.output.put_bytes(path, encode(row), immutable=False)
        self.assertEqual(self.client.resume(ticket)["code"], "missing")

    def test_retry_only_the_original_projection_after_terminal_write(self):
        from fertile_finance.runtime.strategy_lab import dispatch

        def tick(root):
            return process_requests(
                self.owner, self.box, self.output, self.state.root, lab_root=root
            )

        lab = self.work.root
        other = Volume(self.inputs.base / "other").root
        key = self.client.ensure("a", **self.line)["ticket"]
        self.assertEqual(tick(lab)["pending"], 1)
        self.inputs.ingest("summary")
        with patch(
            "fertile_finance.runtime.unified.feedback.transfer", side_effect=OSError()
        ):
            stats = tick(lab)
        self.assertEqual((stats["projection_failed"], stats["ready"]), (1, 1))
        self.assertEqual(self.client.resume(key)["state"], "ready")
        self.assertEqual(
            dispatch(lab, "feedback", {})["transfers"][0]["state"], "pending"
        )
        with (
            patch.object(self.owner, "prepare_data", side_effect=AssertionError()),
            patch.object(self.output, "put_bytes", side_effect=AssertionError()),
        ):
            tick(None)
            tick(other)
            self.assertEqual(dispatch(other, "feedback", {})["transfer_count"], 0)
            self.assertEqual(tick(lab)["ready"], 0)
            self.assertEqual(
                dispatch(lab, "feedback", {})["transfers"][0]["state"], "ready"
            )
            with patch(
                "fertile_finance.runtime.unified.feedback.transfer",
                side_effect=AssertionError(),
            ):
                tick(lab)

    def test_terminal_receipt_arrives_before_development_volume(self):
        self.inputs.ingest("summary")
        ticket = self.client.ensure("a", **self.line)["ticket"]
        self.assertEqual(self.tick()["ready"], 1)
        dev = self.inputs.dev
        check = dev.exists
        with patch.object(
            dev,
            "exists",
            side_effect=lambda name: False if name == INDEX else check(name),
        ):
            lag = self.client.resume(ticket)
            self.assertEqual((lag["state"], lag["code"]), ("waiting", "syncing"))
            self.assertNotIn("source", lag)
        self.assertEqual(self.connect().resume(ticket)["state"], "ready")
        self.assertEqual(len(self.box.list_files()), 1)

    def test_lost_network_after_verification_keeps_original_pin(self):
        self.inputs.ingest("daily")
        key = self.client.ensure("first", **self.daily)["ticket"]
        self.tick()
        initial = self.client.resume(key)
        with patch.object(self.inputs.dev, "get_bytes", side_effect=OSError()):
            offline = self.connect().resume(key)
            self.assertNotIn("source", offline)
            self.assertEqual(offline["code"], "offline")
        self.assertEqual(self.connect().resume(key), initial)

    def test_nontrading_endpoint_and_unchanged_mirror(self):
        self.inputs.ingest("summary")
        params: dict = dict(self.line, end_date="2025-07-06")
        t = self.client.ensure("a", **params)
        self.assertEqual(self.tick()["ready"], 1)
        item = self.client.resume(t["ticket"])
        self.assertEqual(item["rows"], 210)
        self.assertEqual(item["source"]["end"], "2025-07-03")
        self.assertEqual(self.connect().resume(t["ticket"]), item)


class ReviewFeedback(unittest.TestCase):
    def setUp(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        self.base = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.study = Volume(self.base / "private").root
        self.target = Volume(self.base / "web").root
        self.inbox = Volume(self.base / "inbox")

    def note(self) -> dict:
        return dict(
            schema="research-feedback.v1",
            study="one",
            round=1,
            kind="descriptive",
            failure_count=0,
            feedback={
                "framework": dict(
                    status="clear",
                    observation="Used the built-in summary",
                    impact="",
                    follow_up="",
                ),
                "data": dict(
                    status="issue",
                    observation="Minute history unavailable",
                    impact="Cannot estimate intraday risk",
                    follow_up="Check the grant",
                    code="market.gap",
                    reproduce="Request the same sessions",
                    workaround="Restrict the claim",
                ),
            },
        )

    def view(self):
        from fertile_finance.runtime.strategy_lab import dispatch

        return dispatch(self.target, "feedback", {})

    def test_aggregate_feedback_without_journals_or_automatic_issue_filing(self):
        from fertile_finance.runtime.unified.feedback import receive, record

        self.assertEqual(self.view()["rounds"], 0)
        note = self.note()
        record(self.study, note)
        self.assertFalse(self.inbox.list_files())
        for name in ("one", "two", "two"):
            record(self.study, dict(note, study=name), outgoing=self.inbox)
        self.assertEqual(receive(self.target, self.inbox), dict(imported=2, invalid=0))
        self.assertEqual(receive(self.target, self.inbox), dict(imported=0, invalid=0))
        view = self.view()
        self.assertEqual(view["rounds"], 2)
        self.assertEqual(view["clear"], 2)
        self.assertEqual(view["group_count"], 1)
        self.assertEqual(view["groups"][0]["priority"], 2)
        broken = self.note()
        broken["feedback"]["data"]["status"] = "blocked"
        broken["feedback"]["framework"] = dict(
            status="pending", observation="", impact="", follow_up=""
        )
        record(
            self.target,
            dict(broken, study="third", kind="interruption", failure_count=1),
        )
        view = self.view()
        self.assertEqual([row["priority"] for row in view["groups"]], [1, 4])
        group = view["groups"][0]
        self.assertEqual(group["occurrences"], 3)
        self.assertEqual(group["studies"], 3)
        self.assertEqual(group["reproduce"], "Request the same sessions")
        self.assertEqual(group["refs"][0]["linked"], False)
        self.assertEqual(
            (view["pending"], view["blocked"], view["failures"]), (1, 1, 1)
        )

    def test_fail_closed_on_unscreened_logs_conflicts_and_malformed_imports(self):
        from fertile_finance.runtime.unified.feedback import receive, record
        from fertile_finance.runtime.lab_files import Refused
        from fertile_finance.runtime.strategy_lab import dispatch

        note = self.note()
        record(self.study, note)
        for text in (
            "token=private",
            "/workspace/local/db",
            "https://invalid.test",
            "<b>unsafe</b>",
            "x" * 4097,
        ):
            bad = self.note()
            bad["feedback"]["data"]["observation"] = text
            with self.assertRaises((Refused, ValueError)):
                record(self.study, dict(bad, round=2), outgoing=self.inbox)
        self.assertFalse(self.inbox.list_files())
        with self.assertRaises((Refused, ValueError)):
            record(self.study, dict(note, failure_count=1))
        with self.assertRaises(Refused):
            dispatch(self.target, "feedback", {"write": True})
        self.inbox.put_bytes("market/feedback/" + "a" * 64 + ".json", b"{}")
        self.assertEqual(receive(self.target, self.inbox), dict(imported=0, invalid=1))
        self.assertEqual(self.view()["rounds"], 0)

    def test_match_annotations_to_immutable_sdk_review_and_prefer_the_ledger(self):
        from fertile_finance.runtime.unified.feedback import record
        from unified_fixture import seed, idea
        from test_unified_ideas import DECISION

        seed(self.target)
        run = Workspace(self.target).test(idea())
        self.assertEqual(self.view()["pending"], 2)
        row = run.review(**DECISION)
        note: dict = dict(
            self.note(), study=run.study.id, kind="sdk", feedback=row["feedback"]
        )
        note["feedback"]["data"]["code"] = "missing.vintages"
        record(self.target, note)
        view = self.view()
        self.assertEqual(view["rounds"], 1)
        self.assertEqual(view["groups"][0]["code"], "missing.vintages")
        self.assertTrue(view["groups"][0]["refs"][0]["linked"])
        self.assertEqual(view["pending"], 0)

    def test_resumed_interruption_retains_evidence_without_doubling_rounds(self):
        from fertile_finance.runtime.unified.feedback import record

        note = self.note()
        note["kind"] = "interruption"
        note["feedback"]["data"]["status"] = "blocked"
        record(self.target, note)
        self.assertEqual(self.view()["blocked"], 1)
        follow = self.note()
        follow["feedback"]["data"] = follow["feedback"]["framework"]
        record(self.target, follow)
        view = self.view()
        self.assertEqual((view["rounds"], view["records"]), (1, 2))
        self.assertEqual((view["resumed"], view["blocked"]), (1, 0))
        self.assertEqual(view["groups"][0]["status"], "resumed")
        self.assertEqual(view["groups"][0]["priority"], 4)
        self.assertEqual(view["groups"][0]["impact"], "Cannot estimate intraday risk")
