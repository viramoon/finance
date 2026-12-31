"""Synthetic template → private exchange → binding → F1 join → policy gate."""

from contextlib import closing
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fertile_finance.domain.minute_strategy import MinuteEvaluator
from fertile_finance.runtime import (
    decision,
    execution,
    paper_feed as feed,
    paper_gateway,
)
from fertile_finance.runtime import strategy_library as library
from fertile_finance.runtime.execution_checks import Halt
from fertile_finance.runtime.minute_inputs import MinuteInputs, collector_digest
from fertile_finance.runtime.minute_report import report
from fertile_finance.runtime.minute_session import MinuteClock
from test_minute_library import compile_paper
from test_target_execution import ACCOUNT
from test_minute_replay import CATALOG, OPEN, frame
from test_minute_strategy import candle, document

ASSIGN = {"target": "TEST.ARCA", "benchmark": "PEER.NASDAQ", "regime": "VIX.INDEX"}


def encoded(value):
    return json.dumps(
        value, separators=(",", ":"), sort_keys=True, ensure_ascii=False
    ).encode()


def digest(value):
    return sha256(encoded(value)).hexdigest()


def template():
    doc = document()
    doc["apiVersion"] = "fertile.finance/paper-strategy/v2"
    spec = doc["spec"]
    spec.pop("instrument_id")
    spec.pop("asset")
    spec["inputs"] = {"target": "etf", "benchmark": "etf", "regime": "index"}
    spec["factors"]["x"]["input"] = "benchmark"
    spec["factors"]["y"] = dict(input="regime", use="return_bps", bars=2)
    entry = spec["sleeves"][0]["entry"]
    entry["rules"].append(dict(factor="y", op="lte", threshold="0"))
    entry["at_least"] = 2
    run = dict(
        id="trial",
        kind="synthetic",
        partition="stress",
        start="2024-11-29",
        end="2024-11-29",
        spec_sha256=digest(spec),
        data_sha256="b" * 64,
        instruments=ASSIGN.copy(),
        metrics=dict(
            bars=3,
            fills=0,
            initial_cash_usd="1000.00",
            turnover_usd="0",
            fees_usd="0",
            net_return_bps="0",
            max_drawdown_bps="0",
            sharpe="-0.01",
            slippage_bps="0",
        ),
    )
    doc["evidence"] = dict(development=list(ASSIGN.values()), backtests=[run])
    return doc


def joined(plan, seq, peer, regime):
    target = frame(plan, seq, 100)
    end = str(OPEN + seq * feed.MINUTE)
    rows = {}
    for role, price in [("benchmark", peer), ("regime", regime)]:
        index = role == "regime"
        rows[role] = dict(
            instrument_id=ASSIGN[role],
            license="synthetic",
            end_ns=end,
            seen_ns=end,
            config_sha256="a" * 64 if index else collector_digest(CATALOG),
            open=str(price),
            high=str(price),
            low=str(price),
            close=str(price),
            volume="0" if index else "90",
        )
    return MinuteInputs(plan).pack(target, rows)


class RoleTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.private = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.enterContext(patch.dict(os.environ, FERTILE_DATA_ROOT=str(self.root)))
        self.drive = library.Mounted(
            Path(self.enterContext(TemporaryDirectory())).resolve()
        )
        self.request = self.private / "request"
        self.out = self.private / "plan"
        self.replay = self.private / "input"
        self.db = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME

    def register(self, doc=None) -> dict:
        doc = doc or template()
        item = compile_paper(encoded(doc), "register-paper")
        self.assertEqual(item["content_sha256"], digest(doc))
        self.assertEqual(item["spec_sha256"], digest(doc["spec"]))
        self.assertNotIn("instrument_id", item)
        self.assertEqual((item["reference_count"], item["backtest_count"]), (2, 1))
        request = dict(
            apiVersion="fertile.finance/paper-binding/v1",
            kind="PaperBinding",
            id=item["id"],
            version=item["version"],
            strategy_sha256=digest(doc),
            instruments=ASSIGN.copy(),
            backtest_id="trial",
        )
        library._write(self.request, encoded(request))
        return request

    def approved(self):
        self.register()
        library.sync(self.drive)
        library.bind(self.request, self.out, allow_untested=True)
        plan = library.checked_file(self.out)
        self.assertEqual(decision._load_plan(self.out.read_bytes()), plan)
        return plan

    def test_index_preview_follows_policy_but_account_approval_rejects_index_roles(
        self,
    ):
        from fertile_finance.core.market_policy import INDEXES
        from fertile_finance.runtime import account_strategies

        doc = template()
        doc["evidence"]["backtests"][0]["kind"] = "historical"
        roots = compile_paper(encoded(doc))["supported_index_roots"]
        self.assertEqual(set(roots), set(INDEXES))
        self.assertIn("INDU", roots)
        request = self.register(doc)
        library.sync(self.drive)
        library.bind(self.request, self.out)
        with self.assertRaisesRegex(Halt, "unsupported_execution_asset"):
            account_strategies._minute(digest(request))

    def test_template_index_capabilities_are_not_a_plan_or_subscription(self):
        self.assertNotIn("supported_index_roots", compile_paper(encoded(document())))
        doc = template()
        preview = compile_paper(encoded(doc))
        self.assertEqual(preview["canonical"].encode(), encoded(doc))
        self.assertEqual(preview["strategy"]["content_sha256"], digest(doc))
        roots = preview["supported_index_roots"]
        self.assertIn(ASSIGN["regime"].split(".")[0], roots)
        self.assertEqual(len(roots), len(set(roots)))
        self.assertNotIn("supported_index_roots", preview["strategy"])
        req = self.register(doc)
        library.sync(self.drive)
        saved = library.compiler("paper-get", req["id"], req["version"])
        self.assertEqual(saved["supported_index_roots"], roots)
        self.assertEqual(self.drive.read(digest(doc)), encoded(doc))
        self.assertNotIn(
            "supported_index_roots", library.compiler("paper-list")["items"][0]
        )
        for root in roots:
            self.assertRegex(root, r"^[A-Z][A-Z0-9-]{0,15}$")
            assignment = dict(ASSIGN, regime=root + ".INDEX")
            candidate = dict(req, backtest_id=None, instruments=assignment)
            bound = library.compiler("paper-bind", raw=encoded(candidate))
            self.assertEqual(bound["plan_sha256"], digest(candidate))
            self.assertEqual(bound["evidence"], "unmatched")
            # A different independent reference prevents duplicate tickers
            # from masking a tradable-role validation error.
            peer = next(other for other in roots if other != root)
            for role in ("target", "benchmark"):
                invalid = dict(ASSIGN, regime=peer + ".INDEX")
                invalid[role] = root + ".XNYS"
                with self.assertRaises(library.LibraryError):
                    library.compiler(
                        "paper-bind", raw=encoded(dict(candidate, instruments=invalid))
                    )
        for unknown in ("DEMO.INDEX", "VX-20251217.INDEX"):
            invalid = dict(ASSIGN, regime=unknown)
            with self.assertRaises(library.LibraryError):
                library.compiler(
                    "paper-bind",
                    raw=encoded(dict(req, backtest_id=None, instruments=invalid)),
                )

    def test_canonical_template_preserves_evidence_but_cannot_trade(self):
        doc = template()
        request = self.register(doc)
        with self.assertRaisesRegex(library.LibraryError, "strategy_not_verified"):
            library.bind(self.request, self.out, allow_untested=True)
        library.sync(self.drive)
        key = request["strategy_sha256"]
        self.assertEqual(self.drive.read(key), encoded(doc))
        with self.assertRaisesRegex(library.LibraryError, "paper_binding_required"):
            library.pin(request["id"], request["version"], key, self.out)
        with self.assertRaisesRegex(library.LibraryError, "paper_binding_required"):
            library.load_plan(encoded(doc))
        with self.assertRaisesRegex(library.LibraryError, "experimental_binding"):
            library.bind(self.request, self.out)
        self.assertFalse(self.out.exists())
        with self.assertRaisesRegex(library.LibraryError, "binding_not_pinned"):
            library.checked_file(self.request)
        with (
            patch(
                "sys.argv",
                [
                    "finance-strategies",
                    "bind",
                    "--input",
                    str(self.request),
                    "--output",
                    str(self.out),
                    "--allow-untested",
                ],
            ),
            patch("sys.stdout", new_callable=StringIO) as stdout,
            patch("os.umask"),
        ):
            self.assertEqual(library.main(), 0)
            receipt = json.loads(stdout.getvalue())
        self.assertEqual(receipt["plan_sha256"], digest(request))
        self.assertEqual(receipt["evidence"], "synthetic")
        self.assertEqual(self.out.read_bytes(), encoded(request))
        self.assertEqual(library.sync(self.drive)["uploaded"], 0)
        self.assertEqual(self.drive.names(), {key})
        with (
            TemporaryDirectory() as empty,
            patch.dict(os.environ, FERTILE_DATA_ROOT=empty),
        ):
            self.assertEqual(library.sync(self.drive, pull_only=True)["downloaded"], 1)
            with self.assertRaisesRegex(library.LibraryError, "binding_not_pinned"):
                library.checked_file(self.out)

    def test_failed_first_output_does_not_pin_an_experimental_request(self):
        self.register()
        library.sync(self.drive)
        library._write(self.out, b"do not overwrite")
        with self.assertRaises(FileExistsError):
            library.bind(self.request, self.out, allow_untested=True)
        self.assertEqual(self.out.read_bytes(), b"do not overwrite")
        with self.assertRaisesRegex(library.LibraryError, "binding_not_pinned"):
            library.checked_file(self.request)

    def test_exact_historical_match_and_experimental_rebinding(self):
        doc = template()
        doc["evidence"]["backtests"][0]["kind"] = "historical"
        request = self.register(doc)
        library.sync(self.drive)
        receipt = library.bind(self.request, self.out)
        self.assertEqual(receipt["evidence"], "historical")
        request["instruments"]["benchmark"] = "OTHER.ARCA"
        self.request.write_bytes(encoded(request))
        other = self.private / "other"
        with self.assertRaisesRegex(library.LibraryError, "paper_backtest_mismatch"):
            library.bind(self.request, other, allow_untested=True)
        request["backtest_id"] = None
        self.request.write_bytes(encoded(request))
        with self.assertRaisesRegex(library.LibraryError, "experimental_binding"):
            library.bind(self.request, other)
        alt = library.bind(self.request, other, allow_untested=True)
        self.assertNotEqual(alt["plan_sha256"], receipt["plan_sha256"])
        self.assertEqual(alt["evidence"], "unmatched")
        self.assertEqual(
            library.checked_file(other).references["benchmark"], "OTHER.ARCA"
        )
        with self.assertRaises(FileExistsError):
            library.bind(self.request, other, allow_untested=True)
        self.out.write_bytes(self.out.read_bytes() + b"\n")
        with self.assertRaisesRegex(library.LibraryError, "invalid_paper_binding"):
            library.checked_file(self.out)

    def test_bad_templates_and_evidence_fail_before_registration(self):
        for path, value in [
            ("spec/instrument_id", "TEST.ARCA"),
            ("spec/inputs/target", "index"),
            ("spec/inputs/unused", "etf"),
            ("spec/factors/x/input", "absent"),
            ("spec/factors/y/use", "money_flow_bps"),
            ("spec/asset", None),
            ("evidence/development", ["TEST.ARCA"] * 2),
            ("evidence/backtests/0/instruments/regime", "LEVEL.XNAS"),
            ("evidence/backtests/0/instruments/target", "VIX.ARCA"),
            ("evidence/backtests/0/metrics/fees_usd", 1),
            ("evidence/backtests/0/metrics/bars", 0),
            ("evidence/backtests/0/start", "2024-11-30"),
            ("evidence/backtests/0/spec_sha256", "f" * 64),
            ("evidence/backtests/0/data_sha256", "z" * 64),
            ("evidence/backtests/0/partition", "live"),
        ]:
            doc = template()
            obj = doc
            *fields, name = path.split("/")
            for key in fields:
                obj = obj[int(key) if isinstance(obj, list) else key]
            obj[name] = value
            doc["evidence"]["backtests"][0]["spec_sha256"] = (
                value if name == "spec_sha256" else digest(doc["spec"])
            )
            with self.subTest(path=path), self.assertRaises(library.LibraryError):
                compile_paper(encoded(doc))
        doc = template()
        doc["evidence"]["backtests"] *= 2
        with self.assertRaises(library.LibraryError):
            compile_paper(encoded(doc))
        doc["evidence"]["backtests"] = []
        self.assertEqual(compile_paper(encoded(doc))["strategy"]["backtest_count"], 0)
        del doc["evidence"]
        with self.assertRaises(library.LibraryError):
            compile_paper(encoded(doc))

    def test_untrusted_binding_is_strict_even_with_opt_in(self):
        row = self.register()
        library.sync(self.drive)
        for override in [
            {"strategy_sha256": "d" * 64},
            {"extra": "unexpected"},
            {"backtest_id": "missing"},
            {"instruments": {"target": "TEST.ARCA"}},
            {"instruments": dict(ASSIGN, extra="OTHER.ARCA")},
            {"instruments": dict(ASSIGN, target="PEER.ARCA")},
            {"instruments": dict(ASSIGN, regime="OTHER.INDEX")},
            {"instruments": dict(ASSIGN, target="VIX.INDEX")},
            {"instruments": dict(ASSIGN, target="TEST.INVALID")},
        ]:
            self.request.write_bytes(encoded(dict(row, **override)))
            with self.assertRaises(library.LibraryError):
                library.bind(self.request, self.out, allow_untested=True)
        self.request.write_bytes(b'{"kind":"PaperBinding",' + encoded(row)[1:])
        with self.assertRaises(library.LibraryError):
            library.bind(self.request, self.out, allow_untested=True)
        self.assertFalse(self.out.exists())

    def test_joined_replay_restart_execution_policy_and_private_trace(self):
        plan = self.approved()
        frames = [
            joined(plan, seq, peer, 10)
            for seq, peer in enumerate([100, 100, 101, 99], 1)
        ]

        def replay(rows):
            self.replay.write_bytes(b"".join(rows))
            decision._consume(
                plan, self.replay, self.db, follow=False, stopped=lambda: False
            )

        replay(frames[:2])
        replay(frames)
        replay(frames)
        summary = report(self.root, 10, None)
        self.assertEqual(
            [r["target"] for r in summary["frames"]], ["none", "none", "long", "flat"]
        )
        for output in summary["frames"]:
            self.assertEqual(
                (output["match"], output["reference_count"]), ("synthetic", 2)
            )
        for private in [
            *ASSIGN.values(),
            "regime",
            "benchmark",
            plan.content_sha256,
            plan.strategy_sha256,
        ]:
            self.assertNotIn(private, json.dumps(summary))
        limits = SimpleNamespace(
            max_signal_age_seconds=90,
            max_session_buys=1,
            max_session_buy_usd="50",
            plan_sha256=plan.content_sha256,
            contracts={plan.instrument_id: 37},
        )
        with closing(sqlite3.connect(self.db)) as source:
            self.assertEqual(
                execution._approved_minute(self.root, limits, source), plan
            )
            results = source.execute(
                "SELECT instrument_id,target_shares FROM decisions ORDER BY replay_offset"
            ).fetchall()
            self.assertEqual(results, [("TEST.ARCA", "2"), ("TEST.ARCA", "0")])
            limits.contracts[ASSIGN["benchmark"]] = 38
            with self.assertRaisesRegex(Halt, "unapproved_target"):
                execution._approved_minute(self.root, limits, source)
            library._binding_path(plan.content_sha256).unlink()
            with self.assertRaisesRegex(Halt, "strategy_not_verified"):
                execution._approved_minute(self.root, limits, source)

    def setup_preflight(self, plan):
        self.enterContext(
            patch.dict(
                os.environ,
                IB_ACCOUNT_MODE="paper",
                IB_ALLOWED_ACCOUNT=ACCOUNT,
                IB_PAPER_GATEWAY_ADDRESS="127.0.0.1:4003",
                IB_GATEWAY_ADDRESS="127.0.0.1:4002",
                IB_TRADER_CLIENT_ID="93",
                IB_QUOTE_CLIENT_ID="94",
            )
        )
        policy = self.private / "policy"
        limits = execution.Limits(
            plan.content_sha256, {plan.instrument_id: 37}, 50, "1000", 100, 90, 2, "100"
        )
        library._write(policy, encoded(vars(limits)))
        return policy

    def test_require_exact_minute_plan_before_new_window_or_gateway(self):
        plan = self.approved()
        policy = self.setup_preflight(plan)
        original = policy.read_bytes()
        native = self.enterContext(patch.object(paper_gateway, "_native"))
        gateway = self.enterContext(patch.object(paper_gateway, "Gateway"))
        quotes = self.enterContext(patch.object(paper_gateway, "IBQuotes"))

        def rejected(path, reason):
            for symbol in (None, plan.instrument_id, ASSIGN["benchmark"]):
                with self.subTest(symbol=symbol, reason=reason):
                    with self.assertRaisesRegex(Halt, reason):
                        execution.preflight(self.root, policy, symbol, minute_plan=path)
            self.assertFalse(self.db.parent.exists())

        rejected(self.private / "absent", "strategy_not_verified")
        with self.assertRaisesRegex(Halt, "unapproved_target"):
            execution.preflight(
                self.root, policy, ASSIGN["benchmark"], minute_plan=self.out
            )
        assert plan.strategy_sha256 is not None
        template_path = (
            self.root / "private-strategies" / (plan.strategy_sha256 + ".json")
        )
        self.assertTrue(template_path.is_file())
        rejected(template_path, "strategy_not_verified")
        template_copy = self.private / "template"
        library._write(template_copy, template_path.read_bytes())
        rejected(template_copy, "strategy_not_verified")
        rejected(library._binding_path(plan.content_sha256), "strategy_not_verified")
        alternate = self.private / "different"
        request = json.loads(self.request.read_bytes())
        request["backtest_id"] = None
        request["instruments"]["benchmark"] = "OTHER.ARCA"
        self.request.write_bytes(encoded(request))
        library.bind(self.request, alternate, allow_untested=True)
        rejected(alternate, "unapproved_target")
        policy.write_bytes(encoded(dict(json.loads(original), plan_sha256="f" * 64)))
        rejected(self.out, "strategy_not_verified")
        policy.write_bytes(
            encoded(
                dict(
                    json.loads(original),
                    contracts={plan.instrument_id: 37, ASSIGN["benchmark"]: 38},
                )
            )
        )
        rejected(self.out, "unapproved_target")
        policy.write_bytes(original)
        library._binding_path(plan.content_sha256).unlink()
        rejected(self.out, "strategy_not_verified")
        native.assert_not_called()
        gateway.assert_not_called()
        quotes.assert_not_called()

    def test_explicit_minute_preflight_is_distinct_from_legacy_checks(self):
        plan = self.approved()
        policy = self.setup_preflight(plan)
        native = self.enterContext(patch.object(paper_gateway, "_native"))
        gateway = self.enterContext(patch.object(paper_gateway, "Gateway"))
        args = [
            "execute",
            "--mode",
            "paper",
            "--policy",
            str(policy),
            "--minute-plan",
            str(self.out),
        ]
        with (
            patch("sys.argv", args + ["--check"]),
            patch("sys.stdout", new_callable=StringIO) as stdout,
            patch("os.umask"),
        ):
            self.assertEqual(execution.main(), 0)
            result = json.loads(stdout.getvalue())
        self.assertEqual(result["minute_plan"], "verified")
        self.assertEqual((result["approved"], result["orders"]), (1, 0))
        for private in (ACCOUNT, str(self.out), plan.content_sha256, *ASSIGN.values()):
            self.assertNotIn(private, stdout.getvalue())
        native.assert_called_once()
        native.reset_mock()
        library._binding_path(plan.content_sha256).unlink()
        with (
            patch("sys.argv", args + ["--probe", plan.instrument_id]),
            patch("sys.stderr", new_callable=StringIO) as stderr,
            patch("os.umask"),
        ):
            self.assertEqual(execution.main(), 1)
            self.assertEqual(stderr.getvalue().strip(), "strategy_not_verified")
        for action in ([], ["--follow"], ["--reconcile-only"]):
            with (
                patch("sys.argv", args + action),
                patch("sys.stderr", new_callable=StringIO),
                self.assertRaises(SystemExit) as error,
            ):
                execution.main()
            self.assertEqual(error.exception.code, 2)
        native.assert_not_called()
        gateway.assert_not_called()
        self.assertFalse(self.db.parent.exists())

    def test_fixed_minute_plan_checks_the_selected_private_copy(self):
        item = compile_paper(encoded(document()), "register-paper")
        library.sync(self.drive)
        library.pin(item["id"], item["version"], item["content_sha256"], self.out)
        policy = self.setup_preflight(library.checked_file(self.out))
        with patch.object(paper_gateway, "_native") as native:
            verified = execution.preflight(
                self.root, policy, None, minute_plan=self.out
            )
            self.assertEqual(verified["minute_plan"], "verified")
            cached = execution.preflight(self.root, policy, None)
            self.assertEqual(cached["minute_plan"], "cache_only")
            inside = (
                self.root / "private-strategies" / (item["content_sha256"] + ".json")
            )
            with self.assertRaisesRegex(Halt, "strategy_not_verified"):
                execution.preflight(self.root, policy, None, minute_plan=inside)
            self.out.write_bytes(self.out.read_bytes() + b"\n")
            with self.assertRaisesRegex(Halt, "strategy_not_verified"):
                execution.preflight(self.root, policy, None, minute_plan=self.out)
            self.assertEqual(native.call_count, 2)
        self.assertFalse(self.db.parent.exists())

    def test_fixed_preflight_rejects_expanded_contracts_before_sdk(self):
        item = compile_paper(encoded(document()), "register-paper")
        library.sync(self.drive)
        library.pin(item["id"], item["version"], item["content_sha256"], self.out)
        plan = library.checked_file(self.out)
        policy = self.setup_preflight(plan)
        expanded = json.loads(policy.read_bytes())
        extra = "EXTRA.NASDAQ"
        expanded["contracts"][extra] = 38
        policy.write_bytes(encoded(expanded))
        with (
            patch.object(paper_gateway, "_native") as native,
            patch.object(
                paper_gateway, "Gateway", side_effect=AssertionError
            ) as gateway,
            patch.object(paper_gateway, "IBQuotes") as quotes,
        ):
            for symbol in (None, plan.instrument_id, extra):
                with (
                    self.subTest(symbol=symbol),
                    self.assertRaisesRegex(Halt, "unapproved_target"),
                ):
                    execution.preflight(self.root, policy, symbol, minute_plan=self.out)
            native.assert_not_called()
            gateway.assert_not_called()
            quotes.assert_not_called()
        self.assertFalse(self.db.parent.exists())

    def test_selected_probe_stays_read_only_and_legacy_check_is_explicit(self):
        plan = self.approved()
        policy = self.setup_preflight(plan)
        with (
            patch.object(paper_gateway, "_native"),
            patch.object(paper_gateway, "Gateway") as gateway,
            patch.object(paper_gateway, "IBQuotes") as quotes,
        ):
            session = gateway.return_value.__enter__.return_value
            session.positions.return_value = {}
            session.confirmed, session.failure, session.open = True, None, False
            session.tick_size.return_value = Decimal("0.01")
            session.client.isConnected.return_value = True
            feed_mock = quotes.return_value.__enter__.return_value
            book = feed_mock.book.return_value
            book.bid, book.ask = Decimal("10.00"), Decimal("10.01")
            probe = execution.preflight(
                self.root, policy, plan.instrument_id, minute_plan=self.out
            )
            self.assertEqual(probe["minute_plan"], "verified")
            self.assertEqual(probe["order_permission"], "unverified")
            self.assertEqual(probe["orders"], 0)
            session.prepare.assert_called_once_with(plan.instrument_id, 37)
            feed_mock.book.assert_called_once_with(plan.instrument_id)
            book.verify.assert_called_once()
            session.submit.assert_not_called()
            gateway.reset_mock()
            legacy = execution.Limits(
                "a" * 64, {plan.instrument_id: 37}, 5, "50", 100, 60
            )
            policy.write_bytes(encoded(vars(legacy)))
            offline = execution.preflight(self.root, policy, None)
            self.assertEqual(offline["minute_plan"], "not_checked")
            gateway.assert_not_called()
        self.assertFalse(self.db.parent.exists())

    def test_join_rejects_lookahead_duplicates_stale_levels_and_source_switch(self):
        plan = self.approved()
        prefix = joined(plan, seq=1, peer=100, regime=10)
        frame2 = joined(plan, seq=2, peer=101, regime=10)
        row = json.loads(frame2)
        invalid = [
            encoded(row["target"]),
            encoded(dict(row, references={})),
            encoded(dict(row, references=dict(row["references"], other={}))),
            frame2.replace(b'"regime":', b'"regime":{},"regime":'),
        ]
        for field, bad in [
            ("seen_ns", str(OPEN + 2 * feed.MINUTE + 2)),
            ("end_ns", str(OPEN + feed.MINUTE)),
            ("instrument_id", "OTHER.INDEX"),
            ("high", "9"),
            ("volume", "1"),
            ("license", "different"),
            ("open", "1e1"),
            ("close", 10),
            ("config_sha256", "c" * 64),
            ("revision", "1"),
        ]:
            copy = deepcopy(row)
            copy["references"]["regime"][field] = bad
            invalid.append(encoded(copy))
        inputs = MinuteInputs(plan)
        target, refs = inputs.unpack(prefix)
        inputs.check(feed.Event.from_json(target), refs)
        for n, candidate in enumerate(invalid):
            with (
                self.subTest(n=n),
                self.assertRaisesRegex(ValueError, "invalid_paper_reference"),
            ):
                target, refs = inputs.unpack(candidate)
                inputs.check(feed.Event.from_json(target), refs)
        self.replay.write_bytes(prefix + invalid[-1] + b"\n")
        with self.assertRaisesRegex(decision.DecisionError, "invalid_paper_reference"):
            decision._consume(
                plan, self.replay, self.db, follow=False, stopped=lambda: False
            )
        with closing(sqlite3.connect(self.db)) as source:
            self.assertEqual(execution.checkpoint(source), len(prefix))
        third = joined(plan, 3, 101, 10)
        self.replay.write_bytes(prefix + third)
        with self.assertRaisesRegex(decision.DecisionError, "/seq"):
            decision._consume(
                plan, self.replay, self.db, follow=False, stopped=lambda: False
            )
        # A contiguous event sequence must not conceal a missing clock minute.
        self.replay.write_bytes(prefix + third.replace(b'"seq":"3"', b'"seq":"2"'))
        with self.assertRaisesRegex(decision.DecisionError, "minute_gap"):
            decision._consume(
                plan, self.replay, self.db, follow=False, stopped=lambda: False
            )

    def test_reference_factors_affect_only_target_and_do_not_carry_between_sessions(
        self,
    ):
        plan = self.approved()
        engine = MinuteEvaluator(plan)
        with self.assertRaisesRegex(ValueError, "invalid_paper_reference"):
            engine.evaluate(candle(100), 0, "a", 1, 60)
        self.assertEqual(len(engine.history), 0)
        for day, regime, expected in [("a", 10, 2), ("b", 11, 0)]:
            for i, peer in enumerate([100, 100, 101], 1):
                signal = engine.evaluate(
                    candle(100),
                    i,
                    day,
                    i,
                    60,
                    references={
                        "benchmark": candle(peer),
                        "regime": candle(regime if i == 3 else 10, volume=0),
                    },
                )
                if i < 3:
                    self.assertIsNone(signal)
            self.assertIsNotNone(signal)
            assert signal is not None
            self.assertEqual(signal.instrument_id, ASSIGN["target"])
            self.assertEqual(signal.target_shares, expected)

    def test_feed_joins_only_when_every_reference_is_current(self):
        plan = self.approved()
        end = OPEN + feed.MINUTE
        config = self.private / "radar"
        library._write(config, b"private-test")
        observed = json.loads(joined(plan, 1, 100, 10))["references"]["regime"]
        calendar = MinuteClock().calendar

        def bars(*, bar_types, start, end):
            price = SimpleNamespace(as_decimal=lambda: Decimal(100))
            return [
                SimpleNamespace(
                    bar_type=bar_types[0],
                    ts_event=end,
                    ts_init=end,
                    open=price,
                    low=price,
                    high=price,
                    close=price,
                    volume=price,
                )
            ]

        reader = SimpleNamespace(bars=bars)

        def publish(radar):
            feed.publish(
                self.root,
                plan,
                "etf",
                None,
                self.replay,
                False,
                reader,
                calendar,
                radar=radar,
            )

        with (
            patch.object(feed, "grant_label", return_value="synthetic"),
            patch.object(feed, "collector_id", return_value=CATALOG),
            patch.object(feed.time, "time_ns", return_value=end + 1),
            patch.object(feed, "latest", return_value=end) as latest,
            patch.object(feed, "compiler", return_value=None) as compiler,
            patch("sys.stdout", new_callable=StringIO),
        ):
            with self.assertRaisesRegex(Halt, "paper_reference_unavailable"):
                publish(None)
            with self.assertRaisesRegex(Halt, "paper_reference_unavailable"):
                publish(config)
            self.assertEqual(self.replay.read_bytes(), b"")
            compiler.return_value = observed
            latest.side_effect = [end, end - feed.MINUTE]
            with self.assertRaisesRegex(Halt, "paper_reference_unavailable"):
                publish(config)
            latest.side_effect = None
            compiler.side_effect = [observed, None]
            with self.assertRaisesRegex(Halt, "paper_reference_unavailable"):
                publish(config)
            compiler.side_effect = [observed, dict(observed, close="11")]
            with self.assertRaisesRegex(Halt, "paper_reference_unavailable"):
                publish(config)
            compiler.side_effect = None
            with patch.object(feed, "_read", side_effect=[b"private-test", b"changed"]):
                with self.assertRaisesRegex(Halt, "feed_changed"):
                    publish(config)
            self.assertEqual(self.replay.read_bytes(), b"")
            publish(config)
            compiler.assert_called_with(
                "paper-index", "VIX", str(end), raw=b"private-test"
            )
            publish(config)
            stream = BytesIO(self.replay.read_bytes())
            self.assertEqual(
                feed.baseline(stream, plan, "etf", "synthetic", CATALOG, calendar),
                (1, end),
            )
            self.assertEqual(
                json.loads(stream.getvalue())["references"]["regime"], observed
            )

    def test_template_without_references_keeps_plain_f1(self):
        doc = template()
        spec = doc["spec"]
        spec["inputs"] = {"target": "stock"}
        for f in spec["factors"].values():
            f["input"] = "target"
        doc["evidence"] = {"development": [], "backtests": []}
        item = compile_paper(encoded(doc), "register-paper")
        library.sync(self.drive)
        library._write(
            self.request,
            encoded(
                dict(
                    apiVersion="fertile.finance/paper-binding/v1",
                    kind="PaperBinding",
                    id=item["id"],
                    version=item["version"],
                    strategy_sha256=digest(doc),
                    instruments={"target": "ONLY.NYSE"},
                    backtest_id=None,
                )
            ),
        )
        library.bind(self.request, self.out, allow_untested=True)
        plan = library.checked_file(self.out)
        self.assertEqual(plan.references, {})
        replay = decision._MinuteReplay(plan)
        raw = frame(plan, 1, 100, asset="stock")
        self.assertEqual(MinuteInputs(plan).pack(raw, {}), raw)
        self.assertIsNone(replay.evaluate(replay.decode(raw, 0)[0], 0))

    def test_index_sources_cannot_be_mixed_even_on_first_frame(self):
        plan = self.approved()
        rows = json.loads(joined(plan, 1, 100, 10))
        # Isolate transport validation for two index roles.
        spec = deepcopy(plan.spec)
        spec["inputs"]["benchmark"] = "index"

        references = {"benchmark": "SPX.INDEX", "regime": "VIX.INDEX"}
        inputs = MinuteInputs(SimpleNamespace(references=references, spec=spec))
        data = rows["references"]
        data["benchmark"].update(
            instrument_id="SPX.INDEX", volume="0", config_sha256="b" * 64
        )
        target = feed.Event.from_json(encoded(rows["target"]))
        with self.assertRaisesRegex(ValueError, "invalid_paper_reference"):
            inputs.check(target, data)
        data["benchmark"]["config_sha256"] = "a" * 64
        inputs.check(target, data)
        self.assertEqual(len(inputs.candles), 2)

    def test_full_minute_subscription_boundary_applies_only_to_bound_plans(self):
        end = OPEN + feed.MINUTE
        symbol = ASSIGN["target"]
        state = self.root / "finance-state/collector"
        state.mkdir(parents=True)
        report = {
            "source": "ib-realtime",
            "state": "ready",
            "updated_at": "2024-11-29T14:31:01Z",
            "instruments": [
                dict(instrument=symbol, last_bar_at="2024-11-29T14:31:00Z", stale=False)
            ],
        }
        status = state / "status.json"
        status.write_bytes(encoded(report))
        (state / "watermarks.json").write_bytes(encoded({symbol: end}))
        now = end + feed.NS
        self.assertEqual(feed.latest(self.root, symbol, now), end)
        with self.assertRaisesRegex(Halt, "missing_subscription_boundary"):
            feed.latest(self.root, symbol, now, streamed=True)
        for cutoff in [OPEN + 1, end - 1, end, now]:
            status.write_bytes(encoded(dict(report, subscription_ns=str(cutoff))))
            self.assertIsNone(feed.latest(self.root, symbol, now, streamed=True))
        status.write_bytes(encoded(dict(report, subscription_ns=str(OPEN))))
        self.assertEqual(feed.latest(self.root, symbol, now, streamed=True), end)

    def test_corrupt_library_is_not_reported_as_missing_version(self):
        self.register()
        library.sync(self.drive)
        library._write(
            self.root / "private-strategies" / ("a" * 64 + ".json"), b"corrupt"
        )
        with self.assertRaisesRegex(library.LibraryError, "paper_storage"):
            library.bind(self.request, self.out, allow_untested=True)

    def test_cannot_reuse_offsets_across_bindings_or_bypass_with_legacy_plan(self):
        plan = self.approved()
        limits = SimpleNamespace(plan_sha256=plan.content_sha256)
        other = SimpleNamespace(plan_sha256="d" * 64)
        with closing(sqlite3.connect(":memory:")) as db:
            execution.initialize(db)
            execution._check_window(db, limits, plan, pin=True)
            execution._check_window(db, limits, plan)
            with self.assertRaisesRegex(Halt, "plan_changed"):
                execution._check_window(db, other, plan, pin=True)
            with self.assertRaisesRegex(Halt, "plan_changed"):
                execution._check_window(db, limits, None)
        with closing(sqlite3.connect(":memory:")) as db:
            execution.initialize(db)
            db.execute(
                "INSERT INTO executions VALUES ('ref',3562,?,'old','0',0,0,0,NULL,'not_sent',0,NULL,'0')",
                (other.plan_sha256,),
            )
            with self.assertRaisesRegex(Halt, "plan_changed"):
                execution._check_window(db, limits, plan, pin=True)
            self.assertEqual(execution._ledger_offset(db), 3562)
