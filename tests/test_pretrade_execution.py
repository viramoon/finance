"""Synthetic local sockets and the broker's in-process SDK double only."""

from datetime import date
from decimal import Decimal
from importlib.util import find_spec
from io import StringIO
import json
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fertile_finance.data_layer import databento_l1 as db
from fertile_finance.data_layer.databento_hot import quote
from fertile_finance.data_layer.history_partitions import Series, sessions
from fertile_finance.runtime import execution, paper_gateway, pretrade_quotes as local
from fertile_finance.runtime.execution_checks import Halt
import test_target_execution as paper
import test_live_execution as live

DAY = date(2025, 11, 28)
(SESSION,) = sessions(DAY, DAY)
NOW = SESSION.opens + 60 * 10**9


class LocalBook(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.path = self.root / "grant"
        self.cfg = dict(
            directory=str(self.root),
            non_display_execution=True,
            schema="mbp-1",
            license="synthetic",
            version="v1",
        )
        self.path.write_text(json.dumps(self.cfg))
        self.path.chmod(0o600)
        self.market = local.Equity.open(self.path)
        self.series = Series(
            "databento", "equs.mini", "bars.1m", "synthetic", "v1", 30, "raw_unadjusted"
        )
        self.clock = self.enterContext(patch.object(local, "time", Mock()))
        self.clock.time_ns.return_value = NOW
        self.dbclock = self.enterContext(patch.object(db, "time_ns", return_value=NOW))
        self.row = quote(
            "mbp-1",
            dict(
                ts_event=NOW,
                side="B",
                action="T",
                instrument_id=42,
                sequence=7,
                price=1234567890123,
                size=55,
                bid_px_00=9999999999,
                ask_px_00=10000000001,
                bid_sz_00=14,
                ask_sz_00=8,
            ),
        )

    def start(self):
        self.push = self.enterContext(db.book(self.root, self.series, Mock()))
        self.push("SYN", "mbp-1", self.row)

    def test_cli_probe_checks_binding_before_quote_grant_without_broker_fallback(self):
        policy = self.root / "policy"
        limits = execution.Limits(paper.PLAN, {paper.SYMBOL: 37}, 5, "100", 100, 90)
        policy.write_text(json.dumps(vars(limits)))
        policy.chmod(0o600)
        args = [
            "execute",
            "--mode",
            "paper",
            "--policy",
            str(policy),
            "--probe",
            paper.SYMBOL,
        ]
        env = dict(
            FERTILE_DATA_ROOT=str(self.root),
            IB_ACCOUNT_MODE="paper",
            IB_ALLOWED_ACCOUNT=paper.ACCOUNT,
        )
        with (
            patch.dict(os.environ, env, clear=True),
            patch.object(paper_gateway, "_native") as native,
            patch.object(paper_gateway, "Gateway") as gateway,
            patch.object(paper_gateway, "IBQuotes") as quotes,
            patch("os.umask"),
        ):
            for options, reason in (
                (
                    ["--minute-plan", str(self.root / "missing")],
                    "strategy_not_verified",
                ),
                ([], "quote_not_authorized"),
            ):
                with (
                    patch("sys.argv", args + options),
                    patch("sys.stderr", new_callable=StringIO) as stderr,
                ):
                    self.assertEqual(execution.main(), 1)
                    self.assertEqual(stderr.getvalue().strip(), reason)
            native.assert_not_called()
            gateway.assert_not_called()
            quotes.assert_not_called()

    def test_latest_exact_series_no_last_price_and_recheck(self):
        with self.assertRaisesRegex(Halt, "local_quote_unavailable"):
            self.market.book(paper.SYMBOL)
        self.start()
        book = self.market.book(paper.SYMBOL)
        self.assertEqual(
            (book.bid, book.ask, book.bid_size, book.ask_size),
            (Decimal("9.999999999"), Decimal("10.000000001"), Decimal(14), Decimal(8)),
        )
        book.verify()
        self.push("SYN", "mbp-1", dict(self.row, sequence=8))
        with self.assertRaisesRegex(Halt, "quote_changed"):
            book.verify()
        book = self.market.book(paper.SYMBOL)
        self.push("SYN", "mbp-1", dict(self.row, sequence=8, ask_size="7"))
        with self.assertRaisesRegex(Halt, "quote_changed"):
            book.verify()
        book = self.market.book(paper.SYMBOL)
        self.clock.time_ns.return_value = NOW + 3_000_000_001
        with self.assertRaisesRegex(Halt, "stale_quote"):
            book.guard(1, book.ask, lambda: None)()

    def test_future_quote_never_displaces_a_usable_frame(self):
        self.start()
        old = self.market.book(paper.SYMBOL)
        self.push("SYN", "mbp-1", dict(self.row, ts_event=NOW + 60 * 10**9, sequence=8))
        old.verify()
        for seq, seconds in enumerate((1, 2, 59, 3), 9):
            now = NOW + seconds * 10**9
            self.dbclock.return_value = self.clock.time_ns.return_value = now
            fresh = dict(self.row, ts_event=now, sequence=seq, ask_size=str(seq))
            self.push("SYN", "mbp-1", fresh)
            self.push(
                "SYN", "mbp-1", dict(self.row, ts_event=now - 1, sequence=seq + 1)
            )
            self.push("SYN", "mbp-1", dict(self.row, ts_event=now, sequence=seq - 1))
            current = self.market.book(paper.SYMBOL)
            self.assertEqual(current.ask_size, Decimal(seq))
            current.verify()

    def test_no_missing_side_degradation_or_wrong_product(self):
        self.start()
        for changes in [
            dict(ask_size="0"),
            dict(bid="123"),
            dict(bid_size=None),
            dict(ask=None),
        ]:
            self.push("SYN", "mbp-1", dict(self.row, **changes))
            with self.assertRaises(Halt):
                self.market.book(paper.SYMBOL)
        for changes in [
            dict(schema="tbbo"),
            dict(non_display_execution=False),
            dict(non_display_execution=1),
        ]:
            self.path.write_text(json.dumps(dict(self.cfg, **changes)))
            with self.assertRaises(Halt):
                local.Equity.open(self.path)
        with self.assertRaisesRegex(Halt, "quote_not_authorized"):
            self.market.book(paper.SYMBOL)
        with self.assertRaisesRegex(Halt, "quote_not_authorized"):
            local.select(None, None)
        with self.assertRaisesRegex(Halt, "unsupported_quote_schema"):
            local.select("tbbo", self.path)
        self.assertIsNone(local.select("ibkr-frozen", None))

    def test_current_side_must_fit_range_even_if_last_trade_is_at_reference(self):
        self.row.update(bid="9.99", ask="10.12", price="10")
        self.start()
        book = self.market.book(paper.SYMBOL)
        limits = execution.Limits(paper.PLAN, {paper.SYMBOL: 37}, 10, "2000", 100, 60)
        target = execution.Target(
            1, paper.PLAN, paper.SYMBOL, str(NOW), 2, "10", str(NOW)
        )
        with (
            patch.object(execution.time, "time_ns", return_value=NOW),
            self.assertRaisesRegex(Halt, "price_deviation"),
        ):
            limits.price(target, 1, book.bid, book.ask, Decimal("0.01"))

    def test_session_dual_time_and_generation(self):
        with patch.object(db, "latest") as latest:

            def set_row(**kwargs):
                latest.return_value = dict(
                    dict(
                        generation="b" * 32,
                        quote=dict(self.row, ts_event=str(NOW)),
                        received_ns=str(NOW),
                        dataset="EQUS.MINI",
                        symbol="SYN",
                        schema="mbp-1",
                        series=self.series.identity,
                    ),
                    **kwargs,
                )

            set_row()
            book = self.market.book(paper.SYMBOL)
            set_row(generation="c" * 32)
            with self.assertRaisesRegex(Halt, "quote_changed"):
                book.verify()
            for bad in [
                dict(dataset="EQUS.SUMMARY"),
                dict(schema="tbbo"),
                dict(received_ns=str(NOW + 1)),
                dict(quote=dict(self.row, ts_event=str(NOW - 3000000001))),
            ]:
                set_row(**bad)
                with self.assertRaises(Halt):
                    self.market.book(paper.SYMBOL)
            self.clock.time_ns.return_value = SESSION.opens
            set_row(
                quote=dict(self.row, ts_event=str(SESSION.opens - 1)),
                received_ns=str(SESSION.opens),
            )
            with self.assertRaisesRegex(Halt, "outside_session"):
                self.market.book(paper.SYMBOL)

    def test_local_options_diagnostic_never_submit(self):
        endpoint = self.root / "theta-l1.sock"
        market = local.Options(self.root)
        contract = local.Option("SYN", DAY, "123.120", "C")
        self.assertEqual(contract.key()["strike"], "123.12")
        for strike in ["1.0001", "0", "1e3", "-1"]:
            with self.assertRaises(Halt):
                local.Option("SYN", DAY, strike, "C").key()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(str(endpoint))
            endpoint.chmod(0o600)
            server.listen()
            server.settimeout(3)
            commands = []

            def serve():
                for _ in range(5):
                    client, _ = server.accept()
                    with client:
                        with client.makefile("rb") as f:
                            req = json.loads(f.readline())
                        commands.append(req["op"])
                        row = dict(
                            dataset="THETA",
                            schema="quote",
                            contract=contract.key(),
                            generation="d" * 32,
                            received_ns=str(NOW),
                            quote=dict(self.row, ts_event=str(NOW)),
                        )
                        client.sendall(
                            json.dumps(
                                row if req["op"] == "latest" else {"accepted": True}
                            ).encode()
                            + b"\n"
                        )

            worker = Thread(target=serve, daemon=True)
            worker.start()
            market.portfolio([contract], [])
            market.candidate(contract, 5)
            book = market.book(contract)
            book.verify()
            self.assertEqual(book.side(-1), Decimal("9.999999999"))
            with self.assertRaisesRegex(Halt, "option_execution_disabled"):
                book.guard(1, book.ask, lambda: None)
            market.remove(contract)
            worker.join(3)
            self.assertEqual(
                commands, ["portfolio", "candidate", "latest", "latest", "remove"]
            )

    @unittest.skipUnless(find_spec("ibapi"), "needs the broker SDK double")
    def test_paper_and_live_route_check_only_local_book(self):
        self.row.update(bid="9.99", ask="10.01")
        self.start()
        fixture = paper.PaperAdapterTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        policy, _ = fixture._trial_files(self.root)
        with patch.object(
            paper_gateway, "IBQuotes", side_effect=AssertionError("broker quote")
        ):
            execution.run(self.root, policy, False, market=self.market)
        self.assertEqual(len(fixture.messages), 1)
        self.assertEqual(
            Decimal(str(fixture.messages[0].order.lmtPrice)), Decimal("10.01")
        )
        self.assertEqual(
            [x.args[2] for x in fixture.trade.connect.call_args_list], [93]
        )
        live_fixture = live.LiveTests()
        self.addCleanup(live_fixture.doCleanups)
        live_fixture.setUp()
        fixture.session = live.ACCOUNT
        self.enterContext(patch.object(paper, "ACCOUNT", live.ACCOUNT))
        approved = SimpleNamespace(
            content_sha256=live.PLAN,
            instrument_id=live.SYMBOL,
            match="historical",
            instruments={"target": live.SYMBOL},
        )
        path = live_fixture.root / "private-strategies" / (live.PLAN + ".json")
        path.parent.mkdir()
        path.touch()
        with (
            patch(
                "fertile_finance.runtime.strategy_library.checked_file",
                return_value=approved,
            ),
            patch.object(
                live_fixture.channel,
                "quotes",
                side_effect=AssertionError("broker quote"),
            ),
        ):
            result = execution.preflight(
                live_fixture.root,
                live_fixture.policy,
                live.SYMBOL,
                self.market,
                minute_plan=live_fixture.plan,
                live=live_fixture.channel,
            )
            self.assertEqual(result["check"], "account_and_book")
        self.assertEqual(
            [x.args[2] for x in fixture.trade.connect.call_args_list], [93, 95]
        )
        fixture.trade.market_data.assert_not_called()
