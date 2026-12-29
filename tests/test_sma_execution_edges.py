"""End-of-input and cash boundary regression tests with generated fixture bars."""

from contextlib import closing
from datetime import date
from decimal import Decimal, Inexact, ROUND_DOWN, ROUND_UP, localcontext
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from fertile_finance.data_layer.research_catalog import import_catalog, sessions
from fertile_finance.runtime import worker
from fertile_finance.runtime.backtest_research import run_research
from test_backtest_research import fixture_csv


class SmaExecutionTests(unittest.TestCase):
    def fixture(self, closes, *, shares=10, last_volume=1000):
        directory = Path(self.enterContext(TemporaryDirectory()))
        csv = directory / "input.csv"
        catalog = directory / "catalog"
        days = list(sessions(date(2024, 11, 25), date(2024, 12, 5)))
        fixture_csv(csv, zip(days, closes, [1000] * 7 + [last_volume], strict=True))
        import_catalog(
            catalog,
            csv,
            instrument="TEST.XNYS",
            source="Generated fixture",
            kind="fixture",
            asset_type="stock",
        )
        return catalog, {
            "instrument": "TEST.XNYS",
            "start": "2024-11-25T00:00:00Z",
            "end": "2024-12-05T00:00:00Z",
            "strategy": "SmaCrossover",
            "params": {"fast_period": 2, "slow_period": 3, "shares": shares},
        }

    def test_insufficient_sale_proceeds_leave_shares_and_record_shortfall(self):
        root, job = self.fixture([100, 101, 102, "1998.98"] + ["0.01"] * 4, shares=50)
        result = run_research(root, job)
        audit = result["research"]["audit"]
        self.assertEqual(result["total_orders"], 1)
        self.assertEqual(result["research"]["ending_equity"], "0.50")
        blocked = [
            item
            for item in result["review"]["blocked"]
            if item["reason"] == "insufficient_cash"
        ]
        self.assertGreater(len(blocked), 0)
        self.assertEqual(audit["blocked_insufficient_cash"], len(blocked))
        for item in blocked:
            self.assertEqual(Decimal(item["cash_shortfall"]), Decimal("0.50"))
            self.assertEqual(item["requested_quantity"], "50")
            self.assertEqual(item["filled_quantity"], "0")

    def test_zero_ending_cash_preserves_trade_and_incomplete_windows(self):
        root, job = self.fixture([100, 101, 102, "999.49"] + ["0.01"] * 4, shares=100)
        for end, missing in (("2024-12-04", 1), ("2024-12-05", 2)):
            result = run_research(root, job | {"end": end + "T00:00:00Z"})
            report = result["research"]
            self.assertEqual(result["total_orders"], 2)
            self.assertEqual(report["ending_equity"], "0.00")
            self.assertEqual(result["pnl"], "-100000.00")
            self.assertEqual(report["metrics"]["return_pct"], "-100.0000")
            self.assertEqual(report["windows"][-1]["missing_sessions"], missing)
            self.assertTrue(
                all(
                    row["coverage"] == "insufficient" and row["metrics"] is None
                    for row in report["windows"]
                )
            )
            review = result["review"]
            self.assertEqual([row["side"] for row in review["fills"]], ["buy", "sell"])
            self.assertEqual(Decimal(review["equity"][-1]["net_equity"]), 0)

    def test_caller_decimal_context_and_flags_do_not_change_cent_ledger(self):
        root, job = self.fixture(
            [95, 96, 97, "90.01", "90.03", "90.05", "90.07", "90.09"], shares=13
        )
        snapshots = []
        for precision, rounding in ((28, ROUND_DOWN), (6, ROUND_UP)):
            with localcontext(prec=precision, rounding=rounding) as context:
                context.clear_flags()
                context.flags[Inexact] = True
                flags = context.flags.copy()
                result = run_research(root, job)
                self.assertEqual(
                    (context.prec, context.rounding, context.flags),
                    (precision, rounding, flags),
                )
            self.assertEqual(result["pnl"], "-4.43")
            report = result["research"]
            review = result["review"]
            fills = [
                (row["quantity"], row["price"], row["commission"])
                for row in review["fills"]
            ]
            self.assertEqual(
                [price for _, price, _ in fills], ["90.06", "89.98", "90.12"]
            )
            snapshots.append(
                (fills, review["equity"], report["windows"], report["metrics"])
            )
        self.assertEqual(*snapshots)

    def test_end_of_run_nonzero_delta_persists_without_a_synthetic_order(self):
        for closes, orders in (
            ([100] * 7 + [101], 0),
            ([100, 101, 102, 103, 104, 105, 106, 90], 1),
        ):
            root, job = self.fixture(closes)
            result = run_research(root, job)
            self.assertEqual(result["total_orders"], orders)
            self.assertEqual(len(result["review"]["fills"]), orders)
            (row,) = result["review"]["blocked"]
            self.assertEqual(
                (row["reason"], row["signal_session"], row["execution_session"]),
                ("run_ended", "2024-12-05", None),
            )
            self.assertEqual(
                (row["requested_quantity"], row["filled_quantity"]), ("10", "0")
            )
            directory = root.parent
            db = self.enterContext(closing(worker.open_queue(directory)))
            with db:
                db.execute("INSERT INTO jobs(idem,request) VALUES ('synthetic','{}')")
            claim = worker.claim(db, directory, worker.DEFAULT_LEASE_SECONDS)
            assert claim is not None
            self.addCleanup(claim.guard.close)
            handle = SimpleNamespace(result=directory / "result.json")
            handle.result.write_text(json.dumps(result))
            status, summary, error, review = worker.job_result(handle, 0)
            self.assertEqual((status, error), ("succeeded", None))
            self.assertTrue(worker.finish(db, claim, status, summary, review=review))
            self.assertEqual(
                db.execute(
                    "SELECT reason,session FROM backtest_review_orders WHERE kind='blocked'"
                ).fetchall(),
                [("run_ended", None)],
            )

    def test_last_day_block_and_fresh_signal_have_distinct_dates(self):
        root, job = self.fixture([100] * 6 + [101, 102], last_volume=0)
        review = run_research(root, job)["review"]
        self.assertEqual(
            [(row["reason"], row["signal_session"]) for row in review["blocked"]],
            [("zero_volume", "2024-12-04"), ("run_ended", "2024-12-05")],
        )
        for closes in ([100] * 8, list(range(100, 108))):
            self.assertEqual(
                run_research(*self.fixture(closes))["review"]["blocked"], []
            )
