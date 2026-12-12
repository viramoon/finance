"""Exercise review evidence using synthetic sessions and orders only."""

from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.domain.backtest_liquidity import VolumeAudit
from fertile_finance.research_catalog import ResearchError, import_catalog, sessions
from fertile_finance.runtime.backtest_research import run_research
from fertile_finance.runtime.backtest_review import (
    configured_activity,
    equity_series,
    review_payload,
)
from test_backtest_research import fixture_csv
from test_strategy_replay import fixture, load


class BacktestReviewTests(unittest.TestCase):
    def test_review_series_keeps_unvalued_sessions_and_aligned_benchmark(self):
        a, b, c, d = (date(2024, 1, n) for n in range(2, 6))
        curve = equity_series(
            {a: Decimal(100), b: None, c: Decimal(75), d: Decimal(120)},
            {a: Decimal(200), c: Decimal(250)},
        )
        self.assertEqual(
            [row["net_equity"] for row in curve], ["100", None, "75", "120"]
        )
        self.assertEqual(
            [row["drawdown_pct"] for row in curve], ["0", None, "-25.00", "0"]
        )
        self.assertEqual(
            [row["benchmark_equity"] for row in curve], ["200", None, "250", None]
        )

    def test_sma_review_keeps_all_fills_and_snapshots_preserving_recent_slice(self):
        symbol = "SYNTH.XNYS"
        start = date.fromisoformat("2024-01-02")
        end = date.fromisoformat("2024-04-30")
        days = list(sessions(start, end))
        prices = (100, 100, 120, 120, 90, 90)
        with TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "daily.csv"
            fixture_csv(
                source,
                ((day, prices[i % len(prices)], 1000) for i, day in enumerate(days)),
            )
            import_catalog(
                root,
                source,
                instrument=symbol,
                source="Synthetic fixture",
                kind="fixture",
                asset_type="stock",
                review_bars_allowed=True,
            )
            result = run_research(
                root,
                {
                    "instrument": symbol,
                    "strategy": "SmaCrossover",
                    "start": f"{days[0]}T00:00:00Z",
                    "end": f"{days[-1]}T00:00:00Z",
                    "params": {"fast_period": 2, "slow_period": 3, "shares": 10},
                },
            )
        review = result["review"]
        self.assertEqual(review["benchmark_reason"], "not_configured")
        self.assertTrue(
            all(row["benchmark_equity"] is None for row in review["equity"])
        )
        self.assertIsNone(review["equity"][0]["net_equity"])
        self.assertIsNone(review["bars_reason"])
        self.assertEqual(
            [row["session"] for row in review["bars"][symbol]], list(map(str, days))
        )
        self.assertGreater(len(review["fills"]), 20)
        recent = result["research"]["audit"]["recent_fills"]
        self.assertEqual(len(recent), 20)
        self.assertEqual(
            [row["order_id"] for row in review["fills"][-20:]],
            [row["order_id"] for row in recent],
        )
        buy = review["fills"][0]
        self.assertEqual(buy["side"], "buy")
        self.assertEqual(buy["decision"]["target_quantity"], "10")
        self.assertEqual(buy["decision"]["indicators"]["fast_sma"], "110")
        self.assertTrue(buy["decision"]["signal_at"] < buy["executed_at"])
        self.assertEqual(Decimal(buy["slippage_cost"]), Decimal("0.60"))
        self.assertIsNone(buy["decision"]["target_weight"])

    def test_source_permission_defaults_to_deny_and_approved_missing_bars_remain_empty(
        self,
    ):
        def review(allowed):
            return review_payload(
                account_kind="cash",
                price_basis="raw_unadjusted",
                equity={},
                fills=[],
                blocked=[],
                bars_allowed=allowed,
                instrument_bars=(),
                days={},
            )

        self.assertEqual(review(False)["bars_reason"], "source_not_allowed")
        self.assertEqual(review(True)["bars_reason"], "no_bars")
        self.assertEqual(review(False)["bars"], {})

        document = fixture()
        self.assertNotIn("review_bars_allowed", load(document).data)
        document["review_bars_allowed"] = True
        self.assertIs(load(document).data["review_bars_allowed"], True)
        document["review_bars_allowed"] = "true"
        with self.assertRaises(ResearchError):
            load(document)

    def test_configured_review_uses_audited_native_fill_and_preserves_sleeve_evidence(
        self,
    ):
        signal, execution = date(2024, 1, 2), date(2024, 1, 3)
        signal_ts, execution_ts = map(str, sessions(signal, execution).values())
        symbol = "SYNTH.XNYS"
        native = {
            "order_id": "order",
            "instrument_id": symbol,
            "fill_date": execution,
            "fill_ts": execution_ts,
            "signal_date": signal,
            "signal_ts": signal_ts,
            "side": "sell",
            "quantity": Decimal(3),
            "price": Decimal("9.90"),
            "commission": Decimal("0.30"),
        }
        sleeve = {
            "order_id": "order",
            "instrument_id": symbol,
            "execution_date": execution,
            "signal_date": signal,
            "signal_ts": signal_ts,
            "status": "clipped",
            "intent_reason": "target_weight",
            "reason": "insufficient_volume",
            "recipe": "short",
            "requested_quantity": Decimal(-5),
            "accepted_quantity": Decimal(-2),
            "close_price": Decimal(10),
            "slippage_cost": Decimal("0.20"),
        }
        observations = [
            {
                "instrument_id": symbol,
                "recipe": "short",
                "signal_ts": signal_ts,
                "signal_close": Decimal(11),
                "target_quantity": -5,
                "indicators": {"ranked": Decimal("-0.125"), "missing": None},
                "factor_rank": 1,
            }
        ]
        rows = [
            sleeve,
            dict(
                sleeve,
                recipe="cover",
                status="accepted",
                reason="native_fill",
                accepted_quantity=Decimal(-1),
                requested_quantity=Decimal(-1),
                slippage_cost=Decimal("0.10"),
            ),
            dict(
                sleeve,
                recipe="blocked",
                order_id=None,
                status="rejected",
                reason="insufficient_initial_margin",
                accepted_quantity=Decimal(0),
            ),
            dict(
                sleeve,
                recipe="cash",
                order_id=None,
                status="rejected",
                reason="sleeve_cash",
                accepted_quantity=Decimal(0),
                cash_shortfall=Decimal("0.035"),
            ),
        ]
        fills, blocked = configured_activity(
            [native], rows, observations, [VolumeAudit(execution, symbol, 6, 3, 3)]
        )
        (fill,) = fills
        self.assertEqual(
            (fill["side"], fill["quantity"], fill["slippage_cost"]),
            ("sell", "3", "0.30"),
        )
        self.assertIsNone(fill["decision"]["target_quantity"])
        known, missing = fill["decision"]["claims"]
        self.assertEqual((known["target_quantity"], known["factor_rank"]), ("-5", "1"))
        self.assertEqual(known["indicators"], {"ranked": "-0.125", "missing": None})
        self.assertIsNone(missing["signal_close_price"])
        self.assertEqual(
            [(row["status"], row["reason"]) for row in blocked],
            [
                ("reduced", "insufficient_volume"),
                ("blocked", "insufficient_initial_margin"),
                ("blocked", "sleeve_cash"),
            ],
        )
        self.assertEqual(blocked[0]["available_volume"], "3")
        self.assertIsNone(blocked[1]["cash_shortfall"])
        self.assertEqual(blocked[2]["cash_shortfall"], "0.035")
        self.assertEqual(blocked[2]["available_volume"], "3")
