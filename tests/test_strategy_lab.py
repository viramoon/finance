"""Synthetic strategy comparisons with prices and timestamps supplied in memory."""

from datetime import date, timedelta
from decimal import Decimal, localcontext
import json
import unittest

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.domain.strategy_lab import (
    _risk,
    evaluate,
    validate_config,
    validate_rows,
    next_signal,
)


class StrategyRiskTests(unittest.TestCase):
    def test_peak_includes_initial_cash_and_p95_uses_terminal_observations(self):
        with localcontext(RESEARCH_CONTEXT):
            result = _risk([Decimal(0)] * 19 + [Decimal("-0.2")], 20)
        self.assertEqual(result["max_drawdown"], "0.2")
        self.assertEqual(result["p95_drawdown"], "0")
        self.assertEqual(result["annual_return"], "-0.2")

    def test_sample_deviation_and_compounding(self):
        with localcontext(RESEARCH_CONTEXT):
            result = _risk([Decimal("-0.1"), Decimal("0.2")], 2)
            self.assertAlmostEqual(Decimal(result["sharpe"]), Decimal(1) / 3)
        self.assertEqual(result["total_return"], "0.08")
        self.assertEqual(result["annual_return"], "0.08")
        self.assertEqual(result["max_drawdown"], "0.1")

    def test_flat_and_absent_series_are_distinct(self):
        with localcontext(RESEARCH_CONTEXT):
            flat = _risk([Decimal(0)] * 5, 252)
            absent = _risk([], 252)
        self.assertIsNone(flat["sharpe"])
        self.assertIsNone(absent["sharpe"])
        self.assertIsNone(absent["annual_return"])
        self.assertEqual(flat["annual_return"], "0")


def config(**override):
    return {
        "mode": "linear",
        "weights": ["1", "0"],
        "threshold": "0",
        "gates": ["0", "0"],
        "neural": {
            "weights": [["1", "1"]],
            "bias": ["0"],
            "output": ["1"],
            "output_bias": "0",
            "activation": "tanh",
        },
        "sizing": "fixed_percent",
        "amount": "100",
        "percent": "1",
        "stop_loss": "0",
        "initial_cash": "1000",
        "cost_bps": "0",
        **override,
    }


def series(*closes: int) -> list[dict]:
    return [
        dict(
            date=(date(2020, 1, 1) + timedelta(days=i)).isoformat(),
            open="100",
            high=str(max(100, p)),
            low=str(min(100, p)),
            close=str(p),
            factors={"one": "1", "two": "0"},
        )
        for i, p in enumerate([100, *closes])
    ]


class StrategyLabTests(unittest.TestCase):
    def setUp(self):
        self.sample = series(110, 110, 110, 95, 95, 110, 90, 120)

    def test_json_output_and_independence_from_ambient_precision(self):
        params = config(mode="neural")
        old = json.dumps([self.sample, params])
        expected = evaluate(self.sample, params)
        with localcontext() as context:
            context.prec = 4
            actual = evaluate(self.sample, params)
        self.assertEqual(actual, expected)
        self.assertEqual(json.dumps([self.sample, params]), old)
        self.assertEqual(json.loads(json.dumps(actual, allow_nan=False)), actual)
        self.assertEqual(
            set(actual["metrics"]),
            {
                "sharpe",
                "annual_return",
                "max_drawdown",
                "p95_drawdown",
                "total_return",
                "trades",
            },
        )
        self.assertEqual(actual["training_periods"], 5)
        self.assertEqual(actual["validation_periods"], 3)
        self.assertEqual(actual["metrics"]["trades"], 8)
        self.assertIsNotNone(actual["validation_sharpe"])
        self.assertAlmostEqual(
            Decimal(actual["decision"]["score"]),
            Decimal("0.761594155955764888"),
            places=16,
        )

    def test_relu_output_cancellation_is_invariant_to_order(self):
        w = "999999999999999999"
        expected = None
        for hidden, output in (
            ([w, "1", w], [w, "1", "-" + w]),
            ([w, w, "1"], [w, "-" + w, "1"]),
        ):
            params = config(mode="neural", threshold="0.5")
            params["neural"].update(
                weights=[[x, "0"] for x in hidden],
                bias=["0"] * 3,
                output=output,
                activation="relu",
            )
            result = evaluate(self.sample, params)
            signal = next_signal(self.sample, params, training_periods=5, equity="1000")
            self.assertEqual(signal["score"], "1")
            self.assertTrue(signal["enter"])
            self.assertEqual(result["metrics"]["trades"], 8)
            self.assertEqual(result["validation_metrics"]["trades"], 3)
            if expected is not None:
                self.assertEqual((result, signal), expected)
            expected = result, signal

    def test_relu_hidden_cancellation_matches_linear_and_strict_threshold(self):
        weights = ["100.0000000000000001", "-100"]
        for row in self.sample:
            row["factors"] = {"one": weights[0], "two": "100.0000000000000002"}
        for threshold, bias, entering in (
            ("0", "0", True),
            ("0", "-0.0000000000000001", False),
            ("0.0000000000000001", "0", False),
        ):
            params = config(mode="neural", weights=weights, threshold=threshold)
            params["neural"].update(weights=[weights], activation="relu", bias=[bias])
            signal = next_signal(self.sample, params, training_periods=5, equity="1000")
            self.assertEqual(signal["enter"], entering)
            if bias == "0":
                params["mode"] = "linear"
                self.assertEqual(Decimal(signal["score"]), Decimal("1e-32"))
                self.assertEqual(
                    signal,
                    next_signal(self.sample, params, training_periods=5, equity="1000"),
                )
            else:
                self.assertEqual(signal["score"], "0")

    def test_ordered_gate_and_strict_threshold(self):
        params = config(mode="sequential", gates=["1", "0"])
        self.assertEqual(evaluate(self.sample, params)["metrics"]["trades"], 8)
        params["gates"][1] = "0.0000000000000001"
        blocked = evaluate(self.sample, params)
        self.assertIsNone(blocked["decision"]["score"])
        self.assertEqual(blocked["metrics"]["trades"], 0)
        self.assertIsNone(blocked["validation_sharpe"])
        params["mode"] = "linear"
        params["threshold"] = "1"
        self.assertFalse(evaluate(self.sample, params)["decision"]["enter"])

    def test_multiple_hidden_neurons_and_explicit_bias(self):
        params = config(
            mode="neural",
            neural={
                "weights": [["1", "1"], ["-1", "2"]],
                "bias": ["1", "0"],
                "output": ["2", "1"],
                "output_bias": "-0.5",
                "activation": "relu",
            },
        )
        for row in self.sample:
            row["factors"] = {"one": "1", "two": "2"}
        self.assertEqual(evaluate(self.sample, params)["decision"]["score"], "10.5")

    def test_next_open_and_terminal_bar_do_not_leak(self):
        rows = series(150, 100, 100, 100, 100, 100, 100, 120)
        for row in rows:
            row["factors"]["one"] = "0"
        rows[1]["factors"]["one"] = "1"
        rows[-1]["factors"]["one"] = "1"
        answer = evaluate(rows, config())
        self.assertEqual(answer["metrics"]["trades"], 1)
        self.assertEqual(answer["metrics"]["total_return"], "0")
        self.assertTrue(answer["decision"]["enter"])
        self.assertIsNone(answer["validation_sharpe"])
        rows[-1]["factors"]["one"] = "-1"
        edited = evaluate(rows, config())
        self.assertFalse(edited["decision"]["enter"])
        for key in ("metrics", "validation_metrics", "factors"):
            self.assertEqual(edited[key], answer[key])

    def test_single_trade_stop_and_two_sided_fees(self):
        rows = series(100, 100, 100, 100, 100, 100, 100, 120)
        for row in rows:
            row["factors"]["one"] = "0"
        rows[-2]["factors"]["one"] = "1"
        rows[-1]["low"] = "95"
        stopped = evaluate(rows, config(stop_loss="0.05", cost_bps="100"))
        self.assertEqual(stopped["stops"], 1)
        self.assertEqual(stopped["metrics"]["trades"], 1)
        self.assertAlmostEqual(
            Decimal(stopped["metrics"]["total_return"]),
            Decimal("95") * Decimal("0.99") / Decimal("101") - 1,
        )
        self.assertEqual(evaluate(rows, config())["metrics"]["total_return"], "0.2")

    def test_fixed_amount_capped_and_percent_compounds(self):
        rows = series(100, 100, 100, 100, 100, 100, 110, 110)
        fixed = evaluate(rows, config(sizing="fixed_amount"))
        self.assertEqual(fixed["metrics"]["total_return"], "0.02")
        partial = evaluate(rows, config(percent="0.1"))
        self.assertEqual(partial["metrics"]["total_return"], "0.0201")
        order = next_signal(
            rows, config(sizing="fixed_amount"), training_periods=5, equity="25"
        )
        self.assertEqual((order["amount"], order["percent"]), ("25", "1"))

    def test_kelly_warmup_frozen_after_training_and_replayed_on_appended_history(self):
        params = config(sizing="kelly")
        answer = evaluate(self.sample, params)
        self.assertEqual(answer["metrics"]["trades"], 3)
        self.assertEqual(answer["decision"]["percent"], "0.4")
        self.assertEqual(answer["metrics"]["total_return"], "0.078272")
        self.assertEqual(
            evaluate(self.sample, config(sizing="half_kelly"))["decision"]["percent"],
            "0.2",
        )
        more = series(110, 110, 110, 95, 95, 95, 95, 95, 95, 95, 95, 95, 95)
        decision = next_signal(more, params, training_periods=5, equity="500")
        self.assertEqual((decision["percent"], decision["amount"]), ("0.4", "200"))
        self.assertEqual(decision["as_of"], more[-1]["date"])
        wins = evaluate(series(*([110] * 8)), params)
        self.assertFalse(wins["decision"]["enter"])
        self.assertIsNone(wins["validation_sharpe"])

    def test_factor_groups_use_frozen_cuts_with_ties_and_raw_next_open_returns(self):
        rows = series(*([100] * 32), 90, 110, 110)
        for row, x in zip(
            rows,
            [*range(1, 25), 1, 5, 6, 10, 11, 15, 16, 20, 21, 25, 26, 1],
            strict=True,
        ):
            row["factors"]["one"] = str(x)
        first, tied = evaluate(rows, config(stop_loss="0.05", cost_bps="100"))[
            "factors"
        ]
        self.assertEqual(first["cutpoints"], ["5", "10", "15", "20"])
        self.assertEqual(tied["cutpoints"], ["0"] * 4)
        self.assertEqual([b["count"] for b in first["quintiles"]], [2, 2, 2, 2, 3])
        self.assertAlmostEqual(
            Decimal(first["quintiles"][-1]["mean_return"]), Decimal(1) / 30
        )
        self.assertEqual(first["p95_drawdown"], "0.1")
        self.assertIsNone(tied["p95_drawdown"])
        self.assertIsNone(tied["quintiles"][-1]["mean_return"])

    def test_invalid_config_denied_even_for_inactive_paths(self):
        for bad in (
            {"percent": 1},
            {"percent": "1.1"},
            {"cost_bps": "1001"},
            {"amount": "0"},
            {"stop_loss": "1"},
            {"threshold": "NaN"},
            {"threshold": "1e4"},
            {"mode": "raw"},
            {"sizing": "other"},
            {"weights": ["1"]},
            {"initial_cash": "-1"},
            {"gates": [False, "0"]},
            {"unknown": "1"},
            {"neural": {}},
            {"neural": {**config()["neural"], "weights": [["1"]]}},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_config(config(**bad), 2)
        for key, bad in (
            ("training_periods", 6),
            ("training_periods", True),
            ("equity", "0"),
        ):
            options = {"training_periods": 5, "equity": "100", key: bad}
            with self.assertRaises(ValueError):
                next_signal(self.sample, config(), **options)

    def test_validate_rows_preserves_order_and_checks_all_columns(self):
        for row in self.sample:
            row["factors"] = {"two": "1", "one": "2"}
        self.assertEqual(validate_rows(self.sample), ("two", "one"))
        self.sample[-1]["factors"]["unused"] = "bad"
        with self.assertRaises(ValueError):
            validate_rows(self.sample)

    def test_linear_score_preserves_small_residual_across_opposite_weights(self):
        for row in self.sample:
            row["factors"] = {
                "one": "999999999999999999.9999999999999999",
                "two": "999999999999999999.9999999999999998",
            }
        params = config(
            weights=["500000000000000000", "-500000000000000000"], threshold="49.99"
        )
        result = evaluate(self.sample, params)
        self.assertEqual(result["decision"]["score"], "50")
        self.assertTrue(result["decision"]["enter"])

    def test_invalid_inputs_rejected(self):
        for field, value in (
            ("date", "2020-01-01"),
            ("date", "2020-02-31"),
            ("high", "80"),
            ("open", "-1"),
            ("low", 0.5),
            ("close", "1e-2"),
            ("factors", {"two": "0", "one": "1"}),
            ("factors", {"one": "1"}),
        ):
            rows = [*self.sample[:-1], {**self.sample[-1], field: value}]
            with self.subTest(field=field), self.assertRaises(ValueError):
                evaluate(rows, config())
        with self.assertRaises(ValueError):
            evaluate(self.sample[:-1], config())
        with self.assertRaises(ValueError):
            evaluate(self.sample, config(), annual_periods=True)


class ResearchHoldingTests(unittest.TestCase):
    def test_entry_and_exit_once_with_overnight_revaluation_and_split_purge(self):
        from fertile_finance.domain.research_execution import compare

        rows = series(100, 100, 100, 100, 100, 110, 90, 120, 300, 300)
        trace = []
        run = compare(
            rows,
            config(cost_bps="100", percent="0.5"),
            holding_bars=3,
            validation_split=5,
            annual_periods=5,
            trace=trace,
        )
        self.assertNotIn("decision", run)
        self.assertEqual([i for i, p in enumerate(trace) if p.funded], [0, 5])
        self.assertEqual([i for i, p in enumerate(trace) if p.closed], [2, 7])
        self.assertEqual([i for i, p in enumerate(trace) if p.purged], [3, 4, 8, 9])
        self.assertEqual(run["validation_metrics"]["trades"], 1)
        self.assertEqual(trace[6].commission, 0)
        self.assertEqual(trace[6].turnover, 0)
        self.assertGreater(trace[5].commission, 0)
        self.assertGreater(trace[7].commission, 0)
        initial = Decimal(101)
        with localcontext(RESEARCH_CONTEXT):
            expected = (Decimal(120) * Decimal("0.99") / initial - 1) / 2
            self.assertAlmostEqual(
                Decimal(run["validation_metrics"]["total_return"]), expected, places=28
            )
            self.assertAlmostEqual(trace[7].trade_change, expected, places=28)
            self.assertAlmostEqual(
                trace[5].change, (Decimal(110) / initial - 1) / 2, places=28
            )
            expected_drop = 1 - (initial + 90) / (initial + 110)
            self.assertAlmostEqual(
                Decimal(run["validation_metrics"]["max_drawdown"]),
                expected_drop,
                places=28,
            )

    def test_gap_fill_and_mid_position_missing_signal_never_drop_a_bar(self):
        from fertile_finance.domain.research_execution import compare

        rows = series(*([100] * 11))
        rows[6]["factors"]["one"] = None
        rows[7].update(open="75", low="65", high="100", close="95")
        with self.assertRaises(ValueError):
            compare(
                rows, config(), annual_periods=6, validation_split=5, holding_bars=3
            )
        trace = []
        run = compare(
            rows,
            config(stop_loss="0.1"),
            annual_periods=6,
            validation_split=5,
            holding_bars=3,
            trace=trace,
            sparse=True,
        )
        self.assertTrue(trace[6].held and trace[6].missing and trace[6].stopped)
        self.assertEqual(trace[6].exit_reason, "gap")
        self.assertEqual(trace[6].change, Decimal("-0.25"))
        self.assertEqual(run["validation_metrics"]["total_return"], "-0.25")
        self.assertTrue(trace[7].funded)
        self.assertEqual(run["validation_periods"], 6)
        self.assertEqual(
            [sum(q["count"] for q in f["quintiles"]) for f in run["factors"]], [5, 5]
        )
        self.assertEqual([p.date for p in trace], [r["date"] for r in rows[1:]])
        with self.assertRaises(ValueError):
            evaluate(rows, config())

    def test_frozen_kelly_and_training_prefix_agree_for_single_and_multi_bar(self):
        from fertile_finance.domain.research_execution import compare

        rows = series(*([115, 115, 99, 99] * 15))
        for holding in (1, 2):
            cfg = config(sizing="kelly", cost_bps="4")
            trace = []
            compare(
                rows,
                cfg,
                annual_periods=252,
                validation_split=40,
                holding_bars=holding,
                trace=trace,
            )
            training = []
            compare(
                rows[:41],
                cfg,
                annual_periods=252,
                holding_bars=holding,
                trace=training,
                fitting=True,
            )
            self.assertEqual(training, trace[:40])
            weights = [p.exposure for p in trace[40:] if p.funded]
            self.assertGreater(len(weights), 1)
            self.assertLess(max(weights) - min(weights), Decimal("1e-28"))
            with self.assertRaises(ValueError):
                compare(rows, cfg, annual_periods=252, holding_bars=True)

    def test_all_rolling_targets_match_direct_window_computation(self):
        from fertile_finance.domain.research_targets import labels

        rows = series(99, 100, 96, 121, 112, 119, 109, 89, 87, 99, 120, 105, 111, 95)
        with localcontext(RESEARCH_CONTEXT):
            for horizon in (1, 2, 5, 11, 14, 100000):
                windows = range(0, len(rows) - horizon)
                expected = {
                    k: [] for k in ("volatility", "adverse_excursion", "drawdown")
                }
                for i in windows:
                    values = rows[i + 1 : i + horizon + 1]
                    prev = peak = Decimal(values[0]["open"])
                    adverse = max(
                        Decimal(0), 1 - min(Decimal(v["low"]) for v in values) / prev
                    )
                    draw = squares = Decimal(0)
                    for r in values:
                        price = Decimal(r["close"])
                        squares += (price / prev - 1) ** 2
                        peak = max(peak, price)
                        draw = max(draw, 1 - price / peak)
                        prev = price
                    expected["volatility"].append(squares.sqrt())
                    expected["adverse_excursion"].append(adverse)
                    expected["drawdown"].append(draw)
                for name, values in expected.items():
                    for (i, v), expected_value in zip(
                        labels(rows, 0, horizon, name), values, strict=True
                    ):
                        self.assertAlmostEqual(
                            v, expected_value, places=28, msg=str((horizon, name, i))
                        )
