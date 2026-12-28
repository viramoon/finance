"""Rehearse the exact neural path locally, never touching a hosted environment."""

from decimal import Decimal, localcontext
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.domain import hosted_neural as nn
from fertile_finance.domain.forecast_evaluation import score_forecasts, pair_forecasts
from fertile_finance.runtime.lab_files import load, store
from fertile_finance.runtime.unified import Workspace
from fertile_finance.runtime.unified.data import Query
from fertile_finance.runtime.unified.models import revoke
from fertile_finance.runtime.unified.neural import simulate
from unified_fixture import seed, source, catalog

ARGS = dict(
    id="forecast",
    title="Risk",
    question="Can we improve?",
    hypothesis="Low volatility persists",
    expected="Reduce absolute error",
    change="First",
    method="Compare to trailing realized volatility",
    target="volatility",
    horizon=1,
    train_bars=86,
    validation_bars=30,
    purge_bars=1,
    warmup=8,
    hidden_dims=(3,),
    epochs=2,
    seed=9,
    learning_rate="0.05",
    baseline_window=7,
)
ROLES = dict(volatility=("risk_cap", "0.08"), drawdown=("risk_filter", "0.02"))
REVIEW = dict(
    verdict="reject",
    finding="insufficient",
    counterexample="risk high",
    next_step="test costs",
    framework="checked roles",
    data="synthetic",
)


class Forecasts(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=180)
        self.ws = Workspace(self.root)

    def request(self, **extras):
        return self.ws.plan_neural(source(), **{**ARGS, **extras})

    def loaded(self, r):
        info = r.metrics["model"]
        return load(self.root / "models" / info["id"] / info["version"] / "model.json")

    def test_one_day_causal_mean_same_scoring_window_and_tail(self):
        p = self.request(baseline="mean_absolute_return", hidden_dims=(2, 3))
        self.assertEqual(
            self.request(baseline="mean_absolute_return", hidden_dims=(2, 3)), p
        )
        r = self.ws.test_neural(p.key)
        self.assertEqual(r.round["venue"], "local_worker")
        self.assertEqual(r.round["data"]["annual_periods"], 365)
        self.assertEqual(len(r.round["models"]), 1)
        self.assertIsNone(r.round["models"][0]["strategy_id"])
        self.assertEqual(r.round["models"][0]["outputs"][0]["role"], "forecast")
        self.assertFalse((self.root / "binding.json").exists())
        self.assertEqual(r.metrics["fit"]["training_samples"], 78)
        self.assertEqual(r.metrics["fit"]["validation_samples"], 29)
        self.assertEqual(p.estimate["training_samples"], 78)
        self.assertEqual(p.estimate["selection_samples"], 29)
        self.assertEqual(p.estimate["scoring_samples"], 62)
        self.assertEqual(
            r.round["data"]["first_signal"], r.round["data"]["validation_start"]
        )
        self.assertNotIn("first_settlement", r.round["data"])
        self.assertEqual(
            r.round["data"]["first_target"], r.series["volatility"][0]["exit"]
        )
        one = r.metrics["targets"]["volatility"]
        self.assertEqual(one["unpriced_tail"], 1)
        self.assertEqual(one["overall"]["count"], 62)
        self.assertEqual(one["second_half"]["count"], 31)
        series = r.series["volatility"]
        self.assertIsNone(series[-1]["actual"])
        self.assertIsNone(series[-1]["exit"])
        q = Query(self.ws.transport, source())
        closes = [Decimal(v["close"]) for v in q.bars()]
        with localcontext(RESEARCH_CONTEXT):
            values = [
                Decimal(nn.realized(closes[i - 1 : i + 1])["volatility"])
                for i in range(111, 118)
            ]
            self.assertEqual(Decimal(series[0]["baseline"]), sum(values) / 7)
        self.assertEqual(series[0]["signal"], p.estimate["first_signal"])
        self.assertEqual(series[-2]["signal"], p.estimate["last_scored_signal"])
        self.assertEqual(
            series[0]["actual"], nn.realized(closes[117:119])["volatility"]
        )
        self.assertEqual(self.loaded(r)["targets"], ["volatility"])
        with self.assertRaisesRegex(ValueError, "no pending"):
            self.ws.test_neural(p.key)

    def test_multi_period_benchmark_only_uses_completed_labels(self):
        model = nn.train(
            [Decimal(i) for i in range(1, 51)],
            train_bars=30,
            purge_bars=5,
            validation_bars=15,
            horizon=5,
            warmup=6,
            hidden_dim=2,
            epochs=1,
            targets=("forecast_return", "drawdown"),
        )
        prices = [Decimal(i) for i in range(1, 101)]
        dates = [str(i).zfill(3) for i in range(100)]
        _, a = score_forecasts(model, prices, dates, baseline_window=1)
        self.assertEqual(
            a["forecast_return"][0]["baseline"],
            nn.realized(prices[45:51])["forecast_return"],
        )
        prices[51] = Decimal("0.1")
        _, b = score_forecasts(model, prices, dates, baseline_window=1)
        for key in model["targets"]:
            self.assertEqual(a[key][0]["forecast"], b[key][0]["forecast"])
            self.assertEqual(a[key][0]["baseline"], b[key][0]["baseline"])
        self.assertNotEqual(a["drawdown"][0]["actual"], b["drawdown"][0]["actual"])
        with self.assertRaisesRegex(ValueError, "outcomes"):
            pair_forecasts(a, b, 5)

    def test_cost_only_replay_frozen_weights_and_cash_control(self):
        p = self.request(
            target=("volatility", "drawdown"), purge_bars=5, horizon=5, effects=ROLES
        )
        r = self.ws.test_neural(p.key)
        self.assertEqual(r.metrics["targets"]["drawdown"]["overall"]["count"], 54)
        self.assertEqual(r.metrics["effects"]["periods"], 58)
        self.assertEqual(r.metrics["effects"]["daily"]["trades"], 58)
        self.assertEqual(r.metrics["effects"]["cash"]["status"], "cash_control")
        self.assertEqual(r.round["models"][0]["effects"][1]["role"], "risk_filter")
        self.assertEqual(r.study.series(1), r.series)
        options = dict(
            change="cost",
            hypothesis="turnover",
            expected="reduced advantage",
            method="cost set to zero",
            cost_bps="0",
        )
        with self.assertRaisesRegex(ValueError, "reviewed"):
            self.ws.replay_neural("forecast", 1, **options)
        r.review(**REVIEW)
        with patch.object(nn, "train", side_effect=AssertionError("refit on replay")):
            s = self.ws.replay_neural("forecast", 1, **options)
        self.assertEqual(s.metrics["model"], r.metrics["model"])
        self.assertEqual(s.metrics["reused_round"], 1)
        self.assertEqual(s.metrics["targets"], r.metrics["targets"])
        self.assertEqual(
            s.metrics["paired"]["targets"]["volatility"]["overall"]["mae_difference"][
                "mean"
            ],
            "0",
        )
        self.assertGreater(Decimal(s.metrics["paired"]["effects"]["daily"]["mean"]), 0)
        self.assertEqual(
            s.metrics["paired"]["effects"]["daily"]["entries"]["both"]["count"], 58
        )
        self.assertEqual(len(s.study.rounds()), 2)
        s.review(**REVIEW)
        revoke(self.root, r.metrics["model"])
        with self.assertRaisesRegex(ValueError, "revoked"):
            self.ws.replay_neural("forecast", 1, **options)

    def test_never_count_cash_as_prediction_skill(self):
        from fertile_finance.runtime.unified.effects import impact, prespecify, views

        s = Query(self.ws.transport, source()).sessions()
        data = {"drawdown": [dict(forecast="0.09", baseline="0") for _ in range(63)]}
        policy = prespecify(
            {"drawdown": ("risk_filter", "0.02")}, ["drawdown"], 1, "5", "1", "0"
        )
        metrics, p = impact(policy, 365, s, 117, data)
        self.assertEqual(metrics["forecast"]["risk_filter"], 62)
        self.assertEqual(metrics["forecast"]["status"], "cash_only")
        self.assertEqual(metrics["forecast"]["trades"], 0)
        self.assertIsNone(metrics["forecast"]["sharpe"])
        self.assertEqual(metrics["forecast"]["total_return"], "0")
        self.assertIn(
            "无交易", views({"effects": metrics}, {"effects": p})[0]["description"]
        )

    def test_invalid_configuration_fails_before_fit_or_approval(self):
        for extra in (
            dict(horizon=4),
            dict(hidden_dims=(2, 2)),
            dict(target="not-supported"),
            dict(venue="hosted_colab"),
            dict(learning_rate=0.02),
            dict(baseline="mean_absolute_return", target="drawdown"),
            dict(effects={"volatility": ("risk_filter", "0.1")}),
            dict(baseline_window=800),
            dict(purge_bars=0),
            dict(train_bars=142, validation_bars=36),
        ):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.request(**extra)
        self.assertFalse(self.ws.recoverable())
        self.assertFalse((self.root / "models").exists())

    def test_approval_and_idempotent_simulation_never_enable_signals(self):
        p = self.request(venue="simulated_colab", loss_limit="1")
        with self.assertRaisesRegex(ValueError, "awaiting operator"):
            self.ws.test_neural(p.key)
        self.assertFalse((self.root / "approvals").exists())
        with self.assertRaises(ValueError):
            simulate(self.ws, p.key, confirm_local_simulation=False)
        first = simulate(self.ws, p.key, confirm_local_simulation=True)
        self.assertEqual(first["sessions_started"], 1)
        self.assertTrue(first["meets_threshold"])
        second = simulate(self.ws, p.key, confirm_local_simulation=True)
        self.assertEqual(second, dict(first, sessions_started=0))
        receipt = "neural-receipts/" + p.key + ".json"
        item = load(self.root / receipt)
        store(self.root, receipt, dict(item, model="a" * 64), replace=True)
        with self.assertRaisesRegex(ValueError, "receipt"):
            self.ws.test_neural(p.key)
        store(self.root, receipt, item, replace=True)
        r = self.ws.test_neural(p.key)
        self.assertEqual(r.round["venue"], "simulated_colab")
        self.assertEqual(r.round["failure_count"], 1)
        catalog(self.root)
        with self.assertRaisesRegex(ValueError, "research-only"):
            self.ws.bind(
                Query(self.ws.transport, source()),
                strategies=["anchor"],
                allow_signals=True,
                models={
                    "anchor": {
                        "ref": first["ref"],
                        "outputs": {"volatility": ("risk_cap", "0.1")},
                    }
                },
            )

    def test_different_benchmarks_suppress_contrasts(self):
        r = self.ws.test_neural(self.request().key)
        r.review(**REVIEW)
        other = self.ws.test_neural(
            self.request(baseline="persistence", change="baseline").key
        )
        self.assertFalse(other.metrics["paired"]["available"])

    def test_reuse_reviewed_forecast_in_a_mixed_factor_without_labels_or_fit(self):
        from fertile_finance.runtime.unified import Evaluation, indicator, strategy
        from unified_fixture import idea
        from dataclasses import replace
        from decimal import Decimal
        from unittest.mock import patch

        r = self.ws.test_neural(self.request().key)
        with self.assertRaisesRegex(ValueError, "reviewed"):
            self.ws.forecast("forecast", 1, "volatility")
        r.review(**dict(REVIEW, verdict="revise"))
        with self.assertRaisesRegex(ValueError, "causal"):
            self.ws.forecast("forecast", 1, "volatility", component="actual")
        with self.assertRaisesRegex(ValueError, "unavailable"):
            self.ws.forecast("forecast", 1, "drawdown")
        pred = self.ws.forecast("forecast", 1, "volatility", name="net")
        benchmark = self.ws.forecast(
            "forecast", 1, "volatility", name="base", component="baseline"
        )
        i = idea(
            steps=[
                pred,
                benchmark,
                indicator("trend", "return", "asset.close", period=5),
                indicator("excess", "difference", "net", "base"),
            ],
            evaluate=Evaluation(
                "excess",
                strategies=(
                    strategy("predictive", {"trend": "1", "net": "-1"}),
                    strategy("baseline", {"trend": "1", "base": "-1"}),
                ),
            ),
        )
        with patch(
            "fertile_finance.domain.hosted_neural.train", side_effect=AssertionError
        ):
            t = self.ws.test(i)
            assert t.intermediate is not None
            self.assertEqual(
                t.series["dates"], [p["signal"] for p in r.series["volatility"]]
            )
            self.assertEqual(
                t.intermediate["net"],
                [Decimal(p["forecast"]) for p in r.series["volatility"]],
            )
            self.assertEqual(
                t.intermediate["base"],
                [Decimal(p["baseline"]) for p in r.series["volatility"]],
            )
            self.assertEqual(t.round["models"], r.round["models"])
            self.assertEqual(t.recompute(i), t.intermediate)
            self.assertEqual(len(t.round["trials"]), 5)
        t.review(**REVIEW)
        self.assertGreater(self.ws.export_round(i.id, 1)["bytes"], 0)
        with self.assertRaisesRegex(ValueError, "primary data"):
            self.ws.test(
                replace(i, id="wrong-clock", data={"asset": source(clock="public")})
            )
        with self.assertRaisesRegex(ValueError, "source or model"):
            self.ws.test(
                replace(
                    i,
                    id="wrong-model",
                    steps=[replace(pred, model_digest="0" * 64), *i.steps[1:]],
                )
            )
        revoke(self.ws.root, r.metrics["model"])
        with self.assertRaisesRegex(ValueError, "revoked"):
            t.recompute(i)

    def test_rejected_model_does_not_feed_new_factors(self):
        r = self.ws.test_neural(self.request().key)
        r.review(**REVIEW)
        with self.assertRaisesRegex(ValueError, "rejected"):
            self.ws.forecast("forecast", 1, "volatility")
