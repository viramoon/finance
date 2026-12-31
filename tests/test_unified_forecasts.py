"""Rehearse the exact neural path locally, never touching a hosted environment."""

from contextlib import closing, contextmanager
from hashlib import sha256
import json
import sqlite3
import subprocess
import sys
from decimal import Decimal, localcontext
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.domain import hosted_neural as nn
from fertile_finance.domain.forecast_evaluation import score_forecasts, pair_forecasts
from fertile_finance.runtime.lab_files import encode, load, locked, store
from fertile_finance.runtime.research import neural_sim
from fertile_finance.runtime.unified import neural
from fertile_finance.runtime.unified import Workspace
from fertile_finance.runtime.unified.cleaning import publish_cleaning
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

    def test_simulation_preserves_catalog_ids_and_the_local_width_comparison(self):
        from fertile_finance.runtime.research import neural_sim

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        ws = Workspace(root)
        etf, stock = "etf:EXAMPLE:XNYS", "stock:EXAMPLE:XNAS"

        def both_listings(rows):
            for row in rows:
                row["listing_root"] = "EXAMPLE"
            rows.extend(
                dict(row, instrument_id=stock, close_px=row["open_px"])
                for row in list(rows)
            )

        manifest = seed(root, n=180, instrument=etf, mutate=both_listings).dev_manifest
        assert manifest is not None
        proof = publish_cleaning(
            ws.transport,
            manifest,
            input_rows=360,
            excluded={},
            checks=["synthetic fixture"],
            input_sha256="8" * 64,
        )
        selected = set()
        for instrument in (etf, stock):
            with self.subTest(instrument=instrument):
                kind = instrument.split(":")[0]
                src = source(instrument=instrument, cleaning_sha256=proof)
                audit = ws.audit(src, require_cleaning=True)
                self.assertEqual(audit["verified_slice"]["rows"], 180)
                args = {**ARGS, "hidden_dims": (3, 2), "id": "local-" + kind}
                local = ws.test_neural(ws.plan_neural(src, **args).key)
                args.update(id="sim-" + kind, venue="simulated_colab")
                job = ws.plan_neural(src, **args)
                first = simulate(ws, job.key, confirm_local_simulation=True)
                self.assertEqual(first["sessions_started"], 2)
                self.assertEqual(
                    simulate(ws, job.key, confirm_local_simulation=True),
                    dict(first, sessions_started=0),
                )
                with patch.object(
                    neural_sim._LocalDispatcher,
                    "dispatch_plan",
                    side_effect=AssertionError,
                ):
                    result = Workspace(root).test_neural(job.key)
                scores = result.metrics["candidate_scores"]
                self.assertEqual(scores, local.metrics["candidate_scores"])
                self.assertEqual(first["model"], local.metrics["model"]["digest"])
                selected.add(first["model"])
                self.assertEqual([row["hidden_dim"] for row in scores], [3, 2])
                self.assertEqual(sum(row["selected"] for row in scores), 1)
                self.assertIn(
                    "模型宽度对照", [v["title"] for v in result.round["exhibits"]]
                )
                reopened = Workspace(root).study("sim-" + kind).result(1)
                self.assertEqual(reopened.metrics["candidate_scores"], scores)
                self.assertFalse((root / "binding.json").exists())
        self.assertEqual(len(selected), 2)

    def test_comparison_needs_proof_for_every_candidate(self):
        from fertile_finance.runtime.research.colab_dispatcher import (
            ColabDispatcherError,
        )

        job = self.request(venue="simulated_colab", hidden_dims=(3, 2))
        first = simulate(self.ws, job.key, confirm_local_simulation=True)
        folder = self.root / "out/simulation/computations" / first["program"]
        report = folder / "reports" / (first["request"] + ".json")
        other = next(
            p for p in (folder / "models").iterdir() if p.stem != first["model"]
        )
        for path in (
            other,
            report,
            next((self.root / "state").glob("verified-*.json")),
            next((self.root / "in/plans").glob("*.json")),
        ):
            original = path.read_bytes()
            path.write_bytes(b"{}")
            with (
                self.subTest(path=path.name),
                self.assertRaises((ValueError, ColabDispatcherError)),
            ):
                self.ws.test_neural(job.key)
            path.write_bytes(original)
        result = self.ws.test_neural(job.key)
        self.assertEqual(len(result.metrics["candidate_scores"]), 2)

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


class ModelReadings(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=241)
        self.ws = Workspace(self.root)

    def fitted(self, **changes):
        params = {
            **ARGS,
            "target": nn.TARGETS,
            "hidden_dims": (3, 5),
            "epochs": 5,
            "horizon": 3,
            "purge_bars": 3,
            **changes,
        }
        plan = self.ws.plan_neural(source(), **params)
        return self.ws.test_neural(plan.key)

    def test_epoch_losses_signed_impact_and_tied_calibration_have_real_sources(self):
        from fertile_finance.runtime.strategy_lab import dispatch
        from fertile_finance.runtime.unified.exchange import _model

        r = self.fitted()
        view = r.round["models"][0]
        data = r.metrics["diagnostics"]
        self.assertEqual(view["object_ref"]["kind"], "model_artifact")
        self.assertEqual(view["object_ref"]["digest"], "sha256:" + view["digest"])
        self.assertEqual(r.metrics["presentation"]["failures"], [])
        self.assertEqual(len(r.metrics["candidate_scores"]), 2)
        chosen = next(row for row in r.metrics["candidate_scores"] if row["selected"])
        self.assertEqual(chosen["hidden_dim"], r.metrics["chosen"]["hidden_dim"])
        self.assertEqual(
            Decimal(chosen["validation_loss"]),
            min(Decimal(v["validation_loss"]) for v in r.metrics["candidate_scores"]),
        )
        for name in ("loss_curve", "feature_importance", "calibration_bins"):
            self.assertEqual(view[name], data[name])
        raw = [Decimal(bar["close"]) for bar in self.ws.query(source()).bars()]
        n = 86 + 3 + 30
        for i, point in enumerate(data["loss_curve"], 1):
            spec: dict = {**r.metrics["chosen"], "epochs": i}
            fit = nn.train(raw[:n], **spec)["metrics"]
            self.assertEqual(
                point,
                dict(
                    epoch=i,
                    train_loss=fit["training_huber_loss"],
                    validation_loss=fit["validation_huber_loss"],
                ),
            )
        self.assertEqual(len(data["loss_curve"]), 5)
        self.assertEqual(
            data["loss_curve"][-1]["validation_loss"], view["validation_loss"]
        )
        for target in nn.TARGETS:
            bins = [b for b in data["calibration_bins"] if b["output"] == target]
            self.assertLessEqual(len(bins), 20)
            count = sum(b["count"] for b in bins)
            self.assertEqual(count, len(raw) - n - 3)
            with localcontext(RESEARCH_CONTEXT):
                for name, key in (("observed", "actual"), ("predicted", "forecast")):
                    raw_sum = sum(
                        Decimal(row[key]) for row in r.series[target] if row["exit"]
                    )
                    total = sum(b["count"] * Decimal(b[name]) for b in bins)
                    self.assertLess(abs(total - raw_sum), Decimal("1e-28"))
        self.assertEqual(
            [a["feature"] for a in data["feature_importance"]], view["inputs"]
        )
        delta = 0
        model = load(self.root / "models" / view["id"] / view["version"] / "model.json")
        idx = 2
        for i in range(n, len(raw) - 3):
            inputs = nn._features(nn._prices(raw[i - model["warmup"] + 1 : i + 1]))
            features = nn._transform(inputs, model["normalization"]["inputs"])
            features[idx] = 0
            masked = nn._infer(model, features)
            for head, target in enumerate(nn.TARGETS):
                obs = r.series[target][i - n]
                actual = int(Decimal(obs["actual"]) * nn.UNIT)
                fitted = int(Decimal(obs["forecast"]) * nn.UNIT)
                delta += abs(masked[head] - actual) - abs(fitted - actual)
        with localcontext(RESEARCH_CONTEXT):
            impact = Decimal(delta) / (nn.UNIT * 3 * (len(raw) - n - 3))
        self.assertEqual(Decimal(data["feature_importance"][idx]["importance"]), impact)
        _model(view)
        self.assertNotIn("weights", str(view))
        r.review(**REVIEW)
        transfer = self.ws.export_round("forecast", 1)
        remote = Path(self.enterContext(TemporaryDirectory())).resolve()
        reader = Workspace(remote)
        reader.mirror(
            self.ws.transport,
            [self.ws.source("synthetic/asset", "SYNTH")],
            require_cleaning=False,
        )
        record = load(self.root / "study-outbox" / transfer["name"])
        store(remote, "study-inbox/" + transfer["sha256"] + ".json", record)
        reader.receive_round(transfer["sha256"])
        received = dispatch(remote, "studies", {})["studies"][0]["rounds"][0]
        self.assertEqual(received["models"][0], view)
        self.assertFalse((remote / "models").exists())

    def test_stale_or_forged_model_evidence_does_not_validate(self):
        from copy import deepcopy
        from fertile_finance.runtime.unified.exchange import _model

        summary = self.fitted().round["models"][0]
        for field, j, key, value in (
            ("loss_curve", 0, "epoch", 0),
            ("loss_curve", 1, "epoch", 1),
            ("loss_curve", 1, "validation_loss", 1),
            ("loss_curve", 1, "train_loss", "-1"),
            ("loss_curve", -1, "validation_loss", "99"),
            ("loss_curve", 1, "weight", "1"),
            ("feature_importance", 0, "feature", "undeclared"),
            ("feature_importance", 1, "feature", summary["inputs"][0]),
            ("calibration_bins", 0, "count", True),
            ("calibration_bins", 0, "output", "undeclared"),
            ("calibration_bins", 0, "observed", "-2"),
        ):
            with (
                self.subTest(field=field, key=key, value=value),
                self.assertRaises(ValueError),
            ):
                changed = deepcopy(summary)
                changed[field][j][key] = value
                _model(changed)
        for field in ("loss_curve", "feature_importance", "calibration_bins"):
            summary.pop(field)
        _model(summary)

    def test_constant_observations_give_one_bin_per_head_no_implicit_weights(self):
        from fertile_finance.domain.forecast_evaluation import explain

        prices = [Decimal(75)] * 145
        model = nn.train(
            prices[:119],
            train_bars=86,
            validation_bars=30,
            purge_bars=3,
            horizon=3,
            epochs=2,
        )
        self.assertEqual(explain(model, prices[:122]), {})
        evidence = explain(model, prices)
        self.assertEqual(len(evidence["calibration_bins"]), 3)
        self.assertTrue(all(v["count"] == 23 for v in evidence["calibration_bins"]))
        self.assertTrue(
            all(v["importance"] == "0" for v in evidence["feature_importance"])
        )

    def test_frozen_metadata_survives_reuse_and_bound_read_only_views(self):
        from fertile_finance.runtime.strategy_lab import dispatch

        catalog(self.root)
        r = self.fitted(target="volatility")
        r.review(**REVIEW)
        with patch.object(
            nn, "fit_history", side_effect=AssertionError("unexpected refitting")
        ):
            again = self.ws.replay_neural(
                "forecast",
                1,
                change="fee",
                hypothesis="lower costs",
                expected="more return",
                method="remove fees",
                cost_bps="0",
                effects={"volatility": ("risk_cap", "0.02")},
            )
        self.assertEqual(again.metrics["diagnostics"], r.metrics["diagnostics"])
        self.assertFalse(again.metrics["candidate_scores"])
        info = r.metrics["model"]
        self.ws.bind(
            source(),
            strategies=["anchor"],
            models={
                "anchor": {
                    "ref": dict(id=info["id"], version=info["version"]),
                    "outputs": {"volatility": ("risk_cap", "0.08")},
                }
            },
        )
        book = dispatch(self.root, "studies", {})
        self.assertEqual(
            book["models"][0]["calibration_bins"],
            r.metrics["diagnostics"]["calibration_bins"],
        )
        self.assertFalse(load(self.root / "binding.json")["local_signals"])

    def test_only_a_real_program_digest_is_automatically_linked(self):
        from fertile_finance.core.study_v4 import StudyRequestV4

        args = {**ARGS, "venue": "simulated_colab"}
        job = self.ws.plan_neural(source(), **args)
        self.assertEqual(self.ws.plan_neural(source(), **args), job)
        pending = self.ws.study("forecast").pending()
        assert pending is not None
        expected = StudyRequestV4.from_dict(pending["plan"]["program"]).key
        self.assertEqual(pending["display"]["plan_digests"], [expected])
        receipt = simulate(self.ws, job.key, confirm_local_simulation=True)
        self.assertEqual(receipt["request"], expected)
        result = self.ws.test_neural(job.key)
        self.assertEqual(result.round["plan_digests"], [expected])
        self.assertEqual(len(result.round["models"][0]["loss_curve"]), args["epochs"])
        self.assertFalse(result.metrics["candidate_scores"])

    def test_legacy_pending_model_keeps_its_identity_and_immutable_record(self):
        from fertile_finance.runtime.unified import models

        job = self.ws.plan_neural(source(), **ARGS)
        name = f"neural-requests/{job.key}.json"
        info = load(self.root / name)
        info.pop("version")
        store(self.root, name, info, replace=True)
        self.assertEqual(self.ws.plan_neural(source(), **ARGS), job)
        r = self.ws.test_neural(job.key)
        m = r.round["models"][0]
        self.assertEqual(m["version"], "candidate-" + job.key[:20])
        self.assertNotIn("object_ref", m)
        folder = f"models/{m['id']}/{m['version']}"
        record = load(self.root / folder / "record.json")
        record.pop("evidence")
        store(self.root, folder + "/record.json", record, replace=True)
        models.import_local(
            self.root,
            self.ws.query(source()),
            load(self.root / folder / "model.json"),
            id=m["id"],
            version=m["version"],
            expected_sha256=m["digest"],
            loss_limit=m["loss_limit"],
        )
        self.assertEqual(load(self.root / folder / "record.json"), record)
        r.review(**REVIEW)
        with patch.object(
            nn, "fit_history", side_effect=AssertionError("unexpected refitting")
        ):
            reused = self.ws.replay_neural(
                "forecast",
                1,
                change="fee",
                hypothesis="lower costs",
                expected="more return",
                method="remove fees",
                cost_bps="0",
                effects={"volatility": ("risk_cap", "0.02")},
            )
        self.assertEqual(reused.metrics["diagnostics"], {})
        self.assertNotIn("loss_curve", reused.round["models"][0])


def workspace_fingerprint(root):
    return {
        str(p.relative_to(root)): (
            p.stat().st_mtime_ns,
            sha256(p.read_bytes()).hexdigest() if p.is_file() else None,
        )
        for p in root.rglob("*")
    }


@contextmanager
def changed_evidence(path, data):
    original = path.read_bytes()
    try:
        path.write_bytes(data)
        yield
    finally:
        path.write_bytes(original)


class NeuralStatus(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=180)
        self.ws = Workspace(self.root)

    def plan(self, **extra):
        return self.ws.plan_neural(source(), **{**ARGS, **extra}).key

    def status(self, key, state):
        before = workspace_fingerprint(self.root)
        with (
            patch.object(neural_sim, "_LocalDispatcher", side_effect=AssertionError),
            patch.object(neural_sim, "approve", side_effect=AssertionError),
            patch.object(neural, "run", side_effect=AssertionError),
            patch.object(nn, "train", side_effect=AssertionError),
        ):
            result = Workspace(self.root).neural_status(key)
            self.assertEqual(self.ws.neural_status(key), result)
        self.assertEqual(before, workspace_fingerprint(self.root))
        self.assertEqual(result["state"], state)
        self.assertEqual(result["intent"], key)
        self.assertEqual(result["scope"], "local_workspace")
        self.assertTrue(result["next_step"])
        raw = json.dumps(result)
        for private in (str(self.root), "weights", "dataset_bars", "inputs", "model"):
            self.assertNotIn(private, raw)
        return result

    def test_original_intent_survives_receipt_retry_review_and_new_round(self):
        key = self.plan(venue="simulated_colab", hidden_dims=(4, 3, 2, 1, 5))
        initial = self.status(key, "awaiting_receipt")
        self.assertEqual(initial["venue"], "simulated_colab")
        self.assertEqual(initial["number"], 1)
        self.assertNotEqual(initial["plan_digest"], key)
        with self.assertRaisesRegex(ValueError, "intent"):
            self.ws.neural_status(initial["plan_digest"])
        first = simulate(self.ws, key, confirm_local_simulation=True)
        self.assertEqual(first["sessions_started"], 4)
        ready = self.status(key, "receipt_ready")
        self.assertEqual(ready["plan_digest"], first["request"])
        again = simulate(self.ws, key, confirm_local_simulation=True)
        self.assertEqual(again["sessions_started"], 0)
        self.assertEqual(self.status(key, "receipt_ready"), ready)
        cli = subprocess.check_output(
            [
                sys.executable,
                "-B",
                "-S",
                "-m",
                "fertile_finance.runtime.unified",
                "--root",
                str(self.root),
                "neural-status",
                key,
            ]
        )
        self.assertEqual(json.loads(cli), ready)
        proof = next((self.root / "state").glob("verified-*.json"))
        with changed_evidence(proof, b"{}"):
            self.status(key, "invalid_evidence")
        path = self.root / "neural-receipts" / f"{key}.json"
        with changed_evidence(path, encode(dict(load(path), model="9" * 64))):
            with self.assertRaisesRegex(ValueError, "receipt"):
                self.ws.test_neural(key)
            self.status(key, "invalid_evidence")
        self.assertEqual(self.status(key, "receipt_ready")["failure_count"], 1)
        result = self.ws.test_neural(key)
        pending = self.status(key, "review")
        self.assertEqual(pending["digest"], result.round["digest"])
        reviewed = result.review(**REVIEW)
        final = self.status(key, "reviewed")
        self.assertEqual(final["digest"], reviewed["digest"])
        self.assertEqual(final["verdict"], "reject")
        second = self.plan(change="new local run")
        self.assertEqual(self.status(second, "local_ready")["number"], 2)
        self.assertEqual(self.status(key, "reviewed"), final)

    def test_single_candidate_approval_model_and_ledger_are_required(self):
        key = self.plan(venue="simulated_colab")
        receipt = simulate(self.ws, key, confirm_local_simulation=True)
        self.status(key, "receipt_ready")
        path = self.root / "neural-receipts" / f"{key}.json"
        item = load(path)
        for field in (
            "ref",
            "request",
            "intent",
            "program",
            "venue",
            "status",
            "model",
        ):
            with (
                self.subTest(field=field),
                changed_evidence(path, encode(dict(item, **{field: "wrong"}))),
            ):
                self.status(key, "invalid_evidence")
        with changed_evidence(path, b"{"):
            self.status(key, "invalid_evidence")
        with changed_evidence(
            self.root / "approvals" / (receipt["request"] + ".json"), b"{}"
        ):
            self.status(key, "invalid_evidence")
        db = self.root / "state" / "colab_sessions.sqlite"
        db.chmod(0o644)
        self.status(key, "invalid_evidence")
        db.chmod(0o600)
        with changed_evidence(db, db.read_bytes()):
            with closing(sqlite3.connect(db)) as connection:
                connection.execute(
                    "UPDATE colab_sessions SET stop_reason='interrupted'"
                )
                connection.commit()
                self.status(key, "unverified")
            self.status(key, "invalid_evidence")
        with patch(
            "fertile_finance.runtime.unified.data._enforce_license_gate",
            side_effect=ValueError,
        ):
            self.status(key, "invalid_evidence")
        self.status(key, "receipt_ready")
        with patch.object(neural.time, "time", return_value=10**11):
            self.status(key, "expired")
        revoke(self.root, receipt["ref"])
        self.status(key, "invalid_evidence")
        self.ws.study("forecast").abort(
            reason="withdraw request",
            counterexample="missing evidence",
            next_step="check input",
            framework="blocked",
            data="synthetic",
        )
        self.status(key, "aborted")

    def test_local_failure_retry_and_invalid_identity(self):
        for key in ("../x", "a" * 64, None):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.ws.neural_status(key)
        key = self.plan()
        initial = self.status(key, "local_ready")
        self.assertIsNone(initial["plan_digest"])
        self.assertEqual(initial["venue"], "local_worker")
        with patch.object(nn, "train", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.ws.test_neural(key)
        self.assertEqual(self.status(key, "interrupted")["failure_count"], 1)
        self.ws.test_neural(key)
        self.status(key, "review")

    def test_legacy_request_and_concurrent_controller(self):
        key = self.plan(venue="simulated_colab")
        path = self.root / "neural-requests" / f"{key}.json"
        with changed_evidence(path, encode(dict(id="forecast", intent=key))):
            with locked(self.root):
                self.status(key, "unverified")
            self.status(key, "awaiting_receipt")
            receipt = simulate(self.ws, key, confirm_local_simulation=True)
            self.assertEqual(receipt["ref"]["version"], "candidate-" + key[:20])
            self.status(key, "receipt_ready")
            model = (
                self.root
                / "models"
                / "forecast"
                / receipt["ref"]["version"]
                / "model.json"
            )
            with changed_evidence(model, b"{}"):
                self.status(key, "invalid_evidence")
        self.status(key, "invalid_evidence")

    def test_unknown_intent_and_nonlocal_transport_do_not_leak_details(self):
        key = self.plan()
        with self.assertRaisesRegex(ValueError, "local"):
            Workspace(self.root, transport=object()).neural_status(key)
        local = Workspace(self.root, transport=self.ws.transport)
        self.assertEqual(local.neural_status(key), self.ws.neural_status(key))
        cli = subprocess.run(
            [
                sys.executable,
                "-B",
                "-S",
                "-m",
                "fertile_finance.runtime.unified",
                "--root",
                str(self.root),
                "neural-status",
                "9" * 64,
            ],
            capture_output=True,
        )
        self.assertEqual(cli.returncode, 2)
        self.assertEqual(json.loads(cli.stderr)["state"], "unavailable")
        self.assertNotIn(str(self.root).encode(), cli.stderr)


class StudyPreflight(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=180)
        self.ws = Workspace(self.root)

    def test_invalid_first_declarations_do_not_reserve_an_id(self):
        from unified_fixture import Evaluation, Step, idea, momentum

        before = workspace_fingerprint(self.root)
        for invalid in (
            idea(data={"asset": source(version="unknown")}),
            idea(hypothesis=""),
            idea(steps=[Step("trend", momentum, ["asset.close"], 999)]),
            idea(evaluate=Evaluation("trend", validation_start="2021-01-09")),
            idea(evaluate=Evaluation("trend", validation_start="2024-01-01")),
            idea(evaluate=Evaluation("trend", validation_start="2021-04-01T00:00:00Z")),
        ):
            with (
                self.subTest(invalid=invalid.hypothesis),
                self.assertRaises(ValueError),
            ):
                self.ws.test(invalid)
            self.assertEqual(before, workspace_fingerprint(self.root))
        for invalid in (
            dict(venue="hosted_colab"),
            dict(train_bars=148),
            dict(hypothesis=""),
            dict(annual_periods=367),
        ):
            for fn in (self.ws.plan_neural, self.ws.preview_neural):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    fn(source(), **{**ARGS, **invalid})
                self.assertEqual(before, workspace_fingerprint(self.root))
        self.assertFalse(self.ws.recoverable())
        self.assertEqual(self.ws.test(idea(title="Revised")).round["number"], 1)
        self.ws.plan_neural(source(), **{**ARGS, "title": "Revised"})

    def test_preview_and_plan_share_exact_work_and_windows(self):
        for venue, shards in (("local_worker", 0), ("simulated_colab", 4)):
            with self.subTest(venue=venue):
                opts = dict(
                    ARGS,
                    id=venue.replace("_", "-"),
                    venue=venue,
                    horizon=5,
                    purge_bars=5,
                    hidden_dims=(4, 3, 2, 1, 5),
                )
                before = workspace_fingerprint(self.root)
                with (
                    patch.object(
                        neural_sim, "_LocalDispatcher", side_effect=AssertionError
                    ),
                    patch.object(neural_sim, "approve", side_effect=AssertionError),
                    patch.object(neural, "run", side_effect=AssertionError),
                    patch.object(nn, "train", side_effect=AssertionError),
                    patch.object(neural, "_store_request", side_effect=AssertionError),
                ):
                    expected = self.ws.preview_neural(source(), **opts)
                    self.assertEqual(expected, self.ws.preview_neural(source(), **opts))
                self.assertEqual(before, workspace_fingerprint(self.root))
                for name, value in dict(
                    venue=venue,
                    execution_scope="local_cpu",
                    requires_operator_confirmation=bool(shards),
                    shard_count=shards,
                    observations=180,
                    candidates=5,
                    hidden_dims=[4, 3, 2, 1, 5],
                    epochs=2,
                    candidate_epochs=10,
                    source_ref=self.ws.query(source()).ref.to_dict(),
                    instrument="SYNTH",
                    clock="recorded",
                    frequency="1d",
                    train_bars=86,
                    validation_bars=30,
                    training_scale=121 * 15 * 2,
                    prefix=121,
                    training_samples=74,
                    selection_samples=25,
                    scoring_samples=54,
                    unpriced_tail=5,
                    train_start="2021-01-01",
                    train_end="2021-03-27",
                    selection_start="2021-04-02",
                    selection_end="2021-05-01",
                    first_signal="2021-05-02",
                    first_target="2021-05-07",
                    last_scored_signal="2021-06-24",
                    last_outcome="2021-06-29",
                ).items():
                    self.assertEqual(expected[name], value, name)
                self.assertNotIn("key", expected)
                request = self.ws.plan_neural(source(), **opts)
                self.assertEqual(request.estimate, expected)
                before = workspace_fingerprint(self.root)
                self.assertEqual(self.ws.preview_neural(source(), **opts), expected)
                with self.assertRaisesRegex(ValueError, "different intent"):
                    self.ws.preview_neural(source(), **dict(opts, epochs=3))
                self.assertEqual(before, workspace_fingerprint(self.root))
                self.assertEqual(self.ws.plan_neural(source(), **opts), request)

    def test_existing_headers_review_and_execution_failure_survive(self):
        from fertile_finance.runtime.lab_files import Refused

        study = self.ws.study(
            ARGS["id"], title=ARGS["title"], question=ARGS["question"]
        )
        before = workspace_fingerprint(self.root)
        for fn in (self.ws.preview_neural, self.ws.plan_neural):
            with self.assertRaises(Refused):
                fn(source(), **dict(ARGS, title="Fail"))
        self.ws.preview_neural(source(), **ARGS)
        self.assertEqual(before, workspace_fingerprint(self.root))
        request = self.ws.plan_neural(source(), **ARGS)
        with patch.object(nn, "train", side_effect=OSError), self.assertRaises(OSError):
            self.ws.test_neural(request.key)
        before = workspace_fingerprint(self.root)
        self.assertEqual(self.ws.preview_neural(source(), **ARGS), request.estimate)
        pending = study.pending()
        assert pending is not None
        self.assertEqual(len(pending["failures"]), 1)
        self.assertEqual(before, workspace_fingerprint(self.root))
        self.assertEqual(self.ws.plan_neural(source(), **ARGS), request)
        result = self.ws.test_neural(request.key)
        self.assertEqual(result.round["failure_count"], 1)
        before = workspace_fingerprint(self.root)
        with self.assertRaisesRegex(ValueError, "review"):
            self.ws.preview_neural(source(), **ARGS)
        self.assertEqual(before, workspace_fingerprint(self.root))
        result.review(**REVIEW)
        self.assertEqual(self.ws.preview_neural(source(), **ARGS), request.estimate)

    def test_interrupted_initial_write_does_not_publish_a_header(self):
        from fertile_finance.runtime.unified import ledger

        before = workspace_fingerprint(self.root)
        for step in (
            patch.object(ledger.Ledger, "head", side_effect=OSError),
            patch.object(ledger, "_publish", side_effect=OSError),
        ):
            with step, self.assertRaises(OSError):
                self.ws.plan_neural(source(), **ARGS)
            self.assertEqual(before, workspace_fingerprint(self.root))
        self.ws.plan_neural(source(), **dict(ARGS, title="Retry"))

    def test_late_clock_is_checked_even_with_explicit_annualization(self):
        from unified_fixture import DAY, idea

        seed(self.root, n=180, domain="synthetic/late", clock_delay=DAY)
        late = source(domain="synthetic/late")
        before = workspace_fingerprint(self.root)
        with self.assertRaisesRegex(ValueError, "too late"):
            self.ws.test(idea(data={"asset": late}))
        for fn in (self.ws.preview_neural, self.ws.plan_neural):
            with self.assertRaisesRegex(ValueError, "too late"):
                fn(late, **ARGS)
        self.assertEqual(before, workspace_fingerprint(self.root))

    def test_preview_never_accepts_execution_controls_or_nonlocal_transport(self):
        before = workspace_fingerprint(self.root)
        for option in ("commit", "_defer", "confirm_local_simulation"):
            with self.assertRaises(TypeError):
                self.ws.preview_neural(source(), **ARGS, **{option: True})
        with self.assertRaisesRegex(ValueError, "local development mirror"):
            Workspace(self.root, transport=object()).preview_neural(source(), **ARGS)
        self.assertEqual(before, workspace_fingerprint(self.root))

    def test_damaged_folders_and_indexes_are_not_repaired_by_preflight(self):
        from fertile_finance.runtime.lab_files import Refused
        from fertile_finance.runtime.strategy_library import LibraryError

        self.ws.plan_neural(source(), **ARGS)
        # A missing pointer next to old intent objects is not an empty header.
        (self.root / "studies" / "forecast" / "head.json").unlink()
        folder = self.root / "studies" / "damaged"
        folder.mkdir(mode=0o700, parents=True)
        (folder / "unclaimed").write_bytes(b"unexpected")
        alias = folder.with_name("alias")
        alias.symlink_to(folder, target_is_directory=True)
        before = workspace_fingerprint(self.root)
        for fn in (self.ws.preview_neural, self.ws.plan_neural):
            with self.assertRaises(Refused):
                fn(source(), **ARGS)
            with self.assertRaises(FileNotFoundError):
                fn(source(), **dict(ARGS, id=folder.name))
            with self.assertRaises(LibraryError):
                fn(source(), **dict(ARGS, id=alias.name))
        self.assertEqual(before, workspace_fingerprint(self.root))

    def test_request_index_write_fault_recovers_the_original_intent(self):
        with (
            patch.object(neural, "_store_request", side_effect=OSError),
            self.assertRaises(OSError),
        ):
            self.ws.plan_neural(source(), **ARGS)
        pending = self.ws.study("forecast").pending()
        assert pending is not None
        index = self.root / "neural-requests" / (pending["intent"] + ".json")
        self.assertFalse(index.exists())
        expected = self.ws.preview_neural(source(), **ARGS)
        self.assertFalse(index.exists())
        request = self.ws.plan_neural(source(), **ARGS)
        self.assertEqual(request.key, pending["intent"])
        self.assertEqual(request.estimate, expected)
        self.assertEqual(load(index)["intent"], request.key)
        with changed_evidence(index, encode(dict(id="wrong", intent=request.key))):
            before = workspace_fingerprint(self.root)
            for fn in (self.ws.preview_neural, self.ws.plan_neural):
                with self.assertRaisesRegex(ValueError, "changed neural request"):
                    fn(source(), **ARGS)
            self.assertEqual(before, workspace_fingerprint(self.root))

    def test_concurrent_first_plans_do_not_overwrite_or_resume_each_other(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        barrier = Barrier(2, timeout=10)
        original = Query.sessions

        def overlap(query, **options):
            sessions = original(query, **options)
            barrier.wait()
            return sessions

        def attempt(epochs):
            try:
                return self.ws.plan_neural(source(), **dict(ARGS, epochs=epochs))
            except ValueError as exc:
                self.assertIn("study changed", str(exc))
                return None

        with patch.object(Query, "sessions", overlap), ThreadPoolExecutor(2) as pool:
            results = list(pool.map(attempt, (2, 3)))
        (winner,) = [item for item in results if item is not None]
        pending = self.ws.study("forecast").pending()
        assert pending is not None
        self.assertEqual(pending["intent"], winner.key)
        self.assertEqual(
            pending["plan"]["configurations"][0]["epochs"], winner.estimate["epochs"]
        )
        self.assertEqual(len(list((self.root / "neural-requests").iterdir())), 1)

    def test_public_neural_signatures_expose_the_same_declaration(self):
        from inspect import Parameter, signature

        fields = signature(self.ws.plan_neural).parameters
        self.assertEqual(signature(self.ws.preview_neural).parameters, fields)
        required = (
            "id",
            "title",
            "question",
            "hypothesis",
            "method",
            "change",
            "expected",
        )
        defaults = dict(documents=None, plan_digests=(), transfer_requests=())
        self.assertEqual(tuple(fields), ("source", *required, *defaults, "options"))
        for name in (*required, *defaults):
            self.assertEqual(fields[name].kind, Parameter.KEYWORD_ONLY)
            self.assertEqual(fields[name].default, defaults.get(name, Parameter.empty))
        self.assertEqual(fields["options"].kind, Parameter.VAR_KEYWORD)
        options = dict(
            ARGS,
            documents=[dict(id="note", version="1")],
            plan_digests=["1" * 64],
            transfer_requests=["2" * 64],
        )
        preview = self.ws.preview_neural(source(), **options)
        request = self.ws.plan_neural(source(), **options)
        self.assertEqual(self.ws.preview_neural(source(), **options), preview)
        self.assertEqual(request.estimate, preview)
        before = workspace_fingerprint(self.root)
        for fn in (self.ws.preview_neural, self.ws.plan_neural):
            for field in ("plan_digests", "transfer_requests"):
                with self.assertRaisesRegex(ValueError, "research intent changed"):
                    fn(source(), **{**options, field: []})
        self.assertEqual(before, workspace_fingerprint(self.root))

    def test_existing_header_only_legacy_links_and_explicit_resume(self):
        self.ws.study("forecast", title="Saved", question="Question")
        args = dict(ARGS, title=None, question=None, venue="simulated_colab")
        with patch.object(neural, "_linked", side_effect=lambda details, *_: details):
            plan = self.ws.plan_neural(source(), **args)
        before = workspace_fingerprint(self.root)
        self.assertEqual(self.ws.study("forecast").snapshot()["title"], "Saved")
        self.assertEqual(self.ws.preview_neural(source(), **args), plan.estimate)
        self.assertEqual(self.ws.plan_neural(source(), **args), plan)
        for fn in (self.ws.preview_neural, self.ws.plan_neural):
            with self.assertRaisesRegex(ValueError, "research intent changed"):
                fn(source(), **args, plan_digests=["3" * 64])
        self.assertEqual(before, workspace_fingerprint(self.root))

        study = self.ws.study("alternative", title="Manual", question="Resume?")
        query = self.ws.query(source())
        original = study.register(
            query,
            hypothesis="Hypothesis",
            method="Same",
            change="First",
            expected="Check",
            transfer_requests=["4" * 64],
        )
        before = workspace_fingerprint(self.root)
        self.assertEqual(self.ws.study("alternative").resume(query).key, original.key)
        self.assertEqual(before, workspace_fingerprint(self.root))
