"""Synthetic regressions for decision membership, evaluation windows and model vintages."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.research_dataset import PitLookaheadError
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
)
from fertile_finance.domain.matrix_deep_learning import (
    DeepLearningTrainingSpec,
    MatrixDeepLearningError,
    train_and_emit_deep_learning_factor,
)
from fertile_finance.domain.matrix_factor_combination import (
    CombinationCostModel,
    CombinationStrategyParams,
    FactorCombinationSearchSpec,
    _evaluate_exact_decimal_portfolio,
    run_factor_combination_search,
)
from fertile_finance.domain.matrix_factor_mining import (
    _evaluate_cross_sectional_portfolios,
    _evaluate_time_series_events,
)
from fertile_finance.domain.model_artifact import LabelSpec, TimeWindow
from fertile_finance.runtime.research.agent_sdk import ResearchAgentSDK
import test_dl_combo_and_agent_sdk as synthetic

DAY = synthetic.DAY_NS
BASE = synthetic.BASE_TS_NS
NOW = 1_737_000_000


def _window(start: int, end: int) -> TimeWindow:
    return TimeWindow(BASE + start * DAY, BASE + end * DAY, end - start + 1)


def _combination():
    panel, _, _ = (
        synthetic.TestMatrixFactorCombinationAndHoldoutAudit()._build_combination_fixtures()
    )
    spec = FactorCombinationSearchSpec(
        combination_id="combos/window",
        emitted_factor_id="factors/window",
        train_window=_window(0, 15),
        val_window=_window(18, 31),
        bar_duration_ns=DAY,
        max_trials=4,
        audit_bootstrap_draws=99,
        explicit_weight_candidates=(
            ("0.2", "0.4", "0.4"),
            ("0.5", "0.5", "0"),
            ("0.3", "0", "0.7"),
            ("0.55", "0", "0.45"),
        ),
    )
    return panel, spec


class ResearchWindowTests(unittest.TestCase):
    def _mine(self, first_changed_day: int):
        publish = DriveResearchSnapshotPublisher.publish_dataset

        def synthetic_prices(publisher, **kwargs):
            rows = []
            for row in kwargs["rows"]:
                if (
                    row.listing_root == "AAPL"
                    and row.exchange_ts_ns >= BASE + first_changed_day * DAY
                ):
                    row = replace(
                        row,
                        **{
                            k: getattr(row, k) * 2
                            for k in (
                                "open_px",
                                "high_px",
                                "low_px",
                                "close_px",
                                "amount_notional",
                            )
                        },
                    )
                rows.append(row)
            kwargs["rows"] = rows
            return publish(publisher, **kwargs)

        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            with patch.object(
                DriveResearchSnapshotPublisher, "publish_dataset", synthetic_prices
            ):
                bars, _ = (
                    synthetic.TestResearchAgentSDKAndFourTaskTwoStudyReuse()._seed_workspace_dev_and_holdout(
                        root, Path(tmp) / "holdout"
                    )
                )
            sdk = ResearchAgentSDK(root)
            plan = sdk.template("factor_mining")["data"]["plan"]
            plan["windows"]["validation"].update(bars=5, end_ns=str(BASE + 19 * DAY))
            request = plan["request_id"]
            self.assertTrue(sdk.submit(plan, mode="publish", now_ts=NOW)["ok"])
            self.assertTrue(sdk.execute_plan(request, now_ts=NOW)["ok"])
            data = sdk.results(request)["data"]
            self.assertFalse(data["pit_recompute_required"])
            if first_changed_day == 30:
                queue = sdk._load_queue()
                next(iter(queue.values()))["pit_policy"] = "decision-close.v6"
                sdk._save_queue(queue)
                self.assertTrue(sdk.results(request)["data"]["pit_recompute_required"])
                self.assertEqual(
                    sdk.execute_plan(request, now_ts=NOW)["status"],
                    "pit_recompute_required",
                )
                with self.assertRaises(PitLookaheadError):
                    sdk.reuse(request, next_task_type="factor_correlation")
                self.assertTrue(
                    sdk.sample(bars, as_of_ns=BASE + 23 * DAY)["data"]["rows"]
                )
            return {
                row["candidate_id"].split("/")[-1]: (row["training"], row["validation"])
                for row in data["trials"]
            }

    def test_sdk_separates_training_validation_and_post_validation(self):
        original = self._mine(30)
        self.assertEqual(original, self._mine(20))
        train, validation = original["cs_rank_pct_change_5b"]
        self.assertEqual(
            (train["valid_ic_sessions"], validation["valid_ic_sessions"]), (7, 4)
        )
        self.assertEqual(
            (train["eligible_observations"], validation["eligible_observations"]),
            (28, 16),
        )
        changed = self._mine(17)
        self.assertEqual(train, changed["cs_rank_pct_change_5b"][0])
        self.assertNotEqual(validation, changed["cs_rank_pct_change_5b"][1])

    def test_endpoints_and_freeze_of_direct_combination(self):
        panel, spec = _combination()
        original = run_factor_combination_search(panel, spec)
        prices = dict(panel.close_prices)
        values = list(prices["AAPL"])
        for index in (16, 32):
            value = values[index]
            assert isinstance(value, Decimal)
            values[index] = 3 * value
        prices["AAPL"] = values
        other = run_factor_combination_search(replace(panel, close_prices=prices), spec)
        self.assertEqual(original.trials, other.trials)
        self.assertEqual(original.trials[3].trial_id, "trial_003")
        self.assertEqual(original.trials[3].val_metrics.evaluated_periods, 13)
        self.assertEqual(original.trials[3].train_metrics.evaluated_periods, 15)
        rows = original.emitted_panel_rows
        assert rows
        self.assertEqual({r["first_available_ts_ns"] for r in rows}, {panel.as_of_ns})
        self.assertEqual(min(r["exchange_ts_ns"] for r in rows), BASE)

    def test_missing_forward_price_keeps_the_trade_and_fee(self):
        panel, spec = _combination()
        scores = {
            k: (Decimal(4 if k == "AAPL" else 0),) * panel.num_bars
            for k in panel.asset_ids
        }
        prices: dict[str, list[Decimal | None]] = {
            k: [Decimal(100)] * panel.num_bars for k in panel.asset_ids
        }

        def first_step():
            return _evaluate_exact_decimal_portfolio(
                replace(panel, close_prices=prices),
                scores,
                bar_indices=(0,),
                strategy_params=CombinationStrategyParams(),
                cost_model=CombinationCostModel(commission_bps="2", slippage_bps="3"),
                long_only_assets=True,
            )

        priced = first_step()
        prices["AAPL"][1] = None
        missing = first_step()
        for result in (priced, missing):
            self.assertEqual(result.mean_turnover, Decimal(1))
            self.assertEqual(result.total_fee_cost, Decimal("0.0005"))
        self.assertEqual(missing.evaluated_periods, 0)
        self.assertEqual(missing.period_net_returns, (None,))
        self.assertEqual(missing.unpriced_at_ns, BASE)
        self.assertIsNone(missing.to_dict()["net_return"])
        self.assertEqual(
            missing.to_dict(include_series=True)["period_net_returns"], [None]
        )

        # A late gap must not enter either bootstrap or selection as a zero.
        prices = {k: [Decimal(100)] * panel.num_bars for k in panel.asset_ids}
        for k in prices:
            prices[k][30] = None
        search = run_factor_combination_search(
            replace(panel, close_prices=prices), spec
        )
        self.assertIsNone(search.selected_trial)
        self.assertTrue(
            all(t.to_dict()["val_objective_value"] is None for t in search.trials)
        )
        self.assertTrue(
            all(t.val_metrics.unpriced_at_ns == BASE + 29 * DAY for t in search.trials)
        )
        self.assertTrue(
            all(
                x["holm_adjusted_p"] is None
                for x in search.multiple_testing_audit["holm_step_down"]
            )
        )

    def test_quantiles_do_not_promote_the_second_asset_after_a_gap(self):
        def portfolio(a_next):
            return _evaluate_cross_sectional_portfolios(
                panel_values={a: (Decimal(i), None) for i, a in enumerate("CBA", 1)},
                close_prices={
                    "A": (Decimal(100), a_next),
                    "B": (Decimal(100), Decimal(110)),
                    "C": (Decimal(100), Decimal(100)),
                },
                asset_ids=("A", "B", "C"),
                start_bar=0,
                t_len=2,
                horizon=1,
                quantile_count=3,
                cost_bps=Decimal(5),
            )

        priced, missing = portfolio(Decimal(100)), portfolio(None)
        self.assertEqual(priced.quantiles[:2], missing.quantiles[:2])
        self.assertEqual(missing.quantiles[1].cumulative_gross_return, Decimal("0.1"))
        top = missing.quantiles[-1]
        self.assertEqual(top.unpriced_periods, 1)
        self.assertIsNone(top.cumulative_net_return)
        self.assertIsNone(missing.benchmark_cumulative_gross_return)
        self.assertEqual(top.mean_turnover, priced.top_mean_turnover)
        self.assertEqual(top.total_fee_fraction, Decimal("0.0005"))

    def test_time_series_missing_outcome_keeps_the_order(self):
        result, _ = _evaluate_time_series_events(
            panel_values={"A": (Decimal(1), None)},
            close_prices={"A": (Decimal(100), None)},
            asset_ids=("A",),
            start_bar=0,
            t_len=2,
            horizon=1,
            cost_bps=Decimal(5),
        )
        self.assertEqual(
            (result.active_signals, result.evaluated_periods, result.unpriced_periods),
            (1, 0, 1),
        )
        self.assertEqual(result.total_fee_fraction, Decimal("0.0005"))
        self.assertIsNone(result.directional_hit_rate)
        self.assertIsNone(result.cumulative_net_return)

    def test_future_checkpoint_cannot_seed_an_earlier_model(self):
        panel, _ = synthetic._build_synthetic_dl_panel(num_bars=32)
        with TemporaryDirectory() as tmp:
            spec = DeepLearningTrainingSpec(
                model_id="models/checkpoint",
                emitted_factor_id="factors/checkpoint",
                architecture_id="mlp-v1",
                label_spec=LabelSpec(
                    "fwd_ret_2d",
                    horizon_bars=2,
                    purge_bars=2,
                    embargo_bars=1,
                    bar_duration_ns=DAY,
                ),
                train_window=_window(0, 18),
                val_window=_window(22, 29),
                epochs=2,
                requested_backend="stdlib_neural",
                checkpoint_dir=Path(tmp),
                stop_after_epoch=1,
            )
            path = train_and_emit_deep_learning_factor(
                panel, spec
            ).latest_checkpoint_path
            assert path
            with self.assertRaisesRegex(
                MatrixDeepLearningError, "Checkpoint windows or samples"
            ):
                train_and_emit_deep_learning_factor(
                    panel,
                    replace(
                        spec,
                        resume_from_checkpoint=path,
                        stop_after_epoch=None,
                        val_window=_window(22, 27),
                    ),
                )

    def test_neural_snapshots_freeze_only_mature_labels(self):
        panel, ts = synthetic._build_synthetic_dl_panel(num_bars=32)
        spec = DeepLearningTrainingSpec(
            model_id="models/window",
            emitted_factor_id="factors/window",
            architecture_id="gru-v1",
            label_spec=LabelSpec(
                "fwd_ret_2d",
                horizon_bars=2,
                entry_latency_bars=0,
                purge_bars=2,
                embargo_bars=1,
                bar_duration_ns=DAY,
            ),
            train_window=_window(0, 18),
            val_window=_window(22, 29),
            epochs=6,
            sequence_length=3,
            seed=21,
            requested_backend="stdlib_neural",
        )

        def train(first_changed: int):
            assert panel.explicit_labels_by_asset is not None
            return train_and_emit_deep_learning_factor(
                replace(
                    panel,
                    explicit_labels_by_asset={
                        a: tuple(
                            -v if i >= first_changed and isinstance(v, Decimal) else v
                            for i, v in enumerate(labels)
                        )
                        for a, labels in panel.explicit_labels_by_asset.items()
                    },
                ),
                spec,
            )

        original = train(32)
        rows = original.factor_panel_rows
        assert (
            rows
            and original.pit_factor is not None
            and original.model_artifact is not None
        )
        self.assertEqual(min(r["exchange_ts_ns"] for r in rows), ts[2])
        self.assertEqual({r["first_available_ts_ns"] for r in rows}, {ts[-1]})
        self.assertEqual(
            original.model_artifact.evaluation_summary.val_sample_count,
            6 * len(panel.asset_ids),
        )
        # Labels at 28 and 29 mature after validation ends.
        outside = train(28)
        assert outside.model_artifact is not None
        self.assertEqual(original.weights_sha256, outside.weights_sha256)
        self.assertEqual(
            original.model_artifact.evaluation_summary,
            outside.model_artifact.evaluation_summary,
        )

        early = datetime.fromtimestamp(ts[2] // 10**9, tz=UTC)
        self.assertTrue(
            all(r.value is None for r in original.pit_factor.snapshot(early).rows)
        )
        flipped = train(8)
        assert flipped.pit_factor is not None
        self.assertNotEqual(original.weights_sha256, flipped.weights_sha256)
        self.assertEqual(
            original.pit_factor.snapshot(early), flipped.pit_factor.snapshot(early)
        )

        # Label 26 is visible on day 28, not one microsecond earlier.
        late = train(26)
        assert late.pit_factor is not None
        decision = datetime.fromtimestamp(ts[28] // 10**9, tz=UTC) - timedelta(
            microseconds=1
        )
        vintage = original.pit_factor.snapshot(decision)
        self.assertTrue(all(r.value is not None for r in vintage.rows))
        self.assertEqual(vintage, late.pit_factor.snapshot(decision))
        self.assertTrue(
            all(
                r.first_available_ts == datetime.fromtimestamp(ts[27] // 10**9, tz=UTC)
                for r in vintage.rows
            )
        )
