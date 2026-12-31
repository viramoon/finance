"""One declaration, tightly dated diagnostics, same-day evidence and iteration."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from fertile_finance.domain.indicators import OPS
from fertile_finance.domain.research_diagnostics import paired_segments
from fertile_finance.domain.volume_anchor_panel import build_momentum
from fertile_finance.runtime.lab_files import Refused, digest, encode, store
from fertile_finance.runtime.unified import (
    Evaluation,
    Step,
    Workspace,
    exhibit,
    indicator,
    issue,
    strategy,
)
from fertile_finance.runtime.unified.data import Query, SECOND
from fertile_finance.runtime.unified.ideas import _observations, _step
from unified_fixture import idea, seed, source

DECISION = dict(
    verdict="revise",
    finding="Needs replication",
    next_step="Repeat with a control",
    counterexample="The second segment declined",
    framework="Checked the return paths",
    data=issue(
        "Missing vintages", "Cannot infer historical availability", "Check the source"
    ),
)


def change(h):
    return h["asset"].close[-1] - h["asset"].close[0]


def invalid(h):
    return h["asset"].open[-1]


def combination(**kwargs):
    return idea(
        steps=[
            indicator("trend", "return", "asset.close", period=5),
            indicator("risk", "drawdown", "asset.close", period=6),
            indicator("net", "difference", "trend", "risk"),
        ],
        evaluate=Evaluation(
            "net",
            horizons=(1, 5),
            validation_start="2021-03-12",
            folds=3,
            cost_bps="7",
            strategies=(
                strategy(
                    "control", {"trend": "1", "risk": "-1"}, primary_factor="risk"
                ),
                strategy(
                    "risk only",
                    {"trend": "1", "risk": "-0.5"},
                    gates={"risk": "0", "trend": "0"},
                    cost_bps="9",
                ),
            ),
        ),
        **kwargs,
    )


class Research(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=121)
        self.ws = Workspace(self.root)

    def test_fee_grid_replays_both_sides_and_preserves_the_reviewed_path(self):
        request = combination()
        r = self.ws.test(request)
        controls = r.cost_table("每日入场对照")
        self.assertEqual([x["cost_bps"] for x in controls], ["0", "7", "14"])
        self.assertEqual(len(r.cost_table()), 4 * 3)
        direct = r.compare("control", "每日入场对照")
        for k in ("mean", "low", "high", "lag", "count", "extremes"):
            self.assertEqual(controls[1][k], direct[k])
        self.assertEqual(controls[1]["current_label"], "control")
        self.assertEqual(
            controls[1]["current_return"],
            r.round["trials"][3]["result"]["validation_metrics"]["total_return"],
        )
        for i, row in enumerate(controls):
            self.assertEqual(
                row["prior_return"], r.metrics["cost_sensitivity"][2][i]["total_return"]
            )
        self.assertNotEqual(controls[0]["prior_return"], controls[2]["prior_return"])
        self.assertEqual(
            len(
                next(
                    x
                    for x in r.round["exhibits"]
                    if x["title"] == "不同成本下的同日收益差"
                )["rows"]
            ),
            12,
        )
        # A trial's regular fee may differ. Both sides of a grid cell must be
        # priced at that cell's fee, including the reference that specified 9.
        comparison = r.cost_table("risk only")[1]
        self.assertEqual(
            comparison["prior_return"],
            r.metrics["cost_sensitivity"][4][1]["total_return"],
        )
        self.assertNotEqual(
            comparison["prior_return"],
            r.round["trials"][4]["result"]["validation_metrics"]["total_return"],
        )
        r.metrics["cost_comparisons"].clear()
        self.assertEqual(r.cost_table("每日入场对照"), controls)
        with self.assertRaisesRegex(ValueError, "unknown cost comparison"):
            r.cost_table("missing")
        self.assertNotIn("focus", request.plan()["evaluation"])
        with self.assertRaisesRegex(ValueError, "must name"):
            replace(request.evaluate, focus="missing").spec()
        with self.assertRaisesRegex(ValueError, "reserved strategy"):
            replace(
                request.evaluate, strategies=(strategy("每日入场对照", {"net": "1"}),)
            ).spec()

    def test_focus_is_declared_and_retained_by_name(self):
        request = combination()
        other = replace(
            request,
            evaluate=replace(request.evaluate, focus="risk only", costs=("9", "0")),
        )
        result = self.ws.test(other)
        self.assertEqual(other.plan()["evaluation"]["focus"], "risk only")
        compared = result.cost_table("control")
        self.assertEqual([v["cost_bps"] for v in compared], ["0", "7", "9"])
        self.assertTrue(all(v["current_label"] == "risk only" for v in compared))
        self.assertEqual(
            compared[2]["current_return"],
            result.round["trials"][4]["result"]["validation_metrics"]["total_return"],
        )

    def test_signed_influence_is_stable_on_ties_and_never_drops_missing_days(self):
        def path(values):
            return [
                dict(signal_date=str(i), date=str(i + 1), net_return=v, funded=True)
                for i, v in enumerate(values)
            ]

        current = path(["0.12", "-0.12", "0.03", "0.01"])
        baseline = path(["0"] * 4)
        summary = paired_segments(current, baseline)
        self.assertIsNone(summary["low"])
        top = summary["extremes"]
        self.assertEqual([v["date"] for v in top["largest"]], ["1", "2", "3", "4"])
        self.assertEqual(top["largest"][1]["contribution"], "-0.03")
        self.assertEqual(top["largest"][1]["difference"], "-0.12")
        self.assertLess(Decimal(top["without"]["1"]), 0)
        self.assertEqual(top["without"]["3"], "0.01")
        self.assertIsNone(top["without"]["5"])
        self.assertEqual(summary["count"], 4)
        with self.assertRaisesRegex(ValueError, "signal dates"):
            paired_segments(
                current, [dict(baseline[0], signal_date="another"), *baseline[1:]]
            )
        with self.assertRaisesRegex(ValueError, "validation dates"):
            paired_segments(current, [dict(baseline[0], date="another"), *baseline[1:]])

    def test_cross_round_pairing_tracks_labels_not_plan_positions(self):
        base = combination()
        original = self.ws.test(base)
        original.review(**DECISION)
        left, right = base.evaluate.strategies
        new = strategy("new rule", {"trend": "1"})
        second = self.ws.test(
            replace(
                base,
                change="Insert a control and reorder",
                evaluate=replace(base.evaluate, strategies=(right, new, left)),
            )
        )
        pair = second.metrics["paired"]
        self.assertTrue(pair["available"])
        self.assertEqual(pair["skipped"], [{"label": "new rule", "reason": "本轮新增"}])
        self.assertEqual(
            [x["label"] for x in pair["comparison"]],
            ["高值", "低值", "每日", "risk only", "control"],
        )
        for v in pair["comparison"][3:]:
            direct = second.compare(v["label"], v["label"], other=original)
            self.assertEqual(v["mean"], "0")
            self.assertEqual(v["entries"], direct["entries"])
            self.assertNotEqual(v["current_index"], v["prior_index"])
        report = {x["title"]: x for x in second.round["exhibits"]}
        self.assertIn("new rule", report["同日配对复核"]["description"])
        self.assertEqual(
            [v[0] for v in report["同日配对复核"]["rows"]][-2:],
            ["risk only", "control"],
        )
        self.assertEqual(
            [v[0] for v in report["入场分歧"]["rows"]][-8:],
            ["risk only"] * 4 + ["control"] * 4,
        )
        second.review(**DECISION)
        reordered = strategy("risk only", {"risk": "-0.5", "trend": "1"})
        third = self.ws.test(
            replace(
                base,
                change="Remove a control and change ordered inputs",
                evaluate=replace(base.evaluate, strategies=(reordered, left)),
            )
        )
        latest = third.metrics["paired"]
        self.assertEqual(
            [v["label"] for v in latest["comparison"]],
            ["高值", "低值", "每日", "control"],
        )
        self.assertEqual(
            latest["skipped"],
            [
                dict(label="risk only", reason="输入因子或顺序已变"),
                dict(label="new rule", reason="本轮移除"),
            ],
        )

    def test_one_declaration_covers_costs_groups_curves_and_labels(self):
        r = self.ws.test(combination())
        metrics, series = r.metrics, r.series
        self.assertEqual(len(r.round["trials"]), 5)
        self.assertEqual(
            [t["result"]["config"]["cost_bps"] for t in r.round["trials"]],
            ["7"] * 4 + ["9"],
        )
        self.assertEqual(r.round["trials"][3]["primary_factor"]["id"], "risk")
        self.assertEqual(r.round["data"]["annual_periods"], 365)
        self.assertEqual(r.round["data"]["validation_start"], "2021-03-12")
        self.assertEqual(r.round["data"]["first_signal"], "2021-03-11")
        self.assertEqual(r.round["data"]["first_settlement"], "2021-03-12")
        self.assertEqual(len(metrics["comparisons"]), 10)
        direct = r.compare("risk only", "control", segments=3)
        self.assertEqual(sum(x["count"] for x in direct["segments"]), direct["count"])
        self.assertEqual(direct["mean"], metrics["comparisons"][-1]["mean"])
        with self.assertRaisesRegex(ValueError, "unknown strategy"):
            r.compare("other", "control")
        with self.assertRaisesRegex(ValueError, "segment count"):
            r.compare("control", "control", segments=0)
        self.assertEqual(metrics["comparisons"][-1]["current_label"], "risk only")
        h1, h5 = metrics["horizons"]["1"], metrics["horizons"]["5"]
        self.assertEqual(h1["unpriced_tail"], 1)
        self.assertEqual(h5["unpriced_tail"], 5)
        self.assertEqual(h5["extra_unpriced"], 4)
        self.assertEqual(h1["signals"], h5["count"] + 5)
        self.assertEqual(sum(g["count"] for g in h5["groups"]), h5["count"])
        self.assertEqual(len(series["labels_5"]), h5["count"])
        self.assertTrue(h5["overlapping"])
        self.assertEqual(
            [v["bucket"] for v in metrics["score_groups"][3]["groups"]], [1, 2, 3, 4, 5]
        )
        self.assertEqual(metrics["walk_forward"][0]["start"], "2021-03-12")
        self.assertEqual(len(metrics["walk_forward"]), 3)
        self.assertEqual(metrics["walk_forward"][-1]["end"], series["dates"][-1])
        self.assertEqual(
            metrics["walk_forward"][0]["strategies"][3]["label"], "control"
        )
        self.assertEqual(len(series["daily"][0]), h1["count"])
        self.assertEqual(len(r.recompute(combination())["trend"]), len(series["dates"]))
        self.assertIn("p95_drawdown", metrics["cost_sensitivity"][1][0])
        for j, t in enumerate(r.round["trials"][:4]):
            row = next(
                a for a in metrics["cost_sensitivity"][j] if a["cost_bps"] == "7"
            )
            self.assertEqual(
                t["result"]["validation_metrics"],
                {k: v for k, v in row.items() if k != "cost_bps"},
            )
        self.assertNotIn(b'"open":', encode(self.ws.studies()))

    def test_review_recovery_and_mandatory_feedback(self):
        r = self.ws.test(idea())
        self.assertEqual(r.round["feedback"]["framework"]["status"], "pending")
        s = Workspace(self.root).study(r.study.id)
        self.assertIsNone(s.pending())
        status = s.status()
        assert status is not None
        self.assertEqual(status["state"], "review")
        self.assertEqual(s.result().series, r.series)
        self.assertEqual(s.result().metrics, r.metrics)
        self.assertIsNone(s.result().intermediate)
        self.assertEqual(s.result().recompute(idea()), r.intermediate)
        self.assertNotIn("intermediate", s.series(1))
        with self.assertRaisesRegex(ValueError, "changed calculation"):
            s.result().recompute(combination())
        with self.assertRaisesRegex(ValueError, "review"):
            self.ws.test(idea())
        with self.assertRaises(TypeError):
            r.review(verdict="revise")
        with self.assertRaises(ValueError):
            r.review(**{**DECISION, "framework": ""})
        with self.assertRaisesRegex(ValueError, "blocked"):
            r.review(
                **{
                    **DECISION,
                    "verdict": "retain",
                    "data": issue("gap", "biased", "fix", blocked=True),
                }
            )
        first = s.result().review(**DECISION)
        self.assertEqual(first["feedback"]["data"]["status"], "issue")
        self.assertEqual(first["feedback"]["framework"]["status"], "clear")
        self.assertIsNone(s.status())
        with self.assertRaises(ValueError):
            r.review(**DECISION)
        second = self.ws.test(
            idea(
                change="reverse direction",
                steps=[indicator("trend", "change", "asset.close", period=5)],
            )
        )
        self.assertEqual(second.round["parent"], first["digest"])
        pair = second.metrics["paired"]
        self.assertTrue(pair["available"])
        high = pair["comparison"][0]
        self.assertEqual(high["label"], "高值")
        self.assertEqual(
            sum(g["count"] for g in high["entries"].values()), high["count"]
        )
        for v in high["entries"].values():
            for e in v["examples"]:
                self.assertLess(e["signal_date"], e["exit_date"])
        with self.assertRaises(ValueError):
            s.result(1).review(**DECISION)
        second.review(**DECISION)
        self.assertEqual(s.snapshot()["rounds"][0], first)
        self.assertEqual(self.ws.recoverable(), [])

    def test_change_in_calendar_prevents_silent_pairing(self):
        self.ws.test(idea()).review(**DECISION)
        newer = self.ws.test(
            idea(data={"asset": source(start="2021-01-21")}, change="different range")
        )
        self.assertFalse(newer.metrics["paired"]["available"])

    def test_failure_before_retry_leaves_only_a_bounded_reason(self):
        with patch(
            "fertile_finance.runtime.unified.workspace.graph",
            side_effect=ValueError("private info"),
        ):
            with self.assertRaises(ValueError):
                self.ws.test(idea())
        s = self.ws.study("momentum")
        status = s.status()
        assert status is not None
        self.assertEqual(status["state"], "execution")
        self.assertNotIn("private info", str(s.pending()))
        with self.assertRaisesRegex(ValueError, "different intent"):
            self.ws.test(combination())
        r = self.ws.test(idea())
        self.assertEqual(r.round["failure_count"], 1)
        self.assertEqual(len(r.study.rounds()), 1)
        r.review(**DECISION)
        self.assertIsNone(s.status())

    def test_custom_step_only_sees_declared_fields_and_abort_has_feedback(self):
        bad = idea(steps=[Step("trend", invalid, ["asset.close"], 2)])
        with self.assertRaisesRegex(AttributeError, "undeclared"):
            self.ws.test(bad)
        s = self.ws.study(bad.id)
        status = s.status()
        assert status is not None
        self.assertEqual(status["failures"], ["AttributeError"])
        result = s.abort(
            reason="field not declared",
            counterexample="read attempted",
            next_step="Declare it",
            framework=issue("field error", "cannot test", "review", blocked=True),
            data="checked",
        )
        self.assertEqual(result["verdict"], "aborted")
        self.assertEqual(result["trials"], [])
        self.assertFalse(self.ws.recoverable())
        self.assertEqual(
            len(
                self.ws.test(
                    idea(steps=[Step("trend", change, ["asset.close"], 3)])
                ).study.rounds()
            ),
            2,
        )

    def test_changed_series_not_reusable(self):
        r = self.ws.test(idea())
        path = next(self.root.glob("studies/*/objects/*.series"))
        path.write_bytes(path.read_bytes() + b"corrupted")
        with self.assertRaises(Refused):
            r.study.series(1)

    def test_approved_secondary_uses_previous_available_close_and_no_stale_fill(self):
        seed(self.root, n=121, domain="synthetic/second", instrument="B", offset=1)
        aux = source(domain="synthetic/second", instrument="B", max_age_days=1)
        i = idea(
            data={"asset": source(), "context": aux},
            steps=[indicator("trend", "last", "context.close")],
        )
        r = self.ws.test(i)
        self.assertEqual(r.series["dates"][0], "2021-01-02")
        self.assertEqual(Decimal(r.recompute(i)["trend"][0]), Decimal("198.9"))
        self.assertEqual(r.metrics["coverage"]["context"]["observations"], 120)
        r.review(**DECISION)
        with self.assertRaisesRegex(ValueError, "overlap"):
            self.ws.test(
                replace(
                    i, data={"asset": source(), "context": replace(aux, max_age_days=0)}
                )
            )

    def test_many_long_dependencies_keep_the_ordered_inputs_and_standard_tables(self):
        names = [f"deviation_from_trailing_price_average_{i:02}" for i in range(2, 34)]
        parameters = tuple(f"0.01234567890123{i:02}" for i in range(len(names)))
        steps = [
            indicator(name, "return", "asset.close", period=i)
            for i, name in enumerate(names, 2)
        ]
        steps.append(indicator("trend", "linear", *names, parameters=parameters))
        result = self.ws.test(idea(steps=steps))
        self.assertEqual(result.metrics["presentation"]["failures"], [])
        tables = {x["title"]: x for x in result.round["exhibits"]}
        self.assertIn("数据与可见时点", tables)
        self.assertIn("预测期与相关性", tables)
        rows = [row for row in tables["因子计算过程"]["rows"] if row[0] == "trend"]
        self.assertGreater(len(rows), 1)
        self.assertTrue(all(len(r[1]) <= 512 and r[2:] == rows[0][2:] for r in rows))
        self.assertEqual([k for row in rows for k in row[1].split(", ")], names)
        self.assertEqual(
            tables["指标参数表"]["rows"],
            [["trend", str(i), v] for i, v in enumerate(parameters, 1)],
        )
        self.assertEqual(result.study.result().preview(), result.round["exhibits"])
        result.review(**{**DECISION, "verdict": "retain"})
        self.ws.export_round("momentum", 1)
        receipt = self.ws.propose(
            "momentum",
            1,
            label=result.round["trials"][0]["label"],
            strategy_id="wide",
            version="1",
            title="Weighted windows",
            replay=True,
        )
        self.assertEqual(
            self.ws.replay_candidate(receipt["sha256"])["state"], "verified"
        )

    def test_publishable_charts_are_strictly_bounded(self):
        def show(**args):
            return exhibit(
                **{
                    **dict(
                        kind="line",
                        title="chart",
                        description="test",
                        columns=[("name", "text"), ("return", "percent")],
                        rows=[["one", None], ["two", "0"]],
                    ),
                    **args,
                }
            )

        self.assertEqual(show()["rows"][0][1], "")
        for args in (
            dict(columns=[("txt", "text")]),
            dict(title="<script>"),
            dict(rows=[["one", 0.25]]),
            dict(rows=[["one", "1"]] * 121),
        ):
            with self.assertRaises(ValueError):
                show(**args)

    def test_runtime_graph_rejects_forward_edges_and_bad_configs(self):
        for sample in (
            idea(steps=[Step("trend", change, ["not-computed"])]),
            idea(
                steps=[Step("trend", change, ["asset.low"])],
                data={"asset": source(fields=("close",))},
            ),
            idea(evaluate=Evaluation("trend", folds=1)),
            idea(
                evaluate=Evaluation(
                    "trend", strategies=(strategy("s", {"missing": "1"}),)
                )
            ),
        ):
            with self.assertRaises(ValueError):
                self.ws.test(sample)

    def test_indicator_inventory_runs_over_exact_windows(self):
        raw = {
            k: [Decimal(x) for x in values]
            for k, values in {
                "a": [2, 3, 4, 5, 6],
                "b": [1, 2, 3, 4, 5],
                "c": [2, 2, 4, 4, 5],
            }.items()
        }
        for op, (arity, extra) in OPS.items():
            inputs = list(raw)[: arity or 2]
            params = ("1", "2") if op in ("linear", "clip") else ()
            period = (
                3
                if op in ("std", "zscore", "percentile", "correlation") or extra
                else 1
            )
            step = indicator("f", op, *inputs, period=period, parameters=params)
            values = _step(step, raw, 5)
            self.assertEqual(values[: step.lookback - 1], [None] * (step.lookback - 1))
            self.assertTrue(values[-1].is_finite())
            self.assertEqual(_step(step, raw, 4)[-1], values[-2])
        with self.assertRaises(ValueError):
            indicator("f", "read", "a")
        with self.assertRaises(ValueError):
            indicator("f", "clip", "a", parameters=("1", "1"))
        self.assertEqual(
            _step(indicator("r", "return", "a", period=2), raw, 5)[-1], Decimal("0.5")
        )

    def test_volume_momentum_prefix_and_flat_volume_ablation(self):
        bars = Query(self.ws.transport, source()).bars()
        self.assertEqual(build_momentum(bars)[:-1], build_momentum(bars[:-1]))
        flat = [dict(b, volume="17") for b in bars]
        control = build_momentum(flat, volume_weighted=False)
        weighted = build_momentum(flat)
        self.assertEqual(
            [next(iter(r["factors"].values())) for r in weighted],
            [next(iter(r["factors"].values())) for r in control],
        )


class SecondaryFields(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)
        seed(self.root, n=120)

        def partial(rows):
            for i, row in enumerate(rows):
                if i % 5:
                    row["amount_notional"] = row["close_px"] * row["volume_qty"]

        seed(
            self.root, n=120, domain="synthetic/peer", instrument="PEER", mutate=partial
        )
        self.base = idea(
            data={
                "asset": source(),
                "peer": source(domain="synthetic/peer", instrument="PEER"),
            },
            steps=[indicator("price", "last", "peer.close")],
            evaluate=Evaluation(
                "price",
                horizons=(1, 5),
                sparse=True,
                validation_start="2021-03-12",
                strategies=(strategy("same", {"price": "1"}),),
            ),
        )
        self.extra = replace(
            self.base,
            change="Also evaluate the optional amount",
            steps=[
                *self.base.steps,
                indicator("amount", "last", "peer.amount_notional"),
            ],
            evaluate=replace(
                self.base.evaluate,
                strategies=(
                    *self.base.evaluate.strategies,
                    strategy("additional", {"amount": "1"}),
                ),
            ),
        )

    def test_compare_uses_the_two_frozen_missing_policies(self):
        old = replace(self.extra, _legacy_joint_mask=True)
        first = self.ws.test(old)
        first.review(**DECISION)
        second = self.ws.test(old)
        self.assertNotIn("secondary_missing_change", second.metrics["paired"])
        second.review(**DECISION)
        third = self.ws.test(self.extra)
        pair = third.metrics["paired"]
        change = {"prior": "joint", "current": "field"}
        self.assertTrue(pair["available"])
        self.assertEqual(pair["secondary_missing_change"], change)
        self.assertEqual(len(pair["comparison"]), 5)
        price = pair["comparison"][3]["entries"]
        self.assertEqual(price["current_only"]["count"], 10)
        note = next(t for t in third.preview() if t["title"] == "同日配对复核")
        self.assertIn("次源缺值规则已变", note["description"])
        self.assertIn("整行", note["description"])
        self.assertIn("逐列", note["description"])
        third.review(**DECISION)
        fourth = self.ws.test(self.extra)
        self.assertNotIn("secondary_missing_change", fourth.metrics["paired"])
        self.assertNotIn("次源缺值规则已变", str(fourth.preview()))
        fourth.metrics["paired"].clear()
        manual = fourth.compare("same", "same", other=first)
        self.assertEqual(manual["secondary_missing_change"], change)
        self.assertEqual(manual["entries"], price)
        reverse = first.compare("same", "same", other=fourth)
        self.assertEqual(
            reverse["secondary_missing_change"], {"prior": "field", "current": "joint"}
        )
        self.assertNotIn(
            "secondary_missing_change", third.compare("same", "additional")
        )
        self.assertEqual(fourth.study.result(1).round, first.round)

    def test_single_column_or_unpaired_does_not_claim_a_rule_change(self):
        first = self.ws.test(replace(self.base, _legacy_joint_mask=True))
        first.review(**DECISION)
        second = self.ws.test(self.extra)
        self.assertNotIn("secondary_missing_change", second.metrics["paired"])
        self.assertNotIn("次源缺值规则已变", str(second.preview()))
        second.review(**DECISION)
        other = self.ws.test(
            replace(
                self.extra,
                _legacy_joint_mask=True,
                evaluate=replace(self.extra.evaluate, validation_start="2021-03-15"),
            )
        )
        self.assertFalse(other.metrics["paired"]["available"])
        self.assertNotIn("secondary_missing_change", other.metrics["paired"])
        self.assertNotIn("次源缺值规则已变", str(other.preview()))

    def test_scope_notice_retains_the_warning_when_custom_tables_fill_preview(self):
        def many(m, s):
            return [PrivateAppendices.block(i) for i in range(1, 26)]

        self.ws.test(replace(self.extra, _legacy_joint_mask=True)).review(**DECISION)
        r = self.ws.test(
            replace(self.extra, evaluate=replace(self.extra.evaluate, reports=(many,)))
        )
        self.assertEqual(r.metrics["presentation"]["failures"], [])
        self.assertEqual(len(r.round["exhibits"]), 24)
        self.assertNotIn("同日配对复核", [t["title"] for t in r.round["exhibits"]])
        notice = r.round["exhibits"][-1]
        self.assertEqual(notice["title"], "附表展示范围")
        self.assertIn("次源缺值规则已变", notice["description"])
        r.metrics["paired"].clear()
        self.assertEqual(r.attach(many)[-1]["description"], notice["description"])
        r.review(**DECISION)
        self.assertEqual(r.study.result().preview(), r.round["exhibits"])

    def test_long_skipped_labels_do_not_hide_the_standard_evidence(self):
        def many(prefix, legacy):
            rules = tuple(
                strategy(f"{prefix}{i:02}" + "甲" * 93, {"price": "1"})
                for i in range(20)
            )
            return replace(
                self.extra,
                _legacy_joint_mask=legacy,
                evaluate=replace(self.extra.evaluate, strategies=rules),
            )

        self.ws.test(many("a", True)).review(**DECISION)
        r = self.ws.test(many("b", False))
        self.assertEqual(r.metrics["presentation"]["failures"], [])
        skipped = r.metrics["paired"]["skipped"]
        self.assertEqual(len(skipped), 40)
        view = next(t for t in r.preview() if t["title"] == "同日配对复核")
        self.assertIn("次源缺值规则已变", view["description"])
        self.assertIn(skipped[0]["label"], view["description"])
        self.assertIn("skipped", view["description"])
        self.assertLessEqual(len(view["description"]), 4096)

    def test_shortened_paired_table_keeps_the_last_label_and_lookup_intact(self):
        from fertile_finance.runtime.unified import presentation

        for count, width in ((23, 79), (22, 86)):
            pair = dict(
                available=True,
                prior=2,
                secondary_missing_change=dict(prior="joint", current="field"),
                skipped=[
                    dict(label=f"{prefix}{i:02}" + "甲" * (width - 3), reason=reason)
                    for prefix, reason in (("a", "本轮新增"), ("b", "本轮移除"))
                    for i in range(count)
                ],
            )
            description = presentation.paired_description(pair)
            table = exhibit(
                title="同日配对复核",
                description=description,
                kind="table",
                columns=[(str(i), "text") for i in range(5)],
                rows=[["a" * 32] * 5] * (32 - count),
            )
            with (
                self.subTest(width=width),
                patch.object(
                    presentation, "VIEW_BYTES", 2048 + len(encode(table)) - 200
                ),
            ):
                views, stats = presentation.project([table], paired=pair)
                self.assertEqual(stats["trimmed"], 1)
                self.assertTrue(views[0]["description"].endswith(description))
                self.assertIn("次源缺值规则已变", description)
                self.assertNotIn("次源缺值规则已变", views[-1]["description"])

    def test_unrelated_column_does_not_change_signals_controls_or_labels(self):
        before = self.ws.test(self.base)
        before.review(**DECISION)
        after = self.ws.test(self.extra)
        self.assertEqual(after.round["data"], before.round["data"])
        self.assertEqual(after.series["daily"][:4], before.series["daily"])
        self.assertEqual(after.series["labels_5"], before.series["labels_5"])
        self.assertEqual(
            after.metrics["cost_sensitivity"][:4], before.metrics["cost_sensitivity"]
        )
        self.assertEqual(after.round["trials"][3]["funnel"]["funded"], 50)
        self.assertEqual(after.round["trials"][4]["funnel"]["funded"], 40)
        self.assertEqual(after.round["trials"][4]["missing_signals"], 10)
        paired = after.metrics["paired"]["comparison"][3]
        self.assertEqual(paired["entries"]["prior_only"]["count"], 0)
        coverage = after.metrics["coverage"]["peer"]
        self.assertEqual(coverage["observations"], 96)
        self.assertEqual(
            coverage["field_counts"], {"close": 120, "amount_notional": 96}
        )
        view = next(x for x in after.round["exhibits"] if x["title"] == "次源字段覆盖")
        self.assertIn(["peer", "amount_notional", "96", "120"], view["rows"])
        self.assertEqual(after.metrics["presentation"]["failures"], [])
        reopened = self.ws.study(self.extra.id).result(2)
        values = reopened.recompute(self.extra)
        assert before.intermediate is not None
        self.assertEqual(values["price"], before.intermediate["price"])
        self.assertEqual(
            [i for i, v in enumerate(values["amount"]) if v is None],
            list(range(0, 120, 5)),
        )
        reopened.review(**{**DECISION, "verdict": "retain"})
        self.ws.export_round(self.extra.id, 2)
        self.check_replay(2, "field")

    def check_replay(self, number, mode):
        proposal = self.ws.propose(
            self.extra.id,
            number,
            label="same",
            strategy_id="check",
            version="1",
            title="Check",
        )
        self.assertEqual(
            proposal["candidate"]["evaluation"].get("secondary_missing"), mode
        )
        receipt = self.ws.replay_candidate(proposal["sha256"])
        self.assertEqual(receipt["state"], "verified")
        candidate = proposal["candidate"]
        for alternative in ("unknown", "field" if mode is None else None):
            evaluation = dict(candidate["evaluation"])
            if alternative:
                evaluation["secondary_missing"] = alternative
            else:
                evaluation.pop("secondary_missing")
            changed = dict(candidate, evaluation=evaluation)
            key = digest(changed)
            store(self.root, f"compiled/{key}.json", changed)
            with self.subTest(alternative=alternative), self.assertRaises(ValueError):
                self.ws.replay_candidate(key)

    def test_partial_rows_respect_one_vintage_visibility_age_and_gaps(self):
        def event(t, visible, price, amount, status="bar"):
            return (
                t * SECOND,
                visible * SECOND,
                dict(
                    close_px=price,
                    amount_notional=amount,
                    gap_status=status,
                    recorded_ts_ns=visible * SECOND,
                ),
            )

        q = Mock(spec=Query)
        q.fields = ("close_px", "amount_notional")
        q.request = source(max_age_seconds=2)
        q._read.return_value = [
            event(1, 1, 10, 100),
            event(2, 3, 20, None),
            event(1, 4, 15, 150),  # A late, older revision cannot repair event 2.
            event(6, 6, 30, 300, "gap"),
            event(7, 8, None, 400),
        ]
        primary = [(i * SECOND, None, None) for i in range(1, 9)]
        fields = ("close", "amount_notional")
        values, coverage = _observations(q, fields, primary)
        self.assertEqual(values["close"], [10, 10, 20, 20, None, None, None, None])
        self.assertEqual(
            values["amount_notional"], [100, 100, None, None, None, None, None, 400]
        )
        self.assertEqual(coverage["observations"], 2)
        self.assertEqual(coverage["field_counts"], {"close": 4, "amount_notional": 3})
        old, previous = _observations(q, fields, primary, legacy=True)
        self.assertEqual(old["close"], [10, 10] + [None] * 6)
        self.assertNotIn("field_counts", previous)

    def test_legacy_pending_and_reviewed_rounds_keep_the_joint_mask(self):
        legacy = replace(self.extra, _legacy_joint_mask=True)
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=RuntimeError,
            ),
            self.assertRaises(RuntimeError),
        ):
            self.ws.test(legacy)
        seed(self.root, n=120, domain="synthetic/b", instrument="B")
        other = replace(
            self.extra,
            id="other",
            data={
                **self.extra.data,
                "asset": source(domain="synthetic/b", instrument="B"),
            },
        )
        with self.assertRaisesRegex(ValueError, "match the factor"):
            self.ws.panel({"a": self.extra, "b": other})
        self.assertEqual(len(self.ws.recoverable()), 1)
        self.assertEqual(self.ws.recoverable()[0]["state"], "execution")
        resumed = self.ws.test(self.extra)
        self.assertEqual(resumed.round["failure_count"], 1)
        self.assertEqual(resumed.round["trials"][3]["funnel"]["funded"], 40)
        resumed.review(**{**DECISION, "verdict": "retain"})
        values = resumed.study.result(1).recompute(self.extra)
        self.assertEqual(values, resumed.intermediate)
        self.assertEqual(len(values["price"]), 119)
        self.check_replay(1, None)
        fresh = self.ws.test(self.extra)
        self.assertEqual(fresh.round["trials"][3]["funnel"]["funded"], 50)
        self.assertNotEqual(fresh.round["scope"], resumed.round["scope"])

    def test_dense_graph_rejects_missing_required_cells_only(self):
        dense = replace(self.extra, evaluate=replace(self.base.evaluate, sparse=False))
        r = self.ws.test(dense)
        self.assertEqual(r.round["trials"][3]["funnel"]["funded"], 50)
        r.review(**DECISION)
        with self.assertRaisesRegex(ValueError, "interior missing"):
            self.ws.test(
                replace(self.extra, evaluate=replace(self.extra.evaluate, sparse=False))
            )


class PrivateAppendices(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=90)
        self.ws = Workspace(self.root)

    @staticmethod
    def block(n, width=2, kind="table"):
        return exhibit(
            title=f"u{n}x{width}",
            description="test",
            kind=kind,
            columns=[(str(j), "decimal") for j in range(width)],
            rows=[
                [Decimal(i) + Decimal(j) / 100 for j in range(width)] for i in range(n)
            ],
        )

    def run_with_reports(self, *reports):
        return self.ws.test(idea(evaluate=Evaluation("trend", reports=reports)))

    def test_21_rows_121_rows_and_wide_table_survive_reopen_export_and_review(self):
        r = self.run_with_reports(
            lambda m, s: [
                self.block(21),
                self.block(121, kind="line"),
                self.block(201, 26),
            ]
        )
        self.assertEqual(len(r.round["exhibits"][0]["rows"]), 21)
        chart = r.round["exhibits"][1]["rows"]
        self.assertEqual(len(chart), 120)
        self.assertEqual(chart[-1], ["120", "120.01"])
        self.assertEqual(len(r.round["exhibits"][2]["columns"]), 10)
        self.assertEqual(r.metrics["presentation"]["trimmed"], 2)
        state = r.study.status()
        assert state is not None
        self.assertEqual(state["state"], "review")
        reopened = Workspace(self.root).study("momentum").result()
        self.assertEqual(reopened.preview(), r.round["exhibits"])
        self.assertEqual(len(reopened.appendix(1)["rows"]), 121)
        page = reopened.appendix(2, offset=199, limit=2)
        self.assertEqual(len(page["columns"]), 26)
        self.assertEqual(page["rows"][-1][-1], "200.25")
        reopened.review(**DECISION)
        frozen = reopened.round
        with self.assertRaisesRegex(ValueError, "reviewed"):
            reopened.attach(lambda m, s: self.block(21))
        self.assertEqual(self.ws.study("momentum").rounds(), [frozen])
        self.assertLess(self.ws.export_round("momentum", 1)["bytes"], 3 * 1024**2)

    def test_rendering_failures_are_isolated_and_sanitized_after_commit(self):
        status = []

        def broken(m, s):
            status.append(self.ws.recoverable()[0]["state"])
            m.clear()
            s.clear()
            raise RuntimeError("private-error-path")

        r = self.run_with_reports(broken, lambda m, s: self.block(22))
        self.assertEqual(status, ["review"])
        self.assertEqual(r.round["failure_count"], 0)
        self.assertIn("labels", r.metrics)
        self.assertEqual(
            r.metrics["presentation"]["failures"], [{"source": "custom", "index": 0}]
        )
        self.assertNotIn("private-error-path", str(r.metrics) + str(r.round))
        old = r.round["digest"]
        self.assertEqual(len(r.render(lambda m, s: self.block(124))[0]["rows"]), 124)
        self.assertEqual(old, r.round["digest"])
        r.attach(lambda m, s: self.block(125))
        self.assertNotEqual(old, r.round["digest"])
        restored = r.study.result()
        self.assertEqual(r.metrics, restored.metrics)
        self.assertEqual(restored.series["appendices"][-1]["rows"][-1][0], "124")
        self.assertEqual(restored.preview(), r.round["exhibits"])

    def test_interrupted_renderer_cannot_undo_calculation(self):
        def interrupt(*_):
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            self.run_with_reports(interrupt)
        restored = Workspace(self.root).study("momentum").result()
        state = restored.study.status()
        assert state is not None
        self.assertEqual(state["state"], "review")
        restored.attach(lambda m, s: self.block(len(s["daily"][0])))
        self.assertTrue(restored.series["daily"])
        restored.review(**DECISION)
        self.assertFalse(self.ws.recoverable())

    def test_oversized_pages_and_count_preserve_private_tables(self):
        def render(m, s):
            return [
                exhibit(
                    title=f"table {j}",
                    description="large",
                    kind="table",
                    columns=[("label", "text")],
                    rows=[["x" * 510]] * 120,
                )
                for j in range(56)
            ]

        r = self.run_with_reports(render)
        self.assertLessEqual(len(r.round["exhibits"]), 24)
        self.assertGreater(r.metrics["presentation"]["omitted"], 0)
        self.assertLess(len(encode(self.ws.studies())), 3 * 1024**2)
        self.assertEqual(r.study.result().appendix(55)["title"], "table 55")
        r.review(**DECISION)
        self.assertLess(self.ws.export_round("momentum", 1)["bytes"], 3 * 1024**2)

    def test_bad_preview_does_not_remove_an_available_private_table(self):
        with patch(
            "fertile_finance.runtime.unified.presentation.project",
            side_effect=RuntimeError("private"),
        ):
            r = self.run_with_reports(lambda m, s: self.block(121))
        self.assertEqual(
            r.metrics["presentation"]["failures"], [{"source": "preview", "index": 0}]
        )
        self.assertEqual(r.study.result().appendix(0)["title"], "u121x2")
        self.assertEqual(len(r.preview()[0]["rows"]), 120)
        r.review(**DECISION)

    def test_large_first_object_creates_and_rechecks_private_storage(self):
        from fertile_finance.runtime.strategy_library import LibraryError
        from fertile_finance.runtime.unified import blobs

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        values = {"trial": ["first"] * 128}
        with patch.object(blobs, "BLOCK_BYTES", 128):
            key = blobs.save(root, values)
            self.assertEqual(blobs.read(root, key), values)
            (root / "objects").chmod(0o755)
            with self.assertRaises(LibraryError):
                blobs.save(root, values)
            with self.assertRaises(LibraryError):
                blobs.read(root, key)

    def test_large_block_manifest_detects_corruption_and_legacy_series_still_read(self):
        from fertile_finance.runtime.unified import blobs
        from fertile_finance.runtime.unified.ledger import _save_series

        root = self.root
        (root / "objects").mkdir(mode=0o700)
        first = _save_series(root, {"x": "test", "intermediate": "secret"})
        self.assertEqual(blobs.read(root, first), {"x": "test"})
        values = {"x": ["test-大" * 60] * 15}
        with patch.object(blobs, "BLOCK_BYTES", 128):
            key = _save_series(root, values)
        self.assertEqual(blobs.read(root, key), values)
        manifest = root / "objects" / (key + ".chunks")
        self.assertTrue(manifest.exists())
        manifest.write_bytes(manifest.read_bytes().replace(b'"size":', b'"size":1'))
        with self.assertRaises(Refused):
            blobs.read(root, key)


class ReadingEvidence(unittest.TestCase):
    def test_nine_and_thirty_two_trials_keep_full_private_paths_and_bounded_pages(self):
        from fertile_finance.runtime.strategy_lab import dispatch
        from fertile_finance.runtime.lab_files import digest, load, store
        from fertile_finance.runtime.unified.ledger import LIMIT
        from unified_fixture import catalog

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        catalog(root)
        seed(root, n=1532, display_allowed=True)
        ws = Workspace(root)
        book = dispatch(root, "catalog", {})
        for kind, field in [
            ("factor_definition", "factors"),
            ("strategy_template", "strategies"),
        ]:
            self.assertEqual(book[field][0]["object_ref"]["kind"], kind)
        remote = Path(self.enterContext(TemporaryDirectory())).resolve()
        second = Workspace(remote)
        second.mirror(
            ws.transport,
            [ws.source("synthetic/asset", "SYNTH")],
            require_cleaning=False,
        )

        def cli(folder, *args):
            import subprocess
            import sys

            from fertile_finance.runtime.lab_files import decode

            return decode(
                subprocess.check_output(
                    [
                        sys.executable,
                        "-B",
                        "-m",
                        "fertile_finance.runtime.unified",
                        "--root",
                        str(folder),
                        *args,
                    ]
                )
            )

        def handoff(delivery):
            body = load(root / "study-outbox" / delivery["name"])
            store(remote, f"study-inbox/{delivery['sha256']}.json", body)
            return body

        for count in (9, 32):
            identifier = f"comparison-{count}"
            e = Evaluation(
                "trend",
                strategies=tuple(
                    strategy(
                        f"rule-{j}", {"trend": "1"}, threshold=str(Decimal(j) / 1000)
                    )
                    for j in range(count - 3)
                ),
                costs=("5",),
                cost_bps="5",
            )
            request = idea(
                id=identifier,
                data={"asset": source(end="2025-04-01")},
                evaluate=e,
                plan_digests=("a" * 64,),
                transfer_requests=("b" * 64,),
            )
            r = ws.test(request)
            row = r.round
            self.assertEqual(row["plan_digests"], ["a" * 64])
            self.assertEqual(row["transfer_requests"], ["b" * 64])
            self.assertEqual(len(row["trials"]), count)
            self.assertTrue(r.metrics["presentation"]["condensed"])
            self.assertEqual(r.metrics["presentation"]["failures"], [])
            paths = Workspace(root).study(identifier).result().series["equity_curves"]
            sample = row["data"]
            for t, original in zip(row["trials"], paths, strict=True):
                run = t["result"]
                self.assertNotIn("equity_curve", run)
                self.assertGreater(len(t["curve"]), 120)
                self.assertIn("curve_digest", t)
                self.assertEqual(len(original), 1527)
                self.assertEqual(original[0]["total_return"], "0")
                self.assertEqual(original[0]["benchmark_return"], "0")
                self.assertEqual(original[0]["date"], sample["start"])
                self.assertEqual(original[-1]["date"], sample["end"])
                self.assertEqual(
                    original[-1]["total_return"], run["metrics"]["total_return"]
                )
                self.assertEqual(t["curve"][0], original[0])
                self.assertEqual(t["curve"][-1], original[-1])
                boundary = run["training_periods"] + 1
                self.assertEqual(original[boundary]["date"], run["validation_start"])
                self.assertLessEqual(len(t["curve"]), 1500)
                self.assertIn(original[boundary - 1], t["curve"])
                self.assertIn(original[boundary], t["curve"])
            report = next(
                v for v in row["exhibits"] if v["title"] == "策略净值曲线取样"
            )
            self.assertEqual(len(report["rows"]), count)
            self.assertEqual(int(report["rows"][0][1]), 1527)
            self.assertEqual(int(report["rows"][0][2]), len(row["trials"][0]["curve"]))
            self.assertEqual(r.equity(row["trials"][0]["label"]), paths[0])
            req = dict(study=identifier, number=1, digest=row["digest"], trial=0)
            with self.assertRaises(Refused):
                dispatch(root, "study-curve", req)
            r.review(**DECISION)
            delivery = ws.export_round(identifier, 1)
            self.assertLess(delivery["bytes"], LIMIT)
            handoff(delivery)
            second.receive_round(delivery["sha256"])
            req["digest"] = r.round["digest"]
            for field, value in (
                ("trial", -1),
                ("trial", False),
                ("number", 2),
                ("digest", "f" * 64),
                ("label", "anything"),
            ):
                with self.assertRaises(Refused):
                    dispatch(root, "study-curve", {**req, field: value})
            with self.assertRaises(FileNotFoundError):
                dispatch(remote, "study-curve", req)
            with patch(
                "fertile_finance.runtime.unified.blobs.read",
                side_effect=AssertionError("private series requested"),
            ):
                profile = dispatch(root, "study-curve", req)
            self.assertEqual(profile["schema"], "strategy-curve.v1")
            self.assertEqual(profile["original_points"], 1527)
            self.assertEqual(len(profile["curve"]), 1500)
            self.assertEqual(profile["curve_digest"], digest(profile["curve"]))
            self.assertEqual(r.equity(profile["label"], limit=1500), profile["curve"])
            export = ws.export_curve(identifier, 1, 0)
            self.assertLess(export["bytes"], LIMIT)
            self.assertEqual(cli(root, "export-curve", identifier, "1", "0"), export)
            self.assertEqual(handoff(export), profile)
            self.assertEqual(
                cli(remote, "receive-curve", "--approved-sha256", export["sha256"]),
                profile["curve_digest"],
            )
            self.assertEqual(
                second.receive_curve(export["sha256"]), profile["curve_digest"]
            )
            second.receive_curve(export["sha256"])
            self.assertEqual(dispatch(remote, "study-curve", req), profile)
            self.assertEqual(second.study(identifier).rounds(), [r.round])
            bad = dict(profile, trial=1)
            token = digest(bad)
            store(remote, f"study-inbox/{token}.json", bad)
            with self.assertRaises((ValueError, Refused)):
                second.receive_curve(token)
            damaged = load(root / "study-outbox" / export["name"])
            damaged["curve"][1]["total_return"] = "99"
            token = digest(damaged)
            store(remote, f"study-inbox/{token}.json", damaged)
            with self.assertRaises(Refused):
                second.receive_curve(token)
        page = dispatch(root, "studies", {})
        seen = set()
        while True:
            self.assertLessEqual(len(encode(page)), LIMIT)
            for study in page["studies"]:
                obj = study["object_ref"]
                self.assertEqual(obj["kind"], "study_run")
                self.assertEqual(
                    obj["digest"],
                    "sha256:" + digest(ws.study(study["id"])._ledger.header),
                )
                seen.add(study["id"])
            if not page["next_cursor"]:
                break
            page = dispatch(root, "studies", dict(cursor=page["next_cursor"]))
        self.assertEqual(seen, {"comparison-9", "comparison-32"})

    def test_direct_backtest_keeps_1500_points_with_full_validation_cut(self):
        from fertile_finance.runtime.strategy_lab import dispatch
        from unified_fixture import catalog

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        catalog(root)
        seed(root, n=1800)
        ws = Workspace(root)
        ws.bind(ws.source("synthetic/asset", "SYNTH"), strategies=["anchor"])
        book = dispatch(root, "catalog", {})
        result = dispatch(
            root,
            "backtest",
            dict(
                strategy_id="anchor",
                version="1",
                config=book["strategies"][0]["config"],
                scope=book["scope"],
            ),
        )
        curve = result["equity_curve"]
        self.assertEqual(len(curve), 1500)
        self.assertTrue(all("benchmark_return" not in p for p in curve))
        self.assertEqual(curve[0]["date"], book["dataset"]["start"])
        self.assertEqual(curve[-1]["date"], book["dataset"]["end"])
        self.assertIn(result["validation_start"], [p["date"] for p in curve])
        self.assertEqual(curve[-1]["total_return"], result["metrics"]["total_return"])

    def test_delivery_rejects_missing_split_wrong_final_or_count_and_unsafe_links(self):
        from fertile_finance.runtime.unified.exchange import validate
        from fertile_finance.runtime.lab_files import digest, load
        from copy import deepcopy

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(root, n=103)
        ws = Workspace(root)
        for bad in (("a" * 64, "a" * 64), ("invalid",), ("a" * 64 + "b",)):
            with self.assertRaises(ValueError):
                ws.test(idea(plan_digests=bad))
        for bad_text in (
            "查看 /workspace/data/private",
            "token=unsafe",
            "DU1234567",
            "eval('oops')",
        ):
            with self.assertRaises(ValueError):
                ws.test(idea(expected=bad_text))
        r = ws.test(idea(plan_digests=("c" * 64,)))
        r.review(**DECISION)
        delivery = ws.export_round("momentum", 1)
        payload = load(root / "study-outbox" / delivery["name"])
        for bad in ("missing_split", "wrong_total", "count", "int", "link", "future"):
            edited = deepcopy(payload)
            row = edited["round"]
            t = row["trials"][0]
            if bad == "missing_split":
                t["curve"] = [
                    p
                    for p in t["curve"]
                    if p["date"] != row["data"]["validation_start"]
                ]
                t["result"]["equity_curve"] = t["curve"]
            if bad == "wrong_total":
                t["result"]["metrics"]["total_return"] = "999"
            if bad == "count":
                t["horizon_groups"][0]["count"] += 1
            if bad == "int":
                t["curve"][0]["drawdown"] = 0
            if bad == "link":
                row["plan_digests"].append("bad")
            if bad == "future":
                t["curve"][-1]["date"] = "2099-01-01"
            row["digest"] = digest({k: v for k, v in row.items() if k != "digest"})
            with self.assertRaises(ValueError):
                validate(edited, ws.transport)


class HeldAndTargets(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=121)
        self.ws = Workspace(self.root)

    def test_held_strategy_stresses_and_walk_forward_use_actual_holding_periods(self):
        e = Evaluation(
            "trend",
            horizons=(7, 37, 100000),
            holding_bars=3,
            folds=2,
            strategies=(
                strategy("short", {"trend": "1"}, threshold="-1", holding_bars=2),
                strategy("long", {"trend": "1"}, threshold="-1", holding_bars=9),
            ),
            focus="short",
        )
        r = self.ws.test(idea(evaluate=e))
        self.assertEqual(r.metrics["presentation"]["failures"], [])
        self.assertEqual(r.metrics["horizons"]["100000"]["count"], 0)
        for i, h in ((2, 3), (3, 2), (4, 9)):
            t = r.round["trials"][i]
            n = t["funnel"]["periods"]
            self.assertEqual(t["holding_bars"], h)
            self.assertEqual(t["horizon_days"], 7)
            self.assertEqual(t["funnel"]["funded"], n // h)
            daily = r.series["daily"][i]
            self.assertEqual(sum(v["closed"] for v in daily), n // h)
            self.assertEqual(sum(v["held"] for v in daily), n // h * h)
            self.assertEqual(r.metrics["trade_stats"][i]["purged"], n % h)
            self.assertEqual(r.metrics["trade_stats"][i]["trades"], n // h)
            for fee in r.metrics["cost_sensitivity"][i]:
                self.assertEqual(fee["trades"], n // h)
                if fee["cost_bps"] == "5":
                    self.assertEqual(
                        fee["total_return"],
                        t["result"]["validation_metrics"]["total_return"],
                    )
            for fold in r.metrics["walk_forward"]:
                obs = sum(fold["start"] <= v["date"] <= fold["end"] for v in daily)
                self.assertEqual(fold["strategies"][i]["trades"], obs // h)
        r.review(**DECISION)
        self.ws.export_round("momentum", 1)

    def test_sparse_calendar_omits_missing_labels_and_keeps_true_first_and_last_days(
        self,
    ):
        def missing(h):
            c = h["asset"].close[-1]
            return None if c > 217 else c

        request = idea(
            steps=[Step("trend", missing, ["asset.close"])],
            evaluate=Evaluation("trend", sparse=True, horizons=(4, 37)),
        )
        r = self.ws.test(request)
        self.assertEqual(r.metrics["presentation"]["failures"], [])
        labels = r.series["labels_4"]
        daily = r.series["daily"][2]
        t = r.round["trials"][2]
        self.assertGreater(t["missing_signals"], 0)
        self.assertEqual(t["missing_signals"], sum(v["missing_signal"] for v in daily))
        self.assertTrue(all(not v["funded"] for v in daily if v["missing_signal"]))
        self.assertEqual(t["missing_labels"], len(daily) - 3 - len(labels))
        self.assertEqual(
            t["missing_labels"], r.metrics["horizons"]["4"]["missing_labels"]
        )
        self.assertEqual(
            [p["signal"] for p in labels],
            [v["signal_date"] for v in daily[:-3] if not v["missing_signal"]],
        )
        self.assertEqual(len(r.series["groups"]), len(daily))
        self.assertEqual(len(r.series["intraday"]), len(daily))
        r.review(**DECISION)
        self.ws.export_round("momentum", 1)

    def test_sparse_hac_uses_the_original_bar_positions_in_both_estimates(self):
        from statistics import mean

        def sparse(h):
            c = h["asset"].close[-1]
            return None if c > 217 else c

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(root, n=362)
        r = Workspace(root).test(
            idea(
                steps=[Step("trend", sparse, ["asset.close"])],
                evaluate=Evaluation("trend", sparse=True, horizons=(4,)),
            )
        )
        report = r.metrics["horizons"]["4"]
        times = {p["signal_date"]: i for i, p in enumerate(r.series["daily"][2])}
        returns = {
            times[p["signal"]]: Decimal(p["forward_return"])
            for p in r.series["labels_4"]
        }
        n = len(returns)
        self.assertGreater(max(returns) - min(returns) + 1, n)

        def norm(values, lag):
            variance = sum(
                (
                    a * b * (1 - Decimal(abs(i - j)) / (lag + 1))
                    for i, a in values.items()
                    for j, b in values.items()
                    if abs(i - j) <= lag
                ),
                Decimal(0),
            )
            return variance.sqrt()

        center = mean(returns.values())
        weighted = norm({i: v - center for i, v in returns.items()}, 3)
        self.assertAlmostEqual(
            Decimal(report["mean_return_t_hac"]), center * n / weighted, places=24
        )

        influence = {}
        for group, sign in ((1, -1), (5, 1)):
            keys = [
                times[p["signal"]] for p in r.series["labels_4"] if p["bucket"] == group
            ]
            level = mean(returns[i] for i in keys)
            influence.update({i: sign * (returns[i] - level) / len(keys) for i in keys})
        width = Decimal("1.96") * norm(influence, 5)
        spread = report["spread_interval"]
        self.assertEqual(spread["count"], n)
        self.assertAlmostEqual(
            Decimal(spread["high"]) - Decimal(spread["mean"]), width, places=24
        )

    def test_forward_targets_are_typed_local_diagnostics_and_never_trading_returns(
        self,
    ):
        def spread(bars):
            return max(v["high"] for v in bars) - min(v["low"] for v in bars)

        controls = None
        for target in ("volatility", "adverse_excursion", "drawdown", spread):
            e = Evaluation("trend", horizons=(7, 13), target=target)
            r = self.ws.test(idea(evaluate=e))
            self.assertEqual(r.metrics["presentation"]["failures"], [])
            self.assertEqual(
                r.metrics["target"], "custom" if callable(target) else target
            )
            self.assertEqual(
                r.metrics["target_horizons"]["7"]["count"],
                r.metrics["validation_periods"] - 6,
            )
            self.assertNotIn("risk", r.metrics["target_horizons"]["1"]["groups"][0])
            self.assertIn("target_value", r.series["target_labels_13"][0])
            self.assertNotIn("forward_return", r.series["target_labels_13"][0])
            self.assertNotEqual(
                r.metrics["target_horizons"]["7"]["ic"],
                r.metrics["horizons"]["7"]["ic"],
            )
            paths = r.series["daily"]
            if controls is not None:
                self.assertEqual(paths, controls)
            controls = paths
            r.review(**DECISION)
            self.ws.export_round("momentum", r.round["number"])
        with self.assertRaises(ValueError):
            self.ws.test(idea(evaluate=Evaluation("trend", target=lambda future: 0.2)))


class TrainingOnlySearch(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=181)
        self.ws = Workspace(self.root)

    def test_bayesian_proposals_and_selection_cannot_use_the_validation_suffix(self):
        from fertile_finance.runtime.unified import Search
        from fertile_finance.runtime.lab_files import digest
        from test_unified_workflow import DECISION as retained

        def opposite(rows):
            for row in rows[90:]:
                row["close_px"] = row["open_px"] - 4
                row["low_px"] = row["close_px"] - 1

        seed(self.root, n=181, version="2", mutate=opposite)
        opt = Search(
            space={
                "threshold": ("-1", "0", "0.005"),
                "holding_bars": (2, 4, 8),
                "stop_loss": ("0", "0.02"),
                "weights.trend": ("1", "-1"),
            },
            budget=16,
            seed=177,
            objective="total_return",
        )

        def run(n):
            e = Evaluation(
                "trend",
                search=opt,
                validation_start="2021-04-01",
                folds=2,
                strategies=(
                    strategy("reference", {"trend": "-1"}),
                    strategy("focus", {"trend": "1"}),
                ),
                focus="focus",
            )
            return self.ws.test(
                idea(
                    id=f"case-{n}",
                    data={"asset": source(version=str(n))},
                    steps=[indicator("trend", "return", "asset.close", period=5)],
                    evaluate=e,
                )
            )

        original = run(1)
        other = run(2)
        first = original.metrics["search"]
        trials = original.series["search"]
        self.assertEqual(len(trials), 16)
        self.assertEqual(len({digest(t["parameters"]) for t in trials}), 16)
        self.assertEqual(first["evidence"], digest(trials))
        self.assertEqual(trials, other.series["search"])
        self.assertIn("bayes", [t["phase"] for t in trials])
        self.assertEqual(first["training_through"], "2021-03-31")
        self.assertEqual(first["validation_start"], "2021-04-01")
        self.assertNotEqual(
            first["validation_metrics"], other.metrics["search"]["validation_metrics"]
        )
        chosen = first["selected"]
        self.assertEqual(chosen, other.metrics["search"]["selected"])
        eligible = [Decimal(t["score"]) for t in trials if t["score"] is not None]
        self.assertEqual(Decimal(chosen["score"]), max(eligible))
        params = chosen["parameters"]
        result = original.round["trials"][4]
        self.assertEqual(result["holding_bars"], params["holding_bars"])
        self.assertEqual(
            result["result"]["config"]["weights"], [params["weights.trend"]]
        )
        self.assertEqual(
            first["validation_metrics"], result["result"]["validation_metrics"]
        )
        self.assertNotIn("validation", str(trials))
        self.assertEqual(original.metrics["presentation"]["failures"], [])
        self.assertTrue(
            any(t["title"] == "训练搜索轨迹" for t in original.round["exhibits"])
        )
        self.assertEqual(self.ws.study("case-1").result().series["search"], trials)
        original.review(**retained)
        self.ws.export_round("case-1", 1)
        proposal = self.ws.propose(
            "case-1",
            1,
            label="focus",
            strategy_id="chosen",
            version="1",
            title="Frozen selection",
        )
        self.assertEqual(proposal["candidate"]["schema"], "research-replay.v1")
        self.assertNotIn("search", proposal["candidate"]["evaluation"])
        self.assertEqual(
            self.ws.replay_candidate(proposal["sha256"])["validation_metrics"],
            first["validation_metrics"],
        )

    def test_objective_and_constraints_are_explicit_and_grid_is_exact(self):
        from fertile_finance.runtime.unified import Search

        def custom(m):
            return m["total_return"] - 2 * m["max_drawdown"]

        opt = Search(
            space={"threshold": ("0", "0.1"), "holding_bars": (1, 3, 7)},
            method="grid",
            budget=12,
            objective=custom,
        )
        result = self.ws.test(idea(evaluate=Evaluation("trend", search=opt)))
        info = result.metrics["search"]
        self.assertEqual(info["attempts"], 6)
        self.assertEqual(info["space_size"], "6")
        self.assertIn("local", info["objective"])
        self.assertEqual(
            info["selected"]["number"],
            max(
                (v for v in result.series["search"] if v["score"] is not None),
                key=lambda v: Decimal(v["score"]),
            )["number"],
        )
        self.assertTrue(all(t["phase"] == "grid" for t in result.series["search"]))
        self.assertNotIn("def custom", str(result.round))
        rejected = replace(
            opt, method="random", objective="p95_drawdown", min_trades=1000
        )
        empty = self.ws.test(
            idea(id="none", evaluate=Evaluation("trend", search=rejected))
        )
        self.assertEqual(empty.metrics["search"]["direction"], "min")
        self.assertEqual(empty.metrics["search"]["state"], "no_eligible")
        self.assertIsNone(empty.metrics["search"]["selected"])
        self.assertTrue(
            all(v["status"] == "insufficient_trades" for v in empty.series["search"])
        )
        self.assertEqual(empty.round["trials"][3]["holding_bars"], 1)
        self.assertEqual(empty.metrics["presentation"]["failures"], [])

    def test_new_evidence_changes_bayes_but_not_random_proposals(self):
        from fertile_finance.domain.discrete_search import search

        def attempts(method, direction):
            spec = dict(
                method=method,
                direction=direction,
                space={"x": list(range(6)), "y": list(range(6))},
                seed=9,
                budget=12,
            )
            records, _, _ = search(
                spec, lambda p: dict(score=str(p["x"] * 10 + p["y"]))
            )
            return [v["parameters"] for v in records]

        self.assertEqual(attempts("random", "max"), attempts("random", "min"))
        self.assertNotEqual(attempts("bayes", "max"), attempts("bayes", "min"))
        self.assertEqual(attempts("bayes", "min"), attempts("bayes", "min"))

    def test_invalid_search_levels_budget_and_cost_cherry_picking_rejected(self):
        from fertile_finance.runtime.unified import Search

        valid = Search(space={"percent": ("0.5", "1")})
        for item in [
            replace(valid, seed=False),
            replace(valid, budget=0),
            replace(valid, budget=1025),
            replace(valid, method="adaptive"),
            replace(valid, objective="test"),
            replace(valid, space={"holding_bars": (False, 1)}),
            replace(valid, space={"cost_bps": ("0", "2")}),
            replace(valid, space={"threshold": ("0", "0.0")}),
            replace(valid, space={"percent": (0.5, "1")}),
            replace(valid, space={"weights.bad": ("0",)}),
            replace(valid, space={"gates.trend": ("1",)}),
        ]:
            with self.subTest(item=item), self.assertRaises(ValueError):
                self.ws.test(idea(evaluate=Evaluation("trend", search=item)))
        bad = replace(valid, objective=lambda m: 0.2)
        with self.assertRaises(ValueError):
            self.ws.test(idea(evaluate=Evaluation("trend", search=bad)))


class FactorSelection(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=181)
        self.ws = Workspace(self.root)

    def selection(self, ident="fitted", version="1", **options):
        from fertile_finance.runtime.unified import Search, expression

        e = Evaluation(
            "value",
            validation_start="2021-04-01",
            factor_search=Search(
                space={
                    "period.trend": (2, 7, 13),
                    "parameter.value.0": ("0.1", "1", "5"),
                    "horizon": (2, 7, 13),
                },
                method="bayes",
                budget=16,
                seed=29,
                objective="rank_ic",
                min_pairs=30,
            ),
            strategies=(strategy("test", {"value": "1"}, holding_bars=3),),
            search=Search(
                space={"threshold": ("-0.2", "0"), "holding_bars": (2, 7)},
                method="grid",
                objective="total_return",
            ),
        )
        return idea(
            id=ident,
            data={"asset": source(version=version)},
            steps=[
                indicator("trend", "return", "asset.close", period=5),
                indicator("risk", "drawdown", "asset.close", period=6),
                expression("value", ("sub", "trend", ("mul", "risk", "0.5"))),
            ],
            evaluate=replace(e, **options),
        )

    def test_common_prefix_purges_longest_horizon_and_only_scores_the_frozen_winner(
        self,
    ):
        from fertile_finance.runtime.lab_files import digest
        from test_unified_workflow import DECISION as retained

        def opposite(rows):
            for row in rows[90:]:
                row["close_px"] = row["open_px"] - 4
                row["low_px"] = row["close_px"] - 1

        seed(self.root, n=181, version="2", mutate=opposite)
        request = self.selection()
        first = self.ws.test(request)
        second = self.ws.test(self.selection("opposite", "2"))
        s = first.metrics["factor_search"]
        self.assertEqual(s["target"], "return")
        self.assertEqual(s["common_start"], "2021-01-14")
        self.assertEqual(s["training_through"], "2021-03-31")
        self.assertEqual(s["validation_start"], "2021-04-01")
        self.assertEqual(s["last_signal"], "2021-03-18")
        self.assertEqual(s["common_pairs"], 64)
        self.assertEqual(s["attempts"], 16)
        rows = first.series["factor_search"]
        self.assertEqual(s["evidence"], digest(rows))
        self.assertIn("bayes", [v["phase"] for v in rows])
        self.assertTrue(all(v["count"] == 64 for v in rows))
        self.assertEqual(rows, second.series["factor_search"])
        self.assertEqual(first.series["search"], second.series["search"])
        self.assertEqual(s["selected"], second.metrics["factor_search"]["selected"])
        self.assertNotEqual(
            s["validation"], second.metrics["factor_search"]["validation"]
        )
        chosen = s["selected"]
        self.assertEqual(chosen["score"], chosen["rank_ic"])
        self.assertEqual(
            Decimal(chosen["score"]), max(Decimal(v["score"]) for v in rows)
        )
        h = str(chosen["parameters"]["horizon"])
        self.assertEqual(list(first.metrics["horizons"]), [h])
        self.assertEqual(
            first.metrics["horizons"][h]["rank_ic"], s["validation"]["score"]
        )
        self.assertEqual(len(first.series["labels_" + h]), 92 - int(h))
        self.assertEqual(
            [k for k in first.series if k.startswith("labels_")], ["labels_" + h]
        )
        self.assertEqual(
            first.series["rolling_ic"][0][0], first.series["labels_" + h][59]["exit"]
        )
        self.assertEqual(first.metrics["presentation"]["failures"], [])
        self.assertTrue(
            any(v["title"] == "冻结因子参数" for v in first.round["exhibits"])
        )
        again = self.ws.study(request.id).result()
        self.assertEqual(again.recompute(request), first.intermediate)
        first.review(**retained)
        self.ws.export_round(request.id, 1)
        replay = self.ws.propose(
            request.id,
            1,
            label="test",
            strategy_id="winner",
            version="1",
            title="Frozen candidate",
        )
        payload = replay["candidate"]
        self.assertEqual(payload["trial"]["alignment_start"], s["common_start"])
        self.assertNotIn("factor_search", payload["evaluation"])
        self.assertNotIn("search", payload["evaluation"])
        self.assertEqual(
            payload["steps"][0]["recipe"]["period"],
            chosen["parameters"]["period.trend"],
        )
        self.assertEqual(
            payload["steps"][2]["recipe"]["tree"][2][2],
            chosen["parameters"]["parameter.value.0"],
        )
        receipt = self.ws.replay_candidate(replay["sha256"])
        self.assertEqual(
            receipt["validation_metrics"], first.metrics["search"]["validation_metrics"]
        )

    def test_no_eligible_never_calls_the_validation_graph_or_simulator(self):
        from fertile_finance.runtime.unified import Search
        from test_unified_workflow import DECISION as retained

        request = self.selection(
            factor_search=Search({"horizon": (5, 12)}, min_pairs=200)
        )
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=AssertionError(),
            ),
            patch(
                "fertile_finance.runtime.unified.workspace.simulate",
                side_effect=AssertionError(),
            ),
        ):
            result = self.ws.test(request)
        self.assertEqual(result.round["trials"], [])
        self.assertEqual(result.metrics["factor_search"]["state"], "no_eligible")
        self.assertNotIn("validation", result.metrics["factor_search"])
        self.assertNotIn("search", result.metrics)
        self.assertEqual(result.metrics["presentation"]["failures"], [])
        self.assertTrue(
            all(
                v["status"] == "insufficient_pairs"
                for v in result.series["factor_search"]
            )
        )
        with self.assertRaisesRegex(ValueError, "no frozen factor"):
            result.recompute(request)
        result.review(**retained)
        self.ws.export_round(request.id, 1)

    def test_custom_score_and_frozen_volatility_are_independent_of_return_control(self):
        from fertile_finance.runtime.unified import Search
        from test_unified_workflow import DECISION as retained

        def error(pairs):
            return sum(abs(x - y) for x, y in pairs) / len(pairs)

        params = Search(
            {"lookback.trend": (3, 8, 12), "horizon": (2, 7, 13)},
            objective=error,
            direction="min",
            method="grid",
        )
        request = idea(
            evaluate=Evaluation("trend", factor_search=params, target="volatility")
        )
        result = self.ws.test(request)
        s = result.metrics["factor_search"]
        self.assertEqual(s["target"], "volatility")
        self.assertIn("local", s["objective"])
        self.assertEqual(
            s["selected"]["score"],
            min((v["score"] for v in result.series["factor_search"]), key=Decimal),
        )
        h = str(s["horizon"])
        self.assertEqual(list(result.metrics["target_horizons"]), [h])
        self.assertEqual(
            result.metrics["target_horizons"][h]["ic"], s["validation"]["ic"]
        )
        self.assertNotEqual(result.metrics["horizons"][h]["ic"], s["validation"]["ic"])
        self.assertEqual(result.metrics["presentation"]["failures"], [])
        result.review(**retained)
        with self.assertRaisesRegex(ValueError, "custom functions"):
            self.ws.propose(
                request.id,
                1,
                label=result.round["trials"][0]["label"],
                strategy_id="local",
                version="1",
                title="Only local",
            )

    def test_dimensions_must_affect_the_same_declared_factor(self):
        from fertile_finance.runtime.unified import Search

        for space in (
            {"target": ("volatility", "return")},
            {"horizon": (False, 5)},
            {"period.unknown": (3,)},
            {"parameter.value.1": ("0.5",)},
            {"period.value": (7,)},
            {"lookback.trend": (3,)},
            {"period.trend": (2, 2)},
            {"holding_bars": (3,)},
        ):
            with self.subTest(space=space), self.assertRaises(ValueError):
                self.ws.test(self.selection(factor_search=Search(space)))
        self.assertEqual(self.ws.recoverable(), [])


class CrossSectionPanel(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)

    def instrument(self, name, level, n=181, offset=0):
        def varied(rows):
            for i, row in enumerate(rows):
                row["low_px"] -= Decimal(level) / 10
                row["close_px"] = (
                    row["open_px"] + Decimal((i * 7 + level * 3) % 19 - 9) / 10
                )

        domain = "synthetic/" + name
        seed(
            self.root,
            n=n,
            domain=domain,
            instrument=name.upper(),
            mutate=varied,
            offset=offset,
        )
        return idea(
            id="panel-" + name,
            data={"asset": source(domain=domain, instrument=name.upper())},
            steps=[indicator("trend", "return", "asset.close", period=5)],
            evaluate=Evaluation(
                "trend",
                horizons=(2, 7),
                target="adverse_excursion",
                validation_start="2021-04-01",
            ),
        )

    def test_exact_validation_windows_with_counts_and_reopen(self):
        a, b, c = (
            self.instrument("a", 1),
            self.instrument("b", 2),
            self.instrument("c", 3, n=160),
        )
        panel = self.ws.panel({"a": a, "b": b, "c": c})
        summary = panel["metrics"]
        self.assertEqual(summary["target"], "adverse_excursion")
        self.assertEqual(list(summary["horizons"]), ["2", "7"])
        h = summary["horizons"]["7"]
        self.assertEqual(h["matched"], 64)
        self.assertEqual(h["coverage"]["a"], dict(available=85, unmatched=21))
        self.assertEqual(h["coverage"]["c"], dict(available=64, unmatched=0))
        self.assertGreater(h["ic_count"], 0)
        self.assertIsNotNone(h["mean_rank_ic"])
        self.assertEqual(len(panel["series"]["7"]), 64)
        row = panel["series"]["7"][0]
        self.assertEqual(row["signal"], "2021-03-31")
        self.assertEqual(row["exit"], "2021-04-07")
        originals = panel["results"]
        for alias, r in originals.items():
            before = r.series["target_labels_7"][0]
            self.assertEqual(
                row["values"][alias],
                dict(value=before["value"], target=before["target_value"]),
            )
        originals["a"].series["target_labels_7"][0]["target_value"] = "9"
        again = self.ws.panel(originals)
        self.assertEqual(again["metrics"], summary)
        self.assertEqual(again["series"], panel["series"])
        pair = self.ws.panel({k: v for k, v in originals.items() if k != "c"})
        self.assertEqual(pair["metrics"]["horizons"]["7"]["matched"], 85)
        self.assertIsNone(pair["metrics"]["horizons"]["7"]["mean_rank_ic"])
        self.assertTrue(all(row["ic"] is None for row in pair["series"]["2"]))
        self.assertTrue(all(len(v.study.rounds()) == 1 for v in originals.values()))

    def test_same_day_different_close_cannot_be_compared(self):
        a, b = self.instrument("a", 1), self.instrument("b", 2, offset=-1)
        panel = self.ws.panel({"a": a, "b": b})
        h = panel["metrics"]["horizons"]["7"]
        self.assertEqual(h["matched"], 0)
        self.assertEqual(h["coverage"]["a"]["unmatched"], 85)
        self.assertEqual(h["state"], "no_common_window")
        self.assertIsNone(h["mean_ic"])
        self.assertEqual(panel["series"]["7"], [])

    def test_mixed_targets_and_duplicate_instruments_are_rejected_before_scoring(self):
        a, b = self.instrument("a", 1), self.instrument("b", 2)
        for request in (
            {"a": a},
            {"a": a, "b": replace(a, id="clone")},
            {"a": a, "b": replace(b, id=a.id)},
            {
                "a": a,
                "b": replace(b, evaluate=replace(b.evaluate, target="volatility")),
            },
            {"a": a, "b": replace(b, evaluate=replace(b.evaluate, horizons=(1, 7)))},
        ):
            with self.assertRaises(ValueError):
                self.ws.panel(request)
        self.assertEqual(self.ws.recoverable(), [])

    def test_ties_are_averaged_without_resolving_by_future_outcome(self):
        from fertile_finance.domain.research_diagnostics import cross_section

        readings = [
            dict(value="1", target="3"),
            dict(value="1", target="1"),
            dict(value="2", target="0"),
        ]
        self.assertEqual(cross_section(readings), cross_section(reversed(readings)))
        self.assertEqual(cross_section(readings)["high_minus_low"], "-2")
        self.assertIsNone(cross_section(readings[:2])["high_minus_low"])


class ValidationOverlap(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=132)
        self.ws = Workspace(self.root)
        self.request = idea(
            steps=[indicator("trend", "last", "asset.close")],
            evaluate=Evaluation(
                "trend", horizons=(1, 7), sparse=True, validation_start="2021-04-01"
            ),
        )

    def trial(self, start="2021-04-01", *, primary=None, **kwargs):
        evaluation = replace(self.request.evaluate, validation_start=start)
        if primary is not None:
            kwargs["data"] = {"asset": primary}
        kwargs.setdefault("evaluate", evaluation)
        result = self.ws.test(
            replace(self.request, change="Inspect calendar reuse", **kwargs)
        )
        result.review(**DECISION)
        return result

    def test_shifted_windows_union_deduplicates_rounds_and_keeps_pairing_strict(self):
        first = self.trial()
        self.assertEqual(first.validation_overlap()["status"], "no_history")
        second = self.trial()
        third = self.trial()
        shifted = self.trial("2021-04-08")
        with self.assertRaises(ValueError):
            shifted.compare("每日入场对照", "每日入场对照", other=first)
        # Do not trust mutable in-memory paths or load every prior appendix.
        shifted.series.clear()
        shifted.metrics.clear()
        ledger = shifted.study._ledger
        with (
            patch.object(ledger, "series", wraps=ledger.series) as reads,
            patch.object(ledger, "appendices", side_effect=AssertionError),
            patch.object(Query, "sessions", side_effect=AssertionError),
        ):
            check = shifted.validation_overlap(others=[second, third, third])
        self.assertEqual(reads.call_count, 4)
        self.assertEqual(check["status"], "checked")
        self.assertEqual(check["checked"], 3)
        for item, total, unique, seen in (
            (check["sessions"], 126, 42, 35),
            (check["horizons"]["7"], 108, 36, 29),
        ):
            self.assertEqual(
                (item["prior_total"], item["prior_unique"]), (total, unique)
            )
            self.assertEqual(
                (item["current"], item["seen"], item["unseen"]), (seen, seen, 0)
            )
        extended = self.trial("2021-03-25").validation_overlap()
        self.assertEqual(extended["sessions"]["unseen"], 7)
        self.assertEqual(extended["horizons"]["7"]["unseen"], 7)
        disjoint = self.trial(
            "2021-02-05", primary=source(end="2021-03-01")
        ).validation_overlap()
        self.assertEqual(disjoint["sessions"]["seen"], 0)
        self.assertEqual(disjoint["sessions"]["unseen"], 25)
        self.assertEqual(disjoint["horizons"]["7"]["unseen"], 19)

    def test_explicit_earlier_results_only_and_no_missing_horizon_assumption(self):
        prior = self.trial(
            id="prior", evaluate=replace(self.request.evaluate, horizons=(1,))
        )
        public = self.trial(id="other-clock", primary=source(clock="public"))
        seed(self.root, n=132, version="2")
        other = self.trial(id="other-release", primary=source(version="2"))
        current = self.trial()
        self.assertIsNone(current.validation_overlap()["sessions"]["unseen"])
        good = current.validation_overlap(others=(prior, prior))
        self.assertEqual((good["checked"], good["sessions"]["seen"]), (1, 42))
        missing = good["horizons"]["7"]
        self.assertEqual(missing["excluded"], {"no_horizon": 1})
        self.assertIsNone(missing["seen"])
        self.assertIsNone(missing["unseen"])
        rejected = current.validation_overlap(others=[public, other, current])
        self.assertEqual(
            rejected["excluded"],
            {"different_clock": 1, "different_source": 1, "not_earlier": 1},
        )
        self.assertIsNone(rejected["sessions"]["seen"])
        self.assertIsNone(rejected["sessions"]["unseen"])
        self.assertEqual(
            prior.validation_overlap(others=[current])["status"], "unavailable"
        )
        partial = current.validation_overlap(others=[prior, public])
        self.assertEqual(partial["status"], "partial")
        self.assertEqual(partial["sessions"]["seen"], 42)
        self.assertIsNone(partial["sessions"]["unseen"])

    def test_missing_scores_and_no_funded_trades_do_not_create_unseen_dates(self):
        def partial(rows):
            for row in rows[:89]:
                row["amount_notional"] = row["close_px"] * row["volume_qty"]

        seed(
            self.root, n=132, domain="synthetic/peer", instrument="PEER", mutate=partial
        )
        sparse = self.trial(
            data={
                "asset": source(),
                "peer": source(domain="synthetic/peer", instrument="PEER"),
            },
            steps=[indicator("trend", "last", "peer.amount_notional")],
        )
        self.assertEqual(sparse.metrics["trade_stats"][0]["trades"], 0)
        h = sparse.validation_overlap()["horizons"]["7"]
        self.assertEqual((h["current"], h["scored"], h["missing"]), (36, 0, 36))
        check = self.trial().validation_overlap()
        self.assertEqual(check["sessions"]["seen"], 42)
        self.assertEqual(check["horizons"]["7"]["seen"], 36)
        self.assertEqual(check["horizons"]["7"]["scored"], 36)

    def test_partial_old_paths_and_expired_grants_do_not_prove_zero_overlap(self):
        older = self.trial()
        current = self.trial("2021-04-08")
        ledger = current.study._ledger
        original = ledger.series
        key = older.study._ledger.retained(1)[1]

        def legacy(blob):
            series = original(blob)
            if blob == key:
                series.pop("labels_7")
            return series

        with patch.object(ledger, "series", side_effect=legacy):
            check = current.validation_overlap()
        self.assertEqual(check["sessions"]["seen"], 35)
        self.assertEqual(check["horizons"]["7"]["excluded"], {"incomplete_horizon": 1})
        self.assertIsNone(check["horizons"]["7"]["unseen"])

        def missing(blob):
            series = original(blob)
            if blob == key:
                del series["daily"][0][0]["signal_date"]
            return series

        with patch.object(ledger, "series", side_effect=missing):
            check = current.validation_overlap()
        self.assertEqual(check["excluded"], {"incomplete_path": 1})
        self.assertIsNone(check["sessions"]["seen"])
        with patch.object(ledger, "series", side_effect=OSError("private location")):
            check = current.validation_overlap()
        self.assertEqual(check["reason"], "unverifiable")
        self.assertNotIn("private location", str(check))
        with patch(
            "fertile_finance.runtime.unified.data.time.time_ns", return_value=2**62
        ):
            check = current.validation_overlap()
            self.assertEqual(check["status"], "unavailable")
            self.assertEqual(check["reason"], "permission_denied")
            self.assertIsNone(check["sessions"])
            self.assertEqual(current.fold_capacity()["reason"], "permission_denied")

    def test_received_round_has_no_local_path(self):
        from fertile_finance.runtime.lab_files import load

        local = self.trial()
        remote = Path(self.enterContext(TemporaryDirectory())).resolve()
        reader = Workspace(remote)
        reader.mirror(
            self.ws.transport,
            [self.ws.source("synthetic/asset", "SYNTH")],
            require_cleaning=False,
        )
        transfer = self.ws.export_round(local.study.id, 1)
        body = load(self.root / "study-outbox" / transfer["name"])
        store(remote, f"study-inbox/{transfer['sha256']}.json", body)
        reader.receive_round(transfer["sha256"])
        copy = reader.study(local.study.id).result()
        self.assertEqual(copy.validation_overlap()["reason"], "received")
        self.assertEqual(copy.fold_capacity()["reason"], "received")
        self.assertEqual(
            local.validation_overlap(others=[copy])["excluded"],
            {"different_workspace": 1},
        )

    def test_fold_capacity_distinguishes_boundary_from_ordinary_zero_trades(self):
        evaluation = replace(
            self.request.evaluate,
            folds=3,
            strategies=(
                strategy("long", {"trend": "1"}, threshold="-1", holding_bars=15),
                strategy("fits", {"trend": "1"}, threshold="-1", holding_bars=14),
                strategy("quiet", {"trend": "-1"}, threshold="999", holding_bars=3),
            ),
        )
        current = self.trial(evaluate=evaluation)
        self.assertEqual(current.metrics["trade_stats"][3]["trades"], 2)
        current.metrics["walk_forward"].clear()
        current.round["trials"][3]["holding_bars"] = 1
        folds = current.fold_capacity()
        self.assertEqual(folds["status"], "checked")
        self.assertEqual([f["periods"] for f in folds["folds"]], [14, 14, 14])
        for f in folds["folds"]:
            long, fits, quiet = f["strategies"][-3:]
            self.assertEqual(
                (
                    long["holding_bars"],
                    long["possible_starts"],
                    long["trades"],
                    long["fits"],
                ),
                (15, 0, 0, False),
            )
            self.assertEqual((fits["possible_starts"], fits["fits"]), (1, True))
            self.assertEqual(
                (quiet["possible_starts"], quiet["trades"], quiet["fits"]),
                (12, 0, True),
            )
        simple = self.trial()
        with patch.object(simple.study._ledger, "series", side_effect=AssertionError):
            self.assertEqual(simple.fold_capacity()["reason"], "no_folds")

    def test_same_day_intraday_windows_and_pending_review(self):
        from fertile_finance.runtime.unified.data import MINUTE
        from unified_fixture import START

        def intraday(rows):
            for i, row in enumerate(rows, 1):
                stamp = START + i * MINUTE
                row.update(
                    exchange_ts_ns=stamp,
                    first_available_ts_ns=stamp,
                    recorded_ts_ns=stamp,
                    calendar="UTC",
                )

        seed(self.root, n=90, frequency="1m", mutate=intraday, version="2")
        data = {"asset": source(frequency="1m", version="2")}
        e = replace(
            self.request.evaluate, validation_start="2021-01-01T01:00:00Z", folds=2
        )
        self.trial(data=data, evaluate=e)
        next_eval = replace(e, validation_start="2021-01-01T01:08:00Z")
        pending = self.ws.test(
            replace(
                self.request,
                data=data,
                evaluate=next_eval,
                change="Move by eight minutes",
            )
        )
        check = pending.validation_overlap()
        self.assertEqual(check["sessions"]["seen"], 23)
        self.assertEqual(check["horizons"]["7"]["seen"], 17)
        self.assertEqual(
            [f["periods"] for f in pending.fold_capacity()["folds"]], [11, 12]
        )
        stale = pending.study.result()
        pending.review(**DECISION)
        self.assertEqual(stale.validation_overlap()["reason"], "changed_round")

    def test_unmatured_or_inconsistent_labels_cannot_establish_unseen_windows(self):
        old = self.trial("2021-05-08")
        self.assertEqual(
            old.validation_overlap()["horizons"]["7"]["reason"], "no_maturity"
        )
        current = self.trial()
        check = current.validation_overlap()
        self.assertEqual(check["horizons"]["7"]["excluded"], {"no_maturity": 1})
        self.assertEqual(check["sessions"]["seen"], 5)
        self.assertIsNone(check["horizons"]["7"]["seen"])
        ledger = current.study._ledger
        original = ledger.series

        def mismatch(blob):
            series = original(blob)
            if series["labels_7"]:
                series["labels_7"][0]["exit"] = series["labels_7"][0]["signal"]
            return series

        with patch.object(ledger, "series", side_effect=mismatch):
            check = current.validation_overlap()
        self.assertEqual(check["horizons"]["7"]["reason"], "incomplete_horizon")


class SignalGaps(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)
        seed(self.root, n=132)

    def request(self, *, gaps=(), mutate=None, **clock):
        def prepare(rows):
            for i, row in enumerate(rows):
                if i not in gaps:
                    row["amount_notional"] = row["close_px"] * row["volume_qty"]
            if mutate:
                mutate(rows)

        seed(
            self.root, n=132, domain="synthetic/peer", instrument="PEER", mutate=prepare
        )
        return idea(
            data={
                "asset": source(),
                "peer": source(domain="synthetic/peer", instrument="PEER", **clock),
            },
            steps=[
                indicator("price", "last", "peer.close"),
                indicator("amount", "return", "peer.amount_notional", period=1),
            ],
            evaluate=Evaluation(
                "price",
                horizons=(1, 7),
                validation_start="2021-04-01",
                sparse=True,
                strategies=(
                    strategy("sparse", {"amount": "1"}, threshold="-1", holding_bars=4),
                    strategy("quiet", {"price": "1"}, gates={"price": "1000"}),
                ),
            ),
        )

    def test_original_signal_clock_not_settlement_or_last_n_values(self):
        request = self.request(gaps=range(0, 132, 5))
        result = self.ws.test(request)
        path = result.series["daily"][3]
        values = result.recompute()["amount"]
        by_date = dict(zip(result.series["dates"], values, strict=True))
        flags = [p["missing_signal"] for p in path]
        self.assertEqual(flags, [by_date[p["signal_date"]] is None for p in path])
        wrong = [by_date[p["date"]] is None for p in path]
        self.assertEqual(wrong, [v is None for v in values[-42:]])
        self.assertEqual((sum(flags), sum(wrong)), (17, 18))
        self.assertEqual(sum(a and not b for a, b in zip(wrong, flags, strict=True)), 9)
        self.assertEqual(sum(b and not a for a, b in zip(wrong, flags, strict=True)), 8)
        self.assertTrue(any(p["held"] and p["missing_signal"] for p in path))
        self.assertEqual(result.metrics["trade_stats"][4]["trades"], 0)
        self.assertTrue(all(p["score"] is None for p in result.series["daily"][4]))
        self.assertEqual(
            result.signal_gaps("sparse"),
            dict(
                status="checked",
                label="sparse",
                checked=42,
                usable=25,
                missing=17,
                current_missing=9,
                lookback_missing=8,
                both_missing=0,
                warmup=0,
                unexplained=0,
            ),
        )
        for label in result.metrics["labels"][:3] + ["quiet"]:
            self.assertEqual(result.signal_gaps(label)["usable"], 42)
        result.review(**DECISION)
        historical = self.ws.test(replace(request, _legacy_joint_mask=True))
        self.assertEqual(historical.signal_gaps("quiet")["current_missing"], 9)
        self.assertEqual(historical.signal_gaps("sparse")["missing"], 17)

    def test_union_of_cascaded_windows_shared_branches_and_multiple_factors(self):
        holes = {88, 89, 94, 96, 103, 117, 120}
        request = self.request(gaps=holes)
        steps = [
            *request.steps,
            indicator("rolling", "mean", "amount", period=3),
            indicator("slow", "change", "rolling", period=1),
        ]
        mixed = strategy("mix", {"slow": "1", "amount": "1", "price": "1"})
        request = replace(
            request,
            steps=steps,
            evaluate=replace(request.evaluate, strategies=(mixed,)),
        )
        result = self.ws.test(request)
        path = result.series["daily"][-1]
        # A two-point change of a three-point mean of two-point returns
        # depends on five source dates. A shared factor cannot add a sixth.
        cases = [
            (i in holes, any(j in holes for j in range(i - 4, i)))
            for i in range(89, 131)
        ]
        self.assertEqual(
            [p["missing_signal"] for p in path], [a or b for a, b in cases]
        )
        check = result.signal_gaps("mix")
        self.assertEqual(check["both_missing"], cases.count((True, True)))
        self.assertEqual(check["current_missing"], cases.count((True, False)))
        self.assertEqual(check["lookback_missing"], cases.count((False, True)))
        self.assertEqual(check["usable"], cases.count((False, False)))
        self.assertEqual(check["unexplained"], 0)

    def test_insufficient_history_is_distinct_from_an_unavailable_source(self):
        request = self.request()
        request = replace(
            request,
            steps=[
                *request.steps,
                indicator("slow", "mean", "price", period=12),
                indicator("slope", "change", "slow", period=4),
            ],
            evaluate=replace(
                request.evaluate,
                validation_start="2021-01-11",
                strategies=(strategy("cold", {"slope": "1"}),),
            ),
        )
        counts = self.prevalidation(request, "cold", "slope", "2021-01-20")
        self.assertEqual(counts["warmup"], 6)
        self.assertEqual(counts["current_missing"] + counts["lookback_missing"], 0)

    def prevalidation(self, request, label, factor, start):
        from fertile_finance.runtime.unified import declarations
        from fertile_finance.runtime.unified.validation import _causes

        # Such periods cannot be forced into a scored fold. The engine
        # requires a complete training vector before validation.
        with self.assertRaisesRegex(ValueError, "no complete factor vector"):
            self.ws.test(request)
        ready = replace(
            request,
            id="ready",
            evaluate=replace(request.evaluate, validation_start=start),
        )
        result = self.ws.test(ready)
        self.assertEqual(result.signal_gaps(label)["missing"], 0)
        restored, prepared, rows, _ = result._rebuild(
            declarations.read(result.study, 1, False), result.series["dates"]
        )
        missing = {row["date"] for row in rows[9:] if row["factors"][factor] is None}
        self.assertTrue(missing)
        counts = _causes(restored.steps, (factor,), prepared, missing)
        self.assertEqual(sum(counts.values()), len(missing))
        return counts

    def test_late_record_expiry_gap_and_null_obey_the_frozen_visibility_clock(self):
        def revise(rows):
            rows[91]["recorded_ts_ns"] += SECOND
            rows[101]["gap_status"] = "missing"

        request = self.request(gaps={110}, mutate=revise, max_age_seconds=30)
        recorded = self.ws.test(request)
        self.assertEqual(recorded.signal_gaps("sparse")["current_missing"], 3)
        self.assertEqual(recorded.signal_gaps("sparse")["lookback_missing"], 3)
        self.assertEqual(recorded.signal_gaps("quiet")["missing"], 2)
        for name, overrides in (
            ("public", dict(clock="public")),
            ("older", dict(max_age_seconds=86400)),
        ):
            data = dict(request.data, peer=replace(request.data["peer"], **overrides))
            # The still visible previous value can cover a late receipt. A
            # selected null or an explicit gap cannot be silently backfilled.
            result = self.ws.test(replace(request, id=name, data=data))
            self.assertEqual(result.signal_gaps("sparse")["missing"], 4)
            self.assertEqual(result.signal_gaps("quiet")["missing"], 1)

    def test_unavailable_forecast_is_not_misreported_as_a_missing_source(self):
        from test_unified_forecasts import ARGS

        model = self.ws.test_neural(self.ws.plan_neural(source(), **ARGS).key)
        model.review(**DECISION)
        output = self.ws.forecast("forecast", 1, "volatility", name="network")
        request = idea(
            steps=[indicator("price", "last", "asset.close"), output],
            evaluate=Evaluation(
                "price",
                sparse=True,
                validation_start="2021-04-01",
                strategies=(strategy("model", {"network": "1"}),),
            ),
        )
        with patch(
            "fertile_finance.domain.hosted_neural.train", side_effect=AssertionError
        ):
            counts = self.prevalidation(request, "model", "network", "2021-05-07")
        self.assertGreater(counts["unexplained"], 0)
        self.assertEqual(sum(counts.values()), counts["unexplained"])

    def test_visible_correction_is_used_but_a_late_old_revision_cannot_erase_a_newer_row(
        self,
    ):
        def vintages(rows):
            for index, delay in ((105, 2 * 86400), (95, 0)):
                original = rows[index]
                ts = original["exchange_ts_ns"] - 10 * SECOND
                original.update(
                    exchange_ts_ns=ts, first_available_ts_ns=ts, recorded_ts_ns=ts
                )
                rows.insert(
                    index + 1,
                    dict(
                        original,
                        amount_notional=None,
                        first_available_ts_ns=ts + SECOND,
                        recorded_ts_ns=ts + (1 + delay) * SECOND,
                    ),
                )

        request = self.request(mutate=vintages)
        result = self.ws.test(request)
        check = result.signal_gaps("sparse")
        self.assertEqual((check["current_missing"], check["lookback_missing"]), (1, 1))
        self.assertEqual(result.signal_gaps("quiet")["missing"], 0)
        data = dict(request.data, peer=replace(request.data["peer"], clock="public"))
        early = self.ws.test(replace(request, id="first", data=data))
        self.assertEqual(early.signal_gaps("sparse")["missing"], 4)

    def test_use_selected_steps_without_research_or_running_reports(self):
        from fertile_finance.runtime.unified import Search

        def report(*_args):
            return []

        request = self.request(gaps={94, 101})
        e = replace(
            request.evaluate,
            factor="amount",
            reports=(report,),
            factor_search=Search(
                space={"period.amount": (3, 4)}, method="grid", budget=2
            ),
        )
        result = self.ws.test(replace(request, evaluate=e))
        chosen = result.metrics["factor_search"]["selected"]["parameters"][
            "period.amount"
        ]
        with (
            patch(
                "fertile_finance.runtime.unified.factor_search.choose",
                side_effect=AssertionError,
            ),
            patch(
                "fertile_finance.runtime.unified.workspace.simulate",
                side_effect=AssertionError,
            ),
            patch(
                "fertile_finance.runtime.unified.presentation.render",
                side_effect=AssertionError,
            ),
        ):
            check = result.signal_gaps("sparse")
        self.assertEqual(check["lookback_missing"], chosen * 2)
        self.assertEqual(check["current_missing"], 2)
        self.assertEqual(
            check["missing"], result.metrics["trade_stats"][3]["missing_signals"]
        )

    def test_verified_local_evidence_only_and_fail_closed_on_flag_or_clock_mismatch(
        self,
    ):
        result = self.ws.test(self.request(gaps={94}))
        label = "sparse"
        result.series.clear()
        result.metrics.clear()
        result.intermediate = None
        self.assertEqual(result.signal_gaps(label)["missing"], 2)
        self.assertIsNone(result.intermediate)
        self.assertEqual(
            result.signal_gaps("unknown"),
            {"status": "unavailable", "reason": "unknown_label"},
        )
        ledger = result.study._ledger
        original = ledger.series
        for mode in ("flag", "swapped", "clock", "missing_path"):

            def corrupt(key):
                series = original(key)
                path = series["daily"][3]
                if mode == "flag":
                    del path[0]["missing_signal"]
                elif mode == "swapped":
                    path[0]["missing_signal"], path[5]["missing_signal"] = True, False
                elif mode == "clock":
                    path[0]["signal_date"] = path[0]["date"]
                else:
                    del series["daily"]
                return series

            with (
                self.subTest(mode=mode),
                patch.object(ledger, "series", side_effect=corrupt),
            ):
                reason = {
                    "clock": "incomplete_path",
                    "missing_path": "missing_path",
                }.get(mode, "signal_mismatch")
                self.assertEqual(
                    result.signal_gaps(label), dict(status="unavailable", reason=reason)
                )
        with patch(
            "fertile_finance.runtime.unified.data.time.time_ns", return_value=2**62
        ):
            self.assertEqual(
                result.signal_gaps(label),
                dict(status="unavailable", reason="permission_denied"),
            )
        with patch.object(ledger, "series", side_effect=OSError("private material")):
            self.assertEqual(
                result.signal_gaps(label),
                dict(status="unavailable", reason="unverifiable"),
            )
        stale = result.study.result(1)
        result.review(**DECISION)
        self.assertEqual(stale.signal_gaps(label)["reason"], "changed_round")

    def test_received_copy_and_local_step_are_not_recomputed(self):
        from fertile_finance.runtime.lab_files import load

        result = self.ws.test(idea())
        with patch(
            "fertile_finance.runtime.unified.ideas._step", side_effect=AssertionError
        ):
            self.assertEqual(
                result.signal_gaps("每日入场对照")["reason"], "local_function"
            )
        result.review(**DECISION)
        remote = Path(self.enterContext(TemporaryDirectory())).resolve()
        reader = Workspace(remote)
        reader.mirror(
            self.ws.transport,
            [self.ws.source("synthetic/asset", "SYNTH")],
            require_cleaning=False,
        )
        delivery = self.ws.export_round(result.study.id, 1)
        body = load(self.root / "study-outbox" / delivery["name"])
        store(remote, f"study-inbox/{delivery['sha256']}.json", body)
        reader.receive_round(delivery["sha256"])
        received = reader.study(result.study.id).result(1)
        self.assertEqual(
            received.signal_gaps("每日入场对照"),
            dict(status="unavailable", reason="received"),
        )

    def test_intraday_clock_and_boundary_slots_are_preserved(self):
        from fertile_finance.runtime.unified.data import MINUTE
        from unified_fixture import START

        def minutes(rows):
            for i, row in enumerate(rows, 1):
                stamp = START + i * MINUTE
                row.update(
                    exchange_ts_ns=stamp,
                    first_available_ts_ns=stamp,
                    recorded_ts_ns=stamp,
                    calendar="UTC",
                )

        def delayed(rows):
            minutes(rows)
            for i in (89, 130):
                rows[i]["recorded_ts_ns"] += SECOND

        seed(self.root, n=132, frequency="1m", version="2", mutate=minutes)
        seed(
            self.root,
            n=132,
            frequency="1m",
            domain="synthetic/peer",
            instrument="PEER",
            mutate=delayed,
        )
        request = idea(
            data={
                "asset": source(frequency="1m", version="2"),
                "peer": source(
                    domain="synthetic/peer",
                    instrument="PEER",
                    frequency="1m",
                    max_age_seconds=0,
                ),
            },
            steps=[
                indicator("price", "last", "asset.close"),
                indicator("momentum", "return", "peer.close"),
            ],
            evaluate=Evaluation(
                "price",
                sparse=True,
                validation_start="2021-01-01T01:31:00Z",
                strategies=(strategy("clock", {"momentum": "1"}),),
            ),
        )
        check = self.ws.test(request).signal_gaps("clock")
        self.assertEqual((check["checked"], check["missing"]), (42, 3))
        self.assertEqual((check["current_missing"], check["lookback_missing"]), (2, 1))

    def test_observations_have_no_trading_signals_to_verify(self):
        request = self.request()
        result = self.ws.test(
            replace(request, evaluate=Evaluation("price", observations=True))
        )
        self.assertEqual(
            result.signal_gaps("quiet"),
            dict(status="unavailable", reason="observations_only"),
        )
