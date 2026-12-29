"""End-to-end fixtures use real local CPU execution and no external accounts."""

from contextlib import closing, redirect_stderr, redirect_stdout
from io import StringIO
from dataclasses import replace
from decimal import Decimal, localcontext
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from neural_sim_demo import fixture
from test_sdk_decision_clock import NOW, seed
from fertile_finance.core.object_ref import CatalogIndex, ObjectRef
from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_v4 import (
    MatrixResultManifestV4,
    RESULT_SCHEMA_V4,
    build_synthetic_v4_pair,
)
from fertile_finance.domain import hosted_neural as nn
from fertile_finance.runtime.research import neural_sim as simulation
from fertile_finance.runtime.research.plan_views import (
    approved_result,
    publish_matrix_result,
    publish_sdk_result,
    publish_plan_reviews,
    revoke_matrix_result,
    revoke_plan_reviews,
)
from fertile_finance.runtime.research.review_study import main as review_study
from fertile_finance.runtime.research.study_observations import observations
from fertile_finance.runtime.research.study_reviews import DISPOSITIONS


def sdk_run(root):
    sdk, _ = seed(root, "101")
    plan = sdk.template("factor_mining")["data"]["plan"]
    # The grid has four candidates. Eight is the budget, never the sample size.
    plan["search_space"]["trials"] = 8
    issued = sdk.submit(plan, mode="publish", now_ts=NOW)
    run = sdk.execute_plan(plan["request_id"], now_ts=NOW + 1)
    assert issued["ok"] and run["ok"]
    return issued["data"]["digest"], run["data"]["study_run_ref"]["digest"][7:]


def sdk_approval(root, keys, *, reviewed=False, at=NOW + 10):
    plan, report = keys
    request, result = publish_sdk_result(
        root,
        root,
        plan,
        expected_result_digest=report,
        approved_at=at,
        verdict="simulation",
    )
    if reviewed:
        publish_plan_reviews(
            root,
            request,
            result,
            dispositions={
                ref: status
                for ref, status in zip(result.emitted_refs, sorted(DISPOSITIONS))
            },
            reviewed_at=at + 1,
        )
    return request, result


def sdk_chain(workspace):
    """Real four-stage execution. Correlation blocks are never scored trials."""
    from test_dl_combo_and_agent_sdk import (
        ResearchAgentSDK,
        TestResearchAgentSDKAndFourTaskTwoStudyReuse,
    )

    holder = TestResearchAgentSDKAndFourTaskTwoStudyReuse()
    holder._seed_workspace_dev_and_holdout(
        workspace, workspace.parent / "isolated-holdout", dev_bars=72
    )
    sdk = ResearchAgentSDK(workspace, agent_role="controller")
    now = 1_735_689_600
    for i, task in enumerate(
        (
            "factor_mining",
            "factor_correlation",
            "deep_learning_factor",
            "factor_combination_search",
        )
    ):
        rid = f"req-real-{i}"
        response = (
            sdk.template(task, research_id="study-synthetic", request_id=rid)
            if not i
            else sdk.reuse(
                "study-synthetic",
                next_task_type=task,
                research_id="study-synthetic",
                request_id=rid,
            )
        )
        plan = response["data"]["plan"]
        if task == "deep_learning_factor":
            plan["search_space"]["param_grid"] = {
                "epochs": ["10"],
                "hidden_dim": ["12"],
                "learning_rate": ["0.015"],
                "sequence_length": ["3"],
                "weight_decay": ["0.001"],
            }
            plan["search_space"]["trials"] = 3
        if task == "factor_combination_search":
            plan["constraints"].update(max_single_weight="0.70", max_turnover="1.50")
        begin = sdk.submit(plan, mode="publish", now_ts=now)
        assert begin["ok"]
        res = sdk.execute_plan(rid, now_ts=now)
        assert res["ok"]
        key = begin["data"]["digest"]
        report = res["data"]["study_run_ref"]["digest"][7:]
        if task == "factor_correlation":
            assert not (
                workspace / "objects/runs" / key / "observations.v1.json"
            ).exists()
            continue
        publish_sdk_result(
            workspace,
            workspace,
            key,
            expected_result_digest=report,
            approved_at=now + 1,
            verdict="simulation",
        )


def dense(root):
    request, result, inputs = build_synthetic_v4_pair("factor_mining")
    grid = (
        ("window", tuple(str(i) for i in range(64))),
        ("period", tuple(str(i) for i in range(64))),
    )
    request = replace(
        request,
        search_space=replace(
            request.search_space, trials=4096, batch_size=64, param_grid=grid
        ),
    )
    result = replace(result, request_digest=request.key)
    catalog = CatalogIndex(
        [
            *inputs.values(),
            *(
                replace(next(iter(inputs.values())), ref=ref)
                for ref in result.emitted_refs
            ),
        ]
    )
    (root / "object-catalog.v1.json").write_bytes(encode(catalog.to_manifest_dict()))
    report = digest(encode(result.to_dict()))
    # Existing pre-Drive, signed historical summary. The production API has
    # no operation to create this database or to submit a plan.
    directory = root / "research-v2"
    directory.mkdir(mode=0o700)
    db_path = directory / "requests.sqlite"
    with closing(sqlite3.connect(db_path)) as db, db:
        db.executescript(
            (Path(__file__).parents[1] / "sql/research-requests.sql").read_text()
        )
        db.execute(
            "INSERT INTO requests VALUES(?,?,?,?,?)",
            (
                request.key,
                request.research_id,
                request.version,
                request.canonical_json,
                NOW,
            ),
        )
        progress = dict(
            revision=0,
            synced_at=NOW,
            status="complete",
            reason="none",
            accepted=list(range(1, 4097)),
            pending=[],
            attempts=4096,
            failures=0,
            duplicates=0,
            conflicts=0,
            sessions=[],
            permission="generated",
            report=report,
            verdict="simulation",
            resource_trend="unknown",
            coverage="unknown",
            paper="unknown",
            matrix_finding=result.to_dict(),
        )
        db.execute(
            "INSERT INTO summaries VALUES(?,?,?)",
            (request.key, 0, encode(progress).decode("ascii")),
        )
    db_path.chmod(0o600)
    trials = [
        dict(
            trial_index=i + 1,
            score=f"0.{415 * 10**31 - (4095 - i):035d}",
            parameters={"period": str(i // 64), "window": str(i % 64)},
        )
        for i in range(4096)
    ]
    with localcontext() as ctx:
        ctx.prec = 3
        publish_matrix_result(
            root,
            request,
            result,
            catalog=catalog,
            expected_result_digest=report,
            approved_at=NOW + 15,
            verdict="simulation",
            trials=trials,
        )
    return request, result, trials


def neural_approval(root, *, allowed=True):
    # The publisher creates nested folders. Make its local study root
    # private before that happens, even with a process umask of 0022.
    root.mkdir(mode=0o700)
    plan, manifest, closes = fixture(root, display_allowed=allowed)
    simulation.approve(root, plan, confirm_local_simulation=True)
    runtime = simulation._LocalDispatcher(root, simulation._program(root, plan))
    runtime.projection_root = root
    try:
        runtime.check()
        outcome = runtime.dispatch_plan(plan)
        runtime.check()
        model = simulation.read_model(runtime, plan, outcome)
        report = outcome.result_manifest
        assert report is not None and report.training is not None
        key = report.training["model_sha256"]
        # Independently verify the complete emitted object against the input
        # panel. A dispatch-report by itself cannot approve a study result.
        nn.validate(model, expected_sha256=key, closes=closes)
        assert (
            len(outcome.shard_receipts) == 2
            and report.training["validation_huber_loss"]
            == model["metrics"]["validation_huber_loss"]
        )
    finally:
        runtime.session_ledger.close()
    candidate = root / "trial-evidence" / f"{plan.key}.json"
    if not allowed:
        assert not candidate.exists()
        return
    model_ref = ObjectRef(
        "model_artifact", "synthetic/neural-output", 1, "sha256:" + key
    )
    output = replace(
        manifest.envelope,
        ref=model_ref,
        dependencies=(manifest.envelope.ref,),
        review_state="candidate",
        storage_relpath=None,
    )
    catalog = CatalogIndex([manifest.envelope, output])
    (root / "object-catalog.v1.json").write_bytes(encode(catalog.to_manifest_dict()))
    result = MatrixResultManifestV4(
        schema=RESULT_SCHEMA_V4,
        task_type=plan.task_type,
        request_digest=plan.key,
        completed_shards=report.completed_shards,
        total_shards=outcome.total_shards,
        verification_mode=plan.matrix_mode.verification_policy.mode,
        verification_passed=True,
        max_abs_error="0",
        max_rel_error="0",
        primary_metric_name=plan.objective.primary_metric,
        primary_metric_value=model["metrics"]["validation_huber_loss"],
        net_return=None,
        rank_ic=None,
        turnover=None,
        emitted_refs=(model_ref,),
        allocated_tier=report.allocated_tier,
        estimated_vram_mb=0,
        peak_vram_mb=0,
        wall_seconds=report.wall_seconds,
        compute_units_charged=report.compute_units_charged,
        degradation_reason=report.degradation_reason,
        execution_verification="cpu_exact",
    )
    publish_matrix_result(
        root,
        plan,
        result,
        catalog=catalog,
        expected_result_digest=digest(encode(result.to_dict())),
        approved_at=int(time.time()),
        verdict="simulation",
        controller_views_root=root,
    )
    return plan, result, catalog


class DisplayReviews(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))

    def test_operator_uses_existing_objects_and_can_withdraw_immediately(self):
        root = self.root
        plan, result = sdk_run(root)
        queue = root / "queue/plans_queue.v1.json"
        original = queue.read_bytes()
        args = ["--research-root", str(root), "--plan", plan, "--result", result]
        approve = [
            "approve-sdk-display",
            "--workspace",
            str(root),
            "--verdict",
            "simulation",
        ]
        with patch(
            "fertile_finance.runtime.research.review_study.time.time_ns",
            return_value=(NOW + 10) * 10**9,
        ):
            log = StringIO()
            with redirect_stdout(log), redirect_stderr(log):
                with self.assertRaises(SystemExit):
                    review_study([*args[:-1], "0" * 64, *approve])
                with self.assertRaises(SystemExit):
                    review_study([*args, "withdraw-review"])
                review_study(args + approve)
                _, manifest = approved_result(root, plan, result)
                ref, other = manifest.emitted_refs[:2]
                first = ["--decision", ref.canonical_uri, "pending_review"]
                second = ["--decision", other.canonical_uri, "rejected_counterexample"]
                for invalid in (
                    [*first, *first],
                    [*first[:-1], "adopted"],
                    [
                        "--decision",
                        replace(ref, digest="sha256:" + "a" * 64).canonical_uri,
                        "pending_review",
                    ],
                ):
                    with self.assertRaises(SystemExit):
                        review_study([*args, "record-review", *invalid])
                review_study([*args, "record-review", *first, *second])
                pointer = root / "plan-reviews" / (plan + ".json")

                def review():
                    key = decode(pointer.read_bytes())["entry_sha256"]
                    return decode(
                        (root / "plan-reviews-records" / (key + ".json")).read_bytes()
                    )

                self.assertEqual(len(review()["dispositions"]), 2)
                review_study([*args, "withdraw-review"])
                self.assertTrue(review()["revoked"])
                self.assertEqual(approved_result(root, plan, result)[1], manifest)
                review_study([*args, "withdraw-display"])
                with self.assertRaises(ValueError):
                    approved_result(root, plan, result)
                with self.assertRaises(SystemExit):
                    review_study([*args, "record-review", *first])
            self.assertNotIn(str(root), log.getvalue())
            self.assertNotIn(ref.id, log.getvalue())
            self.assertEqual(original, queue.read_bytes())

    def test_sdk_review_binds_all_four_fields_and_revokes_independently(self):
        root = self.root
        key, report = sdk_run(root)
        raw = (root / "queue/plans_queue.v1.json").read_bytes()
        with self.assertRaises(ValueError):
            approved_result(root, key, report)
        with self.assertRaises(ValueError):
            sdk_approval(root, (key, "a" * 64))
        with self.assertRaises(ValueError):
            sdk_approval(root, (key, report), at=NOW)
        req, result = sdk_approval(root, (key, report))
        self.assertEqual(approved_result(root, key, report), (req, result))
        self.assertFalse((root / "plan-reviews").exists())
        item = result.emitted_refs[0]
        for ref, status in (
            (replace(item, digest="sha256:" + "a" * 64), "pending_review"),
            (item, "trade"),
            (replace(item, version=2), "pending_review"),
        ):
            with self.assertRaises(ValueError):
                publish_plan_reviews(
                    root, req, result, dispositions={ref: status}, reviewed_at=NOW + 11
                )
        pointer = publish_plan_reviews(
            root,
            req,
            result,
            dispositions={item: "pending_review"},
            reviewed_at=NOW + 11,
        )
        old = decode(pointer.read_bytes())["entry_sha256"]
        with self.assertRaises(ValueError):
            publish_plan_reviews(
                root,
                req,
                replace(result, wall_seconds=result.wall_seconds + 1),
                dispositions={item: "adopted_to_validation"},
                reviewed_at=NOW + 12,
            )
        with self.assertRaises(ValueError):
            revoke_plan_reviews(root, req, result, reviewed_at=NOW + 10)
        revoke_plan_reviews(root, req, result, reviewed_at=NOW + 12)
        current = decode(pointer.read_bytes())["entry_sha256"]
        row = decode((root / "plan-reviews-records" / f"{current}.json").read_bytes())
        self.assertTrue(row["revoked"])
        self.assertEqual(row["previous_sha256"], old)
        self.assertEqual(approved_result(root, key, report), (req, result))
        revoke_matrix_result(root, req, result, reviewed_at=NOW + 13)
        with self.assertRaises(ValueError):
            approved_result(root, key, report)
        self.assertEqual(raw, (root / "queue/plans_queue.v1.json").read_bytes())

    def test_changed_sdk_trial_or_hidden_dependency_cannot_be_approved(self):
        root = self.root
        keys = sdk_run(root)
        path = root / "objects/runs" / keys[0] / "trials.json"
        raw = path.read_bytes()
        rows = decode(raw)
        rows[0]["primary_value"] = "0.99"
        path.write_bytes(encode(rows))
        with self.assertRaises(ValueError):
            sdk_approval(root, keys)
        path.write_bytes(raw)
        cat_path = root / "catalog/object_catalog.v1.json"
        cat = CatalogIndex.from_manifest_dict(decode(cat_path.read_bytes()))
        restricted = CatalogIndex(
            replace(env, license=replace(env.license, display_allowed=False))
            if env.ref.kind == "dataset_bars"
            else env
            for env in cat.all_envelopes()
        )
        cat_path.write_bytes(encode(restricted.to_manifest_dict()))
        with self.assertRaises(ValueError):
            sdk_approval(root, keys)
        self.assertFalse((root / "plan-findings").exists())

    def test_exact_4096_trials_and_degenerate_distribution(self):
        req, result, rows = dense(self.root)
        sha = digest(encode(result.to_dict()))
        out = observations(req, sha, trials=rows)
        self.assertEqual(len(out["top_trials"]), 16)
        self.assertEqual(out["top_trials"][0]["trial_index"], 4096)
        self.assertEqual(out["top_trials"][1]["score"], rows[-2]["score"])
        self.assertEqual(len(out["trial_score_histogram"]), 32)
        self.assertEqual(sum(r["count"] for r in out["trial_score_histogram"]), 4096)
        fixed = observations(
            req, sha, trials=[dict(row, score="0.0001") for row in reversed(rows[:4])]
        )
        self.assertEqual(len(fixed["trial_score_histogram"]), 32)
        self.assertEqual(
            [b["count"] for b in fixed["trial_score_histogram"]], [4] + [0] * 31
        )
        for scores in (["0", "0." + "0" * 79 + "1"], ["1"], ["-1"]):
            out = observations(
                req, sha, trials=[dict(r, score=v) for r, v in zip(rows, scores)]
            )
            bins = out["trial_score_histogram"]
            self.assertEqual(len(bins), 32)
            self.assertEqual(sum(b["count"] for b in bins), len(scores))
            self.assertEqual(sum(b["count"] > 0 for b in bins), len(set(scores)))
            self.assertTrue(
                all(-1 <= Decimal(b["lower"]) < Decimal(b["upper"]) <= 1 for b in bins)
            )
        self.assertEqual([r["trial_index"] for r in fixed["top_trials"]], [1, 2, 3, 4])
        for malformed in (
            [],
            rows + [rows[0]],
            [rows[0]] * 2,
            [dict(rows[0], score=2)],
            [dict(rows[0], score="1e-12")],
            [dict(rows[0], parameters={"period": "../x"})],
            [dict(rows[0], trial_index=0)],
            [dict(rows[0], score="-0.0")],
        ):
            with self.assertRaises(ValueError):
                observations(req, sha, trials=malformed)

    def test_training_readback_and_absent_display_permission(self):
        evidence = neural_approval(self.root / "authorised")
        assert evidence is not None
        req, result, catalog = evidence
        path = self.root / "authorised/trial-evidence" / f"{req.key}.json"
        row = decode(path.read_bytes())
        self.assertEqual(len(row["loss_curve"]), 8)
        self.assertEqual(
            row["loss_curve"][-1]["validation_loss"], result.primary_metric_value
        )
        self.assertEqual(len(row["top_trials"]), 2)
        for trials, history in (
            ([], []),
            ([dict(row["top_trials"][0], score="10")], []),
            ([], [dict(epoch=1, train_loss="0", validation_loss="10")]),
        ):
            with self.assertRaises(ValueError):
                publish_matrix_result(
                    self.root / "authorised",
                    req,
                    result,
                    catalog=catalog,
                    expected_result_digest=digest(encode(result.to_dict())),
                    approved_at=int(time.time()) + 1,
                    verdict="simulation",
                    trials=trials,
                    loss_curve=history,
                )
        row["loss_curve"][0]["train_loss"] = "999"
        path.write_bytes(encode(row))
        with self.assertRaises(ValueError):
            publish_matrix_result(
                self.root / "authorised",
                req,
                result,
                catalog=catalog,
                expected_result_digest=digest(encode(result.to_dict())),
                approved_at=int(time.time()) + 1,
                verdict="simulation",
                controller_views_root=self.root / "authorised",
            )
        neural_approval(self.root / "denied", allowed=False)
