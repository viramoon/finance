"""Unit and integration tests for `research.v4`, `study-policy-grant.v1`, VRAM scheduler, and GPU capabilities."""

from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import MutableVersionError
from fertile_finance.core.research_dataset import (
    PitLookaheadError,
    PrecisionViolationError,
)
from fertile_finance.core.research_plan import encode
from fertile_finance.core.study_evidence import sample_request
from fertile_finance.core.study_request import example as v2_example
from fertile_finance.core.study_v4 import (
    MissingStudyInputError,
    SCHEMA_V4,
    StudyRequestV4,
    StudyV4Error,
    TASK_TYPES,
    all_synthetic_v4_pairs,
    build_negative_v4_cases,
    build_synthetic_v4_pair,
    load_any_study_request,
    validate_v4_submission_context,
)
from fertile_finance.runtime.research.exchange import Exchange, check_grant
from fertile_finance.runtime.research.gpu_capabilities import (
    CAPABILITY_STATES,
    GpuCapabilityManifest,
    GpuDeviceInfo,
    SimulatedHardwareSpec,
    probe_gpu_capabilities,
)
from fertile_finance.runtime.research.policy_grant import (
    MANUAL_GRANT_SCHEMA,
    POLICY_GRANT_SCHEMA,
    PolicyGrantError,
    PolicyGrantLedger,
    PolicyGrantV1,
    ensure_no_self_authorization,
    verify_manual_study_grant_v2,
)
from fertile_finance.runtime.research.storage import Drive, Local
from fertile_finance.runtime.research.vram_scheduler import (
    GpuAllocationError,
    VramScheduler,
    estimate_peak_vram,
)


EXPIRES_AT = 4_102_444_800
NOW_TS = 1_735_689_600

EXPECTED_V4_DIGESTS: dict[str, str] = {
    "factor_mining": "3708b07eaf30749d18ca3960a7d7dbeaa8caa4bba1defbc1ff408a8b812167bd",
    "factor_correlation": "a7050d56d420ca0475dbe54d21dfbd45de87ad549f1cc77fd44d3ecb4dac5fc7",
    "deep_learning_factor": "1b48f7ad652b7ec5a07a70e4798d8c3ab8017c032181707d3a188f9a14e171fd",
    "factor_combination_search": "5df596aa3b68bc4c03abebfcbe362e0635819491b308d814e4c301fdb84195b5",
}


class _FakeDrive(Drive):
    """Lightweight Drive stand-in with fixed folder_id for offline `exchange.check_grant` tests."""

    def __init__(self, folder_id: str) -> None:
        self.folder_id = folder_id
        self.remote = f"fake:{folder_id}"
        self.expires_at = EXPIRES_AT
        self.deadline = float("inf")
        self.check = lambda: None


def _sample_policy(
    *,
    issued_at: int = NOW_TS - 3600,
    expires_at: int = EXPIRES_AT,
    revoked: bool = False,
    max_daily_gpu_seconds: int = 7200,
    max_daily_compute_units: str = "30.0",
    max_concurrent_sessions: int = 4,
    allowed_gpu_tiers: tuple[str, ...] = ("T4", "L4"),
    input_folder: str = "drive_in_folder_001",
    output_folder: str = "drive_out_folder_002",
) -> PolicyGrantV1:
    return PolicyGrantV1(
        schema=POLICY_GRANT_SCHEMA,
        policy_id="research-auto-policy-v1",
        role="controller",
        trusted_submitters=("local_admin", "research_orchestrator"),
        allowed_schemas=("research.v2", "research.v3", SCHEMA_V4),
        allowed_task_types=(
            "daily-ridge-v1",
            "event-surprise-v1",
            *TASK_TYPES,
        ),
        allowed_matrix_layouts=(
            "panel_chunked",
            "time_major",
            "asset_major",
            "symmetric_tiles",
        ),
        max_parallel_shards=8,
        allowed_dataset_prefixes=("synthetic/", "us/", "macro/", "snapshot/"),
        require_hosted_colab_license=True,
        input_root_folder_id=input_folder,
        output_root_folder_id=output_folder,
        allowed_gpu_tiers=allowed_gpu_tiers,
        max_concurrent_sessions=max_concurrent_sessions,
        max_study_wall_seconds=3600,
        max_daily_gpu_seconds=max_daily_gpu_seconds,
        max_daily_compute_units=max_daily_compute_units,
        issued_at=issued_at,
        expires_at=expires_at,
        revoked=revoked,
    )


class ResearchV4ProtocolTests(unittest.TestCase):
    def test_readback_decimal_and_version_boundaries(self):
        req, result, _ = build_synthetic_v4_pair("factor_mining", expires_at=EXPIRES_AT)
        cases = json.loads(
            Path(__file__).with_name("research_v4_readback.json").read_text()
        )
        for version, threshold, valid in cases:
            raw = req.to_canonical_dict()
            raw["universe_ref"]["version"] = version
            raw["objective"]["min_accept_threshold"] = threshold
            if valid:
                new = StudyRequestV4.compile(json.dumps(raw))
                replace(result, request_digest=new.key).validate_against(new)
                self.assertEqual(new.to_canonical_dict(), raw)
            else:
                with self.assertRaises(ValueError):
                    StudyRequestV4.compile(json.dumps(raw))

    def test_primary_metric_device_label_and_peak_must_agree(self):
        req, result, _ = build_synthetic_v4_pair("factor_mining", expires_at=EXPIRES_AT)
        replace(result, primary_metric_value="0.0415000").validate_against(req)
        for invalid in (
            dict(primary_metric_value="9999"),
            dict(rank_ic=None),
            dict(primary_metric_value="-1.1", rank_ic="-1.1"),
            dict(peak_vram_mb=2048),
            dict(execution_verification="hardware_verified"),
        ):
            with self.assertRaises(StudyV4Error):
                replace(result, **invalid).validate_against(req)
        gpu, receipt, _ = build_synthetic_v4_pair(
            "factor_correlation", expires_at=EXPIRES_AT
        )
        with self.assertRaises(StudyV4Error):
            replace(receipt, execution_verification="cpu_exact").validate_against(gpu)

    def test_v2_and_v3_remain_byte_for_byte_preserved(self) -> None:
        v2 = v2_example(EXPIRES_AT)
        v2_bytes = encode(
            {
                "batch_size": 2,
                "budget": "bounded",
                "compute": "cpu",
                "cost_bps": "5",
                "cpu_fallback": False,
                "expires_at": EXPIRES_AT,
                "lookbacks": [2, 5, 10],
                "method": "grid",
                "priority": 1,
                "research_id": "simulation",
                "retries": 2,
                "schema": "research.v2",
                "seed": 42,
                "snapshot": "synthetic",
                "template": "daily-ridge-v1",
                "train": 60,
                "trials": 3,
                "validation": 30,
                "version": 1,
            }
        )
        loaded_v2 = load_any_study_request(v2_bytes, v2.key)
        self.assertEqual(loaded_v2, v2)

        v3 = sample_request("event-surprise-v1", EXPIRES_AT)
        self.assertEqual(
            v3.key,
            "6be7a11f06a10a6b68b02c491955e67132c989d2d5d78a77f6ba2e3e1cca4f28",
        )
        v3_bytes = encode(json.loads(encode(v3.__dict__).decode("ascii")))
        loaded_v3 = load_any_study_request(v3_bytes, v3.key)
        self.assertEqual(loaded_v3, v3)

    def test_all_four_v4_tasks_compile_match_rust_digests_and_validate_results(
        self,
    ) -> None:
        pairs = all_synthetic_v4_pairs(expires_at=EXPIRES_AT)
        self.assertEqual(set(pairs.keys()), set(TASK_TYPES))

        for task_type, (req, result, catalog) in pairs.items():
            self.assertEqual(req.key, EXPECTED_V4_DIGESTS[task_type])
            preview = req.preview(now_ts=NOW_TS)
            self.assertEqual(preview["lifecycle_stage"], "draft")
            self.assertEqual(preview["digest"], req.key)
            self.assertEqual(
                load_any_study_request(req.canonical_bytes(), req.key),
                req,
            )
            validate_v4_submission_context(
                req, catalog_envelopes=catalog, now_ts=NOW_TS
            )
            result.validate_against(req)

            # Verify canonical URI ObjectRef input normalizes to identical bytes & digest.
            as_dict = req.to_canonical_dict()
            as_dict["universe_ref"] = req.universe_ref.canonical_uri
            if req.dataset_refs:
                as_dict["dataset_refs"][0] = req.dataset_refs[0].canonical_uri
            if req.factor_refs:
                as_dict["factor_refs"][0] = req.factor_refs[0].canonical_uri
            recompiled = StudyRequestV4.compile(json.dumps(as_dict, indent=2))
            self.assertEqual(recompiled.key, req.key)
            self.assertEqual(recompiled.canonical_bytes(), req.canonical_bytes())

    def test_five_explicit_negative_cases_and_precision_leak_guards(self) -> None:
        cases = build_negative_v4_cases(now_ts=NOW_TS)
        self.assertEqual(
            set(cases.keys()),
            {
                "unauthorized_policy",
                "hosted_colab_unlicensed",
                "expired_plan",
                "object_ref_version_conflict",
                "missing_input_or_holdout_leak",
            },
        )
        for name, bundle in cases.items():
            raw_json = json.dumps(bundle["raw_payload"])
            expected_exc = bundle["expected_error"]
            with self.subTest(case=name):
                with self.assertRaises(expected_exc):
                    compiled = StudyRequestV4.compile(raw_json, now_ts=NOW_TS)
                    validate_v4_submission_context(
                        compiled,
                        catalog_envelopes=bundle["catalog"],
                        now_ts=NOW_TS,
                    )

        # Mutable "latest" alias rejected.
        req, result, catalog = build_synthetic_v4_pair(
            "factor_mining", expires_at=EXPIRES_AT
        )
        bad_latest = req.to_canonical_dict()
        bad_latest["dataset_refs"][0]["version"] = "latest"
        with self.assertRaises(MutableVersionError):
            StudyRequestV4.compile(json.dumps(bad_latest))

        # Floating-point JSON literal rejected.
        raw_float = req.canonical_json.replace('"1.5"', "1.5")
        with self.assertRaises(PrecisionViolationError):
            StudyRequestV4.compile(raw_float)

        # Duplicate JSON key rejected.
        raw_dup = req.canonical_json.replace("{", '{"schema":"research.v4",', 1)
        with self.assertRaises(StudyV4Error):
            StudyRequestV4.compile(raw_dup)

        # Cross-window purge_bars < label_horizon_bars rejected.
        bad_purge = req.to_canonical_dict()
        bad_purge["windows"]["purge_bars"] = 2
        with self.assertRaises(PitLookaheadError):
            StudyRequestV4.compile(json.dumps(bad_purge))

        # Missing catalog input rejected.
        with self.assertRaises(MissingStudyInputError):
            validate_v4_submission_context(req, catalog_envelopes={}, now_ts=NOW_TS)

        # Single-asset N == 1 forbids cross-sectional rank_ic in objective and result.
        bad_single_ic = req.to_canonical_dict()
        bad_single_ic["matrix_mode"]["tensor_shape"] = [160, 1, 8]
        bad_single_ic["matrix_mode"]["block_shape"] = [40, 8]
        bad_single_ic["gpu_policy"]["min_block_shape"] = [40, 8]
        with self.assertRaises(StudyV4Error):
            StudyRequestV4.compile(json.dumps(bad_single_ic))

        # Spot-check error exceeding declared tolerance rejected in result manifest.
        _, corr_result, _ = build_synthetic_v4_pair(
            "factor_correlation", expires_at=EXPIRES_AT
        )
        corr_req, _, _ = build_synthetic_v4_pair(
            "factor_correlation", expires_at=EXPIRES_AT
        )
        with self.assertRaises(StudyV4Error):
            replace(corr_result, max_abs_error="0.005").validate_against(corr_req)


class PolicyAutoGrantLedgerTests(unittest.TestCase):
    def test_policy_grant_derives_over_64_requests_and_tracks_rolling_budget(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger = PolicyGrantLedger(root / "derived_grants.sqlite")
            try:
                policy = _sample_policy(
                    max_daily_gpu_seconds=3600,
                    max_daily_compute_units="15.0",
                    max_concurrent_sessions=4,
                )
                base_mining, _, catalog = build_synthetic_v4_pair(
                    "factor_mining", expires_at=EXPIRES_AT
                )
                active_derivs: list[str] = []
                # Derive 70 distinct CPU v4 requests (> 64-file grants/ cap) in waves of 4 concurrent sessions!
                for idx in range(1, 71):
                    if len(active_derivs) == 4:
                        # Before settling, verify a 5th concurrent session is blocked with exact diagnostic!
                        probe_fifth = replace(
                            base_mining,
                            version=900 + idx,
                            request_id=f"req-probe-cap-{idx}",
                            budget=replace(
                                base_mining.budget, max_compute_units="0.10"
                            ),
                        )
                        cap_denied = ledger.evaluate_and_derive(
                            policy,
                            probe_fifth,
                            purpose="publish",
                            submitter="local_admin",
                            catalog_envelopes=catalog,
                            now_ts=NOW_TS,
                        )
                        self.assertFalse(cap_denied.approved)
                        self.assertIn(
                            "concurrent_sessions_exhausted:4/4",
                            cap_denied.missing_items,
                        )
                        # Settle oldest active session at 0.20 CU to free one concurrency slot.
                        oldest = active_derivs.pop(0)
                        ledger.settle_charge(
                            oldest,
                            actual_gpu_seconds=0,
                            actual_compute_units="0.20",
                            now_ts=NOW_TS + 1,
                        )

                    variant = replace(
                        base_mining,
                        version=idx,
                        request_id=f"req-mining-batch-{idx}",
                        budget=replace(base_mining.budget, max_compute_units="0.20"),
                    )
                    decision = ledger.evaluate_and_derive(
                        policy,
                        variant,
                        purpose="publish",
                        submitter="local_admin",
                        input_destination="drive_in_folder_001",
                        output_destination="drive_out_folder_002",
                        catalog_envelopes=catalog,
                        session_id=f"sess-{idx}",
                        now_ts=NOW_TS,
                    )
                    self.assertTrue(decision.approved, decision.missing_items)
                    assert decision.derived_grant_v2 is not None
                    assert decision.derivation_id is not None
                    active_derivs.append(decision.derivation_id)
                    self.assertEqual(
                        decision.derived_grant_v2["schema"], MANUAL_GRANT_SCHEMA
                    )
                    self.assertFalse(decision.derived_grant_v2["sole_evaluator"])
                    self.assertNotIn("holdout", decision.derived_grant_v2["purposes"])
                    cohort = verify_manual_study_grant_v2(
                        decision.derived_grant_v2,
                        variant,
                        purpose="publish",
                        input_destination="drive_in_folder_001",
                        output_destination="drive_out_folder_002",
                        now_ts=float(NOW_TS),
                    )
                    self.assertEqual(cohort, decision.cohort)

                # Release 1 active slot so active_sessions = 3 (< 4) while total daily CU used = 70 * 0.20 = 14.00 (remaining = 1.00 CU).
                ledger.settle_charge(
                    active_derivs.pop(0),
                    actual_gpu_seconds=0,
                    actual_compute_units="0.20",
                    now_ts=NOW_TS + 2,
                )

                # Idempotent re-evaluation of request #1 reuses derivation without extra CU charge.
                first_variant = replace(
                    base_mining,
                    version=1,
                    request_id="req-mining-batch-1",
                    budget=replace(base_mining.budget, max_compute_units="0.20"),
                )
                reused = ledger.evaluate_and_derive(
                    policy,
                    first_variant,
                    purpose="report",
                    submitter="local_admin",
                    catalog_envelopes=catalog,
                    now_ts=NOW_TS + 5,
                )
                self.assertTrue(reused.approved)
                self.assertEqual(reused.status, "reused_active_derivation")
                self.assertEqual(reused.remaining_daily_compute_units, "1.00")

                # A GPU request needing 8.0 CU (> remaining 1.00 CU) fails with exact missing_items diagnostic.
                corr_req, _, corr_cat = build_synthetic_v4_pair(
                    "factor_correlation", expires_at=EXPIRES_AT
                )
                denied = ledger.evaluate_and_derive(
                    policy,
                    corr_req,
                    purpose="research",
                    submitter="local_admin",
                    catalog_envelopes=corr_cat,
                    now_ts=NOW_TS + 10,
                )
                self.assertFalse(denied.approved)
                self.assertTrue(
                    any(
                        item.startswith("daily_compute_units_exhausted:")
                        for item in denied.missing_items
                    ),
                    denied.missing_items,
                )

                # Advancing > 24 hours rolls off yesterday's settled 24h window so corr_req is now approved!
                for rem_id in active_derivs:
                    ledger.settle_charge(
                        rem_id,
                        actual_gpu_seconds=0,
                        actual_compute_units="0.20",
                        now_ts=NOW_TS + 12,
                    )
                approved_next_day = ledger.evaluate_and_derive(
                    policy,
                    corr_req,
                    purpose="research",
                    submitter="local_admin",
                    catalog_envelopes=corr_cat,
                    now_ts=NOW_TS + 86_401,
                )
                self.assertTrue(
                    approved_next_day.approved,
                    approved_next_day.missing_items,
                )
            finally:
                ledger.close()

    def test_security_boundaries_holdout_ban_revocation_and_exchange_hook(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger = PolicyGrantLedger(root / "derived_grants.sqlite")
            try:
                policy = _sample_policy()
                req, _, catalog = build_synthetic_v4_pair(
                    "factor_correlation", expires_at=EXPIRES_AT
                )

                # 1. Self-authorization in request payload is unconditionally blocked.
                with self.assertRaises(PolicyGrantError):
                    ensure_no_self_authorization(
                        req.to_canonical_dict() | {"grant": {"sole_evaluator": True}}
                    )

                # 2. PolicyGrantV1 can NEVER unlock purpose="holdout".
                holdout_attempt = ledger.evaluate_and_derive(
                    policy,
                    req,
                    purpose="holdout",
                    submitter="local_admin",
                    catalog_envelopes=catalog,
                    now_ts=NOW_TS,
                )
                self.assertFalse(holdout_attempt.approved)
                self.assertIn(
                    "holdout_requires_manual_sole_evaluator_grant",
                    holdout_attempt.missing_items,
                )

                # 3. Missing hosted_colab license on Colab venue produces exact diagnostic.
                unlicensed_cat = dict(catalog)
                first_ref = req.factor_refs[0]
                old_env = unlicensed_cat[first_ref.identity_slot]
                unlicensed_cat[first_ref.identity_slot] = replace(
                    old_env,
                    license=replace(old_env.license, hosted_colab=False),
                )
                colab_denied = ledger.evaluate_and_derive(
                    policy,
                    req,
                    purpose="publish",
                    submitter="local_admin",
                    catalog_envelopes=unlicensed_cat,
                    now_ts=NOW_TS,
                )
                self.assertFalse(colab_denied.approved)
                self.assertIn(
                    f"hosted_colab_license_missing:{first_ref.id}",
                    colab_denied.missing_items,
                )

                # 4. Revocation latch blocks all subsequent and existing derivations immediately.
                ledger.register_policy(policy, now_ts=NOW_TS)
                ledger.revoke_policy(policy.policy_id, now_ts=NOW_TS + 1)
                revoked_res = ledger.evaluate_and_derive(
                    policy,
                    req,
                    purpose="publish",
                    submitter="local_admin",
                    catalog_envelopes=catalog,
                    now_ts=NOW_TS + 2,
                )
                self.assertFalse(revoked_res.approved)
                self.assertIn("policy_revoked", revoked_res.missing_items)
            finally:
                ledger.close()

            # 5. Verify seamless integration with `exchange.check_grant` for BOTH study-policy-grant.v1 and study-grant.v2!
            state = Local(root / "exchange_state")
            ex = Exchange(
                _FakeDrive("drive_in_folder_001"),
                _FakeDrive("drive_out_folder_002"),
                state,
            )
            real_v2 = replace(v2_example(EXPIRES_AT), snapshot="a" * 64)
            active_policy = _sample_policy(
                max_daily_compute_units="10.0",
            )
            policy_file = root / "policy_grant.json"
            active_policy.write_private_file(policy_file)

            cohort_from_policy = check_grant(
                ex, real_v2, policy_file, "publish", now=lambda: float(NOW_TS)
            )
            assert cohort_from_policy is not None
            self.assertEqual(len(cohort_from_policy), 64)
            # Holdout via policy grant in exchange.check_grant MUST raise PermissionError!
            with self.assertRaises(PermissionError):
                check_grant(
                    ex, real_v2, policy_file, "holdout", now=lambda: float(NOW_TS)
                )

            # Manual study-grant.v2 with sole_evaluator=True continues to work 100% unchanged.
            manual_file = root / "manual_v2_grant.json"
            manual_payload = {
                "schema": MANUAL_GRANT_SCHEMA,
                "request": real_v2.key,
                "snapshot": real_v2.snapshot,
                "expires_at": real_v2.expires_at,
                "input": "drive_in_folder_001",
                "output": "drive_out_folder_002",
                "purposes": ["publish", "research", "report", "holdout"],
                "derive_non_display": True,
                "retain_outputs": True,
                "cross_device": True,
                "redistribute": False,
                "cohort": "c" * 64,
                "sole_evaluator": True,
            }
            manual_file.write_bytes(encode(manual_payload))
            manual_file.chmod(0o600)
            self.assertEqual(
                check_grant(
                    ex, real_v2, manual_file, "holdout", now=lambda: float(NOW_TS)
                ),
                "c" * 64,
            )


class VramSchedulerAndCapabilityTests(unittest.TestCase):
    def test_vram_estimator_cost_ordering_waste_guard_and_fallback_fsm(self) -> None:
        est_fp32 = estimate_peak_vram(
            tensor_shape=(512, 256, 32),
            block_shape=(128, 256),
            compute_dtype="float32",
            model_params=2_000_000,
            batch_size=64,
            optimizer_states=2,
            cuda_context_reserve_mb=512,
        )
        est_fp64 = estimate_peak_vram(
            tensor_shape=(512, 256, 32),
            block_shape=(128, 256),
            compute_dtype="float64",
            model_params=2_000_000,
            batch_size=64,
            optimizer_states=2,
            cuda_context_reserve_mb=512,
        )
        self.assertGreater(est_fp64.estimated_vram_mb, est_fp32.estimated_vram_mb)

        scheduler = VramScheduler(allowed_gpu_tiers=("T4", "L4", "A100", "H100"))

        # 1. Small task (2048 MiB) listing ("A100", "T4", "L4") selects T4 and blocks A100/H100 waste!
        corr_req, _, _ = build_synthetic_v4_pair(
            "factor_correlation", expires_at=EXPIRES_AT
        )
        small_req = replace(
            corr_req,
            gpu_policy=replace(
                corr_req.gpu_policy,
                estimated_vram_mb=2048,
                preferred_tiers=("A100", "T4", "L4"),
            ),
        )
        plan = scheduler.schedule(small_req)
        self.assertEqual(plan.allocated_tier, "T4")
        self.assertEqual(plan.degradation_reason, "none")

        for preference in (("A100",), ("L4", "T4"), ("H100", "A100")):
            request = replace(
                small_req,
                gpu_policy=replace(small_req.gpu_policy, preferred_tiers=preference),
            )
            self.assertEqual(
                [
                    item.tier
                    for item in scheduler.candidate_tiers_for(
                        request, base_vram_mb=2048
                    )
                ],
                ["T4", "L4"],
            )
            self.assertEqual(scheduler.schedule(request).allocated_tier, "T4")
            self.assertEqual(
                VramScheduler(allowed_gpu_tiers=("L4",))
                .schedule(request)
                .allocated_tier,
                "L4",
            )

        # 2. T4 stockout transitions cleanly to next cheapest fitting tier (L4), never A100!
        stockout_plan = scheduler.schedule(
            small_req,
            tier_stock={"T4": False, "L4": True, "A100": True, "H100": True},
        )
        self.assertEqual(stockout_plan.allocated_tier, "L4")
        self.assertEqual(stockout_plan.degradation_reason, "preferred_tier_stockout")

        # 3. Large VRAM task (18,000 MiB > T4 14,336 MiB usable) when L4/A100/H100 are out of stock
        # dynamically halves block_shape onto T4 when allow_chunk_downsize=True!
        dl_req, _, _ = build_synthetic_v4_pair(
            "deep_learning_factor", expires_at=EXPIRES_AT
        )
        large_dl = replace(
            dl_req,
            budget=replace(dl_req.budget, max_compute_units="40.0"),
            matrix_mode=replace(
                dl_req.matrix_mode,
                tensor_shape=(1024, 1024, 64),
                block_shape=(512, 1024),
            ),
            gpu_policy=replace(
                dl_req.gpu_policy,
                estimated_vram_mb=18_000,
                preferred_tiers=("L4", "A100"),
                allow_chunk_downsize=True,
                min_block_shape=(64, 128),
            ),
        )
        downsized = scheduler.schedule(
            large_dl,
            tier_stock={"T4": True, "L4": False, "A100": False, "H100": False},
            model_params=5_000_000,
            optimizer_states=2,
        )
        self.assertEqual(downsized.allocated_tier, "T4")
        self.assertEqual(downsized.degradation_reason, "chunk_downsized_for_vram")
        self.assertLess(
            downsized.effective_block_shape[0],
            large_dl.matrix_mode.block_shape[0],
        )

        # 4. Runtime OOM halves geometry first, then falls back to CPU ONLY if permitted.
        oom_step1 = scheduler.handle_runtime_oom(
            small_req, plan, model_params=0, optimizer_states=0
        )
        self.assertEqual(oom_step1.allocated_tier, "T4")
        self.assertEqual(oom_step1.degradation_reason, "oom_chunk_downsized")
        self.assertEqual(oom_step1.effective_block_shape, (4, 4))

        # Second OOM at min_block_shape=(4, 4) falls back to CPU because small_req has prefer_gpu + cpu_fallback=True!
        oom_step2 = scheduler.handle_runtime_oom(
            small_req, oom_step1, model_params=0, optimizer_states=0
        )
        self.assertEqual(oom_step2.allocated_tier, "CPU")
        self.assertEqual(oom_step2.degradation_reason, "oom_cpu_fallback")
        receipt = oom_step2.finalize_receipt(peak_vram_mb=0, wall_seconds=90)
        self.assertEqual(receipt.allocated_tier, "CPU")
        self.assertEqual(receipt.degradation_reason, "oom_cpu_fallback")
        self.assertEqual(Decimal(receipt.compute_units_charged), Decimal("0.0025"))

        cpu_req, _, _ = build_synthetic_v4_pair("factor_mining", expires_at=EXPIRES_AT)
        for original in (cpu_req, small_req):
            too_low = replace(
                original, budget=replace(original.budget, max_compute_units="0.0001")
            )
            with self.assertRaisesRegex(GpuAllocationError, "CPU cost"):
                scheduler.schedule(too_low, tier_stock={})
            cpu_plan = scheduler.schedule(original, tier_stock={})
            exact = replace(
                original,
                budget=replace(
                    original.budget, max_compute_units=cpu_plan.projected_compute_units
                ),
            )
            result = scheduler.schedule(exact, tier_stock={}).finalize_receipt(
                peak_vram_mb=0, wall_seconds=exact.budget.max_wall_seconds
            )
            self.assertEqual(
                Decimal(result.compute_units_charged), exact.budget.max_cu_decimal
            )
        with self.assertRaisesRegex(GpuAllocationError, "CPU cost"):
            scheduler.handle_runtime_oom(
                replace(
                    small_req,
                    budget=replace(small_req.budget, max_compute_units="0.0001"),
                ),
                oom_step1,
            )

        # When compute="gpu_only" (dl_req, cpu_fallback=False) and all GPUs are out of stock, fail closed!
        with self.assertRaises(GpuAllocationError):
            scheduler.schedule(
                dl_req,
                tier_stock={"T4": False, "L4": False, "A100": False, "H100": False},
            )

    def test_gpu_capability_probe_six_states_and_simulated_labeling(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy = _sample_policy()
            grant_file = root / "policy.json"
            policy.write_private_file(grant_file)

            l4_dev = GpuDeviceInfo(
                index=0,
                model_name="NVIDIA L4",
                compute_capability="sm_89",
                total_vram_mb=23_040,
                free_vram_mb=22_100,
                temperature_c=52,
                power_watts=48,
            )

            # 1. waiting_grant (no grant_path provided)
            m_wait = probe_gpu_capabilities(
                root,
                simulated_spec=SimulatedHardwareSpec(
                    devices=(l4_dev,),
                    nvidia_driver_version="550.90.07",
                    cuda_runtime_version="12.4",
                ),
                now_ts=NOW_TS,
            )
            self.assertEqual(m_wait.status, "waiting_grant")
            self.assertEqual(m_wait.verification_mode, "simulated_verification")
            self.assertEqual(m_wait.gpu_tier, "L4")

            # 2. ready_idle (valid active policy grant + simulated L4)
            m_ready = probe_gpu_capabilities(
                root,
                grant_path=grant_file,
                simulated_spec=SimulatedHardwareSpec(
                    devices=(l4_dev,),
                    nvidia_driver_version="550.90.07",
                    cuda_runtime_version="12.4",
                ),
                now_ts=NOW_TS,
            )
            self.assertEqual(m_ready.status, "ready_idle")
            self.assertEqual(m_ready.grant_status, "active_policy_grant")
            self.assertEqual(
                GpuCapabilityManifest.from_json_bytes(m_ready.to_json_bytes()),
                m_ready,
            )

            # 3. running (active session lease)
            m_run = probe_gpu_capabilities(
                root,
                grant_path=grant_file,
                active_session_id="sess-active-01",
                simulated_spec=SimulatedHardwareSpec(
                    devices=(l4_dev,),
                    nvidia_driver_version="550.90.07",
                    cuda_runtime_version="12.4",
                ),
                now_ts=NOW_TS,
            )
            self.assertEqual(m_run.status, "running")

            # 4. degraded (no GPU attached, CPU-only fallback mode)
            m_deg = probe_gpu_capabilities(
                root,
                grant_path=grant_file,
                simulated_spec=SimulatedHardwareSpec(devices=()),
                now_ts=NOW_TS,
            )
            self.assertEqual(m_deg.status, "degraded")
            self.assertEqual(m_deg.gpu_tier, "NONE")

            # 5. offline (stale heartbeat)
            m_off = probe_gpu_capabilities(
                root,
                grant_path=grant_file,
                last_heartbeat_at=NOW_TS - 600,
                heartbeat_ttl_seconds=120,
                simulated_spec=SimulatedHardwareSpec(devices=(l4_dev,)),
                now_ts=NOW_TS,
            )
            self.assertEqual(m_off.status, "offline")

            # 6. error (insufficient disk space)
            m_err = probe_gpu_capabilities(
                root,
                grant_path=grant_file,
                min_disk_mb=10_240,
                simulated_spec=SimulatedHardwareSpec(
                    devices=(l4_dev,),
                    disk_total_mb=20_480,
                    disk_free_mb=512,
                ),
                now_ts=NOW_TS,
            )
            self.assertEqual(m_err.status, "error")

            observed_states = {
                m_wait.status,
                m_ready.status,
                m_run.status,
                m_deg.status,
                m_off.status,
                m_err.status,
            }
            self.assertEqual(observed_states, set(CAPABILITY_STATES))

            # Attempting to forge hardware_verified on a simulated manifest is strictly rejected!
            with self.assertRaises(ValueError):
                replace(m_ready, verification_mode="hardware_verified")


if __name__ == "__main__":
    unittest.main()
