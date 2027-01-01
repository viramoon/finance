"""Managed matrix programs without cloud sessions.

The CLI double runs the pinned worker in an isolated subprocess. Every input is
synthetic and generated in this file.
"""

from dataclasses import replace
from decimal import Decimal
from importlib import import_module
from importlib.util import find_spec
from pathlib import Path
from subprocess import CalledProcessError
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core import managed_capabilities as caps
from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_v4 import TASK_TYPES, SearchSpaceV4
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    ScopedPullResult,
)
from fertile_finance.runtime.research import (
    execution_receipts,
    matrix_compute as mx,
    matrix_worker,
)
from fertile_finance.runtime.research.colab_dispatcher import (
    ColabDispatcherError,
    ShardExecutionReceipt,
    deduplicate_and_merge_shard_receipts,
    split_v4_plan_into_shards,
)
import test_colab_parallel_dispatcher_and_leases as fixtures

WORKER = digest(mx.worker_bytes())
SYMBOLS = ("AAA.XNAS", "BBB.XNAS", "CCC.XNAS")
DAY_NS = 86_400_000_000_000
BASE_NS = 1_705_000_000_000_000_000


def _close(s_i: int, k: int) -> Decimal:
    # Deterministic zig-zag so that every direction has hits and misses.
    wiggle = ((k * (s_i + 3)) % 7) - 3
    return Decimal(100 + 10 * s_i + k) + Decimal(wiggle) / 4


def _factor_value(seed: int, s_i: int, k: int) -> Decimal:
    return Decimal(((seed * 5 + s_i * 7 + k * 3) % 11) - 5) / 100


def _bar_rows(days: int = 10) -> tuple[dict, ...]:
    rows = []
    for k in range(days):
        ts = BASE_NS + k * DAY_NS
        for s_i, sym in enumerate(SYMBOLS):
            rows.append(
                dict(
                    instrument_id=sym,
                    exchange_ts_ns=ts,
                    first_available_ts_ns=ts + 10**9,
                    gap_status="bar",
                    close_px=_close(s_i, k),
                )
            )
    return tuple(rows)


def _factor_rows(seed: int, days: int = 10) -> tuple[dict, ...]:
    rows = []
    for k in range(days):
        ts = BASE_NS + k * DAY_NS
        for s_i, sym in enumerate(SYMBOLS):
            rows.append(
                dict(
                    factor_id=f"factor-{seed}",
                    instrument_id=sym,
                    exchange_ts_ns=ts,
                    first_available_ts_ns=ts + 10**9,
                    factor_value=_factor_value(seed, s_i, k),
                )
            )
    return tuple(rows)


def _pull(ref, rows, column):
    return ScopedPullResult(
        object_ref=ref,
        manifest_digest="sha256:" + digest(encode([ref.id, column])),
        execution_venue="hosted_colab",
        encoding_backend="matrix",
        selected_columns=(column,),
        pulled_partition_ids=("p",),
        skipped_partition_ids=(),
        bytes_transferred=10,
        rows=rows,
        gap_summary={},
    )


class Base(unittest.TestCase):
    def setUp(self):
        f = fixtures.ColabParallelDispatcherAndLeasesTest()
        self.addCleanup(f.doCleanups)
        f.setUp()
        self.f = f
        self.factors = [self._publish_factor(seed) for seed in (1, 2)]

    def _publish_factor(self, seed: int):
        f = self.f
        publisher = DriveResearchSnapshotPublisher(
            dev_transport=f.dev_data,
            holdout_transport=f.holdout_data,
            state_dir=f.root / f"pub_factor_{seed}",
            prefer_parquet=False,
            max_rows_per_partition=16,
        )
        rows = []
        for idx in range(8):
            ts = fixtures_bar_ts(idx)
            for s_i, sym in enumerate(("AAPL", "MSFT", "NVDA", "GOOG")):
                rows.append(
                    dict(
                        factor_id=f"us-factor-{seed}",
                        instrument_id=f"{sym}.XNAS",
                        listing_root=sym,
                        exchange_ts_ns=ts,
                        first_available_ts_ns=ts + 1_000_000_000,
                        recorded_ts_ns=ts + 1_000_000_000,
                        factor_value=_factor_value(seed, s_i, idx),
                    )
                )
        rep = publisher.publish_dataset(
            kind="factor_panel",
            object_id=f"us/factor_{seed}",
            version="1.0.0",
            source="synthetic",
            license_policy=LicensePolicy(
                license_id="lic-factor-test",
                cross_device=True,
                hosted_colab=True,
                display_allowed=True,
                derive_allowed=True,
                expires_at_ns=4_102_444_800_000_000_000,
            ),
            dev_cutoff_ns=f.as_of_ns,
            rows=rows,
            export_target="hosted_colab",
            created_at_ns=f.as_of_ns + 10 * DAY_NS,
            quality_status="verified",
            review_state="approved",
        )
        assert rep.dev_manifest is not None
        return rep.dev_manifest.envelope

    def request(self, task="factor_mining", shards=1, **overrides):
        f = self.f
        base = f._build_gpu_v4_request(
            compute="cpu",
            cpu_fallback=False,
            max_parallel_shards=shards,
            trials=shards,
            min_block_shape=(32, 16),
            preferred_tiers=(),
            estimated_vram_mb=0,
            allow_chunk_downsize=False,
        )
        base = replace(
            base,
            search_space=SearchSpaceV4(
                method="grid",
                seed=42,
                trials=shards,
                batch_size=1,
                param_grid=(("lookback_bars", ("2", "3")),),
            ),
            matrix_mode=replace(
                base.matrix_mode,
                verification_policy=replace(
                    base.matrix_mode.verification_policy, spotcheck_fraction="0.5"
                ),
            ),
        )
        if task != "factor_mining":
            base = replace(
                base, task_type=task, factor_refs=tuple(e.ref for e in self.factors)
            )
        return replace(base, **overrides)

    def catalog(self):
        return self.f._catalog(*self.factors)

    def charges(self):
        return self.f.policy_ledger.db.execute(
            "SELECT count(*) FROM usage_charges"
        ).fetchone()[0]


def fixtures_bar_ts(idx: int) -> int:
    # Same dev timestamps as the shared bars fixture.
    return 1_705_000_000_000_000_000 + idx * DAY_NS


class CapabilityTest(unittest.TestCase):
    def declaration(self, **changes):
        base = caps.Declaration(
            program="approved-matrix.v1",
            task_type="factor_correlation",
            venue="hosted_colab",
            compute="gpu_only",
            input_kinds=("dataset_bars", "factor_panel"),
            shards=2,
            worker_sha256=WORKER,
            approved_worker_sha256=WORKER,
        )
        return replace(base, **changes)

    def authority(self, **changes):
        base = caps.Authority(
            granted=True,
            revoked=False,
            expires_at=200,
            budget_cu=Decimal("2.0"),
            estimate_cu=Decimal("1.5"),
            gpu_available=True,
        )
        return replace(base, **changes)

    def test_every_task_type_has_exactly_one_reviewed_family(self):
        covered = {}
        for cap in caps.PROGRAMS.values():
            if cap.program == "approved-column.v1":
                continue
            for task in cap.tasks:
                covered.setdefault(task, []).append(cap.program)
        self.assertEqual(sorted(covered), sorted(TASK_TYPES))
        self.assertTrue(all(len(v) == 1 for v in covered.values()))
        self.assertEqual(mx.PURPOSE, "matrix_compute")
        self.assertIn("gbdt", caps.GAPS)
        self.assertIn("state_space_model", caps.GAPS)

    def test_admission_reasons_are_ordered_and_complete(self):
        self.assertEqual(
            caps.admit(self.declaration(), authority=self.authority(), now=100), ()
        )
        cases = (
            (dict(task_type="unknown"), {}, ("unknown_task", "task_not_covered")),
            (dict(program="arbitrary-code.v1"), {}, ("program_not_approved",)),
            (dict(task_type="deep_learning_factor"), {}, ("task_not_covered",)),
            (dict(worker_sha256="f" * 64), {}, ("worker_digest_mismatch",)),
            (dict(venue="local_worker"), {}, ("venue_not_hosted",)),
            (dict(input_kinds=("dataset_options",)), {}, ("input_kind_unsupported",)),
            (dict(shards=9), {}, ("over_request",)),
            ({}, dict(granted=False), ("grant_missing",)),
            ({}, dict(revoked=True), ("grant_revoked",)),
            ({}, dict(expires_at=100), ("grant_expired",)),
            ({}, dict(estimate_cu=Decimal("2.0001")), ("budget_exceeded",)),
            ({}, dict(gpu_available=False), ("gpu_required_unavailable",)),
        )
        for decl, auth, expected in cases:
            with self.subTest(decl=decl, auth=auth):
                self.assertEqual(
                    caps.admit(
                        self.declaration(**decl),
                        authority=self.authority(**auth),
                        now=100,
                    ),
                    expected,
                )
        # A prefer_gpu plan may run on CPU; gpu_only never falls back.
        self.assertEqual(
            caps.admit(
                self.declaration(compute="prefer_gpu"),
                authority=self.authority(gpu_available=False),
                now=100,
            ),
            (),
        )
        self.assertEqual(caps.admit(self.declaration()), ())


class KernelTest(unittest.TestCase):
    def setUp(self):
        from fertile_finance.core.object_ref import ObjectRef

        def ref(kind, name):
            return ObjectRef(
                kind=kind,
                id=f"synthetic/{name}",
                version="1.0.0",
                digest="sha256:" + digest(name.encode()),
            )

        self.bars = ref("dataset_bars", "bars")
        self.factor_refs = (ref("factor_panel", "f1"), ref("factor_panel", "f2"))
        self.pulled = {
            self.bars.identity_slot: _pull(self.bars, _bar_rows(), "close_px"),
            **{
                r.identity_slot: _pull(r, _factor_rows(i + 1), "factor_value")
                for i, r in enumerate(self.factor_refs)
            },
        }

    def program(self, task, **changes):
        base = mx.MatrixProgram(
            plan_digest="a" * 64,
            task=task,
            bars=self.bars,
            factors=self.factor_refs if task != "factor_mining" else (),
            lookbacks=(2, 3),
            start_ns=BASE_NS,
            end_ns=BASE_NS + 20 * DAY_NS,
            as_of_ns=BASE_NS + 30 * DAY_NS,
            spotcheck="1",
            worker_sha256=WORKER,
        )
        return replace(base, **changes)

    def work(self, program, pulled=None, index=0, shards=1):
        return mx.bind(
            program,
            self.pulled if pulled is None else pulled,
            experiment="c" * 64,
            index=index,
            shards=shards,
        )

    def test_cpu_worker_equals_independent_reference_for_every_item(self):
        expected_items = {
            "factor_mining": 4,
            "factor_correlation": 6,
            "factor_combination_search": 40,
        }
        for task, count in expected_items.items():
            with self.subTest(task=task):
                program = self.program(task)
                self.assertEqual(len(mx.items(program)), count)
                parts = [self.work(program, index=i, shards=2) for i in range(2)]
                calcs = [mx.local(w, attempt="7" * 64) for w in parts]
                for work, calc in zip(parts, calcs):
                    self.assertEqual(
                        calc.rows, [mx.reference(work, i) for i in work.items]
                    )
                    self.assertEqual(calc.checked_items, len(work.items))
                merged = mx.merge(task, calcs)
                self.assertEqual(merged["items"], count)
                # Sharding changes neither the items nor their values.
                whole = mx.local(self.work(program), attempt="7" * 64)
                self.assertEqual(merged["rows"], whole.rows)
                if task == "factor_correlation":
                    self.assertTrue(all(v for _, v in merged["pearson"]))
                    for _, value in merged["pearson"]:
                        self.assertLessEqual(abs(Decimal(value)), 1)
                else:
                    self.assertIn(merged["best"], range(count))
                    for row in merged["rows"]:
                        self.assertGreater(row[1] + row[2], 0)

    def test_fixed_point_returns_and_momentum_are_exact(self):
        work = self.work(self.program("factor_mining"))
        self.assertEqual((work.n, work.t), (3, 9))
        first = (_close(0, 1) - _close(0, 0)) * mx.RETURN_SCALE / _close(0, 0)
        assert work.returns is not None
        self.assertEqual(work.returns[0], int(first.to_integral_value("ROUND_FLOOR")))
        self.assertEqual(work.series[0][1], work.returns[0] + work.returns[1])
        self.assertEqual(work.starts, (1, 2))

    def test_bind_refuses_leakage_missing_and_misaligned_inputs(self):
        program = self.program("factor_correlation")
        bars = self.pulled[self.bars.identity_slot]
        f1 = self.pulled[self.factor_refs[0].identity_slot]

        def with_bars(rows):
            return {**self.pulled, self.bars.identity_slot: replace(bars, rows=rows)}

        def with_factor(rows):
            return {
                **self.pulled,
                self.factor_refs[0].identity_slot: replace(f1, rows=rows),
            }

        late = dict(bars.rows[0], exchange_ts_ns=BASE_NS + 21 * DAY_NS)
        seen = dict(bars.rows[0], first_available_ts_ns=BASE_NS + 31 * DAY_NS)
        early = dict(bars.rows[0], exchange_ts_ns=BASE_NS - DAY_NS)
        extra = dict(f1.rows[0], instrument_id="ZZZ.XNAS")
        cases = (
            (with_bars(bars.rows + (late,)), "cross_window_leakage"),
            (with_bars((seen,) + bars.rows[1:]), "cross_window_leakage"),
            (with_bars(bars.rows + (early,)), "cross_window_leakage"),
            (with_bars(bars.rows[1:]), "missing_data"),
            (
                with_bars((dict(bars.rows[0], gap_status="gap"),) + bars.rows[1:]),
                "missing_data",
            ),
            (
                with_bars((dict(bars.rows[0], close_px=None),) + bars.rows[1:]),
                "missing_data",
            ),
            (with_bars(bars.rows + (bars.rows[0],)), "duplicate_row"),
            (with_factor(f1.rows[:-1]), "missing_data"),
            (with_factor(f1.rows + (extra,)), "misaligned_input"),
            (
                with_factor(
                    f1.rows[:-1] + (dict(f1.rows[-1], factor_value=Decimal("0.00001")),)
                ),
                "excess_precision",
            ),
            (
                with_factor((dict(f1.rows[0], factor_id="other"),) + f1.rows[1:]),
                "misaligned_input",
            ),
            ({self.bars.identity_slot: bars}, "missing_input"),
            (
                {
                    **self.pulled,
                    self.bars.identity_slot: replace(
                        bars, object_ref=self.factor_refs[1]
                    ),
                },
                "wrong_snapshot",
            ),
            (with_bars(bars.rows[:9]), "insufficient_history"),
        )
        for pulled, reason in cases:
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(ValueError, reason):
                    self.work(program, pulled)
        # More shards than items is an over-request, refused before any work.
        mining = self.program("factor_mining")
        with self.assertRaisesRegex(ValueError, "over_request"):
            self.work(mining, index=4, shards=5)

    def test_verification_refuses_tampered_lost_and_foreign_results(self):
        work = self.work(self.program("factor_combination_search"), shards=2)
        attempt = "4" * 64
        raw = matrix_worker.compute(mx.payload(work, attempt, "remote_cpu"))
        good = mx.verify_result(work, attempt, "remote_cpu", raw, 1)
        body = decode(raw)
        tampered = [list(r) for r in body["metrics"]]
        tampered[3][3] += 1
        other = self.work(self.program("factor_combination_search"), index=1, shards=2)
        for bad, reason in (
            (b"", "missing"),
            (encode({}), "unverified"),
            (encode(dict(body, status="aborted")), "unverified"),
            (encode(dict(body, count=1)), "unverified"),
            (encode(dict(body, metrics=tampered)), "result_out_of_tolerance"),
            (encode(dict(body, metrics=body["metrics"][1:])), "wrong or lost items"),
            (
                matrix_worker.compute(mx.payload(work, "5" * 64, "remote_cpu")),
                "unverified",
            ),
            (
                matrix_worker.compute(mx.payload(other, attempt, "remote_cpu")),
                "unverified",
            ),
        ):
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(ValueError, reason):
                    mx.verify_result(work, attempt, "remote_cpu", bad, 1)
        with self.assertRaises(ValueError):
            mx.verify_result(work, attempt, "remote_gpu", raw, 1)
        with self.assertRaisesRegex(ValueError, "altered"):
            replace(good, metrics=encode(tampered[: len(good.rows)]).decode())
        with self.assertRaisesRegex(ValueError, "GPU evidence"):
            replace(good, engine="remote_gpu")
        # The same values on another attempt are the same observation.
        again = mx.verify_result(
            work,
            "6" * 64,
            "remote_cpu",
            matrix_worker.compute(mx.payload(work, "6" * 64, "remote_cpu")),
            1,
        )
        self.assertEqual(again.value_digest, good.value_digest)

    def test_sampled_verification_is_deterministic_per_attempt(self):
        work = self.work(self.program("factor_combination_search", spotcheck="0.25"))
        self.assertEqual(mx.checked(work), 10)
        calc = mx.local(work, attempt="8" * 64)
        self.assertEqual(calc.checked_items, 10)

    def test_program_contract_and_worker_bounds(self):
        with self.assertRaisesRegex(ValueError, "worker version"):
            self.program("factor_mining", worker_sha256="f" * 64)
        with self.assertRaisesRegex(ValueError, "task_not_covered"):
            self.program("deep_learning_factor")
        with self.assertRaisesRegex(ValueError, "missing_input"):
            self.program("factor_combination_search", bars=None, lookbacks=())
        with self.assertRaisesRegex(ValueError, "over_request"):
            self.program("factor_combination_search", lookbacks=(1, 2, 3, 4))
        with self.assertRaisesRegex(ValueError, "cross_window_leakage"):
            self.program("factor_mining", end_ns=BASE_NS + 31 * DAY_NS)
        work = self.work(self.program("factor_mining"))
        job = decode(mx.payload(work, "1" * 64, "remote_cpu"))
        for change in (
            dict(returns=[2**17] * len(job["returns"])),
            dict(items=[[0, 0, 2]]),
            dict(n=10**6),
            dict(task="tensor_expression"),
        ):
            with self.subTest(change=sorted(change)):
                with self.assertRaises(ValueError):
                    matrix_worker.compute(encode(dict(job, **change)))
        with self.assertRaises(ValueError):
            matrix_worker.compute(mx.payload(work, "1" * 64, "cuda_fallback"))

    def test_gpu_engine_never_falls_back_to_cpu(self):
        work = self.work(self.program("factor_correlation"))
        data = mx.payload(work, "2" * 64, "remote_gpu")
        if find_spec("torch") is not None:
            torch = import_module("torch")
            if torch.cuda.is_available():
                calc = mx.verify_result(
                    work, "2" * 64, "remote_gpu", matrix_worker.compute(data), 1
                )
                cpu = mx.local(work, attempt="2" * 64)
                self.assertEqual(calc.rows, cpu.rows)
                self.assertGreater(calc.peak_cuda_bytes, 0)
                return
        with self.assertRaises((RuntimeError, ImportError)):
            matrix_worker.compute(data)


class DispatchTest(Base):
    def program(self, request):
        return mx.MatrixProgram.from_plan(request, WORKER)

    def dispatch(self, request, program=None, **kwargs):
        disp = self.f._make_dispatcher(
            program=self.program(request) if program is None else program, **kwargs
        )
        return disp, disp.dispatch_plan(
            request, catalog_envelopes=self.catalog(), now_ts=self.f.now_ts
        )

    def test_simulated_end_to_end_for_each_matrix_task(self):
        plans = {
            "factor_mining": dict(shards=2, count=4),
            "factor_correlation": dict(shards=2, count=6),
            "factor_combination_search": dict(shards=3, count=40),
        }
        for task, plan in plans.items():
            shards, count = plan["shards"], plan["count"]
            with self.subTest(task=task):
                request = self.request(task, shards=shards)
                disp, outcome = self.dispatch(request)
                self.assertEqual(outcome.status, "simulation_complete")
                report = outcome.result_manifest
                assert report is not None and report.matrix is not None
                self.assertEqual(report.purpose, "matrix_compute")
                self.assertEqual(report.completed_shards, shards)
                self.assertEqual(report.matrix["task"], task)
                self.assertEqual(report.matrix["items"], count)
                self.assertEqual(report.observations, 4 * 7)
                self.assertIsNone(report.total_units)
                self.assertEqual(report.engines, ("remote_cpu",) * shards)
                self.assertFalse(self.f.holdout_data.get_calls)
                for receipt in outcome.shard_receipts.values():
                    self.assertEqual(
                        ShardExecutionReceipt.from_bytes(receipt.to_bytes()), receipt
                    )
                    self.assertIsNone(receipt.primary_metric_value)
                winners = list(outcome.shard_receipts.values())
                _, dupes, merged = deduplicate_and_merge_shard_receipts(
                    request,
                    split_v4_plan_into_shards(request),
                    winners + winners[:1],
                )
                self.assertEqual((dupes, merged), (1, report))
                rows = list(
                    execution_receipts.records(disp.session_ledger.db_path, "synthetic")
                )
                self.assertEqual({r["compute_type"] for r in rows}, {"matrix_compute"})
                self.assertFalse(any(r["computation_verified"] for r in rows))
                stored = self.f.research_out.get_bytes(
                    f"{disp.scope}reports/{request.key}.json", max_bytes=131072
                )
                self.assertEqual(
                    stored, encode({**report.to_dict(), "simulated": True})
                )

    def test_refusals_allocate_nothing_and_charge_nothing(self):
        request = self.request("factor_mining", shards=1)
        program = self.program(request)
        wide = self.request("factor_mining", shards=5)
        cases = (
            (request, replace(program, plan_digest="b" * 64)),
            (request, replace(program, lookbacks=(2,))),
            (wide, self.program(wide)),
        )
        for plan, prog in cases:
            with self.subTest(plan=plan.key[:8]):
                _, outcome = self.dispatch(plan, program=prog)
                self.assertEqual(outcome.status, "program_required")
                self.assertEqual(outcome.colab_sessions_allocated, 0)
        _, outcome = self.dispatch(wide, program=self.program(wide))
        self.assertIn("over_request", outcome.restriction_reason or "")
        # No grant at all: refused before any session or charge.
        _, outcome = self.dispatch(request, policy_grant=None, policy_ledger=None)
        self.assertEqual(outcome.status, "blocked_policy")
        self.assertEqual(self.f.colab_cli.new_calls, 0)
        self.assertEqual(self.charges(), 0)
        self.assertFalse(self.f.research_out.put_calls)

    def test_gpu_only_plan_fails_closed_without_cpu_fallback(self):
        f = self.f
        request = replace(
            self.request("factor_mining", shards=1),
            compute="gpu_only",
            gpu_policy=replace(
                f._build_gpu_v4_request().gpu_policy, preferred_tiers=("T4",)
            ),
        )
        disp = f._make_dispatcher(program=self.program(request))
        # The isolated worker has no CUDA runtime, so the GPU kernel must fail.
        with self.assertRaises(CalledProcessError):
            disp.dispatch_plan(
                request, catalog_envelopes=self.catalog(), now_ts=f.now_ts
            )
        self.assertEqual(
            [
                (s.allocated_tier, s.stop_reason)
                for s in disp.session_ledger.list_sessions()
            ],
            [("T4", "abnormal_exit")],
        )
        self.assertFalse(
            any("/shards/" in x or "/reports/" in x for x in f.research_out.put_calls)
        )

    def test_revocation_during_compute_publishes_no_result(self):
        request = self.request("factor_correlation", shards=1)
        f = self.f
        original = mx.remote

        def revoke(*args, **kwargs):
            out = original(*args, **kwargs)
            f.policy_ledger.revoke_policy(f.policy.policy_id, now_ts=f.now_ts)
            return out

        with (
            patch.object(mx, "remote", revoke),
            self.assertRaisesRegex(ColabDispatcherError, "revoked"),
        ):
            self.dispatch(request)
        self.assertEqual(len(f.colab_cli.stop_calls), 1)
        self.assertFalse(
            any("/shards/" in x or "/reports/" in x for x in f.research_out.put_calls)
        )

    def test_recovery_reuses_verified_shards_and_refuses_lost_receipts(self):
        request = self.request("factor_mining", shards=2)
        disp, first = self.dispatch(request)
        again = disp.dispatch_plan(
            request, catalog_envelopes=self.catalog(), now_ts=self.f.now_ts
        )
        self.assertEqual(again.result_manifest, first.result_manifest)
        self.assertEqual(self.f.colab_cli.new_calls, 2)
        (proof, *_) = sorted(disp.session_ledger.db_path.parent.glob("verified-*.json"))
        self.assertEqual(decode(proof.read_bytes())["schema"], "verified-matrix.v1")
        with (
            patch.object(
                disp.arbitrator, "list_committed_shard_receipts", return_value=()
            ),
            self.assertRaisesRegex(
                ColabDispatcherError, "missing remote computation receipt"
            ),
        ):
            disp.dispatch_plan(
                request,
                catalog_envelopes=self.catalog(),
                now_ts=self.f.now_ts + disp.lease_ttl_seconds + 1,
            )
        self.assertEqual(self.f.colab_cli.new_calls, 2)

    def test_wrong_result_from_session_is_never_accepted(self):
        request = self.request("factor_mining", shards=1)
        f = self.f

        def wrong(session, remote_path, local_path, **kwargs):
            local_path.write_bytes(encode({"shard_id": "shard-00", "tier": "CPU"}))

        with (
            patch.object(f.colab_cli, "download_file", wrong),
            self.assertRaises(ValueError),
        ):
            self.dispatch(request)
        self.assertEqual(len(f.colab_cli.stop_calls), 1)
        self.assertFalse(
            any("/shards/" in x or "/reports/" in x for x in f.research_out.put_calls)
        )

    def test_remote_transfer_requires_hosted_venue_and_pinned_worker(self):
        request = self.request("factor_mining", shards=1)
        program = self.program(request)
        work = mx.Work(
            program=program,
            experiment="c" * 64,
            index=0,
            shards=1,
            manifests=(),
            venue="local_worker",
            n=1,
            t=3,
            returns=(1, 2, 3),
            series=((0, 1, 2),),
            starts=(0,),
            items=((0, 0, 1),),
        )
        with TemporaryDirectory() as tmp, self.assertRaises(ValueError):
            mx.remote(
                work,
                cli=self.f.colab_cli,
                session="test",
                scratch=Path(tmp),
                timeout=10,
                gpu=False,
            )
        self.assertEqual(self.f.colab_cli.new_calls, 0)
        self.assertEqual(self.charges(), 0)


if __name__ == "__main__":
    unittest.main()
