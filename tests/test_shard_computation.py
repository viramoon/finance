"""No cloud sessions. The CLI double runs the pinned worker in an isolated subprocess."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_v4 import StudyV4Error
from fertile_finance.data_layer.research_drive_snapshot import ScopedPullResult
from fertile_finance.runtime.research import (
    execution_receipts,
    shard_compute,
    shard_worker,
)
from fertile_finance.runtime.research.colab_dispatcher import (
    ColabDispatcherError,
    ShardExecutionReceipt,
    ShardStepContext,
    _default_shard_step_kernel,
    deduplicate_and_merge_shard_receipts,
    split_v4_plan_into_shards,
)
from fertile_finance.runtime.research.shard_compute import (
    ColumnProgram,
    bind,
    local,
    payload,
    verify_result,
)
from fertile_finance.runtime.research.colab_reaper import ColabQuotaExceededError
import test_colab_parallel_dispatcher_and_leases as fixtures


class ComputeTest(unittest.TestCase):
    def setUp(self):
        f = fixtures.ColabParallelDispatcherAndLeasesTest()
        self.addCleanup(f.doCleanups)
        f.setUp()
        self.f = f
        self.request = f._build_gpu_v4_request(
            compute="cpu",
            cpu_fallback=False,
            max_parallel_shards=1,
            trials=1,
            min_block_shape=(32, 16),
            preferred_tiers=(),
            estimated_vram_mb=0,
            allow_chunk_downsize=False,
        )
        self.program = ColumnProgram(
            self.request.key,
            f.bars_ref,
            "close_px",
            digest(shard_compute.worker_bytes()),
        )
        self.source = ScopedPullResult(
            f.bars_ref,
            "sha256:" + "a" * 64,
            "hosted_colab",
            "matrix",
            ("close_px",),
            ("p",),
            (),
            10,
            ({"close_px": Decimal("101")},),
            {},
        )
        self.experiment = "c" * 64

    def work(self, source):
        return bind(self.program, source, experiment=self.experiment, index=0, shards=1)

    def test_explicit_input_contract_no_phantom_sample(self):
        for rows, reason in (
            ((), "empty_input"),
            ((dict(close=Decimal(101)),), "missing_column"),
            ((dict(bid_px=Decimal(101)),), "missing_column"),
            ((dict(close_px=None),), "no_valid_rows"),
            ((dict(close_px=Decimal(3), gap_status="gap"),), "no_valid_rows"),
            ((dict(close_px=Decimal("1.0000001")),), "excess_precision"),
            ((dict(close_px=Decimal("NaN")),), "invalid_cell"),
        ):
            with self.assertRaisesRegex(ValueError, reason):
                self.work(replace(self.source, rows=rows))
        for rows, total, n in (
            ((), 0, 0),
            (({"bid_px": Decimal(12)},), 0, 0),
            (self.source.rows, 101, 1),
        ):
            from types import SimpleNamespace

            ctx = SimpleNamespace(
                pulled_results={"a": replace(self.source, rows=rows)},
                step_index=0,
                total_steps=1,
            )
            self.assertEqual(
                _default_shard_step_kernel(cast(ShardStepContext, ctx)),
                (Decimal(total), n),
            )

    def test_regular_and_legacy_bar_labels_are_equivalent_across_shards(self):
        for labels in (
            ("bar", "bar"),
            ("regular_bar", "regular_bar"),
            ("bar", "regular_bar"),
        ):
            rows = tuple(
                {"close_px": Decimal("120.75") + i, "gap_status": labels[i % 2]}
                for i in range(4)
            )
            rows += (
                {"close_px": Decimal("999"), "gap_status": "gap"},
                {"close_px": None, "gap_status": "regular_bar"},
            )
            for count in (1, 2):
                result = [
                    local(
                        bind(
                            self.program,
                            replace(self.source, rows=rows),
                            experiment=self.experiment,
                            index=i,
                            shards=count,
                        ),
                        attempt="7" * 64,
                    )
                    for i in range(count)
                ]
                self.assertEqual(sum(r.observations for r in result), 4)
                self.assertEqual(sum(r.rejected for r in result), 2)
                self.assertEqual(sum(r.total_units for r in result), 489_000_000)
        with self.assertRaisesRegex(ValueError, "excess_precision"):
            self.work(
                replace(
                    self.source,
                    rows=(
                        {"close_px": Decimal("0.0000001"), "gap_status": "regular_bar"},
                    ),
                )
            )

    def test_local_reference_independent_remote_reduction_and_attempt_binding(self):
        first = self.work(self.source)
        other = self.work(replace(self.source, rows=({"close_px": Decimal(203)},)))
        self.assertNotEqual(first.key, other.key)
        cli = self.f.colab_cli
        for work, value in ((first, 101), (other, 203)):
            session = f"research-{value:016d}"
            cli.create_session(session, device="CPU", pre_existing_endpoints=())
            self.addCleanup(cli.stop_session, session)
            own = local(work, attempt="3" * 64)
            with TemporaryDirectory() as tmp:
                result = shard_compute.remote(
                    work,
                    cli=cli,
                    session=session,
                    scratch=Path(tmp),
                    timeout=30,
                    gpu=False,
                )
            self.assertEqual((own.engine, result.engine), ("local_cpu", "remote_cpu"))
            self.assertEqual(own.total_units, value * 10**6)
            self.assertEqual(result.value_digest, own.value_digest)
        attempt = "4" * 64
        raw = shard_worker.compute(payload(first, attempt, "remote_cpu"))
        for bad in (
            b"",
            encode({}),
            encode(dict(decode(raw), status="aborted")),
            encode(dict(decode(raw), count=0)),
            encode(dict(decode(raw), total=0)),
            shard_worker.compute(payload(first, "5" * 64, "remote_cpu")),
            shard_worker.compute(payload(other, attempt, "remote_cpu")),
        ):
            with self.assertRaises(ValueError):
                verify_result(first, attempt, "remote_cpu", bad, 1)
        with self.assertRaises(ValueError):
            verify_result(first, attempt, "remote_gpu", raw, 1)
        with self.assertRaises(ValueError):
            replace(own, total_units=3)

    def test_production_no_program_no_allocation(self):
        f = self.f
        disp = f._make_dispatcher(simulated_host_probe=None)
        result = disp.dispatch_plan(
            self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
        )
        self.assertEqual(
            (result.status, result.colab_sessions_allocated), ("program_required", 0)
        )
        self.assertEqual(f.colab_cli.new_calls, 0)
        self.assertIsNone(result.result_manifest)
        self.assertFalse(f.research_out.put_calls)
        self.assertEqual(
            f.policy_ledger.db.execute("SELECT count(*) FROM usage_charges").fetchone(),
            (0,),
        )

    def test_program_cannot_override_execution_venue(self):
        f = self.f
        for venue in ("local_worker", "research_node"):
            request = replace(self.request, execution_venue=venue)
            disp = f._make_dispatcher(
                program=replace(self.program, plan_digest=request.key),
            )
            with self.assertRaisesRegex(StudyV4Error, "hosted_colab"):
                disp.dispatch_plan(
                    request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
                )
            self.assertFalse(disp.session_ledger.list_sessions())
        self.assertEqual(f.colab_cli.new_calls, 0)
        self.assertFalse(f.research_out.put_calls)
        self.assertEqual(
            f.policy_ledger.db.execute("SELECT count(*) FROM usage_charges").fetchone(),
            (0,),
        )

    def test_queue_isolates_invalid_expired_and_non_hosted_plans(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        expired = replace(
            self.request, budget=replace(self.request.budget, expires_at=f.now_ts)
        )
        for i, raw in enumerate(
            (
                b"{",
                b"x" * 65_537,
                encode({"policy_grant": {}}),
                expired.canonical_bytes(),
                replace(self.request, execution_venue="local_worker").canonical_bytes(),
                replace(
                    self.request, execution_venue="research_node"
                ).canonical_bytes(),
                self.request.canonical_bytes(),
            )
        ):
            f.research_in.put_bytes(f"plans/p{i}.json", raw)
        (result,) = disp.poll_research_in_queue(
            catalog_envelopes=f._catalog(), now_ts=f.now_ts
        )
        self.assertEqual(result.plan_digest, self.request.key)
        self.assertEqual(result.status, "simulation_complete")
        self.assertEqual(f.colab_cli.new_calls, 1)
        with (
            patch.object(disp, "dispatch_plan", side_effect=ValueError("bad result")),
            self.assertRaisesRegex(ValueError, "bad result"),
        ):
            disp.poll_research_in_queue(catalog_envelopes=f._catalog(), now_ts=f.now_ts)

    def test_redelivery_before_first_result_cannot_allocate_twice(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        original = f.colab_cli.create_session

        def run():
            return disp.dispatch_plan(
                self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
            )

        def redeliver(*args, **kwargs):
            with patch.object(f.colab_cli, "create_session", original):
                self.assertEqual(run().status, "in_progress")
            return original(*args, **kwargs)

        with patch.object(f.colab_cli, "create_session", redeliver):
            first = run()
        self.assertEqual(first.status, "simulation_complete")
        self.assertEqual(run().result_manifest, first.result_manifest)
        self.assertEqual(len(disp.session_ledger.list_sessions()), 1)
        self.assertEqual(f.colab_cli.new_calls, 1)
        self.assertEqual(
            f.policy_ledger.db.execute("SELECT state FROM usage_charges").fetchall(),
            [("settled",)],
        )

    def test_lease_expiry_does_not_release_an_active_session(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        ledger = disp.session_ledger

        def reserve(name, now):
            ledger.reserve_session(
                session_name=name,
                account_digest=disp.account_digest,
                plan_digest=self.request.key,
                shard_id="shard-00",
                allocated_tier="CPU",
                estimated_vram_mb=0,
                reserved_cu="0",
                lease_expires_at=now + 30,
                pre_existing_endpoints=(),
                now_ts=now,
            )

        first = "research-1111111111111111"
        second = "research-2222222222222222"
        reserve(first, f.now_ts)
        with self.assertRaisesRegex(ColabQuotaExceededError, "active session"):
            reserve(second, f.now_ts + 31)
        self.assertEqual(len(ledger.list_sessions()), 1)
        ledger.mark_terminal(
            first,
            lifecycle_state="reaped",
            stop_reason="orphan_reaped_on_server",
            now_ts=f.now_ts + 32,
        )
        reserve(second, f.now_ts + 33)
        self.assertEqual(len(ledger.list_sessions()), 2)

    def test_missing_remote_receipt_cannot_reopen_a_verified_shard(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        result = disp.dispatch_plan(
            self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
        )
        self.assertEqual(result.status, "simulation_complete")
        with (
            patch.object(
                disp.arbitrator, "list_committed_shard_receipts", return_value=()
            ),
            self.assertRaisesRegex(
                ColabDispatcherError, "missing remote computation receipt"
            ),
        ):
            disp.dispatch_plan(
                self.request,
                catalog_envelopes=f._catalog(),
                now_ts=f.now_ts + disp.lease_ttl_seconds + 1,
            )
        self.assertEqual(f.colab_cli.new_calls, 1)
        self.assertEqual(len(disp.session_ledger.list_sessions()), 1)

    def test_validation_never_publishes_scores_or_normal_checkpoints(self):
        f = self.f
        disp = f._make_dispatcher()
        result = disp.dispatch_plan(
            self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
        )
        self.assertEqual(result.route, "validation_only")
        report = result.result_manifest
        assert report is not None
        self.assertEqual(
            (report.purpose, report.observations, report.total_units),
            ("validation", 0, None),
        )
        self.assertFalse(
            any(
                x.startswith(("results/", "checkpoints/", "shards/", "leases/"))
                for x in f.research_out.put_calls
            )
        )
        for receipt in result.shard_receipts.values():
            self.assertIsNone(receipt.primary_metric_value)
            self.assertIsNone(receipt.rank_ic)
            self.assertIsNone(receipt.turnover)
            self.assertIsNone(receipt.net_return)
        self.assertFalse(f.holdout_data.get_calls)

    def test_simulated_end_to_end_and_retry_dedup(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        outcome = disp.dispatch_plan(
            self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
        )
        self.assertEqual(outcome.status, "simulation_complete")
        report = outcome.result_manifest
        assert report is not None
        self.assertEqual(report.observations, 32)
        expected = sum(
            (
                Decimal(120 + i * 15 + d) + Decimal("0.75")
                for i in range(4)
                for d in range(8)
            ),
            Decimal(0),
        )
        self.assertEqual(report.total_units, expected * 10**6)
        self.assertFalse(
            any(x.startswith("results/") for x in f.research_out.put_calls)
        )
        self.assertEqual(report.engines, ("remote_cpu",))
        self.assertFalse(f.holdout_data.get_calls)
        (receipt,) = outcome.shard_receipts.values()
        self.assertEqual(ShardExecutionReceipt.from_bytes(receipt.to_bytes()), receipt)
        shards = split_v4_plan_into_shards(self.request)
        _, dupes, merged = deduplicate_and_merge_shard_receipts(
            self.request, shards, [receipt, receipt]
        )
        self.assertEqual((dupes, merged), (1, report))
        rows = list(
            execution_receipts.records(disp.session_ledger.db_path, "synthetic")
        )
        calc = receipt.computation
        assert calc is not None
        self.assertEqual(rows[0]["attempt_id"], calc.attempt)
        self.assertFalse(rows[0]["computation_verified"])
        self.assertTrue(rows[0]["simulated"])
        self.assertEqual(rows[0]["engine"], "remote_cpu")
        with self.assertRaises(ColabDispatcherError):
            replace(receipt, session_name="different")
        self.assertEqual(len(f.colab_cli.stop_calls), 1)

    def test_retry_requires_local_proof_and_rejects_rewritten_remote_receipt(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        now = f.now_ts

        def run():
            return disp.dispatch_plan(
                self.request, catalog_envelopes=f._catalog(), now_ts=now
            )

        result = run()
        (rec,) = result.shard_receipts.values()
        self.assertEqual(run().result_manifest, result.result_manifest)
        self.assertEqual(f.colab_cli.new_calls, 1)
        path = disp.scope + rec.storage_relpath()
        changed = replace(rec, bytes_pulled=rec.bytes_pulled + 1)
        f.research_out.put_bytes(path, changed.to_bytes(), immutable=False)
        with self.assertRaisesRegex(ColabDispatcherError, "local computation proof"):
            run()
        f.research_out.put_bytes(path, rec.to_bytes(), immutable=False)
        (proof,) = disp.session_ledger.db_path.parent.glob("verified-*.json")
        proof.rename(proof.with_suffix(".missing"))
        with self.assertRaisesRegex(ColabDispatcherError, "local computation proof"):
            run()
        self.assertEqual(f.colab_cli.new_calls, 1)
        self.assertEqual(len(disp.session_ledger.list_sessions()), 1)
        with TemporaryDirectory() as tmp:
            detached = Path(tmp) / "detached.json"
            detached.write_bytes(
                replace(
                    rec, vram_receipt={**rec.vram_receipt, "simulated": False}
                ).to_bytes()
            )
            detached.chmod(0o600)
            self.assertFalse(
                execution_receipts.shard_record(detached, "research")[
                    "computation_verified"
                ]
            )

    def test_interrupted_teardown_never_promotes_a_download_on_retry(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)
        with (
            patch.object(
                f.colab_cli, "stop_session", side_effect=OSError("interrupted")
            ),
            self.assertRaises(OSError),
        ):
            disp.dispatch_plan(
                self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
            )
        self.assertFalse(
            list(disp.session_ledger.db_path.parent.glob("verified-*.json"))
        )
        self.assertFalse(any("/reports/" in p for p in f.research_out.put_calls))
        with self.assertRaisesRegex(
            ColabDispatcherError, "released computation session"
        ):
            disp.dispatch_plan(
                self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
            )
        self.assertEqual(f.colab_cli.new_calls, 1)
        (session,) = disp.session_ledger.list_sessions()
        self.assertEqual(session.lifecycle_state, "tearing_down")
        self.addCleanup(f.colab_cli.stop_session, session.session_name)
        rows = list(
            execution_receipts.records(disp.session_ledger.db_path, "synthetic")
        )
        self.assertFalse(rows[0].get("computation_verified"))
        self.assertFalse(rows[0]["release_confirmed"])

    def test_metadata_only_or_aborted_execution_never_accepted(self):
        f = self.f
        disp = f._make_dispatcher(program=self.program)

        def wrong(session, remote_path, local_path, **kwargs):
            local_path.write_bytes(encode({"shard_id": "shard-00", "tier": "CPU"}))

        with (
            patch.object(f.colab_cli, "download_file", wrong),
            self.assertRaises(ValueError),
        ):
            disp.dispatch_plan(
                self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
            )
        self.assertEqual(len(f.colab_cli.stop_calls), 1)
        self.assertFalse(
            any("/shards/" in x or "/reports/" in x for x in f.research_out.put_calls)
        )
        rows = list(
            execution_receipts.records(disp.session_ledger.db_path, "synthetic")
        )
        self.assertEqual(rows[0]["status"], "failed")
        self.assertFalse(rows[0]["computation_verified"])
        self.assertTrue(rows[0]["release_confirmed"])

    def test_partitioning_does_not_repeat_input_or_round_a_weighted_sum(self):
        rows = (
            {"close_px": Decimal("1.123456")},
            {"close_px": Decimal(8)},
            {"close_px": None},
            {"close_px": Decimal("0.000001")},
        )
        parts = [
            bind(
                self.program,
                replace(self.source, rows=rows),
                experiment=self.experiment,
                index=i,
                shards=2,
            )
            for i in range(2)
        ]
        answers = [local(work, attempt="7" * 64) for work in parts]
        self.assertEqual(sum(r.observations for r in answers), 3)
        self.assertEqual(sum(r.rejected for r in answers), 1)
        self.assertEqual(sum(r.total_units for r in answers), 9_123_457)
        with self.assertRaises(ValueError):
            replace(self.program, worker_sha256="f" * 64)
        with self.assertRaises(ValueError):
            replace(self.program, column="password")
        with TemporaryDirectory() as tmp, self.assertRaises(ValueError):
            shard_compute.remote(
                replace(parts[0], venue="local_worker"),
                cli=self.f.colab_cli,
                session="test",
                scratch=Path(tmp),
                timeout=10,
                gpu=False,
            )
        self.assertEqual(self.f.colab_cli.new_calls, 0)

    def test_expired_today_and_mismatched_program_do_not_allocate(self):
        from fertile_finance.core.research_dataset import DatasetLicenseError

        f = self.f
        disp = f._make_dispatcher(program=replace(self.program, plan_digest="a" * 64))
        result = disp.dispatch_plan(
            self.request, catalog_envelopes=f._catalog(), now_ts=f.now_ts
        )
        self.assertEqual(result.status, "program_required")
        stale = replace(
            f.bars_env,
            license=replace(f.bars_env.license, expires_at_ns=f.now_ts * 10**9),
        )
        disp = f._make_dispatcher(program=self.program)
        with self.assertRaises(DatasetLicenseError):
            disp.dispatch_plan(
                self.request, catalog_envelopes=f._catalog(stale), now_ts=f.now_ts
            )
        self.assertEqual(f.colab_cli.new_calls, 0)
