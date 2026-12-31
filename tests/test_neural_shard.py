"""Exercises production and local routes using offline, synthetic snapshots only."""

from dataclasses import replace
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.data_layer.research_drive_snapshot import (
    LocalDirectoryTransport,
    pull_research_partitions,
    RemoteSnapshotIntegrityError,
)
from fertile_finance.domain import hosted_neural as nn
from fertile_finance.domain import hosted_neural_kernel as kernel
from fertile_finance.runtime.research import (
    execution_receipts,
    neural_sim as sim,
    neural_shard as n,
)
from fertile_finance.runtime.research.colab_dispatcher import (
    ShardExecutionReceipt,
    split_v4_plan_into_shards,
    ColabDispatcherError,
    deduplicate_and_merge_shard_receipts,
)
from neural_sim_demo import fixture
import test_colab_parallel_dispatcher_and_leases as fake


class Simulation(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.plan, self.manifest, self.closes = fixture(self.root)
        self.program = sim._program(self.root, self.plan)

    def approve(self):
        sim.approve(self.root, self.plan, confirm_local_simulation=True)

    def dispatch(self):
        return sim.run(self.root, self.plan.key)

    def with_instrument(self, instrument):
        search = self.plan.search_space
        grid = dict(search.param_grid, instrument=(instrument,))
        return replace(
            self.plan, search_space=replace(search, param_grid=tuple(grid.items()))
        )

    def test_listing_root_does_not_identify_a_series(self):
        with self.assertRaises(ValueError):
            sim.approve(
                self.root, self.with_instrument("DEMO"), confirm_local_simulation=True
            )
        self.assertFalse((self.root / "approvals").exists())

    def test_controller_can_read_the_catalog_id_without_publisher_packages(self):
        plan = replace(
            self.with_instrument("etf:DEMO:XNAS"), execution_venue="hosted_colab"
        )
        script = """
import sys
sys.path.insert(0, sys.argv[1])
from fertile_finance.core.study_v4 import StudyRequestV4
from fertile_finance.runtime.research.neural_shard import configurations
configurations(StudyRequestV4.compile(sys.stdin.buffer.read()))
"""
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-S",
                "-c",
                script,
                str(Path(__file__).resolve().parents[1] / "python"),
            ],
            input=plan.canonical_bytes(),
            check=True,
            timeout=30,
        )

    def test_catalog_ids_are_exact_and_option_roots_are_not_contracts(self):
        for instrument in (
            "STOCK:DEMO:XNAS",
            "stock:demo:XNAS",
            "stock:DEMO:xnas",
            "stock:DEMO:",
            "stock:DEMO:XNAS:EXTRA",
            "option:DEMO:OPRA",
        ):
            with self.subTest(instrument=instrument), self.assertRaises(ValueError):
                n.configurations(self.with_instrument(instrument))
        # A fully specified but different listing cannot reuse the old snapshot.
        other = self.with_instrument("stock:DEMO:XNYS")
        n.configurations(other)
        with self.assertRaises(ValueError):
            sim.approve(self.root, other, confirm_local_simulation=True)
        self.assertFalse((self.root / "approvals").exists())

    def test_explicit_approval_and_replay_across_instances(self):
        with self.assertRaises(ValueError):
            sim.approve(self.root, self.plan, confirm_local_simulation=False)
        self.approve()
        self.approve()
        with patch.object(
            sim._LocalSessions, "upload_file", side_effect=AssertionError
        ):
            summary = self.dispatch()
        self.assertEqual(summary["status"], "simulation_complete")
        self.assertTrue(summary["simulated"])
        self.assertEqual(summary["sessions_started"], 2)
        self.assertTrue(
            summary["model_path"].startswith("out/simulation/computations/")
        )
        report = decode((self.root / summary["report_path"]).read_bytes())
        self.assertEqual(report["observations"], 40)
        self.assertEqual(report["training"]["validation_samples"], 18)
        self.assertEqual(report["engines"], ["local_cpu", "local_cpu"])
        self.assertEqual(len(report["training"]["candidates"]), 2)
        self.assertEqual(report["training"]["model_sha256"], summary["model_sha256"])
        self.assertIsNone(report["total_units"])
        self.assertFalse(summary["meets_threshold"])
        nn.validate(
            decode((self.root / summary["model_path"]).read_bytes()),
            expected_sha256=summary["model_sha256"],
            closes=self.closes,
        )
        self.assertEqual(self.dispatch(), dict(summary, sessions_started=0))
        receipts = list(
            execution_receipts.records(
                self.root / "state" / "colab_sessions.sqlite", "synthetic"
            )
        )
        self.assertEqual(len(receipts), 2)
        for row in receipts:
            self.assertEqual(row["compute_type"], "neural_training")
            self.assertFalse(row["computation_verified"])
            self.assertTrue(row["release_confirmed"] and row["simulated"])
        self.assertFalse(list((self.root / "state" / "scratch").iterdir()))
        proof = self.root / "approvals" / (self.plan.key + ".json")
        proof.write_bytes(encode({**decode(proof.read_bytes()), "simulated": False}))
        with self.assertRaises(ValueError):
            self.dispatch()

    def test_model_and_receipt_rewrites_and_missing_local_proof(self):
        self.approve()
        summary = self.dispatch()
        for path in (
            self.root / summary["model_path"],
            next((self.root / "out").rglob("receipt-*.json")),
            next((self.root / "state").glob("verified-*.json")),
        ):
            original = path.read_bytes()
            path.write_bytes(encode({**decode(original), "bogus": True}))
            with (
                self.subTest(path=path.name),
                self.assertRaises(
                    (ValueError, ColabDispatcherError, RemoteSnapshotIntegrityError)
                ),
            ):
                self.dispatch()
            path.write_bytes(original)
        self.assertEqual(self.dispatch()["sessions_started"], 0)

    def test_no_bad_sources_or_ambiguous_panels(self):
        plan = self.plan
        shard = split_v4_plan_into_shards(plan)[0]
        source = pull_research_partitions(
            LocalDirectoryTransport(self.root / "dev"),
            self.program.ref,
            execution_venue="local_worker",
        )
        rows = source.rows
        for changed in (
            replace(source, frequency="1m"),
            replace(source, manifest_digest="sha256:" + "f" * 64),
            replace(source, execution_venue="hosted_colab"),
            replace(source, rows=rows[:-1]),
        ):
            with self.assertRaises(ValueError):
                n.bind(self.program, changed, shard)
        for fields in (
            dict(gap_status="missing"),
            dict(instrument_id="OTHER"),
            dict(corporate_action_revision="other"),
            dict(recorded_ts_ns=int(plan.as_of_ns) + 1),
            dict(close_px=None),
            dict(
                first_available_ts_ns=rows[1]["exchange_ts_ns"],
                recorded_ts_ns=rows[1]["exchange_ts_ns"],
            ),
        ):
            with self.assertRaises(ValueError):
                n.bind(
                    self.program,
                    replace(source, rows=({**rows[0], **fields}, *rows[1:])),
                    shard,
                )
        for changed in (
            replace(plan, execution_venue="hosted_colab"),
            replace(
                plan,
                search_space=replace(
                    plan.search_space, architecture_id="gru_sequence_v1"
                ),
            ),
            replace(plan, search_space=replace(plan.search_space, method="random")),
        ):
            with self.assertRaises(ValueError):
                sim.approve(self.root, changed, confirm_local_simulation=True)
        work = n.bind(self.program, source, shard)
        job = n.payload(work, "1" * 64, "local_cpu")
        body = decode(job)
        self.assertEqual(
            set(body), {"schema", "attempt", "input", "engine", "x", "y", "trials"}
        )
        self.assertEqual(len(body["x"]), 40)
        self.assertNotIn(b"DEMO", job)
        raw = kernel.compute(job)
        data = decode(raw)
        data["weights"][0]["output"][0][0] += 1
        for bogus in (
            encode(data),
            b"{}",
            b"",
            encode(dict(decode(raw), peak_cuda_bytes=10)),
            raw + b" ",
        ):
            with self.assertRaises(ValueError):
                n.verify_result(work, "1" * 64, "local_cpu", bogus, 1)
        with self.assertRaises(ValueError):
            n.verify_result(work, "2" * 64, "local_cpu", raw, 1)

    def test_process_failure_releases_all_local_sessions(self):
        self.approve()
        with (
            patch.object(n, "execute_local", side_effect=RuntimeError("failed")),
            self.assertRaises(RuntimeError),
        ):
            self.dispatch()
        rows = list(
            execution_receipts.records(
                self.root / "state" / "colab_sessions.sqlite", "synthetic"
            )
        )
        self.assertTrue(rows)
        self.assertTrue(
            all(r["status"] == "failed" and r["release_confirmed"] for r in rows)
        )
        self.assertFalse(list((self.root / "out").rglob("receipt-*.json")))
        self.assertFalse(list((self.root / "state" / "scratch").iterdir()))


class RemoteProtocol(unittest.TestCase):
    """The CLI double implements all remote operations on a disposable local filesystem."""

    def setUp(self):
        f = self.f = fake.ColabParallelDispatcherAndLeasesTest()
        self.addCleanup(f.doCleanups)
        f.setUp()
        plan, manifest, self.closes = fixture(f.root, hosted=True, dev=f.dev_data)
        self.plan = replace(plan, execution_venue="hosted_colab")
        self.program = n.NeuralProgram(
            self.plan,
            digest(n.worker_bytes()),
            manifest.manifest_digest[7:],
            digest(n.probe_bytes()),
        )

    def test_mock_transport_replay_and_isolation(self):
        f = self.f
        # Exercise pinned preflight in a real isolated process via the CLI double.
        d = f._make_dispatcher(
            program=self.program, required_packages=(), simulated_host_probe=None
        )
        result = d.dispatch_plan(self.plan)
        self.assertEqual(result.completed_shards, 2)
        self.assertEqual(f.colab_cli.exec_calls, 4)
        self.assertEqual(
            set(f.colab_cli.uploaded_filenames),
            {"neural.probe.json", "neural.input.json"},
        )
        self.assertEqual(len(f.colab_cli.stop_calls), 2)
        model = n.read_model(d, self.plan, result)
        nn.validate(model, closes=self.closes)
        self.assertEqual(model, nn.train(self.closes, **n.configurations(self.plan)[1]))
        self.assertFalse(f.holdout_data.get_calls)
        replay = d.dispatch_plan(self.plan)
        self.assertEqual(replay.colab_sessions_allocated, 0)
        self.assertEqual(n.read_model(d, self.plan, replay), model)
        rows = sorted(result.shard_receipts.values(), key=lambda r: r.shard_index)
        for row in rows:
            self.assertEqual(ShardExecutionReceipt.from_bytes(row.to_bytes()), row)
            self.assertIsNone(row.net_return)
            with self.assertRaises(ColabDispatcherError):
                replace(row, purpose="column_sum")
        shards = split_v4_plan_into_shards(self.plan)
        _, duplicates, report = deduplicate_and_merge_shard_receipts(
            self.plan, shards, rows * 2
        )
        self.assertEqual((duplicates, report), (2, result.result_manifest))
        self.assertFalse(
            n.selection(self.plan, [r.computation for r in rows])["meets_threshold"]
        )
        path = d.scope + rows[0].storage_relpath()
        d.research_out.put_bytes(
            path, replace(rows[0], bytes_pulled=1).to_bytes(), immutable=False
        )
        with self.assertRaises(ValueError):
            n.read_model(d, self.plan, result)

    def test_unauthorized_host_and_changed_manifest_blocked_before_session(self):
        f = self.f
        with self.assertRaises(ValueError):
            replace(self.program, probe_sha256="0" * 64)
        changed = replace(self.program, manifest_sha256="0" * 64)
        d = f._make_dispatcher(program=changed)
        with self.assertRaises(ValueError):
            d.dispatch_plan(self.plan)
        d = f._make_dispatcher(
            program=self.program, policy_grant=None, policy_ledger=None
        )
        self.assertEqual(d.dispatch_plan(self.plan).status, "blocked_policy")
        self.assertEqual(f.colab_cli.new_calls, 0)

    def test_bad_host_reply_blocks_training_and_releases(self):
        f = self.f
        d = f._make_dispatcher(
            program=self.program, required_packages=(), simulated_host_probe=None
        )

        def fake_reply(session, path, dest, **kwargs):
            dest.write_bytes(b"{}")

        with (
            patch.object(f.colab_cli, "download_file", fake_reply),
            self.assertRaises(ValueError),
        ):
            d.dispatch_plan(self.plan)
        self.assertEqual(len(f.colab_cli.stop_calls), 2)
        self.assertEqual(set(f.colab_cli.uploaded_filenames), {"neural.probe.json"})
        self.assertFalse(any("/reports/" in k for k in f.research_out.put_calls))
        self.assertFalse(list(d.session_ledger.db_path.parent.glob("verified-*.json")))


if __name__ == "__main__":
    unittest.main()


class SimulationPlanIdentity(unittest.TestCase):
    """Use real published development manifests, including their original version types."""

    def setup_source(self, version):
        from fertile_finance.runtime.unified import Workspace
        from unified_fixture import seed, source

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(root, n=180, version=version)
        ws = Workspace(root)
        return ws, source(version=version)

    def build(self, q):
        import time

        return sim.make_plan(
            q.manifest,
            instrument=q.request.instrument,
            timestamps=[row[0] for row in q.sessions()[:121]],
            train_bars=86,
            validation_bars=30,
            purge_bars=5,
            warmup=8,
            hidden_dims=(1,),
            epochs=1,
            research_id="offline-identity",
            request_id="tiny-cpu",
            expires_at=int(time.time()) + 3600,
        )

    def test_builder_estimate_queue_approval_and_import_agree(self):
        from fertile_finance.core.study_v4 import StudyRequestV4
        from fertile_finance.runtime.lab_files import load
        from fertile_finance.runtime.research.agent_sdk import ResearchAgentSDK
        from fertile_finance.runtime.unified import models

        for original, wire in (("1", 1), (1, 1), ("1.0.0", "1.0.0")):
            with self.subTest(version=original):
                ws, src = self.setup_source(original)
                q = ws.query(src)
                plan = self.build(q)
                self.assertEqual(q.manifest.envelope.ref.version, original)
                loaded = StudyRequestV4.load(plan.canonical_bytes(), plan.key)
                self.assertEqual(loaded.dataset_refs[0].version, wire)
                self.assertEqual(loaded.universe_ref.version, wire)
                sdk = ResearchAgentSDK(
                    ws.root / "isolated-queue", dev_transport=ws.transport
                )
                self.assertEqual(sdk.estimate(plan)["data"]["request_digest"], plan.key)
                self.assertEqual(
                    sdk.submit(plan, mode="publish")["data"]["digest"], plan.key
                )
                self.assertTrue(sdk.track(plan.key)["ok"])
                sim.approve(ws.root, plan, confirm_local_simulation=True)
                first = sim.run(ws.root, plan.key)
                self.assertEqual(first["sessions_started"], 1)
                self.assertEqual(
                    sim.run(ws.root, plan.key), dict(first, sessions_started=0)
                )
                models.import_simulation(
                    ws.root, q, plan.key, id="tiny", version="1.0.0"
                )
                record = load(ws.root / "models" / "tiny" / "1.0.0" / "record.json")
                self.assertEqual(record["data"]["version"], original)
                self.assertEqual(record["metadata"]["digest"], first["model_sha256"])

    def test_input_identity_and_existing_approval_are_not_interchangeable(self):
        from fertile_finance.core.study_v4 import StudyRequestV4
        from fertile_finance.runtime.unified import models

        ws, src = self.setup_source("1")
        q = ws.query(src)
        plan = StudyRequestV4.compile(self.build(q).canonical_bytes())
        legacy = replace(plan, universe_ref=q.ref, dataset_refs=(q.ref,))
        self.assertNotEqual(plan.key, legacy.key)
        with self.assertRaises(ValueError):
            sim.approve(ws.root, legacy, confirm_local_simulation=True)
        self.assertFalse((ws.root / "approvals").exists())
        sim.approve(ws.root, plan, confirm_local_simulation=True)
        approval = ws.root / "approvals" / (plan.key + ".json")
        original = approval.read_bytes()
        with self.assertRaises((ValueError, FileNotFoundError)):
            sim.run(ws.root, legacy.key)
        first = sim.run(ws.root, plan.key)
        self.assertEqual(approval.read_bytes(), original)
        model = decode((ws.root / first["model_path"]).read_bytes())
        payload = plan.to_canonical_dict()
        ref = payload["universe_ref"]
        for wrong in (
            q.ref.to_dict(),
            dict(ref, version="2"),
            dict(ref, version=True),
            dict(ref, id="synthetic/other"),
            dict(ref, digest="sha256:" + "a" * 64),
        ):
            changes = [dict(universe_ref=wrong), dict(dataset_refs=[wrong])]
            if wrong != q.ref.to_dict():
                changes.append(dict(universe_ref=wrong, dataset_refs=[wrong]))
            for fields in changes:
                with (
                    self.subTest(fields=fields),
                    self.assertRaisesRegex(ValueError, "prefix"),
                ):
                    models._import(
                        ws.root,
                        q,
                        model,
                        id="changed",
                        version="1.0.0",
                        expected_sha256=first["model_sha256"],
                        loss_limit="1",
                        venue="simulated_colab",
                        plan={**payload, **fields},
                    )

    def test_prior_unified_registration_resumes_without_rewriting_frozen_evidence(self):
        from fertile_finance.runtime.unified import neural
        from test_unified_forecasts import ARGS, REVIEW

        ws, src = self.setup_source("1")
        original = sim.make_plan

        def old_builder(manifest, **kwargs):
            built = original(manifest, **kwargs)
            ref = manifest.envelope.ref
            return replace(built, universe_ref=ref, dataset_refs=(ref,))

        args = {**ARGS, "venue": "simulated_colab"}
        with patch.object(sim, "make_plan", side_effect=old_builder):
            job = ws.plan_neural(src, **args)
            first = neural.simulate(ws, job.key, confirm_local_simulation=True)
        pending = ws.study("forecast").pending()
        assert pending is not None
        self.assertEqual(pending["plan"]["program"]["universe_ref"]["version"], "1")
        model = (
            ws.root / "models" / "forecast" / first["ref"]["version"] / "record.json"
        )
        original_record = model.read_bytes()
        with self.assertRaisesRegex(ValueError, "different intent"):
            ws.plan_neural(src, **{**args, "epochs": 3})
        self.assertEqual(ws.plan_neural(src, **args).key, job.key)
        self.assertEqual(ws.study("forecast").pending(), pending)
        again = neural.simulate(ws, job.key, confirm_local_simulation=True)
        self.assertEqual(again, dict(first, sessions_started=0))
        received = ws.test_neural(job.key)
        received.review(**REVIEW)
        replay = ws.replay_neural(
            "forecast",
            1,
            change="cost",
            hypothesis="cost effect",
            expected="identical model",
            method="no fees",
            cost_bps="0",
            effects={"volatility": ("risk_cap", "0.02")},
        )
        self.assertEqual(replay.metrics["model"], received.metrics["model"])
        self.assertEqual(model.read_bytes(), original_record)
