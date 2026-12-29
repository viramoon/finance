"""Use real controller, reaper, local journals and fake transports only."""

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest

import test_colab_parallel_dispatcher_and_leases as fake
from fertile_finance.core.read_projection import publish_bytes
from fertile_finance.core.research_plan import decode
from fertile_finance.runtime.research.colab_dispatcher import (
    split_v4_plan_into_shards,
    ShardLeaseArbitrator,
)
from fertile_finance.runtime.research.colab_reaper import format_rfc3339_utc
from fertile_finance.runtime.research.plan_views import (
    publish_dispatcher_capacity,
    publish_held_plan,
    publish_plan_metadata,
)


def dispatch_example(root, *, kind="live", now=None):
    """Capture the two private files while a real simulated worker is executing."""
    if now is None:
        now = int(time.time())
    fixture = fake.ColabParallelDispatcherAndLeasesTest()
    fixture.setUp()
    try:
        request = fixture._build_gpu_v4_request(max_parallel_shards=1, trials=1)
        plan = Path("plan-views") / f"{request.key}.json"
        capacity = Path("capacity") / "dispatcher.v1.json"
        source = root if kind != "live" else fixture.root / "views"

        def kernel(ctx):
            if kind == "live" and not (root / plan).is_file():
                for path in (plan, capacity):
                    publish_bytes(root / path, (source / path).read_bytes())
            if kind == "failure":
                raise RuntimeError("private failure")
            return Decimal("0"), 0

        runtime = fixture._make_dispatcher(
            projection_root=source, shard_step_kernel=kernel
        )
        nodes = []
        if kind == "node":
            clock = format_rfc3339_utc
            nodes = [
                dict(
                    node_id="node-verifier",
                    gpu_model="NVIDIA T4",
                    cuda_version="12.4",
                    state="running",
                    verification_mode="hardware_verified",
                    verified_at=clock(now - 10),
                    expires_at=clock(now + 120),
                    vram_mb=16384,
                )
            ]
            claim = ShardLeaseArbitrator(fixture.research_out).try_claim_shard(
                split_v4_plan_into_shards(request)[0],
                claimant_kind="research_node_24h",
                claimant_id="node-verifier",
                lease_ttl_seconds=120,
                plan_expires_at=request.expires_at,
                now_ts=now,
            )
            assert claim.acquired
        report = runtime.reaper.reap_once(
            now_ts=now, online_research_nodes_override=nodes
        )
        publish_dispatcher_capacity(
            source, report.dispatcher_status, accepting=kind != "paused", now_ts=now
        )
        publish_plan_metadata(
            root, request.key, study_id="dispatch", round_number=2, title="合成分片"
        )
        if kind in ("held", "paused"):
            publish_held_plan(root, request, reason="approval_required", now_ts=now)
        else:
            try:
                outcome = runtime.dispatch_plan(
                    request, catalog_envelopes=fixture._catalog(), now_ts=now
                )
            except RuntimeError:
                if kind != "failure":
                    raise
            else:
                assert outcome.status == (
                    "monitoring_24h_node_leases"
                    if kind == "node"
                    else "verified_complete"
                )
        assert not fixture.holdout_data.get_calls
        return request, plan, capacity
    finally:
        fixture.doCleanups()


class DispatchViews(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))

    def test_lease_while_running_is_not_a_research_score(self):
        request, plan, capacity = dispatch_example(self.root)
        row = decode((self.root / plan).read_bytes())
        self.assertEqual(row["canonical"], request.canonical_json)
        self.assertEqual(row["status"], "running")
        self.assertEqual(row["completed_shards"], 0)
        self.assertEqual(row["total_shards"], 1)
        self.assertEqual(row["failed_shards"], 0)
        cap = decode((self.root / capacity).read_bytes())
        self.assertEqual(cap["dispatcher"]["active_colab_sessions"], 1)
        self.assertEqual(
            cap["dispatcher"]["active_plans"][0]["active_venue_tier"], "T4"
        )
        self.assertTrue(
            cap["dispatcher"]["active_plans"][0]["lease_expires_at"]
            > row["observed_at"]
        )
        self.assertNotIn("matrix_finding", row)
        self.assertNotIn("session_name", str(row))
        self.assertNotIn("drive_dev_data", str(row))
        self.assertNotIn("endpoint", str(cap))
        self.assertIsNone(
            publish_held_plan(
                self.root, request, reason="expired", now_ts=row["observed_at"] + 1
            )
        )
        self.assertEqual(decode((self.root / plan).read_bytes()), row)

    def test_terminal_outcome_survives_later_holds_and_revocation(self):
        request, plan, capacity = dispatch_example(self.root, kind="finished")
        row = decode((self.root / plan).read_bytes())
        self.assertEqual(row["completed_shards"], 1)
        self.assertEqual(row["bindings"], [])
        cap = decode((self.root / capacity).read_bytes())
        self.assertNotIn("active_plans", cap["dispatcher"])
        for reason in ("approval_required", "/tmp/private", "unknown"):
            self.assertIsNone(
                publish_held_plan(
                    self.root, request, reason=reason, now_ts=row["observed_at"] + 1
                )
            )
            self.assertEqual(decode((self.root / plan).read_bytes()), row)
        publish_held_plan(
            self.root, request, reason="revoked", now_ts=row["observed_at"] + 2
        )
        self.assertEqual(
            decode((self.root / plan).read_bytes()), {**row, "withheld": True}
        )

    def test_operator_pause_and_independent_node_observation(self):
        request, plan, capacity = dispatch_example(self.root, kind="paused")
        self.assertEqual(
            decode((self.root / capacity).read_bytes())["dispatcher"]["status"],
            "disabled",
        )
        self.assertEqual(
            decode((self.root / plan).read_bytes())["status"], "approval_required"
        )
        self.assertIsNone(
            publish_held_plan(self.root, request, reason="U123", now_ts=1)
        )
        _, _, node_cap = dispatch_example(self.root / "node", kind="node")
        cap = decode((self.root / "node" / node_cap).read_bytes())
        self.assertNotIn("active_plans", cap["dispatcher"])
        self.assertEqual(cap["nodes"][0]["active_plans"][0]["shard_count"], 1)

    def test_interruption_preserves_failure_without_diagnostics(self):
        _, plan, capacity = dispatch_example(self.root, kind="failure")
        row = decode((self.root / plan).read_bytes())
        self.assertEqual(row["failed_shards"], 1)
        self.assertEqual(row["bindings"], [])
        self.assertNotIn("private failure", str(row))
        self.assertNotIn(
            "active_plans", decode((self.root / capacity).read_bytes())["dispatcher"]
        )

    def test_stale_reaper_cannot_relabel_old_capacity_as_current(self):
        test = fake.ColabParallelDispatcherAndLeasesTest()
        test.setUp()
        self.addCleanup(test.doCleanups)
        runtime = test._make_dispatcher(projection_root=self.root)
        now = int(time.time())
        status = runtime.reaper.reap_once(now_ts=now).dispatcher_status
        path = publish_dispatcher_capacity(
            self.root, status, accepting=True, now_ts=now
        )
        assert path is not None
        raw = path.read_bytes()
        for when in (now - 1, now + 300):
            with self.assertLogs(level="WARNING"):
                self.assertIsNone(
                    publish_dispatcher_capacity(
                        self.root, status, accepting=True, now_ts=when
                    )
                )
            self.assertEqual(path.read_bytes(), raw)

    def test_projection_failure_never_allocates_or_retries_work(self):
        target = self.root / "invalid"
        target.symlink_to(self.root, target_is_directory=True)
        with self.assertLogs(level="WARNING") as logs:
            self.assertIsNone(
                publish_dispatcher_capacity(target, {}, accepting=True, now_ts=1)
            )
        self.assertNotIn(str(target), str(logs.output))
        self.assertFalse((self.root / "capacity").exists())
