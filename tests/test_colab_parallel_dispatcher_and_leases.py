"""End-to-end tests for multi-session parallel Colab GPU dispatching, short Drive leases,
two-stage hash-locked wheelhouse bootstrap, scoped `dev` partition pulls, orphan session
reaping, production health guards, and 24h research node self-check manifests.
"""

from collections.abc import Sequence
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
from typing import Any
import unittest
from unittest.mock import patch

from fertile_finance.core.object_ref import (
    Envelope,
    LicensePolicy,
    ObjectRef,
    format_sha256_digest,
)
from fertile_finance.core.research_dataset import (
    EquityBarRecord,
    HoldoutContaminationError,
)
from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_v4 import (
    BudgetV4,
    GpuPolicyV4,
    MatrixModeV4,
    SearchSpaceV4,
    StudyRequestV4,
    VerificationPolicyV4,
    build_synthetic_v4_pair,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    CredentialBoundaryViolationError,
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    SnapshotObjectNotFoundError,
)
from fertile_finance.runtime.research.colab_bootstrap import (
    BootstrapSecurityError,
    ColabBootstrapAbortError,
    HostProbeReport,
    LockedWheelEntry,
    LockedWheelManifest,
    ScopedDevPullContext,
    SmokeSelfCheckResult,
    WheelHashMismatchError,
    assert_no_unreviewed_install_command,
    run_two_stage_bootstrap,
)
from fertile_finance.runtime.research.colab_dispatcher import (
    ColabDispatcherError,
    JsonFileProductionHealthSignal,
    ParallelColabDispatcher,
    ShardDivergenceConflictError,
    ShardExecutionReceipt,
    ShardLeaseArbitrator,
    ShardStepContext,
    StaticProductionHealthSignal,
    assert_dispatcher_role_isolation,
    deduplicate_and_merge_shard_receipts,
    split_v4_plan_into_shards,
)
from fertile_finance.runtime.research.colab_reaper import (
    ColabPreemptedError,
    ColabQuotaExceededError,
    ColabRuntimeOomError,
    ColabServerSession,
    ColabSessionLedger,
    ColabTierStockoutError,
    ColabUsageReport,
    OrphanSessionReaper,
    teardown_colab_session,
)
from fertile_finance.runtime.research.gpu_capabilities import (
    GpuDeviceInfo,
    SimulatedHardwareSpec,
)
from fertile_finance.runtime.research.machine import Machine
from fertile_finance.runtime.research.node_selfcheck import run_node_selfcheck
from fertile_finance.runtime.research.policy_grant import (
    PolicyGrantError,
    PolicyGrantLedger,
    PolicyGrantV1,
)
from fertile_finance.runtime.research.publish import prepare
from fertile_finance.runtime.research.vram_scheduler import GpuAllocationError

RESEARCH_EMAIL = "colab-worker@example.invalid"


class FakeDriveTransport:
    """Thread-safe in-memory / directory-backed `ResearchSnapshotTransport` double with call auditing."""

    def __init__(self, root: Path, *, root_folder_id: str) -> None:
        self._inner = LocalDirectoryTransport(root)
        self.root_folder_id = root_folder_id
        self._lock = threading.RLock()
        self.get_calls: list[str] = []
        self.put_calls: list[str] = []
        self.stat_calls: list[str] = []

    def target_identity(self) -> str:
        return self.root_folder_id

    def put_bytes(
        self, relpath: str, payload: bytes, *, immutable: bool = True
    ) -> None:
        with self._lock:
            self.put_calls.append(relpath)
            self._inner.put_bytes(relpath, payload, immutable=immutable)

    def get_bytes(self, relpath: str, *, max_bytes: int | None = None) -> bytes:
        with self._lock:
            self.get_calls.append(relpath)
            return self._inner.get_bytes(relpath, max_bytes=max_bytes)

    def stat_sha256_and_size(self, relpath: str) -> tuple[str, int]:
        with self._lock:
            self.stat_calls.append(relpath)
            if not self._inner.exists(relpath):
                raise SnapshotObjectNotFoundError(relpath)
            return self._inner.stat_sha256_and_size(relpath)

    def exists(self, relpath: str) -> bool:
        with self._lock:
            return self._inner.exists(relpath)

    def list_files(self, prefix: str = "") -> tuple[str, ...]:
        with self._lock:
            return self._inner.list_files(prefix)


class FakeColabCLI:
    """Thread-safe controllable `ColabCliTransport` simulating parallel GPU sessions, stockouts, and leaks."""

    def __init__(
        self,
        vm_root: Path,
        *,
        account_email: str = RESEARCH_EMAIL,
        remaining_cu: str = "28.5",
    ) -> None:
        self.vm_root = vm_root
        self.vm_root.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.account_email = account_email
        self.remaining_cu: str | None = remaining_cu
        self._lock = threading.RLock()
        self.sessions: dict[str, ColabServerSession] = {
            "ep-unrelated-user": ColabServerSession(
                endpoint="ep-unrelated-user",
                session_name="?",
                hardware="T4",
            )
        }
        self.stockout_tiers: set[str] = set()
        self.new_calls: int = 0
        self.stop_calls: list[str] = []
        self.uploaded_filenames: list[str] = []
        self.exec_calls: int = 0
        self.max_concurrent_research_sessions: int = 0
        self.exec_delay_seconds: float = 0.0

    def _managed_count_locked(self) -> int:
        return sum(
            1 for s in self.sessions.values() if s.session_name.startswith("research-")
        )

    def verify_version_and_account(
        self, expected_account_digest: str, *, deadline: float = float("inf")
    ) -> None:
        del deadline
        actual = digest(self.account_email.lower().encode("utf-8"))
        if actual != expected_account_digest:
            raise RuntimeError("Colab account identity mismatch")

    def list_sessions(
        self, *, deadline: float = float("inf")
    ) -> dict[str, ColabServerSession]:
        del deadline
        with self._lock:
            return dict(self.sessions)

    def usage(self, *, deadline: float = float("inf")) -> ColabUsageReport:
        del deadline
        with self._lock:
            return ColabUsageReport(
                active_assignments=len(self.sessions),
                remaining_compute_units=self.remaining_cu,
            )

    def checked_sessions(
        self, *, deadline: float = float("inf")
    ) -> tuple[dict[str, ColabServerSession], ColabUsageReport]:
        del deadline
        with self._lock:
            snap = dict(self.sessions)
            rep = ColabUsageReport(
                active_assignments=len(snap),
                remaining_compute_units=self.remaining_cu,
            )
            return snap, rep

    def create_session(
        self,
        session_name: str,
        *,
        device: str,
        pre_existing_endpoints: Sequence[str],
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> ColabServerSession:
        del pre_existing_endpoints, deadline, timeout
        with self._lock:
            if device in self.stockout_tiers:
                raise ColabTierStockoutError(f"Tier {device} out of stock")
            self.new_calls += 1
            endpoint = f"ep-managed-{self.new_calls:03d}"
            vm_dir = self.vm_root / endpoint / "content"
            vm_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
            srv = ColabServerSession(
                endpoint=endpoint,
                session_name=session_name,
                hardware=device,
            )
            self.sessions[endpoint] = srv
            self.max_concurrent_research_sessions = max(
                self.max_concurrent_research_sessions,
                self._managed_count_locked(),
            )
            return srv

    def _endpoint_for(self, target: str) -> str:
        with self._lock:
            if target in self.sessions:
                return target
            matches = [
                ep for ep, s in self.sessions.items() if s.session_name == target
            ]
            if len(matches) != 1:
                raise RuntimeError(f"Unknown Colab session {target!r}")
            return matches[0]

    def upload_file(
        self,
        session_name: str,
        local_path: Path,
        remote_path: str,
        *,
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> None:
        del deadline, timeout
        if "holdout" in local_path.name.lower() or "holdout" in remote_path.lower():
            raise HoldoutContaminationError("Forbidden Holdout upload")
        ep = self._endpoint_for(session_name)
        with self._lock:
            self.uploaded_filenames.append(Path(remote_path).name)
        dest = self.vm_root / ep / remote_path.lstrip("/")
        dest.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        shutil.copyfile(local_path, dest)

    def exec_script(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout_seconds: int = 300,
        deadline: float = float("inf"),
    ) -> bytes:
        del deadline
        ep = self._endpoint_for(session_name)
        source = script_path.read_text(encoding="utf-8")
        if "drive.mount" in source.lower() or "/content/drive" in source.lower():
            raise CredentialBoundaryViolationError("Forbidden drive.mount in script")
        if self.exec_delay_seconds > 0:
            time.sleep(self.exec_delay_seconds)
        with self._lock:
            self.exec_calls += 1
        proc = subprocess.run(
            [sys.executable, "-I", "-S", "-c", source],
            cwd=self.vm_root / ep / "content",
            env={},
            check=True,
            timeout=timeout_seconds,
            capture_output=True,
        )
        return proc.stdout

    def download_file(
        self,
        session_name: str,
        remote_path: str,
        local_path: Path,
        *,
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> None:
        del deadline, timeout
        ep = self._endpoint_for(session_name)
        shutil.copyfile(self.vm_root / ep / remote_path.lstrip("/"), local_path)

    def stop_session(
        self,
        target_name_or_endpoint: str,
        *,
        deadline: float = float("inf"),
        timeout: int = 45,
    ) -> None:
        del deadline, timeout
        ep = self._endpoint_for(target_name_or_endpoint)
        with self._lock:
            self.stop_calls.append(target_name_or_endpoint)
            del self.sessions[ep]
        shutil.rmtree(self.vm_root / ep, ignore_errors=True)


def _make_wheel_blob(pkg: str, ver: str) -> tuple[str, bytes, str]:
    filename = f"{pkg}-{ver}-py3-none-any.whl"
    payload = f"FAKE-WHEEL-PAYLOAD:{pkg}:{ver}".encode("ascii")
    return filename, payload, sha256(payload).hexdigest()


class ColabParallelDispatcherAndLeasesTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

        self.research_in = FakeDriveTransport(
            self.root / "drive_research_in",
            root_folder_id="drive_in_folder_001",
        )
        self.research_out = FakeDriveTransport(
            self.root / "drive_research_out",
            root_folder_id="drive_out_folder_002",
        )
        self.dev_data = FakeDriveTransport(
            self.root / "drive_dev_snapshots",
            root_folder_id="drive_dev_data_003",
        )
        self.holdout_data = FakeDriveTransport(
            self.root / "drive_holdout_vault",
            root_folder_id="drive_holdout_vault_999",
        )
        self.wheel_cache = FakeDriveTransport(
            self.root / "drive_wheel_cache",
            root_folder_id="drive_wheelhouse_004",
        )
        self.colab_cli = FakeColabCLI(self.root / "colab_vms")

        # Stage locked wheelhouse blobs on read-only Drive wheel cache.
        entries: list[LockedWheelEntry] = []
        for pkg_name, pkg_ver in (
            ("polars", "1.12.0"),
            ("safetensors", "0.4.5"),
            ("optuna", "4.1.0"),
        ):
            fname, blob, hex_sha = _make_wheel_blob(pkg_name, pkg_ver)
            rel = f"wheelhouse/{fname}"
            self.wheel_cache.put_bytes(rel, blob, immutable=True)
            entries.append(
                LockedWheelEntry(
                    package_name=pkg_name,
                    version=pkg_ver,
                    wheel_filename=fname,
                    sha256=hex_sha,
                    size_bytes=len(blob),
                    drive_relpath=rel,
                )
            )
        self.wheel_manifest = LockedWheelManifest(
            manifest_id="colab-lock-202612",
            entries=tuple(entries),
        )
        self.installed_pip_argvs: list[tuple[str, ...]] = []

        def _fake_pip_installer(
            argv: Sequence[str],
            wheel_dir: Path,
            selected: tuple[LockedWheelEntry, ...],
        ) -> None:
            assert_no_unreviewed_install_command(argv)
            assert "--no-index" in argv and "--require-hashes" in argv
            req_text = (wheel_dir / "requirements.lock").read_text(encoding="ascii")
            for item in selected:
                assert f"--hash=sha256:{item.sha256}" in req_text
                assert (wheel_dir / item.wheel_filename).is_file()
            self.installed_pip_argvs.append(tuple(argv))

        self.fake_pip_installer = _fake_pip_installer

        # Publish real `dev` + `holdout` equity bar partitions via DriveResearchSnapshotPublisher!
        self.now_ts = 1_735_689_600
        self.as_of_ns = 1_717_200_000_000_000_000
        self.bars_ref, self.bars_env = self._publish_synthetic_bars_dataset(
            hosted_colab=True,
            object_id="us/equities_1d_panel",
        )
        self.univ_ref = ObjectRef(
            kind="library_source",
            id="us/universe_eq_32",
            version="1.0.0",
            digest=format_sha256_digest(b"universe-eq-32-v1"),
        )
        self.univ_env = Envelope(
            ref=self.univ_ref,
            source="synthetic",
            created_at_ns=self.as_of_ns,
            as_of_ns=self.as_of_ns,
            license=LicensePolicy(
                license_id="lic-univ-colab-ok",
                cross_device=True,
                hosted_colab=True,
                display_allowed=True,
                derive_allowed=True,
                expires_at_ns=4_102_444_800_000_000_000,
            ),
            visibility_partition="dev",
            quality_status="verified",
            review_state="approved",
        )

        # Reset audit counters on holdout after initial publish so we prove 0 reads during Colab runs!
        self.holdout_data.get_calls.clear()
        self.holdout_data.stat_calls.clear()

        self.policy = PolicyGrantV1(
            schema="study-policy-grant.v1",
            policy_id="wave3-auto-policy",
            role="controller",
            trusted_submitters=("local_admin",),
            allowed_schemas=("research.v2", "research.v3", "research.v4"),
            allowed_task_types=(
                "factor_mining",
                "factor_correlation",
                "deep_learning_factor",
                "factor_combination_search",
            ),
            allowed_matrix_layouts=(
                "panel_chunked",
                "time_major",
                "asset_major",
                "symmetric_tiles",
            ),
            max_parallel_shards=8,
            allowed_dataset_prefixes=("synthetic/", "us/"),
            require_hosted_colab_license=True,
            input_root_folder_id="drive_in_folder_001",
            output_root_folder_id="drive_out_folder_002",
            allowed_gpu_tiers=("T4", "L4", "A100"),
            max_concurrent_sessions=4,
            max_study_wall_seconds=3_600,
            max_daily_gpu_seconds=14_400,
            max_daily_compute_units="40.0",
            issued_at=1_700_000_000,
            expires_at=4_102_444_800,
            revoked=False,
        )
        self.policy_ledger = PolicyGrantLedger(
            self.root / "state" / "derived_grants.sqlite"
        )
        self.addCleanup(self.policy_ledger.close)

    def _publish_synthetic_bars_dataset(
        self,
        *,
        hosted_colab: bool,
        object_id: str,
    ) -> tuple[ObjectRef, Envelope]:
        publisher = DriveResearchSnapshotPublisher(
            dev_transport=self.dev_data,
            holdout_transport=self.holdout_data,
            state_dir=self.root / f"pub_state_{object_id.replace('/', '_')}",
            prefer_parquet=False,
            max_rows_per_partition=16,
        )
        base_ns = 1_705_000_000_000_000_000
        day_ns = 86_400_000_000_000
        dev_cutoff_ns = self.as_of_ns
        rows: list[EquityBarRecord] = []
        for idx in range(12):
            # First 8 bars in `dev`, last 4 bars after `dev_cutoff_ns` in `holdout`.
            ts_ns = (
                base_ns + idx * day_ns
                if idx < 8
                else dev_cutoff_ns + (idx - 7) * day_ns
            )
            for s_i, sym in enumerate(("AAPL", "MSFT", "NVDA", "GOOG")):
                px = Decimal(120 + s_i * 15 + idx)
                qty = Decimal(500 + idx * 20)
                rows.append(
                    EquityBarRecord(
                        instrument_id=f"{sym}.XNAS",
                        listing_root=sym,
                        frequency="1d",
                        timezone="America/New_York",
                        calendar="XNYS",
                        adjustment_basis="point_in_time_split",
                        corporate_action_revision="ca-v1",
                        exchange_ts_ns=ts_ns,
                        first_available_ts_ns=ts_ns + 1_000_000_000,
                        recorded_ts_ns=ts_ns + 1_000_000_000,
                        gap_status="bar",
                        open_px=px,
                        high_px=px + Decimal("2.0"),
                        low_px=px - Decimal("1.0"),
                        close_px=px + Decimal("0.75"),
                        volume_qty=qty,
                        amount_notional=(px + Decimal("0.75")) * qty,
                    )
                )
        lic = LicensePolicy(
            license_id="lic-bars-test",
            cross_device=True,
            hosted_colab=hosted_colab,
            display_allowed=True,
            derive_allowed=True,
            expires_at_ns=4_102_444_800_000_000_000,
        )
        rep = publisher.publish_dataset(
            kind="dataset_bars",
            object_id=object_id,
            version="1.0.0",
            source="synthetic",
            license_policy=lic,
            dev_cutoff_ns=dev_cutoff_ns,
            rows=rows,
            export_target="hosted_colab"
            if hosted_colab
            else "research_node_cross_device",
            created_at_ns=dev_cutoff_ns + 10 * day_ns,
            quality_status="verified",
            review_state="approved",
        )
        assert rep.dev_manifest is not None
        return rep.dev_manifest.envelope.ref, rep.dev_manifest.envelope

    def _build_gpu_v4_request(
        self,
        *,
        request_id: str = "req-gpu-parallel-v1",
        dataset_ref: ObjectRef | None = None,
        max_parallel_shards: int = 3,
        trials: int = 3,
        compute: str = "prefer_gpu",
        cpu_fallback: bool = True,
        preferred_tiers: tuple[str, ...] = ("T4", "L4"),
        estimated_vram_mb: int = 3_072,
        block_shape: tuple[int, int] = (32, 16),
        min_block_shape: tuple[int, int] = (8, 4),
        allow_chunk_downsize: bool = True,
    ) -> StudyRequestV4:
        base_req, _, _ = build_synthetic_v4_pair("factor_mining")
        ds = self.bars_ref if dataset_ref is None else dataset_ref
        return replace(
            base_req,
            request_id=request_id,
            research_id=request_id.replace("_", "-"),
            execution_venue="hosted_colab",
            universe_ref=self.univ_ref,
            dataset_refs=(ds,),
            search_space=SearchSpaceV4(
                method="grid",
                seed=42,
                trials=trials,
                batch_size=1,
                param_grid=(("lookback_bars", ("5", "10", "20")),),
            ),
            budget=BudgetV4(
                max_wall_seconds=600,
                max_compute_units="12.0",
                max_attempts=8,
                priority=5,
                expires_at=4_102_444_800,
            ),
            matrix_mode=MatrixModeV4(
                layout="panel_chunked",
                tensor_shape=(160, 32, 8),
                block_shape=block_shape,
                max_parallel_shards=max_parallel_shards,
                compute_dtype="float64",
                verification_policy=VerificationPolicyV4(
                    mode="seeded_cpu_spotcheck",
                    abs_tol="0.0001",
                    rel_tol="0.001",
                    spotcheck_fraction="0.5",
                    deterministic_seed=42,
                ),
            ),
            compute=compute,
            cpu_fallback=cpu_fallback,
            gpu_policy=GpuPolicyV4(
                estimated_vram_mb=estimated_vram_mb,
                preferred_tiers=preferred_tiers,
                allow_chunk_downsize=allow_chunk_downsize,
                min_block_shape=min_block_shape,
            ),
        )

    def _simulated_gpu_probe(
        self,
        _session_name: str,
        tier: str,
    ) -> HostProbeReport:
        vram_by_tier = {"T4": 15_360, "L4": 23_040, "A100": 40_960, "CPU": 0}
        tot = vram_by_tier.get(tier, 15_360)
        return HostProbeReport(
            python_version="3.12.7",
            cuda_driver_version=None if tier == "CPU" else "550.90.07",
            cuda_runtime_version=None if tier == "CPU" else "12.4",
            gpu_model=None if tier == "CPU" else f"NVIDIA {tier}",
            compute_capability=None if tier == "CPU" else "sm_89",
            total_vram_mb=tot,
            free_vram_mb=tot,
            total_disk_mb=102_400,
            free_disk_mb=64_000,
            preinstalled_packages={
                "torch": "2.4.1+cu124",
                "cupy": "13.3.0",
                "numpy": "1.26.4",
                "scipy": "1.14.1",
                "pyarrow": "17.0.0",
                "polars": None,
                "safetensors": "0.3.1",
                "optuna": None,
            },
            drive_mount_detected=False,
        )

    def _make_dispatcher(self, **overrides: Any) -> ParallelColabDispatcher:
        state_dir = overrides.pop(
            "state_root", self.root / f"disp_{len(list(self.root.iterdir()))}"
        )
        kwargs: dict[str, Any] = {
            "state_root": state_dir,
            "research_in": self.research_in,
            "research_out": self.research_out,
            "dev_data_transport": self.dev_data,
            "dev_root_folder_id": "drive_dev_data_003",
            "colab_cli": self.colab_cli,
            "colab_account_email": RESEARCH_EMAIL,
            "wheel_manifest": self.wheel_manifest,
            "wheel_cache_transport": self.wheel_cache,
            "wheel_root_folder_id": "drive_wheelhouse_004",
            "policy_grant": self.policy,
            "policy_ledger": self.policy_ledger,
            "required_packages": ("torch", "numpy", "pyarrow", "polars", "safetensors"),
            "simulated_host_probe": self._simulated_gpu_probe,
            "pip_installer": self.fake_pip_installer,
        }
        kwargs.update(overrides)
        disp = ParallelColabDispatcher(**kwargs)
        self.addCleanup(disp.session_ledger.close)
        return disp

    def _catalog(self, *extra: Envelope) -> dict[tuple[str, str, str], Envelope]:
        envs = {
            self.univ_ref.identity_slot: self.univ_env,
            self.bars_ref.identity_slot: self.bars_env,
        }
        for e in extra:
            envs[e.ref.identity_slot] = e
        return envs

    def test_parallel_gpu_shards_pull_scoped_dev_partitions_with_zero_holdout(
        self,
    ) -> None:
        self.colab_cli.exec_delay_seconds = 0.08
        dispatcher = self._make_dispatcher()
        req = self._build_gpu_v4_request(max_parallel_shards=3, trials=3)

        outcome = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts,
        )

        self.assertEqual(outcome.status, "verified_complete")
        self.assertEqual(outcome.total_shards, 3)
        self.assertEqual(outcome.completed_shards, 3)
        self.assertEqual(outcome.colab_sessions_allocated, 3)
        self.assertGreaterEqual(self.colab_cli.max_concurrent_research_sessions, 2)
        self.assertIsNotNone(outcome.result_manifest)
        assert outcome.result_manifest is not None
        outcome.result_manifest.validate_against(req)

        # Verify each shard pulled zero-cache `dev` partitions directly from Drive.
        for shard_id, rec in outcome.shard_receipts.items():
            self.assertGreater(rec.bytes_pulled, 0, shard_id)
            self.assertTrue(len(rec.pulled_partition_ids) >= 1)
            assert rec.bootstrap_receipt is not None
            # Big preinstalled libraries reused directly without reinstalling multi-GB wheels!
            self.assertEqual(
                set(rec.bootstrap_receipt["reused_preinstalled"]),
                {"numpy", "pyarrow", "torch"},
            )
            # Missing polars & mismatched safetensors installed from hash-locked wheelhouse!
            installed_names = {
                w["package_name"] for w in rec.bootstrap_receipt["installed_wheels"]
            }
            self.assertEqual(installed_names, {"polars", "safetensors"})

        # Holdout zero-upload & zero-pull guarantee!
        self.assertFalse(
            any("holdout" in name.lower() for name in self.colab_cli.uploaded_filenames)
        )
        self.assertEqual(len(self.holdout_data.get_calls), 0)
        self.assertEqual(len(self.holdout_data.stat_calls), 0)

        # All 3 Colab sessions torn down in `finally`; only unrelated user session remains!
        active_after, usage_after = self.colab_cli.checked_sessions()
        self.assertEqual(set(active_after.keys()), {"ep-unrelated-user"})
        self.assertEqual(usage_after.active_assignments, 1)
        self.assertEqual(
            len(dispatcher.session_ledger.list_sessions(states={"stopped"})),
            3,
        )

    def test_per_session_gpu_seconds_and_idempotent_merge(self) -> None:
        accumulated = 0
        for count in (1, 3):
            disp = self._make_dispatcher(
                policy_grant=replace(self.policy, max_concurrent_sessions=count)
            )
            req = self._build_gpu_v4_request(request_id=f"req-seconds-{count}")
            accumulated += 3
            for _ in range(2):
                with patch("time.time_ns", return_value=self.now_ts * 10**9):
                    outcome = disp.dispatch_plan(
                        req, catalog_envelopes=self._catalog(), now_ts=self.now_ts
                    )
                self.assertEqual(outcome.status, "verified_complete")
                self.assertEqual(
                    self.policy_ledger.rolling_usage(
                        self.policy.policy_id, now_ts=self.now_ts
                    ),
                    (accumulated, Decimal("0.0005") * accumulated, 0),
                )

    def test_mixed_cpu_gpu_counts_only_gpu_wall_time(self):
        def limit_stock(ctx):
            if ctx.shard.shard_id == "shard-00":
                self.colab_cli.stockout_tiers.update({"T4", "L4", "A100", "H100"})

        disp = self._make_dispatcher(
            policy_grant=replace(self.policy, max_concurrent_sessions=1),
            shard_step_kernel=limit_stock,
        )
        req = self._build_gpu_v4_request(max_parallel_shards=2, trials=2)
        with patch("time.time_ns", return_value=self.now_ts * 10**9):
            outcome = disp.dispatch_plan(
                req, catalog_envelopes=self._catalog(), now_ts=self.now_ts
            )
        self.assertCountEqual(
            [r.vram_receipt["allocated_tier"] for r in outcome.shard_receipts.values()],
            ["T4", "CPU"],
        )
        self.assertEqual(
            self.policy_ledger.rolling_usage(self.policy.policy_id, now_ts=self.now_ts),
            (1, Decimal("0.0005"), 0),
        )

    def test_budget_rejected_before_second_session(self):
        for mode in ("daily", "plan"):
            now = self.now_ts + (0 if mode == "daily" else 90_000)
            tick = now

            def step(_):
                nonlocal tick
                tick = now + 20

            disp = self._make_dispatcher(
                policy_grant=replace(
                    self.policy,
                    max_concurrent_sessions=1,
                    max_daily_gpu_seconds=30 if mode == "daily" else 600,
                ),
                shard_step_kernel=step,
            )
            req = self._build_gpu_v4_request(request_id="req-budget-" + mode)
            req = replace(
                req,
                budget=replace(
                    req.budget,
                    max_wall_seconds=30,
                    max_compute_units="0.1" if mode == "daily" else "0.02",
                ),
            )
            before = self.colab_cli.new_calls
            with patch("time.time_ns", side_effect=lambda: tick * 10**9):
                with self.assertRaisesRegex(
                    (PolicyGrantError, ColabQuotaExceededError),
                    "daily_gpu_seconds_exhausted|Plan Compute Unit",
                ):
                    disp.dispatch_plan(
                        req, catalog_envelopes=self._catalog(), now_ts=now
                    )
            self.assertEqual(self.colab_cli.new_calls - before, 1)
            self.assertEqual(
                self.policy_ledger.rolling_usage(self.policy.policy_id, now_ts=now),
                (20, Decimal("0.0109"), 0),
            )

    def test_failed_attempt_reaches_limit_across_dispatcher_restarts(self):
        req = self._build_gpu_v4_request(max_parallel_shards=1, trials=1)
        req = replace(req, budget=replace(req.budget, max_attempts=1))

        def interrupt(_):
            raise ColabPreemptedError("preempted")

        for offset in (0, 121, 242):
            disp = self._make_dispatcher(
                state_root=self.root / "persistent-dispatch",
                lease_ttl_seconds=120,
                shard_step_kernel=interrupt,
            )
            with self.assertRaisesRegex(GpuAllocationError, "Exhausted 1"):
                disp.dispatch_plan(
                    req, catalog_envelopes=self._catalog(), now_ts=self.now_ts + offset
                )
        self.assertEqual(self.colab_cli.new_calls, 1)
        seconds, charge, active = self.policy_ledger.rolling_usage(
            self.policy.policy_id, now_ts=self.now_ts + 242
        )
        self.assertGreater(seconds, 0)
        self.assertGreater(charge, 0)
        self.assertEqual(active, 0)

    def test_rolling_session_cu_includes_old_reservations_not_old_settlements(self):
        disp = self._make_dispatcher(
            policy_grant=replace(self.policy, max_daily_compute_units="12")
        )
        ledger = disp.session_ledger
        req = self._build_gpu_v4_request(max_parallel_shards=1, trials=1)
        old = self.now_ts - 2 * 86_400
        name = "research-1122334455667788"
        ledger.reserve_session(
            session_name=name,
            account_digest=disp.account_digest,
            plan_digest="1" * 64,
            shard_id="old",
            allocated_tier="T4",
            estimated_vram_mb=1024,
            reserved_cu="12",
            lease_expires_at=old + 120,
            pre_existing_endpoints=(),
            now_ts=old,
        )
        self.assertEqual(
            ledger.active_count_and_remaining_cu(now_ts=self.now_ts), (1, Decimal(0))
        )
        ledger.mark_terminal(
            name, lifecycle_state="stopped", actual_cu="12", now_ts=old + 30
        )
        self.assertEqual(
            ledger.active_count_and_remaining_cu(now_ts=self.now_ts), (0, Decimal(12))
        )
        outcome = disp.dispatch_plan(
            req, catalog_envelopes=self._catalog(), now_ts=self.now_ts
        )
        self.assertEqual(outcome.status, "verified_complete")

    def test_hosted_colab_false_dataset_blocks_colab_and_routes_to_local_node_only(
        self,
    ) -> None:
        local_only_ref, local_only_env = self._publish_synthetic_bars_dataset(
            hosted_colab=False,
            object_id="us/restricted_vendor_bars",
        )
        dispatcher = self._make_dispatcher()
        req = self._build_gpu_v4_request(
            request_id="req-restricted-colab-block",
            dataset_ref=local_only_ref,
        )

        outcome = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(local_only_env),
            now_ts=self.now_ts,
        )

        self.assertEqual(outcome.status, "route_to_local_node_only")
        self.assertEqual(outcome.route, "route_to_local_node_only")
        self.assertIsNotNone(outcome.restriction_reason)
        assert outcome.restriction_reason is not None
        self.assertIn("hosted_colab_false", outcome.restriction_reason)
        self.assertEqual(outcome.colab_sessions_allocated, 0)
        self.assertEqual(self.colab_cli.new_calls, 0)

        route_payload = decode(self.research_out.get_bytes(f"routes/{req.key}.json"))
        self.assertEqual(route_payload["route"], "route_to_local_node_only")
        self.assertIs(route_payload["colab_dispatch_blocked"], True)

    def test_holdout_upload_and_forbidden_credentials_or_drive_mount_are_rejected(
        self,
    ) -> None:
        # 1. Machine / Colab legacy guard when forbid_remote_holdout=True:
        study = prepare(expires_at=int(time.time()) + 3_600, lookbacks=(2, 5))
        scratch = self.root / "machine_guard_scratch"
        scratch.mkdir(parents=True, mode=0o700, exist_ok=True)
        guarded_machine = Machine(scratch, study, forbid_remote_holdout=True)
        with self.assertRaises(PermissionError):
            guarded_machine.submit({"attempt": 1, "frozen": ["0.1", "0.2"], "lag": 2})

        # 2. Dispatcher role isolation rejects IBKR / ThetaData / history-drive secrets:
        with self.assertRaises(CredentialBoundaryViolationError):
            assert_dispatcher_role_isolation({"ib_allowed_account": "DU123456"})
        with self.assertRaises(CredentialBoundaryViolationError):
            assert_dispatcher_role_isolation(
                injected_env={"THETADATA_PASSWORD": "secret"}
            )
        with self.assertRaises(CredentialBoundaryViolationError):
            assert_dispatcher_role_isolation({"remote": "history-drive:crypt"})

        # 3. ScopedDevPullContext rejects holdout partition, drive.mount, and write attempts:
        with self.assertRaises(HoldoutContaminationError):
            ScopedDevPullContext(
                context_id="ctx-bad-holdout",
                root_folder_id="drive_dev_data_003",
                ephemeral_pull_token="tok-12345",
                issued_at=self.now_ts,
                expires_at=self.now_ts + 600,
                allowed_object_refs=(self.bars_ref,),
                visibility_partition="holdout",
            )

    def test_two_stage_bootstrap_rejects_unreviewed_install_and_destroys_vm_on_init_failure(
        self,
    ) -> None:
        # Arbitrary PyPI URLs / unpinned commands strictly rejected:
        with self.assertRaises(BootstrapSecurityError):
            assert_no_unreviewed_install_command(
                "pip install https://evil.example/pkg.whl"
            )
        with self.assertRaises(BootstrapSecurityError):
            assert_no_unreviewed_install_command("pip install polars==1.12.0")

        # Tamper with cached wheel bytes so SHA-256 verification fails during Stage 2!
        bad_wheel_cache = FakeDriveTransport(
            self.root / "bad_wheel_cache",
            root_folder_id="drive_wheelhouse_bad",
        )
        for entry in self.wheel_manifest.entries:
            bad_wheel_cache.put_bytes(
                entry.drive_relpath,
                b"CORRUPTED-WHEEL-BYTES" + (b"x" * max(0, entry.size_bytes - 21)),
                immutable=False,
            )

        dispatcher = self._make_dispatcher(
            wheel_cache_transport=bad_wheel_cache,
            wheel_root_folder_id="drive_wheelhouse_bad",
        )
        req = self._build_gpu_v4_request(
            request_id="req-bootstrap-hash-fail",
            max_parallel_shards=1,
            trials=1,
        )

        with self.assertRaises(ColabBootstrapAbortError) as ctx:
            dispatcher.dispatch_plan(
                req,
                catalog_envelopes=self._catalog(),
                now_ts=self.now_ts,
            )
        self.assertTrue(ctx.exception.destroyed_instance)
        self.assertIsInstance(ctx.exception.__cause__, WheelHashMismatchError)

        # Instance was immediately destroyed via `colab stop` upon init failure!
        self.assertEqual(self.colab_cli.new_calls, 1)
        self.assertEqual(len(self.colab_cli.stop_calls), 1)
        active_sessions, usage = self.colab_cli.checked_sessions()
        self.assertEqual(set(active_sessions.keys()), {"ep-unrelated-user"})
        self.assertEqual(usage.active_assignments, 1)
        aborted = dispatcher.session_ledger.list_sessions(states={"aborted_init"})
        self.assertEqual(len(aborted), 1)

        # Also verify Stage-2 smoke_selfcheck failure triggers immediate destroy callback:
        destroyed_flag = [False]
        with self.assertRaises(ColabBootstrapAbortError):
            run_two_stage_bootstrap(
                expected_tier="T4",
                required_packages=("torch", "numpy"),
                wheel_manifest=self.wheel_manifest,
                wheel_cache_transport=self.wheel_cache,
                simulated_probe=self._simulated_gpu_probe("research-smoke", "T4"),
                custom_smoke_runner=lambda _p, _i, _t: SmokeSelfCheckResult(
                    passed=False,
                    checked_imports=(),
                    operator_digest="sha256:" + ("0" * 64),
                    device_verified="T4",
                    failure_reason="cuda_kernel_launch_failed",
                ),
                on_init_failure_destroy=lambda: destroyed_flag.__setitem__(0, True),
            )
        self.assertTrue(destroyed_flag[0])

    def test_tier_stockout_fallback_oom_chunk_downsize_and_controlled_cpu_fallback(
        self,
    ) -> None:
        # 1. Preferred T4 out of stock -> falls back to L4 + runtime OOM on full block_shape -> halves block_shape!
        self.colab_cli.stockout_tiers.add("T4")
        oom_triggered = [False]

        def _oom_once_kernel(ctx: ShardStepContext) -> tuple[Decimal, int]:
            if not oom_triggered[0] and ctx.tier_plan.effective_block_shape == (32, 16):
                oom_triggered[0] = True
                raise ColabRuntimeOomError("CUDA out of memory on 32x16 block")
            return Decimal("0.045"), 4

        dispatcher = self._make_dispatcher(shard_step_kernel=_oom_once_kernel)
        req = self._build_gpu_v4_request(
            request_id="req-stockout-and-oom",
            max_parallel_shards=1,
            trials=1,
            block_shape=(32, 16),
            min_block_shape=(8, 4),
        )
        outcome = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts,
        )
        self.assertEqual(outcome.status, "verified_complete")
        assert outcome.result_manifest is not None
        self.assertEqual(outcome.result_manifest.allocated_tier, "L4")
        self.assertEqual(
            outcome.result_manifest.degradation_reason, "oom_chunk_downsized"
        )
        shard_rec = outcome.shard_receipts["shard-00"]
        self.assertEqual(shard_rec.vram_receipt["effective_block_shape"], [16, 8])
        self.assertGreater(shard_rec.vram_receipt["peak_vram_mb"], 0)
        self.assertGreaterEqual(shard_rec.vram_receipt["wall_seconds"], 1)

        # 2. All allowed GPU tiers out of stock: succeeds with `cpu_fallback=True`, fails with `cpu_fallback=False`!
        self.colab_cli.stockout_tiers.update({"T4", "L4", "A100", "H100"})
        disp_cpu_ok = self._make_dispatcher()
        req_cpu_ok = self._build_gpu_v4_request(
            request_id="req-controlled-cpu-fallback",
            max_parallel_shards=1,
            trials=1,
            compute="prefer_gpu",
            cpu_fallback=True,
        )
        out_cpu = disp_cpu_ok.dispatch_plan(
            req_cpu_ok,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts,
        )
        self.assertEqual(out_cpu.status, "verified_complete")
        assert out_cpu.result_manifest is not None
        self.assertEqual(out_cpu.result_manifest.allocated_tier, "CPU")
        self.assertEqual(out_cpu.result_manifest.degradation_reason, "cpu_fallback")

        disp_gpu_strict = self._make_dispatcher()
        req_no_cpu = self._build_gpu_v4_request(
            request_id="req-gpu-only-no-fallback",
            max_parallel_shards=1,
            trials=1,
            compute="gpu_only",
            cpu_fallback=False,
        )
        with self.assertRaises(GpuAllocationError):
            disp_gpu_strict.dispatch_plan(
                req_no_cpu,
                catalog_envelopes=self._catalog(),
                now_ts=self.now_ts,
            )

    def test_mid_run_preemption_resumes_only_uncommitted_shard_from_persisted_checkpoint(
        self,
    ) -> None:
        executed_steps_by_shard: dict[str, list[int]] = {}
        preempted_once = [False]

        def _preempting_kernel(ctx: ShardStepContext) -> tuple[Decimal, int]:
            executed_steps_by_shard.setdefault(ctx.shard.shard_id, []).append(
                ctx.step_index
            )
            if (
                ctx.shard.shard_id == "shard-01"
                and ctx.step_index == 1
                and not preempted_once[0]
            ):
                preempted_once[0] = True
                raise ColabPreemptedError("Colab VM preempted after step 0 checkpoint")
            return Decimal("0.05") + Decimal(ctx.step_index) * Decimal("0.01"), 5

        # Run sequentially (`max_concurrent_sessions=1` via custom ledger) for deterministic step trace.
        seq_ledger = ColabSessionLedger(
            self.root / "preempt_state" / "colab_sessions.sqlite",
            max_concurrent_sessions=1,
            cu_budget_limit="30.0",
        )
        dispatcher = self._make_dispatcher(
            state_root=self.root / "preempt_state",
            session_ledger=seq_ledger,
            shard_step_kernel=_preempting_kernel,
        )
        req = self._build_gpu_v4_request(
            request_id="req-preemption-resume",
            max_parallel_shards=2,
            trials=4,
        )

        outcome = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts,
        )

        self.assertEqual(outcome.status, "verified_complete")
        self.assertEqual(outcome.completed_shards, 2)
        total_steps = split_v4_plan_into_shards(req)[0].total_steps
        # shard-00 ran all steps once and was NEVER re-executed!
        self.assertEqual(
            executed_steps_by_shard["shard-00"],
            list(range(total_steps)),
        )
        # shard-01 ran step 0 (persisted checkpoint), failed on step 1, and resumed from step 1!
        self.assertEqual(
            executed_steps_by_shard["shard-01"],
            [0, 1, *range(1, total_steps)],
        )
        self.assertEqual(outcome.shard_receipts["shard-01"].resumed_from_step, 1)
        # Preempted session + replacement session + shard-00 session all cleanly stopped!
        active_sessions, _ = self.colab_cli.checked_sessions()
        self.assertEqual(set(active_sessions.keys()), {"ep-unrelated-user"})

    def test_24h_node_wins_short_lease_before_colab_new_then_offline_expiry_triggers_colab_takeover(
        self,
    ) -> None:
        dispatcher = self._make_dispatcher(lease_ttl_seconds=120)
        req = self._build_gpu_v4_request(
            request_id="req-lease-arbitration-failover",
            max_parallel_shards=2,
            trials=2,
        )
        shards = split_v4_plan_into_shards(req)
        arbitrator = ShardLeaseArbitrator(self.research_out)

        # Online 24h research node claims both shards on `research-out` BEFORE Colab polls.
        for s in shards:
            claim = arbitrator.try_claim_shard(
                s,
                claimant_kind="research_node_24h",
                claimant_id="node-office-rtx4090",
                lease_ttl_seconds=120,
                plan_expires_at=req.expires_at,
                now_ts=self.now_ts,
            )
            self.assertTrue(claim.acquired)

        # Colab dispatcher polls while 24h node leases are active -> ZERO `colab new` calls (zero double-billing!).
        first_pass = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts + 30,
        )
        self.assertEqual(first_pass.status, "monitoring_24h_node_leases")
        self.assertEqual(first_pass.colab_sessions_allocated, 0)
        self.assertEqual(
            self.policy_ledger.rolling_usage(
                self.policy.policy_id, now_ts=self.now_ts + 30
            ),
            (0, Decimal(0), 0),
        )
        self.assertEqual(self.colab_cli.new_calls, 0)
        self.assertEqual(
            first_pass.skipped_for_24h_node_shards,
            ("shard-00", "shard-01"),
        )

        # Now 24h research node drops offline without committing; clock advances past lease expiry (`now_ts + 125`).
        takeover_pass = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts + 125,
        )
        self.assertEqual(takeover_pass.status, "verified_complete")
        self.assertEqual(takeover_pass.completed_shards, 2)
        self.assertEqual(
            takeover_pass.failover_taken_over_shards,
            ("shard-00", "shard-01"),
        )
        self.assertEqual(takeover_pass.colab_sessions_allocated, 2)
        assert takeover_pass.result_manifest is not None
        takeover_pass.result_manifest.validate_against(req)

    def test_queued_shard_checks_exact_lease_and_completion_clock(self):
        req = self._build_gpu_v4_request(max_parallel_shards=2, trials=2)
        second = split_v4_plan_into_shards(req)[1]
        now = self.now_ts

        def takeover(_):
            nonlocal now
            if now == self.now_ts:
                now += 121
                claim = disp.arbitrator.try_claim_shard(
                    second,
                    claimant_kind="research_node_24h",
                    claimant_id="other-node",
                    lease_ttl_seconds=120,
                    plan_expires_at=req.expires_at,
                    now_ts=now,
                )
                self.assertEqual(claim.status, "acquired_failover")

        disp = self._make_dispatcher(
            policy_grant=replace(self.policy, max_concurrent_sessions=1),
            lease_ttl_seconds=120,
            shard_step_kernel=takeover,
        )
        with patch("time.time", side_effect=lambda: now):
            result = disp.dispatch_plan(
                req, catalog_envelopes=self._catalog(), now_ts=now
            )
        self.assertEqual(result.skipped_for_24h_node_shards, ("shard-01",))
        self.assertEqual(self.colab_cli.new_calls, 1)
        self.assertEqual(result.status, "monitoring_24h_node_leases")
        self.assertEqual(next(iter(result.shard_receipts.values())).completed_at, now)

    def test_retry_reclaims_only_an_expired_uncontested_lease(self):
        req = self._build_gpu_v4_request(max_parallel_shards=1, trials=1)
        now = self.now_ts

        def interrupt(_):
            nonlocal now
            if now == self.now_ts:
                now += 121
                raise ColabPreemptedError("retry")

        disp = self._make_dispatcher(lease_ttl_seconds=120, shard_step_kernel=interrupt)
        with patch("time.time", side_effect=lambda: now):
            result = disp.dispatch_plan(
                req, catalog_envelopes=self._catalog(), now_ts=now
            )
        self.assertEqual(result.completed_shards, 1)
        self.assertEqual(
            [r.created_at for r in disp.session_ledger.list_sessions()],
            [self.now_ts, now],
        )
        self.assertEqual(
            len(disp.arbitrator._read_shard_leases(req.key, "shard-00")), 2
        )

    def test_expired_health_blocks_a_preempted_retry(self):
        req = self._build_gpu_v4_request(max_parallel_shards=1, trials=1)
        now = self.now_ts
        health = self.root / "health.json"
        health.write_bytes(encode(dict(healthy=True, observed_at=now)))

        def interrupt(_):
            nonlocal now
            now += 61
            raise ColabPreemptedError("retry")

        disp = self._make_dispatcher(
            health_signal=JsonFileProductionHealthSignal(
                health, max_staleness_seconds=60
            ),
            shard_step_kernel=interrupt,
        )
        with (
            patch("time.time", side_effect=lambda: now),
            self.assertRaisesRegex(
                ColabDispatcherError, "stale_production_health_signal"
            ),
        ):
            disp.dispatch_plan(req, catalog_envelopes=self._catalog(), now_ts=now)
        self.assertEqual(self.colab_cli.new_calls, 1)
        self.assertEqual(len(self.colab_cli.stop_calls), 1)

    def test_named_and_anonymous_preexisting_peers_survive_reaping(self):
        peer = "research-aaaa1111bbbb2222"
        self.colab_cli.sessions["peer"] = ColabServerSession(
            endpoint="peer", session_name=peer, hardware="T4"
        )
        req = self._build_gpu_v4_request(max_parallel_shards=1, trials=1)
        disp = self._make_dispatcher()
        disp.dispatch_plan(req, catalog_envelopes=self._catalog(), now_ts=self.now_ts)
        disp.reaper.reap_once(now_ts=self.now_ts + 900, assume_controller_crashed=True)
        self.assertEqual(set(self.colab_cli.sessions), {"ep-unrelated-user", "peer"})
        self.assertEqual(len(self.colab_cli.stop_calls), 1)

    def test_hosted_bootstrap_reports_come_from_the_assigned_vm(self):
        cli = self.colab_cli
        original = cli.exec_script
        phases = []
        mode = "ok"

        def remote(session, script, **kwargs):
            if script.name != "colab_session_worker.py":
                return original(session, script, **kwargs)
            vm = cli.vm_root / cli._endpoint_for(session) / "content"
            request = decode((vm / "bootstrap.request.json").read_bytes())
            self.assertEqual(request["session"], session)
            self.assertEqual(request["endpoint"], cli._endpoint_for(session))
            stage = request["stage"]
            phases.append(stage)
            probe = self._simulated_gpu_probe(session, "CPU" if mode == "cpu" else "T4")
            reply = dict(request=request, host=probe.to_dict())
            if stage == "smoke":
                self.assertTrue(request["install"])
                self.assertTrue((vm / "requirements.lock").is_file())
                version = self.wheel_manifest.by_package()["polars"].version
                reply.update(
                    checked={"numpy": "1.26.4", "polars": version},
                    values=[73, 83, 174, 198],
                )
                if mode == "mismatch":
                    request["session"] = "other"
            (vm / f"bootstrap.{stage}.json").write_bytes(encode(reply))
            return b""

        disp = self._make_dispatcher(
            simulated_host_probe=None,
            validation_only=True,
            required_packages=("numpy", "polars"),
            pip_installer=lambda *_: self.fail("controller installer invoked"),
            custom_smoke_runner=lambda *_: self.fail("controller smoke invoked"),
        )
        with (
            patch.object(cli, "exec_script", remote),
            patch("shutil.which", return_value=None),
        ):
            for mode in ("ok", "cpu", "mismatch"):
                req = self._build_gpu_v4_request(
                    request_id="req-bootstrap-" + mode,
                    max_parallel_shards=1,
                    trials=1,
                )
                if mode == "ok":
                    result = disp.dispatch_plan(
                        req, catalog_envelopes=self._catalog(), now_ts=self.now_ts
                    )
                    self.assertEqual(result.status, "validation_complete")
                    rec = next(iter(result.shard_receipts.values()))
                    self.assertFalse(rec.vram_receipt["simulated"])
                    assert rec.bootstrap_receipt is not None
                    self.assertEqual(rec.bootstrap_receipt["gpu_model"], "NVIDIA T4")
                else:
                    with self.assertRaises(ColabBootstrapAbortError):
                        disp.dispatch_plan(
                            req, catalog_envelopes=self._catalog(), now_ts=self.now_ts
                        )
                self.assertEqual(set(cli.sessions), {"ep-unrelated-user"})
        self.assertEqual(phases, ["probe", "smoke", "probe", "probe", "smoke"])
        self.assertEqual(cli.new_calls, len(cli.stop_calls))

    def test_duplicate_shard_race_idempotent_deduplication_and_divergence_guard(
        self,
    ) -> None:
        req = self._build_gpu_v4_request(
            request_id="req-race-dedup",
            max_parallel_shards=2,
            trials=2,
        )
        shards = split_v4_plan_into_shards(req)

        def _make_receipt(
            shard_idx: int,
            *,
            claimant_kind: str,
            claimant_id: str,
            metric_val: str,
            completed_at: int,
        ) -> ShardExecutionReceipt:
            spec = shards[shard_idx]
            out_dig = format_sha256_digest(
                encode([spec.experiment_id, metric_val, claimant_id])
            )
            return ShardExecutionReceipt(
                schema="research-shard-receipt.v1",
                plan_digest=req.key,
                experiment_id=spec.experiment_id,
                shard_id=spec.shard_id,
                shard_index=spec.shard_index,
                total_shards=spec.total_shards,
                claimant_kind=claimant_kind,
                claimant_id=claimant_id,
                session_name="research-1122334455667788",
                resumed_from_step=0,
                completed_steps=spec.total_steps,
                pulled_partition_ids=("p-0000",),
                bytes_pulled=512,
                primary_metric_value=metric_val,
                rank_ic=metric_val,
                net_return="0.025",
                turnover="0.10",
                max_abs_error="0.000001",
                max_rel_error="0.00001",
                output_digest=out_dig,
                vram_receipt={
                    "allocated_tier": "T4",
                    "compute_units_charged": "0.05",
                    "degradation_reason": "none",
                    "effective_batch_size": 1,
                    "effective_block_shape": [32, 16],
                    "estimated_vram_mb": 3072,
                    "peak_vram_mb": 2048,
                    "transitions": ["allocated:T4"],
                    "wall_seconds": 12,
                },
                bootstrap_receipt=None,
                pull_context_audit=None,
                completed_at=completed_at,
            )

        # Extreme race on shard-00: both 24h node and Colab finish within declared `abs_tol = "0.0001"`.
        rec_s0_colab = _make_receipt(
            0,
            claimant_kind="colab_dispatcher",
            claimant_id="prod-colab-dispatcher",
            metric_val="0.06002",
            completed_at=self.now_ts,
        )
        rec_s0_node = _make_receipt(
            0,
            claimant_kind="research_node_24h",
            claimant_id="node-24h-alpha",
            metric_val="0.06000",
            completed_at=self.now_ts + 2,
        )
        rec_s1_colab = _make_receipt(
            1,
            claimant_kind="colab_dispatcher",
            claimant_id="prod-colab-dispatcher",
            metric_val="0.05000",
            completed_at=self.now_ts + 1,
        )

        winners, dedup_count, merged = deduplicate_and_merge_shard_receipts(
            req,
            shards,
            (rec_s0_colab, rec_s0_node, rec_s1_colab),
        )
        self.assertEqual(dedup_count, 1)
        self.assertEqual(len(winners), 2)
        # 24h node deterministically wins tie-break, and shard-00 is NEVER double-counted!
        self.assertEqual(winners["shard-00"].claimant_kind, "research_node_24h")
        self.assertIsNotNone(merged)
        assert merged is not None
        self.assertEqual(merged.completed_shards, 2)
        self.assertEqual(len(self.holdout_data.get_calls), 0)

        # Divergent duplicate exceeding `abs_tol = "0.0001"` & `rel_tol = "0.001"` fails closed!
        rec_s0_divergent = _make_receipt(
            0,
            claimant_kind="colab_dispatcher",
            claimant_id="prod-colab-rogue",
            metric_val="0.18000",
            completed_at=self.now_ts + 3,
        )
        with self.assertRaises(ShardDivergenceConflictError):
            deduplicate_and_merge_shard_receipts(
                req,
                shards,
                (rec_s0_node, rec_s0_divergent, rec_s1_colab),
            )

    def test_abnormal_exit_and_policy_revocation_always_run_finally_colab_stop(
        self,
    ) -> None:
        # 1. Unhandled kernel crash inside shard -> `finally` tears down Colab session & wipes scratch!
        def _exploding_kernel(_ctx: ShardStepContext) -> tuple[Decimal, int]:
            raise ValueError("unexpected numerical singularity")

        dispatcher = self._make_dispatcher(shard_step_kernel=_exploding_kernel)
        req = self._build_gpu_v4_request(
            request_id="req-abnormal-exit",
            max_parallel_shards=1,
            trials=1,
        )
        with self.assertRaises(ValueError):
            dispatcher.dispatch_plan(
                req,
                catalog_envelopes=self._catalog(),
                now_ts=self.now_ts,
            )
        active_after, usage_after = self.colab_cli.checked_sessions()
        self.assertEqual(set(active_after.keys()), {"ep-unrelated-user"})
        self.assertEqual(usage_after.active_assignments, 1)
        self.assertEqual(list(dispatcher.scratch_root.glob("*")), [])

        # 2. Mid-run policy revocation -> aborts shard and tears down Colab session in `finally`!
        def _revoke_mid_run_kernel(ctx: ShardStepContext) -> tuple[Decimal, int]:
            if ctx.step_index == 0:
                self.policy_ledger.revoke_policy(
                    self.policy.policy_id, now_ts=self.now_ts + 1
                )
            return Decimal("0.04"), 2

        disp_revoke = self._make_dispatcher(shard_step_kernel=_revoke_mid_run_kernel)
        req_revoke = self._build_gpu_v4_request(
            request_id="req-midrun-revocation",
            max_parallel_shards=1,
            trials=2,
        )
        with self.assertRaises(PolicyGrantError):
            disp_revoke.dispatch_plan(
                req_revoke,
                catalog_envelopes=self._catalog(),
                now_ts=self.now_ts,
            )
        active_after_rev, _ = self.colab_cli.checked_sessions()
        self.assertEqual(set(active_after_rev.keys()), {"ep-unrelated-user"})

    def test_controller_crash_orphan_session_reaper_low_cu_alert_and_node_selfcheck_status(
        self,
    ) -> None:
        # 1. Run 24h research node self-check suite publishing verified `gpu-capability-manifest.v1` to `research-out`!
        node_state_root = self.root / "node_24h_state"
        sim_spec = SimulatedHardwareSpec(
            devices=(
                GpuDeviceInfo(
                    index=0,
                    model_name="NVIDIA L4",
                    compute_capability="sm_89",
                    total_vram_mb=23_040,
                    free_vram_mb=21_800,
                    temperature_c=49,
                    power_watts=45,
                ),
            ),
            nvidia_driver_version="550.90.07",
            cuda_runtime_version="12.4",
            disk_total_mb=204_800,
            disk_free_mb=120_000,
        )
        policy_file = self.root / "node_policy.json"
        self.policy.write_private_file(policy_file)

        selfcheck_res = run_node_selfcheck(
            node_state_root,
            node_id="office-24h-l4-node",
            dev_read_transport=self.dev_data,
            scoped_output_transport=self.research_out,
            pinned_dataset_ref=self.bars_ref,
            grant_path=policy_file,
            simulated_spec=sim_spec,
            now_ts=self.now_ts,
        )
        self.assertTrue(selfcheck_res.all_passed)
        self.assertEqual(
            selfcheck_res.capability_manifest.schema,
            "gpu-capability-manifest.v1",
        )
        self.assertEqual(
            selfcheck_res.capability_manifest.verification_mode,
            "simulated_verification",
        )
        self.assertEqual(selfcheck_res.capability_manifest.status, "ready_idle")
        self.assertEqual(
            set(selfcheck_res.checks.keys()),
            {
                "backprop_step",
                "cpu_parity_crosscheck",
                "drive_read_and_scoped_writeback",
                "factor_kernel",
                "gpu_tensor_op",
                "optimization_step",
                "snapshot_sha256_check",
            },
        )

        # 2. Simulate controller crash leaving 2 leaked `research-*` sessions on Colab + low CU balance (`3.20` <= `5.0`)!
        crash_state = self.root / "crashed_controller_state"
        ledger = ColabSessionLedger(
            crash_state / "colab_sessions.sqlite",
            max_concurrent_sessions=4,
            cu_budget_limit="30.0",
        )
        self.addCleanup(ledger.close)

        acct_dig = digest(RESEARCH_EMAIL.lower().encode("utf-8"))
        plan_dig = digest(b"crashed-plan")
        pre_eps = tuple(self.colab_cli.list_sessions().keys())

        # Orphan 1: recorded in ledger, controller crashed while `running`.
        s1 = "research-aaaa1111bbbb2222"
        ledger.reserve_session(
            session_name=s1,
            account_digest=acct_dig,
            plan_digest=plan_dig,
            shard_id="shard-00",
            allocated_tier="T4",
            estimated_vram_mb=2048,
            reserved_cu="1.0",
            lease_expires_at=self.now_ts + 300,
            pre_existing_endpoints=pre_eps,
            now_ts=self.now_ts - 50,
        )
        srv1 = self.colab_cli.create_session(
            s1, device="T4", pre_existing_endpoints=pre_eps
        )
        ledger.bind_endpoint_and_state(
            s1,
            endpoint=srv1.endpoint,
            lifecycle_state="running",
            now_ts=self.now_ts - 45,
        )

        # Orphan 2: delayed server allocation `research-*` that arrived after controller crashed before DB commit!
        s2 = "research-cccc3333dddd4444"
        self.colab_cli.create_session(s2, device="L4", pre_existing_endpoints=pre_eps)
        self.colab_cli.remaining_cu = "3.20"

        status_path = crash_state / "research_dispatcher.json"
        reaper = OrphanSessionReaper(
            cli=self.colab_cli,
            ledger=ledger,
            status_json_path=status_path,
            low_cu_threshold="5.0",
        )
        report = reaper.reap_once(
            now_ts=self.now_ts,
            assume_controller_crashed=True,
            research_out_transport=self.research_out,
        )

        self.assertEqual(set(report.reaped_sessions), {s1, s2})
        self.assertEqual(report.active_colab_sessions, 0)
        self.assertTrue(report.low_cu_alert)
        self.assertEqual(report.remaining_daily_cu, "3.2")

        # Unrelated user session (`ep-unrelated-user`) was NEVER touched!
        remaining_srv, usage_srv = self.colab_cli.checked_sessions()
        self.assertEqual(set(remaining_srv.keys()), {"ep-unrelated-user"})
        self.assertEqual(usage_srv.active_assignments, 1)

        # Verify exact `research_dispatcher` status JSON fields!
        written_status = decode(status_path.read_bytes())
        for req_key in (
            "status",
            "active_colab_sessions",
            "max_colab_sessions",
            "last_orphan_reap_at",
            "reaped_orphans",
            "online_research_nodes",
        ):
            self.assertIn(req_key, written_status)
        self.assertEqual(written_status["status"], "degraded_low_cu")
        self.assertEqual(written_status["active_colab_sessions"], 0)
        self.assertEqual(written_status["max_colab_sessions"], 4)
        self.assertEqual(written_status["reaped_orphans"], 2)
        self.assertEqual(len(written_status["online_research_nodes"]), 1)
        self.assertEqual(
            written_status["online_research_nodes"][0]["node_id"],
            "office-24h-l4-node",
        )

    def test_production_ingest_backlog_health_guard_pauses_new_allocations_without_killing_teardown(
        self,
    ) -> None:
        health_sig = StaticProductionHealthSignal(healthy=True)
        dispatcher = self._make_dispatcher(health_signal=health_sig)

        # Simulate an already-finishing session entering teardown right as ingest backlog trips!
        finishing_name = "research-eeee5555ffff6666"
        pre_eps = tuple(self.colab_cli.list_sessions().keys())
        dispatcher.session_ledger.reserve_session(
            session_name=finishing_name,
            account_digest=dispatcher.account_digest,
            plan_digest=digest(b"in-flight-plan"),
            shard_id="shard-00",
            allocated_tier="T4",
            estimated_vram_mb=2048,
            reserved_cu="0.5",
            lease_expires_at=self.now_ts + 300,
            pre_existing_endpoints=pre_eps,
            now_ts=self.now_ts,
        )
        srv = self.colab_cli.create_session(
            finishing_name,
            device="T4",
            pre_existing_endpoints=pre_eps,
        )
        dispatcher.session_ledger.bind_endpoint_and_state(
            finishing_name,
            endpoint=srv.endpoint,
            lifecycle_state="running",
            now_ts=self.now_ts,
        )

        # Trip production ingest backlog alert!
        health_sig.set_state(
            healthy=False,
            ingest_backlog_tripped=True,
            reason="ib_minute_ingest_backlog_high",
        )

        # 1. New plan allocation is paused with zero new `colab new` calls:
        calls_before = self.colab_cli.new_calls
        req = self._build_gpu_v4_request(
            request_id="req-paused-by-ingest-guard",
            max_parallel_shards=2,
            trials=2,
        )
        paused_out = dispatcher.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts + 5,
        )
        self.assertEqual(paused_out.status, "paused_production_health_guard")
        self.assertEqual(paused_out.colab_sessions_allocated, 0)
        self.assertEqual(self.colab_cli.new_calls, calls_before)

        # 2. Already-finishing session was NOT killed abruptly, and completes clean teardown!
        self.assertIn(srv.endpoint, self.colab_cli.list_sessions())
        settled = teardown_colab_session(
            cli=self.colab_cli,
            ledger=dispatcher.session_ledger,
            session_name=finishing_name,
            terminal_state="stopped",
            actual_cu="0.12",
            stop_reason="normal_completion",
            now_ts=self.now_ts + 10,
        )
        self.assertEqual(settled.lifecycle_state, "stopped")
        self.assertNotIn(srv.endpoint, self.colab_cli.list_sessions())

        # 3. Also verify JsonFileProductionHealthSignal pauses on high ingest_backlog_count:
        health_json = self.root / "production_health.json"
        health_json.write_bytes(
            encode(
                {
                    "healthy": True,
                    "ingest_backlog_count": 120,
                    "observed_at": self.now_ts,
                    "trading_health_alert": False,
                }
            )
        )
        file_sig = JsonFileProductionHealthSignal(
            health_json, max_ingest_backlog_count=50
        )
        snap = file_sig.check_health(now_ts=self.now_ts + 10)
        self.assertTrue(snap.should_pause_new_allocations)
        self.assertTrue(snap.ingest_backlog_tripped)

    def test_manual_study_grant_v2_fallback_works_without_policy_ledger(self) -> None:
        req = self._build_gpu_v4_request(
            request_id="req-manual-grant-fallback",
            max_parallel_shards=1,
            trials=1,
        )
        manual_grant = {
            "cohort": digest(b"manual-cohort-v2"),
            "cross_device": True,
            "derive_non_display": True,
            "expires_at": req.expires_at,
            "input": self.research_in.target_identity(),
            "output": self.research_out.target_identity(),
            "purposes": ["research", "gpu"],
            "redistribute": False,
            "request": req.key,
            "retain_outputs": True,
            "schema": "study-grant.v2",
            "snapshot": req.snapshot,
            "sole_evaluator": False,
        }
        disp_manual = self._make_dispatcher(
            policy_grant=None,
            policy_ledger=None,
            manual_grants_by_request={req.key: manual_grant},
        )
        outcome = disp_manual.dispatch_plan(
            req,
            catalog_envelopes=self._catalog(),
            now_ts=self.now_ts,
        )
        self.assertEqual(outcome.status, "verified_complete")
        self.assertEqual(outcome.completed_shards, 1)


if __name__ == "__main__":
    unittest.main()
