"""Unit and fault-injection tests for Drive research snapshot publishing and library migration."""

from contextlib import closing, contextmanager, redirect_stdout
import csv
from datetime import UTC, datetime
from decimal import Decimal
from importlib import import_module
from importlib.util import find_spec
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import (
    CatalogIndex,
    format_sha256_digest,
    LicensePolicy,
    MutableVersionError,
    ObjectRef,
    VersionConflictError,
)
from fertile_finance.core.research_dataset import (
    ColumnSpec,
    EquityBarRecord,
    HoldoutContaminationError,
    MacroEarningsRecord,
    OptionChainEntry,
    OptionOpenInterestRecord,
    OptionQuoteRecord,
    OptionTradeRecord,
    PrecisionViolationError,
)
from fertile_finance.core.research_plan import decode
from fertile_finance.data_layer.drive_library_migration import (
    SourceMutationError,
    main as migration_cli_main,
    parse_safe_yaml_or_json,
    rollback_active_pointer,
    run_dry_run_report,
    scan_legacy_drive_roots,
    stage_isolated_migration,
    switch_active_pointer,
    verify_staged_release,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    PARQUET_MAGIC,
    STDLIB_BLOCK_MAGIC,
    CredentialBoundaryViolationError,
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    RcloneScopedDriveTransport,
    RemoteSnapshotIntegrityError,
    SnapshotLicenseGateError,
    SnapshotObjectNotFoundError,
    TransportUnavailableError,
    assert_disjoint_targets,
    build_factor_panel_columns,
    decode_columnar_partition,
    ensure_sanitized_publisher_config,
    extract_macro_archive_records,
    extract_minutes_ledger_bars,
    extract_options_ledger_rows,
    has_pyarrow,
    pull_research_partitions,
)
from fertile_finance.runtime.research.publish import parquet_panel


DAY_NS = 86_400_000_000_000
MIN_NS = 60_000_000_000
BASE_NS = 1_704_153_600_000_000_000  # 2024-01-02T00:00:00Z


def _make_license(
    *,
    license_id: str = "synthetic-research-v1",
    cross_device: bool = True,
    hosted_colab: bool = True,
    display_allowed: bool = True,
    derive_allowed: bool = True,
    expires_at_ns: int | None = BASE_NS + 365 * DAY_NS,
    revoked: bool = False,
) -> LicensePolicy:
    return LicensePolicy(
        license_id=license_id,
        cross_device=cross_device,
        hosted_colab=hosted_colab,
        display_allowed=display_allowed,
        derive_allowed=derive_allowed,
        expires_at_ns=expires_at_ns,
        revoked=revoked,
        revoked_reason="operator_revoked" if revoked else None,
    )


def _make_bar(
    symbol: str,
    day_offset: int,
    *,
    avail_delay_ns: int = 0,
    gap_status: str = "bar",
    price_str: str = "185.25",
) -> EquityBarRecord:
    ex_ts = BASE_NS + day_offset * DAY_NS + 16 * 3600 * 1_000_000_000
    avail_ts = ex_ts + avail_delay_ns
    if gap_status != "bar":
        return EquityBarRecord(
            instrument_id=f"{symbol}.XNAS",
            listing_root=symbol,
            frequency="1d",
            timezone="America/New_York",
            calendar="XNYS",
            adjustment_basis="point_in_time_split",
            corporate_action_revision="rev-1",
            exchange_ts_ns=ex_ts,
            first_available_ts_ns=avail_ts,
            recorded_ts_ns=avail_ts,
            gap_status=gap_status,
        )
    px = Decimal(price_str)
    return EquityBarRecord(
        instrument_id=f"{symbol}.XNAS",
        listing_root=symbol,
        frequency="1d",
        timezone="America/New_York",
        calendar="XNYS",
        adjustment_basis="point_in_time_split",
        corporate_action_revision="rev-1",
        exchange_ts_ns=ex_ts,
        first_available_ts_ns=avail_ts,
        recorded_ts_ns=avail_ts,
        gap_status="bar",
        open_px=px - Decimal("0.50"),
        high_px=px + Decimal("1.25"),
        low_px=px - Decimal("1.00"),
        close_px=px,
        volume_qty=Decimal("12500"),
        amount_notional=px * Decimal("12500"),
    )


class _SimulatedRcloneDriveBackend:
    """Deterministic in-memory simulator for rclone --drive-root-folder-id CLI invocations."""

    def __init__(self) -> None:
        self.folders: dict[str, dict[str, bytes]] = {}
        self.commands: list[list[str]] = []
        self.fail_mode: str | None = None

    def run(
        self, cmd: list[str], **kwargs: object
    ) -> subprocess.CompletedProcess[bytes]:
        self.commands.append(list(cmd))
        if cmd[0] != "rclone" or "--drive-root-folder-id" not in cmd:
            raise AssertionError(f"Expected scoped rclone command, got {cmd}")
        if any("drive.mount" in arg or "/content/drive" in arg for arg in cmd):
            raise AssertionError(f"Forbidden drive.mount token in {cmd}")
        env = kwargs.get("env")
        if not isinstance(env, dict) or any(
            k not in ("PATH", "HOME", "LANG") for k in env
        ):
            raise AssertionError("Unsanitized subprocess environment passed to rclone")

        if self.fail_mode == "auth_error":
            raise subprocess.CalledProcessError(1, cmd, output=b"")

        folder_idx = cmd.index("--drive-root-folder-id") + 1
        folder_id = cmd[folder_idx]
        bucket = self.folders.setdefault(folder_id, {})
        subcmd = cmd[1]

        if subcmd == "lsjson":
            if "--stat" in cmd:
                spec = cmd[3]
                _, rel = spec.split(":", 1)
                if rel in bucket:
                    body = json.dumps(
                        {
                            "Path": rel,
                            "Name": Path(rel).name,
                            "Size": len(bucket[rel]),
                            "IsDir": False,
                        }
                    ).encode("utf-8")
                    return subprocess.CompletedProcess(cmd, 0, stdout=body, stderr=b"")
                raise subprocess.CalledProcessError(3, cmd, output=b"")
            spec = cmd[4]
            _, prefix = spec.split(":", 1)
            prefix_clean = prefix.strip("/")
            matched: list[dict[str, object]] = []
            for key in sorted(bucket):
                if (
                    not prefix_clean
                    or key.startswith(prefix_clean + "/")
                    or key == prefix_clean
                ):
                    sub_rel = (
                        key[len(prefix_clean) :].lstrip("/") if prefix_clean else key
                    )
                    matched.append(
                        {
                            "Path": sub_rel or Path(key).name,
                            "Size": len(bucket[key]),
                            "IsDir": False,
                        }
                    )
            if prefix_clean and not matched:
                raise subprocess.CalledProcessError(3, cmd, output=b"")
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(matched).encode("utf-8"), stderr=b""
            )

        if subcmd == "copyto":
            src_file = Path(cmd[2])
            _, rel = cmd[3].split(":", 1)
            if (
                "--immutable" in cmd
                and rel in bucket
                and bucket[rel] != src_file.read_bytes()
            ):
                raise subprocess.CalledProcessError(1, cmd, output=b"")
            bucket[rel] = src_file.read_bytes()
            return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

        if subcmd == "cat":
            _, rel = cmd[2].split(":", 1)
            if rel not in bucket:
                raise subprocess.CalledProcessError(4, cmd, output=b"")
            raw = bucket[rel]
            if "--count" in cmd:
                limit = int(cmd[cmd.index("--count") + 1])
                raw = raw[:limit]
            return subprocess.CompletedProcess(cmd, 0, stdout=raw, stderr=b"")

        raise AssertionError(f"Unhandled rclone subcommand {subcmd}")


@unittest.skipUnless(find_spec("pyarrow"), "Requires PyArrow")
class ResearchParquetReadTests(unittest.TestCase):
    def setUp(self):
        pa = import_module("pyarrow")
        self.pq = import_module("pyarrow.parquet")
        self.price = Decimal("12345678901234567.1234567890123456")
        self.when = datetime(2025, 1, 2, 21, tzinfo=UTC)
        table = pa.table(
            {
                "decision_ts": [self.when],
                "asset_id": ["SYN"],
                "close": pa.array([self.price], type=pa.decimal128(34, 16)),
                "observation_ts": [self.when],
                "first_available_ts": [self.when],
                "is_member": [True],
                "membership_effective_ts": [self.when],
                "membership_available_ts": [self.when],
            }
        )
        self.payload = self.encode(table)
        self.incomplete = self.encode(table.drop(["close"]))

    def encode(self, table):
        sink = io.BytesIO()
        self.pq.write_table(table, sink)
        return sink.getvalue()

    @contextmanager
    def track(self, method, *, fail=False, **options):
        from unittest.mock import Mock, patch

        original = self.pq.ParquetFile
        opened = []

        def open_file(source, **kwargs):
            file = original(source, **kwargs)
            read = Mock(wraps=getattr(file, method))
            if fail:
                read.side_effect = OSError("interrupted Parquet read")
            setattr(file, method, read)
            file.close = Mock(wraps=file.close)
            opened.append((file, read))
            return file

        # Keep the source alive even on constructor failure. GC must not close it for us.
        with patch.object(self.pq, "ParquetFile", side_effect=open_file) as factory:
            yield
        factory.assert_called_once()
        source = factory.call_args.args[0]
        self.assertEqual(
            (factory.call_args.kwargs.get("pre_buffer"), source.closed), (False, True)
        )
        if opened:
            ((file, read),) = opened
            file.close.assert_called_once()
            self.assertTrue(file.closed)
            if options:
                read.assert_called_once_with(use_threads=False, **options)
            else:
                read.assert_not_called()

    def test_projected_partition(self):
        def decode_price(payload):
            return decode_columnar_partition(
                payload,
                [
                    ColumnSpec("asset_id", "string"),
                    ColumnSpec("close", "decimal128", precision=34, scale=16),
                ],
                partition_format="parquet",
                select_columns=("close",),
            )

        with self.subTest("success"), self.track("read", columns=["close"]):
            self.assertEqual(decode_price(self.payload), [{"close": self.price}])
        with (
            self.subTest("interrupt"),
            self.track("read", columns=["close"], fail=True),
        ):
            with self.assertRaises(RemoteSnapshotIntegrityError) as error:
                decode_price(self.payload)
            self.assertIsInstance(error.exception.__cause__, OSError)
        for payload in (self.incomplete, b"PAR1brokenPAR1"):
            with self.subTest(size=len(payload)), self.track("read"):
                with self.assertRaises(RemoteSnapshotIntegrityError):
                    decode_price(payload)

    def test_approved_panel(self):
        ts = self.when.isoformat()
        mark = ["SYN", str(self.price), ts, ts, True, ts, ts]
        with self.subTest("success"), self.track("iter_batches", batch_size=1024):
            self.assertEqual(parquet_panel(self.payload), [[ts, [mark]]])
        with (
            self.subTest("interrupt"),
            self.track("iter_batches", batch_size=1024, fail=True),
        ):
            with self.assertRaises(OSError):
                parquet_panel(self.payload)
        for payload in (self.incomplete, b"PAR1brokenPAR1"):
            with self.subTest(size=len(payload)), self.track("iter_batches"):
                with self.assertRaises(ValueError):
                    parquet_panel(payload)

    def test_publisher_uses_the_scoped_reader_after_approval(self):
        from fertile_finance.core.research_plan import digest, encode
        from fertile_finance.runtime.research.publish import prepare

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "daily.parquet"
            path.write_bytes(self.payload)
            grant = Path(tmp) / "approval"
            grant.touch(mode=0o600)
            expiry = 4_102_444_800
            grant.write_bytes(
                encode(
                    dict(
                        record_local=True,
                        derive_non_display=True,
                        redistribute=False,
                        prices_comparable=True,
                        retain_research_outputs=True,
                        source_sha256=digest(self.payload),
                        calendar_sha256=digest(encode([self.when.isoformat()])),
                        expires_at=expiry,
                        evidence="synthetic test",
                        price_basis="unadjusted",
                    )
                )
            )
            # One valid session reaches the split, but cannot form a study.
            with self.track("iter_batches", batch_size=1024):
                with self.assertRaisesRegex(ValueError, "Insufficient sessions"):
                    prepare(
                        parquet=path,
                        grant=grant,
                        expires_at=expiry,
                        price_basis="unadjusted",
                    )


class DriveResearchSnapshotTests(unittest.TestCase):
    def test_recover_manifest_before_watermark_and_serialize_distinct_objects(self):
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch

        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def publisher():
                return DriveResearchSnapshotPublisher(
                    dev_transport=LocalDirectoryTransport(root / "dev"),
                    holdout_transport=LocalDirectoryTransport(root / "hold"),
                    state_dir=root / "state",
                )

            def commit(writer, name, version):
                return writer.publish_dataset(
                    kind="dataset_bars",
                    object_id="feeds/" + name,
                    version=version,
                    source="ibkr_verified",
                    license_policy=_make_license(hosted_colab=True),
                    dev_cutoff_ns=BASE_NS + 2 * DAY_NS,
                    rows=[_make_bar("AAPL", 0)],
                    frequency="1d",
                    created_at_ns=BASE_NS + 3 * DAY_NS + version,
                ).dev_manifest

            first = publisher()
            with patch.object(
                first, "_record_watermark", side_effect=OSError("offline")
            ):
                with self.assertRaises(OSError):
                    commit(first, "seed", 1)
            one = commit(publisher(), "seed", 1)
            self.assertEqual(one, commit(publisher(), "seed", 1))
            two = commit(publisher(), "seed", 2)
            self.assertEqual(two, commit(publisher(), "seed", 2))
            assert one is not None and two is not None
            self.assertEqual(two.previous_manifest_digest, one.manifest_digest)
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = [
                    pool.submit(commit, publisher(), name, 1)
                    for name in ("alpha", "beta")
                ]
                for future in results:
                    future.result()
            self.assertCountEqual(
                [m.envelope.ref.id for m in first.dev_bar_manifests()],
                ["feeds/seed", "feeds/seed", "feeds/alpha", "feeds/beta"],
            )

    def test_decimal_and_reference_round_trip(self):
        from decimal import localcontext
        from fertile_finance.core.object_ref import storage_object_id
        from fertile_finance.data_layer.research_drive_snapshot import (
            build_factor_panel_columns,
            encode_columnar_partition,
            decode_columnar_partition,
        )

        self.assertNotEqual(storage_object_id("a/b__c"), storage_object_id("a__b/c"))
        self.assertNotEqual(storage_object_id("a_/b"), storage_object_id("a___b"))
        columns = [c for c in build_factor_panel_columns() if c.name == "factor_value"]
        rows = [{"factor_value": Decimal("1234567890123456789.1234567890")}]
        with localcontext() as ctx:
            ctx.prec = 10
            for parquet in (True, False):
                data, fmt, *_ = encode_columnar_partition(
                    rows, columns, prefer_parquet=parquet
                )
                self.assertEqual(
                    decode_columnar_partition(data, columns, partition_format=fmt), rows
                )
        ref = ObjectRef("dataset_bars", "a/b", "1", "sha256:" + "0" * 64)
        self.assertEqual({ref, ObjectRef(ref.kind, ref.id, 1, ref.digest)}, {ref})

    def test_physical_dev_holdout_isolation_and_zero_holdout_bytes_in_dev(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            same_a = LocalDirectoryTransport(root / "same")
            same_b = LocalDirectoryTransport(root / "same")
            nested_child = LocalDirectoryTransport(root / "same" / "nested")
            with self.assertRaises(HoldoutContaminationError):
                assert_disjoint_targets(same_a, same_b)
            with self.assertRaises(HoldoutContaminationError):
                assert_disjoint_targets(same_a, nested_child)

            sim = _SimulatedRcloneDriveBackend()
            rc_same_1 = RcloneScopedDriveTransport(
                "research-drive", "1AbCdEfGhIjKlMnOpQrSt", runner=sim.run
            )
            rc_same_2 = RcloneScopedDriveTransport(
                "research-drive", "1AbCdEfGhIjKlMnOpQrSt", runner=sim.run
            )
            with self.assertRaises(HoldoutContaminationError):
                assert_disjoint_targets(rc_same_1, rc_same_2)

            dev_dir = root / "drive_dev"
            holdout_dir = root / "drive_holdout"
            dev_transport = LocalDirectoryTransport(dev_dir)
            holdout_transport = LocalDirectoryTransport(holdout_dir)

            publisher = DriveResearchSnapshotPublisher(
                dev_transport=dev_transport,
                holdout_transport=holdout_transport,
                state_dir=root / "state",
                max_rows_per_partition=2,
            )

            # Day 0, Day 1, and settled_sparse Day 2 are <= dev_cutoff_ns.
            # Day 3 and delayed-availability Day 1 (first_available_ts_ns > dev_cutoff_ns) belong to Holdout!
            dev_cutoff_ns = BASE_NS + 2 * DAY_NS + 20 * 3600 * 1_000_000_000
            holdout_sentinel_price = "98765.4321"
            bars = [
                _make_bar("AAPL", day_offset=0, price_str="182.15"),
                _make_bar("MSFT", day_offset=1, price_str="375.40"),
                _make_bar("AAPL", day_offset=2, gap_status="settled_sparse"),
                _make_bar(
                    "NVDA",
                    day_offset=1,
                    avail_delay_ns=5 * DAY_NS,
                    price_str=holdout_sentinel_price,
                ),
                _make_bar("SPY", day_offset=4, price_str=holdout_sentinel_price),
            ]

            report = publisher.publish_dataset(
                kind="dataset_bars",
                object_id="us/equities_1d",
                version="1.0.0",
                source="ibkr_verified",
                license_policy=_make_license(hosted_colab=True),
                dev_cutoff_ns=dev_cutoff_ns,
                rows=bars,
                frequency="1d",
                export_target="hosted_colab",
                created_at_ns=BASE_NS + 10 * DAY_NS,
            )

            self.assertEqual(report.dev_rows_published, 3)
            self.assertEqual(report.holdout_rows_published, 2)
            assert report.dev_manifest is not None
            assert report.holdout_manifest is not None
            self.assertEqual(report.dev_manifest.envelope.visibility_partition, "dev")
            self.assertEqual(
                report.holdout_manifest.envelope.visibility_partition, "holdout"
            )
            self.assertEqual(
                report.dev_manifest.gap_summary,
                {"bar": 2, "settled_sparse": 1},
            )

            # Inspect every single file inside dev_dir: zero holdout symbols, prices, or digests!
            dev_files = dev_transport.list_files()
            self.assertTrue(len(dev_files) >= 3)
            holdout_sha_tokens = [
                p.sha256.encode("ascii") for p in report.holdout_manifest.partitions
            ]
            for rel in dev_files:
                raw_bytes = dev_transport.get_bytes(rel)
                self.assertNotIn(b"holdout_sentinel", raw_bytes)
                self.assertNotIn(holdout_sentinel_price.encode("ascii"), raw_bytes)
                self.assertNotIn(b"NVDA.XNAS", raw_bytes)
                for h_sha in holdout_sha_tokens:
                    self.assertNotIn(h_sha, raw_bytes)
                if rel.endswith(".parquet"):
                    self.assertTrue(raw_bytes.startswith(PARQUET_MAGIC))
                elif rel.endswith(".block.bin"):
                    self.assertTrue(raw_bytes.startswith(STDLIB_BLOCK_MAGIC))

    def test_credential_boundary_and_rclone_scoped_transport_parity(self) -> None:
        with self.assertRaises(CredentialBoundaryViolationError):
            ensure_sanitized_publisher_config({"catalog_key": "00" * 32})
        with self.assertRaises(CredentialBoundaryViolationError):
            ensure_sanitized_publisher_config({"remote": "history-drive:"})
        with self.assertRaises(CredentialBoundaryViolationError):
            ensure_sanitized_publisher_config(
                {"mount": "drive.mount('/content/drive')"}
            )

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad_cfg = root / "bad_rclone.conf"
            bad_cfg.write_text(
                "[research-crypt]\ntype = crypt\nremote = gdrive:\npassword = secret\n",
                encoding="utf-8",
            )
            with self.assertRaises(CredentialBoundaryViolationError):
                RcloneScopedDriveTransport(
                    "research-crypt",
                    "1DevFolderIdAbc12345",
                    rclone_config=bad_cfg,
                )
            with self.assertRaises(CredentialBoundaryViolationError):
                RcloneScopedDriveTransport("history-drive", "1DevFolderIdAbc12345")

            good_cfg = root / "good_rclone.conf"
            good_cfg.write_text(
                "[research-drive]\ntype = drive\nscope = drive.file\n",
                encoding="utf-8",
            )
            sim = _SimulatedRcloneDriveBackend()
            dev_rc = RcloneScopedDriveTransport(
                "research-drive",
                "1DevResearchRootFolder999",
                rclone_config=good_cfg,
                runner=sim.run,
            )
            holdout_rc = RcloneScopedDriveTransport(
                "research-drive",
                "1HoldoutVaultFolder88888",
                rclone_config=good_cfg,
                runner=sim.run,
            )
            publisher = DriveResearchSnapshotPublisher(
                dev_transport=dev_rc,
                holdout_transport=holdout_rc,
                state_dir=root / "rc_state",
                max_rows_per_partition=1,
            )

            dev_cutoff_ns = BASE_NS + 3 * DAY_NS
            bars = [
                _make_bar("AAPL", day_offset=0, price_str="180.05"),
                _make_bar("QQQ", day_offset=1, price_str="405.125"),
                _make_bar("IWM", day_offset=5, price_str="199.99"),
            ]
            report = publisher.publish_dataset(
                kind="dataset_bars",
                object_id="us/rclone_bars",
                version=1,
                source="ibkr_verified",
                license_policy=_make_license(hosted_colab=True),
                dev_cutoff_ns=dev_cutoff_ns,
                rows=bars,
                frequency="1d",
                export_target="hosted_colab",
                created_at_ns=BASE_NS + 10 * DAY_NS,
            )
            assert report.dev_manifest is not None
            self.assertEqual(report.dev_rows_published, 2)
            self.assertEqual(report.holdout_rows_published, 1)
            self.assertNotIn(
                "199.99",
                b"".join(sim.folders["1DevResearchRootFolder999"].values()).decode(
                    "latin1"
                ),
            )

            # Zero-cache pull over RcloneScopedDriveTransport selecting only QQQ and 2 columns.
            pulled = pull_research_partitions(
                dev_rc,
                report.dev_manifest.envelope.ref,
                execution_venue="hosted_colab",
                columns=("instrument_id", "close_px"),
                symbols=("QQQ",),
                at_ns=BASE_NS + 10 * DAY_NS,
            )
            self.assertEqual(len(pulled.rows), 1)
            self.assertEqual(pulled.rows[0]["instrument_id"], "QQQ.XNAS")
            self.assertIsInstance(pulled.rows[0]["close_px"], Decimal)
            self.assertEqual(pulled.rows[0]["close_px"], Decimal("405.1250000000"))
            self.assertEqual(len(pulled.pulled_partition_ids), 1)
            self.assertEqual(len(pulled.skipped_partition_ids), 1)

            # Simulate remote auth/network outage -> must fail closed, never return empty rows!
            sim.fail_mode = "auth_error"
            with self.assertRaises(TransportUnavailableError):
                pull_research_partitions(
                    dev_rc,
                    report.dev_manifest.envelope.ref,
                    execution_venue="hosted_colab",
                )

    def test_parquet_and_stdlib_columnar_parity_and_over_60k_row_cap(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Verify >60,000 rows (65,000 rows) publishes and pulls without legacy 60,000-row / 16 MiB cap.
            dev_large = LocalDirectoryTransport(root / "dev_large")
            hold_large = LocalDirectoryTransport(root / "hold_large")
            pub_large = DriveResearchSnapshotPublisher(
                dev_transport=dev_large,
                holdout_transport=hold_large,
                state_dir=root / "state_large",
                max_rows_per_partition=25_000,
            )
            factor_cols = build_factor_panel_columns(include_block_coords=True)
            large_rows = [
                {
                    "factor_id": f"f_{idx % 5}",
                    "instrument_id": f"SYM{idx % 50:02d}",
                    "listing_root": f"SYM{idx % 50:02d}",
                    "exchange_ts_ns": BASE_NS + (idx // 50) * MIN_NS,
                    "first_available_ts_ns": BASE_NS + (idx // 50) * MIN_NS,
                    "recorded_ts_ns": BASE_NS + (idx // 50) * MIN_NS,
                    "factor_value": Decimal(idx) / Decimal(10000),
                    "row_block": (idx % 4) // 2,
                    "col_block": idx % 2,
                }
                for idx in range(65_000)
            ]
            dev_cutoff_ns = BASE_NS + 5 * DAY_NS
            rep_large = pub_large.publish_dataset(
                kind="factor_corr_matrix",
                object_id="factors/large_panel",
                version=1,
                source="research_worker",
                license_policy=_make_license(),
                dev_cutoff_ns=dev_cutoff_ns,
                rows=large_rows,
                columns=factor_cols,
                primary_key=("factor_id", "instrument_id", "exchange_ts_ns"),
                created_at_ns=BASE_NS + 6 * DAY_NS,
            )
            assert rep_large.dev_manifest is not None
            self.assertEqual(rep_large.dev_rows_published, 65_000)
            expected_backend = (
                "pyarrow_parquet_zstd" if has_pyarrow() else "stdlib_columnar_block"
            )
            self.assertEqual(rep_large.dev_manifest.encoding_backend, expected_backend)

            # Pull only block (0, 1) -> skips all other matrix blocks!
            block_pull = pull_research_partitions(
                dev_large,
                rep_large.dev_manifest.envelope.ref,
                execution_venue="hosted_colab",
                columns=("factor_id", "factor_value"),
                block_coords=((0, 1),),
            )
            self.assertEqual(len(block_pull.rows), 65_000 // 4)
            self.assertTrue(len(block_pull.skipped_partition_ids) >= 3)
            self.assertIsInstance(block_pull.rows[0]["factor_value"], Decimal)

            # 2. Verify float rejection & stdlib fallback parity even when pyarrow is installed.
            with self.assertRaises(PrecisionViolationError):
                pub_large.publish_dataset(
                    kind="factor_panel",
                    object_id="factors/bad_float",
                    version=1,
                    source="research_worker",
                    license_policy=_make_license(),
                    dev_cutoff_ns=dev_cutoff_ns,
                    rows=[
                        {
                            "factor_id": "f0",
                            "instrument_id": "AAPL",
                            "listing_root": "AAPL",
                            "exchange_ts_ns": BASE_NS,
                            "first_available_ts_ns": BASE_NS,
                            "recorded_ts_ns": BASE_NS,
                            "factor_value": 1.2345,
                        }
                    ],
                    created_at_ns=BASE_NS + 6 * DAY_NS,
                )

            dev_fb = LocalDirectoryTransport(root / "dev_stdlib_fb")
            hold_fb = LocalDirectoryTransport(root / "hold_stdlib_fb")
            pub_fb = DriveResearchSnapshotPublisher(
                dev_transport=dev_fb,
                holdout_transport=hold_fb,
                state_dir=root / "state_fb",
                prefer_parquet=False,
            )
            sample_bars = [
                _make_bar("AAPL", day_offset=0, price_str="188.1234567891"),
                _make_bar("MSFT", day_offset=1, price_str="402.0000000005"),
            ]
            rep_fb = pub_fb.publish_dataset(
                kind="dataset_bars",
                object_id="us/fallback_bars",
                version=1,
                source="ibkr_verified",
                license_policy=_make_license(),
                dev_cutoff_ns=dev_cutoff_ns,
                rows=sample_bars,
                created_at_ns=BASE_NS + 6 * DAY_NS,
            )
            assert rep_fb.dev_manifest is not None
            self.assertEqual(
                rep_fb.dev_manifest.encoding_backend, "stdlib_columnar_block"
            )
            fb_pull = pull_research_partitions(
                dev_fb,
                rep_fb.dev_manifest.envelope.ref,
                columns=("instrument_id", "close_px"),
            )
            self.assertEqual(
                [r["close_px"] for r in fb_pull.rows],
                [Decimal("188.1234567891"), Decimal("402.0000000005")],
            )

    def test_license_gate_interrupted_upload_resume_and_corrupt_remote_fail_closed(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            dev_t = LocalDirectoryTransport(root / "dev")
            hold_t = LocalDirectoryTransport(root / "holdout")
            publisher = DriveResearchSnapshotPublisher(
                dev_transport=dev_t,
                holdout_transport=hold_t,
                state_dir=root / "state",
                max_rows_per_partition=1,
            )
            dev_cutoff_ns = BASE_NS + 5 * DAY_NS
            bars = [
                _make_bar("AAPL", day_offset=0, price_str="181.00"),
                _make_bar("MSFT", day_offset=1, price_str="370.00"),
                _make_bar("GOOG", day_offset=2, price_str="140.00"),
            ]

            # 1. License gate blocks hosted_colab=False before writing a single file!
            with self.assertRaises(SnapshotLicenseGateError) as ctx:
                publisher.publish_dataset(
                    kind="dataset_bars",
                    object_id="us/restricted_bars",
                    version=1,
                    source="vendor_local_only",
                    license_policy=_make_license(cross_device=True, hosted_colab=False),
                    dev_cutoff_ns=dev_cutoff_ns,
                    rows=bars,
                    export_target="hosted_colab",
                    created_at_ns=BASE_NS + 6 * DAY_NS,
                )
            self.assertEqual(
                ctx.exception.diagnostics["error_code"], "license_gate_blocked"
            )
            self.assertFalse(ctx.exception.diagnostics["actual_flags"]["hosted_colab"])
            self.assertEqual(dev_t.list_files(), ())

            # Publish as cross_device=True (not colab) -> succeeds on research_node_cross_device,
            # but pull_research_partitions MUST refuse execution_venue="hosted_colab"!
            rep_node_only = publisher.publish_dataset(
                kind="dataset_bars",
                object_id="us/node_only_bars",
                version=1,
                source="vendor_cross_device",
                license_policy=_make_license(cross_device=True, hosted_colab=False),
                dev_cutoff_ns=dev_cutoff_ns,
                rows=bars[:1],
                export_target="research_node_cross_device",
                created_at_ns=BASE_NS + 6 * DAY_NS,
            )
            assert rep_node_only.dev_manifest is not None
            with self.assertRaises(SnapshotLicenseGateError):
                pull_research_partitions(
                    dev_t,
                    rep_node_only.dev_manifest.envelope.ref,
                    execution_venue="hosted_colab",
                )

            # 2. Interrupted upload after writing partition 0: watermark MUST NOT advance and manifest is absent!
            def interrupt_after_first(stage: str, idx: int) -> None:
                if stage == "after_partition_write" and idx == 0:
                    raise TransportUnavailableError("simulated network drop mid-upload")

            with self.assertRaises(TransportUnavailableError):
                publisher.publish_dataset(
                    kind="dataset_bars",
                    object_id="us/resumable_bars",
                    version=1,
                    source="ibkr_verified",
                    license_policy=_make_license(),
                    dev_cutoff_ns=dev_cutoff_ns,
                    rows=bars,
                    created_at_ns=BASE_NS + 6 * DAY_NS,
                    fault_hook=interrupt_after_first,
                )
            self.assertIsNone(
                publisher.get_watermark("dataset_bars", "us/resumable_bars")
            )

            # Resume same publication: partition 0 is verified & reused idempotently!
            resumed = publisher.publish_dataset(
                kind="dataset_bars",
                object_id="us/resumable_bars",
                version=1,
                source="ibkr_verified",
                license_policy=_make_license(),
                dev_cutoff_ns=dev_cutoff_ns,
                rows=bars,
                created_at_ns=BASE_NS + 6 * DAY_NS,
            )
            self.assertEqual(resumed.reused_existing_partitions, 1)
            self.assertEqual(resumed.dev_rows_published, 3)
            wm = publisher.get_watermark("dataset_bars", "us/resumable_bars")
            self.assertIsNotNone(wm)
            assert resumed.dev_manifest is not None

            # 3. Corrupt remote read-back BEFORE manifest commit prevents watermark advance!
            def corrupt_before_verify(stage: str, idx: int) -> None:
                if stage == "before_partition_verify" and idx == 0:
                    for rel in dev_t.list_files(
                        "partitions/dataset_bars/us__bad_readback"
                    ):
                        target_file = dev_t.root / rel
                        raw = bytearray(target_file.read_bytes())
                        raw[-1] ^= 0xFF
                        target_file.write_bytes(bytes(raw))

            with self.assertRaises(RemoteSnapshotIntegrityError):
                publisher.publish_dataset(
                    kind="dataset_bars",
                    object_id="us/bad_readback",
                    version=1,
                    source="ibkr_verified",
                    license_policy=_make_license(),
                    dev_cutoff_ns=dev_cutoff_ns,
                    rows=bars[:1],
                    created_at_ns=BASE_NS + 6 * DAY_NS,
                    fault_hook=corrupt_before_verify,
                )
            self.assertIsNone(
                publisher.get_watermark("dataset_bars", "us/bad_readback")
            )

            # Republishing the same (kind, id, version) with altered rows fails closed with VersionConflictError!
            with self.assertRaises(VersionConflictError):
                publisher.publish_dataset(
                    kind="dataset_bars",
                    object_id="us/resumable_bars",
                    version=1,
                    source="ibkr_verified",
                    license_policy=_make_license(),
                    dev_cutoff_ns=dev_cutoff_ns,
                    rows=bars[:2],
                    created_at_ns=BASE_NS + 6 * DAY_NS,
                )

            # 4. Zero-cache pull fail-closed checks: mutable "latest", Holdout access, and bit-flip corruption!
            with self.assertRaises(MutableVersionError):
                pull_research_partitions(
                    dev_t,
                    {
                        "kind": "dataset_bars",
                        "id": "us/resumable_bars",
                        "version": "latest",
                        "digest": resumed.dev_manifest.envelope.ref.digest,
                    },
                )

            # Publish a dataset with holdout rows and verify hosted_colab cannot pull from hold_t!
            mixed_rep = publisher.publish_dataset(
                kind="dataset_bars",
                object_id="us/mixed_bars",
                version=1,
                source="ibkr_verified",
                license_policy=_make_license(),
                dev_cutoff_ns=BASE_NS + DAY_NS,
                rows=bars,
                created_at_ns=BASE_NS + 6 * DAY_NS,
            )
            assert mixed_rep.holdout_manifest is not None
            with self.assertRaises(HoldoutContaminationError):
                pull_research_partitions(
                    hold_t,
                    mixed_rep.holdout_manifest.envelope.ref,
                    execution_venue="hosted_colab",
                )

            # Corrupt a published dev partition file on disk -> pull_research_partitions fails closed!
            part0 = resumed.dev_manifest.partitions[0]
            part0_file = dev_t.root / part0.relpath
            corrupted = bytearray(part0_file.read_bytes())
            corrupted[len(corrupted) // 2] ^= 0x55
            part0_file.write_bytes(bytes(corrupted))
            with self.assertRaises(RemoteSnapshotIntegrityError):
                pull_research_partitions(dev_t, resumed.dev_manifest.envelope.ref)

            # Delete partition file -> fails closed with SnapshotObjectNotFoundError!
            part0_file.unlink()
            with self.assertRaises(SnapshotObjectNotFoundError):
                pull_research_partitions(dev_t, resumed.dev_manifest.envelope.ref)

    def test_production_sqlite_ledgers_options_and_macro_bridges(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Synthetic minutes-v1.sqlite with complete + settled_sparse + closed sessions.
            minutes_db = root / "minutes-v1.sqlite"
            with closing(sqlite3.connect(minutes_db)) as db, db:
                db.execute(
                    "CREATE TABLE handoff (id INTEGER PRIMARY KEY, imported_ns INTEGER)"
                )
                db.execute("INSERT INTO handoff VALUES (1, ?)", (BASE_NS,))
                db.execute(
                    """CREATE TABLE jobs (
                        day TEXT, symbol TEXT, venue TEXT, source TEXT,
                        state TEXT, cause TEXT, expected INTEGER, actual INTEGER,
                        updated_ns INTEGER, daily TEXT, bars BLOB
                    )"""
                )
                complete_bars = json.dumps(
                    {
                        "571": {
                            "open": "100.00",
                            "high": "101.00",
                            "low": "99.50",
                            "close": "100.50",
                            "volume": "500",
                        },
                        "572": {
                            "open": "100.50",
                            "high": "102.00",
                            "low": "100.25",
                            "close": "101.75",
                            "volume": "700",
                        },
                    }
                )
                expected_mins = 2
                actual_complete = 2
                actual_sparse = 1
                db.execute(
                    "INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "2024-01-02",
                        "AAPL",
                        "XNAS",
                        "ibkr",
                        "complete",
                        None,
                        expected_mins,
                        actual_complete,
                        BASE_NS + DAY_NS,
                        None,
                        complete_bars,
                    ),
                )
                sparse_bars = json.dumps(
                    {
                        "571": {
                            "open": "50.00",
                            "high": "50.25",
                            "low": "49.90",
                            "close": "50.10",
                            "volume": "10",
                        }
                    }
                )
                sparse_meta = json.dumps(
                    {
                        "schema": "settled-sparse.v1",
                        "expected": 2,
                        "observed": 1,
                        "confirmations": 2,
                        "presence": "bn",
                    }
                )
                db.execute(
                    "INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "2024-01-03",
                        "IWM",
                        "ARCX",
                        "ibkr",
                        "sparse",
                        "settled_sparse",
                        expected_mins,
                        actual_sparse,
                        BASE_NS + 2 * DAY_NS,
                        sparse_meta,
                        sparse_bars,
                    ),
                )

            extracted_bars = extract_minutes_ledger_bars(minutes_db)
            self.assertEqual(len(extracted_bars), 4)
            gap_codes = [b.gap_status for b in extracted_bars]
            self.assertEqual(gap_codes, ["bar", "bar", "bar", "settled_sparse"])
            self.assertIsNone(extracted_bars[3].close_px)

            with closing(sqlite3.connect(minutes_db)) as db, db:
                db.execute("ALTER TABLE jobs ADD COLUMN asset TEXT DEFAULT 'stock'")
                db.execute(
                    "INSERT INTO jobs SELECT day,'ES','CME',source,state,cause,expected,actual,updated_ns,daily,bars,'future' FROM jobs"
                )
            self.assertEqual(extract_minutes_ledger_bars(minutes_db), extracted_bars)

            # 2. Synthetic options-v1.sqlite + PIT option records (chain, quote, trade, T+1 OI).
            options_db = root / "options-v1.sqlite"
            with closing(sqlite3.connect(options_db)) as db, db:
                db.execute(
                    "CREATE TABLE tape_days (day TEXT PRIMARY KEY, active INTEGER)"
                )
                db.execute("CREATE TABLE print_conflicts (day TEXT, symbol TEXT)")
                db.execute(
                    """CREATE TABLE prints (
                        day TEXT, symbol TEXT, contract TEXT, ms INTEGER,
                        seq INTEGER, received_ns INTEGER, payload TEXT
                    )"""
                )
                db.execute("INSERT INTO tape_days VALUES ('2024-01-02', 0)")
                payload = json.dumps(
                    {
                        "price": "4.25",
                        "size": 15,
                        "quote": {
                            "ms_of_day": 34_200_000,
                            "bid": "4.20",
                            "ask": "4.30",
                        },
                    }
                )
                db.execute(
                    "INSERT INTO prints VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        "2024-01-02",
                        "SPY",
                        "SPY240119C00475000",
                        34_201_000,
                        1,
                        BASE_NS + DAY_NS,
                        payload,
                    ),
                )

            opt_rows = extract_options_ledger_rows(options_db)
            self.assertEqual(len(opt_rows), 1)
            self.assertEqual(opt_rows[0]["listing_root"], "SPY")
            self.assertEqual(opt_rows[0]["strike"], Decimal("475.000"))

            # Add typed PIT Option records including T+1 published OI (first_available_ts_ns > dev_cutoff_ns).
            t_day_ns = BASE_NS + 15 * 3600 * 1_000_000_000
            opt_inputs = [
                *opt_rows,
                OptionChainEntry(
                    contract_id="QQQ240119P00400000",
                    listing_root="QQQ",
                    underlying_id="QQQ",
                    expiry_date="2024-01-19",
                    strike=Decimal("400"),
                    right="P",
                    multiplier=Decimal("100"),
                    exchange_ts_ns=t_day_ns,
                    first_available_ts_ns=t_day_ns,
                    recorded_ts_ns=t_day_ns,
                ),
                OptionQuoteRecord(
                    contract_id="QQQ240119P00400000",
                    listing_root="QQQ",
                    underlying_id="QQQ",
                    expiry_date="2024-01-19",
                    strike=Decimal("400"),
                    right="P",
                    multiplier=Decimal("100"),
                    bid_px=Decimal("3.10"),
                    ask_px=Decimal("3.20"),
                    bid_size=Decimal("20"),
                    ask_size=Decimal("25"),
                    exchange_ts_ns=t_day_ns,
                    quote_ts_ns=t_day_ns,
                    first_available_ts_ns=t_day_ns,
                    recorded_ts_ns=t_day_ns,
                ),
                OptionTradeRecord(
                    contract_id="QQQ240119P00400000",
                    listing_root="QQQ",
                    underlying_id="QQQ",
                    expiry_date="2024-01-19",
                    strike=Decimal("400"),
                    right="P",
                    multiplier=Decimal("100"),
                    price=Decimal("3.15"),
                    size=Decimal("5"),
                    exchange_ts_ns=t_day_ns,
                    quote_ts_ns=t_day_ns,
                    first_available_ts_ns=t_day_ns,
                    recorded_ts_ns=t_day_ns,
                ),
                OptionOpenInterestRecord(
                    contract_id="QQQ240119P00400000",
                    listing_root="QQQ",
                    underlying_id="QQQ",
                    expiry_date="2024-01-19",
                    strike=Decimal("400"),
                    right="P",
                    multiplier=Decimal("100"),
                    as_of_session_date="2024-01-02",
                    open_interest=Decimal("9450"),
                    exchange_ts_ns=t_day_ns,
                    quote_ts_ns=None,
                    first_available_ts_ns=t_day_ns + 2 * DAY_NS,
                    recorded_ts_ns=t_day_ns + 2 * DAY_NS,
                ),
            ]

            dev_t = LocalDirectoryTransport(root / "opt_dev")
            hold_t = LocalDirectoryTransport(root / "opt_hold")
            pub = DriveResearchSnapshotPublisher(
                dev_transport=dev_t,
                holdout_transport=hold_t,
                state_dir=root / "opt_state",
                max_rows_per_partition=2,
            )
            opt_rep = pub.publish_dataset(
                kind="dataset_options",
                object_id="us/options_pit",
                version=1,
                source="thetadata_verified",
                license_policy=_make_license(),
                dev_cutoff_ns=BASE_NS + DAY_NS,
                rows=opt_inputs,
                created_at_ns=BASE_NS + 5 * DAY_NS,
            )
            assert opt_rep.dev_manifest is not None
            # T+1 OI published at t_day_ns + 2 * DAY_NS is isolated into holdout!
            self.assertEqual(opt_rep.dev_rows_published, 4)
            self.assertEqual(opt_rep.holdout_rows_published, 1)

            pulled_qqq = pull_research_partitions(
                dev_t,
                opt_rep.dev_manifest.envelope.ref,
                option_roots=("QQQ",),
                columns=("contract_id", "bid_px", "trade_px", "open_interest"),
            )
            self.assertEqual(len(pulled_qqq.rows), 3)
            self.assertTrue(all(r["open_interest"] is None for r in pulled_qqq.rows))

            # 3. MacroArchive bridge automatically strips quarantined=True rows!
            macro_records = extract_macro_archive_records(
                [
                    {
                        "event_id": "cpi-2024-01-r1",
                        "category": "macro",
                        "series_id": "US_CPI_YOY",
                        "period": "2023-12",
                        "revision_seq": 1,
                        "value": "3.4",
                        "unit": "percent",
                        "release_ts_ns": BASE_NS,
                        "first_available_ts_ns": BASE_NS,
                        "recorded_ts_ns": BASE_NS,
                        "quarantined": False,
                    },
                    MacroEarningsRecord(
                        event_id="bad-quarantined-1",
                        category="macro",
                        series_id="US_CPI_YOY",
                        period="2023-11",
                        instrument_id=None,
                        revision_seq=1,
                        value=Decimal("99.9"),
                        unit="percent",
                        release_ts_ns=BASE_NS,
                        first_available_ts_ns=BASE_NS,
                        recorded_ts_ns=BASE_NS,
                        quarantined=True,
                        quarantine_reason="vendor_retracted",
                    ),
                ]
            )
            self.assertEqual(len(macro_records), 1)
            macro_rep = pub.publish_dataset(
                kind="dataset_macro",
                object_id="us/macro_pit",
                version=1,
                source="macro_verified",
                license_policy=_make_license(),
                dev_cutoff_ns=BASE_NS + DAY_NS,
                rows=macro_records,
                created_at_ns=BASE_NS + 2 * DAY_NS,
            )
            assert macro_rep.dev_manifest is not None
            self.assertEqual(macro_rep.dev_rows_published, 1)


def _write_csv_file(path: Path, headers: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(headers)
    for row in rows:
        writer.writerow(row)
    path.write_text(buf.getvalue(), encoding="utf-8")


def _populate_legacy_drive_batches(base: Path) -> tuple[Path, Path]:
    """Create two synthetic legacy Drive batch directories covering all compatible adapters."""
    batch1 = base / "batch_2025_q4"
    batch2 = base / "batch_2026_q1"
    batch1.mkdir(parents=True)
    batch2.mkdir(parents=True)

    # 1. Legacy flat daily bar CSV & wide market CSV (lacking first_available_ts_ns & license headers).
    _write_csv_file(
        batch1 / "verification" / "daily_bars_check.csv",
        ["session", "ticker", "px_open", "px_close", "vol"],
        [
            ["2023-10-02", "SPY", "426.10", "427.35", "72000000"],
            ["2023-10-03", "SPY", "425.00", "421.60", "85000000"],
        ],
    )
    _write_csv_file(
        batch1 / "verification" / "wide_closes.csv",
        ["session", "SPY", "QQQ", "IWM"],
        [
            ["2023-10-02", "427.35", "358.20", "175.40"],
            ["2023-10-03", "421.60", "351.90", "172.15"],
        ],
    )

    # 2. Google Sheet tab export JSON (file_id, gid, observed_revision, parent_id, title, values).
    sheet_doc = {
        "file_id": "1SheetFileIdSynthetic001",
        "gid": "0",
        "observed_revision": "42",
        "parent_id": "1ParentDriveFolderId001",
        "title": "Macro Regime Checklist",
        "values": [
            ["Date", "Signal", "Score"],
            ["2023-10-02", "RiskOn", "0.75"],
            ["2023-10-03", "Neutral", "0.10"],
        ],
    }
    (batch1 / "sources").mkdir(parents=True)
    (batch1 / "sources" / "macro_sheet.json").write_text(
        json.dumps(sheet_doc, indent=2), encoding="utf-8"
    )

    # Identical duplicate Sheet export in batch2 to test cross-batch duplicate detection!
    (batch2 / "sources").mkdir(parents=True)
    (batch2 / "sources" / "macro_sheet.json").write_text(
        json.dumps(sheet_doc, indent=2), encoding="utf-8"
    )

    # 3. Legacy custom factor bundles (JSON + YAML: *-provenance.v1, *-registration.v1, *-evidence.v1, factor_registry_manifest.yaml).
    fdir = batch1 / "factors"
    fdir.mkdir(parents=True)
    (fdir / "rev_mom-provenance.v1.json").write_text(
        json.dumps(
            {
                "schema": "custom-factor-provenance.v1",
                "factor_id": "rev_mom",
                "version": "1.0.0",
                "old_ref": "drive://factors/rev_mom_v1",
                "author": "research_team",
            }
        ),
        encoding="utf-8",
    )
    (fdir / "rev_mom-registration.v1.yaml").write_text(
        "schema: custom-factor-registration.v1\n"
        "factor_id: rev_mom\n"
        "version: 1.0.0\n"
        "frequency: 1d\n"
        "inputs: [close_px, volume_qty]\n",
        encoding="utf-8",
    )
    (fdir / "rev_mom-evidence.v1.json").write_text(
        json.dumps(
            {
                "schema": "factor-evidence.v1",
                "factor_id": "rev_mom",
                "version": "1.0.0",
                "ic_mean": "0.038",
                "status": "completed",
            }
        ),
        encoding="utf-8",
    )
    (fdir / "factor_registry_manifest.yaml").write_text(
        "# Legacy factor registry manifest\n"
        "schema_version: factor-registry.v1\n"
        "factors:\n"
        "  - factor_id: rev_mom\n"
        "    version: 1.0.0\n"
        "    legacy_ref: reg://rev_mom@1.0.0\n"
        "  - factor_id: pending_vol_skew\n"
        "    version: 1\n"
        "    legacy_ref: reg://pending_vol_skew@1\n"
        "    awaiting_data: true\n",
        encoding="utf-8",
    )

    # 4. Standalone research card JSONs (including historical + awaiting_data + refuted failed card).
    cdir = batch2 / "cards"
    cdir.mkdir(parents=True)
    (cdir / "card_regime.json").write_text(
        json.dumps(
            {
                "research_id": "macro-regime-carry",
                "version": 1,
                "template": "decision-window-v1",
                "status": "historical",
                "hypothesis": "Rate pause supports carry basket",
                "tables": ["macro_sheet"],
                "study_scope": {"instrument": "SPY", "category": "macro"},
            }
        ),
        encoding="utf-8",
    )
    (cdir / "card_missing_scope.json").write_text(
        json.dumps(
            {
                "research_id": "intraday-gap-fade",
                "version": 1,
                "template": "intraday-direction-v1",
                "status": "awaiting_data",
                "hypothesis": "Opening gap reverts within 30m",
                "data_gaps": ["missing_1m_pit_quotes"],
            }
        ),
        encoding="utf-8",
    )
    (cdir / "card_refuted.json").write_text(
        json.dumps(
            {
                "research_id": "failed-breakout-v0",
                "version": 1,
                "template": "prediction-audit-v1",
                "status": "refuted",
                "hypothesis": "Unconditional breakout net positive after 15bps",
            }
        ),
        encoding="utf-8",
    )

    # 5. Strategy sibling directories (模板/, 标的与席位/, 合成回测/, 绑定草稿/).
    sroot = batch2 / "strategies"
    for folder in ("模板", "标的与席位", "合成回测", "绑定草稿"):
        (sroot / folder).mkdir(parents=True)

    (sroot / "模板" / "mean_rev_v1.yaml").write_text(
        "template_id: mean_rev_core\n"
        "version: 1.0.0\n"
        "rebalance: 1d\n"
        "instruments: [SPY, QQQ]\n",
        encoding="utf-8",
    )
    (sroot / "标的与席位" / "us_etf_seat.json").write_text(
        json.dumps(
            {
                "binding_id": "us_etf_seat",
                "template_id": "mean_rev_core",
                "version": 1,
                "symbols": ["SPY", "QQQ"],
            }
        ),
        encoding="utf-8",
    )
    (sroot / "合成回测" / "run_ok.json").write_text(
        json.dumps(
            {
                "run_id": "syn_bt_2025_ok",
                "template_id": "mean_rev_core",
                "version": 1,
                "status": "completed",
                "sharpe": "1.12",
            }
        ),
        encoding="utf-8",
    )
    (sroot / "合成回测" / "run_failed.json").write_text(
        json.dumps(
            {
                "run_id": "syn_bt_2025_oom",
                "template_id": "mean_rev_core",
                "version": 1,
                "status": "failed",
                "error": "insufficient_warmup_window",
            }
        ),
        encoding="utf-8",
    )
    (sroot / "绑定草稿" / "paper_sub1_draft.yaml").write_text(
        "binding_id: paper_sub1_draft\n"
        "template_id: mean_rev_core\n"
        "version: 1\n"
        "mode: signal_only\n",
        encoding="utf-8",
    )

    return batch1, batch2


class DriveLibraryMigrationTests(unittest.TestCase):
    def test_paths_are_injective_and_verifier_checks_catalog_membership(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            staged = root / "staged"
            inputs = [root / x for x in ("a/batch_2", "b/batch", "c/batch")]
            for i, source in enumerate(inputs):
                source.mkdir(parents=True)
                (source / "input.txt").write_text(str(i))
            for rel in ("a/b__c.csv", "a__b/c.csv"):
                _write_csv_file(
                    inputs[0] / rel,
                    ["session", "ticker", "px_open", "px_close", "vol"],
                    [["2023-10-02", "SYN", "1", "2", "5"]],
                )
            release, report = stage_isolated_migration(inputs, staged)
            self.assertTrue(report["sha256_verified"])
            folder = staged / "releases" / release
            self.assertEqual(
                sorted(
                    f.read_text() for f in (folder / "originals").rglob("input.txt")
                ),
                ["0", "1", "2"],
            )
            objects = list((folder / "objects").rglob("compat-record.v1.json"))
            self.assertEqual(len(objects), 2)
            checksums = folder / "checksums.v1.json"
            values = json.loads(checksums.read_bytes())
            values["files"].pop(objects[0].relative_to(folder).as_posix())
            checksums.write_text(json.dumps(values))
            self.assertFalse(verify_staged_release(staged, release_id=release)[0])

    def test_inline_cards_bind_complete_source_file_and_explicit_locator(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            for name in ("manifest.json", "zzz.json"):
                root = base / name.removesuffix(".json")
                _write_csv_file(
                    root / "tables/test.csv",
                    ["session", "ticker", "px_open", "px_close", "vol"],
                    [["2023-10-02", "SYN", "1", "2", "5"]],
                )
                manifest = dict(
                    schema="library-sources.v2",
                    sources=[dict(input="tables/test.csv", views=[dict(id="alias")])],
                    cards=[
                        dict(research_id=id_, hypothesis="test", tables=["alias"])
                        for id_ in ("a", "b")
                    ],
                )
                source = root / name
                source.write_text(json.dumps(manifest, indent=2))
                scan = scan_legacy_drive_roots([root])
                cards = [r for r in scan.records if r.adapter_kind == "legacy_card"]
                self.assertEqual(len(cards), 2)
                self.assertNotIn(name, scan.old_to_new_map)
                for i, card in enumerate(cards):
                    self.assertEqual(
                        card.source_sha256_by_path,
                        {name: format_sha256_digest(source.read_bytes())},
                    )
                    self.assertEqual(
                        card.envelope.dependencies[0].id, "legacy_csv/tables/test"
                    )
                    self.assertEqual(
                        scan.old_to_new_map[f"{name}#card-{i}"]["new_ref"],
                        card.envelope.ref.to_dict(),
                    )
                _, report = stage_isolated_migration([root], base / "staged")
                self.assertTrue(report["sha256_verified"])

    def test_conflicting_factor_evidence_blocks_switch_in_either_order(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, _ = _populate_legacy_drive_batches(base)
            original = root / "factors/rev_mom-evidence.v1.json"
            extra = original.with_name("aaa-evidence.v1.json")
            extra.write_bytes(original.read_bytes())
            self.assertFalse(scan_legacy_drive_roots([root]).conflicts)
            staged = base / "staged"
            stage_isolated_migration([root], staged, release_id="valid")
            switch_active_pointer(staged, release_id="valid")
            doc = json.loads(original.read_bytes())
            doc.update(status="failed", ic_mean="-0.50")
            for prefix in ("aaa", "zzz"):
                extra = extra.rename(original.with_name(prefix + "-evidence.v1.json"))
                extra.write_text(json.dumps(doc))
                release, report = stage_isolated_migration([root], staged)
                self.assertEqual(report["conflicts"][0]["role"], "evidence")
                self.assertFalse(verify_staged_release(staged, release_id=release)[0])
                switched = switch_active_pointer(staged, release_id=release)
                self.assertEqual(switched["active_release_id"], "valid")
                self.assertEqual(switched["status"], "failed_rolled_back")

    def test_switch_retry_preserves_previous_distinct_release(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, _ = _populate_legacy_drive_batches(base)
            staged = base / "staged"
            for name, previous in (("first", None), ("second", "first")):
                stage_isolated_migration([root], staged, release_id=name)
                for _ in range(2):
                    switched = switch_active_pointer(staged, release_id=name)
                    self.assertEqual(switched["previous_release_id"], previous)
            self.assertEqual(
                rollback_active_pointer(staged)["active_release_id"], "first"
            )
            self.assertEqual(
                rollback_active_pointer(staged, to_release_id="second")[
                    "active_release_id"
                ],
                "second",
            )

    def test_safe_yaml_parser_preserves_exact_decimal_strings(self) -> None:
        parsed = parse_safe_yaml_or_json(
            b"schema: test.v1\nthreshold: 0.0125\ncount: 42\nflags: [true, false]\n"
        )
        self.assertEqual(parsed["threshold"], "0.0125")
        self.assertIsInstance(parsed["threshold"], str)
        self.assertEqual(parsed["count"], 42)
        self.assertEqual(parsed["flags"], [True, False])

    def test_compatible_read_adapters_status_caps_and_lineage_index(self) -> None:
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            batch1, batch2 = _populate_legacy_drive_batches(base)

            before_files_b1 = {
                p.relative_to(batch1).as_posix(): p.read_bytes()
                for p in batch1.rglob("*")
                if p.is_file()
            }
            before_files_b2 = {
                p.relative_to(batch2).as_posix(): p.read_bytes()
                for p in batch2.rglob("*")
                if p.is_file()
            }

            scan = scan_legacy_drive_roots(
                [batch1, batch2], created_at_ns=BASE_NS + 30 * DAY_NS
            )

            # Source directories MUST remain 100% unmutated!
            after_files_b1 = {
                p.relative_to(batch1).as_posix(): p.read_bytes()
                for p in batch1.rglob("*")
                if p.is_file()
            }
            after_files_b2 = {
                p.relative_to(batch2).as_posix(): p.read_bytes()
                for p in batch2.rglob("*")
                if p.is_file()
            }
            self.assertEqual(before_files_b1, after_files_b1)
            self.assertEqual(before_files_b2, after_files_b2)

            self.assertEqual(len(scan.conflicts), 0)
            self.assertEqual(len(scan.duplicates), 1)
            # Both failed synthetic backtest and refuted card are preserved!
            self.assertEqual(len(scan.failed_runs), 2)

            # Verify strict tagging on legacy CSVs & Sheet exports:
            csv_and_sheets = [
                r
                for r in scan.records
                if r.adapter_kind in ("legacy_csv", "legacy_sheet_export")
            ]
            self.assertEqual(len(csv_and_sheets), 3)
            for rec in csv_and_sheets:
                self.assertEqual(rec.compat_quality_status, "legacy_unverified")
                self.assertEqual(rec.compat_review_state, "awaiting_data")
                self.assertFalse(rec.live_approved)
                self.assertFalse(rec.backtest_approved)
                self.assertEqual(rec.envelope.quality_status, "quarantined")
                self.assertEqual(rec.envelope.review_state, "draft")
                self.assertFalse(rec.envelope.license.hosted_colab)
                self.assertFalse(rec.envelope.license.derive_allowed)

            # Verify legacy factor bundle old_ref -> new_ref mapping & research_only vs awaiting_data states:
            self.assertIn("drive://factors/rev_mom_v1", scan.old_to_new_map)
            self.assertIn("reg://rev_mom@1.0.0", scan.old_to_new_map)
            self.assertIn("reg://pending_vol_skew@1", scan.old_to_new_map)
            self.assertEqual(
                scan.old_to_new_map["reg://rev_mom@1.0.0"]["review_state"],
                "research_only",
            )
            self.assertEqual(
                scan.old_to_new_map["reg://pending_vol_skew@1"]["review_state"],
                "awaiting_data",
            )
            self.assertIn(
                "sheet:1SheetFileIdSynthetic001:gid=0@42",
                scan.old_to_new_map,
            )

            # Verify strategy sibling directories & CatalogIndex lineage!
            tmpl_entry = scan.old_to_new_map["strategy:模板/mean_rev_core@v1.0.0"]
            tmpl_ref = ObjectRef.from_dict(tmpl_entry["new_ref"])
            consumers = scan.catalog.reverse_consumers(tmpl_ref)
            # us_etf_seat, syn_bt_2025_ok, syn_bt_2025_oom, and paper_sub1_draft all reference mean_rev_core!
            self.assertEqual(len(consumers), 4)
            self.assertEqual(scan.catalog.detect_cycles(), ())
            self.assertEqual(scan.catalog.detect_dangling_refs(), ())
            self.assertEqual(scan.catalog.detect_holdout_leaks(), ())

            # Verify no migrated object was ever elevated to "approved"!
            for env in scan.catalog.all_envelopes():
                self.assertNotEqual(env.review_state, "approved")

    def test_isolated_staging_cli_verification_conflict_block_and_atomic_rollback(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            batch1, batch2 = _populate_legacy_drive_batches(base)
            staged_root = base / "isolated_staged"

            # Reject staging into an overlapping source directory!
            with self.assertRaises(SourceMutationError):
                stage_isolated_migration([batch1], batch1 / "nested_stage")

            # 1. --dry-run via CLI subprocess under pure stdlib (-B -S) writes zero files.
            env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "python"),
            }
            dry_proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-S",
                    "-m",
                    "fertile_finance.data_layer.drive_library_migration",
                    "--source-root",
                    str(batch1),
                    "--source-root",
                    str(batch2),
                    "--dry-run",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            dry_json = json.loads(dry_proc.stdout)
            self.assertEqual(dry_json["status"], "dry_run")
            self.assertTrue(dry_json["sha256_verified"])
            self.assertEqual(dry_json["conflicts"], [])
            self.assertFalse(staged_root.exists())

            # 2. Stage release v1 and switch active pointer.
            buf_v1 = io.StringIO()
            with redirect_stdout(buf_v1):
                rc_v1 = migration_cli_main(
                    [
                        "--source-root",
                        str(batch1),
                        "--stage-isolated",
                        str(staged_root),
                        "--release-id",
                        "rel_v1",
                        "--switch-pointer",
                    ]
                )
            self.assertEqual(rc_v1, 0)
            rep_v1 = json.loads(buf_v1.getvalue())
            self.assertEqual(rep_v1["status"], "pointer_switched")
            self.assertEqual(rep_v1["active_release_id"], "rel_v1")
            self.assertTrue(rep_v1["sha256_verified"])

            # Verify CatalogIndex is 100% rebuildable from staged object-catalog.v1.json!
            cat_bytes = (
                staged_root / "releases/rel_v1/catalog/object-catalog.v1.json"
            ).read_bytes()
            rebuilt = CatalogIndex.from_manifest_dict(decode(cat_bytes))
            self.assertGreater(len(rebuilt), 0)

            # 3. Stage release v2 (both batches) and switch active pointer from rel_v1 -> rel_v2.
            rel_v2_id, _ = stage_isolated_migration(
                [batch1, batch2], staged_root, release_id="rel_v2"
            )
            self.assertEqual(rel_v2_id, "rel_v2")
            sw_v2 = switch_active_pointer(
                staged_root, release_id="rel_v2", source_roots=[batch1, batch2]
            )
            self.assertEqual(sw_v2["status"], "pointer_switched")
            self.assertEqual(sw_v2["active_release_id"], "rel_v2")
            self.assertEqual(sw_v2["previous_release_id"], "rel_v1")

            # 4. Stage release v3, corrupt one staged original file, and attempt --switch-pointer:
            #    MUST fail closed and preserve/roll back active pointer to rel_v2!
            stage_isolated_migration(
                [batch1, batch2], staged_root, release_id="rel_corrupt"
            )
            victim_orig = (
                staged_root
                / "releases/rel_corrupt/originals"
                / batch1.name
                / "sources/macro_sheet.json"
            )
            victim_orig.write_text('{"tampered": true}\n', encoding="utf-8")

            ok_corrupt, errs_corrupt = verify_staged_release(
                staged_root, release_id="rel_corrupt"
            )
            self.assertFalse(ok_corrupt)
            self.assertTrue(any("SHA-256 mismatch" in e for e in errs_corrupt))

            buf_fail = io.StringIO()
            with redirect_stdout(buf_fail):
                rc_fail = migration_cli_main(
                    [
                        "--staged-root",
                        str(staged_root),
                        "--release-id",
                        "rel_corrupt",
                        "--switch-pointer",
                    ]
                )
            self.assertEqual(rc_fail, 1)
            rep_fail = json.loads(buf_fail.getvalue())
            self.assertEqual(rep_fail["status"], "failed_rolled_back")
            self.assertEqual(rep_fail["active_release_id"], "rel_v2")

            active_on_disk = decode(
                (staged_root / "active_pointer.v1.json").read_bytes()
            )
            self.assertEqual(active_on_disk["active_release_id"], "rel_v2")

            # 5. Version conflict batch (same factor_id + version 1.0.0 with altered content) blocks switch!
            batch_conflict = base / "batch_conflict"
            (batch_conflict / "factors").mkdir(parents=True)
            (batch_conflict / "factors" / "rev_mom-provenance.v1.json").write_text(
                json.dumps(
                    {
                        "schema": "custom-factor-provenance.v1",
                        "factor_id": "rev_mom",
                        "version": "1.0.0",
                        "author": "conflicting_rewrite",
                    }
                ),
                encoding="utf-8",
            )
            conflict_dry = run_dry_run_report([batch1, batch_conflict])
            self.assertEqual(len(conflict_dry["conflicts"]), 1)

            stage_isolated_migration(
                [batch1, batch_conflict], staged_root, release_id="rel_conflict"
            )
            sw_conflict = switch_active_pointer(staged_root, release_id="rel_conflict")
            self.assertEqual(sw_conflict["status"], "failed_rolled_back")
            self.assertEqual(sw_conflict["active_release_id"], "rel_v2")

            # 6. Operator --rollback atomically switches active pointer back to rel_v1 while keeping all history!
            rb_rep = rollback_active_pointer(staged_root)
            self.assertEqual(rb_rep["status"], "rolled_back")
            self.assertEqual(rb_rep["active_release_id"], "rel_v1")
            self.assertEqual(rb_rep["previous_release_id"], "rel_v2")

            # Both rel_v1, rel_v2, rel_corrupt, and rel_conflict directories remain preserved for audit.
            preserved_releases = sorted(
                p.name for p in (staged_root / "releases").iterdir() if p.is_dir()
            )
            self.assertEqual(
                preserved_releases,
                ["rel_conflict", "rel_corrupt", "rel_v1", "rel_v2"],
            )


if __name__ == "__main__":
    unittest.main()
