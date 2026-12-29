"""Run from the Finance root with PYTHONPATH=python python -B tests/neural_sim_demo.py."""

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.research_dataset import EquityBarRecord
from fertile_finance.core.research_plan import decode, encode
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
)
from fertile_finance.domain import hosted_neural as nn
from fertile_finance.runtime.research import neural_sim as sim


def fixture(root, *, hosted=False, dev=None, display_allowed=False):
    times = [1_700_000_000_000_000_000 + i * sim.DAY for i in range(72)]
    closes = [Decimal(120 + (i % 6) * 2 + i // 7) for i in range(len(times))]
    rows = [
        EquityBarRecord(
            instrument_id="DEMO.XNAS",
            listing_root="DEMO",
            frequency="1d",
            timezone="America/New_York",
            calendar="XNYS",
            adjustment_basis="point_in_time_split",
            corporate_action_revision="v1",
            exchange_ts_ns=t,
            first_available_ts_ns=t + 1,
            recorded_ts_ns=t + 2,
            gap_status="bar",
            open_px=p,
            high_px=p + 1,
            low_px=p - 1,
            close_px=p,
            volume_qty=Decimal(100),
            amount_notional=p * 100,
        )
        for t, p in zip(times, closes, strict=True)
    ]
    publisher = DriveResearchSnapshotPublisher(
        dev_transport=dev or LocalDirectoryTransport(root / "dev"),
        holdout_transport=LocalDirectoryTransport(root / "unused"),
        state_dir=root / "publisher",
        prefer_parquet=False,
        max_rows_per_partition=16,
    )
    report = publisher.publish_dataset(
        kind="dataset_bars",
        object_id="synthetic/neural",
        version="1.0.0",
        source="synthetic",
        license_policy=LicensePolicy(
            license_id="demo",
            cross_device=hosted,
            hosted_colab=hosted,
            display_allowed=display_allowed,
            derive_allowed=True,
        ),
        dev_cutoff_ns=times[-1] + 2,
        rows=rows,
        export_target="hosted_colab" if hosted else "local_worker",
        created_at_ns=times[-1] + 3,
        quality_status="verified",
        review_state="approved",
    )
    manifest = report.dev_manifest
    assert manifest is not None
    plan = sim.make_plan(
        manifest,
        instrument="DEMO.XNAS",
        timestamps=times,
        train_bars=48,
        validation_bars=21,
        purge_bars=3,
        horizon=3,
        warmup=6,
        hidden_dims=(4, 8),
        epochs=8,
        parallel=2,
        expires_at=int(time.time()) + 3600,
        research_id="test-neural",
        request_id="test-neural-r1",
    )
    return plan, manifest, closes


def demo(root):
    plan, _, closes = fixture(root)
    sim.approve(root, plan, confirm_local_simulation=True)
    first = sim.run(root, plan.key)
    assert first["simulated"] and first["sessions_started"] == 2
    second = sim.run(root, plan.key)
    assert second == dict(first, sessions_started=0)
    model = nn.validate(
        decode((root / first["model_path"]).read_bytes()),
        expected_sha256=first["model_sha256"],
        closes=closes,
    )
    print(
        encode(dict(first, reused=True, prediction=nn.predict(model, closes))).decode(
            "ascii"
        )
    )


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        demo(Path(temp).resolve())
