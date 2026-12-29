"""Only synthetic prints, using the same DDL as the collector's tape."""

from contextlib import closing
from datetime import datetime, UTC
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.option_contract import OptionContract
from fertile_finance.core.research_dataset import DatasetContractError
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    extract_options_ledger_rows,
    pull_research_partitions,
)

SCHEMA = Path(__file__).resolve().parents[1] / "sql" / "market-options.sql"


def put(db, day, hour, root, symbol, strike, right):
    ns = (
        int(datetime.fromisoformat(day).replace(hour=hour, tzinfo=UTC).timestamp())
        * 10**9
    )
    expiry = day
    ms = 13 * 3_600_000
    payload = dict(
        root=root,
        expiry=expiry,
        strike_millis=strike,
        right=right,
        ms_of_day=ms,
        sequence=1,
        exchange=4,
        condition=0,
        stream_start_ns=ns - 10**9,
        trade_order=2,
        price="1.25",
        size=2,
        quote=dict(
            ms_of_day=ms - 100,
            bid="1.20",
            ask="1.25",
            bid_size=18,
            ask_size=30,
            quote_order=1,
        ),
    )
    db.execute("INSERT OR IGNORE INTO tape_days(day, sealed) VALUES(?,1)", (day,))
    db.execute(
        "INSERT INTO prints VALUES(?,?,?,?,?,?,?,?,?)",
        (
            day,
            symbol,
            ms,
            f"{root}:{expiry}:{strike}:{right}",
            1,
            4,
            0,
            ns + 1,
            json.dumps(payload),
        ),
    )
    return ns


class SnapshotIdentityTests(unittest.TestCase):
    def test_tape_to_snapshot_and_back(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            tape = root / "tape.sqlite"
            with closing(sqlite3.connect(tape)) as db, db:
                db.executescript(SCHEMA.read_text())
                winter = put(db, "2026-01-09", 18, "QQQ1", "QQQ1", 722125, "C")
                summer = put(db, "2026-06-10", 17, "QQQ", "QQQ", 722000, "P")
                half = put(db, "2026-11-27", 18, "SPXW", "SPX", 5025125, "P")
            before = tape.read_bytes()
            rows = extract_options_ledger_rows(tape)
            self.assertEqual(tape.read_bytes(), before)
            self.assertEqual(
                [r["exchange_ts_ns"] for r in rows], [winter, summer, half]
            )
            self.assertEqual(rows[1]["contract_id"], "QQQ:2026-06-10:722000:P")
            self.assertEqual(
                [r["strike"] for r in rows],
                [Decimal("722.125"), Decimal(722), Decimal("5025.125")],
            )
            self.assertEqual([r["right"] for r in rows], ["C", "P", "P"])
            self.assertEqual(rows[0]["listing_root"], "QQQ1")
            self.assertEqual(rows[2]["listing_root"], "SPXW")
            self.assertEqual(rows[2]["underlying_id"], "SPX")
            self.assertEqual(rows[1]["expiry_date"], "2026-06-10")
            for row, ts in zip(rows, [winter, summer, half], strict=True):
                self.assertEqual(row["quote_ts_ns"], ts - 100_000_000)
                self.assertEqual(row["recorded_ts_ns"], ts + 1)
            for backend in [False, True]:
                directory = root / str(backend)
                dev = LocalDirectoryTransport(directory / "dev", create=True)
                publisher = DriveResearchSnapshotPublisher(
                    dev_transport=dev,
                    holdout_transport=LocalDirectoryTransport(
                        directory / "holdout", create=True
                    ),
                    state_dir=directory / "state",
                    prefer_parquet=backend,
                )
                pub = publisher.publish_dataset(
                    kind="dataset_options",
                    object_id="synthetic/identity",
                    version=1,
                    source="synthetic",
                    license_policy=LicensePolicy(
                        license_id="synthetic",
                        derive_allowed=True,
                        display_allowed=True,
                        cross_device=False,
                        hosted_colab=False,
                    ),
                    export_target="local_worker",
                    dev_cutoff_ns=half + 1,
                    created_at_ns=half + 1,
                    rows=rows,
                )
                assert pub.dev_manifest is not None
                pulled = pull_research_partitions(
                    dev,
                    pub.dev_manifest.envelope.ref,
                    execution_venue="local_worker",
                    at_ns=half + 1,
                )
                self.assertEqual(len(pulled.rows), 3)
                for original, received in zip(
                    rows,
                    sorted(pulled.rows, key=lambda r: r["exchange_ts_ns"]),
                    strict=True,
                ):
                    for key, value in original.items():
                        self.assertEqual(received[key], value, key)

    def test_multiplier_and_correction_audit(self):
        with TemporaryDirectory() as tmp:
            tape = Path(tmp) / "tape.sqlite"
            with closing(sqlite3.connect(tape)) as db, db:
                db.executescript(SCHEMA.read_text())
                for symbol in ("AAA", "AAA1", "AAA2", "BBB", "CCC"):
                    put(db, "2026-01-09", 18, symbol, symbol, 125000, "C")
                db.execute("""UPDATE prints SET condition=40, payload=json_set(payload,
                           '$.condition',40,'$.price','0','$.size',0) WHERE symbol='BBB'""")
                db.execute(
                    "UPDATE prints SET payload=json_set(payload,'$.size',0) WHERE symbol='CCC'"
                )
            audit = []
            rows = extract_options_ledger_rows(
                tape, multipliers={"AAA1": 50}, audit=audit
            )
            by_root = {r["listing_root"]: r for r in rows}
            self.assertEqual(by_root["AAA"]["multiplier"], Decimal("100"))
            self.assertEqual(by_root["AAA1"]["multiplier"], Decimal("50"))
            self.assertIsNone(by_root["AAA2"]["multiplier"])
            self.assertTrue(by_root["BBB"]["correction"])
            self.assertEqual(by_root["BBB"]["trade_px"], 0)
            self.assertNotIn("CCC", by_root)
            self.assertCountEqual(
                [a["reason"] for a in audit],
                ["empty_trade", "correction", "unknown_multiplier"],
            )

    def test_bad_or_partial_identity_never_defaults(self):
        for raw in (
            "unknown",
            "QQQ:2026-02-29:721000:P",
            "QQQ:2026-06-10:0:C",
            "QQQ:2026-06-10:722000:X",
            "QQQ1:2026-06-10:722000:P",
            "QQQ260610P722.0001",
            "QQQ260231P00722000",
            "QQQ260610P00000000",
        ):
            with self.subTest(raw=raw), self.assertRaises(DatasetContractError):
                OptionContract.parse(raw, "QQQ")
        with localcontext() as ctx:
            ctx.prec = 2
            for raw in (
                "QQQ:2026-06-10:722125:C",
                "QQQ260610C00722125",
                "QQQ20260610C722.125",
            ):
                self.assertEqual(
                    OptionContract.parse(raw, "QQQ").strike, Decimal("722.125")
                )

    def test_payload_disagreement_rejects_batch_with_ledger_locator(self):
        with TemporaryDirectory() as tmp:
            tape = Path(tmp) / "tape.sqlite"
            with closing(sqlite3.connect(tape)) as db, db:
                db.executescript(SCHEMA.read_text())
                put(db, "2026-06-10", 17, "QQQ", "QQQ", 722000, "P")
                info = json.loads(
                    db.execute("SELECT payload FROM prints").fetchone()[0]
                )
                for field, value in (
                    ("expiry", "2026-06-11"),
                    ("root", "AAA"),
                    ("strike_millis", 722001),
                    ("strike_millis", 722000.0),
                    ("right", "C"),
                    ("right", None),
                ):
                    changed = {**info, field: value}
                    if value is None:
                        del changed[field]
                    db.execute("UPDATE prints SET payload=?", (json.dumps(changed),))
                    db.commit()
                    with (
                        self.subTest(field=field),
                        self.assertRaisesRegex(
                            DatasetContractError, "ms=46800000 seq=1"
                        ),
                    ):
                        extract_options_ledger_rows(tape)
