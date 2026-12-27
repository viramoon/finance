"""Isolated synthetic reference contracts. Never connect to a broker."""

from datetime import date
from functools import partial
import json
from pathlib import Path
import secrets
import struct
from tempfile import TemporaryDirectory
from unittest import TestCase

import pyarrow as pa
import test_ingest_source_plan as fixture
from fertile_finance.data_layer.ingest_legacy import recover_legacy
from fertile_finance.runtime.ingest import parser, run

from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS
from fertile_finance.data_layer.ingest_archive import (
    _settled_sparse_presence,
    publish,
    read_sessions,
)
from fertile_finance.data_layer.ingest_continuity import checkpoint, read, resume
from fertile_finance.data_layer.ingest_index import Index
from fertile_finance.data_layer.ingest_minutes import (
    MINUTE,
    MINUTES,
    _row,
    future_spec,
    initialize,
    ledger,
    outside_lifecycle,
    radar_root,
    read_future_seed,
    reference_session,
    seed_future,
)
from fertile_finance.data_layer.ingest_status import coverage, retry_blocked
from fertile_finance.data_layer.task_demands import Demand, Blocked, ib_demand


class References(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.base = radar_root(self.root, create=True)

    def test_signed_breadth_is_narrow_and_sparse_summary_preserves_zero(self):
        for low in ("-137", "0"):
            bar = dict(open="0", high="2", low=low, close="1", volume="0")
            row = dict(
                state="sparse",
                source="ibkr",
                actual=1,
                cause="settled_sparse",
                asset="index",
                daily=json.dumps(
                    dict(
                        schema="settled-sparse.v1",
                        expected=2,
                        observed=1,
                        confirmations=2,
                        presence="bn",
                        observed_bar=bar,
                    )
                ),
            )
            for symbol in ("TICK-NYSE", "TICK-NASD"):
                self.assertEqual(_row(bar, False, reference=symbol), f"0,2,{low},1,0")
                self.assertEqual(
                    _settled_sparse_presence(dict(row, symbol=symbol), 2), "bn"
                )
            for symbol in ("SPX", "ES-20261218", "SYN", "TRIN-NYSE"):
                with self.assertRaises(ValueError):
                    _row(bar, False, reference=symbol)
                with self.assertRaises(ValueError):
                    _settled_sparse_presence(dict(row, symbol=symbol), 2)

    def test_globex_trade_date_dst_holiday_and_expired_limit(self):
        for root, venue in [
            ("ES", "CME"),
            ("6E", "CME"),
            ("YM", "CBOT"),
            ("CL", "NYMEX"),
            ("GC", "COMEX"),
            ("VX", "CFE"),
            ("VXM", "CFE"),
        ]:
            symbol = root + "-20261218"
            self.assertEqual(future_spec(symbol), (venue, date(2026, 12, 18)))
            self.assertIsNone(future_spec(root + "-20260229"))
            for day, hour, minutes in [
                (date(2025, 3, 10), 22, 1380),
                (date(2025, 11, 3), 23, 1380),
                (date(2025, 11, 27), 23, 1140),
            ]:
                session = reference_session(day, symbol)
                self.assertEqual((session.closes - session.opens) // MINUTE, minutes)
                self.assertEqual(session.opens // MINUTE // 60 % 24, hour)
        self.assertFalse(outside_lifecycle("VX-20240229", date(2026, 2, 28)))
        self.assertTrue(outside_lifecycle("VX-20240229", date(2026, 3, 1)))

    def test_one_off_seed_is_immutable_and_separate_from_ib(self):
        symbol = "ES-20231215"
        day = date(2023, 12, 11)
        opening = reference_session(day, symbol).opens
        path = self.root / "one.csv"
        path.touch(mode=0o600)
        path.write_text(
            f"symbol,ts_event,open,high,low,close,volume\n{symbol},{opening},10000000001,10000000001,10000000001,10000000001,99\n"
        )
        load = partial(
            seed_future,
            self.base,
            symbol=symbol,
            day=day,
            license_id="offline",
            path=path,
            price_format="fixed-1e9",
        )
        for repeat in (False, True):
            result = load()
            self.assertEqual(result, dict(reused=repeat, minutes=1, expected=1380))
        table = read_future_seed(
            self.base, symbol=symbol, day=day, license_id="offline"
        )
        self.assertEqual(table["open"][0].as_py(), "10.000000001")
        self.assertFalse((self.base / MINUTES).exists())
        with self.assertRaises(ValueError):
            read_future_seed(self.base, symbol=symbol, day=day, license_id="wrong")
        path.write_text(path.read_text().replace(",99\n", ",98\n"))
        with self.assertRaises(ValueError):
            load()

    def test_seed_cli_creates_root_separately_from_broker(self):
        root = self.root / "machine"
        root.mkdir(mode=0o700)
        symbol = "ES-20231215"
        day = date(2023, 12, 11)
        opening = reference_session(day, symbol).opens
        path = self.root / "one.csv"
        path.touch(mode=0o600)
        path.write_text(
            f"symbol,ts_event,open,high,low,close,volume\n{symbol},{opening},1,1,1,1,5\n"
        )
        args = parser().parse_args(
            [
                "--data-root",
                str(root),
                "seed-future",
                "--approved",
                "--seed-license",
                "offline",
                "--symbol",
                symbol,
                "--day",
                str(day),
                "--input",
                str(path),
                "--price-format",
                "decimal",
            ]
        )
        self.assertEqual(run(args)["minutes"], 1)
        self.assertFalse((radar_root(root) / MINUTES).exists())

    def test_verified_cash_restore_has_no_seed_or_stock_demand(self):
        old = fixture.BoundLedgerTests()
        old.setUp()
        self.addCleanup(old.doCleanups)
        old.fixture.init()
        old.insert_broker()
        self.assertEqual(
            publish(old.base, old.history, "broker", release=True)["released"], 1
        )
        report = {"minutes": "empty"}
        recover_legacy(self.base, old.history, old.history.series["broker"], report)
        self.assertEqual(report["minutes"], "legacy")
        old.history.trim(all_cold=True)
        old.base = self.base
        ((part, rows),) = read_sessions(
            self.base, old.history, old.key, old.next, old.next, broker="broker"
        )
        self.assertEqual((part.series.source, len(rows)), ("ibkr", 390))
        self.assertEqual(old.read(old.plan(start=old.next)), [(part, rows)])
        with ledger(self.base, MINUTES) as db:
            self.assertIsNone(
                db.execute("SELECT seed_license FROM handoff").fetchone()[0]
            )
            for table in ("listings", "task_demands"):
                self.assertFalse(db.execute(f"SELECT 1 FROM {table}").fetchone())
            self.assertFalse(
                db.execute("SELECT 1 FROM jobs WHERE due_ms IS NOT NULL").fetchone()
            )

    def test_dbn_records_require_exact_session_and_verified_definition(self):
        symbol = "ES-20231215"
        day = date(2023, 12, 11)
        session = reference_session(day, symbol)
        header = bytearray(160)
        struct.pack_into(
            "<16sHQQ", header, 0, b"GLBX.MDP3", 6, session.opens, session.closes
        )
        header[42] = 1
        header[45] = 16
        header[104] = 1
        header[108:112] = b"ESZ3"
        path = self.root / "one.dbn"
        path.touch(mode=0o600)
        path.write_bytes(
            b"DBN\x03"
            + struct.pack("<I", len(header))
            + header
            + struct.pack("<BBHIQqqqqQ", 14, 33, 1, 11, session.opens, 1, 2, 1, 2, 5)
        )
        load = partial(
            seed_future,
            self.base,
            symbol=symbol,
            day=day,
            path=path,
            license_id="offline",
            price_format="fixed-1e9",
            dbn_symbol="ESZ3",
        )
        with self.assertRaises(ValueError):
            load(instrument_id=12)
        with self.assertRaisesRegex(ValueError, "delivery month"):
            load(instrument_id=11, symbol="ES-20240315")
        self.assertEqual(load(instrument_id=11)["minutes"], 1)
        compressed = path.with_suffix(".dbn.zst")
        compressed.touch(mode=0o600)
        compressed.write_bytes(bytes(pa.compress(path.read_bytes(), codec="zstd")))
        other = self.root / "other"
        other.mkdir(mode=0o700)
        self.assertEqual(
            seed_future(
                other,
                symbol=symbol,
                day=day,
                path=compressed,
                license_id="offline",
                price_format="fixed-1e9",
                dbn_symbol="ESZ3",
                instrument_id=11,
            )["minutes"],
            1,
        )

    def test_reference_only_demand_and_two_copies_survive_xnys_holiday(self):
        day = date(2025, 11, 27)
        symbol = "ES-20251219"
        session = reference_session(day, symbol)
        initialize(
            self.base,
            {},
            "empty",
            day,
            "synthetic",
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.executescript("""
                CREATE TABLE reference_mode (id INTEGER PRIMARY KEY);
                INSERT INTO reference_mode VALUES(1);
                CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT);
                INSERT INTO reference_scope VALUES('ES-20251219','2025-11-25','CME');
                INSERT INTO reference_scope VALUES('ES-20221216','2022-11-25','CME');
                INSERT INTO listings VALUES('SYN','NASDAQ','stock','2025-01-01',NULL,NULL);
            """)
        demand = Demand("f" * 64, 100, 123)
        ib_demand(self.base, "synthetic", demand, day, symbol, session.closes)
        with self.assertRaisesRegex(Blocked, "outside_lifecycle"):
            ib_demand(
                self.base,
                "synthetic",
                demand,
                date(2022, 11, 28),
                "ES-20221216",
                session.closes,
            )
        with self.assertRaises(Blocked):
            ib_demand(
                self.base,
                "synthetic",
                demand,
                date(2025, 11, 28),
                "SYN",
                session.closes + 86400 * 10**9,
            )
        self.assertEqual(retry_blocked(self.base, day, "calendar"), {"requeued": 0})
        with ledger(self.base, MINUTES, write=True) as db, db:
            self.assertEqual(
                tuple(db.execute("SELECT symbol,expected FROM jobs").fetchone()),
                (symbol, 1140),
            )
            bar = dict(open="10", high="12", low="9", close="11", volume="3")
            bars = json.dumps(dict.fromkeys(range(571, 1711), bar)).encode()
            db.execute(
                "UPDATE jobs SET actual=expected,bars=?,state='complete',due_ms=NULL,updated_ns=?",
                (bars, session.closes),
            )
        config = self.root / "history.json"
        config.touch(mode=0o600)
        primary, backup = self.root / "primary", self.root / "backup"
        primary.mkdir(mode=0o700)
        backup.mkdir(mode=0o700)
        config.write_text(
            json.dumps(
                dict(
                    version=1,
                    max_bytes=2**26,
                    catalog_key=secrets.token_hex(32),
                    cache=str(self.root / "cache"),
                    storage=dict(primary=str(primary), backup=str(backup)),
                    series=dict(
                        refs=dict(
                            source="ibkr",
                            product="underlying",
                            channel="ingest.rows",
                            license="synthetic",
                            version="test",
                            hot_sessions=0,
                            **dict.fromkeys(HISTORY_RIGHTS, True),
                        )
                    ),
                )
            )
        )
        index = Index(History(config), "refs", "minutes")
        self.assertEqual(checkpoint(self.base, index, release=True), 1)
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                tuple(
                    db.execute(
                        "SELECT bars IS NULL, archive IS NOT NULL FROM jobs"
                    ).fetchone()
                ),
                (1, 1),
            )
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute("""INSERT INTO jobs(day,symbol,venue,asset,source,expected,state,due_ms)
                VALUES('2025-11-26','SYN','NASDAQ','stock','ibkr',390,'waiting',0)""")
        self.assertIsNone(coverage(self.base, day, day)["minutes"]["oldest_pending"])
        other = self.root / "recovered"
        other.mkdir(mode=0o700)
        self.assertEqual(resume(other, index), "restored")
        self.assertEqual(next(read(index, day, symbol))["values"][6], 1140)
