"""Unit tests for per-source production watermarks, dual-replica archive, and Drive dev snapshot status projection."""

from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.research_dataset import EquityBarRecord
from fertile_finance.data_layer.ingest_status import (
    MAX_SAMPLE_GAP_SYMBOLS,
    format_observed_rfc3339,
    format_retry_rfc3339,
    normalize_cause_slug,
    sanitize_gap_symbols,
    summarize_production_watermarks,
    summarize_source_watermarks,
    summarize_watermarks_by_source,
    valid_cause_slug,
    valid_gap_symbol,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = REPO_ROOT / "sql"

ALLOWED_COVERAGE_KEYS = frozenset(
    {
        "product",
        "first_day",
        "last_day",
        "completed",
        "pending",
        "gaps",
        "blocked",
        "archived",
        "latest_data_at",
        "verified_archive_at",
        "research_snapshot_at",
        "next_retry_at",
        "backlog_by_cause",
        "sample_gap_symbols",
    }
)


def _ts_ns(iso_utc: str) -> int:
    dt = datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).astimezone(UTC)
    return int(dt.timestamp() * 1_000_000_000)


class IngestWatermarksStatusTests(unittest.TestCase):
    def test_dated_future_gaps_are_preserved_for_ib_only(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "minutes-v1.sqlite"
            with closing(sqlite3.connect(db_path)) as db, db:
                db.executescript((SQL_DIR / "market-minutes.sql").read_text())
                db.executemany(
                    """INSERT INTO jobs(day,symbol,venue,asset,source,expected,state,cause)
                       VALUES ('2025-11-28',?,'CME','future','ibkr',1380,'retry','pacing')""",
                    [(s,) for s in ("6E-20251215", "6E-20250230", "6E", "9X-20251215")],
                )
            db_path.chmod(0o600)
            (row,) = summarize_production_watermarks(root, sources=("ib",))
            self.assertEqual(row["sample_gap_symbols"], ["6E-20251215"])
        self.assertTrue(valid_gap_symbol("6E-20251215"))
        self.assertEqual(
            sanitize_gap_symbols(
                ["6E-20251215", "ES-20251219", "SPX"], allow_futures=False
            ),
            ["SPX"],
        )

    def test_closed_token_validators_match_web_production_rules(self) -> None:
        for good_slug in ("rate_limit", "settled_sparse", "pacing", "not-entitled-v2"):
            self.assertTrue(valid_cause_slug(good_slug), good_slug)

        for bad_slug in (
            "",
            "/var/lib/db",
            "RateLimit",
            "api_token",
            "password",
            "api_key",
            "access_token",
            "client_secret",
            "trailing_",
            "trailing-",
            "double__underscore",
            "double--dash",
            "0starts_digit",
            "a" * 49,
        ):
            self.assertFalse(valid_cause_slug(bad_slug), bad_slug)

        self.assertEqual(normalize_cause_slug("/var/lib/db"), "other")
        self.assertEqual(normalize_cause_slug("api_token"), "other")
        self.assertEqual(normalize_cause_slug("Bearer_secret_xyz"), "other")
        self.assertEqual(normalize_cause_slug("throttled"), "pacing")
        self.assertEqual(normalize_cause_slug("denied"), "not_entitled")
        self.assertEqual(normalize_cause_slug("RateLimit"), "ratelimit")

        for good_sym in ("SPY", "BRK.B", "VX-20260415", "AAPL"):
            self.assertTrue(valid_gap_symbol(good_sym), good_sym)

        for bad_sym in (
            "",
            "/etc/shadow",
            "../private",
            "DU1234567",
            "U7654321",
            "Bearer_secret",
            "spy",
            "BAD..DOT",
            "END.",
            "END-",
            "A" * 25,
        ):
            self.assertFalse(valid_gap_symbol(bad_sym), bad_sym)

        many_symbols = [
            "/etc/shadow",
            "../private",
            "DU1234567",
            "U7654321",
            "Bearer_secret",
            "SPY",
            "SPY",
            "BRK.B",
            "VX-20260415",
            "QQQ:2026-12-18:500000:C",
            *(f"SYM{i:02d}" for i in range(40)),
        ]
        cleaned = sanitize_gap_symbols(many_symbols)
        self.assertEqual(len(cleaned), MAX_SAMPLE_GAP_SYMBOLS)
        self.assertEqual(cleaned[:4], ["SPY", "BRK.B", "VX-20260415", "QQQ"])
        self.assertEqual(len(set(cleaned)), len(cleaned))
        self.assertTrue(all(valid_gap_symbol(s) for s in cleaned))

    def test_chain_and_intraday_ledger_aggregate_only_matching_grants(self):
        from fertile_finance.data_layer.ingest_snapshots import SCHEMA

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            with closing(sqlite3.connect(root / "options-v1.sqlite")) as db, db:
                db.executescript((SQL_DIR / "option-research.sql").read_text("utf-8"))
                db.execute("INSERT INTO option_owner VALUES(1,1,'syn','[]')")
                db.execute(
                    "INSERT INTO work(day,root,kind,lo,hi,state) VALUES('2025-11-26','ALPHA','ohlc',0,1,'done')"
                )
            with closing(sqlite3.connect(root / "option-days-v1.sqlite")) as db, db:
                db.executescript(SCHEMA)
                db.execute("INSERT INTO owner VALUES(1,'syn')")
                db.execute("""INSERT INTO snapshots(day,root,state,chain_receipt,chain_ns,next_ns)
                    VALUES('2025-11-28','SPY','pending','marker',1764340200000000000,1764543700000000000)""")
            now = _ts_ns("2025-11-30T23:01:03Z")
            row = summarize_source_watermarks("options", root, now_ns=now)
            assert row is not None
            self.assertEqual(
                (row["pending"], row["completed"], row["archived"]), (1, 1, 1)
            )
            self.assertEqual(row["sample_gap_symbols"], ["SPY"])
            self.assertEqual(row["latest_data_at"], "2025-11-28T14:30:00Z")
            self.assertEqual(row["next_retry_at"], "2025-11-30T23:01:40Z")
            with closing(sqlite3.connect(root / "option-days-v1.sqlite")) as db, db:
                db.execute("UPDATE owner SET license='other'")
            row = summarize_source_watermarks("options", root, now_ns=now)
            assert row is not None
            self.assertEqual(
                (row["pending"], row["completed"], row["archived"]), (0, 1, 0)
            )

    def test_four_source_watermarks_archive_and_dev_only_research_snapshot(
        self,
    ) -> None:
        now_ns = _ts_ns("2026-04-03T21:00:00Z")
        ib_latest_ns = _ts_ns("2026-04-03T20:55:00Z")
        ib_archive_ns = _ts_ns("2026-04-03T20:50:00Z")
        ib_snap_dev_ns = _ts_ns("2026-04-03T20:45:00Z")
        ib_snap_holdout_ns = _ts_ns("2026-04-03T20:59:00Z")
        ib_retry_ms = _ts_ns("2026-04-03T21:03:00Z") // 1_000_000

        opt_latest_ns = _ts_ns("2026-04-03T20:54:00Z")
        opt_archive_ns = _ts_ns("2026-04-03T20:48:00Z")
        opt_snap_dev_ns = _ts_ns("2026-04-03T20:40:00Z")
        opt_retry_ns = _ts_ns("2026-04-03T21:05:00Z")

        tape_latest_ns = _ts_ns("2026-04-03T20:56:00Z")
        tape_archive_ns = _ts_ns("2026-04-03T20:49:00Z")

        events_latest_ns = _ts_ns("2026-04-01T13:30:00Z")
        events_archive_ns = _ts_ns("2026-04-01T13:35:00Z")
        events_snap_dev_ns = _ts_ns("2026-04-01T14:00:00Z")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledgers = root / "market-radar"
            ledgers.mkdir(mode=0o700)
            history_cache = root / "cache" / "history-v1"
            history_cache.mkdir(mode=0o700, parents=True)
            snap_state = root / "snapshot-state"
            snap_state.mkdir(mode=0o700)

            # 1. IBKR minutes-v1.sqlite
            ib_db = ledgers / "minutes-v1.sqlite"
            with closing(sqlite3.connect(ib_db)) as db, db:
                db.executescript((SQL_DIR / "market-minutes.sql").read_text("utf-8"))
                db.execute(
                    """INSERT INTO handoff VALUES
                       (1, 1, NULL, 'syn-ib', 'd', '2026-04-01', '2026-04-03',
                        '2026-04-01', 'rd', 0, ?, '{}')""",
                    (_ts_ns("2026-04-01T00:00:00Z"),),
                )
                db.executemany(
                    """INSERT INTO jobs
                       (day, symbol, venue, asset, source, expected, actual, state,
                        cause, tries, due_ms, updated_ns, archive)
                       VALUES (?, ?, 'NASDAQ', 'stock', 'ibkr', 390, ?, ?, ?, ?, ?, ?, ?)""",
                    [
                        (
                            "2026-04-02",
                            "AAPL",
                            390,
                            "complete",
                            None,
                            1,
                            None,
                            _ts_ns("2026-04-02T20:05:00Z"),
                            "bars.1m/AAPL.NASDAQ/2026-04-02:" + ("a" * 64),
                        ),
                        (
                            "2026-04-03",
                            "SPY",
                            120,
                            "retry",
                            "pacing",
                            2,
                            ib_retry_ms,
                            ib_latest_ns,
                            None,
                        ),
                        (
                            "2026-04-03",
                            "BRK.B",
                            0,
                            "blocked",
                            "/var/lib/secret_path",
                            3,
                            None,
                            None,
                            None,
                        ),
                        (
                            "2026-04-03",
                            "DU1234567",
                            0,
                            "blocked",
                            "api_token",
                            1,
                            None,
                            None,
                            None,
                        ),
                        (
                            "2026-04-02",
                            "MSFT",
                            15,
                            "sparse",
                            "settled_sparse",
                            2,
                            None,
                            _ts_ns("2026-04-02T20:10:00Z"),
                            "bars.1m/MSFT.NASDAQ/2026-04-02:" + ("b" * 64),
                        ),
                    ],
                )

            # 2. Theta options-v1.sqlite
            opt_db = ledgers / "options-v1.sqlite"
            with closing(sqlite3.connect(opt_db)) as db, db:
                db.executescript((SQL_DIR / "option-research.sql").read_text("utf-8"))
                db.execute(
                    """INSERT INTO option_owner VALUES
                       (1, 1, 'syn-opt', '["100000",{},570,{},10]')"""
                )
                db.executemany(
                    """INSERT INTO work
                       (day, root, kind, lo, hi, state, attempts, next_ns, rows, completed_ns, reason)
                       VALUES (?, ?, 'ohlc', 34200000, 57600000, ?, ?, ?, ?, ?, ?)""",
                    [
                        ("2026-04-02", "SPY", "done", 1, 0, 100, opt_latest_ns, None),
                        (
                            "2026-04-03",
                            "QQQ",
                            "retry",
                            2,
                            opt_retry_ns,
                            0,
                            None,
                            "throttled",
                        ),
                        ("2026-04-03", "U7654321", "blocked", 1, 0, 0, None, "denied"),
                    ],
                )

            # 3. Live OPRA tape-v1.sqlite
            tape_db = ledgers / "tape-v1.sqlite"
            with closing(sqlite3.connect(tape_db)) as db, db:
                db.executescript((SQL_DIR / "market-options.sql").read_text("utf-8"))
                db.execute("INSERT INTO tape_owner VALUES (1, 1, 'syn-opt')")
                db.execute(
                    """INSERT INTO tape_days
                       (day, connections, interruptions, invalid, duplicates, conflicts, last_ns, active, sealed)
                       VALUES ('2026-04-02', 1, 0, 0, 0, 0, ?, 0, 1)""",
                    (_ts_ns("2026-04-02T20:15:00Z"),),
                )
                db.execute(
                    """INSERT INTO tape_days
                       (day, connections, interruptions, invalid, duplicates, conflicts, last_ns, active, sealed)
                       VALUES ('2026-04-03', 2, 1, 0, 0, 1, ?, 0, 0)""",
                    (tape_latest_ns,),
                )
                db.execute(
                    """INSERT INTO tape_series
                       (day, symbol, trades, unpaired, corrections, first_ms, last_ms, archive)
                       VALUES ('2026-04-02', 'SPY', 25, 0, 0, 34200000, 57599000, ?),
                              ('2026-04-03', 'IWM', 10, 1, 0, 34200000, 40000000, NULL)""",
                    ("option.trade_quote/SPY/2026-04-02:" + ("c" * 64),),
                )

            # 4. Macro/earnings projection.sqlite
            macro_db = root / "macro-projection.sqlite"
            with closing(sqlite3.connect(macro_db)) as db, db:
                db.executescript(
                    """CREATE TABLE quarantine_receipts(digest BLOB PRIMARY KEY) WITHOUT ROWID;
                       CREATE TABLE events(
                           series TEXT NOT NULL,
                           measure TEXT NOT NULL,
                           period TEXT NOT NULL,
                           lane TEXT NOT NULL,
                           available INTEGER NOT NULL,
                           recorded INTEGER NOT NULL,
                           release_id TEXT NOT NULL,
                           batch INTEGER NOT NULL,
                           digest BLOB NOT NULL,
                           frame BLOB NOT NULL
                       );"""
                )
                db.execute(
                    """INSERT INTO events VALUES
                       ('CPI', 'headline', '2026-03', 'macro', ?, ?, 'rel-1', 1, X'AA', X'BB')""",
                    (events_latest_ns, events_archive_ns),
                )
                db.execute("INSERT INTO quarantine_receipts VALUES (X'01')")

            # 5. Dual-replica history-v1/cache.sqlite3 receipts
            cache_db = history_cache / "cache.sqlite3"
            with closing(sqlite3.connect(cache_db)) as db, db:
                db.execute(
                    """CREATE TABLE cache(
                           key TEXT PRIMARY KEY,
                           series TEXT NOT NULL,
                           instrument TEXT NOT NULL,
                           day TEXT NOT NULL,
                           receipt BLOB NOT NULL,
                           size INTEGER NOT NULL,
                           touched INTEGER NOT NULL,
                           hold_until INTEGER NOT NULL
                       )"""
                )
                for key_name, series_name, avail_ns in (
                    ("ibkr/bars.1m/AAPL/2026-04-02", "ibkr.bars.1m", ib_archive_ns),
                    (
                        "thetadata/option.1m/SPY/2026-04-02",
                        "theta.option.1m",
                        opt_archive_ns,
                    ),
                    (
                        "thetadata/option.trade_quote/SPY/2026-04-02",
                        "theta.option.trade_quote",
                        tape_archive_ns,
                    ),
                ):
                    signed_receipt = (
                        b"0" * 64
                        + b"\n"
                        + json.dumps(
                            {
                                "key": key_name,
                                "sha256": "d" * 64,
                                "size": 512,
                                "rows": 390,
                                "available": avail_ns,
                            }
                        ).encode("utf-8")
                    )
                    db.execute(
                        "INSERT INTO cache VALUES (?, ?, 'SPY', '2026-04-02', ?, 512, ?, 0)",
                        (key_name, series_name, signed_receipt, avail_ns),
                    )

            # 6. Drive research snapshot publish_watermarks.sqlite3 (dev vs holdout!)
            wm_db = snap_state / "publish_watermarks.sqlite3"
            with closing(sqlite3.connect(wm_db)) as db, db:
                db.execute(
                    """CREATE TABLE publish_watermarks (
                           kind TEXT NOT NULL,
                           object_id TEXT NOT NULL,
                           visibility_partition TEXT NOT NULL,
                           version TEXT NOT NULL,
                           object_digest TEXT NOT NULL,
                           manifest_digest TEXT NOT NULL,
                           dev_cutoff_ns INTEGER NOT NULL,
                           max_first_available_ts_ns INTEGER NOT NULL,
                           revision_seq INTEGER NOT NULL,
                           partition_count INTEGER NOT NULL,
                           row_count INTEGER NOT NULL,
                           updated_at_ns INTEGER NOT NULL,
                           PRIMARY KEY (kind, object_id, visibility_partition)
                       )"""
                )
                for kind_name, vis, ts_val in (
                    ("dataset_bars", "dev", ib_snap_dev_ns),
                    ("dataset_bars", "holdout", ib_snap_holdout_ns),
                    ("dataset_options", "dev", opt_snap_dev_ns),
                    ("dataset_macro", "dev", events_snap_dev_ns),
                ):
                    db.execute(
                        """INSERT INTO publish_watermarks VALUES
                           (?, 'us/core', ?, '1.0.0', ?, ?, ?, ?, 1, 1, 10, ?)""",
                        (
                            kind_name,
                            vis,
                            "sha256:" + ("1" * 64),
                            "sha256:" + ("2" * 64),
                            ib_snap_dev_ns,
                            ts_val,
                            ts_val,
                        ),
                    )

            rows = summarize_production_watermarks(
                ledgers,
                history_cache_root=root / "cache",
                macro_index_path=macro_db,
                snapshot_state_dir=snap_state,
                now_ns=now_ns,
                omit_none_optional=True,
            )
            self.assertEqual(
                [r["product"] for r in rows], ["ib", "options", "tape", "events"]
            )
            for item in rows:
                self.assertTrue(set(item.keys()) <= ALLOWED_COVERAGE_KEYS)

            by_src = summarize_watermarks_by_source(
                ledgers,
                history_cache_root=root / "cache",
                macro_index_path=macro_db,
                snapshot_state_dir=snap_state,
                now_ns=now_ns,
            )

            ib_row = by_src["ib"]
            self.assertEqual(ib_row["latest_data_at"], "2026-04-03T20:55:00Z")
            self.assertEqual(ib_row["verified_archive_at"], "2026-04-03T20:50:00Z")
            # Holdout timestamp (20:59) MUST NOT leak into research_snapshot_at (dev is 20:45)!
            self.assertEqual(ib_row["research_snapshot_at"], "2026-04-03T20:45:00Z")
            self.assertEqual(ib_row["next_retry_at"], "2026-04-03T21:03:00Z")
            # Secret/path causes sanitized to 'other', DU1234567 account filtered out!
            self.assertEqual(
                ib_row["backlog_by_cause"],
                {"other": 2, "pacing": 1, "settled_sparse": 1},
            )
            self.assertEqual(ib_row["sample_gap_symbols"], ["BRK.B", "SPY"])

            opt_row = by_src["options"]
            self.assertEqual(opt_row["latest_data_at"], "2026-04-03T20:54:00Z")
            self.assertEqual(opt_row["verified_archive_at"], "2026-04-03T20:48:00Z")
            self.assertEqual(opt_row["research_snapshot_at"], "2026-04-03T20:40:00Z")
            self.assertEqual(opt_row["next_retry_at"], "2026-04-03T21:05:00Z")
            self.assertEqual(
                opt_row["backlog_by_cause"],
                {"not_entitled": 1, "pacing": 1},
            )
            # U7654321 account pattern filtered out!
            self.assertEqual(opt_row["sample_gap_symbols"], ["QQQ"])

            tape_row = by_src["tape"]
            self.assertEqual(tape_row["latest_data_at"], "2026-04-03T20:56:00Z")
            self.assertEqual(tape_row["verified_archive_at"], "2026-04-03T20:49:00Z")
            self.assertEqual(tape_row["research_snapshot_at"], "2026-04-03T20:40:00Z")
            self.assertIsNone(tape_row["next_retry_at"])
            self.assertEqual(
                tape_row["backlog_by_cause"],
                {"interrupted": 1, "print_conflict": 1, "unarchived": 1},
            )
            self.assertEqual(tape_row["sample_gap_symbols"], ["IWM"])

            ev_row = by_src["events"]
            self.assertEqual(ev_row["first_day"], "2026-04-01")
            self.assertEqual(ev_row["last_day"], "2026-04-01")
            self.assertEqual(ev_row["latest_data_at"], "2026-04-01T13:30:00Z")
            self.assertEqual(ev_row["verified_archive_at"], "2026-04-01T13:35:00Z")
            self.assertEqual(ev_row["research_snapshot_at"], "2026-04-01T14:00:00Z")
            self.assertEqual(ev_row["backlog_by_cause"], {"quarantined": 1})

    def test_real_drive_research_snapshot_publisher_advances_dev_watermark_only(
        self,
    ) -> None:
        now_ns = _ts_ns("2026-04-05T12:00:00Z")
        dev_cutoff_ns = _ts_ns("2026-04-03T21:00:00Z")
        dev_bar_ns = _ts_ns("2026-04-03T20:00:00Z")
        holdout_bar_ns = _ts_ns("2026-04-04T20:00:00Z")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            dev_dir = root / "drive-dev"
            holdout_dir = root / "drive-holdout"
            state_dir = root / "pub-state"
            ledgers = root / "ledgers"
            ledgers.mkdir(mode=0o700)

            ib_db = ledgers / "minutes-v1.sqlite"
            with closing(sqlite3.connect(ib_db)) as db, db:
                db.executescript((SQL_DIR / "market-minutes.sql").read_text("utf-8"))
                db.execute(
                    """INSERT INTO handoff VALUES
                       (1, 1, NULL, 'syn', 'd', '2026-04-01', '2026-04-03',
                        '2026-04-01', 'r', 0, ?, '{}')""",
                    (dev_bar_ns,),
                )
                db.execute(
                    """INSERT INTO jobs
                       (day, symbol, venue, asset, source, expected, actual, state, updated_ns)
                       VALUES ('2026-04-03', 'AAPL', 'NASDAQ', 'stock', 'ibkr', 390, 390, 'complete', ?)""",
                    (dev_bar_ns,),
                )

            publisher = DriveResearchSnapshotPublisher(
                dev_transport=LocalDirectoryTransport(dev_dir),
                holdout_transport=LocalDirectoryTransport(holdout_dir),
                state_dir=state_dir,
                prefer_parquet=False,
            )
            lic = LicensePolicy(
                license_id="synthetic-v1",
                cross_device=True,
                hosted_colab=True,
                display_allowed=True,
                derive_allowed=True,
            )
            records = [
                EquityBarRecord(
                    instrument_id="AAPL.XNAS",
                    listing_root="AAPL",
                    frequency="1d",
                    timezone="America/New_York",
                    calendar="XNYS",
                    adjustment_basis="point_in_time_split",
                    corporate_action_revision="rev-1",
                    exchange_ts_ns=dev_bar_ns,
                    first_available_ts_ns=dev_bar_ns,
                    recorded_ts_ns=dev_bar_ns,
                    gap_status="bar",
                    open_px=Decimal("180.10"),
                    high_px=Decimal("182.00"),
                    low_px=Decimal("179.50"),
                    close_px=Decimal("181.25"),
                    volume_qty=Decimal("1200000"),
                    amount_notional=Decimal("217140000"),
                ),
                EquityBarRecord(
                    instrument_id="AAPL.XNAS",
                    listing_root="AAPL",
                    frequency="1d",
                    timezone="America/New_York",
                    calendar="XNYS",
                    adjustment_basis="point_in_time_split",
                    corporate_action_revision="rev-1",
                    exchange_ts_ns=holdout_bar_ns,
                    first_available_ts_ns=holdout_bar_ns,
                    recorded_ts_ns=holdout_bar_ns,
                    gap_status="bar",
                    open_px=Decimal("181.25"),
                    high_px=Decimal("183.00"),
                    low_px=Decimal("181.00"),
                    close_px=Decimal("182.75"),
                    volume_qty=Decimal("1100000"),
                    amount_notional=Decimal("200310000"),
                ),
            ]
            pub_created_ns = _ts_ns("2026-04-04T21:00:00Z")
            report = publisher.publish_dataset(
                kind="dataset_bars",
                object_id="us/equities_1d",
                version="1.0.0",
                source="ibkr_verified",
                license_policy=lic,
                rows=records,
                frequency="1d",
                dev_cutoff_ns=dev_cutoff_ns,
                export_target="hosted_colab",
                created_at_ns=pub_created_ns,
            )
            self.assertIsNotNone(report.dev_manifest)
            self.assertIsNotNone(report.holdout_manifest)

            # Verify watermark resolves identically from dev_dir manifests without state_dir
            from_dev_dir = summarize_source_watermarks(
                "ib",
                ledgers,
                research_dev_root=dev_dir,
                now_ns=now_ns,
            )
            assert from_dev_dir is not None
            self.assertEqual(
                from_dev_dir["research_snapshot_at"], "2026-04-04T21:00:00Z"
            )

            # Passing holdout_dir as research_dev_root MUST yield None because its envelopes are 'holdout'
            from_holdout_dir = summarize_source_watermarks(
                "ib",
                ledgers,
                research_dev_root=holdout_dir,
                now_ns=now_ns,
            )
            assert from_holdout_dir is not None
            self.assertIsNone(from_holdout_dir["research_snapshot_at"])
            with closing(
                sqlite3.connect(state_dir / "publish_watermarks.sqlite3")
            ) as db:
                self.assertEqual(
                    db.execute("SELECT symbol,day FROM published_sessions").fetchall(),
                    [("AAPL", "2026-04-03")],
                )
            manifest = next(
                (dev_dir / "datasets").rglob("research-dataset-manifest.v1.json")
            )
            manifest.write_bytes(manifest.read_bytes().replace(b"AAPL", b"MSFT"))
            for missing in (False, True):
                if missing:
                    manifest.unlink()
                record = summarize_source_watermarks(
                    "ib",
                    ledgers,
                    research_dev_root=dev_dir,
                    now_ns=now_ns,
                )
                assert record is not None
                self.assertIsNone(record["research_snapshot_at"])

    def test_rejects_future_skew_and_symlinked_sqlite(self) -> None:
        now_ns = _ts_ns("2026-04-03T21:00:00Z")
        self.assertIsNone(
            format_observed_rfc3339(now_ns + 60_000_000_000, now_ns=now_ns)
        )
        self.assertIsNone(
            format_retry_rfc3339(now_ns + 400 * 86_400 * 1_000_000_000, now_ns=now_ns)
        )

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "real.sqlite"
            target.write_bytes(b"")
            os.chmod(target, 0o600)
            ledgers = root / "ledgers"
            ledgers.mkdir(mode=0o700)
            os.symlink(target, ledgers / "minutes-v1.sqlite")
            with self.assertRaises(ValueError):
                summarize_source_watermarks("ib", ledgers, now_ns=now_ns)


if __name__ == "__main__":
    unittest.main()
