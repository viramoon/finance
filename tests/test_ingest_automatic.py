"""Automatic setup and cold restart, entirely under temporary private roots."""

from contextlib import closing
from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path
import secrets
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS, Mounted
from fertile_finance.data_layer.ingest_auto import maintain
from fertile_finance.data_layer.ingest_continuity import (
    checkpoint,
    cold,
    hydrate,
    read,
    resume,
    schema,
    LEDGERS,
)
from fertile_finance.data_layer.ingest_index import Index
from fertile_finance.data_layer.ingest_minutes import MINUTES, ledger, radar_root
from fertile_finance.data_layer.option_history.collect import import_rows, plan
from fertile_finance.data_layer.option_history.runner import backfill
from fertile_finance.data_layer.option_history.store import (
    Settings,
    research,
    apply_scope,
)
from fertile_finance.data_layer.macro_archive import MacroArchive
from test_macro_events import event, T
from test_macro_seed import seed
from test_option_history import trade, D0, STAMP, SYN, DAY

DIRECTORY = "fertile_finance.data_layer.ingest_auto.download"


def listing(day=D0, symbol="SYN", *, truncate=False):
    def write(path):
        stamp = day.strftime("%m%d%Y") + " 17:00"
        if path.name == "nasdaqlisted.txt":
            text = (
                f"Symbol|Security Name|ETF|Test Issue\n{symbol}|Synthetic Common|N|N\n"
                f"{symbol}|Synthetic Common|N|N\nINVALID|Synthetic Common|N|Y\n"
                f"File Creation Time: {stamp}|||\n"
            )
        else:
            text = "ACT Symbol|Security Name|ETF|Test Issue|Exchange\nFUND|Synthetic|Y|N|P\n"
            if not truncate:
                text += f"File Creation Time: {stamp}||||\n"
        path.touch(mode=0o600)
        path.write_text(text)

    return write


class Automatic(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.base = radar_root(self.root, create=True)
        self.key = secrets.token_hex(32)
        self.a, self.b = self.root / "a", self.root / "b"
        for path in (self.a, self.b):
            path.mkdir(mode=0o700)
        self.settings: dict = dict(
            version=1,
            max_bytes=2**26,
            catalog_key=self.key,
            storage=dict(primary=str(self.a), backup=str(self.b)),
            series={
                source: dict(
                    source=source,
                    product=product,
                    channel="ingest.rows",
                    license="synthetic",
                    version="one",
                    hot_sessions=0,
                    **dict.fromkeys(HISTORY_RIGHTS, True),
                )
                for source, product in (
                    ("ibkr", "underlying"),
                    ("thetadata", "options"),
                )
            },
        )
        self.config = self.configure("production")
        self.history = History(self.config)
        self.cfg = Settings(
            "synthetic", (SYN,), archive_config=str(self.config), min_free_mb=128
        )

    def configure(self, name):
        path = self.root / (name + ".json")
        path.touch(mode=0o600)
        path.write_text(json.dumps(dict(self.settings, cache=str(self.root / name))))
        return path

    def start(self):
        with patch(DIRECTORY, listing()):
            return maintain(self.base, "synthetic", today=D0)

    def test_full_roster_empty_handoff_retry_and_failed_update(self):
        result = self.start()
        self.assertTrue(result["initialized"])
        self.assertEqual(
            (result["members"], result["duplicates"], result["test_issues"]), (2, 1, 1)
        )
        with ledger(self.base, MINUTES, write=True) as db, db:
            before = db.execute("SELECT * FROM handoff").fetchone()
            self.assertIsNone(before["seed_license"])
            db.execute("UPDATE handoff SET planned_through=?", (DAY,))
            db.execute("UPDATE listings SET con_id=23 WHERE symbol='FUND'")
        with patch(DIRECTORY, listing(truncate=True)), self.assertRaises(ValueError):
            maintain(self.base, "synthetic", today=D0)
        with patch(DIRECTORY, side_effect=OSError), self.assertRaises(OSError):
            maintain(self.base, "synthetic", today=D0)
        with patch(DIRECTORY, listing()), self.assertRaises(ValueError):
            maintain(self.base, "different", today=D0)
        next_day = D0 + timedelta(days=3)
        with patch(DIRECTORY, listing(next_day, "NEW")):
            self.assertFalse(
                maintain(self.base, "synthetic", today=next_day)["initialized"]
            )
            maintain(self.base, "synthetic", today=next_day)
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                tuple(
                    db.execute("SELECT digest,planned_through FROM handoff").fetchone()
                ),
                (before["digest"], DAY),
            )
            self.assertEqual(
                db.execute(
                    "SELECT con_id FROM listings WHERE symbol='FUND'"
                ).fetchone()[0],
                23,
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM listings").fetchone()[0], 3
            )
            self.assertEqual(
                db.execute(
                    "SELECT until_day FROM listings WHERE symbol='SYN'"
                ).fetchone()[0],
                str(next_day - timedelta(days=1)),
            )

    def test_licensed_deep_schedule_and_independent_downgrade(self):
        cfg = replace(
            self.cfg,
            history_start="2025-11-25",
            all_details=True,
            all_roots=True,
            minutes=True,
            ohlc="all",
        )
        with research(self.base, cfg, write=True) as db:
            self.assertGreater(backfill(db, cfg, D0, STAMP), 0)
            import_rows(
                db, cfg, (DAY, "*", "quotes", 0, 86400000), [{"symbol": "MORE"}], STAMP
            )
            kinds = {
                r[0] for r in db.execute("SELECT kind FROM work WHERE root='MORE'")
            }
            self.assertTrue(
                {"strict", "inclusive", "minute", "ohlc", "oi", "eod"} <= kinds
            )
            db.commit()
        with research(self.base, cfg, write=True) as db:
            self.assertGreater(backfill(db, cfg, D0, STAMP), 0)
            self.assertGreater(backfill(db, cfg, D0, STAMP), 0)
            self.assertEqual(backfill(db, cfg, D0, STAMP), 0)
            self.assertEqual(
                db.execute("SELECT min(day) FROM work").fetchone()[0], "2025-11-25"
            )
            reduced = replace(cfg, history_start=DAY, all_details=False)
            apply_scope(db, reduced)
            self.assertFalse(
                db.execute(
                    "SELECT 1 FROM work WHERE state='waiting' AND (day<? OR (root='MORE' AND kind='strict'))",
                    (DAY,),
                ).fetchone()
            )
            with self.assertRaises(ValueError):
                plan(db, reduced, D0 - timedelta(days=2), D0, STAMP)

    def test_resume_uses_coverage_before_unseeded_initialization(self):
        idx = Index(self.history, "ibkr", "minutes")
        self.assertEqual(resume(self.base, idx), "empty")
        self.start()
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,tries,bars)
                VALUES(?, 'VX-20251217','CFE','future','ibkr',1,1,'complete',1,?)""",
                (DAY, b"synthetic"),
            )
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,tries,bars)
                VALUES(?, 'SPX','CBOE','index','ibkr',210,1,'retry',7,?)""",
                (DAY, b"partial"),
            )

        def upload(store, name, path):
            if store.root == self.b and name.endswith(".parquet"):
                raise OSError("second copy offline")
            put(store, name, path)

        put = Mounted.put
        with patch.object(Mounted, "put", upload), self.assertRaises(OSError):
            checkpoint(self.base, idx, release=True)
        self.assertEqual(len(list(self.a.rglob("*.parquet"))), 1)
        self.assertEqual(checkpoint(self.base, idx, release=True), 2)
        self.assertEqual(len(list(self.a.rglob("*.parquet"))), 2)
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM jobs WHERE archive IS NOT NULL AND bars IS NULL"
                ).fetchone()[0],
                1,
            )
        self.assertEqual(checkpoint(self.base, idx), 1)
        self.assertEqual(checkpoint(self.base, idx), 0)
        self.assertEqual(resume(self.base, idx), "local")
        new = self.root / "machine"
        new.mkdir()
        other = radar_root(new, create=True)
        fresh = Index(History(self.configure("replacement")), "ibkr", "minutes")
        self.assertEqual(resume(other, fresh), "restored")
        with ledger(other, MINUTES) as db:
            self.assertEqual(
                tuple(
                    db.execute(
                        "SELECT tries,bars FROM jobs WHERE symbol='SPX'"
                    ).fetchone()
                ),
                (7, b"partial"),
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM listings").fetchone()[0], 2
            )
            self.assertIsNotNone(
                db.execute("SELECT archive FROM jobs WHERE asset='future'").fetchone()[
                    0
                ]
            )
        self.assertEqual(next(read(fresh, DAY, "VX-20251217"))["table"], "jobs")
        self.assertEqual(resume(other, fresh), "local")
        self.assertEqual(checkpoint(other, fresh), 0)
        self.assertEqual(
            next(read(fresh, DAY, "VX-20251217"))["values"][14],
            {"binary": "c3ludGhldGlj"},
        )

    def test_broken_replica_is_not_an_empty_remote_or_a_new_revision(self):
        self.start()
        idx = Index(self.history, "ibkr", "minutes")
        put = Mounted.put

        def down(store, name, path):
            if store.root == self.b:
                raise OSError("offline")
            put(store, name, path)

        with patch.object(Mounted, "put", down), self.assertRaises(OSError):
            checkpoint(self.base, idx)
        self.assertEqual(idx.position()[0], 0)
        with self.assertRaises(ValueError):
            idx.sync()
        checkpoint(self.base, idx)
        self.assertEqual(idx.position()[0], 1)
        next(self.b.rglob("*.json")).write_bytes(b"bad")
        with self.assertRaises(ValueError):
            Index(History(self.configure("cold")), "ibkr", "minutes").sync()
        with self.assertRaises(ValueError):
            checkpoint(self.base, idx)

    def test_option_flow_lease_evict_and_rehydrate_in_an_independent_cache(self):
        idx = Index(self.history, "thetadata", "study")
        with research(self.base, self.cfg, write=True) as db:
            job = (DAY, SYN, "strict", 34200000, 34800000)
            with db:
                db.execute(
                    "INSERT INTO work(day,root,kind,lo,hi,state) VALUES(?,?,?,?,?,'done')",
                    job,
                )
                import_rows(db, self.cfg, job, [trade()], STAMP)
                db.execute("DELETE FROM dirty")
            self.assertEqual(checkpoint(self.base, idx, release=True), 1)
            self.assertTrue(cold(db, DAY, SYN))
            self.assertEqual(db.execute("SELECT count(*) FROM pairs").fetchone()[0], 0)
            hydrate(db, self.cfg, DAY, SYN)
            self.assertEqual(db.execute("SELECT count(*) FROM pairs").fetchone()[0], 1)
        other = History(self.configure("research"))
        remote = Index(other, "thetadata", "study")
        remote.sync()
        reader = read(remote, DAY, SYN)
        self.assertEqual(next(reader)["table"], "pairs")
        other.trim(all_cold=True)
        self.assertEqual(len(list(other.objects.iterdir())), 1)
        reader.close()
        other.trim(all_cold=True)
        self.assertFalse(list(other.objects.iterdir()))
        rows = list(read(remote, DAY, SYN))
        self.assertIn("1.000007", json.dumps(rows))
        self.assertEqual(len(list(other.objects.iterdir())), 1)

    def test_licensed_tape_and_daily_receipts_resume(self):
        for kind in ("tape", "snapshots"):
            path = self.base / LEDGERS[kind][0]
            path.touch(mode=0o600)
            with closing(sqlite3.connect(path)) as db, db:
                db.executescript(schema(kind))
                if kind == "tape":
                    db.execute("INSERT INTO tape_owner VALUES(1,1,'synthetic')")
                    db.execute("INSERT INTO tape_days(day,sealed) VALUES(?,1)", (DAY,))
                    db.execute(
                        "INSERT INTO tape_series VALUES(?,? ,1,0,0,1,1,'a','b')",
                        (DAY, SYN),
                    )
                else:
                    db.execute("INSERT INTO owner VALUES(1,'synthetic')")
                    db.execute(
                        "INSERT INTO snapshots(day,root,state,chain_receipt,oi_receipt) VALUES(?,?,'ready','c','d')",
                        (DAY, SYN),
                    )
            self.assertEqual(
                checkpoint(self.base, Index(self.history, "thetadata", kind)), 1
            )
            destination = self.root / ("new-" + kind)
            destination.mkdir(mode=0o700)
            other = Index(History(self.configure("remote-" + kind)), "thetadata", kind)
            self.assertEqual(resume(destination, other), "restored")
            self.assertIsNotNone(other.find(DAY, SYN))

    def test_macro_and_news_recovery_respects_published_copies(self):
        self.settings.pop("version")
        self.settings.update(
            schema="macro-config.v1",
            series=dict(
                example=dict(
                    source="example",
                    license="synthetic",
                    version="example-v1",
                    expires_ns=str(2**63 - 1),
                    **dict.fromkeys(HISTORY_RIGHTS, True),
                )
            ),
        )
        source = MacroArchive(self.configure("macro"))
        self.assertEqual(source.resume("example")["status"], "empty")
        source.import_seed("example", seed(self.root / "one.zip", [event()]))
        self.assertEqual(source.resume("example")["status"], "published")
        reader = MacroArchive(self.configure("reader"))
        self.assertEqual(reader.resume("example")["status"], "restored")
        self.assertEqual(reader.resume("example")["status"], "current")
        self.assertEqual(
            next(reader.read("example", cutoff_ns=str(T), visibility="public"))[
                "value"
            ],
            "2.00",
        )
