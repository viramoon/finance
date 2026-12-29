"""Synthetic, isolated records only. No brokerage, real feed or storage account."""

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import time_ns
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa

from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_partitions import MINUTE
from fertile_finance.data_layer.history_storage import Mounted
from fertile_finance.data_layer.ingest_archive import publish
from fertile_finance.data_layer.ingest_minutes import (
    MINUTES,
    OPTIONS,
    bars_for,
    ledger,
    radar_root,
    initialize,
    session_for,
    stamp,
)
from fertile_finance.data_layer.ingest_universe import roster, refresh
from fertile_finance.data_layer.ingest_snapshots import NAME, snapshot
from fertile_finance.data_layer.ingest_status import coverage, retry_blocked

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2025, 11, 28)
HEADER = "ts_event,rtype,symbol,open,high,low,close,volume\n"
SEED = "databento"
IB = "ibkr"
THETA = "thetadata"


def series(source: str, channel: str):
    return dict(
        source=source,
        product="underlying" if source != THETA else "options",
        channel=channel,
        license=f"{source}-approved",
        basis="raw_unadjusted" if source != THETA else "native",
        version="v1",
        hot_sessions=0,
        derive_non_display=True,
        record_local=True,
        archive_remote=True,
        backup_personal_drive=True,
    )


class MarketIngestTests(unittest.TestCase):
    def setUp(self):
        from history_health import supervisor

        self.health = supervisor(self)
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.base = radar_root(self.root, create=True)
        self.u = self.private(
            "approved.csv",
            "symbol,venue,asset,con_id\nTEST.B,NYSE,stock,500\nSYN,ARCA,etf,\n",
        )
        self.members, self.digest, _ = roster(self.u, None, None)
        self.day = session_for(DAY)
        self.lines = [
            f"{self.day.opens + i * MINUTE},33,TEST.B,1.250000009,2.01,1,1.82,79\n"
            for i in range(210)
        ]
        self.file = self.private("history.csv", HEADER + "".join(self.lines))
        self.a, self.b = self.root / "primary", self.root / "backup"
        for p in (self.a, self.b):
            p.mkdir(mode=0o700)
        self.settings: dict = dict(
            version=1,
            cache=str(self.root / "cache"),
            catalog_key=secrets.token_hex(32),
            max_bytes=10_000_000,
            storage={"primary": str(self.a), "backup": str(self.b)},
            series={
                "seed": series(SEED, "bars.1m"),
                "broker": series(IB, "bars.1m"),
                "prints": series(THETA, "option.trade_quote"),
                "options": series(THETA, "option.1m"),
                "chain": series(THETA, "option.chain"),
                "oi": series(THETA, "option.oi"),
            },
        )
        self.config = self.private("history.json", json.dumps(self.settings))
        self.history = History(self.config)

    def private(self, name, content):
        f = self.root / name
        f.touch(mode=0o600)
        f.write_text(content)
        return f

    def init(self, path=None, fmt="decimal", skip=False):
        return initialize(
            self.base,
            self.members,
            self.digest,
            DAY,
            "ibkr-approved",
            files=[path or self.file],
            seed_license="databento-approved",
            price_format=fmt,
            skip_unlisted=skip,
        )

    def cli(self, *args):
        return subprocess.run(
            [
                str(ROOT / "scripts/finance-ingest"),
                "--data-root",
                str(self.root),
                *map(str, args),
            ],
            capture_output=True,
            timeout=60,
            text=True,
            env={
                "FINANCE_PYTHON": sys.executable,
                "PATH": os.defpath,
                "FINANCE_BACKFILL_HEALTH": str(self.health),
            },
        )

    def test_legacy_drive_recovers_only_verified_licensed_partitions(self):
        from fertile_finance.data_layer.ingest_legacy import recover_legacy
        from fertile_finance.data_layer.ingest_archive import read_sessions

        self.tape()
        self.assertEqual(publish(self.base, self.history, "options")["rows"], 2)
        self.assertEqual(
            publish(self.base, self.history, "prints", release=True)["rows"], 3
        )
        self.init()
        self.settings["series"]["broker"]["basis"] = "split_adjusted"
        self.config.write_text(json.dumps(self.settings))
        history = History(self.config)
        day = date(2025, 12, 1)
        bars = {
            str(i): dict(open="1.1", high="1.9", low="1", close="1.7", volume="200")
            for i in range(571, 961)
        }
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,bars,updated_ns)
                  VALUES(?,'TEST.B','NYSE','stock','ibkr',390,390,'complete',?,?)""",
                (str(day), json.dumps(bars).encode(), time_ns()),
            )
        self.assertEqual(
            publish(self.base, history, "broker", release=True)["rows"], 390
        )
        from fertile_finance.data_layer.ingest_status import (
            _read_verified_archive_watermarks,
        )

        self.assertEqual(
            set(
                _read_verified_archive_watermarks(
                    self.root / "cache", receipts_only=True
                )
            ),
            {"ib", "options", "tape"},
        )
        folder = self.root / "replacement"
        folder.mkdir()
        new = radar_root(folder, create=True)
        report = {"tape": "empty", "snapshots": "empty"}
        recover_legacy(new, history, history.series["prints"], report)
        self.assertEqual(report, {"tape": "legacy", "snapshots": "empty"})
        self.assertFalse((new / MINUTES).exists())
        with ledger(new, OPTIONS) as db:
            self.assertEqual(
                tuple(
                    db.execute(
                        "SELECT trades,unpaired,corrections,minute_archive IS NOT NULL FROM tape_series"
                    ).fetchone()
                ),
                (3, 1, 1, 1),
            )
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 0)

        from fertile_finance.data_layer.option_history.restore import reconcile
        from fertile_finance.data_layer.option_history.store import Settings, research

        cfg = Settings(
            "thetadata-approved",
            ("SYN",),
            archive_config=str(self.config),
            min_free_mb=128,
            extra_minutes={"SYN": 15},
        )
        with research(new, cfg, write=True) as study:
            self.assertGreater(reconcile(study, cfg, new, DAY, "SYN", Event()), 0)
            self.assertEqual(
                study.execute("SELECT count(*) FROM source_days").fetchone()[0], 0
            )
            self.assertEqual(reconcile(study, cfg, new, DAY, "SYN", Event()), 0)

        def restore_directory(base, license_id):
            return initialize(
                base,
                self.members,
                self.digest,
                date(2007, 1, 1),
                license_id,
                files=[],
                seed_license=None,
                price_format=None,
                no_seed=True,
            )

        report = {"minutes": "empty"}
        with patch(
            "fertile_finance.data_layer.ingest_legacy.maintain", restore_directory
        ):
            recover_legacy(new, history, history.series["broker"], report)
        self.assertEqual(report["minutes"], "legacy")
        with ledger(new, MINUTES) as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM jobs WHERE bars IS NULL AND archive IS NOT NULL"
                ).fetchone()[0],
                1,
            )
        history.trim(all_cold=True)
        pages = list(
            read_sessions(
                new, history, "TEST.B.NYSE", day, day, seed="seed", broker="broker"
            )
        )
        self.assertEqual(len(pages[0][1]), 390)
        self.assertEqual(json.loads(pages[0][1][0])["payload"]["low"], "1")
        (self.b / next(self.a.rglob("*.parquet")).relative_to(self.a)).write_bytes(
            b"corrupt"
        )
        again = self.root / "spare"
        again.mkdir(mode=0o700)
        with self.assertRaises(ValueError):
            for alias, kind in (("prints", "tape"), ("broker", "minutes")):
                with patch(
                    "fertile_finance.data_layer.ingest_legacy.maintain",
                    restore_directory,
                ):
                    recover_legacy(
                        again, history, history.series[alias], {kind: "empty"}
                    )

    def test_mapped_ohlcv_handoff_is_atomic_one_off_and_recoverable(self):
        self.file.write_text(HEADER + "".join(self.lines * 2))
        with self.assertRaises(sqlite3.IntegrityError):
            self.init()
        self.assertFalse((self.base / MINUTES).exists())
        self.file.write_text(HEADER + "".join(reversed(self.lines)))
        info = self.init()
        self.assertEqual(info["minutes"], 210)
        self.assertTrue(self.init()["reused"])
        with ledger(self.base, MINUTES) as db:
            row = db.execute("SELECT * FROM jobs").fetchone()
            self.assertEqual(bars_for(row)[571]["open"], "1.250000009")
            self.assertEqual(row["state"], "complete")
            self.assertIsNone(row["due_ms"])
        self.file.write_text(HEADER + "".join(self.lines[:-1]))
        with self.assertRaisesRegex(ValueError, "already committed"):
            self.init()
        self.assertEqual(
            coverage(self.base, DAY, DAY)["minutes"]["days"][0]["bars"], 210
        )

    def test_missing_ticks_are_not_synthesized_or_marked_ready(self):
        self.file.write_text(HEADER + "".join(self.lines[:10] + self.lines[11:]))
        info = self.init()
        self.assertEqual(info["sparse"], 1)
        self.assertEqual(
            coverage(self.base, DAY, DAY)["minutes"]["days"][0]["missing_minutes"], 1
        )
        self.assertEqual(publish(self.base, self.history, "seed")["partitions"], 0)
        self.assertEqual(list(self.a.iterdir()), [])

    def test_explicit_fixed_scale_compression_non_rth_and_iso_start(self):
        starts = (self.day.opens - MINUTE, self.day.opens, self.day.closes)
        lines = "".join(
            f"{datetime.fromtimestamp(t // 10**9, timezone.utc).isoformat()},33,SYN,1050000000,1200000000,1000000000,1100000000,7\n"
            for t in starts
        )
        body = (HEADER + lines).encode()
        src = self.private("pretty.csv.zst", "")
        src.write_bytes(bytes(pa.compress(body, codec="zstd")))
        info = self.init(src, "fixed-1e9")
        self.assertEqual((info["non_rth"], info["minutes"]), (2, 1))
        with ledger(self.base, MINUTES) as db:
            row = db.execute("SELECT * FROM jobs").fetchone()
            self.assertEqual(bars_for(row)[571]["open"], "1.050000000")
        with self.assertRaises(ValueError):
            stamp("2025-11-28T14:30:00.000000001Z")
        with self.assertRaises(ValueError):
            stamp(str(self.day.opens + 1))

    def test_unknowns_and_late_seed_are_explicit_and_never_modify_input(self):
        unknown = self.lines[0].replace("TEST.B", "UNLISTED")
        raw = HEADER + "".join(self.lines) + unknown
        self.file.write_text(raw)
        with self.assertRaises(ValueError):
            self.init()
        self.assertEqual(self.init(skip=True)["unlisted"], 1)
        self.assertEqual(self.file.read_text(), raw)

    def test_symbol_directories_are_filtered_and_truncation_is_rejected(self):
        primary = self.private(
            "listed.txt",
            "Symbol|Security Name|ETF|Test Issue\nONE|Synthetic Common Stock|N|N\nDEMO|Synthetic Common|N|Y\nWR|Test Warrants|N|N\nFile Creation Time: 112820251201|||\n",
        )
        other = self.private(
            "other.txt",
            "ACT Symbol|Security Name|ETF|Test Issue|Exchange\nFUND|Synthetic|Y|N|P\nB.P|Synthetic Preferred Shares|N|N|N\nFile Creation Time: 112820251201||||\n",
        )
        members, _, stats = roster(None, primary, other)
        self.assertEqual(set(members), {"ONE", "FUND"})
        self.assertEqual(members["FUND"].venue, "ARCA")
        self.assertEqual(stats["other_or_unclassified"], 2)
        other.write_text("\n".join(other.read_text().splitlines()[:-1]))
        with self.assertRaises(ValueError):
            roster(None, primary, other)

    def test_effective_dates_preserve_removed_symbols_and_reject_stale_replacement(
        self,
    ):
        self.init()
        new = self.private("replacement.csv", "symbol,venue,asset\nNEW,NYSE,stock\n")
        members, digest, _ = roster(new, None, None)
        when = DAY + timedelta(days=3)
        with ledger(self.base, MINUTES, write=True) as db:
            with self.assertRaises(ValueError):
                refresh(db, members, digest, when)
            result = refresh(db, members, digest, when, accept_shrink=True)
            self.assertEqual(result["closed"], 2)
            self.assertTrue(refresh(db, members, digest, when)["unchanged"])
            self.assertEqual(
                db.execute(
                    "SELECT until_day FROM listings WHERE symbol='TEST.B'"
                ).fetchone()[0],
                "2025-11-30",
            )
            self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 1)
            with self.assertRaises(ValueError):
                refresh(db, self.members, self.digest, DAY)

    def test_import_cli_checks_permissions_and_archive_returns_exact_seed(self):
        zipped = self.private("history.csv.gz", "")
        zipped.write_bytes(gzip.compress(self.file.read_bytes()))
        args = (
            "init",
            "--universe",
            self.u,
            "--through",
            DAY,
            "--ib-license",
            "ibkr-approved",
            "--databento-license",
            "databento-approved",
            "--price-format",
            "decimal",
            "--input",
            zipped,
        )
        self.assertNotEqual(self.cli(*args).returncode, 0)
        self.assertFalse((self.base / MINUTES).exists())
        self.assertEqual(self.cli(*args, "--approved").returncode, 0)
        self.assertEqual(self.cli("status", "--start", DAY, "--end", DAY).returncode, 0)
        res = self.cli(
            "archive", "--config", self.config, "--series", "seed", "--release"
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(json.loads(res.stdout)["released"], 1)
        self.assertTrue(zipped.exists())
        self.assertEqual(self.history.trim(all_cold=True)["partitions"], 0)
        rows = [
            json.loads(x) for x in self.history.read("seed", "TEST.B.NYSE", DAY, DAY)
        ]
        self.assertEqual(len(rows), 210)
        self.assertEqual(rows[0]["source"], SEED)
        self.assertEqual(rows[0]["payload"]["open"], "1.250000009")
        self.assertEqual(rows[-1]["exchange_ts"], str(self.day.closes))
        self.assertGreater(int(rows[0]["first_available_ts"]), self.day.closes)
        with self.assertRaisesRegex(ValueError, "not available"):
            list(
                self.history.read(
                    "seed", "TEST.B.NYSE", DAY, DAY, as_of=self.day.closes
                )
            )

    def test_partial_replication_cannot_release_approved_input(self):
        self.init()
        with patch.object(Mounted, "checksum", side_effect=OSError("unavailable")):
            self.assertEqual(
                publish(self.base, self.history, "seed", release=True)["errors"], 1
            )
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM jobs WHERE bars IS NOT NULL AND archive IS NULL"
                ).fetchone()[0],
                1,
            )
        self.assertEqual(
            publish(self.base, self.history, "seed", release=True)["released"], 1
        )
        self.assertEqual(
            publish(self.base, self.history, "seed", release=True)["released"], 0
        )

    def test_reference_scope_and_overlapping_source_days(self):
        self.init()
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.executescript("""
            CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT);
            INSERT INTO reference_scope VALUES('VIX','9999-12-31','CBOE');
            INSERT INTO reference_scope VALUES('NDX','2025-11-01','NASDAQ');
            INSERT INTO jobs(day,symbol,venue,asset,expected,source,state,cause) VALUES
             ('2025-11-28','VIX','CBOE','index',210,'ibkr','blocked','not_entitled'),
             ('2025-11-28','NDX','NASDAQ','index',210,'ibkr','blocked','not_entitled');
            """)
        first, second = coverage(self.base, DAY, DAY)["minutes"]["days"]
        self.assertEqual(
            (first["source"], first["bars"], first["causes"]), ("databento", 210, {})
        )
        self.assertEqual(
            (second["source"], second["causes"]), ("ibkr", {"not_entitled": 2})
        )
        self.assertEqual(retry_blocked(self.base, DAY, "not_entitled")["requeued"], 1)
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute(
                    "SELECT symbol FROM jobs WHERE due_ms IS NOT NULL"
                ).fetchone()[0],
                "NDX",
            )

    def test_calendar_repair_covers_missing_scopes_independently(self):
        self.init()
        day = date(2025, 12, 1)
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.executescript("""
              UPDATE handoff SET planned_through='2025-12-01';
              CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT);
              INSERT INTO reference_scope VALUES('VIX','2025-11-20','CBOE'),
                ('VX-20251201','2025-11-20','CFE'),('VX-20251203','2025-11-20','CFE');
              INSERT INTO jobs(day,symbol,venue,asset,expected,source,state,cause)
              VALUES('2025-12-01','VIX','CBOE','index',390,'ibkr','blocked','not_entitled');
            """)
            size = db.execute("SELECT count(*) FROM listings").fetchone()[0]
        self.assertEqual(
            retry_blocked(self.base, day, "calendar")["requeued"], size + 1
        )
        self.assertEqual(retry_blocked(self.base, day, "calendar")["requeued"], 0)
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                [
                    r[0]
                    for r in db.execute("SELECT symbol FROM jobs WHERE asset='future'")
                ],
                ["VX-20251203"],
            )
            self.assertEqual(
                db.execute("SELECT cause FROM jobs WHERE symbol='VIX'").fetchone()[0],
                "not_entitled",
            )

    def test_permission_refusal_requires_explicit_review(self):
        self.init()
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                "INSERT INTO jobs(day,symbol,venue,asset,expected,source,state,cause) VALUES('2025-12-01','SYN','ARCA','etf',390,'ibkr','blocked','not_entitled')"
            )
        self.assertEqual(retry_blocked(self.base, DAY, "not_entitled")["requeued"], 0)
        self.assertEqual(
            retry_blocked(self.base, date(2025, 12, 1), "not_entitled")["requeued"], 1
        )
        report = coverage(self.base, DAY, date(2025, 12, 1))
        self.assertEqual(report["minutes"]["days"][-1]["retry"], 1)
        self.assertEqual(report["minutes"]["oldest_pending"], "2025-12-01")

    def tape(self):
        with closing(sqlite3.connect(self.base / OPTIONS)) as db, db:
            db.executescript((ROOT / "sql/market-options.sql").read_text())
            db.execute("INSERT INTO tape_owner VALUES(1,1,'thetadata-approved')")
            db.execute(
                "INSERT INTO tape_days(day,connections,interruptions) VALUES(?,2,1)",
                (str(DAY),),
            )
            db.execute(
                "INSERT INTO tape_series(day,symbol,trades,unpaired,corrections,first_ms,last_ms) VALUES(?,'SYN',3,1,1,34200123,46800001)",
                (str(DAY),),
            )
            for n, ms in enumerate((34200123, 34200456, 46800001)):
                payload = dict(
                    root="SYN",
                    expiry=str(DAY),
                    strike_millis=125000,
                    right="C",
                    ms_of_day=ms,
                    sequence=1 + n,
                    exchange=3,
                    condition=40 if n == 1 else 18,
                    price="1.250000001",
                    size=3,
                    quote=None
                    if n == 2
                    else dict(
                        ms_of_day=ms - 1, bid="1", ask="1.3", bid_size=9, ask_size=11
                    ),
                )
                db.execute(
                    "INSERT INTO prints VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        str(DAY),
                        "SYN",
                        ms,
                        "SYN:2025-11-28:125000:C",
                        n + 1,
                        3,
                        payload["condition"],
                        time_ns(),
                        json.dumps(payload),
                    ),
                )

    def test_expired_option_tape_restores_unpaired_late_print_and_correction_without_guessing(
        self,
    ):
        self.tape()
        report = coverage(self.base, DAY, DAY)["options"][0]
        self.assertEqual(
            (report["trades"], report["interruptions"], report["unpaired"]), (3, 1, 1)
        )
        self.assertEqual(publish(self.base, self.history, "options")["rows"], 2)
        self.assertEqual(
            publish(self.base, self.history, "prints", release=True)["rows"], 3
        )
        from fertile_finance.data_layer.ingest_status import (
            _read_verified_archive_watermarks,
        )

        observed = _read_verified_archive_watermarks(
            self.root / "cache", receipts_only=True
        )
        self.assertEqual(set(observed), {"options", "tape"})
        with closing(sqlite3.connect(self.history.db)) as db:
            for product, alias in (("options", "options"), ("tape", "prints")):
                (raw,) = db.execute(
                    "SELECT receipt FROM cache WHERE series=?",
                    (self.history.series[alias].identity,),
                ).fetchone()
                self.assertEqual(
                    observed[product], json.loads(raw.split(b"\n", 1)[1])["available"]
                )
        self.history.trim(all_cold=True)
        rows = [json.loads(raw) for raw in self.history.read("prints", "SYN", DAY, DAY)]
        self.assertEqual(rows[0]["payload"]["price"], "1.250000001")
        self.assertEqual(rows[0]["payload"]["bid_size"], "9")
        self.assertTrue(rows[1]["payload"]["correction"])
        self.assertIsNone(rows[-1]["payload"]["quote_ts"])
        self.assertEqual(rows[-1]["payload"]["quote_status"], "missing")
        self.assertGreater(int(rows[-1]["exchange_ts"]), self.day.closes)
        aggregates = [
            json.loads(raw) for raw in self.history.read("options", "SYN", DAY, DAY)
        ]
        self.assertEqual(aggregates[0]["payload"]["volume"], "3")
        with ledger(self.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM prints").fetchone()[0], 0)
            self.assertEqual(
                db.execute("SELECT trades FROM tape_series").fetchone()[0], 3
            )

    def test_no_wrong_license_or_in_progress_tape_publication(self):
        self.tape()
        with ledger(self.base, OPTIONS, write=True) as db, db:
            db.execute("UPDATE tape_days SET active=1")
        self.assertEqual(publish(self.base, self.history, "prints")["partitions"], 0)
        self.settings["series"]["prints"]["license"] = "changed"
        self.config.write_text(json.dumps(self.settings))
        with self.assertRaises(ValueError):
            publish(self.base, History(self.config), "prints")
        self.assertEqual(list(self.a.iterdir()), [])

    def terminal(self, replies):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                url = urlsplit(self.path)
                requests.append((url.path, parse_qs(url.query)))
                status, data = replies.pop(0)
                body = data.encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        server = self.enterContext(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return server.server_port, requests

    def test_daily_quoted_chain_and_previous_session_interest_have_distinct_clocks(
        self,
    ):
        self.tape()
        port, requests = self.terminal(
            [
                (
                    200,
                    "symbol,expiration,strike,right\nSYN,2025-11-28,125.000,CALL\nALT,2025-12-19,17.500,P\n",
                ),
                (472, "no report"),
                (
                    200,
                    "symbol,expiration,strike,right,timestamp,open_interest\nSYN,2025-11-28,125.000,C,2025-11-28T06:30:00.012,12345\n",
                ),
            ]
        )
        result = self.cli(
            "snapshots", "--day", DAY, "--http-port", port, "--interval-ms", 250
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(
            (
                report["roots"],
                report["contracts"],
                report["open_interest_rows"],
                report["not_reported"],
            ),
            (2, 2, 1, 1),
        )
        self.assertEqual(
            requests[0],
            (
                "/v3/option/list/contracts/quote",
                {"date": ["20251128"], "format": ["csv"]},
            ),
        )
        self.assertEqual(requests[-1][0], "/v3/option/history/open_interest")
        self.assertEqual(requests[-1][1]["expiration"], ["*"])
        self.assertEqual(
            snapshot(self.base, port, DAY, limit=1, interval_ms=250, stop=Event())[
                "pending"
            ],
            0,
        )
        self.assertEqual(len(requests), 3)
        result = self.cli(
            "archive", "--config", self.config, "--series", "oi", "chain", "--release"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["released"], 3)
        report = coverage(self.base, DAY, DAY)["option_days"][0]
        self.assertEqual((report["archived_chain"], report["archived_oi"]), (2, 1))
        self.history.trim(all_cold=True)
        (chain,) = (json.loads(r) for r in self.history.read("chain", "SYN", DAY, DAY))
        (oi,) = (json.loads(r) for r in self.history.read("oi", "SYN", DAY, DAY))
        self.assertEqual(chain["contract"], "SYN:2025-11-28:125000:C")
        self.assertEqual(oi["contract"], chain["contract"])
        self.assertEqual(oi["payload"]["business_date"], "2025-11-26")
        self.assertEqual(oi["payload"]["open_interest"], "12345")
        self.assertEqual(
            int(oi["exchange_ts"]), self.day.opens - 180 * MINUTE + 12_000_000
        )
        self.assertGreater(int(oi["first_available_ts"]), self.day.closes)
        self.assertEqual(int(chain["exchange_ts"]), self.day.closes)

    def test_snapshot_failure_rolls_back_and_pacing_leaves_pending_work(self):
        self.tape()
        valid = "symbol,expiration,strike,right\nSYN,2025-12-19,100,C\n"
        port, requests = self.terminal(
            [(200, valid + "truncated\n"), (200, valid), (429, "rate limit")]
        )

        def collect():
            return snapshot(
                self.base, port, DAY, limit=3, interval_ms=250, stop=Event()
            )

        with self.assertRaises(ValueError):
            collect()
        self.assertEqual(coverage(self.base, DAY, DAY)["option_days"], [])
        pending = collect()
        self.assertEqual((pending["pending"], pending["errors"]), (1, 1))
        self.assertEqual(collect()["pending"], 1)
        self.assertEqual(len(requests), 3)
        self.assertEqual((self.base / NAME).stat().st_mode & 0o077, 0)

    def test_tape_release_can_require_a_verified_minute_archive(self):
        self.tape()
        self.assertEqual(
            publish(
                self.base, self.history, "prints", release=True, require_minutes=True
            )["released"],
            0,
        )
        result = self.cli(
            "archive",
            "--config",
            self.config,
            "--series",
            "prints",
            "options",
            "--release",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        stats = json.loads(result.stdout)
        self.assertEqual(
            (stats["released"], stats["partitions"], stats["rows"]), (1, 2, 5)
        )

    def test_handoff_read_restores_seed_and_protects_ib_split_basis_and_availability(
        self,
    ):
        from fertile_finance.data_layer.ingest_archive import read_sessions

        self.init()
        following = date(2025, 12, 1)
        ib_first = time_ns()
        values = {
            str(i): dict(open="1.1", high="1.9", low="1.0", close="1.7", volume="200")
            for i in range(571, 961)
        }
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,bars,updated_ns)
                        VALUES(?,'TEST.B','NYSE','stock','ibkr',390,390,'complete',?,?)""",
                (str(following), json.dumps(values).encode(), ib_first),
            )
        with self.assertRaisesRegex(ValueError, "price basis"):
            publish(self.base, self.history, "broker")
        self.settings["series"]["broker"]["basis"] = "split_adjusted"
        self.config.write_text(json.dumps(self.settings))
        history = History(self.config)
        self.assertEqual(
            publish(self.base, history, "seed", release=True)["released"], 1
        )
        history.trim(all_cold=True)

        def read(**kwargs):
            return list(
                read_sessions(
                    self.base,
                    history,
                    "TEST.B.NYSE",
                    DAY,
                    following,
                    seed="seed",
                    broker="broker",
                    **kwargs,
                )
            )

        with self.assertRaisesRegex(ValueError, "strategy time"):
            read(as_of=ib_first - 1)
        before = read()
        self.assertEqual(
            [(p.series.source, p.series.basis, len(rows)) for p, rows in before],
            [("databento", "raw_unadjusted", 210), ("ibkr", "split_adjusted", 390)],
        )
        self.assertEqual(
            json.loads(before[1][1][0])["first_available_ts"], str(ib_first)
        )
        self.assertEqual(
            publish(self.base, history, "broker", release=True)["released"], 1
        )
        history.trim(all_cold=True)
        self.assertEqual(read(), before)
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute("UPDATE jobs SET archive='incorrect' WHERE source='ibkr'")
        with self.assertRaisesRegex(ValueError, "receipt"):
            read()

    def test_one_disputed_print_only_holds_the_affected_underlying(self):
        self.tape()
        with ledger(self.base, OPTIONS, write=True) as db, db:
            db.execute("""INSERT INTO prints SELECT day,'ALT',ms,REPLACE(contract,'SYN','ALT'),seq,exchange,condition,
                           received_ns,REPLACE(payload,'SYN','ALT') FROM prints WHERE symbol='SYN'""")
            db.execute("""INSERT INTO tape_series SELECT day,'ALT',trades,unpaired,corrections,first_ms,last_ms,NULL,NULL
                         FROM tape_series WHERE symbol='SYN'""")
            db.execute("""INSERT INTO print_conflicts SELECT day,symbol,contract,received_ns,payload
                           FROM prints WHERE symbol='SYN' LIMIT 1""")
            db.execute("UPDATE tape_days SET conflicts=1")
        report = publish(self.base, self.history, "prints", release=True)
        self.assertEqual((report["released"], report["rows"]), (1, 3))
        with ledger(self.base, OPTIONS) as db:
            self.assertEqual(
                [
                    tuple(r)
                    for r in db.execute(
                        "SELECT symbol,count(*) FROM prints GROUP BY symbol"
                    )
                ],
                [("SYN", 3)],
            )
        self.assertEqual(coverage(self.base, DAY, DAY)["options"][0]["conflicts"], 1)
        from fertile_finance.data_layer.ingest_status import summarize_source_watermarks

        with ledger(self.base, OPTIONS, write=True) as db, db:
            db.execute("UPDATE tape_days SET interruptions=0")
        summary = summarize_source_watermarks("tape", self.base)
        assert summary is not None
        self.assertEqual(summary["sample_gap_symbols"], ["SYN"])

    def test_status_distinguishes_not_yet_closed_from_real_gaps(self):
        self.init(self.private("short.csv", HEADER + self.lines[0]))
        with patch(
            "fertile_finance.data_layer.ingest_status.time_ns",
            return_value=self.day.opens + 3 * MINUTE + 3_000_000_000,
        ):
            result = coverage(self.base, DAY, DAY, symbol="TEST.B")["minutes"]
            day = result["days"][0]
            self.assertEqual(
                (day["missing_minutes"], day["missing_closed_minutes"]), (209, 2)
            )
            self.assertEqual(result["listing"][0]["state"], "sparse")
            self.assertEqual(len(result["digest"]), 64)
            self.assertNotIn("bars", result["listing"][0])

    def test_no_observed_option_minutes_does_not_withhold_raw_backup(self):
        self.tape()
        with ledger(self.base, OPTIONS, write=True) as db, db:
            db.execute(
                "UPDATE prints SET condition=40,payload=json_set(payload,'$.condition',40)"
            )
            db.execute("UPDATE tape_series SET corrections=trades")
        report = self.cli(
            "archive",
            "--config",
            self.config,
            "--series",
            "options",
            "prints",
            "--release",
        )
        self.assertEqual(report.returncode, 2, report.stderr)
        self.assertEqual(
            json.loads(report.stdout), dict(partitions=1, errors=1, released=0, rows=3)
        )
        self.history.trim(all_cold=True)
        self.assertEqual(len(list(self.history.read("prints", "SYN", DAY, DAY))), 3)
        with ledger(self.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 3)
        self.assertEqual(
            publish(
                self.base, self.history, "prints", release=True, require_minutes=True
            )["partitions"],
            0,
        )

    def test_no_early_visibility_or_ticker_reuse_across_provider_handoff(self):
        from fertile_finance.data_layer.ingest_archive import read_sessions

        before = time_ns() - 60_000_000_000
        available = time_ns() - 5_000_000_000
        with patch(
            "fertile_finance.data_layer.ingest_minutes.time_ns",
            side_effect=[before, available],
        ):
            self.init()
        self.settings["series"]["broker"]["basis"] = "split_adjusted"
        self.config.write_text(json.dumps(self.settings))
        history = History(self.config)

        def approved(end=DAY, **kwargs):
            return list(
                read_sessions(
                    self.base,
                    history,
                    "TEST.B.NYSE",
                    DAY,
                    end,
                    seed="seed",
                    broker="broker",
                    **kwargs,
                )
            )

        with self.assertRaisesRegex(ValueError, "strategy time"):
            approved(as_of=available - 1)
        self.assertEqual(
            int(json.loads(approved(as_of=available)[0][1][0])["first_available_ts"]),
            available,
        )
        self.assertEqual(
            publish(self.base, history, "seed", release=True)["released"], 1
        )
        with self.assertRaisesRegex(ValueError, "not available"):
            list(history.read("seed", "TEST.B.NYSE", DAY, DAY, as_of=available - 1))
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,updated_ns)
                      VALUES('2025-12-01','TEST.B','NYSE','stock',501,'ibkr',390,390,'complete',?)""",
                (available,),
            )
        with self.assertRaisesRegex(ValueError, "identity changed"):
            approved(end=date(2025, 12, 1))

    def test_fixed_prices_and_strikes_do_not_round_with_the_callers_decimal_context(
        self,
    ):
        from decimal import localcontext
        from fertile_finance.data_layer.ingest_minutes import _price
        from fertile_finance.data_layer.ingest_snapshots import _identity

        with localcontext() as context:
            context.prec = 3
            self.assertEqual(_price("1234567891", True), "1.234567891")
            record = {
                "symbol": "SYN",
                "expiration": "2025-12-19",
                "strike": "122.375",
                "right": "CALL",
            }
            self.assertEqual(_identity(record)[1], "SYN:2025-12-19:122375:C")
            with self.assertRaisesRegex(ValueError, "listed option"):
                _identity(dict(record, strike="122.375001"))

    def test_seed_reports_missing_whole_sessions_until_the_handoff(self):
        initialize(
            self.base,
            self.members,
            self.digest,
            date(2025, 12, 2),
            "ibkr-approved",
            files=[self.file],
            seed_license="databento-approved",
            price_format="decimal",
        )
        stats = coverage(self.base, DAY, date(2025, 12, 2))["minutes"]["seed"]
        self.assertEqual((stats["first_day"], stats["last_day"]), (str(DAY), str(DAY)))
        self.assertEqual(stats["absent_sessions"], ["2025-12-01", "2025-12-02"])
