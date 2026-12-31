"""Isolated synthetic options. No vendor samples, credentials or broker connection."""

from contextlib import closing, contextmanager
import csv
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal as D
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import time_ns
import unittest

from fertile_finance.data_layer.ingest_minutes import OPTIONS, radar_root
from fertile_finance.data_layer.option_history.analysis import assess
from fertile_finance.data_layer.option_history.collect import (
    attempt,
    import_rows,
    next_job,
    plan,
    read_live,
    since_listing,
)
from fertile_finance.data_layer.option_history.exposure import flip
from fertile_finance.data_layer.option_history.project import publish
from fertile_finance.data_layer.option_history.runner import status
from fertile_finance.data_layer.option_history.rows import classify
from fertile_finance.data_layer.option_history.store import (
    Settings,
    midnight,
    research,
    prior,
    last_trade,
)
from fertile_finance.data_layer.option_history.terminal import Terminal, request

ROOT = Path(__file__).resolve().parents[1]
D0 = date(2025, 11, 28)
DAY = str(D0)
DAY_1 = str(prior(D0))
EXP = "2025-12-19"
SYN = "TEST"
STAMP = midnight(D0) + 20 * 3600 * 10**9
CONTRACT = dict(symbol=SYN, expiration=EXP, strike="101.500", right="call")
OPEN = 34200000


def trade(seq=-15, dt=22, /, **changes):
    row = dict(
        **CONTRACT,
        trade_timestamp=f"{DAY}T09:30:00.{dt:03d}",
        price="1.000007",
        size="900",
        exchange="4",
        sequence=str(seq),
        condition="18",
        quote_timestamp=f"{DAY}T09:30:00.015",
        bid="1.000001",
        ask="1.000009",
        bid_size="6",
        ask_size="3",
        bid_condition="50",
        ask_condition="50",
        bid_exchange="5",
        ask_exchange="4",
    )
    row.update(changes)
    return row


def oi(n, d=DAY, **changes):
    v = dict(**CONTRACT, open_interest=str(n), timestamp=d + "T06:30:00.000")
    v.update(changes)
    return v


def greek(**changes):
    v = dict(
        **CONTRACT,
        timestamp=DAY + "T16:00:00.000",
        underlying_timestamp=DAY + "T15:59:58.000",
        underlying_price="100",
        gamma="0.02",
        implied_vol="0.25",
        volume="117",
        theta="-0.07",
    )
    v.update(changes)
    return v


def seed_tape(base, seq=-15, minute=570):
    with closing(sqlite3.connect(base / OPTIONS)) as tape, tape:
        tape.executescript((ROOT / "sql/market-options.sql").read_text())
        m = minute * 60000
        tape.execute("INSERT OR IGNORE INTO tape_owner VALUES(1,1,'synthetic')")
        tape.execute(
            "INSERT OR IGNORE INTO tape_days(day,interruptions) VALUES(?,1)", (DAY,)
        )
        tape.execute(
            "INSERT OR REPLACE INTO tape_series(day,symbol,trades,unpaired,corrections,first_ms,last_ms) VALUES(?,?,1,0,0,?,?)",
            (DAY, SYN, m, m),
        )
        data = dict(
            root=SYN,
            expiry=EXP,
            strike_millis=101500,
            right="C",
            price="1.000007",
            ms_of_day=m + 22,
            sequence=seq,
            exchange=4,
            condition=18,
            size=900,
            trade_order=11,
            stream_start_ns=STAMP - 1,
            quote=dict(
                ms_of_day=m + 22,
                bid="1.000001",
                ask="1.000009",
                bid_size=6,
                ask_size=3,
                quote_order=10,
            ),
        )
        tape.execute(
            "INSERT INTO prints VALUES(?,?,?,?,?,?,?,?,?)",
            (
                DAY,
                SYN,
                m + 22,
                f"{SYN}:{EXP}:101500:C",
                seq,
                4,
                18,
                STAMP,
                json.dumps(data),
            ),
        )
        tape.execute(
            "INSERT INTO tape_minutes VALUES(?,?,?,1) ON CONFLICT(day,root,minute) DO UPDATE SET revision=revision+1",
            (DAY, SYN, minute),
        )


class Case(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.base = radar_root(self.home, create=True)
        self.cfg = Settings("synthetic", (SYN,), slice_minutes=60, premium="100000")
        self.db = self.enterContext(research(self.base, self.cfg, write=True))

    def load(self, kind, *rows, d=DAY):
        with self.db:
            return import_rows(
                self.db, self.cfg, (d, SYN, kind, 0, 86400000), rows, STAMP
            )

    def result(self):
        publish(self.db, self.cfg)
        return json.loads(
            self.db.execute("SELECT body FROM reports WHERE day=?", (DAY,)).fetchone()[
                0
            ]
        )

    def cells(self):
        return [
            json.loads(r[0])
            for r in self.db.execute(
                "SELECT body FROM cells WHERE day=? ORDER BY strike,right", (DAY,)
            )
        ]

    def test_unreported_vs_zero_oi_prelaunch_and_repriced_gamma(self):
        self.load("oi", oi(120), oi(0, right="put"), oi(70, strike="103"))

        def closing_mark(**values):
            return greek(underlying_timestamp=DAY + "T12:59:58.000", **values)

        self.load(
            "eod", closing_mark(), closing_mark(strike="103"), closing_mark(right="put")
        )
        self.assertEqual(self.result()["eligible"], 3)
        self.assertIsNone(self.cells()[0]["change"])
        self.load(
            "oi",
            oi(100, DAY_1),
            oi(20, DAY_1, right="put"),
            oi(3, DAY_1, strike="102"),
            d=DAY_1,
        )
        report = self.result()
        self.assertEqual(report["business_date"], "2025-11-26")
        a, b, c, d = self.cells()
        self.assertEqual((a["gex"], a["change"], b["change"]), ("24000", "20", "-20"))
        self.assertEqual(
            (a["tape_volume"], a["volume"], a["eod_volume"]), (None, None, "117")
        )
        self.assertIsNone(c["oi"])
        self.assertIsNone(d["change"])
        self.assertEqual(report["modelled"], 2)
        self.assertEqual(len(report["curve"]), 21)
        self.assertNotEqual(report["curve"][0]["net"], report["curve"][10]["net"])

    def test_trade_identity_includes_condition_and_volume_stays_on_tape(self):
        block = trade(expiration=DAY)
        self.load("ordered", block, block, dict(block, condition="95"))
        self.assertEqual(self.result()["trades"], 2)
        before = self.cells()[0]
        self.assertEqual((before["volume"], before["eod_volume"]), ("1800", None))
        self.load("eod", greek(expiration=DAY))
        self.assertEqual(self.result()["trades"], 2)
        after = self.cells()[0]
        self.assertEqual(
            (after["volume"], after["tape_volume"], after["eod_volume"]),
            ("1800", "1800", "117"),
        )

    def test_real_time_evidence_and_time_based_recovery(self):
        seed_tape(self.base)
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN), 1)
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN), 0)
        self.load("ordered", trade(), trade(-14, 23, size="300"))
        self.load(
            "strict", trade(bid="1.000007", ask="1.000009"), trade(-14, 23, size="300")
        )
        self.load(
            "inclusive",
            trade(quote_timestamp=DAY + "T09:30:00.022"),
            trade(-14, 23, size="300"),
        )
        report = self.result()
        self.assertEqual(
            (
                report["trades"],
                report["live"],
                report["recovered"],
                report["unstable"],
                report["signed"],
            ),
            (2, 1, 1, 1, 1),
        )
        self.assertEqual((report["interruptions"], report["same_ms"]), (1, 1))
        a, b, *_ = report["comparisons"]
        self.assertEqual(
            (a["coverage"], a["agreement"], b["agreement"], b["weighted"]),
            ("0.5", "1", "0", "0"),
        )
        self.assertEqual(b["quote_rate"], "0")
        weighted = report["comparisons"][-1]
        self.assertEqual(
            (weighted["agreement"], weighted["weighted"], weighted["max_weight"]),
            ("0.5", "0.25", "0.75"),
        )
        card = self.cells()[0]
        self.assertEqual(
            (card["premium"], card["volume"], card["dealer"], card["unknown"]),
            ("120000.84", "1200", "-150", "900"),
        )
        self.assertEqual(card["buy"], "30000.21")
        samples = self.db.execute("SELECT * FROM pairs WHERE seq=-15").fetchone()
        info, quality = assess(samples, 100, None)
        self.assertEqual(
            (info["quote_order"], info["trade_order"], quality),
            ("10", "11", "unstable"),
        )
        seed_tape(self.base, seq=-14)
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN), 1)
        self.assertEqual(self.result()["live"], 2)
        seed_tape(self.base, seq=-16, minute=571)
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN), 1)
        self.assertEqual(self.result()["trades"], 4)

    def test_no_fake_positions_and_early_close(self):
        self.assertEqual(
            request((DAY, SYN, "eod", 0, 86400000), D0)[1],
            dict(
                symbol=SYN, expiration="*", start_date="20251128", end_date="20251128"
            ),
        )
        self.assertEqual(last_trade("VIXW", date(2025, 12, 3)), date(2025, 12, 2))
        self.assertEqual(last_trade("SPXW", D0), D0)
        self.assertEqual(
            flip(D0, "VIX", {"spot": "50"}, [("2026-01-01", 20, 1, "0.2")]), []
        )
        self.assertEqual(self.cfg.bounds(D0, SYN), (34200000, 46800001))
        day_ns = midnight(D0) + 10 * 3600 * 10**9
        cfg = replace(self.cfg, minutes=True, all_roots=True)
        self.assertGreater(plan(self.db, cfg, D0, D0, day_ns), 0)
        self.assertEqual(plan(self.db, cfg, D0, D0, day_ns), 0)
        job = next_job(self.db, day_ns, 0)
        assert job is not None
        self.assertEqual(job[2], "oi")
        rows = self.db.execute(
            "SELECT day,root,kind,lo,hi FROM work WHERE kind='ordered' ORDER BY lo"
        ).fetchall()
        self.assertEqual(len(rows), 4)
        self.assertNotIn("exclusive", request(rows[0], D0)[1])
        self.assertEqual(request(rows[-1], D0)[1]["end_time"], "13:00:00.000")
        next_job(self.db, day_ns + 86400 * 10**9, 0)
        self.assertEqual(
            self.db.execute(
                "SELECT count(*) FROM work WHERE state='expired'"
            ).fetchone()[0],
            4,
        )
        now = D0 + timedelta(days=1)
        for kind, flag in (("strict", "true"), ("inclusive", "false")):
            self.assertEqual(
                request((DAY, SYN, kind, OPEN, OPEN + 60000), now)[1]["exclusive"], flag
            )
            with self.assertRaises(ValueError):
                request((DAY, SYN, kind, OPEN, OPEN + 60000), D0)

    def test_missing_stale_multi_leg_conditions_revisions_and_conflicts(self):
        self.load(
            "strict",
            trade(),
            trade(-13, condition="40"),
            trade(-12, condition="134"),
            trade(-10, quote_timestamp=""),
        )
        self.load(
            "inclusive",
            trade(size="99"),
            trade(-12, condition="134"),
            trade(-10, quote_timestamp=""),
        )
        r = self.result()
        self.assertEqual(
            (r["trades"], r["corrections"], r["conflicts"], r["missing"], r["signed"]),
            (2, 1, 1, 1, 0),
        )
        self.assertIsNone(self.cells()[0]["dealer"])
        self.assertIsNone(r["comparisons"][0]["agreement"])
        self.assertEqual(r["comparisons"][-1]["conflicts"], 1)
        book = {"bid": "1", "ask": "2", "bid_size": "5", "ask_size": "6", "quote_ms": 0}
        for cond, m, p, reason in [
            (18, 1501, "2", "stale"),
            (134, 11, "1", "condition"),
            (146, 11, "2", "contradiction"),
            (18, 1, "1.5", "mid"),
            (18, 1, "3", "outside"),
        ]:
            self.assertEqual(classify(D(p), book, cond, m)[0], reason)
        self.assertEqual(classify(D("1"), {**book, "ask_size": "0"}, 18, 0)[0], "thin")

    def test_multi_exchange_sweep_and_missing_multiplier(self):
        self.load(
            "ordered",
            trade(),
            trade(1, 200, exchange="5", size="150"),
            trade(3, 500, exchange="8", size="2000"),
        )
        self.assertEqual(self.result()["unusual"], 2)
        self.assertEqual(
            self.db.execute("SELECT cluster FROM pairs WHERE seq=1").fetchone()[0],
            "105000.735",
        )
        self.assertIsNone(self.cfg.multiplier("TEST1"))
        self.assertEqual(self.cells()[0]["volume"], "3050")
        evidence = status(self.db, D0, D0, SYN)["comparison"]
        assert isinstance(evidence, dict)
        self.assertEqual(evidence["trades"], 3)

    def test_atomic_failure_no_future_quote_and_input_scale(self):
        with self.assertRaises(ValueError):
            self.load(
                "strict", trade(), trade(-6, quote_timestamp=DAY + "T09:30:00.022")
            )
        self.assertEqual(self.db.execute("SELECT count(*) FROM pairs").fetchone()[0], 0)
        for changes in [
            dict(price="Inf"),
            dict(symbol="OTHER"),
            dict(expiration=DAY_1),
            dict(strike="0.000001"),
            dict(quote_timestamp=DAY + "T09:30:00.999"),
        ]:
            with self.assertRaises(ValueError):
                self.load("inclusive", trade(**changes))
        self.assertEqual(self.load("strict", trade(), trade()), 1)
        with self.assertRaises(ValueError):
            self.load("inclusive", trade(), trade(price="3"))
        self.assertIsNone(self.db.execute("SELECT inclusive FROM pairs").fetchone()[0])

    def test_license_isolation_private_settings_and_single_writer(self):
        path = self.home / "config.json"
        settings = dict(
            focus=["TEST"],
            slice_minutes=60,
            license="synthetic",
            record_local=True,
            derive_non_display=True,
            display_live=True,
        )
        path.write_text(json.dumps(settings))
        path.chmod(0o600)
        self.assertEqual(Settings.load(path), self.cfg)
        for patch in (
            dict(display_live=False),
            dict(http_port=True),
            dict(focus=["U09"]),
            dict(http_host="not-local"),
            dict(ohlc=True),
            dict(ohlc="all"),
            dict(trade_quotes=0),
            dict(intraday_ohlc=[SYN]),
            dict(ohlc="focus", intraday_ohlc=["OTHER"]),
            dict(ohlc="focus", intraday_ohlc=[SYN, SYN]),
        ):
            path.write_text(json.dumps({**settings, **patch}))
            with self.assertRaises((TypeError, ValueError)):
                Settings.load(path)
        path.chmod(0o644)
        with self.assertRaises(ValueError):
            Settings.load(path)
        with (
            self.assertRaises(BlockingIOError),
            research(self.base, self.cfg, write=True),
        ):
            pass
        with (
            self.assertRaises(ValueError),
            research(self.base, replace(self.cfg, license="other"), write=False),
        ):
            pass

    def test_minute_ohlc_scope_and_daily_directory(self):
        from fertile_finance.data_layer.option_history.store import apply_scope

        cfg = replace(
            self.cfg,
            daily_greeks=False,
            trade_quotes=False,
            ohlc="all",
            all_roots=True,
            intraday_ohlc=(SYN,),
        )
        apply_scope(self.db, cfg)
        plan(self.db, cfg, D0, D0, STAMP, daily_only=True)
        import_rows(
            self.db,
            cfg,
            (DAY, "*", "quotes", 0, 86400000),
            [{"symbol": "ANOTHER"}],
            STAMP,
        )
        self.assertEqual(
            self.db.execute(
                "SELECT count(*) FROM work WHERE kind LIKE 'ohlc%'"
            ).fetchone()[0],
            0,
        )
        plan(self.db, cfg, D0, D0, STAMP)
        import_rows(
            self.db, cfg, (DAY, "*", "trades", 0, 86400000), [{"symbol": "MORE"}], STAMP
        )
        self.assertEqual(
            {row[0] for row in self.db.execute("SELECT DISTINCT kind FROM work")},
            {"trades", "quotes", "oi", "ohlc"},
        )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM work WHERE kind='ohlc'").fetchone()[
                0
            ],
            3,
        )
        apply_scope(self.db, self.cfg)
        self.assertEqual(
            self.db.execute(
                "SELECT count(*) FROM work WHERE kind='ohlc' AND state='paused'"
            ).fetchone()[0],
            3,
        )
        apply_scope(self.db, replace(cfg, ohlc="focus"))
        self.assertEqual(
            [
                row[0]
                for row in self.db.execute(
                    "SELECT root FROM work WHERE kind='ohlc' AND state='waiting'"
                )
            ],
            [SYN],
        )

    def test_omitted_live_print_has_one_idempotent_settlement_recheck(self):
        from fertile_finance.data_layer.ingest_snapshots import RequestError
        from fertile_finance.data_layer.option_history.runner import heartbeat

        cfg = replace(
            self.cfg,
            intraday_ohlc=(SYN,),
            trade_quotes=False,
            ohlc="focus",
            daily_greeks=False,
        )
        db = self.db
        first = midnight(D0) + (OPEN + 63000) * 10**6
        plan(db, cfg, D0, D0, first)
        base = self.base

        class Source:
            def __init__(self):
                self.base = base

            @contextmanager
            def rows(self, *_):
                if fail:
                    raise RequestError(fail)
                yield data, acquired

        fail = 570
        acquired = first
        self.assertEqual(
            attempt(db, cfg, Source(), next_job(db, first, 0), D0), "oversized"
        )
        second = first + 60 * 10**9
        job = next_job(db, second, 0)
        assert job is not None
        self.assertEqual(job[2], "ohlc_live")
        row = dict(
            **CONTRACT,
            timestamp=DAY + "T09:31:00.000",
            open="1",
            high="2",
            low="1",
            close="2",
            volume="2",
            count="1",
        )
        fail = 0
        acquired = second
        data = [row]
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "ok")
        db.execute("UPDATE work SET state='done' WHERE kind='oi'")
        db.commit()
        job = next_job(db, STAMP, 0)
        heartbeat(db, cfg, STAMP)
        self.assertEqual(
            db.execute("SELECT blocked FROM option_health").fetchone()[0], 0
        )
        acquired = STAMP
        data = [dict(row, timestamp=DAY + "T09:32:00.000")]
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "ok")
        self.assertIsNone(next_job(db, STAMP, 0))
        self.assertEqual(next_job(db, STAMP + 60 * 10**9, 0), job)
        acquired += 60 * 10**9
        data.append(row)
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "ok")
        self.assertEqual(
            db.execute(
                "SELECT count(*) FROM option_bars WHERE provisional=0"
            ).fetchone()[0],
            2,
        )
        self.assertIsNone(next_job(db, acquired, 0))
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "ok")
        data.append(row)
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "invalid")

    def test_busy_live_lane_rotates_roots_and_reserves_history(self):
        roots = tuple(f"R{x:03d}" for x in range(10))
        cfg = replace(
            self.cfg,
            focus=roots,
            intraday_ohlc=roots,
            trade_quotes=False,
            ohlc="focus",
            daily_greeks=False,
            interval_ms=12000,
        )
        first = midnight(D0) + (OPEN + 63000) * 10**6
        plan(self.db, cfg, D0, D0, first)
        seen = set()
        for turn in range(20):
            job = next_job(self.db, first + turn * 12 * 10**9, turn)
            assert job is not None
            self.assertEqual(job[2], "oi" if turn % 5 >= 3 else "ohlc_live")
            if job[2] == "ohlc_live":
                seen.add(job[1])
            self.db.execute(
                """UPDATE work SET state=CASE WHEN root='R000' AND kind='ohlc_live' THEN 'blocked' ELSE 'done' END,
                      attempts=attempts+1 WHERE day=? AND root=? AND kind=? AND lo=? AND hi=?""",
                job,
            )
        self.assertEqual(seen, set(roots))

    def test_closed_minute_priority_lag_and_settlement(self):
        cfg = replace(
            self.cfg,
            daily_greeks=False,
            trade_quotes=False,
            ohlc="focus",
            intraday_ohlc=(SYN,),
        )
        db = self.db
        first = midnight(D0) + (OPEN + 63000) * 10**6
        plan(db, cfg, D0, D0, first)
        self.assertEqual(plan(db, cfg, D0, D0, first), 0)
        self.assertEqual(
            db.execute("SELECT count(*) FROM work WHERE kind='ohlc_live'").fetchone()[
                0
            ],
            210,
        )
        before = next_job(db, first - 1, 0)
        assert before is not None
        self.assertEqual(before[2], "oi")
        job = next_job(db, first, 0)
        deep = next_job(db, first, 4)
        assert deep is not None
        self.assertEqual(deep[2], "oi")
        self.assertEqual(job, (DAY, SYN, "ohlc_live", OPEN, OPEN + 60000))
        path, params = request(job, D0)
        self.assertEqual(path, "history/ohlc")
        self.assertEqual(
            params,
            dict(
                symbol=SYN,
                date="20251128",
                expiration="*",
                start_time="09:30:00.000",
                end_time="09:30:59.999",
                interval="1m",
            ),
        )
        row = dict(
            **CONTRACT,
            timestamp=DAY + "T09:30:00.000",
            open="1.123456789",
            high="2.0",
            low="1",
            close="1.5",
            volume="9",
            count="2",
        )
        self.assertRaises(
            ValueError, import_rows, db, cfg, job, [row], first - 4 * 10**9
        )
        base = self.base

        class Source:
            def __init__(self):
                self.base = base

            @contextmanager
            def rows(self, *_):
                yield records, acquired

        acquired = first
        for bad in (
            row,
            dict(row, low="1.2"),
            dict(row, count="10"),
            dict(row, volume="10000000000001"),
            dict(row, timestamp=DAY + "T09:30:01.000"),
            dict(row, symbol="OTHER"),
        ):
            records = [row, bad]
            self.assertEqual(attempt(db, cfg, Source(), job, D0), "invalid")
            self.assertEqual(
                db.execute("SELECT count(*) FROM option_bars").fetchone()[0], 0
            )
        records = [
            row,
            dict(row, right="put"),
            dict(row, strike="102", volume="0", count="0"),
        ]
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "ok")
        self.assertEqual(
            db.execute(
                "SELECT count(*) FROM option_bars WHERE provisional=1"
            ).fetchone()[0],
            3,
        )
        self.assertIsNone(
            db.execute("SELECT open FROM option_bars WHERE volume=0").fetchone()[0]
        )
        self.assertEqual(db.execute("SELECT count(*) FROM dirty").fetchone()[0], 0)
        acquired = STAMP
        job = next_job(db, STAMP, 0)
        assert job is not None
        self.assertEqual(job[2], "oi")
        self.assertEqual(
            db.execute("SELECT count(*) FROM work WHERE state='expired'").fetchone()[0],
            209,
        )
        db.execute("UPDATE work SET state='done' WHERE kind='oi'")
        db.commit()
        job = next_job(db, STAMP, 0)
        self.assertEqual(job, (DAY, SYN, "ohlc", OPEN, 780 * 60000))
        records[0] = dict(row, close="1.1")
        self.assertEqual(attempt(db, cfg, Source(), job, D0), "ok")
        self.assertEqual(
            [
                tuple(x)
                for x in db.execute(
                    "SELECT right,minute,open,close,available_ns,provisional FROM option_bars WHERE volume>0 ORDER BY right"
                )
            ],
            [
                ("C", 570, "1.123456789", "1.1", STAMP, 0),
                ("P", 570, "1.123456789", "1.5", first, 0),
            ],
        )
        self.assertIsNone(next_job(db, STAMP, 0))

    def test_listing_days_and_previous_week_reconstruction(self):
        class Stub:
            @contextmanager
            def rows(self, endpoint, params):
                if endpoint == "list/expirations":
                    yield [CONTRACT, {**CONTRACT, "expiration": DAY_1}], STAMP
                else:
                    yield [{"date": DAY}, {"date": DAY_1}], STAMP

        self.assertEqual(since_listing(self.db, self.cfg, Stub(), D0, STAMP), 2)
        self.assertEqual(
            self.db.execute("SELECT COUNT(DISTINCT day) FROM work").fetchone()[0], 2
        )

    def test_http_csv_retry_no_partial_rows_and_resume(self):
        from history_health import supervisor

        supervisor(self)
        out = StringIO()
        writer = csv.DictWriter(out, fieldnames=trade().keys())
        writer.writeheader()
        writer.writerow(trade())
        data = out.getvalue().encode()
        calls = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                calls.append(self.path)
                self.send_response(200)
                self.send_header(
                    "Content-Length", str(len(data) + (7 if len(calls) == 1 else 0))
                )
                self.end_headers()
                self.wfile.write(data)

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            t = Thread(target=server.serve_forever, daemon=True)
            t.start()
            try:
                cfg = replace(self.cfg, http_port=server.server_port, interval_ms=250)
                terminal = Terminal(self.base, cfg, Event())
                job = (DAY, SYN, "strict", OPEN, OPEN + 60000)
                with self.db:
                    self.db.execute(
                        "INSERT INTO work(day,root,kind,lo,hi) VALUES(?,?,?,?,?)", job
                    )
                self.assertEqual(
                    attempt(self.db, cfg, terminal, job, date.today()), "invalid"
                )
                self.assertEqual(
                    self.db.execute("SELECT count(*) FROM pairs").fetchone()[0], 0
                )
                self.assertIsNone(next_job(self.db, time_ns(), 0))
                self.assertEqual(
                    attempt(self.db, cfg, terminal, job, date.today()), "ok"
                )
                self.assertIn("exclusive=true", calls[0])
                self.assertIsNone(next_job(self.db, time_ns(), 0))
                self.assertEqual(self.result()["trades"], 1)
            finally:
                server.shutdown()
                t.join()

    def test_zero_day_term_cache_and_spot_grid(self):
        close = self.cfg.bounds(D0, SYN)[1] - 1

        def scenario(left, legs):
            return flip(
                D0,
                SYN,
                {"spot": "100", "source": "minute", "ms": close - left * 60000},
                legs,
            )

        def center(rows):
            return D(next(row["net"] for row in rows if row["spot"] == "100"))

        atm = [(DAY, 100000, 100, "0.25")]
        self.assertFalse(scenario(0, atm))
        self.assertGreater(center(scenario(1, atm)), 7 * center(scenario(60, atm)))
        legs = [*atm, (DAY, 100500, -200, "0.25"), (DAY, 101000, 100, "0.25")]
        curve = scenario(1, legs)
        self.assertIn("100.5", [p["spot"] for p in curve])
        self.assertLess(D(next(p["net"] for p in curve if p["spot"] == "100.5")), 0)
        self.assertEqual(curve, scenario(1, legs))
        self.assertEqual(2 * center(scenario(1, atm)), center(scenario(1, atm + atm)))

    def test_exchange_conditions_are_preserved_without_inferred_sides(self):
        self.load("ordered", trade(bid_condition="17"), trade(3, ask_condition="999"))
        report = self.result()
        self.assertEqual(
            (report["trades"], report["signed"], report["missing"]), (2, 0, 2)
        )
        self.assertEqual(self.cells()[0]["unknown"], "1800")
        self.assertIsNone(self.cells()[0]["dealer"])
        self.assertEqual(
            {
                json.loads(r[0])["side"]
                for r in self.db.execute("SELECT ordered FROM pairs")
            },
            {"nonfirm"},
        )

    def test_conflict_and_bad_print_do_not_contaminate_direction(self):
        seed_tape(self.base)
        seed_tape(self.base, -13)
        with closing(sqlite3.connect(self.base / OPTIONS)) as tape, tape:
            tape.execute("UPDATE prints SET payload='{}' WHERE seq=-13")
            tape.execute("""INSERT INTO print_conflicts SELECT day,symbol,contract,received_ns,
              json_set(payload,'$.size',123) FROM prints WHERE seq=-15""")
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN), 1)
        r = self.result()
        self.assertEqual(
            (
                r["rejected"],
                r["source_conflicts"],
                r["conflicts"],
                r["trades"],
                r["live"],
            ),
            (1, 1, 1, 0, 0),
        )
        self.assertEqual(self.cells(), [])
        self.assertEqual(
            read_live(self.db, self.cfg, self.base, D0, SYN, force=True), 0
        )
        self.assertEqual(self.result()["conflicts"], 1)

    def test_cross_minute_sweep_is_counted_once_when_rebuilding(self):
        def row(seq, stamp, venue):
            return trade(
                seq,
                price="2",
                bid="1",
                ask="2",
                size="300",
                exchange=str(venue),
                trade_timestamp=DAY + "T09:" + stamp,
                quote_timestamp=DAY + "T09:" + stamp,
            )

        self.load("ordered", row(1, "30:59.800", 2), row(2, "30:59.900", 3))
        with self.db:
            import_rows(
                self.db,
                self.cfg,
                (DAY, SYN, "ordered", OPEN + 60000, OPEN + 120000),
                [row(3, "31:00.100", 4)],
                STAMP,
            )
        r = self.result()
        self.assertEqual((r["unusual"], r["trades"]), (1, 3))
        self.assertEqual(
            [
                row[0]
                for row in self.db.execute("SELECT seq FROM pairs WHERE unusual=1")
            ],
            [2],
        )
        self.assertEqual(self.cells()[0]["premium"], "180000")

    def test_schedule_weekend_fairness_and_empty_live_supplement(self):
        from fertile_finance.data_layer.option_history.runner import schedule

        saturday = STAMP + 10 * 3600 * 10**9
        self.assertEqual(
            schedule(self.db, self.cfg, D0 + timedelta(days=1), saturday),
            [date.fromisoformat(DAY_1), D0],
        )
        job = next_job(self.db, saturday, 0)
        assert job is not None
        self.assertEqual(job[0], DAY)
        job = next_job(self.db, saturday, 4)
        assert job is not None
        self.assertEqual(job[0], DAY_1)
        self.assertEqual(
            self.db.execute(
                "SELECT count(*) FROM work WHERE kind='ordered'"
            ).fetchone()[0],
            0,
        )
        seed_tape(self.base)
        read_live(self.db, self.cfg, self.base, D0, SYN)

        class Empty:
            base = self.base

            @contextmanager
            def rows(self, *_):
                yield (), STAMP

        plan(self.db, self.cfg, D0, D0, STAMP)
        job = (DAY, SYN, "ordered", OPEN, OPEN + 3600000)
        self.assertEqual(attempt(self.db, self.cfg, Empty(), job, D0), "unreported")
        self.assertEqual(
            self.db.execute(
                "SELECT state FROM work WHERE kind='ordered' AND lo=?", (OPEN,)
            ).fetchone()[0],
            "retry",
        )
        next_job(self.db, saturday, 0)
        self.assertEqual(
            self.db.execute(
                "SELECT state FROM work WHERE kind='ordered' AND lo=?", (OPEN,)
            ).fetchone()[0],
            "expired",
        )

    def test_minute_valuation_uses_only_closed_minutes_and_published_oi(self):
        self.load("oi", oi(5))
        self.load("ordered", trade())
        self.load(
            "minute",
            greek(
                timestamp=DAY + "T09:30:00.000",
                underlying_timestamp=DAY + "T09:30:00.000",
            ),
        )
        self.result()
        self.assertIsNone(self.cells()[0]["flow_gex"])
        self.load(
            "minute",
            greek(
                timestamp=DAY + "T09:31:00.000",
                underlying_timestamp=DAY + "T09:30:59.990",
            ),
        )
        self.result()
        self.assertEqual(
            (self.cells()[0]["flow_gex"], self.cells()[0]["gex"]), ("-90000", "1000")
        )

    def test_worker_health_is_private_scoped_and_excludes_unpublished_and_future_work(
        self,
    ):
        import os
        from fertile_finance.data_layer.option_history.runner import heartbeat

        with self.db:
            for n, (root, kind, state, reason, due) in enumerate(
                [
                    (SYN, "ordered", "blocked", "denied", STAMP),
                    (SYN, "ordered", "retry", "terminal", STAMP),
                    (SYN, "oi", "retry", "unreported", STAMP + 1),
                    (SYN, "inclusive", "waiting", None, STAMP + 1),
                    ("OTHER", "minute", "blocked", "denied", STAMP),
                ]
            ):
                self.db.execute(
                    "INSERT INTO work(day,root,kind,lo,hi,state,reason,next_ns) VALUES(?,?,?,?,?,?,?,?)",
                    (DAY, root, kind, n, n + 1, state, reason, due),
                )
            self.db.execute("INSERT OR IGNORE INTO dirty VALUES(?,?)", (DAY, SYN))
        heartbeat(self.db, self.cfg, STAMP)
        row = self.db.execute("SELECT * FROM option_health").fetchone()
        self.assertEqual(
            tuple(row[:7]), (1, os.getpid(), STAMP, self.cfg.min_free_mb, 1, 1, 1)
        )
        self.assertGreater(row["pending"], 0)
        self.assertTrue(all(type(x) is int for x in row))
        heartbeat(self.db, replace(self.cfg, focus=("OTHER",), minutes=True), STAMP + 2)
        self.assertEqual(
            self.db.execute("SELECT blocked,retrying FROM option_health").fetchall()[0][
                :
            ],
            (1, 0),
        )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM option_health").fetchone()[0], 1
        )

    def test_resume_preserves_backoff_and_abnormal_retries_but_not_partial_waits(self):
        from fertile_finance.data_layer.option_history.runner import heartbeat
        from fertile_finance.data_layer.option_history.store import apply_scope

        full = replace(self.cfg, minutes=True)
        apply_scope(self.db, full)
        errors = ["terminal", "throttled", "invalid", "unreported"]
        with self.db:
            for n, reason in enumerate([*errors, None, "partial", "late"]):
                self.db.execute(
                    "INSERT INTO work(day,root,kind,lo,hi,state,reason,next_ns,attempts) VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        DAY,
                        SYN,
                        "minute",
                        n,
                        n + 1,
                        "retry" if reason in errors else "waiting",
                        reason,
                        STAMP + 1,
                        7,
                    ),
                )
        for option, expected in [(full, 3), (self.cfg, 0), (full, 3)]:
            apply_scope(self.db, option)
            heartbeat(self.db, option, STAMP)
            self.assertEqual(
                self.db.execute("SELECT retrying,due FROM option_health").fetchone()[:],
                (expected, 0),
            )
        self.assertEqual(
            [
                tuple(r)
                for r in self.db.execute(
                    "SELECT state,next_ns,attempts FROM work ORDER BY lo"
                )
            ],
            [("retry", STAMP + 1, 7)] * 4 + [("waiting", STAMP + 1, 7)] * 3,
        )

    def test_managed_files_are_pinned_on_each_open_and_before_terminal_requests(self):
        import os
        from unittest.mock import patch
        from fertile_finance.data_layer.history_storage import file_version, private
        from fertile_finance.data_layer.option_history.terminal import Terminal

        folder = self.home / "secrets"
        folder.mkdir()
        config = folder / "option-history.json"
        radar = folder / "market-radar.yaml"
        for path in (config, radar):
            path.touch(mode=0o600)
        config.write_text(
            json.dumps(
                dict(
                    license="synthetic",
                    focus=[SYN],
                    display_live=True,
                    derive_non_display=True,
                    record_local=True,
                )
            )
        )
        with patch.dict(
            os.environ,
            {
                "FERTILE_ROOT": str(self.home),
                "FINANCE_OPTION_CONFIG_VERSION": file_version(config.lstat()),
                "FINANCE_OPTION_RADAR_VERSION": file_version(radar.lstat()),
            },
        ):
            cfg = Settings.load(config)
            self.assertEqual(cfg.license, "synthetic")
            with self.assertRaises(ValueError):
                private(config, expected_version="mismatch")
            updated = folder / "replaced"
            updated.touch(mode=0o600)
            updated.write_bytes(config.read_bytes())
            updated.replace(config)
            with self.assertRaises(RuntimeError):
                Settings.load(config)
            os.environ["FINANCE_OPTION_CONFIG_VERSION"] = file_version(config.lstat())
            self.assertEqual(Settings.load(config), cfg)
            radar.write_text("changed")
            with self.assertRaises(RuntimeError):
                Settings.load(config)
            with (
                patch("http.client.HTTPConnection") as http,
                self.assertRaises(RuntimeError),
                Terminal(self.base, cfg, Event()).rows("unreachable", {}),
            ):
                self.fail("request must stop at the changed grant")
            http.assert_not_called()

    def test_study_rejects_insecure_or_orphaned_sqlite_sidecars_and_lock(self):
        from fertile_finance.data_layer.option_history.store import (
            NAME,
            study_present,
            check_writer,
        )

        for suffix in ["-wal", "-shm", "-journal"]:
            with self.subTest(suffix=suffix):
                path = self.base / (NAME + suffix)
                if not path.exists():
                    path.touch(mode=0o600)
                path.chmod(0o644)
                with (
                    self.assertRaises(ValueError),
                    research(self.base, self.cfg, write=False),
                ):
                    self.fail("unsafe read")
                path.chmod(0o600)
                self.assertTrue(study_present(self.base))
        with TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            (base / (NAME + "-wal")).touch(mode=0o600)
            with self.assertRaises(ValueError), research(base, self.cfg, write=True):
                self.fail("orphaned WAL must not be reused")
            self.assertFalse((base / NAME).exists())
            (base / "options-writer.lock").chmod(0o644)
            with self.assertRaises(ValueError):
                check_writer(base)

    def test_lock_rotation_never_allows_a_second_writer(self):
        import fcntl
        import os

        lock = self.base / "options-writer.lock"
        lock.rename(self.base / "rotated")
        with (
            self.assertRaises(BlockingIOError),
            research(self.base, self.cfg, write=True),
        ):
            self.fail("unexpected second writer")
        # The independent Rust recorder still owns the parent directory.
        fd = os.open(self.base, os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with research(self.base, self.cfg, write=False) as reader:
                self.assertEqual(
                    reader.execute("SELECT version FROM option_owner").fetchone()[0], 1
                )
        finally:
            os.close(fd)

    def test_interrupted_slice_or_changed_grant_cannot_commit(self):
        from history_health import supervisor

        supervisor(self)
        from contextlib import nullcontext
        from unittest.mock import patch
        from fertile_finance.runtime import options
        from fertile_finance.data_layer.option_history import runner, collect

        stop = Event()
        cfg = replace(self.cfg, daily_greeks=False)
        plan(self.db, cfg, D0, D0, STAMP, daily_only=True)
        job = next_job(self.db, STAMP, 0)
        base = self.base

        class Source:
            def __init__(self):
                self.base = base

            @contextmanager
            def rows(self, *_):
                def items():
                    yield oi(25)
                    if interrupt:
                        stop.set()
                        raise InterruptedError

                yield items(), STAMP

        interrupt = False
        with (
            patch.object(collect, "check_managed_grants", side_effect=RuntimeError),
            self.assertRaises(RuntimeError),
        ):
            attempt(self.db, cfg, Source(), job, D0)
        interrupt = True
        cli = options.parser().parse_args(
            [
                "--data-root",
                str(self.home),
                "--config",
                "unused",
                "sync",
                "--limit",
                "1",
            ]
        )
        with (
            patch.object(options.Settings, "load", return_value=cfg),
            patch.object(options, "research", return_value=nullcontext(self.db)),
            patch.object(runner, "Terminal", return_value=Source()),
            patch.object(options, "emit") as emit,
        ):
            self.assertEqual(options.run(cli, stop), 2)
            self.assertEqual(emit.call_args.args[0]["failures"], {"interrupted": 1})
        self.assertEqual(
            self.db.execute("SELECT state,rows FROM work").fetchone()[:], ("waiting", 0)
        )
        self.assertEqual(
            self.db.execute(
                "SELECT count(*) FROM contracts WHERE oi IS NOT NULL"
            ).fetchone()[0],
            0,
        )

    def test_resume_scope_and_add_market_greeks(self):
        from fertile_finance.data_layer.option_history.store import apply_scope

        full = replace(self.cfg, all_roots=True, minutes=True, daily_greeks=False)
        plan(self.db, full, D0, D0, STAMP)
        with self.db:
            import_rows(
                self.db,
                full,
                (DAY, "*", "trades", 0, 86400000),
                [dict(symbol="OTHER")],
                STAMP,
            )
        reduced = replace(self.cfg, focus=("CHANGE",), daily_greeks=False)
        apply_scope(self.db, reduced)
        self.assertIsNone(next_job(self.db, STAMP, 0))
        self.assertGreater(
            self.db.execute(
                "SELECT COUNT(*) FROM work WHERE state='paused'"
            ).fetchone()[0],
            0,
        )
        expanded = replace(full, daily_greeks=True)
        apply_scope(self.db, expanded)
        plan(self.db, expanded, D0, D0, STAMP, daily_only=True)
        self.assertEqual(
            self.db.execute(
                "SELECT count(*) FROM work WHERE root='OTHER' AND kind='eod'"
            ).fetchone()[0],
            1,
        )
        self.assertIsNotNone(next_job(self.db, STAMP, 0))

    def test_recheck_late_print_preserves_first_availability(self):
        plan(self.db, self.cfg, D0, D0, STAMP)
        job = (DAY, SYN, "ordered", OPEN, OPEN + 3600000)

        class Replay:
            base = self.base

            @contextmanager
            def rows(self, *_):
                yield [trade(-14)], STAMP

        self.assertEqual(attempt(self.db, self.cfg, Replay(), job, D0), "ok")
        seed_tape(self.base)
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN, now=STAMP), 1)
        self.assertEqual(
            self.db.execute(
                "SELECT reason FROM work WHERE kind='ordered' AND lo=?", (OPEN,)
            ).fetchone()[0],
            "late",
        )

        class Again:
            base = self.base

            @contextmanager
            def rows(self, *_):
                yield [trade(-14), trade(-15)], STAMP + 123

        self.assertEqual(attempt(self.db, self.cfg, Again(), job, D0), "ok")
        self.assertEqual(
            self.db.execute(
                "SELECT json_extract(ordered,'$.available_ns') FROM pairs WHERE seq=-14"
            ).fetchone()[0],
            str(STAMP),
        )
        self.assertEqual(self.result()["comparisons"][0]["matched"], 1)

    def test_large_request_split_and_storage_low_never_lose_queue(self):
        from fertile_finance.data_layer.option_history.store import StorageLow
        from fertile_finance.data_layer.ingest_snapshots import RequestError
        from unittest.mock import patch
        from types import SimpleNamespace

        plan(self.db, self.cfg, D0, D0, STAMP)
        job = (DAY, SYN, "ordered", OPEN, OPEN + 3600000)

        class Large:
            base = self.base

            @contextmanager
            def rows(self, *_):
                yield from self.responses()

            def responses(self):
                raise RequestError(570)

        seed_tape(self.base)
        with patch("shutil.disk_usage", return_value=SimpleNamespace(free=1)):
            with self.assertRaises(StorageLow):
                read_live(self.db, self.cfg, self.base, D0, SYN)
            with self.assertRaises(StorageLow):
                attempt(self.db, self.cfg, Large(), job, D0)
        self.assertEqual(attempt(self.db, self.cfg, Large(), job, D0), "split")
        plan(self.db, self.cfg, D0, D0, STAMP)
        spans = self.db.execute(
            "SELECT lo,hi FROM work WHERE kind='ordered' AND lo<? AND state='waiting' ORDER BY lo",
            (OPEN + 3600000,),
        ).fetchall()
        self.assertEqual(
            [tuple(r) for r in spans],
            [(OPEN, OPEN + 1800000), (OPEN + 1800000, OPEN + 3600000)],
        )
        self.assertEqual(
            next(x for x in self.result()["sources"] if x["kind"] == "ordered")[
                "total"
            ],
            5,
        )

    def test_eod_risk_rejects_future_flow_unpublished_oi_and_stale_spot(self):
        self.load("ordered", trade())
        self.load("oi", oi(5, timestamp=DAY + "T09:30:30.000"), oi(7, strike="102"))
        self.load(
            "eod",
            greek(
                timestamp=DAY + "T09:30:00.000",
                underlying_timestamp=DAY + "T09:29:59.990",
            ),
            greek(
                strike="102",
                timestamp=DAY + "T12:00:00.000",
                underlying_timestamp=DAY + "T09:30:00.000",
            ),
        )
        r = self.result()
        self.assertEqual((r["eligible"], r["valuation_ms"]), (0, OPEN))
        self.assertIsNone(self.cells()[0]["flow_gex"])
        self.assertIsNone(self.cells()[1]["spot"])
        self.assertIsNone(self.cells()[1]["gamma"])

    def test_monthly_check_catches_absent_sessions_and_concentration(self):
        from fertile_finance.data_layer.option_history.acceptance import check

        seed_tape(self.base)
        read_live(self.db, self.cfg, self.base, D0, SYN)
        self.load("ordered", trade())
        with self.db:
            self.db.execute("UPDATE source_days SET interruptions=0")
            self.db.execute(
                "INSERT INTO work(day,root,kind,lo,hi,state) VALUES(?,?,?,?,?,'done')",
                (DAY, SYN, "ordered", OPEN, OPEN + 3600000),
            )
        self.result()
        report = check(self.db, SYN, D0, D0, "live_ordered")
        self.assertTrue(report["passed"])
        self.assertEqual(report["comparison"]["weighted"], "1")
        bad = check(self.db, SYN, prior(D0), D0, "live_ordered", minimum=10)
        self.assertFalse(bad["passed"])
        self.assertEqual(len(bad["sessions"]), 2)
        self.assertEqual(bad["sessions"][0]["issues"], ["missing_session"])
        self.assertIn("insufficient_sample", bad["sessions"][1]["issues"])
        with self.db:
            self.db.execute("DELETE FROM source_days")
            self.db.execute("INSERT INTO dirty VALUES(?,?)", (DAY, SYN))
        self.result()
        unknown = check(self.db, SYN, D0, D0, "live_ordered")
        self.assertFalse(unknown["passed"])
        self.assertIn("unknown_interruptions", unknown["sessions"][0]["issues"])

    def test_verified_cold_trade_restore_and_same_license(self):
        from fertile_finance.data_layer.history_archive import History
        from fertile_finance.data_layer.ingest_archive import publish as archive
        from fertile_finance.data_layer.option_history.restore import restore
        import secrets

        seed_tape(self.base)
        for name in ("primary", "backup"):
            (self.home / name).mkdir(mode=0o700)
        opt = dict(
            source="thetadata",
            product="options",
            channel="option.trade_quote",
            license="synthetic",
            basis="native",
            version="v1",
            hot_sessions=0,
            derive_non_display=True,
            record_local=True,
            archive_remote=True,
            backup_personal_drive=True,
        )
        settings = dict(
            version=1,
            cache=str(self.home / "cache"),
            catalog_key=secrets.token_hex(32),
            max_bytes=10000000,
            storage={k: str(self.home / k) for k in ("primary", "backup")},
            series=dict(prints=opt),
        )
        # An unpriced non-correction stays in the native archive but is
        # counted separately instead of invalidating all other rows.
        with closing(sqlite3.connect(self.base / OPTIONS)) as ledger_db, ledger_db:
            ledger_db.execute("""INSERT INTO prints
                  SELECT day,symbol,ms,contract,seq+1,exchange,condition,received_ns,
                  json_set(payload,'$.sequence',seq+1,'$.size',0) FROM prints""")
            ledger_db.execute("UPDATE tape_series SET trades=2")
        config = self.home / "history.json"
        config.touch(mode=0o600)
        config.write_text(json.dumps(settings))
        history = History(config)
        self.assertEqual(
            archive(self.base, history, "prints", release=True)["released"], 1
        )
        self.assertEqual(read_live(self.db, self.cfg, self.base, D0, SYN), 0)
        history.trim(all_cold=True)
        with self.assertRaises(ValueError):
            restore(
                self.db,
                replace(self.cfg, license="other"),
                self.base,
                history,
                "prints",
                D0,
                SYN,
                Event(),
            )
        self.assertEqual(
            restore(self.db, self.cfg, self.base, history, "prints", D0, SYN, Event()),
            1,
        )
        self.assertEqual(
            restore(self.db, self.cfg, self.base, history, "prints", D0, SYN, Event()),
            0,
        )
        r = self.result()
        self.assertTrue(r["released"])
        self.assertEqual(r["rejected"], 1)
        self.assertEqual(r["interruptions"], 1)
        with self.db:
            self.db.execute("DELETE FROM source_days")
        restore(self.db, self.cfg, self.base, history, "prints", D0, SYN, Event())
        self.assertEqual(self.result()["interruptions"], 1)
        with closing(sqlite3.connect(self.base / OPTIONS)) as local, local:
            local.execute("DELETE FROM tape_series")
            local.execute("UPDATE tape_days SET interruptions=0")
        restore(self.db, self.cfg, self.base, history, "prints", D0, SYN, Event())
        self.assertIsNone(self.result()["interruptions"])
        read_live(self.db, self.cfg, self.base, D0, SYN, force=True)
        self.assertIsNone(self.result()["interruptions"])
        with self.db:
            self.db.execute("UPDATE restored SET digest='different'")
        with self.assertRaisesRegex(ValueError, "revision"):
            restore(self.db, self.cfg, self.base, history, "prints", D0, SYN, Event())
        self.assertEqual((r["live"], r["trades"], r["signed"]), (1, 1, 1))

    def test_eod_on_half_day_never_looks_ahead_at_later_spot(self):
        self.load("oi", oi(120))
        self.load("eod", greek())
        report = self.result()
        self.assertEqual((report["modelled"], report["eligible"]), (0, 0))
        self.assertIsNone(report["valuation_ms"])
        cell = self.cells()[0]
        self.assertEqual(cell["spot_ms"], 57598000)
        self.assertIsNone(cell["spot"])
        self.assertIsNone(cell["gex"])
        self.assertEqual(cell["eod_volume"], "117")

    def test_only_an_intentional_follow_stop_exits_cleanly_with_prior_failures(self):
        from unittest.mock import patch
        from fertile_finance.runtime import options

        stats = dict(attempted=3, failures=dict(terminal=1))
        for follow, stop_requested, expected in [
            (False, True, 2),
            (True, False, 2),
            (True, True, 0),
        ]:
            stop = Event()
            if stop_requested:
                stop.set()
            argv = ["--data-root", str(self.home), "--config", "unused", "sync"]
            if follow:
                argv.append("--follow")
            with (
                patch.object(options.Settings, "load", return_value=self.cfg),
                patch.object(
                    options,
                    "research",
                    return_value=closing(sqlite3.connect(":memory:")),
                ),
                patch.object(options, "drain", return_value=stats),
                patch.object(options, "emit") as emit,
            ):
                self.assertEqual(
                    options.run(options.parser().parse_args(argv), stop), expected
                )
                emit.assert_called_once_with(stats)

    def test_storage_low_on_start_is_interruptible_in_follow_mode(self):
        from unittest.mock import patch
        from fertile_finance.runtime import options
        from fertile_finance.data_layer.option_history.store import StorageLow

        stop = Event()
        with (
            patch(
                "sys.argv",
                [
                    "finance-options",
                    "--data-root",
                    str(self.home),
                    "--config",
                    str(self.home / "any"),
                    "sync",
                    "--follow",
                ],
            ),
            patch.object(options, "Event", return_value=stop),
            patch.object(options.signal, "signal"),
            patch.object(options, "run", side_effect=[StorageLow(), 0]) as invoke,
            patch.object(options, "emit") as emit,
            patch.object(stop, "wait") as wait,
        ):
            self.assertEqual(options.main(), 0)
            wait.assert_called_once_with(60)
            emit.assert_called_once_with({"state": "storage_low"})
            self.assertEqual(invoke.call_count, 2)

    def test_unpublished_oi_does_not_erase_seen_flow(self):
        self.load("ordered", trade())
        self.load(
            "minute",
            greek(
                timestamp=DAY + "T09:31:00.000",
                underlying_timestamp=DAY + "T09:30:59.990",
            ),
        )
        self.result()
        self.assertEqual(self.cells()[0]["flow_gex"], "-90000")
        self.load("oi", oi(100, timestamp=DAY + "T09:32:00.000"))
        self.assertEqual(self.result()["modelled"], 0)
        self.assertIsNone(self.cells()[0]["gex"])
        self.assertEqual(self.cells()[0]["flow_gex"], "-90000")

    def test_availability_cannot_precede_exchange_timestamp(self):
        seed_tape(self.base)
        before = midnight(D0) + OPEN * 1_000_000
        with closing(sqlite3.connect(self.base / OPTIONS)) as tape, tape:
            tape.execute("UPDATE prints SET received_ns=?", (before,))
        read_live(self.db, self.cfg, self.base, D0, SYN)
        with self.db:
            import_rows(
                self.db,
                self.cfg,
                (DAY, SYN, "ordered", OPEN, OPEN + 60_000),
                [trade()],
                before,
            )
        native, ordered = self.db.execute("SELECT live,ordered FROM pairs").fetchone()
        for record in (native, ordered):
            self.assertEqual(
                json.loads(record)["available_ns"], str(before + 22_000_000)
            )

    def test_zero_noncorrection_does_not_poison_a_slice_or_disappear_on_retry(self):
        items = [
            trade(),
            trade(-16, price="0"),
            trade(-17, size="0"),
            trade(-18, price="0", condition="40"),
        ]
        self.load("strict", *items)
        self.load("strict", *items)
        s = self.result()
        self.assertEqual((s["rejected"], s["trades"], s["corrections"]), (2, 1, 1))
        with self.assertRaises(ValueError):
            self.load("inclusive", trade(), trade(-13, symbol="OTHER"))
        self.assertEqual(
            self.db.execute("SELECT COUNT(inclusive) FROM pairs").fetchone()[0], 0
        )

    def test_acceptance_uses_raw_evidence_even_when_display_rounds_up(self):
        from fertile_finance.data_layer.option_history.acceptance import check

        pair = "strict_inclusive"
        for issue, denominator in (
            ("coverage", "other"),
            ("reverse_coverage", "base"),
            ("agreement", "signed"),
            ("weighted", "premium"),
        ):
            for delta in (0, -1, 1, -300_000_000):
                c = dict(
                    pair=pair,
                    base=300_000_000,
                    other=300_000_000,
                    matched=270_000_000,
                    signed=300_000_000,
                    agreed=270_000_000,
                    premium="300000000",
                    agreed_premium="270000000",
                    coverage="0.9",
                    agreement="0.9",
                    weighted="0.9",
                    max_weight="0.1",
                    effective="20",
                    quote_rate="1",
                )
                c[denominator] = 300_000_000 + delta
                report = dict(
                    comparisons=[c],
                    trades=300_000_000,
                    signed=300_000_000,
                    rejected=0,
                    conflicts=0,
                    source_conflicts=0,
                    interruptions=0,
                    sources=[
                        dict(kind=k, ready=1, total=1, empty=0) for k in pair.split("_")
                    ],
                )
                self.db.execute(
                    "INSERT OR REPLACE INTO reports VALUES(?,?,?)",
                    (DAY, SYN, json.dumps(report)),
                )
                out = check(self.db, SYN, D0, D0, pair, coverage="0.9")
                with self.subTest(issue=issue, delta=delta):
                    self.assertEqual(out["passed"], delta in (0, -1))
                    self.assertEqual(
                        issue in out["sessions"][0]["issues"], not out["passed"]
                    )

    def test_partial_ordered_rechecked_once_and_both_coverage_directions_required(self):
        from fertile_finance.data_layer.option_history.acceptance import check

        class Partial:
            base = self.base

            @contextmanager
            def rows(self, *_):
                yield [trade()], STAMP

        for seq in (-15, -14):
            seed_tape(self.base, seq=seq)
        read_live(self.db, self.cfg, self.base, D0, SYN, now=STAMP)
        job = (DAY, SYN, "ordered", OPEN, OPEN + 3600000)
        with self.db:
            self.db.execute("UPDATE source_days SET interruptions=0")
            self.db.execute(
                "INSERT INTO work(day,root,kind,lo,hi) VALUES(?,?,?,?,?)", job
            )
        self.assertEqual(attempt(self.db, self.cfg, Partial(), job, D0), "ok")
        row = self.db.execute("SELECT state,reason,next_ns,rows FROM work").fetchone()
        self.assertEqual(tuple(row), ("waiting", "partial", STAMP + 60 * 10**9, 1))
        self.assertEqual(attempt(self.db, self.cfg, Partial(), job, D0), "ok")
        self.assertEqual(
            self.db.execute("SELECT state FROM work").fetchone()[0], "done"
        )
        self.result()
        result = check(self.db, SYN, D0, D0, "live_ordered")
        self.assertFalse(result["passed"])
        self.assertEqual(result["sessions"][0]["issues"], ["reverse_coverage"])
        self.assertEqual(result["comparison"]["coverage"], "1")
        self.assertEqual(result["comparison"]["reverse_coverage"], "0.5")
        self.assertEqual(result["comparison"]["unmatched_base"], 1)
        self.load("ordered", trade(-14))
        self.result()
        self.assertTrue(check(self.db, SYN, D0, D0, "live_ordered")["passed"])

    def test_unclosed_interval_and_feed_wide_invalid_never_approve_live_audit(self):
        from fertile_finance.data_layer.option_history.acceptance import check

        seed_tape(self.base)
        with closing(sqlite3.connect(self.base / OPTIONS)) as tape, tape:
            tape.execute("UPDATE tape_days SET interruptions=0,active=0,invalid=17")
            tape.execute(
                "INSERT INTO tape_intervals(day,start_ns) VALUES(?,?)", (DAY, STAMP)
            )
        read_live(self.db, self.cfg, self.base, D0, SYN)
        self.load("ordered", trade())
        with self.db:
            self.db.execute(
                "INSERT INTO work(day,root,kind,lo,hi,state) VALUES(?,?,?,?,?,'done')",
                (DAY, SYN, "ordered", OPEN, OPEN + 3600000),
            )
        report = self.result()
        self.assertEqual(
            (report["stream_open"], report["stream_invalid"], report["rejected"]),
            (True, 17, 0),
        )
        result = check(self.db, SYN, D0, D0, "live_ordered")
        self.assertFalse(result["passed"])
        self.assertEqual(
            set(result["sessions"][0]["issues"]), {"unclosed_stream", "stream_invalid"}
        )

    def test_new_partitions_invalidate_existing_daily_report(self):
        plan(self.db, self.cfg, D0, D0, STAMP, daily_only=True)
        self.load("oi", oi(9))
        self.assertEqual(len(self.result()["sources"]), 2)
        self.assertGreater(plan(self.db, self.cfg, D0, D0, STAMP), 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM dirty").fetchone()[0], 1)
        self.assertIn("ordered", {s["kind"] for s in self.result()["sources"]})
        self.assertEqual(plan(self.db, self.cfg, D0, D0, STAMP), 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM dirty").fetchone()[0], 0)

    def test_targeted_projection_bypasses_unrelated_dirty_backlog(self):
        from unittest.mock import patch
        from fertile_finance.runtime import options

        with TemporaryDirectory() as other:
            data = Path(other).resolve()
            base = radar_root(data, create=True)
            seed_tape(base)
            with research(base, self.cfg, write=True) as db, db:
                db.executemany(
                    "INSERT INTO dirty VALUES(?,?)",
                    ((DAY, f"A{i}") for i in range(502)),
                )
            settings = data / "synthetic.json"
            settings.touch(mode=0o600)
            settings.write_text(
                json.dumps(
                    dict(
                        license="synthetic",
                        focus=[SYN],
                        slice_minutes=60,
                        record_local=True,
                        derive_non_display=True,
                        display_live=True,
                    )
                )
            )
            args = options.parser().parse_args(
                [
                    "--config",
                    str(settings),
                    "--data-root",
                    str(data),
                    "project",
                    "--root",
                    SYN,
                    "--start",
                    DAY,
                    "--end",
                    DAY,
                ]
            )
            with patch.object(options, "emit"):
                self.assertEqual(options.run(args, Event()), 0)
            with research(base, self.cfg, write=False) as db:
                self.assertEqual(
                    db.execute("SELECT root FROM reports").fetchone()[0], SYN
                )
                self.assertEqual(
                    db.execute("SELECT count(*) FROM dirty").fetchone()[0], 502
                )

    def test_restricted_condition_does_not_hide_invalid_or_stale_prices(self):
        rows = [
            trade(condition="134", bid_condition="999", ask_condition="999"),
            trade(-16, condition="134", quote_timestamp=DAY + "T09:29:58.000"),
        ]
        for kind in ("strict", "inclusive"):
            self.load(kind, *rows)
        result = self.result()
        sample = result["comparisons"][-1]
        self.assertEqual(
            (
                sample["matched"],
                sample["signed"],
                sample["quoted"],
                sample["quote_rate"],
            ),
            (2, 0, 0, None),
        )
        self.assertEqual(result["missing"], 2)
