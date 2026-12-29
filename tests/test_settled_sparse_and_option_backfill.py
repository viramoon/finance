"""Synthetic regression tests for unified gap taxonomy, settled IBKR sparse archival, and progressive option backfill."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import date
import json
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

import history_health
from fertile_finance.core.market_protocol import BarClosed, Event as MarketEvent, Gap
from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS, Mounted
from fertile_finance.data_layer.ingest_archive import (
    GAP_CLASSES,
    SETTLED_SPARSE_SCHEMA,
    classify_minute_code,
    classify_session_gap,
    decode_session_frames,
    publish,
    read_sessions,
)
from fertile_finance.data_layer.ingest_continuity import checkpoint, resume
from fertile_finance.data_layer.ingest_index import Index
from fertile_finance.data_layer.ingest_minutes import (
    MINUTES,
    initialize,
    ledger,
    radar_root,
    session_for,
)
from fertile_finance.data_layer.ingest_universe import roster
from fertile_finance.data_layer.option_history import runner as option_runner
from fertile_finance.data_layer.option_history.bars import import_bars
from fertile_finance.data_layer.option_history.collect import (
    classify_work_gap,
    next_job,
    plan,
)
from fertile_finance.data_layer.option_history.runner import (
    backfill,
    backfill_progress,
    drain,
    schedule,
)
from fertile_finance.data_layer.option_history.store import (
    Settings,
    midnight,
    research,
)


SEED_DAY = date.fromisoformat("2025-11-28")
SPARSE_DAY = date.fromisoformat("2025-12-01")
QUIET_DAY = date.fromisoformat("2025-12-02")
FULL_DAY = date.fromisoformat("2025-12-03")


def make_sparse_meta(
    expected: int, bars_by_minute: dict[int, dict[str, str]], confirmations: int = 2
) -> str:
    presence = "".join(
        "b" if (571 + idx) in bars_by_minute else "n" for idx in range(expected)
    )
    if not bars_by_minute:
        observed_bar = None
    else:
        ordered = [bars_by_minute[m] for m in sorted(bars_by_minute)]
        from decimal import Decimal

        high = max(Decimal(b["high"]) for b in ordered)
        low = min(Decimal(b["low"]) for b in ordered)
        volume = sum((Decimal(b["volume"]) for b in ordered), Decimal(0))
        observed_bar = {
            "open": ordered[0]["open"],
            "high": str(high),
            "low": str(low),
            "close": ordered[-1]["close"],
            "volume": str(volume),
        }
    return json.dumps(
        {
            "schema": SETTLED_SPARSE_SCHEMA,
            "expected": expected,
            "observed": len(bars_by_minute),
            "confirmations": confirmations,
            "presence": presence,
            "observed_bar": observed_bar,
        },
        separators=(",", ":"),
        sort_keys=True,
    )


class SettledSparseAndOptionBackfillTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.base = radar_root(self.root, create=True)
        self.primary = self.root / "primary"
        self.backup = self.root / "backup"
        for folder in (self.primary, self.backup):
            folder.mkdir(mode=0o700)
        self.universe_file = self._private(
            "approved.csv",
            "symbol,venue,asset,con_id\nILLIQ,NASDAQ,stock,701\nQUIET,ARCA,etf,702\n",
        )
        self.members, self.digest, _ = roster(self.universe_file, None, None)
        self.settings = {
            "version": 1,
            "cache": str(self.root / "cache"),
            "catalog_key": secrets.token_hex(32),
            "max_bytes": 32_000_000,
            "storage": {
                "primary": str(self.primary),
                "backup": str(self.backup),
            },
            "series": {
                "seed": {
                    "source": "databento",
                    "product": "underlying",
                    "channel": "bars.1m",
                    "license": "databento-approved",
                    "basis": "raw_unadjusted",
                    "version": "v1",
                    "hot_sessions": 0,
                    **dict.fromkeys(HISTORY_RIGHTS, True),
                },
                "broker": {
                    "source": "ibkr",
                    "product": "underlying",
                    "channel": "bars.1m",
                    "license": "ibkr-approved",
                    "basis": "split_adjusted",
                    "version": "v1",
                    "hot_sessions": 0,
                    **dict.fromkeys(HISTORY_RIGHTS, True),
                },
                "ib-index": {
                    "source": "ibkr",
                    "product": "underlying",
                    "channel": "ingest.rows",
                    "license": "ibkr-approved",
                    "basis": "native",
                    "version": "v1",
                    "hot_sessions": 0,
                    **dict.fromkeys(HISTORY_RIGHTS, True),
                },
            },
        }
        self.config = self._private("history.json", json.dumps(self.settings))
        self.history = History(self.config)

    def _private(self, name: str, content: str) -> Path:
        path = self.root / name
        path.touch(mode=0o600)
        path.write_text(content)
        return path

    def _init_no_seed(self):
        initialize(
            self.base,
            self.members,
            self.digest,
            SEED_DAY,
            "ibkr-approved",
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )

    def test_unified_gap_taxonomy_preserves_null_zero_trade_and_rejects_fake_bars(self):
        self.assertEqual(len(set(GAP_CLASSES)), 11)
        for code in ("b", "p", "a", "s"):
            self.assertEqual(classify_minute_code(code, "complete"), "regular_bar")
        for code in ("z", "q"):
            self.assertEqual(
                classify_minute_code(code, "checked"), "explicit_zero_trade"
            )
        self.assertEqual(
            classify_minute_code("n", "settled_sparse", "settled_sparse"),
            "settled_sparse",
        )
        self.assertEqual(
            classify_minute_code("n", "settled_sparse", "no_trade_confirmed"),
            "settled_sparse",
        )
        self.assertEqual(
            classify_minute_code("n", "retry", "partial"), "retryable_missing"
        )
        self.assertEqual(classify_minute_code("r", "retry", "unreported"), "unreported")
        self.assertEqual(classify_session_gap("closed"), "market_closed")
        self.assertEqual(classify_session_gap("unlisted"), "unlisted")
        self.assertEqual(classify_session_gap("outside"), "outside_lifecycle")
        self.assertEqual(
            classify_session_gap("blocked", "not_entitled"), "unauthorized"
        )
        self.assertEqual(classify_work_gap("blocked", "denied"), "unauthorized")
        for bad in ("parameters", "oversized", "contract", "invalid"):
            self.assertEqual(classify_session_gap("blocked", bad), "unsupported")
        self.assertEqual(classify_work_gap("retry", "unreported"), "unreported")
        self.assertEqual(classify_work_gap("retry", "throttled"), "retryable_missing")
        self.assertEqual(classify_work_gap("empty", None), "settled_sparse")

        # Verify option explicit zero-trade row keeps OHLC NULL in SQLite
        cfg = Settings("synthetic", ("SYN",), ohlc="focus", trade_quotes=False)
        with research(self.base, cfg, write=True) as db, db:
            acquired = midnight(SEED_DAY) + 35_000_000 * 1_000_000
            inserted = import_bars(
                db,
                (str(SEED_DAY), "SYN", "ohlc", 34_200_000, 34_260_000),
                [
                    {
                        "symbol": "SYN",
                        "expiration": "2025-12-19",
                        "strike": "100.000",
                        "right": "call",
                        "timestamp": f"{SEED_DAY}T09:30:00.000",
                        "open": "0",
                        "high": "0",
                        "low": "0",
                        "close": "0",
                        "volume": "0",
                        "count": "0",
                    }
                ],
                acquired,
            )
            self.assertEqual(inserted, 1)
            row = db.execute(
                "SELECT open,high,low,close,volume,trades FROM option_bars"
            ).fetchone()
            self.assertEqual(tuple(row), (None, None, None, None, 0, 0))

    def test_settled_ibkr_sparse_and_zero_trade_sessions_archive_verify_and_release(
        self,
    ):
        self._init_no_seed()
        sparse_bars = {
            571: {
                "open": "21.05",
                "high": "21.50",
                "low": "21.00",
                "close": "21.25",
                "volume": "15",
            },
            690: {
                "open": "21.30",
                "high": "21.60",
                "low": "21.10",
                "close": "21.40",
                "volume": "8.5",
            },
            960: {
                "open": "21.40",
                "high": "21.80",
                "low": "21.35",
                "close": "21.75",
                "volume": "12",
            },
        }
        full_bars = {
            str(m): {
                "open": "22.00",
                "high": "22.10",
                "low": "21.95",
                "close": "22.05",
                "volume": "10",
            }
            for m in range(571, 961)
        }
        sparse_meta = make_sparse_meta(390, sparse_bars, confirmations=2)
        empty_meta = make_sparse_meta(390, {}, confirmations=2)
        stamp_1 = session_for(SPARSE_DAY).closes + 120 * 10**9
        stamp_2 = session_for(QUIET_DAY).closes + 180 * 10**9
        stamp_3 = session_for(FULL_DAY).closes + 60 * 10**9

        with ledger(self.base, MINUTES, write=True) as db, db:
            # 1. Settled sparse day (3 of 390 minutes traded)
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,cause,bars,daily,updated_ns)
                   VALUES(?,'ILLIQ','NASDAQ','stock',701,'ibkr',390,3,'sparse','settled_sparse',?,?,?)""",
                (
                    str(SPARSE_DAY),
                    json.dumps({str(k): v for k, v in sparse_bars.items()}).encode(),
                    sparse_meta,
                    stamp_1,
                ),
            )
            # 2. Confirmed full-day zero-trade day (0 of 390 minutes traded)
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,cause,bars,daily,updated_ns)
                   VALUES(?,'ILLIQ','NASDAQ','stock',701,'ibkr',390,0,'sparse','no_trade_confirmed',?,?,?)""",
                (str(QUIET_DAY), b"{}", empty_meta, stamp_2),
            )
            # 3. Normal complete session on adjacent day to verify sequence continuity
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,bars,updated_ns)
                   VALUES(?,'ILLIQ','NASDAQ','stock',701,'ibkr',390,390,'complete',?,?)""",
                (str(FULL_DAY), json.dumps(full_bars).encode(), stamp_3),
            )
            # 4. Unconfirmed single-pass partial session on QUIET symbol must NEVER be archived
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,cause,bars,updated_ns,due_ms)
                   VALUES(?,'QUIET','ARCA','etf',702,'ibkr',390,1,'retry','partial',?,?,1)""",
                (
                    str(SPARSE_DAY),
                    json.dumps({"571": sparse_bars[571]}).encode(),
                    stamp_1,
                ),
            )

        # Default read_sessions rejects sparse sessions for strict full-session strategies
        with self.assertRaisesRegex(ValueError, "no complete history"):
            list(
                read_sessions(
                    self.base,
                    self.history,
                    "ILLIQ.NASDAQ",
                    SPARSE_DAY,
                    FULL_DAY,
                    seed="seed",
                    broker="broker",
                )
            )

        # Staged read with allow_sparse=True yields exact observed bars + gap events (zero fabrication)
        staged_pages = list(
            read_sessions(
                self.base,
                self.history,
                "ILLIQ.NASDAQ",
                SPARSE_DAY,
                FULL_DAY,
                seed="seed",
                broker="broker",
                allow_sparse=True,
            )
        )
        self.assertEqual([len(rows) for _, rows in staged_pages], [390, 390, 390])
        decoded_sparse, mask_sparse = decode_session_frames(staged_pages[0][1])
        self.assertEqual(decoded_sparse, sparse_bars)
        self.assertEqual(mask_sparse.count("b"), 3)
        self.assertEqual(mask_sparse.count("n"), 387)
        decoded_empty, mask_empty = decode_session_frames(staged_pages[1][1])
        self.assertEqual(decoded_empty, {})
        self.assertEqual(mask_empty, "n" * 390)

        # Continuity checkpoint defers unarchived settled sparse equities to F1 archive publisher
        idx = Index(self.history, "ib-index", "minutes")
        self.assertEqual(
            checkpoint(self.base, idx, release=True), 1
        )  # only QUIET retry row

        # Single-replica failure must NOT release local staging bars
        with patch.object(Mounted, "checksum", side_effect=OSError("replica offline")):
            failed = publish(self.base, self.history, "broker", release=True)
            self.assertEqual((failed["released"], failed["errors"]), (0, 3))
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM jobs WHERE symbol='ILLIQ' AND bars IS NOT NULL"
                ).fetchone()[0],
                3,
            )

        # Dual-replica verification seals and releases ILLIQ sessions while keeping unconfirmed QUIET untouched
        archived = publish(self.base, self.history, "broker", release=True)
        self.assertEqual(
            (archived["partitions"], archived["released"], archived["errors"]),
            (3, 3, 0),
        )
        self.assertEqual(archived["rows"], 390 * 3)

        with ledger(self.base, MINUTES) as db:
            released_rows = db.execute(
                "SELECT day,state,cause,bars,archive IS NOT NULL,daily IS NOT NULL FROM jobs WHERE symbol='ILLIQ' ORDER BY day"
            ).fetchall()
            self.assertEqual(
                [tuple(r) for r in released_rows],
                [
                    (str(SPARSE_DAY), "sparse", "settled_sparse", None, 1, 1),
                    (str(QUIET_DAY), "sparse", "no_trade_confirmed", None, 1, 1),
                    (str(FULL_DAY), "complete", None, None, 1, 0),
                ],
            )
            # Unconfirmed retry row stays staged locally
            unconfirmed = db.execute(
                "SELECT state,archive,bars IS NOT NULL FROM jobs WHERE symbol='QUIET'"
            ).fetchone()
            self.assertEqual(tuple(unconfirmed), ("retry", None, 1))

        # Evict local Parquet cache and verify cold dual-replica readback & protocol sequence continuity
        self.history.trim(all_cold=True)
        cold_pages = list(
            read_sessions(
                self.base,
                self.history,
                "ILLIQ.NASDAQ",
                SPARSE_DAY,
                FULL_DAY,
                seed="seed",
                broker="broker",
                allow_sparse=True,
            )
        )
        self.assertEqual(cold_pages, staged_pages)
        prev_event = None
        bar_events = gap_events = 0
        for _, records in cold_pages:
            for raw in records:
                ev = MarketEvent.from_json(raw)
                ev.validate_successor(prev_event)
                if isinstance(ev.payload, BarClosed):
                    bar_events += 1
                elif isinstance(ev.payload, Gap):
                    self.assertEqual(ev.payload.reason, "no_trade_confirmed")
                    gap_events += 1
                prev_event = ev
        self.assertEqual(bar_events, 3 + 0 + 390)
        self.assertEqual(gap_events, 387 + 390 + 0)

        # Continuity checkpoint + cold machine resume preserves settled sparse receipts and presence bitmaps
        self.assertEqual(checkpoint(self.base, idx, release=True), 3)
        replacement_dir = self.root / "replacement-node"
        replacement_dir.mkdir(mode=0o700)
        replacement = radar_root(replacement_dir, create=True)
        remote_idx = Index(History(self.config), "ib-index", "minutes")
        self.assertEqual(resume(replacement, remote_idx), "restored")
        restored_pages = list(
            read_sessions(
                replacement,
                self.history,
                "ILLIQ.NASDAQ",
                SPARSE_DAY,
                FULL_DAY,
                seed="seed",
                broker="broker",
                allow_sparse=True,
            )
        )
        self.assertEqual(restored_pages, staged_pages)

    def test_progressive_option_backfill_drains_to_history_start_across_restart_without_starving_live(
        self,
    ):
        today = date(2025, 12, 2)
        now_ns = midnight(today) + 18 * 3600 * 10**9
        # Both drain runs use the same historical clock. Keep the real
        # admission check and supply a private signal valid at that instant.
        observed = now_ns // 10**9
        history_health.sample(
            history_health.supervisor(self),
            observed=observed,
            valid_until=observed + 30,
        )
        cfg = Settings(
            "synthetic",
            ("SYN",),
            history_start="2025-11-24",
            backfill_batch_days=2,
            daily_greeks=True,
            trade_quotes=False,
            ohlc="focus",
            intraday_ohlc=("SYN",),
            min_free_mb=128,
        )

        # 1. Verify live / recent priority is never starved when historical backlog exists
        with research(self.base, cfg, write=True) as db:
            intraday_ns = midnight(today) + (34_200_000 + 65_000) * 1_000_000
            plan(db, cfg, date(2025, 11, 24), date(2025, 11, 25), intraday_ns)
            plan(db, cfg, today, today, intraday_ns)
            picks = [next_job(db, intraday_ns, turn) for turn in range(5)]
            self.assertEqual([p[2] for p in picks[:3] if p], ["ohlc_live"] * 3)
            assert picks[3] is not None and picks[4] is not None
            self.assertEqual(picks[3][0], str(today))
            self.assertEqual(picks[4][0], "2025-11-24")

        # 2. Clean ledger: verify follow mode progressively plans & drains back to history_start across restart
        progressive_dir = self.root / "progressive-options"
        progressive_dir.mkdir(mode=0o700)
        fresh_base = radar_root(progressive_dir, create=True)

        class StubTerminal:
            def __init__(self, base, _cfg, stop):
                self.base = base
                self.stop = stop

            @contextmanager
            def rows(self, endpoint, params):
                day_raw = params.get("start_date") or params.get("date")
                d = f"{day_raw[:4]}-{day_raw[4:6]}-{day_raw[6:]}"
                if "open_interest" in endpoint:
                    yield (
                        [
                            {
                                "symbol": "SYN",
                                "expiration": "2025-12-19",
                                "strike": "100.000",
                                "right": "call",
                                "open_interest": "50",
                                "timestamp": f"{d}T06:30:00.000",
                            }
                        ],
                        now_ns,
                    )
                elif "eod" in endpoint:
                    yield (
                        [
                            {
                                "symbol": "SYN",
                                "expiration": "2025-12-19",
                                "strike": "100.000",
                                "right": "call",
                                "timestamp": f"{d}T16:00:00.000",
                                "underlying_timestamp": f"{d}T12:59:58.000",
                                "underlying_price": "100",
                                "gamma": "0.02",
                                "implied_vol": "0.25",
                                "volume": "10",
                                "theta": "-0.05",
                            }
                        ],
                        now_ns,
                    )
                else:
                    yield (
                        [
                            {
                                "symbol": "SYN",
                                "expiration": "2025-12-19",
                                "strike": "100.000",
                                "right": "call",
                                "timestamp": f"{d}T09:30:00.000",
                                "open": "1.10",
                                "high": "1.20",
                                "low": "1.05",
                                "close": "1.15",
                                "volume": "4",
                                "count": "1",
                            }
                        ],
                        now_ns,
                    )

        # First run: stop mid-backfill after 8 jobs to simulate service restart
        stop_first = Event()
        emitted_first = []

        def stop_after_batch(payload):
            emitted_first.append(payload)
            if payload.get("attempted", 0) >= 8:
                stop_first.set()

        with (
            research(fresh_base, cfg, write=True) as db,
            patch.object(option_runner, "Terminal", StubTerminal),
            patch.object(option_runner, "time_ns", return_value=now_ns),
            patch.object(
                stop_first,
                "wait",
                side_effect=AssertionError("backfill stalled before job 8"),
            ),
        ):
            first_stats = drain(
                db,
                cfg,
                fresh_base,
                stop_first,
                limit=4,
                follow=True,
                emit=stop_after_batch,
            )
            self.assertEqual(first_stats["attempted"], 8)
            mid_progress = backfill_progress(db, cfg, today)
            self.assertFalse(mid_progress["complete"])

        # Second run after restart: resumes from schedules cursor and drains all 6 trading days to 2025-11-24
        stop_second = Event()

        def stop_when_idle(_seconds):
            stop_second.set()
            return True

        with (
            research(fresh_base, cfg, write=True) as db,
            patch.object(option_runner, "Terminal", StubTerminal),
            patch.object(option_runner, "time_ns", return_value=now_ns),
            patch.object(stop_second, "wait", side_effect=stop_when_idle),
        ):
            second_stats = drain(
                db,
                cfg,
                fresh_base,
                stop_second,
                limit=50,
                follow=True,
                emit=lambda _: None,
            )
            self.assertEqual(second_stats["failures"], {})
            final_progress = backfill_progress(db, cfg, today)
            self.assertTrue(final_progress["complete"])
            self.assertEqual(final_progress["pending_historical"], 0)
            planned_days = [
                r[0]
                for r in db.execute(
                    "SELECT DISTINCT day FROM work ORDER BY day"
                ).fetchall()
            ]
            # 2025-11-24, 25, 26, 28 (27 Thanksgiving closed), 2025-12-01, 02
            self.assertEqual(
                planned_days,
                [
                    "2025-11-24",
                    "2025-11-25",
                    "2025-11-26",
                    "2025-11-28",
                    "2025-12-01",
                    "2025-12-02",
                ],
            )
            unfinished = db.execute(
                "SELECT count(*) FROM work WHERE state NOT IN ('done','empty','expired')"
            ).fetchone()[0]
            self.assertEqual(unfinished, 0)
            # Re-running schedule + backfill on completed range is a zero-work no-op
            schedule(db, cfg, today, now_ns)
            self.assertEqual(backfill(db, cfg, today, now_ns, batch_days=5), 0)

        # 3. Verify future-backoff retry backlog pauses backfill expansion at cap
        capped_cfg = replace(cfg, history_start="2025-11-03")
        with (
            research(fresh_base, capped_cfg, write=True) as db,
            patch.object(option_runner, "MAX_BACKFILL_PENDING", 2),
        ):
            with db:
                for idx in range(3):
                    db.execute(
                        """INSERT INTO work(day,root,kind,lo,hi,state,reason,next_ns)
                           VALUES('2025-11-20','SYN','ordered',?,?, 'retry','throttled',?)""",
                        (idx * 60_000, (idx + 1) * 60_000, now_ns + 3600 * 10**9),
                    )
            self.assertEqual(backfill(db, capped_cfg, today, now_ns, batch_days=2), 0)


if __name__ == "__main__":
    unittest.main()
