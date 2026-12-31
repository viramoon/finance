"""Synthetic, offline EQUS deliveries and private replica volumes."""

from datetime import date
from decimal import Decimal, localcontext
import json
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
from time import time_ns
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fertile_finance.core.epoch import EPOCH
from fertile_finance.core.market_protocol import AssetKind
from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.data_layer.ingest_archive import (
    plan_minutes,
    read_sessions,
    decode_session_frames,
)
from fertile_finance.data_layer.source_plan import Access, Request, SUMMARY_DAILY, MINI
from fertile_finance.data_layer import databento as equity
from fertile_finance.data_layer import databento_feed as feed
from fertile_finance.data_layer import databento_store as storage
from fertile_finance.data_layer.databento_hot import HotCache, SECOND, price
from fertile_finance.data_layer.history_archive import History, _locked
from fertile_finance.data_layer.history_partitions import MINUTE, Series, sessions
from fertile_finance.data_layer.research_bars import Need, Sources

DAY = date(2025, 7, 3)
(SESSION,) = sessions(DAY, DAY)
CLOSE = SESSION.closes


def write(path, contents):
    path.write_text(contents if isinstance(contents, str) else json.dumps(contents))
    path.chmod(0o600)
    return str(path)


def product(name):
    return dict(
        source="databento",
        product="equs.mini" if name == "mini" else "equs.summary",
        channel="bars.1d" if name == "daily" else "bars.1m",
        license="synthetic",
        version="v1",
        basis="raw_unadjusted",
        record_local=True,
        derive_non_display=True,
        archive_remote=True,
        backup_personal_drive=True,
    )


def minute(n, volume=7):
    return dict(
        dataset="EQUS.MINI",
        symbol="EXAMPLE",
        instrument_id=41,
        ts_event=SESSION.opens + n * MINUTE,
        open=12000000001,
        high=12000000004,
        low=12000000000,
        close=12000000003,
        volume=volume,
    )


def second(symbol, n):
    return dict(
        minute(0), schema="ohlcv-1s", symbol=symbol, ts_event=SESSION.opens + n * SECOND
    )


class Equities(unittest.TestCase):
    def setUp(self):
        from history_health import supervisor

        supervisor(self)
        self.base = Path(self.enterContext(TemporaryDirectory()))
        self.config = self.base / "config"
        storage_paths = dict(
            primary=str(self.base / "first"), backup=str(self.base / "second")
        )
        for path in storage_paths.values():
            Path(path).mkdir(mode=0o700)
        series = {name: product(name) for name in ("mini", "summary", "daily")}
        history = write(
            self.base / "history",
            dict(
                version=1,
                cache=str(self.base / "cache"),
                max_bytes=1048576,
                storage=storage_paths,
                catalog_key=secrets.token_hex(32),
                series=series,
            ),
        )
        self.cfg: dict = dict(
            version=1,
            history=history,
            series=["mini", "daily"],
            definitions=write(
                self.base / "defs.csv",
                f"symbol,venue,asset,since,until,available_ns,version\nEXAMPLE,XNYS,etf,2025-01-01,2025-07-03,{SESSION.opens},d1\n",
            ),
            actions=write(
                self.base / "actions.csv",
                f"symbol,day,action,factor,available_ns,version\nEXAMPLE,{DAY},split,0.500000001,{CLOSE},a1\n",
            ),
        )
        self.history = History(Path(history))
        self.mini = self.history.series["mini"]
        self.summary = self.history.series["summary"]
        self.daily = self.history.series["daily"]

    def ingest(self):
        write(self.config, self.cfg)
        return equity.run(self.base, self.config)

    def test_distinct_streams_exact_prices_daily_and_dual_copies(self):
        files = []
        for alias, volume in (("mini", 17), ("daily", 777)):
            dataset = self.history.series[alias].product.upper()
            rows = [minute(i, volume) for i in range(210)]
            if alias == "daily":
                rows = [dict(rows[0], ts_event=(DAY - EPOCH).days * storage.DAY)]
            lines = [",".join(rows[0])]
            for row in rows:
                row["dataset"] = dataset
                lines.append(",".join(map(str, row.values())))
            files.append(
                dict(
                    series=alias,
                    path=write(self.base / f"{alias}.csv", "\n".join(lines)),
                )
            )
        self.cfg["files"] = files
        with localcontext() as ctx:
            ctx.prec = 3
            self.assertEqual(self.ingest(), dict(bars=211, published=2, hot=0))
        self.assertEqual(self.ingest(), dict(bars=0, published=0, hot=0))
        self.assertFalse((self.base / "minutes-v1.sqlite").exists())
        src = Sources(self.base, self.history, None)
        native = src.resolve(
            Need("databento", "EXAMPLE", DAY, "1d", "equs.summary"), None, time_ns()
        )
        assert native is not None
        self.assertEqual(native.metadata["expected"], 1)
        self.assertEqual([row["volume"] for row in native.rows], ["777"])
        dataset, volume = "equs.mini", "17"
        need = Need("databento", "EXAMPLE", DAY, "1m", dataset)
        data = src.resolve(need, None, time_ns())
        self.assertIsNotNone(data)
        assert data is not None
        self.assertEqual(data.metadata["dataset"], dataset)
        self.assertEqual(data.metadata["basis"], "raw_unadjusted")
        rows = list(data.rows)
        self.assertEqual(len(rows), 210)
        self.assertEqual(rows[0]["volume"], volume)
        self.assertEqual(rows[0]["open"], "12.000000001")
        grants = [
            Access(f, LicensePolicy("synthetic", False, False, False, True), True)
            for f in (SUMMARY_DAILY, MINI)
        ]
        request = Request(
            "EXAMPLE.XNYS",
            AssetKind.ETF,
            DAY,
            DAY,
            time_ns(),
            feed=MINI,
            basis="raw_unadjusted",
        )
        with (
            patch.object(self.history, "_fetch", side_effect=AssertionError),
            patch.object(self.history, "published", side_effect=AssertionError),
            patch.object(feed, "Historical", side_effect=AssertionError),
        ):
            plan = plan_minutes(
                self.base,
                self.history,
                request,
                access=grants,
                checked_ns=time_ns(),
            )
            ((partition, frames),) = read_sessions(
                self.base,
                self.history,
                request.key,
                DAY,
                DAY,
                plan=plan,
                access=grants,
            )
            self.assertEqual(partition.series.product, dataset)
            self.assertEqual(decode_session_frames(frames)[0][571]["volume"], volume)
        for folder in ("first", "second"):
            self.assertEqual(len(list((self.base / folder).rglob("*.parquet"))), 2)
        with storage.store(self.base) as db:
            self.assertFalse(db.execute("SELECT 1 FROM bars").fetchall())

    def test_summary_minute_rejected_before_sdk_or_import(self):
        self.cfg.update(
            series=["summary"], history_start={"summary": str(DAY)}, unmetered_only=True
        )
        with patch.object(feed, "sdk", side_effect=AssertionError):
            with self.assertRaisesRegex(ValueError, "wrong Databento series"):
                self.ingest()
        self.assertFalse((self.base / storage.STORE).exists())
        with self.assertRaises(ValueError):
            Need("databento", "EXAMPLE", DAY, "1m", "equs.summary")
        with self.assertRaisesRegex(ValueError, "outside_lifecycle"):
            storage.key(self.mini, "EXAMPLE", date(2023, 3, 27))
        self.assertEqual(
            storage.key(self.mini, "EXAMPLE", date(2023, 3, 28))[1], "2023-03-28"
        )

    def test_first_closed_bar_reads_either_venue_spelling_without_changing_identity(
        self,
    ):
        from fertile_finance.runtime.account_signals import _bars
        from fertile_finance.runtime.execution_checks import Halt

        venues = (("XNYS", "NYSE"), ("XNAS", "NASDAQ"), ("ARCX", "ARCA"))
        roster = Path(self.cfg["definitions"])
        text = roster.read_text().splitlines()[0] + "\n"
        rows = []
        for pair in venues:
            for venue in pair:
                symbol = "S" + venue
                text += f"{symbol},{venue},etf,2025-01-01,,{SESSION.opens},d1\n"
                rows.append(dict(minute(0), symbol=symbol))
        write(roster, text)
        self.ingest()
        now = SESSION.opens + MINUTE
        with storage.store(self.base) as db:
            storage.stage(db, self.mini, self.history.secret, rows, now=now)
            for pair in venues:
                for stored in pair:
                    symbol = "S" + stored
                    args = (db, self.mini.identity, SESSION, now, 1)
                    results = [
                        _bars(*args, f"{symbol}.{venue}", "etf") for venue in pair
                    ]
                    self.assertEqual(results[0], results[1])
                    self.assertEqual(results[0][0][0].volume, 7)
                    mismatch = "XNAS" if "XNAS" not in pair else "XNYS"
                    with self.assertRaisesRegex(Halt, "source_unavailable"):
                        _bars(*args, f"{symbol}.{mismatch}", "etf")
                    with self.assertRaisesRegex(Halt, "source_unavailable"):
                        _bars(*args, f"{symbol}.{stored}", "stock")
                    self.assertEqual(
                        db.execute(
                            "SELECT venue FROM received WHERE symbol=?", (symbol,)
                        ).fetchone()[0],
                        stored,
                    )

    def test_point_in_time_evidence_delisting_and_damage(self):
        self.ingest()
        with storage.store(self.base) as db:
            for day, as_of in [(DAY, SESSION.opens - 1), (date(2025, 7, 7), CLOSE)]:
                with self.assertRaisesRegex(ValueError, "unlisted"):
                    storage.definition(db, self.history.secret, "EXAMPLE", day, as_of)

        def factors(cutoff):
            return equity.actions(
                self.base, self.history, "EXAMPLE", DAY, version="a1", as_of=cutoff
            )

        self.assertEqual(factors(CLOSE - 1), [])
        self.assertEqual(factors(CLOSE)[0]["factor"], "0.500000001")
        with storage.store(self.base) as db:
            db.execute("UPDATE actions SET factor='1'")
        with self.assertRaisesRegex(ValueError, "damaged"):
            factors(CLOSE)

    def test_never_complete_one_stream_with_the_other_or_use_unapproved_series(self):
        self.ingest()
        with storage.store(self.base) as db:
            storage.stage(
                db,
                self.mini,
                self.history.secret,
                [minute(i) for i in range(209)],
                now=CLOSE,
            )
            with self.assertRaises(ValueError):
                storage.stage(
                    db,
                    self.summary,
                    self.history.secret,
                    [dict(minute(209), dataset="EQUS.SUMMARY")],
                    now=time_ns(),
                )
        self.assertIsNone(
            equity.resolve(self.base, self.history, "mini", "EXAMPLE", DAY)
        )
        with self.assertRaises(ValueError):
            equity.resolve(self.base, self.history, "summary", "EXAMPLE", DAY)
        for row in (
            dict(minute(0), volume=1),
            dict(minute(0), instrument_id=9),
            dict(minute(0), dataset="EQUS.SUMMARY"),
            dict(minute(0), publisher_id=90),
            {k: v for k, v in minute(0).items() if k != "dataset"},
        ):
            with self.assertRaises(ValueError), storage.store(self.base) as db:
                storage.stage(db, self.mini, self.history.secret, [row], now=CLOSE)
        large = 9_007_199_254_740_993
        self.assertEqual(price(large), "9007199.254740993")
        with storage.store(self.base) as db:
            storage.stage(
                db, self.mini, self.history.secret, [minute(209, large)], now=CLOSE
            )
            data = db.execute(
                "SELECT values_json FROM bars WHERE slot=209 AND feed=?",
                (self.mini.identity,),
            ).fetchone()
            self.assertEqual(json.loads(data[0])["volume"], str(large))
        for value in (Decimal("1"), True, 2**63 - 1, "-1", "1.0"):
            with self.assertRaises(ValueError):
                price(value)
        with self.assertRaises(ValueError):
            storage.check(
                Series.approved(dict(product("mini"), basis="split_adjusted"))
            )

    def test_request_expiry_priority_and_sealed_or_staged_reuse(self):
        self.ingest()
        now = time_ns()
        with patch.object(storage, "time_ns", return_value=now):
            for alias in ("mini", "daily"):
                series = self.history.series[alias]
                for who, weight, ttl in [("normal", 300, 4), ("urgent", 900, 2)]:
                    equity.demand(
                        self.base,
                        series,
                        "EXAMPLE",
                        DAY,
                        weight,
                        who,
                        expires_ns=now + ttl * storage.DAY,
                    )
        storage.release(self.base, "urgent")
        storage.release(self.base, "urgent")
        with storage.store(self.base) as db:
            remaining = list(db.execute("SELECT task,priority,expires FROM interest"))
            self.assertEqual(
                [tuple(row) for row in remaining],
                [("normal", 300, now + 4 * storage.DAY)] * 2,
            )
            today = feed._next_request(db, self.history.secret, self.mini, DAY, CLOSE)
            self.assertIsNotNone(today)
            self.assertIsNone(
                feed._next_request(db, self.history.secret, self.daily, DAY, CLOSE)
            )
            storage.stage(
                db,
                self.mini,
                self.history.secret,
                [minute(i) for i in range(210)],
                now=CLOSE,
            )
            self.assertIsNone(
                feed._next_request(db, self.history.secret, self.mini, DAY, now)
            )
        self.assertEqual(self.ingest()["published"], 1)
        equity.demand(self.base, self.mini, "EXAMPLE", DAY, 1000, "new")
        with storage.store(self.base) as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM interest WHERE feed=?", (self.mini.identity,)
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM interest").fetchone()[0], 1
            )

    def test_research_is_local_and_never_authorizes_payment(self):
        self.ingest()
        equity.demand(self.base, self.mini, "EXAMPLE", DAY, 600, "task")
        with patch.object(feed, "sdk"), patch.object(feed, "Historical") as client:
            client.return_value.cost.return_value = b"0.000001"
            with self.assertRaisesRegex(ValueError, "payment_required"):
                feed.collect(
                    self.base,
                    self.history.secret,
                    self.mini,
                    DAY,
                    b"synthetic",
                    unmetered_only=True,
                )
            client.return_value.download.assert_not_called()
        equity.cancel(self.base, "task")
        with storage.store(self.base) as db:
            self.assertFalse(db.execute("SELECT 1 FROM interest").fetchall())
        with _locked(self.base / "databento.lock"), self.assertRaises(BlockingIOError):
            self.ingest()
        self.cfg["credential"] = write(self.base / "key", "synthetic")
        self.cfg["history_start"] = {"mini": str(DAY)}
        with patch.object(feed, "Historical") as client:
            with self.assertRaisesRegex(ValueError, "unmetered"):
                self.ingest()
            self.cfg["unmetered_only"] = True
            with (
                patch.object(feed, "sdk", side_effect=RuntimeError),
                self.assertRaises(RuntimeError),
            ):
                self.ingest()
            client.assert_not_called()

    def test_included_download_consumes_the_dated_roster_and_resumes(self):
        self.cfg["credential"] = write(self.base / "key", "synthetic")
        self.cfg["history_start"] = {"mini": str(DAY)}
        self.cfg["unmetered_only"] = True
        with (
            patch.object(feed, "sdk"),
            patch.object(feed, "Historical") as client,
            patch.object(feed, "dbn", return_value=[minute(i) for i in range(210)]),
        ):
            client.return_value.cost.return_value = b"0.00000"
            self.assertEqual(self.ingest()["published"], 1)
            _, request = client.return_value.cost.call_args.args
            self.assertEqual(
                request,
                dict(
                    dataset="EQUS.MINI",
                    symbol="EXAMPLE",
                    start_ns=SESSION.opens,
                    end_ns=CLOSE,
                    schema="ohlcv-1m",
                ),
            )
            self.assertEqual(self.ingest()["published"], 0)
            client.return_value.download.assert_called_once()

    def test_grant_revocation_between_zero_quote_and_download_stops_request(self):
        self.cfg["credential"] = write(self.base / "key", "synthetic")
        self.cfg["history_start"] = {"mini": str(DAY)}
        self.cfg["unmetered_only"] = True

        def revoke(*args):
            write(self.config, {})
            return b"0"

        with patch.object(feed, "sdk"), patch.object(feed, "Historical") as client:
            client.return_value.cost.side_effect = revoke
            with self.assertRaisesRegex(RuntimeError, "authorization changed"):
                self.ingest()
            client.return_value.download.assert_not_called()

    def test_follow_updates_definitions_and_newly_arrived_files(self):
        path = self.base / "batch.csv"
        self.cfg["files"] = [dict(path=str(path), series="mini")]
        write(self.config, self.cfg)
        guard = equity._Guard()
        cfg, history, selected, _, hot = equity._settings(self.base, self.config, guard)
        with storage.store(self.base, create=True):
            pass
        cache = {}

        def cycle():
            return equity._inputs(
                self.base, cfg, history, selected, hot, cache, guard, True
            )

        self.assertEqual(cycle()["bars"], 0)
        ref = self.base / "defs.csv"
        write(
            ref, ref.read_text() + f"NEXT,XNYS,stock,2025-01-01,,{SESSION.opens},d2\n"
        )
        row = dict(minute(0), symbol="NEXT")
        write(path, ",".join(row) + "\n" + ",".join(map(str, row.values())) + "\n")
        self.assertEqual(cycle()["bars"], 1)
        self.assertEqual(cycle()["bars"], 0)

    def test_hot_only_approved_recent_symbols_eviction_and_protection(self):
        params = dict(symbols=["AAA", "BBB"], hot_sessions=1, max_bytes=100000)
        for override in [
            dict(archive_remote=True),
            dict(hot_sessions=6),
            dict(symbols=["ALL_SYMBOLS"]),
            dict(max_bytes=0),
            dict(symbols=["A" + str(i) for i in range(33)]),
        ]:
            with self.assertRaises(ValueError):
                HotCache(self.base, self.mini, dict(params, **override))
        for schema in ("bars.1s", "mbp-1", "tbbo", "trades"):
            with self.assertRaises(ValueError):
                Series.approved(dict(product("mini"), channel=schema))
        cache = HotCache(self.base, self.mini, params)

        def put(symbol, i):
            return cache.write(symbol, "ohlcv-1s", DAY, [second(symbol, i)], now=CLOSE)

        def read(symbol):
            return list(cache.read(symbol, "ohlcv-1s", DAY, now=CLOSE))

        for symbol in ("ALL_SYMBOLS", "CCC"):
            with self.assertRaises(ValueError):
                put(symbol, 0)
        size = put("AAA", 0)
        cache = HotCache(self.base, self.mini, dict(params, max_bytes=size + 100))
        put("BBB", 1)
        self.assertEqual(read("AAA"), [])
        self.assertEqual(read("BBB")[0]["open"], "12.000000001")
        cache = HotCache(
            self.base, self.mini, dict(params, max_bytes=size + 100, protected=["BBB"])
        )
        with self.assertRaisesRegex(ValueError, "pinned"):
            put("AAA", 0)
        self.assertEqual(len(read("BBB")), 1)
        cache = HotCache(self.base, self.mini, params)
        cache.trim(now=CLOSE + 4 * storage.DAY)
        self.assertEqual(read("BBB"), [])

    def test_live_approved_top_only_and_quote_side(self):
        self.ingest()
        live = dict(
            series="mini", schemas=["ohlcv-1m", "tbbo"], symbols=["ALL_SYMBOLS"]
        )
        for schema in ("mbo", "mbp-10", "ohlcv-1s"):
            with self.assertRaises(ValueError):
                feed.live_config(self.mini, dict(live, schemas=["ohlcv-1m", schema]))
        top = SimpleNamespace(
            bid_px=12345678901, ask_px=12345678903, bid_sz=9, ask_sz=7
        )
        tick = SimpleNamespace(
            rtype="mbp-1",
            instrument_id=41,
            publisher_id=95,
            ts_event=SESSION.opens + 1,
            side="B",
            action="T",
            sequence=1,
            price=12345678903,
            size=4,
            levels=[top],
        )
        bar = SimpleNamespace(**minute(0), rtype="ohlcv-1m", publisher_id=95)
        observations = []
        hot = HotCache(
            self.base,
            self.mini,
            dict(symbols=["EXAMPLE"], hot_sessions=2, max_bytes=100000),
        )
        with (
            patch.object(feed, "sdk") as sdk,
            patch.object(feed, "time_ns", return_value=CLOSE),
            patch(
                "fertile_finance.data_layer.databento_hot.time_ns", return_value=CLOSE
            ),
        ):
            stream = sdk.return_value.Live.return_value
            invalid_tick = SimpleNamespace(**{**vars(tick), "price": -1})
            invalid_bar = SimpleNamespace(**{**vars(bar), "open": -1})
            stream.__iter__.return_value = iter([invalid_tick, tick, invalid_bar, bar])
            stream.symbology_map = {41: "EXAMPLE"}
            feed.stream(
                self.base,
                self.mini,
                self.history.secret,
                live,
                b"synthetic",
                hot,
                lambda *args: observations.append(args),
            )
        self.assertEqual(len(observations), 1)
        self.assertEqual(observations[0][2]["aggressor"], "B")
        with storage.store(self.base) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM bars").fetchone()[0], 1)
        (quote,) = hot.read("EXAMPLE", "tbbo", DAY, now=CLOSE)
        self.assertEqual(quote["bid"], "12.345678901")
        self.assertEqual(quote["ask_size"], "7")
        self.assertFalse(equity.ready(self.base, self.mini, "EXAMPLE", DAY))

    def test_local_latest_is_private_current_and_reconnect_clears_it(self):
        guard = equity._Guard()

        def read(series=None):
            return equity.latest(self.base, series or self.mini, "EXAMPLE", "tbbo")

        def event(ts):
            return dict(ts_event=ts, sequence=6, bid="12.000000001", ask="12.000000003")

        with patch(
            "fertile_finance.data_layer.databento_l1.time_ns", return_value=CLOSE
        ) as clock:
            with equity.book(self.base, self.mini, guard) as push:
                self.assertIsNone(read())
                push("EXAMPLE", "tbbo", event(CLOSE))
                push("EXAMPLE", "tbbo", event(CLOSE - SECOND))
                first = read()
                assert first is not None
                self.assertEqual(first["quote"]["ts_event"], str(CLOSE))
                self.assertEqual(first["quote"]["bid"], "12.000000001")
                self.assertIsNone(
                    read(Series.approved(dict(product("mini"), license="unrelated")))
                )
                with self.assertRaises(ValueError):
                    read(self.summary)
                clock.return_value = CLOSE + 6 * SECOND
                self.assertIsNone(read())
            self.assertIsNone(read())
            with equity.book(self.base, self.mini, guard) as push:
                self.assertIsNone(read())
                push("EXAMPLE", "tbbo", event(CLOSE + 6 * SECOND))
                second_read = read()
                assert second_read is not None
                self.assertNotEqual(second_read["generation"], first["generation"])
                guard.close()
                self.assertIsNone(read())
        self.assertFalse((self.base / "databento-l1.sock").exists())

    def test_hot_csv_must_not_relabel_minutes_or_depth_as_fine_l1(self):
        hot = HotCache(
            self.base,
            self.mini,
            dict(symbols=["AAA"], hot_sessions=1, max_bytes=100000),
        )
        for schema, extra in (
            ("ohlcv-1s", dict(rtype=33)),
            ("mbp-1", dict(rtype="mbp-10")),
            ("tbbo", dict(bid_px_01="1")),
            ("trades", dict(rtype="mbo")),
        ):
            with self.assertRaisesRegex(ValueError, "wrong hot observation"):
                hot.write(
                    "AAA",
                    schema,
                    DAY,
                    [dict(second("AAA", 0), schema=schema, **extra)],
                    now=CLOSE,
                )
        self.assertEqual(list(hot.root.glob("*.parquet")), [])

    def test_invalid_first_live_bar_does_not_claim_identity(self):
        self.ingest()
        live = dict(series="mini", schemas=["ohlcv-1m"], symbols=["EXAMPLE"])
        frames = [
            SimpleNamespace(**minute(i), rtype="ohlcv-1m", publisher_id=95)
            for i in range(210)
        ]
        invalid = SimpleNamespace(
            **{**vars(frames[0]), "open": -1, "instrument_id": 99}
        )
        with (
            patch.object(feed, "sdk") as sdk,
            patch.object(feed, "time_ns", return_value=CLOSE),
        ):
            stream = sdk.return_value.Live.return_value
            stream.__iter__.return_value = iter([invalid, *frames, *frames])
            stream.symbology_map = {41: "EXAMPLE", 99: "EXAMPLE"}
            feed.stream(
                self.base, self.mini, self.history.secret, live, b"synthetic", None
            )
        with storage.store(self.base) as db:
            self.assertEqual(
                tuple(
                    db.execute(
                        "SELECT instrument,actual,expected FROM received"
                    ).fetchone()
                ),
                (41, 210, 210),
            )
            with self.assertRaisesRegex(ValueError, "identity changed"):
                storage.stage(
                    db,
                    self.mini,
                    self.history.secret,
                    [dict(minute(0), instrument_id=99)],
                    now=CLOSE,
                )

    def test_overlapping_hot_inputs_replay_and_repopulate_after_eviction(self):
        path = self.base / "hot.csv"
        self.cfg["series"] = ["mini"]
        self.cfg["hot"] = dict(
            symbols=["EXAMPLE", "OTHER"], hot_sessions=1, max_bytes=1_000_000
        )
        self.cfg["files"] = [dict(series="mini", schema="ohlcv-1s", path=str(path))]

        def submit(symbol, slots):
            rows = [second(symbol, n) for n in slots]
            write(
                path,
                "\n".join(
                    [
                        ",".join(rows[0]),
                        *(",".join(map(str, row.values())) for row in rows),
                    ]
                ),
            )
            with patch(
                "fertile_finance.data_layer.databento_hot.time_ns", return_value=CLOSE
            ):
                return self.ingest()["hot"]

        def read():
            hot = HotCache(self.base, self.mini, self.cfg["hot"])
            return [
                (r["ts_event"] - SESSION.opens) // SECOND
                for r in hot.read("EXAMPLE", "ohlcv-1s", DAY, now=CLOSE)
            ]

        self.assertEqual(submit("EXAMPLE", [0, 2]), 2)
        self.assertEqual(submit("EXAMPLE", [0, 2]), 0)
        chunk = next((self.base / "databento-hot-v1").glob("*.parquet"))
        self.cfg["hot"]["max_bytes"] = chunk.stat().st_size + 100
        submit("OTHER", [0, 2])
        self.assertEqual(read(), [])
        self.cfg["hot"]["max_bytes"] = 1_000_000
        self.assertEqual(submit("EXAMPLE", [0, 2]), 2)
        submit("EXAMPLE", [0, 2, 5])
        submit("EXAMPLE", [1, 2, 3])
        self.assertEqual(read(), [0, 1, 2, 3, 5])
        hot = HotCache(self.base, self.mini, self.cfg["hot"])
        hot.write(
            "EXAMPLE",
            "ohlcv-1s",
            DAY,
            [dict(second("EXAMPLE", 2), volume=123)],
            now=CLOSE,
        )
        with self.assertRaisesRegex(ValueError, "conflicting hot"):
            read()
        tick = dict(
            second("EXAMPLE", 0),
            schema="trades",
            price=12000000000,
            size=1,
            action="T",
            side="B",
        )
        for seq in (2, 1, 2):
            hot.write("EXAMPLE", "trades", DAY, [dict(tick, sequence=seq)], now=CLOSE)
        self.assertEqual(
            [r["sequence"] for r in hot.read("EXAMPLE", "trades", DAY, now=CLOSE)],
            [1, 2],
        )

    def test_delisted_partition_cannot_starve_a_healthy_archive(self):
        defs = Path(self.cfg["definitions"])
        write(
            defs,
            defs.read_text()
            + f"VALID,XNYS,etf,2025-01-01,2025-07-03,{SESSION.opens},d1\n",
        )
        rows = [
            dict(minute(i), symbol=symbol)
            for symbol in ("EXAMPLE", "VALID")
            for i in range(210)
        ]
        lines = [",".join(rows[0]), *(",".join(map(str, row.values())) for row in rows)]
        self.cfg["files"] = [
            dict(series="mini", path=write(self.base / "minutes.csv", "\n".join(lines)))
        ]
        with (
            patch.object(equity, "_publish", side_effect=OSError("interrupted")),
            self.assertRaises(OSError),
        ):
            self.ingest()
        write(
            defs,
            defs.read_text()
            + f"EXAMPLE,XNYS,etf,2025-01-01,2025-06-30,{SESSION.opens + 1},d2\n",
        )
        self.assertEqual(self.ingest()["published"], 1)
        self.assertEqual(self.ingest()["published"], 0)
        with storage.store(self.base) as db:
            self.assertEqual(
                tuple(
                    db.execute("SELECT symbol,reason FROM archive_review").fetchone()
                ),
                ("EXAMPLE", "unlisted"),
            )
            self.assertEqual(
                db.execute(
                    "SELECT symbol FROM received WHERE archive IS NOT NULL"
                ).fetchone()[0],
                "VALID",
            )
        self.assertIsNotNone(
            storage.resolve(self.base, self.history, "mini", "VALID", DAY)
        )
        write(
            defs,
            defs.read_text()
            + f"EXAMPLE,XNYS,etf,2025-01-01,2025-07-03,{SESSION.opens + 2},d1\n",
        )
        self.assertEqual(self.ingest()["published"], 1)
        self.assertEqual(self.ingest()["published"], 0)

    def test_sealing_preserves_twenty_ordinary_slots_with_overlapping_tasks(self):
        self.ingest()
        with storage.store(self.base) as db:
            for i in range(125):
                symbol = f"A{i:03d}" if i < 100 else f"Z{i:03d}"
                key = (self.mini.identity, str(DAY), symbol)
                db.execute(
                    """INSERT INTO received(feed,day,symbol,bound_ns,expected,actual)
                       VALUES(?,?,?,1,210,210)""",
                    key,
                )
                if i < 100:
                    db.executemany(
                        "INSERT INTO interest VALUES(?,?,?,?,?,?)",
                        [
                            (*key, task, priority, 2**63 - 1)
                            for task, priority in [("first", 300), ("second", 600)]
                        ],
                    )
        with patch.object(equity, "resolve", return_value=True) as sealed:
            guard = equity._Guard()
            try:
                self.assertEqual(
                    equity._publish(self.base, self.history, "mini", guard), 100
                )
                symbols = [call.args[3] for call in sealed.call_args_list]
                self.assertEqual(len(set(symbols)), 100)
                self.assertEqual(sum(name.startswith("Z") for name in symbols), 20)
            finally:
                guard.close()

    def test_reviewed_batch_does_not_monopolize_urgent_capacity(self):
        self.ingest()
        with storage.store(self.base) as db:
            for i in range(101):
                symbol = f"BAD{i:03d}" if i < 100 else "VALID"
                key = (self.mini.identity, str(DAY), symbol)
                db.execute(
                    """INSERT INTO received(feed,day,symbol,bound_ns,expected,actual)
                       VALUES(?,?,?,1,210,210)""",
                    key,
                )
                db.execute(
                    "INSERT INTO interest VALUES(?,?,?,'task',?,?)",
                    (*key, 101 - i, 2**63 - 1),
                )

        def resolve(base, history, alias, symbol, day):
            if symbol != "VALID":
                raise storage.ListingConflict("unlisted")
            return True

        with patch.object(equity, "resolve", side_effect=resolve) as sealed:
            guard = equity._Guard()
            try:
                self.assertEqual(
                    equity._publish(self.base, self.history, "mini", guard), 0
                )
                self.assertEqual(
                    equity._publish(self.base, self.history, "mini", guard), 1
                )
                self.assertEqual(sealed.call_count, 101)
            finally:
                guard.close()

    def test_disconnect_commits_accepted_tail_and_closes_stream(self):
        self.ingest()
        live = dict(series="mini", schemas=["ohlcv-1m"], symbols=["EXAMPLE"])

        def frames():
            yield SimpleNamespace(**minute(0), rtype="ohlcv-1m", publisher_id=95)
            raise ConnectionError("synthetic interruption")

        with (
            patch.object(feed, "sdk") as sdk,
            patch.object(feed, "time_ns", return_value=CLOSE),
        ):
            stream = sdk.return_value.Live.return_value
            stream.__iter__.return_value = frames()
            stream.symbology_map = {41: "EXAMPLE"}
            with self.assertRaises(ConnectionError):
                feed.stream(
                    self.base, self.mini, self.history.secret, live, b"synthetic", None
                )
            stream.terminate.assert_called_once()
        with storage.store(self.base) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM bars").fetchone()[0], 1)
