"""Offline DBN deliveries. Only network I/O and the request clock are replaced."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
import unittest
from unittest.mock import patch

import databento_dbn as dbn
from databento_dbn.metadata import MappingInterval

import test_ingest_databento as eq
from fertile_finance.data_layer import backfill, databento_feed as feed
from fertile_finance.data_layer import databento_store as storage
from fertile_finance.data_layer.history_partitions import MINUTE, canonical


@dataclass
class Interval:
    symbol: str
    start_date: date = eq.DAY
    end_date: date = eq.DAY + timedelta(days=1)


@dataclass
class Mapping:
    raw_symbol: str
    intervals: Sequence[MappingInterval]


def delivery(request, counts, **flags):
    daily = request["schema"] == "ohlcv-1d"
    symbols = request["symbol"].split(",")
    ids = {"EXAMPLE": 41, "SECOND": 42}
    mappings = [
        Mapping(symbol, [Interval(str(ids[symbol]))])
        for symbol in symbols
        if symbol not in flags.get("not_found", [])
    ]
    metadata = dbn.Metadata(
        dataset=request["dataset"],
        start=request["start_ns"],
        end=request["end_ns"],
        schema=dbn.Schema(request["schema"]),
        stype_in=dbn.SType("raw_symbol"),
        stype_out=dbn.SType("instrument_id"),
        symbols=symbols,
        mappings=mappings,
        **flags,
    )
    data = bytearray(bytes(metadata))
    for symbol, count in counts.items():
        for slot in range(count):
            msg = dbn.OHLCVMsg(
                rtype=dbn.RType.OHLCV_1D if daily else dbn.RType.OHLCV_1M,
                publisher_id=90 if daily else 95,
                instrument_id=ids[symbol],
                ts_event=request["start_ns"] + slot * MINUTE,
                open=12000000001,
                high=12000000004,
                low=12000000000,
                close=12000000003,
                volume=7,
            )
            data.extend(bytes(msg))
    return data


class Reconciliation(unittest.TestCase):
    def setUp(self):
        self.e = eq.Equities()
        self.addCleanup(self.e.doCleanups)
        self.e.setUp()
        self.e.cfg.update(
            credential=eq.write(self.e.base / "key", "synthetic"),
            history_start={"mini": str(eq.DAY)},
            unmetered_only=True,
        )
        self.now = eq.CLOSE + storage.DAY
        self.enterContext(patch.object(feed, "time_ns", side_effect=lambda: self.now))
        self.client = self.enterContext(patch.object(feed, "Historical")).return_value
        self.client.cost.return_value = b"0"

    def second(self):
        path = Path(self.e.cfg["definitions"])
        eq.write(
            path,
            path.read_text()
            + f"SECOND,XNAS,stock,2025-01-01,2025-07-03,{eq.SESSION.opens},d2\n",
        )

    def receive(self, counts, **flags):
        def download(_, request, output):
            output.write(delivery(request, counts, **flags))

        self.client.download.side_effect = download
        return self.e.ingest()

    def receipts(self, alias="mini"):
        with storage.store(self.e.base) as db:
            return [
                tuple(row)
                for row in db.execute(
                    """SELECT symbol,instrument,actual,expected,archive IS NOT NULL,reason
                       FROM received LEFT JOIN reconciliation USING(feed,day,symbol)
                       WHERE feed=? ORDER BY symbol""",
                    (self.e.history.series[alias].identity,),
                )
            ]

    def check_retry(self, symbol):
        storage.demand(self.e.base, self.e.mini, symbol, eq.DAY, 1000)
        self.now += 14 * MINUTE
        self.e.ingest()
        self.client.cost.assert_called_once()
        with storage.store(self.e.base) as db:
            self.assertIsNone(
                db.execute(
                    "SELECT 1 FROM imports WHERE feed=?", (self.e.mini.identity,)
                ).fetchone()
            )
        self.now += 6 * MINUTE
        self.assertEqual(self.receive({symbol: 210})["published"], 1)
        self.assertEqual(self.client.cost.call_args.args[1]["symbol"], symbol)
        self.e.ingest()
        self.assertEqual(self.client.cost.call_count, 2)
        self.assertTrue(all(r[4] and r[5] is None for r in self.receipts()))

    def test_mapped_silent_symbol_retries_without_archived_peer(self):
        self.second()
        self.assertEqual(self.receive({"EXAMPLE": 210})["published"], 1)
        self.assertEqual(
            self.receipts(),
            [
                ("EXAMPLE", 41, 210, 210, 1, None),
                ("SECOND", None, 0, 210, 0, "missing"),
            ],
        )
        self.check_retry("SECOND")

    def test_all_empty_is_unconfirmed_and_retries(self):
        self.assertEqual(self.receive({})["published"], 0)
        self.assertEqual(self.receipts(), [("EXAMPLE", None, 0, 210, 0, "missing")])
        self.assertIsNone(
            storage.resolve(self.e.base, self.e.history, "mini", "EXAMPLE", eq.DAY)
        )
        self.check_retry("EXAMPLE")

    def test_sparse_half_day_is_not_complete_and_replay_is_idempotent(self):
        self.assertEqual(self.receive({"EXAMPLE": 209})["published"], 0)
        self.assertEqual(self.receipts(), [("EXAMPLE", 41, 209, 210, 0, "incomplete")])
        self.check_retry("EXAMPLE")

    def test_native_rows_can_close_an_empty_reservation_without_redownload(self):
        self.receive({})
        for slots, reason in [(range(1), "incomplete"), (range(1, 210), None)]:
            with storage.store(self.e.base) as db:
                storage.stage(
                    db,
                    self.e.mini,
                    self.e.history.secret,
                    (eq.minute(i) for i in slots),
                    now=self.now,
                )
            self.assertEqual(self.receipts()[0][-1], reason)
        self.now += 20 * MINUTE
        self.assertEqual(self.e.ingest()["published"], 1)
        self.client.cost.assert_called_once()

    def test_partial_metadata_excludes_even_present_rows_of_failed_symbol(self):
        self.second()
        result = self.receive({"EXAMPLE": 210, "SECOND": 1}, partial=["SECOND"])
        self.assertEqual(result["published"], 1)
        self.assertEqual(self.receipts()[1], ("SECOND", None, 0, 210, 0, "partial"))
        self.check_retry("SECOND")

    def test_not_found_does_not_block_another_symbol(self):
        self.second()
        self.assertEqual(
            self.receive({"EXAMPLE": 210}, not_found=["SECOND"])["published"], 1
        )
        self.assertEqual(self.receipts()[1], ("SECOND", None, 0, 210, 0, "not_found"))
        self.check_retry("SECOND")

    def test_unknown_metadata_rejection_keeps_batch_untrusted(self):
        with self.assertRaisesRegex(ValueError, "unexpected EQUS delivery"):
            self.receive({"EXAMPLE": 210}, partial=["OUTSIDE"])
        self.assertEqual(self.receipts(), [("EXAMPLE", None, 0, 210, 0, "unavailable")])

    def test_quote_failure_survives_another_product_success(self):
        self.client.cost.side_effect = backfill.ProviderError("synthetic", 422)
        with self.assertRaises(backfill.ProviderError):
            self.e.ingest()
        self.client.download.assert_not_called()
        self.client.cost.side_effect = None
        self.e.cfg["history_start"]["daily"] = str(eq.DAY)
        self.assertEqual(self.receive({"EXAMPLE": 1})["published"], 1)
        self.assertEqual(self.receipts("daily"), [("EXAMPLE", 41, 1, 1, 1, None)])
        self.assertEqual(self.receipts(), [("EXAMPLE", None, 0, 210, 0, "unavailable")])

    def test_legacy_success_markers_cannot_hide_unreceived_symbol(self):
        self.second()
        with storage.store(self.e.base, create=True) as db:
            group = sha256(canonical([str(eq.DAY), ["EXAMPLE", "SECOND"]])).hexdigest()
            db.executemany(
                "INSERT INTO imports VALUES(?,?)",
                [(self.e.mini.identity, key) for key in (group, f"roster-1:{eq.DAY}")],
            )
        self.assertEqual(self.receive({"EXAMPLE": 210})["published"], 1)
        self.assertEqual(self.receipts()[1][-1], "missing")
        self.now += 20 * MINUTE
        self.assertEqual(self.receive({"SECOND": 210})["published"], 1)
        self.assertEqual(self.client.cost.call_args.args[1]["symbol"], "SECOND")

    def test_retries_cannot_starve_unattempted_symbols_or_bypass_crash_guard(self):
        path = Path(self.e.cfg["definitions"])
        group = [f"A{n:03d}" for n in range(128)]
        eq.write(
            path,
            path.read_text()
            + "".join(
                f"{name},XNAS,stock,2025-01-01,2025-07-03,{eq.SESSION.opens},d2\n"
                for name in group
            ),
        )
        self.e.cfg["history_start"] = {}
        self.e.ingest()

        def scheduled(db):
            request = feed._next_request(
                db, self.e.history.secret, self.e.mini, eq.DAY, self.now
            )
            assert request
            symbols = request[2]["symbol"]
            assert isinstance(symbols, str)
            return symbols.split(",")

        with storage.store(self.e.base) as db:
            self.assertEqual(scheduled(db), group)
            storage.reserve(
                db, self.e.mini, self.e.history.secret, eq.DAY, group, self.now
            )
            self.assertEqual(scheduled(db), ["EXAMPLE"])
            self.now += 20 * MINUTE
            self.assertEqual(scheduled(db), ["EXAMPLE", *group[:-1]])
        storage.demand(self.e.base, self.e.mini, group[-1], eq.DAY, 1000)
        with storage.store(self.e.base) as db:
            self.assertEqual(scheduled(db)[:2], [group[-1], "EXAMPLE"])
