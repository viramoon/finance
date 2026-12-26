"""Closed sessions and exact offline daily replay, using invented prices."""

from calendar import timegm
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog
from fertile_finance.data_layer.historical_equity import (
    EQUITY_INSTRUMENTS,
    equity_daily_closes,
    equity_sessions,
)
from fertile_finance.data_layer.historical_pull import pull_bars


SYMBOLS = ("QQQ", "SPY", "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA")
EXACT_CLOSE = "101.1234567890123456"
JULY_2 = date.fromisoformat("2024-07-02")
JULY_3 = date.fromisoformat("2024-07-03")
JULY_4 = date.fromisoformat("2024-07-04")
JULY_5 = date.fromisoformat("2024-07-05")


def ns(value):
    return timegm(datetime.fromisoformat(value).utctimetuple()) * 1_000_000_000


class FixtureSource:
    name = "offline"
    spec = "1-DAY-LAST"
    window_ns = 31 * 86400 * 10**9

    def __init__(self, when):
        self.when = when
        self.calls = []

    def instrument(self, symbol):
        return EQUITY_INSTRUMENTS[symbol]

    def expected(self, start, end):
        return equity_daily_closes(start, end).values()

    def backfill(self, symbol, start, end):
        self.calls.append((symbol, start, end))
        if not start <= self.when <= end:
            return []
        return [
            {
                "instrument": self.instrument(symbol),
                "ts_ns": self.when,
                "open": "100",
                "high": "102",
                "low": "99",
                "close": EXACT_CLOSE,
                "volume": "1234567",
            }
        ]


class HistoricalEquityTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.close = ns("2024-07-03T17:00:00+00:00")
        self.source = FixtureSource(self.close)

    def test_nine_equities_replay_exact_ohlcv_through_parquet(self):
        report = pull_bars(
            self.root, self.source, SYMBOLS, self.close, self.close, now_ns=self.close
        )
        self.assertEqual(report["status"], "complete")
        catalog = ParquetDataCatalog(
            self.root / "catalog" / "historical" / self.source.name / self.source.spec
        )
        self.assertEqual(len(self.source.calls), 9)
        for symbol in SYMBOLS:
            instrument = f"{symbol}.{'ARCA' if symbol == 'SPY' else 'XNAS'}"
            self.assertEqual(
                report["instruments"][instrument]["watermark_ns"], self.close
            )
            (bar,) = catalog.bars(bar_types=[f"{instrument}-1-DAY-LAST-EXTERNAL"])
            self.assertEqual((bar.ts_event, bar.ts_init), (self.close, self.close))
            self.assertEqual(
                (bar.open.as_decimal(), bar.high.as_decimal(), bar.low.as_decimal()),
                (100, 102, 99),
            )
            self.assertEqual(bar.close.as_decimal(), Decimal(EXACT_CLOSE))
            self.assertEqual(bar.volume.as_decimal(), Decimal(1234567))

    def test_calendar_uses_dst_and_early_close_and_skips_holidays(self):
        self.assertEqual(
            list(equity_sessions(JULY_2, JULY_5)),
            [
                (
                    JULY_2,
                    ns("2024-07-02T13:30:00+00:00"),
                    ns("2024-07-02T20:00:00+00:00"),
                ),
                (
                    JULY_3,
                    ns("2024-07-03T13:30:00+00:00"),
                    ns("2024-07-03T17:00:00+00:00"),
                ),
                (
                    JULY_5,
                    ns("2024-07-05T13:30:00+00:00"),
                    ns("2024-07-05T20:00:00+00:00"),
                ),
            ],
        )
        self.assertEqual(
            list(equity_sessions(date(2024, 11, 28), date(2024, 12, 1))),
            [
                (
                    date(2024, 11, 29),
                    ns("2024-11-29T14:30:00+00:00"),
                    ns("2024-11-29T18:00:00+00:00"),
                ),
            ],
        )
        opens = ns("2024-07-03T13:30:00+00:00")
        close = ns("2024-07-03T17:00:00+00:00")
        self.assertEqual(equity_daily_closes(opens, close - 1), {})
        self.assertEqual(equity_daily_closes(close, close), {JULY_3: close})

    def test_unclosed_and_holiday_windows_make_no_request(self):
        for start, end, now in [
            (self.close - 10**9, self.close, self.close - 1),
            (
                ns("2024-07-04T00:00:00+00:00"),
                ns("2024-07-04T23:59:59+00:00"),
                ns("2024-07-05T00:00:00+00:00"),
            ),
        ]:
            report = pull_bars(self.root, self.source, ["QQQ"], start, end, now_ns=now)
            self.assertIsNone(report["instruments"]["QQQ.XNAS"]["watermark_ns"])
        self.assertEqual(self.source.calls, [])

    def test_empty_windows_allow_later_replay_to_publish(self):
        first_ns = ns("2024-05-31T20:00:00+00:00")
        report = pull_bars(
            self.root, self.source, ["AAPL"], first_ns, self.close, now_ns=self.close
        )
        self.assertEqual(report["status"], "gaps_remaining")
        status = report["instruments"]["AAPL.XNAS"]
        self.assertEqual(status["scanned_through_ns"], self.close)
        self.assertEqual(status["gaps"][0]["start_ns"], first_ns)
        catalog = (
            self.root / "catalog" / "historical" / self.source.name / self.source.spec
        )
        self.assertEqual(
            [bar.ts_event for bar in ParquetDataCatalog(catalog).bars()], [self.close]
        )
