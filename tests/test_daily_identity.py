"""Admission parity for synthetic daily identities and pinned lineage."""

from datetime import date
from decimal import Decimal
import unittest

from fertile_finance.core.research_errors import ResearchError
from fertile_finance.data_layer.replay_session import (
    DailyQuote,
    FrozenSeries,
    ReplaySession,
)
from fertile_finance.data_layer.session_calendar import ID, immutable_lineage, sessions


class DailyIdentityTests(unittest.TestCase):
    def test_reference_indices_are_benchmarks_only(self):
        day = date(2024, 7, 3)
        stamp = sessions(day, day)[day]
        quote = DailyQuote(day, stamp, stamp, stamp, *([Decimal("10.00")] * 5))
        for symbol in ("SPX", "VIX", "VVIX", "XSP", "NDX", "RUT"):
            with self.subTest(symbol=symbol):
                self.assertIsNone(ID.fullmatch(f"{symbol}.XNYS"))
                self.assertIsNotNone(ID.fullmatch(f"{symbol}A.XNYS"))
                for asset_type in ("stock", "etf"):
                    invalid = FrozenSeries(
                        "asset", f"{symbol}.XNYS", asset_type, "fixture", 1, (quote,)
                    )
                    with self.assertRaises(ResearchError) as failure:
                        ReplaySession((invalid,), day, day)
                    self.assertEqual(failure.exception.code, "invalid_instrument")
                index = FrozenSeries(
                    "benchmark", f"{symbol}.INDEX", "index", "fixture", 1, (quote,)
                )
                session = ReplaySession((index,), day, day)
                self.assertEqual(
                    session.daily("benchmark", index.instrument_id).rows, (quote,)
                )

    def test_mutable_lineage_tokens_are_never_valid_replay_labels(self):
        for label in (
            "feed:latest",
            "series#Current",
            "bars@LATEST",
            "x/current/v1",
            "data+LATEST%2F",
            "YFiNaNcE Daily",
        ):
            with self.subTest(label=label):
                self.assertFalse(immutable_lineage(label))
        for label in ("CurrentCapital", "archive2024/Latest2", "Recurrent V2", "XSPX"):
            with self.subTest(label=label):
                self.assertTrue(immutable_lineage(label))
