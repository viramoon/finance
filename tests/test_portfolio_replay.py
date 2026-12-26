from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import (
    Decimal,
    Inexact,
    ROUND_DOWN,
    ROUND_UP,
    Rounded,
    getcontext,
    localcontext,
)
import unittest

from fertile_finance.data_layer.replay_session import (
    DailyQuote,
    FrozenSeries,
    ReplaySession,
)
from fertile_finance.runtime.portfolio_backtest import (
    PortfolioAsset,
    PortfolioConfig,
    TargetWeights,
    UniverseSnapshot,
    run_portfolio_backtest,
)
from fertile_finance.research_catalog import ResearchError, nyse, sessions


class PortfolioReplayTests(unittest.TestCase):
    def setUp(self):
        self.start = date(2024, 11, 27)
        self.end = date(2024, 12, 4)
        self.closes = sessions(self.start, self.end)

    def archive(self, symbol, quotes):
        bars = []
        for (day, when), quote in zip(self.closes.items(), quotes, strict=True):
            if quote is None:
                row = DailyQuote(day, when, when, when, None, None, None, None, None)
            else:
                opening, closing, volume = map(Decimal, quote)
                row = DailyQuote(
                    day,
                    when,
                    when,
                    when,
                    opening,
                    max(opening, closing),
                    min(opening, closing),
                    closing,
                    volume,
                )
            bars.append(row)
        return FrozenSeries(
            "asset",
            f"{symbol}.XNYS",
            "stock",
            "synthetic.one",
            1,
            tuple(bars),
            sparse=True,
        )

    def convert(self, history, *, reviewed=True):
        session = ReplaySession([history], self.start, self.end)
        return PortfolioAsset.from_session(
            session, history.instrument_id, raw_split_free_reviewed=reviewed
        )

    def test_zero_volume_fixture_uses_dataset_kind_instead_of_license_name(self):
        source = self.archive("TEST", [("100.00", "100.00", "0")] * len(self.closes))

        def enable(series):
            return PortfolioAsset.from_session(
                ReplaySession([series], self.start, self.end),
                series.instrument_id,
                raw_split_free_reviewed=True,
                fixture_zero_volume=True,
            )

        fixture = enable(replace(source, license_id="synthetic-local"))
        self.assertEqual(fixture.bars[0].volume.as_decimal(), Decimal(0))
        with self.assertRaisesRegex(ResearchError, "require synthetic inputs"):
            enable(replace(source, data_kind="historical", license_id="synthetic"))

    def test_catalog_source_bars_run_with_raw_prices_and_quote_gaps(self):
        alpha = self.archive(
            "ALPHA",
            (
                ("100.00000", "100.00", "200"),
                ("101.37", "103.25", "200"),
                None,
                ("106.10", "106.80", "0"),
                ("108.00", "108.00", "200"),
            ),
        )
        beta = self.archive("BETA", [("200.00", "200.00", "200")] * len(self.closes))
        assets = tuple(self.convert(history) for history in (alpha, beta))
        first, half_day, missing, zero, last = self.closes
        assert isinstance(alpha.rows[2], DailyQuote)
        assert isinstance(alpha.rows[1], DailyQuote)
        self.assertIsNone(alpha.rows[2].close)
        self.assertEqual(alpha.rows[1].close, Decimal("103.25"))
        self.assertEqual(assets[0].bars[1].close.as_decimal(), Decimal("103.25"))
        self.assertEqual(
            [bar.ts_event for bar in assets[0].bars],
            [self.closes[day] for day in (first, half_day, zero, last)],
        )
        self.assertEqual(assets[0].bars[2].volume.as_decimal(), Decimal(0))
        self.assertEqual(
            datetime.fromtimestamp(assets[0].bars[1].ts_event // 10**9, timezone.utc),
            datetime(2024, 11, 29, 18, tzinfo=timezone.utc),
        )

        opening = int(nyse().schedule.loc[str(first), "open"].value)
        members = (alpha.instrument_id, beta.instrument_id)
        result = run_portfolio_backtest(
            assets=assets,
            universe=(UniverseSnapshot(first, opening, members),),
            start=self.start,
            end=self.end,
            targets=(
                TargetWeights(
                    first, self.closes[first], dict.fromkeys(members, Decimal("0.20"))
                ),
            ),
            config=PortfolioConfig(
                fill_timing="next_close", initial_cash=Decimal("1000.00")
            ),
        )
        self.assertEqual(
            [(fill.instrument_id, fill.price, fill.fill_ts) for fill in result.fills],
            [
                (alpha.instrument_id, Decimal("103.25"), self.closes[half_day]),
                (beta.instrument_id, Decimal("200.00"), self.closes[half_day]),
            ],
        )
        self.assertEqual(
            result.input_manifest,
            ReplaySession((alpha, beta), self.start, self.end).manifest,
        )
        with self.assertRaisesRegex(ResearchError, "Native bars differ"):
            run_portfolio_backtest(
                assets=(replace(assets[0], bars=assets[0].bars[:-1]), assets[1]),
                universe=(UniverseSnapshot(first, opening, members),),
                start=self.start,
                end=self.end,
                targets=(TargetWeights(first, self.closes[first], {}),),
            )
        self.assertIsNone(result.equity[missing])
        self.assertIsNone(result.equity[zero])
        self.assertEqual(result.equity[last], Decimal("1009.50"))
        self.assertIn(
            (missing, "missing_price"), [(gap.date, gap.kind) for gap in result.gaps]
        )
        self.assertIn(
            (zero, "zero_volume"), [(gap.date, gap.kind) for gap in result.gaps]
        )
        self.assertEqual(result.longest_sample["coverage"], "insufficient")
        self.assertEqual(result.longest_sample["missing_sessions"], 2)

    def test_archived_conversion_preserves_prices_volume_and_caller_context(self):
        quote = ("123456789.17", "123456790.01", "128068426")
        history = self.archive("LARGE", [quote] * len(self.closes))
        expected = self.convert(history)
        self.assertEqual(expected.bars[0].close.as_decimal(), Decimal(quote[1]))
        self.assertEqual(expected.bars[0].volume.as_decimal(), Decimal(quote[2]))

        for precision, rounding in ((6, ROUND_UP), (1, ROUND_DOWN)):
            with (
                self.subTest(precision=precision, rounding=rounding),
                localcontext() as caller,
            ):
                caller.prec = precision
                caller.rounding = rounding
                caller.Emin, caller.Emax = -2, 2
                caller.traps[Inexact] = caller.traps[Rounded] = True
                caller.flags[Rounded] = True
                before = str(caller)
                actual = self.convert(history)
                self.assertIs(getcontext(), caller)
                self.assertEqual(str(caller), before)
                self.assertEqual(actual, expected)
            self.assertEqual(
                actual.instrument.to_dict(actual.instrument),
                expected.instrument.to_dict(expected.instrument),
            )
            self.assertEqual(
                [bar.to_dict(bar) for bar in actual.bars],
                [bar.to_dict(bar) for bar in expected.bars],
            )

    def test_archived_split_and_reference_index_are_rejected(self):
        history = self.archive("TEST", [("100.00", "100.00", "200")] * len(self.closes))
        for changes, error in (
            (dict(corporate_actions="split"), "invalid_source"),
            (dict(price_basis="split_adjusted"), "invalid_source"),
            (
                dict(asset_type="index", instrument_id="TEST.INDEX"),
                "invalid_instrument",
            ),
            (dict(instrument_id="TEST.ARCA"), "invalid_instrument"),
            (dict(currency="EUR"), "invalid_source"),
        ):
            with self.subTest(changes=changes):
                with self.assertRaises(ResearchError) as raised:
                    self.convert(replace(history, **changes))
                self.assertEqual(raised.exception.code, error)

    def test_unreviewed_adjusted_late_and_lossy_quotes_are_rejected(self):
        history = self.archive("TEST", [("100.00", "100.00", "200")] * len(self.closes))
        with self.assertRaisesRegex(ResearchError, "raw price review"):
            self.convert(history, reviewed=False)
        bar = history.rows[0]
        assert isinstance(bar, DailyQuote)
        variants = (
            (replace(bar, available_ns=bar.close_ns - 1), "invalid_bar"),
            (replace(bar, close_ns=bar.close_ns + 1), "invalid_bar"),
            (replace(bar, close=Decimal("100.001")), "invalid_bar"),
            (replace(bar, volume=Decimal("200.5")), "invalid_bar"),
            (replace(bar, volume=Decimal("1e20")), "invalid_bar"),
            (replace(bar, open=Decimal("1e20"), high=Decimal("1e20")), "invalid_bar"),
        )
        for variant, error in variants:
            with self.subTest(variant=variant):
                with self.assertRaises(ResearchError) as raised:
                    self.convert(replace(history, rows=(variant,)))
                self.assertEqual(raised.exception.code, error)
