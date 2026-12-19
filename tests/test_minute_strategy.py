"""Deterministic synthetic windows, votes, risk states and regular sessions."""

from copy import deepcopy
from decimal import Decimal, localcontext
import json
import unittest

from fertile_finance.domain.minute_strategy import (
    Candle,
    MinuteEvaluator,
    MinutePlan,
    factors,
)
from fertile_finance.runtime.minute_session import MinuteClock, MINUTE
from fertile_finance.runtime.paper_feed import timestamp


def document() -> dict:
    def vote(op, threshold):
        return dict(at_least=1, rules=[dict(factor="x", op=op, threshold=threshold)])

    leg = dict(
        id="unit",
        shares=2,
        entry=vote("gt", "1.25"),
        exit=vote("lt", "-1"),
        stop_bps=200,
        trail_bps=150,
        take_bps=300,
        max_hold_bars=4,
        cooldown_bars=2,
    )
    return dict(
        apiVersion="fertile.finance/paper-strategy/v1",
        kind="PaperStrategy",
        metadata=dict(id="test.minute", version="1.2.3", title="合成场景"),
        spec=dict(
            instrument_id="TEST.ARCA",
            asset="etf",
            factors={"x": {"use": "return_bps", "bars": 2}},
            sleeves=[leg],
            risk=dict(
                max_shares=3,
                max_position_usd="450.00",
                min_volume="1",
                max_range_bps=500,
                max_gap_bps=500,
                max_drawdown_bps=1000,
                max_entries_per_session=4,
                open_delay_bars=0,
                flatten_before_close=2,
            ),
        ),
    )


def raw():
    return json.dumps(document(), ensure_ascii=False).encode()


def candle(price, *, start=None, volume=100, high=None, low=None):
    price = Decimal(price)
    if start is None:
        start = price
    return Candle(
        Decimal(start),
        Decimal(high if high is not None else max(start, price)),
        Decimal(low if low is not None else min(start, price)),
        price,
        Decimal(volume),
    )


class FactorTests(unittest.TestCase):
    def test_all_factors_use_closed_window_and_precision(self):
        names = "return efficiency breakout drawdown vwap_distance volume_ratio range_position true_range money_flow downside slope rsi".split()
        definitions = {key: {"use": key + "_bps", "bars": 2} for key in names}
        bars = [
            candle(100),
            candle(102, high=104, low=100),
            candle(101, high=103, low=99, volume=200),
        ]
        self.assertEqual(set(factors(definitions, bars[:2]).values()), {None})
        with localcontext() as ctx:
            ctx.prec = 5
            actual = factors(definitions, bars)
        self.assertEqual(
            actual,
            {
                "return": Decimal(100),
                "efficiency": Decimal("3333.33333333"),
                "breakout": Decimal("-288.46153846"),
                "drawdown": Decimal("-98.03921569"),
                "vwap_distance": Decimal("-32.89473684"),
                "volume_ratio": Decimal("20000"),
                "range_position": Decimal("4000"),
                "true_range": Decimal("396.03960396"),
                "money_flow": Decimal("0"),
                "downside": Decimal("49.01960784"),
                "slope": Decimal("-98.52216749"),
                "rsi": Decimal("6666.66666667"),
            },
        )
        self.assertEqual(factors(definitions, [candle(1)] + bars), actual)

    def test_zero_denominator_is_missing_not_signal_and_no_float_rounding(self):
        definitions = {
            x: dict(use=x + "_bps", bars=1)
            for x in [
                "range_position",
                "vwap_distance",
                "money_flow",
                "return",
                "volume_ratio",
                "rsi",
            ]
        }
        values = factors(definitions, [candle(4, volume=0), candle(4, volume=0)])
        self.assertIsNone(values["range_position"])
        for key in ("vwap_distance", "money_flow", "volume_ratio"):
            self.assertIsNone(values[key])
        self.assertEqual(values["rsi"], 5000)
        self.assertEqual(
            factors(definitions, [candle("1"), candle("1.000000000001")])["return"],
            Decimal("0.00000001"),
        )

    def test_early_close_and_missing_regular_bar(self):
        clock = MinuteClock()
        early = timestamp("2024-11-29T18:00:00Z")
        self.assertEqual(clock.advance(early - MINUTE), ("2024-11-29", 209, 1))
        self.assertEqual(clock.advance(early), ("2024-11-29", 210, 0))
        monday = timestamp("2024-12-02T14:31:00Z")
        self.assertEqual(clock.advance(monday), ("2024-12-02", 1, 389))
        with self.assertRaises(ValueError):
            clock.advance(monday + 2 * MINUTE)
        with self.assertRaises(ValueError):
            clock.advance(timestamp("2024-12-03T14:31:00Z"))
        with self.assertRaises(ValueError):
            MinuteClock().advance(early + MINUTE)


class RiskTests(unittest.TestCase):
    def setUp(self):
        self.spec = document()["spec"]
        self.risk = self.spec["risk"]
        self.leg = self.spec["sleeves"][0]
        self.engine = MinuteEvaluator(MinutePlan("TEST.ARCA", "b" * 64, 3, self.spec))
        self.i = 0

    def tick(self, price, *, day="a", left=30, **kw):
        self.i += 1
        decision = self.engine.evaluate(
            candle(price, **kw), self.i * MINUTE, day, self.i, left
        )
        return None if decision is None else decision.target_shares

    def prime(self):
        self.assertEqual([self.tick(p) for p in (100, 100, 101)], [None, None, 2])

    def reason(self):
        return self.engine.evidence["sleeves"][0]["reason"]

    def test_explicit_flatten_even_on_early_close_while_warming(self):
        self.assertEqual(self.tick(100, left=2), 0)
        self.assertIn("session_flatten", self.engine.evidence["reasons"])
        self.assertIsNone(self.tick(100, day="b"))
        self.assertEqual(self.engine.evidence["warmed"], 1)

    def test_loss_cooldown_reentry_count_and_session_reset(self):
        self.risk["max_entries_per_session"] = 1
        self.prime()
        self.assertEqual(self.tick(98), 0)
        self.assertEqual(self.reason(), "stop_loss")
        for price in (100, 101):
            self.assertEqual(self.tick(price), 0)
            self.assertEqual(self.reason(), "cooldown")
            self.assertEqual(self.engine.evidence["sleeves"][0]["held"], 0)
        self.assertEqual(self.tick(102), 0)
        self.assertEqual(self.reason(), "entry_limit")
        self.assertEqual(
            [self.tick(p, day="b") for p in (100, 100, 101)], [None, None, 2]
        )

    def test_exit_veto_and_cross_rearm(self):
        self.leg["entry"]["rules"][0]["op"] = "cross_up"
        self.leg["exit"]["rules"][0].update(op="gte", threshold="1.25")
        self.assertEqual(
            [self.tick(p) for p in (100, 100, 100, 101)], [None, None, 0, 0]
        )
        self.assertEqual(self.reason(), "exit_priority")
        self.leg["exit"]["rules"][0].update(op="lt", threshold="-1")
        self.assertEqual([self.tick(p) for p in (102, 100, 103)], [0, 0, 2])

    def test_trailing_profit_time_and_position_caps(self):
        self.prime()
        self.assertEqual(self.tick(103), 2)
        self.assertEqual(self.tick(101), 0)
        self.assertEqual(self.reason(), "trailing_stop")
        self.assertEqual(
            [self.tick(p, day="b") for p in (100, 100, 101, 105)], [None, None, 2, 0]
        )
        self.assertEqual(self.reason(), "take_profit")
        self.leg["max_hold_bars"] = 1
        self.assertEqual(
            [self.tick(p, day="c") for p in (100, 100, 101, 101)], [None, None, 2, 0]
        )
        self.assertEqual(self.reason(), "holding_limit")

    def test_priority_retained_first_then_partial_entry_and_zero_capacity(self):
        second = deepcopy(self.leg)
        second["id"] = "another"
        self.spec["sleeves"].append(second)
        self.assertEqual([self.tick(p) for p in (100, 100, 101)], [None, None, 3])
        self.assertEqual([r["shares"] for r in self.engine.evidence["sleeves"]], [2, 1])
        self.assertIn("target_cap", self.engine.evidence["reasons"])
        self.risk["max_position_usd"] = "204.00"
        self.assertEqual(self.tick(102), 2)
        self.assertEqual(self.engine.evidence["sleeves"][1]["reason"], "target_cap")
        self.risk["max_position_usd"] = "100.00"
        self.assertEqual(self.tick(102), 0)
        self.assertEqual(self.reason(), "target_cap")

    def test_drawdown_latches_and_hour_filters_keep_exits(self):
        self.prime()
        self.assertEqual(self.tick(90), 0)
        self.assertEqual(self.tick(101), 0)
        self.assertIn("session_drawdown", self.engine.evidence["reasons"])
        for day, price, kwargs, reason in [
            ("b", 101, dict(volume=0), "volume_floor"),
            ("c", 101, dict(high=109), "range_shock"),
            ("d", 106, {}, "gap_shock"),
            ("e", 101, dict(left=2), "session_flatten"),
        ]:
            self.tick(100, day=day)
            self.tick(100, day=day)
            self.assertEqual(self.tick(price, day=day, **kwargs), 0)
            self.assertIn(reason, self.engine.evidence["reasons"])
            self.assertNotIn("session_drawdown", self.engine.evidence["reasons"])

    def test_missing_volume_window_blocks_even_when_other_vote_passes(self):
        self.spec["factors"]["v"] = dict(use="volume_ratio_bps", bars=2)
        self.leg["entry"]["rules"].append(dict(factor="v", op="gte", threshold="0"))
        self.tick(100, volume=0)
        self.tick(100, volume=0)
        self.assertEqual(self.tick(101), 0)
        self.assertIn("missing_factor", self.engine.evidence["reasons"])
