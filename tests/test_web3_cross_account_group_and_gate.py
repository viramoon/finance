"""Offline gate acceptance. All cash, accounts and exchange events are synthetic."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
from decimal import Decimal as D
import json
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from fertile_finance.core.web3_types import (
    CryptoInstrumentSpec,
    Web3Environment,
    Web3RiskError,
    Web3VenueProduct,
)
from fertile_finance.domain.cross_account_group import (
    AccountSlotLedger,
    CrossAccountRiskProfile,
    StablecoinValuationPolicy,
    StrategyAccountGroup,
)
from fertile_finance.runtime.web3_execution_gate import Web3ExecutionGate, Web3Order

NOW = 1_700_000_000_000_000_000
HL = Web3VenueProduct.HYPERLIQUID_PERP
BN = Web3VenueProduct.BINANCE_USDM
OP = ("tester", "offline check", NOW)


def slot(alias, product=HL, environment=Web3Environment.SIMULATE):
    spec = CryptoInstrumentSpec(
        instrument_id="SYN",
        venue_product=product,
        base_asset="SYN",
        quote_asset=product.settlement_currency,
        settlement_currency=product.settlement_currency,
        tick_size=D("0.01"),
        step_size=D("0.01"),
        min_qty=D("0.01"),
        min_notional=D("1"),
        maker_fee_rate=D("-0.001"),
        taker_fee_rate=D("0.001"),
        max_leverage=D(3) if product.is_perpetual else D(1),
        maintenance_margin_rate=D("0.05") if product.is_perpetual else D(0),
    )
    account = AccountSlotLedger(alias, spec, environment, D(120), spec.max_leverage)
    account.update_mark(D(100))
    return account


def group_of(*slots, name="desk", archetype="market_making", **limits):
    profile = CrossAccountRiskProfile(
        max_unhedged_notional_usd=D(500),
        max_unhedged_duration_ns=1_000_000_000,
        max_net_inventory_usd=D(1000),
        margin_warn_ratio_bps=D(1000),
        margin_derisk_ratio_bps=D(500),
        max_quote_age_ns=100,
        max_drawdown_bps=D(500),
    )
    valuation = StablecoinValuationPolicy(max_fx_age_ns=10)
    return StrategyAccountGroup(
        name, archetype, slots, replace(profile, **limits), valuation
    )


def enable(gate, group):
    gate.set_group_execution_enabled(group.group_id, True, *OP)
    for alias in group.slots:
        gate.set_slot_execution_enabled(alias, True, *OP)


def order(
    ref, alias="left", side="buy", price: int | D = 100, qty: int | D = 1, **options
):
    return Web3Order(ref, alias, side, D(price), D(qty), NOW, **options)


class Web3GateTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "gate.sqlite3"
        self.gate = Web3ExecutionGate(self.path)

    def tearDown(self):
        self.gate.close()

    def register(self, group):
        self.gate.register_group(group)
        enable(self.gate, group)
        return group

    @contextmanager
    def blocked(self, code):
        with self.assertRaises(Web3RiskError) as caught:
            yield
        self.assertEqual(caught.exception.code, code)

    def test_all_environments_require_explicit_group_and_each_slot(self):
        self.assertEqual(
            {env.value for env in Web3Environment},
            {"live", "paper", "testnet", "simulate"},
        )
        for env in Web3Environment:
            with self.subTest(environment=env):
                a, b = f"{env}_a", f"{env}_b"
                g = group_of(
                    slot(a, HL, env),
                    slot(b, BN, env),
                    name=f"{env}_group",
                    archetype="spread_arb",
                )
                pair = (order(a, a), order(b, b, "sell"))
                self.gate.register_group(g)
                for scope, key in (("slot", a), ("group", g.group_id), ("slot", b)):
                    self.assertFalse(self.gate.execution_enabled(scope, key))
                    with self.blocked("execution_disabled"):
                        self.gate.reserve_paired_legs(g, pair, NOW)
                    self.assertEqual(self.gate.pending(g), ())
                    if scope == "group":
                        self.gate.set_group_execution_enabled(key, True, *OP)
                    else:
                        self.gate.set_slot_execution_enabled(key, True, *OP)
                self.gate.reserve_paired_legs(g, pair, NOW)
                self.assertCountEqual(self.gate.pending(g), pair)

    def test_strict_order_fill_and_control_inputs(self):
        g = self.register(group_of(slot("left")))
        bid = order("bid", post_only=True)
        self.gate.reserve_maker_quotes(g, [bid], NOW)
        for bad in (False, 1.0):
            for field in ("price", "qty", "observed_ns"):
                with self.subTest(field=field, value=bad), self.assertRaises(TypeError):
                    replace(bid, **{field: bad})
            with self.assertRaises(TypeError):
                self.gate.set_slot_execution_enabled(
                    "left", True, "tester", "check", bad
                )
            with self.assertRaises(TypeError):
                self.gate.reserve_hedge_leg(g, order("new"), bad)
            for field in ("qty", "price", "now_ns", "fee"):
                fill: dict[str, object] = dict(
                    qty=D(1), price=D(100), now_ns=NOW, fee=D(0)
                )
                fill[field] = bad
                with self.subTest(field=field, value=bad), self.assertRaises(TypeError):
                    self.gate.record_fill(g, "bid", "trade", **fill)
        self.assertEqual(self.gate.pending(g), (bid,))
        self.assertEqual(g.slots["left"].position_qty, D(0))

    def test_dispatch_rechecks_immutable_profile_and_member_binding(self):
        g = self.register(group_of(slot("left")))
        bid = order("bid", post_only=True)
        self.gate.reserve_maker_quotes(g, [bid], NOW)
        self.gate.check_dispatch(g, bid)
        original = g.profile
        g.profile = replace(original, max_quote_age_ns=original.max_quote_age_ns + 1)
        with self.blocked("binding_changed"):
            self.gate.check_dispatch(g, bid)
        g.profile = original
        account = g.slots["left"]
        account.spec = replace(account.spec, tick_size=D("0.02"))
        with self.blocked("binding_changed"):
            self.gate.check_dispatch(g, bid)

    def test_failure_on_second_leg_leaves_only_append_only_audit(self):
        g = self.register(
            group_of(slot("left"), slot("right", BN), archetype="funding_arb")
        )
        pair = order("bid"), order("ask", "right", "sell")
        for code, second in (
            ("stale_quote", replace(pair[1], observed_ns=NOW - 101)),
            ("stale_quote", replace(pair[1], observed_ns=NOW + 1)),
            ("insufficient_margin", replace(pair[1], price=D(400))),
        ):
            with self.subTest(rejection=code):
                with self.blocked(code):
                    self.gate.reserve_paired_legs(g, (pair[0], second), NOW)
                self.assertEqual(self.gate.pending(g), ())
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone(), ("wal",))
            codes = db.execute(
                "SELECT code FROM web3_risk_audit_log WHERE group_id=? ORDER BY id DESC LIMIT 3",
                (g.group_id,),
            ).fetchall()
            self.assertEqual(
                codes, [("insufficient_margin",), ("stale_quote",), ("stale_quote",)]
            )
            for query in (
                "UPDATE web3_risk_audit_log SET code='tampered'",
                "DELETE FROM web3_risk_audit_log",
            ):
                with self.assertRaises(sqlite3.DatabaseError):
                    db.execute(query)
                db.rollback()
        self.gate.reserve_paired_legs(g, pair, NOW)
        self.assertCountEqual(self.gate.pending(g), pair)

    def test_atomic_stp_across_siblings_and_independent_groups(self):
        g = self.register(group_of(slot("left"), slot("right")))
        other = self.register(group_of(slot("third"), name="other"))
        ask = order("ask", "right", "sell", post_only=True)
        bid = order("bid", post_only=True)
        with self.blocked("self_trade_prevention_blocked"):
            self.gate.reserve_maker_quotes(g, (bid, ask), NOW)
        self.assertEqual(self.gate.pending(g), ())
        self.gate.reserve_maker_quotes(g, (ask,), NOW)
        with self.blocked("self_trade_prevention_blocked"):
            self.gate.reserve_hedge_leg(other, order("take", "third", price=101), NOW)
        self.gate.reserve_maker_quotes(g, (replace(bid, price=D(99)),), NOW)
        self.assertEqual(len(self.gate.pending(g)), 2)
        with self.blocked("self_trade_prevention_blocked"):
            self.gate.reserve_hedge_leg(other, order("hit", "third", "sell", 98), NOW)
        self.assertEqual(self.gate.pending(other), ())

    def test_stp_decodes_only_relevant_pending_orders_once(self):
        g = self.register(group_of(slot("left")))
        other = self.register(group_of(slot("other", BN), name="second"))
        self.gate.reserve_maker_quotes(
            other, [order("unrelated", "other", "sell", post_only=True)], NOW
        )
        self.gate.reserve_maker_quotes(g, [order("rest", post_only=True)], NOW)
        with patch(
            "fertile_finance.runtime.web3_execution_gate.json.loads", wraps=json.loads
        ) as decode:
            self.gate.reserve_maker_quotes(
                g,
                [
                    order("bid", post_only=True),
                    order("ask", side="sell", price=101, post_only=True),
                ],
                NOW,
            )
        self.assertEqual(
            [json.loads(call.args[0])["order_id"] for call in decode.call_args_list],
            ["rest"],
        )

    def test_stp_checks_best_price_across_groups_and_within_a_batch(self):
        g = self.register(group_of(slot("left")))
        other = self.register(group_of(slot("other"), name="second"))
        for side, other_side, worse in (("buy", "sell", 99), ("sell", "buy", 101)):
            with self.subTest(side=side):
                best = order(f"best_{side}", side=side, post_only=True)
                deep = order(f"deep_{side}", side=side, price=worse, post_only=True)
                cross = order(f"cross_{side}", side=other_side, post_only=True)
                with self.blocked("self_trade_prevention_blocked"):
                    self.gate.reserve_maker_quotes(g, (best, deep, cross), NOW)
                self.gate.reserve_maker_quotes(g, (best, deep), NOW)
                with self.blocked("self_trade_prevention_blocked"):
                    self.gate.reserve_maker_quotes(
                        other, (replace(cross, slot_id="other"),), NOW
                    )
                self.gate.release(g, best.order_id, NOW)
                self.gate.reserve_maker_quotes(
                    other, (replace(cross, slot_id="other"),), NOW
                )
                self.gate.release(g, deep.order_id, NOW)
                self.gate.release(other, cross.order_id, NOW)

    def test_one_side_fx_breaker_rejects_neutral_pair(self):
        g = self.register(
            group_of(slot("left"), slot("right", BN), archetype="spread_arb")
        )
        pair = order("bid"), order("ask", "right", "sell")
        g.valuation.update("USDT", D("0.98"), NOW)
        with self.blocked("stablecoin_depeg_breach"):
            self.gate.reserve_paired_legs(g, pair, NOW)
        g.valuation.update("USDT", D(1), NOW + 1)
        with self.blocked("stale_fx_quote"):
            self.gate.reserve_paired_legs(g, pair, NOW + 12)
        self.assertEqual(self.gate.pending(g), ())
        g.valuation.update("USDT", D(1), NOW + 12)
        self.gate.reserve_paired_legs(g, pair, NOW + 12)
        self.assertCountEqual(self.gate.pending(g), pair)

    def test_partial_fill_once_and_release_only_remainder(self):
        g = self.register(
            group_of(slot("left"), slot("right", BN), archetype="spread_arb")
        )
        bid = order("bid", post_only=True)
        self.gate.reserve_maker_quotes(g, (bid,), NOW)
        with self.blocked("duplicate_order"):
            self.gate.reserve_maker_quotes(g, (bid,), NOW)
        fill = (g, bid.order_id, "trade", D("0.4"), D(100), NOW + 1)
        self.assertTrue(self.gate.record_fill(*fill))
        self.assertFalse(self.gate.record_fill(*fill))
        with self.blocked("conflicting_fill"):
            self.gate.record_fill(g, bid.order_id, "trade", D("0.5"), D(100), NOW + 1)
        with self.blocked("inconsistent_fill"):
            self.gate.record_fill(
                g, bid.order_id, "overfill", D("0.61"), D(100), NOW + 1
            )
        self.assertEqual(g.slots["left"].maker_rebates_earned, D("0.04"))
        self.assertEqual(self.gate.pending(g), (replace(bid, qty=D("0.6")),))
        self.gate.release(g, bid.order_id, NOW + 2)
        self.assertEqual(g.net_base_delta()["SYN"], D("0.4"))
        hedge = order("hedge", "right", "sell", qty=D("0.4"))
        self.gate.reserve_hedge_leg(g, hedge, NOW + 3)
        self.assertTrue(
            self.gate.record_fill(g, "hedge", "offset", D("0.4"), D(100), NOW + 4)
        )
        self.assertEqual(g.net_base_delta()["SYN"], D(0))
        self.assertEqual(g.slots["right"].trading_fees_paid, D("0.04"))
        self.assertEqual(self.gate.pending(g), ())

    def test_slot_group_and_global_stops_return_orders_preserve_positions(self):
        g = self.register(group_of(slot("left"), slot("right", BN)))
        other = self.register(group_of(slot("third"), name="other"))
        g.slots["right"].record_fill("sell", D(1), D(100))
        bid = order("bid", post_only=True)
        third = order("third", "third", post_only=True)
        self.gate.reserve_maker_quotes(g, (bid,), NOW)
        self.gate.reserve_maker_quotes(other, (third,), NOW)
        for scope, key in (("slot", "right"), ("group", g.group_id), ("global", "*")):
            with self.subTest(scope=scope):
                cancel = self.gate.stop_new_orders(scope, key, *OP)
                self.assertCountEqual(
                    cancel, [bid, third] if scope == "global" else [bid]
                )
                self.assertTrue(self.gate.is_fenced(g))
                self.assertEqual(self.gate.is_fenced(other), scope == "global")
                with self.blocked("stop_new_orders"):
                    self.gate.reserve_hedge_leg(g, order("second"), NOW)
                self.assertEqual(self.gate.pending(g), (bid,))
                self.assertEqual(g.slots["right"].position_qty, D(-1))
                self.gate.clear_stop_new_orders(scope, key, *OP)
                self.assertFalse(self.gate.is_fenced(g))

    def test_cold_restart_resets_enables_but_keeps_fences_and_pending(self):
        g = self.register(group_of(slot("left"), slot("right", BN)))
        bid = order("bid", post_only=True)
        self.gate.reserve_maker_quotes(g, (bid,), NOW)
        self.gate.stop_new_orders("slot", "right", *OP)
        self.gate.close()
        self.gate = Web3ExecutionGate(self.path)
        self.assertFalse(self.gate.execution_enabled("group", g.group_id))
        for alias in g.slots:
            self.assertFalse(self.gate.execution_enabled("slot", alias))
        self.gate.register_group(g)
        self.assertEqual(self.gate.pending(g), (bid,))
        self.assertTrue(self.gate.is_fenced(g))
        self.gate.clear_stop_new_orders("slot", "right", *OP)
        with self.blocked("execution_disabled"):
            self.gate.reserve_hedge_leg(g, order("new"), NOW)
        self.gate.release(g, "bid", NOW + 1)
        self.assertFalse(self.gate.pending(g))

    def test_warning_on_short_blocks_even_the_profitable_long_but_allows_reductions(
        self,
    ):
        long, short = slot("left"), slot("right", BN)
        g = self.register(group_of(long, short, archetype="funding_arb"))
        for account, side in ((long, "buy"), (short, "sell")):
            account.record_fill(side, D(3), D(100), fee=D(0))
            account.update_mark(D(125))
        self.assertEqual(g.net_base_delta()["SYN"], D(0))
        self.assertTrue(g.reduce_only_warning)
        with self.blocked("reduce_only_warning"):
            self.gate.reserve_hedge_leg(g, order("grow", price=125), NOW)
        for account in (long, short):
            account.update_mark(D(130))
        (intent,) = g.derisk_intents()
        self.assertEqual((intent.long_slot_id, intent.short_slot_id), ("left", "right"))
        cut = intent.reduce_base_qty
        pair = (
            order("cut_long", "left", "sell", 130, cut, reduce_only=True),
            order("cut_short", "right", "buy", 130, cut, reduce_only=True),
        )
        self.gate.reserve_paired_legs(g, pair, NOW)
        for leg in pair:
            self.gate.record_fill(
                g, leg.order_id, leg.order_id, cut, D(130), NOW + 1, fee=D(0)
            )
        self.assertEqual(g.net_base_delta()["SYN"], D(0))
        self.assertFalse(g.reduce_only_warning)

    def test_drawdown_from_mtm_peak_above_starting_equity(self):
        account = slot("left")
        g = self.register(group_of(account))
        account.record_fill("buy", D(1), D(100), fee=D(0))
        account.update_mark(D(120))
        self.gate.reserve_maker_quotes(
            g, [order("bid", price=119, post_only=True)], NOW
        )
        self.gate.release(g, "bid", NOW + 1)
        account.update_mark(D(110))
        self.assertEqual(account.slot_equity, D(130))
        with self.blocked("max_drawdown_breached"):
            self.gate.reserve_maker_quotes(
                g, [order("new", price=109, post_only=True)], NOW + 2
            )
        self.assertEqual(self.gate.pending(g), ())

    def test_spot_sales_cannot_spend_inflight_purchases_or_resell_inventory(self):
        account = slot("left", Web3VenueProduct.BINANCE_SPOT)
        g = self.register(group_of(account))
        bid = order("bid", price=99, post_only=True)
        ask = order("ask", side="sell", price=101, post_only=True)
        with self.blocked("spot_short_forbidden"):
            self.gate.reserve_maker_quotes(g, (bid, ask), NOW)
        self.assertFalse(self.gate.pending(g))
        account.record_fill("buy", D(1), D(100))
        self.gate.reserve_maker_quotes(g, [ask], NOW)
        with self.blocked("spot_short_forbidden"):
            self.gate.reserve_maker_quotes(g, [replace(ask, order_id="resell")], NOW)
        self.assertEqual(self.gate.pending(g), (ask,))

    def test_one_sided_fill_risk_is_checked_even_for_balanced_ladders(self):
        g = self.register(group_of(slot("left"), max_net_inventory_usd=D(150)))
        bid = order("bid", price=99, qty=2, post_only=True)
        ask = order("ask", side="sell", price=101, qty=2, post_only=True)
        with self.blocked("max_net_inventory_exceeded"):
            self.gate.reserve_maker_quotes(g, (bid, ask), NOW)
        self.assertEqual(self.gate.pending(g), ())

    def test_each_asset_can_fill_independently_with_existing_quotes(self):
        left = slot("left")
        right = AccountSlotLedger(
            "right",
            replace(left.spec, base_asset="ALT", instrument_id="ALT"),
            left.environment,
            D(120),
            D(3),
        )
        right.update_mark(D(100))
        left.record_fill("buy", D(1), D(100), fee=D(0))
        right.record_fill("sell", D(1), D(100), fee=D(0))
        g = self.register(group_of(left, right, max_net_inventory_usd=D(250)))
        grow = order("grow", post_only=True)
        close = order("close", "right", post_only=True, reduce_only=True)
        with self.blocked("max_net_inventory_exceeded"):
            self.gate.reserve_maker_quotes(g, (grow, close), NOW)
        self.gate.reserve_maker_quotes(g, (close,), NOW)
        with self.blocked("max_net_inventory_exceeded"):
            self.gate.reserve_maker_quotes(g, (grow,), NOW)
        self.gate.reserve_maker_quotes(g, (replace(grow, qty=D("0.5")),), NOW)
        self.gate.record_fill(g, "grow", "edge", D("0.5"), D(100), NOW)
        self.assertEqual(g.unhedged_notional_usd(NOW), D(250))
        self.gate.preflight(g, NOW)

    def test_true_reduction_can_resolve_an_existing_excess(self):
        left = slot("left")
        left.record_fill("buy", D(2), D(100))
        g = self.register(group_of(left, max_net_inventory_usd=D(100)))
        close = order("close", side="sell", reduce_only=True)
        self.gate.reserve_hedge_leg(g, close, NOW)
        self.assertEqual(self.gate.pending(g), (close,))

    def test_failed_writes_rollback_the_ledger_and_retry_once(self):
        left = slot("left")
        g = self.register(group_of(left))
        bid = order("bid", qty=2, post_only=True)
        self.gate.reserve_maker_quotes(g, (bid,), NOW)
        db = self.gate._db

        @contextmanager
        def inject(statement):
            db.execute(
                f"CREATE TEMP TRIGGER fail BEFORE {statement} "
                "BEGIN SELECT RAISE(ABORT,'injected'); END"
            )
            try:
                with self.assertRaisesRegex(sqlite3.IntegrityError, "injected"):
                    yield
            finally:
                db.execute("DROP TRIGGER fail")

        def fill():
            return self.gate.record_fill(g, "bid", "f1", D(1), D(100), NOW)

        for point in (
            "INSERT ON fills",
            "UPDATE ON reservations",
            "INSERT ON web3_risk_audit_log",
            "UPDATE ON risk_state",
        ):
            with self.subTest(point=point), inject(point):
                fill()
            self.assertEqual((left.position_qty, left.maker_rebates_earned), (0, 0))
            self.assertEqual(self.gate.pending(g), (bid,))
            self.assertEqual(db.execute("SELECT count(*) FROM fills").fetchone(), (0,))
        self.assertTrue(fill())
        self.assertFalse(fill())
        self.assertEqual((left.position_qty, left.maker_rebates_earned), (1, D("0.1")))
        self.assertEqual(self.gate.pending(g), (replace(bid, qty=D(1)),))

        def fund():
            return self.gate.record_funding(
                g, "left", "fund1", NOW // 1_000_000, D(1), D(100), D("0.01"), NOW
            )

        with inject("INSERT ON web3_risk_audit_log"):
            fund()
        self.assertFalse(left.funding_settlements)
        self.assertEqual(left.funding_pnl, 0)
        self.assertEqual((fund(), fund(), left.funding_pnl), (-1, 0, -1))
        self.assertEqual(
            db.execute(
                "SELECT action FROM web3_risk_audit_log "
                "WHERE action IN ('fill','funding') ORDER BY id"
            ).fetchall(),
            [("fill",), ("funding",)],
        )

    def test_first_fill_starts_unhedged_timer_and_offset_resets_it(self):
        g = self.register(
            group_of(
                slot("left"),
                slot("right", BN),
                archetype="spread_arb",
                max_unhedged_duration_ns=10,
            )
        )
        pair = order("bid"), order("ask", "right", "sell")
        self.gate.reserve_paired_legs(g, pair, NOW)
        self.gate.record_fill(g, "bid", "entry", D(1), D(100), NOW + 1)
        self.gate.preflight(g, NOW + 10)
        with self.blocked("max_unhedged_duration_exceeded"):
            self.gate.preflight(g, NOW + 12)
        self.gate.record_fill(g, "ask", "hedged", D(1), D(100), NOW + 13)
        self.gate.preflight(g, NOW + 24)
        self.assertEqual(g.net_base_delta()["SYN"], D(0))

    def test_aggregate_pending_exposure_and_concurrent_margin_reservations(self):
        g = self.register(group_of(slot("left"), max_net_inventory_usd=D(150)))
        self.gate.reserve_maker_quotes(g, [order("bid", post_only=True)], NOW)
        with self.blocked("max_net_inventory_exceeded"):
            self.gate.reserve_maker_quotes(g, [order("bid2", post_only=True)], NOW)
        self.assertEqual(len(self.gate.pending(g)), 1)
        other = self.register(group_of(slot("other"), name="other"))
        barrier = Barrier(2)

        def reserve(ref):
            bid = order(ref, "other", qty=2, post_only=True)
            barrier.wait(timeout=10)
            try:
                self.gate.reserve_maker_quotes(other, [bid], NOW)
                return "accepted"
            except Web3RiskError as exc:
                return exc.code

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(reserve, ("one", "two")))
        self.assertCountEqual(outcomes, ["accepted", "insufficient_margin"])
        self.assertEqual(len(self.gate.pending(other)), 1)

    def test_preflight_expires_unfilled_unpaired_reservations(self):
        g = self.register(
            group_of(
                slot("left"),
                slot("right", BN),
                archetype="spread_arb",
                max_unhedged_duration_ns=10,
            )
        )
        self.gate.reserve_maker_quotes(g, (order("bid", post_only=True),), NOW)
        with self.blocked("max_unhedged_duration_exceeded"):
            self.gate.preflight(g, NOW + 11)
        self.gate.release(g, "bid", NOW + 12)
        self.gate.preflight(g, NOW + 13)

    def test_adverse_fill_loss_is_reserved_before_opening(self):
        g = self.register(group_of(slot("left")))
        for side, price in (("buy", 150), ("sell", 50)):
            with self.blocked("insufficient_margin"):
                self.gate.reserve_hedge_leg(
                    g, order("loss", side=side, price=price, qty=2), NOW
                )
        self.assertFalse(self.gate.pending(g))
