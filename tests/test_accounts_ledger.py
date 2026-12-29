"""Synthetic, exact accounting. Test constants are never sent to a venue."""

from contextlib import redirect_stdout
from dataclasses import replace
from decimal import Decimal as D
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

from fertile_finance.domain.accounting import (
    Balance,
    DAY,
    Fill,
    Instrument,
    Invalid,
    Marks,
    Movement,
    Position,
    dec,
    fmt,
    match_book,
    token,
)
from fertile_finance.runtime.accounts import inputs, report, store
from fertile_finance.runtime.accounts.__main__ import collect

AT = 1_700_000_000_123
STOCK = Instrument("EXAMPLE", "stock", "USD", sector="technology")
PLAN = inputs.Account("demo", "statement", "simulation", "cash", "USD", start=DAY)


def trade(i, qty, price, fee: str | int | None = "0", item=STOCK, **kw):
    return Fill(
        token(i),
        AT + i,
        item,
        D(qty),
        D(price),
        D(fee) if fee is not None else None,
        item.currency,
        **kw,
    )


def checkpoint(t=0, equity="1000", fills=(), flows=(), positions=()):
    return inputs.Snapshot(
        token("subject"),
        Balance(AT + t, "USD", D(equity), D("510.001"), list(positions)),
        list(fills),
        list(flows),
    )


class MatchTest(unittest.TestCase):
    def test_partial_close_and_short_reversal(self):
        fills = [
            trade(1, 3, 10, 3, reference=D(9), strategy="breakout"),
            trade(2, -2, 12, 2, reference=D(13)),
            trade(3, -3, 11, 3),
            trade(4, 2, 9, 2),
        ]
        b = match_book(
            fills,
            [],
            [],
            {},
            {STOCK.key: Marks([(AT + 1, D("8.1")), (AT + 2, D("11.5"))])},
        )
        self.assertFalse(b.differences)
        self.assertEqual([m.quantity for m in b.matches], [2, 1, -2])
        self.assertEqual([m.gross for m in b.matches], [4, 1, 4])
        self.assertEqual([m.fees for m in b.matches], [4, 2, 4])
        self.assertEqual([m.net for m in b.matches], [0, -1, 0])
        m = b.matches[0]
        self.assertEqual(
            (m.best, m.worst, m.samples, m.slip, m.strategy),
            (D(3), D("-3.8"), 2, 4, "breakout"),
        )
        self.assertIsNone(b.matches[-1].best)
        rows, stats = report.details(fills, [], b, [])
        self.assertEqual(len(rows), 7)
        self.assertEqual(
            next(x for x in stats if x["dimension"] == "all")["known_net"], "-1"
        )

    def test_unknown_basis_costs_and_hedges_not_netting(self):
        perp = Instrument("EXAMPLE", "perpetual", "USDT", bucket="short")
        fills = [
            trade(1, 1, 9, item=perp),
            trade(2, 2, 8, None, item=perp),
            trade(3, -2, 9, item=perp),
            trade(4, 1, 10, item=replace(perp, bucket="long")),
        ]
        b = match_book(fills, [], [], {perp.key: D(-1)}, {})
        self.assertIsNone(b.matches[0].net)
        self.assertIsNone(b.matches[1].net)
        self.assertEqual(
            (b.issues["missing_basis"], b.issues["fee_missing"], len(b.differences)),
            (1, 1, 1),
        )
        changed = replace(fills[1], instrument=replace(perp, multiplier=D(3)))
        with self.assertRaisesRegex(Invalid, "instrument_changed"):
            match_book([fills[0], changed], [], [], {}, {})

    def test_spot_fee_and_fifo_inventory_transfer(self):
        item = Instrument("UNITUSD", "spot", "USD")
        first = replace(
            trade(1, "2", 100, "0.02", item),
            fee_currency="UNIT",
            inventory_fee=D("0.02"),
        )
        fills = [first, trade(2, "-1.98", 110, "1", item)]
        b = match_book(fills, [], [], {}, {})
        self.assertFalse(b.differences)
        self.assertEqual(b.matches[0].net, D("16.8"))
        b = match_book(
            [fills[1]],
            [],
            [],
            {},
            {},
            spot_transfers=[(AT, item.key, D("0.98")), (AT + 1, item.key, D("1"))],
        )
        events, _ = report.details([fills[1]], [], b, [])
        self.assertEqual(len({row["event_id"] for row in events}), 3)
        self.assertTrue(all(m.net is None for m in b.matches))

    def test_funding_by_holding_time_and_incomplete_payments(self):
        item = Instrument("DEMO", "perpetual", "USD")
        fills = [
            trade(1, 3, 100, 3, item),
            trade(3, -1, 105, 1, item),
            trade(5, -2, 99, 2, item),
        ]
        moves = [
            Movement(token(t), AT + t, "funding", D(n), "USD", "DEMO")
            for t, n in [(2, "-3"), (4, "2")]
        ]
        b = match_book(fills, moves, [], {}, {})
        self.assertEqual([t.funding for t in b.matches], [-1, 0])
        self.assertEqual([t.net for t in b.matches], [2, -6])
        v, _ = report.project(
            PLAN,
            checkpoint(5).balance,
            [(AT + 5, D(1000), None)],
            fills,
            moves,
            b,
            [],
            None,
            set(),
            AT,
        )
        self.assertEqual(
            (v["funding"], v["realized"], v["known_fees"]), ("-1", "-4", "6")
        )
        b = match_book(fills, [replace(moves[0], symbol=None)], [], {}, {})
        self.assertIn("unallocated_funding", b.issues)
        self.assertTrue(all(m.net is None for m in b.matches))

    def test_options_group_payoff_is_explicit_and_closed_only(self):
        items = [Instrument("TEST " + s, "option", "USD", D(100)) for s in ["C1", "C2"]]
        fills = [
            trade(1, 1, "1.02", 1, items[0], group="spread"),
            trade(2, -1, 1, 1, items[1], group="spread"),
            trade(3, -1, "1.22", 1, items[0]),
            trade(4, 1, "1.08", 1, items[1]),
        ]
        for n, expected in [(3, None), (4, "8")]:
            rows, stats = report.details(
                fills[:n], [], match_book(fills[:n], [], [], {}, {}), []
            )
            group = next(x for x in rows if x["kind"] == "group")
            self.assertEqual(group["net"], expected)
            if n == 4:
                all_trades = next(x for x in stats if x["dimension"] == "all")
                self.assertEqual(
                    (all_trades["win_pct"], all_trades["payoff"]), ("50", "1.8")
                )

    def test_inconsistent_option_labels_do_not_create_two_completed_groups(self):
        call, other = (
            Instrument(symbol, "option", "USD", D(100)) for symbol in ["C100", "C110"]
        )
        fills = [
            trade(1, 1, 1, 0, call, group="A"),
            trade(2, -1, "0.5", 0, other, group="A"),
            trade(3, -1, 3, 0, call, group="B"),
            trade(4, 1, "0.6", 0, other, group="A"),
        ]
        rows, _ = report.details(fills, [], match_book(fills, [], [], {}, {}), [])
        self.assertEqual(sum(D(r["net"]) for r in rows if r["kind"] == "trade"), 190)
        groups = {
            r["group_id"]: (r["net"], r["check"]) for r in rows if r["kind"] == "group"
        }
        self.assertEqual(
            groups, {"A": (None, "group_conflict"), "B": (None, "group_conflict")}
        )

    def test_decimal_rejects_lossy_infinite_and_oversized(self):
        for raw in ("1e120", "-1e30", "-Infinity", "NaN", "1e-33", " 4", True, 1.1):
            with self.assertRaises(Invalid):
                dec(raw)
        self.assertEqual(
            fmt(dec("0.0000000000000000000000000000012")),
            "0.0000000000000000000000000000012",
        )


class JournalTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        writer = store.writer(self.root)
        self.db = writer.__enter__()
        self.addCleanup(writer.__exit__, None, None, None)
        store.configure(self.db, [PLAN], 30)

    def commit(self, batch, plan=PLAN):
        return store.commit(self.db, plan, batch, self.root, AT + 10 * DAY)

    def view(self):
        return json.loads(
            self.db.execute(
                "SELECT payload FROM account_view WHERE id='demo'"
            ).fetchone()[0]
        )

    def test_fees_late_revision_conflict_atomicity_and_restarts(self):
        fills = [trade(1, 1, 99, None), trade(2, -1, 100, 0)]
        original = checkpoint(3, fills=fills)
        self.assertIsNone(self.commit(original)["realized"])
        paid = replace(fills[0], fee=D("0.06"))
        self.assertEqual(self.commit(checkpoint(4, fills=[paid]))["realized"], "0.94")
        self.assertEqual(self.commit(checkpoint(5, fills=fills))["realized"], "0.94")
        self.assertEqual(
            self.commit(
                checkpoint(6, fills=[replace(paid, revision=1, price=D("98"))])
            )["realized"],
            "1.94",
        )
        old = self.view()
        with self.assertRaisesRegex(Invalid, "conflicting_record"):
            self.commit(
                checkpoint(7, fills=[trade(6, -1, 90), replace(fills[1], price=D(111))])
            )
        self.assertEqual(self.view(), old)
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM entries").fetchone()[0], 2
        )
        self.assertEqual(store.start_time(self.db, PLAN, AT + 8), AT + 6 - DAY)
        store.configure(self.db, [PLAN], 30)
        self.assertEqual(self.view(), old)
        store.failure(self.db, PLAN, AT + 20, "rate_limit")
        self.assertEqual(self.view()["equity"], "1000")
        self.assertEqual(self.view()["state"], "error")
        store.configure(self.db, [replace(PLAN, options={"path": "different"})], 30)
        self.assertNotIn("equity", self.view())

    def test_cash_flows_are_not_returns_and_unknown_fx_breaks_period(self):
        self.commit(checkpoint())
        deposit = Movement(token("cash"), AT + 1, "deposit", D(500), "USD")
        result = self.commit(checkpoint(DAY, "1510", flows=[deposit]))
        self.assertEqual(result["period_return_pct"], "1")
        self.assertEqual(result["history"][-1]["external"], "500")
        self.assertEqual(result["history"][-1]["net_cash_flow"], "500")
        self.assertEqual(result["history"][-1]["twr_return_pct"], "1")
        self.assertEqual(result["history"][0]["twr_return_pct"], "0")
        self.assertNotIn("net_cash_flow", result["history"][0])
        other = replace(deposit, key=token("other"), at=AT + DAY + 1, currency="EUR")
        result = self.commit(checkpoint(3 * DAY, "1810", flows=[other]))
        self.assertIsNone(result["period_pnl"])
        self.assertTrue(result["history"][-1]["gap"])
        self.assertNotIn("net_cash_flow", result["history"][-1])
        self.assertNotIn("twr_return_pct", result["history"][-1])
        self.assertIn("unvalued_flow", result["issues"])
        result = self.commit(checkpoint(4 * DAY, "1815"))
        self.assertEqual(result["history"][-1]["pnl"], "5")
        self.assertEqual(result["history"][-1]["net_cash_flow"], "0")
        self.assertNotIn("twr_return_pct", result["history"][-1])
        self.assertIsNone(result["period_return_pct"])

    def test_geometric_linking_is_independent_of_rounded_daily_values(self):
        self.commit(checkpoint(0, "3"))
        deposit = Movement(token("more"), AT + 1, "deposit", D(3), "USD")
        self.commit(checkpoint(DAY, "7", flows=[deposit]))
        draw = Movement(token("less"), AT + DAY + 1, "withdrawal", D(-1), "USD")
        rows = self.commit(checkpoint(2 * DAY, "13", flows=[draw]))["history"]
        self.assertEqual(
            rows[1]["twr_return_pct"], "33.33333333333333333333333333333333"
        )
        self.assertEqual(rows[2]["net_cash_flow"], "-1")
        self.assertEqual(
            rows[2]["twr_return_pct"], "166.66666666666666666666666666666667"
        )

    def test_full_history_keeps_each_real_valuation_and_reports_the_window(self):
        self.commit(checkpoint(0, "1000"))
        self.db.executemany(
            "INSERT INTO valuations VALUES(?,?,?,?,?)",
            [
                (PLAN.name, AT // DAY + i, AT + i * DAY, str(1000 + i), None)
                for i in range(1, 1499)
            ],
        )
        self.db.commit()

        def advance(i):
            return store.commit(
                self.db,
                PLAN,
                checkpoint(i * DAY, str(1000 + i)),
                self.root,
                AT + i * DAY,
            )

        full = advance(1499)
        self.assertNotIn("history_window", full["issues"])
        self.assertEqual(len(full["history"]), 1500)
        self.assertEqual(full["history"][-1]["twr_return_pct"], "149.9")
        self.assertEqual(
            [r["at_ms"] for r in full["history"]], [AT + i * DAY for i in range(1500)]
        )
        overflow = advance(1500)
        self.assertIn("history_window", overflow["issues"])
        self.assertEqual(len(overflow["history"]), 1500)
        self.assertEqual(overflow["history"][0]["equity"], "1001")
        self.assertEqual(overflow["history"][0]["twr_return_pct"], "0")

    def test_reconciliation_and_seed_replacement(self):
        p = Position(STOCK, D(2), None, D(15), D(30), None)
        self.assertIn(
            "initial_holdings", self.commit(checkpoint(2, positions=[p]))["issues"]
        )
        res = self.commit(checkpoint(3, positions=[replace(p, quantity=D(3))]))
        self.assertEqual(res["differences"][0]["expected"], "2")
        self.assertEqual(res["differences"][0]["actual"], "3")
        full = self.commit(
            checkpoint(4, positions=[p], fills=[trade(1, 2, 12, opening=True)])
        )
        self.assertFalse(full["differences"])
        self.assertNotIn("initial_holdings", full["issues"])
        self.assertEqual(full["fills"], 0)

    def test_cash_history_needs_proof_before_equity_change_becomes_performance(self):
        self.commit(checkpoint())
        unconfirmed = replace(checkpoint(DAY, "1150"), warnings={"cash_history"})
        self.assertIsNone(self.commit(unconfirmed)["period_pnl"])
        verified = replace(
            unconfirmed,
            cash_coverage=[(AT, AT + DAY)],
            moves=[Movement(token("principal"), AT + 1, "deposit", D(145), "USD")],
        )
        self.assertEqual(self.commit(verified)["period_pnl"], "5")
        self.assertEqual(self.commit(unconfirmed)["period_pnl"], "5")
        next_day = replace(checkpoint(2 * DAY, "1200"), warnings={"cash_history"})
        self.assertIsNone(self.commit(next_day)["period_pnl"])

    def test_closed_excursions_survive_raw_mark_expiry(self):
        p = Position(STOCK, D(1), D(10), D(9), D(9), D(-1))
        self.commit(checkpoint(1, positions=[p], fills=[trade(1, 1, 10)]))
        self.commit(checkpoint(2, positions=[replace(p, mark=D(12))]))
        self.commit(checkpoint(4, fills=[trade(3, -1, 11)]))
        store.commit(self.db, PLAN, checkpoint(100 * DAY), self.root, AT + 100 * DAY)
        self.assertEqual(self.db.execute("SELECT count(*) FROM marks").fetchone()[0], 0)
        row = json.loads(
            self.db.execute(
                "SELECT payload FROM activity_view WHERE kind='trade'"
            ).fetchone()[0]
        )
        self.assertEqual((row["mfe"], row["mae"], row["observations"]), ("2", "-1", 2))

    def test_late_fills_reconstruct_first_position_without_hiding_new_drift(self):
        holding = Position(STOCK, D(1), None, D(105), D(105), None)
        self.commit(checkpoint(3, positions=[holding]))
        batch = checkpoint(4, positions=[holding], fills=[trade(1, 1, 100)])
        self.assertFalse(self.commit(batch)["differences"])
        changed = self.commit(
            checkpoint(5, positions=[replace(holding, quantity=D(2))])
        )
        self.assertEqual(changed["differences"][0]["expected"], "1")
        closed = self.commit(checkpoint(6, fills=[trade(6, -1, 110)]))
        self.assertFalse(closed["differences"])
        self.assertEqual(closed["realized"], "10")

    def test_spot_cost_preserves_reported_unrealized_without_value(self):
        asset = Instrument("TOKEN/USD", "spot", "USD")
        holding = Position(asset, D(2), None, D(11), None, D(2))
        result = self.commit(
            checkpoint(2, fills=[trade(1, 2, 10, item=asset)], positions=[holding])
        )
        self.assertEqual(result["positions"][0]["cost"], "10")
        self.assertEqual(result["positions"][0]["unrealized"], "2")
        self.assertEqual(result["unrealized"], "2")
        self.assertEqual(
            self.db.execute("SELECT DISTINCT unrealized FROM valuations").fetchone()[0],
            "2",
        )

    def test_multiplied_spot_basis_matches_realization_on_close(self):
        asset = Instrument("TOKEN/USD", "spot", "USD", multiplier=D(10))
        holding = Position(asset, D(2), None, D(11), D(220), None)
        result = self.commit(
            checkpoint(2, fills=[trade(1, 2, 10, item=asset)], positions=[holding])
        )
        self.assertEqual(result["positions"][0]["cost"], "10")
        self.assertEqual(result["unrealized"], "20")
        closed = self.commit(checkpoint(3, fills=[trade(3, -2, 11, item=asset)]))
        self.assertEqual(closed["realized"], result["unrealized"])

    def test_non_terminating_spot_cost_uses_whole_basis_and_foreign_totals_unknown(
        self,
    ):
        asset = Instrument("TOKEN/USD", "spot", "USD")
        fills = [trade(1, 1, 10, item=asset), trade(2, 2, 11, item=asset)]
        holding = Position(asset, D(3), None, D(10), D(30), None)
        result = self.commit(checkpoint(3, fills=fills, positions=[holding]))
        self.assertEqual(result["unrealized"], "-2")
        self.assertEqual(result["positions"][0]["cost"], "10." + "6" * 31 + "7")
        foreign = Position(
            Instrument("OTHER", "stock", "JPY"), D(1), D(70), D(80), D(80), D(10)
        )
        result = self.commit(checkpoint(4, positions=[holding, foreign]))
        self.assertIsNone(result["unrealized"])
        self.assertIn("foreign_currency", result["issues"])

    def test_deferred_base_currency_fee_and_payment_token_inventory(self):
        asset = Instrument("THREEUSD", "spot", "USD")
        fee_token = Instrument("AUSD", "spot", "USD")
        f = trade(1, "1.01", 100, None, item=asset)
        p = Position(asset, D(1), None, D(110), D(110), None)
        pay = Position(fee_token, D(10), None, D(1), D(10), None)
        partial = replace(
            checkpoint(2, fills=[f], positions=[p, pay]),
            transfers={"A": "AUSD", "THREE": "THREEUSD"},
        )
        self.commit(partial)
        complete = replace(
            f, fee=D("0.01"), inventory_fee=D("0.01"), fee_currency="THREE"
        )
        self.assertFalse(self.commit(replace(partial, fills=[complete]))["differences"])
        self.assertEqual(self.commit(partial)["known_fees"], "1")
        buy = replace(trade(3, 1, 115, "0.01", item=asset), fee_currency="A")
        latest = self.commit(
            checkpoint(
                4,
                fills=[buy],
                positions=[replace(p, quantity=D(2)), replace(pay, quantity=D("9.99"))],
            )
        )
        self.assertFalse(latest["differences"])
        self.assertIn("fee_missing", latest["issues"])

    def test_unclassified_transfer_breaks_pnl_through_restarts(self):
        self.commit(checkpoint())
        change = Movement(token("unknown"), AT + 3, "adjustment", D(0), "USD")
        self.commit(checkpoint(DAY, "1200", flows=[change]))
        store.configure(self.db, [PLAN], 30)
        result = self.commit(checkpoint(2 * DAY, "1205"))
        self.assertIn("unclassified_flow", result["issues"])
        self.assertIsNone(result["history"][1]["pnl"])
        self.assertIsNone(result["period_pnl"])
        self.assertEqual(result["history"][2]["pnl"], "5")

    def test_ambiguous_history_future_facts_and_incompatible_contract_fail_closed(self):
        f = trade(1, 1, 100)
        for row, code in [
            (
                checkpoint(1, fills=[f, replace(trade(2, -1, 120), at=AT + 1)]),
                "ambiguous_sequence",
            ),
            (checkpoint(0, fills=[f]), "future_snapshot"),
            (
                checkpoint(
                    2,
                    fills=[f],
                    positions=[
                        Position(
                            replace(STOCK, currency="JPY"), D(1), None, None, None, None
                        )
                    ],
                ),
                "instrument_changed",
            ),
        ]:
            with self.assertRaisesRegex(Invalid, code):
                self.commit(row)
        for asset in ("option", "future"):
            with self.assertRaisesRegex(Invalid, "missing_multiplier"):
                inputs.instrument(dict(asset=asset, symbol="TEST", currency="USD"))
        self.assertRaises(Invalid, replace, STOCK, symbol="u2024")
        result = self.commit(
            checkpoint(3, fills=[f, replace(trade(2, -1, 120), at=AT + 1, sequence=1)])
        )
        self.assertEqual(result["realized"], "20")

    def test_long_history_bounds_derived_ranks_only_and_avoids_unchanged_activity_rewrites(
        self,
    ):
        fills = []
        for i in range(650):
            item = replace(STOCK, symbol="SYNTH-" + str(i))
            fills.extend(
                [trade(i * 2, 1, 25, item=item), trade(i * 2 + 1, -1, 26, item=item)]
            )
        result = self.commit(checkpoint(DAY, fills=fills))
        self.assertEqual(result["realized"], "650")
        self.assertIn("statistics_window", result["issues"])
        for axis in ("band", "all"):
            self.assertEqual(
                sum(
                    item["trades"]
                    for item in result["statistics"]
                    if item["dimension"] == axis
                ),
                650,
            )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM activity_view").fetchone()[0], 1950
        )
        changed = self.db.total_changes
        self.commit(checkpoint(DAY + 1))
        self.assertLess(self.db.total_changes - changed, 20)

    def test_preflight_rejects_overpermissive_existing_ledger_storage(self):
        folder = self.root / "private-accounts"
        folder.chmod(0o755)
        self.assertRaises(Invalid, store.check_storage, self.root)
        folder.chmod(0o700)
        file = folder / "ledger.sqlite3-journal"
        file.symlink_to(folder / "ledger.sqlite3")
        self.assertRaises(Invalid, store.check_storage, self.root)

    def test_view_id_follows_the_private_ledger_and_alias_binding(self):
        first = self.commit(checkpoint())["view_id"]
        self.assertEqual(len(first), 32)
        self.assertNotEqual(first, store.binding(PLAN))
        self.assertEqual(self.commit(checkpoint(2))["view_id"], first)
        store.configure(self.db, [replace(PLAN, options={"path": "other"})], 30)
        self.assertNotEqual(self.view()["view_id"], first)
        with (
            tempfile.TemporaryDirectory() as temp,
            store.writer(Path(temp).resolve()) as other,
        ):
            store.configure(other, [PLAN], 30)
            row = other.execute("SELECT payload FROM account_view").fetchone()
            self.assertNotEqual(json.loads(row[0])["view_id"], first)

    def test_fractional_fee_tie_classified_as_flat(self):
        fs = [
            trade(1, 12, 100, "0.11"),
            trade(2, 11, 100, 0),
            trade(3, -11, "100.01", 0),
            trade(4, -12, "100.01", "0.01"),
        ]
        report = self.commit(checkpoint(10, fills=fs))
        self.assertEqual(report["realized"], "0.11")
        all_rows = next(s for s in report["statistics"] if s["dimension"] == "all")
        self.assertEqual(
            (
                all_rows["wins"],
                all_rows["losses"],
                all_rows["known"],
                all_rows["payoff"],
            ),
            (2, 0, 3, None),
        )

    def test_same_millisecond_hyperliquid_hash_is_not_a_sequence(self):
        for asset in ("spot", "perpetual"):
            item = Instrument("ABC", asset, "USDC")
            first = trade(2301, 1, 100, item=item, before=D(0))
            second = replace(trade(1987, 1, 102, item=item, before=D(1)), at=first.at)
            last = trade(2302, -1, 150, item=item, before=D(2))
            ordered = list(store._ordered_hyperliquid([last, second, first]))
            book = match_book(ordered, [], [], {}, {})
            self.assertEqual(book.matches[0].net, 50)
            for change in [dict(before=D(0)), dict(before=None), dict(before=D(10))]:
                with self.assertRaisesRegex(Invalid, "ambiguous_sequence"):
                    list(store._ordered_hyperliquid([first, replace(second, **change)]))

    def test_overlay_reference_preserves_strategy_and_group(self):
        path = self.root / "notes"
        order = token("order", "known")
        path.write_text(
            json.dumps(
                dict(version=1, account=PLAN.name, orders={order: dict(reference="99")})
            )
        )
        path.chmod(0o600)
        fills = [
            trade(1, 1, 100, strategy="known", group="spread", order=order),
            trade(2, -1, 102),
        ]
        result = self.commit(
            checkpoint(5, fills=fills),
            replace(PLAN, options={"annotations": str(path)}),
        )
        self.assertTrue(
            any(
                s["dimension"] == "strategy" and s["name"] == "known"
                for s in result["statistics"]
            )
        )
        group = self.db.execute(
            "SELECT payload FROM activity_view WHERE kind='group'"
        ).fetchone()
        self.assertEqual(json.loads(group[0])["net"], "2")

    def test_ibkr_native_stock_after_other_mapping_and_settlement(self):
        old = Instrument("XYZ:1241", "other", "USD", stock_symbol="XYZ")
        plan = replace(
            PLAN,
            source="ibkr",
            mode="paper",
            options={"instruments": {"XYZ": {"asset": "other"}}},
        )
        pos = Position(old, D(2), D(10), D(12), D(24), D(4))
        self.commit(
            checkpoint(2, fills=[trade(1, 2, 10, item=old)], positions=[pos]), plan
        )
        plan = replace(plan, options={})
        current = replace(old, asset="stock")
        self.commit(
            checkpoint(8 * DAY, fills=[trade(8 * DAY, -2, 12, item=current)]), plan
        )
        self.assertEqual(self.commit(checkpoint(9 * DAY), plan)["realized"], "4")

    def test_ibkr_metadata_removed_after_execution_window(self):
        old = Instrument("XYZ:1241", "etf", "USD", sector="tech")
        plan = replace(
            PLAN,
            source="ibkr",
            mode="paper",
            options={"instruments": {"XYZ": {"asset": "etf", "sector": "tech"}}},
        )
        pos = Position(old, D(2), D(10), D(12), D(24), D(4))
        self.commit(
            checkpoint(2, fills=[trade(1, 2, 10, item=old)], positions=[pos]), plan
        )
        for t, info, sector in [
            (8, {}, "other"),
            (9, {"XYZ": {"sector": "consumer"}}, "consumer"),
        ]:
            current = replace(
                pos, instrument=replace(old, asset="stock", sector=sector)
            )
            result = self.commit(
                checkpoint(t * DAY, positions=[current]),
                replace(plan, options={"instruments": info}),
            )
            self.assertEqual(result["positions"][0]["asset"], "stock")

    def test_isolation_and_lock(self):
        self.commit(checkpoint())
        with self.assertRaisesRegex(Invalid, "source_changed"):
            self.commit(replace(checkpoint(), subject=token("new")))
        with self.assertRaisesRegex(Invalid, "duplicate_account"):
            self.commit(checkpoint(), replace(PLAN, name="duplicate"))
        with self.assertRaisesRegex(Invalid, "currency_mismatch"):
            self.commit(
                replace(
                    checkpoint(), balance=replace(checkpoint().balance, currency="USDT")
                )
            )
        with self.assertRaises(BlockingIOError), store.writer(self.root):
            self.fail("multiple writers")
        store.failure(self.db, PLAN, AT, "account_mismatch")
        self.assertNotIn("equity", self.view())
        for file in (self.root / "private-accounts").glob("*"):
            self.assertEqual(file.stat().st_mode & 0o077, 0)


class CollectorTest(unittest.TestCase):
    def test_existing_ledger_requires_writable_private_files_and_sqlite_header(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            with store.writer(root):
                pass
            folder = store.check_storage(root)
            file = folder / "ledger.sqlite3"
            for suffix in ("", "-wal", "-shm", "-journal"):
                private = folder / (file.name + suffix)
                private.touch(mode=0o600)
                for mode in (0o400, 0o000, 0o644):
                    private.chmod(mode)
                    self.assertRaisesRegex(
                        Invalid, "unsafe_ledger", store.check_storage, root
                    )
                private.chmod(0o600)
            file.write_bytes(b"not a database")
            self.assertRaisesRegex(Invalid, "unsafe_ledger", store.check_storage, root)

    def test_managed_config_must_match_pinned_file_before_publication(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            conf = root / "accounts.json"
            conf.touch(mode=0o600)
            conf.write_text(
                json.dumps(
                    dict(
                        accounts=[
                            dict(
                                id="demo",
                                source="statement",
                                mode="paper",
                                type="cash",
                                currency="USD",
                                options=dict(path=str(root / "statement")),
                            )
                        ]
                    )
                )
            )
            env = {
                "PATH": os.environ["PATH"],
                "FERTILE_DATA_ROOT": str(root),
                "FINANCE_ACCOUNTS_FILE": str(conf),
                "FINANCE_ACCOUNTS_PYTHON": sys.executable,
                "FINANCE_ACCOUNTS_GENERATION": "f" * 64,
                "FINANCE_ACCOUNTS_FILE_VERSION": inputs.file_version(conf.stat()),
            }
            new = root / "replacement"
            new.touch(mode=0o600)
            new.write_bytes(conf.read_bytes())
            new.replace(conf)
            for arg in ("--check", "--once"):
                proc = subprocess.run(
                    ["scripts/finance-accounts", arg],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertEqual(proc.returncode, 2)
                self.assertIn("invalid_configuration", proc.stdout)
                self.assertFalse((root / "private-accounts").exists())

    def test_partial_failure_does_not_leak_or_suppress_another_account(self):
        def fetch(plan, _, end):
            if plan.name == "bad":
                raise Invalid("SECRET-PRIVATE")
            return checkpoint()

        out = StringIO()
        with tempfile.TemporaryDirectory() as temp, redirect_stdout(out):
            root = Path(temp).resolve()
            result = collect(
                root,
                30,
                [PLAN, replace(PLAN, name="bad")],
                False,
                threading.Event(),
                fetch=fetch,
            )
            self.assertEqual(result, 1)
            with store.writer(root) as db:
                statuses = {
                    name: json.loads(payload)["state"]
                    for name, payload in db.execute(
                        "SELECT id,payload FROM account_view"
                    )
                }
            self.assertEqual(statuses, {"bad": "error", "demo": "ready"})
        self.assertNotIn("SECRET", out.getvalue())

    def test_offline_cli_checks_private_files_and_reads_statement_without_network(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            conf = root / "private"
            statement = root / "statement"
            statement.write_text(
                json.dumps(
                    dict(
                        version=1,
                        account="demo",
                        mode="simulation",
                        identity="DO-NOT-PRINT",
                        balance=dict(
                            at=AT, currency="USD", equity="102.0001", positions=[]
                        ),
                    )
                )
            )
            conf.write_text(
                json.dumps(
                    dict(
                        accounts=[
                            dict(
                                id="demo",
                                source="statement",
                                mode="simulation",
                                type="cash",
                                currency="USD",
                                options=dict(path=str(statement)),
                            )
                        ]
                    )
                )
            )
            statement.chmod(0o600)
            conf.chmod(0o644)
            with self.assertRaisesRegex(Invalid, "unsafe_file"):
                inputs.configuration(conf)
            conf.chmod(0o600)
            for option in ("--check", "--once"):
                proc = subprocess.run(
                    ["scripts/finance-accounts", option],
                    capture_output=True,
                    text=True,
                    timeout=15,
                    env={
                        "PATH": os.environ["PATH"],
                        "FERTILE_DATA_ROOT": str(root),
                        "FINANCE_ACCOUNTS_FILE": str(conf),
                        "FINANCE_ACCOUNTS_PYTHON": sys.executable,
                    },
                )
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertNotIn("DO-NOT-PRINT", proc.stdout + proc.stderr)
                if option == "--check":
                    self.assertFalse((root / "private-accounts").exists())
            with store.writer(root) as db:
                self.assertEqual(
                    json.loads(
                        db.execute("SELECT payload FROM account_view").fetchone()[0]
                    )["equity"],
                    "102.0001",
                )
            with self.assertRaises(Invalid):
                inputs.unpack('{"a":1,"a":2}')
