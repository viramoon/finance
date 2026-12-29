"""Independent order capture, execution statements, dry decisions and portfolio simulation."""

from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.contract_spec import Unverified
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.domain.capital import Fee, Fx
from fertile_finance.domain.contract_ledger import Event
from fertile_finance.domain.strategy_signals import ContractSignal
from fertile_finance.runtime.contract_account import compare, step
from fertile_finance.runtime.contract_audit import NativeExecution, ReadOnlyContracts
from fertile_finance.runtime.contract_backtest import Crossing
from fertile_finance.runtime.execution import IsolatedContractVenue
from fertile_finance.runtime.live_execution import review_contract
from fertile_finance.runtime.strategy_backtest import run_contract_strategy_backtest
from market_examples import NOW, DAY, future, option, reserve, book, proved, fact


def statement(event, spec, *, unit="total_cost"):
    assert event.kind == "fill" and event.price is not None and event.fx is not None
    return NativeExecution(
        id=event.id,
        session=event.session,
        now=event.now,
        order_id=event.order_id,
        contract_id=spec.contract_id,
        source_id=spec.source_id,
        version=spec.version,
        quantity=event.quantity,
        value=event.price
        * spec.point()
        * (abs(event.quantity) if unit == "total_cost" else 1),
        currency=spec.currency,
        units=unit,
        fee=event.fee,
        fee_currency=event.fx.target,
        fx=event.fx,
        margin=event.margin,
        evidence=event.evidence,
    )


def cross(ticket, ident, *, depth=1, delay=5, side="ask", price=None):
    order = ticket.order
    assert order
    return Crossing(
        id=ident,
        session=ticket.session,
        now=ticket.now + delay,
        order_id=order.id,
        side=side,
        latency_ns=3,
        quote=replace(
            order.quote,
            observed=ticket.now + delay - 1,
            available=ticket.now + delay,
            depth=depth,
            raw=order.quote.raw if price is None else D(price),
        ),
        fx=order.fx,
        evidence="synthetic-matching",
    )


def signal(ticket, capital, weight=1, model="notional"):
    return ContractSignal(
        request=ticket, capital=D(capital), weight=D(weight), model=model
    )


def simulated(catalog, spec, initial):
    es = spec.asset == "future"
    entry = reserve(spec, 0, 6000 if es else "5.00", fee=2 if es else 1)
    exit = reserve(
        spec,
        0,
        6003 if es else "5.25",
        key="exit",
        now=NOW + DAY,
        session="day2",
        fee=2 if es else 1,
    )
    model = "notional" if es else "premium"
    timeline = [signal(entry, 300000 if es else 1000, model=model), cross(entry, "buy")]
    if es:
        timeline.append(
            fact(spec, "settle", 0, 6002, kind="settlement", fee=0, now=NOW + 6)
        )
    timeline.extend(
        [
            signal(exit, 300000 if es else 1000, 0, model),
            cross(exit, "sell", side="bid"),
        ]
    )

    def what_if(portfolio, event):
        if not es:
            return None
        before = book()
        if event.id != "reserve-entry":
            before.initial = D(20000)
            before.maintenance = D(16000)
        if event.id in ("settle", "reserve-exit", "sell"):
            before.cash -= 2
            before.fees = D(2)
        if event.session == "day2":
            before.cash += 100
            before.settled = D(100)
        args = (0, 0) if event.id == "sell" else (20000, 16000)
        return proved(before, event, *args, portfolio=portfolio).margin

    return run_contract_strategy_backtest(initial, catalog, timeline, evidence=what_if)


def paths(root, catalog, spec, initial, events):
    paper = IsolatedContractVenue(root / "receiver.db", catalog, initial)
    read = ReadOnlyContracts(root / "statement.db", catalog, initial)
    live = initial
    dry = []
    for event in events:
        paper.post(event)
        paper = IsolatedContractVenue(root / "receiver.db", catalog, initial)
        paper.post(event)
        native = statement(event, spec) if event.kind == "fill" else event
        read.post(native)
        read.post(native)
        live, decision = review_contract(live, event, catalog)
        dry.append(decision)
    return (
        paper,
        read,
        dict(paper=paper.journal.audit(), readonly=read.journal.audit(), live_dry=dry),
    )


class ContractPaths(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.catalog = ContractCatalog(self.root / "catalog.db")
        self.es = future()
        self.opt = option()
        self.catalog.append([self.es, self.opt])

    def check(self, spec, initial, gross, net):
        results = simulated(self.catalog, spec, initial)
        self.assertTrue(results.comparable, results.skipped)
        paper, readonly, actual = paths(
            self.root, self.catalog, spec, initial, results.events
        )
        self.assertEqual(len(paper.received()), 2)
        self.assertEqual(paper.received()[0]["quantity"], 1)
        self.assertEqual(
            paper.received()[0]["limit"], "6000" if spec.asset == "future" else "5.00"
        )
        self.assertEqual(
            (results.final.snapshot()["net"], results.final.snapshot()["equity"]),
            (net, initial.cash + net),
        )
        rows = list(compare(dict(backtest=results.receipts, **actual)))
        self.assertGreater(len(rows), 200)
        self.assertFalse([x for x in rows if x["status"] != "通过"])
        checked = readonly.pairs()["alpha"]
        self.assertFalse(checked.issues)
        self.assertEqual([(m.gross, m.net) for m in checked.matches], [(gross, net)])
        return results

    def test_futures(self):
        results = self.check(self.es, book(), 150, 146)
        self.assertEqual(results.final.settled, 100)
        self.assertEqual(results.final.realized, 50)
        self.assertEqual(results.receipts[0]["after"]["initial"], "20000")

    def test_standard_options(self):
        results = self.check(self.opt, book(1000), 25, 23)
        self.assertEqual(results.sizing[0]["rounded"], 2)
        self.assertEqual(results.sizing[0]["rejected"], {"2": "insufficient_cash"})
        self.assertEqual(results.receipts[1]["after"]["cash"], "499.00")

    def test_aggregate_cap_and_reservation_conflict(self):
        initial = book()
        initial.parent = replace(initial.parent, gross=D(400000))
        paper = IsolatedContractVenue(self.root / "adapter", self.catalog, initial)
        entry = reserve(self.es, 1, 6000)
        paper.post(proved(paper.journal.book, entry))
        for sleeve in ["alpha", "beta"]:
            request = reserve(self.es, -1, 6000, key="other-" + sleeve, sleeve=sleeve)
            result = paper.post(proved(paper.journal.book, request))
            self.assertEqual(result["status"], "blocked")
        self.assertEqual(len(paper.received()), 1)
        self.assertEqual(set(paper.journal.book.orders), {"entry"})
        paper.post(proved(paper.journal.book, fact(self.es, "buy", 1, 6000)))
        dup = replace(entry, id="different", now=NOW + 1)
        self.assertEqual(paper.post(dup)["details"]["reason"], "order_conflict")

    def test_no_sends_no_freeze_for_rejected_first_order_or_unknown_terms(self):
        nq = future("NQ", ident=99)
        self.catalog.append([nq])
        for spec, price in [(self.es, 6000), (nq, 20000)]:
            initial = book(cap=30000)
            paper = IsolatedContractVenue(self.root / spec.name, self.catalog, initial)
            for n, m in enumerate([None, D(1), D(100), spec.multiplier]):
                e = reserve(spec, 1, price, key=str(n))
                assert e.order is not None
                receipt = paper.post(
                    proved(initial, replace(e, order=replace(e.order, multiplier=m)))
                )
                self.assertEqual(receipt["status"], "blocked")
                self.assertEqual(receipt["after"]["reserved"], "0")
            self.assertEqual(paper.received(), [])

    def test_no_quote_after_latency_partial_fills_and_minimum(self):
        entry = reserve(self.opt, 0, "5.00", fee=1)
        assert entry.order is not None
        fee = Fee(per_unit=D("0.30"), minimum=D(1))
        entry = replace(entry, order=replace(entry.order, fee=fee))
        a = cross(entry, "a", price="4.99")
        timeline = [
            signal(entry, 1100, model="premium"),
            cross(entry, "early", delay=2),
            a,
            a,
            cross(entry, "b", delay=10),
        ]
        result = run_contract_strategy_backtest(book(1100), self.catalog, timeline)
        self.assertFalse(result.comparable)
        self.assertEqual(result.skipped[0]["reason"], "execution_latency")
        self.assertEqual(result.final.fees, 1)
        self.assertEqual(result.final.cash, 100)
        self.assertEqual(result.receipts[1]["details"]["slippage"], "-1.00")
        self.assertFalse(result.final.orders)

    def test_uncertain_statements_never_book_or_disappear(self):
        statement_path = self.root / "readonly"
        readonly = ReadOnlyContracts(statement_path, self.catalog, book())
        native = statement(
            fact(self.es, "unmatched", 1, 6000), self.es, unit="unit_cost"
        )
        self.assertEqual(native.event(self.catalog, "USD").price, 6000)
        bad = replace(native, units="broker_pnl")
        self.assertEqual(readonly.post(bad)["status"], "quarantined")
        restored = ReadOnlyContracts(statement_path, self.catalog, book())
        self.assertEqual(
            restored.journal.book.quarantine, {"unmatched": "execution_unit"}
        )
        self.assertEqual(restored.journal.book.cash, 600000)
        with self.assertRaises(Unverified):
            restored.pairs()
        with self.assertRaises(Unverified):
            restored.post(native)

    def test_missing_evidence_and_unsupported_model_not_comparable(self):
        base = book()
        data = run_contract_strategy_backtest(
            base, self.catalog, [signal(reserve(self.es, 0, 6000), 600000)]
        )
        self.assertFalse(data.comparable)
        self.assertEqual(data.skipped[0]["reason"], "missing_margin")
        self.assertEqual(
            {r["status"] for r in compare({"a": data.receipts, "b": data.receipts})},
            {"证据不足"},
        )
        self.assertEqual(
            {r["status"] for r in compare({"a": data.receipts, "b": []})}, {"未验证"}
        )
        for i, spec in enumerate([future("ZN", ident=21), option("SPXW", ident=44)]):
            self.catalog.append([spec])
            results = run_contract_strategy_backtest(
                base, self.catalog, [reserve(spec, 1, 100, key=str(i))]
            )
            self.assertFalse(results.comparable)
            self.assertEqual(
                {
                    r["status"]
                    for r in compare({"a": results.receipts, "b": results.receipts})
                },
                {"未实现"},
            )

    def test_fx_converted_once_and_external_cash_excluded(self):
        b = book(1000)
        b.currency = "EUR"
        start = Fx("USD", "EUR", D("0.9"), NOW - 5, NOW + 100, "fx1")
        end = replace(start, rate=D("0.92"), evidence="fx2")
        for i, (qty, px, fx) in enumerate([(1, 5, start), (-1, "5.25", end)]):
            ticket = reserve(
                self.opt, max(qty, 0), px, fee=1, key=str(i), now=NOW + 2 * i
            )
            assert ticket.order is not None
            for e in (
                replace(ticket, order=replace(ticket.order, fx=fx)),
                replace(
                    fact(
                        self.opt,
                        "f" + str(i),
                        qty,
                        px,
                        order=str(i),
                        now=NOW + 2 * i + 1,
                        fee=1,
                    ),
                    fx=fx,
                ),
            ):
                b, out = step(b, e, self.catalog)
                self.assertEqual(out["status"], "applied", out)
        b, _ = step(
            b,
            Event(
                id="deposit",
                session="day1",
                kind="cash",
                now=NOW + 4,
                cash=D(50),
                evidence="deposit1",
            ),
            self.catalog,
        )
        self.assertEqual(
            (b.realized, b.currency_pnl, b.cash, b.snapshot()["net"]),
            (23, 10, 1081, 31),
        )
