"""A single fixture crosses decision, isolated paper, restart and reconciliation."""

from dataclasses import replace
from decimal import Decimal as D, localcontext
from pathlib import Path
from typing import Any
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.contract_spec import (
    ContractSpec,
    Unverified,
    Tick,
    amount,
    canonical,
    fingerprint,
    treasury_quote,
)
from fertile_finance.core.option_contract import OptionIdentity, OptionContract
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.domain.capital import (
    Fee,
    Fx,
    Pending,
    effective,
    target,
    require_cash_model,
)
from fertile_finance.domain.contract_ledger import Event
from fertile_finance.domain.subaccount_ledger import (
    convert_research_weights_to_targets,
    TargetConversionError,
)
from fertile_finance.runtime.contract_account import (
    AccountJournal,
    step,
    replay,
    compare,
    admit_candidates,
)
from market_examples import (
    NOW,
    DAY,
    FX,
    book,
    future,
    option,
    proved,
    reserve,
    fact,
    future_roundtrip,
)


class CapitalTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.catalog = ContractCatalog(self.root / "specs.sqlite")
        self.es = future()
        self.nq = future("NQ", ident=86)
        self.opt = option()
        self.catalog.append([self.es, self.nq, self.opt])

    def journal(self, opening=None):
        return AccountJournal(
            self.root / "paper.sqlite", self.catalog, opening or book()
        )

    def test_catalog_revision_alias_and_point_in_time(self):
        self.assertEqual(self.catalog.append([self.es]), 0)
        self.assertEqual(self.catalog.unique(NOW, name=self.es.name), self.es)
        self.assertEqual(self.catalog.find(NOW - 3 * DAY), [])
        newer = replace(
            self.es, revision_ns=NOW + 100, received_ns=NOW + 200, aliases=("new-id",)
        )
        self.catalog.append([newer])
        self.assertEqual(self.catalog.unique(NOW + 150, name=self.es.name), self.es)
        self.assertEqual(self.catalog.unique(NOW + 200, name="new-id"), newer)
        self.assertFalse(self.catalog.find(NOW + 199, name="new-id"))
        with self.assertRaisesRegex(Unverified, "conflicting_revision"):
            self.catalog.append([replace(newer, evidence="conflict")])
        self.catalog.append([future(ident=78)])
        with self.assertRaisesRegex(Unverified, "ambiguous"):
            self.catalog.unique(NOW, name=self.es.name)
        self.assertEqual(
            self.catalog.unique(NOW, name=self.es.name, source_id="42"), self.es
        )
        self.assertNotEqual(self.catalog.version(self.es.version), newer)

    def test_contract_terms_are_independent_of_mutable_inputs(self):
        aliases = ["original"]
        missing = ["exercise"]
        spec = option(ident=73, aliases=aliases, missing=missing)
        record = spec.as_record()
        version = spec.version
        aliases.append("other")
        missing.clear()
        with self.assertRaisesRegex(Unverified, "incomplete_spec"):
            spec.option_point(spec.name, NOW)
        self.assertEqual(spec.as_record(), record)
        self.assertEqual(spec.version, fingerprint(record))
        self.assertEqual(ContractSpec.decode(canonical(record)).version, version)
        revised = replace(spec, revision_ns=NOW, missing=())
        self.assertNotEqual(revised.version, version)
        self.assertEqual(revised.version, fingerprint(revised.as_record()))
        self.catalog.append([spec, revised])
        self.assertEqual(self.catalog.version(version), spec)
        self.assertFalse(self.catalog.find(NOW, name="other"))

    def test_contract_metadata_rejects_malformed_collections(self):
        record = self.opt.as_record()
        for field, value in (
            ("aliases", "ABC"),
            ("aliases", {"ABC": 1}),
            ("missing", ""),
            ("missing", [[]]),
            ("series", ["standard"]),
        ):
            with self.subTest(field=field, value=value), self.assertRaises(Unverified):
                ContractSpec.decode(canonical(record | {field: value}))

    def test_exact_names_and_independent_deliverables(self):
        values = [
            OptionIdentity.read("occ", name)
            for name in (
                "SPXW  270319C06000000",
                "SPXW270319C06000000",
                "SPX270319C06000000",
            )
        ]
        self.assertEqual(values[0].contract, values[1].contract)
        self.assertNotEqual(values[0].contract, values[2].contract)
        self.assertEqual(values[0].original, values[1].contract.osi())
        self.assertEqual(values[1].contract.contract_id, "SPXW:2027-03-19:6000000:C")
        self.assertEqual(
            OptionContract.parse(values[0].original, "SPX"), values[0].contract
        )
        self.assertEqual(
            OptionIdentity.read("ibkr", values[0].original, underlying="SPX").contract,
            values[0].contract,
        )
        for name in [
            "QQQ1270319P00125125",
            "BRK.B270319C01000000",
            "QQQ270319C00000001",
        ]:
            self.assertEqual(OptionContract.from_osi(name).osi(padded=False), name)
        for raw in (
            "QQQ1 270319P00125125",
            "Q QQ  270319P00125125",
            "SPXW  270232C06000000",
        ):
            with self.assertRaises(ValueError):
                OptionContract.from_osi(raw)
        adj = option(
            "QQQ1",
            ident=920,
            series="adjusted",
            deliverable_shares=D(150),
            deliverable_cash=D("2.50"),
        )
        other = replace(adj, multiplier=D(50), revision_ns=NOW + 1)
        self.catalog.append([adj, other])
        self.assertEqual(self.catalog.option_multiplier(adj.name, NOW), 100)
        self.assertEqual(self.catalog.option_multiplier(adj.name, NOW + 1), 50)
        self.assertEqual(other.deliverable_shares, D(150))
        self.assertEqual(other.deliverable_cash, D("2.5"))
        for e in [reserve(adj, 1, 5), reserve(self.opt, -1, 5)]:
            self.assertEqual(step(book(), e, self.catalog)[1]["status"], "blocked")
        for kind in ("exercise", "assignment", "delivery"):
            self.assertEqual(
                step(book(), fact(self.opt, kind, 1, 5, kind=kind), self.catalog)[1][
                    "status"
                ],
                "quarantined",
            )

    def test_targets_and_tick_value_both_directions(self):
        for spec, px, n, profit in [
            (self.es, 6000, 2, "12.50"),
            (self.nq, 20000, 1, "5"),
        ]:
            order = reserve(spec, 1, px).order
            assert order is not None
            q = order.quote
            for sign in (1, -1):
                self.assertEqual(
                    target(spec, D(px), D(1), D(600000) * sign).units, n * sign
                )
                b = book()
                for e in (
                    reserve(spec, sign, px, fee=0),
                    fact(spec, "fill", sign, px, fee=0),
                    fact(
                        spec,
                        "mark",
                        0,
                        D(px) + D("0.25"),
                        fee=0,
                        now=NOW + 2,
                        kind="mark",
                    ),
                ):
                    b, out = step(b, proved(b, e), self.catalog)
                    self.assertEqual(out["status"], "applied", out)
                self.assertEqual(b.snapshot()["unrealized"], D(profit) * sign)
            kwargs: dict[str, Any] = dict(
                allocatable_capital=600000,
                reference_prices={spec.name: px},
                catalog=self.catalog,
                decision_ns=NOW,
                quotes={spec.name: q},
                fx_rates={spec.name: FX},
            )
            self.assertEqual(
                convert_research_weights_to_targets({spec.name: 1}, **kwargs)[
                    spec.name
                ].target_shares,
                n,
            )
            with self.assertRaises(TargetConversionError):
                convert_research_weights_to_targets(
                    {spec.name: 1}, multipliers={spec.name: 1}, **kwargs
                )
            with self.assertRaises(Unverified):
                require_cash_model(spec.name)
        self.assertEqual(
            target(self.es, D(6000), D(1), D(999), kind="stop", stop=D(5990)).units, 1
        )

    def test_no_risk_on_mismatch_or_insufficient_proof(self):
        for spec, px in ((self.es, 6000), (self.nq, 20000)):
            base = reserve(spec, 1, px)
            assert base.order is not None
            for cap, update, reason in [
                (30000, {}, "order_limit"),
                (2000000, {"multiplier": D(1)}, "instrument_multiplier_mismatch"),
                (2000000, {"multiplier": D(100)}, "instrument_multiplier_mismatch"),
                (
                    2000000,
                    {"quote": replace(base.order.quote, source_id="21")},
                    "quote_identity",
                ),
                (
                    2000000,
                    {"quote": replace(base.order.quote, currency="CAD")},
                    "quote_units",
                ),
                (
                    2000000,
                    {"quote": replace(base.order.quote, realtime=False)},
                    "quote_license",
                ),
                (
                    2000000,
                    {"quote": replace(base.order.quote, observed=NOW - DAY)},
                    "stale_quote",
                ),
                (
                    2000000,
                    {"quote": replace(base.order.quote, raw=D("6.13"))},
                    "off_tick",
                ),
                (
                    2000000,
                    {"quote": replace(base.order.quote, raw=D(-1))},
                    "unsupported_price",
                ),
                (
                    2000000,
                    {"quote": replace(base.order.quote, raw=D(0))},
                    "unsupported_price",
                ),
                (2000000, {}, "missing_margin"),
            ]:
                b = book(cap=cap)
                latest, out = step(
                    b, replace(base, order=replace(base.order, **update)), self.catalog
                )
                self.assertEqual(out["details"]["reason"], reason)
                self.assertEqual(latest.snapshot(), b.snapshot())
                self.assertNotIn("route", out["details"])
        margin_errors: list[dict[str, Any]] = [
            dict(source="simulation"),
            dict(until=NOW),
            dict(account="other"),
            dict(portfolio="wrong"),
            dict(worst_available=D("-0.01")),
            dict(available=NOW + 1),
            dict(initial_before=D(1)),
            dict(session="overnight"),
        ]
        for values in margin_errors:
            b = book()
            e = proved(b, reserve(self.es, 1, 6000), **values)
            self.assertEqual(step(b, e, self.catalog)[1]["status"], "blocked")

    def test_settlement_fees_and_durable_replay(self):
        j = self.journal()
        events = []
        for i, e in enumerate(future_roundtrip(self.es)):
            verified = proved(j.book, e, 0, 0) if i == 4 else proved(j.book, e)
            events.append(verified)
            row = j.post(verified)
            self.assertEqual(row["status"], "applied", row)
            self.assertEqual(j.post(verified), row)
            state = row["after"]
            if i == 0:
                self.assertEqual(row["details"]["route"]["limit"], "6000")
                self.assertEqual(row["details"]["route"]["quantity"], 1)
                self.assertEqual(row["details"]["notional"], "300000")
                self.assertEqual(state["initial"], "20000")
                self.assertEqual(state["maintenance"], "16000")
                self.assertEqual(state["reserved"], "2")
            if i == 1:
                self.assertEqual(state["cash"], "599998")
                self.assertEqual(state["available"], "579998")
                self.assertEqual(state["realized"], "0")
            if i == 2:
                self.assertEqual(state["settled"], "100")
                self.assertEqual(state["unrealized"], "0")
                self.assertEqual(state["positions"][0]["basis"], "300100")
            j = self.journal()
        end = j.book.snapshot()
        self.assertEqual(
            (end["settled"], end["realized"], end["fees"], end["net"], end["equity"]),
            (100, 50, 4, 146, 600146),
        )
        checked = list(
            compare(
                {
                    "paper": j.audit(),
                    "backtest": replay(book(), self.catalog, events),
                    "readback": self.journal().audit(),
                }
            )
        )
        self.assertGreater(len(checked), 100)
        self.assertEqual({r["status"] for r in checked}, {"通过"})
        with self.assertRaisesRegex(Unverified, "conflicting_event"):
            j.post(replace(events[-1], price=D(7000)))

    def test_option_cash_and_fees(self):
        spec = self.opt
        for fee, qty in [(0, 2), (1, 1)]:
            self.assertEqual(
                target(
                    spec,
                    D(5),
                    D(1),
                    D(1000),
                    kind="premium",
                    cash=D(1000),
                    fee=Fee(minimum=D(fee)),
                ).units,
                qty,
            )
        j = self.journal(book(1000))
        for i, e in enumerate(
            (
                reserve(spec, 1, 5, fee=1),
                fact(spec, "buy", 1, 5, fee=1),
                reserve(spec, 0, "5.25", fee=1, now=NOW + 2, key="exit"),
                fact(spec, "sell", -1, "5.25", fee=1, now=NOW + 3, order="exit"),
            )
        ):
            row = j.post(e)
            self.assertEqual(row["status"], "applied", row)
            if i == 1:
                self.assertEqual(row["after"]["cash"], "499")
                self.assertEqual(row["after"]["realized"], "0")
        self.assertEqual(j.book.cash, 1023)
        self.assertEqual(j.book.realized, 25)
        self.assertEqual(j.book.snapshot()["net"], 23)

    def test_partial_cancel_margin_and_quarantine(self):
        j = self.journal()
        j.post(proved(j.book, reserve(self.es, 2, 6000), 40000, 32000))
        item = proved(j.book, fact(self.es, "first", 1, 6000), 40000, 32000)
        j.post(item)
        self.assertEqual(self.journal().post(item), j.audit()[-1])
        self.assertEqual(j.book.snapshot()["pending"][0]["leaves"], 1)
        covered = j.post(reserve(self.es, 2, 6000, now=NOW + 2, key="more"))
        self.assertEqual(covered["details"]["delta"], 0)
        cancel = Event(
            id="cancel", kind="cancel", order_id="entry", now=NOW + 3, session="day1"
        )
        self.assertEqual(j.post(cancel)["status"], "blocked")
        j.post(proved(j.book, replace(cancel, id="ack", evidence="confirmed")))
        self.assertFalse(j.book.orders)
        self.assertEqual(j.book.initial, 20000)
        problem = j.post(fact(self.es, "new", 1, 6000, now=NOW + 4))
        self.assertEqual(problem["status"], "quarantined")
        self.assertEqual(self.journal().book.quarantine, {"new": "orphan_fill"})
        self.assertEqual(self.journal().book.cash, 599998)

    def test_worst_combinations_reversal_and_nonmonotone_margin(self):
        choice = effective(-2, 1, (Pending("buy", 2, 1), Pending("sell", -1)))
        self.assertEqual(
            (
                choice.expected,
                choice.delta,
                choice.low,
                choice.high,
                choice.close,
                choice.open,
            ),
            (3, -5, -4, 4, -3, -2),
        )
        with self.assertRaises(Unverified):
            effective(1, 0, (Pending("a", 1), Pending("a", 1)))
        b = book()

        def margin(_, e):
            return proved(
                b, e, worst_available=D("-1") if e.order.target != 2 else D(100000)
            ).margin

        item, blocked = admit_candidates(
            b, self.catalog, reserve(self.es, 3, 6000), [1, 2, 3], margin
        )
        self.assertEqual(blocked, {3: "insufficient_margin"})
        assert item is not None and item.order is not None
        self.assertEqual(item.order.target, 2)
        b, _ = step(b, item, self.catalog)
        refresh = Event(id="margin-change", kind="margin", now=NOW + 2, session="night")
        b, _ = step(
            b, proved(b, refresh, excess_after=D(-1), worst_excess=D(-1)), self.catalog
        )
        self.assertEqual(b.margin_status, "margin_deficit")
        new = reserve(self.nq, 1, 20000, now=NOW + 3, key="nq", session="night")
        self.assertEqual(
            step(b, proved(b, new), self.catalog)[1]["details"]["reason"],
            "margin_block",
        )
        b, _ = step(
            b, proved(b, replace(refresh, id="restore", now=NOW + 4)), self.catalog
        )
        self.assertIsNone(b.margin_status)

    def test_fractional_ticks_time_ladder_and_fx(self):
        with localcontext() as ctx:
            ctx.prec = 3
            self.assertEqual(treasury_quote(101, 3, 1), D("101.09765625"))
            self.assertEqual(
                future("ZT").normalize("101.09765625", NOW), D("101.09765625")
            )
            self.assertEqual(future("6J").normalize("0.0000005", NOW), D("0.0000005"))
            sofr = future(
                "SOFR", ticks=(Tick(None, D("0.005")), Tick(None, D("0.0025"), NOW + 1))
            )
            with self.assertRaises(Unverified):
                sofr.normalize("98.0025", NOW)
            self.assertEqual(sofr.normalize("98.0025", NOW + 1), D("98.0025"))
            fx = Fx("USD", "EUR", D("0.9"), NOW, NOW + DAY, "mock")
            self.assertEqual(fx.checked(self.es, "EUR", NOW), D("0.9"))
            with self.assertRaises(Unverified):
                fx.checked(self.es, "USD", NOW)
        for invalid in (0.1, True, D("NaN"), "Infinity", "1e300"):
            with self.assertRaises(Unverified):
                amount(invalid)

    def test_separate_months_cannot_generate_roll_pnl(self):
        second = future(last="2027-06-17", ident=321)
        self.catalog.append([second])
        b = book()
        for e in (
            reserve(self.es, 1, 6000, fee=0),
            fact(self.es, "fill", 1, 6000, fee=0),
        ):
            b, _ = step(b, proved(b, e), self.catalog)
        b, out = step(
            b,
            fact(second, "roll", 0, 6020, now=NOW + 2, kind="mark", fee=0),
            self.catalog,
        )
        self.assertEqual(out["status"], "blocked")
        self.assertEqual(b.snapshot()["net"], 0)
        extra = reserve(second, 1, 6020, now=NOW + 3, key="second")
        b, row = step(b, proved(b, extra, 40000, 32000), self.catalog)
        self.assertEqual(row["status"], "applied")
        self.assertEqual(b.initial, 40000)
        self.assertEqual(b.snapshot()["net"], 0)
