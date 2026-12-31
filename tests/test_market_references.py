"""All broker, exchange, entitlement, pacing and price evidence is synthetic."""

from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from decimal import Decimal
from typing import Any
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from market_examples import DAY, NOW, SECOND, future
from fertile_finance.core.contract_spec import ContractSpec, Tick, Unverified
from fertile_finance.core.market_policy import FUTURES, INDEXES
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.data_layer.reference_details import discover
from fertile_finance.data_layer.reference_queue import HistoryQueue, HistoryScope
from fertile_finance.domain.reference_plan import Capacity, Grant, select
from fertile_finance.runtime.reference_controller import Controller, Receipt


def index(root, ident):
    return ContractSpec(
        asset="index",
        source="ibkr",
        source_id=str(ident),
        root=root,
        underlying_id="index." + root,
        contract_id="index." + str(ident),
        original=root,
        name=root,
        venue=INDEXES[root],
        currency="USD",
        calendar="demo",
        zone="America/New_York",
        valid_from=NOW - DAY,
        valid_until=NOW + 365 * DAY,
        known_ns=NOW - DAY,
        received_ns=NOW - DAY,
        revision_ns=NOW - DAY,
        evidence="demo",
        settlement="none",
        unit="points",
        scale=Decimal(1),
        step=1,
        ticks=(Tick(None, Decimal("0.01")),),
        listing_since="2020-01-01",
    )


def permit(s, use="realtime", **updates):
    inputs: dict[str, Any] = dict(
        account="test",
        api="tws",
        venue=s.venue,
        source_id=s.source_id,
        use=use,
        observed_ns=NOW - DAY,
        expires_ns=NOW + 365 * DAY,
        evidence="example",
        status="granted",
    )
    inputs.update(updates)
    return Grant(**inputs)


def plan(rows, excluded=(), **opts):
    inputs: dict[str, Any] = dict(
        roots={s.root for s in rows},
        specs=rows,
        grants=[permit(s) for s in rows if s.root not in excluded],
        account="test",
        api="tws",
        at=NOW,
        capacity=Capacity(100, 0),
        liquid=[s.contract_id for s in rows],
    )
    inputs.update(opts)
    return select(**inputs)


def fixtures():
    rows = [index(root, 1000 + i) for i, root in enumerate(INDEXES)]
    for r, p in FUTURES.items():
        if not p["depth"]:
            continue
        count = 0
        for year in range(2027, 2034):
            for month in p.get("months", range(1, 13)):
                if p["model"] in ("quarter", "rate3m") and month % 3:
                    continue
                if count < p["depth"] + 4:
                    rows.append(future(r, str(date(year, month, 15)), 2000 + len(rows)))
                    count += 1
    return rows


def exchange(s):
    d = dict(
        symbol=s.root,
        exchange=s.venue,
        local=s.original,
        **{"class": s.trading_class},
        type="FUT",
        currency="USD",
        rule="demo-rule",
        con_id=int(s.source_id),
        received_ns=NOW - DAY,
        tick_hint=str(s.ticks[0].step),
        point=str(s.multiplier),
        last_date=s.name.split("-")[1],
        month=s.month,
        expiration=s.expiration.replace("-", ""),
        zone=s.zone,
        last_time="08:30:00",
    )
    cal = dict(
        root=s.root,
        **{"class": s.trading_class},
        symbol=s.root,
        venue=s.venue,
        local=s.original,
        series=s.series,
        evidence=s.evidence,
        currency=s.currency,
        calendar=s.calendar,
        source=s.venue,
        rule=d["rule"],
        received_ns=s.received_ns,
        published_ns=s.known_ns,
        revision_ns=s.revision_ns,
        review_ns=NOW + 180 * DAY,
        ticks=[{"floor": None, "step": d["tick_hint"]}],
        last_trade_ns=s.last_trade_ns,
        month=s.month,
        expiration=s.expiration,
        zone=s.zone,
        session_start_ns=s.last_trade_ns - DAY,
        session_end_ns=s.last_trade_ns,
        trading_day=s.expiration,
        closed=False,
        final_settlement_ns=s.last_trade_ns + DAY,
        point=d["point"],
        settlement=s.settlement,
        valid_from=s.valid_from,
        valid_until=s.valid_until,
        roll_ns=s.last_trade_ns - DAY,
        buffer_ns=s.buffer_ns,
        unit=s.unit,
        scale="1",
        step=1,
        listing_since=s.listing_since,
    )
    return d, cal


class Discovery(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.cat = ContractCatalog(Path(temp.name) / "catalog.db")

    def test_product_last_day_and_early_closure_are_independent(self):
        for i, root in enumerate(("ES", "NQ")):
            for k, (letter, last) in enumerate(
                zip("HMUZ", ("03-19", "06-17", "09-17", "12-17"), strict=True)
            ):
                s = future(
                    root, "2027-" + last, 100 * i + k + 1, original=root + letter + "7"
                )
                d, c = exchange(s)
                if letter == "M":
                    c["expiration"] = "2027-06-18"
                    d["expiration"] = "20270618"
                if letter == "Z":
                    d["last_time"] = "07:30:00"
                out, issues = discover(self.cat, root, [d], [c], NOW)
                self.assertEqual(issues, {})
                self.assertEqual(out[0].name, s.name)
                self.assertEqual(out[0].expiration, c["expiration"])
                self.assertEqual(
                    discover(self.cat, root, [d | {"received_ns": NOW}], [c], NOW)[0],
                    out,
                )
                self.assertFalse(
                    discover(self.cat, root, [d], [c | {"closed": True}], NOW)[0]
                )
        self.assertEqual(len(self.cat.find(NOW)), 8)

    def test_no_guessing_and_no_first_hit(self):
        s = future()
        d, c = exchange(s)
        for key, bad in (
            ("last_date", s.month),
            ("type", "FOP"),
            ("type", "BAG"),
            ("type", "CONTFUT"),
            ("class", "MES"),
            ("con_id", 0),
            ("last_time", "07:30:00"),
            ("currency", "CAD"),
            ("exchange", "CBOT"),
            ("tick_hint", "0.1"),
            ("rule", ""),
            ("point", "1"),
        ):
            a, b = discover(self.cat, s.root, [d | {key: bad}], [c], NOW)
            self.assertTrue(b, key)
            self.assertFalse(a)
        self.assertFalse(
            discover(self.cat, s.root, [d, d | {"con_id": 555}], [c], NOW)[0]
        )
        self.assertFalse(discover(self.cat, s.root, [d], [c, c], NOW)[0])
        self.assertFalse(self.cat.find(NOW))

    def test_rate_fx_standard_only(self):
        for i, root in enumerate(("6E", "6J", "6B", "SOFR", "VX")):
            s = future(root, ident=i + 1)
            d, c = exchange(s)
            d["symbol"] = c["symbol"] = FUTURES[root]["symbol"]
            c.update(reference_start="2026-12-16", reference_end="2027-03-17")
            self.assertEqual(len(discover(self.cat, root, [d], [c], NOW)[0]), 1)
            self.assertFalse(
                discover(self.cat, root, [d], [c | {"series": "weekly"}], NOW)[0]
            )
            if root == "SOFR":
                self.assertFalse(
                    discover(
                        self.cat,
                        root,
                        [d | {"symbol": "SR1"}],
                        [c | {"symbol": "SR1"}],
                        NOW,
                    )[0]
                )

    def test_priority_budget_and_multiple_outages(self):
        sample = fixtures()
        for deny, n, i in (
            ((), 89, 6),
            (("VVIX",), 90, 5),
            (("SOFR",), 81, 6),
            (("SOFR", "VVIX"), 82, 5),
        ):
            got = plan(sample, deny)
            self.assertEqual((got.futures, len(got.desired) - got.futures), (n, i))
            self.assertEqual(len(set(got.desired)), len(got.desired))
            self.assertEqual(got.coverage["breadth"], 0)
        self.assertEqual(plan(sample, ("SOFR", "VVIX")).depth["HG"], 5)
        self.assertEqual(len(plan(sample, capacity=Capacity(100, 17)).desired), 82)
        self.assertEqual(len(plan(sample, capacity=Capacity(80, 2)).desired), 75)
        self.assertNotIn("HG", plan(sample, liquid=[]).depth)
        self.assertEqual(plan(sample, roots={"ES", "NQ"}).depth, {"ES": 4, "NQ": 4})

    def test_denial_scope_and_risk_monitor(self):
        a, b = future(), future(last="2027-06-17", ident=77)
        grants = [permit(a), permit(b), permit(b, observed_ns=NOW, status="denied")]
        self.assertEqual(plan([a, b], grants=grants).desired, (a.contract_id,))
        self.assertFalse(plan([a], grants=grants, api="other").desired)
        self.assertFalse(plan([a], grants=grants, account="other").desired)
        self.assertFalse(
            plan([a], grants=grants, roots=set(), monitors=[a.contract_id]).desired
        )
        grants.append(permit(a, "monitor"))
        self.assertEqual(
            plan([a], grants=grants, roots=set(), monitors=[a.contract_id]).desired,
            (a.contract_id,),
        )

    def test_rolling_is_persistent_and_requires_fresh_receipt(self):
        a = future(roll_ns=NOW + SECOND)
        b = future(last="2027-06-17", ident=57)
        self.cat.append([a, b])

        def step(t, rows, receipt=None, session="primary", **kw):
            owner = Controller(self.cat)
            choices = plan(
                rows,
                at=t,
                capacity=Capacity(6, 0),
                active=owner.current().get("active", []),
                **kw,
            )
            return owner.step(
                choices,
                at=t,
                session=session,
                observations=[receipt] if receipt else [],
                grant_ends={s.contract_id: NOW + DAY * 120 for s in rows},
                intent="demo",
                roots=["ES"],
                history=[],
            )

        def proof(t, status="realtime", session="primary"):
            return Receipt(b.contract_id, b.version, b.source_id, status, t, session)

        self.assertEqual(step(NOW, [a, b])["active"], [a.contract_id])
        self.assertEqual(step(NOW + SECOND, [a])["active"], [a.contract_id])
        pending = step(NOW + SECOND + 1, [a, b])
        self.assertEqual(pending["pending"], b.contract_id)
        self.assertEqual(step(NOW + SECOND + 1, [a, b]), pending)
        for i, status in enumerate(("denied", "delayed", "confirmed")):
            t = NOW + SECOND + 2 + i
            self.assertEqual(
                step(t, [a, b], proof(t, status))["active"], [a.contract_id]
            )
        t = NOW + 2 * SECOND
        self.assertEqual(step(t, [a, b], proof(t), "fresh")["active"], [a.contract_id])
        self.assertEqual(
            step(t + 1, [a, b], proof(t, "realtime", "fresh"), "fresh")["active"],
            [b.contract_id],
        )
        # Old and new are separate assets, even when the research series rolls.
        controller = Controller(self.cat)
        assert a.roll_ns is not None
        key = controller.research_roll(
            a, b, decided=NOW, effective=a.roll_ns, inputs="calendar-A"
        )
        self.assertEqual(
            key,
            controller.research_roll(
                a, b, decided=NOW, effective=a.roll_ns, inputs="calendar-A"
            ),
        )
        self.assertFalse(step(a.market_end, [a])["active"])

    def _history_jobs(self, rows):
        queue = HistoryQueue(self.cat)
        day = date(2026, 12, 28)
        scope = HistoryScope(
            license_id="demo",
            listing=date(2026, 1, 2),
            permitted=day,
            earliest=day,
            requested=day,
            last=day,
            valid_until=NOW + DAY,
            query_until=NOW + DAY,
            include_expired=True,
        )
        self.cat.append(rows)
        return queue, [queue.enqueue(s, scope, NOW) for s in rows]

    def test_window_resolves_allowed_conflicts_before_applying_capacity(self):
        first = date(2027, 1, 8)
        rows = [
            future("VX", str(first + timedelta(days=i)), 100 + i) for i in range(101)
        ]
        # The first duplicate collides with a selected symbol. The second
        # collides with one that would already be outside the 100 slots.
        queue, keys = self._history_jobs(
            rows
            + [
                future("VX", rows[0].expiration, 900),
                future("VX", rows[-1].expiration, 901),
            ]
        )
        allowed = set(keys[:101])
        for i, duplicate in ((0, keys[101]), (100, keys[102])):
            with self.subTest(conflict=rows[i].name):
                pages, waiting, conflicts = queue.window([], NOW, allowed | {duplicate})
                self.assertEqual((waiting, conflicts), (0, {rows[i].name}))
                self.assertEqual(
                    [page["key"] for page in pages],
                    [key for key in keys[:101] if key != keys[i]],
                )
        self.assertEqual(queue.window([], NOW, set()), ([], 0, set()))
        with patch.object(self.cat, "connect", wraps=self.cat.connect) as connect:
            pages, waiting, conflicts = queue.window(
                [rows[-1].contract_id], NOW, allowed
            )
        self.assertEqual((len(pages), waiting, conflicts), (100, 1, set()))
        self.assertEqual(pages[0]["key"], keys[100])
        self.assertLessEqual(connect.call_count, 2)

    def test_window_checks_selected_specs_only_and_rejects_mismatches(self):
        a, b = future(), future("NQ", ident=43)
        queue, (first, second) = self._history_jobs([a, b])
        with closing(self.cat.connect()) as db, db:
            db.execute(
                "UPDATE history_ranges SET version=? WHERE key=?", (b.version, first)
            )
        with self.assertRaisesRegex(Unverified, "corrupt_history_queue"):
            queue.window([], NOW, {first, second})
        with closing(self.cat.connect()) as db, db:
            db.execute(
                "UPDATE history_ranges SET version='missing' WHERE key=?", (first,)
            )
        with self.assertRaisesRegex(Unverified, "missing_spec"):
            queue.window([], NOW, {first, second})
        self.assertEqual(queue.window([], NOW, {second})[0][0]["key"], second)
        with closing(self.cat.connect()) as db, db:
            db.execute(
                "UPDATE contract_specs SET body=(SELECT body FROM contract_specs WHERE version=?) WHERE version=?",
                (a.version, b.version),
            )
        with self.assertRaisesRegex(Unverified, "catalog_digest"):
            queue.window([], NOW, {second})

    def test_window_119_distinct_with_denials_and_retries(self):
        queue = HistoryQueue(self.cat)
        day = date(2026, 12, 28)
        scope = HistoryScope(
            license_id="demo",
            listing=date(2026, 1, 2),
            permitted=day,
            earliest=day,
            requested=day,
            last=day,
            valid_until=NOW + DAY,
            query_until=NOW + DAY,
            include_expired=True,
        )
        rows = [
            future(
                "VX", str(date.fromordinal(date(2027, 1, 8).toordinal() + i)), 100 + i
            )
            for i in range(119)
        ]
        self.cat.append(rows)
        keys = {queue.enqueue(s, scope, NOW) for s in rows}
        self.assertEqual(
            queue.enqueue(rows[0], scope, NOW), queue.enqueue(rows[0], scope, NOW)
        )
        resident = [s.contract_id for s in rows[:95]]
        window, left, ambiguous = queue.window(resident, NOW, keys)
        self.assertEqual((len(window), left, ambiguous), (100, 19, set()))
        self.assertEqual({w["identity"] for w in window[:95]}, set(resident))
        self.assertIsNone(queue.lease(NOW, window, slots=0))
        lease = queue.lease(NOW, window, slots=1)
        assert lease is not None
        first, cursor = lease
        self.assertIsNone(queue.lease(NOW + SECOND, window, slots=1))
        queue.finish(first, cursor, NOW + SECOND, "paced", "demo")
        self.assertIsNone(queue.lease(NOW + SECOND, [window[0]], slots=1))
        t = NOW + 601 * SECOND
        completed = set()
        while window:
            queue = HistoryQueue(self.cat)
            window, _, _ = queue.window(resident, t, keys)
            if not window:
                break
            if len(completed) == 1:
                self.assertEqual(len(window), 100)
            lease = queue.lease(t, window, slots=1)
            assert lease is not None
            key, when = lease
            self.assertNotIn(key, completed)
            completed.add(key)
            queue.finish(key, when, t, "complete", "demo")
            queue.finish(key, when, t, "complete", "demo")
            t += 11 * SECOND
        self.assertEqual(completed, keys)
        with self.assertRaises(Unverified):
            replace(scope, include_expired=False).bounds(rows[0], rows[0].market_end)
