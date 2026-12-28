"""Invented dev events, maturities and price paths. No supplier data or network."""

from dataclasses import replace
from datetime import date
from decimal import Decimal as D, localcontext
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from typing import TypedDict

from fertile_finance.core.object_ref import (
    CatalogIndex,
    Envelope,
    LicensePolicy,
    ObjectRef,
)
from fertile_finance.core.option_contract import OptionContract
from fertile_finance.core.research_dataset import (
    EquityBarRecord,
    OptionChainEntry,
    OptionOpenInterestRecord,
)
from fertile_finance.domain.option_evaluation import compare
from fertile_finance.domain.option_factors import Evidence, Inputs, Plan, candidates
from fertile_finance.domain.option_replay import Cost, ReplaySession
from fertile_finance.runtime.research.option_panels import publish, read
from fertile_finance.runtime.research.storage import Local
from test_option_replay import T, MS, SPEC, book, q, segment

DAY = 86400 * 10**9
MIN = 60 * 10**9
AT = T + DAY
C = OptionContract("SYN", date(2026, 6, 18), 100000, "C")
REFS = Inputs(
    ObjectRef("dataset_bars", "etf/syn", 1, "sha256:" + "a" * 64),
    ObjectRef("dataset_bars", "etf/benchmark", 1, "sha256:" + "b" * 64),
    ObjectRef("dataset_options", "options/syn", 1, "sha256:" + "c" * 64),
    "public",
    AT + DAY,
)
LICENSE = LicensePolicy("synth", False, False, False, True, AT + DAY)
SLOTS = (-8, -7, -6, -5, -4, -1, 0)


class PanelArgs(TypedDict):
    group: str
    version: str
    at_ns: int


class Comparison(TypedDict):
    fit_ns: int
    validation_start_ns: int
    embargo_ns: int
    costs: tuple[Cost, ...]


def index():
    return CatalogIndex(
        Envelope(r, "synthetic", AT, AT, LICENSE, "dev", "synthetic", "approved")
        for r in (REFS.bars, REFS.benchmark, REFS.options)
    )


def bar(t, symbol, px, volume=100, *, late=0, recorded=0):
    return EquityBarRecord(
        symbol + ".XNAS",
        symbol,
        "1m",
        "America/New_York",
        "XNYS",
        "point_in_time_split",
        "split-v1",
        t,
        t + late,
        t + recorded,
        "bar",
        D(px),
        D(px) + 1,
        D(px) - 1,
        D(px),
        D(volume),
        D(px) * volume,
    )


def day(ns):
    return date.fromisoformat("2026-06-09").fromordinal(
        date(2026, 6, 9).toordinal() + (ns - T) // DAY
    )


def plan(i=0, contract=C, key="test"):
    t = T + i * DAY
    y = t - (3 if i in (-8, -1) else 1) * DAY
    selected = OptionChainEntry(
        contract.contract_id,
        contract.root,
        contract.underlying,
        str(contract.expiry),
        contract.strike,
        contract.right,
        D(100),
        y,
        y,
        y,
    )
    terms = replace(
        SPEC,
        contract=contract,
        expiry_ns=T + (contract.expiry - date(2026, 6, 9)).days * DAY + 5 * MIN,
        initial_quantity=0,
        initial_unit_price=D(0),
        latency_ns=10 * MS,
    )
    return Plan(
        key,
        ReplaySession(day(t), t, t + 5 * MIN),
        "SYN.XNAS",
        "BEN.XNAS",
        selected,
        y + MIN,
        t + MIN,
        t + MIN + 10 * MS,
        t + 2 * MIN,
        t + 2 * MIN + 20 * MS,
        24,
        D("3.00"),
        D("0.50"),
        terms,
    )


def ticks(p, size: int | None = 30, entry="2.55", exit="2.75", tie=False):
    c = p.terms.contract
    start = p.bar_close_ns
    values = [
        q(0, 30, contract=c, start=start, ask_px=D(entry)),
        q(
            60000,
            bid_size=D(size) if size is not None else None,
            contract=c,
            start=start,
            bid_px=D(exit),
            ask_px=D(exit) + D("0.01"),
        ),
    ]
    if tie:
        values.append(replace(values[0], bid_size=D(18)))
    return segment(*values, session=p.session)


def history():
    values = []
    for j, i in enumerate((-11, *SLOTS)):
        t = T + i * DAY
        px = 100 + (j if j % 2 else -j)
        values.extend(
            (
                bar(t + MIN, "SYN", px, 100 + j * j),
                bar(t + MIN, "BEN", 101),
                bar(t + 2 * MIN, "SYN", px + (1 if j % 2 else -1)),
            )
        )
    return values


def evidence(spans=None, bars=None, oi=(), refs=REFS):
    factors = candidates(refs, index(), version="1.0.0", at_ns=AT)
    return Evidence(
        refs,
        history() if bars is None else bars,
        {
            c.contract_id: book(spans=segments, contract=c, clock=refs.clock)
            for c, segments in (
                spans if spans is not None else {C: (ticks(plan()),)}
            ).items()
        },
        oi,
        factors,
    )


class OptionFactorTest(unittest.TestCase):
    def test_adjusted_underlying_and_benchmark_need_independent_pit_evidence(self):
        p = plan()
        for focus in ("SYN.XNAS", "BEN.XNAS"):
            with self.subTest(focus=focus):
                bars = [
                    replace(row, corporate_action_revision="unverified")
                    if row.instrument_id == focus
                    else row
                    for row in history()
                ]
                with self.assertRaisesRegex(ValueError, "adjustment"):
                    evidence(bars=bars).signal(p)

    def test_exit_adjustment_is_checked_only_when_the_label_matures(self):
        p = plan()
        bars = [
            replace(row, corporate_action_revision="unverified")
            if row.exchange_ts_ns == p.exit_ns
            else row
            for row in history()
        ]
        data = evidence(bars=bars)
        self.assertEqual(data.signal(p), evidence().signal(p))
        with self.assertRaisesRegex(ValueError, "adjustment"):
            data.label(p)

    def test_multiple_terms_strikes_publish_read_recompute_without_labels(self):
        opts = (
            C,
            replace(C, strike_millis=101000),
            replace(C, expiry=date(2026, 6, 26)),
        )
        plans = tuple(plan(contract=c, key=f"sample-{n}") for n, c in enumerate(opts))
        spans = {
            c: (ticks(p, size=18 + n),)
            for n, (c, p) in enumerate(zip(opts, plans, strict=True))
        }
        data = evidence(spans)
        signals = tuple(data.signal(p) for p in plans)
        self.assertEqual(len({s.contract_id for s in signals}), 3)
        self.assertEqual(signals[0].values["spread"], D("0.05"))
        self.assertEqual(signals[0].values["age_ns"], D(10 * MS))
        for name in ("relative_strength", "volume_surprise"):
            value = signals[0].values[name]
            assert value is not None
            self.assertGreater(value, 0)
        with TemporaryDirectory() as tmp:
            store = Local(Path(tmp))
            args = PanelArgs(group="study/options", version="2", at_ns=AT)
            result = publish(store, index(), data, tuple(reversed(plans)), **args)
            self.assertEqual(read(store, result, result.catalog, **args), signals)
            self.assertEqual(len(result.panels), 6)
            self.assertTrue(
                all(p.envelope.review_state == "research_only" for p in result.panels)
            )
            self.assertEqual(
                publish(store, result.catalog, data, plans, **args).manifest_sha256,
                result.manifest_sha256,
            )
            with self.assertRaises(PermissionError):
                read(
                    store,
                    result,
                    result.catalog,
                    group="study/options",
                    version="2",
                    at_ns=AT + DAY,
                )
            with self.assertRaises(ValueError):
                publish(
                    store,
                    result.catalog,
                    data,
                    (replace(plans[0], quantity=7), *plans[1:]),
                    **args,
                )
            revoked = CatalogIndex(
                replace(e, review_state="revoked") if e.ref == REFS.bars else e
                for e in result.catalog.all_envelopes()
            )
            with self.assertRaises(PermissionError):
                read(store, result, revoked, **args)
            for path in store.root.glob("*.json"):
                self.assertNotIn(b'"direction"', path.read_bytes())
                self.assertNotIn(b'"net"', path.read_bytes())
            next(store.root.glob("factor-*.json")).write_bytes(b"{}")
            with self.assertRaises(ValueError):
                read(store, result, result.catalog, **args)

    def test_late_revisions_published_interest_and_contract_roll(self):
        p = plan()
        h = history()
        before = evidence().signal(p)
        late = bar(p.bar_close_ns, "SYN", 300, late=30 * MS, recorded=30 * MS)
        self.assertEqual(evidence(bars=[late, *h]).signal(p), before)
        self.assertEqual(
            evidence(
                bars=[replace(late, first_available_ts_ns=p.bar_close_ns), *h],
                refs=replace(REFS, clock="recorded"),
            ).signal(p),
            before,
        )
        conflict = replace(
            late, first_available_ts_ns=p.bar_close_ns, recorded_ts_ns=p.bar_close_ns
        )
        self.assertIsNotNone(evidence(bars=[*h, conflict]).signal(p).bar_issue)
        oi = OptionOpenInterestRecord(
            C.contract_id,
            "SYN",
            "SYN",
            str(C.expiry),
            C.strike,
            "C",
            D(100),
            "2026-06-08",
            D(50),
            T - DAY,
            None,
            p.decision_ns,
            p.decision_ns,
        )
        for delay, expected in ((0, D(50)), (1, None)):
            released = replace(
                oi,
                first_available_ts_ns=p.decision_ns + delay,
                recorded_ts_ns=p.decision_ns + delay,
            )
            self.assertEqual(
                evidence(oi=[released]).signal(p).values["open_interest"], expected
            )
        self.assertIsNone(
            evidence(oi=[replace(oi, as_of_session_date=str(p.session.day))])
            .signal(p)
            .values["open_interest"]
        )
        roll = plan(contract=replace(C, expiry=date(2026, 6, 26)))
        self.assertEqual(evidence().label(roll).reason, "uncovered")
        self.assertEqual(
            evidence()
            .label(replace(p, selection=replace(p.selection, is_listed=False)))
            .reason,
            "unlisted",
        )

    def test_same_direction_different_capacity_cost_and_rejections(self):
        p = plan()
        with localcontext(prec=3):
            good = evidence().label(p)
        self.assertEqual(
            (good.direction, good.complete, good.net), (1, True, D("448.80"))
        )
        wider = evidence({C: (ticks(p, entry="2.85"),)}).label(p)
        assert wider.net is not None
        self.assertLess(wider.net, 0)
        partial = evidence({C: (ticks(p, size=18),)}).label(p)
        self.assertEqual(
            (partial.entry, partial.exit, partial.remaining, partial.complete),
            (24, 18, 6, False),
        )
        self.assertIsNone(partial.net)
        assert partial.zero_recovery_pnl is not None
        self.assertLess(partial.zero_recovery_pnl, 0)
        missing = evidence({C: (ticks(p, size=None),)}).label(p)
        self.assertIsNone(missing.complete)
        self.assertEqual(missing.reason, "unknown_size")
        tied = evidence({C: (ticks(p, tie=True),)})
        self.assertEqual(tied.signal(p).quote_issue, "ambiguous_order")
        self.assertIsNone(tied.label(p).executable)
        expensive = evidence().label(
            replace(p, terms=replace(p.terms, fees=Cost(D("1.65"), D(1))))
        )
        self.assertEqual(expensive.net, D("400.80"))
        reject = evidence().label(replace(p, buy_limit=D("2.50")))
        self.assertEqual(
            (reject.reason, reject.executable, reject.complete, reject.net),
            ("limit", True, False, None),
        )
        self.assertEqual(
            evidence().label(replace(p, no_trade="decision-skip")).reason,
            "decision-skip",
        )
        self.assertTrue(
            all(x.direction == 1 for x in (wider, partial, missing, expensive, reject))
        )

    def test_mature_only_embargo_and_cost_ablations(self):
        plans = tuple(plan(i, key=f"row-{n}") for n, i in enumerate(SLOTS))
        spans = {
            C: tuple(
                ticks(p, entry="2.56" if n % 2 else "2.52") for n, p in enumerate(plans)
            )
        }
        data = evidence(spans)
        settings = Comparison(
            fit_ns=plans[4].decision_ns,
            validation_start_ns=plans[5].decision_ns,
            embargo_ns=MIN,
            costs=(SPEC.fees, Cost(D("1.65"), D(1))),
        )
        report = compare(data, plans, **settings)
        self.assertEqual(report.training_keys, tuple(p.key for p in plans[:4]))
        self.assertEqual(report.purged, ("row-4",))
        self.assertEqual(len(report.validation), 2)
        self.assertEqual(len({t.trial_sha256 for t in report.trials}), 6)
        self.assertTrue(
            all(t.cross_sectional_ic is None and t.eligible == 2 for t in report.trials)
        )
        self.assertTrue(all(t.coverage == 1 for t in report.trials))
        # First validation row is odd, at 2.56 ask and 2.75 bid.
        self.assertEqual(
            report.labels_by_cost[1][0].net,
            (D("2.75") - D("2.56")) * 24 * 100 - 2 * D("1.65") * 24,
        )
        self.assertEqual(report.labels_by_cost[1][1].net, D("472.80"))
        self.assertEqual(report, compare(data, tuple(reversed(plans)), **settings))
        too_late = replace(plans[2], label_available_ns=plans[5].decision_ns)
        self.assertIn(
            too_late.key,
            compare(data, (*plans[:2], too_late, *plans[3:]), **settings).purged,
        )
        with self.assertRaises(ValueError):
            compare(
                data,
                (
                    *plans[:-1],
                    replace(plans[-1], label_available_ns=REFS.blind_start_ns),
                ),
                **settings,
            )
        with self.assertRaises(ValueError):
            compare(data, plans, **Comparison({**settings, "embargo_ns": 5 * DAY}))

    def test_overlapping_windows_and_unavailable_interest(self):
        plans = tuple(plan(i, key=f"sample-{n}") for n, i in enumerate(SLOTS))
        data = evidence({C: tuple(ticks(p) for p in plans)})

        def assess(rows):
            return compare(
                data,
                rows,
                fit_ns=plans[4].decision_ns,
                validation_start_ns=plans[5].decision_ns,
                embargo_ns=MIN,
                costs=(SPEC.fees,),
                include_interest=True,
            )

        empty = assess(plans)
        self.assertEqual(len(empty.trials), 5)
        for t in empty.trials:
            self.assertEqual(
                (
                    t.training,
                    t.scored,
                    t.coverage,
                    t.conditional_net,
                    t.time_rank_correlation,
                ),
                (0, 0, D(0), None, None),
            )
        for p in (plans[0], plans[-1]):
            with self.assertRaisesRegex(ValueError, "overlapping"):
                assess(
                    (*plans, replace(p, key="duplicate", decision_ns=p.decision_ns + 1))
                )
        self.assertNotEqual(
            data.identity(plans[-1]), evidence(bars=history()[:-1]).identity(plans[-1])
        )
        self.assertEqual(
            data.signal(plans[-1]),
            evidence({C: tuple(ticks(p) for p in plans)}, bars=history()[:-1]).signal(
                plans[-1]
            ),
        )

    def test_no_escalation_or_holdout(self):
        for changed in ("holdout", "revoked"):
            env = index().get(REFS.bars)
            assert env
            bad = (
                replace(env, visibility_partition="holdout")
                if changed == "holdout"
                else replace(env, review_state="revoked")
            )
            with self.assertRaises(ValueError):
                candidates(REFS, CatalogIndex([bad]), version="1.0.0", at_ns=AT)
        with self.assertRaises(ValueError):
            evidence(refs=replace(REFS, blind_start_ns=T + MIN))
        with self.assertRaises(ValueError):
            evidence().signal(
                replace(
                    plan(),
                    selection=replace(
                        plan().selection, first_available_ts_ns=T + 2 * MIN
                    ),
                )
            )
