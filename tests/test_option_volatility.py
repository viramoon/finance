"""Synthetic, independent IV snapshots. Decimal fractions throughout."""

from dataclasses import replace
from datetime import date
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import CatalogIndex, Envelope, ObjectRef
from fertile_finance.core.research_dataset import HoldoutContaminationError
from fertile_finance.domain.option_evaluation import compare
from fertile_finance.domain.option_factors import Evidence, IV_COLUMNS, candidates
from fertile_finance.domain.option_volatility import IVMark, SurfacePlan, surface_digest
from fertile_finance.runtime.research.option_panels import publish, read
from fertile_finance.runtime.research.storage import Local
from test_option_factors import (
    AT,
    C,
    LICENSE,
    MIN,
    MS,
    REFS,
    SLOTS,
    SPEC,
    book,
    history,
    index,
    plan,
    ticks,
)

MODEL = "f" * 64
ANCHOR = replace(C, strike_millis=99000)
WINGS = SurfacePlan(
    ANCHOR,
    replace(C, right="P", strike_millis=95000),
    replace(C, strike_millis=105000),
    replace(ANCHOR, expiry=date(2026, 6, 26)),
    MODEL,
    D("0.995"),
    D("1.005"),
    50 * MS,
    30 * MS,
)
P = replace(plan(), surface=WINGS)


def marks(p=P, *, selected=D("0.24")):
    t = p.bar_close_ns
    values = (selected, D("0.20"), D("0.29"), D("0.21"), D("0.23"))
    return tuple(
        IVMark(
            c,
            100,
            t,
            t - 2 * MS,
            t - MS,
            D("99.50"),
            iv,
            D("1"),
            "own_quote",
            MODEL,
            t,
            t,
            t - MIN,
            t - MIN,
        )
        for c, iv in zip(WINGS.contracts(C).values(), values, strict=True)
    )


def snapshot(rows, *, plans=(P,), clock="public", pinned=None):
    ref = ObjectRef(
        "dataset_options", "iv/syn", 4, "sha256:" + (pinned or surface_digest(rows))
    )
    refs = replace(REFS, volatility=ref, clock=clock)
    catalog = index().merge_incremental(
        [Envelope(ref, "synthetic", AT, AT, LICENSE, "dev", "synthetic", "approved")]
    )
    factors = candidates(refs, catalog, version="4", at_ns=AT)
    data = Evidence(
        refs,
        history(),
        {
            C.contract_id: book(
                spans=tuple(ticks(p) for p in plans), contract=C, clock=clock
            )
        },
        (),
        factors,
        marks=rows,
    )
    return data, catalog


class Volatility(unittest.TestCase):
    def test_exact_published_dags_replay_and_revoke_separate_iv_rights(self):
        rows = marks()
        data, catalog = snapshot(rows)
        expected = data.signal(P)
        self.assertIsNone(expected.surface_issue)
        self.assertEqual(expected.values["iv_relative"], D("1.2"))
        self.assertEqual(expected.values["iv_skew"], D("0.08"))
        self.assertEqual(expected.values["iv_term"], D("0.03"))
        self.assertEqual(data.identity(P), snapshot(rows[::-1])[0].identity(P))
        with TemporaryDirectory() as tmp:
            store = Local(Path(tmp))
            result = publish(
                store, catalog, data, (P,), group="iv", version="4", at_ns=AT
            )
            self.assertEqual(len(result.panels), 9)
            self.assertEqual(
                read(store, result, result.catalog, group="iv", version="4", at_ns=AT),
                (expected,),
            )
            revoked = CatalogIndex(
                replace(e, review_state="revoked")
                if e.ref == data.refs.volatility
                else e
                for e in result.catalog.all_envelopes()
            )
            with self.assertRaises(PermissionError):
                read(store, result, revoked, group="iv", version="4", at_ns=AT)
        with self.assertRaises(ValueError):
            snapshot(marks(selected=D("0.23")), pinned=surface_digest(rows))

    def test_absence_derived_marks_lags_and_inconsistent_basis_do_not_make_a_surface(
        self,
    ):
        rows = marks()
        last = rows[-1]
        for field, value, reason in (
            ("model_sha256", "c" * 64, "basis"),
            ("multiplier", 50, "basis"),
            ("source", "interpolated", "indirect"),
            ("source", "extrapolated", "indirect"),
            ("source", "out_of_the_money", "indirect"),
            ("quote_ns", None, "unknown_age"),
            ("quote_ns", last.sample_ns - 50 * MS, "stale"),
            ("spot_ns", last.sample_ns - 40 * MS, "stale"),
            ("spot", D("99.49"), "unaligned"),
            ("iv", D(0), "invalid"),
            ("iv_error", D("1.02"), "invalid"),
            ("iv_error", None, "invalid"),
        ):
            with self.subTest(field=field, value=value):
                bad = replace(last, **{field: value})
                data, _ = snapshot((*rows[:-1], bad))
                s = data.signal(P)
                self.assertEqual(s.surface_issue, "far." + reason)
                self.assertTrue(all(s.values[name] is None for name in IV_COLUMNS))
                self.assertEqual(s.values["spread"], D("0.05"))
        self.assertEqual(
            snapshot(rows[:-1])[0].signal(P).surface_issue, "far.unavailable"
        )
        self.assertEqual(
            snapshot(rows)[0].signal(plan()).surface_issue, "iv_not_planned"
        )

    def test_revision_and_timestamp_conflict_on_both_clocks(self):
        rows = marks()
        original = rows[0]
        revision = replace(
            original,
            iv=D("0.28"),
            first_available_ts_ns=P.decision_ns,
            recorded_ts_ns=P.decision_ns + 1,
        )
        for clock, expected in (("public", "1.4"), ("recorded", "1.2")):
            data, _ = snapshot((*rows, revision), clock=clock)
            self.assertEqual(data.signal(P).values["iv_relative"], D(expected))
        delayed = replace(revision, first_available_ts_ns=P.decision_ns + 1)
        self.assertEqual(
            snapshot((*rows, delayed))[0].signal(P), snapshot(rows)[0].signal(P)
        )
        tie = replace(original, iv=D("0.28"))
        for order in ((*rows, tie), (tie, *rows)):
            self.assertEqual(
                snapshot(order)[0].signal(P).surface_issue, "selected.conflict"
            )
        later = replace(
            original,
            sample_ns=P.decision_ns,
            first_available_ts_ns=P.decision_ns,
            recorded_ts_ns=P.decision_ns,
        )
        self.assertEqual(
            snapshot((*rows, later))[0].signal(P).surface_issue, "anchor.unaligned"
        )

    def test_rate_or_dividend_inputs_have_their_own_visibility_gate(self):
        rows = marks()
        prior = replace(rows[0], model_recorded_ns=P.decision_ns + 1)
        for clock, expected in (("public", None), ("recorded", "selected.unavailable")):
            data, _ = snapshot((prior, *rows[1:]), clock=clock)
            self.assertEqual(data.signal(P).surface_issue, expected)
        future = replace(prior, model_available_ns=P.decision_ns + 1)
        for clock in ("public", "recorded"):
            data, _ = snapshot((future, *rows[1:]), clock=clock)
            self.assertEqual(data.signal(P).surface_issue, "selected.unavailable")

    def test_anchors_and_blind_boundaries_are_checked(self):
        with self.assertRaises(ValueError):
            replace(WINGS, far=replace(WINGS.far, strike_millis=101000))
        with self.assertRaises(ValueError):
            replace(plan(contract=replace(C, right="P")), surface=WINGS)
        with self.assertRaises(ValueError):
            replace(marks()[0], spot_ns=P.decision_ns)
        future = REFS.blind_start_ns
        hidden = replace(
            marks()[0],
            sample_ns=future,
            first_available_ts_ns=future,
            recorded_ts_ns=future,
        )
        with self.assertRaises(HoldoutContaminationError):
            snapshot((hidden,))

    def test_volatility_group_uses_the_same_eligible_decisions_for_every_variant(self):
        plans = tuple(
            replace(plan(i, key=f"t{n}"), surface=WINGS) for n, i in enumerate(SLOTS)
        )
        rows = tuple(
            mark
            for n, p in enumerate(plans)
            for mark in marks(p, selected=D("0.24") + D(n) / 100)
        )
        # One missing far observation on the final validation day.
        data, _ = snapshot(rows[:-1], plans=plans)
        report = compare(
            data,
            plans,
            fit_ns=plans[4].decision_ns,
            validation_start_ns=plans[5].decision_ns,
            embargo_ns=MIN,
            costs=(SPEC.fees,),
            include_volatility=True,
        )
        self.assertEqual(report.validation[1].surface_issue, "far.unavailable")
        self.assertIn(
            ("underlying", "liquidity", "volatility"), {t.groups for t in report.trials}
        )
        self.assertIn(("underlying", "liquidity"), {t.groups for t in report.trials})
        self.assertTrue(all(t.scored == 1 and t.eligible == 2 for t in report.trials))
