"""Invented three-day evidence. No network, private market inputs or model loading."""

from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import (
    ObjectRef,
    Envelope,
    LicensePolicy,
    CatalogIndex,
    format_sha256_digest,
)
from fertile_finance.core.research_plan import decode, digest
from fertile_finance.domain.attribution_ledger import Day, Option, Sizing, Study, run
from fertile_finance.domain.handoff_evidence import (
    Case,
    Features,
    Handoff,
    Record,
    Threshold,
    closes,
    content,
    prediction,
)
from fertile_finance.domain.research_handoff import PrivateInputs, inspect_handoff
from fertile_finance.runtime.research.handoff import save
from fertile_finance.runtime.research.storage import Local
from test_window_attribution import MS, weekdays, option

CALENDAR = weekdays(3)
A, B, C = CALENDAR
NOW = C.closes + 10
PIN = A.opens - 100
CASH = D(10000)
GRANT = LicensePolicy("local", False, False, False, True)


def ref(kind, name, item):
    return ObjectRef(kind, "private/" + name, 1, format_sha256_digest(content(item)))


def scope(
    h,
    objects,
    *,
    denied=(),
    holdout=(),
    dates=None,
    mutated=None,
    expected=None,
    permit=None,
):
    binding = expected or ref("study_plan", "plan", h)
    values = {**objects, binding: h}
    envelopes = []
    for r in values:
        grant = replace(GRANT, revoked=True) if r in denied else GRANT
        partition = "holdout" if r in holdout else "dev"
        envelopes.append(
            Envelope(
                r,
                "local",
                NOW,
                (dates or {}).get(r, PIN),
                grant,
                partition,
                "synthetic",
                "research_only",
            )
        )
    source = PrivateInputs(
        CatalogIndex(envelopes),
        {**values, **(mutated or {})},
        permit or (lambda _: True),
        NOW,
        NOW + 1,
    )
    return source, binding


def audit(h, objects, **kwargs):
    env, manifest = scope(h, objects, **kwargs)
    return inspect_handoff(env, manifest, calendar=CALENDAR, endpoint_age_ns=500 * MS)


def complete(*, exit_size=30, signals=True):
    planned = Sizing(3)
    e = option(B, qty=planned, exit_size=exit_size)
    assert e.sizing == planned
    assert isinstance(e.leg, Option)
    t = e.leg
    q = ref("dataset_options", "quotes", t.quotes)
    case = Case(
        e.key,
        t.terms.contract,
        "buy",
        e.entry_ns,
        e.exit_ns,
        q,
        planned,
        t.terms,
        t.buy_limit,
        t.sell_limit,
    )
    history = run(
        Study(
            "f" * 64,
            CALENDAR,
            (
                Day(A.day, no_trade="no_signal"),
                Day(B.day, (e,)),
                Day(C.day, no_trade="no_signal"),
            ),
            CASH,
        )
    )
    expected = closes(history)
    data: dict[ObjectRef, object] = {q: t.quotes}
    src = ref("dataset_bars", "training", b"invented training series")
    m = Threshold(src, A.opens - 10, A.opens - 2, "v1", D(2))
    model = ref("model_artifact", "model", m)
    if signals:
        data.update({src: b"invented training series", model: m})
    records = []
    for s in CALENDAR:
        entered = s == B
        r = Record(
            s.day,
            s.opens + 100 * MS,
            case if entered else None,
            None if entered else "no_signal",
            close_sha256=expected[s.day],
        )
        if signals:
            f = Features(
                src, s.opens, s.opens, s.opens, "recorded", D(3 if entered else 1)
            )
            p = ref("factor_panel", s.day.isoformat(), f)
            data[p] = f
            r = replace(r, features=p)
            r = replace(r, prediction_sha256=prediction(r, model, m, f)[1])
        records.append(r)
    return Handoff(
        CALENDAR, "complete", tuple(records), CASH, model=model if signals else None
    ), data


def middle(h, **kwargs):
    a, b, c = h.records
    return replace(h, records=(a, replace(b, **kwargs), c))


def reasons(check):
    return {f.reason for f in check.missing}


class HandoffTest(unittest.TestCase):
    def test_selected_endpoints_only_files_intact_missing_two_days_and_quantity(self):
        h, data = complete(signals=False)
        r = h.records[1]
        assert r.case
        partial = replace(
            r,
            case=replace(
                r.case, sizing=None, terms=None, buy_limit=None, sell_limit=None
            ),
            close_sha256=None,
        )
        sample = Handoff(CALENDAR, "selected_cases", (partial,))
        x = audit(sample, data)
        self.assertTrue(x.files.passed)
        self.assertTrue(x.cases.passed)
        self.assertEqual(x.cases.verified, (B.day,))
        self.assertEqual(
            {f.day for f in x.plans.missing if f.reason == "missing_day"},
            {A.day, C.day},
        )
        self.assertEqual(x.plans.first_affected, A.day)
        self.assertIn("missing_quantity", reasons(x.plans))
        self.assertIn("missing_execution", reasons(x.plans))
        self.assertFalse(
            x.signals.passed or x.ledger.passed or x.original_plan_verified
        )

    def test_locked_plan_can_reconcile_without_rebuilding_signals(self):
        h, objects = complete(signals=False)
        x = audit(h, objects)
        self.assertTrue(
            x.files.passed and x.cases.passed and x.plans.passed and x.ledger.passed
        )
        self.assertTrue(x.original_plan_verified)
        self.assertFalse(x.signals.passed or x.original_signal_verified)
        self.assertEqual(x.plans.verified, tuple(s.day for s in CALENDAR))
        self.assertIsNone(x.ledger.first_affected)
        self.assertIn("missing_prediction", reasons(x.signals))

    def test_separate_modes_and_content_addressed_local_verdicts(self):
        h, objects = complete()
        locked = audit(h, objects)
        regenerated = audit(replace(h, mode="regenerate_signal"), objects)
        self.assertTrue(regenerated.original_signal_verified)
        self.assertTrue(regenerated.original_plan_verified)
        self.assertFalse(locked.original_signal_verified)
        self.assertNotEqual(locked.run_sha256, regenerated.run_sha256)
        with TemporaryDirectory() as d:
            store = Local(Path(d) / "audit")
            name = save(store, locked)
            self.assertEqual(save(store, locked), name)
            self.assertNotEqual(save(store, regenerated), name)
            report = store.require(name)
            self.assertTrue(decode(report)["ledger"]["passed"])
            for fragment in (
                b"invented",
                b"private/",
                b"threshold",
                b"SYN",
                b"10000",
                b"ask_px",
                b"bid_px",
            ):
                self.assertNotIn(fragment, report)
        ids = {locked.run_sha256, regenerated.run_sha256}
        for mode in ("replacement_strategy", "replacement_data", "stress_quantity"):
            alternative = audit(
                replace(h, mode=mode, parent_sha256=digest(h.canonical())), objects
            )
            self.assertTrue(alternative.plans.passed)
            self.assertFalse(
                alternative.original_plan_verified
                or alternative.original_signal_verified
            )
            ids.add(alternative.run_sha256)
        self.assertEqual(len(ids), 5)

    def test_gap_duplicate_and_unverified_ledger_are_separate(self):
        h, objects = complete()
        a, b, c = h.records
        for records, why in (((a, c), "missing_day"), ((a, b, b, c), "duplicate_day")):
            x = audit(replace(h, records=records), objects)
            self.assertFalse(x.plans.passed or x.ledger.passed or x.signals.passed)
            self.assertIn(why, reasons(x.plans))
            self.assertEqual(x.plans.first_affected, B.day)
            self.assertEqual(x.plans.verified, (A.day,))
        x = audit(middle(h, close_sha256="b" * 64), objects)
        self.assertTrue(x.plans.passed and x.signals.passed)
        self.assertEqual(x.ledger.first_affected, B.day)
        self.assertEqual(reasons(x.ledger), {"close_mismatch"})

    def test_direction_tampering_against_pin_and_against_prediction(self):
        h, objects = complete()
        order = h.records[1].case
        assert order
        changed = middle(h, case=replace(order, side="sell"))
        x = audit(changed, objects, expected=ref("study_plan", "plan", h))
        self.assertEqual(reasons(x.files), {"digest_mismatch"})
        self.assertFalse(x.plans.passed or x.signals.passed or x.cases.passed)
        y = audit(changed, objects)
        self.assertTrue(y.files.passed and y.cases.passed)
        self.assertIn("direction_mismatch", reasons(y.signals))
        self.assertIn("unsupported_direction", reasons(y.plans))
        self.assertEqual(y.plans.first_affected, B.day)
        self.assertNotEqual(x.run_sha256, y.run_sha256)

    def test_missing_original_quantity_and_flat_stress_are_not_inferred(self):
        h, objects = complete()
        case = h.records[1].case
        assert case
        for c, why in (
            (replace(case, sizing=None), "missing_quantity"),
            (replace(case, quantity_source="stress"), "not_original_quantity"),
        ):
            x = audit(middle(h, case=c), objects)
            self.assertTrue(x.cases.passed)
            self.assertIn(why, reasons(x.plans))
            self.assertFalse(x.ledger.passed)
        changed = middle(h, case=replace(case, sizing=Sizing(3, D(1))))
        self.assertTrue(audit(changed, objects).plans.passed)

    def test_denial_digest_drift_and_missing_local_reference(self):
        h, objects = complete()
        case = h.records[1].case
        assert case
        ref_q = case.quotes
        for kwargs, why in (
            (dict(denied=(ref_q,)), "not_authorized"),
            (dict(holdout=(ref_q,)), "holdout_isolated"),
            (dict(mutated={ref_q: b"changed"}), "digest_mismatch"),
            (dict(mutated={ref_q: None}), "missing_file"),
            (dict(permit=lambda r: r != ref_q), "not_authorized"),
        ):
            x = audit(h, objects, **kwargs)
            self.assertEqual(x.files.first_affected, B.day)
            self.assertIn(why, reasons(x.files))
            self.assertFalse(x.cases.passed or x.plans.passed or x.ledger.passed)
            self.assertTrue(x.signals.passed)

    def test_feature_visibility_model_training_cutoff_and_prediction_proof(self):
        h, objects = complete()
        b = h.records[1]
        assert b.features and h.model
        f = objects[b.features]
        assert isinstance(f, Features)
        late = replace(f, recorded_ns=b.decision_ns + 1)
        p = ref("factor_panel", "late", late)
        x = audit(middle(h, features=p), {**objects, p: late})
        self.assertEqual(x.signals.first_affected, B.day)
        self.assertIn("feature_not_visible", reasons(x.signals))
        y = audit(h, objects, dates={f.source: A.opens})
        self.assertEqual(y.signals.first_affected, A.day)
        self.assertIn("training_cutoff", reasons(y.signals))
        z = audit(middle(h, prediction_sha256="0" * 64), objects)
        self.assertEqual(reasons(z.signals), {"prediction_mismatch"})
        self.assertTrue(all(r.ledger.passed and r.plans.passed for r in (x, y, z)))
        m = objects[h.model]
        assert isinstance(m, Threshold)
        m2 = replace(m, parameter_version="v2")
        r = ref("model_artifact", "replacement", m2)
        update = audit(replace(h, model=r), {**objects, r: m2})
        self.assertIn("prediction_mismatch", reasons(update.signals))

    def test_unresolved_close_is_checkable_but_further_capital_is_unknown(self):
        h, objects = complete(exit_size=1)
        x = audit(h, objects)
        self.assertEqual(x.unsettled, (B.day,))
        self.assertEqual(x.ledger.verified, (A.day, B.day))
        self.assertEqual(x.ledger.first_affected, C.day)
        self.assertFalse(x.plans.passed or x.ledger.passed)

    def test_holdout_and_summary_are_never_full_reproduction(self):
        h, objects = complete()
        env, pin = scope(h, objects)
        verdict = inspect_handoff(
            replace(env, blind_start_ns=C.opens),
            pin,
            calendar=CALENDAR,
            endpoint_age_ns=MS,
        )
        self.assertIn("holdout_isolated", reasons(verdict.files))
        x = audit(Handoff(CALENDAR, "summary_only", ()), {})
        self.assertTrue(x.files.passed)
        self.assertFalse(
            x.cases.passed or x.signals.passed or x.ledger.passed or x.plans.passed
        )
        y = inspect_handoff(env, pin, calendar=(A, B), endpoint_age_ns=MS)
        self.assertIn("calendar_mismatch", reasons(y.files))
        self.assertFalse(y.plans.passed)

    def test_denial_precedes_private_read_and_a_new_review_rechecks_rights(self):
        h, objects = complete()
        case = h.records[1].case
        assert case
        seen = []
        denied = set()
        env, pin = scope(h, objects, permit=lambda r: r not in denied)

        class Observed(dict):
            def get(self, key, default=None):
                seen.append(key)
                return super().get(key, default)

        env = replace(env, objects=Observed(env.objects))
        self.assertTrue(
            inspect_handoff(
                env, pin, calendar=CALENDAR, endpoint_age_ns=500 * MS
            ).plans.passed
        )
        self.assertIn(case.quotes, seen)
        seen.clear()
        denied.add(case.quotes)
        result = inspect_handoff(env, pin, calendar=CALENDAR, endpoint_age_ns=500 * MS)
        self.assertNotIn(case.quotes, seen)
        self.assertIn("not_authorized", reasons(result.files))
        self.assertFalse(result.plans.passed)
        self.assertTrue(result.signals.passed)

        def unavailable(_):
            raise PermissionError("restricted detail")

        x = inspect_handoff(
            replace(env, permitted=unavailable),
            pin,
            calendar=CALENDAR,
            endpoint_age_ns=MS,
        )
        self.assertNotIn(b"restricted", x.summary())
        self.assertIn("permission_unknown", reasons(x.files))

    def test_tick_and_quote_endpoint_checks_have_independent_denominators(self):
        h, objects = complete()
        case = h.records[1].case
        assert case
        x = audit(middle(h, case=replace(case, buy_limit=D("1.001"))), objects)
        self.assertEqual(x.plans.first_affected, B.day)
        self.assertIn("off_tick", reasons(x.plans))
        self.assertTrue(x.cases.passed)
        env, pin = scope(h, objects)
        y = inspect_handoff(env, pin, calendar=CALENDAR, endpoint_age_ns=MS)
        self.assertIn("entry_stale", reasons(y.cases))
        self.assertTrue(y.ledger.passed)

    def test_missing_model_file_cannot_invalidate_a_separately_proven_quote(self):
        h, objects = complete()
        x = audit(h, objects, mutated={h.model: None})
        self.assertTrue(x.plans.passed and x.cases.passed and x.ledger.passed)
        self.assertFalse(x.files.passed or x.signals.passed)
        self.assertEqual(x.signals.first_affected, A.day)
        self.assertIn("missing_file", reasons(x.files))
