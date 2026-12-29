"""Dense synthetic F8 observations, including the historical publication path."""

from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.domain import factor_evaluation as daily
from fertile_finance.factor_evaluation import (
    EvaluationSession,
    EvaluationWindow,
    evaluate_factor,
    evaluate_fixed_window,
)
from fertile_finance.domain.factor_read import (
    FactorReadEvaluation,
    FactorReadPermission,
    publish_factor_read_snapshot,
)
from fertile_finance.domain.factor_approvals import (
    FactorResearchCatalog,
    ResearchError,
    ResearchState,
)
from fertile_finance.domain.research_factors import (
    FactorObservation,
    PointInTimeFactor,
    UniverseMembership,
)
from test_factor_research_catalog import definition

CUSTOM = (2, 7, 13, 37)


def inputs(n):
    start = datetime(2014, 1, 2, 21, tzinfo=UTC)
    published = start - timedelta(days=1)
    names = [f"SYN{i}.XNYS" for i in range(10)]
    factor = PointInTimeFactor(
        definition(),
        [
            FactorObservation(name, published, published, Decimal(i))
            for i, name in enumerate(names)
        ],
        [
            UniverseMembership(name, "cash_equity", published, published, True)
            for name in names
        ],
    )
    sessions = []
    for i in range(n):
        at = start + timedelta(days=i)
        closes = {name: Decimal(10000 + (j + 1) * i) for j, name in enumerate(names)}
        sessions.append(EvaluationSession(at.date(), at, closes))
    return factor, sessions


def report(size=1537):
    factor, sessions = inputs(2 * size + 2)
    windows = [
        EvaluationWindow(
            "fit", "train", sessions[0].session, sessions[size - 1].session
        ),
        EvaluationWindow(
            "validate",
            "validation",
            sessions[size].session,
            sessions[2 * size - 1].session,
        ),
        EvaluationWindow(
            "held", "out_of_sample", sessions[-2].session, sessions[-1].session
        ),
    ]
    return evaluate_factor(
        factor, sessions, windows, cost_bps=Decimal("0.15"), horizons=CUSTOM
    )


def publish(root, sample=None, *, copies=6, **kwargs):
    result = sample or report()
    factor = result.definition
    return publish_factor_read_snapshot(
        root,
        as_of=datetime(2025, 1, 1, tzinfo=UTC),
        permissions={
            (factor.factor_id, factor.version): FactorReadPermission(
                factor.license, True, True
            )
        },
        factors=[FactorResearchCatalog().register(factor)],
        evaluations=[FactorReadEvaluation(f"run{i}", result) for i in range(copies)],
        **kwargs,
    )


class HorizonTests(unittest.TestCase):
    def test_public_api_preserves_daily_evidence_and_isolates_custom_horizons(self):
        from fertile_finance.runtime.research.exchange import engine
        from fertile_finance.runtime.research.package import worker_package

        before = engine(), worker_package()
        factor, sessions = inputs(66)
        phases: tuple[daily.Phase, ...] = ("train", "validation", "out_of_sample")
        windows = [
            EvaluationWindow(
                phase, phase, sessions[start].session, sessions[start + 20].session
            )
            for start, phase in zip((0, 22, 45), phases, strict=True)
        ]
        cost = Decimal("0.15")
        legacy = daily.evaluate_factor(factor, sessions, windows, cost_bps=cost)
        public = evaluate_factor(factor, sessions, windows, cost_bps=cost)
        self.assertEqual(public.as_dict(), legacy.as_dict())
        self.assertIs(type(public), daily.FactorEvaluation)
        self.assertEqual(
            evaluate_fixed_window(factor, sessions, "train", cost_bps=cost),
            daily.evaluate_fixed_window(factor, sessions, "train", cost_bps=cost),
        )
        mixed = evaluate_factor(
            factor, sessions, windows, cost_bps=cost, horizons=(37, 7, 5, 2, 1)
        )
        for old, current in zip(legacy.windows, mixed.windows, strict=True):
            self.assertEqual(tuple(current.ic), (1, 2, 5, 7, 37))
            self.assertEqual(current.ic[1], old.ic[1])
            self.assertEqual(current.ic[5], old.ic[5])
            self.assertEqual(current.ic[7].count, 14)
            self.assertEqual(current.ic[37].count, 0)
            self.assertEqual(current.quantiles, old.quantiles)
            self.assertEqual(current.benchmark, old.benchmark)
            for row, prior in zip(current.periods, old.periods, strict=True):
                self.assertEqual(row.ic[1], prior.ic[1])
                self.assertEqual(row.ic_pairs[5], prior.ic_pairs[5])
                self.assertIsNone(row.ic[37])
                self.assertEqual(row.ic_pairs[37], 0)
            for row in current.periods[-7:]:
                self.assertIsNone(row.ic[7])
        self.assertEqual((engine(), worker_package()), before)

    def test_supplemental_horizon_uses_its_own_paired_prices_and_roundtrips(self):
        from fertile_finance.runtime.research.factor_store import _freeze, _thaw

        factor, sessions = inputs(66)
        # The second forward mark has reversed ranks and one missing close.
        sessions[2] = replace(
            sessions[2],
            closes={
                name: Decimal(10000 - i)
                for i, name in enumerate(sessions[2].closes)
                if i
            },
        )
        windows = [
            EvaluationWindow("fit", "train", sessions[0].session, sessions[21].session),
            EvaluationWindow(
                "review", "validation", sessions[22].session, sessions[43].session
            ),
            EvaluationWindow(
                "held", "out_of_sample", sessions[44].session, sessions[65].session
            ),
        ]
        report = evaluate_factor(
            factor, sessions, windows, cost_bps=Decimal("0.15"), horizons=(1, 2, 7)
        )
        first = report.windows[0].periods[0]
        self.assertEqual(first.ic_pairs, {1: 10, 2: 9, 7: 10})
        self.assertEqual(first.ic, {1: Decimal(1), 2: Decimal(-1), 7: Decimal(1)})
        restored = _thaw(_freeze(report), daily.FactorEvaluation)
        self.assertEqual(restored.as_dict(), report.as_dict())

    def test_isolated_marks_keep_accounting_independent_and_do_not_grant_access(self):
        factor, sessions = inputs(50)

        def run(horizons):
            return evaluate_fixed_window(
                factor, sessions, "train", cost_bps=Decimal("1"), horizons=horizons
            )

        original = run([1, 5, 20])
        custom = run([37, 2, 13, 7])
        self.assertEqual(list(custom.ic), list(CUSTOM))
        self.assertEqual(custom.quantiles, original.quantiles)
        self.assertEqual(custom.benchmark, original.benchmark)
        self.assertEqual(custom.ic[37].count, 13)
        for invalid in ([], [0], [True], [1, 1], [2**32], ["3"]):
            with self.assertRaises(ValueError):
                run(invalid)
        registry = FactorResearchCatalog()
        sample = report(48)
        registry.register(sample.definition)
        key = (sample.definition.factor_id, sample.definition.version)
        registry.transition(
            *key,
            ResearchState.OUT_OF_SAMPLE_VALIDATION,
            reason="test",
            evidence_ref="test/protocol",
        )
        with self.assertRaises(ResearchError):
            registry.transition(
                *key,
                ResearchState.OBSERVE_ONLY,
                reason="test",
                evidence_ref="test/check",
                report=sample,
            )

    def test_dense_evaluation_and_authorised_index(self):
        sample = report()
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = publish(root, sample, copies=3)
            previous = sha256(path.read_bytes()).hexdigest()
            index = json.loads(path.read_bytes())
            entry = index["evaluations"][0]
            self.assertNotIn("rolling_ic_series", entry["windows"][0])
            pages = path.parent / "evaluations"
            self.assertGreater(
                sum(p.stat().st_size for p in pages.glob("*.json")), 4 * 1024**2
            )
            target = pages / (entry["series_sha256"] + ".json")
            data = json.loads(target.read_bytes())
            for window in data["windows"][:2]:
                self.assertIs(window["series_truncated"], True)
                ic = window["rolling_ic_series"]
                self.assertEqual(
                    Counter(x["horizon"] for x in ic), {h: 1500 for h in CUSTOM}
                )
                equity = window["quantile_equity_series"]
                self.assertEqual(
                    Counter(x["quantile"] for x in equity),
                    {h: 1500 for h in range(1, 6)},
                )
                self.assertEqual(ic[0]["horizon"], 37)
            self.assertNotIn("rolling_ic_series", data["windows"][2])
            self.assertNotIn("quantile_equity_series", data["windows"][2])
            self.assertEqual(
                sha256(
                    publish(root, sample, copies=3, prior_digest=previous).read_bytes()
                ).hexdigest(),
                previous,
            )
            target.write_bytes(b"{}")
            with self.assertRaises(ValueError):
                publish(root, sample, copies=3, prior_digest=previous)
            self.assertEqual(sha256(path.read_bytes()).hexdigest(), previous)
