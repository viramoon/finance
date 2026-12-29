"""Dense synthetic F8 observations, including the historical publication path."""

from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.domain.factor_evaluation import (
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
