"""Approval is pinned before review and is independent of displayed F8 horizons."""

from dataclasses import asdict, replace
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import digest, encode
from fertile_finance.factor_evaluation import EvaluationWindow, evaluate_factor
from fertile_finance.domain.factor_read import (
    SNAPSHOT_PATH,
    FactorReadEvaluation,
    FactorReadPermission,
    publish_factor_read_snapshot,
)
from fertile_finance.research_catalog import (
    FactorResearchCatalog,
    RegisteredFactor,
    ResearchError,
    ResearchState as State,
)
from fertile_finance.runtime.research.factor_store import DurableFactorCatalog, EMPTY
from fertile_finance.runtime.research.storage import Local
from test_factor_horizons import CUSTOM, inputs
from test_factor_read import AS_OF
from test_factor_research_catalog import definition, report_for


def sample(*, horizons=CUSTOM, length=8, final=10, flat=False):
    factor, sessions = inputs(16 + length)
    if flat:
        sessions[23] = replace(sessions[23], closes=sessions[16].closes)
    marks = sessions[-1].closes
    sessions[-1] = replace(sessions[-1], closes=dict(list(marks.items())[:final]))
    return evaluate_factor(
        factor,
        sessions,
        [
            EvaluationWindow("fit", "train", sessions[0].session, sessions[7].session),
            EvaluationWindow(
                "check", "validation", sessions[8].session, sessions[15].session
            ),
            EvaluationWindow(
                "held", "out_of_sample", sessions[16].session, sessions[-1].session
            ),
        ],
        cost_bps=Decimal("0.150000000000000001"),
        horizons=horizons,
    )


def move(catalog, state, report=None, **options):
    factor = definition()
    return catalog.transition(
        factor.factor_id,
        factor.version,
        state,
        reason="Synthetic review",
        evidence_ref="protocol"
        if state == State.OUT_OF_SAMPLE_VALIDATION
        else "report",
        report=report,
        **options,
    )


class PinnedApprovalTests(unittest.TestCase):
    def setUp(self):
        self.factor = definition()
        self.key = self.factor.factor_id, self.factor.version
        self.catalog = FactorResearchCatalog()
        self.catalog.register(self.factor, approval_horizon=7)
        self.frozen = move(self.catalog, State.OUT_OF_SAMPLE_VALIDATION)

    def test_registration_pins_one_horizon_even_after_reversal(self):
        report = sample()
        self.assertNotIn(1, report.windows[-1].ic)
        self.assertIs(
            self.catalog.register(self.factor, approval_horizon=7), self.frozen
        )
        with self.assertRaises(TypeError):
            move(self.catalog, State.OBSERVE_ONLY, report, approval_horizon=2)
        move(self.catalog, State.OBSERVE_ONLY, report)
        move(self.catalog, State.BACKTEST_SELECTABLE, report)
        self.assertEqual(self.catalog.select_for_backtest(*self.key), self.factor)
        for state in (
            State.OBSERVE_ONLY,
            State.OUT_OF_SAMPLE_VALIDATION,
            State.RESEARCH,
        ):
            self.assertEqual(move(self.catalog, state).approval_horizon, 7)
            with self.assertRaises(ResearchError):
                self.catalog.select_for_backtest(*self.key)
            for options in ({}, {"approval_horizon": 2}):
                with self.assertRaises(ResearchError) as conflict:
                    self.catalog.register(self.factor, **options)
                self.assertEqual(conflict.exception.code, "factor_version_conflict")
        move(self.catalog, State.OUT_OF_SAMPLE_VALIDATION)
        with self.assertRaises(ResearchError):
            move(self.catalog, State.OBSERVE_ONLY, sample(horizons=(2, 37)))
        self.assertEqual(
            move(self.catalog, State.OBSERVE_ONLY, report).approval_horizon, 7
        )
        other = self.catalog.register(replace(self.factor, version="1.1.0"))
        self.assertEqual(other.approval_horizon, 1)

    def test_only_pairs_for_defined_ic_at_the_pinned_horizon_count(self):
        nine = sample(horizons=(1, 7), final=9)
        row = nine.windows[-1].periods[0]
        self.assertEqual(row.ic_pairs, {1: 10, 7: 9})
        move(self.catalog, State.OBSERVE_ONLY, nine)
        with self.assertRaises(ResearchError) as insufficient:
            move(self.catalog, State.BACKTEST_SELECTABLE, nine)
        self.assertEqual(insufficient.exception.code, "insufficient_research_breadth")
        # The wider first cross section has constant returns and no defined IC.
        mixed = sample(length=9, final=9, flat=True)
        first, second = mixed.windows[-1].periods[:2]
        self.assertEqual(first.ic_pairs[7], 10)
        self.assertIsNone(first.ic[7])
        self.assertEqual(second.ic_pairs[7], 9)
        self.assertIsNotNone(second.ic[7])
        with self.assertRaises(ResearchError) as insufficient:
            move(self.catalog, State.BACKTEST_SELECTABLE, mixed)
        self.assertEqual(insufficient.exception.code, "insufficient_research_breadth")
        move(self.catalog, State.BACKTEST_SELECTABLE, sample(length=9, final=9))

    def test_zero_and_negative_rank_ic_are_evidence_without_a_performance_filter(self):
        factor, sessions = inputs(24)
        windows = [w.window for w in sample().windows]
        for multipliers, expected in (
            ((2, 1), -1),
            ((2, 4, 1, 3), 0),
            (tuple(range(10, 0, -1)), -1),
        ):
            marks = {
                name: close * multiple
                for (name, close), multiple in zip(
                    sessions[16].closes.items(), multipliers
                )
            }
            sessions[-1] = replace(sessions[-1], closes=marks)
            report = evaluate_factor(
                factor, sessions, windows, cost_bps=Decimal(0), horizons=(2, 7)
            )
            row = report.windows[-1].periods[0]
            self.assertEqual(row.ic[2], Decimal(1))
            self.assertEqual(row.ic[7], Decimal(expected))
            self.assertEqual(row.ic_pairs[7], len(multipliers))
            move(self.catalog, State.OBSERVE_ONLY, report)
            if len(multipliers) < 10:
                with self.assertRaises(ResearchError):
                    move(self.catalog, State.BACKTEST_SELECTABLE, report)
                move(self.catalog, State.OUT_OF_SAMPLE_VALIDATION)
            else:
                move(self.catalog, State.BACKTEST_SELECTABLE, report)

    def test_wrong_version_wrong_phase_short_window_and_flat_marks_fail(self):
        report = sample()
        short = sample(length=7)
        self.assertEqual(short.windows[0].ic[7].count, 1)
        self.assertEqual(short.windows[-1].ic[7].count, 0)
        for invalid in (
            sample(horizons=(1, 2, 13, 37)),
            short,
            sample(flat=True),
            sample(final=1),
            replace(report, windows=report.windows[:2]),
            replace(report, definition=replace(self.factor, data_version="other")),
            replace(report, definition=replace(self.factor, version="1.1.0")),
            replace(report, definition=replace(self.factor, definition="other")),
            replace(report, windows=(*report.windows, report.windows[-1])),
        ):
            with self.assertRaises(ResearchError) as rejected:
                move(self.catalog, State.OBSERVE_ONLY, invalid)
            self.assertEqual(rejected.exception.code, "invalid_research_evidence")
            self.assertIs(self.catalog.get(*self.key), self.frozen)

    def test_disjoint_windows_use_session_offsets_even_with_gaps_in_calendar(self):
        factor, daily = inputs(38)
        sessions = daily[::2]
        days = [session.session for session in sessions]
        windows = [
            EvaluationWindow("fit", "train", days[0], days[1]),
            EvaluationWindow("check", "validation", days[2], days[3]),
            EvaluationWindow("held-a", "out_of_sample", days[4], days[10]),
            EvaluationWindow("held-b", "out_of_sample", days[11], days[17]),
        ]

        def evaluate(horizon):
            return evaluate_factor(
                factor, sessions, windows, cost_bps=Decimal(0), horizons=(horizon,)
            )

        # Each held window spans 12 calendar days, but only seven marks.
        with self.assertRaises(ResearchError):
            move(self.catalog, State.OBSERVE_ONLY, evaluate(7))
        windows[-1] = replace(windows[-1], end=days[18])
        report = evaluate(7)
        self.assertEqual(
            [window.ic[7].count for window in report.windows], [0, 0, 0, 1]
        )
        # An additional independently evaluated window cannot supply a fallback
        # horizon, or invalidate evidence in the second window.
        other = evaluate(2)
        mixed = replace(report, windows=(*other.windows[:-1], report.windows[-1]))
        move(self.catalog, State.OBSERVE_ONLY, mixed)
        move(self.catalog, State.BACKTEST_SELECTABLE, report)

    def test_malformed_calendar_ic_and_pair_counts_cannot_supply_evidence(self):
        report = sample(horizons=(7,))
        held = report.windows[-1]
        first, *rest = held.periods
        for rows in (
            (first, *rest[:-1]),
            (first, first, *rest),
            (*rest, first),
            (replace(first, decision_ts=rest[0].decision_ts), *rest),
            (replace(first, ic_pairs={Decimal(7): 10}), *rest),
            (replace(first, ic_pairs={2: 10}), *rest),
            (replace(first, ic_pairs={7: True}), *rest),
            (replace(first, ic_pairs={7: 1}), *rest),
            (replace(first, ic_pairs={7: 11}), *rest),
            (replace(first, ic_pairs={7: Decimal(10)}), *rest),
            (replace(first, ic={7: Decimal("NaN")}), *rest),
            (
                replace(first, ic={7: Decimal("1.0000000000000000000000000000000001")}),
                *rest,
            ),
            (replace(first, ic={7: "1"}), *rest),
            (
                first,
                *rest[:-1],
                replace(rest[-1], ic=first.ic, ic_pairs=first.ic_pairs),
            ),
        ):
            changed = replace(held, periods=rows)
            forged = replace(report, windows=(*report.windows[:-1], changed))
            with self.assertRaises(ResearchError):
                move(self.catalog, State.OBSERVE_ONLY, forged)
        self.assertIs(self.catalog.get(*self.key), self.frozen)


class DurableHorizonTests(unittest.TestCase):
    def setUp(self):
        self.area = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.audit = Local(self.area / "book").root
        self.data = Local(self.area / "read").root
        self.index = self.data / SNAPSHOT_PATH
        self.factor = definition()
        self.key = self.factor.factor_id, self.factor.version
        self.access = FactorReadPermission(self.factor.license, True, True)
        self.store = DurableFactorCatalog(self.audit)
        self.head = EMPTY

    def register(self, **options):
        self.head = self.store.register(
            self.factor, expected=self.head, reviewer="research", **options
        )

    def advance(self, state, report=None):
        self.head = move(
            self.store, state, report, expected=self.head, reviewer="review"
        )

    def reopen(self):
        self.store = DurableFactorCatalog(self.audit)
        return self.store.read(expected=self.head)

    def publish(self, *, prior=EMPTY, **changes):
        grant = self.area / "grant"
        grant.write_bytes(
            encode(
                {
                    "schema": "factor-publication.v1",
                    "head": self.head,
                    "prior_digest": prior,
                    "as_of": AS_OF.isoformat(),
                    "expires_at": int(time.time()) + 60,
                    "items": [
                        {
                            "factor_id": self.key[0],
                            "version": self.key[1],
                            **asdict(self.access),
                        }
                    ],
                    **changes,
                }
            )
        )
        grant.chmod(0o600)
        return self.store.publish(self.data, grant)["snapshot"]

    def test_legacy_bytes_and_one_session_gate_are_unchanged(self):
        # Stable synthetic bytes from the original one-session protocol.
        self.enterContext(patch("time.time_ns", return_value=1770012345678901234))
        self.register(approval_horizon=1)
        self.assertEqual(
            self.head,
            "70c09f02f3adfda81b077d4fa2b7fbf07f4211ef589a65d33b2013c52874b7a6",
        )
        self.register()
        self.assertEqual(self.reopen().catalog.get(*self.key).approval_horizon, 1)
        with self.assertRaises(ResearchError):
            self.register(approval_horizon=7)
        self.advance(State.OUT_OF_SAMPLE_VALIDATION)
        with self.assertRaises(ResearchError):
            self.advance(State.OBSERVE_ONLY, sample())
        original = report_for(self.factor)
        self.advance(State.OBSERVE_ONLY, original)
        self.advance(State.BACKTEST_SELECTABLE, original)
        self.assertEqual(
            self.head,
            "e8de5cb5e3166f96e7a8264a93547332e40b0554d116db9263d775cef33a6f82",
        )
        self.assertEqual(
            self.publish(),
            "3eecf0e55937d605ab1150106302b4c5f2838fad4339debf0f4ba9e2dafb47e4",
        )
        self.assertNotIn(b"approval_horizon", self.index.read_bytes())

    def test_positive_integer_only_including_retries(self):
        for invalid in (0, -1, True, False, "7", None, Decimal(7), [7], (2, 7), 2**32):
            with self.assertRaises(ResearchError):
                self.register(approval_horizon=invalid)
            self.assertRaises(
                ResearchError, RegisteredFactor, self.factor, approval_horizon=invalid
            )
        self.assertEqual(self.reopen().revision, 0)
        self.register(approval_horizon=2**32 - 1)
        self.assertEqual(
            self.reopen().catalog.get(*self.key).approval_horizon, 2**32 - 1
        )
        with self.assertRaises(ResearchError):
            self.register(approval_horizon=Decimal(2**32 - 1))

    def test_custom_replay_reversal_and_independent_publication(self):
        self.register(approval_horizon=37)
        registered = self.head
        self.register(approval_horizon=37)
        self.assertEqual(registered, self.head)
        self.assertEqual(self.reopen().catalog.get(*self.key).approval_horizon, 37)
        # An unrelated research report can be published with separate permission.
        other = sample(horizons=(2, 7))
        self.advance(State.OUT_OF_SAMPLE_VALIDATION, other)
        with self.assertRaises(ValueError):
            self.publish(head=registered)
        with self.assertRaises(ValueError):
            self.publish(items=[])
        self.assertFalse(self.index.exists())
        previous = self.publish()
        shown = json.loads(self.index.read_bytes())
        (item,) = shown["factors"]
        self.assertEqual(item["details"]["approval_horizon"], 37)
        self.assertNotIn("ic", item["details"])
        self.assertEqual(set(shown["evaluations"][0]["windows"][0]["ic"]), {"2", "7"})
        before = set(self.audit.iterdir())
        with self.assertRaises(ResearchError):
            self.advance(State.OBSERVE_ONLY, sample(length=37))
        self.assertEqual(set(self.audit.iterdir()), before)
        reviewed = sample(length=38)
        self.advance(State.OBSERVE_ONLY, reviewed)
        self.advance(State.BACKTEST_SELECTABLE, reviewed)
        result = self.reopen()
        self.assertEqual(result.catalog.select_for_backtest(*self.key), self.factor)
        self.assertEqual(result.evaluations[-1].report, reviewed)
        self.publish(prior=previous)
        current = json.loads(self.index.read_bytes())
        (selected,) = current["factors"]
        self.assertEqual(selected["object_ref"], item["object_ref"])
        self.assertEqual(selected["details"]["approval_horizon"], 37)
        self.assertTrue(selected["selectable_for_backtest"])
        self.assertFalse(selected["tradable"])
        for report in current["evaluations"]:
            held = report["windows"][-1]
            for key in (
                "rolling_ic_series",
                "quantile_equity_series",
                "periods",
                "ic_pairs",
            ):
                self.assertNotIn(key, held)
        self.advance(State.OBSERVE_ONLY)
        self.reopen()
        with self.assertRaises(ResearchError):
            self.register(approval_horizon=7)
        with self.assertRaises(ResearchError):
            self.register()
        with self.assertRaises(ResearchError):
            self.advance(State.BACKTEST_SELECTABLE, other)
        self.advance(State.BACKTEST_SELECTABLE, reviewed)
        self.assertEqual(self.reopen().catalog.get(*self.key).approval_horizon, 37)

    def test_transition_cannot_override_the_registration_during_replay(self):
        self.register(approval_horizon=7)
        self.advance(State.OUT_OF_SAMPLE_VALIDATION)
        latest = sorted(self.audit.glob("review-*"))[-1]
        record = json.loads(latest.read_bytes())
        record["action"]["approval_horizon"] = 2
        body = encode(record)
        latest.unlink()
        self.store.store.put(f"review-00000002-{digest(body)}.json", body)
        with self.assertRaisesRegex(ValueError, "Invalid approval action"):
            self.store.read(expected=digest(body))

    def test_merge_binds_the_pin_but_peer_mentions_have_no_approval_policy(self):
        self.register(approval_horizon=7)
        prior = self.publish()
        first = self.index.read_bytes()
        catalog = FactorResearchCatalog()
        catalog.register(self.factor, approval_horizon=37)
        moved = move(catalog, State.OUT_OF_SAMPLE_VALIDATION)
        with self.assertRaisesRegex(ValueError, "Cannot replace"):
            publish_factor_read_snapshot(
                self.data,
                as_of=AS_OF,
                permissions={self.key: self.access},
                prior_digest=prior,
                factors=[moved],
            )
        self.assertEqual(first, self.index.read_bytes())
        another = replace(self.factor, factor_id="another")
        report = replace(report_for(another), peer_definitions=(self.factor,))
        publish_factor_read_snapshot(
            self.data,
            as_of=AS_OF,
            prior_digest=prior,
            permissions={
                self.key: self.access,
                ("another", another.version): self.access,
            },
            factors=[RegisteredFactor(another)],
            evaluations=[FactorReadEvaluation("comparison", report)],
        )
        self.assertIn(
            json.loads(first)["factors"][0],
            json.loads(self.index.read_bytes())["factors"],
        )
