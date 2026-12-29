"""Crash boundaries, exact evidence replay and approved read-only publication."""

from dataclasses import asdict, replace
from decimal import Decimal
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from test_factor_research_catalog import definition, report_for
from test_factor_read import AS_OF
from fertile_finance.core.research_plan import digest, encode
from fertile_finance.core.research_errors import ResearchError
from fertile_finance.core.study_request import example
from fertile_finance.data_layer.research_snapshot import panel, parts, synthetic
from fertile_finance.domain.daily_ridge import evaluate_trial, winner
from fertile_finance.domain.factor_approvals import ResearchState as State
from fertile_finance.domain.factor_read import (
    FactorReadEvaluation,
    FactorReadPermission,
    SNAPSHOT_PATH,
    publish_factor_read_snapshot,
)
from fertile_finance.runtime.research.distributed import launch, parser
from fertile_finance.runtime.research.exchange import Release, engine, protocol
from fertile_finance.runtime.research.factor_store import (
    EMPTY,
    DurableFactorCatalog,
    study_reference,
)
from fertile_finance.runtime.research.publish import prepare
from fertile_finance.runtime.research.reporting import evidence_record
from fertile_finance.runtime.research.storage import Local


class FactorStoreTests(unittest.TestCase):
    def setUp(self):
        d = TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.area = Path(d.name).resolve()
        self.root = Local(self.area / "book").root
        self.data = Local(self.area / "read").root
        self.path = self.data / SNAPSHOT_PATH
        self.store = DurableFactorCatalog(self.root)
        self.factor = replace(
            definition(),
            parameters={
                "b": True,
                "n": 1,
                "d": Decimal("1.000000000000000000001"),
                "text": "1.0",
                "integer": 2**64 - 1,
            },
        )
        self.key = self.factor.factor_id, self.factor.version
        self.report = report_for(self.factor)
        self.head = self.store.register(
            self.factor, expected=EMPTY, reviewer="research"
        )
        self.access = FactorReadPermission(self.factor.license, True, True)

    def advance(self, state, **kwargs):
        self.head = self.store.transition(
            *self.key,
            state,
            expected=self.head,
            reviewer="offline",
            reason="Reviewed version",
            **kwargs,
        )

    def test_review_pins_registered_and_unregistered_peer_definitions(self):
        peer = replace(self.factor, factor_id="display.only")
        self.head = self.store.register(peer, expected=self.head, reviewer="offline")
        self.advance(State.OUT_OF_SAMPLE_VALIDATION, evidence_ref="protocol")
        before = set(self.root.iterdir())
        for invalid in (
            replace(peer, definition="reverse"),
            replace(peer, data_version="other"),
        ):
            with self.assertRaisesRegex(ResearchError, "peer"):
                self.advance(
                    State.OBSERVE_ONLY,
                    evidence_ref="holdout",
                    report=replace(self.report, peer_definitions=(invalid,)),
                )
            self.assertEqual(set(self.root.iterdir()), before)
            self.assertEqual(
                self.store.read(expected=self.head).catalog.get(*self.key).state,
                State.OUT_OF_SAMPLE_VALIDATION,
            )
        other = replace(peer, version="2.0.0", data_version="new")
        report = replace(self.report, peer_definitions=(peer, other))
        self.advance(State.OBSERVE_ONLY, evidence_ref="holdout", report=report)
        with self.assertRaisesRegex(ResearchError, "peer"):
            self.store.register(
                replace(other, definition="reverse"),
                expected=self.head,
                reviewer="offline",
            )
        self.head = self.store.register(other, expected=self.head, reviewer="offline")
        self.advance(State.BACKTEST_SELECTABLE, evidence_ref="approval", report=report)
        self.assertEqual(
            self.store.read(expected=self.head).catalog.select_for_backtest(*self.key),
            self.factor,
        )

    def publish(self, prior=EMPTY, additional=()):
        approval = self.area / "approval"
        approval.write_bytes(
            encode(
                {
                    "schema": "factor-publication.v1",
                    "head": self.head,
                    "prior_digest": prior,
                    "as_of": AS_OF.isoformat(),
                    "expires_at": int(time.time()) + 100,
                    "items": [
                        {
                            "factor_id": f.factor_id,
                            "version": f.version,
                            **asdict(self.access),
                        }
                        for f in (self.factor, *additional)
                    ],
                }
            )
        )
        approval.chmod(0o600)
        return launch(
            parser().parse_args(
                [
                    "factors",
                    "--root",
                    str(self.root),
                    "--data-root",
                    str(self.data),
                    "--approval",
                    str(approval),
                ]
            )
        )

    def test_publication_receipt_cannot_follow_a_later_writer(self):
        from fertile_finance.runtime.research import factor_store

        second = DurableFactorCatalog(Local(self.area / "second").root)
        other = replace(self.factor, factor_id="second")
        head = second.register(other, expected=EMPTY, reviewer="other")
        observed = []

        def interleave(*args, **kwargs):
            path = publish_factor_read_snapshot(*args, **kwargs)
            observed.append(digest(path.read_bytes()))
            approval = self.area / "other-approval"
            approval.write_bytes(
                encode(
                    {
                        "schema": "factor-publication.v1",
                        "head": head,
                        "prior_digest": observed[0],
                        "as_of": AS_OF.isoformat(),
                        "expires_at": int(time.time()) + 100,
                        "items": [
                            {
                                "factor_id": item.factor_id,
                                "version": item.version,
                                **asdict(self.access),
                            }
                            for item in (self.factor, other)
                        ],
                    }
                )
            )
            approval.chmod(0o600)
            with patch.object(
                factor_store,
                "publish_factor_read_snapshot",
                publish_factor_read_snapshot,
            ):
                observed.append(second.publish(self.data, approval)["snapshot"])
            return path

        with patch.object(factor_store, "publish_factor_read_snapshot", interleave):
            first = self.publish()
        self.assertEqual(first["head"], self.head)
        self.assertEqual(first["snapshot"], observed[0])
        self.assertNotEqual(*observed)
        self.assertEqual(digest(self.path.read_bytes()), observed[1])
        self.assertEqual(len(json.loads(self.path.read_bytes())["factors"]), 2)

    def test_revision_conflict_reopening_revocation_and_mirror(self):
        self.assertEqual(
            self.store.register(self.factor, expected=self.head, reviewer="review"),
            self.head,
        )
        with self.assertRaises(ResearchError):
            self.store.register(
                replace(self.factor, parameters={"n": True}),
                expected=self.head,
                reviewer="review",
            )
        stale = self.head
        self.advance(State.OUT_OF_SAMPLE_VALIDATION, evidence_ref="protocol-01")
        with self.assertRaises(ValueError):
            self.store.transition(
                *self.key,
                State.RESEARCH,
                expected=stale,
                reviewer="other",
                reason="old view",
            )
        with self.assertRaises(ResearchError):
            self.advance(
                State.BACKTEST_SELECTABLE, evidence_ref="skip", report=self.report
            )
        with self.assertRaises(ResearchError):
            self.advance(
                State.OBSERVE_ONLY,
                evidence_ref="no evaluation",
                report={"schema": "event-evidence.v1"},
            )
        self.advance(State.OBSERVE_ONLY, evidence_ref="holdout", report=self.report)
        with self.assertRaises(ResearchError):
            self.advance(
                State.BACKTEST_SELECTABLE,
                evidence_ref="tiny",
                report=report_for(self.factor, breadth=9),
            )
        self.advance(
            State.BACKTEST_SELECTABLE, evidence_ref="approval", report=self.report
        )
        approved = self.store.read(expected=self.head)
        self.assertEqual(approved.catalog.select_for_backtest(*self.key), self.factor)
        self.assertEqual(approved.evaluations[0].report, self.report)
        self.assertEqual(len(approved.evaluations), 1)
        first = self.publish()
        self.assertEqual(first["snapshot"], digest(self.path.read_bytes()))
        self.advance(State.OBSERVE_ONLY)
        self.publish(first["snapshot"])
        wire = json.loads(self.path.read_bytes())
        self.assertFalse(wire["factors"][0]["tradable"])
        self.assertFalse(wire["factors"][0]["selectable_for_backtest"])
        self.assertEqual(
            wire["factors"][0]["details"]["parameters"]["d"]["value"],
            "1.000000000000000000001",
        )
        self.assertNotIn(b"target_weights", self.path.read_bytes())
        mirror = DurableFactorCatalog(shutil.copytree(self.root, self.area / "mirror"))
        restored = mirror.read(expected=self.head)
        self.assertEqual(
            restored.evaluations[0].report.as_dict(), self.report.as_dict()
        )
        self.assertEqual(len(restored.catalog.get(*self.key).history), 4)
        with self.assertRaises(ResearchError):
            restored.catalog.select_for_backtest(*self.key)
        with self.assertRaises(ValueError):
            mirror.read(expected=approved.head)
        self.assertEqual(
            launch(
                parser().parse_args(
                    ["factors", "--root", str(mirror.store.root), "--head", self.head]
                )
            ),
            restored.brief(),
        )

    def test_recheck_previous_permissions_retain_records_and_require_new_head(self):
        other = replace(self.factor, factor_id="other")
        prior = DurableFactorCatalog(Local(self.area / "second").root)
        prior.register(other, expected=EMPTY, reviewer="second")
        publish_factor_read_snapshot(
            self.data,
            as_of=AS_OF,
            permissions={(other.factor_id, other.version): self.access},
            factors=[prior.read().catalog.get(other.factor_id, other.version)],
            evaluations=[FactorReadEvaluation("model", report_for(other))],
        )
        old = self.path.read_bytes()
        with self.assertRaises(ValueError):
            self.publish(digest(old))
        with self.assertRaises(ValueError):
            self.publish(EMPTY, (other,))
        self.assertEqual(self.path.read_bytes(), old)
        changed = self.publish(digest(old), (other,))
        self.assertEqual(changed, self.publish(changed["snapshot"], (other,)))
        payload = json.loads(self.path.read_bytes())
        self.assertEqual(len(payload["factors"]), 2)
        self.assertEqual(payload["evaluations"][0]["factor_id"], other.factor_id)
        with self.assertRaises(ValueError):
            self.publish(digest(old), (other,))
        self.assertEqual(changed["snapshot"], digest(self.path.read_bytes()))

    def test_revoke_while_staging_leaves_previous_read_snapshot(self):
        previous = self.publish()
        old = self.path.read_bytes()
        self.advance(State.OUT_OF_SAMPLE_VALIDATION, evidence_ref="protocol")
        from fertile_finance.runtime.research.exchange import private_json

        def revoke(path):
            grant = private_json(path)
            path.write_bytes(encode({"revoked": True}))
            return grant

        with (
            patch("fertile_finance.runtime.research.factor_store.private_json", revoke),
            self.assertRaises(PermissionError),
        ):
            self.publish(previous["snapshot"])
        self.assertEqual(self.path.read_bytes(), old)
        self.assertFalse(list(self.path.parent.glob(".read-v1-*")))

    def test_torn_write_corruption_and_stale_tail_fail_closed(self):
        self.advance(State.OUT_OF_SAMPLE_VALIDATION, evidence_ref="protocol")
        original = Local.put

        def fail(folder, name, content):
            if name.startswith("review-"):
                raise OSError("interrupted after evidence")
            original(folder, name, content)

        with patch.object(Local, "put", fail), self.assertRaises(OSError):
            self.advance(State.OBSERVE_ONLY, evidence_ref="holdout", report=self.report)
        self.assertEqual(self.store.read(expected=self.head).evaluations, ())
        self.advance(State.OBSERVE_ONLY, evidence_ref="holdout", report=self.report)
        (evidence,) = self.root.glob("evaluation-*.json")
        original_bytes = evidence.read_bytes()
        evidence.write_bytes(b"{}")
        with self.assertRaises(ValueError):
            self.store.read()
        evidence.write_bytes(original_bytes)
        latest = sorted(self.root.glob("review-*"))[-1]
        latest.rename(self.area / "missing")
        with self.assertRaises(ValueError):
            self.publish()
        self.assertFalse(self.path.exists())

    def test_daily_report_reference_is_not_a_promotion(self):
        request = example(4102444800)
        # A synthetic panel with persistent, ordered returns exercises the
        # private-input path without copying an actual market observation.
        tape = synthetic(request.seed)
        for day, (_, marks) in enumerate(tape):
            for i, mark in enumerate(marks):
                mark[1] = str(10000 + (i + 1) * day)
        development, holdout = parts(tape, request.train, request.validation)
        plan = replace(
            prepare(expires_at=request.expires_at).plan,
            source="parquet",
            price_basis="unadjusted",
            source_sha256=digest(b"source"),
            study=digest(development),
            holdout=digest(holdout),
        )
        request = replace(request, snapshot=plan.key)
        release = Release(request, plan, engine())
        incomplete = {
            "schema": "study-evidence.v2",
            "source": "parquet",
            "request": request.key,
            "spec": asdict(request),
            "plan": asdict(plan),
            "release": release.key,
            "selection": "3" * 64,
            "receipt": "4" * 64,
            "protocol": protocol(request, plan),
            "verdict": "inconclusive",
        }
        definition = replace(
            self.factor, version="2.0.0", data_version=plan.source_sha256
        )
        key = (definition.factor_id, definition.version)
        head = self.store.register(definition, expected=self.head, reviewer="research")
        with self.assertRaises(ValueError):
            study_reference(encode(incomplete), definition)
        accepted = {
            lag: evaluate_trial(plan, *panel(plan, development), lag, None)
            for lag in plan.lookbacks
        }
        pick = winner([{"lag": lag, "result": row} for lag, row in accepted.items()])
        final = evaluate_trial(
            plan,
            *panel(plan, development, holdout),
            pick["lag"],
            pick["result"]["weights"],
        )
        report = evidence_record(release, accepted, final)
        self.assertEqual(report["verdict"], "inconclusive")
        self.assertEqual(report["protocol"], incomplete["protocol"])
        for delta in [
            {"source": "synthetic"},
            {"verdict": "rejected"},
            {"schema": "event-evidence.v1"},
            {"release": "9" * 64},
            {"receipt": "short"},
            {"receipt": "4" * 64},
            {"selection": "3" * 64},
            {"limits": []},
            {"candidates": report["candidates"][:-1]},
            {"extra": True},
        ]:
            with self.assertRaises(ValueError):
                study_reference(encode(report | delta), definition)
        raw = encode(report)
        head = self.store.transition(
            *key,
            State.OUT_OF_SAMPLE_VALIDATION,
            expected=head,
            reviewer="review",
            reason="Independent protocol",
            study=raw,
        )
        review = self.store.read(expected=head).catalog.get(*key)
        self.assertEqual(review.history[0].evidence_ref, "study:" + digest(raw))
        with self.assertRaises(ResearchError):
            self.store.transition(
                *key,
                State.OBSERVE_ONLY,
                expected=head,
                reviewer="review",
                reason="No IC",
                study=raw,
            )
