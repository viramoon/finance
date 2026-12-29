"""Offline F8 audit replay, publication and optional loopback API readback."""

from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.core.research_errors import ResearchError
from fertile_finance.core.research_plan import MAX_PART, MAX_RECORD, digest, encode
from fertile_finance.domain.factor_approvals import ResearchState as State
from fertile_finance.domain.factor_read import FactorReadPermission, SNAPSHOT_PATH
from fertile_finance.factor_evaluation import evaluate_factor
from fertile_finance.runtime.research import factor_store
from fertile_finance.runtime.research.factor_store import (
    DurableFactorCatalog,
    EMPTY,
    _freeze,
)
from fertile_finance.runtime.research.storage import Local
from test_factor_horizons import inputs, report
from test_factor_research_catalog import definition, report_for


def register(root):
    store = DurableFactorCatalog(Local(root).root)
    return store, store.register(definition(), expected=EMPTY, reviewer="research")


def advance(store, head, state, sample):
    factor = sample.definition
    return store.transition(
        factor.factor_id,
        factor.version,
        state,
        expected=head,
        reviewer="review",
        reason="Checked synthetic report",
        evidence_ref="protocol"
        if state == State.OUT_OF_SAMPLE_VALIDATION
        else "review",
        report=sample,
    )


def approval(path, head, *, prior=EMPTY, expires_at=None):
    factor = definition()
    grant = {
        "schema": "factor-publication.v1",
        "head": head,
        "prior_digest": prior,
        "as_of": datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
        "expires_at": int(time.time()) + 600 if expires_at is None else expires_at,
        "items": [
            {
                "factor_id": factor.factor_id,
                "version": factor.version,
                **asdict(FactorReadPermission(factor.license, True, True)),
            }
        ],
    }
    path.write_bytes(encode(grant))
    path.chmod(0o600)
    return path


class DenseReviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.area = Path(tmp.name).resolve()
        cls.data = Local(cls.area / "read").root
        cls.root = cls.area / "audit"
        cls.index = cls.data / SNAPSHOT_PATH
        store, head = register(cls.root)
        custom = report()
        head = advance(store, head, State.OUT_OF_SAMPLE_VALIDATION, custom)
        first = store.publish(cls.data, approval(cls.area / "first", head))
        cls.initial = cls.index.read_bytes()
        # Only a separate evaluation with a usable one-session OOS IC may advance.
        standard = evaluate_factor(
            *inputs(sum(len(w.periods) for w in custom.windows)),
            [w.window for w in custom.windows],
            cost_bps=custom.cost_bps,
        )
        cls.head = advance(store, head, State.OBSERVE_ONLY, standard)
        cls.originals = {
            digest(encode(_freeze(sample))): sample for sample in (custom, standard)
        }
        # This process has no access to the in-memory catalog or typed reports.
        cls.receipt = json.loads(
            subprocess.check_output(
                [
                    sys.executable,
                    "-B",
                    "-S",
                    "-m",
                    "fertile_finance.runtime.research.distributed",
                    "factors",
                    "--root",
                    cls.root,
                    "--data-root",
                    cls.data,
                    "--approval",
                    approval(cls.area / "approval", cls.head, prior=first["snapshot"]),
                ],
                env={"PYTHONPATH": str(Path(__file__).resolve().parents[1] / "python")},
            )
        )

    def test_journal_replays_both_complete_typed_reports(self):
        view = DurableFactorCatalog(self.root).read(expected=self.head)
        self.assertEqual(view.catalog.get(*view.keys[0]).state, State.OBSERVE_ONLY)
        self.assertEqual(len(view.evaluations), 2)
        for item in view.evaluations:
            key = item.evaluation_id
            self.assertEqual(item.report, self.originals[key])
            self.assertEqual(digest(encode(_freeze(item.report))), key)
            manifest = (self.root / f"evaluation-{key}.json").read_bytes()
            self.assertLessEqual(len(manifest), MAX_RECORD)
            index = json.loads(manifest)
            self.assertGreater(index["size"], MAX_PART)
            self.assertEqual(len(index["parts"]), 2)
            for part in index["parts"]:
                path = self.root / f"evaluation-part-{part}.bin"
                self.assertLessEqual(path.stat().st_size, MAX_PART)
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                self.assertEqual(digest(path.read_bytes()), part)

    def check_series(self, item):
        sample = self.originals[item["evaluation_id"]]
        for source, window in zip(sample.windows, item["windows"], strict=True):
            self.assertEqual(window["window"]["phase"], source.window.phase)
            if source.window.phase == "out_of_sample":
                self.assertNotIn("rolling_ic_series", window)
                self.assertNotIn("quantile_equity_series", window)
                self.assertNotIn("series_truncated", window)
                continue
            self.assertIs(window["series_truncated"], True)
            ic, equity = window["rolling_ic_series"], window["quantile_equity_series"]
            self.assertEqual(len(ic), 1500 * len(source.ic))
            self.assertEqual(len(equity), 1500 * sample.quantile_count)
            for h in source.ic:
                expected = [
                    (p.session.isoformat(), format(p.ic[h], "f"))
                    for p in source.periods[-1500 - h : -h]
                ]
                self.assertEqual(
                    [(p["date"], p["ic"]) for p in ic if p["horizon"] == h], expected
                )
            for group in range(1, sample.quantile_count + 1):
                expected = []
                with localcontext(RESEARCH_CONTEXT):
                    growth = Decimal(1)
                    for row in source.periods:
                        expected.append((row.session.isoformat(), format(growth, "f")))
                        if row.quantiles is not None:
                            net = row.quantiles[group - 1].net_return
                            if net is None:
                                self.fail(
                                    "Missing return in the full synthetic calendar"
                                )
                            growth *= 1 + net
                self.assertEqual(
                    [
                        (p["date"], p["equity"])
                        for p in equity
                        if p["quantile"] == group
                    ],
                    expected[-1500:],
                )

    def test_approved_index_and_exact_aggregate_pages(self):
        first = json.loads(self.initial)
        (factor,) = first["factors"]
        self.assertEqual(factor["state"], State.OUT_OF_SAMPLE_VALIDATION)
        self.assertIs(factor["selectable_for_backtest"], False)
        self.assertIs(factor["tradable"], False)
        (custom,) = first["evaluations"]
        self.assertEqual(set(custom["windows"][0]["ic"]), {"2", "7", "13", "37"})
        raw = self.index.read_bytes()
        self.assertEqual(self.receipt["snapshot"], digest(raw))
        self.assertEqual(self.receipt["head"], self.head)
        records = json.loads(raw)["evaluations"]
        self.assertIn(custom, records)
        self.assertEqual(
            [row["evaluation_id"] for row in records], sorted(self.originals)
        )
        for row in records:
            page = self.index.parent / "evaluations" / (row["series_sha256"] + ".json")
            body = page.read_bytes()
            self.assertEqual(digest(body), row["series_sha256"])
            self.assertNotIn(b"target_weights", body)
            self.assertNotIn(b"asset_returns", body)
            item = json.loads(body)
            ref = item.pop("object_ref")
            self.assertEqual(ref["digest"], "sha256:" + digest(encode(item)))
            self.assertEqual(ref, row["object_ref"])
            self.check_series(item)

    @unittest.skipUnless(os.environ.get("FINANCE_API_BIN"), "set FINANCE_API_BIN")
    def test_isolated_api_reads_the_reviewed_pages_and_details(self):
        from fertile_finance.runtime import isolated_historical_job as api

        port = api.available_port()
        research = Local(self.area / "research").root
        command = [
            os.environ["FINANCE_API_BIN"],
            "serve-isolated",
            self.data,
            research,
            str(port),
        ]
        with api.managed_child(command, {}, self.data) as (server, log):
            api.wait_for_startup(
                server, log, "finance-api", f"{api.HOST}:{port}", lambda: None
            )
            path = "/api/v1/factors/fixture.review/evaluations"
            cursor = None
            for key in sorted(self.originals):
                query = "?limit=1" + (f"&after={cursor}" if cursor else "")
                page = api.request_json(port, "GET", path + query, 200)
                (item,) = page["items"]
                self.assertEqual(item["evaluation_id"], key)
                self.check_series(item)
                detail = api.request_json(
                    port, "GET", f"{path}/{key}?version=1.0.0", 200
                )
                self.assertEqual(detail["item"], item)
                cursor = page["next_cursor"]
            self.assertIsNone(cursor)


class PartFailureTests(unittest.TestCase):
    def setUp(self):
        # Exercise all four blocks and the upper bound cheaply. The integration
        # tests above use the actual limits and unmodified 1,537-session input.
        self.enterContext(patch.object(factor_store, "MAX_PART", MAX_RECORD))
        tmp = self.enterContext(TemporaryDirectory())
        self.area = Path(tmp).resolve()
        self.data = Local(self.area / "read").root
        self.store, self.before = register(self.area / "audit")
        self.root = self.store.store.root
        self.sample = report(15)
        self.raw = encode(_freeze(self.sample))
        self.path = self.root / f"evaluation-{digest(self.raw)}.json"

    def review(self):
        return advance(
            self.store, self.before, State.OUT_OF_SAMPLE_VALIDATION, self.sample
        )

    def test_interruption_retries_and_mixed_legacy_replay(self):
        write = Local.put

        def interrupt(folder, name, data):
            if (
                name.startswith("evaluation-part-")
                and data == self.raw[MAX_RECORD : 2 * MAX_RECORD]
            ):
                raise OSError("Interrupted block write")
            return write(folder, name, data)

        with patch.object(Local, "put", interrupt), self.assertRaises(OSError):
            self.review()
        self.assertFalse(self.path.exists())
        self.assertEqual(self.store.read(expected=self.before).evaluations, ())
        head = self.review()
        legacy = report_for(self.sample.definition)
        head = advance(self.store, head, State.OBSERVE_ONLY, legacy)
        raw = encode(_freeze(legacy))
        self.assertEqual(
            (self.root / f"evaluation-{digest(raw)}.json").read_bytes(), raw
        )
        view = DurableFactorCatalog(self.root).read(expected=head)
        self.assertEqual(
            [item.report for item in view.evaluations], [self.sample, legacy]
        )

    def test_missing_changed_reordered_and_truncated_parts_never_publish(self):
        head = self.review()
        grant = approval(self.area / "access", head)
        index = json.loads(self.path.read_bytes())
        parts = index["parts"]
        self.assertEqual(len(parts), 4)

        def blocked():
            with self.assertRaises(ValueError):
                self.store.read(expected=head)
            with self.assertRaises(ValueError):
                self.store.publish(self.data, grant)
            self.assertFalse((self.data / SNAPSHOT_PATH).exists())

        self.path.unlink()
        blocked()
        for change in (
            {"schema": "other"},
            {"size": True},
            {"size": index["size"] + 1},
            {"size": MAX_RECORD * 4 + 1},
            {"parts": parts[:-1]},
            {"parts": [parts[1], parts[0], *parts[2:]]},
            {"parts": [parts[1], *parts[1:]]},
            {"parts": ["../bad", *parts[1:]]},
        ):
            with self.subTest(change=change):
                self.path.write_bytes(encode(index | change))
                blocked()
        self.path.write_bytes(encode(index))
        part = self.root / f"evaluation-part-{parts[-1]}.bin"
        original = part.read_bytes()
        part.unlink()
        blocked()
        for corrupt in (original[:-1], original + b"!", b"!" + original[1:]):
            part.write_bytes(corrupt)
            blocked()
        part.write_bytes(original)
        self.assertEqual(
            self.store.read(expected=head).evaluations[0].report, self.sample
        )

    def test_oversize_rejected_before_writing_any_parts(self):
        before = set(self.root.iterdir())
        with self.assertRaisesRegex(ValueError, "Oversized factor evaluation"):
            advance(self.store, self.before, State.OUT_OF_SAMPLE_VALIDATION, report(24))
        self.assertEqual(set(self.root.iterdir()), before)

    def test_expired_or_withdrawn_grant_cannot_publish(self):
        head = self.review()
        with self.assertRaises(ResearchError):
            advance(self.store, head, State.OBSERVE_ONLY, self.sample)
        path = approval(self.area / "access", head, expires_at=int(time.time()))
        with self.assertRaises(PermissionError):
            self.store.publish(self.data, path)
        approval(path, head)
        original = factor_store.private_json

        def withdraw(path):
            grant = original(path)
            path.write_bytes(encode({"revoked": True}))
            return grant

        with (
            patch.object(factor_store, "private_json", withdraw),
            self.assertRaises(PermissionError),
        ):
            self.store.publish(self.data, path)
        self.assertFalse((self.data / SNAPSHOT_PATH).exists())
