"""Verify the frozen local strategy snapshot independently of queue storage."""

from copy import deepcopy
from hashlib import sha256
import json
import unittest
from unittest.mock import patch

from fertile_finance.core.research_errors import ResearchError
from fertile_finance.domain.strategy_replay import load_strategy_replay
from test_strategy_replay import END, FIRST, PLAN, fixture


class SnapshotAdmissionTests(unittest.TestCase):
    def replay(self, document, **options):
        plan = deepcopy(PLAN)
        plan["inputs"]["bars"]["id"] = document["bars_ref"]
        plan["bundle"]["spec"]["data"]["bars"] = document["bars_ref"]
        raw = json.dumps(document).encode()
        return load_strategy_replay(
            raw, sha256(raw).hexdigest(), plan, FIRST, END, **options
        )

    def test_only_closed_sessions_at_enqueue_can_enter_the_replay(self):
        doc = fixture()
        close = int(doc["bars"][-1]["first_available_ts"])
        with self.assertRaises(ResearchError):
            self.replay(doc, frozen_ns=close - 1)
        with patch(
            "fertile_finance.domain.strategy_replay.time_ns", return_value=close - 1
        ):
            with self.assertRaises(ResearchError):
                self.replay(doc)
        replay = self.replay(doc, frozen_ns=close)
        manifest = replay.data["input_manifest"]
        self.assertEqual(manifest["frozen_ns"], close)
        self.assertEqual(
            manifest["sessions_sha256"], replay.calendar["sessions_sha256"]
        )
        self.assertEqual(self.replay(doc, frozen_ns=close).data, replay.data)

    def test_opaque_reference_is_lineage_and_review_permission_is_explicit(self):
        for label in ("reviewed-equities", "x@2024-01-03", "B" * 256):
            for display in (False, True):
                with self.subTest(label=label, display=display):
                    doc = fixture() | {
                        "bars_ref": label,
                        "review_bars_allowed": display,
                    }
                    replay = self.replay(doc)
                    (part,) = replay.data["input_manifest"]["inputs"]
                    self.assertEqual(part["source"], label)
                    self.assertEqual(
                        part["source_sha256"], replay.data["snapshot_sha256"]
                    )
                    self.assertEqual(part["data_kind"], "strategy_snapshot")
                    self.assertEqual(part["license"]["display_allowed"], display)
                    self.assertTrue(part["license"]["derive_allowed"])
        for label in ("x/current", "x@LATEST-v1", "x" * 257, "bad:url"):
            with self.subTest(label=label), self.assertRaises(ResearchError):
                self.replay(fixture() | {"bars_ref": label})
