"""Closed-bar replay through the private trace path. No broker sessions."""

from contextlib import closing, redirect_stderr
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.domain.accounting import token
from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from fertile_finance.runtime import decision, diagnostics
from test_target_execution import bar, SYMBOL


class DiagnosticsTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "FERTILE_RUN_MODE": "observation",
                    "FERTILE_DATA_ROOT": str(self.root),
                },
            )
        )
        self.folder = self.root / "private-diagnostics"
        self.plan = SmaCrossoverPlan(SYMBOL, 2, 3, 5)
        self.path = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        self.replay = self.root / "stream"
        self.replay.write_text(
            "".join(bar(i, p) for i, p in enumerate([10, 11, 12, 9]))
        )

    def replay_stream(self):
        decision._consume(
            self.plan, self.replay, self.path, follow=False, stopped=lambda: False
        )

    def rows(self):
        result = []
        for path in sorted(self.folder.glob("*.jsonl")):
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            result.extend(json.loads(line) for line in path.read_text().splitlines())
        return result

    def test_observation_linkage_and_no_duplicates_on_replay(self):
        digest = self.plan.content_sha256
        diagnostics.published(digest, 102)
        self.replay_stream()
        self.replay_stream()
        with closing(sqlite3.connect(self.path)) as db:
            offset = db.execute(
                "SELECT replay_offset FROM trial_frames WHERE event_ns='102'"
            ).fetchone()[0]
            diagnostics.execution(db, digest, offset, "checked", 1, 1)
        rows = self.rows()
        self.assertTrue(all("elapsed_us" not in r and "age_ms" not in r for r in rows))
        self.assertEqual(sum(r["code"] == "warmup" for r in rows), 2)
        self.assertEqual(sum(r["phase"] == "decision" for r in rows), 4)
        self.assertEqual(sum(r["code"] == "exposure_flat" for r in rows), 1)
        self.assertEqual(
            [r["code"] for r in rows if r["trace"] == token("decision", digest, 102)],
            ["published", "fast_above", "target", "checked", "submitted"],
        )
        self.assertNotIn(SYMBOL, json.dumps(rows))
        self.assertNotIn(digest, json.dumps(rows))

    def test_v1_keeps_single_gateway_for_history_only(self):
        self.assertIn("single_gateway", diagnostics.CODES)
        for code in (
            "single_gateway",
            "unlisted",
            "gateway_backlog",
            "invalid_gateway_message",
        ):
            diagnostics.log("account", code)
        self.assertEqual(
            [(row["v"], row["code"]) for row in self.rows()],
            [
                (1, "unknown"),
                (1, "unknown"),
                (1, "gateway_backlog"),
                (1, "invalid_gateway_message"),
            ],
        )

    def test_minimum_schema_and_debug_durations(self):
        os.environ["FERTILE_RUN_MODE"] = "normal"
        diagnostics.log("feed", "published")
        self.assertFalse(self.folder.exists())
        os.environ["FERTILE_RUN_MODE"] = "debug"
        private = "raw-message-do-not-log"
        diagnostics.log(
            "execution", private, trace=private, source=private, elapsed_us=10, count=-1
        )
        self.replay_stream()
        rows = self.rows()
        self.assertEqual(rows[0]["code"], "unknown")
        self.assertEqual(rows[0]["elapsed_us"], 10)
        self.assertNotIn("count", rows[0])
        self.assertNotIn(private, json.dumps(rows))
        self.assertTrue(
            any(r["phase"] == "decision" and "elapsed_us" in r for r in rows)
        )

    def test_broken_output_never_changes_decision_or_follows_a_link(self):
        other = self.root / "untrusted"
        other.mkdir(mode=0o700)
        self.folder.symlink_to(other)
        errors = StringIO()
        with patch.object(diagnostics, "_dropped", False), redirect_stderr(errors):
            self.replay_stream()
        self.assertEqual(errors.getvalue().splitlines(), ["diagnostic_record_dropped"])
        self.assertFalse(list(other.iterdir()))
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM execution_targets").fetchone()[0], 2
            )

    def test_fault_codes_survive_even_without_a_trace(self):
        with closing(sqlite3.connect(":memory:")) as db:
            for code in (
                "order_rejected",
                "no_checkpoint",
                "quote_permission",
                "client_id_in_use",
            ):
                diagnostics.execution(db, "plan", 20, code)
        self.assertEqual(
            [r["code"] for r in self.rows()],
            ["order_rejected", "no_checkpoint", "quote_permission", "client_id_in_use"],
        )
        self.assertTrue(all("trace" not in row for row in self.rows()))

    def test_executable_cash_target_after_allocation(self):
        from collections import Counter
        from fractions import Fraction
        from types import SimpleNamespace as NS
        from fertile_finance.domain.strategy_allocation import Limit, allocate

        symbol = "SYNTHETIC"
        key = (symbol, "strategy")
        claims: dict[tuple[str, str], int] = {key: 1}
        qty, reasons = allocate(
            claims,
            {symbol: Fraction(50)},
            {"strategy": 1},
            {"strategy": Fraction(1)},
            [Limit("portfolio_asset_limit", Fraction(100, 100), {key: Fraction(50)})],
        )
        self.assertEqual(qty[key], 0)
        frame = NS(emit=True, ts_event=100, bars={symbol: None}, members={symbol})
        replay = NS(
            plan_sha256="plan",
            evaluator=NS(allocation_counts=Counter(reasons.values()), filter_counts={}),
        )
        signal = NS(equity=100, targets=claims, gaps=[], reasons={key: "recipe_entry"})
        diagnostics.decision(replay, frame, signal, False, 0, NS(targets=qty))
        rows = self.rows()
        self.assertIn(
            ("risk", "portfolio_asset_limit"), [(r["phase"], r["code"]) for r in rows]
        )
        self.assertEqual(
            (rows[-1]["code"], rows[-1]["count"], rows[-1]["total"]),
            ("exposure_flat", 0, 1),
        )
        self.assertNotIn(symbol, json.dumps(rows))

    def test_concurrent_cap_and_hourly_drop_notice(self):
        from concurrent.futures import ThreadPoolExecutor

        errors = StringIO()
        with (
            patch.object(diagnostics, "_dropped", None),
            patch.object(diagnostics, "CAP", 440),
            patch.object(
                diagnostics.time, "time_ns", return_value=1800000000000000000
            ) as clock,
            redirect_stderr(errors),
        ):
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(
                    pool.map(lambda _: diagnostics.log("feed", "published"), range(200))
                )
            path = next(self.folder.glob("*.jsonl"))
            self.assertLessEqual(path.stat().st_size, 440)
            self.assertTrue(self.rows())
            self.assertEqual(len(errors.getvalue().splitlines()), 1)
            clock.return_value += 3600000000000
            for _ in range(10):
                diagnostics.log("feed", "published")
            self.assertEqual(len(errors.getvalue().splitlines()), 2)
