"""Publish a synthetic result without launching an execution engine."""

from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from fertile_finance.runtime import worker
from fertile_finance.runtime.backtest_review import REVIEW_SCHEMA


class BacktestReviewWorkerTests(unittest.TestCase):
    def test_review_is_separate_from_summary_and_fenced_by_attempt(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        db = self.enterContext(closing(worker.open_queue(directory)))
        with db:
            db.execute("INSERT INTO jobs(idem,request) VALUES ('synthetic','{}')")
        claim = worker.claim(db, directory, worker.DEFAULT_LEASE_SECONDS)
        assert claim is not None
        self.addCleanup(claim.guard.close)
        job = SimpleNamespace(result=directory / "synthetic-result.json")
        job.result.write_text(
            json.dumps(
                {
                    "strategy": "SmaCrossover",
                    "pnl": "0.00",
                    "research": {
                        "audit": {"recent_fills": [{"order_id": "synthetic"}]}
                    },
                    "review": {
                        "schema": REVIEW_SCHEMA,
                        "account_kind": "cash",
                        "price_basis": "raw_unadjusted",
                        "equity": [],
                        "benchmark_reason": "not_configured",
                        "fills": [
                            {
                                "instrument_id": "SYN.XNYS",
                                "execution_session": "2025-01-02",
                            }
                        ],
                        "blocked": [
                            {
                                "instrument_id": "SYN.XNYS",
                                "reason": "insufficient_volume",
                            }
                        ],
                        "bars": {"SYN.XNYS": [{"session": "2025-01-02"}]},
                    },
                }
            )
        )
        status, summary, error, review = worker.job_result(job, 0)
        self.assertEqual((status, error), ("succeeded", None))
        assert summary is not None
        self.assertEqual(
            json.loads(summary),
            {
                "strategy": "SmaCrossover",
                "pnl": "0.00",
                "research": {"audit": {"recent_fills": [{"order_id": "synthetic"}]}},
                "review_schema": REVIEW_SCHEMA,
            },
        )
        self.assertFalse(
            worker.finish(db, replace(claim, attempt=2), status, summary, review=review)
        )
        self.assertIsNone(db.execute("SELECT schema FROM backtest_reviews").fetchone())
        self.assertTrue(worker.finish(db, claim, status, summary, review=review))
        self.assertEqual(
            db.execute("SELECT schema FROM backtest_reviews").fetchone(),
            (REVIEW_SCHEMA,),
        )
        self.assertEqual(
            db.execute("SELECT status,summary FROM jobs").fetchone(),
            ("succeeded", summary),
        )
        self.assertEqual(
            db.execute(
                "SELECT kind,sequence FROM backtest_review_orders ORDER BY kind"
            ).fetchall(),
            [("blocked", 1), ("fill", 1)],
        )
        self.assertEqual(
            db.execute("SELECT session FROM backtest_review_bars").fetchone(),
            ("2025-01-02",),
        )

    def test_sources_without_a_review_grant_cannot_persist_bars(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        job = SimpleNamespace(result=directory / "synthetic-result.json")
        job.result.write_text(
            json.dumps(
                {
                    "pnl": "0",
                    "review": {
                        "schema": REVIEW_SCHEMA,
                        "equity": [],
                        "bars_reason": "source_not_allowed",
                        "bars": {"SYN.XNYS": [{"session": "2025-01-02"}]},
                    },
                }
            )
        )
        self.assertEqual(
            worker.job_result(job, 0), ("failed", None, "invalid_result", None)
        )
