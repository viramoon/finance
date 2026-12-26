"""Synthetic external cleaning messages. The ingestion record remains independent."""

from dataclasses import replace
import sqlite3
import unittest

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.data_layer.research_validity import (
    Partition,
    Receipt,
    ValidityLedger,
)


class ValidityTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.part = Partition(
            "thetadata",
            "SYN",
            "2026-05-04",
            "tick",
            digest(b"raw"),
            "SYN:2026-05-08:100125:P",
        )
        self.allowed = {
            ("agent", "write"),
            ("reviewer", "revoke"),
            ("a", "read"),
            ("b", "read"),
        }
        self.book = ValidityLedger(
            self.db,
            lambda who, action, part: (
                (who, action) in self.allowed and part.symbol == "SYN"
            ),
        )
        self.receipt = Receipt(
            self.part,
            "clean/quotes",
            "1.0.0",
            "agent",
            "valid",
            1,
            None,
            digest(b"result"),
        )

    def read(self, partition=None, version="1.0.0"):
        return self.book.flags("a", partition or self.part, "clean/quotes", version)

    def test_external_cleaning_does_not_change_raw_evidence_or_require_a_task_id(self):
        self.db.execute("CREATE TABLE ingest(raw BLOB, coverage TEXT)")
        with self.db:
            self.db.execute("INSERT INTO ingest VALUES (?,?)", (b"raw", "sparse"))
        self.assertEqual(self.read()["state"], "unevaluated")
        raw = self.receipt.canonical()
        self.assertEqual(Receipt.parse(raw), self.receipt)
        sha = self.book.record("agent", raw)
        self.assertEqual(self.read()["state"], "valid")
        self.assertEqual(self.read(version="1.1.0")["state"], "unevaluated")
        self.assertEqual(self.book.record("agent", raw), sha)
        for reader in ("a", "b"):
            self.book.verify_reuse(
                reader,
                self.part,
                "clean/quotes",
                "1.0.0",
                receipt_sha256=sha,
                artifact=b"result",
            )
        with self.assertRaises(ValueError):
            self.book.verify_reuse(
                "a",
                self.part,
                "clean/quotes",
                "1.0.0",
                receipt_sha256=sha,
                artifact=b"other",
            )
        for changed in (
            dict(source="ibkr"),
            dict(day="2026-05-05"),
            dict(contract=None),
            dict(frequency="1m"),
            dict(raw_sha256=digest(b"new")),
        ):
            self.assertEqual(
                self.read(replace(self.part, **changed))["state"], "unevaluated"
            )
        self.assertEqual(
            self.db.execute("SELECT * FROM ingest").fetchall(), [(b"raw", "sparse")]
        )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM validity_receipts").fetchone()[0], 1
        )

    def test_conflict_retry_revision_and_revocation(self):
        initial = self.receipt
        sha = self.book.record("agent", initial.canonical())
        with self.assertRaises(ValueError):
            self.book.record(
                "agent", replace(initial, artifact_sha256=digest(b"other")).canonical()
            )
        pending = replace(
            initial,
            state="pending_review",
            revision=2,
            prior_sha256=sha,
            artifact_sha256=None,
        )
        with self.assertRaises(ValueError):
            self.book.record(
                "agent", replace(pending, prior_sha256=digest(b"unknown")).canonical()
            )
        next_sha = self.book.record("agent", pending.canonical())
        self.assertEqual(self.read()["state"], "pending_review")
        invalid = replace(pending, state="invalid", revision=3, prior_sha256=next_sha)
        last_sha = self.book.record("agent", invalid.canonical())
        self.assertEqual(self.read()["state"], "invalid")
        revoked = replace(
            invalid,
            state="unevaluated",
            revision=4,
            prior_sha256=last_sha,
            writer="reviewer",
            revoked=True,
        )
        self.book.record("reviewer", revoked.canonical())
        self.book.record("agent", initial.canonical())
        self.assertTrue(self.read()["revoked"])
        self.assertEqual(self.read()["state"], "unevaluated")
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM validity_receipts").fetchone()[0], 4
        )
        with self.assertRaises(ValueError):
            self.book.verify_reuse(
                "b",
                self.part,
                "clean/quotes",
                "1.0.0",
                receipt_sha256=sha,
                artifact=b"result",
            )

    def test_trusted_roles_and_permission_withdrawal(self):
        raw = self.receipt.canonical()
        for actor in ("a", "production", "reviewer"):
            with self.assertRaises(PermissionError):
                self.book.record(actor, raw)
            with self.assertRaises(PermissionError):
                self.book.record(actor, replace(self.receipt, writer=actor).canonical())
        with self.assertRaises(PermissionError):
            self.read(replace(self.part, symbol="XYZ"))
        sha = self.book.record("agent", raw)
        revoked = replace(
            self.receipt,
            state="unevaluated",
            artifact_sha256=None,
            revoked=True,
            revision=2,
            prior_sha256=sha,
        )
        with self.assertRaises(PermissionError):
            self.book.record("agent", revoked.canonical())
        self.allowed.clear()
        with self.assertRaises(PermissionError):
            self.read()
        with self.assertRaises(PermissionError):
            self.book.record("agent", raw)

    def test_schema_binding_and_evidence_verification(self):
        payload = decode(self.receipt.canonical())
        for fields in (
            dict(schema="unknown"),
            dict(extra=True),
            dict(rule_version="latest"),
            dict(revision=True),
            dict(state="complete"),
            dict(revoked=1),
            dict(artifact_sha256=None),
            dict(partition={}),
            dict(prior_sha256="bad"),
        ):
            with self.assertRaises(ValueError):
                self.book.record("agent", encode({**payload, **fields}))
        with self.assertRaises(ValueError):
            self.book.record("agent", self.receipt.canonical() + b" ")
        self.book.record("agent", self.receipt.canonical())
        with self.db:
            self.db.execute(
                "UPDATE validity_receipts SET receipt_digest=?", (digest(b"different"),)
            )
        with self.assertRaises(ValueError):
            self.read()
