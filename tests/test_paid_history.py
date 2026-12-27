"""Offline-only purchase boundary. No environment credentials or remote supplier calls."""

from contextlib import redirect_stderr, redirect_stdout
from email.message import Message
from io import BytesIO, StringIO
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs

from fertile_finance.core.research_plan import digest, encode
from fertile_finance.data_layer.databento_history import Historical, usd
from fertile_finance.data_layer.paid_coverage import SECOND, SOURCES, plan
from fertile_finance.data_layer.paid_history import (
    Inputs,
    download,
    initialize,
    quote,
    reconcile,
    status,
)
from fertile_finance.runtime.paid_history import main

START = 1_762_182_000 * SECOND
MINUTE = SECOND * 60
END = START + 10 * MINUTE
NOW = END + MINUTE
KEY = b"synthetic-test-only-credential"
SCOPE = {
    "dataset": "GLBX.MDP3",
    "symbol": "ESZ5",
    "contract_month": "2025-12",
    "schema": "ohlcv-1m",
    "start_ns": START,
    "end_ns": END,
}


def save(path, data):
    path.write_bytes(data if isinstance(data, bytes) else encode(data))
    path.chmod(0o600)
    return path


def dbn(request):
    meta = bytearray(192)
    struct.pack_into(
        "<16sHQQ", meta, 0, b"GLBX.MDP3", 6, request["start_ns"], request["end_ns"]
    )
    struct.pack_into("<BBBH", meta, 42, 1, 0, 0, 71)
    struct.pack_into("<I71s", meta, 104, 1, request["symbol"].encode())
    return b"DBN\x03" + struct.pack("<I", len(meta)) + meta + b"\x0e" + bytes(55)


class Stub(Historical):
    def __init__(self):
        self.estimates = []
        self.downloads = []
        self.price = b"0.1000000000000001"
        self.timeout = False
        self.wrong = False
        self.on_cost = lambda: None
        self.on_download = lambda: None

    def cost(self, key, request):
        self.estimates.append((key, request))
        self.on_cost()
        return self.price

    def download(self, key, request, output):
        self.downloads.append((key, request))
        self.on_download()
        if self.timeout:
            raise TimeoutError("synthetic transport exception " + key.decode())
        output.write(dbn({**request, "symbol": "NQZ5"} if self.wrong else request))


class PaidHistory(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.now = NOW
        self.stub = Stub()
        self.ledger = self.base / "ledger"
        self.scope = dict(SCOPE)
        self.grant = {
            "format": "paid-grant.v1",
            **initialize(self.ledger),
            "enabled": True,
            "account": "synthetic-alias",
            "license_id": "synthetic-history",
            "credential_sha256": digest(KEY),
            "expires_ns": NOW + 3600 * SECOND,
            "ceiling_usd": "1",
            "rights": ["estimate", "record_local", "paid_history"],
        }
        self.inputs = Inputs(
            self.ledger,
            self.base,
            save(self.base / "grant.json", self.grant),
            save(self.base / "credential", KEY + b"\n"),
        )
        self.approval = self.base / "approval.json"
        self.reports = {}
        self.coverage()
        self.gap = next(iter(plan(self.base, NOW)["gaps"]))

    def coverage(self):
        save(self.base / "scope.json", self.scope)
        for source in SOURCES:
            proof = b"synthetic inventory:" + source.encode()
            sha = digest(proof)
            save(self.base / (sha + ".proof"), proof)
            self.reports[source] = {
                "format": "paid-coverage.v1",
                "source": source,
                "scope": self.scope,
                "license_id": "test",
                "reviewed": True,
                "checked_ns": NOW,
                "expires_ns": NOW + 3600 * SECOND,
                "proof_sha256": sha,
                "segments": [[self.scope["start_ns"], self.scope["end_ns"], "missing"]],
            }
            self.report(source)

    def report(self, source, **updates):
        save(self.base / (source + ".json"), {**self.reports[source], **updates})

    def quote(self):
        return quote(self.inputs, self.gap, provider=self.stub, clock=lambda: self.now)

    def approve(self):
        result = self.quote()
        self.key = result["quote_id"]
        self.permit = {
            "format": "paid-approval.v1",
            "action": "DOWNLOAD_ONCE",
            "quote_id": self.key,
            "maximum_usd": result["usd"],
            "expires_ns": result["expires_ns"],
        }
        save(self.approval, self.permit)

    def buy(self):
        return download(
            self.inputs,
            self.key,
            self.approval,
            provider=self.stub,
            clock=lambda: self.now,
        )

    def settle(self, **changes):
        proof = b"synthetic vendor receipt"
        save(self.base / (digest(proof) + ".proof"), proof)
        result = {
            "format": "paid-reconciliation.v1",
            "quote_id": self.key,
            "account": self.grant["account"],
            "reviewed": True,
            "reviewed_ns": self.now,
            "outcome": "no_charge",
            "actual_usd": "0",
            "proof_sha256": digest(proof),
            **changes,
        }
        path = save(self.base / "receipt.json", result)
        return reconcile(self.ledger, path, clock=lambda: self.now)

    def test_intersect_three_explicit_absences_skip_closed_windows(self):
        def parts(*segments):
            return [
                [START + a * MINUTE, START + b * MINUTE, state]
                for a, b, state in segments
            ]

        self.report("snapshot", segments=parts((0, 1, "covered"), (1, 10, "missing")))
        self.report(
            "replica",
            segments=parts((0, 3, "missing"), (3, 5, "covered"), (5, 10, "missing")),
        )
        self.report("local", segments=parts((0, 8, "missing"), (8, 10, "closed")))
        gaps = plan(self.base, NOW)["gaps"]
        self.assertEqual(
            list(gaps.values()),
            [
                {**SCOPE, "start_ns": START + MINUTE, "end_ns": START + 3 * MINUTE},
                {**SCOPE, "start_ns": START + 5 * MINUTE, "end_ns": START + 8 * MINUTE},
            ],
        )
        with self.assertRaises(ValueError):
            self.quote()
        self.gap = next(iter(gaps))
        self.quote()
        self.assertEqual(self.stub.estimates, [(KEY, gaps[self.gap])])
        self.assertEqual(self.stub.downloads, [])

    def test_covered_missing_stale_or_ambiguous_evidence_never_quoted(self):
        for source in SOURCES:
            for changes in (
                {"segments": [[START, END, "covered"]]},
                {"segments": [[START + 1, END, "missing"]]},
                {"segments": [[START, END, "unknown"]]},
                {"scope": {**SCOPE, "schema": "trades"}},
                {"reviewed": False},
                {"license_id": ""},
                {"expires_ns": NOW},
                {"proof_sha256": "0" * 64},
            ):
                self.report(source, **changes)
                with (
                    self.subTest(source=source, changes=changes),
                    self.assertRaises((ValueError, OSError)),
                ):
                    self.quote()
            (self.base / (source + ".json")).unlink()
            with self.assertRaises(FileNotFoundError):
                self.quote()
            self.report(source)
        self.assertEqual(self.stub.estimates, [])

    def test_specific_month_contract_and_finite_schema_only(self):
        for change in (
            {"symbol": "ES.c.0"},
            {"symbol": "ESZ4"},
            {"symbol": "VXZ5"},
            {"contract_month": "2035-12"},
            {"schema": "unknown"},
            {"dataset": "OTHER"},
            {"start_ns": False},
            {"end_ns": NOW + 1},
        ):
            save(self.base / "scope.json", {**self.scope, **change})
            with self.assertRaises(ValueError):
                self.quote()
        self.assertEqual(self.stub.estimates, [])

    def test_grant_key_ceiling_and_review_fail_closed(self):
        for change in (
            {"enabled": False},
            {"account": ""},
            {"credential_sha256": "0" * 64},
            {"rights": []},
            {"expires_ns": NOW},
            {"ledger_id": "0" * 64},
            {"ceiling_usd": 1},
        ):
            save(self.inputs.grant, {**self.grant, **change})
            with self.assertRaises(ValueError):
                self.quote()
        save(self.inputs.grant, self.grant)
        self.inputs.credential.chmod(0o644)
        with self.assertRaises(ValueError):
            self.quote()
        self.assertEqual(self.stub.estimates, [])
        self.inputs.credential.chmod(0o600)
        self.approve()
        for change in (
            {"maximum_usd": "0.1000000000000000"},
            {"maximum_usd": "1.01"},
            {"action": "download"},
            {"quote_id": "0" * 64},
            {"expires_ns": NOW},
        ):
            save(self.approval, {**self.permit, **change})
            with self.assertRaises(ValueError):
                self.buy()
        save(self.approval, self.permit)
        for change in ({"account": "another"}, {"rights": ["estimate"]}):
            save(self.inputs.grant, {**self.grant, **change})
            with self.assertRaises(ValueError):
                self.buy()
        save(self.inputs.grant, self.grant)
        self.now = NOW + 901 * SECOND
        with self.assertRaises(ValueError):
            self.buy()
        self.assertEqual(len(self.stub.estimates), 1)
        self.assertFalse(self.stub.downloads)

    def test_fresh_price_and_inputs_checked_before_payment(self):
        self.approve()
        self.stub.price = b"0.1"
        with self.assertRaises(ValueError):
            self.buy()
        self.stub.price = b"0.1000000000000001"
        self.stub.on_cost = lambda: self.report("local", reviewed=False)
        with self.assertRaises(ValueError):
            self.buy()
        self.assertFalse(self.stub.downloads)
        self.assertEqual(len(self.stub.estimates), 3)

    def test_one_delivery_bound_receipts_and_no_duplicate_even_with_overlapping_gap(
        self,
    ):
        self.approve()

        def competing_writer():
            self.assertTrue((self.ledger / f"attempt-{self.key}.json").exists())
            with self.assertRaises(BlockingIOError):
                self.buy()

        self.stub.on_download = competing_writer
        result = self.buy()
        self.assertEqual(self.stub.estimates, [(KEY, SCOPE)] * 2)
        self.assertEqual(self.stub.downloads, [(KEY, SCOPE)])
        self.assertEqual(result["sha256"], digest(dbn(SCOPE)))
        self.assertEqual(status(self.ledger)["attempts"][0]["outcome"], "received")
        with self.assertRaises(ValueError):
            self.buy()
        self.scope["start_ns"] += MINUTE
        self.coverage()
        self.gap = next(iter(plan(self.base, NOW)["gaps"]))
        with self.assertRaises(ValueError):
            self.quote()
        for file in self.ledger.iterdir():
            self.assertEqual(file.stat().st_mode & 0o077, 0)
            self.assertNotIn(KEY, file.read_bytes())
            self.assertNotIn(b"synthetic-alias", file.read_bytes())

    def test_timeout_unknown_across_restart_requires_proof_and_fresh_quote(self):
        self.approve()
        self.stub.timeout = True
        with self.assertRaises(TimeoutError):
            self.buy()
        self.stub = Stub()
        self.assertEqual(status(self.ledger)["attempts"][0]["outcome"], "unknown")
        with self.assertRaises(ValueError):
            self.quote()
        for changes in (
            {"account": "wrong"},
            {"actual_usd": "0.01"},
            {"reviewed": False},
            {"proof_sha256": "0" * 64},
            {"quote_id": "0" * 64},
        ):
            with self.assertRaises((ValueError, OSError)):
                self.settle(**changes)
        with self.assertRaises(ValueError):
            self.buy()
        self.settle()
        with self.assertRaises(ValueError):
            self.buy()
        self.assertFalse(self.stub.estimates)
        self.now += SECOND
        self.approve()
        self.buy()
        self.assertEqual(len(self.stub.downloads), 1)

    def test_discard_other_quotes_made_before_reconciliation(self):
        self.approve()
        old_id, old_permit = self.key, self.permit
        self.approve()
        self.stub.timeout = True
        with self.assertRaises(TimeoutError):
            self.buy()
        self.settle()
        self.key = old_id
        save(self.approval, old_permit)
        with self.assertRaises(ValueError):
            self.buy()
        self.assertEqual(len(self.stub.downloads), 1)

    def test_missing_intent_blocks_ledger_even_if_delivery_is_present(self):
        self.approve()
        self.buy()
        (self.ledger / f"attempt-{self.key}.json").unlink()
        with self.assertRaises(ValueError):
            self.quote()
        self.assertEqual(len(self.stub.downloads), 1)

    def test_wrong_contract_is_quarantined_charged_response_never_rebought(self):
        self.approve()
        self.stub.wrong = True
        with self.assertRaises(ValueError):
            self.buy()
        self.settle(outcome="charged", actual_usd="0.11")
        with self.assertRaises(ValueError):
            self.quote()
        with self.assertRaises(ValueError):
            self.settle()
        self.assertEqual(len(self.stub.downloads), 1)

    def test_cli_status_read_only_and_error_redaction(self):
        self.now = NOW
        self.approve()
        self.stub.timeout = True
        output = StringIO()
        with (
            redirect_stdout(output),
            redirect_stderr(output),
            patch(
                "fertile_finance.runtime.paid_history.download",
                side_effect=lambda *a, **kw: download(*a, **kw, clock=lambda: NOW),
            ),
        ):
            self.assertEqual(
                main(
                    [
                        "download",
                        "--ledger",
                        str(self.ledger),
                        "--coverage",
                        str(self.base),
                        "--grant",
                        str(self.inputs.grant),
                        "--credential",
                        str(self.inputs.credential),
                        "--quote-id",
                        self.key,
                        "--approval",
                        str(self.approval),
                    ],
                    provider=self.stub,
                ),
                2,
            )
            self.assertEqual(
                main(["status", "--ledger", str(self.ledger)], provider=self.stub), 0
            )
        self.assertIn("unknown", output.getvalue())
        self.assertNotIn(KEY.decode(), output.getvalue())
        self.assertNotIn(str(self.base), output.getvalue())
        self.assertEqual(len(self.stub.downloads), 1)


class Response(BytesIO):
    def __init__(self, body, mime, status=200):
        super().__init__(body)
        self.headers = Message()
        self.headers["Content-Type"] = mime
        self.length = None
        self.status = status


class DatabentoWire(unittest.TestCase):
    @patch("fertile_finance.data_layer.databento_history.HTTPSConnection")
    def test_fixed_post_exact_nanos_account_and_schema_no_redirect(self, conn):
        client = Historical()
        transport = conn.return_value
        transport.getresponse.side_effect = [
            Response(b"1e-12", "application/json"),
            Response(dbn(SCOPE), "application/octet-stream"),
            Response(b"", "application/octet-stream", 307),
        ]
        self.assertEqual(usd(client.cost(KEY, SCOPE)), "0.000000000001")
        client.download(KEY, SCOPE, BytesIO())
        with self.assertRaises(ValueError):
            client.download(KEY, SCOPE, BytesIO())
        self.assertEqual(conn.call_count, 3)
        conn.assert_called_with("hist.databento.com", timeout=60)
        calls = transport.request.call_args_list
        self.assertEqual(calls[0].args, ("POST", "/v0/metadata.get_cost"))
        self.assertEqual(calls[1].args, ("POST", "/v0/timeseries.get_range"))
        for call in calls:
            form = parse_qs(call.kwargs["body"].decode())
            for key, expected in {
                "dataset": "GLBX.MDP3",
                "symbols": "ESZ5",
                "stype_in": "raw_symbol",
                "schema": "ohlcv-1m",
                "start": str(START),
                "end": str(END),
            }.items():
                self.assertEqual(form[key], [expected])
            self.assertNotIn(KEY, call.kwargs["body"])
            self.assertTrue(
                call.kwargs["headers"]["Authorization"].startswith("Basic ")
            )
        for raw in (b"NaN", b"Infinity", b"-1", b"true", b"1e-17", b"1e9999", b'"1.0"'):
            with self.assertRaises(ValueError):
                usd(raw)
