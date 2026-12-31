"""Approved, isolated Paper replay. The real execution interface stays unreachable."""

from contextlib import closing, redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import digest, encode
from fertile_finance.runtime import decision, minute_report, strategy_library as library
from fertile_finance.runtime.research import paper_replay as replay
from fertile_finance.runtime.research.paper_drill import specimen
from fertile_finance.runtime.research.paper_orders import (
    CloseBaseline,
    Continuity,
    audit,
)
from fertile_finance.runtime.research.storage import Drive
from test_minute_library import compile_paper
from test_minute_replay import frame
from test_minute_roles import ASSIGN, encoded, joined, template
from test_minute_strategy import raw


class ArchiveReplayTests(unittest.TestCase):
    """Create real decision and triage outputs, then remove ledger access."""

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.private = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.enterContext(patch.dict(os.environ, FERTILE_DATA_ROOT=str(self.root)))
        self.remote = library.Mounted(
            Path(self.enterContext(TemporaryDirectory())).resolve()
        )
        self.files = {
            name: self.private / name
            for name in ("plan", "feed", "triage", "details", "grant")
        }

    def collect(self, roles=False):
        item = compile_paper(encoded(template()) if roles else raw(), "register-paper")
        library.sync(self.remote)
        if roles:
            request = dict(
                apiVersion="fertile.finance/paper-binding/v1",
                kind="PaperBinding",
                id=item["id"],
                version=item["version"],
                strategy_sha256=item["content_sha256"],
                instruments=ASSIGN.copy(),
                backtest_id="trial",
            )
            request_path = self.private / "request"
            library._write(request_path, encoded(request))
            library.bind(request_path, self.files["plan"], allow_untested=True)
        else:
            library.pin(
                item["id"], item["version"], item["content_sha256"], self.files["plan"]
            )
        plan = library.checked_file(self.files["plan"])
        bars = [
            joined(plan, seq, price, 20) if roles else frame(plan, seq, price)
            for seq, price in enumerate((100, 100, 101, 101, 100, 99), 1)
        ]
        database = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        library._write(self.files["feed"], b"".join(bars[:3]))
        decision._consume(
            plan, self.files["feed"], database, follow=False, stopped=lambda: False
        )
        with self.files["feed"].open("ab") as stream:
            stream.write(b"".join(bars[3:]))
        decision._consume(
            plan, self.files["feed"], database, follow=False, stopped=lambda: False
        )
        triage = minute_report.report(self.root, 1000, None)
        library._write(self.files["triage"], encode(triage))

        # This is the source side of a synthetic archive, not the research CLI.
        with closing(sqlite3.connect(database)) as source:
            rows = source.execute("""
                SELECT trace, evidence, target_shares, at_ns
                FROM minute_decisions JOIN trial_frames USING(replay_offset, plan_sha256)
                ORDER BY replay_offset
            """)
            details = {
                trace: replay.seal_decision(
                    plan, bar, json.loads(evidence), shares, committed
                )
                for bar, (trace, evidence, shares, committed) in zip(
                    bars, rows, strict=True
                )
            }
        library._write(self.files["details"], encode(details))
        self.sign()
        return bars, triage, details

    def sign(self, **changes):
        hashes = {
            key: digest(path.read_bytes())
            for key, path in self.files.items()
            if key != "grant"
        }
        grant = dict(
            schema="fertile.finance/paper-replay-grant/v1",
            source="synthetic",
            local_replay=True,
            license="synthetic",
            expires_at=int(time.time()) + 600,
            sha256=dict(hashes, revisions=None),
        )
        library._write(self.files["grant"], encode(grant | changes), replace=True)

    def run_cli(self, expected):
        args = ["compare"]
        for name, path in self.files.items():
            args.extend(["--" + name, str(path)])
        out, err = StringIO(), StringIO()
        with (
            patch.object(
                sqlite3, "connect", side_effect=AssertionError("ledger access")
            ),
            patch("socket.socket", side_effect=AssertionError("network access")),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            self.assertEqual(replay.main(args), expected)
        self.assertNotIn(str(self.private), err.getvalue() + out.getvalue())
        if expected == 1:
            self.assertEqual(out.getvalue(), "")
            self.assertEqual(
                json.loads(err.getvalue()), {"error": "paper_replay_unavailable"}
            )
            return {}
        self.assertEqual(err.getvalue(), "")
        return json.loads(out.getvalue())

    def test_real_v1_restart_and_approved_compare_no_database(self):
        _, triage, _ = self.collect()
        actual = self.run_cli(0)
        self.assertIsNone(actual["blocked"])
        self.assertIsNone(actual["first_difference"])
        self.assertEqual(
            [r["trace"] for r in actual["frames"]],
            [r["trace"] for r in triage["frames"]],
        )
        self.assertEqual(
            [r["target"] for r in triage["frames"][:5]],
            ["none", "none", "long", "long", "flat"],
        )
        for row in actual["frames"]:
            self.assertIn("attempt", row["missing"])
            self.assertNotIn("factors", row["missing"])
        for secret in (
            "TEST.ARCA",
            "1.25",
            "450.00",
            "catalog",
            "sha256",
            "threshold",
            "unit",
            "2024-11-29",
        ):
            self.assertNotIn(secret, json.dumps(actual))

    def test_v2_complete_mapping_and_first_mismatch_precedes_later_vote(self):
        _, triage, details = self.collect(roles=True)
        self.assertIsNone(self.run_cli(0)["first_difference"])
        trace = triage["frames"][1]["trace"]
        details[trace]["factors_sha256"] = "a" * 64
        triage["frames"][2]["sleeves"][0]["entry"] = "--"
        self.files["triage"].write_bytes(encode(triage))
        self.files["details"].write_bytes(encode(details))
        self.sign()
        actual = self.run_cli(2)
        self.assertEqual(
            actual["first_difference"],
            dict(trace=trace, stage="factors", code="decision_mismatch"),
        )
        self.assertEqual(actual["frames"][2]["difference"]["stage"], "votes")

    def test_missing_permissions_expired_or_changed_input_never_replays(self):
        self.collect()
        for change in (
            dict(expires_at=0),
            dict(local_replay=1),
            dict(source="observed"),
            dict(script="disabled"),
        ):
            self.sign(**change)
            self.run_cli(1)
        self.sign()
        self.files["feed"].chmod(0o640)
        self.run_cli(1)
        self.files["feed"].chmod(0o600)
        with self.files["feed"].open("ab") as stream:
            stream.write(b" ")
        self.run_cli(1)
        self.files["grant"].write_bytes(b'{"local_replay":false,"local_replay":true}')
        self.run_cli(1)

    def test_complete_manifest_is_verified_before_opening_any_input(self):
        self.collect()
        grant = self.files["grant"]
        hashes = json.loads(grant.read_bytes())["sha256"]
        without_details = {k: v for k, v in self.files.items() if k != "details"}
        for changes, files in (
            (dict(details=None), self.files),
            (dict(details=False), self.files),
            (dict(details="A" * 64), self.files),
            (dict(triage="0"), self.files),
            (dict(revisions="1" * 64), self.files),
            ({}, without_details),
            ({}, dict(self.files, revisions=self.private / "not-authorized")),
        ):
            self.sign(sha256=hashes | changes)
            with (
                self.subTest(fields=tuple(changes), files=tuple(files)),
                patch.object(library, "_read", wraps=library._read) as reads,
                patch.object(
                    library, "load_plan", side_effect=AssertionError("compiler")
                ),
            ):
                with self.assertRaises(ValueError):
                    replay.approved_compare(**files)
                self.assertEqual(
                    {call.args[0] for call in reads.call_args_list}, {grant}
                )

    def test_revoking_during_any_read_blocks_the_next_input_and_compilation(self):
        self.collect()
        grant = self.files["grant"]
        read = library._read
        paths = [path for path in self.files.values() if path != grant]
        for index, revoke_at in enumerate(paths):
            self.sign()
            opened = []

            def revoke(path, *args):
                data = read(path, *args)
                if path != grant:
                    opened.append(path)
                if path == revoke_at:
                    grant.write_bytes(encode({"local_replay": False}))
                return data

            with (
                self.subTest(index=index),
                patch.object(library, "_read", side_effect=revoke),
                patch.object(
                    library, "load_plan", side_effect=AssertionError("compiler")
                ),
            ):
                self.run_cli(1)
                self.assertEqual(opened, paths[: index + 1])

    def test_identical_grant_replacement_during_compilation_requires_new_run(self):
        self.collect()
        grant = self.files["grant"]
        load = library.load_plan

        def rotate(raw, *, pinned):
            plan = load(raw, pinned=pinned)
            library._write(grant, grant.read_bytes(), replace=True)
            return plan

        with (
            patch.object(library, "load_plan", side_effect=rotate) as compiler,
            patch.object(replay, "compare", side_effect=AssertionError("replay")),
        ):
            self.run_cli(1)
            compiler.assert_called_once()

    def test_expiry_or_version_change_during_replay_cannot_release_partial_result(self):
        bars, _, _ = self.collect()
        grant = self.files["grant"]
        simulate = replay._simulate
        for at, mode in ((1, "expiry"), (2, "edit"), (len(bars), "replace")):
            self.sign()
            now = [int(time.time())]
            expiry = json.loads(grant.read_bytes())["expires_at"]

            def revoke(*args):
                result = simulate(*args)
                if step.call_count == at:
                    if mode == "expiry":
                        now[0] = expiry
                    elif mode == "edit":
                        grant.write_bytes(grant.read_bytes() + b" ")
                    else:
                        library._write(grant, grant.read_bytes(), replace=True)
                return result

            with (
                self.subTest(at=at, mode=mode),
                patch.object(replay.time, "time", side_effect=lambda: now[0]),
                patch.object(replay, "_simulate", side_effect=revoke) as step,
            ):
                self.run_cli(1)
                self.assertEqual(step.call_count, at)

    def test_distinguish_unknown_trace_and_real_first_warmup_mismatch(self):
        bars, triage, details = self.collect()
        frames = triage["frames"]
        frames[0]["warmed"] = 0
        self.files["triage"].write_bytes(encode(triage))
        self.sign()
        report = self.run_cli(2)
        self.assertEqual(report["first_difference"]["stage"], "warmup")
        self.files["feed"].write_bytes(b"".join(bars[:-1]))
        self.sign()
        report = self.run_cli(2)
        self.assertEqual(report["blocked"]["code"], "trace_unavailable")
        self.assertEqual(report["first_difference"]["stage"], "warmup")
        self.assertEqual(len(report["frames"]), len(details) - 1)


class CounterexampleTests(unittest.TestCase):
    def setUp(self):
        self.args = specimen()
        self.frame = self.args["triage"]["frames"][0]
        self.detail = self.args["details"][self.frame["trace"]]
        self.events = self.detail["lifecycle"]["events"]

    def test_drill_checks_synthetic_counterexamples_without_opening_broker(self):
        with (
            patch("socket.socket", side_effect=AssertionError("network access")),
            patch.object(Drive, "_call", side_effect=AssertionError("Drive offline")),
            patch("subprocess.run", side_effect=AssertionError("external process")),
            patch.object(
                sqlite3, "connect", side_effect=AssertionError("database access")
            ),
        ):
            result = replay.drill()
        self.assertEqual(result["passed"], result["total"])
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["cases"]["wrong_peer"], "invalid_reference")
        self.assertEqual(result["cases"]["cancel_race"], "matched")
        self.assertEqual(result["cases"]["late_fill"], "fill_after_terminal")
        self.assertEqual(result["cases"]["revision"], "revised_target")
        self.assertEqual(result["cases"]["cpu_spike"], "drain")
        self.assertEqual(result["cases"]["sustained_load"], "checkpoint")
        self.assertEqual(result["cases"]["protected_after_dst"], "checkpoint")
        self.assertEqual(result["cases"]["protected_early_close"], "checkpoint")
        self.assertEqual(result["cases"]["after_early_close"], "accept")

    def test_revision_cannot_modify_asof_inputs_or_hijack_references(self):
        base = replay.compare(**self.args)
        edit: dict = dict(
            trace=self.frame["trace"],
            role="peer",
            available_ns=str(int(self.detail["committed_ns"]) + 1),
            bar=dict(open="19", high="19", low="19", close="19", volume="10"),
        )
        result = replay.compare(**self.args, revisions=[edit])
        self.assertIsNone(result["first_difference"])
        self.assertEqual(result["frames"], base["frames"])
        alternative = result["counterfactual"]
        self.assertEqual(alternative["first_input"]["stage"], "reference")
        self.assertEqual(alternative["first_decision"]["stage"], "factors")
        self.assertEqual(alternative["changed_targets"], 1)
        self.assertTrue(alternative["timing_verified"])
        missing = dict(edit, trace="e" * 32)
        incomplete = replay.compare(**self.args, revisions=[missing])
        self.assertEqual(incomplete["status"], "matched")
        self.assertEqual(incomplete["frames"], base["frames"])
        self.assertFalse(incomplete["counterfactual"]["complete"])
        for bad in (
            [dict(edit, available_ns=self.detail["committed_ns"])],
            [dict(edit, role="other")],
            [edit, edit],
            [dict(edit, bar=dict(edit["bar"], high="18"))],
        ):
            with self.assertRaises(ValueError):
                replay.compare(**self.args, revisions=bad)

    def test_lost_callbacks_not_accounted_as_confirmed_execution(self):
        for change in (dict(seq=9), dict(at_ns="1")):
            args = deepcopy(self.args)
            args["details"][self.frame["trace"]]["lifecycle"]["events"][1].update(
                change
            )
            report = replay.compare(**args)
            self.assertIn("ordering", report["frames"][0]["missing"])
        del self.events[-1]
        self.assertIn("position", replay.compare(**self.args)["frames"][0]["missing"])

    def test_partial_fill_is_a_model_gap_not_an_accounting_discrepancy(self):
        self.frame["order"] = "partial"
        self.args["triage"]["orders"] = {"partial": 1}
        self.events[2]["shares"] = 1
        self.events[3]["shares"] = 1
        self.events.insert(3, {"kind": "request_cancel"})
        self.events.insert(4, {"kind": "cancelled"})
        for i, event in enumerate(self.events, 1):
            event.update(seq=i, at_ns=str(int(self.detail["committed_ns"]) + i))
        actual = replay.compare(**self.args)
        self.assertIsNone(actual["first_difference"])
        self.assertEqual(actual["status"], "model_difference")
        self.assertEqual(actual["first_model_difference"]["stage"], "fill")
        self.assertEqual(actual["frames"][0]["model_gap"], "partial")
        self.events[-1]["shares"] = 2
        self.assertEqual(
            replay.compare(**self.args)["first_difference"]["stage"], "position"
        )

    def test_probe_is_not_an_attempt_and_pending_is_not_proof_of_submission(self):
        self.frame["probe"] = "probe_offline"
        report = replay.compare(**self.args)
        row = report["frames"][0]
        self.assertEqual((row["attempt"], row["probe"]), ("checked", "probe_offline"))
        self.assertIsNone(report["first_difference"])
        self.frame.update(order="pending", attempt="gateway_timeout", probe="verified")
        self.args["triage"]["orders"] = {"pending": 1}
        self.events.clear()
        report = replay.compare(**self.args)
        self.assertIsNone(report["first_difference"])
        self.assertEqual(report["status"], "insufficient_evidence")
        self.assertIn("execution", report["frames"][0]["missing"])
        self.assertIn("confirmation", report["frames"][0]["missing"])
        self.frame.update(attempt="verified")
        with self.assertRaises(ValueError):
            replay.compare(**self.args)

    def test_failed_attempt_and_successful_receipt_must_not_silently_match(self):
        self.frame["probe"] = "verified"
        for attempt, stage in (
            ("inconsistent_fill", "fill"),
            ("closed_skip", "execution"),
            ("order_rejected", "confirmation"),
        ):
            with self.subTest(attempt=attempt):
                self.frame["attempt"] = attempt
                report = replay.compare(**self.args)
                self.assertEqual(report["status"], "diverged")
                self.assertEqual(report["first_difference"]["stage"], stage)
                self.assertIsNone(report["first_model_difference"])
                item = dict(report, source="observed")
                weekly = replay.weekly([item, item])
                self.assertEqual(weekly["status"], "review")
                self.assertEqual(weekly["attempts"], {attempt: 1})
                self.assertEqual(weekly["first_divergences"], {stage: 1})

    def test_a_later_probe_cannot_explain_a_failed_or_ambiguous_attempt(self):
        for args in (self.args, specimen(early_close=True)):
            frame = args["triage"]["frames"][0]
            frame["probe"] = "verified"
            for attempt in (
                "order_unconfirmed",
                "stale_signal",
                "gateway_timeout",
                "live_minute_required",
                "invalid_paper_reference",
                "invalid_snapshot",
                "unsupported_position",
                "pending",
            ):
                with self.subTest(attempt=attempt, order=frame["order"]):
                    frame["attempt"] = attempt
                    report = replay.compare(**args)
                    self.assertEqual(report["status"], "insufficient_evidence")
                    self.assertIn("attempt", report["frames"][0]["missing"])
                    self.assertIsNone(report["first_difference"])
                    weekly = replay.weekly([dict(report, source="observed")])
                    self.assertEqual(weekly["status"], "unknown")
                    self.assertEqual(weekly["attempts"], {attempt: 1})
                    report["status"] = "matched"
                    report["frames"][0]["missing"] = []
                    with self.assertRaises(ValueError):
                        replay.weekly([report])

    def test_truncated_callback_stream_not_mislabeled_as_excess_fill(self):
        del self.events[2:]
        report = replay.compare(**self.args)
        self.assertIsNone(report["first_difference"])
        self.assertEqual(report["status"], "insufficient_evidence")
        self.assertIn("confirmation", report["frames"][0]["missing"])
        self.events[0]["seq"] = 9
        self.events[1]["private"] = "not allowed"
        with self.assertRaises(ValueError):
            replay.compare(**self.args)

    def test_restricted_increases_do_not_block_a_verified_reduction(self):
        self.detail["lifecycle"]["previous"] = 4
        self.events[0].update(delta=-2, increase_allowed=False)
        self.assertEqual(replay.compare(**self.args)["status"], "matched")
        self.events[2].update(shares=3)
        self.assertEqual(
            replay.compare(**self.args)["first_difference"]["code"], "overfill"
        )

    def test_prior_partial_fill_is_not_replaced_by_a_model_position(self):
        model = CloseBaseline()
        self.assertEqual(
            model.compare("SYN.XNYS", 10, 2, dict(previous=0), 1), "position"
        )
        self.assertEqual(
            model.compare("SYN.XNYS", 10, None, dict(previous=1), 1), "carry"
        )
        self.assertEqual(model.position, 2)
        self.assertEqual(model.compare("SYN.XNYS", 10, 0, dict(previous=1), 0), "carry")
        self.assertEqual(model.position, 0)

    def test_missing_ack_needs_reconciliation_before_the_next_signal(self):
        chain = Continuity()
        lifecycle = self.detail["lifecycle"]
        key = self.events[0]["key"]
        result = audit(
            chain,
            dict(self.frame, order="pending"),
            dict(lifecycle, events=self.events[:1]),
            target=2,
            key=key,
            committed_ns=1,
        )
        self.assertIn("confirmation", result.missing)
        self.assertTrue(chain.needs_reconciliation)
        result = audit(chain, self.frame, lifecycle, target=2, key=key, committed_ns=1)
        self.assertEqual(result.first, ("recovery", "submission_before_reconciliation"))

    def test_incomplete_chronology_cannot_be_inferred_from_matching_positions(self):
        self.events[1]["seq"] = 8
        report = replay.compare(**self.args)
        self.assertIsNone(report["first_difference"])
        self.assertEqual(report["status"], "insufficient_evidence")
        self.assertIn("ordering", report["frames"][0]["missing"])
        with self.assertRaises(ValueError):
            replay.compare(**self.args, expires_at=1)

    def test_first_difference_is_causal_and_uses_precise_target(self):
        self.frame["target"] = "flat"
        self.frame["sleeves"][0]["held"] = 2
        self.assertEqual(
            replay.compare(**self.args)["first_difference"]["stage"], "risk"
        )
        self.frame["sleeves"][0]["entry"] = "-"
        self.assertEqual(
            replay.compare(**self.args)["first_difference"]["stage"], "votes"
        )
        self.detail["references_sha256"] = "e" * 64
        self.assertEqual(
            replay.compare(**self.args)["first_difference"]["stage"], "reference"
        )
        self.detail["target_sha256"] = "b" * 64
        self.assertEqual(
            replay.compare(**self.args)["first_difference"]["stage"], "market"
        )

    def test_historical_gateway_code_is_not_execution_evidence(self):
        self.assertEqual(minute_report._code("single_gateway"), "unknown")
        for field in ("attempt", "probe"):
            with self.subTest(field=field):
                row = {**self.frame, field: "single_gateway"}
                self.assertFalse(replay._execution_codes(row))

    def test_invalid_record_shapes_and_unsafe_codes_fail_closed(self):
        for target, change in (
            (self.frame, dict(gates=["secret"])),
            (self.frame, dict(following=1)),
            (self.frame, dict(probe="private")),
            (self.events[0], dict(increase_allowed=1)),
            (self.events[2], dict(shares=True)),
            (self.events[1], dict(comment="secret")),
            (self.detail, dict(target_shares=1)),
        ):
            before = dict(target)
            with self.subTest(change=change), self.assertRaises(ValueError):
                target.update(change)
                replay.compare(**self.args)
            target.clear()
            target.update(before)
        for data in (b'{"one":1,"one":2}', b'{"value":0.1}', b'{"nan":NaN}'):
            with self.assertRaises(ValueError):
                replay._json(data)

    def test_weekly_deduplicates_and_quarantines_conflicts_without_exposing_traces(
        self,
    ):
        synthetic = replay.compare(**self.args)
        self.assertEqual(replay.weekly([synthetic])["status"], "unknown")
        report = dict(synthetic, source="observed")
        rollup = replay.weekly([report, report])
        self.assertEqual((rollup["status"], rollup["traces"]), ("matched", 1))
        self.frame["sleeves"][0]["held"] = 1
        failed = dict(replay.compare(**self.args), source="observed")
        rollup = replay.weekly([failed, failed])
        self.assertEqual(rollup["first_divergences"], {"risk": 1})
        self.assertNotIn(self.frame["trace"], json.dumps(rollup))
        conflict = replay.weekly([failed, report])
        self.assertEqual(conflict["conflicts"], 1)
        self.assertEqual(conflict["status"], "review")
        self.assertEqual(conflict["first_divergences"], {})

    def test_large_private_weekly_report_is_bounded_and_filters_half_open_window(self):
        original = replay.compare(**self.args)
        row = original["frames"][0]
        start = row["signal_utc"]
        rows = [
            dict(row, trace=f"{i:032x}", signal_utc=start + i * 60) for i in range(700)
        ]
        report = dict(original, source="observed", frames=rows)
        folder = Path(self.enterContext(TemporaryDirectory())).resolve()
        path = folder / "window"
        library._write(path, encode(report))
        self.assertGreater(path.stat().st_size, 64 * 1024)
        actual = replay.load_report(path)
        aggregate = replay.weekly([actual, actual], start=start + 60, end=start + 180)
        self.assertEqual(aggregate["traces"], 2)
        self.assertNotIn(str(start), json.dumps(aggregate))
        self.assertEqual(
            replay.weekly([actual], start=0, end=start)["status"], "unknown"
        )
        with self.assertRaises(ValueError):
            replay.weekly([actual], start=start, end=start)
        with self.assertRaises(ValueError):
            replay.weekly([dict(actual, status="other")])
        path.chmod(0o640)
        with self.assertRaises(ValueError):
            replay.load_report(path)

    def test_unknown_execution_is_missing_even_with_an_early_sequence_gap(self):
        from fertile_finance.runtime.research.paper_orders import Continuity, audit

        review = audit(
            Continuity(),
            {"order": "unknown", "attempt": "no_ledger"},
            {
                "previous": 0,
                "events": [{"kind": "position", "seq": 2, "at_ns": "120", "shares": 0}],
            },
            target=None,
            key="0" * 64,
            committed_ns=100,
        )
        self.assertTrue({"execution", "position", "ordering"}.issubset(review.missing))

    def test_order_state_requires_matching_provenance_in_weekly_input(self):
        for state in (
            "partial",
            "pending",
            "unknown",
            "cancelled",
            "not_sent",
            "session_buy_count",
        ):
            report: dict = replay.compare(**self.args)
            report["source"] = "observed"
            report["frames"][0]["order"] = state
            with self.subTest(state=state), self.assertRaises(ValueError):
                replay.weekly([report])

    def test_unavailable_archive_is_not_a_zero_fault_week(self):
        self.args["feed"] = b""
        report = dict(replay.compare(**self.args), source="observed")
        summary = replay.weekly([report, report])
        self.assertEqual(summary["traces"], 0)
        self.assertEqual(summary["undated_blocked"], 1)
        self.assertEqual(summary["status"], "unknown")
