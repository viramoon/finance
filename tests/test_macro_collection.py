"""Loopback-only FRED transport and reviewed, private evidence packages."""

from contextlib import redirect_stderr, redirect_stdout
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from unittest import TestCase
from unittest.mock import patch

from fertile_finance.core.macro_event import FIELDS, eastern_next_day, instant
from fertile_finance.core.research_plan import encode
from fertile_finance.data_layer import fred_collector, macro_archive
from fertile_finance.data_layer.fred_collector import collect_fred
from fertile_finance.data_layer.history_storage import Mounted
from fertile_finance.data_layer.macro_archive import MacroArchive
from fertile_finance.data_layer.macro_delivery import import_evidence
from fertile_finance.runtime import macro

import test_macro_archive
from test_macro_events import T, event, evaluate
from test_macro_seed import seed

KEY = "synthetic" + "z" * 23
V1, V2, V3 = "2024-03-10", "2024-03-12", "2024-03-14"


def private_file(path: Path, content):
    path.write_bytes(encode(content))
    path.chmod(0o600)
    return path


class Fixture(TestCase):
    def setUp(self):
        fixture = test_macro_archive.MacroHistory()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.fixture = fixture
        self.root = fixture.root
        self.config = fixture.config
        self.archive = fixture.archive

    def cli(self, *args):
        output, error = StringIO(), StringIO()
        with (
            patch(
                "sys.argv",
                [
                    "finance-macro",
                    "--config",
                    str(self.config),
                    "--series",
                    "demo",
                    *map(str, args),
                ],
            ),
            redirect_stdout(output),
            redirect_stderr(error),
        ):
            code = macro.main()
        return code, output.getvalue(), error.getvalue()


class FredCollection(Fixture):
    def setUp(self):
        from history_health import supervisor

        self.signal = supervisor(self)
        super().setUp()
        self.fixture.grant["source"] = "fred"
        self.fixture.reset_config()
        self.archive = self.fixture.archive
        self.secret = self.root / "key"
        self.secret.write_text(KEY)
        self.secret.chmod(0o600)
        self.settings = {
            "schema": "fred-collector.v1",
            "enabled": True,
            "source": "fred",
            "license": "synthetic",
            "series_id": "PCEPILFE",
            "api_key_file": str(self.secret),
            "vintage_start": "2024-03-01",
            "observation_start": "2023-12-01",
            "lookback_days": 5,
            "page_size": 2,
            "requests_per_minute": 60,
            "retries": 1,
            "retain_raw": True,
        }
        self.options = private_file(self.root / "settings", self.settings)
        self.snapshots = {
            V1: ["100.00000", "102.0", "."],
            V2: ["100.00000", "103.0", "104.1000"],
        }
        self.calls = []
        self.statuses = []
        self.partial = None
        self.echo = False
        test = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                parsed = urlsplit(self.path)
                query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                if (
                    query.pop("api_key", None) != KEY
                    or query.pop("file_type", None) != "json"
                    or query["series_id"] != "PCEPILFE"
                ):
                    self.send_error(403)
                    return
                start, end = query["realtime_start"], query["realtime_end"]
                offset, limit = int(query["offset"]), int(query["limit"])
                test.calls.append((parsed.path, start, end, offset))
                if test.statuses:
                    status = test.statuses.pop(0)
                    self.send_response(status)
                    self.send_header("Retry-After", "2")
                    self.end_headers()
                    return
                result = {
                    "realtime_start": start,
                    "realtime_end": end,
                    "sort_order": "asc",
                    "offset": offset,
                    "limit": limit,
                }
                if parsed.path == "/fred/series/vintagedates":
                    name = "vintage_dates"
                    rows = [v for v in sorted(test.snapshots) if start <= v <= end]
                elif parsed.path == "/fred/series/observations" and start == end:
                    name = "observations"
                    rows = [
                        {
                            "date": date,
                            "realtime_start": start,
                            "realtime_end": end,
                            "value": value,
                        }
                        for date, value in zip(
                            ["2023-12-01", "2024-01-01", "2024-02-01", "2024-03-01"],
                            test.snapshots[start],
                            strict=False,
                        )
                    ]
                    result.update(
                        units=query["units"],
                        output_type=int(query["output_type"]),
                        observation_start=query["observation_start"],
                        observation_end=query["observation_end"],
                    )
                else:
                    self.send_error(400)
                    return
                result["count"] = len(rows)
                result[name] = rows[offset : offset + limit]
                if name == "observations" and (start, offset) == test.partial:
                    result[name] = []
                if test.echo:
                    result["echo"] = KEY
                raw = encode(result)
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        ).start()
        self.addCleanup(server.shutdown)

        def local(host, timeout):
            self.assertEqual(host, "api.stlouisfed.org")
            return HTTPConnection("127.0.0.1", server.server_port, timeout=timeout)

        self.enterContext(patch.object(fred_collector, "HTTPSConnection", local))
        self.pause = self.enterContext(patch.object(fred_collector, "sleep"))

    def collect(self):
        return collect_fred(MacroArchive(self.config), "demo", self.options)

    def history(self, cutoff=T, visibility="public"):
        return list(
            self.archive.read("demo", cutoff_ns=str(cutoff), visibility=visibility)
        )

    def progress(self):
        repo = self.archive._open("demo")
        return repo.decode(
            next(repo.root.rglob("progress")).read_bytes(), "fred-progress.v1"
        )

    def test_paginated_limited_multi_period_revisions_replay_and_old_drive_import(self):
        self.snapshots[V3] = ["100.00", "102.500", "105.0", "107.0"]
        self.statuses = [429]
        # Advance the shared cooldown clock with the existing mock sleep.
        from fertile_finance.data_layer import backfill
        from history_health import sample

        now = int(backfill.time.time())
        clock = self.enterContext(patch.object(backfill, "time"))
        clock.time.return_value = now

        def advance(seconds):
            clock.time.return_value += seconds
            observed = int(clock.time.return_value)
            sample(self.signal, observed=observed, valid_until=observed + 30)

        self.pause.side_effect = advance
        result = self.collect()
        self.assertEqual(result["verified_vintage"], V3)
        self.assertEqual(self.archive.verify("demo")["replicas"], 2)
        self.assertIn(
            ("/fred/series/vintagedates", "2024-03-01", self.calls[0][2], 2), self.calls
        )
        self.assertIn(("/fred/series/observations", V2, V2, 2), self.calls)
        self.pause.assert_any_call(2)
        rows = self.history()
        self.assertFalse(any(row["kind"] == "first" for row in rows))
        day = int(eastern_next_day(V1))
        self.assertEqual(day, instant("2024-03-11T04:00:00Z"))
        self.assertFalse(self.history(day - 1))
        self.assertFalse(self.history(day, "recorded"))
        initial = self.history(day)
        self.assertEqual(len(initial), 5)
        changes = {(r["measure"], r["period"]): r["value"] for r in initial}
        self.assertEqual(changes[("derived_mom_percent", "2024-01")], "2")
        self.assertIsNone(changes[("level", "2024-02")])
        revised = [
            (r["period"], r["kind"], r["previous"], r["value"])
            for r in rows
            if r["release_id"].endswith(V2) and r["measure"] == "level"
        ]
        self.assertEqual(
            revised,
            [
                ("2024-01", "revision", "102.0", "103.0"),
                ("2024-02", "resumed", None, "104.1000"),
            ],
        )
        self.assertEqual(
            len(list(self.root.rglob("receipts/*"))), result["requests"] - 1
        )
        self.assertTrue(list(self.root.rglob("responses/*")))
        self.calls.clear()
        self.assertEqual(self.collect()["rows"], 0)
        self.assertEqual(self.calls[0][1], "2024-03-09")
        drive = seed(self.fixture.package, [{k: r[k] for k in FIELDS} for r in rows])
        self.assertEqual(self.archive.import_seed("demo", drive)["status"], "unchanged")
        self.assertEqual(self.history(), rows)
        self.assertFalse(
            any(
                KEY.encode() in p.read_bytes()
                for p in self.root.rglob("*")
                if p.is_file() and p != self.secret
            )
        )

    def test_late_discovered_vintage_preserves_recorded_successor(self):
        second = self.snapshots.pop(V2)
        self.snapshots[V3] = ["100.00000", "104.0", "106.0"]
        with patch.object(macro_archive, "time_ns", return_value=T - 3):
            self.collect()
        before = self.history(T - 3, "recorded")
        self.snapshots[V2] = second
        with patch.object(macro_archive, "time_ns", return_value=T):
            self.collect()

        # A new checkpoint is annotated on every returned record, while prior evidence is unchanged.
        def original(rows):
            return [
                (row["row_sha256"], row["recorded_ns"], row["batch"]) for row in rows
            ]

        self.assertEqual(original(self.history(T - 3, "recorded")), original(before))
        late = [r for r in self.history() if r["release_id"].endswith(V2)]
        self.assertEqual({r["recorded_ns"] for r in late}, {str(T)})
        self.assertEqual(self.progress()["verified_vintage"], V3)
        self.assertEqual(len(list(self.root.rglob("verified/*"))), 5)

    def test_missing_page_does_not_skip_unfinished_version(self):
        self.partial = (V2, 2)
        with self.assertRaisesRegex(ValueError, "partial"):
            self.collect()
        state = self.progress()
        self.assertEqual(
            (
                state["verified_vintage"],
                state["pending_vintage"],
                state["fetched_vintage"],
            ),
            (V1, V2, V1),
        )
        self.assertFalse(any(r["release_id"].endswith(V2) for r in self.history()))
        self.partial = None
        self.assertEqual(self.collect()["verified_vintage"], V2)
        self.assertIsNone(self.progress()["pending_vintage"])

    def test_replica_failure_after_staging_recovers_without_rewriting_first_recorded(
        self,
    ):
        put = Mounted.put

        def fail(replica, name, path):
            if replica.root == self.fixture.backup:
                raise OSError("synthetic outage")
            put(replica, name, path)

        with (
            patch.object(Mounted, "put", fail),
            patch.object(macro_archive, "time_ns", return_value=T - 3),
            self.assertRaises(OSError),
        ):
            self.collect()
        self.assertEqual(
            (self.progress()["verified_vintage"], self.progress()["fetched_vintage"]),
            (None, V1),
        )
        with patch.object(macro_archive, "time_ns", return_value=T):
            self.collect()
        self.assertEqual(self.archive.verify("demo")["replicas"], 2)
        self.assertEqual(
            {
                row["recorded_ns"]
                for row in self.history()
                if row["release_id"].endswith(V1)
            },
            {str(T - 3)},
        )

    def test_changed_response_for_existing_vintage_is_held(self):
        self.collect()
        original = self.history()
        self.snapshots[V1][0] = "123"
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.collect()
        self.assertEqual(self.history(), original)

    def test_zero_delta_vintage_is_immutable_even_after_legacy_cursor_upgrade(self):
        self.snapshots[V2] = self.snapshots[V1].copy()
        self.assertEqual(self.collect()["rows"], 5)
        original = self.history()
        self.assertEqual(self.progress()["verified_vintage"], V2)
        repo = self.archive._open("demo")
        state = self.progress()
        for key in ("verified_receipts", "pending_levels_sha256"):
            state.pop(key, None)
        next(repo.root.rglob("progress")).write_bytes(
            repo.sign("fred-progress.v1", state)
        )
        # The changed observation is on page 2 and never had a delta row in V2.
        self.snapshots[V2][2] = "123"
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.collect()
        self.assertEqual(self.history(), original)
        self.assertEqual(self.progress()["pending_vintage"], V2)
        self.snapshots[V2][2] = "."
        self.assertEqual(self.collect()["rows"], 0)
        self.assertEqual(self.history(), original)
        self.assertEqual(set(self.progress()["verified_receipts"]), {V1, V2})

    def test_zero_delta_but_late_predecessor_replays_original_stock(self):
        middle = self.snapshots.pop(V2)
        self.snapshots[V3] = self.snapshots[V1].copy()
        self.collect()
        self.snapshots[V2] = middle
        self.collect()
        restored = [r for r in self.history() if r["release_id"].endswith(V3)]
        self.assertEqual(
            {r["period"]: r["value"] for r in restored if r["measure"] == "level"},
            {"2024-01": "102.0", "2024-02": None},
        )
        self.assertEqual(self.collect()["rows"], 0)

    def test_late_predecessor_during_pending_successor(self):
        self._resume_with_zero_delta(discover_first=False)

    def test_failed_successor_never_exposes_an_incomplete_revision_chain(self):
        self._resume_with_zero_delta(discover_first=True)

    def _resume_with_zero_delta(self, *, discover_first):
        middle = self.snapshots.pop(V2)
        self.snapshots[V3] = self.snapshots[V1].copy()
        self.snapshots["2024-03-15"] = self.snapshots[V1].copy()
        original = self.collect()["checkpoint"]
        if discover_first:
            self.snapshots[V2] = middle
        self.partial = (V3, 2)
        with self.assertRaisesRegex(ValueError, "partial"):
            self.collect()
        self.assertEqual(self.progress()["pending_vintage"], V3)
        self.assertEqual(self.archive.verify("demo")["checkpoint"], original)
        self.snapshots[V2] = middle
        self.partial = None
        result = self.collect()
        self.assertEqual(result["verified_vintage"], "2024-03-15")
        self.assertIsNone(self.progress()["pending_vintage"])
        self.assertEqual(self.archive.verify("demo")["replicas"], 2)
        for visibility in ("public", "recorded"):
            for checkpoint in (original, result["checkpoint"]):
                rows = self.archive.read(
                    "demo",
                    cutoff_ns=str(2**63 - 1),
                    visibility=visibility,
                    measure="level",
                    latest=True,
                    checkpoint=checkpoint,
                )
                latest = {row["period"]: row["value"] for row in rows}
                self.assertEqual(latest["2024-01"], "102.0")
                self.assertIsNone(latest["2024-02"])
        self.assertEqual(self.collect()["rows"], 0)

    def test_empty_discovery_empty_observations_and_missing_verified_date(self):
        original = self.snapshots
        self.snapshots = {}
        self.assertEqual(self.collect()["status"], "unchanged")
        self.assertFalse(list(self.root.rglob("progress")))
        self.snapshots = {V1: []}
        with self.assertRaisesRegex(ValueError, "no observations"):
            self.collect()
        self.assertIsNone(self.progress()["verified_vintage"])
        self.snapshots = original
        self.collect()
        checkpoint = self.progress()["checkpoint"]
        self.snapshots.pop(V1)
        with self.assertRaisesRegex(ValueError, "missing previously verified"):
            self.collect()
        self.assertEqual(self.progress()["checkpoint"], checkpoint)

    def test_new_york_midnight_and_inclusive_lookback_recheck(self):
        tomorrow = "2024-03-11"
        self.snapshots[tomorrow] = self.snapshots.pop(V2)
        boundary = instant("2024-03-11T04:00:00Z")
        private_file(self.options, {**self.settings, "lookback_days": 0})
        with patch.object(fred_collector, "time_ns", return_value=boundary - 1):
            self.assertEqual(self.collect()["verified_vintage"], V1)
        self.calls.clear()
        with patch.object(fred_collector, "time_ns", return_value=boundary):
            self.assertEqual(self.collect()["verified_vintage"], tomorrow)
            self.assertEqual(self.calls[0][1:3], (V1, tomorrow))
            self.calls.clear()
            self.assertEqual(self.collect()["rows"], 0)
            self.assertEqual(self.calls[0][1:3], (tomorrow, tomorrow))
        private_file(self.options, {**self.settings, "lookback_days": 1})
        self.snapshots[V1][0] = "123"
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.collect()

    def test_maximum_lookback_keeps_day_366_but_does_not_requery_day_367(self):
        private_file(self.options, {**self.settings, "lookback_days": 366})
        self.snapshots["2025-03-11"] = self.snapshots[V2].copy()
        self.collect()
        self.assertIn(V1, self.progress()["verified_receipts"])
        self.snapshots["2025-03-12"] = self.snapshots[V2].copy()
        self.calls.clear()
        self.collect()
        self.assertEqual(self.calls[0][1], V1)
        self.assertNotIn(V1, self.progress()["verified_receipts"])
        self.calls.clear()
        self.assertEqual(self.collect()["rows"], 0)
        self.assertEqual(self.calls[0][1], "2024-03-11")
        private_file(self.options, {**self.settings, "lookback_days": 367})
        self.calls.clear()
        with self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(self.calls, [])

    def test_full_snapshot_pinned_before_interrupted_publication(self):
        with (
            patch.object(MacroArchive, "publish", side_effect=OSError("interrupted")),
            self.assertRaises(OSError),
        ):
            self.collect()
        before = self.progress()
        self.assertEqual(before["pending_vintage"], V1)
        self.snapshots[V1].append("110")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.collect()
        self.assertEqual(
            self.progress()["pending_levels_sha256"], before["pending_levels_sha256"]
        )
        self.assertFalse(any(row["period"] == "2024-03" for row in self.history()))

    def test_signed_full_snapshot_receipt_must_be_available_and_consistent(self):
        self.collect()
        ref = self.progress()["verified_receipts"][V1]
        path = next(self.root.rglob(ref))
        path.write_bytes(b"damaged")
        self.calls.clear()
        with self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(self.calls, [])

    def test_disabled_keyless_unauthorized_and_revoked_never_call(self):
        self.secret.unlink()
        with self.assertRaises(OSError):
            self.collect()
        private_file(self.options, {"enabled": False})
        self.assertEqual(self.collect()["status"], "disabled")
        private_file(self.options, {**self.settings, "series_id": "UNAPPROVED"})
        with self.assertRaises(ValueError):
            self.collect()
        private_file(self.options, self.settings)
        self.fixture.grant["record_local"] = False
        self.fixture.reset_config()
        with self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(self.calls, [])

    def test_cli_redacts_errors_and_stops_if_authority_changes(self):
        self.statuses = [503, 503]
        code, output, error = self.cli("collect-fred", "--settings", self.options)
        self.assertEqual((code, output), (1, ""))
        self.assertNotIn(KEY, error)
        self.assertEqual(len(self.calls), 2)
        self.echo = True
        code, output, error = self.cli("collect-fred", "--settings", self.options)
        self.assertEqual((code, output), (1, ""))
        self.assertNotIn(KEY, error)
        self.assertFalse(list(self.root.rglob("responses/*")))
        self.echo = False
        self.pause.side_effect = lambda *_: private_file(
            self.options, {"enabled": False}
        )
        with self.assertRaisesRegex(ValueError, "authorization changed"):
            self.collect()
        self.assertEqual(len(self.calls), 4)

    def test_cli_collection_without_raw_permission(self):
        private_file(self.options, {**self.settings, "retain_raw": False})
        code, output, error = self.cli("collect-fred", "--settings", self.options)
        self.assertEqual(code, 0, error)
        self.assertIn('"status": "published"', output)
        self.assertFalse(list(self.root.rglob("responses/*")))
        self.assertTrue(list(self.root.rglob("receipts/*")))


class ReviewedEvidence(Fixture):
    def setUp(self):
        super().setUp()
        self.path = self.root / "snapshot"
        self.snapshot = {
            "schema": "macro-evidence.v1",
            "source": "example",
            "series": "policy",
            "measure": "change",
            "period": "2030-02",
            "release_id": "report-1",
            "snapshot_id": "c" * 64,
            "kind": "forecast",
            "value": "1.55",
            "unit": "%",
            "source_ref": "https://example.org/rates",
            "publisher": "Demo",
            "captured_ns": str(T - 1),
            "scheduled_ns": str(T),
            "evidence_sha256": "a" * 64,
            "license": "synthetic",
            "review_ref": "manual-01",
            "reviewed": True,
            "method": "consensus",
        }
        self.enterContext(
            patch(
                "fertile_finance.data_layer.macro_delivery.time_ns", return_value=T + 20
            )
        )
        self.enterContext(patch.object(macro_archive, "time_ns", return_value=T + 2))

    def stage(self, **changes):
        return import_evidence(
            self.archive, "demo", private_file(self.path, self.snapshot | changes)
        )

    def test_late_arrival_never_becomes_a_recorded_pre_release(self):
        with patch.object(macro_archive, "time_ns", return_value=T + 1):
            private_file(self.path, self.snapshot)
            code, out, err = self.cli("import-evidence", "--archive", self.path)
            self.assertEqual(code, 0, err)
            self.assertIn('"status": "staged"', out)
            self.assertFalse(list(self.fixture.primary.iterdir()))
            self.archive.publish("demo")
        self.fixture.publish([event()])
        rows = self.fixture.read(T + 2)
        self.assertEqual(self.stage()["status"], "unchanged")
        self.assertEqual(rows, self.fixture.read(T + 2))
        self.assertEqual(rows[0]["recorded_ns"], str(T + 1))
        self.assertEqual(evaluate(rows)["status"], "evaluated")
        self.assertEqual(evaluate(rows)["surprise"], "0.45")
        self.assertEqual(
            evaluate(rows, visibility="recorded")["reason"],
            "missing_comparable_snapshot",
        )
        with self.assertRaisesRegex(ValueError, "conflicting snapshot"):
            self.stage(captured_ns=str(T - 5))

    def test_reviewed_forecast_withdrawal_does_not_remove_an_actual(self):
        from fertile_finance.data_layer.research_drive_snapshot import (
            extract_macro_archive_records,
        )

        self.stage(captured_ns=str(T - 5), published_ns=str(T - 6))
        self.archive.publish("demo")
        self.fixture.publish([event()])
        self.stage(
            kind="withdrawn",
            value=None,
            snapshot_id="retraction",
            captured_ns=str(T + 1),
            published_ns=str(T),
        )
        self.archive.publish("demo")
        rows = self.fixture.read(T + 2)
        audit = []
        (actual,) = extract_macro_archive_records(rows, audit=audit)
        self.assertEqual(str(actual.value), "2.00")
        self.assertEqual(actual.revision_seq, 1)
        self.assertEqual(
            {item["kind"]: item["reason"] for item in audit},
            {
                "forecast": "unsupported_kind",
                "first": None,
                "withdrawn": "unsupported_kind",
            },
        )

    def test_unreviewed_late_unlicensed_and_changed_packets_are_rejected(self):
        for changes in (
            {"schema": "macro-candidates.v1"},
            {"reviewed": False},
            {"review_ref": ""},
            {"license": "other"},
            {"source": "unapproved"},
            {"kind": "first"},
            {"method": "model"},
            {"source_ref": "https://example.org/q?token=bad"},
            {"captured_ns": str(T)},
            {"published_ns": str(T)},
            {"details": {"category": "forecast_snapshot"}},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.stage(**changes)
        self.assertFalse(list(self.fixture.primary.iterdir()))

    def test_retroactive_survey_nowcast_moved_and_withdrawn_evidence_are_distinct(self):
        for i, kind in enumerate(
            ("retrospective", "survey", "nowcast", "schedule_moved", "withdrawn")
        ):
            extra = {}
            if kind == "schedule_moved":
                extra = {"previous_scheduled_ns": str(T + 5)}
            self.stage(
                snapshot_id=f"s{i}",
                kind=kind,
                captured_ns=str(T + i),
                details=extra,
                value=None if i >= 3 else "1.5",
            )
            self.archive.publish("demo")
        self.assertEqual(
            [r["kind"] for r in self.fixture.read(T + 4)],
            ["retrospective", "survey", "nowcast", "schedule_moved", "withdrawn"],
        )
        self.assertEqual(
            {r["kind"] for r in self.fixture.read(T + 4, latest=True)},
            {"retrospective", "survey", "nowcast", "withdrawn"},
        )
