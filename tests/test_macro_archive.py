"""Offline replicas, permission boundaries and fault recovery for macro history."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from zipfile import ZipFile

from fertile_finance.core.macro_event import check_event
from fertile_finance.core.research_plan import encode
from fertile_finance.data_layer import macro_archive
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS, Mounted
from fertile_finance.data_layer.macro_archive import MacroArchive
from fertile_finance.domain.macro_events import evaluate_surprise

from test_macro_events import T, evaluate, event, filing, forecast, news, tape
from test_macro_seed import seed


class MacroHistory(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.config = self.root / "macro.json"
        self.package = self.root / "seed.zip"
        self.primary = self.root / "primary"
        self.backup = self.root / "backup"
        for volume in (self.primary, self.backup):
            volume.mkdir(mode=0o700)
        self.grant = {
            "source": "example",
            "license": "synthetic",
            "version": "example-v1",
            "expires_ns": str(2**63 - 1),
            **dict.fromkeys(HISTORY_RIGHTS, True),
        }
        self.settings = {
            "schema": "macro-config.v1",
            "cache": str(self.root / "cache"),
            "max_bytes": 32 * 1024**2,
            "catalog_key": "a" * 64,
            "storage": {"primary": str(self.primary), "backup": str(self.backup)},
            "series": {"demo": self.grant},
        }
        self.reset_config()

    def reset_config(self):
        self.config.write_bytes(encode(self.settings))
        self.config.chmod(0o600)
        self.archive = MacroArchive(self.config)

    def stage(self, rows):
        return self.archive.import_seed("demo", seed(self.package, rows))

    def publish(self, rows):
        self.stage(rows)
        return self.archive.publish("demo")["checkpoint"]

    def read(self, cutoff=T, visibility="public", **filters):
        return list(
            self.archive.read(
                "example", cutoff_ns=str(cutoff), visibility=visibility, **filters
            )
        )

    def test_staging_and_exact_cutoffs(self):
        with patch.object(macro_archive, "time_ns", return_value=T + 5):
            self.assertEqual(self.stage([event(), forecast(), event()])["rows"], 2)
            self.assertFalse(list(self.primary.iterdir()))
            self.assertFalse(self.stage([event(), forecast(), event()])["changed"])
            with self.assertRaises(ValueError):
                self.read()
            key = self.archive.publish("demo")["checkpoint"]
        self.assertEqual(self.archive.verify("example")["replicas"], 2)
        self.assertEqual([r["kind"] for r in self.read(T - 1)], ["forecast"])
        self.assertEqual([r["kind"] for r in self.read(T)], ["forecast", "first"])
        self.assertEqual(self.read(T + 4, "recorded"), [])
        original = self.read(T + 5, "recorded")
        for row in original:
            check_event(row, annotated=True)
            self.assertEqual(row["recorded_ns"], str(T + 5))
            self.assertEqual(row["license"], "synthetic")
            self.assertEqual(row["source_version"], "example-v1")
            self.assertEqual(row["batch"], key)
        with patch.object(macro_archive, "time_ns", return_value=T + 8):
            self.assertEqual(self.stage([forecast(), event()])["status"], "unchanged")
            self.assertFalse(self.archive.publish("demo")["changed"])
        self.assertEqual(self.read(T + 5, "recorded"), original)
        with self.assertRaises(ValueError):
            self.read(visibility="implied")
        with self.assertRaises(ValueError):
            self.read(checkpoint="0" * 64)
        with self.assertRaises(ValueError):
            self.read(latest=True, release_id="test")

    def test_revisions_omission_and_late_backfill(self):
        with patch.object(macro_archive, "time_ns", return_value=T + 10):
            first = self.publish([event(), event(period="2030-03")])
        self.grant["version"] = "example-v2"
        self.reset_config()
        with patch.object(macro_archive, "time_ns", return_value=T + 12):
            second = self.publish(
                [
                    event("resumed", T + 4, "3"),
                    event("omitted", T + 3, None),
                    event(),
                    event("display_change", T + 2, "4"),
                    event("inputs_only", T + 1, "2.00"),
                ]
            )
        self.assertNotEqual(first, second)
        self.assertEqual(len(self.read(release_id="report-1")), 2)
        for delta, kind, value in (
            (0, "first", "2.00"),
            (1, "inputs_only", "2.00"),
            (2, "display_change", "4"),
            (3, "omitted", None),
            (4, "resumed", "3"),
        ):
            (row,) = self.read(T + delta, period="2030-02", latest=True)
            self.assertEqual((row["kind"], row["value"]), (kind, value))
        (prior,) = self.read(T + 11, "recorded", period="2030-02", latest=True)
        self.assertEqual(prior["batch"], first)
        self.assertEqual(prior["recorded_ns"], str(T + 10))
        self.assertEqual(prior["source_version"], "example-v1")
        (visible,) = self.read(T + 12, "recorded", period="2030-02", latest=True)
        self.assertEqual(visible["batch"], second)
        self.assertEqual(visible["source_version"], "example-v2")
        self.assertEqual(len(self.read(T + 20, checkpoint=first)), 2)
        with self.assertRaisesRegex(ValueError, "rollback"):
            self.archive.restore("demo", checkpoint=first)
        self.assertEqual(self.archive.verify("demo")["checkpoint"], second)

    def test_damage_or_conflict_leaves_previous_version(self):
        key = self.publish([event()])
        old = self.read()
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.stage([event("revision", T, "8")])
        with self.assertRaises(ValueError):
            self.stage([event(measure="other", value="bad")])
        self.assertEqual(self.read(), old)
        self.assertEqual(self.archive.verify("demo")["checkpoint"], key)
        with self.assertRaises(ValueError):
            self.archive.import_seed("demo", self.package, archive_sha256="b" * 64)
        self.assertEqual(self.read(), old)

    def test_rebuild_from_backup_and_never_trust_damaged_bytes(self):
        with patch("fertile_finance.data_layer.macro_partitions.ROW_LIMIT", 1):
            self.publish([event(), forecast()])
            key = self.publish([event(), event("revision", T + 1, "3")])
        before = self.read(T + 3)
        part = next(self.primary.rglob("*.parquet"))
        part.write_bytes(b"broken")
        with self.assertRaises(ValueError):
            self.archive.verify("demo")
        self.settings["cache"] = str(self.root / "restored")
        self.reset_config()
        with self.assertRaises(ValueError):
            self.archive.restore("demo", checkpoint="0" * 64)
        self.archive.restore("example", checkpoint=key)
        self.assertEqual(self.read(T + 3), before)
        local = next((self.root / "restored").rglob(key + ".sqlite"))
        local.write_bytes(b"tampered")
        with self.assertRaisesRegex(ValueError, "index damaged"):
            self.read()
        self.archive.restore("demo", checkpoint=key)
        self.assertEqual(self.read(T + 3), before)
        (self.backup / part.relative_to(self.primary)).write_bytes(b"also broken")
        with self.assertRaises(ValueError):
            self.archive.restore("demo", checkpoint=key)
        self.assertEqual(self.read(T + 3), before)

    def test_unconfirmed_upload_and_interrupted_pointer_switch(self):
        initial = self.publish([event()])
        batch = [event("revision", T + 1, "5")]
        self.stage(batch)
        put = Mounted.put

        def missing_ack(store, name, path):
            put(store, name, path)
            if store.root == self.backup and name.endswith(".parquet"):
                raise OSError("lost response")

        with patch.object(Mounted, "put", missing_ack), self.assertRaises(OSError):
            self.archive.publish("demo")
        self.assertEqual(self.archive.verify("demo")["checkpoint"], initial)
        self.assertEqual(len(self.read(T + 1)), 1)
        self.assertFalse(self.stage(batch)["changed"])
        write = macro_archive._commit

        def lost_power(path, content):
            if path.name == "head.json":
                raise OSError("interrupted pointer switch")
            write(path, content)

        with (
            patch.object(macro_archive, "_commit", lost_power),
            self.assertRaises(OSError),
        ):
            self.archive.publish("demo")
        self.assertEqual(len(self.read(T + 1)), 1)
        result = MacroArchive(self.config).publish("demo")
        self.assertEqual(
            self.archive.verify("example")["checkpoint"], result["checkpoint"]
        )
        self.assertEqual(len(self.read(T + 1)), 2)

    def test_permission_revision_and_clock(self):
        for flag in HISTORY_RIGHTS | {"expires_ns"}:
            previous = self.grant[flag]
            self.grant[flag] = "0" if flag == "expires_ns" else False
            self.reset_config()
            with self.assertRaises(ValueError):
                self.stage([event()])
            self.grant[flag] = previous
        self.reset_config()
        with patch.object(macro_archive, "time_ns", return_value=T + 2):
            self.publish([event(), forecast()])
        with (
            patch.object(macro_archive, "time_ns", return_value=T + 1),
            self.assertRaisesRegex(ValueError, "clock"),
        ):
            self.stage([event("revision", T + 1, "7")])
        with self.assertRaises(ValueError):
            MacroArchive(self.config, self.root / "another")
        with self.assertRaises(ValueError):
            self.archive.verify("other")
        stream = self.archive.read("demo", cutoff_ns=str(T), visibility="public")
        next(stream)
        self.grant["record_local"] = False
        self.reset_config()
        with self.assertRaisesRegex(ValueError, "changed"):
            next(stream)
        with self.assertRaises(ValueError):
            self.read()

    def test_mount_change_or_stale_state_cannot_fork(self):
        key = self.publish([event()])
        original = self.primary.with_name("original")
        self.primary.rename(original)
        self.primary.mkdir(mode=0o700)
        with self.assertRaises(OSError):
            self.archive.verify("demo")
        self.primary.rmdir()
        original.rename(self.primary)
        self.settings["cache"] = str(self.root / "empty")
        self.reset_config()
        self.stage([event("revision", T + 1, "7")])
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.archive.publish("demo")
        self.settings["cache"] = str(self.root / "cache")
        self.reset_config()
        self.assertEqual(self.archive.verify("demo")["checkpoint"], key)

    def test_concurrent_publication_deduplicates_retries(self):
        self.stage([event(), forecast()])
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(lambda _: MacroArchive(self.config).publish("demo"), range(2))
            )
        self.assertEqual({item["changed"] for item in results}, {True, False})
        self.assertEqual(len({item["checkpoint"] for item in results}), 1)
        self.assertEqual(len(self.read()), 2)

    def test_news_rights_and_withdrawal(self):
        details = {
            "category": "news",
            "event_id": "policy",
            "published_ns": str(T),
            "captured_ns": str(T + 1),
            "source_tz": "UTC",
            "source_ref": "example",
            "symbols": "*",
            "revision": "1",
        }
        news = event("news", value=None, details=details | {"body": "synthetic"})
        with self.assertRaisesRegex(ValueError, "bodies"):
            self.stage([news])
        self.grant["retain_news_text"] = True
        self.reset_config()
        self.publish(
            [
                news,
                event(
                    "withdrawn",
                    T + 2,
                    None,
                    details=details
                    | {
                        "published_ns": str(T + 2),
                        "captured_ns": str(T + 3),
                        "revision": "2",
                    },
                ),
            ]
        )
        (latest,) = self.read(T + 2, latest=True)
        self.assertEqual(latest["kind"], "withdrawn")
        self.assertNotIn("body", latest["details"])
        self.grant["retain_news_text"] = False
        self.reset_config()
        with self.assertRaisesRegex(ValueError, "news body"):
            self.read()

    def test_event_report_reproducible_after_new_vintage(self):
        original = self.publish([forecast(), event()])

        def report():
            return evaluate_surprise(
                self.read(T + 4, checkpoint=original),
                tape(),
                cutoff_ns=str(T + 4),
                visibility="public",
                latency_ns="0",
                window_ns="2",
                cost_bps="10",
            )

        result = report()
        self.publish([event("revision", T + 2, "999")])
        self.assertEqual(report(), result)
        self.assertEqual(result["return_net"], "0.099")

    def test_cli_private_output_and_checkpoint_not_transport(self):
        exe = Path(__file__).resolve().parents[1] / "scripts" / "finance-macro"
        seed(self.package, [forecast(), event()])

        def invoke(*args, expected=0):
            run = subprocess.run(
                [
                    exe,
                    "--config",
                    self.config,
                    "--series",
                    "example",
                    "--data-root",
                    self.root / "cache",
                    *args,
                ],
                capture_output=True,
                text=True,
                env={"FINANCE_PYTHON": sys.executable, "PATH": os.environ["PATH"]},
                check=False,
                timeout=60,
            )
            self.assertEqual(run.returncode, expected, run.stderr)
            for token in (
                "example",
                str(self.root),
                "row_sha256",
                "release_id",
                "catalog_key",
            ):
                self.assertNotIn(token, run.stdout + run.stderr)
            return json.loads(run.stdout) if not expected else {}

        audit = self.root / "audit.json"
        invoke("audit-seed", "--archive", self.package, "--output", audit)
        transport = json.loads(audit.read_bytes())["archive_sha256"]
        invoke("import-seed", "--archive", self.package, "--archive-sha256", transport)
        receipt = self.root / "published.json"
        invoke("publish", "--output", receipt)
        key = json.loads(receipt.read_bytes())["checkpoint"]
        self.assertNotEqual(key, transport)
        invoke("verify", "--sha256", transport, expected=1)
        invoke("verify", "--sha256", key)
        query = [
            "--cutoff-ns",
            str(T + 4),
            "--visibility",
            "public",
            "--checkpoint",
            key,
        ]
        out = self.root / "private.ndjson"
        invoke("read", *query, "--output", out)
        self.assertEqual(out.stat().st_mode & 0o777, 0o600)
        self.assertEqual(len(out.read_bytes().splitlines()), 2)
        invoke("read", *query, "--output", out, expected=1)
        marks = self.root / "tape.ndjson"
        marks.write_bytes(b"".join(encode(item) + b"\n" for item in tape()))
        marks.chmod(0o600)
        report = self.root / "report.json"
        invoke(
            "evaluate",
            *query,
            "--event-series",
            "policy",
            "--measure",
            "change",
            "--period",
            "2030-02",
            "--latency-ns",
            "0",
            "--window-ns",
            "2",
            "--cost-bps",
            "10",
            "--marks",
            marks,
            "--output",
            report,
        )
        self.assertEqual(json.loads(report.read_bytes())["return_net"], "0.099")
        invoke("restore", "--checkpoint", key)
        invoke("read", "--visibility", "example", expected=2)

    def pending(self):
        return next(Path(self.settings["cache"]).glob("macro-v1/*/pending"))

    def test_recorded_window_survives_backfill_across_checkpoints(self):
        with patch.object(macro_archive, "time_ns", return_value=T - 3):
            self.publish([forecast(T - 3)])
        with patch.object(macro_archive, "time_ns", return_value=T):
            key = self.publish([event()])
        with patch.object(macro_archive, "time_ns", return_value=T + 1):
            self.publish([forecast(T - 2) | {"value": "0.25"}])
        before = evaluate(
            self.read(T + 4, "recorded", checkpoint=key), visibility="recorded"
        )
        self.assertEqual(before["surprise"], "0.50")
        self.assertEqual(
            evaluate(self.read(T + 4, "recorded"), visibility="recorded"), before
        )
        self.assertEqual(evaluate(self.read(T + 4))["surprise"], "1.75")
        with patch.object(macro_archive, "time_ns", return_value=T + 2):
            self.publish([event("schedule_moved", T - 1, None)])
        self.assertEqual(
            evaluate(self.read(T + 4, "recorded"), visibility="recorded"), before
        )
        self.assertEqual(evaluate(self.read(T + 4))["status"], "pending")

    def test_news_withdrawal_moves_target_without_interrupting_forecast(self):
        rows = [forecast(T - 3), event(), news()]
        with patch.object(macro_archive, "time_ns", return_value=T - 2):
            original = self.publish(rows)
        with (
            patch.object(macro_archive, "time_ns", return_value=T),
            self.assertRaisesRegex(ValueError, "ambiguous"),
        ):
            self.stage([news(period="2030-03")])
        with patch.object(macro_archive, "time_ns", return_value=T + 1):
            self.publish([news("withdrawn", T - 1, version="2", period="2030-03")])
        self.assertEqual(
            [e["kind"] for e in self.read(latest=True)],
            ["forecast", "withdrawn", "first"],
        )
        self.assertEqual(
            [e["kind"] for e in self.read(latest=True, period="2030-02")],
            ["forecast", "first"],
        )
        self.assertEqual(
            [e["kind"] for e in self.read(visibility="recorded", latest=True)],
            ["forecast", "news", "first"],
        )
        self.assertEqual(self.read(latest=True, checkpoint=original)[1]["kind"], "news")
        self.assertEqual(evaluate(self.read(T + 4))["surprise"], "0.50")
        self.assertEqual(evaluate(self.read(T + 4, latest=True))["surprise"], "0.50")

    def test_quarantined_fiscal_period_round_trips_only_as_source_bytes(self):
        import pyarrow.parquet as pq

        future = filing(period_end="2030-01-02")
        with self.assertRaisesRegex(ValueError, "no_eligible_events"):
            self.stage([future])
        rows = [filing(), future, filing()]
        stage = self.stage(rows)
        part = next(self.pending().glob("*.parquet"))
        stored = pq.read_table(part).to_pydict()
        self.assertEqual(stored["frame"], [encode(row) + b"\n" for row in rows])
        self.assertEqual(stored["quarantined"], [False, True, False])
        result = self.archive.publish("demo")
        verified = self.archive.verify("demo")
        before = self.read()
        self.assertEqual(len(before), 1)
        self.assertEqual(before[0]["details"]["period_end"], "2029-12-31")
        self.settings["cache"] = str(self.root / "recovered")
        self.reset_config()
        restored = self.archive.restore("demo", checkpoint=result["checkpoint"])
        self.assertEqual(self.read(), before)
        for summary in (stage, result, verified, restored):
            self.assertEqual(
                tuple(
                    summary[k]
                    for k in ("transport_rows", "eligible", "quarantined", "rows")
                ),
                (3, 2, 1, 1),
            )

    def test_grant_and_entire_parent_chain_checked_before_writing(self):
        self.grant["retain_news_text"] = True
        self.reset_config()
        first = self.publish([news(extra={"body": "synthetic"})])
        first_part = next(self.primary.rglob("*.parquet"))
        last = self.publish([event()])
        self.stage([event("revision", T + 1, "9")])
        root = self.pending().parent
        active = (root / "head.json").read_bytes()
        with patch.object(
            Mounted, "put", side_effect=AssertionError("unexpected upload")
        ):
            self.grant["retain_news_text"] = False
            self.reset_config()
            with self.assertRaisesRegex(ValueError, "news body"):
                self.archive.publish("demo")
            self.grant["retain_news_text"] = True
            self.reset_config()
            for path in (
                first_part,
                self.backup / first_part.relative_to(self.primary),
            ):
                raw = path.read_bytes()
                path.write_bytes(b"damaged old object")
                with self.assertRaisesRegex(ValueError, "replica verification"):
                    self.archive.publish("demo")
                self.assertEqual((root / "head.json").read_bytes(), active)
                path.write_bytes(raw)
            for path in (root / (first + ".json"), root / (last + ".sqlite")):
                path.write_bytes(b"damaged local predecessor")
                with self.assertRaises(ValueError):
                    self.archive.publish("demo")
                self.assertEqual((root / "head.json").read_bytes(), active)
                with self.assertRaisesRegex(ValueError, "current head"):
                    self.archive.restore("demo", checkpoint=first)
                self.archive.restore("demo", checkpoint=last)
                self.assertEqual(len(self.read(T + 1)), 2)
        self.assertTrue(self.archive.publish("demo")["changed"])
        self.assertEqual(len(self.read(T + 1)), 3)

    def test_parent_loss_during_upload_does_not_switch_the_pointer(self):
        self.publish([event()])
        part = next(self.primary.rglob("*.parquet"))
        original = part.read_bytes()
        self.stage([event("revision", T + 1, "7")])
        prior = self.read(T + 1)
        put = Mounted.put

        def damage(store, name, path):
            put(store, name, path)
            if name.endswith(".parquet"):
                part.write_bytes(b"lost parent")

        with (
            patch.object(Mounted, "put", damage),
            self.assertRaisesRegex(ValueError, "replica verification"),
        ):
            self.archive.publish("demo")
        self.assertEqual(self.read(T + 1), prior)
        part.write_bytes(original)
        self.assertTrue(self.archive.publish("demo")["changed"])

    def test_same_seed_repairs_local_objects_without_retimestamping(self):
        rows = [event(), forecast()]
        with patch.object(macro_archive, "time_ns", return_value=T):
            self.stage(rows)
        folder = self.pending()
        batch = (folder / "batch.json").read_bytes()
        for target in (
            next(folder.glob("*.parquet")),
            folder / "projection.sqlite",
            folder / "stage.json",
            folder / "batch.json",
        ):
            with self.subTest(target=target.name):
                target.write_bytes(b"broken")
                with self.assertRaises(ValueError):
                    self.archive.publish("demo")
                self.assertFalse(list(self.primary.iterdir()))
                with self.assertRaisesRegex(ValueError, "finish"):
                    self.stage([event(value="8")])
                self.assertEqual(target.read_bytes(), b"broken")
                with patch.object(macro_archive, "time_ns", return_value=T + 99):
                    repaired = self.stage(rows)
                    self.assertFalse(repaired["changed"])
                    self.assertTrue(repaired["repaired"])
                    self.assertFalse(self.stage(rows)["repaired"])
                self.assertNotEqual(target.read_bytes(), b"broken")
                self.assertEqual((folder / "batch.json").read_bytes(), batch)
        self.archive.publish("demo")
        self.assertEqual(
            [e["recorded_ns"] for e in self.read(T, "recorded")], [str(T)] * 2
        )

    def test_no_new_admission_when_both_commitments_are_unreadable(self):
        self.publish([event()])
        rows = [event("revision", T + 1, "3")]
        self.stage(rows)
        for name in ("stage.json", "batch.json"):
            (self.pending() / name).write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "isolate"):
            self.stage(rows)
        with self.assertRaisesRegex(ValueError, "isolate"):
            self.archive.publish("demo")
        self.assertEqual(len(self.read(T + 1)), 1)

    def test_retry_after_receipts_and_interruption_on_either_side_of_head(self):
        with patch.object(macro_archive, "time_ns", return_value=T):
            self.publish([event()])
        rows = [event("revision", T + 1, "7")]
        with patch.object(macro_archive, "time_ns", return_value=T + 1):
            self.stage(rows)
        pending = self.pending()
        checkpoint = json.loads(
            (pending / "stage.json").read_bytes().split(b"\n", 1)[1]
        )["checkpoint"]
        write = macro_archive._commit

        def interrupt(path, content):
            if path.name == "head.json":
                raise OSError("before switch")
            write(path, content)

        with (
            patch.object(macro_archive, "_commit", interrupt),
            self.assertRaisesRegex(OSError, "before switch"),
        ):
            self.archive.publish("demo")
        self.assertFalse((pending / "projection.sqlite").exists())
        self.assertEqual(len(self.read(T + 1)), 1)
        self.assertFalse(self.stage(rows)["changed"])
        (pending.parent / (checkpoint + ".sqlite")).write_bytes(b"broken")
        self.assertFalse(self.stage(rows)["changed"])
        with (
            patch.object(
                macro_archive._Archive, "cleanup", side_effect=OSError("after switch")
            ),
            self.assertRaisesRegex(OSError, "after switch"),
        ):
            self.archive.publish("demo")
        self.assertEqual(self.read(T + 1, "recorded")[1]["recorded_ns"], str(T + 1))
        next(pending.glob("*.parquet")).write_bytes(b"lost after commit")
        self.assertEqual(self.stage(rows)["status"], "unchanged")
        result = self.archive.publish("demo")
        self.assertFalse(result["changed"])
        self.assertEqual(result["checkpoint"], checkpoint)
        self.assertFalse(pending.exists())
        self.assertEqual(self.archive.verify("demo")["rows"], 2)

    def test_budget_includes_both_signed_records_and_rechecks_before_publish(self):
        rows = [event(ts=T + i, details={"info": "x" * 900}) for i in range(800)]
        self.stage(rows)
        pending = self.pending()
        partial = sum(
            p.stat().st_size for p in pending.iterdir() if p.suffix != ".json"
        )
        self.assertGreater(partial, 1024**2)
        self.settings["max_bytes"] = partial
        self.reset_config()
        with self.assertRaisesRegex(ValueError, "budget"):
            self.archive.publish("demo")
        self.assertFalse(list(self.primary.iterdir()))
        self.settings["cache"] = str(self.root / "tight")
        self.reset_config()
        with self.assertRaisesRegex(ValueError, "budget"):
            self.stage(rows)
        self.assertFalse(list((self.root / "tight").rglob("pending")))

    def test_configured_audit_resolves_alias_without_creating_cache_or_loading_arrow(
        self,
    ):
        seed(self.package, [event(), filing(period_end="2030-01-02")])

        def audit(*args, expected=0):
            script = "import sys;sys.path.insert(0,sys.argv.pop(1));from fertile_finance.runtime.macro import main;raise SystemExit(main())"
            run = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-S",
                    "-B",
                    "-c",
                    script,
                    Path(__file__).parents[1] / "python",
                    *args,
                    "audit-seed",
                    "--archive",
                    self.package,
                ],
                text=True,
                capture_output=True,
                check=False,
                timeout=30,
            )
            self.assertEqual(run.returncode, expected, run.stderr)
            self.assertNotIn(str(self.root), run.stdout + run.stderr)
            return run.stdout

        baseline = audit("--series", "example")
        self.assertEqual(json.loads(baseline)["status"], "checked_with_quarantine")
        self.assertEqual(json.loads(baseline)["quarantined"], 1)
        self.assertEqual(audit("--config", self.config, "--series", "demo"), baseline)
        self.assertEqual(
            audit("--config", self.config, "--series", "example"), baseline
        )
        audit("--series", "demo", expected=1)
        audit("--config", self.config, expected=1)
        audit("--data-root", self.root / "cache", expected=1)
        self.grant["record_local"] = False
        self.reset_config()
        audit("--config", self.config, "--series", "demo", expected=1)
        self.assertFalse((self.root / "cache").exists())

    def test_clipped_compressed_stream_and_metadata_only_report_safe_location(self):
        for name, message in (
            ("streams/example.jsonl", "compressed_stream member=1 line=1"),
            ("manifest.json", "compressed_metadata member=0 line=0"),
        ):
            seed(self.package, [forecast(), event()])
            with ZipFile(self.package) as archive:
                info = archive.getinfo(name)
                start = (
                    info.header_offset
                    + 30
                    + len(info.filename.encode())
                    + len(info.extra)
                )
            raw = bytearray(self.package.read_bytes())
            raw[start : start + 12] = b"\xff" * 12
            self.package.write_bytes(raw)
            exe = Path(__file__).parents[1] / "scripts" / "finance-macro"
            result = subprocess.run(
                [exe, "audit-seed", "--archive", self.package],
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
                env={"FINANCE_PYTHON": sys.executable, "PATH": os.environ["PATH"]},
            )
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr, "finance-macro: " + message + "\n")
            self.assertFalse(result.stdout)
