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

from fertile_finance.core.macro_event import check_event
from fertile_finance.core.research_plan import encode
from fertile_finance.data_layer import macro_archive
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS, Mounted
from fertile_finance.data_layer.macro_archive import MacroArchive
from fertile_finance.domain.macro_events import evaluate_surprise

from test_macro_events import T, event, forecast, tape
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
