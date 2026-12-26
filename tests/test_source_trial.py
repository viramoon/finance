"""Reviewed synthetic snapshots imported and published through the real local archive."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from unittest.mock import patch

from fertile_finance.core.research_plan import digest, encode
from fertile_finance.data_layer import macro_archive
from fertile_finance.data_layer.macro_delivery import import_evidence
from fertile_finance.data_layer.macro_seed import document
from fertile_finance.data_layer.source_trial import report
from fertile_finance.runtime.source_trial import main
from test_macro_collection import Fixture, private_file
from test_macro_events import T, event

UNIT = "percent"
HOUR = 3600 * 10**9
NEXT = T + 30 * 24 * HOUR


class SourceTrial(Fixture):
    def setUp(self):
        super().setUp()
        self.enterContext(
            patch(
                "fertile_finance.data_layer.source_trial.time_ns",
                return_value=NEXT + 100,
            )
        )
        self.enterContext(
            patch(
                "fertile_finance.data_layer.macro_delivery.time_ns",
                return_value=NEXT + 100,
            )
        )
        self.review = {
            "schema": "source-trial.v1",
            "source": "example",
            "license": "synthetic",
            "reviewed": True,
            "expires_ns": str(2**63 - 1),
            "cutoff_ns": str(NEXT + 50),
            "terms_sha256": "a" * 64,
            "rights": {
                "local_storage": True,
                "non_display": True,
                "post_subscription": "delete",
            },
            "monthly_cost": "59.9900",
            "currency": "EUR",
            "monthly_hours": "2.75",
            "events": [
                {
                    "group": "core_pce",
                    "series": "PCEPILFE",
                    "measure": "mom",
                    "unit": UNIT,
                    "method": "survey_consensus",
                    "basis": {"basis": "seasonally_adjusted"},
                    "release_id": f"review-{i}",
                    "period": f"2029-{11 + i}",
                    "released_ns": str(t),
                    "scheduled_ns": str(t),
                    "evidence_sha256": digest(f"release {i}".encode()),
                }
                for i, t in enumerate([T, NEXT])
            ],
        }

    def stage_snapshot(self, index, captured, recorded, **updates):
        target = self.review["events"][index]
        packet = {
            **{
                k: target[k]
                for k in (
                    "series",
                    "measure",
                    "unit",
                    "period",
                    "release_id",
                    "method",
                    "scheduled_ns",
                )
            },
            "source": "example",
            "license": "synthetic",
            "schema": "macro-evidence.v1",
            "reviewed": True,
            "review_ref": "manual-ticket",
            "source_ref": "https://example.org/stable",
            "publisher": "Example",
            "snapshot_id": f"snapshot-{captured}",
            "evidence_sha256": digest(str(captured).encode()),
            "captured_ns": str(captured),
            "details": target["basis"],
            "kind": "forecast",
            "value": "1.20",
            **updates,
        }
        with patch.object(macro_archive, "time_ns", return_value=recorded):
            import_evidence(
                self.archive, "demo", private_file(self.root / "packet", packet)
            )
            self.review["checkpoint"] = self.archive.publish("demo")["checkpoint"]

    def result(self, **changes):
        return report(self.archive, "demo", encode(self.review | changes))

    def test_denominator_includes_missing_real_release_and_ingest_boundary(self):
        self.stage_snapshot(
            0,
            T - 5,
            T,
            published_ns=str(T - 7),
            details={
                "basis": "seasonally_adjusted",
                "sample_size": "32",
                "source_tz": "America/New_York",
                "snapshot_version": "v1",
            },
        )
        result = self.result()
        self.assertEqual(
            (
                result["sample_size"],
                result["captured_before_release"],
                result["recorded_before_release"],
            ),
            (2, 1, 0),
        )
        first, missing = result["events"]
        snap = first["history"][0]
        self.assertEqual(
            (
                snap["delivery_delay_ns"],
                snap["recording_delay_ns"],
                snap["capture_lead_ns"],
            ),
            ("2", "5", "5"),
        )
        self.assertEqual(
            (snap["sample_size"], snap["snapshot_version"], snap["source_tz"]),
            ("32", "v1", "America/New_York"),
        )
        self.assertFalse(missing["captured"]["covered"])
        self.assertFalse(result["rights"]["hosted"])
        self.assertFalse(result["rights"]["research_snapshot"])
        self.assertEqual(result["rights"]["post_subscription"], "delete")
        self.assertEqual(
            (result["monthly_cost"], result["monthly_hours"]), ("59.9900", "2.75")
        )
        self.assertNotIn(b"surprise", encode(result))
        self.assertNotIn(b"1.20", encode(result))

    def test_revisions_breaks_and_late_recorded_withdrawal(self):
        self.stage_snapshot(0, T - 9, T - 9)
        self.stage_snapshot(0, T - 7, T - 7, value="1.2")
        self.stage_snapshot(0, T - 4, T - 4, value="1.3")
        sealed = self.review["checkpoint"]
        self.stage_snapshot(0, T - 1, T + 1, kind="withdrawn", value=None)
        self.stage_snapshot(1, NEXT - 3, NEXT - 2, kind="estimate_missing", value=None)
        first, second = self.result()["events"]
        self.assertEqual(first["revisions"], 1)
        self.assertEqual(first["captured"]["reason"], "withdrawn")
        self.assertTrue(first["recorded"]["covered"])
        self.assertEqual(second["recorded"]["reason"], "estimate_missing")
        self.assertEqual(self.result(checkpoint=sealed)["captured_before_release"], 1)

    def test_schedule_updates_actual_early_release_and_changed_basis(self):
        self.stage_snapshot(0, T - 8, T - 7)
        self.stage_snapshot(
            0,
            T - 6,
            T - 6,
            kind="schedule_moved",
            value=None,
            scheduled_ns=str(T + 10),
            details={"previous_scheduled_ns": str(T)},
        )
        self.stage_snapshot(0, T - 4, T - 3)
        self.review["events"][1]["scheduled_ns"] = str(NEXT + 1)
        self.stage_snapshot(1, NEXT, NEXT)
        first, second = self.result()["events"]
        self.assertEqual(first["schedule_moves"], 1)
        self.assertEqual(first["captured"]["reason"], "stale_schedule")
        self.assertEqual(second["release_delay_ns"], "-1")
        self.assertFalse(second["captured"]["covered"])

    def test_evidence_revision_conflict_method_and_unit(self):
        self.stage_snapshot(0, T - 8, T - 7, unit="index", method="estimate")
        self.stage_snapshot(0, T - 6, T - 5, details={"basis": "different"})
        self.stage_snapshot(1, NEXT - 9, NEXT - 9)
        self.stage_snapshot(
            1,
            NEXT - 6,
            NEXT - 5,
            value="1.3",
            evidence_sha256=digest(str(NEXT - 9).encode()),
        )
        first, second = self.result()["events"]
        self.assertEqual(
            first["history"][0]["flags"], ["unit_mismatch", "method_mismatch"]
        )
        self.assertEqual(first["recorded"]["reason"], "basis_mismatch")
        self.assertEqual(second["captured"]["reason"], "evidence_conflict")

    def test_retroactive_conflict_is_invisible_to_pre_release_local_decision(self):
        self.stage_snapshot(
            0,
            T - 5,
            T - 4,
            details={"basis": "seasonally_adjusted", "snapshot_version": "v1"},
        )
        self.stage_snapshot(
            0,
            T - 8,
            T + 1,
            details={"basis": "seasonally_adjusted", "snapshot_version": "v1"},
            value="1.3",
        )
        first = self.result()["events"][0]
        self.assertEqual(first["captured"]["reason"], "evidence_conflict")
        self.assertTrue(first["recorded"]["covered"])

    def test_eps_identity_and_vendor_model_are_not_interchangeable(self):
        for event_row in self.review["events"]:
            event_row.update(
                group="eps",
                series="ACME",
                measure="EPS",
                unit="USD/share",
                method="analyst_consensus",
                basis={
                    "issuer": "Demo",
                    "issuer_id": "acme",
                    "fiscal_period": event_row["period"],
                    "currency": "USD",
                    "eps_basis": "GAAP",
                    "split_basis": "raw",
                },
            )
        self.stage_snapshot(
            0,
            T - 10,
            T - 8,
            details=self.review["events"][0]["basis"] | {"eps_basis": "adjusted"},
        )
        self.stage_snapshot(
            1, NEXT - 8, NEXT - 7, kind="nowcast", method="vendor_model"
        )
        self.stage_snapshot(1, NEXT + 1, NEXT + 1, kind="retrospective")
        result = self.result()
        self.assertEqual(result["by_group"]["eps"]["sample_size"], 2)
        self.assertEqual(result["captured_before_release"], 0)
        self.assertEqual(result["events"][0]["captured"]["reason"], "basis_mismatch")

    def test_reject_unaudited_repeated_cycles_and_unlicensed_uses(self):
        self.stage_snapshot(0, T - 1, T)
        for changes in (
            {"source": "other"},
            {"license": "other"},
            {"reviewed": False},
            {"monthly_cost": 59},
            {"events": self.review["events"][:1]},
            {"events": self.review["events"][:1] * 2},
            {"rights": {"local_storage": True}},
            {"rights": self.review["rights"] | {"hosted": "false"}},
            {"expires_ns": "1"},
            {"checkpoint": "0" * 64},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.result(**changes)
        with self.assertRaises(ValueError):
            self.stage_snapshot(
                1, NEXT - 1, NEXT, details={"source_tz": "Unknown/Timezone"}
            )
        self.fixture.grant["derive_non_display"] = False
        self.fixture.reset_config()
        self.archive = self.fixture.archive
        with self.assertRaises(ValueError):
            self.result()

    def test_unreviewed_actual_does_not_count_even_with_matching_event_id(self):
        target = self.review["events"][0]
        row = event(
            **{
                k: target[k]
                for k in ("series", "measure", "unit", "release_id", "period")
            }
        )
        with patch.object(macro_archive, "time_ns", return_value=T):
            self.review["checkpoint"] = self.fixture.publish([row])
        result = self.result()
        self.assertEqual(result["ignored_unreviewed"], 1)
        self.assertEqual(result["captured_before_release"], 0)

    def test_read_only_offline_reproducible_cli_then_tampered_checkpoint(self):
        self.stage_snapshot(0, T - 2, T - 1)
        review = private_file(self.root / "review", self.review)
        target = self.root / "report"
        args = [
            "--config",
            str(self.config),
            "--series",
            "demo",
            "--review",
            str(review),
            "--output",
            str(target),
        ]
        output = StringIO()

        def cache():
            return {p: p.stat().st_mtime_ns for p in self.archive.cache.rglob("*")}

        before = cache()
        with (
            patch.object(macro_archive, "replicas", side_effect=AssertionError),
            patch("socket.socket.connect", side_effect=AssertionError),
            redirect_stdout(output),
            redirect_stderr(output),
        ):
            self.assertEqual(main(args), 0)
            self.assertEqual(before, cache())
            self.assertEqual(document(target.read_bytes()), self.result())
            self.assertEqual(
                document(output.getvalue().encode())["report_sha256"],
                digest(target.read_bytes()),
            )
            self.assertEqual(main(args), 2)
            self.assertNotIn(str(self.root), output.getvalue())
            self.assertNotIn("PCEPILFE", output.getvalue())
        broken = next(self.archive.cache.rglob("head.json"))
        broken.write_bytes(b"tampered")
        with self.assertRaises(ValueError):
            self.result()
