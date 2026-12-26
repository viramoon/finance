"""Feed actual authorized dual-replica archive rows through the dataset bridge."""

from decimal import Decimal
from unittest import TestCase
from unittest.mock import patch

from fertile_finance.core.research_dataset import (
    DatasetContractError,
    resolve_pit_macro_events,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    extract_macro_archive_records,
)
from fertile_finance.data_layer import macro_archive

import test_macro_archive
from test_macro_events import T, event, forecast


class MacroArchiveProjection(TestCase):
    def setUp(self):
        fixture = test_macro_archive.MacroHistory()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.archive = fixture

    def test_multiple_periods_and_revisions_in_real_archive(self):
        with patch.object(macro_archive, "time_ns", return_value=T + 8):
            self.archive.publish([event(), event(period="2030-01")])
        with patch.object(macro_archive, "time_ns", return_value=T + 14):
            self.archive.publish(
                [
                    event("revision", T + 5, "2.123456789012345", release_id="new"),
                    event("revision", T + 6, "3", release_id="newer"),
                ]
            )
        stream = self.archive.read(T + 15)
        records = extract_macro_archive_records(reversed(stream))
        self.assertEqual(len(records), 4)
        self.assertEqual(len({r.event_id for r in records}), 4)
        self.assertEqual(
            [r.revision_seq for r in records if r.period == "2030-02"], [1, 2, 3]
        )
        self.assertEqual(records, extract_macro_archive_records(stream + stream))
        public = resolve_pit_macro_events(records, cutoff_ns=T + 5)
        self.assertEqual(
            [r.value for r in public], [Decimal("2"), Decimal("2.123456789012345")]
        )
        self.assertEqual(public[1].release_ts_ns, T + 5)
        self.assertEqual(public[1].first_available_ts_ns, T + 5)
        self.assertEqual(public[1].recorded_ts_ns, T + 14)
        self.assertFalse(
            resolve_pit_macro_events(records, cutoff_ns=T + 5, clock="recorded")
        )
        self.assertEqual(
            [
                r.value
                for r in resolve_pit_macro_events(
                    records, cutoff_ns=T + 12, clock="recorded"
                )
            ],
            [Decimal("2"), Decimal("2")],
        )

    def test_captured_revision_preserves_distinct_release_capture_and_recording(self):
        row = event(
            "revision",
            T + 4,
            "3",
            evidence="captured",
            details={"published_ns": str(T), "captured_ns": str(T + 4)},
        )
        with patch.object(macro_archive, "time_ns", return_value=T + 8):
            self.archive.publish([row])
        notes = []
        (record,) = extract_macro_archive_records(
            self.archive.read(T + 10), audit=notes
        )
        self.assertEqual(
            (record.release_ts_ns, record.first_available_ts_ns, record.recorded_ts_ns),
            (T, T + 4, T + 8),
        )
        self.assertEqual(notes[0]["event_id"], record.event_id)
        self.assertEqual(notes[0]["release_id"], row["release_id"])
        self.assertIsNone(notes[0]["reason"])

    def test_limits_are_reported_with_original_evidence(self):
        from fertile_finance.core.macro_event import eastern_next_day

        self.archive.publish(
            [
                forecast(),
                event(value=">2"),
                event(
                    "archive_baseline",
                    eastern_next_day("2024-03-10"),
                    evidence="date_only",
                    details={"vintage_date": "2024-03-10"},
                ),
            ]
        )
        rows = self.archive.read()
        with self.assertRaises(DatasetContractError):
            extract_macro_archive_records(rows)
        notes = []
        self.assertEqual(extract_macro_archive_records(rows, audit=notes), [])
        self.assertEqual(
            {note["reason"] for note in notes},
            {"unsupported_kind", "non_point_value", "unknown_release_time"},
        )
        self.assertEqual(
            {note["row_sha256"] for note in notes}, {r["row_sha256"] for r in rows}
        )
        self.assertEqual(self.archive.read(), rows)
