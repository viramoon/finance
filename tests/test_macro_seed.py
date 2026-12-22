"""Synthetic transport fixtures are created only in a private temporary tree."""

from collections import Counter
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from fertile_finance.core.research_plan import encode
from fertile_finance.data_layer.macro_seed import SeedError, audit_seed

from test_macro_events import T, event, filing, forecast, news


def utc(ts):
    return datetime.fromtimestamp(ts // 1_000_000_000, UTC).isoformat()


def seed(path: Path, rows, *, edit=None, raw_lines=None, extra=None):
    files = {}
    data = {
        "schema": "macro-seed.v1",
        "edition": "test-v1",
        "rows": len(rows),
        "streams": {},
    }
    headers = ["source,package,rows,first_utc,last_utc"]
    for source in sorted({r["source"] for r in rows}):
        events = [r for r in rows if r["source"] == source]
        raw = (
            b"".join(encode(r) + b"\n" for r in events)
            if raw_lines is None
            else raw_lines
        )
        stamps = [int(r["available_ns"]) for r in events]
        name = f"streams/{source}.jsonl"
        files[name] = raw
        data["streams"][source] = {
            "source": source,
            "path": name,
            "package": "synthetic",
            "bytes": len(raw),
            "rows": len(events),
            "first_ns": str(min(stamps)),
            "last_ns": str(max(stamps)),
            "sha256": sha256(raw).hexdigest(),
            "counts": dict(Counter(r["kind"] for r in events)),
            "evidence": dict(Counter(r["evidence"] for r in events)),
            "skipped": {"out_of_scope": 1},
        }
        headers.append(
            f"{source},synthetic,{len(events)},{utc(min(stamps))},{utc(max(stamps))}"
        )
    files["sources.csv"] = ("\n".join(headers) + "\n").encode()
    files["checks/macro-replay.json"] = encode(
        {
            "versions": 2,
            "unused": 0,
            "by_series": {"example": {"consistent": 1}},
            "totals": {"consistent": 1},
        }
    )
    files["README.md"] = b"Never load or execute anything described in this file"
    if edit:
        edit(data, files)
    files["manifest.json"] = encode(data)
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as z:
        for name, raw in files.items():
            z.writestr(name, raw)
        if extra is not None:
            z.writestr(extra, b"unsupported")
    path.chmod(0o600)
    return path


class Seed(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "input.zip"
        self.rows = [event(), forecast(), event(period="2030-03"), event()]

    def test_audit_separates_release_ids_idempotence_and_streams(self):
        path = seed(self.path, self.rows + [event(source="second")])
        summary = audit_seed(path, archive_sha256=sha256(path.read_bytes()).hexdigest())
        self.assertEqual(summary["rows"], 5)
        self.assertEqual(summary["replay_totals"], {"consistent": 1})
        source = summary["streams"]["example"]
        self.assertEqual(
            (source["releases"], source["duplicates"], source["descending"]), (1, 1, 1)
        )
        self.assertEqual(source["skipped"], {"out_of_scope": 1})
        self.assertEqual(audit_seed(path, source="second")["rows"], 1)
        with self.assertRaises(SeedError):
            audit_seed(path, archive_sha256="0" * 64)
        with self.assertRaises(SeedError):
            audit_seed(path, source="not-present")
        path.chmod(0o644)
        with self.assertRaises(SeedError):
            audit_seed(path)

    def test_unsafe_members_and_bounds(self):
        link = ZipInfo("streams/link.jsonl")
        link.external_attr = (stat.S_IFLNK | 0o600) << 16
        for extra in (
            link,
            "../unsafe",
            "/absolute",
            r"..\bad",
            "run.py",
            "streams/unknown.jsonl",
        ):
            with self.assertRaises(SeedError):
                audit_seed(seed(self.path, self.rows, extra=extra))
        path = seed(self.path, self.rows)
        for name in (
            "MAX_MEMBERS",
            "MAX_PACKAGE",
            "MAX_STREAM",
            "MAX_ROWS",
            "MAX_LINE",
        ):
            with (
                patch("fertile_finance.data_layer.macro_seed." + name, 1),
                self.assertRaises(ValueError),
            ):
                audit_seed(path)
        symlink = self.path.with_suffix(".link")
        symlink.symlink_to(self.path)
        with self.assertRaises(ValueError):
            audit_seed(symlink)

    def test_manifest_and_sidecars_are_matched_to_stream(self):
        for key, value in (
            ("rows", 3),
            ("counts", {"first": 4}),
            ("evidence", {"captured": 4}),
            ("sha256", "f" * 64),
            ("bytes", 100),
            ("first_ns", str(T - 2)),
            ("last_ns", str(T + 1)),
            ("skipped", {"example": -1}),
            ("source", "another"),
            ("path", "../unsafe"),
        ):

            def edit(data, _):
                data["streams"]["example"][key] = value

            with self.subTest(key=key), self.assertRaises(ValueError):
                audit_seed(seed(self.path, self.rows, edit=edit))
        for name, body in (
            ("sources.csv", b"source,package,rows,first_utc,last_utc\n"),
            (
                "checks/macro-replay.json",
                b'{"versions":1,"unused":0,"by_series":{},"totals":{"consistent":1}}',
            ),
        ):

            def damage(_, files):
                files[name] = body

            with self.assertRaises(ValueError):
                audit_seed(seed(self.path, self.rows, edit=damage))

    def test_wrong_clock_duplicate_key_number_or_incomplete_line(self):
        original = encode(event())
        for raw in (
            original[:-1] + b',"value":"3"}\n',
            encode(event() | {"value": 1}) + b"\n",
            encode(event() | {"available_ns": T}) + b"\n",
            encode(event() | {"extra": True}) + b"\n",
            encode(event() | {"source": "other"}) + b"\n",
            original,
            b"\xff\n",
            b"[]\n",
            b"\n",
            b'{"a":1.1}\n',
        ):
            with self.assertRaises(SeedError) as error:
                audit_seed(seed(self.path, [event()], raw_lines=raw))
            self.assertEqual((error.exception.member, error.exception.line), (1, 1))

    def test_conflicting_same_time_rejected_even_with_new_release_id(self):
        with self.assertRaisesRegex(SeedError, "ambiguous_vintage"):
            audit_seed(
                seed(self.path, [event(), event(release_id="report-2", value="9")])
            )

    def test_invalid_filing_identity_and_dates_reject_whole_stream(self):
        for change in (
            {"filed": "not-a-date"},
            {"filed": "2029-02-29"},
            {"cik": " "},
            {"cik": "0"},
            {"cik": "abc"},
            {"form": " "},
            {"tag": " "},
            {"taxonomy": " "},
            {"period_start": "2030-01-01"},
            {"accepted_at": "2030-01-01T00:00:00.000000001Z"},
        ):
            with (
                self.subTest(change=change),
                self.assertRaisesRegex(SeedError, "invalid_event") as error,
            ):
                audit_seed(seed(self.path, [event(), filing(**change)]))
            self.assertEqual((error.exception.member, error.exception.line), (1, 2))

    def test_future_period_keeps_all_source_checks_and_bounded_locations(self):
        rows = [filing(), filing(period_end="2030-01-02"), filing(filed="2029-12-30")]
        with patch("fertile_finance.data_layer.macro_seed.MAX_LOCATIONS", 1):
            report = audit_seed(seed(self.path, rows))
        self.assertEqual(report["status"], "checked_with_quarantine")
        self.assertEqual(
            (report["rows"], report["eligible"], report["quarantined"]), (3, 1, 2)
        )
        spec = report["streams"]["example"]
        self.assertEqual((spec["errors"], spec["future_fiscal_period_lines"]), (2, [2]))
        self.assertTrue(spec["locations_truncated"])
        self.assertEqual(spec["counts"], {"first_seen": 3})
        self.assertEqual(spec["evidence"], {"accepted": 3})

        def damage(manifest, files):
            manifest["streams"]["example"]["sha256"] = "a" * 64

        with self.assertRaisesRegex(SeedError, "stream_mismatch"):
            audit_seed(seed(self.path, rows, edit=damage))

    def test_news_cannot_fork_by_changing_target_period(self):
        with self.assertRaisesRegex(SeedError, "ambiguous_vintage"):
            audit_seed(seed(self.path, [news(), news(period="2030-03")]))
