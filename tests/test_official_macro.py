"""Public formats with generated values. No live accounts or remote requests."""

import json
import unittest
from unittest.mock import Mock, patch

from fertile_finance.core.macro_event import check_event, instant
from fertile_finance.data_layer.official_sources import (
    bls,
    bea,
    sec,
    calendar_events,
    monetary,
    survey,
    meeting_dates,
)
from fertile_finance.runtime.official import collect
import test_macro_archive

NOW = instant("2025-11-05T12:00:00Z")


class Official(unittest.TestCase):
    def test_calendar_timezone_reschedule_cancel(self):
        def event(day, extra=""):
            return (
                "BEGIN:VCALENDAR\nBEGIN:VEVENT\nUID:one\nSUMMARY:Employment\n Report\n"
                "DTSTART;TZID=America/New_York:"
                + day
                + "T083000\n"
                + extra
                + "END:VEVENT\nEND:VCALENDAR"
            ).encode()

        (before,) = calendar_events(event("20250307"), "bls-calendar", NOW)
        (after,) = calendar_events(
            event("20250314", "STATUS:CANCELLED\n"), "bls-calendar", NOW + 1
        )
        self.assertEqual(
            before["details"]["scheduled_ns"], str(instant("2025-03-07T13:30:00Z"))
        )
        self.assertEqual(
            after["details"]["scheduled_ns"], str(instant("2025-03-14T12:30:00Z"))
        )
        self.assertEqual(after["kind"], "withdrawn")
        self.assertEqual(after["release_id"], before["release_id"])
        self.assertEqual(before["details"]["title"], "EmploymentReport")
        self.assertEqual(before["available_ns"], str(NOW))
        with self.assertRaises(ValueError):
            calendar_events(
                event("20250307").replace(b";TZID=America/New_York", b""),
                "bls-calendar",
                NOW,
            )

    def test_calendar_receipts_keep_changes_and_withdrawals(self):
        for source in ("bea-calendar", "bls-calendar"):
            with self.subTest(source=source):
                self._calendar_receipts(source)

    def _calendar_receipts(self, source):
        fixture = test_macro_archive.MacroHistory()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.grant["source"] = source
        fixture.reset_config()
        config = fixture.root / "feed.json"
        config.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "license": fixture.grant["license"],
                    "source": source,
                }
            )
        )
        config.chmod(0o600)
        get = Mock()
        for hour, status in (
            ("133000", "TENTATIVE"),
            ("133000", "CONFIRMED"),
            ("143000", "CONFIRMED"),
            ("143000", "CANCELLED"),
            ("143000", "CONFIRMED"),
        ):
            get.return_value = (
                f"BEGIN:VCALENDAR\nBEGIN:VEVENT\nUID:one\nSUMMARY:Release\nDTSTART:20250404T{hour}Z\nSTATUS:{status}\nEND:VEVENT\nEND:VCALENDAR"
            ).encode()
            from fertile_finance.data_layer import macro_partitions

            original = macro_partitions.lane

            # Seed one source with a historical split-lane index and read it
            # through the current reader. Never rewrite the signed database.
            def stored_lane(event):
                if source == "bea-calendar":
                    return (
                        "forecast"
                        if event["kind"] == "schedule_moved"
                        else "observation"
                    )
                return original(event)

            with patch.object(macro_partitions, "lane", stored_lane):
                self.assertEqual(
                    collect(fixture.archive, "demo", config, fetch=get)["status"],
                    "published",
                )
            for visibility in ("public", "recorded"):
                rows = list(
                    fixture.archive.read(
                        "demo",
                        cutoff_ns=str(2**63 - 1),
                        visibility=visibility,
                        series="one",
                        measure="schedule",
                        period="one",
                        latest=True,
                    )
                )
                self.assertEqual([row["details"]["status"] for row in rows], [status])
            self.assertEqual(
                collect(fixture.archive, "demo", config, fetch=get)["status"],
                "unchanged",
            )
        history = list(
            fixture.archive.read(
                "demo", cutoff_ns=str(2**63 - 1), visibility="recorded"
            )
        )
        self.assertEqual(
            [r["kind"] for r in history],
            ["capture", "capture", "schedule_moved", "withdrawn", "capture"],
        )
        checkpoint = fixture.archive.verify("demo")["checkpoint"]
        fixture.settings["cache"] = str(fixture.root / "restored-cache")
        fixture.reset_config()
        fixture.archive.restore("demo", checkpoint=checkpoint)
        for visibility in ("public", "recorded"):
            latest = list(
                fixture.archive.read(
                    "demo", cutoff_ns=str(2**63 - 1), visibility=visibility, latest=True
                )
            )
            self.assertEqual(
                [row["details"]["status"] for row in latest], ["CONFIRMED"]
            )
        self.assertNotIn("previous_scheduled_ns", history[1]["details"])
        self.assertEqual(
            history[2]["details"]["previous_scheduled_ns"],
            history[1]["details"]["scheduled_ns"],
        )
        self.assertNotEqual(
            history[2]["details"]["previous_scheduled_ns"],
            history[2]["details"]["scheduled_ns"],
        )

    def test_index_employment_and_income_never_infer_change_or_first_print(self):
        raw = {
            "status": "REQUEST_SUCCEEDED",
            "Results": {
                "series": [
                    {
                        "seriesID": "CES0000000001",
                        "data": [{"year": "2025", "period": "M09", "value": "123.450"}],
                    }
                ]
            },
        }
        rows = bls(json.dumps(raw).encode(), ["CES0000000001"], NOW)
        self.assertEqual(rows[0]["value"], "123.450")
        self.assertEqual(rows[0]["unit"], "thousands")
        self.assertEqual(rows[0]["kind"], "capture")
        with self.assertRaises(ValueError):
            bls(json.dumps(raw).encode(), ["LNS14000000"], NOW)
        response = {
            "BEAAPI": {
                "Results": {
                    "Data": [
                        {
                            "LineNumber": "2",
                            "TimePeriod": "2025M09",
                            "DataValue": "1,200.240",
                            "UNIT_MULT": "6",
                            "METRIC_NAME": "Dollars",
                            "SeriesCode": "ABC",
                        }
                    ]
                }
            }
        }
        (row,) = bea(json.dumps(response).encode(), "T20600", "2", NOW)
        self.assertEqual(row["value"], "1200.240")
        self.assertEqual(row["details"]["unit_mult"], "6")
        self.assertEqual(row["period"], "2025-09")
        check_event(row)

    def test_filing_amendments_and_exact_decimal(self):
        def fact(acc):
            return {
                "start": "2025-01-01",
                "end": "2025-03-31",
                "accn": acc,
                "filed": "2025-05-01",
                "form": "10-Q/A",
                "val": 99,
            }

        facts = {
            "cik": 1,
            "facts": {
                "us-gaap": {
                    "EarningsPerShareDiluted": {
                        "units": {"USD/shares": [fact("A1"), fact("A2")]}
                    }
                }
            },
        }
        filings = {
            "cik": "0000000001",
            "filings": {
                "recent": {
                    "accessionNumber": ["A1", "A2"],
                    "acceptanceDateTime": [
                        "2025-05-01T10:00:01Z",
                        "2025-05-01T11:00:00Z",
                    ],
                }
            },
        }
        data = (
            json.dumps(facts).replace('"val": 99', '"val": 0.1234567890123456').encode()
        )
        rows = sec(data, json.dumps(filings).encode(), "0000000001", NOW)
        self.assertEqual(len(rows), 2)
        for row in rows:
            self.assertEqual(row["value"], "0.1234567890123456")
            self.assertEqual(row["kind"], "restatement")
            self.assertEqual(row["evidence"], "accepted")
            check_event(row)
        self.assertNotEqual(rows[0]["available_ns"], rows[1]["available_ns"])
        with self.assertRaises(ValueError):
            sec(data, json.dumps(filings).encode(), "0000000002", NOW)

    def test_monetary_documents_are_not_scheduled_decisions(self):
        raw = b"<rss><channel><item><title>Minutes</title><link>https://www.federalreserve.gov/a</link><pubDate>Sat, 01 Nov 2025 09:00:00 GMT</pubDate></item></channel></rss>"
        (row,) = monetary(raw, NOW)
        check_event(row)
        self.assertIsNone(row["value"])
        self.assertEqual(row["details"]["document"], "minutes")
        page = b'<h4>2026 FOMC Meetings</h4><div class="fomc-meeting"><div class="fomc-meeting__month">January</div><div class="fomc-meeting__date">27-28*</div></div>'
        (meeting,) = meeting_dates(page, NOW)
        self.assertEqual(meeting["period"], "2026-01-28")
        self.assertNotIn("scheduled_ns", meeting["details"])

    def test_official_surveys_retain_original_times(self):
        data = b"period,value,formed,public\n2025-10,1.30,2025-10-12T00:00:00Z,2025-10-13T00:00:00Z\n"
        cfg = {
            "series": "CPI",
            "unit": "percent",
            "columns": {
                "period": "period",
                "value": "value",
                "formed": "formed",
                "published": "public",
            },
            "path": "/approved.csv",
        }
        for name in ("spf", "nyfed", "cleveland"):
            (row,) = survey(data, name, cfg, NOW)
            check_event(row)
            self.assertEqual(
                row["kind"], "nowcast" if name == "cleveland" else "survey"
            )
            self.assertNotEqual(row["details"]["formed_ns"], row["available_ns"])

    def test_authorize_before_request_and_repeat_without_changing_receipt(self):
        from history_health import supervisor

        supervisor(self)
        fixture = test_macro_archive.MacroHistory()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.grant["source"] = "bls"
        fixture.reset_config()
        cfg = {
            "enabled": False,
            "license": fixture.grant["license"],
            "source": "bls",
            "series": ["LNS14000000"],
            "years": 1,
        }
        settings = fixture.root / "settings.json"

        def save():
            settings.write_text(json.dumps(cfg))
            settings.chmod(0o600)

        save()
        fetch = Mock(
            return_value=b'{"status":"REQUEST_SUCCEEDED","Results":{"series":[{"seriesID":"LNS14000000","data":[{"year":"2025","period":"M10","value":"1.0"}]}]}}'
        )
        with self.assertRaises(ValueError):
            collect(fixture.archive, "demo", settings, fetch=fetch)
        fetch.assert_not_called()
        cfg["enabled"] = True
        save()
        correct = fetch.return_value
        payload = json.loads(correct)
        group = payload["Results"]["series"][0]["data"]
        group.append({**group[0], "value": "5.0"})
        fetch.return_value = json.dumps(payload).encode()
        with self.assertRaises(ValueError):
            collect(fixture.archive, "demo", settings, fetch=fetch)
        fetch.return_value = correct
        first = collect(fixture.archive, "demo", settings, fetch=fetch)
        self.assertEqual(first["status"], "published")
        again = collect(fixture.archive, "demo", settings, fetch=fetch)
        self.assertEqual(again["status"], "unchanged")
        self.assertEqual(fixture.archive.verify("demo")["rows"], 1)
        fetch.return_value = fetch.return_value.replace(b"1.0", b"2.0")
        third = collect(fixture.archive, "demo", settings, fetch=fetch, stage_only=True)
        self.assertEqual(third["status"], "staged")
        self.assertEqual(
            collect(fixture.archive, "demo", settings, fetch=fetch, stage_only=True)[
                "status"
            ],
            "pending",
        )
        self.assertEqual(fixture.archive.resume("demo")["rows"], 1)
        self.assertEqual(
            collect(fixture.archive, "demo", settings, fetch=fetch)["status"],
            "unchanged",
        )
        rows = list(
            fixture.archive.read("demo", cutoff_ns=str(2**63 - 1), visibility="public")
        )
        self.assertEqual(
            [(r["value"], r["previous"]) for r in rows], [("1.0", None), ("2.0", "1.0")]
        )
        fixture.grant["derive_non_display"] = False
        fixture.reset_config()
        fetch.reset_mock()
        with self.assertRaises(ValueError):
            collect(fixture.archive, "demo", settings, fetch=fetch)
        fetch.assert_not_called()
