"""Synthetic point-in-time counterexamples; no production inputs."""

from decimal import localcontext
from unittest import TestCase

from fertile_finance.core.macro_event import (
    check_event,
    eastern_next_day,
    instant,
    nanos,
    row_digest,
)
from fertile_finance.domain.macro_events import evaluate_surprise

T = 1_893_456_000_000_000_000


def event(
    kind="first", ts: int | str = T, value: str | None = "2.00", **fields
) -> dict:
    row = {
        "schema": "macro.v1",
        "source": "example",
        "series": "policy",
        "measure": "change",
        "period": "2030-02",
        "release_id": "report-1",
        "kind": kind,
        "evidence": "published",
        "available_ns": str(ts),
        "value": value,
        "previous": None,
        "unit": "%",
        "details": {},
    }
    row.update(fields)
    return row


def annotate(row, recorded=None):
    return {
        **row,
        "recorded_ns": str(recorded) if recorded is not None else row["available_ns"],
        "row_sha256": row_digest(row),
    }


def forecast(ts=T - 1, **fields):
    details = {
        "category": "forecast_snapshot",
        "formed_ns": str(ts - 1),
        "scheduled_ns": str(T),
        **fields.pop("details", {}),
    }
    return event("forecast", ts, "1.50", evidence="captured", details=details, **fields)


def tape():
    return [
        {"ts_ns": str(T + i), "price": x}
        for i, x in ((0, "50"), (1, "100"), (2, "105"), (3, "110"), (4, "126"))
    ]


def evaluate(rows, marks=None, **opts):
    defaults = {
        "cutoff_ns": str(T + 4),
        "visibility": "public",
        "latency_ns": "0",
        "window_ns": "2",
        "cost_bps": "10",
    }
    return evaluate_surprise(
        rows, tape() if marks is None else marks, **(defaults | opts)
    )


class ExactTimes(TestCase):
    def test_eastern_midnight_after_dst_cutovers(self):
        self.assertEqual(
            eastern_next_day("2024-03-10"), str(instant("2024-03-11T04:00:00Z"))
        )
        self.assertEqual(
            eastern_next_day("2024-11-03"), str(instant("2024-11-04T05:00:00Z"))
        )
        self.assertEqual(instant("2030-01-01T00:00:00.000000001Z"), T + 1)
        self.assertEqual(instant("2029-12-31T19:00:00.000000001-05:00"), T + 1)
        for bad in (1, 0.5, True, "-1", "00", "01", "1e6", str(2**63), "１２"):
            with self.assertRaises(ValueError):
                nanos(bad)

    def test_date_is_validated_without_reapplying_shift(self):
        for evidence in ("date_only", "archive_date"):
            stamp = eastern_next_day("2024-11-03")
            row = event(
                "survey",
                stamp,
                evidence=evidence,
                details={"release_date": "2024-11-03"},
            )
            check_event(row)
            with self.assertRaises(ValueError):
                check_event(row | {"available_ns": str(int(stamp) + 1)})

    def test_filing_availability_is_not_a_company_print(self):
        row = event(
            "first_seen",
            T + 1,
            evidence="accepted",
            details={
                "accepted_at": "2030-01-01T00:00:00.000000001Z",
                "cik": "123",
                "form": "example",
                "filed": "2030-01-01",
                "period_start": "2029-10-01",
                "period_end": "2029-12-31",
                "tag": "profit",
                "taxonomy": "example",
            },
        )
        check_event(row)
        with self.assertRaises(ValueError):
            check_event(row | {"available_ns": str(T)})
        self.assertEqual(
            evaluate([annotate(forecast()), annotate(row)])["reason"],
            "missing_verified_first",
        )

    def test_news_has_a_publication_and_capture_clock(self):
        data = event(
            "news",
            value=None,
            details={
                "event_id": "policy",
                "published_ns": str(T),
                "captured_ns": str(T + 2),
                "source_tz": "UTC",
                "source_ref": "public-note",
                "symbols": "*",
                "revision": "1",
                "category": "news",
            },
        )
        check_event(data)
        check_event(data | {"evidence": "captured", "available_ns": str(T + 2)})
        check_event(data | {"kind": "withdrawn"})
        for damaged in (
            {"kind": "withdrawn", "details": data["details"] | {"body": "private"}},
            {"details": data["details"] | {"event_id": ""}},
            {"evidence": "captured"},
        ):
            with self.assertRaises(ValueError):
                check_event(data | damaged)


class Surprise(TestCase):
    def test_frozen_first_print_delay_cost_and_revision(self):
        a, b = annotate(forecast()), annotate(event())
        expected = {
            "status": "evaluated",
            "reason": None,
            "event_ns": str(T),
            "entry_ns": str(T + 1),
            "exit_ns": str(T + 3),
            "surprise": "0.50",
            "return_net": "0.099",
            "evidence": [a["row_sha256"], b["row_sha256"]],
        }
        with localcontext() as ctx:
            ctx.prec = 1
            self.assertEqual(evaluate([a, b]), expected)
        for kind in (
            "revision",
            "display_change",
            "inputs_only",
            "restatement",
            "value_changed",
        ):
            change = annotate(event(kind, T + 1, "900"))
            self.assertEqual(evaluate([b, change, a, a]), expected)
        delayed = evaluate([a, b], latency_ns="2")
        self.assertEqual(delayed["entry_ns"], str(T + 2))
        self.assertEqual(delayed["return_net"], "0.199")

    def test_one_nanosecond_late_and_missing_data(self):
        a, b = annotate(forecast()), annotate(event())
        self.assertEqual(
            evaluate([a, b], cutoff_ns=str(T - 1))["reason"], "missing_verified_first"
        )
        self.assertEqual(
            evaluate([a, b], cutoff_ns=str(T))["reason"], "incomplete_tradable_window"
        )
        late = annotate(forecast(), T + 1)
        self.assertEqual(
            evaluate([late, b], visibility="recorded")["status"], "pending"
        )
        self.assertEqual(
            evaluate([late, b], visibility="public")["status"], "evaluated"
        )
        self.assertEqual(
            evaluate([a, annotate(event(), T + 1)], visibility="recorded")["entry_ns"],
            str(T + 2),
        )
        self.assertEqual(evaluate([a, b], marks=[])["status"], "pending")
        self.assertEqual(evaluate([annotate(forecast(T)), b])["status"], "pending")
        self.assertEqual(
            evaluate([a, annotate(event(value="<2"))])["reason"], "non_point_value"
        )
        for kind in ("nowcast", "survey", "retrospective", "bound"):
            self.assertEqual(
                evaluate([annotate(event(kind, T - 1, evidence="captured")), b])[
                    "status"
                ],
                "pending",
            )
        for kind in (
            "omitted",
            "schedule_moved",
            "resumed",
            "estimate_missing",
            "withdrawn",
        ):
            self.assertEqual(
                evaluate(
                    [annotate(forecast(T - 2)), annotate(event(kind, T - 1, None)), b]
                )["status"],
                "pending",
            )

    def test_no_cross_source_or_mismatched_earnings(self):
        keys = {
            "issuer": "example",
            "fiscal_period": "2030-02",
            "currency": "USD",
            "eps_basis": "diluted",
            "split_basis": "as-reported",
        }
        a = annotate(forecast(measure="eps", details=keys))
        b = event(measure="eps", details=keys | {"category": "earnings"})
        self.assertEqual(evaluate([a, annotate(b)])["status"], "evaluated")
        for key in keys:
            damaged = annotate(b | {"details": keys | {key: "different"}})
            self.assertEqual(evaluate([a, damaged])["status"], "pending")
        self.assertEqual(
            evaluate([a, annotate(b | {"unit": "USD"})])["status"], "pending"
        )
        with self.assertRaises(ValueError):
            evaluate([a, annotate(b | {"source": "other"})])

    def test_bad_snapshots_values_and_tape_are_rejected(self):
        a, b = annotate(forecast()), annotate(event())
        for row in (
            a | {"value": "88"},
            a | {"row_sha256": "0" * 64},
            a | {"path": "never"},
            annotate(forecast(details={"formed_ns": str(T)})),
            annotate(event() | {"value": 1}),
            annotate(event(value="NaN")),
        ):
            with self.assertRaises(ValueError):
                evaluate([row, b])
        with self.assertRaises(ValueError):
            evaluate([a, b, annotate(event(value="3"))])
        for marks in (
            list(reversed(tape())),
            tape() + tape(),
            [{"ts_ns": str(T), "price": "0"}],
        ):
            with self.assertRaises(ValueError):
                evaluate([a, b], marks)
        for opts in ({"cost_bps": "-1"}, {"window_ns": "0"}, {"visibility": "latest"}):
            with self.assertRaises(ValueError):
                evaluate([a, b], **opts)
