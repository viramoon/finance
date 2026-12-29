"""Independent, synthetic option quotes. No endpoint, credentials or samples required."""

from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from fertile_finance.core.option_contract import OptionContract
from fertile_finance.core.option_timeline import QuoteTimeline
from fertile_finance.core.research_plan import digest, encode
from fertile_finance.data_layer.ingest_minutes import radar_root
from fertile_finance.data_layer.ingest_snapshots import RequestError
from fertile_finance.data_layer.option_history.nbbo import (
    Access,
    Coverage,
    NbboHistory,
    Read,
    windows,
)
from fertile_finance.data_layer.option_history.runner import drain
from fertile_finance.data_layer.option_history.store import MS, Settings, research
from fertile_finance.data_layer.option_history.terminal import (
    QuoteWindow,
    Terminal,
    fields,
    request,
)

DAY = date(2026, 6, 9)
LO = 34_200_000
C = OptionContract("SYN", date(2026, 6, 10), 100125, "P")
W = QuoteWindow(C, DAY, LO, LO + 1000, "1.0.0", 100, MS)
GRANT = Access("synthetic", DAY, True, True, True)
T = W.stamp(LO)


def row(ms, qty="30", **updates):
    values = dict(
        symbol=C.root,
        expiration=str(C.expiry),
        right="put",
        strike="100.125",
        timestamp=f"{DAY}T09:30:00.{ms:03d}",
        bid="2.51",
        ask="2.60",
        bid_size=qty,
        ask_size="25",
        bid_exchange="1",
        ask_exchange="2",
        bid_condition="50",
        ask_condition="1",
    )
    values.update(updates)
    return values


def quality(partition):
    data = dict(
        schema="validity_flags.v1",
        partition=partition,
        state="valid",
        rule="test",
        rule_version="1",
        writer="review",
        revision=1,
        prior_sha256=None,
        artifact_sha256=partition["raw_sha256"],
        revoked=False,
    )
    return dict(data, receipt_sha256=digest(encode(data)))


def timeline(*reads: Read, clock="public", allow=False):
    return QuoteTimeline(
        C.contract_id,
        [r.span for r in reads if r.span],
        clock=clock,
        allow_unevaluated=allow,
    )


def state(book, ms, age=2000):
    return book.at(T + ms * MS, max_age_ns=age * MS)


class HistoryTest(unittest.TestCase):
    def setUp(self):
        from history_health import supervisor

        supervisor(self)
        self.home = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.cfg = Settings("synthetic", ("SYN",))
        self.terminal = Terminal(self.home, self.cfg, Event())
        self.rows = [row(3)]
        self.calls = []
        self.failure = None
        self.grant = GRANT
        self.service = NbboHistory(
            self.db,
            self.terminal,
            lambda _: self.grant,
            coverage=lambda job: Coverage(True, job.hi),
            quality=quality,
        )
        self.enterContext(patch.object(self.terminal, "rows", self.get))

    @contextmanager
    def get(self, path, params):
        self.calls.append((path, params))
        if self.failure:
            raise self.failure
        yield iter(self.rows), T + 10_000 * MS

    def test_exact_half_open_request_no_impact_on_lists_or_prints(self):
        a, b = windows(
            C,
            DAY,
            LO,
            LO + 1001,
            source_version="1.0.0",
            multiplier=100,
            delay_ns=MS,
            slice_ms=1000,
        )
        self.assertEqual(a, W)
        self.assertEqual(
            request(a, DAY),
            (
                "history/quote",
                {
                    "date": "20260609",
                    "symbol": "SYN",
                    "expiration": "20260610",
                    "right": "put",
                    "strike": "100.125",
                    "interval": "tick",
                    "start_time": "09:30:00.000",
                    "end_time": "09:30:00.999",
                },
            ),
        )
        self.assertEqual(request(b, DAY)[1]["start_time"], "09:30:01.000")
        self.assertEqual(fields("history/quote"), set(row(1)))
        for kind, path in (
            ("quotes", "list/contracts/quote"),
            ("strict", "history/trade_quote"),
        ):
            self.assertEqual(
                request((str(DAY), "SYN", kind, LO, LO + 1000), C.expiry)[0], path
            )
        for kwargs in (
            dict(lo=W.hi),
            dict(hi=W.lo + 600001),
            dict(source_version="latest"),
        ):
            with self.assertRaises(ValueError):
                replace(W, **kwargs)
        denial = self.service.read(replace(W, lo=LO - 1))
        self.assertEqual(denial.status, "outside_session")
        self.assertFalse(self.calls)

    def test_no_trade_changes_ties_and_visibility(self):
        self.rows = [
            row(60, "18"),
            row(10),
            row(20, "0"),
            row(30, "18"),
            row(30),
            row(40, bid_condition="77"),
            row(50, ""),
            row(70, bid="0"),
        ]
        ok = self.service.read(W)
        self.assertEqual(ok.status, "ready")
        book = timeline(ok)
        for ms, issue in (
            (10, "unknown_prior"),
            (21, "zero_size"),
            (31, "ambiguous_order"),
            (41, "nonfirm_condition"),
            (51, "unknown_size"),
            (71, "withdrawn"),
        ):
            self.assertEqual(state(book, ms).issue, issue)
        first, later = state(book, 20).quote, state(book, 61).quote
        assert first is not None and later is not None
        self.assertEqual(first.bid_size, Decimal(30))
        self.assertEqual(later.bid_size, Decimal(18))
        self.assertIsNone(later.source_sequence)
        self.assertEqual(state(book, 63, 2).issue, "stale")
        self.assertEqual(
            state(timeline(ok, clock="recorded"), 61).issue, "unknown_prior"
        )
        self.assertEqual(state(book, 1000).issue, "coverage_gap")
        self.assertEqual(
            book.changes(T, T + 40 * MS), tuple(T + x * MS for x in (11, 21, 31))
        )

    def test_tail_gap_retry_restart_and_quality_recheck(self):
        self.service.coverage = lambda _: Coverage()
        partial = self.service.read(W)
        self.assertEqual(partial.status, "gap")
        self.assertEqual(state(timeline(partial), 4).issue, "coverage_gap")
        self.service.coverage = lambda j: Coverage(True, j.hi)
        filled = self.service.read(W)
        self.assertEqual(filled.status, "ready")
        self.assertEqual(len(self.calls), 2)
        restarted = NbboHistory(
            self.db, self.terminal, lambda _: self.grant, coverage=self.service.coverage
        )
        repeated = restarted.read(W)
        self.assertTrue(repeated.reused)
        self.assertEqual(repeated.raw_sha256, filled.raw_sha256)
        self.assertEqual(state(timeline(repeated), 5).issue, "quality_unevaluated")
        self.assertIsNone(state(timeline(repeated, allow=True), 5).issue)
        restarted.quality = lambda p: quality(dict(p, symbol="OTHER"))
        self.assertEqual(restarted.read(W).status, "invalid_evidence")
        self.grant = replace(GRANT, history_tick=False)
        self.assertEqual(restarted.read(W).status, "permission_denied")
        self.assertEqual(len(self.calls), 2)
        self.grant = GRANT
        self.assertNotEqual(
            restarted.read(replace(W, source_version="2")).key, filled.key
        )
        self.db.execute("UPDATE nbbo_windows SET raw=x'00'")
        self.assertEqual(self.service.read(W).status, "invalid_evidence")

    def test_empty_needs_evidence_and_contiguous_prior(self):
        first = self.service.read(W)
        self.rows = []
        nxt = replace(W, lo=W.hi, hi=W.hi + 1000)
        self.service.coverage = lambda _: Coverage()
        self.assertEqual(self.service.read(nxt).status, "empty")
        self.service.coverage = lambda j: Coverage(True, j.hi)
        second = self.service.read(nxt)
        self.assertEqual(second.status, "no_updates")
        self.assertEqual(state(timeline(second), 1250).issue, "unknown_prior")
        self.assertIsNone(state(timeline(second, first), 1250).issue)
        self.assertEqual(state(timeline(first, second), 1250, 500).issue, "stale")
        gap = self.service.read(replace(nxt, lo=nxt.lo + 1))
        self.assertEqual(state(timeline(first, gap), 1250).issue, "unknown_prior")
        with self.assertRaises(ValueError):
            timeline(first, first)

    def test_preflight_revocation_and_listing_before_transport(self):
        for flag, reason in (
            ("history_tick", "permission_denied"),
            ("derive", "permission_denied"),
            ("retain_local", "retention_denied"),
        ):
            self.grant = replace(GRANT, **{flag: False})
            self.assertEqual(self.service.read(W).status, reason)
        self.grant = GRANT
        self.assertEqual(
            self.service.read(W, cross_device=True).status, "cross_device_denied"
        )
        self.service.coverage = lambda _: Coverage(False)
        self.assertEqual(self.service.read(W).status, "unlisted")
        self.assertEqual(len(self.calls), 0)
        self.service.coverage = lambda j: Coverage(True, j.hi)
        grants = iter([GRANT, GRANT, replace(GRANT, retain_local=False)])
        self.service.authorize = lambda _: next(grants)
        self.assertEqual(self.service.read(W).status, "revoked")
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM nbbo_windows").fetchone()[0], 0
        )

    def test_statuses_invalid_contract_and_truncated_precision_do_not_checkpoint(self):
        for code, reason in (
            (429, "rate_limited"),
            (471, "permission_denied"),
            (472, "no_data"),
            (474, "disconnected"),
            (570, "split_required"),
        ):
            self.failure = RequestError(code)
            self.assertEqual(self.service.read(W).status, reason)
        self.failure = InterruptedError()
        self.assertEqual(self.service.read(W).status, "interrupted")
        self.failure = None
        for changes in (
            dict(strike="100.1250001"),
            dict(right="C"),
            dict(symbol="SYN1"),
            dict(timestamp=f"{DAY}T09:30:01.000"),
            dict(timestamp=f"{DAY}T09:30:00.0000001"),
        ):
            self.rows = [row(1, **changes)]
            self.assertEqual(self.service.read(W).status, "invalid_evidence")
        real = Terminal(self.home, self.cfg, Event())
        with patch("http.client.HTTPConnection") as factory:
            response = (
                factory.return_value.getresponse.return_value.__enter__.return_value
            )
            response.status = 472
            fresh = NbboHistory(self.db, real, lambda _: GRANT)
            self.assertEqual(fresh.read(W).status, "no_data")

    def test_backfill_priority_and_persisted_throttle(self):
        base = radar_root(self.home, create=True)

        def run():
            with research(base, self.cfg, write=True) as db:

                def demand(terminal):
                    self.calls.append(terminal)
                    return Read("rate_limited", "0" * 64)

                return drain(
                    db,
                    self.cfg,
                    base,
                    Event(),
                    limit=1,
                    follow=False,
                    emit=lambda _: None,
                    quote_demand=demand,
                )

        self.assertEqual(run()["failures"], {"rate_limited": 1})
        self.assertEqual(run()["attempted"], 0)
        self.assertEqual(len(self.calls), 1)

    def test_entire_path_without_prints_and_gap_retry(self):
        plan = list(
            windows(
                C,
                DAY,
                LO,
                LO + 3000,
                source_version="1.0.0",
                multiplier=100,
                delay_ns=MS,
                slice_ms=1000,
            )
        )
        self.rows = [row(3)]
        first = self.service.read(plan[0])
        self.failure = RequestError(474)
        gap = self.service.read(plan[1])
        self.failure = None
        self.rows = [row(0, "22", timestamp=f"{DAY}T09:30:02.100")]
        last = self.service.read(plan[2])
        book = timeline(first, gap, last)
        self.assertEqual(state(book, 1500).issue, "coverage_gap")
        self.assertEqual(state(book, 2001).issue, "unknown_prior")
        self.rows = [row(0, "0", timestamp=f"{DAY}T09:30:01.100")]
        mid = self.service.read(plan[1])
        replay = timeline(first, mid, last)
        for t, issue in (
            (500, None),
            (1001, None),
            (1500, "zero_size"),
            (2001, "zero_size"),
            (2101, None),
        ):
            self.assertEqual(state(replay, t).issue, issue)
        self.assertEqual(
            timeline(*(self.service.read(job) for job in plan)).fingerprint,
            replay.fingerprint,
        )
        self.assertEqual(len(self.calls), 4)

    def test_late_old_quote_and_reordered_rows_cannot_replace_newer(self):
        self.rows = [row(10), row(30, "0"), row(40)]
        read = self.service.read(W)
        original = read.span
        assert original is not None
        a, b, c = original.quotes
        late = replace(a, first_available_ts_ns=T + 37 * MS)
        changed = replace(original, quotes=(late, c, b))
        forward = timeline(replace(read, span=changed))
        reverse = timeline(replace(read, span=replace(changed, quotes=(b, c, late))))
        self.assertEqual(forward.fingerprint, reverse.fingerprint)
        self.assertEqual(state(forward, 39).issue, "zero_size")
        self.assertEqual(state(forward, 20).issue, "unknown_prior")
        self.assertIsNone(state(forward, 41).issue)

    def test_visibility_never_precedes_either_market_event_or_receipt(self):
        self.rows = [row(0), row(100, "0")]
        read = self.service.read(W)
        original = read.span
        assert original is not None
        a, b = original.quotes
        a = replace(a, recorded_ts_ns=T + 20 * MS)
        b = replace(b, exchange_ts_ns=T + 500 * MS, recorded_ts_ns=T + 600 * MS)
        raw = replace(read, span=replace(original, quotes=(b, a)))
        for clock, when in (("public", 500), ("recorded", 600)):
            with self.subTest(clock=clock):
                indexed = timeline(raw, clock=clock)
                self.assertEqual(state(indexed, when - 1).quote, a)
                self.assertEqual(state(indexed, when).issue, "zero_size")
                self.assertEqual(state(indexed, when).visible_ns, T + when * MS)
                self.assertEqual(
                    indexed.changes(T + 50 * MS, T + 700 * MS),
                    (T + when * MS,),
                )

    def test_identical_values_with_different_scale_have_one_stable_representation(self):
        read = self.service.read(W)
        original = read.span
        assert original is not None
        a = original.quotes[0]
        alias = replace(a, bid_px=Decimal("2.5100"), ask_size=Decimal("25.0"))
        self.assertEqual(a, alias)
        self.assertNotEqual(repr(a), repr(alias))
        views = [
            timeline(replace(read, span=replace(original, quotes=order)))
            for order in ((a, alias), (alias, a))
        ]
        self.assertEqual(views[0].fingerprint, views[1].fingerprint)
        left, right = (state(view, 100) for view in views)
        self.assertEqual(left.quote, a)
        self.assertIsNone(left.issue)
        self.assertEqual(repr(left), repr(right))

    def test_quality_withdrawal_blocks_unevaluated_override(self):
        def revoked(partition):
            data = quality(partition)
            prior = data.pop("receipt_sha256")
            data.update(
                revoked=True,
                state="unevaluated",
                artifact_sha256=None,
                revision=2,
                prior_sha256=prior,
            )
            return dict(data, receipt_sha256=digest(encode(data)))

        self.service.read(W)
        self.service.quality = revoked
        self.assertEqual(self.service.read(W).status, "revoked")
