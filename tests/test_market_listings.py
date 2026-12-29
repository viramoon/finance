"""Synthetic paired directories, exchange actions and public-only candidate replies."""

from dataclasses import replace
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock

from market_examples import DAY, NOW
from fertile_finance.core.contract_spec import Unverified
from fertile_finance.data_layer.listing_directory import (
    Fact,
    FILES,
    ListingBook,
    download,
    fetch,
)

NAME = "Example Inc Common Stock"


def sample(n=0, symbol="AAA", name=NAME, *, count=4) -> dict[str, bytes]:
    day = date.fromordinal(date(2026, 12, 29).toordinal() + n)
    rows = "Symbol|Security Name|ETF|Test Issue|Financial Status\n"
    rows += f"{symbol}|{name}|N|N|N\n"
    for i in range(count):
        rows += f"TEST{i}|Example Common Stock|N|N|N\n"
    rows += "HIDE|Warrants|N|N|N\nUNIT|Acquisition Unit|N|N|N\nPREF|Preferred Shares|N|N|N\n"
    rows += (
        "ZTEST|Testing Common Stock|N|Y|N\n"
        + f"File Creation Time: {day:%m%d%Y}10:00||||\n"
    )
    other = "ACT Symbol|Security Name|ETF|Test Issue|Exchange\nFUND|Demo Fund|Y|N|P\n"
    other += f"File Creation Time: {day:%m%d%Y}10:00||||\n"
    return dict(zip(FILES, [rows.encode(), other.encode()], strict=True))


def pair(n=0, *args, **kwargs):
    data = sample(n, *args, **kwargs)
    return fetch(data.__getitem__, clock=lambda: NOW + DAY * n)


def fact(**updates):
    return replace(
        Fact(
            identity="issue-1",
            symbol="AAA",
            issuer=NAME,
            venue="NASDAQ",
            asset="stock",
            effective="2026-12-29",
            available=NOW,
            evidence="bulletin-1",
            source="databento.definition",
            action="list",
        ),
        **updates,
    )


class Directory(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.book = ListingBook(Path(tmp.name) / "listings.sqlite")

    def commit(self, p, *facts):
        return self.book.commit(p, list(facts), min_rows=2)

    def test_official_pair_and_actions_are_as_known_no_search(self):
        first = pair()
        self.assertEqual(len(first.securities), 6)
        self.assertEqual(first.securities["FUND"]["asset"], "etf")
        self.assertEqual(first.stats["other_or_unclassified"], 3)
        spy = Mock(side_effect=AssertionError("unexpected model call"))
        self.book.review = spy
        result = self.commit(first, fact())
        self.assertEqual(self.commit(first, fact()), result)
        self.assertEqual(self.book.members("2026-12-29", NOW - 1), [])
        self.assertEqual(self.book.members("2026-12-28", NOW), [])
        self.assertEqual(self.commit(pair(1, "NEW"))["missing"], 1)
        self.assertEqual(self.book.members("2026-12-30", NOW + DAY)[0]["symbol"], "AAA")
        changed = fact(
            symbol="NEW",
            old_symbol="AAA",
            action="rename",
            effective="2026-12-30",
            evidence="rename",
            available=NOW + 2 * DAY,
        )
        self.assertFalse(self.commit(pair(2, "NEW"), changed)["failures"])
        self.assertEqual(self.book.members("2026-12-30", NOW + DAY)[0]["symbol"], "AAA")
        self.assertEqual(
            self.book.members("2026-12-30", NOW + 2 * DAY)[0]["symbol"], "NEW"
        )
        self.assertEqual(
            self.book.members("2026-12-29", NOW + 2 * DAY)[0]["symbol"], "AAA"
        )
        new_name = "Second Corp Common Stock"
        delist = fact(
            symbol="NEW",
            action="delist",
            trading="inactive",
            evidence="delist",
            effective="2027-01-01",
            available=NOW + 3 * DAY,
        )
        self.assertFalse(self.commit(pair(3, "BBB"), delist)["failures"])
        self.assertFalse(self.book.members("2027-01-01", NOW + 3 * DAY))
        reuse = fact(
            symbol="NEW",
            identity="issue-2",
            issuer=new_name,
            evidence="ipo-2",
            effective="2027-01-02",
            available=NOW + 4 * DAY,
        )
        self.assertFalse(self.commit(pair(4, "NEW", new_name), reuse)["failures"])
        self.assertEqual(
            self.book.members("2027-01-02", NOW + 4 * DAY)[0]["identity"], "issue-2"
        )
        csv, index = self.book.export(NOW + 4 * DAY)
        self.assertEqual(len(csv.splitlines()), 6)
        self.assertIn(b"issue-1", index)
        self.assertIn(b"issue-2", index)
        spy.assert_not_called()

    def test_late_retry_cannot_publish_an_older_generation(self):
        self.commit(pair(), fact())
        second = self.commit(pair(1))
        before = self.book.export(NOW + DAY)
        with self.assertRaisesRegex(Unverified, "stale_directory"):
            self.commit(pair(), fact())
        self.assertEqual(self.commit(pair(1)), second)
        self.assertEqual(self.book.export(NOW + DAY), before)

    def test_halt_resume_and_late_correction(self):
        self.commit(pair(), fact())
        halt = fact(
            action="suspend", trading="halted", effective="2026-12-30", evidence="halt"
        )
        self.assertFalse(self.commit(pair(1), halt)["failures"])
        self.assertFalse(self.book.members("2026-12-30", NOW + DAY))
        resume = fact(action="resume", effective="2026-12-31", evidence="resume")
        self.commit(pair(2), resume)
        self.assertTrue(self.book.members("2026-12-31", NOW + 2 * DAY))
        corrected = replace(resume, action="correction", evidence="revision")
        self.commit(pair(3), corrected)
        self.assertEqual(
            self.book.members("2026-12-31", NOW + 2 * DAY)[0]["evidence"], "resume"
        )
        self.assertEqual(
            self.book.members("2026-12-31", NOW + 3 * DAY)[0]["evidence"], "revision"
        )

    def test_directory_failures_never_mutate_active_evidence(self):
        self.commit(pair(), fact())
        before = self.book.export(NOW)
        for body in (
            b"",
            b"\xff",
            sample()[FILES[0]][:-20],
            sample(1)[FILES[0]],
            sample()[FILES[0]].replace(b"|N|N|N", b"|x|N|N"),
        ):
            data = sample()
            data[FILES[0]] = body
            with self.assertRaises(ValueError):
                fetch(data.__getitem__, clock=lambda: NOW)
        with self.assertRaises(Unverified):
            self.commit(pair(1, count=24))
        with self.assertRaises(Unverified):
            download("https://example.test/")
        self.assertEqual(self.book.export(NOW + DAY), before)
        self.assertTrue(self.commit(pair(1), fact(issuer="unconfirmed"))["failures"])

    def test_private_data_cannot_enter_search_or_authorize_a_change(self):
        p = pair()
        trusted = fact(source="sec.filing")
        url = "https://www.sec.gov/Archives/edgar/data/1/example.htm"
        hint = dict(
            event="list",
            old_symbol="",
            new_symbol="AAA",
            market="NASDAQ",
            public_id=trusted.identity,
            effective=trusted.effective,
            url=url,
            uncertain=[],
        )
        candidate = Mock(
            side_effect=[ValueError("refusal"), hint | {"public_id": "wrong"}, hint]
        )
        verify = Mock(return_value=(url, trusted))

        def run(reason, v, at):
            return self.book.review(
                p, "AAA", reason, v, candidate=candidate, verify=verify, now=at
            )

        for reason in ("roll", "permission", "multiplier", "missing_margin", "strike"):
            with self.assertRaises(Unverified):
                run(reason, "v", NOW)
        candidate.assert_not_called()
        self.assertIsNone(run("symbol_reuse", "v1", NOW))
        self.assertIsNone(run("symbol_reuse", "v1", NOW + 1))
        self.assertIsNone(run("symbol_reuse", "v2", NOW + 2))
        self.assertFalse(self.book.members(p.day, NOW + 2))
        self.assertEqual(run("symbol_reuse", "v3", NOW + 3), trusted)
        self.assertEqual(run("symbol_reuse", "v3", NOW + 4), trusted)
        self.assertIsNone(run("symbol_reuse", "v4", NOW + 5))
        self.assertEqual(candidate.call_count, 3)
        self.assertEqual(
            set(candidate.call_args.args[0]), {"symbol", "market", "issuer", "day"}
        )
        self.assertFalse(self.book.members(p.day, NOW + 3))
