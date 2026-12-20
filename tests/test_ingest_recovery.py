"""Fault injection at the one-off handoff, Terminal and archive boundaries."""

from datetime import date
from io import BytesIO
import json
import sqlite3
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import test_market_ingest as original

from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.ingest_archive import publish, read_sessions
from fertile_finance.data_layer.ingest_minutes import (
    MINUTES,
    OPTIONS,
    initialize,
    ledger,
    stamp,
)
from fertile_finance.data_layer.ingest_snapshots import DirectoryError, latest, snapshot
from fertile_finance.data_layer.ingest_universe import roster
from fertile_finance.runtime.ingest import _archive

DAY = original.DAY


class IngestRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.f = original.MarketIngestTests()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()

    def archive(self, *names, follow=False):
        args = SimpleNamespace(
            config=self.f.config,
            series=names,
            limit=1,
            start=None,
            end=None,
            follow=follow,
            release=True,
        )
        return _archive(self.f.base, args, Event())

    def test_identity_across_shards_and_private_sort(self):
        f = self.f

        def shard(name, lines, publisher, instrument):
            header = original.HEADER.rstrip() + ",publisher_id,instrument_id\n"
            return f.private(
                name,
                header
                + "".join(f"{r.rstrip()},{publisher},{instrument}\n" for r in lines),
            )

        first = shard("a.csv", f.lines[:105], 1, 100)

        def seed(last):
            return initialize(
                f.base,
                f.members,
                f.digest,
                DAY,
                "ibkr-approved",
                files=[first, last],
                seed_license="databento-approved",
                price_format="decimal",
            )

        for publisher, instrument in ((2, 100), (1, 101)):
            other = shard("b.csv", f.lines[105:], publisher, instrument)
            with self.assertRaisesRegex(ValueError, "identity"):
                seed(other)
            self.assertFalse((f.base / MINUTES).exists())

        original_row = original.stamp
        seen = set()

        def inspect(value):
            files = list(f.base.glob("*/seed-sort.sqlite"))
            self.assertEqual(len(files), 1)
            seen.add(files[0].stat().st_mode & 0o777)
            return original_row(value)

        with patch("fertile_finance.data_layer.ingest_minutes.stamp", inspect):
            self.assertEqual(seed(shard("c.csv", f.lines[105:], 1, 100))["complete"], 1)
        self.assertEqual(seen, {0o600})
        self.assertEqual(list(f.base.glob("*/seed-sort.sqlite")), [])
        with ledger(f.base, MINUTES) as db:
            self.assertEqual(
                tuple(
                    db.execute(
                        "SELECT publisher_id,instrument_id FROM seed_identity"
                    ).fetchone()
                ),
                (1, 100),
            )

    def legacy(self):
        with ledger(self.f.base, MINUTES, write=True) as db, db:
            row = db.execute("SELECT seed_stats FROM handoff").fetchone()
            stats = json.loads(row[0])
            stats.pop("identity_checked")
            db.execute("UPDATE handoff SET seed_stats=?", (json.dumps(stats),))
            db.execute("DROP TABLE seed_identity")
            return tuple(
                db.execute("SELECT updated_ns,bars,archive FROM jobs").fetchone()
            )

    def test_original_export_can_certify_a_legacy_handoff_without_replacing_bars(self):
        f = self.f
        f.init()
        before = self.legacy()
        self.assertTrue(
            original.coverage(f.base, DAY, DAY)["minutes"]["seed_validation_required"]
        )
        with self.assertRaisesRegex(ValueError, "revalidate"):
            self.archive("seed")
        with self.assertRaisesRegex(ValueError, "revalidate"):
            next(
                read_sessions(
                    f.base,
                    f.history,
                    "TEST.B.NYSE",
                    DAY,
                    DAY,
                    seed="seed",
                    broker="broker",
                )
            )
        self.assertTrue(f.init()["reused"])
        self.assertFalse(
            original.coverage(f.base, DAY, DAY)["minutes"]["seed_validation_required"]
        )
        with ledger(f.base, MINUTES) as db:
            self.assertEqual(
                tuple(
                    db.execute("SELECT updated_ns,bars,archive FROM jobs").fetchone()
                ),
                before,
            )
        self.assertEqual(self.archive("seed")["released"], 1)

    def test_legacy_mixed_seed_cannot_bypass_identity_checks_by_reusing_the_digest(
        self,
    ):
        f = self.f
        header = original.HEADER.rstrip() + ",instrument_id\n"
        f.file.write_text(
            header
            + "".join(f"{line.rstrip()},{i + 1}\n" for i, line in enumerate(f.lines))
        )
        with patch(
            "fertile_finance.data_layer.ingest_minutes._vendor_id", return_value=None
        ):
            f.init()
        self.legacy()
        with self.assertRaisesRegex(ValueError, "identity"):
            f.init()
        self.assertTrue(
            original.coverage(f.base, DAY, DAY)["minutes"]["seed_validation_required"]
        )
        with self.assertRaisesRegex(ValueError, "revalidate"):
            self.archive("seed")

        f.tape()
        report = self.archive("seed", "prints", follow=True)
        self.assertEqual(
            (report["errors"], report["partitions"], report["rows"]), (1, 1, 3)
        )

    def test_review_rebuilds_an_omitted_session_from_its_effective_members(self):
        f = self.f
        f.init()
        before = date(2025, 11, 30)
        day = date(2025, 12, 1)
        with ledger(f.base, MINUTES, write=True) as db, db:
            db.execute("UPDATE handoff SET planned_through='2025-12-02'")
            db.execute("UPDATE listings SET until_day='2025-12-01' WHERE symbol='SYN'")
            db.execute(
                "INSERT INTO listings(symbol,venue,asset,since) VALUES('NEW','ARCA','etf','2025-12-02')"
            )
        for when, expected in [
            (DAY, 0),
            (before, 0),
            (day, 2),
            (day, 0),
            (date(2025, 12, 3), 0),
        ]:
            self.assertEqual(
                original.retry_blocked(f.base, when, "calendar")["requeued"], expected
            )
        with ledger(f.base, MINUTES) as db:
            self.assertEqual(
                [
                    tuple(r)
                    for r in db.execute(
                        "SELECT symbol,expected FROM jobs WHERE source='ibkr' ORDER BY symbol"
                    )
                ],
                [("SYN", 390), ("TEST.B", 390)],
            )

    def test_range_starting_on_weekend_only_requires_its_ibkr_sessions(self):
        f = self.f
        f.init()
        self.legacy()
        f.settings["series"]["broker"]["basis"] = "split_adjusted"
        f.config.write_text(json.dumps(f.settings))
        history = History(f.config)
        start, day = date(2025, 11, 30), date(2025, 12, 1)
        rows = {
            str(m): dict(open="1", high="2", low="1", close="2", volume="200")
            for m in range(571, 961)
        }
        with ledger(f.base, MINUTES, write=True) as db, db:
            db.execute(
                "UPDATE handoff SET through_day=?,planned_through=?",
                (str(start), str(day)),
            )
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,bars,updated_ns)
                VALUES(?,'TEST.B','NYSE','stock',500,'ibkr',390,390,'complete',?,?)""",
                (str(day), json.dumps(rows).encode(), original.time_ns()),
            )
        ((_, minute_bars),) = read_sessions(
            f.base, history, "TEST.B.NYSE", start, day, seed="seed", broker="broker"
        )
        self.assertEqual(len(minute_bars), 390)

    def test_official_other_directory_accepts_only_a_missing_last_footer_column(self):
        primary = self.f.private(
            "listed.txt",
            "Symbol|Security Name|ETF|Test Issue\nONE|Synthetic Common Stock|N|N\n"
            "File Creation Time: 1128202512:01|||\n",
        )
        header = (
            "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|"
            "Test Issue|NASDAQ Symbol\n"
        )
        body = "TWO|Synthetic Fund|P|TWO|Y|100|N|TWO\n"
        stamp_line = "File Creation Time: 1128202518:01"
        short = stamp_line + "||||||\n"
        full = stamp_line + "|||||||\n"
        other = self.f.private("other.txt", header + body + short)
        members, digest, stats = roster(None, primary, other)
        self.assertEqual(set(members), {"ONE", "TWO"})
        self.assertEqual(stats["directory_day"], "2025-11-28")
        other.write_text(header + body + full)
        self.assertEqual(roster(None, primary, other), (members, digest, stats))
        for bad in (
            body,
            body + stamp_line + "|||||\n",
            body + stamp_line + "||||||||\n",
            body + stamp_line + "|hidden|||||\n",
            body + stamp_line + "|||||||hidden\n",
            body + short + short,
            body + short + body,
            body + short.replace("1128", "1126"),
            body + short.replace("18:01", "25:01"),
            body.replace("|N|TWO", "|N") + short,
            body.replace("|N|TWO", "|N|TWO|") + short,
        ):
            with self.subTest(row=bad), self.assertRaises(ValueError):
                other.write_text(header + bad)
                roster(None, primary, other)
        other.write_text(header + body + short)
        primary.write_text(primary.read_text().replace("12:01|||", "12:01||"))
        with self.assertRaises(ValueError):
            roster(None, primary, other)

    def test_reference_dates_and_closed_days(self):
        f = self.f
        first = f.private(
            "listed.txt",
            "Symbol|Security Name|ETF|Test Issue\nONE|Synthetic Common Stock|N|N\n"
            "NOTE|Synthetic Exchange Traded Notes|Y|N\nFile Creation Time: 1128202512:01|||\n",
        )
        other = f.private(
            "other.txt",
            "ACT Symbol|Security Name|ETF|Test Issue|Exchange\nTWO|Synthetic Fund|Y|N|P\n"
            "File Creation Time: 112620251200||||\n",
        )
        with self.assertRaisesRegex(ValueError, "dates"):
            roster(None, first, other)
        other.write_text(other.read_text().replace("11262025", "11282025"))
        members, _, _ = roster(None, first, other)
        self.assertEqual(set(members), {"ONE", "TWO"})
        with self.assertRaises(ValueError):
            stamp("2025-11-28T14:30:00,000000001Z")
        outside = [
            f"2025-11-{d}T14:30:00Z" + f.lines[0][f.lines[0].index(",") :]
            for d in (27, 22)
        ]
        f.file.write_text(original.HEADER + "".join(outside + f.lines))
        self.assertEqual(f.init()["non_rth"], 2)

    def test_unmarked_rebuild_must_agree_with_existing_version(self):
        f = self.f
        f.init()

        def read():
            return next(
                read_sessions(
                    f.base,
                    f.history,
                    "TEST.B.NYSE",
                    DAY,
                    DAY,
                    seed="seed",
                    broker="broker",
                )
            )

        part, records = read()
        f.history.publish(
            part, BytesIO(b"".join(records).replace(b'"1.82"', b'"1.48"'))
        )
        for cold in (False, True):
            if cold:
                f.history.trim(all_cold=True)
            with self.assertRaisesRegex(ValueError, "conflicts"):
                read()

    def test_concurrent_archive_cannot_overwrite_marker_and_release(self):
        f = self.f
        f.init()
        f.settings["series"]["seed"]["version"] = "v2"
        f.config.write_text(json.dumps(f.settings))
        newer = History(f.config)
        send = newer.publish

        def interleave(*args, **kwargs):
            result = send(*args, **kwargs)
            self.assertEqual(publish(f.base, f.history, "seed")["partitions"], 1)
            return result

        with patch.object(newer, "publish", interleave):
            report = publish(f.base, newer, "seed", release=True)
        self.assertEqual((report["errors"], report["released"]), (1, 0))
        with ledger(f.base, MINUTES) as db:
            self.assertIsNotNone(db.execute("SELECT bars FROM jobs").fetchone()[0])

    def test_mounted_directory_replacement_across_restart(self):
        f = self.f
        f.init()
        f.a.rename(f.root / "old-primary")
        f.a.mkdir(mode=0o700)
        for archive in (f.history, History(f.config)):
            result = publish(f.base, archive, "seed", release=True)
            self.assertEqual((result["errors"], result["released"]), (1, 0))
        self.assertEqual(list(f.a.iterdir()), [])

    def test_waiting_for_snapshot_worker_allows_raw_publication(self):
        self.f.tape()
        self.assertEqual(self.archive("chain", "prints", follow=True)["partitions"], 1)

    def test_follow_retries_only_contention_at_open_and_publication(self):
        self.f.init()
        for operation in ("History", "publish"):
            err = sqlite3.OperationalError("busy")
            with patch("fertile_finance.runtime.ingest." + operation, side_effect=err):
                with self.assertRaises(sqlite3.OperationalError):
                    self.archive("seed", follow=True)
                for code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    setattr(err, "sqlite_errorcode", code)
                    self.assertEqual(self.archive("seed", follow=True)["errors"], 1)
                    with self.assertRaises(sqlite3.OperationalError):
                        self.archive("seed")
        self.assertEqual(self.archive("seed", follow=True)["released"], 1)

    def test_two_requested_versions_cannot_share_a_single_marker(self):
        f = self.f
        f.tape()
        series = f.settings["series"]
        series["v2"] = {**series["prints"], "version": "v2"}
        f.config.write_text(json.dumps(f.settings))
        with self.assertRaisesRegex(ValueError, "one version"):
            self.archive("prints", "v2")
        self.assertEqual(list(f.a.iterdir()), [])

    def test_wrong_minute_version_cannot_authorize_release(self):
        self.check_dependency(True)

    def test_lost_minute_backup_cannot_authorize_release(self):
        self.check_dependency(False)

    def check_dependency(self, change):
        f = self.f
        f.tape()
        publish(f.base, f.history, "options")
        f.history.trim(all_cold=True)
        if change:
            f.settings["series"]["options"]["version"] = "v2"
            f.config.write_text(json.dumps(f.settings))
        else:
            (backup,) = f.b.glob("*/*.parquet")
            backup.unlink()
        result = self.archive("options", "prints")
        self.assertEqual((result["released"], result["errors"]), (0, 1))
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 3)
        self.assertEqual(len(list(f.history.read("prints", "SYN", DAY, DAY))), 3)

    def test_corrections_only_do_not_starve_subsequent_underlyings(self):
        f = self.f
        f.tape()
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute("""INSERT INTO prints SELECT day,'ALT',ms,REPLACE(contract,'SYN','ALT'),seq,exchange,40,received_ns,
                json_set(REPLACE(payload,'SYN','ALT'),'$.condition',40) FROM prints WHERE symbol='SYN'""")
            db.execute("""INSERT INTO tape_series SELECT day,'ALT',trades,unpaired,trades,first_ms,last_ms,NULL,NULL
                FROM tape_series WHERE symbol='SYN'""")
        self.assertEqual(self.archive("options", "prints")["errors"], 1)
        self.assertEqual(self.archive("options", "prints")["released"], 1)
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(
                {r[0] for r in db.execute("SELECT symbol FROM prints")}, {"ALT"}
            )
        self.assertEqual(len(list(f.history.read("options", "SYN", DAY, DAY))), 2)

    def collect(self, replies, day=DAY, limit=10, *, backlog=True):
        port, _ = self.f.terminal(replies)
        return snapshot(
            self.f.base,
            port,
            day,
            limit=limit,
            interval_ms=250,
            stop=Event(),
            backlog=backlog,
        )

    def test_malformed_directory_and_date_only_interest_are_retryable(self):
        self.f.tape()
        header = "symbol,expiration,strike,right"
        for text in (header + "\n", header + "\nSYN,2025-11-21,100,C\n"):
            with self.assertRaises(DirectoryError):
                self.collect([(200, text)], backlog=False)
        result = self.collect(
            [
                (
                    200,
                    header
                    + "\nALT,2025-12-19,125,C\nONE,2025-12-19,125,C\nSYN,2025-12-19,125,C\n",
                ),
                (400, "unavailable root"),
                (
                    200,
                    header
                    + ",timestamp,open_interest\nONE,2025-12-19,125,C,2025-11-28,10\n",
                ),
                (472, "no report"),
            ]
        )
        self.assertEqual(
            (result["errors"], result["pending"], result["not_reported"]), (2, 2, 1)
        )

    def test_weeklies_grouped_after_all_siblings_and_follow_finds_skipped_day(self):
        f = self.f
        f.tape()
        header = "symbol,expiration,strike,right"

        def interest(root, time):
            return (
                200,
                header
                + f",timestamp,open_interest\n{root},2025-12-19,125,C,2025-11-28T06:30:00.{time},10\n",
            )

        self.collect(
            [
                (200, header + "\nSPX,2025-12-19,125,C\nSPXW,2025-12-19,125,C\n"),
                interest("SPX", "030"),
            ],
            limit=1,
        )
        self.assertEqual(self.archive("oi")["partitions"], 0)
        self.collect([interest("SPXW", "001")])
        self.assertEqual(self.archive("chain", "oi")["released"], 2)
        f.history.trim(all_cold=True)
        for name in ("chain", "oi"):
            roots = [
                json.loads(raw)["contract"].split(":")[0]
                for raw in f.history.read(name, "SPX", DAY, DAY)
            ]
            self.assertEqual(
                roots, ["SPX", "SPXW"] if name == "chain" else ["SPXW", "SPX"]
            )
        self.collect(
            [(200, header + "\nSYN,2025-12-19,125,C\n"), (472, "no report")],
            day=date(2025, 12, 2),
        )
        self.assertEqual(latest(f.base), date(2025, 12, 1))

    def test_directory_failure_defers_only_one_day_and_allows_pending_interest(self):
        f = self.f
        f.tape()
        from fertile_finance.data_layer.ingest_snapshots import NAME

        (f.base / NAME).touch(mode=0o600)
        self.assertGreaterEqual(latest(f.base), DAY)
        header = "symbol,expiration,strike,right\n"
        self.collect(
            [(200, header + "ABC,2025-12-19,25,C\nSYN,2025-12-19,25,C\n"), (472, "")],
            limit=1,
        )
        result = self.collect([(200, header), (472, "")], day=date(2025, 12, 1))
        self.assertEqual(
            (result["errors"], result["due"], result["directory_pending"]), (1, 0, 1)
        )
        self.assertEqual(latest(f.base), date(2025, 12, 2))

    def test_interrupted_publication_with_one_offline_replica(self):
        f = self.f
        f.init()

        def read():
            return next(
                read_sessions(
                    f.base,
                    f.history,
                    "TEST.B.NYSE",
                    DAY,
                    DAY,
                    seed="seed",
                    broker="broker",
                )
            )

        part, rows = read()
        item = f.history.publish(part, BytesIO(b"".join(rows)))
        f.history.trim(all_cold=True)
        f.a.rename(f.root / "offline")
        self.assertEqual(read()[1], rows)
        with f.history._index() as db, db:
            db.execute("DELETE FROM cache WHERE key=?", (part.key,))
        self.assertEqual(f.history._object(item.key).read_bytes()[:4], b"PAR1")
        original.Mounted(f.b).path(item.key + ".json").unlink()
        with self.assertRaisesRegex(OSError, "confirm unpublished"):
            read()

    def check_legacy_seed_release(self, marked):
        from fertile_finance.data_layer.ingest_archive import _bars

        f = self.f
        f.init()
        (part,) = f.history.window("seed", "TEST.B.NYSE", DAY, DAY)
        with ledger(f.base, MINUTES, write=True) as db, db:
            staged = db.execute("SELECT * FROM jobs").fetchone()
            stamp = db.execute("SELECT imported_ns FROM handoff").fetchone()[0]
            old = b"".join(
                _bars(staged, part.series, part.instrument, stamp, legacy=True)
            )
            self.assertIn(b"historical/databento/", old)
            self.assertNotIn(b"/checked/", old)
            item = f.history.publish(part, BytesIO(old))
            expected = f"{item.key}:{item.sha256}"
            if marked:
                db.execute("UPDATE jobs SET archive=?", (expected,))
        self.legacy()
        self.assertTrue(f.init()["reused"])
        f.history.trim(all_cold=True)
        report = publish(f.base, f.history, "seed", release=True)
        self.assertEqual((report["errors"], report["released"]), (0, 1))
        with ledger(f.base, MINUTES) as db:
            self.assertEqual(
                tuple(db.execute("SELECT archive,bars FROM jobs").fetchone()),
                (expected, None),
            )
        f.history.trim(all_cold=True)
        self.assertEqual(
            b"".join(f.history.read("seed", part.instrument, DAY, DAY)), old
        )

    def test_recertified_marked_seed_release_preserves_legacy_receipt(self):
        self.check_legacy_seed_release(True)

    def test_recertified_unmarked_seed_release_preserves_legacy_receipt(self):
        self.check_legacy_seed_release(False)

    def test_pre_upgrade_receipt_requires_byte_identical_staged_input(self):
        from fertile_finance.data_layer.ingest_archive import _bars
        from time import time_ns

        f = self.f
        f.init()
        f.settings["series"]["broker"]["basis"] = "split_adjusted"
        f.config.write_text(json.dumps(f.settings))
        history = History(f.config)
        day = date(2025, 12, 1)
        (part,) = history.window("broker", "TEST.B.NYSE", day, day)
        rows = {
            str(m): dict(open="12", high="15", low="10", close="11", volume="72")
            for m in range(571, 961)
        }
        with ledger(f.base, MINUTES, write=True) as db, db:
            db.execute(
                """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,bars,updated_ns)
                VALUES(?,'TEST.B','NYSE','stock',500,'ibkr',390,390,'complete',?,?)""",
                (str(day), json.dumps(rows).encode(), time_ns()),
            )
            staged = db.execute("SELECT * FROM jobs WHERE source='ibkr'").fetchone()
            old = b"".join(_bars(staged, part.series, part.instrument, 1, legacy=True))
            item = history.publish(part, BytesIO(old))
            self.assertIn(b"historical/ibkr/", old)
            self.assertNotIn(b"historical/ibkr/500/", old)
        # A crash can leave a signed partition without its staging marker.
        self.assertEqual(publish(f.base, history, "broker")["partitions"], 1)
        history.trim(all_cold=True)
        self.assertEqual(
            publish(f.base, history, "broker", release=True)["released"], 1
        )
        with ledger(f.base, MINUTES) as db:
            record = db.execute(
                "SELECT archive,bars FROM jobs WHERE source='ibkr'"
            ).fetchone()
            self.assertEqual(tuple(record), (f"{item.key}:{item.sha256}", None))
        self.assertEqual(
            b"".join(history.read("broker", part.instrument, day, day)), old
        )

    def seed_individual_roots(self, limit):
        from fertile_finance.data_layer import ingest_snapshots as days

        f = self.f
        f.tape()
        header = "symbol,expiration,strike,right"
        roots = ("SPX", "SPXW")
        self.collect(
            [
                (
                    200,
                    header
                    + "\n"
                    + "".join(f"{root},2025-12-19,125,C\n" for root in roots),
                ),
                *(
                    (
                        200,
                        header
                        + f",timestamp,open_interest\n{root},2025-12-19,125,C,2025-11-28T06:30:00.010,12\n",
                    )
                    for root in roots
                ),
            ]
        )
        # The original writer used one independently signed key per root.
        with (
            patch.object(days, "ROOT_GROUPS", {}),
            patch.object(days, "_UNDERLYING", "root"),
        ):
            for name in ("chain", "oi"):
                rep = days.archive_daily(
                    f.base, f.history, name, limit=limit, release=False
                )
                self.assertEqual(rep["partitions"], limit)
        f.history.trim(all_cold=True)
        return days

    def test_upgraded_per_root_receipts_release_independently_in_original_version(self):
        days = self.seed_individual_roots(2)
        f = self.f
        for name in ("chain", "oi"):
            f.settings["series"][name]["version"] = "v2"
            other = History(f.private("alternate.json", json.dumps(f.settings)))
            self.assertEqual(
                days.archive_daily(f.base, other, name, limit=2, release=True)[
                    "errors"
                ],
                1,
            )
            for _ in range(2):
                rep = self.archive(name)
                self.assertEqual(
                    (rep["released"], rep["errors"], rep["rows"]), (1, 0, 1)
                )
            self.assertEqual(self.archive(name)["released"], 0)
            f.history.trim(all_cold=True)
            for root in ("SPX", "SPXW"):
                (row,) = f.history.read(name, root, DAY, DAY)
                self.assertTrue(json.loads(row)["contract"].startswith(root + ":"))

    def test_partial_per_root_publication_recovers_when_local_marker_was_lost(self):
        days = self.seed_individual_roots(1)
        f = self.f
        with days._store(f.base) as (db, _), db:
            db.execute("UPDATE snapshots SET chain_receipt=NULL,oi_receipt=NULL")
        for name in ("chain", "oi"):
            self.assertEqual(self.archive(name)["released"], 1)
            self.assertEqual(self.archive(name)["released"], 1)
            f.history.trim(all_cold=True)
            for root in ("SPX", "SPXW"):
                self.assertEqual(len(list(f.history.read(name, root, DAY, DAY))), 1)

    def test_one_legacy_index_conflict_does_not_starve_a_verified_weekly_root(self):
        from fertile_finance.data_layer.history_storage import Mounted

        days = self.seed_individual_roots(2)
        f = self.f
        for name in ("chain", "oi"):
            (part,) = f.history.window(name, "SPX", DAY, DAY)
            path = Mounted(f.a).path(part.key + ".json")
            index = path.read_bytes()
            path.write_bytes(b"bad index")
            rep = self.archive(name)
            self.assertEqual((rep["errors"], rep["released"], rep["rows"]), (1, 1, 1))
            with days._store(f.base) as (db, _):
                kept = [
                    row[0]
                    for row in db.execute(
                        f"SELECT root FROM snapshots WHERE {name} IS NOT NULL"
                    )
                ]
                self.assertEqual(kept, ["SPX"])
            path.write_bytes(index)
            self.assertEqual(self.archive(name)["released"], 1)

    def test_bad_legacy_payload_charged_once_then_the_other_root_gets_a_turn(self):
        from fertile_finance.data_layer.history_storage import Mounted

        days = self.seed_individual_roots(1)
        f = self.f
        for name in ("chain", "oi"):
            (part,) = f.history.window(name, "SPX", DAY, DAY)
            with f.history.lease(part) as (_, receipt):
                path = Mounted(f.a).path(receipt.object)
            good = path.read_bytes()
            path.write_bytes(b"broken")
            first = self.archive(name)
            self.assertEqual((first["errors"], first["released"]), (1, 0))
            second = self.archive(name)
            self.assertEqual((second["errors"], second["released"]), (0, 1))
            with days._store(f.base) as (db, _):
                self.assertEqual(
                    [
                        r[0]
                        for r in db.execute(
                            f"SELECT root FROM snapshots WHERE {name} IS NOT NULL"
                        )
                    ],
                    ["SPX"],
                )
            path.write_bytes(good)
            self.assertEqual(self.archive(name)["released"], 1)
            f.history.trim(all_cold=True)
            self.assertEqual(len(list(f.history.read(name, "SPXW", DAY, DAY))), 1)

    def test_two_failing_legacy_roots_cannot_skip_the_next_underlying(self):
        from fertile_finance.data_layer.history_storage import Mounted
        import zlib

        days = self.seed_individual_roots(2)
        f = self.f
        with days._store(f.base) as (db, _), db:
            # The original producer did not have a group cursor.
            db.execute("DELETE FROM archive_progress")
            row = db.execute("SELECT * FROM snapshots WHERE root='SPX'").fetchone()
            body = zlib.decompress(row["chain"]).replace(b"SPX:", b"ZZZ:")
            db.execute(
                """INSERT INTO snapshots(day,root,chain,chain_count,chain_ns,state)
                   VALUES(?, 'ZZZ', ?, 1, ?, 'pending')""",
                (row["day"], zlib.compress(body), row["chain_ns"]),
            )
        for root in ("SPX", "SPXW"):
            (part,) = f.history.window("chain", root, DAY, DAY)
            with f.history.lease(part) as (_, receipt):
                Mounted(f.a).path(receipt.object).write_bytes(b"broken")
        first = days.archive_daily(f.base, f.history, "chain", limit=2, release=True)
        self.assertEqual((first["errors"], first["released"]), (2, 0))
        second = days.archive_daily(f.base, f.history, "chain", limit=2, release=True)
        self.assertEqual((second["errors"], second["released"]), (1, 1))
        self.assertEqual(len(list(f.history.read("chain", "ZZZ", DAY, DAY))), 1)

    def replacement(self):
        f = self.f
        mounts = (f.root / "new-primary", f.root / "new-backup")
        for path in mounts:
            path.mkdir(mode=0o700)
        f.settings.update(
            storage=dict(primary=str(mounts[0]), backup=str(mounts[1])),
            cache=str(f.root / "empty-cache"),
        )
        f.config.write_text(json.dumps(f.settings))
        return History(f.config), mounts

    def test_replacement_mounts_cannot_publish_unverified_changed_prints(self):
        f = self.f
        f.tape()
        self.assertEqual(publish(f.base, f.history, "prints")["rows"], 3)
        f.history.trim(all_cold=True)
        new, mounts = self.replacement()
        with ledger(f.base, OPTIONS, write=True) as db, db:
            prior = db.execute("SELECT payload FROM prints WHERE seq=1").fetchone()[0]
            db.execute(
                "UPDATE prints SET payload=json_set(payload,'$.price','1.15') WHERE seq=1"
            )
        rep = publish(f.base, new, "prints", release=True)
        self.assertEqual((rep["released"], rep["errors"]), (0, 1))
        self.assertTrue(all(not list(path.iterdir()) for path in mounts))
        self.assertEqual(new.status()["partitions"], 0)
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute("UPDATE prints SET payload=? WHERE seq=1", (prior,))
        self.assertEqual(publish(f.base, new, "prints", release=True)["released"], 1)
        self.assertEqual(
            list(new.read("prints", "SYN", DAY, DAY)),
            list(f.history.read("prints", "SYN", DAY, DAY)),
        )

    def test_replacement_mounts_require_exact_previous_snapshot_markers(self):
        days = self.seed_individual_roots(2)
        f = self.f
        new, mounts = self.replacement()
        with days._store(f.base) as (db, _), db:
            db.execute("UPDATE snapshots SET chain_ns=chain_ns+1,oi_ns=oi_ns+1")
        for name in ("chain", "oi"):
            rep = days.archive_daily(f.base, new, name, limit=10, release=True)
            self.assertEqual((rep["errors"], rep["released"]), (2, 0))
        self.assertTrue(all(not list(path.iterdir()) for path in mounts))
        self.assertEqual(new.status()["partitions"], 0)
        with days._store(f.base) as (db, _), db:
            db.execute("UPDATE snapshots SET chain_ns=chain_ns-1,oi_ns=oi_ns-1")
        for name in ("chain", "oi"):
            self.assertEqual(
                days.archive_daily(f.base, new, name, limit=10, release=True)[
                    "released"
                ],
                2,
            )

    def test_replacement_mounts_repair_only_original_minute_payload(self):
        f = self.f
        f.init()
        self.assertEqual(publish(f.base, f.history, "seed")["rows"], 210)
        f.history.trim(all_cold=True)
        new, mounts = self.replacement()
        with ledger(f.base, MINUTES, write=True) as db, db:
            db.execute("UPDATE jobs SET updated_ns=updated_ns+1")
        self.assertEqual(publish(f.base, new, "seed", release=True)["errors"], 1)
        self.assertTrue(all(not list(path.iterdir()) for path in mounts))
        with ledger(f.base, MINUTES, write=True) as db, db:
            db.execute("UPDATE jobs SET updated_ns=updated_ns-1")
        self.assertEqual(publish(f.base, new, "seed", release=True)["released"], 1)
        self.assertEqual(
            list(new.read("seed", "TEST.B.NYSE", DAY, DAY)),
            list(f.history.read("seed", "TEST.B.NYSE", DAY, DAY)),
        )

    def simultaneous_prints(self):
        f = self.f
        f.tape()
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute(
                """UPDATE prints SET payload=json_set(payload,
                   '$.price','1.10','$.stream_start_ns',received_ns-10,
                   '$.trade_order',2,'$.quote.quote_order',1) WHERE seq=1"""
            )
            db.execute(
                """INSERT INTO prints SELECT day,symbol,ms,contract,-19,4,condition,received_ns,
                json_set(payload,'$.sequence',-19,'$.exchange',4,'$.price','1.20','$.trade_order',3)
                FROM prints WHERE seq=1"""
            )
            db.execute("UPDATE tape_series SET trades=4")

    def test_same_ms_cross_exchange_minute_uses_stream_order_and_preserves_raw_keys(
        self,
    ):
        self.simultaneous_prints()
        f = self.f
        self.assertEqual(self.archive("options", "prints")["released"], 1)
        bars = [
            json.loads(raw)["payload"]
            for raw in f.history.read("options", "SYN", DAY, DAY)
        ]
        self.assertEqual(
            (bars[0]["open"], bars[0]["close"], bars[0]["volume"]),
            ("1.10", "1.20", "6"),
        )
        tape = [
            json.loads(raw)["payload"]
            for raw in f.history.read("prints", "SYN", DAY, DAY)
        ]
        self.assertEqual(
            [(p["sequence"], p["trade_order"]) for p in tape[:2]], [(-19, 3), (1, 2)]
        )

    def test_sequence_order_minute_restores_exact_signed_bytes_after_a_lost_marker(
        self,
    ):
        from fertile_finance.data_layer.ingest_archive import _aggregates

        self.simultaneous_prints()
        f = self.f
        (part,) = f.history.window("options", "SYN", DAY, DAY)
        with ledger(f.base, OPTIONS) as db:
            body = b"".join(_aggregates(db, part.series, "SYN", DAY, 4, legacy=True))
        expected = f.history.publish(part, BytesIO(body))
        self.assertEqual(json.loads(body.splitlines()[0])["payload"]["open"], "1.20")
        f.history.trim(all_cold=True)
        self.assertEqual(publish(f.base, f.history, "options")["partitions"], 1)
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(
                db.execute("SELECT minute_archive FROM tape_series").fetchone()[0],
                f"{part.key}:{expected.sha256}",
            )
        new, _ = self.replacement()
        self.assertEqual(self.archive("options", "prints")["released"], 1)
        new.trim(all_cold=True)
        with new.lease(part) as (_, restored):
            self.assertEqual(expected, restored)

    def test_projection_sees_atomic_release_and_can_restore_unread_revisions(self):
        from fertile_finance.data_layer.option_history import collect
        from fertile_finance.data_layer.option_history.restore import restore
        from fertile_finance.data_layer.option_history.store import Settings, research

        f = self.f
        f.tape()
        cfg = Settings("thetadata-approved", ("SYN",))
        pages = collect._pages

        def release(*args):
            self.assertEqual(
                publish(f.base, f.history, "prints", release=True)["released"], 1
            )
            return pages(*args)

        with research(f.base, cfg, write=True) as db:
            with patch.object(collect, "_pages", release):
                self.assertEqual(collect.read_live(db, cfg, f.base, DAY, "SYN"), 0)
            self.assertEqual(
                db.execute("SELECT released FROM source_days").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM revisions").fetchone()[0], 0
            )
            self.assertEqual(db.execute("SELECT COUNT(*) FROM pairs").fetchone()[0], 0)
            f.history.trim(all_cold=True)
            restore(db, cfg, f.base, f.history, "prints", DAY, "SYN", Event())
            self.assertGreater(
                db.execute("SELECT COUNT(*) FROM pairs").fetchone()[0], 0
            )
            self.assertEqual(collect.read_live(db, cfg, f.base, DAY, "SYN"), 0)

    def test_projection_keeps_one_wal_snapshot_when_release_splits_two_pages(self):
        from fertile_finance.data_layer.option_history import collect
        from fertile_finance.data_layer.option_history.store import Settings, research

        f = self.f
        f.tape()
        with ledger(f.base, OPTIONS, write=True) as tape, tape:
            tape.execute("PRAGMA journal_mode=WAL")
            tape.executemany(
                """INSERT INTO prints SELECT day,symbol,ms,contract,?,exchange,condition,received_ns,
                json_set(payload,'$.sequence',?) FROM prints WHERE seq=1""",
                [(n, n) for n in range(4, 2052)],
            )
            tape.execute("UPDATE tape_series SET trades=trades+2048")
        cfg = Settings("thetadata-approved", ("SYN",))
        pages = collect._pages

        def release(*args):
            for index, row in enumerate(pages(*args), 1):
                yield row
                if index == 2048:
                    self.assertEqual(
                        publish(f.base, f.history, "prints", release=True)["released"],
                        1,
                    )

        with research(f.base, cfg, write=True) as db:
            with patch.object(collect, "_pages", release):
                # Two original trades are in the regular session.
                self.assertEqual(collect.read_live(db, cfg, f.base, DAY, "SYN"), 2050)
            self.assertEqual(
                db.execute("SELECT released FROM source_days").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM pairs").fetchone()[0], 2050
            )

    def test_unmarked_tape_loss_during_projection_still_refuses_the_span(self):
        from fertile_finance.data_layer.option_history import collect
        from fertile_finance.data_layer.option_history.store import Settings, research

        f = self.f
        f.tape()
        cfg = Settings("thetadata-approved", ("SYN",))
        pages = collect._pages

        def lose(*args):
            with ledger(f.base, OPTIONS, write=True) as db, db:
                db.execute("DELETE FROM prints")
            return pages(*args)

        with research(f.base, cfg, write=True) as db:
            with patch.object(collect, "_pages", lose):
                with self.assertRaisesRegex(ValueError, "tape changed"):
                    collect.read_live(db, cfg, f.base, DAY, "SYN")
            self.assertEqual(
                db.execute("SELECT released FROM source_days").fetchone()[0], 0
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM revisions").fetchone()[0], 0
            )

    def test_empty_replacement_stores_rebuild_the_exact_selected_minute_version(self):
        f = self.f
        f.tape()
        for name in ("options", "prints"):
            self.assertEqual(publish(f.base, f.history, name)["partitions"], 1)
        f.history.trim(all_cold=True)
        new, _ = self.replacement()
        rep = self.archive("options", "prints")
        self.assertEqual(rep, dict(partitions=2, errors=0, rows=5, released=1))
        for name in ("options", "prints"):
            new.trim(all_cold=True)
            self.assertEqual(
                list(new.read(name, "SYN", DAY, DAY)),
                list(f.history.read(name, "SYN", DAY, DAY)),
            )

    def test_rebuilding_and_first_publication_share_one_minute_series_limit(self):
        f = self.f
        f.tape()
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute("""INSERT INTO prints SELECT day,'ZZZ',ms,REPLACE(contract,'SYN','ZZZ'),seq,exchange,condition,received_ns,
                REPLACE(payload,'SYN','ZZZ') FROM prints WHERE symbol='SYN'""")
            db.execute("""INSERT INTO tape_series SELECT day,'ZZZ',trades,unpaired,corrections,first_ms,last_ms,NULL,NULL
                FROM tape_series WHERE symbol='SYN'""")
        self.assertEqual(
            publish(f.base, f.history, "options", limit=1)["partitions"], 1
        )
        new, _ = self.replacement()
        first = self.archive("options", "prints")
        self.assertEqual(first, dict(errors=0, partitions=2, rows=5, released=0))
        (part,) = new.window("options", "SYN", DAY, DAY)
        self.assertFalse(new.published(part))
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 6)
        for _ in range(2):
            result = self.archive("options", "prints")
            self.assertEqual((result["errors"], result["released"]), (0, 1))
            self.assertLessEqual(result["partitions"], 2)
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 0)
        for root in ("SYN", "ZZZ"):
            self.assertEqual(len(list(new.read("options", root, DAY, DAY))), 2)
            self.assertEqual(len(list(new.read("prints", root, DAY, DAY))), 3)

    def test_a_changed_minute_cannot_be_rebuilt_on_empty_storage(self):
        f = self.f
        f.tape()
        self.assertEqual(publish(f.base, f.history, "options")["rows"], 2)
        new, _ = self.replacement()
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute(
                "UPDATE prints SET payload=json_set(payload,'$.size',4) WHERE seq=1"
            )
        rep = self.archive("options", "prints")
        self.assertEqual((rep["errors"], rep["released"]), (1, 0))
        (part,) = new.window("options", "SYN", DAY, DAY)
        self.assertFalse(new.published(part))
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 3)

    def test_derivative_requires_two_confirmed_missing_indexes_to_rebuild(self):
        from fertile_finance.data_layer.history_storage import Mounted

        f = self.f
        f.tape()
        self.assertEqual(publish(f.base, f.history, "options")["rows"], 2)
        (part,) = f.history.window("options", "SYN", DAY, DAY)
        a, b = (Mounted(root).path(part.key + ".json") for root in (f.a, f.b))
        old = a.read_bytes()
        a.unlink()
        first = self.archive("options", "prints")
        self.assertEqual((first["released"], first["errors"]), (0, 1))
        self.assertFalse(a.exists())
        with ledger(f.base, OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM prints").fetchone()[0], 3)
        b.unlink()
        # The cache is deliberately still hot. Only the remote pair can
        # establish whether the old derivative needs reconstruction.
        rep = self.archive("options", "prints")
        self.assertEqual((rep["released"], rep["errors"]), (1, 0))
        self.assertEqual((a.read_bytes(), b.read_bytes()), (old, old))

    def test_a_racing_ledger_commit_does_not_refund_a_remote_publication(self):
        f = self.f
        f.tape()
        self.assertEqual(publish(f.base, f.history, "options")["partitions"], 1)
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute("""INSERT INTO prints SELECT day,'ZZZ',ms,REPLACE(contract,'SYN','ZZZ'),seq,exchange,condition,received_ns,
                REPLACE(payload,'SYN','ZZZ') FROM prints WHERE symbol='SYN'""")
            db.execute("""INSERT INTO tape_series SELECT day,'ZZZ',trades,unpaired,corrections,first_ms,last_ms,NULL,NULL
                FROM tape_series WHERE symbol='SYN'""")
        new, _ = self.replacement()
        original_publish = History.publish

        def race(history, part, *args, **kwargs):
            receipt = original_publish(history, part, *args, **kwargs)
            if part.series.channel == "option.1m" and part.instrument == "ZZZ":
                with ledger(f.base, OPTIONS, write=True) as db, db:
                    db.execute(
                        "UPDATE tape_series SET minute_archive=? WHERE symbol='ZZZ'",
                        (f"{receipt.key}:{receipt.sha256}",),
                    )
            return receipt

        with patch.object(History, "publish", race):
            first = self.archive("options", "prints")
        self.assertEqual((first["errors"], first["released"]), (1, 0))
        for root, expected in (("ZZZ", True), ("SYN", False)):
            (part,) = new.window("options", root, DAY, DAY)
            self.assertEqual(new.published(part), expected)
        self.assertEqual(
            sum(self.archive("options", "prints")["released"] for _ in range(2)), 2
        )

    def test_an_empty_new_minute_page_cannot_starve_verified_repairs(self):
        f = self.f
        f.tape()
        self.assertEqual(publish(f.base, f.history, "options")["partitions"], 1)
        with ledger(f.base, OPTIONS, write=True) as db, db:
            db.execute("""INSERT INTO prints SELECT day,'ZZZ',ms,REPLACE(contract,'SYN','ZZZ'),seq,exchange,40,received_ns,
                json_set(REPLACE(payload,'SYN','ZZZ'),'$.condition',40) FROM prints WHERE symbol='SYN'""")
            db.execute("""INSERT INTO tape_series SELECT day,'ZZZ',trades,unpaired,trades,first_ms,last_ms,NULL,NULL
                FROM tape_series WHERE symbol='SYN'""")
        self.replacement()
        result = self.archive("options", "prints")
        self.assertEqual(
            (result["errors"], result["released"], result["rows"]), (1, 1, 5)
        )
