"""Approved internal source resolution, replay clocks and publisher evidence."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.data_layer.research_drive_snapshot import (
    RemoteSnapshotIntegrityError,
    SnapshotLicenseGateError,
)
from fertile_finance.runtime import unified
from fertile_finance.runtime.lab_files import digest, encode
from fertile_finance.runtime.unified import Workspace, data
from fertile_finance.runtime.unified.cleaning import location, publish_cleaning
from fertile_finance.runtime.unified.data import (
    DAY,
    INDEX,
    Query,
    from_pin,
    parse_utc,
    utc,
)
from unified_fixture import seed, source, START


class Sources(unittest.TestCase):
    def directory(self):
        return Path(self.enterContext(TemporaryDirectory())).resolve()

    def setUp(self):
        self.root = self.directory()
        self.ws = Workspace(self.root)

    def test_no_ambient_directory_and_exact_version(self):
        with self.assertRaises(FileNotFoundError):
            self.ws.datasets()
        seed(self.root, version="1")
        seed(self.root, version="2")
        self.assertEqual(len(self.ws.datasets()), 2)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.ws.source("synthetic/asset", "SYNTH")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            Query(self.ws.transport, source(version=None))
        s = self.ws.source("synthetic/asset", "SYNTH", version="2")
        q = Query(self.ws.transport, s)
        self.assertEqual(q.request.version, "2")
        self.assertEqual(self.ws.query(s).pin(), q.pin())
        self.assertEqual(
            self.ws.query(s).estimate()["row_basis"], "partition_scan_upper_bound"
        )
        self.assertEqual(s.digest, q.ref.digest)
        self.assertEqual(from_pin(self.ws.transport, q.pin()).pin(), q.pin())
        with self.assertRaises(ValueError):
            Query(self.ws.transport, replace(s, version=2))
        with self.assertRaises(ValueError):
            Query(self.ws.transport, replace(s, digest="sha256:" + "c" * 64))

    def test_delivery_root_requires_exact_market_contract_and_local_catalog(self):
        root = "option:TEMP:OPRA"
        contract = root.upper() + ":2026-01-16:123.500:C"
        details = dict(
            kind="dataset_options",
            version="1",
            digest="sha256:" + "a" * 64,
            domain="feeds/market/" + "c" * 64,
            frequency="1d",
            start="2021-01-01",
            end="2021-01-10",
            instruments=[contract],
        )
        # A missing local contract cannot be supplied by another partition or publisher.
        for change in [
            dict(domain="examples/market/" + "c" * 64),
            dict(domain="feeds/market/pending"),
            dict(instruments=[contract.replace("TEMP:", "TEMPW:")]),
            dict(instruments=[contract.replace("OPRA", "XNAS")]),
            dict(kind="dataset_bars"),
            dict(instruments=[root.upper() + ":bad"]),
            dict(instruments=[root.upper() + ":2026-01-16::C"]),
            dict(instruments=[], partial=True),
        ]:
            entry = dict(details, **change)
            with (
                self.subTest(change=change),
                patch.object(self.ws, "datasets", return_value=[entry]),
            ):
                with self.assertRaisesRegex(ValueError, "missing or ambiguous domain"):
                    self.ws.source(entry["domain"], root)
        more = dict(details, version="2", digest="sha256:" + "b" * 64)
        with patch.object(self.ws, "datasets", return_value=[details, more]):
            with self.assertRaisesRegex(ValueError, "missing or ambiguous domain"):
                self.ws.source(details["domain"], root)

    def test_projection_and_time_cut(self):
        seed(self.root, n=42)
        q = Query(
            self.ws.transport,
            source(fields=("close",), as_of=utc(START + DAY * 12 - 1)),
        )
        self.assertEqual(q.fields, ("close_px",))
        self.assertEqual(len(q.rows()), 12)
        self.assertIsInstance(q.rows()[0]["close_px"], Decimal)
        self.assertEqual(q.estimate()["recommended_venue"], "local_worker")
        self.assertIn("no hosted permission", q.estimate()["reasons"])
        with self.assertRaisesRegex(ValueError, "OHLCV"):
            q.bars()
        projected = self.ws.audit(q.request, observations=True)["verified_slice"]
        self.assertEqual(projected["usage"], "observations_only")
        self.assertEqual(projected["rows"], 12)
        self.assertNotIn("ohlcv", projected["checks"])
        for args in (
            dict(fields=("unknown",)),
            dict(frequency="1m"),
            dict(clock="latest"),
            dict(start="2021-01-02", end="2021-01-01"),
        ):
            with self.assertRaises(ValueError):
                Query(self.ws.transport, source(**args))

    def test_legacy_index_pins_without_volume_keep_their_identity(self):
        def no_volume(rows):
            for row in rows:
                row["volume_qty"] = None

        instrument = "index:SPX:CBOE"
        seed(self.root, n=3, instrument=instrument, mutate=no_volume)
        self.assertEqual(self.ws.datasets()[0]["instruments"], [instrument])
        old = self.ws.source("synthetic/asset", instrument.upper())
        old_pin = self.ws.query(old).pin()
        query = from_pin(self.ws.transport, old_pin)
        self.assertEqual(query.pin()["instrument"], instrument.upper())
        self.assertEqual(len(query.sessions()), 3)
        self.assertIsNone(query.bars()[0]["volume"])
        self.assertFalse(query.may_display_close())
        self.assertEqual(query.estimate()["recommended_venue"], "local_worker")

    def test_replay_requires_explicit_public_clock_for_backfills(self):
        seed(self.root, n=25, clock_delay=2 * DAY)
        with self.assertRaisesRegex(ValueError, "late"):
            self.ws.audit(source())
        audit = self.ws.audit(source(clock="public"))
        self.assertEqual(audit["verified_slice"]["visible_before_receipt"], 25)
        self.assertEqual(audit["verified_slice"]["annual_periods"], 365)
        self.assertEqual(audit["certificate"], "not_supplied")
        with self.assertRaisesRegex(ValueError, "cleaning evidence"):
            self.ws.audit(source(clock="public"), require_cleaning=True)

    def test_calendar_and_revision_continuity(self):
        for mutate in (
            lambda rows: rows.pop(7),
            lambda rows: rows[-2].update(corporate_action_revision="changed"),
        ):
            root = self.directory()
            seed(root, n=22, mutate=mutate)
            with self.assertRaisesRegex(ValueError, "missing|revision"):
                Workspace(root).audit(source())

    def test_actual_next_exchange_open_is_an_exclusive_boundary(self):
        for calendar, first, last, opening in (
            (
                "XNYS",
                "2025-01-13T21:00:00Z",
                "2025-01-14T21:00:00Z",
                "2025-01-14T14:30:00Z",
            ),
            (
                "XNYS",
                "2025-03-07T21:00:00Z",
                "2025-03-10T20:00:00Z",
                "2025-03-10T13:30:00Z",
            ),
            (
                "XNYS",
                "2025-07-03T17:00:00Z",
                "2025-07-07T20:00:00Z",
                "2025-07-07T13:30:00Z",
            ),
            (
                "CMES",
                "2025-01-13T22:00:00Z",
                "2025-01-14T22:00:00Z",
                "2025-01-13T23:00:00Z",
            ),
            (
                "CMES",
                "2025-01-17T22:00:00Z",
                "2025-01-20T18:00:00Z",
                "2025-01-19T23:00:00Z",
            ),
        ):
            for offset in (-1, 0, 1):
                with self.subTest(first=first, offset=offset):

                    def adjust(rows):
                        for row, at in zip(rows, (first, last), strict=True):
                            stamp = parse_utc(at)
                            row.update(
                                calendar=calendar,
                                exchange_ts_ns=stamp,
                                first_available_ts_ns=stamp,
                                recorded_ts_ns=stamp,
                            )
                        rows[0]["recorded_ts_ns"] = parse_utc(opening) + offset

                    root = self.directory()
                    seed(root, n=2, mutate=adjust)
                    ws = Workspace(root)
                    s = ws.source("synthetic/asset", "SYNTH")
                    if offset < 0:
                        self.assertEqual(
                            ws.audit(s)["verified_slice"]["late_for_next_open"], 0
                        )
                    else:
                        with self.assertRaisesRegex(ValueError, "late"):
                            ws.audit(s)
                    sample = ws.audit(s, observations=True)["verified_slice"]
                    self.assertEqual(sample["usage"], "observations_only")
                    self.assertEqual(sample["late_for_next_open"], int(offset >= 0))
                    self.assertEqual(sample["received_after_event"], 1)

    def test_observation_audit_and_import_still_check_complete_bars(self):
        for mutate in (
            lambda rows: rows.pop(7),
            lambda rows: rows[7].update(corporate_action_revision="new"),
            lambda rows: rows[7].update(low_px=Decimal("0")),
        ):
            root = self.directory()
            ws = Workspace(root)
            m = seed(root, n=23, mutate=mutate, clock_delay=DAY).dev_manifest
            assert m is not None
            publish_cleaning(
                ws.transport,
                m,
                input_rows=sum(p.row_count for p in m.partitions),
                excluded={},
                checks=["synthetic"],
                input_sha256="1" * 64,
            )
            s = ws.source("synthetic/asset", "SYNTH")
            with self.assertRaisesRegex(ValueError, "missing|revision|OHLC"):
                ws.audit(s, observations=True, require_cleaning=True)
            dest = Workspace(self.directory())
            with self.assertRaisesRegex(ValueError, "missing|revision|OHLC"):
                dest.mirror(ws.transport, [s], observations=True)
            self.assertFalse((dest.root / "dev" / INDEX).exists())

    def test_verified_object_cannot_be_modified(self):
        m = seed(self.root, n=30).dev_manifest
        assert m is not None
        p = self.root / "dev" / m.partitions[0].relpath
        p.write_bytes(b"x" * len(p.read_bytes()))
        with self.assertRaises(RemoteSnapshotIntegrityError):
            self.ws.audit(source())

    def test_mirror_requires_budget_matches_counts_and_is_idempotent(self):
        m = seed(self.root, n=51).dev_manifest
        fields = dict(
            input_rows=52,
            excluded={"duplicate": 1},
            checks=["checked uniqueness"],
            input_sha256="8" * 64,
        )
        with self.assertRaisesRegex(ValueError, "counts"):
            publish_cleaning(self.ws.transport, m, **{**fields, "input_rows": 53})
        key = publish_cleaning(self.ws.transport, m, **fields)
        s = self.ws.source("synthetic/asset", "SYNTH")
        self.assertEqual(s.cleaning_sha256, key)
        dest = Workspace(self.directory())
        with self.assertRaisesRegex(ValueError, "budget"):
            dest.mirror(self.ws.transport, [s], max_bytes=1)
        with self.assertRaisesRegex(ValueError, "resolve"):
            dest.mirror(self.ws.transport, [source()])
        self.assertFalse((dest.root / "dev" / INDEX).exists())
        results = dest.mirror(self.ws.transport, [s])
        self.assertEqual(dest.mirror(self.ws.transport, [s]), results)
        self.assertEqual(dest.audit(s, expected_cleaning=key), results[0])
        self.assertEqual(results[0]["cleaning"]["excluded"], {"duplicate": 1})
        self.assertEqual(results[0]["verified_slice"]["rows"], 51)
        with self.assertRaisesRegex(ValueError, "unexpected cleaning"):
            dest.audit(s, expected_cleaning="7" * 64)
        q = Query(dest.transport, s)
        report = results[0]["cleaning"]
        self.assertEqual(digest(report), key)
        (dest.root / "dev" / location(q.ref)).write_bytes(
            encode(dict(report, checks=["different"]))
        )
        with self.assertRaisesRegex(ValueError, "changed cleaning"):
            q.recheck()

    def test_unverified_bytes_never_install_index(self):
        m = seed(self.root, n=31).dev_manifest
        s = self.ws.source("synthetic/asset", "SYNTH")
        dest = Workspace(self.directory())
        with self.assertRaisesRegex(ValueError, "missing cleaning"):
            dest.mirror(self.ws.transport, [s])
        assert m is not None
        p = self.root / "dev" / m.partitions[0].relpath
        p.write_bytes(b"x" * len(p.read_bytes()))
        with self.assertRaisesRegex(ValueError, "partition digest"):
            dest.mirror(self.ws.transport, [s], require_cleaning=False)
        self.assertFalse((dest.root / "dev" / INDEX).exists())

    def test_named_symbol_and_development_index_only(self):
        seed(self.root, n=15)
        with self.assertRaisesRegex(ValueError, "missing"):
            self.ws.source("synthetic/asset", "OTHER")
        from fertile_finance.core.research_plan import encode as pack, decode

        f = self.root / "dev" / INDEX
        o = decode(f.read_bytes())
        next(iter(o["datasets"].values()))["visibility_partition"] = "holdout"
        f.write_bytes(pack(o))
        with self.assertRaisesRegex(ValueError, "non-development"):
            self.ws.datasets()

    def test_partition_budget_is_exact_union_and_cache_is_verified(self):
        from unittest.mock import patch

        manifest = seed(self.root).dev_manifest
        assert manifest is not None
        remote = self.ws.transport
        publish_cleaning(
            remote,
            manifest,
            input_rows=362,
            excluded={},
            checks=["calendar"],
            input_sha256="1" * 64,
        )
        full = self.ws.source("synthetic/asset", "SYNTH")
        first = replace(full, end="2021-01-05")
        middle = replace(full, start="2021-04-20", end="2021-04-22")
        dest = Workspace(self.directory())
        scan = self.ws.query(first).estimate()
        self.assertEqual(scan["partitions"], 1)
        self.assertLess(scan["first_transfer_bytes"], scan["full_object_bytes"])
        cost = dest.estimate_mirror(remote, [first, first])
        self.assertEqual(cost["transfer_bytes"], scan["bytes"])
        with patch.object(remote, "get_bytes", wraps=remote.get_bytes) as get:
            with self.assertRaisesRegex(ValueError, "budget"):
                dest.mirror(remote, [first], max_bytes=cost["transfer_bytes"] - 1)
            result = dest.mirror(remote, [first], max_bytes=cost["transfer_bytes"])
            self.assertEqual(result[0]["verified_slice"]["rows"], 5)
            self.assertEqual(result[0]["cleaning"]["output_rows"], 362)
            self.assertEqual(dest.query(first).rows(), self.ws.query(first).rows())
            self.assertTrue(dest.datasets()[0]["partial"])
            self.assertEqual(dest.datasets()[0]["partitions"], 1)
            with self.assertRaisesRegex(ValueError, "missing local partitions"):
                dest.query(full)
            self.assertEqual(dest.estimate_mirror(remote, [first])["transfer_bytes"], 0)
            dest.mirror(remote, [first], max_bytes=0)
            reads = [
                args[0][0]
                for args in get.call_args_list
                if args[0][0].startswith("partitions/")
            ]
            self.assertEqual(reads, [manifest.partitions[0].relpath])
        self.assertEqual(
            dest.estimate_mirror(remote, [first, middle])["transfer_bytes"],
            self.ws.query(middle).estimate()["bytes"],
        )
        dest.mirror(remote, [middle])
        self.assertEqual(len(dest.query(first).rows()), 5)
        self.assertEqual(dest.datasets()[0]["partitions"], 2)
        dest.mirror(remote, [full])
        self.assertFalse(dest.datasets()[0]["partial"])
        self.assertEqual(len(dest.query(full).rows()), 362)
        self.assertEqual(dest.estimate_mirror(remote, [full])["transfer_bytes"], 0)
        cached = dest.root / "dev" / manifest.partitions[0].relpath
        cached.write_bytes(b"?" * cached.stat().st_size)
        with self.assertRaisesRegex(ValueError, "digest"):
            dest.mirror(remote, [first], max_bytes=0)

    def test_partial_cache_failure_never_advertises_missing_range(self):
        manifest = seed(self.root).dev_manifest
        assert manifest is not None
        src = self.ws.source("synthetic/asset", "SYNTH")
        first = replace(src, end="2021-01-05")
        dest = Workspace(self.directory())
        dest.mirror(self.ws.transport, [first], require_cleaning=False)
        index = dest.root / "dev" / INDEX
        saved = index.read_bytes()
        part = self.root / "dev" / manifest.partitions[-1].relpath
        part.write_bytes(b"x" * part.stat().st_size)
        with self.assertRaisesRegex(ValueError, "digest"):
            dest.mirror(self.ws.transport, [src], require_cleaning=False)
        self.assertEqual(index.read_bytes(), saved)
        self.assertEqual(len(dest.query(first).rows()), 5)


class MinuteCalendar(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)

    def _minutes(
        self, *, late=False, gap=False, version="1", market=False, recorded=None
    ):
        from fertile_finance.runtime.unified.data import MINUTE, parse_utc

        def alter(rows):
            opening = parse_utc("2021-11-26T14:30:00Z") if market else START
            for i, row in enumerate(rows):
                stamp = opening + (i + 1) * MINUTE
                row.update(
                    exchange_ts_ns=stamp,
                    first_available_ts_ns=stamp,
                    recorded_ts_ns=stamp + (DAY if late else 0),
                    calendar="XNYS" if market else "UTC",
                )
            if gap:
                rows.pop(28)
            if recorded is not None:
                index, received = recorded
                rows[index]["recorded_ts_ns"] = received

        seed(self.root, n=210, frequency="1m", mutate=alter, version=version)
        return source(frequency="1m", version=version)

    def test_frequency_must_resolve_to_one_matching_object(self):
        self._minutes(version="1")
        seed(self.root, n=4, version="2")
        key = ("synthetic/asset", "SYNTH")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.ws.source(*key)
        daily = self.ws.source(*key, frequency="1d")
        minute = self.ws.source(*key, frequency="1m")
        self.assertEqual((daily.version, minute.version), ("2", "1"))
        self.assertEqual(len(self.ws.query(daily).sessions()), 4)
        self.assertEqual(len(self.ws.query(minute).sessions(minute=True)), 210)
        with self.assertRaises(ValueError):
            self.ws.source(*key, frequency="1m", digest=daily.digest)
        self._minutes(version="3")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.ws.source(*key, frequency="1m")
        self.assertEqual(
            self.ws.source(*key, frequency="1m", digest=minute.digest), minute
        )

    def test_closing_minute_uses_next_session_and_interior_bars_do_not(self):
        opening = parse_utc("2021-11-29T14:30:00Z")
        penultimate = parse_utc("2021-11-26T17:59:00Z")
        for i, (index, arrival, late) in enumerate(
            ((-1, opening - 1, 0), (-1, opening, 1), (-2, penultimate + 1, 1))
        ):
            with self.subTest(index=index, arrival=arrival):
                s = self._minutes(
                    version=str(i + 1), market=True, recorded=(index, arrival)
                )
                facts = self.ws.audit(s)["verified_slice"]
                self.assertEqual(facts["late_for_next_open"], late)
                self.assertEqual(facts["received_after_event"], 1)
                if late:
                    self.assertEqual(facts["usage"], "observations_only")
                    with self.assertRaisesRegex(ValueError, "late"):
                        self.ws.query(s).sessions(minute=True)
                else:
                    self.assertEqual(facts["usage"], "audit_before_backtest")
                    self.assertEqual(len(self.ws.query(s).sessions(minute=True)), 210)

    def test_futures_closing_minute_and_previous_utc_evening(self):
        for i, (event, arrival, late) in enumerate(
            (
                ("2025-01-13T22:00:00Z", "2025-01-13T22:59:59Z", 0),
                ("2025-01-13T22:00:00Z", "2025-01-13T23:00:00Z", 1),
                ("2025-01-12T23:01:00Z", "2025-01-12T23:01:01Z", 1),
            )
        ):
            with self.subTest(event=event, arrival=arrival):

                def alter(rows):
                    rows[0].update(
                        calendar="CMES",
                        exchange_ts_ns=parse_utc(event),
                        first_available_ts_ns=parse_utc(event),
                        recorded_ts_ns=parse_utc(arrival),
                    )

                seed(self.root, n=1, frequency="1m", version=str(i + 1), mutate=alter)
                s = self.ws.source("synthetic/asset", "SYNTH", version=str(i + 1))
                facts = self.ws.audit(s)["verified_slice"]
                self.assertEqual(facts["late_for_next_open"], late)

    def test_early_close_has_210_ordered_minutes_and_never_bridges_a_missing_bar(self):
        s = self._minutes(market=True)
        q = self.ws.query(s)
        with self.assertRaises(ValueError):
            q.sessions()
        facts = {}
        bars = q.sessions(minute=True, facts=facts)
        self.assertEqual(len(bars), 210)
        self.assertEqual(bars[-1][2]["date"], "2021-11-26T18:00:00.000000000Z")
        self.assertEqual(facts["annual_periods"], 252 * 390)
        for i, market in enumerate((False, True), 2):
            broken = self._minutes(gap=True, market=market, version=str(i))
            with self.assertRaisesRegex(ValueError, "missing"):
                self.ws.query(broken).sessions(minute=True, observations=True)
            with self.assertRaisesRegex(ValueError, "missing"):
                self.ws.audit(broken, observations=True)

    def test_minute_trial_split_costs_replay_and_delivery_keep_the_exact_instant(self):
        from fertile_finance.runtime.unified import Evaluation, indicator, strategy
        from unified_fixture import idea
        from test_unified_workflow import DECISION, CHOICE

        s = self._minutes()
        e = Evaluation(
            "trend",
            horizons=(2, 7, 37),
            holding_bars=3,
            validation_start="2021-01-01T02:05:00Z",
            target="drawdown",
            strategies=(strategy("control", {"trend": "1"}, holding_bars=9),),
            folds=2,
        )
        result = self.ws.test(
            idea(
                data={"asset": s},
                steps=[indicator("trend", "return", "asset.close", period=5)],
                evaluate=e,
            )
        )
        self.assertEqual(result.metrics["presentation"]["failures"], [])
        data = result.round["data"]
        self.assertEqual(data["annual_periods"], 365 * 24 * 60)
        self.assertEqual(data["start"], data["end"])
        self.assertNotIn("first_signal", data)
        self.assertEqual(data["validation_start_at"], "2021-01-01T02:05:00.000000000Z")
        trial = result.round["trials"][3]
        self.assertEqual(trial["segments"][0]["start_at"], data["validation_start_at"])
        self.assertEqual(trial["curve"][-1]["at"], data["end_at"])
        self.assertEqual(trial["curve"][0]["at"], data["start_at"])
        self.assertEqual(trial["result"]["validation_periods"], 86)
        self.assertFalse(trial["replayable"])
        result.review(**DECISION)
        self.ws.export_round("momentum", 1)
        candidate = self.ws.propose("momentum", 1, **CHOICE)
        self.assertEqual(candidate["candidate"]["schema"], "research-replay.v1")
        replay = self.ws.replay_candidate(candidate["sha256"])
        self.assertEqual(
            replay["validation_metrics"], trial["result"]["validation_metrics"]
        )

    def test_late_observations_have_no_trades_or_execution_and_no_implicit_public_switch(
        self,
    ):
        from fertile_finance.runtime.unified import Evaluation, indicator, strategy
        from unified_fixture import idea
        from test_unified_workflow import DECISION, CHOICE
        from unittest.mock import patch

        s = self._minutes(late=True)
        self.assertEqual(
            self.ws.audit(s)["verified_slice"]["usage"], "observations_only"
        )
        request = idea(
            data={"asset": s},
            steps=[indicator("trend", "return", "asset.close", period=5)],
            evaluate=Evaluation("trend"),
        )
        with self.assertRaisesRegex(ValueError, "late"):
            self.ws.test(request)
        with self.assertRaisesRegex(ValueError, "observation"):
            self.ws.test(
                replace(
                    request,
                    evaluate=Evaluation(
                        "trend",
                        observations=True,
                        strategies=(strategy("control", {"trend": "1"}),),
                    ),
                )
            )
        e = Evaluation("trend", target="volatility", observations=True)
        with patch(
            "fertile_finance.runtime.unified.workspace.simulate",
            side_effect=AssertionError("traded"),
        ):
            observed = self.ws.test(replace(request, evaluate=e))
        self.assertEqual(observed.round["trials"], [])
        self.assertEqual(observed.round["data"]["clock"], "recorded")
        self.assertTrue(observed.round["data"]["observations_only"])
        self.assertEqual(observed.metrics["coverage"]["asset"]["late"], 210)
        self.assertEqual(observed.metrics["presentation"]["failures"], [])
        self.assertNotIn("daily", observed.series)
        self.assertNotIn("groups", observed.series)
        self.assertNotIn("trade_stats", observed.metrics)
        self.assertNotIn("risk", observed.metrics["horizons"]["1"]["groups"][0])
        self.assertIn("target_labels_5", observed.series)
        observed.review(**DECISION)
        self.ws.export_round("momentum", 1)
        with self.assertRaises(ValueError):
            self.ws.propose("momentum", 1, **CHOICE)


class SliceCoverage(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)

    def publish(self, n, **kwargs):
        manifest = seed(self.root, n=n, **kwargs).dev_manifest
        assert manifest is not None
        publish_cleaning(
            self.ws.transport,
            manifest,
            input_rows=n + 1,
            excluded={"duplicate": 1},
            checks=["unique times"],
            input_sha256="4" * 64,
        )
        return self.ws.source("synthetic/asset", "SYNTH")

    def audit(self, source, **options):
        return self.ws.audit(source, require_cleaning=True, **options)["verified_slice"]

    def test_selected_rows_and_object_totals_are_distinct(self):
        source = self.publish(132)
        selected = replace(source, start="2021-01-02", end="2021-01-03")
        before = {p: p.stat().st_mtime_ns for p in self.root.rglob("*")}
        with patch.object(
            data, "pull_research_partitions", wraps=data.pull_research_partitions
        ) as read:
            report = self.ws.audit(selected, require_cleaning=True)
        read.assert_called_once()
        self.assertEqual(read.call_args.kwargs["start_ns"], START + data.DAY)
        self.assertEqual(read.call_args.kwargs["end_ns"], START + 3 * data.DAY - 1)
        self.assertEqual(
            before, {p: p.stat().st_mtime_ns for p in self.root.rglob("*")}
        )
        self.assertEqual(report["cleaning"]["input_rows"], 133)
        self.assertEqual(self.ws.datasets()[0]["gaps"], {"bar": 132})
        sample = report["verified_slice"]
        self.assertEqual(sample["rows"], 2)
        self.assertEqual(sample["gap_summary"], {"bar": 2})
        counts = sample["field_counts"]
        self.assertEqual(set(counts), {*data.PRICE.values(), "amount_notional"})
        self.assertEqual(
            counts["amount_notional"], dict(available=0, missing=2, null=2)
        )
        self.assertEqual(counts["close_px"], dict(available=2, missing=0, null=0))

    def test_only_selected_values_count_and_zero_is_available(self):
        def values(rows):
            for i, row in enumerate(rows):
                if i % 5:
                    row["amount_notional"] = Decimal(0)

        source = self.publish(132, mutate=values)
        projected = replace(source, fields=("close", "amount_notional"))
        with self.assertRaisesRegex(ValueError, "OHLCV"):
            self.audit(projected)
        with patch.object(
            data, "pull_research_partitions", wraps=data.pull_research_partitions
        ) as read:
            sample = self.audit(projected, observations=True)
        read.assert_called_once()
        self.assertNotIn("open_px", read.call_args.kwargs["columns"])
        self.assertEqual(sample["usage"], "observations_only")
        self.assertEqual(
            sample["field_counts"],
            {
                "close_px": dict(available=132, missing=0, null=0),
                "amount_notional": dict(available=105, missing=27, null=27),
            },
        )

    def test_only_metadata_selected(self):
        source = self.publish(2)
        sample = self.audit(
            replace(source, fields=("recorded_ts_ns", "gap_status")), observations=True
        )
        self.assertEqual(sample["field_counts"], {})
        self.assertEqual(sample["gap_summary"], {"bar": 2})

    def test_joint_counts_require_the_same_event_and_keep_zero(self):
        def stagger(rows):
            rows[1].update(volume_qty=None, amount_notional=Decimal(5))
            rows[2].update(volume_qty=Decimal(0), amount_notional=Decimal(0))
            rows[3].update(
                gap_status="explicit_zero_volume",
                volume_qty=Decimal(0),
                amount_notional=Decimal(0),
            )

        source = self.publish(4, mutate=stagger)
        fields = ("volume_qty", "amount_notional")
        with self.assertRaisesRegex(ValueError, "incomplete bar"):
            self.audit(source, coverage_fields=fields)
        projected = replace(source, fields=("volume", "amount_notional"))
        result = self.audit(projected, observations=True, coverage_fields=fields)
        self.assertEqual(result["usage"], "observations_only")
        self.assertEqual(
            result["field_counts"],
            {name: dict(available=2, missing=2, null=1) for name in fields},
        )
        self.assertEqual(
            result["joint_counts"], dict(fields=list(fields), available=1, missing=3)
        )

    def test_joint_selection_is_explicit_and_cannot_expand_the_projection(self):
        source = self.publish(2)
        self.assertIsNone(self.audit(source)["joint_counts"])
        self.assertIsNone(self.audit(source, coverage_fields=[])["joint_counts"])
        selected = self.audit(source, coverage_fields=["close_px"])
        self.assertIn("ohlcv", selected["checks"])
        self.assertEqual(
            selected["joint_counts"], dict(fields=["close_px"], available=2, missing=0)
        )
        projected = replace(source, fields=("close", "gap_status"))
        with patch.object(data, "pull_research_partitions") as read:
            for fields in (
                "close_px",
                ("close",),
                ("unknown",),
                ("amount_notional",),
                ("gap_status",),
                ("close_px", "close_px"),
                (None,),
            ):
                with (
                    self.subTest(fields=fields),
                    self.assertRaisesRegex(ValueError, "coverage_fields"),
                ):
                    self.audit(projected, observations=True, coverage_fields=fields)
            read.assert_not_called()

    def test_gap_flags_are_not_values_even_when_non_null(self):
        def gaps(rows):
            rows[0].update(volume_qty=Decimal(0))
            rows[1].update(gap_status="explicit_zero_volume", volume_qty=Decimal(0))

        source = self.publish(3, mutate=gaps)
        with self.assertRaisesRegex(ValueError, "data gap"):
            self.audit(source, observations=True)
        sample = self.audit(replace(source, fields=("volume",)), observations=True)
        self.assertEqual(sample["gap_summary"], {"bar": 2, "explicit_zero_volume": 1})
        self.assertEqual(
            sample["field_counts"],
            {
                "volume_qty": dict(available=2, missing=1, null=0),
            },
        )

    def test_minute_counts_follow_recorded_cutoff_and_do_not_enable_trading(self):
        def minutes(rows):
            for i, row in enumerate(rows, 1):
                stamp = START + i * data.MINUTE
                row.update(
                    exchange_ts_ns=stamp,
                    first_available_ts_ns=stamp,
                    recorded_ts_ns=stamp + 2 * data.MINUTE,
                )

        source = self.publish(8, frequency="1m", mutate=minutes)
        limited = replace(source, as_of=data.utc(START + 6 * data.MINUTE))
        sample = self.audit(limited)
        self.assertEqual(sample["usage"], "observations_only")
        self.assertEqual(sample["gap_summary"], {"bar": 4})
        self.assertEqual(sample["field_counts"]["close_px"]["available"], 4)
        public = self.audit(replace(limited, clock="public"), observations=True)
        self.assertEqual(public["gap_summary"], {"bar": 6})
        self.assertEqual(public["visible_before_receipt"], 6)

    def test_event_boundaries_are_not_missing_session_counts(self):
        def sessions(rows):
            for index, row in enumerate(rows, 4):
                stamp = data.parse_utc(f"2021-01-0{index}T21:00:00Z")
                row.update(
                    calendar="XNYS",
                    exchange_ts_ns=stamp,
                    first_available_ts_ns=stamp,
                    recorded_ts_ns=stamp,
                )

        source = self.publish(5, mutate=sessions)
        sample = self.audit(replace(source, start="2021-01-03", end="2021-01-09"))
        self.assertEqual(sample["gap_summary"], {"bar": 5})
        self.assertEqual(
            sample["range_coverage"],
            dict(
                requested_start="2021-01-03",
                requested_end="2021-01-09",
                event_start="2021-01-04",
                event_end="2021-01-08",
                starts_after_request=True,
                ends_before_request=True,
            ),
        )

    def test_empty_is_distinct_from_missing_evidence_expiry_and_corruption(self):
        source = self.publish(3, clock_delay=data.DAY)
        limited = replace(source, as_of=data.utc(START + data.DAY - 1))
        with self.assertRaisesRegex(unified.EmptySlice, "no visible observations"):
            self.audit(limited, observations=True)
        before = replace(source, start="2020-12-01", end="2020-12-02")
        with self.assertRaises(unified.EmptySlice):
            self.audit(before)
        with self.assertRaisesRegex(ValueError, "unexpected cleaning report"):
            self.audit(limited, expected_cleaning="0" * 64)
        partition = self.ws.query(limited).manifest.partitions[0]
        expired = data.time.time_ns() + 2 * data.DAY
        with patch.object(data.time, "time_ns", return_value=expired):
            with self.assertRaises(SnapshotLicenseGateError):
                self.audit(limited)
        path = self.root / "dev" / partition.relpath
        path.write_bytes(b"x" * path.stat().st_size)
        with self.assertRaises(RemoteSnapshotIntegrityError):
            self.audit(limited, observations=True)


class NativeOptionCoverage(unittest.TestCase):
    """Native contract rows are observations, including multiple rows per instant."""

    root_id = "option:TEMP:OPRA"
    event = parse_utc("2025-11-28T18:00:00Z")
    ms = 13 * 3_600_000  # Exchange time on a short session.

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)
        self.sequence = 0

    def publish(
        self,
        dataset="option_greeks",
        *,
        payloads=None,
        clean=True,
        source="thetadata",
        topics=None,
        domain=None,
        frequency=None,
        mutate=None,
    ):
        from types import SimpleNamespace
        from fertile_finance.core.research_plan import encode as payload_bytes
        from fertile_finance.data_layer.option_history import market
        from fertile_finance.data_layer.research_drive_snapshot import (
            DriveResearchSnapshotPublisher,
            LicensePolicy,
            LocalDirectoryTransport,
        )

        self.sequence += 1
        domain = domain or f"feeds/market/{self.sequence:064x}"
        stream, kind, frequencies = market.demands.PRODUCTS[dataset]
        if topics is None:
            topics = (dataset, "b" * 64, "a" * 64)
        defaults = {
            "chain": dict(quoted=True),
            "oi": dict(
                open_interest="0", business_date="2025-11-26", publication_ms=self.ms
            ),
            "strict": dict(
                price="1.000007",
                size="9",
                bid="1",
                ask="1.00001",
                dealer="-3.000005",
                seq=5,
                exchange=9,
                condition=0,
                quote_ms=self.ms - 1,
            ),
            "minute": dict(
                source="minute", ms=self.ms, spot_ms=self.ms, gamma="0.003", vanna="0.2"
            ),
            "eod": dict(
                source="eod", ms=self.ms, spot_ms=self.ms, gamma="0.0000000000000123"
            ),
        }
        options = None
        asset = self.root_id
        if kind == "ohlc":
            asset += ":2025-12-19:123500:C"
        else:
            options = market.publication(
                SimpleNamespace(need=SimpleNamespace(option_kind=kind))
            )
        rows = []
        for i, values in enumerate(payloads or [{}]):
            common = dict(
                instrument_id=asset,
                listing_root="TEMP",
                timezone="America/New_York",
                calendar="XNYS",
                adjustment_basis="native",
                corporate_action_revision="d1",
                exchange_ts_ns=self.event,
                first_available_ts_ns=self.event + i,
                recorded_ts_ns=self.event + 10 + i,
            )
            if kind == "ohlc":
                row = dict(
                    common,
                    gap_status="bar",
                    open_px=Decimal("2"),
                    close_px=Decimal("2"),
                    high_px=Decimal("3"),
                    low_px=Decimal("1"),
                    volume_qty=Decimal("5"),
                    amount_notional=None,
                )
            else:
                strike = f"{123 + i}.500"
                common["instrument_id"] = f"{asset}:2025-12-19:{strike}:C"
                payload = dict(
                    defaults[kind],
                    stream=stream,
                    expiry="2025-12-19",
                    strike=strike,
                    right="C",
                )
                payload.update(values)
                row = dict(
                    common,
                    record_id="5:9:0" if kind == "strict" else kind,
                    payload_json=payload_bytes(payload).decode(),
                )
            if mutate:
                mutate(row)
            rows.append(row)
        pub = DriveResearchSnapshotPublisher(
            dev_transport=LocalDirectoryTransport(self.root / "dev"),
            holdout_transport=LocalDirectoryTransport(self.root / "isolated"),
            state_dir=self.root / "state",
            prefer_parquet=False,
        )
        now = data.time.time_ns()
        manifest = pub.publish_dataset(
            kind="dataset_bars" if kind == "ohlc" else "dataset_options",
            object_id=domain,
            version=1,
            source=source,
            license_policy=LicensePolicy(
                "synthetic", True, False, False, True, now + DAY
            ),
            dev_cutoff_ns=now,
            rows=rows,
            frequency=frequency or frequencies[-1],
            export_target="local_worker",
            topics=topics,
            columns=options["columns"] if options else None,
            primary_key=options["primary_key"] if options else None,
        ).dev_manifest
        assert manifest
        if clean:
            publish_cleaning(
                self.ws.transport,
                manifest,
                input_rows=len(rows),
                excluded={},
                checks=["contract identity"],
                input_sha256="a" * 64,
            )
        return self.ws.source(
            domain, rows[0]["instrument_id"] if len(rows) == 1 else asset
        )

    def test_candidates_use_metadata_only_and_every_product_keeps_its_clock(self):
        for dataset, name, value in (
            ("option_chain", "strike", "123.500"),
            ("option_oi", "open_interest", "0"),
            ("option_greeks", "gamma", "0.0000000000000123"),
            ("option_greeks_second_order", "vanna", "0.2"),
            ("option_trade_quote", "dealer", "-3.000005"),
        ):
            with self.subTest(dataset=dataset):
                src = self.publish(dataset)
                with patch.object(
                    data, "pull_research_partitions", side_effect=AssertionError
                ):
                    item = next(
                        d for d in self.ws.datasets() if d["digest"] == src.digest
                    )
                self.assertEqual(item["option_dataset"], dataset)
                self.assertIn(name, item["option_fields"])
                self.assertTrue(set(item["option_fields"]).isdisjoint(item["fields"]))
                self.assertEqual(
                    "volume" in item["option_fields"], dataset == "option_greeks"
                )
                q = self.ws.query(src)
                (raw,) = q.rows()
                (obs,) = q.option_observations((name,))
                self.assertIsInstance(obs[name], Decimal)
                self.assertEqual(obs.pop(name).as_tuple(), Decimal(value).as_tuple())
                self.assertEqual(
                    obs,
                    {
                        k: raw[k]
                        for k in (
                            "instrument_id",
                            "record_id",
                            "exchange_ts_ns",
                            "first_available_ts_ns",
                            "recorded_ts_ns",
                        )
                    },
                )
                sample = self.ws.audit(src)["verified_slice"]
                self.assertEqual(sample["usage"], "observations_only")
                self.assertEqual(sample["option_dataset"], dataset)
                self.assertEqual(sample["field_counts"][name]["available"], 1)
                self.assertIsNone(sample["joint_counts"])
                self.assertEqual(q.rows(), [raw])
                with self.assertRaises(ValueError):
                    q.option_observations(("ms",))

    def test_same_contract_field_intersection_precision_nulls_and_projection(self):
        src = self.publish(
            payloads=[
                dict(theta="0", rho="1"),
                dict(theta=None, rho="0"),
                dict(vega="2"),
            ]
        )
        names = ("theta", "vega")
        report = self.ws.audit(src, coverage_fields=names)["verified_slice"]
        self.assertEqual(report["rows"], 3)
        self.assertEqual(
            report["field_counts"]["theta"], dict(available=1, missing=2, null=1)
        )
        self.assertEqual(
            report["field_counts"]["vega"], dict(available=1, missing=2, null=0)
        )
        self.assertEqual(
            report["joint_counts"], dict(fields=list(names), available=0, missing=3)
        )
        projected = replace(src, fields=("payload_json",))
        self.assertEqual(
            self.ws.query(projected).option_observations(names),
            [{"theta": Decimal(0)}, {"theta": None}, {"vega": Decimal(2)}],
        )
        self.assertEqual(
            self.ws.audit(projected, coverage_fields=names)["verified_slice"], report
        )
        one = replace(src, instrument=self.ws.query(src).rows()[0]["instrument_id"])
        self.assertEqual(
            self.ws.audit(one, coverage_fields=("theta", "rho"))["verified_slice"][
                "joint_counts"
            ]["available"],
            1,
        )
        limited = replace(src, as_of=utc(self.event))
        with self.assertRaises(unified.EmptySlice):
            self.ws.query(limited).option_observations(names)
        self.assertEqual(
            len(
                self.ws.query(replace(limited, clock="public")).option_observations(
                    names
                )
            ),
            1,
        )
        with self.assertRaises(ValueError):
            self.ws.query(src).option_observations([])
        for fields in (
            ("theta", "theta"),
            ("seq",),
            ("payload_json",),
            "theta",
            ("open_interest",),
        ):
            with self.subTest(fields=fields):
                with self.assertRaises(ValueError):
                    self.ws.query(src).option_observations(fields)
                with self.assertRaises(ValueError):
                    self.ws.audit(src, coverage_fields=fields)
        hidden = replace(src, fields=("record_id",))
        self.assertEqual(self.ws.audit(hidden)["verified_slice"]["field_counts"], {})
        with self.assertRaises(ValueError):
            self.ws.query(hidden).option_observations(names)
        with self.assertRaises(ValueError):
            self.ws.audit(hidden, coverage_fields=names)

    def test_do_not_infer_native_products_or_promote_price_bars(self):
        for src in (
            self.publish(source="synthetic"),
            self.publish(topics=()),
            self.publish(frequency="1m"),
            self.publish(domain="feeds/market/pending"),
            self.publish(topics=("option_chain", "option_greeks", "1" * 64)),
        ):
            with self.subTest(domain=src.domain):
                entry = next(d for d in self.ws.datasets() if d["domain"] == src.domain)
                self.assertNotIn("option_dataset", entry)
                sample = self.ws.audit(src)["verified_slice"]
                self.assertNotIn("usage", sample)
                self.assertEqual(sample["field_counts"], {})
                with self.assertRaises(ValueError):
                    self.ws.query(src).option_observations(("gamma",))
                with self.assertRaises(ValueError):
                    self.ws.audit(src, coverage_fields=("gamma",))
        bars = self.publish("option_ohlc")
        sample = self.ws.audit(bars, coverage_fields=("close_px",))["verified_slice"]
        self.assertEqual(sample["usage"], "observations_only")
        self.assertIn("ohlcv", sample["checks"])
        self.assertEqual(sample["joint_counts"]["available"], 1)
        with self.assertRaises(ValueError):
            self.ws.query(bars).option_observations(("strike",))

    def test_conflicting_payloads_and_inexact_numbers_are_rejected(self):
        for dataset, values in (
            ("option_chain", dict(quoted=False)),
            ("option_chain", dict(gamma="0")),
            ("option_greeks_second_order", dict(volume="10")),
            ("option_chain", dict(right="P")),
            ("option_chain", dict(strike="123.501")),
            ("option_chain", dict(stream="open_interest")),
            ("option_oi", dict(open_interest="-1")),
            ("option_oi", dict(publication_ms=self.ms + 1)),
            ("option_greeks", dict(source="minute")),
            ("option_greeks", dict(gamma=True)),
            ("option_greeks", dict(gamma="1e-4")),
            ("option_greeks", dict(gamma=0)),
            ("option_greeks_second_order", dict(spot_ms=self.ms + 1)),
            ("option_trade_quote", dict(quote_ms=self.ms)),
            ("option_trade_quote", dict(seq=10)),
        ):
            with self.subTest(dataset=dataset, values=values):
                src = self.publish(dataset, payloads=[values])
                with self.assertRaises(ValueError):
                    self.ws.audit(src)
                with self.assertRaises(ValueError):
                    self.ws.query(src).option_observations(("strike",))
        duplicate = self.publish(
            mutate=lambda r: r.update(
                payload_json='{"gamma":"0",' + r["payload_json"][1:]
            )
        )
        with self.assertRaises(ValueError):
            self.ws.query(duplicate).option_observations(("gamma",))

    def test_evidence_partition_and_license_are_rechecked(self):
        src = self.publish(clean=False)
        self.assertEqual(self.ws.audit(src)["verified_slice"]["field_counts"], {})
        with self.assertRaises(ValueError):
            self.ws.audit(src, coverage_fields=("gamma",))
        with self.assertRaises(ValueError):
            self.ws.query(src).option_observations(("gamma",))
        src = self.publish()
        q = self.ws.query(src)
        with self.assertRaises(ValueError):
            self.ws.audit(src, expected_cleaning="0" * 64)
        with patch.object(
            data.time, "time_ns", return_value=data.time.time_ns() + 2 * DAY
        ):
            with self.assertRaises(SnapshotLicenseGateError):
                q.option_observations(("gamma",))
        partition = self.root / "dev" / q.manifest.partitions[0].relpath
        partition.write_bytes(b"x" * partition.stat().st_size)
        with self.assertRaises(RemoteSnapshotIntegrityError):
            q.option_observations(("gamma",))
        (self.root / "dev" / location(q.ref)).unlink()
        with self.assertRaises(ValueError):
            q.option_observations(("gamma",))
