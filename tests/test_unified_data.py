"""Approved internal source resolution, replay clocks and publisher evidence."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.data_layer.research_drive_snapshot import (
    RemoteSnapshotIntegrityError,
)
from fertile_finance.runtime.lab_files import digest, encode
from fertile_finance.runtime.unified import Workspace
from fertile_finance.runtime.unified.cleaning import location, publish_cleaning
from fertile_finance.runtime.unified.data import DAY, INDEX, Query, from_pin, utc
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
        for args in (
            dict(fields=("unknown",)),
            dict(frequency="1m"),
            dict(clock="latest"),
            dict(start="2021-01-02", end="2021-01-01"),
        ):
            with self.assertRaises(ValueError):
                Query(self.ws.transport, source(**args))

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
