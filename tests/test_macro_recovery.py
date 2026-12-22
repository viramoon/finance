"""Synthetic post-commit recovery, hard exits and authorization boundaries."""

from contextlib import redirect_stderr, redirect_stdout
import errno
from hashlib import sha256
from io import StringIO
import os
from pathlib import Path
import subprocess
import sys
from unittest import TestCase
from unittest.mock import patch

import pyarrow.parquet as pq

from fertile_finance.core import atomic_file
from fertile_finance.core.research_plan import encode
from fertile_finance.data_layer import macro_archive, macro_partitions
from fertile_finance.data_layer.history_storage import Mounted
from fertile_finance.runtime import macro

import test_macro_archive as fixtures
from test_macro_events import T, event, filing, news


# Terminate the subprocess immediately after the real Linux call. Python
# finally blocks and NamedTemporaryFile cleanup cannot hide an extra link.
CRASH = """
import os
from pathlib import Path
import sys
sys.path.insert(0, sys.argv.pop(1))
from fertile_finance.core import atomic_file
from fertile_finance.data_layer import macro_archive

config, volume, checkpoint, phase = sys.argv[1:]
install = atomic_file._install
commit = macro_archive._commit
unlink = Path.unlink

def after_install(fd, temporary, path):
    install(fd, temporary, path)
    if path.is_relative_to(volume):
        kind = "part" if path.suffix == ".parquet" else "manifest" if path.stem == checkpoint else "receipt"
        if kind == phase:
            os._exit(93)

def after_commit(path, raw):
    commit(path, raw)
    if path.name == "head.json" and phase == "head":
        os._exit(93)

def after_unlink(path, **kwargs):
    unlink(path, **kwargs)
    if path.parent.name == "retiring" and path.suffix == ".parquet" and phase == "cleanup":
        os._exit(93)

atomic_file._install = after_install
macro_archive._commit = after_commit
Path.unlink = after_unlink
macro_archive.MacroArchive(Path(config)).publish("demo")
"""


class Recovery(TestCase):
    def setUp(self):
        self.a = fixtures.MacroHistory()
        self.a.setUp()
        self.addCleanup(self.a.doCleanups)

    def crash(self, phase, store):
        a = self.a
        key = sha256((a.pending() / "batch.json").read_bytes()).hexdigest()
        run = subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-c",
                CRASH,
                Path(__file__).resolve().parents[1] / "python",
                a.config,
                store,
                key,
                phase,
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
            env={"PATH": os.environ["PATH"]},
        )
        self.assertEqual(run.returncode, 93, run.stderr)
        return key

    def test_only_quarantine_evidence_is_new_across_rebuilds(self):
        a = self.a
        initial = a.publish([filing()])
        before = a.read()
        a.grant["version"] = "example-v2"
        a.reset_config()
        future = filing(period_end="2030-01-02")
        rows = [filing(), future]
        staged = a.stage(rows)
        self.assertEqual(staged["status"], "staged")
        self.assertTrue(staged["changed"])
        self.assertEqual((staged["rows"], staged["quarantine_added"]), (0, 1))
        self.assertFalse(a.stage(rows)["changed"])
        publication = a.archive.publish("demo")
        key = publication["checkpoint"]
        self.assertNotEqual(initial, key)
        self.assertEqual((publication["rows"], publication["quarantine_added"]), (0, 1))
        for volume in (a.primary, a.backup):
            parts = [pq.read_table(p).to_pydict() for p in volume.rglob("*.parquet")]
            (mixed,) = [part for part in parts if any(part["quarantined"])]
            self.assertEqual(mixed["quarantined"], [False, True])
            self.assertEqual(mixed["frame"], [encode(row) + b"\n" for row in rows])
        a.settings["cache"] = str(a.root / "rebuild")
        a.reset_config()
        restored = a.archive.restore("demo", checkpoint=key)
        self.assertEqual(
            (
                restored["transport_rows"],
                restored["quarantine_added"],
                restored["rows"],
            ),
            (3, 1, 1),
        )
        self.assertEqual(a.read(), [before[0] | {"checkpoint": key}])
        self.assertEqual(a.read(checkpoint=initial), before)
        for repeated in (rows, [future, filing(), future]):
            self.assertEqual(a.stage(repeated)["status"], "unchanged")
        with self.assertRaisesRegex(ValueError, "no_eligible_events"):
            a.stage([future])
        self.assertEqual(a.archive.verify("demo")["checkpoint"], key)

    def test_exit_after_install_of_each_object_on_each_mount(self):
        a = self.a
        a.publish([event()])
        seq = 0
        for store in (a.primary, a.backup):
            for phase in ("part", "manifest", "receipt"):
                with self.subTest(phase=phase, volume=store.name):
                    seq += 1
                    a.stage([event("revision", T + seq, str(seq))])
                    expected = self.crash(phase, store)
                    self.assertEqual(len(a.read(T + seq)), seq)
                    self.assertTrue(
                        all(
                            p.stat().st_nlink == 1
                            for p in store.rglob("*")
                            if p.is_file()
                        )
                    )
                    self.assertEqual(a.archive.publish("demo")["checkpoint"], expected)
                    self.assertEqual(a.archive.verify("demo")["rows"], seq + 1)
                    self.assertEqual(len(a.read(T + seq)), seq + 1)

    def test_no_overwrite_even_without_anonymous_inodes_and_no_unknown_links(self):
        a = self.a
        original = os.open

        def no_anonymous(path, flags, *args, **kwargs):
            if flags & os.O_TMPFILE == os.O_TMPFILE:
                raise OSError(errno.EOPNOTSUPP, "synthetic unsupported mount")
            return original(path, flags, *args, **kwargs)

        with patch.object(os, "open", no_anonymous):
            target = a.root / "result"
            with atomic_file.create_new(target) as stream:
                stream.write(b"first")
            with (
                self.assertRaises(FileExistsError),
                atomic_file.create_new(target) as stream,
            ):
                stream.write(b"second")
            self.assertEqual(target.read_bytes(), b"first")
            self.assertEqual(len(list(a.root.glob(".incoming-*"))), 0)
            a.publish([event()])
        real = next(a.primary.rglob("*.parquet"))
        other = a.root / "external"
        os.link(real, other)
        with self.assertRaises(ValueError):
            a.archive.verify("demo")
        with self.assertRaises(ValueError):
            Mounted(a.primary).fetch(real.name, a.root / "copy", 2**24)
        self.assertEqual(other.stat().st_nlink, 2)
        self.assertEqual(other.read_bytes(), real.read_bytes())

    def test_post_commit_unknown_evidence_is_preserved_and_indexes_reclaimed(self):
        a = self.a
        previous = a.publish([event()])
        for i in (1, 2, 3):
            rows = [event("revision", T + i, str(i))]
            a.stage(rows)
            pending = a.pending()
            root = pending.parent
            old = root / (previous + ".sqlite")
            key = self.crash("head", a.primary)
            self.assertEqual(len(list(root.glob("*.sqlite"))), 2)
            evidence = pending / ("unrecognized" if i == 1 else "projection.sqlite")
            outside = a.root / ("saved-" + str(i))
            if i == 1:
                evidence.write_bytes(b"unknown synthetic evidence")
            elif i == 2:
                evidence.symlink_to(old)
            else:
                evidence.mkdir()
            for operation in (lambda: a.stage(rows), lambda: a.archive.publish("demo")):
                with self.assertRaisesRegex(ValueError, "unexpected staged object"):
                    operation()
                self.assertTrue(evidence.exists())
                self.assertTrue(old.exists())
                self.assertEqual(a.archive.verify("demo")["checkpoint"], key)
            evidence.rename(outside)
            if i == 1:
                self.assertEqual(outside.read_bytes(), b"unknown synthetic evidence")
            self.assertEqual(a.archive.publish("demo")["checkpoint"], key)
            self.assertEqual([p.stem for p in root.glob("*.sqlite")], [key])
            self.assertTrue((root / (previous + ".json")).exists())
            self.assertFalse(pending.exists())
            previous = key

    def test_reclaim_only_the_authenticated_previous_projection(self):
        a = self.a
        old = a.publish([event()])
        a.stage([event("revision", T + 1, "3")])
        root = a.pending().parent
        key = self.crash("head", a.primary)
        previous = root / (old + ".sqlite")
        unknown = root / ("f" * 64 + ".sqlite")
        unknown.write_bytes(b"outside this commit")
        raw = previous.read_bytes()
        previous.write_bytes(b"unrecognized replacement")
        with self.assertRaisesRegex(ValueError, "index damaged"):
            a.archive.publish("demo")
        self.assertEqual(previous.read_bytes(), b"unrecognized replacement")
        self.assertEqual(a.archive.verify("demo")["checkpoint"], key)
        previous.write_bytes(raw)
        a.archive.publish("demo")
        self.assertFalse(previous.exists())
        self.assertEqual(unknown.read_bytes(), b"outside this commit")

    def test_crash_while_removing_confirmed_temporary_files(self):
        a = self.a
        a.stage([event()])
        root = a.pending().parent
        key = self.crash("cleanup", a.primary)
        self.assertEqual(a.archive.verify("demo")["checkpoint"], key)
        self.assertTrue((root / "retiring").is_dir())
        with self.assertRaisesRegex(ValueError, "resume publication"):
            a.stage([event("revision", T + 1, "3")])
        self.assertEqual(a.archive.publish("demo")["checkpoint"], key)
        self.assertFalse((root / "retiring").exists())

    def read_cli(self, target, *, empty=False):
        a = self.a
        args = [
            "finance-macro",
            "--config",
            str(a.config),
            "--series",
            "demo",
            "read",
            "--visibility",
            "public",
            "--cutoff-ns",
            str(T),
            "--output",
            str(target),
        ]
        if empty:
            args.extend(("--period", "missing"))
        out, err = StringIO(), StringIO()
        with (
            patch.object(sys, "argv", args),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            status = macro.main()
        self.assertEqual(status, 1)
        self.assertFalse(out.getvalue())
        self.assertNotIn("synthetic note", err.getvalue())
        self.assertNotIn(str(a.root), err.getvalue())
        self.assertFalse(target.exists())

    def test_revocation_and_expiry_when_last_or_empty_query_is_exhausted(self):
        a = self.a
        a.grant["retain_news_text"] = True
        a.grant["expires_ns"] = str(T + 2)
        a.reset_config()
        a.publish([news(extra={"body": "synthetic note"})])
        query = macro_partitions.query
        target = a.root / "filtered"
        for empty in (False, True):
            for expiry in (False, True):
                current = T
                a.grant["retain_news_text"] = True
                a.reset_config()

                def revoke(*args, **kwargs):
                    nonlocal current
                    yield from query(*args, **kwargs)
                    self.assertFalse(target.exists())
                    if expiry:
                        current = T + 2
                    else:
                        a.grant["retain_news_text"] = False
                        a.reset_config()

                with (
                    self.subTest(empty=empty, expiry=expiry),
                    patch.object(macro_partitions, "query", revoke),
                    patch.object(macro_archive, "time_ns", side_effect=lambda: current),
                ):
                    with self.assertRaisesRegex(ValueError, "permission"):
                        a.read(period="missing" if empty else None)
                    current = T
                    a.grant["retain_news_text"] = True
                    a.reset_config()
                    self.read_cli(target, empty=empty)

    def test_recheck_original_authority_after_output_fsync(self):
        a = self.a
        a.grant["retain_news_text"] = True
        a.grant["expires_ns"] = str(T + 2)
        a.reset_config()
        a.publish([news(extra={"body": "synthetic note"})])
        fsync = os.fsync
        directory = a.root / "outputs"
        directory.mkdir(mode=0o700)
        target = directory / "private"
        for empty in (False, True):
            for expiry in (False, True):
                current = T
                a.grant["retain_news_text"] = True
                a.reset_config()

                def changed(fd):
                    nonlocal current
                    fsync(fd)
                    self.assertFalse(target.exists())
                    if expiry:
                        current = T + 2
                    else:
                        a.grant["retain_news_text"] = False
                        a.reset_config()

                with (
                    self.subTest(empty=empty, expiry=expiry),
                    patch.object(os, "fsync", changed),
                    patch.object(macro_archive, "time_ns", side_effect=lambda: current),
                ):
                    self.read_cli(target, empty=empty)
                    self.assertFalse(list(directory.iterdir()))

    def test_repeat_import_counts_are_stable_across_post_commit_cleanup(self):
        a = self.a
        a.publish([filing()])
        future = filing(period_end="2030-01-02")
        for version, rows, added in (
            ("example-v2", [filing(), future], 0),
            (
                "example-v3",
                [event(series="another"), filing(period_end="2030-01-03")],
                1,
            ),
        ):
            with self.subTest(version=version):
                a.grant["version"] = version
                a.reset_config()
                staged = a.stage(rows)
                self.assertEqual(
                    (staged["rows"], staged["quarantine_added"]), (added, 1)
                )
                key = self.crash("head", a.primary)
                before = a.stage(rows)
                self.assertEqual(a.archive.publish("demo")["checkpoint"], key)
                after = a.stage(rows)
                self.assertEqual(before, after)
                self.assertEqual(
                    before,
                    {
                        "status": "unchanged",
                        "changed": False,
                        "rows": 0,
                        "transport_rows": 2,
                        "eligible": 1,
                        "quarantined": 1,
                        "quarantine_added": 0,
                    },
                )
                self.assertEqual(a.archive.verify("demo")["checkpoint"], key)
