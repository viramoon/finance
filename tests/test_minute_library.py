"""Exercise the same Rust compiler and immutable store as the HTTP service."""

from concurrent.futures import ThreadPoolExecutor
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.runtime import strategy_library as library
from test_minute_strategy import document, raw


def compile_paper(data, command="compile-paper"):
    return library.compiler(command, "--format", "json", "-", raw=data)


def store(directory, data):
    path = directory / (sha256(data).hexdigest() + ".json")
    library._write(path, data)
    return path


class LibraryTests(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.first = self.base / "one"
        self.second = self.base / "two"
        self.drive = self.base / "external"
        for path in [self.first, self.second, self.drive]:
            path.mkdir(mode=0o700)
        self.enterContext(patch.dict(os.environ, FERTILE_DATA_ROOT=str(self.first)))
        self.remote = library.Mounted(self.drive)
        self.out = self.base / "approved.json"

    def test_register_sync_pull_and_pin_are_byte_identical(self):
        item = compile_paper(raw(), "register-paper")
        key = item["id"], item["version"], item["content_sha256"]
        self.assertIsNone(item["verified_at_ms"])
        with self.assertRaisesRegex(library.LibraryError, "strategy_not_verified"):
            library.pin(*key, self.out)
        self.assertEqual(library.sync(self.remote, pull_only=True)["pending"], 1)
        self.assertEqual(library.sync(self.remote)["uploaded"], 1)
        self.assertEqual(library.sync(self.remote)["uploaded"], 0)
        canonical = compile_paper(raw())["canonical"].encode()
        self.assertEqual(self.remote.read(key[2]), canonical)
        self.assertEqual(set(self.remote.names()), {key[2]})
        os.environ["FERTILE_DATA_ROOT"] = str(self.second)
        self.assertEqual(library.compiler("paper-list")["items"], [])
        self.assertEqual(library.sync(self.remote, pull_only=True)["downloaded"], 1)
        self.assertEqual(library.sync(self.remote)["downloaded"], 0)
        with self.assertRaisesRegex(library.LibraryError, "strategy_digest_mismatch"):
            library.pin(*key[:2], "f" * 64, self.out)
        with self.assertRaisesRegex(library.LibraryError, "unsafe_path"):
            library.pin(*key, self.second / "internal")
        self.assertIsNotNone(library.pin(*key, self.out)["verified_at_ms"])
        with self.assertRaises(FileExistsError):
            library.pin(*key, self.out)
        self.assertEqual(library._read(self.out), canonical)
        self.assertEqual(
            library.load_plan(canonical, pinned=True).content_sha256, key[2]
        )
        self.assertEqual(
            library.compiler("paper-list")["items"][0]["title"], item["title"]
        )
        other = document()
        other["metadata"]["title"] = "different"
        with self.assertRaisesRegex(library.LibraryError, "strategy_not_verified"):
            library.load_plan(json.dumps(other).encode(), pinned=True)
        (self.second / "private-strategies/.verified").write_bytes(b"?")
        with self.assertRaisesRegex(library.LibraryError, "strategy_not_verified"):
            library.load_plan(canonical, pinned=True)

    def test_conflict_aborts_before_other_imports_or_publication(self):
        compile_paper(raw(), "register-paper")
        other = document()
        for version in ("1.2.4", "1.2.3"):
            other["metadata"].update(title="second", version=version)
            store(
                self.drive,
                compile_paper(json.dumps(other).encode())["canonical"].encode(),
            )
        with self.assertRaisesRegex(library.LibraryError, "paper_version_conflict"):
            library.sync(self.remote)
        self.assertEqual(len(library.compiler("paper-list")["items"]), 1)
        self.assertEqual(len(self.remote.names()), 2)
        self.assertEqual(list((self.first / "private-strategies").glob(".ver*")), [])
        self.assertFalse((self.first / "private-strategies/.destination").exists())

    def test_no_second_link_after_interrupted_publish_cleanup(self):
        with (
            patch.object(Path, "unlink", side_effect=OSError("interrupt")),
            self.assertRaises(OSError),
        ):
            library._write(self.out, raw())
        self.assertEqual(library._read(self.out), raw())
        self.assertEqual(self.out.stat().st_nlink, 1)
        with self.assertRaises(FileExistsError):
            library._write(self.out, b"different")
        self.assertEqual(self.out.read_bytes(), raw())

    def test_concurrent_registration_wins_once(self):
        a, b = document(), document()
        b["spec"]["risk"]["max_shares"] = 2

        def write(item):
            try:
                return compile_paper(json.dumps(item).encode(), "register-paper")[
                    "content_sha256"
                ]
            except library.LibraryError as exc:
                return str(exc)

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(write, [a, b, a, b]))
        (winner,) = library.compiler("paper-list")["items"]
        self.assertEqual(
            sorted(results),
            sorted([winner["content_sha256"], "paper_version_conflict"] * 2),
        )

    def test_no_verification_on_readback_failure_or_changed_destination(self):
        compile_paper(raw(), "register-paper")
        with (
            patch.object(self.remote, "read", return_value=b"truncated"),
            self.assertRaisesRegex(library.LibraryError, "strategy_readback_failed"),
        ):
            library.sync(self.remote)
        self.assertIsNone(library.compiler("paper-list")["items"][0]["verified_at_ms"])
        with self.assertRaisesRegex(library.LibraryError, "strategy_remote_changed"):
            library.sync(library.Mounted(self.second))
        self.assertEqual(list(self.second.iterdir()), [])
        self.assertEqual(library.sync(self.remote)["verified"], 1)
        with (self.first / "private-strategies/.sync").open("r+b") as locked:
            fcntl.flock(locked, fcntl.LOCK_EX)
            with self.assertRaisesRegex(library.LibraryError, "strategy_sync_busy"):
                library.sync(self.remote)

    def test_reject_bad_digest_noncanonical_hardlink_symlink_and_permissions(self):
        obj = store(self.drive, raw())
        for code, action in [
            ("noncanonical_strategy", lambda: None),
            ("strategy_digest_mismatch", lambda: obj.write_bytes(b"invalid")),
            ("private_strategy_path_required", lambda: obj.chmod(0o644)),
        ]:
            action()
            with self.assertRaisesRegex(library.LibraryError, code):
                library.sync(self.remote)
        obj.chmod(0o600)
        self.out.hardlink_to(obj)
        with self.assertRaisesRegex(
            library.LibraryError, "private_strategy_path_required"
        ):
            library.sync(self.remote)
        obj.unlink()
        obj.symlink_to(self.out)
        with self.assertRaisesRegex(library.LibraryError, "unsafe_path"):
            library.sync(self.remote)
        with self.assertRaisesRegex(library.LibraryError, "overlapping"):
            library.Mounted(self.first)
        self.drive.chmod(0o755)
        with self.assertRaisesRegex(
            library.LibraryError, "private_strategy_path_required"
        ):
            library.sync(self.remote)

    def test_restricted_drive_and_no_secrets_in_failed_command(self):
        path = self.base / "drive.conf"
        conf = b"[strategies]\ntype = drive\nroot_folder_id = test_directory\ntoken = synthetic\n"
        library._write(path, conf)
        drive = library.Drive(path)
        digest = "a" * 64
        row = dict(Path=digest + ".json", Size=30, IsDir=False)

        def run(args, *, stdout, env, **_):
            self.assertIn("--drive-auth-owner-only", args)
            self.assertEqual(
                args[args.index("--drive-root-folder-id") + 1], "test_directory"
            )
            self.assertIn("--drive-skip-shortcuts", args)
            self.assertNotIn("RCLONE_CONFIG_STRATEGIES_ROOT_FOLDER_ID", env)
            stdout.write(json.dumps([row, row]).encode())

        with (
            patch.dict(os.environ, RCLONE_CONFIG_STRATEGIES_ROOT_FOLDER_ID="wrong"),
            patch.object(subprocess, "run", side_effect=run),
            self.assertRaisesRegex(library.LibraryError, "duplicate_remote_object"),
        ):
            drive.names()
        with (
            patch.object(subprocess, "run", side_effect=OSError("synthetic")),
            self.assertRaisesRegex(library.LibraryError, "^strategy_transfer_failed$"),
        ):
            drive.put(digest, raw())
        for changed in (
            conf.replace(b"root_folder_id", b"ROOT_FOLDER_ID"),
            conf + b"  root_folder_id = other_directory\n",
            conf.replace(b"type =", b"type:"),
            conf + b"  token = something\n",
        ):
            path.write_bytes(changed)
            with self.assertRaisesRegex(
                library.LibraryError, "invalid_strategy_remote"
            ):
                library.Drive(path)
        path.write_bytes(conf.replace(b"test_directory", b"other_directory"))
        with self.assertRaisesRegex(library.LibraryError, "strategy_remote_changed"):
            drive.names()
        path.write_bytes(conf + b"service_account_file = forbidden\n")
        with self.assertRaisesRegex(library.LibraryError, "invalid_strategy_remote"):
            library.Drive(path)
