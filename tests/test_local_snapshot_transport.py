"""Offline tests of immutable publication and bounded local snapshot reads."""

from concurrent.futures import ThreadPoolExecutor
import errno
from hashlib import sha256
import os
import stat
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import tracemalloc
import unittest
from unittest.mock import patch

from fertile_finance.data_layer.research_drive_snapshot import (
    LocalDirectoryTransport,
    RemoteSnapshotIntegrityError,
    SnapshotObjectNotFoundError,
)


class LocalSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.transport = LocalDirectoryTransport(
            self.enterContext(TemporaryDirectory())
        )

    def test_first_publication_cannot_replace_another_writer(self):
        sync = os.fsync
        ready = Barrier(2, timeout=10)

        def wait_for_both_files(fd):
            sync(fd)
            if stat.S_ISREG(os.fstat(fd).st_mode):
                ready.wait()  # Both writers observed the name missing before publishing.

        for first, second in ((b"one", b"two"), (b"one", b"one")):
            with self.subTest(first=first, second=second):
                name = "objects/" + second.decode()
                with (
                    patch("os.fsync", wait_for_both_files),
                    ThreadPoolExecutor(2) as pool,
                ):
                    results = [
                        pool.submit(self.transport.put_bytes, name, data)
                        for data in (first, second)
                    ]
                stored = self.transport.get_bytes(name)
                self.assertIn(stored, (first, second))
                for data, result in zip((first, second), results, strict=True):
                    if data == stored:
                        result.result()
                    else:
                        with self.assertRaises(RemoteSnapshotIntegrityError):
                            result.result()
                self.assertFalse(list(self.transport.root.rglob(".tmp-snap-*")))

    def test_retry_and_mutable_index(self):
        self.transport.put_bytes("index", b"old")
        self.transport.put_bytes("index", b"old")
        for data in (b"new", b"older"):
            with self.assertRaises(RemoteSnapshotIntegrityError):
                self.transport.put_bytes("index", data)
            self.assertEqual(self.transport.get_bytes("index"), b"old")
        self.transport.put_bytes("index", b"new", immutable=False)
        self.assertEqual(self.transport.get_bytes("index"), b"new")

    def test_empty_object_and_mismatched_final_byte(self):
        data = b"x" * (512 * 1024)
        for original, changed in ((b"", b"x"), (data + b"x", data + b"z")):
            name = f"blob-{len(original)}"
            self.transport.put_bytes(name, original)
            self.transport.put_bytes(name, original)
            with self.assertRaises(RemoteSnapshotIntegrityError):
                self.transport.put_bytes(name, changed)
            self.assertEqual(
                self.transport.get_bytes(name, max_bytes=len(original)), original
            )
            self.assertEqual(
                self.transport.stat_sha256_and_size(name),
                ("sha256:" + sha256(original).hexdigest(), len(original)),
            )

    def test_read_limit_is_not_an_allocation_size(self):
        with self.assertRaises(SnapshotObjectNotFoundError):
            self.transport.stat_sha256_and_size("tiny")
        self.transport.put_bytes("tiny", b"x")
        for limit in (1, sys.maxsize):
            self.assertEqual(self.transport.get_bytes("tiny", max_bytes=limit), b"x")
        with self.assertRaises(RemoteSnapshotIntegrityError):
            self.transport.get_bytes("tiny", max_bytes=0)

    def test_directory_is_rejected_and_descriptor_released(self):
        folder = self.transport.root / "folder"
        folder.mkdir()
        for read in (self.transport.get_bytes, self.transport.stat_sha256_and_size):
            with self.subTest(read=read.__name__):
                fd = os.open(folder, os.O_DIRECTORY | os.O_RDONLY)
                with (
                    patch("os.open", return_value=fd),
                    self.assertRaises(RemoteSnapshotIntegrityError),
                ):
                    read("folder")
                with self.assertRaises(OSError) as closed:
                    os.fstat(fd)
                self.assertEqual(closed.exception.errno, errno.EBADF)

    def test_changed_length_fails_reads_and_checksums(self):
        fstat = os.fstat
        path = self.transport.root / "changing"

        for read in (self.transport.get_bytes, self.transport.stat_sha256_and_size):
            for replacement in (b"", b"xy"):
                with self.subTest(read=read.__name__, replacement=replacement):
                    path.write_bytes(b"x")

                    def resize_after_stat(fd):
                        info = fstat(fd)
                        path.write_bytes(replacement)
                        return info

                    with (
                        patch("os.fstat", resize_after_stat),
                        self.assertRaises(RemoteSnapshotIntegrityError),
                    ):
                        read("changing")

    def test_stat_and_retry_do_not_materialize_another_partition(self):
        payload = b"abcd" * (2 * 1024**2) + b"z"
        self.transport.put_bytes("large", payload)
        expected = ("sha256:" + sha256(payload).hexdigest(), len(payload))
        if not tracemalloc.is_tracing():
            tracemalloc.start()
            self.addCleanup(tracemalloc.stop)
        tracemalloc.reset_peak()
        baseline = tracemalloc.get_traced_memory()[0]
        self.assertEqual(self.transport.stat_sha256_and_size("large"), expected)
        self.transport.put_bytes("large", payload)
        peak = tracemalloc.get_traced_memory()[1]
        self.assertLess(peak - baseline, len(payload) // 2)
