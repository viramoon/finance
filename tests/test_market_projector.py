"""Deterministic tests using the F1 synthetic examples and field overrides."""

from dataclasses import replace
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from fertile_finance.data_layer import market_projector
from fertile_finance.market_projector import (
    ProjectionError,
    WalRecord,
    open_projection,
    projected_partitions,
    read_latest_event,
)
from fertile_finance.market_protocol import Event


_EXAMPLES = Path(__file__).resolve().parents[1] / "protocol" / "v1" / "examples.json"


class MemoryWal:
    def __init__(self, *events):
        self.events = list(events)

    def read_after(self, _source, _product, after, limit):
        batch = self.events[after : after + limit]
        return [
            WalRecord(position, event)
            for position, event in enumerate(batch, after + 1)
        ]


class MarketProjectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        examples = json.loads(_EXAMPLES.read_text(encoding="utf-8"))
        cls.first, cls.second, cls.correction, cls.gap = (
            Event.from_dict(example) for example in examples["events"][:4]
        )
        cls.book = [Event.from_dict(row) for row in examples["events"][-2:]]

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.product = (self.first.source, self.first.product)
        self.marker = self.root.joinpath(
            "finance-state", "market-projection", *self.product, "watermark.json"
        )

    def watermark(self):
        return json.loads(self.marker.read_text(encoding="utf-8"))["projected_through"]

    def latest(self, original):
        return read_latest_event(
            self.root,
            *original.stream_key,
            original.epoch,
            original.seq,
        )

    def project(self, wal, limit=20):
        with open_projection(self.root, *self.product) as projection:
            return projection.project_batch(wal, limit)

    def partitions(self):
        return projected_partitions(self.root, *self.product)

    def assert_readers_reject(self, message):
        with self.assertRaisesRegex(ProjectionError, message):
            self.partitions()
        with self.assertRaisesRegex(ProjectionError, message):
            self.latest(self.first)

    def test_projection_writes_and_reads_a_committed_batch(self):
        self.assertEqual(self.project(MemoryWal(self.first)), 1)
        self.assertEqual(self.watermark(), "1")
        (partition,) = self.partitions()
        self.assertTrue(partition.path.is_file())
        self.assertEqual(self.latest(self.first), self.first)

    def test_partition_indexes_backfill_legacy_files_then_commit_with_new_records(self):
        self.assertEqual(
            self.project(MemoryWal(self.first, self.second, self.second), limit=2), 2
        )
        self.assertEqual(
            self.project(MemoryWal(self.first, self.second, self.second), limit=2), 1
        )
        path = self.marker.with_name("projection.sqlite3")
        with closing(sqlite3.connect(path)) as legacy:
            legacy.executescript("""
                DROP TABLE market_partition_positions;
                DROP TABLE market_partition_directory;
                DROP TABLE market_index_checkpoint;
            """)
        with open_projection(self.root, *self.product) as projection:
            db = projection.db
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (1,))
            self.assertEqual(
                db.execute(
                    "SELECT indexed_through FROM market_index_checkpoint"
                ).fetchone(),
                ("3",),
            )
            self.assertEqual(
                db.execute(
                    "SELECT latest_position FROM market_partition_directory"
                ).fetchone(),
                (f"{2:020d}",),
            )
            self.assertEqual(
                projection.project_batch(
                    MemoryWal(self.first, self.second, self.second, self.correction), 2
                ),
                1,
            )
            self.assertEqual(
                db.execute(
                    "SELECT indexed_through FROM market_index_checkpoint"
                ).fetchone(),
                ("4",),
            )
            self.assertEqual(
                db.execute(
                    "SELECT latest_position, last_available_ts FROM market_partition_directory"
                ).fetchone(),
                (f"{4:020d}", f"{self.correction.first_available_ts.integer:020d}"),
            )
            self.assertEqual(
                db.execute(
                    "SELECT position FROM market_partition_positions ORDER BY position"
                ).fetchall(),
                [(f"{position:020d}",) for position in (1, 2, 4)],
            )
        self.assertEqual(self.latest(self.first), self.correction)

    def test_latest_event_requires_a_unique_wal_position_in_the_partition(self):
        self.project(MemoryWal(self.first, self.second))
        (partition,) = self.partitions()
        with pq.ParquetFile(partition.path) as reader:
            table = reader.read()
        self.assertEqual(self.latest(self.second), self.second)

        for indices in ([0], [0, 1, 1]):
            with self.subTest(indices=indices):
                pq.write_table(table.take(indices), partition.path)
                with self.assertRaisesRegex(
                    ProjectionError, "no unique WAL position 0*2$"
                ):
                    self.latest(self.second)

    def test_latest_rejects_mismatched_envelope_columns_and_digest(self):
        self.project(MemoryWal(self.first, self.second, self.correction))
        (partition,) = self.partitions()
        with pq.ParquetFile(partition.path) as reader:
            table = reader.read(use_threads=False)
        second = self.second.to_dict()
        second["payload"]["price"] = "9999.00"
        retargeted = self.correction.to_dict()
        retargeted["payload"]["target_seq"] = self.second.seq
        repriced = self.correction.to_dict()
        repriced["payload"]["replacement"]["payload"]["price"] = "9998.00"
        license_change = replace(self.second, license="fixture.other")
        revision_change = self.correction.to_dict() | {"revision": "2"}
        for name, index, change in (
            ("swapped event", 1, {"event_json": self.first.to_json()}),
            ("price", 1, {"event_json": json.dumps(second)}),
            ("license", 1, {"event_json": license_change.to_json()}),
            ("column only", 1, {"channel": "other"}),
            ("receipt column", 1, {"receive_ts": 0}),
            ("revision", 2, {"revision": 2, "event_json": json.dumps(revision_change)}),
            (
                "target",
                2,
                {
                    "target_seq": self.second.seq.integer,
                    "event_json": json.dumps(retargeted),
                },
            ),
            ("correction price", 2, {"event_json": json.dumps(repriced)}),
            ("null", 2, {"event_json": None}),
        ):
            with self.subTest(change=name):
                rows = table.to_pylist()
                rows[index].update(change)
                pq.write_table(
                    pa.Table.from_pylist(rows, schema=table.schema), partition.path
                )
                with self.assertRaises(ProjectionError):
                    self.latest(self.second if index == 1 else self.first)
        for invalid in (table.replace_schema_metadata(None), table.slice(1)):
            with self.subTest(rows=invalid.num_rows):
                pq.write_table(invalid, partition.path)
                with self.assertRaises(ProjectionError):
                    self.latest(self.second)
        pq.write_table(table, partition.path)
        self.assertEqual(self.latest(self.second), self.second)
        self.assertEqual(self.latest(self.first), self.correction)

    def test_latest_checks_committed_range_key_revision_and_seen(self):
        self.project(MemoryWal(self.first, self.second, self.correction))
        path = self.marker.with_name("projection.sqlite3")
        original = path.read_bytes()
        for sql in (
            "UPDATE checkpoint SET projected_through='2'",
            "UPDATE checkpoint SET projected_through='18446744073709551616'",
            "UPDATE partitions SET row_count=2",
            f"UPDATE partitions SET last_position='{4:020d}'",
            "UPDATE partitions SET last_position=x'01'",
            f"UPDATE latest SET position='{2:020d}', revision='0'",
            "UPDATE latest SET position='3'",
            "UPDATE latest SET revision='2'",
            "UPDATE latest SET revision='01'",
            "UPDATE latest SET kind='snapshot'",
            "UPDATE seen SET fingerprint=zeroblob(32)",
            "DELETE FROM seen",
        ):
            with self.subTest(sql=sql):
                try:
                    with closing(sqlite3.connect(path)) as db, db:
                        db.execute(sql)
                    with self.assertRaises(ProjectionError):
                        self.latest(self.first)
                finally:
                    path.write_bytes(original)
        self.assertEqual(self.latest(self.first), self.correction)

    def test_latest_does_not_hold_a_read_lock_while_decoding_a_partition(self):
        wal = MemoryWal(self.first)
        self.project(wal)
        reader = pq.ParquetFile

        def advance(*args, **kwargs):
            wal.events.extend((self.second, self.correction))
            self.assertEqual(self.project(wal), 2)
            return reader(*args, **kwargs)

        with patch.object(pq, "ParquetFile", side_effect=advance):
            self.assertEqual(self.latest(self.first), self.first)
        self.assertEqual(self.latest(self.first), self.correction)

    def test_backfill_rejects_wrong_rows_then_resumes_at_last_committed_range(self):
        duplicate = replace(self.first, receive_ts=self.second.receive_ts)
        revised = Event.from_dict(
            self.correction.to_dict()
            | {"seq": str(self.gap.seq.integer + 1), "revision": "2"}
        )
        wal = MemoryWal(
            self.first, duplicate, self.second, self.correction, self.gap, revised
        )
        self.assertEqual(self.project(wal, 2), 2)
        self.assertEqual(self.project(wal), 4)
        _, partition = self.partitions()
        with pq.ParquetFile(partition.path) as reader:
            table = reader.read(use_threads=False)
        path = self.marker.with_name("projection.sqlite3")
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                DROP TABLE market_partition_positions;
                DROP TABLE market_partition_directory;
                DROP TABLE market_index_checkpoint;
            """)
            other = replace(self.correction, instrument_id="QQQ.ARCA")
            license_change = replace(self.correction, license="fixture.other")
            misplaced = table.to_pylist()[0] | {"wal_position": 4}
            for name, change in (
                ("instrument", {"event_json": other.to_json()}),
                ("license", {"event_json": license_change.to_json()}),
                ("column only", {"target_seq": self.second.seq.integer}),
                ("valid row at another position", misplaced),
            ):
                with self.subTest(change=name):
                    rows = table.to_pylist()
                    rows[1].update(change)
                    pq.write_table(
                        pa.Table.from_pylist(rows, schema=table.schema), partition.path
                    )
                    with (
                        self.assertRaises(ProjectionError),
                        open_projection(self.root, *self.product),
                    ):
                        pass
                    self.assertEqual(
                        db.execute(
                            "SELECT indexed_through FROM market_index_checkpoint"
                        ).fetchone(),
                        ("2",),
                    )
                    self.assertEqual(
                        db.execute(
                            "SELECT position FROM market_partition_positions"
                        ).fetchall(),
                        [(f"{1:020d}",)],
                    )
                    self.assertEqual(
                        db.execute(
                            "SELECT latest_position FROM market_partition_directory"
                        ).fetchall(),
                        [(f"{1:020d}",)],
                    )
                    self.assertEqual(
                        db.execute(
                            "SELECT projected_through,pending_through FROM checkpoint"
                        ).fetchone(),
                        ("6", None),
                    )
                    self.assertEqual(self.watermark(), "6")
            pq.write_table(table, partition.path)
            self.assertEqual(self.project(wal), 0)
            self.assertEqual(
                db.execute(
                    "SELECT indexed_through FROM market_index_checkpoint"
                ).fetchone(),
                ("6",),
            )
            self.assertEqual(
                db.execute(
                    "SELECT position FROM market_partition_positions ORDER BY position"
                ).fetchall(),
                [(f"{i:020d}",) for i in (1, 3, 4, 5, 6)],
            )
        self.assertEqual(self.latest(self.first), revised)
        self.assertEqual(self.latest(self.second), self.second)

    def test_latest_event_distinguishes_adjacent_wal_positions_at_uint64_max(self):
        first_position, last_position = 2**64 - 2, 2**64 - 1
        records = [
            WalRecord(first_position, self.first),
            WalRecord(last_position, self.second),
        ]
        wal = MemoryWal()

        with open_projection(self.root, *self.product) as projection:
            # Seed the checkpoint so a two-record WAL page reaches the uint64 boundary.
            with projection.db:
                projection.db.execute(
                    "UPDATE checkpoint SET projected_through=? WHERE singleton=1",
                    (str(first_position - 1),),
                )
            with patch.object(wal, "read_after", return_value=records):
                self.assertEqual(projection.project_batch(wal, 2), 2)

        (partition,) = self.partitions()
        self.assertEqual(
            (partition.first_position, partition.last_position),
            (first_position, last_position),
        )
        self.assertEqual(self.latest(self.first), self.first)
        self.assertEqual(self.latest(self.second), self.second)

    def test_projection_readers_reject_directory_and_file_symlinks(self):
        self.project(MemoryWal(self.first))
        (partition,) = self.partitions()
        index = self.marker.with_name("projection.sqlite3")
        with TemporaryDirectory() as outside:
            outside = Path(outside)
            for path in (
                index.parent.parent,
                index,
                partition.path.parent,
                partition.path,
            ):
                for target_dir in (outside, outside / "worktree"):
                    with self.subTest(path=path, target_dir=target_dir):
                        target_dir.mkdir(exist_ok=True)
                        if target_dir != outside:
                            (target_dir / ".git").mkdir(exist_ok=True)
                            (target_dir / ".git" / "HEAD").write_text(
                                "ref: refs/heads/fixture\n", encoding="utf-8"
                            )
                        target = target_dir / path.name
                        is_directory = path.is_dir()
                        path.rename(target)
                        path.symlink_to(target, target_is_directory=is_directory)
                        self.assert_readers_reject("symbolic links are forbidden")
                        path.unlink()
                        target.rename(path)

    def test_projection_readers_reject_dangling_index_and_sqlite_sidecar_links(self):
        self.project(MemoryWal(self.first))
        self.marker.with_name("projection.sqlite3-journal").symlink_to(
            "missing-journal"
        )
        self.assert_readers_reject("symbolic links are forbidden")
        self.marker.with_name("projection.sqlite3-journal").unlink()
        index = self.marker.with_name("projection.sqlite3")
        index.unlink()
        index.symlink_to("missing-index")
        self.assert_readers_reject("symbolic links are forbidden")

    def test_projection_readers_reject_git_worktree_ancestors_and_nested_checkouts(
        self,
    ):
        self.project(MemoryWal(self.first))
        (partition,) = self.partitions()
        marker = self.root / ".git"
        marker.write_text("gitdir: synthetic-linked-worktree\n", encoding="utf-8")
        self.assert_readers_reject("outside Git working trees")
        marker.unlink()
        marker = partition.path.parent.parent / ".git"
        marker.mkdir()
        (marker / "HEAD").write_text("ref: refs/heads/fixture\n", encoding="utf-8")
        self.assert_readers_reject("outside Git working trees")

    def test_missing_singleton_is_reported_when_opening_a_projection(self):
        self.project(MemoryWal(self.first))
        index = self.marker.with_name("projection.sqlite3")
        original = index.read_bytes()
        for table in ("checkpoint", "market_index_checkpoint"):
            with self.subTest(table=table):
                index.write_bytes(original)
                with closing(sqlite3.connect(index)) as db, db:
                    db.execute(f"DELETE FROM {table}")
                with self.assertRaisesRegex(ProjectionError, "missing .*checkpoint"):
                    self.project(MemoryWal(self.first))

    def test_projection_read_keeps_the_directory_open_until_sqlite_closes(self):
        self.project(MemoryWal(self.first))
        original = self.partitions()
        state = self.marker.parent
        held = self.root / "held-state"
        with TemporaryDirectory() as outside:
            replacement = Path(outside) / "projection.sqlite3"
            with closing(sqlite3.connect(replacement)) as db:
                db.executescript(
                    "PRAGMA user_version=1;"
                    "CREATE TABLE partitions(first_position, last_position, row_count);"
                )
            connect = market_projector.sqlite3.connect

            def move_before_open(*args, **kwargs):
                state.rename(held)
                state.symlink_to(outside, target_is_directory=True)
                return connect(*args, **kwargs)

            with patch.object(
                market_projector.sqlite3, "connect", side_effect=move_before_open
            ) as opened:
                self.assertEqual(self.partitions(), original)
            opened.assert_called_once()
            self.assert_readers_reject("symbolic links are forbidden")

    def test_projection_read_rejects_index_link_installed_at_sqlite_open(self):
        self.project(MemoryWal(self.first))
        index = self.marker.with_name("projection.sqlite3")
        with TemporaryDirectory() as outside:
            other = Path(outside) / "copy.sqlite3"
            other.write_bytes(index.read_bytes())
            connect = market_projector.sqlite3.connect

            def link_before_open(*args, **kwargs):
                index.unlink()
                index.symlink_to(other)
                return connect(*args, **kwargs)

            with (
                patch.object(
                    market_projector.sqlite3, "connect", side_effect=link_before_open
                ) as opened,
                self.assertRaisesRegex(ProjectionError, "symbolic links are forbidden"),
            ):
                self.partitions()
            opened.assert_called_once()

    def test_projection_read_rejects_journal_link_installed_after_sqlite_open(self):
        self.project(MemoryWal(self.first))
        journal = self.marker.with_name("projection.sqlite3-journal")
        connect = market_projector.sqlite3.connect

        def replace_before_query(*args, **kwargs):
            db = connect(*args, **kwargs)
            journal.symlink_to("absent")
            return db

        with (
            patch.object(
                market_projector.sqlite3, "connect", side_effect=replace_before_query
            ) as opened,
            self.assertRaisesRegex(ProjectionError, "symbolic links are forbidden"),
        ):
            self.partitions()
        opened.assert_called_once()
        journal.unlink()
        self.assertEqual(self.latest(self.first), self.first)

    def test_projection_read_keeps_catalog_directory_at_parquet_open(self):
        self.project(MemoryWal(self.first))
        (part,) = self.partitions()
        catalog = part.path.parent
        held = self.root / "held-catalog"
        with TemporaryDirectory() as outside:
            (Path(outside) / part.path.name).write_bytes(b"not a partition")
            original_open = os.open

            def move_before_open(name, flags, *args, **kwargs):
                if Path(name).name == part.path.name:
                    catalog.rename(held)
                    catalog.symlink_to(outside, target_is_directory=True)
                return original_open(name, flags, *args, **kwargs)

            with patch.object(os, "open", side_effect=move_before_open):
                self.assertEqual(self.latest(self.first), self.first)
            self.assertTrue(held.is_dir())
            self.assert_readers_reject("symbolic links are forbidden")

    def test_projection_read_uses_one_data_root_for_both_artifacts(self):
        self.project(MemoryWal(self.first))
        root = self.root
        with TemporaryDirectory(dir=root.parent) as other:
            held = Path(other) / "held"
            replacement = Path(other) / "empty"
            replacement.mkdir()
            connect = market_projector.sqlite3.connect

            def move_after_open(*args, **kwargs):
                db = connect(*args, **kwargs)
                root.rename(held)
                root.symlink_to(replacement, target_is_directory=True)
                return db

            try:
                with patch.object(
                    market_projector.sqlite3, "connect", side_effect=move_after_open
                ) as opened:
                    self.assertEqual(self.latest(self.first), self.first)
                opened.assert_called_once()
            finally:
                if root.is_symlink():
                    root.unlink()
                if held.exists():
                    held.rename(root)

    def test_projection_read_accepts_new_regular_index_at_sqlite_open(self):
        self.project(MemoryWal(self.first))
        index = self.marker.with_name("projection.sqlite3")
        replacement = index.with_suffix(".new")
        replacement.write_bytes(index.read_bytes())
        connect = market_projector.sqlite3.connect

        def publish_before_open(*args, **kwargs):
            os.replace(replacement, index)
            return connect(*args, **kwargs)

        with patch.object(
            market_projector.sqlite3, "connect", side_effect=publish_before_open
        ) as opened:
            self.assertEqual(self.latest(self.first), self.first)
        opened.assert_called_once()

    def test_projection_readers_accept_regular_atomic_replacements(self):
        wal = MemoryWal(self.first)
        self.project(wal)
        (partition,) = self.partitions()
        self.assertEqual(self.latest(self.first), self.first)

        wal.events.extend((self.second, self.correction))
        with TemporaryDirectory(dir=self.root) as staged:
            staged = Path(staged)
            with open_projection(staged, *self.product) as projection:
                projection.project_batch(wal, 1)
                projection.project_batch(wal, 20)
            for part in projected_partitions(staged, *self.product):
                os.replace(part.path, partition.path.with_name(part.path.name))
            staged_index = staged / self.marker.relative_to(self.root).with_name(
                "projection.sqlite3"
            )
            os.replace(staged_index, self.marker.with_name("projection.sqlite3"))

        self.assertEqual(self.latest(self.first), self.correction)
        self.assertEqual(len(self.partitions()), 2)

    def test_same_timestamp_duplicate_and_increasing_revisions(self):
        # Identical prices, quantities and timestamps still describe two
        # different original trades because F1 assigned distinct positions.
        second = replace(self.second, payload=self.first.payload)
        duplicate = replace(self.first, receive_ts=second.receive_ts)
        revised_again = Event.from_dict(
            self.correction.to_dict()
            | {
                "seq": self.gap.seq,
                "cursor": "synthetic-revision-two",
                "revision": "2",
                "payload": {
                    **self.correction.to_dict()["payload"],
                    "replacement": {
                        "kind": "trade",
                        "payload": {
                            "price": "663.1300",
                            "quantity": "3",
                            "side": "buy",
                        },
                    },
                },
            }
        )
        wal = MemoryWal(self.first, second, duplicate, self.correction, revised_again)
        self.assertEqual(self.project(wal), 5)
        self.assertEqual(self.project(wal, 2), 0)
        self.assertEqual(self.watermark(), "5")
        (partition,) = self.partitions()
        self.assertEqual(
            (partition.first_position, partition.last_position, partition.row_count),
            (1, 5, 4),
        )
        rows = pq.ParquetFile(partition.path).read().to_pylist()
        self.assertEqual([row["wal_position"] for row in rows], [1, 2, 4, 5])
        self.assertEqual([row["revision"] for row in rows], [0, 0, 1, 2])
        self.assertEqual(rows[-1]["target_seq"], self.first.seq.integer)
        self.assertEqual(
            [Event.from_json(row["event_json"]) for row in rows],
            [
                self.first,
                second,
                self.correction,
                revised_again,
            ],
        )
        self.assertEqual(
            json.loads(rows[0]["event_json"])["payload"]["price"], "663.1200"
        )
        self.assertEqual(self.latest(self.first), revised_again)
        self.assertEqual(self.latest(second), second)

    def test_unsigned_event_positions_round_trip_in_parquet_and_index(self):
        first, second = self.book
        self.product = (first.source, first.product)
        self.assertEqual(self.project(MemoryWal(first, second)), 2)
        (partition,) = self.partitions()
        table = pq.ParquetFile(partition.path).read()
        self.assertEqual(table["seq"].to_pylist(), [2**64 - 2, 2**64 - 1])
        self.assertEqual(self.latest(second), second)

    def test_option_history_raw_quotes_and_trades_keep_evidence_and_index(self):
        path = _EXAMPLES.parents[1] / "v3" / "examples.json"
        examples = json.loads(path.read_text(encoding="utf-8"))
        quote, trade = [Event.from_dict(event) for event in examples["events"]]
        self.product = (trade.source, trade.product)
        self.assertEqual(self.project(MemoryWal(quote, trade)), 2)
        (partition,) = self.partitions()
        rows = pq.ParquetFile(partition.path).read().to_pylist()
        self.assertEqual(
            [json.loads(row["event_json"]) for row in rows], examples["events"]
        )
        self.assertEqual(self.latest(trade), trade)
        self.assertEqual(self.latest(quote), quote)

    def option_history_wal(self):
        path = _EXAMPLES.parents[1] / "v3" / "examples.json"
        examples = json.loads(path.read_text(encoding="utf-8"))
        wal = MemoryWal(*(Event.from_dict(event) for event in examples["events"]))
        trade = wal.events[-1]
        self.product = (trade.source, trade.product)
        self.marker = self.root.joinpath(
            "finance-state", "market-projection", *self.product, "watermark.json"
        )
        return wal

    def synthetic_worktree(self, path, *, linked=False):
        path.mkdir(parents=True, exist_ok=True)
        if linked:
            (path / ".git").write_text("gitdir: synthetic-checkout\n", encoding="utf-8")
        else:
            (path / ".git").mkdir()
            (path / ".git" / "HEAD").write_text(
                "ref: refs/heads/synthetic\n", encoding="utf-8"
            )

    def test_option_history_projection_rejects_link_to_worktree_at_source_directory(
        self,
    ):
        wal = self.option_history_wal()
        source, _ = self.product
        for components in (
            ("catalog", "market-events"),
            ("finance-state", "market-projection"),
        ):
            with self.subTest(components=components):
                data_root = self.root / components[-1]
                checkout = self.root.joinpath("checkout", components[-1])
                self.synthetic_worktree(checkout)
                parent = data_root.joinpath(*components)
                parent.mkdir(parents=True)
                link = parent / source
                link.symlink_to(checkout, target_is_directory=True)
                with (
                    self.assertRaises(OSError),
                    open_projection(data_root, *self.product) as projection,
                ):
                    projection.project_batch(wal, 20)
                self.assertEqual(list(checkout.iterdir()), [checkout / ".git"])
                self.assertFalse(
                    (data_root / self.marker.relative_to(self.root)).exists()
                )

    def test_option_history_projection_rejects_nested_worktree_directories(self):
        wal = self.option_history_wal()
        for components, linked in (
            (("catalog", "market-events"), False),
            (("finance-state", "market-projection"), True),
        ):
            with self.subTest(components=components):
                data_root = self.root / components[-1]
                checkout = data_root.joinpath(*components, *self.product)
                self.synthetic_worktree(checkout, linked=linked)
                with (
                    self.assertRaisesRegex(ProjectionError, "outside Git worktrees"),
                    open_projection(data_root, *self.product) as projection,
                ):
                    projection.project_batch(wal, 20)
                self.assertEqual(list(checkout.iterdir()), [checkout / ".git"])

    def test_option_history_projection_rejects_linked_index_and_sidecars(self):
        wal = self.option_history_wal()
        checkout = self.root / "checkout"
        self.synthetic_worktree(checkout)
        target = checkout / "protected"
        target.write_bytes(b"fixed synthetic content")
        state = self.marker.parent
        state.mkdir(parents=True)
        for name in (
            "projection.sqlite3",
            "projection.sqlite3-journal",
            "projection.sqlite3-wal",
            "projection.sqlite3-shm",
        ):
            with self.subTest(name=name):
                link = state / name
                link.symlink_to(target)
                with patch.object(market_projector.sqlite3, "connect") as connect:
                    with self.assertRaises((OSError, ProjectionError)):
                        self.project(wal)
                    connect.assert_not_called()
                self.assertEqual(target.read_bytes(), b"fixed synthetic content")
                self.assertTrue(link.is_symlink())
                link.unlink()

    def test_option_history_projection_rejects_state_replacement_before_transaction(
        self,
    ):
        wal = self.option_history_wal()
        state = self.marker.parent
        held = self.root / "held-state"
        checkout = self.root / "checkout"
        self.synthetic_worktree(checkout)
        read = wal.read_after

        def replace_state(*args):
            state.rename(held)
            state.symlink_to(checkout, target_is_directory=True)
            return read(*args)

        with (
            open_projection(self.root, *self.product) as projection,
            patch.object(wal, "read_after", replace_state),
        ):
            with self.assertRaises((OSError, ProjectionError)):
                projection.project_batch(wal, 20)
        self.assertEqual(list(checkout.iterdir()), [checkout / ".git"])
        self.assertEqual(
            json.loads((held / "watermark.json").read_text(encoding="utf-8")),
            {
                "projected_through": "0",
            },
        )
        state.unlink()
        held.rename(state)
        self.assertEqual(self.project(wal), 2)
        self.assertEqual(self.watermark(), "2")

    def test_option_history_projection_rechecks_sidecar_links_before_transaction(self):
        wal = self.option_history_wal()
        checkout = self.root / "checkout"
        self.synthetic_worktree(checkout)
        target = checkout / "protected"
        target.write_bytes(b"fixed synthetic content")
        journal = self.marker.parent / "projection.sqlite3-journal"
        read = wal.read_after

        def add_journal_link(*args):
            journal.symlink_to(target)
            return read(*args)

        with (
            open_projection(self.root, *self.product) as projection,
            patch.object(wal, "read_after", add_journal_link),
        ):
            with self.assertRaisesRegex(ProjectionError, "invalid projection file"):
                projection.project_batch(wal, 20)
        self.assertEqual(target.read_bytes(), b"fixed synthetic content")
        self.assertTrue(journal.is_symlink())
        journal.unlink()
        self.assertEqual(self.watermark(), "0")
        self.assertEqual(self.partitions(), [])

    def test_option_history_projection_rechecks_catalog_before_parquet_publication(
        self,
    ):
        wal = self.option_history_wal()
        catalog = self.root.joinpath("catalog", "market-events", *self.product)
        held = self.root / "held-catalog"
        checkout = self.root / "checkout"
        self.synthetic_worktree(checkout)
        with open_projection(self.root, *self.product) as projection:
            catalog.rename(held)
            catalog.symlink_to(checkout, target_is_directory=True)
            with self.assertRaises((OSError, ProjectionError)):
                projection.project_batch(wal, 20)
        self.assertEqual(list(checkout.iterdir()), [checkout / ".git"])
        self.assertEqual(list(held.iterdir()), [])
        self.assertEqual(self.watermark(), "0")
        catalog.unlink()
        held.rename(catalog)
        self.assertEqual(self.project(wal, limit=1), 2)
        self.assertEqual(self.watermark(), "2")
        self.assertEqual(self.latest(wal.events[-1]), wal.events[-1])

    def test_retry_after_parquet_publish_keeps_original_range_on_a_growing_wal(self):
        wal = MemoryWal(self.first, self.second)
        publish = market_projector._publish_parquet
        destinations = []

        def fail_after_publish(path, rows, *, directory):
            publish(path, rows, directory=directory)
            destinations.append(path)
            raise OSError("synthetic loss after publish")

        with patch.object(
            market_projector, "_publish_parquet", side_effect=fail_after_publish
        ):
            with self.assertRaisesRegex(OSError, "synthetic loss"):
                self.project(wal, 2)
        (path,) = destinations
        inode = path.stat().st_ino
        self.assertEqual(self.partitions(), [])
        self.assertEqual(self.watermark(), "0")
        self.assertIsNone(self.latest(self.first))

        wal.events.extend((self.correction, self.gap))
        self.assertEqual(self.project(wal, 20), 2)
        self.assertEqual(path.stat().st_ino, inode)
        self.assertEqual(self.watermark(), "2")
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.project(wal, 20), 1)
        self.assertEqual(self.watermark(), "4")
        self.assertEqual(
            [(part.first_position, part.last_position) for part in self.partitions()],
            [
                (1, 2),
                (3, 3),
                (4, 4),
            ],
        )
        self.assertEqual(self.latest(self.first), self.correction)

    def test_retry_rejects_mismatched_partition_without_advancing_checkpoint(self):
        wal = MemoryWal(self.first, self.second, self.correction, self.gap)
        self.assertEqual(self.project(wal, 3), 3)
        committed = self.partitions()
        publish = market_projector._publish_parquet

        def fail_after_publish(path, rows, *, directory):
            publish(path, rows, directory=directory)
            raise OSError("synthetic loss after publish")

        with patch.object(
            market_projector, "_publish_parquet", side_effect=fail_after_publish
        ) as interrupted:
            with self.assertRaisesRegex(OSError, "synthetic loss after publish"):
                self.project(wal)
        path, _ = interrupted.call_args.args

        with pq.ParquetFile(path) as reader:
            published = reader.read()
        event_json = published.schema.field("event_json")
        different_event = pa.array([self.second.to_json()], type=event_json.type)
        mismatches = {
            "row content": published.set_column(
                published.schema.get_field_index("event_json"),
                event_json,
                different_event,
            ),
            "schema metadata": published.replace_schema_metadata(
                {
                    **published.schema.metadata,
                    b"finance.market_projection.version": b"2",
                }
            ),
        }

        for mismatch, table in mismatches.items():
            with self.subTest(mismatch=mismatch):
                pq.write_table(table, path)
                with self.assertRaisesRegex(
                    ProjectionError, "existing partition differs from replay at WAL 4$"
                ):
                    self.project(wal)
                self.assertEqual(self.watermark(), "3")
                self.assertEqual(self.partitions(), committed)
                with open_projection(self.root, *self.product) as projection:
                    checkpoint = projection.db.execute(
                        "SELECT projected_through, pending_through FROM checkpoint WHERE singleton=1",
                    ).fetchone()
                self.assertEqual(checkpoint, ("3", "4"))

        pq.write_table(published, path)
        self.assertEqual(self.project(wal), 1)
        self.assertEqual(self.watermark(), "4")
        self.assertEqual(
            [partition.path for partition in self.partitions()],
            [committed[0].path, path],
        )

    def test_checkpoint_commit_before_watermark_repair(self):
        wal = MemoryWal(self.first)
        with open_projection(self.root, *self.product) as projection:
            with patch.object(
                market_projector,
                "atomic_json",
                side_effect=OSError("synthetic disk fault"),
            ):
                with self.assertRaisesRegex(OSError, "synthetic disk fault"):
                    projection.project_batch(wal, 1)
        self.assertEqual(self.watermark(), "0")
        self.assertEqual(self.latest(self.first), self.first)
        self.assertEqual(self.project(wal), 0)
        self.assertEqual(self.watermark(), "1")
        self.assertEqual(len(self.partitions()), 1)

    def test_reject_conflicting_duplicate_without_advancing(self):
        wal = MemoryWal(self.first)
        self.assertEqual(self.project(wal), 1)
        wal.events.append(replace(self.first, payload=self.second.payload))
        with self.assertRaisesRegex(ProjectionError, "conflicting duplicate"):
            self.project(wal)
        self.assertEqual(self.watermark(), "1")
        self.assertEqual(len(self.partitions()), 1)
        self.assertEqual(self.latest(self.first), self.first)

    def test_reject_stale_revision_without_advancing(self):
        wal = MemoryWal(self.first, self.second, self.correction)
        self.assertEqual(self.project(wal), 3)
        wal.events.append(
            replace(self.correction, seq=self.gap.seq, cursor=self.gap.cursor)
        )
        with self.assertRaisesRegex(
            ProjectionError, "invalid correction kind or revision"
        ):
            self.project(wal)
        self.assertEqual(self.watermark(), "3")
        self.assertEqual(self.latest(self.first), self.correction)

    def test_reject_correction_without_original(self):
        with self.assertRaisesRegex(ProjectionError, "missing original"):
            self.project(MemoryWal(self.correction))
        self.assertEqual(self.watermark(), "0")
        self.assertEqual(self.partitions(), [])

    def test_duplicate_only_batch_advances_without_creating_partition(self):
        wal = MemoryWal(self.first, self.first)
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.watermark(), "2")
        (partition,) = self.partitions()
        self.assertEqual((partition.first_position, partition.last_position), (1, 1))

    def test_exclusive_writer_and_contiguous_wal_page_checked(self):
        wal = MemoryWal(self.first)
        with open_projection(self.root, *self.product) as projection:
            with (
                self.assertRaises(BlockingIOError),
                open_projection(self.root, *self.product),
            ):
                pass
            with patch.object(
                wal, "read_after", return_value=[WalRecord(2, self.first)]
            ):
                with self.assertRaisesRegex(ProjectionError, "missing position"):
                    projection.project_batch(wal, 1)
        self.assertEqual(self.watermark(), "0")
        self.assertEqual(self.partitions(), [])

    def prepare_two_partitions(self):
        wal = MemoryWal(self.first, self.second, self.correction)
        for _ in range(2):
            self.assertEqual(self.project(wal, 1), 1)
        first, second = self.partitions()
        self.catalog = first.path.parent
        self.held_catalog = self.root / "held-catalog"
        self.earlier = self.root / "earlier-catalog"
        self.earlier.mkdir()
        (self.earlier / first.path.name).write_bytes(first.path.read_bytes())
        self.assertTrue(second.path.is_file())
        return wal

    def rotate_catalog(self):
        self.catalog.rename(self.held_catalog)
        self.earlier.rename(self.catalog)

    def restore_catalog(self):
        self.assertEqual(len(list(self.catalog.iterdir())), 1)
        self.catalog.rename(self.earlier)
        self.held_catalog.rename(self.catalog)

    def checkpoint(self):
        with closing(
            sqlite3.connect(self.marker.with_name("projection.sqlite3"))
        ) as db:
            return db.execute(
                "SELECT projected_through, pending_through FROM checkpoint"
            ).fetchone()

    def test_lost_writer_lock_stops_before_reading_wal(self):
        wal = self.prepare_two_partitions()
        lock = self.marker.with_name("writer.lock")
        with open_projection(self.root, *self.product) as projection:
            lock.rename(self.root / "previous-lock")
            lock.touch()
            with (
                patch.object(wal, "read_after") as read,
                self.assertRaisesRegex(ProjectionError, "changed"),
            ):
                projection.project_batch(wal, 1)
            read.assert_not_called()
        self.assertEqual(self.checkpoint(), ("2", None))

    def test_lost_partition_during_publication_does_not_become_a_historical_gap(self):
        wal = self.prepare_two_partitions()
        previous = self.partitions()[-1].path
        held = self.root / "previous-file"
        advance = market_projector._advance_market_index

        def remove_tail(db, position):
            advance(db, position)
            previous.rename(held)

        with (
            patch.object(market_projector, "_advance_market_index", remove_tail),
            self.assertRaisesRegex(ProjectionError, "partition"),
        ):
            self.project(wal, 1)
        self.assertEqual(self.checkpoint(), ("2", "3"))
        self.assertEqual(self.watermark(), "2")
        held.rename(previous)
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.latest(self.first), self.correction)

    def test_catalog_changes_while_reading_wal(self):
        wal = self.prepare_two_partitions()
        read = wal.read_after

        def rotate(*args):
            self.rotate_catalog()
            return read(*args)

        with (
            patch.object(wal, "read_after", rotate),
            self.assertRaisesRegex(ProjectionError, "catalog"),
        ):
            self.project(wal, 1)
        self.assertEqual(self.watermark(), "2")
        self.assertEqual(self.checkpoint(), ("2", "3"))
        self.restore_catalog()
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.latest(self.first), self.correction)
        self.assertEqual(self.latest(self.second), self.second)

    def test_older_directory_between_batches_cannot_skip_committed_tail(self):
        wal = self.prepare_two_partitions()
        wal.events.insert(2, self.second)
        self.assertEqual(
            self.project(wal, 1), 1
        )  # No Parquet for duplicate position 3.
        self.rotate_catalog()
        with self.assertRaisesRegex(ProjectionError, "partition"):
            self.project(wal, 1)
        self.assertEqual(self.watermark(), "3")
        self.assertEqual(self.checkpoint(), ("3", None))
        self.restore_catalog()
        with patch.object(pq, "ParquetFile", wraps=pq.ParquetFile) as reads:
            self.assertEqual(self.project(wal, 1), 1)
        reads.assert_not_called()
        self.assertEqual(self.watermark(), "4")

    def test_catalog_rotation_at_publication_keeps_pending_range_on_pinned_directory(
        self,
    ):
        wal = self.prepare_two_partitions()
        publish = market_projector._publish_parquet

        def rotate(path, rows, *, directory):
            self.rotate_catalog()
            publish(path, rows, directory=directory)

        with (
            patch.object(market_projector, "_publish_parquet", rotate),
            self.assertRaisesRegex(ProjectionError, "catalog"),
        ):
            self.project(wal, 1)
        self.assertEqual(self.watermark(), "2")
        self.assertEqual(self.checkpoint(), ("2", "3"))
        self.restore_catalog()
        wal.events.append(self.gap)
        self.assertEqual(self.project(wal), 1)
        self.assertEqual(self.project(wal), 1)
        self.assertEqual(self.project(wal), 0)
        self.assertEqual(self.watermark(), "4")
        self.assertEqual([p.first_position for p in self.partitions()], [1, 2, 3, 4])
        self.assertEqual(self.latest(self.first), self.correction)

    def test_rotation_just_before_commit_rolls_back_duplicate_only_batch(self):
        wal = self.prepare_two_partitions()
        wal.events.insert(2, self.first)
        advance = market_projector._advance_market_index

        def rotate(db, position):
            advance(db, position)
            self.rotate_catalog()

        with (
            patch.object(market_projector, "_advance_market_index", rotate),
            self.assertRaisesRegex(ProjectionError, "catalog"),
        ):
            self.project(wal, 1)
        self.assertEqual(self.checkpoint(), ("2", "3"))
        self.assertEqual(self.watermark(), "2")
        self.restore_catalog()
        self.assertEqual(self.project(wal), 1)
        self.assertEqual(self.project(wal), 1)
        self.assertEqual([p.first_position for p in self.partitions()], [1, 2, 4])

    def test_rotation_during_backfill_preserves_completed_prefix(self):
        wal = self.prepare_two_partitions()
        path = self.marker.with_name("projection.sqlite3")
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                DROP TABLE market_partition_positions;
                DROP TABLE market_partition_directory;
                DROP TABLE market_index_checkpoint;
            """)
        index_row = market_projector._index_partition

        def rotate(db, record):
            index_row(db, record)
            if record.position == 2:
                self.rotate_catalog()

        with (
            patch.object(market_projector, "_index_partition", rotate),
            self.assertRaisesRegex(ProjectionError, "catalog"),
        ):
            self.project(wal, 1)
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(
                db.execute(
                    "SELECT indexed_through FROM market_index_checkpoint"
                ).fetchone(),
                ("1",),
            )
        self.assertEqual(self.checkpoint(), ("2", None))
        self.assertEqual(self.watermark(), "2")
        self.restore_catalog()
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.latest(self.first), self.correction)

    def test_regular_index_or_lock_replaced_while_reading_wal(self):
        wal = self.prepare_two_partitions()
        read = wal.read_after
        for name in ("writer.lock", "projection.sqlite3"):
            with self.subTest(name=name):
                current = self.marker.with_name(name)
                held = self.root / name
                copy = current.read_bytes()

                def rotate(*args):
                    current.rename(held)
                    current.write_bytes(copy)
                    return read(*args)

                with (
                    patch.object(wal, "read_after", rotate),
                    self.assertRaisesRegex(ProjectionError, "changed"),
                ):
                    self.project(wal, 1)
                self.assertEqual(current.read_bytes(), copy)
                held.replace(current)
                self.assertEqual(self.watermark(), "2")
                self.assertEqual(self.checkpoint(), ("2", None))
        self.assertEqual(self.project(wal, 1), 1)
        self.assertEqual(self.latest(self.first), self.correction)


if __name__ == "__main__":
    unittest.main()
