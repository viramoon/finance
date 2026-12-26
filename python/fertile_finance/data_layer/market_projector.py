"""Project committed F1 WAL records into immutable, indexed Parquet ranges."""

from __future__ import annotations

import argparse
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import dataclass
import errno
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
from threading import Event as StopEvent
from typing import Protocol

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import projection_sqlite as sqlite3
from ..core.market_protocol import (
    BarClosed,
    ContextKind,
    Correction,
    Event,
    Kind,
    OptionHistoryKind,
    U64Text,
)


_TOKEN = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
_MAX_BATCH = 4096
_INDEX_NAME = "projection.sqlite3"
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_MARKET_KINDS = frozenset(
    (
        Kind.BAR_CLOSED,
        Kind.TRADE,
        Kind.SNAPSHOT,
        Kind.DELTA,
        *ContextKind,
        *OptionHistoryKind,
    )
)
_DIRECTORY_KINDS = (
    Kind.BAR_CLOSED,
    Kind.TRADE,
    Kind.SNAPSHOT,
    Kind.DELTA,
    ContextKind.FUNDING_RATE,
    ContextKind.OPEN_INTEREST,
    ContextKind.PERPETUAL_CONTEXT,
    OptionHistoryKind.TRADE,
    OptionHistoryKind.QUOTE,
)
_KIND_MASK = {str(kind): 1 << ordinal for ordinal, kind in enumerate(_DIRECTORY_KINDS)}
_MARKET_INDEX = (
    """CREATE TABLE IF NOT EXISTS market_index_checkpoint (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        indexed_through TEXT NOT NULL
    )""",
    "INSERT OR IGNORE INTO market_index_checkpoint VALUES (1, '0')",
    """CREATE TABLE IF NOT EXISTS market_partition_directory (
        instrument_id TEXT NOT NULL, channel TEXT NOT NULL, asset_kind TEXT NOT NULL, venue TEXT NOT NULL,
        kinds INTEGER NOT NULL, first_available_ts TEXT NOT NULL, last_available_ts TEXT NOT NULL,
        latest_position TEXT NOT NULL, latest_snapshot_position TEXT,
        PRIMARY KEY (instrument_id, channel)
    ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS market_partition_positions (
        instrument_id TEXT NOT NULL, channel TEXT NOT NULL, position TEXT NOT NULL,
        event_time TEXT NOT NULL, available_ts TEXT NOT NULL,
        PRIMARY KEY (instrument_id, channel, position)
    ) WITHOUT ROWID""",
    """CREATE INDEX IF NOT EXISTS market_partition_position_time
        ON market_partition_positions (instrument_id, channel, event_time, position)""",
    """CREATE INDEX IF NOT EXISTS market_partition_position_availability
        ON market_partition_positions (instrument_id, channel, available_ts, position)""",
)

_PARQUET_SCHEMA = pa.schema(
    [
        ("wal_position", pa.uint64()),
        ("source", pa.string()),
        ("product", pa.string()),
        ("channel", pa.string()),
        ("instrument_id", pa.string()),
        ("kind", pa.string()),
        ("epoch", pa.uint64()),
        ("seq", pa.uint64()),
        ("revision", pa.uint64()),
        ("exchange_ts", pa.uint64()),
        ("receive_ts", pa.uint64()),
        ("first_available_ts", pa.uint64()),
        ("target_epoch", pa.uint64()),
        ("target_seq", pa.uint64()),
        ("event_json", pa.large_string()),
    ],
    metadata={b"finance.market_projection.version": b"1"},
)

# WAL positions use zero-padded decimal text so ordering remains exact above
# SQLite's signed integer limit. F1 epochs, sequences and revisions retain text.
_INITIALIZE = """
BEGIN;
CREATE TABLE checkpoint (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    projected_through TEXT NOT NULL,
    pending_through TEXT
);
INSERT INTO checkpoint VALUES (1, '0', NULL);
CREATE TABLE seen (
    channel TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    seq TEXT NOT NULL,
    fingerprint BLOB NOT NULL,
    PRIMARY KEY (channel, instrument_id, epoch, seq)
) WITHOUT ROWID;
CREATE TABLE latest (
    channel TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    seq TEXT NOT NULL,
    kind TEXT NOT NULL,
    revision TEXT NOT NULL,
    position TEXT NOT NULL,
    PRIMARY KEY (channel, instrument_id, epoch, seq)
) WITHOUT ROWID;
CREATE TABLE partitions (
    first_position TEXT PRIMARY KEY NOT NULL,
    last_position TEXT NOT NULL,
    row_count INTEGER NOT NULL
) WITHOUT ROWID;
PRAGMA user_version = 1;
COMMIT;
"""


class ProjectionError(ValueError):
    """A committed input or projection artifact failed a consistency check."""


@dataclass(frozen=True, slots=True)
class WalRecord:
    position: int
    event: Event


class WalPageReader(Protocol):
    def read_after(
        self, source: str, product: str, after: int, limit: int
    ) -> list[WalRecord]: ...


@dataclass(frozen=True, slots=True)
class ProjectedPartition:
    path: Path
    first_position: int
    last_position: int
    row_count: int


def _product_paths(data_root: Path, source: str, product: str) -> tuple[Path, Path]:
    if not all(
        isinstance(token, str) and _TOKEN.fullmatch(token)
        for token in (source, product)
    ):
        raise ProjectionError("invalid source or product")
    return (
        data_root / "finance-state" / "market-projection" / source / product,
        data_root / "catalog" / "market-events" / source / product,
    )


def _partition_path(catalog: Path, first: int, last: int) -> Path:
    return catalog / f"positions-{first:020d}-{last:020d}.parquet"


class _Checkout(ProjectionError):
    """A directory on the way to this product is a checkout."""


def _reject_checkout(directory: int) -> None:
    try:
        marker = os.stat(".git", dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return
    if stat.S_ISDIR(marker.st_mode):
        git = os.open(".git", _DIRECTORY_FLAGS, dir_fd=directory)
        try:
            os.stat("HEAD", dir_fd=git, follow_symlinks=False)
        except FileNotFoundError:
            return
        finally:
            os.close(git)
    raise _Checkout("projection must stay outside Git worktrees")


@contextmanager
def _projection_directory(path: Path, *, create: bool, parent: int | None = None):
    """Pin a directory one component at a time, optionally below an open root."""
    if ".." in path.parts:
        raise ProjectionError("projection directory cannot traverse parent paths")
    if parent is None:
        anchor, *parts = path.absolute().parts
        directory = os.open(anchor, _DIRECTORY_FLAGS)
    else:
        if path.is_absolute():
            raise ProjectionError("projection directory must be relative to its root")
        parts = list(path.parts)
        directory = os.dup(parent)
    try:
        if parent is None:
            _reject_checkout(directory)
        for part in parts:
            try:
                child = os.open(part, _DIRECTORY_FLAGS, dir_fd=directory)
            except FileNotFoundError:
                if not create:
                    raise
                try:
                    os.mkdir(part, dir_fd=directory)
                except FileExistsError:
                    pass
                os.fsync(directory)
                child = os.open(part, _DIRECTORY_FLAGS, dir_fd=directory)
            os.close(directory)
            directory = child
            _reject_checkout(directory)
        yield directory
    finally:
        os.close(directory)


def _pinned_path(directory: int) -> Path:
    return Path(f"/proc/self/fd/{directory}")


def _check_regular(
    metadata: os.stat_result, name: str, *, allow_unlinked: bool = False
) -> None:
    if stat.S_ISLNK(metadata.st_mode):
        raise ProjectionError(
            f"invalid projection file {name}, symbolic links are forbidden"
        )
    allowed_links = (0, 1) if allow_unlinked else (1,)
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink not in allowed_links:
        raise ProjectionError(f"invalid projection file {name}")


@contextmanager
def _regular_file(directory: int, name: str, *, create: bool = False):
    flags = (
        os.O_NOFOLLOW
        | os.O_NONBLOCK
        | (os.O_RDWR | os.O_CREAT if create else os.O_RDONLY)
    )
    with os.fdopen(
        os.open(name, flags, 0o666, dir_fd=directory), "r+b" if create else "rb"
    ) as file:
        _check_regular(os.fstat(file.fileno()), name, allow_unlinked=not create)
        yield file


def _check_index_sidecars(directory: int) -> None:
    for suffix in ("-journal", "-wal", "-shm"):
        name = _INDEX_NAME + suffix
        try:
            _check_regular(os.stat(name, dir_fd=directory, follow_symlinks=False), name)
        except FileNotFoundError:
            pass


@contextmanager
def _write_index(directory: int):
    _check_index_sidecars(directory)
    # Keep an identity handle, not another data descriptor whose close
    # could release POSIX locks of concurrent SQLite connections.
    try:
        index = os.open(_INDEX_NAME, os.O_PATH | os.O_NOFOLLOW, dir_fd=directory)
    except FileNotFoundError:
        os.close(
            os.open(
                _INDEX_NAME,
                os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o666,
                dir_fd=directory,
            )
        )
        index = os.open(_INDEX_NAME, os.O_PATH | os.O_NOFOLLOW, dir_fd=directory)
    try:
        _check_regular(os.fstat(index), _INDEX_NAME)
        with closing(sqlite3.connect(directory, read_only=False)) as db:
            metadata = os.stat(_INDEX_NAME, dir_fd=directory, follow_symlinks=False)
            if not os.path.samestat(os.fstat(index), metadata):
                raise ProjectionError("projection index changed while opening")
            yield db, index
    finally:
        os.close(index)


class WalCommand:
    """Read the committed product prefix through the Rust WAL reader."""

    def __init__(self, data_root: Path, executable: str):
        self.command = [executable, "--data-root", str(data_root)]

    def _call(self, command: str, *arguments: str) -> str:
        result = subprocess.run(
            [*self.command, command, *arguments],
            check=True,
            encoding="utf-8",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        return result.stdout

    def products(self) -> list[tuple[str, str]]:
        return [
            (item["source"], item["product"])
            for item in json.loads(self._call("products"))
        ]

    def read_after(
        self, source: str, product: str, after: int, limit: int
    ) -> list[WalRecord]:
        page = self._call(
            "read",
            "--source",
            source,
            "--product",
            product,
            "--after",
            str(after),
            "--limit",
            str(limit),
        )
        records = []
        # JSON strings may contain Unicode line separators; only ASCII LF
        # delimits frames in the helper's stdout.
        for line in page.split("\n"):
            if line:
                row = json.loads(line)
                records.append(
                    WalRecord(
                        U64Text(row["position"]).integer, Event.from_dict(row["event"])
                    )
                )
        return records


def _fingerprint(wire: dict[str, object]) -> bytes:
    # A retry can update the receipt clock. Omit it only from the digest,
    # retaining the first receipt and original field order in event_json.
    content = wire.copy()
    del content["receive_ts"]
    canonical = json.dumps(
        content, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    )
    return sha256(canonical.encode("utf-8")).digest()


def _seen(db: sqlite3.Connection, key: tuple[str, str, str, str]) -> bytes | None:
    row = db.execute(
        "SELECT fingerprint FROM seen WHERE channel=? AND instrument_id=? AND epoch=? AND seq=?",
        key,
    ).fetchone()
    return None if row is None else row[0]


def _index_u64(value: str) -> int:
    try:
        return U64Text(value).integer
    except ValueError as exc:
        raise ProjectionError("invalid unsigned integer in projection index") from exc


def _committed_position(text: str, through: int) -> int:
    if isinstance(text, str) and len(text) == 20 and text.isascii() and text.isdigit():
        position = int(text)
        if 0 < position <= through:
            return position
    raise ProjectionError("invalid committed WAL position")


def _partition_bounds(bounds: tuple[str, str, int], through: int) -> tuple[int, int]:
    first, last, count = bounds
    start = _committed_position(first, through)
    end = _committed_position(last, through)
    if not isinstance(count, int) or not 1 <= count <= end - start + 1 <= _MAX_BATCH:
        raise ProjectionError("invalid committed market partition bounds")
    return start, end


def _latest_entry(
    db: sqlite3.Connection, key: tuple[str, str, str, str], through: int
) -> tuple[str, int, int] | None:
    row = db.execute(
        "SELECT kind, revision, position FROM latest WHERE channel=? AND instrument_id=? AND epoch=? AND seq=?",
        key,
    ).fetchone()
    if row is None:
        return None
    kind, revision, position = row
    return kind, _index_u64(revision), _committed_position(position, through)


def _latest_identity(event: Event) -> tuple[str, str, str, str, str] | None:
    stream = event.channel, event.instrument_id
    correction = event.payload
    if isinstance(correction, Correction):
        return (
            *stream,
            correction.target_epoch,
            correction.target_seq,
            correction.replacement.kind,
        )
    if event.kind in _MARKET_KINDS:
        return (*stream, event.epoch, event.seq, event.kind)
    return None


def _verified_record(
    db: sqlite3.Connection, product_key: tuple[str, str], row: dict
) -> WalRecord:
    position = row["wal_position"]
    raw = row["event_json"]
    try:
        event = Event.from_json(raw)
    except ValueError as exc:
        raise ProjectionError(f"invalid committed event at WAL {position}") from exc
    record = WalRecord(position, event)
    # Corrections have their own seen identity, distinct from the target key in latest.
    key = (event.channel, event.instrument_id, event.epoch, event.seq)
    if (
        (event.source, event.product) != product_key
        or _parquet_row(record, raw) != row
        or _seen(db, key) != _fingerprint(event.to_dict())
    ):
        raise ProjectionError(f"mismatched committed event at WAL {position}")
    return record


def _check_backfill_revision(
    db: sqlite3.Connection, record: WalRecord, through: int
) -> None:
    identity = _latest_identity(record.event)
    if identity is None:
        return
    latest = _latest_entry(db, identity[:4], through)
    if latest is not None:
        kind, revision, position = latest
        # A prior revision may be superseded in a later committed partition.
        if kind == identity[4] and (
            (position == record.position and revision == record.event.revision.integer)
            or (position > record.position and revision > record.event.revision.integer)
        ):
            return
    raise ProjectionError(f"inconsistent revision at WAL {record.position}")


def _index_partition(db: sqlite3.Connection, record: WalRecord) -> None:
    event = record.event
    position = f"{record.position:020d}"
    payload = event.payload
    effective = (
        payload.replacement.payload if isinstance(payload, Correction) else payload
    )
    event_time = (
        effective.open_ts
        if isinstance(effective, BarClosed)
        else event.exchange_ts or event.receive_ts
    )
    key = (event.instrument_id, event.channel)
    observed = f"{event.first_available_ts.integer:020d}"
    db.execute(
        "INSERT INTO market_partition_positions VALUES (?, ?, ?, ?, ?)",
        (*key, position, f"{event_time.integer:020d}", observed),
    )
    if isinstance(payload, Correction):
        db.execute(
            """UPDATE market_partition_directory
                      SET latest_position = ?, last_available_ts = max(last_available_ts, ?)
                      WHERE instrument_id = ? AND channel = ?""",
            (position, observed, *key),
        )
        return
    if event.kind not in _MARKET_KINDS:
        if event.kind in (Kind.GAP, Kind.RESET, Kind.STATUS):
            db.execute(
                """UPDATE market_partition_directory SET latest_position = ?
                          WHERE instrument_id = ? AND channel = ?""",
                (position, *key),
            )
        return
    snapshot = position if event.kind == Kind.SNAPSHOT else None
    db.execute(
        """INSERT INTO market_partition_directory VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(instrument_id, channel) DO UPDATE SET
               kinds = kinds | excluded.kinds,
               first_available_ts = min(first_available_ts, excluded.first_available_ts),
               last_available_ts = max(last_available_ts, excluded.last_available_ts),
               latest_position = excluded.latest_position,
               latest_snapshot_position = coalesce(excluded.latest_snapshot_position, latest_snapshot_position)""",
        (
            *key,
            str(event.asset_kind),
            event.venue,
            _KIND_MASK[str(event.kind)],
            observed,
            observed,
            position,
            snapshot,
        ),
    )


def _market_index_position(db: sqlite3.Connection) -> int | None:
    if (
        db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name = 'market_index_checkpoint'"
        ).fetchone()
        is None
    ):
        return None
    checkpoint = db.execute(
        "SELECT indexed_through FROM market_index_checkpoint WHERE singleton = 1"
    ).fetchone()
    if checkpoint is None:
        raise ProjectionError("missing market partition checkpoint")
    return _index_u64(checkpoint[0])


def _advance_market_index(db: sqlite3.Connection, through: int) -> None:
    db.execute(
        "UPDATE market_index_checkpoint SET indexed_through = ? WHERE singleton = 1",
        (str(through),),
    )


def _backfill_market_index(projection: ProductProjection, through: int) -> None:
    db = projection.db
    catalog = projection.catalog
    catalog_directory = projection.catalog_directory
    product_key = projection.product_key
    indexed = _market_index_position(db)
    if indexed is None:
        with projection.transaction():
            for statement in _MARKET_INDEX:
                db.execute(statement)
        indexed = 0
    if indexed > through:
        raise ProjectionError("market partition index is ahead of the projection")
    while indexed < through:
        # The product writer lock keeps the committed ranges stable. Commit one
        # range at a time so a restart can resume without repeating the prefix.
        partition = db.execute(
            """SELECT first_position, last_position, row_count FROM partitions
                WHERE first_position > ? ORDER BY first_position LIMIT 1""",
            (f"{indexed:020d}",),
        ).fetchone()
        if partition is None:
            # Duplicate-only projection batches do not publish Parquet files.
            with projection.transaction():
                _advance_market_index(db, through)
            return
        with projection.transaction():
            start, end = _partition_bounds(partition, through)
            if start <= indexed:
                raise ProjectionError("invalid committed market partition bounds")
            path = _partition_path(catalog, start, end)
            previous = start - 1
            rows = 0
            with (
                _regular_file(catalog_directory, path.name) as file,
                pq.ParquetFile(file, pre_buffer=False) as parquet,
            ):
                if not parquet.schema_arrow.equals(
                    _PARQUET_SCHEMA, check_metadata=True
                ):
                    raise ProjectionError("invalid committed market partition schema")
                for batch in parquet.iter_batches(batch_size=256, use_threads=False):
                    for row in batch.to_pylist():
                        position = row["wal_position"]
                        if position is None or not previous < position <= end:
                            raise ProjectionError(
                                "invalid committed market partition event"
                            )
                        record = _verified_record(db, product_key, row)
                        _check_backfill_revision(db, record, through)
                        _index_partition(db, record)
                        previous = position
                        rows += 1
            if rows != partition[2]:
                raise ProjectionError("invalid committed market partition row count")
            _advance_market_index(db, end)
        indexed = end


def _parquet_row(record: WalRecord, raw: str) -> dict:
    event = record.event
    correction = event.payload if isinstance(event.payload, Correction) else None
    return {
        "wal_position": record.position,
        "source": event.source,
        "product": event.product,
        "channel": event.channel,
        "instrument_id": event.instrument_id,
        "kind": str(event.kind),
        "epoch": event.epoch.integer,
        "seq": event.seq.integer,
        "revision": event.revision.integer,
        "exchange_ts": event.exchange_ts.integer
        if event.exchange_ts is not None
        else None,
        "receive_ts": event.receive_ts.integer,
        "first_available_ts": event.first_available_ts.integer,
        "target_epoch": correction.target_epoch.integer if correction else None,
        "target_seq": correction.target_seq.integer if correction else None,
        "event_json": raw,
    }


def _publish_parquet(dest: Path, rows: list[dict], *, directory: int) -> None:
    table = pa.Table.from_pylist(rows, schema=_PARQUET_SCHEMA)
    try:
        with _regular_file(directory, dest.name) as existing:
            # Recovery after rename and before SQLite commit. An existing
            # partition is reused only when it matches the intended rows.
            with pq.ParquetFile(existing, pre_buffer=False) as parquet:
                persisted = parquet.read(use_threads=False)
            if not persisted.equals(table, check_metadata=True):
                raise ProjectionError(
                    f"existing partition differs from replay at WAL {rows[0]['wal_position']}"
                )
            os.fsync(existing.fileno())
    except FileNotFoundError:
        name = f".{dest.name}.tmp"
        with suppress(FileNotFoundError):
            # An interrupted batch may have left an unpublished temporary file.
            os.unlink(name, dir_fd=directory)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        fd = os.open(name, flags, 0o666, dir_fd=directory)
        try:
            with os.fdopen(fd, "wb") as temp:
                pq.write_table(table, temp, compression="zstd")
                temp.flush()
                os.fsync(temp.fileno())
            os.replace(name, dest.name, src_dir_fd=directory, dst_dir_fd=directory)
        finally:
            with suppress(FileNotFoundError):
                os.unlink(name, dir_fd=directory)
    os.fsync(directory)


class ProductProjection:
    def __init__(
        self,
        db: sqlite3.Connection,
        state: Path,
        state_directory: int,
        catalog: Path,
        catalog_directory: int,
        lock_fd: int,
        index_fd: int,
        source: str,
        product: str,
    ):
        self.db = db
        self.state = state
        self.state_directory = state_directory
        self.catalog = catalog
        self.catalog_directory = catalog_directory
        self.files = (("writer.lock", lock_fd), (_INDEX_NAME, index_fd))
        self.product_key = (source, product)

    def _check_state(self) -> None:
        # The held directory must still be the product currently published.
        with _projection_directory(self.state, create=False) as named_state:
            if not os.path.samestat(
                os.fstat(named_state), os.fstat(self.state_directory)
            ):
                raise ProjectionError("projection state directory changed")
            for name, fd in self.files:
                metadata = os.stat(name, dir_fd=named_state, follow_symlinks=False)
                if not os.path.samestat(os.fstat(fd), metadata):
                    raise ProjectionError(f"projection {name} changed")
                _check_regular(metadata, name)
            _check_index_sidecars(named_state)

    def _check_writer(self) -> None:
        self._check_state()
        with _projection_directory(self.catalog, create=False) as named_catalog:
            if not os.path.samestat(
                os.fstat(named_catalog), os.fstat(self.catalog_directory)
            ):
                raise ProjectionError("projection catalog directory changed")

    @contextmanager
    def transaction(self):
        self._check_writer()
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._check_writer()
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def check_tail(self, through: int) -> tuple[str, os.stat_result] | None:
        # Duplicate-only batches have no file. Find the newest actual range
        # by primary key, without replaying the historical catalogue.
        tail = self.db.execute(
            """SELECT first_position, last_position, row_count FROM partitions
               ORDER BY first_position DESC LIMIT 1"""
        ).fetchone()
        if tail is None:
            if through and self.db.execute("SELECT 1 FROM seen LIMIT 1").fetchone():
                raise ProjectionError("missing committed projection partition")
            return None
        start, end = _partition_bounds(tail, through)
        name = _partition_path(self.catalog, start, end).name
        return name, self._partition_metadata(name)

    def _partition_metadata(self, name: str) -> os.stat_result:
        try:
            metadata = os.stat(
                name, dir_fd=self.catalog_directory, follow_symlinks=False
            )
        except FileNotFoundError as exc:
            raise ProjectionError("missing committed projection partition") from exc
        _check_regular(metadata, name)
        return metadata

    def _positions(self) -> tuple[int, int | None]:
        checkpoint = self.db.execute(
            "SELECT projected_through, pending_through FROM checkpoint WHERE singleton=1"
        ).fetchone()
        if checkpoint is None:
            raise ProjectionError("missing committed projection checkpoint")
        through, pending = checkpoint
        return _index_u64(through), _index_u64(pending) if pending is not None else None

    def publish_watermark(self) -> None:
        from .collector_store import atomic_json

        self._check_writer()
        through, _ = self._positions()
        watermarks = {"projected_through": str(through)}
        name = "watermark.json"
        try:
            with _regular_file(self.state_directory, name) as file:
                if json.load(file) == watermarks:
                    return
        except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError):
            pass
        atomic_json(_pinned_path(self.state_directory) / name, watermarks)

    def _index_record(self, record: WalRecord) -> dict | None:
        """Return a Parquet row only for the first delivery of an event."""
        event = record.event
        stream = (event.channel, event.instrument_id)
        key = (*stream, str(event.epoch), str(event.seq))
        wire = event.to_dict()
        digest = _fingerprint(wire)
        previous = _seen(self.db, key)
        if previous is not None:
            if previous != digest:
                raise ProjectionError(f"conflicting duplicate at WAL {record.position}")
            return None
        self.db.execute("INSERT INTO seen VALUES (?, ?, ?, ?, ?)", (*key, digest))
        if event.kind in _MARKET_KINDS:
            self.db.execute(
                "INSERT INTO latest VALUES (?, ?, ?, ?, ?, ?, ?)",
                (*key, str(event.kind), "0", f"{record.position:020d}"),
            )
        if isinstance(event.payload, Correction):
            self._index_correction(record, stream)
        raw = json.dumps(wire, ensure_ascii=False, separators=(",", ":"))
        return _parquet_row(record, raw)

    def _index_correction(self, record: WalRecord, stream: tuple[str, str]) -> None:
        event = record.event
        correction = event.payload
        assert isinstance(correction, Correction)
        target = (*stream, str(correction.target_epoch), str(correction.target_seq))
        original = self.db.execute(
            "SELECT kind, revision FROM latest WHERE channel=? AND instrument_id=? AND epoch=? AND seq=?",
            target,
        ).fetchone()
        if original is None:
            raise ProjectionError(
                f"missing original for correction at WAL {record.position}"
            )
        kind, revision = original
        if correction.replacement.kind != kind or event.revision.integer <= int(
            revision
        ):
            raise ProjectionError(
                f"invalid correction kind or revision at WAL {record.position}"
            )
        self.db.execute(
            "UPDATE latest SET revision=?, position=? WHERE channel=? AND instrument_id=? AND epoch=? AND seq=?",
            (str(event.revision), f"{record.position:020d}", *target),
        )

    def project_batch(self, reader: WalPageReader, limit: int) -> int:
        if not 1 <= limit <= _MAX_BATCH:
            raise ProjectionError(f"batch size must be in 1..{_MAX_BATCH}")
        self._check_state()
        through, pending = self._positions()
        prior = self.check_tail(through)
        count = limit if pending is None else pending - through
        if not 1 <= count <= _MAX_BATCH:
            raise ProjectionError("invalid pending projection range")
        records = reader.read_after(*self.product_key, through, count)
        if len(records) > count or any(
            record.position != position
            or (record.event.source, record.event.product) != self.product_key
            for position, record in enumerate(records, through + 1)
        ):
            raise ProjectionError(
                "WAL page has a missing position or incorrect product"
            )
        last = through + len(records)
        if pending is not None and last != pending:
            raise ProjectionError("WAL prefix ends inside a pending projection range")
        self._check_state()
        if not records:
            self.publish_watermark()
            return 0

        if pending is None:
            # Pin this exact range before publishing so a growing WAL or a
            # changed page size cannot create overlapping files after restart.
            with self.db:
                self.db.execute(
                    "UPDATE checkpoint SET pending_through=? WHERE singleton=1",
                    (str(last),),
                )
                # The reservation belongs to the state only. A failed catalog
                # check must preserve its exact range for the next attempt.
                self._check_state()
        first = through + 1
        with self.transaction():
            rows = []
            for record in records:
                row = self._index_record(record)
                if row is not None:
                    _index_partition(self.db, record)
                    rows.append(row)
            if rows:
                _publish_parquet(
                    _partition_path(self.catalog, first, last),
                    rows,
                    directory=self.catalog_directory,
                )
                self.db.execute(
                    "INSERT INTO partitions VALUES (?, ?, ?)",
                    (f"{first:020d}", f"{last:020d}", len(rows)),
                )
            self.db.execute(
                "UPDATE checkpoint SET projected_through=?, pending_through=NULL WHERE singleton=1",
                (str(last),),
            )
            _advance_market_index(self.db, last)
            if prior is not None:
                name, previous = prior
                if not os.path.samestat(previous, self._partition_metadata(name)):
                    raise ProjectionError("committed projection partition changed")
        self.publish_watermark()
        return len(records)


@contextmanager
def open_projection(data_root: Path, source: str, product: str):
    state, catalog = _product_paths(data_root, source, product)
    with (
        _projection_directory(state, create=True) as state_directory,
        _projection_directory(catalog, create=True) as catalog_directory,
        _regular_file(state_directory, "writer.lock", create=True) as lock,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with _write_index(state_directory) as (db, index_fd):
            db.execute("PRAGMA synchronous=EXTRA")
            version = db.pragma("user_version")
            if version == 0:
                if any(
                    name.endswith(".parquet") for name in os.listdir(catalog_directory)
                ):
                    raise ProjectionError(
                        "Parquet exists without its projection index; rebuild both together"
                    )
                db.execute(_INITIALIZE)
                os.fsync(state_directory)
            elif version != 1:
                raise ProjectionError("unsupported projection index version")
            projection = ProductProjection(
                db,
                state,
                state_directory,
                catalog,
                catalog_directory,
                lock.fileno(),
                index_fd,
                source,
                product,
            )
            projection._check_writer()
            through, _ = projection._positions()
            projection.check_tail(through)
            _backfill_market_index(projection, through)
            projection.publish_watermark()
            yield projection


@contextmanager
def _read_directory(path: Path, parent: int | None = None):
    # Catch only errors from traversing the directory, not errors raised
    # by a consumer inside the context.
    with ExitStack() as stack:
        try:
            directory = stack.enter_context(
                _projection_directory(path, create=False, parent=parent)
            )
        except FileNotFoundError:
            directory = None
        except NotADirectoryError as exc:
            raise ProjectionError(
                "expected a directory, symbolic links are forbidden"
            ) from exc
        except _Checkout as exc:
            raise ProjectionError(
                "projection paths must be outside Git working trees"
            ) from exc
        yield directory


def _read_file_present(directory: int, name: str) -> bool:
    try:
        metadata = os.stat(name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return False
    _check_regular(metadata, name)
    return True


@contextmanager
def _read_index(root: int | None, state: Path):
    if root is None:
        yield None
        return
    with _read_directory(state, root) as directory:
        if directory is None or not _read_file_present(directory, _INDEX_NAME):
            yield None
            return
        _check_index_sidecars(directory)
        try:
            with closing(sqlite3.connect(directory, read_only=True)) as db:
                if db.pragma("user_version") != 1:
                    raise ProjectionError("unsupported projection index version")
                yield db
        except sqlite3.CantOpenError as exc:
            raise ProjectionError(
                "cannot open projection index or sidecar, symbolic links are forbidden"
            ) from exc


def projected_partitions(
    data_root: Path, source: str, product: str
) -> list[ProjectedPartition]:
    """List the committed Parquet files in ascending local WAL order."""
    root = data_root.absolute()
    state, catalog = _product_paths(root, source, product)
    with (
        _read_directory(root) as directory,
        _read_index(directory, state.relative_to(root)) as db,
    ):
        if directory is None or db is None:
            return []
        partitions = []
        with _read_directory(catalog.relative_to(root), directory) as catalog_directory:
            for first, last, count in db.execute(
                "SELECT first_position, last_position, row_count FROM partitions ORDER BY first_position"
            ):
                path = _partition_path(catalog, int(first), int(last))
                if catalog_directory is None or not _read_file_present(
                    catalog_directory, path.name
                ):
                    raise ProjectionError(
                        f"committed projection file missing for WAL range {first}..{last}"
                    )
                partitions.append(
                    ProjectedPartition(path, int(first), int(last), count)
                )
        return partitions


def read_latest_event(
    data_root: Path,
    source: str,
    product: str,
    channel: str,
    instrument_id: str,
    epoch: str,
    seq: str,
) -> Event | None:
    """Read the original event or latest correction for a projected F1 position."""
    root = data_root.absolute()
    state, catalog = _product_paths(root, source, product)
    with (
        _read_directory(root) as directory,
        _read_index(directory, state.relative_to(root)) as db,
    ):
        if directory is None or db is None:
            return None
        # Read the watermark, revision and partition from one committed snapshot.
        db.execute("BEGIN")
        checkpoint = db.execute(
            "SELECT projected_through FROM checkpoint WHERE singleton = 1"
        ).fetchone()
        if checkpoint is None:
            raise ProjectionError("missing committed projection checkpoint")
        through = _index_u64(checkpoint[0])
        key = (channel, instrument_id, U64Text(epoch), U64Text(seq))
        latest = _latest_entry(db, key, through)
        if latest is None:
            return None
        kind, revision, position = latest
        bounds = db.execute(
            """SELECT first_position, last_position, row_count FROM partitions
               WHERE first_position<=? ORDER BY first_position DESC LIMIT 1""",
            (f"{position:020d}",),
        ).fetchone()
        # Both seen entries and committed Parquet ranges are immutable. Do not
        # block a concurrent projection commit while decoding the file.
        db.execute("COMMIT")
        if bounds is None:
            raise ProjectionError(
                f"projection index has no file for WAL position {position}"
            )
        start, end = _partition_bounds(bounds, through)
        if not start <= position <= end:
            raise ProjectionError(
                f"WAL position {position} outside committed partition"
            )
        parquet = _partition_path(catalog, start, end)
        with ExitStack() as stack:
            catalog_directory = stack.enter_context(
                _read_directory(catalog.relative_to(root), directory)
            )
            try:
                if catalog_directory is None:
                    raise FileNotFoundError
                file = stack.enter_context(
                    _regular_file(catalog_directory, parquet.name)
                )
            except FileNotFoundError as exc:
                raise ProjectionError(
                    f"committed projection file missing for WAL position {position}"
                ) from exc
            except OSError as exc:
                if exc.errno not in (errno.ELOOP, errno.EISDIR):
                    raise
                raise ProjectionError(
                    "expected a regular partition, symbolic links are forbidden"
                ) from exc
            # Dataset scans can release Python-backed files or buffers on Arrow
            # workers after read_table returns, racing interpreter shutdown.
            with pq.ParquetFile(file, pre_buffer=False) as reader:
                if not reader.schema_arrow.equals(_PARQUET_SCHEMA, check_metadata=True):
                    raise ProjectionError("invalid committed market partition schema")
                if reader.metadata.num_rows > _MAX_BATCH:
                    raise ProjectionError("oversized committed market partition")
                table = reader.read(use_threads=False)
        mask = pc.call_function(
            "equal", [table["wal_position"], pa.scalar(position, pa.uint64())]
        )
        matches = pc.call_function("indices_nonzero", [mask])
        if len(matches) != 1:
            raise ProjectionError(
                f"projection file has no unique WAL position {position:020d}"
            )
        if table.num_rows != bounds[2]:
            raise ProjectionError("invalid committed market partition row count")
        row = table.slice(matches[0].as_py(), 1).to_pylist()[0]
        event = _verified_record(db, (source, product), row).event
        if (
            _latest_identity(event) != (*key, kind)
            or event.revision.integer != revision
        ):
            raise ProjectionError(f"mismatched latest event at WAL {position}")
        return event


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", required=True, type=Path)
    parser.add_argument("--wal-bin", default="finance-market-wal")
    parser.add_argument("--batch-size", default=512, type=int)
    parser.add_argument("--poll-seconds", default=1.0, type=float)
    parser.add_argument(
        "--once", action="store_true", help="exit after catching up to the WAL"
    )
    args = parser.parse_args()
    if not 1 <= args.batch_size <= _MAX_BATCH:
        parser.error(f"--batch-size must be in 1..{_MAX_BATCH}")
    if not math.isfinite(args.poll_seconds) or args.poll_seconds <= 0:
        parser.error("--poll-seconds must be positive")

    stop = StopEvent()

    def request_stop(_signum, _frame):
        stop.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)
    try:
        data_root = args.data_root.absolute()
        # Preserve every component for no-follow checks. A missing root is
        # valid for discovery before the collector creates its first product.
        with (
            suppress(FileNotFoundError),
            _projection_directory(data_root, create=False),
        ):
            pass
        wal = WalCommand(data_root, args.wal_bin)
        while not stop.is_set():
            processed = 0
            for source, product in wal.products():
                if stop.is_set():
                    break
                with open_projection(data_root, source, product) as projection:
                    processed += projection.project_batch(wal, args.batch_size)
            if not processed:
                if args.once:
                    break
                stop.wait(args.poll_seconds)
    except subprocess.CalledProcessError as exc:
        print(
            f"finance-projector: WAL reader exited with status {exc.returncode}",
            file=sys.stderr,
        )
        return 1
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"finance-projector: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
