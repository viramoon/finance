"""Two verified archive copies and a disposable, leased local Parquet cache."""

from contextlib import contextmanager, closing, nullcontext
from dataclasses import dataclass
from datetime import date
import fcntl
import hashlib
import hmac
from io import FileIO
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
from tempfile import TemporaryDirectory
from time import time_ns
from typing import BinaryIO, Iterator

from ..core.epoch import unix_nanos
from ..core.historical_types import future_spec
from .history_partitions import (
    INSTRUMENT,
    TOKEN,
    Partition,
    Series,
    canonical,
    document,
    frames,
    hot_since,
    futures_session,
    pack,
    sessions,
)
from .history_storage import (
    bind_volume,
    Replica,
    digest,
    directory,
    external,
    flush,
    private,
    replicas,
)

MAX_RECEIPT = 4096
MAX_PARTITION = 8 * 1024**3
SECOND = 1_000_000_000


class RevisionMismatch(ValueError):
    """The staged bytes conflict with a receipt before any remote mutation."""


@dataclass
class PublicationBudget:
    """Shared by sequential publishers within one batch and series."""

    remaining: int

    def reserve(self) -> None:
        if self.remaining <= 0:
            raise ValueError("archive batch limit reached")
        self.remaining -= 1


class _StagingFile(FileIO):
    """Bound even the in-progress Parquet, including row groups and the footer."""

    def __init__(self, path: Path, limit: int, critical: int):
        super().__init__(path, "xb")
        self.limit = limit
        self.critical = critical

    def write(self, b):
        size = memoryview(b).nbytes
        if self.tell() + size > self.limit:
            raise ValueError("history partition too large")
        usage = shutil.disk_usage(self.fileno())
        if (
            usage.free < size
            or 100 * (usage.used + size) >= self.critical * usage.total
        ):
            raise ValueError("history disk under pressure; publication suspended")
        written = super().write(b)
        if written != size:
            raise OSError("incomplete history staging write")
        return written


@dataclass(frozen=True)
class Receipt:
    key: str
    sha256: str
    size: int
    rows: int
    available: int

    def encode(self, secret: bytes) -> bytes:
        body = canonical(vars(self))
        return hmac.digest(secret, body, "sha256").hex().encode() + b"\n" + body

    @classmethod
    def decode(cls, raw: bytes, secret: bytes, key: str) -> "Receipt":
        signature, _, body = raw.partition(b"\n")
        if len(raw) > MAX_RECEIPT or not hmac.compare_digest(
            signature, hmac.digest(secret, body, "sha256").hex().encode()
        ):
            raise ValueError("invalid history receipt signature")
        item = cls(**document(body))
        if (
            item.key != key
            or not re.fullmatch("[a-f0-9]{64}", item.sha256)
            or not 0 < item.size <= MAX_PARTITION
            or item.rows <= 0
            or item.available <= 0
        ):
            raise ValueError("invalid history receipt")
        return item

    @property
    def object(self) -> str:
        return self.sha256 + ".parquet"


@contextmanager
def _locked(path: Path, *, blocking: bool = True):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield
    finally:
        os.close(fd)


class History:
    """One local cache, many readers. The remote index is addressed by session."""

    def __init__(self, config: Path):
        settings = document(private(config))
        optional = {"protected", "held_file", "watermarks"}
        if (
            set(settings) - optional
            != {"version", "cache", "storage", "catalog_key", "series", "max_bytes"}
            or type(settings["version"]) is not int
            or settings["version"] != 1
            or not re.fullmatch(r"[0-9a-f]{64}", settings["catalog_key"])
            or type(settings["max_bytes"]) is not int
            or settings["max_bytes"] <= 0
            or not isinstance(settings["series"], dict)
            or not settings["series"]
        ):
            raise ValueError("invalid history configuration")
        self.secret = bytes.fromhex(settings["catalog_key"])
        self.budget = settings["max_bytes"]
        self.levels = settings.get("watermarks", [70, 80, 90, 95])
        if (
            not isinstance(self.levels, list)
            or len(self.levels) != 4
            or any(type(n) is not int for n in self.levels)
            or not 0
            < self.levels[0]
            < self.levels[1]
            < self.levels[2]
            < self.levels[3]
            <= 100
        ):
            raise ValueError("invalid history watermarks")
        self.series = {k: Series.approved(v) for k, v in settings["series"].items()}
        self.by_id = {v.identity: v for v in self.series.values()}
        if len(self.series) != len(self.by_id) or not all(
            TOKEN.fullmatch(k) for k in self.series
        ):
            raise ValueError("ambiguous history series")
        self.pins = settings.get("protected", [])
        if not isinstance(self.pins, list) or not all(
            INSTRUMENT.fullmatch(x) for x in self.pins
        ):
            raise ValueError("invalid protected history instruments")
        self.held_file = (
            external(Path(settings["held_file"])) if "held_file" in settings else None
        )
        self.root = directory(Path(settings["cache"]) / "history-v1")
        volumes = replicas(settings["storage"], self.root)
        self.objects = directory(self.root / "objects")
        self.locks = directory(self.root / "locks")
        self.db = self.root / "cache.sqlite3"
        with self._index() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS volumes(
                path TEXT PRIMARY KEY, device TEXT NOT NULL, inode TEXT NOT NULL)""")
            self.volumes = tuple(bind_volume(db, volume) for volume in volumes)
            db.execute("""CREATE TABLE IF NOT EXISTS cache(
                key TEXT PRIMARY KEY, series TEXT NOT NULL, instrument TEXT NOT NULL,
                day TEXT NOT NULL, receipt BLOB NOT NULL, size INTEGER NOT NULL,
                touched INTEGER NOT NULL, hold_until INTEGER NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS lru ON cache(touched,key)")
            # Series identities are opaque. Persist only the public channel binding,
            # including approved series already cached before this migration.
            db.execute("""CREATE TABLE IF NOT EXISTS history_series(
                identity TEXT PRIMARY KEY, source TEXT, product TEXT, channel TEXT)""")
            db.executemany(
                "INSERT OR REPLACE INTO history_series VALUES(?,?,?,?)",
                [
                    (identity, s.source, s.product, s.channel)
                    for identity, s in self.by_id.items()
                ],
            )
            db.execute("CREATE TABLE IF NOT EXISTS prefetching(key TEXT PRIMARY KEY)")
            # Keep a single aggregate instead of scanning all cached sessions
            # on every admission (a multi-year universe has millions of rows).
            db.execute(
                "CREATE TABLE IF NOT EXISTS usage(id INTEGER PRIMARY KEY, n INTEGER, bytes INTEGER)"
            )
            db.execute("INSERT OR IGNORE INTO usage VALUES(1,0,0)")
            db.execute("""CREATE TRIGGER IF NOT EXISTS inserted AFTER INSERT ON cache
                       BEGIN UPDATE usage SET n=n+1, bytes=bytes+NEW.size; END""")
            db.execute("""CREATE TRIGGER IF NOT EXISTS resized AFTER UPDATE OF size ON cache
                       BEGIN UPDATE usage SET bytes=bytes+NEW.size-OLD.size; END""")
            db.execute("""CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON cache
                       BEGIN UPDATE usage SET n=n-1, bytes=bytes-OLD.size; END""")

    @contextmanager
    def _index(self):
        if self.db.is_symlink():
            raise ValueError("invalid history cache index")
        with closing(sqlite3.connect(self.db, timeout=10)) as db, db:
            db.row_factory = sqlite3.Row
            yield db

    def _lock(self, key: str) -> Path:
        # A bounded set of stripes covers both publication and lookup races.
        return self.locks / key[:4]

    def _object(self, key: str) -> Path:
        if not re.fullmatch("[a-f0-9]{64}", key):
            raise ValueError("invalid history cache key")
        return self.objects / (key + ".parquet")

    def window(
        self, name: str, instrument: str, start: date, end: date
    ) -> list[Partition]:
        if name not in self.series:
            raise ValueError("unapproved history series")
        return [
            Partition(self.series[name], instrument, s) for s in sessions(start, end)
        ]

    def _authorize(self, part: Partition) -> None:
        day = part.session.day
        if self.by_id.get(part.series.identity) != part.series:
            raise ValueError("unapproved history partition")
        if (
            part.series.channel == "ingest.rows"
            and part.series.source == "ibkr"
            and part.session.closes - part.session.opens > 390 * 60_000_000_000
            and future_spec(part.instrument.partition(".R")[0]) is not None
        ):
            if futures_session(day) != part.session:
                raise ValueError("invalid futures partition")
        elif sessions(day, day) != [part.session]:
            raise ValueError("unapproved history partition")

    def _install(self, part: Partition, receipt: Receipt, path: Path, hold: int):
        key = part.key
        with path.open("rb") as stream:
            os.fsync(stream.fileno())
        os.chmod(path, 0o600)
        # A crash can leave a verified file before its index row. A later
        # authenticated fetch can replace it; it is never trusted by name.
        target = self._object(key)
        if not target.exists() or digest(target) != receipt.sha256:
            path.replace(target)
            flush(self.objects)
        with self._index() as db:
            db.execute(
                """INSERT INTO cache VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(key) DO UPDATE SET receipt=excluded.receipt, size=excluded.size,
                touched=excluded.touched, hold_until=max(cache.hold_until,excluded.hold_until)""",
                (
                    key,
                    part.series.identity,
                    part.instrument,
                    part.session.day.isoformat(),
                    receipt.encode(self.secret),
                    receipt.size,
                    time_ns(),
                    hold,
                ),
            )

    def publish(
        self,
        part: Partition,
        stream: BinaryIO,
        *,
        expected_marker: str | None = None,
        budget: PublicationBudget | None = None,
    ) -> Receipt:
        self._authorize(part)
        key = part.key
        with _locked(self._lock(key)), TemporaryDirectory(dir=self.root) as temp:
            body = Path(temp) / "body"
            with _StagingFile(
                body, min(MAX_PARTITION, self.budget), self.levels[3]
            ) as output:
                count, latest = pack(stream, part, output, time_ns())
            item = Receipt(key, digest(body), body.stat().st_size, count, latest)
            # An empty replacement store has no receipt to contradict a
            # revision. The producer ledger still binds the original digest.
            if (
                expected_marker is not None
                and expected_marker != f"{key}:{item.sha256}"
            ):
                raise RevisionMismatch("staged data differs from committed history")
            if item.size > min(MAX_PARTITION, self.budget):
                raise ValueError("history partition too large")
            index = Path(temp) / "receipt"
            signed = item.encode(self.secret)
            index.write_bytes(signed)
            with self._index() as db:
                prior = db.execute(
                    "SELECT receipt FROM cache WHERE key=?", (key,)
                ).fetchone()
            if prior and prior["receipt"] != signed:
                raise RevisionMismatch("conflicting local history receipt")
            index_hash = digest(index)

            def check_receipts(conflict=ValueError):
                for volume in self.volumes:
                    if (
                        volume.exists(key + ".json")
                        and volume.checksum(key + ".json") != index_hash
                    ):
                        raise conflict("conflicting or damaged history archive")

            # Reject known conflicts before uploading any immutable body. Check
            # again before filling gaps in case another publisher ran meanwhile.
            check_receipts(RevisionMismatch)
            # An upload may succeed even when the producer's subsequent
            # ledger update fails. Charge before the first remote mutation,
            # after validation (empty and invalid sources consume no slot).
            if budget is not None:
                budget.reserve()
            # Publish immutable receipts only after BOTH payloads have passed
            # remote read-back. A retry may fill a missing copy, never overwrite.
            for name, path, expected in (
                (item.object, body, item.sha256),
                (key + ".json", index, index_hash),
            ):
                if path == index:
                    check_receipts()
                for volume in self.volumes:
                    volume.put(name, path)
                    if volume.checksum(name) != expected:
                        raise ValueError("conflicting or damaged history archive")
            # Serialize admission, never local hits or readers. Otherwise two
            # simultaneous cache misses can both reserve the last free bytes.
            with _locked(self.root / "admission.lock"):
                with self._index() as db:
                    existing = db.execute(
                        "SELECT size FROM cache WHERE key=?", (key,)
                    ).fetchone()
                delta = item.size - (existing[0] if existing else 0)
                self._make_room(key, max(0, delta), staged=True)
                self._install(part, item, body, 0)
        return item

    def _receipt(self, volume: Replica, key: str, temp: Path) -> Receipt:
        index = temp / "receipt"
        volume.fetch(key + ".json", index, MAX_RECEIPT)
        return Receipt.decode(index.read_bytes(), self.secret, key)

    def verify_copies(self, part: Partition, marker: str) -> None:
        """Before a dependent release, revalidate both durable copies by version."""
        self._authorize(part)
        with _locked(self._lock(part.key)), TemporaryDirectory(dir=self.root) as temp:
            prior = None
            for volume in self.volumes:
                item = self._receipt(volume, part.key, Path(temp))
                if (
                    marker != f"{part.key}:{item.sha256}"
                    or (prior is not None and prior != item)
                    or volume.checksum(item.object) != item.sha256
                ):
                    raise ValueError("unverified dependent archive")
                prior = item

    def ensure_copies(self, part: Partition, marker: str | None = None) -> str:
        """Repair an absent replica from authenticated bytes, never replace a revision."""
        with (
            self.lease(part) as (body, item),
            TemporaryDirectory(dir=self.root) as temp,
        ):
            actual = f"{part.key}:{item.sha256}"
            if marker is not None and actual != marker:
                raise RevisionMismatch("different archive revision")
            index = Path(temp) / "receipt"
            index.write_bytes(item.encode(self.secret))
            name = part.key + ".json"
            signed = digest(index)
            # Do not publish even a body under a conflicting receipt.
            for volume in self.volumes:
                if volume.exists(name) and volume.checksum(name) != signed:
                    raise RevisionMismatch("conflicting history receipt")
            for key, path, expected in (
                (item.object, body, item.sha256),
                (name, index, signed),
            ):
                for volume in self.volumes:
                    if not volume.exists(key):
                        volume.put(key, path)
                    if volume.checksum(key) != expected:
                        raise ValueError("unverified history copy")
            return actual

    def _fetch(
        self,
        part: Partition,
        as_of: int,
        hold: int,
        known: Receipt | None,
        cached_bytes: int,
    ) -> Receipt:
        key = part.key
        with TemporaryDirectory(dir=self.root) as temp:
            folder = Path(temp)
            body = folder / "body"
            candidates = []
            no_receipt = []
            for volume in self.volumes:
                try:
                    item = self._receipt(volume, key, folder)
                except FileNotFoundError:
                    no_receipt.append(volume)
                    continue
                except (ValueError, OSError):
                    continue
                if known and item != known:
                    raise ValueError("conflicting authenticated history receipts")
                known = item
                candidates.append((volume, item))
            if known is not None and candidates:
                # A surviving signed receipt also authenticates the matching
                # payload on a replica whose index file was lost.
                candidates.extend((v, known) for v in no_receipt)
            for volume, item in candidates:
                if item.available > as_of:
                    raise ValueError("history is not available at strategy time")
                self._make_room(key, item.size - cached_bytes, download=item.size)
                try:
                    volume.fetch(item.object, body, item.size)
                    if body.stat().st_size != item.size or digest(body) != item.sha256:
                        raise ValueError("corrupt history object")
                except (ValueError, OSError):
                    body.unlink(missing_ok=True)
                    continue
                self._install(part, item, body, hold)
                return item
        raise ValueError(f"missing or unverified history session {part.session.day}")

    def cached_receipt(self, part: Partition) -> Receipt | None:
        """Check local content without warming, fetching or touching the cache."""
        self._authorize(part)
        if self.db.is_symlink():
            raise ValueError("invalid history cache index")
        with closing(sqlite3.connect(f"{self.db.as_uri()}?mode=ro", uri=True)) as db:
            row = db.execute(
                "SELECT receipt FROM cache WHERE key=?", (part.key,)
            ).fetchone()
        if row is None:
            return None
        receipt = Receipt.decode(row[0], self.secret, part.key)
        path = self._object(part.key)
        if path.is_symlink() or not path.is_file():
            return None
        if path.stat().st_size != receipt.size or digest(path) != receipt.sha256:
            raise ValueError("local archive differs from authenticated receipt")
        return receipt

    @contextmanager
    def lease(
        self,
        part: Partition,
        *,
        as_of: int | None = None,
        hold: int = 0,
        local_only: bool = False,
    ):
        """Pin one partition, including across processes and concurrent cleanup."""
        self._authorize(part)
        key = part.key
        cutoff = time_ns() if as_of is None else unix_nanos(as_of)
        unix_nanos(hold)
        if cutoff < part.session.closes:
            raise ValueError("history session is not closed at strategy time")
        path = self._object(key)
        with _locked(self._lock(key)):
            with self._index() as db:
                row = db.execute(
                    "SELECT receipt,size FROM cache WHERE key=?", (key,)
                ).fetchone()
            item = None
            if row:
                try:
                    item = Receipt.decode(row["receipt"], self.secret, key)
                except (TypeError, ValueError):
                    # Do not trust the local object or metadata. Only an
                    # authenticated download may repair this cache entry.
                    pass
                if item and item.available > cutoff:
                    raise ValueError("history is not available at strategy time")
            if (
                item is None
                or not path.exists()
                or path.stat().st_size != item.size
                or digest(path) != item.sha256
            ):
                if local_only:
                    raise ValueError("restore archived partition before local replay")
                with _locked(self.root / "admission.lock"):
                    item = self._fetch(
                        part, cutoff, hold, item, row["size"] if row else 0
                    )
            else:
                with self._index() as db:
                    db.execute(
                        "UPDATE cache SET touched=?, hold_until=max(hold_until,?) WHERE key=?",
                        (time_ns(), hold, key),
                    )
            handle = os.fdopen(
                os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
            )
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_SH)
                opened = os.fstat(handle.fileno())
                if (
                    not stat.S_ISREG(opened.st_mode)
                    or opened.st_nlink != 1
                    or opened.st_size != item.size
                ):
                    raise ValueError("unsafe history cache entry")
            except BaseException:
                handle.close()
                raise
        with handle:
            yield path, item
            current = path.lstat()
            if (
                not os.path.samestat(opened, current)
                or opened.st_ctime_ns != current.st_ctime_ns
            ):
                raise ValueError("history cache changed while in use")

    def read(
        self,
        name: str,
        instrument: str,
        start: date,
        end: date,
        *,
        as_of: int | None = None,
    ) -> Iterator[bytes]:
        """Stream at most one pinned session at a time, even for multi-year runs."""
        cutoff = time_ns() if as_of is None else as_of
        for part in self.window(name, instrument, start, end):
            with self.lease(part, as_of=cutoff) as (path, item):
                yield from frames(path, item.rows)

    def published(self, part: Partition, *, remote_only: bool = False) -> bool:
        """An absent marker in a rebuilt ledger does not prove a new version."""
        self._authorize(part)
        with _locked(self._lock(part.key)):
            if not remote_only:
                with self._index() as db:
                    cached = db.execute(
                        "SELECT 1 FROM cache WHERE key=?", (part.key,)
                    ).fetchone()
                if cached:
                    return True
            unknown = False
            for volume in self.volumes:
                try:
                    if volume.exists(part.key + ".json"):
                        return True
                except (OSError, ValueError):
                    unknown = True
            if unknown:
                raise OSError("cannot confirm unpublished history")
            return False

    def prefetch(
        self,
        name: str,
        instrument: str,
        start: date,
        end: date,
        *,
        hold_seconds: int = 3600,
    ) -> int:
        if type(hold_seconds) is not int or not 0 <= hold_seconds <= 604800:
            raise ValueError("invalid prefetch lease")
        parts = self.window(name, instrument, start, end)
        cutoff = time_ns()
        # Keep the whole window pinned as it arrives without keeping a file
        # descriptor per day. The requested hold starts at completion.
        with _locked(self.root / "prefetch.lock"):
            with self._index() as db:
                db.execute("DELETE FROM prefetching")
                db.executemany(
                    "INSERT INTO prefetching VALUES(?)", ((p.key,) for p in parts)
                )
            try:
                for part in parts:
                    with self.lease(part, as_of=cutoff):
                        pass
                with self._index() as db:
                    held = db.execute(
                        """UPDATE cache SET hold_until=max(hold_until,?)
                        WHERE key IN (SELECT key FROM prefetching)""",
                        (time_ns() + hold_seconds * SECOND,),
                    )
                    if held.rowcount != len(parts):
                        raise ValueError("incomplete history prefetch")
            finally:
                with self._index() as db:
                    db.execute("DELETE FROM prefetching")
        return len(parts)

    def status(self) -> dict:
        usage = shutil.disk_usage(self.root)
        with self._index() as db:
            count, used = db.execute("SELECT n,bytes FROM usage WHERE id=1").fetchone()
        percent = 100 * usage.used // usage.total
        return {
            "partitions": count,
            "bytes": used,
            "max_bytes": self.budget,
            "disk_percent": percent,
            "critical": percent >= self.levels[3],
        }

    def _protected(self) -> set[str]:
        held = set(self.pins)
        if self.held_file:
            for item in private(self.held_file).decode().splitlines():
                if not INSTRUMENT.fullmatch(item):
                    raise ValueError("invalid position protection list")
                held.add(item)
        return held

    def _eligible(self, row, cutoffs, now: int) -> bool:
        symbol = row["instrument"]
        if (
            row["series"] not in cutoffs
            or row["day"] >= cutoffs[row["series"]]
            or row["hold_until"] > now
        ):
            return False
        held = self._protected()
        # F1 separates the venue at the last dot. A share class can itself
        # contain a dot, so TEST.B must protect TEST.B.XNYS.
        return symbol not in held and symbol.rsplit(".", 1)[0] not in held

    def _evict(
        self, key: str, cutoffs: dict[str, str], now: int, owner: str | None
    ) -> int:
        if key == owner:
            return 0
        path = self._object(key)
        # Admission already owns one exclusive stripe. A different session
        # hashing to that stripe is safe to consider under the same lock.
        held = owner is not None and self._lock(owner) == self._lock(key)
        with nullcontext() if held else _locked(self._lock(key), blocking=False):
            with self._index() as db:
                if db.execute(
                    "SELECT 1 FROM prefetching WHERE key=?", (key,)
                ).fetchone():
                    # A live prefetch owns this lock. If the writer crashed,
                    # stale pins can be reclaimed by the next cleanup.
                    with _locked(self.root / "prefetch.lock", blocking=False):
                        db.execute("DELETE FROM prefetching")
                row = db.execute("SELECT * FROM cache WHERE key=?", (key,)).fetchone()
            if not row or not self._eligible(row, cutoffs, now):
                return 0
            item = Receipt.decode(row["receipt"], self.secret, key)
            if not path.exists():
                with self._index() as db:
                    db.execute("DELETE FROM cache WHERE key=?", (key,))
                return row["size"]
            if path.is_symlink() or path.stat().st_nlink != 1:
                raise ValueError("unsafe cache object")
            with path.open("rb") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                # Recheck both durable copies. A past success is not proof that
                # an operator has not since removed a file or unmounted a volume.
                index_hash = hashlib.sha256(row["receipt"]).hexdigest()
                for volume in self.volumes:
                    if (
                        volume.checksum(key + ".json") != index_hash
                        or volume.checksum(item.object) != item.sha256
                    ):
                        raise ValueError("history replica failed verification")
                if not self._eligible(row, cutoffs, time_ns()) or not os.path.samestat(
                    os.fstat(handle.fileno()), path.lstat()
                ):
                    return 0
                path.unlink()
                flush(self.objects)
                with self._index() as db:
                    db.execute("DELETE FROM cache WHERE key=?", (key,))
                return row["size"]

    def _candidates(self, now: int):
        # Release the read transaction before network I/O. A lease acquired
        # after selection is checked again under the partition lock.
        cursor = (0, "")
        while True:
            with self._index() as db:
                rows = db.execute(
                    """SELECT key,series,instrument,day,touched,hold_until FROM cache
                    WHERE (touched,key)>(?,?) AND touched<=? AND hold_until<=?
                    ORDER BY touched,key LIMIT 256""",
                    (*cursor, now, now),
                ).fetchall()
            if not rows:
                return
            yield from rows
            cursor = rows[-1]["touched"], rows[-1]["key"]

    def trim(self, *, all_cold: bool = False, incoming: int = 0) -> dict:
        """LRU within the unprotected set. Reading a cache hit never needs a remote."""
        return self._trim(all_cold, incoming, 0, None)

    def _trim(
        self, all_cold: bool, incoming: int, download: int, owner: str | None
    ) -> dict:
        def projected_disk():
            usage = shutil.disk_usage(self.root)
            return 100 * (usage.used + download) // usage.total

        low, high, severe, critical = self.levels
        state = self.status()
        disk = projected_disk()
        removed = skipped = 0
        pressure = max(disk, 100 * (state["bytes"] + incoming) // self.budget)
        if all_cold or pressure >= high:
            now = time_ns()
            cutoffs = {i: hot_since(v.hot_sessions, now) for i, v in self.by_id.items()}
            target = 0 if all_cold else self.budget * low // 100
            disk_target = low if disk >= high else high - 1
            for row in self._candidates(now):
                if (
                    not all_cold
                    and state["bytes"] - removed + incoming <= target
                    and disk <= disk_target
                ):
                    break
                try:
                    if self._eligible(row, cutoffs, now):
                        amount = self._evict(row["key"], cutoffs, now, owner)
                        removed += amount
                        if amount and not all_cold and disk > disk_target:
                            disk = projected_disk()
                except BlockingIOError:
                    continue  # A reader, another cleanup or a download owns it.
                except (OSError, ValueError):
                    skipped += 1
        current = self.status()
        return {
            **current,
            "removed_bytes": removed,
            "unverified": skipped,
            "pressure": "critical"
            if current["disk_percent"] >= critical
            else "severe"
            if current["disk_percent"] >= severe
            else "high"
            if current["disk_percent"] >= high
            else "normal",
        }

    def _make_room(
        self, key: str, size: int, *, download: int = 0, staged: bool = False
    ):
        if size > self.budget:
            raise ValueError("history partition exceeds cache budget")
        state = self._trim(False, size, download, key)
        usage = shutil.disk_usage(self.root)
        if (
            state["bytes"] + size > self.budget
            or usage.free < download
            or (
                not staged
                and 100 * (usage.used + download) >= self.levels[3] * usage.total
            )
        ):
            raise ValueError("history cache under pressure; download suspended")
