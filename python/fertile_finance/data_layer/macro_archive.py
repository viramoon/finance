"""Licensed single-writer archive. Publication requires two verified replicas."""

from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
import fcntl
import hmac
import os
from pathlib import Path
import re
import sqlite3
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import time_ns

from ..core.macro_event import SOURCE, nanos
from ..core.research_plan import check_digest, digest, encode
from . import macro_partitions as partitions
from .history_storage import (
    HISTORY_RIGHTS,
    bind_volume,
    digest as file_digest,
    directory,
    external,
    file_version,
    flush,
    private,
    replicas,
)
from .macro_seed import MIB, audit_seed, document


def _commit(path: Path, content: bytes):
    if len(content) > MIB:
        raise ValueError("macro manifest too large")
    with NamedTemporaryFile(dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
    flush(path.parent)


def _series(data: dict, name: str) -> dict:
    if not isinstance(data, dict) or not data or not SOURCE.fullmatch(name):
        raise ValueError("invalid macro series")
    sources = set()
    selected = None
    for alias, definition in data.items():
        if (
            not SOURCE.fullmatch(alias)
            or not isinstance(definition, dict)
            or set(definition) - {"retain_news_text"}
            != (HISTORY_RIGHTS | {"source", "license", "version", "expires_ns"})
            or not SOURCE.fullmatch(definition["source"])
            or not SOURCE.fullmatch(definition["license"])
            or not re.fullmatch(
                "[A-Za-z0-9][A-Za-z0-9_.@-]{0,159}", definition["version"]
            )
            or type(definition.get("retain_news_text", False)) is not bool
            or definition["source"] in sources
        ):
            raise ValueError("invalid or ambiguous macro source")
        sources.add(definition["source"])
        if name in (alias, definition["source"]):
            if selected is not None:
                raise ValueError("ambiguous macro alias")
            selected = definition
    if selected is None or not all(selected[key] is True for key in HISTORY_RIGHTS):
        raise ValueError("missing macro history permissions")
    return selected


class MacroArchive:
    def __init__(self, config: Path, data_root: Path | None = None):
        self.config = config
        self.version = file_version(config.lstat())
        data = document(private(config, expected_version=self.version))
        if (
            set(data)
            != {"schema", "catalog_key", "max_bytes", "storage", "series", "cache"}
            or data["schema"] != "macro-config.v1"
            or type(data["max_bytes"]) is not int
            or not MIB <= data["max_bytes"] <= 2**60
            or not isinstance(data["storage"], dict)
        ):
            raise ValueError("invalid macro configuration")
        self.secret = bytes.fromhex(check_digest(data["catalog_key"]))
        cache = external(Path(data["cache"]))
        if data_root is not None and data_root != cache:
            raise ValueError(
                "macro data root does not match the approved configuration"
            )
        self.cache = cache
        self.settings = data

    def _open(self, source: str):
        return _Archive(self, _series(self.settings["series"], source))

    def import_seed(
        self, source: str, archive: Path, *, archive_sha256: str | None = None
    ) -> dict:
        """Local, uncommitted staging only. No network calls."""
        return self._open(source).stage(archive, archive_sha256)

    def publish(self, source: str) -> dict:
        return self._open(source).publish()

    def verify(self, source: str, *, checkpoint: str | None = None) -> dict:
        return self._open(source).verify(checkpoint)

    def restore(self, source: str, *, checkpoint: str) -> dict:
        return self._open(source).restore(check_digest(checkpoint))

    def read(
        self,
        source: str,
        *,
        cutoff_ns: str,
        visibility: str,
        series: str | None = None,
        measure: str | None = None,
        period: str | None = None,
        release_id: str | None = None,
        checkpoint: str | None = None,
        latest: bool = False,
    ) -> Iterator[dict]:
        """Historical prefix of the committed chain, never the pending proposal."""
        return self._open(source).read(
            checkpoint,
            cutoff=nanos(cutoff_ns),
            visibility=visibility,
            latest=latest,
            series=series,
            measure=measure,
            period=period,
            release_id=release_id,
        )


class _Archive:
    """One license and source. Recheck authority throughout long operations."""

    def __init__(self, config: MacroArchive, grant: dict):
        self.config = config
        self.expires = nanos(grant["expires_ns"])
        self.authorize()
        self.source = grant["source"]
        self.version = grant["version"]
        self.license = grant["license"]
        self.allow_body = grant.get("retain_news_text", False)
        self.budget = config.settings["max_bytes"]
        self.identity = digest(encode(["macro.v1", self.source, self.license]))
        base = directory(directory(config.cache) / "macro-v1")
        self.root = directory(base / self.identity)
        self.pending = self.root / "pending"
        self.head = self.root / "head.json"
        stores = replicas(config.settings["storage"], config.cache)
        index = external(base / "volumes.sqlite")
        index.touch(mode=0o600, exist_ok=True)
        with closing(sqlite3.connect(index, timeout=10)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS volumes(
                path TEXT PRIMARY KEY, device TEXT NOT NULL, inode TEXT NOT NULL)""")
            self.stores = tuple(bind_volume(db, volume) for volume in stores)

    def authorize(self):
        if (
            time_ns() >= self.expires
            or file_version(self.config.config.lstat()) != self.config.version
        ):
            raise ValueError("expired or changed macro permission")

    @contextmanager
    def lock(self, *, reader: bool = False):
        fd = os.open(self.root / "lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH if reader else fcntl.LOCK_EX)
            self.authorize()
            yield
        finally:
            os.close(fd)

    def sign(self, schema: str, fields: dict) -> bytes:
        body = encode(
            {"schema": schema, "source": self.source, "license": self.license, **fields}
        )
        return (
            hmac.digest(self.config.secret, body, "sha256").hex().encode()
            + b"\n"
            + body
        )

    def decode(self, raw: bytes, schema: str) -> dict:
        mac, _, body = raw.partition(b"\n")
        if not hmac.compare_digest(
            mac, hmac.digest(self.config.secret, body, "sha256").hex().encode()
        ):
            raise ValueError("unauthenticated macro record")
        data = document(body)
        if (data["schema"], data["source"], data["license"]) != (
            schema,
            self.source,
            self.license,
        ):
            raise ValueError("wrong macro authority")
        return data

    def marker(self, path: Path, schema: str) -> dict:
        item = self.decode(private(path), schema)
        check_digest(item["checkpoint"])
        check_digest(item["projection"])
        return item

    def active(self) -> dict | None:
        if not self.head.exists() and not self.head.is_symlink():
            return None
        return self.marker(self.head, "macro-head.v1")

    def index(self, item: dict) -> Path:
        path = external(self.root / (item["checkpoint"] + ".sqlite"))
        if file_digest(path) != item["projection"]:
            raise ValueError("macro index damaged; restore from checkpoint")
        return path

    def local(self, checkpoint: str) -> bytes:
        return private(self.root / (check_digest(checkpoint) + ".json"))

    def batch(self, checkpoint: str, raw: bytes) -> dict:
        if digest(raw) != check_digest(checkpoint):
            raise ValueError("wrong macro checkpoint")
        record = self.decode(raw, "macro-batch.v1")
        if record["news_body"] and not self.allow_body:
            raise ValueError("news body permission required")
        return {**record, "checkpoint": checkpoint}

    def chain(
        self,
        checkpoint: str,
        load: Callable[[str], bytes],
        target: str | None = None,
    ) -> list[dict]:
        result = []
        while checkpoint:
            self.authorize()
            item = self.batch(checkpoint, load(checkpoint))
            if result and (
                result[-1]["sequence"] != item["sequence"] + 1
                or nanos(item["recorded_ns"]) > nanos(result[-1]["recorded_ns"])
            ):
                raise ValueError("broken macro predecessor")
            result.append(item)
            checkpoint = item["parent"]
        result.reverse()
        if not result or result[0]["sequence"] != 1:
            raise ValueError("incomplete macro chain")
        if target is not None:
            for i, item in enumerate(result):
                if item["checkpoint"] == check_digest(target):
                    return result[: i + 1]
            raise ValueError("unknown or unpublished macro checkpoint")
        return result

    def slot(self, item: dict) -> str:
        # A second publisher with an obsolete local head must not fork a slot.
        return digest(encode([self.identity, item["sequence"]])) + ".json"

    def stage(self, archive: Path, archive_sha256: str | None) -> dict:
        with self.lock(), TemporaryDirectory(dir=self.root) as temp:
            if self.pending.exists():
                marker = self.marker(self.pending / "stage.json", "macro-stage.v1")
                batch = self.batch(
                    marker["checkpoint"], private(self.pending / "batch.json")
                )
                # ZIP timestamps and other sources can change on re-export.
                # A retry binds this source's exact stream and edition instead.
                report = audit_seed(
                    archive, source=self.source, archive_sha256=archive_sha256
                )
                checked = report["streams"][self.source]
                self.authorize()
                if (
                    batch["source_version"] != self.version
                    or batch["edition"] != report["edition"]
                    or any(checked[k] != value for k, value in batch["stream"].items())
                ):
                    raise ValueError("finish the pending batch first")
                return {"status": "staged", "rows": batch["added"], "changed": False}
            head = self.active()
            prior = self.chain(head["checkpoint"], self.local) if head else []
            recorded = time_ns()
            if prior and nanos(prior[-1]["recorded_ns"]) > recorded:
                raise ValueError("macro recording clock regressed")
            folder = Path(temp)
            batch = partitions.stage(
                folder,
                self.budget,
                self.index(head) if head else None,
                source=self.source,
                archive=archive,
                archive_sha256=archive_sha256,
                authorize=self.authorize,
                sequence=len(prior) + 1,
                recorded=recorded,
                allow_body=self.allow_body,
            )
            self.authorize()
            if not batch["added"]:
                return {"status": "unchanged", "rows": 0, "changed": False}
            raw = self.sign(
                "macro-batch.v1",
                {
                    **batch,
                    "parent": head["checkpoint"] if head else None,
                    "sequence": len(prior) + 1,
                    "source_version": self.version,
                    "recorded_ns": str(recorded),
                },
            )
            _commit(folder / "batch.json", raw)
            _commit(
                folder / "stage.json",
                self.sign(
                    "macro-stage.v1",
                    {
                        "checkpoint": digest(raw),
                        "projection": file_digest(folder / "projection.sqlite"),
                    },
                ),
            )
            self.authorize()
            folder.rename(self.pending)
            flush(self.root)
            return {"status": "staged", "rows": batch["added"], "changed": True}

    def promote(self, folder: Path, item: dict, previous: dict | None):
        self.authorize()
        path = folder / "projection.sqlite"
        target = self.root / (item["checkpoint"] + ".sqlite")
        if path.exists():
            path.replace(target)
            flush(self.root)
        self.index(item)
        self.authorize()
        _commit(
            self.head,
            self.sign(
                "macro-head.v1",
                {
                    "checkpoint": item["checkpoint"],
                    "projection": item["projection"],
                },
            ),
        )
        if previous and previous["checkpoint"] != item["checkpoint"]:
            (self.root / (previous["checkpoint"] + ".sqlite")).unlink(missing_ok=True)

    def send(self, name: str, path: Path, expected: str):
        if file_digest(external(path)) != expected:
            raise ValueError("damaged staged object")
        for store in self.stores:
            self.authorize()
            store.put(name, path)
            self.authorize()
            if store.checksum(name) != expected:
                raise ValueError("macro archive read-back failed")

    def publish(self) -> dict:
        with self.lock():
            head = self.active()
            if not self.pending.exists():
                return self.verified(head, None)
            directory(self.pending)
            marker = self.marker(self.pending / "stage.json", "macro-stage.v1")
            checkpoint = marker["checkpoint"]
            path = self.pending / "batch.json"
            raw = private(path)
            item = self.batch(checkpoint, raw)
            active = head["checkpoint"] if head else None
            if (
                active not in {item["parent"], checkpoint}
                or item["source_version"] != self.version
            ):
                raise ValueError("stale staged macro batch")
            staged = self.pending / "projection.sqlite"
            if staged.exists():
                if file_digest(staged) != marker["projection"]:
                    raise ValueError("damaged staged macro index")
            else:
                self.index(marker)  # Crash after renaming the projection.
            slot = self.slot(item)
            for store in self.stores:
                self.authorize()
                if store.exists(slot) and store.checksum(slot) != checkpoint:
                    raise ValueError("conflicting macro publication")
                if (
                    item["parent"] is not None
                    and store.checksum(self.slot({"sequence": item["sequence"] - 1}))
                    != item["parent"]
                ):
                    raise ValueError("missing macro predecessor")
            for part in item["parts"]:
                name = check_digest(part["sha256"]) + ".parquet"
                self.send(name, self.pending / name, part["sha256"])
            # Both payloads, then both manifests, then the two sequence receipts.
            self.send(checkpoint + ".json", path, checkpoint)
            self.send(slot, path, checkpoint)
            _commit(self.root / (checkpoint + ".json"), raw)
            self.promote(self.pending, marker, head)
            with TemporaryDirectory(dir=self.root) as finished:
                self.pending.rename(Path(finished) / "committed")
                flush(self.root)
            return {
                "status": "published",
                "checkpoint": checkpoint,
                "replicas": 2,
                "rows": item["added"],
                "changed": active != checkpoint,
            }

    def verified(self, head: dict | None, target: str | None) -> dict:
        if not head:
            raise ValueError("no published macro checkpoint")
        self.index(head)
        chain = self.chain(head["checkpoint"], self.local, target)
        for batch in chain:
            key = batch["checkpoint"]
            checks = [(key + ".json", key), (self.slot(batch), key)]
            checks.extend(
                (p["sha256"] + ".parquet", p["sha256"]) for p in batch["parts"]
            )
            for name, expected in checks:
                for store in self.stores:
                    self.authorize()
                    if store.checksum(name) != expected:
                        raise ValueError("macro replica verification failed")
        self.authorize()
        return {
            "status": "verified",
            "checkpoint": chain[-1]["checkpoint"],
            "replicas": 2,
            "rows": sum(b["added"] for b in chain),
            "changed": False,
        }

    def verify(self, target: str | None) -> dict:
        with self.lock(reader=True):
            return self.verified(self.active(), target)

    def fetch(self, name: str, expected: str, limit: int, path: Path):
        for store in self.stores:
            self.authorize()
            try:
                store.fetch(name, path, limit)
                if file_digest(path) == expected:
                    return
            except (OSError, ValueError):
                continue
        raise ValueError("no readable, authenticated macro replica")

    def restore(self, checkpoint: str) -> dict:
        with self.lock(), TemporaryDirectory(dir=self.root) as temp:
            if self.pending.exists():
                raise ValueError("finish the staged publication before restoring")
            folder = Path(temp)
            head = self.active()

            def manifest(key: str) -> bytes:
                path = folder / "record"
                self.fetch(check_digest(key) + ".json", key, MIB, path)
                raw = path.read_bytes()
                item = self.batch(key, raw)
                self.fetch(self.slot(item), key, MIB, path)
                _commit(self.root / (key + ".json"), raw)
                return raw

            def part(item: dict, path: Path):
                key = check_digest(item["sha256"])
                self.fetch(
                    key + ".parquet",
                    key,
                    min(partitions.PART_LIMIT, item["bytes"]),
                    path,
                )

            batches = self.chain(checkpoint, manifest)
            if head and not any(
                batch["checkpoint"] == head["checkpoint"] for batch in batches
            ):
                raise ValueError("refusing macro history rollback or fork")
            partitions.rebuild(folder, self.budget, batches, part, self.allow_body)
            self.promote(
                folder,
                {
                    "checkpoint": checkpoint,
                    "projection": file_digest(folder / "projection.sqlite"),
                },
                head,
            )
            return {
                "status": "restored",
                "checkpoint": checkpoint,
                "rows": sum(batch["added"] for batch in batches),
            }

    def read(self, target: str | None, **options) -> Iterator[dict]:
        with self.lock(reader=True):
            head = self.active()
            if not head:
                raise ValueError("no published macro checkpoint")
            chain = self.chain(head["checkpoint"], self.local, target)
            for row, recorded, seq, checksum in partitions.query(
                self.index(head), len(chain), **options
            ):
                self.authorize()
                batch = chain[seq - 1]
                yield {
                    **row,
                    "recorded_ns": str(recorded),
                    "row_sha256": checksum,
                    "batch": batch["checkpoint"],
                    "source_version": batch["source_version"],
                    "license": self.license,
                    "checkpoint": chain[-1]["checkpoint"],
                }
