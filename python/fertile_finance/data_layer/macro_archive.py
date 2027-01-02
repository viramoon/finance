"""Licensed single-writer archive. Publication requires two verified replicas."""

from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
import fcntl
import hmac
import os
from pathlib import Path
import re
import sqlite3
import stat
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import time_ns

from ..core.atomic_file import rename_new
from ..core.source_events import record
from ..core.macro_event import SOURCE, nanos
from ..core.research_plan import check_digest, digest, encode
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


def _counts(*batches: dict) -> dict:
    return {
        "rows": sum(item["added"] for item in batches),
        "transport_rows": sum(item["stream"]["rows"] for item in batches),
        "eligible": sum(item["stream"]["eligible"] for item in batches),
        "quarantined": sum(item["stream"]["quarantined"] for item in batches),
        "quarantine_added": sum(item["quarantine_added"] for item in batches),
    }


def _unchanged(batch: dict) -> dict:
    # A replay keeps the verified transport counts, without counting either
    # kind of original admission a second time after a pointer switch.
    return {
        "status": "unchanged",
        **_counts(batch),
        "rows": 0,
        "quarantine_added": 0,
        "changed": False,
    }


def _intent(item: dict) -> dict:
    # Either authenticated record must suffice to reconstruct a damaged stage.
    return {
        key: item[key]
        for key in (
            "checkpoint",
            "parent",
            "sequence",
            "recorded_ns",
            "source_version",
            "archive_sha256",
        )
    }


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

    def authorize(self, expires: int) -> None:
        if time_ns() >= expires or file_version(self.config.lstat()) != self.version:
            raise ValueError("expired or changed macro permission")

    def source(self, name: str) -> str:
        grant = _series(self.settings["series"], name)
        self.authorize(nanos(grant["expires_ns"]))
        return grant["source"]

    def license_id(self, name: str) -> str:
        self.source(name)
        return _series(self.settings["series"], name)["license"]

    def audit(
        self, name: str, archive: Path, *, archive_sha256: str | None = None
    ) -> dict:
        """Resolve an approved alias without opening the cache or either replica."""
        grant = _series(self.settings["series"], name)
        expires = nanos(grant["expires_ns"])
        return audit_seed(
            archive,
            source=grant["source"],
            archive_sha256=archive_sha256,
            authorize=lambda: self.authorize(expires),
        )

    def _open(self, source: str, *, local_reader: bool = False):
        return _Archive(
            self, _series(self.settings["series"], source), local_reader=local_reader
        )

    def import_seed(
        self, source: str, archive: Path, *, archive_sha256: str | None = None
    ) -> dict:
        """Local, uncommitted staging only. No network calls."""
        repo = self._open(source)
        result = repo.stage(archive, archive_sha256)
        provider = (
            repo.source
            if repo.source in {"fred", "sec", "bea", "bls", "fed"}
            else "macro"
        )
        added = result["rows"] if result["changed"] else 0
        record(
            provider, "persist", new_rows=added, reused_rows=result["eligible"] - added
        )
        return result

    def publish(self, source: str) -> dict:
        return self._open(source).publish()

    def verify(self, source: str, *, checkpoint: str | None = None) -> dict:
        return self._open(source).verify(checkpoint)

    def resume(self, source: str) -> dict:
        """Resume a staged publish, or rebuild a missing index from agreeing slots."""
        repo = self._open(source)
        if repo.pending.exists() or repo.retiring.exists():
            return repo.publish()
        with repo.lock(reader=True), TemporaryDirectory(dir=repo.root) as temp:
            head = repo.active()
            previous = None
            sequence = 0
            if head:
                repo.index(head)
                previous = head["checkpoint"]
                sequence = repo.batch(previous, repo.local(previous))["sequence"]
            while True:
                repo.authorize()
                name = repo.slot({"sequence": sequence + 1})
                copies = [s.exists(name) for s in repo.stores]
                if not any(copies):
                    break
                if not all(copies):
                    raise ValueError("incomplete macro publication")
                path = Path(temp) / "batch"
                repo.stores[0].fetch(name, path, MIB)
                key = file_digest(path)
                batch = repo.batch(key, path.read_bytes())
                if (
                    repo.stores[1].checksum(name) != key
                    or batch["sequence"] != sequence + 1
                    or batch["parent"] != previous
                ):
                    raise ValueError("inconsistent macro publication")
                previous, sequence = key, sequence + 1
        if previous is None:
            return {"status": "empty", "rows": 0}
        if head and previous == head["checkpoint"]:
            return {"status": "current", "checkpoint": previous}
        return repo.restore(previous)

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
        local_reader: bool = False,
    ) -> Iterator[dict]:
        """Historical prefix of the committed chain, never the pending proposal."""
        return self._open(source, local_reader=local_reader).read(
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

    def __init__(
        self, config: MacroArchive, grant: dict, *, local_reader: bool = False
    ):
        # The transport-only audit can run on a standard-library installation.
        from . import macro_partitions

        self.partitions = macro_partitions
        self.config = config
        self.expires = nanos(grant["expires_ns"])
        self.authorize()
        self.source = grant["source"]
        self.version = grant["version"]
        self.license = grant["license"]
        self.allow_body = grant.get("retain_news_text", False)
        self.budget = config.settings["max_bytes"]
        self.identity = digest(encode(["macro.v1", self.source, self.license]))
        self.local_reader = local_reader
        if local_reader:
            # Offline audits may run on a read-only cache without replica credentials.
            self.root = external(config.cache / "macro-v1" / self.identity)
            for path in (config.cache, self.root.parent, self.root):
                info = path.lstat()
                if (
                    not stat.S_ISDIR(info.st_mode)
                    or info.st_mode & 0o077
                    or info.st_uid != os.getuid()
                ):
                    raise ValueError("private macro cache required")
            self.head = self.root / "head.json"
            return
        base = directory(directory(config.cache) / "macro-v1")
        self.root = directory(base / self.identity)
        self.pending = self.root / "pending"
        self.retiring = self.root / "retiring"
        self.head = self.root / "head.json"
        stores = replicas(config.settings["storage"], config.cache)
        index = external(base / "volumes.sqlite")
        index.touch(mode=0o600, exist_ok=True)
        with closing(sqlite3.connect(index, timeout=10)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS volumes(
                path TEXT PRIMARY KEY, device TEXT NOT NULL, inode TEXT NOT NULL)""")
            self.stores = tuple(bind_volume(db, volume) for volume in stores)

    def authorize(self):
        self.config.authorize(self.expires)

    @contextmanager
    def lock(self, *, reader: bool = False):
        if self.local_reader and not reader:
            raise ValueError("offline macro reader")
        flags = os.O_RDONLY if self.local_reader else os.O_CREAT | os.O_RDWR
        fd = os.open(self.root / "lock", flags | os.O_NOFOLLOW, 0o600)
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

    def proposal(self, folder: Path) -> tuple[dict, str]:
        """Recover the original signed commitment, never a new recording time."""
        directory(folder)
        try:
            marker = self.marker(folder / "stage.json", "macro-stage.v1")
        except (OSError, ValueError):
            marker = None
        try:
            raw = private(folder / "batch.json")
            # Authenticate independently of the marker before choosing a fallback.
            item = self.decode(raw, "macro-batch.v1")
        except (OSError, ValueError):
            if marker is None:
                raise ValueError("isolate unauthenticated pending history") from None
            return _intent(marker), "stage.json"
        if item["news_body"] and not self.allow_body:
            raise ValueError("news body permission required")
        intent = _intent({**item, "checkpoint": digest(raw)})
        if marker is not None and _intent(marker) != intent:
            raise ValueError("conflicting pending history")
        return intent, "batch.json"

    @staticmethod
    def members(folder: Path, item: dict) -> list[Path]:
        """Leave unexpected evidence in place, even after the active head changes."""
        names = {"batch.json", "stage.json", "projection.sqlite"}
        names.update(
            check_digest(part["sha256"]) + ".parquet" for part in item["parts"]
        )
        entries = list(directory(folder).iterdir())
        for path in entries:
            info = path.lstat()
            if (
                path.name not in names
                or not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                raise ValueError("unexpected staged object")
        return entries

    def check_files(self, folder: Path, proposal: dict) -> tuple[dict, dict, bytes]:
        marker = self.marker(folder / "stage.json", "macro-stage.v1")
        raw = private(folder / "batch.json")
        item = self.batch(marker["checkpoint"], raw)
        if _intent(marker) != _intent(item) or _intent(item) != proposal:
            raise ValueError("staged manifest mismatch")
        self.members(folder, item)
        extra = 0
        path = folder / "projection.sqlite"
        if path.exists() or path.is_symlink():
            if file_digest(external(path)) != marker["projection"]:
                raise ValueError("damaged staged macro index")
        else:
            # Crash after renaming the projection, before switching the head.
            extra = self.index(marker).stat().st_size
        for part in item["parts"]:
            self.authorize()
            name = check_digest(part["sha256"]) + ".parquet"
            path = external(folder / name)
            if (
                path.lstat().st_size != part["bytes"]
                or file_digest(path) != part["sha256"]
            ):
                raise ValueError("damaged staged object")
        self.partitions.check_space(folder, self.budget - extra)
        return marker, item, raw

    def same_stream(self, item: dict, archive: Path, archive_sha256: str | None):
        # The authenticated digest already binds all indexed values. Verify the
        # transport without building a second in-memory uniqueness index.
        report = audit_seed(
            archive,
            source=self.source,
            archive_sha256=archive_sha256,
            authorize=self.authorize,
            consume=lambda row, raw, excluded: None,
        )
        if (
            report["edition"] != item["edition"]
            or report["streams"][self.source] != item["stream"]
        ):
            raise ValueError("finish the pending batch first")

    def stage(self, archive: Path, archive_sha256: str | None) -> dict:
        with self.lock(), TemporaryDirectory(dir=self.root) as temp:
            head = self.active()
            active = head["checkpoint"] if head else None
            prior = self.chain(head["checkpoint"], self.local) if head else []
            previous = self.index(head) if head else None
            if self.retiring.exists() or self.retiring.is_symlink():
                raise ValueError("resume publication before staging")
            proposal = self.proposal(self.pending)[0] if self.pending.exists() else None
            if proposal is not None:
                if proposal["source_version"] != self.version:
                    raise ValueError("stale staged macro source")
                if head and active == proposal["checkpoint"]:
                    # The pointer switched and only local cleanup remains.
                    self.members(self.pending, prior[-1])
                    self.same_stream(prior[-1], archive, archive_sha256)
                    return _unchanged(prior[-1])
                if (
                    proposal["parent"] != active
                    or proposal["sequence"] != len(prior) + 1
                ):
                    raise ValueError("stale staged macro parent")
                try:
                    _, checked, _ = self.check_files(self.pending, proposal)
                except (OSError, ValueError):
                    self.authorize()
                else:
                    self.same_stream(checked, archive, archive_sha256)
                    return {
                        "status": "staged",
                        **_counts(checked),
                        "changed": False,
                        "repaired": False,
                    }
                recorded = nanos(proposal["recorded_ns"])
            else:
                recorded = time_ns()
            if prior and nanos(prior[-1]["recorded_ns"]) > recorded:
                raise ValueError("macro recording clock regressed")

            folder = Path(temp)
            batch = self.partitions.stage(
                folder,
                self.budget,
                previous,
                source=self.source,
                archive=archive,
                archive_sha256=archive_sha256,
                authorize=self.authorize,
                sequence=len(prior) + 1,
                recorded=recorded,
                allow_body=self.allow_body,
            )
            self.authorize()
            if not (batch["added"] or batch["quarantine_added"] or proposal):
                return _unchanged(batch)
            # A re-export may only change the ZIP envelope. Rebuild every part
            # locally, then require an exact match to the original signed batch.
            if proposal:
                batch["archive_sha256"] = proposal["archive_sha256"]
            raw = self.sign(
                "macro-batch.v1",
                {
                    **batch,
                    "parent": active,
                    "sequence": len(prior) + 1,
                    "source_version": self.version,
                    "recorded_ns": str(recorded),
                },
            )
            item = self.batch(digest(raw), raw)
            if proposal and _intent(item) != proposal:
                raise ValueError("finish the pending batch first")
            marker = {
                **_intent(item),
                "projection": file_digest(folder / "projection.sqlite"),
            }
            _commit(folder / "batch.json", raw)
            _commit(folder / "stage.json", self.sign("macro-stage.v1", marker))
            self.check_files(folder, _intent(item))
            self.authorize()
            if proposal:
                # Each replacement has the same commitment. Retain at least
                # one authenticated intent across any interruption.
                names = {p.name for p in folder.iterdir()}
                self.members(self.pending, item)
                for name in sorted(names - {"stage.json"}) + ["stage.json"]:
                    self.authorize()
                    (folder / name).replace(self.pending / name)
                flush(self.pending)
                self.check_files(self.pending, proposal)
            else:
                folder.rename(self.pending)
            flush(self.root)
            return {
                "status": "staged",
                **_counts(batch),
                "changed": not proposal,
                "repaired": proposal is not None,
            }

    def promote(self, folder: Path, item: dict, previous: dict | None):
        self.authorize()
        path = folder / "projection.sqlite"
        target = self.root / (item["checkpoint"] + ".sqlite")
        if path.exists():
            if previous and previous["checkpoint"] == item["checkpoint"]:
                try:
                    self.index(previous)
                except (OSError, ValueError):
                    pass
                else:
                    # A healthy active index must survive interrupted rebuilds
                    # even when SQLite chooses a different valid page layout.
                    item = previous
                    path.unlink()
            if path.exists():
                path.replace(target)
                flush(self.root)
        self.index(item)
        self.authorize()
        # Keep exactly one authenticated reclamation receipt across an
        # interruption between the atomic switch and old index removal.
        previous_index = None
        if previous:
            if previous["checkpoint"] == item["checkpoint"]:
                previous_index = previous.get("previous_index")
            else:
                previous_index = {
                    key: previous[key] for key in ("checkpoint", "projection")
                }
        pointer = {
            "checkpoint": item["checkpoint"],
            "projection": item["projection"],
            "previous_index": previous_index,
        }
        _commit(self.head, self.sign("macro-head.v1", pointer))
        self.reclaim(pointer)

    def reclaim(self, head: dict):
        previous = head.get("previous_index")
        if not previous:
            return
        checkpoint = check_digest(previous["checkpoint"])
        if checkpoint == head["checkpoint"]:
            raise ValueError("cannot reclaim the active projection")
        path = self.root / (checkpoint + ".sqlite")
        if path.exists() or path.is_symlink():
            # Never glob old databases or delete an unverified file at this name.
            index = self.index(previous)
            self.authorize()
            index.unlink()
            flush(self.root)

    def send(self, name: str, path: Path, expected: str):
        if file_digest(external(path)) != expected:
            raise ValueError("damaged staged object")
        for store in self.stores:
            self.authorize()
            store.put(name, path)
            self.authorize()
            if store.checksum(name) != expected:
                raise ValueError("macro archive read-back failed")

    def cleanup(self, item: dict):
        # Only a fully verified active batch can enter this state. Move it
        # atomically, then remove only known regular files, keeping an
        # authenticated receipt until last so an interrupted cleanup can resume.
        if self.pending.exists():
            self.members(self.pending, item)
            self.authorize()
            rename_new(self.pending, self.retiring)
            flush(self.root)
        entries = self.members(self.retiring, item)
        if entries:
            intent, last = self.proposal(self.retiring)
            if intent != _intent(item):
                raise ValueError("unrecognized committed batch")
            for path in sorted(entries, key=lambda p: p.name == last):
                self.authorize()
                path.unlink()
        self.retiring.rmdir()
        flush(self.root)

    def publish(self) -> dict:
        with self.lock():
            head = self.active()
            if not self.pending.exists():
                result = self.verified(head, None)
                if head:
                    self.reclaim(head)
                    if self.retiring.exists() or self.retiring.is_symlink():
                        key = head["checkpoint"]
                        self.cleanup(self.batch(key, self.local(key)))
                return result
            proposal, _ = self.proposal(self.pending)
            checkpoint = proposal["checkpoint"]
            active = head["checkpoint"] if head else None
            if head and active == checkpoint:
                # The old process may have crashed just after committing.
                result = self.verified(head, None)
                item = self.batch(checkpoint, self.local(checkpoint))
                self.members(self.pending, item)
                self.reclaim(head)
                self.cleanup(item)
                return result
            if (
                proposal["parent"] != active
                or proposal["source_version"] != self.version
            ):
                raise ValueError("stale staged macro batch")
            path = self.pending / "batch.json"
            marker, item, raw = self.check_files(self.pending, proposal)
            # The slot alone proves neither the local predecessor nor the
            # presence of its data and permissions on both replicas.
            if head:
                self.verified(head, None)
                parent = self.batch(head["checkpoint"], self.local(head["checkpoint"]))
                if parent["sequence"] + 1 != item["sequence"] or nanos(
                    parent["recorded_ns"]
                ) > nanos(item["recorded_ns"]):
                    raise ValueError("broken staged macro predecessor")
            elif item["sequence"] != 1:
                raise ValueError("missing staged macro predecessor")
            slot = self.slot(item)
            for store in self.stores:
                self.authorize()
                if store.exists(slot) and store.checksum(slot) != checkpoint:
                    raise ValueError("conflicting macro publication")
            for part in item["parts"]:
                name = part["sha256"] + ".parquet"
                self.send(name, self.pending / name, part["sha256"])
            self.send(checkpoint + ".json", path, checkpoint)
            self.send(slot, path, checkpoint)
            _commit(self.root / (checkpoint + ".json"), raw)
            # Revalidate dependencies at the commit boundary as uploads can be long.
            self.check_replicas(self.chain(checkpoint, self.local))
            self.members(self.pending, item)
            self.promote(self.pending, marker, head)
            self.cleanup(item)
            return {
                "status": "published",
                "checkpoint": checkpoint,
                "replicas": len(self.stores),
                **_counts(item),
                "changed": True,
            }

    def check_replicas(self, chain: list[dict]):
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

    def verified(self, head: dict | None, target: str | None) -> dict:
        if not head:
            raise ValueError("no published macro checkpoint")
        self.index(head)
        chain = self.chain(head["checkpoint"], self.local, target)
        self.check_replicas(chain)
        return {
            "status": "verified",
            "checkpoint": chain[-1]["checkpoint"],
            "replicas": len(self.stores),
            **_counts(*chain),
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
            folder = Path(temp)
            head = self.active()
            if (self.pending.exists() or self.retiring.exists()) and (
                not head or checkpoint != head["checkpoint"]
            ):
                raise ValueError("repair the current head before resuming publication")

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
                    min(self.partitions.PART_LIMIT, item["bytes"]),
                    path,
                )

            batches = self.chain(checkpoint, manifest)
            if head and not any(
                batch["checkpoint"] == head["checkpoint"] for batch in batches
            ):
                raise ValueError("refusing macro history rollback or fork")
            self.partitions.rebuild(folder, self.budget, batches, part, self.allow_body)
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
                **_counts(*batches),
            }

    def read(self, target: str | None, **options) -> Iterator[dict]:
        with self.lock(reader=True):
            head = self.active()
            if not head:
                raise ValueError("no published macro checkpoint")
            chain = self.chain(head["checkpoint"], self.local, target)
            for row, recorded, seq, checksum in self.partitions.query(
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
            # Exhaustion is a separate trust boundary, including a zero-row
            # query and revocation between the final yield and the next call.
            self.authorize()
