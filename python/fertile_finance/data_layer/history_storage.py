"""Independent immutable history replicas. No access to disaster recovery keys."""

from configparser import ConfigParser, Error as ConfigError
from dataclasses import dataclass, field
from hashlib import file_digest, sha256
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
from typing import Protocol

from ..core.source_events import observe
from ..core.atomic_file import create_new
from ..core.history_paths import validate_history_root


HISTORY_RIGHTS = {
    "record_local",
    "derive_non_display",
    "backup_personal_drive",
    "archive_remote",
}


def external(path: Path) -> Path:
    if validate_history_root(path) != path:
        raise ValueError("use an absolute history path without symlinks")
    return path


def file_version(info: os.stat_result) -> str:
    return ":".join(
        map(
            str,
            (
                info.st_dev,
                info.st_ino,
                info.st_size,
                info.st_mtime_ns,
                info.st_ctime_ns,
            ),
        )
    )


def private(path: Path, *, expected_version: str | None = None) -> bytes:
    external(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or info.st_size > 1_048_576
        ):
            raise ValueError("history configuration must be private and bounded")
        if expected_version is not None and file_version(info) != expected_version:
            raise ValueError("history configuration changed before read")
        raw = stream.read(1_048_577)
        if len(raw) != info.st_size or (
            expected_version is not None
            and (
                file_version(os.fstat(fd)) != expected_version
                or file_version(path.lstat()) != expected_version
            )
        ):
            raise ValueError("history configuration changed during read")
        return raw


def directory(path: Path) -> Path:
    external(path)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("history directories must be owner-only")
    return path


def flush(path: Path) -> None:
    fd = os.open(path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def digest(path: Path) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("expected a regular history object")
        return file_digest(stream, "sha256").hexdigest()


class Replica(Protocol):
    def put(self, name: str, source: Path) -> None: ...
    def fetch(self, name: str, target: Path, limit: int) -> None: ...
    def checksum(self, name: str) -> str: ...
    def exists(self, name: str) -> bool: ...


def _name(name: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}\.(parquet|json)", name):
        raise ValueError("invalid history object")
    return name[:2] + "/" + name


@dataclass(frozen=True)
class Mounted:
    """A protected mounted filesystem, also used for isolated offline tests."""

    root: Path
    expected: tuple[int, int] | None = None
    identity: tuple[int, int] | None = field(init=False)

    def __post_init__(self):
        try:
            info = self.root.lstat()
        except FileNotFoundError:
            value = None
        else:
            value = (info.st_dev, info.st_ino)
        object.__setattr__(self, "identity", self.expected or value)

    def path(self, name: str) -> Path:
        # Unmounting can reveal an empty local directory at the same name.
        info = self.root.lstat()
        if (
            self.identity != (info.st_dev, info.st_ino)
            or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise OSError("history volume changed or is unavailable")
        return external(self.root / _name(name))

    def put(self, name: str, source: Path) -> None:
        target = self.path(name)
        # Never create a missing mount point on the production disk.
        if not self.root.is_dir():
            raise FileNotFoundError("history volume is unavailable")
        if not target.parent.exists():
            target.parent.mkdir(mode=0o700, exist_ok=True)
            flush(self.root)
        if not target.exists():
            try:
                with create_new(target, authorize=lambda: self.path(name)) as temp:
                    with source.open("rb") as stream:
                        shutil.copyfileobj(stream, temp)
            except FileExistsError:
                pass  # A concurrent commit must still pass the caller's read-back.
        # Also sync on retry after a crash immediately following installation.
        flush(target.parent)

    def fetch(self, name: str, target: Path, limit: int) -> None:
        source = self.path(name)
        fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_size > limit
            ):
                raise ValueError("invalid history object size or type")
            with target.open("wb") as out:
                remaining = limit + 1
                while remaining and (chunk := stream.read(min(remaining, 1024 * 1024))):
                    out.write(chunk)
                    remaining -= len(chunk)
                if not remaining:
                    raise ValueError("oversized history object")

    def checksum(self, name: str) -> str:
        return digest(self.path(name))

    def exists(self, name: str) -> bool:
        if not self.root.is_dir():
            raise OSError("history volume is unavailable")
        try:
            self.path(name).lstat()
        except FileNotFoundError:
            return False
        return True


@dataclass(frozen=True)
class Drive:
    """Dedicated rclone crypt remote. Never echo credentials or transport logs."""

    config: Path
    remote: str
    timeout: int

    @observe("google_drive")
    def _call(self, *args: str, output=None, stat_only: bool = False) -> bytes:
        try:
            result = subprocess.run(
                [
                    "rclone",
                    *args,
                    "--config",
                    str(self.config),
                    "--drive-skip-shortcuts",
                    "--retries",
                    "1",
                    "--low-level-retries",
                    "2",
                ],
                env={
                    k: os.environ[k]
                    for k in ("PATH", "HOME", "LANG")
                    if k in os.environ
                },
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE if output is None else output,
                stderr=subprocess.DEVNULL,
                check=True,
                timeout=self.timeout,
            )
            return result.stdout or b""
        except (OSError, subprocess.SubprocessError) as exc:
            # rclone documents 3 and 4 for missing directories and files.
            # Authentication errors and transport failures must fail closed.
            if (
                stat_only
                and isinstance(exc, subprocess.CalledProcessError)
                and exc.returncode in (3, 4)
            ):
                raise FileNotFoundError("history object not found") from None
            raise OSError("history transfer failed or timed out") from None

    def exists(self, name: str) -> bool:
        try:
            self._call("lsjson", "--stat", self.remote + _name(name), stat_only=True)
        except FileNotFoundError:
            return False
        return True

    def put(self, name: str, source: Path) -> None:
        self._call(
            "copyto",
            str(source),
            self.remote + _name(name),
            "--immutable",
            "--ignore-existing",
        )

    def fetch(self, name: str, target: Path, limit: int) -> None:
        with target.open("wb") as stream:
            self._call(
                "cat",
                self.remote + _name(name),
                "--count",
                str(limit + 1),
                output=stream,
                stat_only=True,
            )
        if target.stat().st_size > limit:
            raise ValueError("oversized history object")

    def checksum(self, name: str) -> str:
        # Hash decrypted bytes, not an ETag, native hash or local upload buffer.
        rows = self._call(
            "hashsum", "SHA256", self.remote + _name(name), "--download"
        ).splitlines()
        if len(rows) != 1 or not re.fullmatch(rb"[0-9a-f]{64}  .+", rows[0]):
            raise ValueError("missing or ambiguous remote history object")
        return rows[0][:64].decode()


def bind_volume(db, volume: Replica) -> Replica:
    if not isinstance(volume, Mounted) or volume.identity is None:
        return volume
    # Pin the first approved mount across follow batches and restarts.
    key = sha256(os.fsencode(volume.root)).hexdigest()
    db.execute(
        "INSERT OR IGNORE INTO volumes VALUES(?,?,?)",
        (key, *map(str, volume.identity)),
    )
    dev, inode = db.execute(
        "SELECT device,inode FROM volumes WHERE path=?", (key,)
    ).fetchone()
    return Mounted(volume.root, (int(dev), int(inode)))


def replicas(settings: dict, root: Path) -> tuple[Replica, Replica]:
    if set(settings) == {"primary", "backup"}:
        a, b = (external(Path(settings[k])) for k in ("primary", "backup"))
        for x, y in ((a, b), (root, a), (root, b)):
            if x.is_relative_to(y) or y.is_relative_to(x):
                raise ValueError("history volumes must be independent")
        # A cold volume may be offline. Local cache hits must still work.
        for path in (a, b):
            if path.exists():
                directory(path)
        return Mounted(a), Mounted(b)
    if set(settings) != {"rclone_config", "timeout_seconds"}:
        raise ValueError("invalid history storage")
    config = Path(settings["rclone_config"])
    timeout = settings["timeout_seconds"]
    if type(timeout) is not int or not 1 <= timeout <= 3600:
        raise ValueError("invalid history timeout")
    parser = ConfigParser(interpolation=None)
    roles = ("history", "history-backup")
    try:
        parser.read_string(private(config).decode())
        folders = set()
        for role in roles:
            crypt, drive = parser[role], parser[role + "-drive"]
            if (
                crypt["type"] != "crypt"
                or crypt["remote"] != role + "-drive:"
                or crypt.get("filename_encryption", "standard") != "standard"
                or crypt.get("no_data_encryption", "false") != "false"
                or not crypt["password"]
                or drive["type"] != "drive"
                or not re.fullmatch(r"[A-Za-z0-9_-]{10,160}", drive["root_folder_id"])
                or set(crypt)
                - {
                    "type",
                    "remote",
                    "password",
                    "password2",
                    "filename_encryption",
                    "directory_name_encryption",
                    "no_data_encryption",
                }
                or set(drive)
                - {
                    "type",
                    "token",
                    "client_id",
                    "client_secret",
                    "scope",
                    "root_folder_id",
                    "team_drive",
                }
            ):
                raise ValueError
            folders.add(drive["root_folder_id"])
        if parser.defaults() or len(parser.sections()) != 4 or len(folders) != 2:
            raise ValueError
    except (KeyError, ValueError, ConfigError):
        raise ValueError("expected two dedicated encrypted Drive folders") from None
    return Drive(config, "history:", timeout), Drive(config, "history-backup:", timeout)
