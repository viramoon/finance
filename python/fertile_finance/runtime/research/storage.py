"""Private controller storage and immutable, read-after-write verified Drive objects."""

from abc import ABC, abstractmethod
from collections.abc import Callable
from configparser import ConfigParser
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory
import time

from ...core.source_events import observe
from ...core.history_paths import validate_history_root
from ...core.research_plan import MAX_RECORD


def external(path: Path) -> Path:
    root = validate_history_root(path)
    if root != path or any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("Use a real absolute path outside any checkout")
    return root


def read_file(path: Path, limit: int, *, private=False) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > limit:
        raise ValueError("Expected a bounded, regular research file")
    if private and (info.st_uid != os.getuid() or info.st_mode & 0o077):
        raise ValueError("Research credentials and approvals must be owner-only")
    with path.open("rb") as file:
        data = file.read(limit + 1)
    if len(data) != info.st_size:
        raise ValueError("File changed while reading")
    return data


def _name(name: str) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,160}", name):
        raise ValueError("Invalid object name")
    return name


class Folder(ABC):
    deadline = float("inf")
    expires_at = float("inf")
    check: Callable[[], None] = staticmethod(lambda: None)

    @abstractmethod
    def get(self, name: str, limit: int = MAX_RECORD) -> bytes | None: ...

    @abstractmethod
    def _create(self, name: str, data: bytes) -> None: ...

    def require(self, name: str, limit: int = MAX_RECORD) -> bytes:
        value = self.get(name, limit)
        if value is None:
            raise ValueError(f"Missing research object {name}")
        return value

    def put(self, name: str, data: bytes) -> bytes:
        """Return the actual bytes verified by name, including on retries."""
        current = self.get(name, len(data))
        if current is None:
            self._create(name, data)
            current = self.require(name, len(data))
        if current != data:
            raise ValueError(f"Conflicting or corrupt research object {name}")
        return current


class Local(Folder):
    def __init__(self, path: Path, *, create: bool = True):
        self.root = external(path)
        if create:
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = self.root.stat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise ValueError("Use a private research root (mode 0700)")

    def write_part(self, name: str, data: bytes) -> None:
        """Store an immutable partition without returning its verified bytes."""
        self.put(name, data)

    def get(self, name: str, limit: int = MAX_RECORD) -> bytes | None:
        try:
            return read_file(self.root / _name(name), limit)
        except FileNotFoundError:
            return None

    def _create(self, name: str, data: bytes) -> None:
        target = self.root / _name(name)
        # Under the controller lock, publish the only link in one rename. Even
        # SIGKILL after the rename cannot leave an unreadable two-link receipt.
        with TemporaryDirectory(dir=self.root) as temp:
            path = Path(temp) / "pending"
            with os.fdopen(
                os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
            ) as file:
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            if target.exists() or target.is_symlink():
                raise ValueError("Research object already exists")
            self.check()
            path.replace(target)
        self.flush()

    def flush(self):
        fd = os.open(self.root, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @contextmanager
    def locked(self):
        # One controller on one persistent, local filesystem. Drive is not a lock.
        fd = os.open(self.root, os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        finally:
            os.close(fd)


def cli_env() -> dict[str, str]:
    return {
        name: os.environ[name]
        for name in ("PATH", "HOME", "LANG", "LC_ALL")
        if name in os.environ
    }


def command(args: list[str], timeout: float, **kwargs) -> bytes:
    if timeout <= 0:
        raise TimeoutError("Research deadline reached")
    try:
        result = subprocess.run(
            args,
            check=True,
            timeout=timeout,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
            **kwargs,
        )
    except (OSError, subprocess.SubprocessError):
        # Do not propagate CLI logs, remote paths, tokens or arguments.
        raise RuntimeError(
            f"{Path(args[0]).name} {args[1]} failed or timed out"
        ) from None
    return result.stdout


class Drive(Folder):
    """Dedicated rclone Drive remote. Resolve unique names, then read by file ID."""

    def __init__(self, local: Local, config: Path, role: str, *, task_mode=False):
        self.root = local.root
        self.config = external(config)
        parser = ConfigParser(interpolation=None)
        parser.read_string(read_file(self.config, MAX_RECORD, private=True).decode())
        roles = {"research-in", "research-out"}
        if task_mode:
            roles.add("research-data")
        if role not in roles:
            raise ValueError("Unknown Drive role")
        self.check: Callable[[], None] = lambda: None
        self.expires_at = float("inf")
        allowed = {
            "type",
            "scope",
            "token",
            "root_folder_id",
            "team_drive",
            "client_id",
            "client_secret",
        }
        if (
            parser.defaults()
            or set(parser.sections()) - roles
            or (task_mode and set(parser.sections()) != roles)
            or any(set(parser[name]) - allowed for name in parser.sections())
        ):
            raise ValueError("Use only dedicated OAuth Drive remotes")
        self.remote = role + ":"
        section = parser[role]
        self.folder_id = section["root_folder_id"]
        if section["type"] != "drive" or not re.fullmatch(
            r"[a-zA-Z0-9_-]{10,160}", self.folder_id
        ):
            raise ValueError("Use a dedicated Google Drive folder")
        if (
            "research-out" in parser
            and "research-in" in parser
            and (
                parser["research-out"]["root_folder_id"]
                == parser["research-in"]["root_folder_id"]
            )
        ):
            raise ValueError("Inputs and receipts require distinct folders")

    @observe("google_drive")
    def _call(self, *args: str) -> bytes:
        self.check()
        output = command(
            [
                "rclone",
                *args,
                "--config",
                str(self.config),
                "--drive-root-folder-id",
                self.folder_id,
                "--drive-skip-shortcuts",
                "--retries",
                "1",
                "--low-level-retries",
                "1",
            ],
            min(90, self.deadline - time.monotonic(), self.expires_at - time.time()),
            env=cli_env(),
        )
        self.check()
        return output

    def get(self, name: str, limit: int = MAX_RECORD) -> bytes | None:
        items = json.loads(
            self._call(
                "lsjson",
                self.remote,
                "--files-only",
                "--include",
                "/" + _name(name),
            )
        )
        if items == []:
            return None
        if not isinstance(items, list) or len(items) != 1:
            raise ValueError("Ambiguous Drive object")
        item = items[0]
        if (
            item["Path"] != name
            or item["IsDir"]
            or not 0 <= item["Size"] <= limit
            or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_-]{9,159}", item["ID"])
        ):
            raise ValueError("Invalid Drive object metadata")
        return self._download(item, limit)

    def _download(self, item, limit):
        with TemporaryDirectory(dir=self.root) as temp:
            path = Path(temp) / "payload"
            self._call(
                "backend",
                "copyid",
                self.remote,
                item["ID"],
                str(path),
                "--max-transfer",
                f"{limit + 1}B",
                "--cutoff-mode",
                "HARD",
            )
            data = read_file(path, limit)
            if len(data) != item["Size"]:
                raise ValueError("Truncated Drive object")
            return data

    def _create(self, name: str, data: bytes) -> None:
        with NamedTemporaryFile(dir=self.root) as file:
            file.write(data)
            file.flush()
            # Some rclone versions replace existing single-file destinations
            # despite --immutable. Skip those and let put() verify the bytes.
            self._call(
                "copyto",
                file.name,
                self.remote + _name(name),
                "--ignore-existing",
                "--immutable",
            )
