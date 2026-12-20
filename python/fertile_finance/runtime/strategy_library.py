"""Versioned PaperStrategy exchange. No cloud access from the trading loop."""

import argparse
from configparser import ConfigParser, Error as ConfigError
import ctypes
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sqlite3
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

from ..domain.minute_strategy import MinutePlan
from ..domain.strategy_evaluation import _unique_object

SIZE = 32 * 1024
CAPACITY = 512
OBJECT = re.compile(r"([a-f0-9]{64})\.json")


class LibraryError(ValueError):
    """Fixed diagnostics only. Never log paths, file contents or rclone stderr."""


def _require(ok, code):
    if not ok:
        raise LibraryError(code)


def _root():
    root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
    _require(
        root.is_absolute() and root.resolve() == root and root.is_dir(),
        "invalid_data_root",
    )
    return root


def _private(path, *, directory=False):
    _require(path.is_absolute() and path.resolve() == path, "unsafe_path")
    info = path.lstat()
    if directory:
        ok = stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700
    else:
        ok = (
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_nlink == 1
        )
    _require(ok and info.st_uid == os.getuid(), "private_strategy_path_required")
    return info


def _read(path, limit=SIZE):
    info = _private(path)
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as stream:
        _require(os.path.samestat(info, os.fstat(stream.fileno())), "strategy_changed")
        raw = stream.read(limit + 1)
    _require(len(raw) == info.st_size <= limit, "invalid_strategy_size")
    return raw


def _publish(tmp, path):
    # Linux renameat2 publishes without overwrite in a single operation.
    # A killed writer can leave a hidden staging file but never an object
    # with a second link that all other readers must reject.
    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is None:
        raise LibraryError("strategy_atomic_move_unavailable")
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    rename.restype = ctypes.c_int
    cwd, noreplace = -100, 1
    if rename(cwd, os.fsencode(tmp), cwd, os.fsencode(path), noreplace) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))


def _write(path, raw, *, replace=False):
    _private(path.parent, directory=True)
    with NamedTemporaryFile(
        dir=path.parent, prefix=".incoming-", delete=False
    ) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
            if replace:
                os.replace(tmp, path)
            else:
                _publish(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def compiler(*args, raw=b""):
    binary = os.environ.get("FINANCE_STRATEGY_BIN", "finance-strategy")
    if "FINANCE_STRATEGY_BIN" in os.environ:
        _require(Path(binary).is_absolute(), "invalid_strategy_compiler")
    try:
        result = subprocess.run(
            [binary, *args],
            input=raw,
            capture_output=True,
            timeout=30,
            env={
                k: os.environ[k]
                for k in ("PATH", "FERTILE_DATA_ROOT", "LD_LIBRARY_PATH")
                if k in os.environ
            },
        )
    except (OSError, subprocess.SubprocessError):
        raise LibraryError("strategy_compiler_unavailable") from None
    if result.returncode:
        for code in (
            "paper_version_conflict",
            "paper_version_missing",
            "paper_library_full",
            "paper_storage",
            "invalid_paper_binding",
            "strategy_digest_mismatch",
            "strategy_not_verified",
            "paper_backtest_mismatch",
            "paper_reference_unavailable",
        ):
            if result.stderr.strip() == code.encode():
                raise LibraryError(code)
        raise LibraryError("invalid_paper_strategy")
    return json.loads(result.stdout, object_pairs_hook=_unique_object)


def _binding_path(digest, *, create=False):
    cache = _root() / "private-strategies"
    _private(cache, directory=True)
    folder = cache / ".bindings"
    if create:
        folder.mkdir(mode=0o700, exist_ok=True)
    _private(folder, directory=True)
    return folder / (digest + ".json")


def _binding(raw):
    bound = compiler("paper-bind", raw=raw)
    digest = bound["plan_sha256"]
    _require(
        bound["canonical"].encode() == raw and sha256(raw).hexdigest() == digest,
        "invalid_paper_binding",
    )
    try:
        _require(_read(_binding_path(digest), 4096) == raw, "strategy_changed")
    except FileNotFoundError:
        raise LibraryError("binding_not_pinned") from None
    request = json.loads(raw)
    preview = bound["strategy"]
    spec = json.loads(preview["canonical"])["spec"]
    return MinutePlan(
        request["instruments"]["target"],
        digest,
        preview["strategy"]["warmup_bars"],
        dict(spec, asset=spec["inputs"]["target"]),
        instruments=request["instruments"],
        strategy_sha256=request["strategy_sha256"],
        match=bound["evidence"],
    )


def load_plan(raw, *, pinned=False):
    try:
        request = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        raise LibraryError("invalid_paper_strategy") from None
    if isinstance(request, dict) and request.get("kind") == "PaperBinding":
        return _binding(raw)
    preview = compiler("compile-paper", "--format", "json", "-", raw=raw)
    item = preview["strategy"]
    content = preview["canonical"].encode()
    _require("instrument_id" in item, "paper_binding_required")
    _require(item["content_sha256"] == sha256(content).hexdigest(), "invalid_plan")
    if pinned:
        local = compiler("paper-get", item["id"], item["version"])
        _require(
            raw == content
            and local["canonical"] == preview["canonical"]
            and local["strategy"]["verified_at_ms"] is not None,
            "strategy_not_verified",
        )
    return MinutePlan(
        item["instrument_id"],
        item["content_sha256"],
        item["warmup_bars"],
        json.loads(content)["spec"],
    )


def checked_file(path: Path):
    """Only a private canonical file with an exact verified cache match."""
    return load_plan(_read(path), pinned=True)


def _names(entries):
    result = set()
    for name in entries:
        if not isinstance(name, str) or not (match := OBJECT.fullmatch(name)):
            raise LibraryError("unexpected_remote_object")
        digest = match[1]
        _require(digest not in result, "duplicate_remote_object")
        result.add(digest)
        _require(len(result) <= CAPACITY, "paper_library_full")
    return result


class Mounted:
    """Already mounted private directory or a second isolated disk for drills."""

    def __init__(self, path):
        _private(path, directory=True)
        root = _root()
        _require(
            not path.is_relative_to(root) and not root.is_relative_to(path),
            "overlapping_strategy_store",
        )
        self.path = path
        self.identity = "mounted/" + str(path)

    def names(self):
        _private(self.path, directory=True)
        return _names(
            p.name for p in self.path.iterdir() if not p.name.startswith(".incoming-")
        )

    def read(self, digest):
        return _read(self.path / (digest + ".json"))

    def put(self, digest, data):
        try:
            _write(self.path / (digest + ".json"), data)
        except FileExistsError:
            pass  # Verify the winner before recording success.


class Drive:
    """One dedicated private Drive directory, no inherited rclone overrides."""

    def __init__(self, config):
        self.config = config
        self.identity = self._destination()

    def _destination(self):
        text = _read(self.config, 65536).decode()
        # rclone and ConfigParser disagree on case, ':' separators and
        # continuation lines. Accept only their common, unambiguous subset.
        _require(
            all(
                not line
                or line == "[strategies]"
                or re.fullmatch(r"[a-z_]+[ \t]*=[ \t]*[^\x00-\x1f]+", line)
                for line in text.replace("\r\n", "\n").split("\n")
            ),
            "invalid_strategy_remote",
        )
        parser = ConfigParser(interpolation=None, delimiters=("=",))
        parser.read_string(text)
        _require(
            not parser.defaults() and parser.sections() == ["strategies"],
            "invalid_strategy_remote",
        )
        fields = parser["strategies"]
        folder = fields.get("root_folder_id", "")
        _require(
            fields.get("type") == "drive"
            and fields.get("token")
            and re.fullmatch(r"[A-Za-z0-9_-]{10,160}", folder)
            and not set(fields)
            - {
                "type",
                "root_folder_id",
                "token",
                "scope",
                "client_id",
                "client_secret",
            },
            "invalid_strategy_remote",
        )
        return "drive/" + folder

    def _run(self, *args, limit=SIZE):
        _require(self.identity == self._destination(), "strategy_remote_changed")
        env = {
            k: os.environ[k]
            for k in (
                "PATH",
                "HOME",
                "HTTPS_PROXY",
                "HTTP_PROXY",
                "NO_PROXY",
                "https_proxy",
                "http_proxy",
                "no_proxy",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
            )
            if k in os.environ
        }
        with NamedTemporaryFile() as output:
            try:
                subprocess.run(
                    [
                        "rclone",
                        "--config",
                        str(self.config),
                        "--drive-root-folder-id",
                        self.identity.removeprefix("drive/"),
                        "--drive-skip-shortcuts",
                        "--drive-auth-owner-only",
                        "--retries",
                        "1",
                        "--low-level-retries",
                        "1",
                        "--timeout",
                        "45s",
                        "--contimeout",
                        "10s",
                        *args,
                    ],
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    stdout=output,
                    timeout=90,
                    check=True,
                )
            except (OSError, subprocess.SubprocessError):
                raise LibraryError("strategy_transfer_failed") from None
            output.seek(0)
            data = output.read(limit + 1)
        _require(len(data) <= limit, "oversize_strategy_transfer")
        return data

    def names(self):
        rows = json.loads(
            self._run(
                "lsjson",
                "strategies:",
                "--max-depth",
                "1",
                "--no-mimetype",
                "--no-modtime",
                limit=1024 * 1024,
            )
        )
        _require(
            isinstance(rows, list)
            and all(not r["IsDir"] and 0 < r["Size"] <= SIZE for r in rows),
            "unexpected_remote_object",
        )
        return _names(row["Path"] for row in rows)

    def read(self, digest):
        return self._run("cat", f"strategies:{digest}.json", "--count", str(SIZE + 1))

    def put(self, digest, data):
        with NamedTemporaryFile() as stream:
            stream.write(data)
            stream.flush()
            self._run(
                "copyto",
                stream.name,
                f"strategies:{digest}.json",
                "--immutable",
                "--ignore-existing",
            )


def sync(remote, *, pull_only=False):
    cache = _root() / "private-strategies"
    cache.mkdir(mode=0o700, exist_ok=True)
    _private(cache, directory=True)
    fd = os.open(
        cache / ".sync", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
    )
    with os.fdopen(fd, "r+b") as lock:
        _private(cache / ".sync")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise LibraryError("strategy_sync_busy") from None
        destination = sha256(remote.identity.encode()).hexdigest().encode()
        binding = cache / ".destination"
        if binding.exists():
            _require(_read(binding) == destination, "strategy_remote_changed")
        local = {}
        versions = {}
        for item in compiler("paper-list")["items"]:
            digest = item["content_sha256"]
            versions[(item["id"], item["version"])] = digest
            raw = _read(cache / (digest + ".json"))
            _require(sha256(raw).hexdigest() == digest, "strategy_changed")
            local[digest] = raw

        # Stage and validate the complete incoming set before publishing anything.
        names = remote.names()
        _require(len(names | local.keys()) <= CAPACITY, "paper_library_full")
        incoming = {}
        for digest in sorted(names):
            data = remote.read(digest)
            _require(sha256(data).hexdigest() == digest, "strategy_digest_mismatch")
            if digest in local:
                continue
            preview = compiler("compile-paper", "--format", "json", "-", raw=data)
            item = preview["strategy"]
            _require(
                data == preview["canonical"].encode()
                and item["content_sha256"] == digest,
                "noncanonical_strategy",
            )
            key = (item["id"], item["version"])
            _require(
                versions.setdefault(key, digest) == digest, "paper_version_conflict"
            )
            incoming[digest] = data
        # A failed first connection or invalid listing must not bind the cache.
        # Persist the destination before the first local or remote mutation.
        if not binding.exists():
            _write(binding, destination)
        _require(_read(binding) == destination, "strategy_remote_changed")
        for data in incoming.values():
            compiler("register-paper", "--format", "json", "-", raw=data)
        publish = set() if pull_only else local.keys() - names
        for digest in sorted(publish):
            remote.put(digest, local[digest])
            _require(remote.read(digest) == local[digest], "strategy_readback_failed")
        verified = names | publish
        _require(remote.names() == verified, "strategy_remote_changed")
        receipt = {
            "verified_at_ms": time.time_ns() // 1_000_000,
            "objects": sorted(verified),
        }
        _write(cache / ".verified", json.dumps(receipt).encode(), replace=True)
        return {
            "verified": len(verified),
            "downloaded": len(incoming),
            "uploaded": len(publish),
            "pending": len(local.keys() - verified),
            "verified_at_ms": receipt["verified_at_ms"],
        }


def pin(id_, version, digest, output):
    preview = compiler("paper-get", id_, version)
    item = preview["strategy"]
    raw = preview["canonical"].encode()
    _require(item["verified_at_ms"] is not None, "strategy_not_verified")
    _require(
        digest == item["content_sha256"] == sha256(raw).hexdigest(),
        "strategy_digest_mismatch",
    )
    _require("instrument_id" in item, "paper_binding_required")
    _require(not output.is_relative_to(_root()), "unsafe_path")
    _write(output, raw)
    return item


def bind(request: Path, output: Path, *, allow_untested=False):
    """Store a separate local approval candidate. Never sync bindings."""
    _require(not output.is_relative_to(_root()), "unsafe_path")
    bound = compiler("paper-bind", raw=_read(request, 4096))
    _require(
        bound["evidence"] == "historical" or allow_untested,
        "experimental_binding_requires_opt_in",
    )
    item = bound["strategy"]["strategy"]
    raw = bound["canonical"].encode()
    digest = sha256(raw).hexdigest()
    _require(digest == bound["plan_sha256"], "invalid_paper_binding")
    _private(output.parent, directory=True)
    target = _binding_path(digest, create=True)
    # The public result is only a candidate. An output conflict or failed
    # write must never pin a previously unapproved request in the local cache.
    _write(output, raw)
    try:
        _write(target, raw)
    except FileExistsError:
        _require(_read(target, 4096) == raw, "strategy_changed")
    return {
        "plan_sha256": digest,
        "strategy_sha256": item["content_sha256"],
        "reference_count": item["reference_count"],
        "evidence": bound["evidence"],
    }


def main():
    parser = argparse.ArgumentParser(prog="finance-strategies", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    transfer = commands.add_parser("sync", allow_abbrev=False)
    remote = transfer.add_mutually_exclusive_group(required=True)
    remote.add_argument("--config", type=Path)
    remote.add_argument("--mounted", type=Path)
    transfer.add_argument("--pull-only", action="store_true")
    transfer.add_argument("--follow", action="store_true")
    select = commands.add_parser("pin", allow_abbrev=False)
    select.add_argument("--id", required=True)
    select.add_argument("--version", required=True)
    select.add_argument("--sha256", required=True)
    select.add_argument("--output", type=Path, required=True)
    assign = commands.add_parser("bind", allow_abbrev=False)
    assign.add_argument("--input", type=Path, required=True)
    assign.add_argument("--output", type=Path, required=True)
    assign.add_argument("--allow-untested", action="store_true")
    triage = commands.add_parser("report", allow_abbrev=False)
    query = triage.add_mutually_exclusive_group()
    query.add_argument("--last", type=int, default=30)
    query.add_argument("--trace")
    args = parser.parse_args()
    os.umask(0o077)
    delay = 30
    while True:
        try:
            if args.command == "report":
                from .minute_report import ReportError, report

                try:
                    result = report(_root(), args.last, args.trace)
                except ReportError as exc:
                    raise LibraryError(str(exc)) from None
                print(json.dumps(result, separators=(",", ":")))
                return 0
            if args.command == "bind":
                print(
                    json.dumps(
                        bind(
                            args.input, args.output, allow_untested=args.allow_untested
                        )
                    )
                )
                return 0
            if args.command == "pin":
                print(
                    json.dumps(
                        pin(args.id, args.version, args.sha256, args.output),
                        ensure_ascii=False,
                    )
                )
                return 0
            replica = Drive(args.config) if args.config else Mounted(args.mounted)
            print(json.dumps(sync(replica, pull_only=args.pull_only)), flush=True)
            if not args.follow:
                return 0
            delay = 30
            time.sleep(300)
            continue
        except LibraryError as exc:
            code = str(exc)
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            ConfigError,
            sqlite3.Error,
            RecursionError,
            RuntimeError,
        ):
            code = "strategy_io_failed"
        print(json.dumps({"error": code}), file=sys.stderr, flush=True)
        if args.command != "sync" or not args.follow:
            return 1
        time.sleep(delay)
        delay = min(delay * 2, 600)


if __name__ == "__main__":
    raise SystemExit(main())
