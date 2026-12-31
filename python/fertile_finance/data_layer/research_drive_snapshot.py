"""Incremental Drive research snapshot publisher and zero-cache scoped partition puller.

Bridges verified production ledgers and archives into physically isolated ``dev`` and
``holdout`` research targets without exposing ``history-drive`` ``rclone crypt`` keys
or ``catalog_key`` secrets, and without the legacy 16 MiB / 60,000-row single-JSON cap.
"""

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from configparser import ConfigParser, Error as ConfigError
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
import fcntl
from datetime import UTC, date, datetime, time
from decimal import Context, Decimal, Inexact, localcontext
from zoneinfo import ZoneInfo
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import time_ns
from typing import Any, BinaryIO, Protocol, runtime_checkable
import zlib

from ..core.atomic_file import rename_new
from ..core.source_events import observe
from ..core.epoch import unix_nanos
from ..core.object_ref import (
    storage_object_id,
    OBJECT_CATEGORY_BY_KIND,
    VISIBILITY_PARTITIONS,
    Envelope,
    LicensePolicy,
    ObjectRef,
    VersionConflictError,
    check_object_id,
    check_pinned_version,
    check_prefixed_sha256,
    format_sha256_digest,
    require_instance,
)
from ..core.option_contract import OptionContract, tape_time_ns
from ..core.research_dataset import (
    BAR_GAP_STATUSES,
    OPTION_EVIDENCE_SCHEMA,
    QUOTE_EXTRA_FIELDS,
    DATASET_KINDS,
    EXPORT_TARGETS,
    PARTITION_FORMATS,
    ColumnSpec,
    DatasetContractError,
    DatasetLicenseError,
    DatasetPartitionManifest,
    DatasetSchema,
    EquityBarRecord,
    HoldoutContaminationError,
    MacroEarningsRecord,
    OptionChainEntry,
    OptionOpenInterestRecord,
    OptionQuoteRecord,
    OptionTradeRecord,
    PartitionDescriptor,
    PitLookaheadError,
    PrecisionViolationError,
    build_equity_bars_schema,
    build_macro_earnings_schema,
    build_options_quotes_schema,
    format_exact_decimal,
    parse_exact_decimal,
    validate_dataset_export,
)
from ..core.research_plan import check_int, decode, encode


RESEARCH_SNAPSHOT_MANIFEST_SCHEMA = "research-dataset-manifest.v1"
RESEARCH_SNAPSHOT_INDEX_SCHEMA = "research-dataset-index.v1"
STDLIB_COLUMNAR_BLOCK_SCHEMA = "fertile-columnar-block.v1"
STDLIB_BLOCK_MAGIC = b"FCBLK1\n"
PARQUET_MAGIC = b"PAR1"

SNAPSHOT_ALLOWED_KINDS: tuple[str, ...] = (
    "dataset_bars",
    "dataset_options",
    "dataset_macro",
    "factor_panel",
    "factor_corr_matrix",
)

EXTENDED_GAP_STATUSES: tuple[str, ...] = (
    *BAR_GAP_STATUSES,
    "regular_bar",
    "explicit_zero_trade",
    "outside_lifecycle",
    "unreported",
    "unauthorized",
    "unsupported",
    "retryable_missing",
    "isolated",
)

_FORBIDDEN_SECRET_KEYS: frozenset[str] = frozenset(
    {
        "catalog_key",
        "crypt_password",
        "crypt_password2",
        "password",
        "password2",
        "history_drive_secret",
        "rclone_crypt_password",
    }
)
_FORBIDDEN_REMOTE_TOKENS: tuple[str, ...] = (
    "history-drive",
    "history-backup",
    "drive.mount",
    "/content/drive",
)
_DRIVE_FOLDER_ID_RE = re.compile(r"[A-Za-z0-9_-]{10,160}")
_REMOTE_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,62}")
_CLEAN_RELPATH_RE = re.compile(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+){0,15}")


class ResearchSnapshotError(DatasetContractError):
    """Base violation for Drive research snapshot publishing or zero-cache pulling."""


class TransportUnavailableError(ResearchSnapshotError):
    """Remote Drive or local transport failed, timed out, or root is unreadable."""


class SnapshotObjectNotFoundError(ResearchSnapshotError):
    """Requested immutable manifest or partition blob is missing on the target."""


class RemoteSnapshotIntegrityError(ResearchSnapshotError):
    """Remote bytes, SHA-256 digest, row count, or PIT bounds failed verification."""


class CredentialBoundaryViolationError(ResearchSnapshotError):
    """Configuration attempted to expose history-drive crypt secrets or drive.mount."""


class SnapshotLicenseGateError(DatasetLicenseError):
    """LicensePolicy blocked publishing or pulling for the requested venue."""

    def __init__(self, message: str, *, diagnostics: Mapping[str, Any]) -> None:
        super().__init__(message)
        self.diagnostics: dict[str, Any] = dict(diagnostics)


def _check_clean_relpath(relpath: str, *, field_name: str = "relpath") -> str:
    if (
        not isinstance(relpath, str)
        or not relpath
        or len(relpath) > 512
        or "\\" in relpath
        or relpath.startswith("/")
        or relpath.endswith("/")
        or not _CLEAN_RELPATH_RE.fullmatch(relpath)
        or any(part in {"", ".", ".."} for part in relpath.split("/"))
    ):
        raise ResearchSnapshotError(f"Invalid {field_name}: {relpath!r}")
    return relpath


def _fsync_directory(directory_path: Path) -> None:
    fd = os.open(directory_path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def _open_snapshot(target: Path, relpath: str) -> Iterator[tuple[BinaryIO, int]]:
    try:
        fd = os.open(target, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError as exc:
        raise SnapshotObjectNotFoundError(
            f"Snapshot object missing on target: {relpath}"
        ) from exc
    except OSError as exc:
        raise TransportUnavailableError(
            f"Unable to open snapshot object {relpath}"
        ) from exc
    # fdopen can reject a directory before taking ownership of the descriptor.
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise RemoteSnapshotIntegrityError(f"Expected regular file at {relpath}")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            yield stream, info.st_size
    finally:
        os.close(fd)


def _snapshot_blocks(
    stream: BinaryIO, size: int, relpath: str
) -> Iterator[tuple[int, bytes]]:
    offset = 0
    while offset < size:
        block = stream.read(min(256 * 1024, size - offset))
        if not block:
            break
        yield offset, block
        offset += len(block)
    if offset != size or stream.read(1):
        raise RemoteSnapshotIntegrityError(
            f"Concurrent modification or truncated read on {relpath}"
        )


def _verify_retry(target: Path, payload: bytes) -> None:
    conflict = (
        f"Immutable snapshot object already exists with differing bytes: {target.name}"
    )
    with _open_snapshot(target, target.name) as (stream, size):
        if size != len(payload):
            raise RemoteSnapshotIntegrityError(conflict)
        for offset, block in _snapshot_blocks(stream, size, target.name):
            # Compare in place, without allocating another slice of the payload.
            if not payload.startswith(block, offset):
                raise RemoteSnapshotIntegrityError(conflict)


def _atomic_write_file(target: Path, payload: bytes, *, immutable: bool) -> None:
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if target.is_symlink():
        raise RemoteSnapshotIntegrityError(f"Refusing symlink target {target}")
    if immutable and target.exists():
        _verify_retry(target, payload)
        return
    with NamedTemporaryFile(
        mode="wb",
        dir=target.parent,
        prefix=".tmp-snap-",
        delete=False,
    ) as handle:
        tmp_path = Path(handle.name)
        try:
            os.chmod(tmp_path, 0o600)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
            if immutable:
                try:
                    rename_new(tmp_path, target)
                except FileExistsError:
                    # Another writer published after the optimistic retry check.
                    _verify_retry(target, payload)
            else:
                os.replace(tmp_path, target)
        finally:
            tmp_path.unlink(missing_ok=True)
    _fsync_directory(target.parent)


def ensure_sanitized_publisher_config(config: Mapping[str, Any] | None) -> None:
    """Reject any config carrying history-drive crypt secrets, catalog_key, or drive.mount."""
    if config is None:
        return
    require_instance(
        config,
        Mapping,
        CredentialBoundaryViolationError,
        "Publisher config must be a mapping",
    )

    stack: list[Any] = [config]
    while stack:
        current = stack.pop()
        if isinstance(current, Mapping):
            for key, value in current.items():
                key_str = str(key).strip().lower()
                if key_str in _FORBIDDEN_SECRET_KEYS:
                    raise CredentialBoundaryViolationError(
                        f"Forbidden production secret key {key!r} in research publisher config"
                    )
                for token in _FORBIDDEN_REMOTE_TOKENS:
                    if token in key_str:
                        raise CredentialBoundaryViolationError(
                            f"Forbidden transport or crypt reference {token!r} in config key"
                        )
                stack.append(value)
        elif isinstance(current, (list, tuple, set, frozenset)):
            stack.extend(current)
        elif isinstance(current, str):
            lowered = current.lower()
            for token in _FORBIDDEN_REMOTE_TOKENS:
                if token in lowered:
                    raise CredentialBoundaryViolationError(
                        f"Forbidden transport or crypt reference {token!r} in config value"
                    )


@runtime_checkable
class ResearchSnapshotTransport(Protocol):
    """Pluggable storage transport with identical semantics across local FS and rclone Drive."""

    def target_identity(self) -> str: ...

    def put_bytes(
        self, relpath: str, payload: bytes, *, immutable: bool = True
    ) -> None: ...

    def get_bytes(self, relpath: str, *, max_bytes: int | None = None) -> bytes: ...

    def stat_sha256_and_size(self, relpath: str) -> tuple[str, int]: ...

    def exists(self, relpath: str) -> bool: ...

    def list_files(self, prefix: str = "") -> tuple[str, ...]: ...


class LocalDirectoryTransport:
    """Deterministic local filesystem directory transport for offline tests and staging."""

    def __init__(self, root: Path | str, *, create: bool = True) -> None:
        raw_path = Path(root)
        if raw_path.is_symlink():
            raise TransportUnavailableError("Transport root cannot be a symlink")
        if create:
            raw_path.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not raw_path.exists():
            raise TransportUnavailableError(
                f"Transport root does not exist: {raw_path}"
            )
        resolved = raw_path.resolve(strict=True)
        info = resolved.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise TransportUnavailableError(
                f"Transport root is not a directory: {resolved}"
            )
        for token in ("drive.mount", "/content/drive"):
            if token in resolved.as_posix().lower():
                raise CredentialBoundaryViolationError(
                    "Full Google Drive mount paths (/content/drive) are forbidden"
                )
        self._root = resolved

    @property
    def root(self) -> Path:
        return self._root

    def _ensure_root_available(self) -> None:
        try:
            info = self._root.lstat()
        except OSError as exc:
            raise TransportUnavailableError(
                "Local snapshot root is unavailable"
            ) from exc
        if not stat.S_ISDIR(info.st_mode):
            raise TransportUnavailableError("Local snapshot root is not a directory")

    def _resolve_child(self, relpath: str) -> Path:
        self._ensure_root_available()
        clean = _check_clean_relpath(relpath)
        candidate = self._root / clean
        cur = self._root
        for part in clean.split("/"):
            cur = cur / part
            if cur.is_symlink():
                raise RemoteSnapshotIntegrityError(
                    f"Symlink component forbidden inside snapshot root: {clean}"
                )
        return candidate

    def target_identity(self) -> str:
        return f"local:{self._root.as_posix()}"

    def put_bytes(
        self, relpath: str, payload: bytes, *, immutable: bool = True
    ) -> None:
        _require_types(
            payload,
            (bytes, bytearray),
            ResearchSnapshotError,
            "payload must be bytes",
        )
        target = self._resolve_child(relpath)
        _atomic_write_file(target, bytes(payload), immutable=immutable)

    def get_bytes(self, relpath: str, *, max_bytes: int | None = None) -> bytes:
        target = self._resolve_child(relpath)
        with _open_snapshot(target, relpath) as (stream, size):
            if max_bytes is not None and size > max_bytes:
                raise RemoteSnapshotIntegrityError(
                    f"Snapshot object {relpath} size {size} exceeds max_bytes={max_bytes}"
                )
            data = stream.read(size + 1)
            if max_bytes is not None and len(data) > max_bytes:
                raise RemoteSnapshotIntegrityError(
                    f"Snapshot object {relpath} exceeded max_bytes during read"
                )
            if len(data) != size:
                raise RemoteSnapshotIntegrityError(
                    f"Concurrent modification or truncated read on {relpath}"
                )
            return data

    def stat_sha256_and_size(self, relpath: str) -> tuple[str, int]:
        with _open_snapshot(self._resolve_child(relpath), relpath) as (stream, size):
            digest = sha256()
            for _, block in _snapshot_blocks(stream, size, relpath):
                digest.update(block)
            return format_sha256_digest(digest.hexdigest()), size

    def exists(self, relpath: str) -> bool:
        target = self._resolve_child(relpath)
        return target.is_file()

    def list_files(self, prefix: str = "") -> tuple[str, ...]:
        self._ensure_root_available()
        base = self._root
        if prefix:
            clean_prefix = _check_clean_relpath(prefix, field_name="prefix")
            base = self._resolve_child(clean_prefix)
            if not base.exists():
                return ()
        if base.is_file():
            return (base.relative_to(self._root).as_posix(),)
        found: list[str] = []
        for path in sorted(base.rglob("*")):
            if path.is_symlink():
                raise RemoteSnapshotIntegrityError(
                    "Unexpected symlink in snapshot directory"
                )
            if path.is_file() and not path.name.startswith(".tmp-snap-"):
                found.append(path.relative_to(self._root).as_posix())
        return tuple(found)


SubprocessRunner = Callable[..., subprocess.CompletedProcess[bytes]]


class RcloneScopedDriveTransport:
    """Scoped rclone Drive transport pinned to ``--drive-root-folder-id`` (never drive.mount)."""

    def __init__(
        self,
        remote_name: str,
        root_folder_id: str,
        *,
        rclone_config: Path | None = None,
        timeout_seconds: int = 120,
        runner: SubprocessRunner | None = None,
    ) -> None:
        cleaned_remote = remote_name.rstrip(":")
        if not _REMOTE_NAME_RE.fullmatch(cleaned_remote):
            raise ResearchSnapshotError(f"Invalid rclone remote name {remote_name!r}")
        lowered_remote = cleaned_remote.lower()
        if lowered_remote in {
            "history",
            "history-drive",
            "history-backup",
            "history-backup-drive",
        }:
            raise CredentialBoundaryViolationError(
                f"Research snapshot transport must not reuse production history remote {remote_name!r}"
            )
        if "drive.mount" in lowered_remote or "crypt" in lowered_remote:
            raise CredentialBoundaryViolationError(
                f"Forbidden rclone remote {remote_name!r}; use a scoped plain drive remote"
            )
        if not isinstance(root_folder_id, str) or not _DRIVE_FOLDER_ID_RE.fullmatch(
            root_folder_id
        ):
            raise ResearchSnapshotError(
                "root_folder_id must be an explicit Google Drive folder ID (10..160 chars)"
            )
        check_int(timeout_seconds, low=1, high=3600)

        if rclone_config is not None:
            self._validate_rclone_config(rclone_config, cleaned_remote)

        self._remote_name = cleaned_remote
        self._root_folder_id = root_folder_id
        self._rclone_config = rclone_config
        self._timeout_seconds = timeout_seconds
        self._runner: SubprocessRunner = subprocess.run if runner is None else runner

    @staticmethod
    def _validate_rclone_config(config_path: Path, remote_name: str) -> None:
        if not config_path.is_file() or config_path.is_symlink():
            raise CredentialBoundaryViolationError(
                "rclone_config must be a regular file"
            )
        parser = ConfigParser(interpolation=None)
        try:
            parser.read_string(config_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, ConfigError) as exc:
            raise CredentialBoundaryViolationError(
                "Invalid rclone configuration"
            ) from exc
        if not parser.has_section(remote_name):
            raise CredentialBoundaryViolationError(
                f"Missing rclone section [{remote_name}]"
            )
        section = parser[remote_name]
        if section.get("type", "").strip().lower() != "drive":
            raise CredentialBoundaryViolationError(
                f"rclone section [{remote_name}] must have type = drive (crypt remotes forbidden)"
            )
        if any(k.lower() in {"password", "password2", "catalog_key"} for k in section):
            raise CredentialBoundaryViolationError(
                f"rclone section [{remote_name}] contains forbidden crypt secret fields"
            )

    @property
    def remote_name(self) -> str:
        return self._remote_name

    @property
    def root_folder_id(self) -> str:
        return self._root_folder_id

    def target_identity(self) -> str:
        return f"rclone:{self._remote_name}:{self._root_folder_id}"

    def _base_command(self, *args: str) -> list[str]:
        cmd = [
            "rclone",
            *args,
            "--drive-root-folder-id",
            self._root_folder_id,
            "--drive-skip-shortcuts",
            "--retries",
            "1",
            "--low-level-retries",
            "2",
        ]
        if self._rclone_config is not None:
            cmd.extend(["--config", str(self._rclone_config)])
        return cmd

    @observe("google_drive")
    def _invoke(
        self,
        *args: str,
        stat_only: bool = False,
    ) -> bytes:
        cmd = self._base_command(*args)
        safe_env = {
            key: os.environ[key]
            for key in ("PATH", "HOME", "LANG")
            if key in os.environ
        }
        try:
            completed = self._runner(
                cmd,
                env=safe_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                check=True,
                timeout=self._timeout_seconds,
            )
            return completed.stdout or b""
        except subprocess.CalledProcessError as exc:
            if stat_only and exc.returncode in (3, 4):
                raise SnapshotObjectNotFoundError(
                    "Remote Drive snapshot object not found"
                ) from None
            raise TransportUnavailableError(
                f"rclone Drive command failed cleanly (exit={exc.returncode})"
            ) from None
        except (OSError, subprocess.SubprocessError) as exc:
            raise TransportUnavailableError(
                "rclone Drive transport unavailable or timed out"
            ) from exc

    def exists(self, relpath: str) -> bool:
        clean = _check_clean_relpath(relpath)
        try:
            out = self._invoke(
                "lsjson",
                "--stat",
                f"{self._remote_name}:{clean}",
                stat_only=True,
            )
        except SnapshotObjectNotFoundError:
            return False
        try:
            meta = json.loads(out.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise TransportUnavailableError("Malformed rclone lsjson response") from exc
        if not isinstance(meta, dict):
            raise TransportUnavailableError("Unexpected rclone stat payload")
        return not bool(meta.get("IsDir", False))

    def put_bytes(
        self, relpath: str, payload: bytes, *, immutable: bool = True
    ) -> None:
        clean = _check_clean_relpath(relpath)
        if immutable and self.exists(clean):
            existing_sha, existing_size = self.stat_sha256_and_size(clean)
            expected_sha = format_sha256_digest(bytes(payload))
            if existing_sha == expected_sha and existing_size == len(payload):
                return
            raise RemoteSnapshotIntegrityError(
                f"Immutable remote object {clean} already exists with different digest"
            )
        with TemporaryDirectory(prefix=".fertile-rclone-put-") as tmp_dir:
            staged = Path(tmp_dir) / "payload.bin"
            staged.write_bytes(bytes(payload))
            os.chmod(staged, 0o600)
            extra_flags = ("--immutable",) if immutable else ()
            self._invoke(
                "copyto",
                str(staged),
                f"{self._remote_name}:{clean}",
                *extra_flags,
            )

    def get_bytes(self, relpath: str, *, max_bytes: int | None = None) -> bytes:
        clean = _check_clean_relpath(relpath)
        args: list[str] = ["cat", f"{self._remote_name}:{clean}"]
        if max_bytes is not None:
            check_int(max_bytes, low=1, high=100 * 1024 * 1024 * 1024)
            args.extend(["--count", str(max_bytes + 1)])
        data = self._invoke(*args, stat_only=True)
        if max_bytes is not None and len(data) > max_bytes:
            raise RemoteSnapshotIntegrityError(
                f"Remote object {clean} exceeds max_bytes={max_bytes}"
            )
        return data

    def stat_sha256_and_size(self, relpath: str) -> tuple[str, int]:
        raw = self.get_bytes(relpath)
        return format_sha256_digest(raw), len(raw)

    def list_files(self, prefix: str = "") -> tuple[str, ...]:
        target_spec = f"{self._remote_name}:"
        clean_prefix = ""
        if prefix:
            clean_prefix = _check_clean_relpath(prefix, field_name="prefix")
            target_spec = f"{self._remote_name}:{clean_prefix}"
        try:
            out = self._invoke(
                "lsjson", "--recursive", "--files-only", target_spec, stat_only=True
            )
        except SnapshotObjectNotFoundError:
            return ()
        try:
            items = json.loads(out.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise TransportUnavailableError("Malformed rclone file list JSON") from exc
        if not isinstance(items, list):
            raise TransportUnavailableError("Expected list from rclone lsjson")
        results: list[str] = []
        for entry in items:
            if not isinstance(entry, dict) or not isinstance(entry.get("Path"), str):
                raise TransportUnavailableError("Invalid entry in rclone lsjson")
            item_rel = entry["Path"].lstrip("/")
            full_rel = f"{clean_prefix}/{item_rel}" if clean_prefix else item_rel
            results.append(_check_clean_relpath(full_rel))
        results.sort()
        return tuple(results)


def assert_disjoint_targets(
    dev_transport: ResearchSnapshotTransport,
    holdout_transport: ResearchSnapshotTransport,
) -> None:
    """Enforce strict physical separation between dev_target and holdout_target."""
    require_instance(
        dev_transport,
        ResearchSnapshotTransport,
        ResearchSnapshotError,
        "dev_transport and holdout_transport must implement ResearchSnapshotTransport",
    )
    require_instance(
        holdout_transport,
        ResearchSnapshotTransport,
        ResearchSnapshotError,
        "dev_transport and holdout_transport must implement ResearchSnapshotTransport",
    )
    dev_id = dev_transport.target_identity()
    holdout_id = holdout_transport.target_identity()
    if dev_id == holdout_id:
        raise HoldoutContaminationError(
            f"dev_target and holdout_target must be physically distinct (both resolved to {dev_id!r})"
        )
    if isinstance(dev_transport, LocalDirectoryTransport) and isinstance(
        holdout_transport, LocalDirectoryTransport
    ):
        if dev_transport.root.is_relative_to(
            holdout_transport.root
        ) or holdout_transport.root.is_relative_to(dev_transport.root):
            raise HoldoutContaminationError(
                "Local dev_target and holdout_target directories cannot overlap or nest"
            )
    if isinstance(dev_transport, RcloneScopedDriveTransport) and isinstance(
        holdout_transport, RcloneScopedDriveTransport
    ):
        if dev_transport.root_folder_id == holdout_transport.root_folder_id:
            raise HoldoutContaminationError(
                "Drive dev_target and holdout_target cannot share the same root_folder_id"
            )


def has_pyarrow() -> bool:
    """Return True when pyarrow and pyarrow.parquet are importable in this runtime."""
    try:
        import_module("pyarrow")
        import_module("pyarrow.parquet")
    except ModuleNotFoundError:
        return False
    return True


def _normalize_cell_value(value: Any, col: ColumnSpec) -> Any:
    if value is None:
        if not col.nullable:
            raise DatasetContractError(
                f"Non-nullable column {col.name!r} received None"
            )
        return None
    if isinstance(value, float):
        raise PrecisionViolationError(
            f"Floating-point value {value!r} is forbidden in column {col.name!r}"
        )

    ltype = col.logical_type
    if ltype == "string":
        if not isinstance(value, str):
            raise DatasetContractError(
                f"Column {col.name!r} expects str, got {type(value).__name__}"
            )
        return value
    if ltype == "date_iso":
        if (
            not isinstance(value, str)
            or len(value) != 10
            or date.fromisoformat(value).isoformat() != value
        ):
            raise DatasetContractError(
                f"Column {col.name!r} expects YYYY-MM-DD date string"
            )
        return value
    if ltype == "bool":
        if type(value) is not bool:
            raise DatasetContractError(f"Column {col.name!r} expects bool")
        return value
    if ltype in ("int64", "fixed_int64"):
        if type(value) is not int:
            raise PrecisionViolationError(f"Column {col.name!r} expects exact int64")
        if not -(2**63) <= value <= 2**63 - 1:
            raise DatasetContractError(
                f"Column {col.name!r} integer out of int64 bounds"
            )
        return value
    if ltype == "utc_ns":
        if type(value) is not int:
            raise DatasetContractError(
                f"Column {col.name!r} expects int UTC nanoseconds"
            )
        return unix_nanos(value)
    if ltype == "decimal128":
        assert col.precision is not None and col.scale is not None
        dec = parse_exact_decimal(
            value,
            field_name=col.name,
            allow_negative=True,
            allow_zero=True,
        )
        try:
            with localcontext(Context(prec=col.precision)) as ctx:
                ctx.traps[Inexact] = True
                quantized = dec.quantize(Decimal(1).scaleb(-col.scale))
        except ArithmeticError as exc:
            raise PrecisionViolationError(
                f"Column {col.name!r} exceeds precision={col.precision} or scale={col.scale}"
            ) from exc
        if quantized != dec:
            raise PrecisionViolationError(
                f"Column {col.name!r} value {dec} has fractional precision beyond scale={col.scale}"
            )
        sign, digits, exponent = quantized.as_tuple()
        _ = sign
        exp_int = int(exponent)
        total_digits = max(len(digits), -exp_int)
        if total_digits > col.precision:
            raise PrecisionViolationError(
                f"Column {col.name!r} value {dec} exceeds precision={col.precision}"
            )
        return quantized
    raise DatasetContractError(f"Unsupported column logical_type {ltype!r}")


def _encode_stdlib_columnar_block(
    normalized_rows: Sequence[Mapping[str, Any]],
    columns: Sequence[ColumnSpec],
) -> bytes:
    col_arrays: dict[str, list[Any]] = {col.name: [] for col in columns}
    for row in normalized_rows:
        for col in columns:
            cell = row[col.name]
            if col.logical_type == "decimal128" and cell is not None:
                col_arrays[col.name].append(format_exact_decimal(cell))
            else:
                col_arrays[col.name].append(cell)
    envelope_obj = {
        "schema": STDLIB_COLUMNAR_BLOCK_SCHEMA,
        "row_count": len(normalized_rows),
        "column_specs": [col.to_dict() for col in columns],
        "columns": col_arrays,
    }
    compressed = zlib.compress(encode(envelope_obj), level=9)
    return STDLIB_BLOCK_MAGIC + compressed


def _decode_stdlib_columnar_block(
    payload: bytes,
    columns: Sequence[ColumnSpec],
    *,
    select_columns: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    if not payload.startswith(STDLIB_BLOCK_MAGIC):
        raise RemoteSnapshotIntegrityError("Corrupt stdlib columnar block magic header")
    try:
        decompressed = zlib.decompress(payload[len(STDLIB_BLOCK_MAGIC) :])
        obj = decode(decompressed)
    except Exception as exc:
        raise RemoteSnapshotIntegrityError(
            "Failed to decompress or decode columnar block"
        ) from exc
    if (
        not isinstance(obj, dict)
        or obj.get("schema") != STDLIB_COLUMNAR_BLOCK_SCHEMA
        or type(obj.get("row_count")) is not int
        or not isinstance(obj.get("columns"), dict)
    ):
        raise RemoteSnapshotIntegrityError("Invalid stdlib columnar block structure")
    row_count: int = obj["row_count"]
    col_map = {col.name: col for col in columns}
    wanted = (
        tuple(col.name for col in columns)
        if select_columns is None
        else tuple(select_columns)
    )
    raw_cols: dict[str, Any] = obj["columns"]
    decoded_cols: dict[str, list[Any]] = {}
    for col_name in wanted:
        if col_name not in col_map or col_name not in raw_cols:
            raise RemoteSnapshotIntegrityError(
                f"Requested column {col_name!r} missing from columnar block"
            )
        arr = raw_cols[col_name]
        if not isinstance(arr, list) or len(arr) != row_count:
            raise RemoteSnapshotIntegrityError(
                f"Column {col_name!r} length mismatch in columnar block"
            )
        spec = col_map[col_name]
        if spec.logical_type == "decimal128":
            decoded_cols[col_name] = [
                None
                if item is None
                else parse_exact_decimal(
                    item, field_name=col_name, allow_negative=True, allow_zero=True
                )
                for item in arr
            ]
        else:
            decoded_cols[col_name] = [_normalize_cell_value(item, spec) for item in arr]

    rows_out: list[dict[str, Any]] = []
    for idx in range(row_count):
        rows_out.append({col_name: decoded_cols[col_name][idx] for col_name in wanted})
    return rows_out


def _encode_pyarrow_parquet(
    normalized_rows: Sequence[Mapping[str, Any]],
    columns: Sequence[ColumnSpec],
) -> bytes:
    pa: Any = import_module("pyarrow")
    pq: Any = import_module("pyarrow.parquet")

    fields: list[Any] = []
    arrays: list[Any] = []
    for col in columns:
        values = [row[col.name] for row in normalized_rows]
        if col.logical_type in ("string", "date_iso"):
            pa_type = pa.string()
        elif col.logical_type == "bool":
            pa_type = pa.bool_()
        elif col.logical_type in ("int64", "utc_ns", "fixed_int64"):
            pa_type = pa.int64()
        elif col.logical_type == "decimal128":
            pa_type = pa.decimal128(col.precision, col.scale)
        else:
            raise DatasetContractError(
                f"Unsupported Arrow mapping for {col.logical_type!r}"
            )
        fields.append(pa.field(col.name, pa_type, nullable=col.nullable))
        arrays.append(pa.array(values, type=pa_type))

    schema = pa.schema(fields)
    table = pa.Table.from_arrays(arrays, schema=schema)
    sink = pa.BufferOutputStream()
    pq.write_table(
        table,
        sink,
        compression="zstd",
        use_dictionary=True,
        write_statistics=True,
    )
    return bytes(sink.getvalue())


def _decode_pyarrow_parquet(
    payload: bytes,
    columns: Sequence[ColumnSpec],
    *,
    select_columns: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    if (
        len(payload) < 8
        or not payload.startswith(PARQUET_MAGIC)
        or not payload.endswith(PARQUET_MAGIC)
    ):
        raise RemoteSnapshotIntegrityError("Corrupt Parquet magic header or footer")
    try:
        pa: Any = import_module("pyarrow")
        pq: Any = import_module("pyarrow.parquet")
    except ModuleNotFoundError as exc:
        raise TransportUnavailableError(
            "pyarrow is required to read Parquet partitions in this environment"
        ) from exc

    col_map = {col.name: col for col in columns}
    wanted = (
        tuple(col.name for col in columns)
        if select_columns is None
        else tuple(select_columns)
    )
    for name in wanted:
        if name not in col_map:
            raise DatasetContractError(f"Unknown requested column {name!r}")

    try:
        # Finish all reads against the Python-owned bytes before returning to the CLI.
        with (
            pa.BufferReader(payload) as reader,
            pq.ParquetFile(reader, pre_buffer=False) as pf,
        ):
            schema_arrow = pf.schema_arrow
            for name in wanted:
                if name not in schema_arrow.names:
                    raise RemoteSnapshotIntegrityError(
                        f"Column {name!r} missing from Parquet file schema"
                    )
                arrow_field = schema_arrow.field(name)
                if pa.types.is_floating(arrow_field.type):
                    raise PrecisionViolationError(
                        f"Parquet column {name!r} uses forbidden floating type {arrow_field.type}"
                    )
            table = pf.read(columns=list(wanted), use_threads=False)
            row_count = table.num_rows
            pydict: dict[str, list[Any]] = table.to_pydict()
    except (
        DatasetContractError,
        RemoteSnapshotIntegrityError,
        TransportUnavailableError,
    ):
        raise
    except Exception as exc:
        raise RemoteSnapshotIntegrityError(
            "Failed to read or verify Parquet payload"
        ) from exc

    normalized_cols: dict[str, list[Any]] = {}
    for name in wanted:
        spec = col_map[name]
        normalized_cols[name] = [
            _normalize_cell_value(cell, spec) for cell in pydict[name]
        ]
    return [
        {name: normalized_cols[name][idx] for name in wanted}
        for idx in range(row_count)
    ]


def encode_columnar_partition(
    rows: Sequence[Mapping[str, Any]],
    columns: Sequence[ColumnSpec],
    *,
    prefer_parquet: bool = True,
) -> tuple[bytes, str, str, list[dict[str, Any]]]:
    """Validate exact types and encode rows into Zstd Parquet (or stdlib columnar block)."""
    if not rows:
        raise DatasetContractError("Cannot encode an empty partition")
    col_tuple = tuple(columns)
    if not col_tuple:
        raise DatasetContractError(
            "Partition encoding requires at least one ColumnSpec"
        )
    expected_keys = {col.name for col in col_tuple}

    normalized_rows: list[dict[str, Any]] = []
    for raw_row in rows:
        if not isinstance(raw_row, Mapping):
            raise DatasetContractError("Partition rows must be mappings")
        extra = set(raw_row.keys()) - expected_keys
        if extra:
            raise DatasetContractError(f"Unexpected row columns: {sorted(extra)}")
        clean_row: dict[str, Any] = {}
        for col in col_tuple:
            clean_row[col.name] = _normalize_cell_value(raw_row.get(col.name), col)
        normalized_rows.append(clean_row)

    if prefer_parquet and has_pyarrow():
        payload = _encode_pyarrow_parquet(normalized_rows, col_tuple)
        return payload, "parquet", "pyarrow_parquet_zstd", normalized_rows
    payload = _encode_stdlib_columnar_block(normalized_rows, col_tuple)
    return payload, "matrix_block", "stdlib_columnar_block", normalized_rows


def decode_columnar_partition(
    payload: bytes,
    columns: Sequence[ColumnSpec],
    *,
    partition_format: str,
    select_columns: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """Decode a verified partition payload, projecting only requested columns."""
    if partition_format not in PARTITION_FORMATS:
        raise DatasetContractError(f"Unsupported partition_format {partition_format!r}")
    if partition_format == "parquet":
        return _decode_pyarrow_parquet(payload, columns, select_columns=select_columns)
    if payload.startswith(STDLIB_BLOCK_MAGIC):
        return _decode_stdlib_columnar_block(
            payload, columns, select_columns=select_columns
        )
    if payload.startswith(PARQUET_MAGIC):
        return _decode_pyarrow_parquet(payload, columns, select_columns=select_columns)
    raise RemoteSnapshotIntegrityError("Unrecognized partition binary format")


def equity_bar_to_row(record: EquityBarRecord) -> dict[str, Any]:
    """Convert an EquityBarRecord to a canonical schema-aligned row dictionary."""
    require_instance(record, EquityBarRecord, DatasetContractError)
    return {
        "instrument_id": record.instrument_id,
        "listing_root": record.listing_root,
        "timezone": record.timezone,
        "calendar": record.calendar,
        "adjustment_basis": record.adjustment_basis,
        "corporate_action_revision": record.corporate_action_revision,
        "exchange_ts_ns": record.exchange_ts_ns,
        "first_available_ts_ns": record.first_available_ts_ns,
        "recorded_ts_ns": record.recorded_ts_ns,
        "gap_status": record.gap_status,
        "open_px": record.open_px,
        "high_px": record.high_px,
        "low_px": record.low_px,
        "close_px": record.close_px,
        "volume_qty": record.volume_qty,
        "amount_notional": record.amount_notional,
    }


def _require_types(
    value: object,
    allowed: tuple[type, ...],
    exc: type[Exception],
    message: str,
) -> None:
    if not isinstance(value, allowed):
        raise exc(message)


def option_record_to_row(
    record: OptionQuoteRecord
    | OptionTradeRecord
    | OptionOpenInterestRecord
    | OptionChainEntry,
) -> dict[str, Any]:
    """Convert any PIT option record to a canonical build_options_quotes_schema() row."""
    _require_types(
        record,
        (
            OptionQuoteRecord,
            OptionTradeRecord,
            OptionOpenInterestRecord,
            OptionChainEntry,
        ),
        DatasetContractError,
        f"Unsupported option record type {type(record).__name__}",
    )
    base: dict[str, Any] = {
        "evidence_schema": OPTION_EVIDENCE_SCHEMA,
        "record_type": "chain",
        **dict.fromkeys(QUOTE_EXTRA_FIELDS),
        "contract_id": record.contract_id,
        "listing_root": record.listing_root,
        "underlying_id": record.underlying_id,
        "expiry_date": record.expiry_date,
        "strike": record.strike,
        "right": record.right,
        "multiplier": record.multiplier,
        "exchange_ts_ns": record.exchange_ts_ns,
        "quote_ts_ns": None,
        "first_available_ts_ns": record.first_available_ts_ns,
        "recorded_ts_ns": record.recorded_ts_ns,
        "bid_px": None,
        "ask_px": None,
        "trade_px": None,
        "trade_qty": None,
        "open_interest": None,
    }
    if isinstance(record, OptionQuoteRecord):
        base["record_type"] = "quote"
        base.update({field: getattr(record, field) for field in QUOTE_EXTRA_FIELDS})
        base["quote_ts_ns"] = record.quote_ts_ns
        base["bid_px"] = record.bid_px
        base["ask_px"] = record.ask_px
        return base
    if isinstance(record, OptionTradeRecord):
        base["record_type"] = "trade"
        base["quote_ts_ns"] = record.quote_ts_ns
        base["trade_px"] = record.price
        base["trade_qty"] = record.size
        return base
    if isinstance(record, OptionOpenInterestRecord):
        base["record_type"] = "open_interest"
        base["quote_ts_ns"] = record.quote_ts_ns
        base["open_interest"] = record.open_interest
        return base
    return base


def option_quote_from_row(row: Mapping[str, Any]) -> OptionQuoteRecord:
    """Read v2 quotes. Missing v1 evidence is unknown and never executable."""
    fields = (
        "contract_id",
        "listing_root",
        "underlying_id",
        "expiry_date",
        "strike",
        "right",
        "multiplier",
        "bid_px",
        "ask_px",
        "exchange_ts_ns",
        "quote_ts_ns",
        "first_available_ts_ns",
        "recorded_ts_ns",
    )
    if "multiplier" not in row or any(
        row.get(name) is None for name in fields if name != "multiplier"
    ):
        raise DatasetContractError("incomplete option quote columns")
    attrs = {name: row[name] for name in fields}
    schema = row.get("evidence_schema")
    if schema is None:
        return OptionQuoteRecord(**attrs, bid_size=None, ask_size=None)
    if schema != OPTION_EVIDENCE_SCHEMA or row.get("record_type") not in (
        "quote",
        "trade_quote",
    ):
        raise DatasetContractError("unsupported option quote evidence")
    attrs.update({name: row.get(name) for name in QUOTE_EXTRA_FIELDS})
    if row["record_type"] == "trade_quote":
        attrs["quote_kind"] = "trade_quote"
    return OptionQuoteRecord(**attrs)


def macro_record_to_row(record: MacroEarningsRecord) -> dict[str, Any]:
    """Convert a non-quarantined MacroEarningsRecord to a build_macro_earnings_schema() row."""
    require_instance(record, MacroEarningsRecord, DatasetContractError)
    if record.quarantined:
        raise DatasetContractError(
            f"Quarantined macro/earnings record {record.event_id!r} cannot be published to research snapshot"
        )
    return {
        "event_id": record.event_id,
        "category": record.category,
        "series_id": record.series_id,
        "period": record.period,
        "instrument_id": record.instrument_id,
        "revision_seq": record.revision_seq,
        "numeric_value": record.value,
        "unit": record.unit,
        "release_ts_ns": record.release_ts_ns,
        "first_available_ts_ns": record.first_available_ts_ns,
        "recorded_ts_ns": record.recorded_ts_ns,
        "quarantined": record.quarantined,
    }


def build_factor_panel_columns(
    *, include_block_coords: bool = False
) -> tuple[ColumnSpec, ...]:
    """Return canonical exact-Decimal128 PIT column specs for factor_panel / matrix snapshots."""
    cols: list[ColumnSpec] = [
        ColumnSpec("factor_id", "string"),
        ColumnSpec("instrument_id", "string"),
        ColumnSpec("listing_root", "string"),
        ColumnSpec("exchange_ts_ns", "utc_ns"),
        ColumnSpec("first_available_ts_ns", "utc_ns"),
        ColumnSpec("recorded_ts_ns", "utc_ns"),
        ColumnSpec(
            "factor_value",
            "decimal128",
            nullable=True,
            semantic_role="value",
            precision=38,
            scale=10,
        ),
    ]
    if include_block_coords:
        cols.extend(
            [
                ColumnSpec("row_block", "int64"),
                ColumnSpec("col_block", "int64"),
            ]
        )
    return tuple(cols)


def _session_open_utc_ns(day_iso: str) -> int:
    """The v1 minute index is relative to the New York 09:30 open."""
    dt = datetime.combine(
        date.fromisoformat(day_iso), time(9, 30), tzinfo=ZoneInfo("America/New_York")
    )
    elapsed = dt.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return (elapsed.days * 86_400 + elapsed.seconds) * 1_000_000_000


def minute_notional(close: Decimal, volume: Decimal) -> Decimal:
    """Reject loss at the research Decimal128 scale, even under hostile caller contexts."""
    with localcontext(Context(prec=76)) as context:
        context.traps[Inexact] = True
        try:
            return (close * volume).quantize(Decimal("0.0000000001"))
        except ArithmeticError as exc:
            raise DatasetContractError("inexact minute notional") from exc


def extract_minutes_ledger_bars(
    sqlite_path: Path,
    *,
    timezone: str = "America/New_York",
    calendar: str = "XNYS",
    adjustment_basis: str | None = None,
    corporate_action_revision: str = "unverified",
) -> list[EquityBarRecord]:
    """Inspect one supplier's local rows. Publication requires a verified partition plan."""
    if (
        calendar != "XNYS"
        or timezone != "America/New_York"
        or corporate_action_revision != "unverified"
    ):
        raise DatasetContractError(
            "minutes-v1 has no alternative calendar or corporate action evidence"
        )
    if adjustment_basis not in (None, "raw_unadjusted", "split_adjusted"):
        raise DatasetContractError(
            "minutes-v1 cannot establish point-in-time adjustments"
        )
    supplier = None
    if not sqlite_path.is_file() or sqlite_path.is_symlink():
        raise TransportUnavailableError(f"Invalid minutes ledger path: {sqlite_path}")
    records: list[EquityBarRecord] = []
    minute_ns = 60 * 1_000_000_000

    with closing(
        sqlite3.connect(
            f"{sqlite_path.resolve().as_uri()}?mode=ro", uri=True, timeout=5
        )
    ) as db:
        db.row_factory = sqlite3.Row
        handoff = db.execute("SELECT imported_ns FROM handoff WHERE id=1").fetchone()
        imported_ns = int(handoff["imported_ns"]) if handoff is not None else 0

        equity_only = "asset" in {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
        cursor = db.execute(
            """SELECT day, symbol, venue, source, state, cause, expected, actual, updated_ns, daily, bars
               FROM jobs
               WHERE (state='complete'
                      OR (source='ibkr' AND state='sparse' AND cause IN ('settled_sparse', 'no_trade_confirmed'))
                      OR state IN ('closed', 'unlisted'))"""
            + (" AND asset IN ('stock','etf')" if equity_only else "")
            + " ORDER BY day, symbol, venue"
        )
        for row in cursor:
            source = row["source"]
            basis = {"ibkr": "split_adjusted", "databento": "raw_unadjusted"}.get(
                source
            )
            if basis is None or adjustment_basis not in (None, basis):
                raise DatasetContractError("source or price basis mismatch")
            if supplier is not None and supplier != source:
                raise DatasetContractError(
                    "use a segmented minute plan across suppliers"
                )
            supplier = source
            day_str = str(row["day"])
            symbol = str(row["symbol"]).upper()
            venue = str(row["venue"]).upper()
            instrument_id = f"{symbol}.{venue}" if venue else symbol
            open_ns = _session_open_utc_ns(day_str)
            updated_ns = int(row["updated_ns"])
            avail_base_ns = max(updated_ns, imported_ns)
            state = str(row["state"])

            if state in ("closed", "unlisted"):
                gap_code = "market_closed" if state == "closed" else "unlisted"
                ts_ns = open_ns + int(row["expected"] or 390) * minute_ns
                avail_ns = max(avail_base_ns, ts_ns)
                records.append(
                    EquityBarRecord(
                        instrument_id=instrument_id,
                        listing_root=symbol,
                        frequency="1m",
                        timezone=timezone,
                        calendar=calendar,
                        adjustment_basis=basis,
                        corporate_action_revision=corporate_action_revision,
                        exchange_ts_ns=ts_ns,
                        first_available_ts_ns=avail_ns,
                        recorded_ts_ns=avail_ns,
                        gap_status=gap_code,
                    )
                )
                continue

            raw_bars = row["bars"]
            if raw_bars is None:
                raise DatasetContractError(
                    "restore released minute data before projection"
                )
            if isinstance(raw_bars, (bytes, bytearray)) and bytes(raw_bars).startswith(
                b"Z1"
            ):
                pa: Any = import_module("pyarrow")
                size = int.from_bytes(raw_bars[2:6], "big")
                text = bytes(
                    pa.decompress(raw_bars[6:], decompressed_size=size, codec="zstd")
                ).decode("ascii")
                bars_by_min: dict[int, dict[str, str]] = {}
                for line in text.splitlines():
                    m_str, o_s, h_s, l_s, c_s, v_s = line.split(",")
                    bars_by_min[int(m_str)] = {
                        "open": o_s,
                        "high": h_s,
                        "low": l_s,
                        "close": c_s,
                        "volume": v_s,
                    }
            else:
                decoded_raw = (
                    raw_bars.decode("utf-8")
                    if isinstance(raw_bars, (bytes, bytearray))
                    else str(raw_bars)
                )
                loaded = json.loads(decoded_raw)
                bars_by_min = {int(k): dict(v) for k, v in loaded.items()}

            expected = int(row["expected"])
            presence: str | None = None
            if state == "sparse":
                daily_raw = row["daily"]
                daily_obj = json.loads(
                    daily_raw.decode("utf-8")
                    if isinstance(daily_raw, (bytes, bytearray))
                    else str(daily_raw)
                )
                presence = str(daily_obj["presence"])
                if (
                    daily_obj.get("schema") != "settled-sparse.v1"
                    or daily_obj.get("expected") != expected
                    or daily_obj.get("observed") != row["actual"]
                    or daily_obj.get("confirmations", 0) < 2
                    or len(presence) != expected
                    or set(presence) - {"b", "n"}
                    or presence.count("b") != row["actual"]
                ):
                    raise DatasetContractError("invalid settled sparse evidence")
            if (
                set(bars_by_min)
                != {
                    571 + i
                    for i in range(expected)
                    if presence is None or presence[i] == "b"
                }
                or len(bars_by_min) != row["actual"]
            ):
                raise DatasetContractError("minute presence differs from the ledger")

            for idx in range(expected):
                minute_key = 571 + idx
                ts_ns = open_ns + (idx + 1) * minute_ns
                avail_ns = max(avail_base_ns, ts_ns)
                rec_ns = max(updated_ns, ts_ns)
                if presence is not None and presence[idx] == "n":
                    records.append(
                        EquityBarRecord(
                            instrument_id=instrument_id,
                            listing_root=symbol,
                            frequency="1m",
                            timezone=timezone,
                            calendar=calendar,
                            adjustment_basis=basis,
                            corporate_action_revision=corporate_action_revision,
                            exchange_ts_ns=ts_ns,
                            first_available_ts_ns=avail_ns,
                            recorded_ts_ns=rec_ns,
                            gap_status="settled_sparse",
                        )
                    )
                else:
                    bar_vals = bars_by_min[minute_key]
                    close_dec = parse_exact_decimal(
                        bar_vals["close"], field_name="close_px", allow_zero=False
                    )
                    vol_dec = parse_exact_decimal(
                        bar_vals["volume"], field_name="volume_qty", allow_zero=True
                    )
                    notional = minute_notional(close_dec, vol_dec)
                    records.append(
                        EquityBarRecord(
                            instrument_id=instrument_id,
                            listing_root=symbol,
                            frequency="1m",
                            timezone=timezone,
                            calendar=calendar,
                            adjustment_basis=basis,
                            corporate_action_revision=corporate_action_revision,
                            exchange_ts_ns=ts_ns,
                            first_available_ts_ns=avail_ns,
                            recorded_ts_ns=rec_ns,
                            gap_status="bar",
                            open_px=bar_vals["open"],
                            high_px=bar_vals["high"],
                            low_px=bar_vals["low"],
                            close_px=close_dec,
                            volume_qty=vol_dec,
                            amount_notional=notional,
                        )
                    )
    return records


def _parse_contract_metadata(
    contract: str,
    symbol: str,
    payload: Mapping[str, Any] | None = None,
) -> tuple[str, str, Decimal, str]:
    identity = OptionContract.parse(contract, symbol)
    if payload is not None:
        identity.verify_payload(payload, require_identity=":" in contract)
    return (identity.root, str(identity.expiry), identity.strike, identity.right)


def extract_options_ledger_rows(
    sqlite_path: Path,
    *,
    multiplier: Decimal | None = None,
    catalog: Path | None = None,
    multipliers: Mapping[str, int] | None = None,
    audit: list[dict] | None = None,
) -> list[dict[str, Any]]:
    """Bridge sealed option prints & paired quotes from options-v1.sqlite / tape-v1.sqlite."""
    if not sqlite_path.is_file() or sqlite_path.is_symlink():
        raise TransportUnavailableError(f"Invalid options ledger path: {sqlite_path}")
    from .option_terms import OptionTerms

    if catalog is not None and (multipliers is not None or multiplier is not None):
        raise DatasetContractError("conflicting terms sources")
    terms = OptionTerms(catalog)
    # Explicit v1 root-map replay is isolated from managed publication.
    standard = Decimal(100) if multipliers else None
    if multiplier is not None:
        standard = parse_exact_decimal(
            multiplier, field_name="multiplier", allow_zero=False
        )
    approved = {}
    for key, value in (multipliers or {}).items():
        if type(value) is not int or not 1 <= value <= 1_000_000:
            raise DatasetContractError("invalid contract multiplier")
        approved[key] = Decimal(value)
    rows: list[dict[str, Any]] = []

    with closing(
        sqlite3.connect(
            f"{sqlite_path.resolve().as_uri()}?mode=ro", uri=True, timeout=5
        )
    ) as db:
        db.row_factory = sqlite3.Row
        # Legacy ledgers did not record seal status or per-minute revisions.
        tables = {
            r["name"]
            for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        seal = (
            "t.sealed"
            if any(
                r["name"] == "sealed"
                for r in db.execute("PRAGMA table_info(tape_days)")
            )
            else "NULL"
        )
        print_fields = {r["name"] for r in db.execute("PRAGMA table_info(prints)")}
        exchange = "p.exchange" if "exchange" in print_fields else "NULL"
        condition = "p.condition" if "condition" in print_fields else "NULL"
        cursor = db.execute(
            f"""SELECT p.day, p.symbol, p.contract, p.ms, p.seq, p.received_ns, p.payload,
                      {seal} AS sealed, {exchange} AS venue, {condition} AS condition,
                      EXISTS(SELECT 1 FROM print_conflicts c WHERE c.day=p.day AND c.symbol=p.symbol) AS conflicted
               FROM prints p JOIN tape_days t ON t.day=p.day
               WHERE t.active=0
               ORDER BY p.day, p.ms, p.contract, p.seq, venue, condition"""
        )
        for row in cursor:
            day_str = str(row["day"])
            symbol = str(row["symbol"]).upper()
            contract = str(row["contract"])
            try:
                exchange_ts_ns = tape_time_ns(day_str, row["ms"])
                info = json.loads(row["payload"], parse_float=Decimal)
                if not isinstance(info, dict):
                    raise DatasetContractError("invalid option payload")
                root, expiry_iso, strike_dec, right = _parse_contract_metadata(
                    contract, symbol, info
                )
                if expiry_iso < day_str:
                    if audit is None:
                        raise DatasetContractError("expired contract")
                    audit.append(
                        dict(
                            day=day_str,
                            contract=contract,
                            seq=row["seq"],
                            ms=row["ms"],
                            reason="expired_contract",
                        )
                    )
                    continue
            except (ValueError, TypeError, DatasetContractError) as exc:
                raise DatasetContractError(
                    f"invalid tape identity at {day_str} ms={row['ms']} seq={row['seq']}"
                ) from exc
            received_ns = max(int(row["received_ns"]), exchange_ts_ns)
            for payload_key, sql_key in (
                ("ms_of_day", "ms"),
                ("sequence", "seq"),
                ("condition", "condition"),
                ("exchange", "venue"),
            ):
                if (
                    payload_key in info
                    and row[sql_key] is not None
                    and (
                        type(info[payload_key]) is not int
                        or info[payload_key] != row[sql_key]
                    )
                ):
                    raise DatasetContractError(
                        f"tape {payload_key} disagrees with ledger"
                    )
            condition_code = info.get("condition", row["condition"])
            correction = condition_code in (40, 41, 42, 43, 44, 117)
            price = parse_exact_decimal(
                info["price"], field_name="trade_px", allow_zero=True
            )
            qty = parse_exact_decimal(
                str(info["size"]), field_name="trade_qty", allow_zero=True
            )
            evidence = dict(
                day=day_str, contract=contract, seq=row["seq"], ms=row["ms"]
            )
            if not correction and (not price or not qty):
                if audit is None:
                    raise DatasetContractError("empty ordinary option trade")
                audit.append(dict(**evidence, reason="empty_trade"))
                continue
            term = terms.at(
                f"{root}:{expiry_iso}:{int(strike_dec * 1000)}:{right}", exchange_ts_ns
            )
            if catalog is not None or (not multipliers and multiplier is None):
                mult_dec = Decimal(term.multiplier) if term.multiplier else None
            else:
                mult_dec = approved.get(
                    root, None if any(c.isdigit() for c in root) else standard
                )
            if audit is not None:
                if mult_dec is None:
                    audit.append(dict(**evidence, reason="unknown_multiplier"))
                if correction:
                    audit.append(dict(**evidence, reason="correction"))
            revision = None
            if "tape_minutes" in tables:
                event = db.execute(
                    "SELECT revision FROM tape_minutes WHERE day=? AND root=? AND minute=?",
                    (day_str, root, row["ms"] // 60_000),
                ).fetchone()
                if event is not None:
                    revision = event[0]
            quote = info.get("quote")
            quote_ts_ns: int | None = None
            bid_px: Decimal | None = None
            ask_px: Decimal | None = None
            if isinstance(quote, Mapping):
                if quote.get("ms_of_day") is not None:
                    quote_ts_ns = tape_time_ns(day_str, quote["ms_of_day"])
                if quote.get("bid") is not None:
                    bid_px = parse_exact_decimal(
                        quote["bid"], field_name="bid_px", allow_zero=True
                    )
                if quote.get("ask") is not None:
                    ask_px = parse_exact_decimal(
                        quote["ask"], field_name="ask_px", allow_zero=True
                    )

            book = quote if isinstance(quote, Mapping) else {}
            if quote_ts_ns is not None and quote_ts_ns > exchange_ts_ns:
                raise DatasetContractError("future paired quote")
            for side in ("bid_size", "ask_size"):
                if book.get(side) is not None and (
                    type(book[side]) is not int or book[side] < 0
                ):
                    raise DatasetContractError("invalid tape quantity")
            rows.append(
                {
                    "evidence_schema": OPTION_EVIDENCE_SCHEMA,
                    "record_type": "trade_quote" if book else "trade",
                    "quote_kind": "trade_quote" if book else None,
                    "bid_size": None
                    if book.get("bid_size") is None
                    else Decimal(book["bid_size"]),
                    "ask_size": None
                    if book.get("ask_size") is None
                    else Decimal(book["ask_size"]),
                    **{
                        key: book.get(key)
                        for key in (
                            "bid_exchange",
                            "ask_exchange",
                            "bid_condition",
                            "ask_condition",
                            "quote_order",
                        )
                    },
                    "stream_start_ns": info.get("stream_start_ns"),
                    "source_sequence": None,
                    "sequence_domain": None,
                    "trade_order": info.get("trade_order"),
                    "trade_sequence": row["seq"],
                    "trade_condition": condition_code,
                    "trade_exchange": info.get("exchange", row["venue"]),
                    "sealed": None if row["sealed"] is None else row["sealed"] == 1,
                    "conflict": bool(row["conflicted"]),
                    "correction": None if condition_code is None else correction,
                    "revision": revision,
                    "contract_id": contract,
                    "listing_root": root,
                    "underlying_id": symbol,
                    "expiry_date": expiry_iso,
                    "strike": strike_dec,
                    "right": right,
                    "multiplier": mult_dec,
                    "exchange_ts_ns": exchange_ts_ns,
                    "quote_ts_ns": quote_ts_ns,
                    "first_available_ts_ns": received_ns,
                    "recorded_ts_ns": received_ns,
                    "bid_px": bid_px,
                    "ask_px": ask_px,
                    "trade_px": price,
                    "trade_qty": qty,
                    "open_interest": (
                        None
                        if info.get("open_interest") is None
                        else parse_exact_decimal(
                            str(info["open_interest"]),
                            field_name="open_interest",
                            allow_zero=True,
                        )
                    ),
                }
            )
    return rows


def extract_macro_archive_records(
    events: Iterable[Mapping[str, Any] | MacroEarningsRecord],
    *,
    audit: list[dict] | None = None,
) -> list[MacroEarningsRecord]:
    """Normalize committed archive history or explicit dataset rows, excluding quarantine."""
    from .macro_dataset import project_archive

    archived: list[Mapping[str, Any]] = []
    out: list[MacroEarningsRecord] = []
    for item in events:
        if isinstance(item, MacroEarningsRecord):
            if not item.quarantined:
                out.append(item)
            continue
        if not isinstance(item, Mapping):
            raise DatasetContractError(
                "Macro event item must be a Mapping or MacroEarningsRecord"
            )
        if bool(item.get("quarantined", False)):
            continue
        if item.get("schema") == "macro.v1":
            archived.append(item)
            continue
        if "revision_seq" not in item:
            raise DatasetContractError("Explicit macro revision sequence required")
        raw_val = item.get("numeric_value", item.get("value"))
        dec_val = (
            None
            if raw_val is None
            else parse_exact_decimal(
                raw_val,
                field_name="numeric_value",
                allow_negative=True,
                allow_zero=True,
            )
        )
        release_ns = int(item["release_ts_ns"])
        first_avail_ns = int(item.get("first_available_ts_ns", release_ns))
        recorded_ns = int(item.get("recorded_ts_ns", first_avail_ns))
        rec = MacroEarningsRecord(
            event_id=str(item["event_id"]),
            category=str(item.get("category", "macro")),
            series_id=str(item["series_id"]),
            period=str(item["period"]),
            instrument_id=(
                None
                if item.get("instrument_id") is None
                else str(item["instrument_id"])
            ),
            revision_seq=int(item["revision_seq"]),
            value=dec_val,
            unit=str(item.get("unit", "index")),
            release_ts_ns=release_ns,
            first_available_ts_ns=first_avail_ns,
            recorded_ts_ns=recorded_ns,
            quarantined=False,
        )
        out.append(rec)
    if archived:
        if out:
            raise DatasetContractError(
                "Project raw archive and dataset rows separately"
            )
        return project_archive(archived, audit=audit)
    return out


@dataclass(frozen=True)
class PartitionIndexDetail:
    """Per-partition pruning & audit metadata embedded in research-dataset-manifest.v1.json."""

    partition_id: str
    symbols: tuple[str, ...]
    listing_roots: tuple[str, ...]
    min_first_available_ts_ns: int
    max_first_available_ts_ns: int
    gap_status_counts: dict[str, int]
    block_coords: tuple[int, int] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition_id": self.partition_id,
            "symbols": list(self.symbols),
            "listing_roots": list(self.listing_roots),
            "min_first_available_ts_ns": self.min_first_available_ts_ns,
            "max_first_available_ts_ns": self.max_first_available_ts_ns,
            "gap_status_counts": dict(sorted(self.gap_status_counts.items())),
            "block_coords": list(self.block_coords)
            if self.block_coords is not None
            else None,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "PartitionIndexDetail":
        require_instance(
            raw,
            Mapping,
            RemoteSnapshotIntegrityError,
            "PartitionIndexDetail must be a mapping",
        )
        coords_raw = raw.get("block_coords")
        coords: tuple[int, int] | None = None
        if coords_raw is not None:
            if (
                not isinstance(coords_raw, list)
                or len(coords_raw) != 2
                or type(coords_raw[0]) is not int
                or type(coords_raw[1]) is not int
            ):
                raise RemoteSnapshotIntegrityError(
                    "Invalid block_coords in partition detail"
                )
            coords = (coords_raw[0], coords_raw[1])
        gap_raw = raw.get("gap_status_counts", {})
        if not isinstance(gap_raw, Mapping):
            raise RemoteSnapshotIntegrityError("Invalid gap_status_counts")
        return cls(
            partition_id=str(raw["partition_id"]),
            symbols=tuple(str(s) for s in raw.get("symbols", ())),
            listing_roots=tuple(str(r) for r in raw.get("listing_roots", ())),
            min_first_available_ts_ns=unix_nanos(raw["min_first_available_ts_ns"]),
            max_first_available_ts_ns=unix_nanos(raw["max_first_available_ts_ns"]),
            gap_status_counts={str(k): int(v) for k, v in gap_raw.items()},
            block_coords=coords,
        )


@dataclass(frozen=True)
class PublishedSnapshotManifest:
    """Immutable research-dataset-manifest.v1.json stored in dev_target or holdout_target."""

    envelope: Envelope
    columns: tuple[ColumnSpec, ...]
    primary_key: tuple[str, ...]
    frequency: str | None
    dev_cutoff_ns: int
    holdout_boundary_ns: int
    encoding_backend: str
    partitions: tuple[PartitionDescriptor, ...]
    partition_details: Mapping[str, PartitionIndexDetail]
    gap_summary: Mapping[str, int]
    revision_seq: int
    previous_manifest_digest: str | None
    manifest_digest: str

    def to_payload_without_digest(self) -> dict[str, Any]:
        dataset_manifest_dict: dict[str, Any] | None = None
        if self.envelope.ref.kind in DATASET_KINDS:
            ds_schema = DatasetSchema(
                dataset_kind=self.envelope.ref.kind,
                table_name=f"{self.envelope.ref.kind}_{self.frequency or 'pit'}",
                columns=self.columns,
                primary_key=self.primary_key,
                frequency=self.frequency,
            )
            ds_manifest = DatasetPartitionManifest(
                envelope=self.envelope,
                dataset_schema=ds_schema,
                partitions=self.partitions,
                holdout_boundary_ns=self.holdout_boundary_ns,
            )
            dataset_manifest_dict = ds_manifest.to_dict()

        return {
            "manifest_schema": RESEARCH_SNAPSHOT_MANIFEST_SCHEMA,
            "envelope": self.envelope.to_dict(),
            "dataset_manifest": dataset_manifest_dict,
            "columns": [c.to_dict() for c in self.columns],
            "primary_key": list(self.primary_key),
            "frequency": self.frequency,
            "dev_cutoff_ns": self.dev_cutoff_ns,
            "holdout_boundary_ns": self.holdout_boundary_ns,
            "encoding_backend": self.encoding_backend,
            "partitions": [p.to_dict() for p in self.partitions],
            "partition_details": {
                pid: self.partition_details[pid].to_dict()
                for pid in sorted(self.partition_details)
            },
            "gap_summary": dict(sorted(self.gap_summary.items())),
            "license_flags": self.envelope.license.to_dict(),
            "revision_seq": self.revision_seq,
            "previous_manifest_digest": self.previous_manifest_digest,
        }

    def to_dict(self) -> dict[str, Any]:
        body = self.to_payload_without_digest()
        body["manifest_digest"] = self.manifest_digest
        return body

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def build(
        cls,
        *,
        envelope: Envelope,
        columns: Sequence[ColumnSpec],
        primary_key: Sequence[str],
        frequency: str | None,
        dev_cutoff_ns: int,
        holdout_boundary_ns: int,
        encoding_backend: str,
        partitions: Sequence[PartitionDescriptor],
        partition_details: Mapping[str, PartitionIndexDetail],
        gap_summary: Mapping[str, int],
        revision_seq: int,
        previous_manifest_digest: str | None,
    ) -> "PublishedSnapshotManifest":
        provisional = cls(
            envelope=envelope,
            columns=tuple(columns),
            primary_key=tuple(primary_key),
            frequency=frequency,
            dev_cutoff_ns=dev_cutoff_ns,
            holdout_boundary_ns=holdout_boundary_ns,
            encoding_backend=encoding_backend,
            partitions=tuple(partitions),
            partition_details=dict(partition_details),
            gap_summary=dict(gap_summary),
            revision_seq=revision_seq,
            previous_manifest_digest=previous_manifest_digest,
            manifest_digest="sha256:" + ("0" * 64),
        )
        computed = format_sha256_digest(encode(provisional.to_payload_without_digest()))
        return cls(
            envelope=envelope,
            columns=tuple(columns),
            primary_key=tuple(primary_key),
            frequency=frequency,
            dev_cutoff_ns=dev_cutoff_ns,
            holdout_boundary_ns=holdout_boundary_ns,
            encoding_backend=encoding_backend,
            partitions=tuple(partitions),
            partition_details=dict(partition_details),
            gap_summary=dict(gap_summary),
            revision_seq=revision_seq,
            previous_manifest_digest=previous_manifest_digest,
            manifest_digest=computed,
        )

    @classmethod
    def decode_and_verify(cls, data: bytes) -> "PublishedSnapshotManifest":
        try:
            raw = decode(data)
        except Exception as exc:
            raise RemoteSnapshotIntegrityError(
                "Malformed snapshot manifest JSON"
            ) from exc
        if (
            not isinstance(raw, dict)
            or raw.get("manifest_schema") != RESEARCH_SNAPSHOT_MANIFEST_SCHEMA
        ):
            raise RemoteSnapshotIntegrityError("Unexpected snapshot manifest schema")
        declared_digest = raw.get("manifest_digest")
        if not isinstance(declared_digest, str):
            raise RemoteSnapshotIntegrityError("Missing manifest_digest")
        check_prefixed_sha256(declared_digest, field_name="manifest_digest")

        envelope = Envelope.from_dict(raw["envelope"])
        columns = tuple(ColumnSpec.from_dict(c) for c in raw["columns"])
        partitions = tuple(PartitionDescriptor.from_dict(p) for p in raw["partitions"])
        if not partitions:
            raise RemoteSnapshotIntegrityError("Snapshot manifest has zero partitions")

        # Validate DatasetPartitionManifest invariants whenever kind is a core dataset kind.
        if envelope.ref.kind in DATASET_KINDS:
            if not isinstance(raw.get("dataset_manifest"), Mapping):
                raise RemoteSnapshotIntegrityError("Missing embedded dataset_manifest")
            ds_manifest = DatasetPartitionManifest.from_dict(raw["dataset_manifest"])
            if ds_manifest.envelope.ref != envelope.ref:
                raise RemoteSnapshotIntegrityError(
                    "Embedded dataset_manifest ObjectRef mismatch"
                )
        else:
            for part in partitions:
                if part.visibility_partition != envelope.visibility_partition:
                    raise HoldoutContaminationError(
                        "Visibility partition mismatch inside factor snapshot manifest"
                    )
                if (
                    envelope.visibility_partition == "dev"
                    and part.max_first_available_ts_ns > int(raw["dev_cutoff_ns"])
                ):
                    raise HoldoutContaminationError(
                        "Dev factor partition exceeds dev_cutoff_ns"
                    )

        details_raw = raw.get("partition_details", {})
        if not isinstance(details_raw, Mapping):
            raise RemoteSnapshotIntegrityError("Invalid partition_details mapping")
        details = {
            str(pid): PartitionIndexDetail.from_dict(d)
            for pid, d in details_raw.items()
        }
        if set(details.keys()) != {p.partition_id for p in partitions}:
            raise RemoteSnapshotIntegrityError(
                "partition_details keys do not match partitions list"
            )

        prev_digest = raw.get("previous_manifest_digest")
        if prev_digest is not None:
            check_prefixed_sha256(prev_digest, field_name="previous_manifest_digest")

        rev_seq = raw["revision_seq"]
        check_int(rev_seq, low=1, high=1_000_000_000)

        rebuilt = cls.build(
            envelope=envelope,
            columns=columns,
            primary_key=tuple(str(k) for k in raw["primary_key"]),
            frequency=raw.get("frequency"),
            dev_cutoff_ns=unix_nanos(raw["dev_cutoff_ns"]),
            holdout_boundary_ns=unix_nanos(raw["holdout_boundary_ns"]),
            encoding_backend=str(raw["encoding_backend"]),
            partitions=partitions,
            partition_details=details,
            gap_summary={str(k): int(v) for k, v in raw.get("gap_summary", {}).items()},
            revision_seq=int(rev_seq),
            previous_manifest_digest=prev_digest,
        )
        if rebuilt.manifest_digest != declared_digest:
            raise RemoteSnapshotIntegrityError(
                f"Snapshot manifest digest mismatch: declared {declared_digest}, computed {rebuilt.manifest_digest}"
            )
        return rebuilt


@dataclass(frozen=True)
class PublishWatermark:
    """Durable local watermark advancing strictly AFTER partition read-back and manifest commit."""

    kind: str
    object_id: str
    visibility_partition: str
    version: str
    object_digest: str
    manifest_digest: str
    dev_cutoff_ns: int
    max_first_available_ts_ns: int
    revision_seq: int
    partition_count: int
    row_count: int
    updated_at_ns: int


@dataclass(frozen=True)
class PublishSnapshotReport:
    """Result of an isolated dev + holdout Drive research snapshot publication."""

    dev_manifest: PublishedSnapshotManifest | None
    holdout_manifest: PublishedSnapshotManifest | None
    dev_watermark: PublishWatermark | None
    holdout_watermark: PublishWatermark | None
    dev_rows_published: int
    holdout_rows_published: int
    reused_existing_partitions: int


def _enforce_license_gate(
    *,
    object_kind: str,
    object_id: str,
    version: int | str,
    license_policy: LicensePolicy,
    visibility_partition: str,
    export_target: str,
    at_ns: int,
    review_state: str = "approved",
) -> None:
    if export_target not in EXPORT_TARGETS:
        raise DatasetContractError(f"export_target must be one of {EXPORT_TARGETS}")
    unix_nanos(at_ns)

    active = license_policy.is_active(at_ns) and review_state != "revoked"
    expired = (
        license_policy.expires_at_ns is not None
        and at_ns >= license_policy.expires_at_ns
    )
    required_flags: dict[str, bool] = {"derive_allowed": True}
    if export_target in ("research_node_cross_device", "hosted_colab"):
        required_flags["cross_device"] = True
    if export_target == "hosted_colab":
        required_flags["hosted_colab"] = True

    actual_flags = {
        "derive_allowed": license_policy.derive_allowed,
        "cross_device": license_policy.cross_device,
        "hosted_colab": license_policy.hosted_colab,
        "display_allowed": license_policy.display_allowed,
    }
    diagnostics: dict[str, Any] = {
        "error_code": "license_gate_blocked",
        "kind": object_kind,
        "id": object_id,
        "version": str(version),
        "visibility_partition": visibility_partition,
        "license_id": license_policy.license_id,
        "target": export_target,
        "at_ns": at_ns,
        "required_flags": required_flags,
        "actual_flags": actual_flags,
        "expired": expired,
        "revoked": license_policy.revoked or review_state == "revoked",
    }

    if export_target == "evaluator_holdout":
        if visibility_partition != "holdout":
            raise HoldoutContaminationError(
                "evaluator_holdout target only accepts holdout partitions"
            )
    else:
        if visibility_partition != "dev":
            raise HoldoutContaminationError(
                f"Holdout visibility_partition={visibility_partition!r} is forbidden on {export_target}"
            )

    if not active:
        raise SnapshotLicenseGateError(
            f"License {license_policy.license_id!r} for {object_kind}/{object_id} is expired or revoked",
            diagnostics=diagnostics,
        )
    for flag_name, expected_val in required_flags.items():
        if actual_flags.get(flag_name) != expected_val:
            raise SnapshotLicenseGateError(
                f"License {license_policy.license_id!r} blocks {export_target}: requires {flag_name}=True",
                diagnostics=diagnostics,
            )


def _manifest_relpath_for_ref(kind: str, object_id: str, version: int | str) -> str:
    safe_id = storage_object_id(object_id)
    return f"datasets/{kind}/{safe_id}/{version}/research-dataset-manifest.v1.json"


def _root_manifest_relpath() -> str:
    return "research-dataset-manifest.v1.json"


def _catalog_index_relpath() -> str:
    return "research-dataset-index.v1.json"


def _extract_event_ts_ns(row: Mapping[str, Any]) -> int:
    for field in ("exchange_ts_ns", "release_ts_ns", "first_available_ts_ns"):
        if field in row and row[field] is not None:
            return unix_nanos(row[field])
    raise DatasetContractError("Row is missing exchange_ts_ns / release_ts_ns")


def _extract_symbol_and_root(row: Mapping[str, Any]) -> tuple[str | None, str | None]:
    sym: str | None = None
    for key in ("instrument_id", "underlying_id", "series_id"):
        val = row.get(key)
        if isinstance(val, str) and val:
            sym = val.upper()
            break
    root: str | None = None
    val_root = row.get("listing_root")
    if isinstance(val_root, str) and val_root:
        root = val_root.upper()
    elif sym is not None:
        root = sym.split(".", 1)[0]
    return sym, root


class DriveResearchSnapshotPublisher:
    """Incremental Drive research snapshot publisher with physical dev/holdout isolation."""

    def __init__(
        self,
        *,
        dev_transport: ResearchSnapshotTransport,
        holdout_transport: ResearchSnapshotTransport,
        state_dir: Path,
        prefer_parquet: bool = True,
        max_rows_per_partition: int = 25_000,
        publisher_config: Mapping[str, Any] | None = None,
    ) -> None:
        ensure_sanitized_publisher_config(publisher_config)
        assert_disjoint_targets(dev_transport, holdout_transport)
        check_int(max_rows_per_partition, low=1, high=5_000_000)

        state_path = Path(state_dir)
        state_path.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._dev_transport = dev_transport
        self._holdout_transport = holdout_transport
        self._state_dir = state_path.resolve()
        self._db_path = self._state_dir / "publish_watermarks.sqlite3"
        self._prefer_parquet = bool(prefer_parquet)
        self._max_rows_per_partition = max_rows_per_partition
        self._init_watermark_db()

    def _init_watermark_db(self) -> None:
        with closing(sqlite3.connect(self._db_path, timeout=10)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                """CREATE TABLE IF NOT EXISTS publish_watermarks (
                    kind TEXT NOT NULL,
                    object_id TEXT NOT NULL,
                    visibility_partition TEXT NOT NULL,
                    version TEXT NOT NULL,
                    object_digest TEXT NOT NULL,
                    manifest_digest TEXT NOT NULL,
                    dev_cutoff_ns INTEGER NOT NULL,
                    max_first_available_ts_ns INTEGER NOT NULL,
                    revision_seq INTEGER NOT NULL,
                    partition_count INTEGER NOT NULL,
                    row_count INTEGER NOT NULL,
                    updated_at_ns INTEGER NOT NULL,
                    PRIMARY KEY (kind, object_id, visibility_partition)
                )"""
            )

            db.execute("""CREATE TABLE IF NOT EXISTS published_sessions (
                kind TEXT NOT NULL, object_id TEXT NOT NULL, manifest_digest TEXT NOT NULL,
                symbol TEXT NOT NULL, day TEXT NOT NULL,
                PRIMARY KEY(kind, object_id, symbol, day)) WITHOUT ROWID""")

    def get_watermark(
        self, kind: str, object_id: str, visibility_partition: str = "dev"
    ) -> PublishWatermark | None:
        with closing(sqlite3.connect(self._db_path, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            row = db.execute(
                """SELECT * FROM publish_watermarks
                   WHERE kind=? AND object_id=? AND visibility_partition=?""",
                (kind, object_id, visibility_partition),
            ).fetchone()
        if row is None:
            return None
        return PublishWatermark(
            kind=str(row["kind"]),
            object_id=str(row["object_id"]),
            visibility_partition=str(row["visibility_partition"]),
            version=str(row["version"]),
            object_digest=str(row["object_digest"]),
            manifest_digest=str(row["manifest_digest"]),
            dev_cutoff_ns=int(row["dev_cutoff_ns"]),
            max_first_available_ts_ns=int(row["max_first_available_ts_ns"]),
            revision_seq=int(row["revision_seq"]),
            partition_count=int(row["partition_count"]),
            row_count=int(row["row_count"]),
            updated_at_ns=int(row["updated_at_ns"]),
        )

    def _record_watermark(self, wm: PublishWatermark, sessions=()) -> None:
        with closing(sqlite3.connect(self._db_path, timeout=10)) as db, db:
            db.execute(
                """INSERT INTO publish_watermarks (
                    kind, object_id, visibility_partition, version,
                    object_digest, manifest_digest, dev_cutoff_ns,
                    max_first_available_ts_ns, revision_seq,
                    partition_count, row_count, updated_at_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, object_id, visibility_partition) DO UPDATE SET
                    version=excluded.version,
                    object_digest=excluded.object_digest,
                    manifest_digest=excluded.manifest_digest,
                    dev_cutoff_ns=excluded.dev_cutoff_ns,
                    max_first_available_ts_ns=excluded.max_first_available_ts_ns,
                    revision_seq=excluded.revision_seq,
                    partition_count=excluded.partition_count,
                    row_count=excluded.row_count,
                    updated_at_ns=excluded.updated_at_ns""",
                (
                    wm.kind,
                    wm.object_id,
                    wm.visibility_partition,
                    wm.version,
                    wm.object_digest,
                    wm.manifest_digest,
                    wm.dev_cutoff_ns,
                    wm.max_first_available_ts_ns,
                    wm.revision_seq,
                    wm.partition_count,
                    wm.row_count,
                    wm.updated_at_ns,
                ),
            )

            if wm.visibility_partition == "dev":
                db.execute(
                    "DELETE FROM published_sessions WHERE kind=? AND object_id=?",
                    (wm.kind, wm.object_id),
                )
                db.executemany(
                    "INSERT INTO published_sessions VALUES(?,?,?,?,?)",
                    (
                        (wm.kind, wm.object_id, wm.manifest_digest, sym, day)
                        for sym, day in sorted(sessions)
                    ),
                )

    def dev_bar_manifests(self):
        """Discover by authenticated lineage, independently of object-ID layout."""
        transport = self._dev_transport
        index = _catalog_index_relpath()
        if not transport.exists(index):
            return
        data = decode(transport.get_bytes(index, max_bytes=16 * 1024 * 1024))
        if (
            not isinstance(data, dict)
            or data.get("schema") != RESEARCH_SNAPSHOT_INDEX_SCHEMA
            or not isinstance(data.get("datasets"), dict)
        ):
            raise RemoteSnapshotIntegrityError("Invalid remote snapshot index")
        for entry in data["datasets"].values():
            if (
                not isinstance(entry, dict)
                or entry.get("visibility_partition") != "dev"
            ):
                continue
            ref = ObjectRef.from_dict(entry["ref"])
            if ref.kind != "dataset_bars" or not ref.id.startswith("feeds/"):
                continue
            path = _check_clean_relpath(entry["manifest_relpath"])
            manifest = PublishedSnapshotManifest.decode_and_verify(
                transport.get_bytes(path, max_bytes=32 * 1024 * 1024)
            )
            if (
                manifest.envelope.ref != ref
                or manifest.manifest_digest != entry["manifest_digest"]
                or manifest.envelope.visibility_partition != "dev"
            ):
                raise RemoteSnapshotIntegrityError("Mismatched dev bar manifest")
            yield manifest

    @property
    def development(self) -> ResearchSnapshotTransport:
        """The dedicated development endpoint. No access to evaluation data."""
        return self._dev_transport

    def check_exchange(self, *targets: ResearchSnapshotTransport) -> None:
        """Do not expose either publication root through a transfer channel."""
        for target in targets:
            assert_disjoint_targets(self._dev_transport, target)
            assert_disjoint_targets(self._holdout_transport, target)

    def verify_dev_input(self, ref: ObjectRef, now_ns: int, *, data_only: bool = False):
        """Read through the ordinary license, manifest and partition checks."""
        result = pull_research_partitions(
            self._dev_transport,
            ref,
            execution_venue="research_node_cross_device"
            if data_only
            else "hosted_colab",
            at_ns=now_ns,
        )
        if not result.rows:
            raise RemoteSnapshotIntegrityError("Pinned dev dataset is empty")
        return result.rows

    def publish_dataset(
        self,
        *,
        kind: str,
        object_id: str,
        version: int | str,
        source: str,
        license_policy: LicensePolicy,
        dev_cutoff_ns: int,
        rows: Sequence[
            Mapping[str, Any]
            | EquityBarRecord
            | OptionQuoteRecord
            | OptionTradeRecord
            | OptionOpenInterestRecord
            | OptionChainEntry
            | MacroEarningsRecord
        ],
        columns: Sequence[ColumnSpec] | None = None,
        primary_key: Sequence[str] | None = None,
        frequency: str | None = None,
        export_target: str = "hosted_colab",
        created_at_ns: int | None = None,
        quality_status: str = "verified",
        review_state: str = "approved",
        topics: Sequence[str] = (),
        dependencies: Sequence[ObjectRef] = (),
        fault_hook: Callable[[str, int], None] | None = None,
    ) -> PublishSnapshotReport:
        """Partition rows by first_available_ts_ns <= dev_cutoff_ns vs > dev_cutoff_ns and publish."""
        assert_disjoint_targets(self._dev_transport, self._holdout_transport)
        if kind not in SNAPSHOT_ALLOWED_KINDS or kind not in OBJECT_CATEGORY_BY_KIND:
            raise DatasetContractError(f"Unsupported snapshot object kind {kind!r}")
        check_object_id(object_id)
        check_pinned_version(version)
        require_instance(license_policy, LicensePolicy, DatasetContractError)
        unix_nanos(dev_cutoff_ns)
        now_ns = unix_nanos(time_ns() if created_at_ns is None else created_at_ns)
        if dev_cutoff_ns > now_ns:
            raise PitLookaheadError("dev_cutoff_ns cannot exceed created_at_ns")

        if (
            kind == "dataset_bars"
            and source.lower().startswith(("databento", "theta", "glbx"))
            and not object_id.startswith("feeds/")
        ):
            raise DatasetContractError(
                "non-IBKR bars require the isolated feeds/ object namespace"
            )
        # Resolve canonical schema if omitted.
        resolved_cols, resolved_pk, resolved_freq = self._resolve_schema_spec(
            kind=kind,
            columns=columns,
            primary_key=primary_key,
            frequency=frequency,
        )

        # Enforce LicensePolicy gate BEFORE converting or writing a single byte!
        _enforce_license_gate(
            object_kind=kind,
            object_id=object_id,
            version=version,
            license_policy=license_policy,
            visibility_partition="dev",
            export_target=export_target,
            at_ns=now_ns,
            review_state=review_state,
        )

        converted_rows = [self._coerce_input_row(r, kind) for r in rows]
        if not converted_rows:
            raise DatasetContractError("Cannot publish an empty dataset snapshot")

        dev_rows: list[dict[str, Any]] = []
        holdout_rows: list[dict[str, Any]] = []
        for raw_row in converted_rows:
            first_avail = unix_nanos(raw_row["first_available_ts_ns"])
            recorded_ns = unix_nanos(raw_row["recorded_ts_ns"])
            event_ns = _extract_event_ts_ns(raw_row)
            if first_avail < event_ns:
                raise DatasetContractError(
                    f"Row first_available_ts_ns {first_avail} precedes event timestamp {event_ns}"
                )
            if max(first_avail, recorded_ns, event_ns) > now_ns:
                raise PitLookaheadError(
                    "Snapshot row timestamp exceeds publication created_at_ns"
                )
            if first_avail <= dev_cutoff_ns:
                # Guarantee zero future event timestamps leak into dev either.
                if event_ns > dev_cutoff_ns:
                    raise HoldoutContaminationError(
                        "Event timestamp exceeds dev_cutoff_ns despite earlier first_available_ts_ns"
                    )
                dev_rows.append(dict(raw_row))
            else:
                holdout_rows.append(dict(raw_row))

        reused_total = 0
        dev_manifest: PublishedSnapshotManifest | None = None
        dev_wm: PublishWatermark | None = None
        if dev_rows:
            dev_manifest, dev_wm, reused_dev = self._publish_single_partition_side(
                transport=self._dev_transport,
                visibility_partition="dev",
                export_target=export_target,
                kind=kind,
                object_id=object_id,
                version=version,
                source=source,
                license_policy=license_policy,
                dev_cutoff_ns=dev_cutoff_ns,
                as_of_ns=dev_cutoff_ns,
                created_at_ns=now_ns,
                rows=dev_rows,
                columns=resolved_cols,
                primary_key=resolved_pk,
                frequency=resolved_freq,
                quality_status=quality_status,
                review_state=review_state,
                topics=topics,
                dependencies=dependencies,
                fault_hook=fault_hook,
            )
            reused_total += reused_dev

        holdout_manifest: PublishedSnapshotManifest | None = None
        holdout_wm: PublishWatermark | None = None
        if holdout_rows:
            _enforce_license_gate(
                object_kind=kind,
                object_id=object_id,
                version=version,
                license_policy=license_policy,
                visibility_partition="holdout",
                export_target="evaluator_holdout",
                at_ns=now_ns,
                review_state=review_state,
            )
            max_holdout_as_of = max(
                max(
                    unix_nanos(r["first_available_ts_ns"]),
                    unix_nanos(r["recorded_ts_ns"]),
                    _extract_event_ts_ns(r),
                )
                for r in holdout_rows
            )
            holdout_id = (
                f"{object_id}_holdout"
                if not object_id.endswith("_holdout")
                else object_id
            )
            holdout_manifest, holdout_wm, reused_hold = (
                self._publish_single_partition_side(
                    transport=self._holdout_transport,
                    visibility_partition="holdout",
                    export_target="evaluator_holdout",
                    kind=kind,
                    object_id=holdout_id,
                    version=version,
                    source=source,
                    license_policy=license_policy,
                    dev_cutoff_ns=dev_cutoff_ns,
                    as_of_ns=max_holdout_as_of,
                    created_at_ns=now_ns,
                    rows=holdout_rows,
                    columns=resolved_cols,
                    primary_key=resolved_pk,
                    frequency=resolved_freq,
                    quality_status=quality_status,
                    review_state=review_state,
                    topics=topics,
                    dependencies=dependencies,
                    fault_hook=fault_hook,
                )
            )
            reused_total += reused_hold

        return PublishSnapshotReport(
            dev_manifest=dev_manifest,
            holdout_manifest=holdout_manifest,
            dev_watermark=dev_wm,
            holdout_watermark=holdout_wm,
            dev_rows_published=len(dev_rows),
            holdout_rows_published=len(holdout_rows),
            reused_existing_partitions=reused_total,
        )

    @staticmethod
    def _resolve_schema_spec(
        *,
        kind: str,
        columns: Sequence[ColumnSpec] | None,
        primary_key: Sequence[str] | None,
        frequency: str | None,
    ) -> tuple[tuple[ColumnSpec, ...], tuple[str, ...], str | None]:
        if columns is not None:
            col_tuple = tuple(columns)
            pk_tuple = (
                tuple(primary_key)
                if primary_key is not None
                else (col_tuple[0].name, "first_available_ts_ns")
            )
            resolved_freq = frequency or ("1d" if kind == "dataset_bars" else None)
            return col_tuple, pk_tuple, resolved_freq
        if kind == "dataset_bars":
            freq = frequency or "1d"
            ds = build_equity_bars_schema(freq)
            return ds.columns, ds.primary_key, ds.frequency
        if kind == "dataset_options":
            ds = build_options_quotes_schema()
            return ds.columns, ds.primary_key, ds.frequency
        if kind == "dataset_macro":
            ds = build_macro_earnings_schema()
            return ds.columns, ds.primary_key, ds.frequency
        cols = build_factor_panel_columns(
            include_block_coords=(kind == "factor_corr_matrix")
        )
        return (
            cols,
            ("factor_id", "instrument_id", "exchange_ts_ns"),
            frequency or "1d",
        )

    @staticmethod
    def _coerce_input_row(row: Any, kind: str) -> dict[str, Any]:
        if isinstance(row, EquityBarRecord):
            return equity_bar_to_row(row)
        if isinstance(
            row,
            (
                OptionQuoteRecord,
                OptionTradeRecord,
                OptionOpenInterestRecord,
                OptionChainEntry,
            ),
        ):
            return option_record_to_row(row)
        if isinstance(row, MacroEarningsRecord):
            return macro_record_to_row(row)
        if isinstance(row, Mapping):
            if kind == "dataset_macro" and bool(row.get("quarantined", False)):
                raise DatasetContractError(
                    "Quarantined macro row cannot enter published research snapshot"
                )
            return dict(row)
        raise DatasetContractError(f"Unsupported input row type {type(row).__name__}")

    def _chunk_rows_deterministically(
        self,
        rows: list[dict[str, Any]],
        primary_key: tuple[str, ...],
    ) -> list[tuple[tuple[int, int] | None, list[dict[str, Any]]]]:
        def sort_key(r: dict[str, Any]) -> tuple[Any, ...]:
            return (
                _extract_event_ts_ns(r),
                int(r["first_available_ts_ns"]),
                *(str(r.get(pk, "")) for pk in primary_key),
                tuple((name, str(r[name])) for name in sorted(r))
                if "contract_id" in r
                else (),
            )

        sorted_rows = sorted(rows, key=sort_key)
        if all("row_block" in r and "col_block" in r for r in sorted_rows):
            by_block: dict[tuple[int, int], list[dict[str, Any]]] = {}
            for r in sorted_rows:
                coord = (int(r["row_block"]), int(r["col_block"]))
                by_block.setdefault(coord, []).append(r)
            chunks: list[tuple[tuple[int, int] | None, list[dict[str, Any]]]] = []
            for coord in sorted(by_block):
                block_rows = by_block[coord]
                for idx in range(0, len(block_rows), self._max_rows_per_partition):
                    chunks.append(
                        (coord, block_rows[idx : idx + self._max_rows_per_partition])
                    )
            return chunks

        return [
            (None, sorted_rows[idx : idx + self._max_rows_per_partition])
            for idx in range(0, len(sorted_rows), self._max_rows_per_partition)
        ]

    def _publish_single_partition_side(
        self,
        *,
        transport: ResearchSnapshotTransport,
        visibility_partition: str,
        export_target: str,
        kind: str,
        object_id: str,
        version: int | str,
        source: str,
        license_policy: LicensePolicy,
        dev_cutoff_ns: int,
        as_of_ns: int,
        created_at_ns: int,
        rows: list[dict[str, Any]],
        columns: tuple[ColumnSpec, ...],
        primary_key: tuple[str, ...],
        frequency: str | None,
        quality_status: str,
        review_state: str,
        topics: Sequence[str],
        dependencies: Sequence[ObjectRef],
        fault_hook: Callable[[str, int], None] | None,
    ) -> tuple[PublishedSnapshotManifest, PublishWatermark, int]:
        if visibility_partition not in VISIBILITY_PARTITIONS:
            raise DatasetContractError("Invalid visibility_partition")
        if (
            visibility_partition == "dev"
            and transport.target_identity() == self._holdout_transport.target_identity()
        ):
            raise HoldoutContaminationError(
                "Dev publication routed to holdout transport"
            )
        if (
            visibility_partition == "holdout"
            and transport.target_identity() == self._dev_transport.target_identity()
        ):
            raise HoldoutContaminationError(
                "Holdout publication routed to dev transport"
            )

        holdout_boundary_ns = dev_cutoff_ns + 1
        safe_id = storage_object_id(object_id)
        chunks = self._chunk_rows_deterministically(rows, primary_key)

        published_sessions: set[tuple[str, str]] = set()
        staged_blobs: list[tuple[PartitionDescriptor, PartitionIndexDetail, bytes]] = []
        aggregate_gaps: dict[str, int] = {}
        all_instruments: set[str] = set()
        global_start_ns: int | None = None
        global_end_ns: int | None = None
        encoding_backend = "stdlib_columnar_block"

        for part_idx, (block_coords, chunk_rows) in enumerate(chunks):
            payload, part_format, backend_name, norm_rows = encode_columnar_partition(
                chunk_rows,
                columns,
                prefer_parquet=self._prefer_parquet,
            )
            encoding_backend = backend_name
            part_sha = format_sha256_digest(payload)
            short_hash = part_sha[7:23]
            ext = "parquet" if part_format == "parquet" else "block.bin"
            part_id = (
                f"p-{part_idx:04d}-b{block_coords[0]}_{block_coords[1]}-{short_hash}"
                if block_coords is not None
                else f"p-{part_idx:04d}-{short_hash}"
            )
            relpath = (
                f"partitions/{kind}/{safe_id}/{visibility_partition}/{part_id}.{ext}"
            )

            event_times = [_extract_event_ts_ns(r) for r in norm_rows]
            avail_times = [int(r["first_available_ts_ns"]) for r in norm_rows]
            start_ts = min(event_times)
            end_ts = max(event_times)
            min_avail = min(avail_times)
            max_avail = max(avail_times)

            if visibility_partition == "dev":
                if max_avail > dev_cutoff_ns or end_ts > dev_cutoff_ns:
                    raise HoldoutContaminationError(
                        f"Holdout timestamp leaked into dev partition {part_id}"
                    )

            symbols_set: set[str] = set()
            roots_set: set[str] = set()
            gap_counts: dict[str, int] = {}
            for r in norm_rows:
                sym, root = _extract_symbol_and_root(r)
                if sym is not None:
                    symbols_set.add(sym)
                if root is not None:
                    roots_set.add(root)
                    if visibility_partition == "dev" and not object_id.startswith(
                        "feeds/"
                    ):
                        stamp = _extract_event_ts_ns(r)
                        day = datetime.fromtimestamp(
                            stamp // 10**9, tz=ZoneInfo("America/New_York")
                        ).date()
                        published_sessions.add((root, day.isoformat()))
                    if re.fullmatch(r"[A-Z0-9][A-Z0-9._-]{0,31}", root):
                        all_instruments.add(root)
                gap_val = r.get("gap_status")
                if isinstance(gap_val, str) and gap_val:
                    if gap_val not in EXTENDED_GAP_STATUSES:
                        raise DatasetContractError(f"Unknown gap_status {gap_val!r}")
                    gap_counts[gap_val] = gap_counts.get(gap_val, 0) + 1
                    aggregate_gaps[gap_val] = aggregate_gaps.get(gap_val, 0) + 1

            global_start_ns = (
                start_ts if global_start_ns is None else min(global_start_ns, start_ts)
            )
            global_end_ns = (
                end_ts if global_end_ns is None else max(global_end_ns, end_ts)
            )

            descriptor = PartitionDescriptor(
                partition_id=part_id,
                format=part_format,
                relpath=relpath,
                visibility_partition=visibility_partition,
                row_count=len(norm_rows),
                columns=tuple(c.name for c in columns),
                start_ts_ns=start_ts,
                end_ts_ns=end_ts,
                max_first_available_ts_ns=max_avail,
                sha256=part_sha,
                size_bytes=len(payload),
            )
            detail = PartitionIndexDetail(
                partition_id=part_id,
                symbols=tuple(sorted(symbols_set)),
                listing_roots=tuple(sorted(roots_set)),
                min_first_available_ts_ns=min_avail,
                max_first_available_ts_ns=max_avail,
                gap_status_counts=gap_counts,
                block_coords=block_coords,
            )
            staged_blobs.append((descriptor, detail, payload))

        assert global_start_ns is not None and global_end_ns is not None

        # Compute deterministic content digest across ordered partition descriptors + schema.
        object_digest = format_sha256_digest(
            encode(
                {
                    "kind": kind,
                    "id": object_id,
                    "version": str(version),
                    "visibility_partition": visibility_partition,
                    "columns": [c.to_dict() for c in columns],
                    "partitions": [d.to_dict() for d, _, _ in staged_blobs],
                }
            )
        )
        obj_ref = ObjectRef(
            kind=kind,
            id=object_id,
            version=version,
            digest=object_digest,
        )
        manifest_relpath = _manifest_relpath_for_ref(kind, object_id, version)
        envelope = Envelope(
            ref=obj_ref,
            source=source,
            created_at_ns=created_at_ns,
            as_of_ns=max(as_of_ns, global_end_ns),
            license=license_policy,
            visibility_partition=visibility_partition,
            quality_status=quality_status,
            review_state=review_state,
            dependencies=tuple(dependencies),
            outputs=(),
            window_start_ns=global_start_ns,
            window_end_ns=global_end_ns,
            instruments=tuple(sorted(all_instruments)),
            topics=tuple(topics),
            storage_relpath=manifest_relpath,
        )

        # Coordinate processes and threads sharing the publisher on this host.
        # Keep the immutable manifest, target index and journal in one critical section.
        with (self._state_dir / "snapshot.commit.lock").open("ab") as commit_lock:
            fcntl.flock(commit_lock, fcntl.LOCK_EX)
            prior_wm = self.get_watermark(kind, object_id, visibility_partition)
            if (
                prior_wm is not None
                and prior_wm.version == str(version)
                and prior_wm.object_digest != object_digest
            ):
                raise VersionConflictError(
                    f"Cannot republish {kind}/{object_id}@{version} with differing digest"
                )
            prev_manifest_digest = (
                None
                if prior_wm is None
                or (
                    prior_wm.version == str(version)
                    and prior_wm.object_digest == object_digest
                )
                else prior_wm.manifest_digest
            )
            revision_seq = (
                1
                if prior_wm is None
                else (
                    prior_wm.revision_seq
                    if prior_wm.version == str(version)
                    else prior_wm.revision_seq + 1
                )
            )

            existing = None
            if transport.exists(manifest_relpath):
                existing = PublishedSnapshotManifest.decode_and_verify(
                    transport.get_bytes(manifest_relpath, max_bytes=32 * 1024 * 1024)
                )
                # A retry can have a new wall clock, never a new owner, payload, policy or lineage.
                envelope = replace(
                    envelope, created_at_ns=existing.envelope.created_at_ns
                )
                if existing.envelope != envelope:
                    raise VersionConflictError(
                        "Existing snapshot envelope differs from retry"
                    )
                revision_seq = existing.revision_seq
                prev_manifest_digest = existing.previous_manifest_digest
                if prior_wm is not None and (
                    revision_seq < prior_wm.revision_seq
                    or (
                        revision_seq == prior_wm.revision_seq
                        and existing.manifest_digest != prior_wm.manifest_digest
                    )
                    or (
                        revision_seq > prior_wm.revision_seq
                        and (
                            revision_seq != prior_wm.revision_seq + 1
                            or prev_manifest_digest != prior_wm.manifest_digest
                        )
                    )
                ):
                    raise VersionConflictError(
                        "Snapshot would rewind or fork the committed lineage"
                    )

            manifest = PublishedSnapshotManifest.build(
                envelope=envelope,
                columns=columns,
                primary_key=primary_key,
                frequency=frequency,
                dev_cutoff_ns=dev_cutoff_ns,
                holdout_boundary_ns=holdout_boundary_ns,
                encoding_backend=encoding_backend,
                partitions=[d for d, _, _ in staged_blobs],
                partition_details={det.partition_id: det for _, det, _ in staged_blobs},
                gap_summary=aggregate_gaps,
                revision_seq=revision_seq,
                previous_manifest_digest=prev_manifest_digest,
            )

            if (
                existing is not None
                and existing.manifest_digest != manifest.manifest_digest
            ):
                raise VersionConflictError("Snapshot layout or revision conflict")

            if kind in DATASET_KINDS:
                ds_manifest = DatasetPartitionManifest.from_dict(
                    manifest.to_dict()["dataset_manifest"]
                )
                validate_dataset_export(
                    ds_manifest, target=export_target, at_ns=created_at_ns
                )

            # Phase 1: Write partition blobs first (idempotent across interrupted uploads!).
            reused_count = 0
            for write_idx, (descriptor, _detail, payload) in enumerate(staged_blobs):
                if fault_hook is not None:
                    fault_hook("before_partition_write", write_idx)
                if transport.exists(descriptor.relpath):
                    remote_sha, remote_size = transport.stat_sha256_and_size(
                        descriptor.relpath
                    )
                    if (
                        remote_sha != descriptor.sha256
                        or remote_size != descriptor.size_bytes
                    ):
                        raise RemoteSnapshotIntegrityError(
                            f"Existing remote partition {descriptor.relpath} failed SHA-256 or size match"
                        )
                    reused_count += 1
                else:
                    transport.put_bytes(descriptor.relpath, payload, immutable=True)
                if fault_hook is not None:
                    fault_hook("after_partition_write", write_idx)

            # Phase 2: Independent Read-Back Verification (SHA-256 + row count + time bounds!).
            for verify_idx, (descriptor, _detail, _payload) in enumerate(staged_blobs):
                if fault_hook is not None:
                    fault_hook("before_partition_verify", verify_idx)
                readback_bytes = transport.get_bytes(
                    descriptor.relpath, max_bytes=descriptor.size_bytes
                )
                actual_sha = format_sha256_digest(readback_bytes)
                if (
                    actual_sha != descriptor.sha256
                    or len(readback_bytes) != descriptor.size_bytes
                ):
                    raise RemoteSnapshotIntegrityError(
                        f"Read-back SHA-256 mismatch on {descriptor.relpath}: expected {descriptor.sha256}, got {actual_sha}"
                    )
                decoded_rows = decode_columnar_partition(
                    readback_bytes,
                    columns,
                    partition_format=descriptor.format,
                )
                if len(decoded_rows) != descriptor.row_count:
                    raise RemoteSnapshotIntegrityError(
                        f"Read-back row count mismatch on {descriptor.relpath}"
                    )
                rb_events = [_extract_event_ts_ns(r) for r in decoded_rows]
                rb_avails = [int(r["first_available_ts_ns"]) for r in decoded_rows]
                if (
                    min(rb_events) != descriptor.start_ts_ns
                    or max(rb_events) != descriptor.end_ts_ns
                    or max(rb_avails) != descriptor.max_first_available_ts_ns
                ):
                    raise RemoteSnapshotIntegrityError(
                        f"Read-back time coverage mismatch on {descriptor.relpath}"
                    )
                if visibility_partition == "dev" and max(rb_avails) > dev_cutoff_ns:
                    raise HoldoutContaminationError(
                        f"Read-back detected Holdout timestamp in dev partition {descriptor.relpath}"
                    )

            if fault_hook is not None:
                fault_hook("before_manifest_commit", len(staged_blobs))

            # Phase 3: Atomically publish immutable versioned manifest + root index & advance watermark!
            manifest_bytes = manifest.encode_canonical()
            expected_manifest_file_sha = format_sha256_digest(manifest_bytes)
            transport.put_bytes(manifest_relpath, manifest_bytes, immutable=True)
            rb_manifest_bytes = transport.get_bytes(
                manifest_relpath, max_bytes=len(manifest_bytes)
            )
            if format_sha256_digest(rb_manifest_bytes) != expected_manifest_file_sha:
                raise RemoteSnapshotIntegrityError(
                    "Manifest read-back SHA-256 verification failed"
                )
            rb_decoded = PublishedSnapshotManifest.decode_and_verify(rb_manifest_bytes)
            if rb_decoded.manifest_digest != manifest.manifest_digest:
                raise RemoteSnapshotIntegrityError(
                    "Decoded manifest_digest mismatch on read-back"
                )

            # Update root research-dataset-manifest.v1.json and multi-object index on this isolated target.
            transport.put_bytes(
                _root_manifest_relpath(), manifest_bytes, immutable=False
            )
            self._update_target_index(transport, manifest, manifest_relpath)

            max_avail_all = max(d.max_first_available_ts_ns for d, _, _ in staged_blobs)
            total_rows = sum(d.row_count for d, _, _ in staged_blobs)
            watermark = PublishWatermark(
                kind=kind,
                object_id=object_id,
                visibility_partition=visibility_partition,
                version=str(version),
                object_digest=obj_ref.digest,
                manifest_digest=manifest.manifest_digest,
                dev_cutoff_ns=dev_cutoff_ns,
                max_first_available_ts_ns=max_avail_all,
                revision_seq=revision_seq,
                partition_count=len(staged_blobs),
                row_count=total_rows,
                updated_at_ns=time_ns(),
            )
            self._record_watermark(watermark, published_sessions)
            return manifest, watermark, reused_count

    @staticmethod
    def _update_target_index(
        transport: ResearchSnapshotTransport,
        manifest: PublishedSnapshotManifest,
        manifest_relpath: str,
    ) -> None:
        index_path = _catalog_index_relpath()
        entries: dict[str, dict[str, Any]] = {}
        if transport.exists(index_path):
            raw_idx = decode(
                transport.get_bytes(index_path, max_bytes=16 * 1024 * 1024)
            )
            if (
                not isinstance(raw_idx, dict)
                or raw_idx.get("schema") != RESEARCH_SNAPSHOT_INDEX_SCHEMA
                or not isinstance(raw_idx.get("datasets"), dict)
            ):
                raise RemoteSnapshotIntegrityError(
                    "Corrupt research-dataset-index.v1.json"
                )
            for slot_key, record in raw_idx["datasets"].items():
                entries[str(slot_key)] = dict(record)

        ref = manifest.envelope.ref
        slot_str = f"{ref.kind}:{ref.id}:{ref.version_key}"
        prior = entries.get(slot_str)
        if prior is not None and prior.get("object_digest") != ref.digest:
            raise VersionConflictError(
                f"Target index already contains {slot_str} with different digest"
            )
        entries[slot_str] = {
            "ref": ref.to_dict(),
            "object_digest": ref.digest,
            "manifest_relpath": manifest_relpath,
            "manifest_digest": manifest.manifest_digest,
            "visibility_partition": manifest.envelope.visibility_partition,
            "license_flags": manifest.envelope.license.to_dict(),
        }
        payload = encode(
            {
                "schema": RESEARCH_SNAPSHOT_INDEX_SCHEMA,
                "datasets": {k: entries[k] for k in sorted(entries)},
            }
        )
        transport.put_bytes(index_path, payload, immutable=False)


@dataclass(frozen=True)
class ScopedPullResult:
    """Verified zero-cache scoped partition pull result with exact Decimal cells."""

    object_ref: ObjectRef
    manifest_digest: str
    execution_venue: str
    encoding_backend: str
    selected_columns: tuple[str, ...]
    pulled_partition_ids: tuple[str, ...]
    skipped_partition_ids: tuple[str, ...]
    bytes_transferred: int
    rows: tuple[dict[str, Any], ...]
    gap_summary: dict[str, int]
    frequency: str | None = None


def _resolve_pinned_manifest(
    transport: ResearchSnapshotTransport,
    pinned_ref: ObjectRef,
    *,
    on_metadata: Callable[[int], None] | None = None,
) -> PublishedSnapshotManifest:
    expected_relpath = _manifest_relpath_for_ref(
        pinned_ref.kind, pinned_ref.id, pinned_ref.version
    )
    expected_manifest_digest: str | None = None

    if transport.exists(_catalog_index_relpath()):
        raw_index_bytes = transport.get_bytes(
            _catalog_index_relpath(), max_bytes=16 * 1024 * 1024
        )
        if on_metadata is not None:
            on_metadata(len(raw_index_bytes))
        try:
            raw_index = decode(raw_index_bytes)
        except Exception as exc:
            raise RemoteSnapshotIntegrityError(
                "Corrupt remote snapshot index JSON"
            ) from exc
        if (
            not isinstance(raw_index, dict)
            or raw_index.get("schema") != RESEARCH_SNAPSHOT_INDEX_SCHEMA
            or not isinstance(raw_index.get("datasets"), dict)
        ):
            raise RemoteSnapshotIntegrityError("Invalid remote snapshot index schema")
        slot_str = f"{pinned_ref.kind}:{pinned_ref.id}:{pinned_ref.version_key}"
        entry = raw_index["datasets"].get(slot_str)
        if entry is not None:
            if not isinstance(entry, Mapping):
                raise RemoteSnapshotIntegrityError("Invalid dataset index entry")
            indexed_ref = ObjectRef.from_dict(entry["ref"])
            if indexed_ref != pinned_ref:
                raise VersionConflictError(
                    f"Pinned ObjectRef digest mismatch for {slot_str}: "
                    f"requested {pinned_ref.digest}, remote has {indexed_ref.digest}"
                )
            expected_relpath = _check_clean_relpath(str(entry["manifest_relpath"]))
            expected_manifest_digest = check_prefixed_sha256(
                str(entry["manifest_digest"]), field_name="manifest_digest"
            )

    if transport.exists(expected_relpath):
        manifest_bytes = transport.get_bytes(
            expected_relpath, max_bytes=32 * 1024 * 1024
        )
    elif transport.exists(_root_manifest_relpath()):
        manifest_bytes = transport.get_bytes(
            _root_manifest_relpath(), max_bytes=32 * 1024 * 1024
        )
    else:
        raise SnapshotObjectNotFoundError(
            f"Pinned dataset manifest not found on target for {pinned_ref.canonical_uri}"
        )

    if on_metadata is not None:
        on_metadata(len(manifest_bytes))
    manifest = PublishedSnapshotManifest.decode_and_verify(manifest_bytes)
    if (
        expected_manifest_digest is not None
        and manifest.manifest_digest != expected_manifest_digest
    ):
        raise RemoteSnapshotIntegrityError(
            "Remote manifest bytes do not match indexed manifest_digest"
        )
    if manifest.envelope.ref.identity_slot != pinned_ref.identity_slot:
        raise SnapshotObjectNotFoundError(
            f"Manifest object identity {manifest.envelope.ref.identity_slot} does not match {pinned_ref.identity_slot}"
        )
    if manifest.envelope.ref.digest != pinned_ref.digest:
        raise RemoteSnapshotIntegrityError(
            f"Pinned ObjectRef digest mismatch: expected {pinned_ref.digest}, got {manifest.envelope.ref.digest}"
        )
    return manifest


def _read_verified_partition(
    transport: ResearchSnapshotTransport,
    manifest: PublishedSnapshotManifest,
    part: PartitionDescriptor,
    select_columns: Sequence[str],
    *,
    on_bytes: Callable[[int], None] | None = None,
) -> list[dict[str, Any]]:
    """Only after checking the manifest, dev scope and current license."""
    # Pull blob and verify SHA-256 + byte length fail-closed against pinned manifest!
    raw_blob = transport.get_bytes(part.relpath, max_bytes=part.size_bytes)
    if on_bytes is not None:
        on_bytes(len(raw_blob))
    actual_sha = format_sha256_digest(raw_blob)
    if len(raw_blob) != part.size_bytes or actual_sha != part.sha256:
        raise RemoteSnapshotIntegrityError(
            f"Partition {part.partition_id} SHA-256 verification failed: "
            f"expected {part.sha256} ({part.size_bytes}B), got {actual_sha} ({len(raw_blob)}B)"
        )

    decoded_rows = decode_columnar_partition(
        raw_blob,
        manifest.columns,
        partition_format=part.format,
        select_columns=select_columns,
    )
    if len(decoded_rows) != part.row_count:
        raise RemoteSnapshotIntegrityError(
            f"Partition {part.partition_id} decoded row count {len(decoded_rows)} != manifest {part.row_count}"
        )

    return decoded_rows


def pull_research_partitions(
    transport: ResearchSnapshotTransport,
    object_ref: ObjectRef | Mapping[str, Any],
    *,
    execution_venue: str = "research_node_cross_device",
    at_ns: int | None = None,
    columns: Sequence[str] | None = None,
    start_ns: int | None = None,
    end_ns: int | None = None,
    symbols: Collection[str] | None = None,
    option_roots: Collection[str] | None = None,
    block_coords: Collection[tuple[int, int]] | None = None,
) -> ScopedPullResult:
    """Zero-cache scoped partition puller enforcing ObjectRef digest, venue license, and Holdout ban."""
    require_instance(
        transport,
        ResearchSnapshotTransport,
        ResearchSnapshotError,
        "transport must implement ResearchSnapshotTransport",
    )
    pinned_ref = (
        object_ref
        if isinstance(object_ref, ObjectRef)
        else ObjectRef.from_dict(object_ref)
    )
    if execution_venue not in EXPORT_TARGETS:
        raise DatasetContractError(
            f"execution_venue must be one of {EXPORT_TARGETS}, got {execution_venue!r}"
        )
    if start_ns is not None:
        unix_nanos(start_ns)
    if end_ns is not None:
        unix_nanos(end_ns)
    if start_ns is not None and end_ns is not None and start_ns > end_ns:
        raise DatasetContractError("start_ns cannot exceed end_ns")

    manifest = _resolve_pinned_manifest(transport, pinned_ref)
    check_ns = manifest.envelope.created_at_ns if at_ns is None else unix_nanos(at_ns)

    # Strictly enforce Holdout & hosted_colab / cross_device license boundaries BEFORE pulling blobs!
    _enforce_license_gate(
        object_kind=manifest.envelope.ref.kind,
        object_id=manifest.envelope.ref.id,
        version=manifest.envelope.ref.version,
        license_policy=manifest.envelope.license,
        visibility_partition=manifest.envelope.visibility_partition,
        export_target=execution_venue,
        at_ns=check_ns,
        review_state=manifest.envelope.review_state,
    )

    schema_col_names = tuple(c.name for c in manifest.columns)
    if columns is None:
        user_cols = schema_col_names
    else:
        user_cols = tuple(columns)
        if not user_cols or len(set(user_cols)) != len(user_cols):
            raise DatasetContractError("Requested columns must be non-empty and unique")
        unknown_cols = sorted(set(user_cols) - set(schema_col_names))
        if unknown_cols:
            raise DatasetContractError(f"Unknown requested columns: {unknown_cols}")

    sym_filter = (
        None if symbols is None else frozenset(s.strip().upper() for s in symbols)
    )
    root_filter = (
        None
        if option_roots is None
        else frozenset(r.strip().upper() for r in option_roots)
    )
    block_filter = (
        None
        if block_coords is None
        else frozenset((int(r), int(c)) for r, c in block_coords)
    )

    # Include filter columns internally during decode if row-level filtering is active,
    # then project strictly down to user_cols.
    decode_cols_list = list(user_cols)
    if start_ns is not None or end_ns is not None:
        for ts_col in ("exchange_ts_ns", "release_ts_ns", "first_available_ts_ns"):
            if ts_col in schema_col_names and ts_col not in decode_cols_list:
                decode_cols_list.append(ts_col)
    by_listing = manifest.envelope.ref.kind in ("dataset_bars", "factor_panel")
    if sym_filter is not None:
        for s_col in ("instrument_id", "underlying_id", "series_id", "listing_root"):
            if s_col in schema_col_names and s_col not in decode_cols_list:
                decode_cols_list.append(s_col)
    if (
        root_filter is not None
        and "listing_root" in schema_col_names
        and "listing_root" not in decode_cols_list
    ):
        decode_cols_list.append("listing_root")
    if block_filter is not None:
        for b_col in ("row_block", "col_block"):
            if b_col in schema_col_names and b_col not in decode_cols_list:
                decode_cols_list.append(b_col)

    pulled_ids: list[str] = []
    skipped_ids: list[str] = []
    bytes_transferred = 0
    collected_rows: list[dict[str, Any]] = []

    for part in manifest.partitions:
        if (
            execution_venue != "evaluator_holdout"
            and part.visibility_partition != "dev"
        ):
            raise HoldoutContaminationError(
                f"Refusing non-dev partition {part.partition_id!r} on venue {execution_venue!r}"
            )
        detail = manifest.partition_details[part.partition_id]

        # Partition-level pruning using verified manifest metadata.
        if start_ns is not None and part.end_ts_ns < start_ns:
            skipped_ids.append(part.partition_id)
            continue
        if end_ns is not None and part.start_ts_ns > end_ns:
            skipped_ids.append(part.partition_id)
            continue
        if sym_filter is not None and detail.symbols:
            part_syms = set(detail.symbols)
            part_bare = (
                set(detail.listing_roots)
                if by_listing
                else {s.split(".", 1)[0] for s in part_syms}
            )
            if not (sym_filter & part_syms) and not (sym_filter & part_bare):
                skipped_ids.append(part.partition_id)
                continue
        if root_filter is not None and detail.listing_roots:
            if not (root_filter & set(detail.listing_roots)):
                skipped_ids.append(part.partition_id)
                continue
        if block_filter is not None:
            if detail.block_coords is None or detail.block_coords not in block_filter:
                skipped_ids.append(part.partition_id)
                continue

        decoded_rows = _read_verified_partition(
            transport, manifest, part, decode_cols_list
        )
        bytes_transferred += part.size_bytes
        pulled_ids.append(part.partition_id)
        for row in decoded_rows:
            if start_ns is not None or end_ns is not None:
                ev_ns = _extract_event_ts_ns(row)
                if start_ns is not None and ev_ns < start_ns:
                    continue
                if end_ns is not None and ev_ns > end_ns:
                    continue
            if sym_filter is not None:
                sym, listing = _extract_symbol_and_root(row)
                bare = (
                    listing
                    if by_listing
                    else (None if sym is None else sym.split(".", 1)[0])
                )
                if sym not in sym_filter and bare not in sym_filter:
                    continue
            if root_filter is not None:
                _, root = _extract_symbol_and_root(row)
                if root not in root_filter:
                    continue
            if block_filter is not None and "row_block" in row and "col_block" in row:
                if (int(row["row_block"]), int(row["col_block"])) not in block_filter:
                    continue
            collected_rows.append({col_name: row[col_name] for col_name in user_cols})

    return ScopedPullResult(
        object_ref=manifest.envelope.ref,
        manifest_digest=manifest.manifest_digest,
        execution_venue=execution_venue,
        encoding_backend=manifest.encoding_backend,
        selected_columns=user_cols,
        pulled_partition_ids=tuple(pulled_ids),
        skipped_partition_ids=tuple(skipped_ids),
        bytes_transferred=bytes_transferred,
        rows=tuple(collected_rows),
        gap_summary=dict(manifest.gap_summary),
        frequency=manifest.frequency,
    )
