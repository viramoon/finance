"""Compatible read adapters, isolation-copy rehearsal, and atomic rollback CLI for Drive research libraries.

Reads legacy multi-batch Google Drive research directories strictly read-only (legacy verification
CSVs, Sheet tab export JSONs, legacy custom factor bundles, standalone research cards, and
strategy sibling folders ``模板/``, ``标的与席位/``, ``合成回测/``, ``绑定草稿/``), maps them into
canonical ``ObjectRef`` envelopes and ``CatalogIndex`` (``lineage-index.v1``), stages isolated
rehearsal copies with SHA-256 verification, and supports atomic active-pointer switch & rollback.
"""

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
from tempfile import NamedTemporaryFile
from time import time_ns
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    LOGICAL_CATEGORIES,
    OBJECT_CATEGORY_BY_KIND,
    CatalogIndex,
    Envelope,
    LicensePolicy,
    ObjectContractError,
    ObjectRef,
    VersionConflictError,
    check_prefixed_sha256,
    format_sha256_digest,
)
from ..core.research_plan import decode, encode


LINEAGE_INDEX_SCHEMA = "lineage-index.v1"
CATEGORY_MANIFEST_SCHEMA = "category-manifest.v1"
MIGRATION_REPORT_SCHEMA = "drive-library-migration-report.v1"
ACTIVE_POINTER_SCHEMA = "drive-library-active-pointer.v1"
POINTER_HISTORY_SCHEMA = "drive-library-pointer-history.v1"
COMPAT_RECORD_SCHEMA = "legacy-compat-record.v1"

STRATEGY_SIBLING_DIRS: dict[str, tuple[str, str, str, str]] = {
    # folder_name -> (object_kind, compat_quality_status, compat_review_state, topic)
    "模板": ("strategy_template", "provisional", "research_only", "strategy_template"),
    "标的与席位": (
        "strategy_binding",
        "provisional",
        "research_only",
        "instruments_and_seats",
    ),
    "合成回测": ("backtest_report", "synthetic", "research_only", "synthetic_backtest"),
    "绑定草稿": ("strategy_binding", "provisional", "draft", "binding_draft"),
}

COMPAT_QUALITY_TO_ENVELOPE: dict[str, str] = {
    "legacy_unverified": "quarantined",
    "provisional": "provisional",
    "degraded": "degraded",
    "quarantined": "quarantined",
    "synthetic": "synthetic",
}

COMPAT_REVIEW_TO_ENVELOPE: dict[str, str] = {
    "awaiting_data": "draft",
    "research_only": "research_only",
    "draft": "draft",
    "rejected": "rejected",
    "refuted": "rejected",
    "archived": "archived",
}

FORBIDDEN_ELEVATED_STATES: frozenset[str] = frozenset(
    {"approved", "live_approved", "backtest_approved", "production_ready"}
)

_SLUG_CLEAN_RE = re.compile(r"[^a-z0-9_.-]+")
_INSTRUMENT_TOKEN_RE = re.compile(r"[A-Z][A-Z0-9._-]{0,15}")
_ISO_DATE_PREFIX_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
_DEFAULT_FALLBACK_AS_OF_NS = 1_704_067_200_000_000_000  # 2024-01-01T00:00:00Z


class DriveMigrationError(ObjectContractError):
    """Base error for Drive research library compatible reading, staging, or rollback."""


class SourceMutationError(DriveMigrationError):
    """Detected overlap with or mutation of a read-only legacy source directory."""


class StagedVerificationError(DriveMigrationError):
    """Staged release failed SHA-256, CatalogIndex, conflict, or status-elevation verification."""


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_bytes(target: Path, payload: bytes) -> None:
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if target.is_symlink():
        raise DriveMigrationError(f"Refusing to write through symlink: {target}")
    with NamedTemporaryFile(
        mode="wb",
        dir=target.parent,
        prefix=".tmp-mig-",
        delete=False,
    ) as handle:
        tmp = Path(handle.name)
        try:
            os.chmod(tmp, 0o600)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(tmp, target)
        finally:
            tmp.unlink(missing_ok=True)
    _fsync_dir(target.parent)


def _slugify_segment(raw: str, *, fallback: str = "item") -> str:
    ascii_folded = raw.strip().lower()
    # Deterministically hash non-ASCII directory/file tokens if pure ASCII slug becomes empty.
    cleaned = _SLUG_CLEAN_RE.sub("_", ascii_folded).strip("_.-")
    if not cleaned or not cleaned[0].isalnum():
        digest_short = sha256(raw.encode("utf-8")).hexdigest()[:12]
        cleaned = f"{fallback}_{digest_short}" if not cleaned else f"s_{cleaned}"
    return cleaned[:60]


def _make_object_id(*segments: str) -> str:
    parts = [_slugify_segment(seg) for seg in segments if seg and seg.strip()]
    if not parts:
        return "legacy/item"
    return "/".join(parts[:8])


def _normalize_pinned_version(raw_version: Any) -> int | str:
    if type(raw_version) is int and 1 <= raw_version <= 2**31 - 1:
        return raw_version
    if isinstance(raw_version, str):
        stripped = raw_version.strip()
        if stripped.isdecimal() and 1 <= int(stripped) <= 2**31 - 1:
            return int(stripped)
        if (
            re.fullmatch(
                r"(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})(?:-[a-z0-9][a-z0-9.-]{0,31})?",
                stripped,
            )
            and stripped != "0.0.0"
        ):
            return stripped
        if re.fullmatch(r"(?:v|r|rev-)[1-9][0-9]{0,17}(?:\.[0-9]+){0,2}", stripped):
            return stripped
        digits = re.sub(r"[^0-9]", "", stripped)
        if digits and int(digits[:12]) > 0:
            return f"r{int(digits[:12])}"
    return 1


def _parse_date_to_ns(text: str) -> int | None:
    match = _ISO_DATE_PREFIX_RE.search(text.strip())
    if match is None:
        return None
    try:
        d = date.fromisoformat(match.group(1))
    except ValueError:
        return None
    dt = datetime(d.year, d.month, d.day, 0, 0, tzinfo=UTC)
    ts = int(dt.timestamp()) * 1_000_000_000
    return ts if ts >= 0 else None


def _fingerprint_source_tree(root: Path) -> str:
    """Compute a read-only metadata + content SHA-256 fingerprint of a legacy source root."""
    if not root.is_dir() or root.is_symlink():
        raise DriveMigrationError(
            f"Legacy source root must be a real directory: {root}"
        )
    records: list[dict[str, Any]] = []
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode):
            raise DriveMigrationError(f"Symlink forbidden in legacy source root: {rel}")
        if stat.S_ISREG(info.st_mode):
            file_hash = sha256(path.read_bytes()).hexdigest()
            records.append(
                {
                    "path": rel,
                    "size": info.st_size,
                    "sha256": file_hash,
                }
            )
        elif stat.S_ISDIR(info.st_mode):
            records.append({"dir": rel})
    return format_sha256_digest(encode(records))


def _parse_yaml_scalar(token: str) -> Any:
    stripped = token.strip()
    if not stripped or stripped in ("null", "Null", "NULL", "~"):
        return None
    if stripped in ("true", "True", "TRUE"):
        return True
    if stripped in ("false", "False", "FALSE"):
        return False
    if (stripped.startswith('"') and stripped.endswith('"')) or (
        stripped.startswith("'") and stripped.endswith("'")
    ):
        if stripped.startswith('"'):
            return json.loads(stripped)
        return stripped[1:-1].replace("''", "'")
    if stripped.startswith("[") and stripped.endswith("]"):
        inner = stripped[1:-1].strip()
        if not inner:
            return []
        return [_parse_yaml_scalar(part) for part in _split_inline_collection(inner)]
    if stripped.startswith("{") and stripped.endswith("}"):
        inner = stripped[1:-1].strip()
        if not inner:
            return {}
        out: dict[str, Any] = {}
        for part in _split_inline_collection(inner):
            if ":" not in part:
                raise DriveMigrationError(
                    f"Invalid inline YAML mapping entry: {part!r}"
                )
            k, v = part.split(":", 1)
            key_val = _parse_yaml_scalar(k)
            out[str(key_val)] = _parse_yaml_scalar(v)
        return out
    if re.fullmatch(r"[+-]?(?:0|[1-9][0-9]{0,17})", stripped):
        return int(stripped)
    # Keep decimals as exact string tokens — never instantiate float!
    return stripped


def _split_inline_collection(text: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    quote: str | None = None
    for ch in text:
        if quote is not None:
            buf.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
            buf.append(ch)
        elif ch in ("[", "{"):
            depth += 1
            buf.append(ch)
        elif ch in ("]", "}"):
            depth -= 1
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    if buf:
        parts.append("".join(buf).strip())
    return parts


def _strip_yaml_comment(line: str) -> str:
    quote: str | None = None
    for idx, ch in enumerate(line):
        if quote is not None:
            if ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
        elif ch == "#" and (idx == 0 or line[idx - 1].isspace()):
            return line[:idx].rstrip()
    return line.rstrip()


def parse_safe_yaml_or_json(raw_bytes: bytes) -> Any:
    """Deterministic pure-stdlib JSON / safe YAML subset parser (zero float, zero eval)."""
    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise DriveMigrationError("Document is not valid UTF-8") from exc
    stripped = text.lstrip()
    if not stripped:
        raise DriveMigrationError("Empty structured document")
    if stripped.startswith(("{", "[")):
        try:
            return json.loads(text, parse_float=str)
        except ValueError as exc:
            raise DriveMigrationError("Malformed JSON document") from exc

    cleaned_lines: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        no_comment = _strip_yaml_comment(raw_line)
        if not no_comment.strip() or no_comment.strip() in ("---", "..."):
            continue
        indent = len(no_comment) - len(no_comment.lstrip(" "))
        if "\t" in no_comment[:indent]:
            raise DriveMigrationError("Tabs are forbidden in YAML indentation")
        cleaned_lines.append((indent, no_comment.strip()))

    if not cleaned_lines:
        return {}

    def parse_block(index: int, min_indent: int) -> tuple[Any, int]:
        indent0, content0 = cleaned_lines[index]
        if indent0 < min_indent:
            return None, index

        if content0.startswith("- ") or content0 == "-":
            items: list[Any] = []
            cur = index
            while cur < len(cleaned_lines):
                ind, line = cleaned_lines[cur]
                if ind < indent0:
                    break
                if ind != indent0 or not (line.startswith("- ") or line == "-"):
                    raise DriveMigrationError(
                        f"Unexpected YAML list indentation at {line!r}"
                    )
                rest = line[1:].strip()
                cur += 1
                if not rest:
                    if cur < len(cleaned_lines) and cleaned_lines[cur][0] > indent0:
                        val, cur = parse_block(cur, indent0 + 1)
                        items.append(val)
                    else:
                        items.append(None)
                elif ":" in rest and not rest.startswith(('"', "'", "{", "[")):
                    k_part, v_part = rest.split(":", 1)
                    key_name = str(_parse_yaml_scalar(k_part))
                    v_clean = v_part.strip()
                    entry_dict: dict[str, Any] = {}
                    if v_clean:
                        entry_dict[key_name] = _parse_yaml_scalar(v_clean)
                    else:
                        if cur < len(cleaned_lines) and cleaned_lines[cur][0] > indent0:
                            nested_val, cur = parse_block(cur, indent0 + 1)
                            entry_dict[key_name] = nested_val
                        else:
                            entry_dict[key_name] = None
                    while cur < len(cleaned_lines) and cleaned_lines[cur][0] > indent0:
                        sub_ind, sub_line = cleaned_lines[cur]
                        if sub_line.startswith("-"):
                            break
                        if ":" not in sub_line:
                            raise DriveMigrationError(
                                f"Invalid YAML mapping line {sub_line!r}"
                            )
                        sk, sv = sub_line.split(":", 1)
                        skey = str(_parse_yaml_scalar(sk))
                        sv_clean = sv.strip()
                        cur += 1
                        if sv_clean:
                            entry_dict[skey] = _parse_yaml_scalar(sv_clean)
                        elif (
                            cur < len(cleaned_lines) and cleaned_lines[cur][0] > sub_ind
                        ):
                            nval, cur = parse_block(cur, sub_ind + 1)
                            entry_dict[skey] = nval
                        else:
                            entry_dict[skey] = None
                    items.append(entry_dict)
                else:
                    items.append(_parse_yaml_scalar(rest))
            return items, cur

        mapping: dict[str, Any] = {}
        cur = index
        while cur < len(cleaned_lines):
            ind, line = cleaned_lines[cur]
            if ind < indent0:
                break
            if ind != indent0:
                raise DriveMigrationError(
                    f"Inconsistent YAML mapping indentation at {line!r}"
                )
            if ":" not in line:
                raise DriveMigrationError(f"Expected key: value in YAML at {line!r}")
            k_raw, v_raw = line.split(":", 1)
            key = str(_parse_yaml_scalar(k_raw))
            v_clean = v_raw.strip()
            cur += 1
            if v_clean:
                mapping[key] = _parse_yaml_scalar(v_clean)
            elif cur < len(cleaned_lines) and cleaned_lines[cur][0] > indent0:
                nested, cur = parse_block(cur, indent0 + 1)
                mapping[key] = nested
            else:
                mapping[key] = None
        return mapping, cur

    parsed, next_idx = parse_block(0, 0)
    if next_idx != len(cleaned_lines):
        raise DriveMigrationError("Trailing unparsed lines in YAML document")
    return parsed


@dataclass(frozen=True)
class LegacyCompatRecord:
    """Normalized migration envelope preserving legacy tags, lineage, and exact SHA-256."""

    old_refs: tuple[str, ...]
    envelope: Envelope
    compat_quality_status: str
    compat_review_state: str
    adapter_kind: str
    batch_name: str
    source_relpaths: tuple[str, ...]
    source_sha256_by_path: Mapping[str, str]
    live_approved: bool
    backtest_approved: bool
    is_failed_run: bool
    diagnostics: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.live_approved or self.backtest_approved:
            raise DriveMigrationError(
                "Legacy compatible read adapter must NEVER elevate artifacts to live or backtest approved"
            )
        if (
            self.compat_review_state in FORBIDDEN_ELEVATED_STATES
            or self.envelope.review_state in FORBIDDEN_ELEVATED_STATES
        ):
            raise DriveMigrationError(
                f"Forbidden elevated review_state on migrated legacy object {self.envelope.ref.canonical_uri}"
            )
        if self.adapter_kind in ("legacy_csv", "legacy_sheet_export"):
            if (
                self.compat_quality_status != "legacy_unverified"
                or self.compat_review_state != "awaiting_data"
            ):
                raise DriveMigrationError(
                    "Legacy CSV and Sheet exports must strictly carry quality_status='legacy_unverified' and review_state='awaiting_data'"
                )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": COMPAT_RECORD_SCHEMA,
            "old_refs": list(self.old_refs),
            "new_ref": self.envelope.ref.to_dict(),
            "canonical_uri": self.envelope.ref.canonical_uri,
            "quality_status": self.compat_quality_status,
            "review_state": self.compat_review_state,
            "envelope": self.envelope.to_dict(),
            "adapter_kind": self.adapter_kind,
            "batch_name": self.batch_name,
            "source_relpaths": list(self.source_relpaths),
            "source_sha256_by_path": dict(sorted(self.source_sha256_by_path.items())),
            "live_approved": self.live_approved,
            "backtest_approved": self.backtest_approved,
            "is_failed_run": self.is_failed_run,
            "diagnostics": dict(self.diagnostics),
        }


@dataclass(frozen=True)
class MigrationScanResult:
    """In-memory compatible read & CatalogIndex compilation output."""

    records: tuple[LegacyCompatRecord, ...]
    catalog: CatalogIndex
    old_to_new_map: dict[str, dict[str, Any]]
    duplicates: tuple[dict[str, Any], ...]
    conflicts: tuple[dict[str, Any], ...]
    failed_runs: tuple[dict[str, Any], ...]
    source_files: tuple[
        tuple[str, Path, str, str], ...
    ]  # (batch_slug, abs_path, relpath, sha256)
    source_fingerprints: dict[str, str]


def _unverified_legacy_license(*, derive_allowed: bool = False) -> LicensePolicy:
    return LicensePolicy(
        license_id="legacy-unverified-local",
        cross_device=False,
        hosted_colab=False,
        display_allowed=True,
        derive_allowed=derive_allowed,
    )


def _read_legacy_csv(
    *,
    batch_slug: str,
    relpath: str,
    raw_bytes: bytes,
    created_at_ns: int,
) -> LegacyCompatRecord:
    source_sha = format_sha256_digest(raw_bytes)
    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise DriveMigrationError(f"Legacy CSV {relpath} is not UTF-8") from exc

    reader = csv.reader(io.StringIO(text))
    rows = [row for row in reader if any(cell.strip() for cell in row)]
    if not rows:
        raise DriveMigrationError(f"Legacy CSV {relpath} is empty")
    headers = [h.strip() for h in rows[0]]
    lowered_headers = [h.lower() for h in headers]
    data_rows = rows[1:]

    missing_pit: list[str] = []
    if "first_available_ts_ns" not in lowered_headers:
        missing_pit.append("first_available_ts_ns")
    if "license" not in lowered_headers and "license_id" not in lowered_headers:
        missing_pit.append("license_header")

    # Identify layout: flat bar CSV vs wide market CSV, validating decimal tokens without float.
    instruments: set[str] = set()
    timestamps_ns: list[int] = []
    sym_idx: int | None = None
    date_idx: int | None = None
    for idx, h_low in enumerate(lowered_headers):
        if (
            h_low in ("symbol", "ticker", "instrument", "instrument_id")
            and sym_idx is None
        ):
            sym_idx = idx
        if (
            h_low in ("date", "timestamp", "day", "session", "exchange_ts")
            and date_idx is None
        ):
            date_idx = idx

    is_wide = sym_idx is None and len(headers) >= 2
    if is_wide:
        for h in headers[1:]:
            tok = h.strip().upper()
            if _INSTRUMENT_TOKEN_RE.fullmatch(tok):
                instruments.add(tok)

    numeric_cells_checked = 0
    for r in data_rows:
        if date_idx is not None and date_idx < len(r):
            parsed_ts = _parse_date_to_ns(r[date_idx])
            if parsed_ts is not None:
                timestamps_ns.append(parsed_ts)
        if sym_idx is not None and sym_idx < len(r):
            tok = r[sym_idx].strip().upper()
            if _INSTRUMENT_TOKEN_RE.fullmatch(tok):
                instruments.add(tok)
        for col_i, cell in enumerate(r):
            if col_i in (date_idx, sym_idx):
                continue
            val = cell.strip()
            if not val or val.upper() in ("NA", "N/A", "NULL", "NONE", "-"):
                continue
            cleaned_num = val.rstrip("%").replace(",", "")
            if re.fullmatch(r"[+-]?(?:\d+(?:\.\d+)?|\.\d+)", cleaned_num):
                try:
                    dec = Decimal(cleaned_num)
                except InvalidOperation as exc:
                    raise DriveMigrationError(
                        f"Invalid numeric token {val!r} in {relpath}"
                    ) from exc
                if not dec.is_finite():
                    raise DriveMigrationError(f"Non-finite number in {relpath}")
                numeric_cells_checked += 1

    stem = Path(relpath).stem
    obj_id = _make_object_id("legacy_csv", Path(relpath).parent.as_posix(), stem)
    win_start = min(timestamps_ns) if timestamps_ns else None
    win_end = max(timestamps_ns) if timestamps_ns else None
    as_of_ns = min(
        created_at_ns, win_end if win_end is not None else _DEFAULT_FALLBACK_AS_OF_NS
    )
    if win_end is not None and win_end > as_of_ns:
        win_start, win_end = None, None

    logical_digest = format_sha256_digest(
        encode(
            {
                "adapter": "legacy_csv",
                "headers": headers,
                "row_count": len(data_rows),
                "raw_sha256": source_sha,
            }
        )
    )
    ref = ObjectRef(
        kind="dataset_bars",
        id=obj_id,
        version=1,
        digest=logical_digest,
    )
    env = Envelope(
        ref=ref,
        source="legacy_drive_csv",
        created_at_ns=created_at_ns,
        as_of_ns=as_of_ns,
        license=_unverified_legacy_license(derive_allowed=False),
        visibility_partition="dev",
        quality_status=COMPAT_QUALITY_TO_ENVELOPE["legacy_unverified"],
        review_state=COMPAT_REVIEW_TO_ENVELOPE["awaiting_data"],
        window_start_ns=win_start,
        window_end_ns=win_end,
        instruments=tuple(sorted(instruments))[:64],
        topics=("legacy_verification_csv", "wide_csv" if is_wide else "flat_csv"),
        storage_relpath=f"originals/{batch_slug}/{relpath}",
    )
    old_refs = (
        f"legacy_csv:{batch_slug}/{relpath}",
        relpath,
    )
    return LegacyCompatRecord(
        old_refs=old_refs,
        envelope=env,
        compat_quality_status="legacy_unverified",
        compat_review_state="awaiting_data",
        adapter_kind="legacy_csv",
        batch_name=batch_slug,
        source_relpaths=(relpath,),
        source_sha256_by_path={relpath: source_sha},
        live_approved=False,
        backtest_approved=False,
        is_failed_run=False,
        diagnostics={
            "layout": "wide_market_csv" if is_wide else "flat_bar_csv",
            "headers": headers,
            "row_count": len(data_rows),
            "numeric_cells_checked": numeric_cells_checked,
            "missing_pit_fields": missing_pit,
        },
    )


def _is_sheet_export_json(doc: Any) -> bool:
    if not isinstance(doc, Mapping):
        return False
    keys = set(doc.keys())
    sheet_keys = {"file_id", "gid", "observed_revision", "parent_id", "title", "values"}
    doc_keys = {"file_id", "tab", "observed_revision", "parent_id", "title", "body"}
    return sheet_keys <= keys or doc_keys <= keys


def _read_legacy_sheet_export(
    *,
    batch_slug: str,
    relpath: str,
    raw_bytes: bytes,
    doc: Mapping[str, Any],
    created_at_ns: int,
) -> LegacyCompatRecord:
    source_sha = format_sha256_digest(raw_bytes)
    file_id = str(doc["file_id"])
    revision = str(doc["observed_revision"])
    parent_id = str(doc["parent_id"])
    title = str(doc["title"])
    is_sheet = "gid" in doc
    locator_token = f"gid_{doc['gid']}" if is_sheet else f"tab_{doc['tab']}"

    row_count = 0
    col_count = 0
    if is_sheet:
        values = doc["values"]
        if not isinstance(values, list):
            raise DriveMigrationError(
                f"Sheet export {relpath} values must be a 2D list"
            )
        row_count = len(values)
        for row in values:
            if not isinstance(row, list):
                raise DriveMigrationError(f"Sheet export {relpath} row must be a list")
            col_count = max(col_count, len(row))

    obj_id = _make_object_id("legacy_sheet", file_id, locator_token)
    version = _normalize_pinned_version(revision)
    digest = format_sha256_digest(
        encode(
            {
                "adapter": "legacy_sheet_export",
                "file_id": file_id,
                "locator": locator_token,
                "observed_revision": revision,
                "parent_id": parent_id,
                "raw_sha256": source_sha,
            }
        )
    )
    ref = ObjectRef(
        kind="library_source",
        id=obj_id,
        version=version,
        digest=digest,
    )
    env = Envelope(
        ref=ref,
        source="legacy_drive_sheet",
        created_at_ns=created_at_ns,
        as_of_ns=min(created_at_ns, _DEFAULT_FALLBACK_AS_OF_NS),
        license=_unverified_legacy_license(derive_allowed=False),
        visibility_partition="dev",
        quality_status=COMPAT_QUALITY_TO_ENVELOPE["legacy_unverified"],
        review_state=COMPAT_REVIEW_TO_ENVELOPE["awaiting_data"],
        topics=("legacy_sheet_export" if is_sheet else "legacy_doc_export",),
        storage_relpath=f"originals/{batch_slug}/{relpath}",
    )
    canonical_old = (
        f"sheet:{file_id}:gid={doc['gid']}@{revision}"
        if is_sheet
        else f"doc:{file_id}:tab={doc['tab']}@{revision}"
    )
    return LegacyCompatRecord(
        old_refs=(canonical_old, f"legacy_source:{batch_slug}/{relpath}", relpath),
        envelope=env,
        compat_quality_status="legacy_unverified",
        compat_review_state="awaiting_data",
        adapter_kind="legacy_sheet_export",
        batch_name=batch_slug,
        source_relpaths=(relpath,),
        source_sha256_by_path={relpath: source_sha},
        live_approved=False,
        backtest_approved=False,
        is_failed_run=False,
        diagnostics={
            "file_id": file_id,
            "parent_id": parent_id,
            "observed_revision": revision,
            "title": title,
            "row_count": row_count,
            "max_columns": col_count,
        },
    )


def _classify_factor_bundle_role(relpath: str, doc: Any) -> str | None:
    fname = Path(relpath).name.lower()
    if fname in (
        "factor_registry_manifest.yaml",
        "factor_registry_manifest.yml",
        "factor_registry_manifest.json",
    ):
        return "registry_manifest"
    schema_str = ""
    if isinstance(doc, Mapping) and isinstance(doc.get("schema"), str):
        schema_str = doc["schema"].lower()
    for suffix, role in (
        ("-provenance.v1", "provenance"),
        ("-registration.v1", "registration"),
        ("-evidence.v1", "evidence"),
    ):
        if suffix in fname or schema_str.endswith(suffix):
            return role
    return None


def _extract_factor_key_and_version(
    relpath: str, doc: Mapping[str, Any], role: str
) -> tuple[str, int | str]:
    for key in ("factor_id", "id", "name", "factor_name"):
        if isinstance(doc.get(key), str) and doc[key].strip():
            raw_id = doc[key].strip()
            break
    else:
        stem = Path(relpath).stem
        for token in (
            "-provenance.v1",
            "-registration.v1",
            "-evidence.v1",
            "_provenance.v1",
            "_registration.v1",
            "_evidence.v1",
            ".v1",
        ):
            if stem.lower().endswith(token):
                stem = stem[: -len(token)]
                break
        raw_id = stem or role

    raw_ver = doc.get("version", 1)
    return _slugify_segment(raw_id, fallback="factor"), _normalize_pinned_version(
        raw_ver
    )


def _compile_legacy_factor_bundles(
    *,
    batch_slug: str,
    bundle_items: Sequence[tuple[str, bytes, Mapping[str, Any], str]],
    conflicts: list[dict[str, Any]],
    created_at_ns: int,
) -> list[LegacyCompatRecord]:
    grouped: dict[
        tuple[str, str],
        dict[str, tuple[str, bytes, Mapping[str, Any]]],
    ] = {}
    manifest_entries: list[tuple[str, bytes, Mapping[str, Any]]] = []

    disputed: set[tuple[str, str]] = set()

    def register(parts, key, role, piece):
        existing = parts.get(role)
        if existing is None:
            parts[role] = piece
        elif existing[2] != piece[2]:
            disputed.add(key)
            conflicts.append(
                {
                    "slot": [
                        "factor_definition",
                        _make_object_id("legacy_factors", key[0]),
                        key[1],
                    ],
                    "role": role,
                    "existing_batch": batch_slug,
                    "conflicting_batch": batch_slug,
                    "existing_digest": format_sha256_digest(existing[1]),
                    "conflicting_digest": format_sha256_digest(piece[1]),
                    "conflicting_relpaths": [existing[0], piece[0]],
                }
            )

    for relpath, raw_bytes, doc, role in bundle_items:
        if role == "registry_manifest":
            manifest_entries.append((relpath, raw_bytes, doc))
            continue
        f_slug, ver = _extract_factor_key_and_version(relpath, doc, role)
        key = (f_slug, str(ver))
        register(grouped.setdefault(key, {}), key, role, (relpath, raw_bytes, doc))

    records: list[LegacyCompatRecord] = []

    # Process manifest-declared factors and reconcile with sibling bundle files.
    for m_relpath, m_bytes, m_doc in manifest_entries:
        raw_factors = m_doc.get("factors", [])
        if isinstance(raw_factors, list):
            for entry in raw_factors:
                if not isinstance(entry, Mapping):
                    continue
                f_slug, ver = _extract_factor_key_and_version(
                    m_relpath, entry, "manifest"
                )
                key = (f_slug, str(ver))
                register(
                    grouped.setdefault(key, {}),
                    key,
                    "manifest_entry",
                    (m_relpath, m_bytes, entry),
                )

    for (f_slug, ver_str), parts in sorted(grouped.items()):
        if (f_slug, ver_str) in disputed:
            continue
        manifest = parts.pop("manifest_entry", None)
        relpaths: list[str] = []
        sha_map: dict[str, str] = {}
        old_refs: list[str] = [f"legacy_factor:{f_slug}@{ver_str}"]
        merged_meta: dict[str, Any] = {}
        roles_present = sorted(parts.keys())

        if manifest is not None:
            m_rel, m_raw, m_entry = manifest
            relpaths.append(m_rel)
            sha_map[m_rel] = format_sha256_digest(m_raw)
            old_refs.append(f"factor_registry_manifest:{f_slug}@{ver_str}")
            if isinstance(m_entry.get("legacy_ref"), str):
                old_refs.append(m_entry["legacy_ref"])
            merged_meta["manifest_entry"] = dict(m_entry)

        for role in roles_present:
            p_rel, p_raw, p_doc = parts[role]
            if p_rel not in relpaths:
                relpaths.append(p_rel)
            sha_map[p_rel] = format_sha256_digest(p_raw)
            old_refs.append(f"legacy_bundle:{batch_slug}/{p_rel}")
            old_refs.append(p_rel)
            if isinstance(p_doc.get("old_ref"), str):
                old_refs.append(p_doc["old_ref"])
            merged_meta[role] = dict(p_doc)

        has_prov = "provenance" in parts or "manifest_entry" in merged_meta
        has_reg = "registration" in parts or "manifest_entry" in merged_meta
        awaiting_flag = any(
            bool(d.get("awaiting_data"))
            or d.get("status") == "awaiting_data"
            or bool(d.get("data_gaps"))
            for d in merged_meta.values()
            if isinstance(d, Mapping)
        )
        is_failed = any(
            d.get("status") in ("failed", "rejected", "refuted")
            for d in merged_meta.values()
            if isinstance(d, Mapping)
        )

        if is_failed:
            compat_review = "rejected"
        elif has_prov and has_reg and not awaiting_flag:
            compat_review = "research_only"
        else:
            compat_review = "awaiting_data"

        compat_quality = (
            "provisional"
            if (has_prov and has_reg and not awaiting_flag)
            else "legacy_unverified"
        )

        ver_val = _normalize_pinned_version(ver_str)
        evidence_refs: list[ObjectRef] = []

        # If an evidence bundle exists, materialize a linked study_run ObjectRef too.
        if "evidence" in parts:
            ev_rel, ev_raw, ev_doc = parts["evidence"]
            ev_sha = format_sha256_digest(ev_raw)
            ev_digest = format_sha256_digest(
                encode(
                    {
                        "adapter": "legacy_factor_evidence",
                        "factor": f_slug,
                        "version": str(ver_val),
                        "raw_sha256": ev_sha,
                    }
                )
            )
            ev_failed = (
                ev_doc.get("status") in ("failed", "rejected", "refuted")
                or ev_doc.get("verdict") == "rejected"
            )
            ev_review = "rejected" if ev_failed else compat_review
            ev_ref = ObjectRef(
                kind="study_run",
                id=_make_object_id("legacy_factor_evidence", f_slug),
                version=ver_val,
                digest=ev_digest,
            )
            ev_env = Envelope(
                ref=ev_ref,
                source="legacy_factor_bundle",
                created_at_ns=created_at_ns,
                as_of_ns=min(created_at_ns, _DEFAULT_FALLBACK_AS_OF_NS),
                license=_unverified_legacy_license(derive_allowed=False),
                visibility_partition="dev",
                quality_status=COMPAT_QUALITY_TO_ENVELOPE[compat_quality],
                review_state=COMPAT_REVIEW_TO_ENVELOPE[ev_review],
                topics=("legacy_factor_evidence",),
                storage_relpath=f"originals/{batch_slug}/{ev_rel}",
            )
            records.append(
                LegacyCompatRecord(
                    old_refs=(f"legacy_evidence:{f_slug}@{ver_str}", ev_rel),
                    envelope=ev_env,
                    compat_quality_status=compat_quality,
                    compat_review_state=ev_review,
                    adapter_kind="legacy_factor_evidence",
                    batch_name=batch_slug,
                    source_relpaths=(ev_rel,),
                    source_sha256_by_path={ev_rel: ev_sha},
                    live_approved=False,
                    backtest_approved=False,
                    is_failed_run=bool(ev_failed),
                    diagnostics={"factor_slug": f_slug, "schema": ev_doc.get("schema")},
                )
            )
            evidence_refs.append(ev_ref)

        factor_digest = format_sha256_digest(
            encode(
                {
                    "adapter": "legacy_factor_bundle",
                    "factor": f_slug,
                    "version": str(ver_val),
                    "roles": roles_present,
                    "component_digests": sorted(sha_map.values()),
                }
            )
        )
        factor_ref = ObjectRef(
            kind="factor_definition",
            id=_make_object_id("legacy_factors", f_slug),
            version=ver_val,
            digest=factor_digest,
        )
        primary_rel = relpaths[0]
        factor_env = Envelope(
            ref=factor_ref,
            source="legacy_factor_bundle",
            created_at_ns=created_at_ns,
            as_of_ns=min(created_at_ns, _DEFAULT_FALLBACK_AS_OF_NS),
            license=_unverified_legacy_license(derive_allowed=False),
            visibility_partition="dev",
            quality_status=COMPAT_QUALITY_TO_ENVELOPE[compat_quality],
            review_state=COMPAT_REVIEW_TO_ENVELOPE[compat_review],
            outputs=tuple(evidence_refs),
            topics=("legacy_custom_factor",),
            storage_relpath=f"originals/{batch_slug}/{primary_rel}",
        )
        unique_old_refs = tuple(dict.fromkeys(old_refs))
        records.append(
            LegacyCompatRecord(
                old_refs=unique_old_refs,
                envelope=factor_env,
                compat_quality_status=compat_quality,
                compat_review_state=compat_review,
                adapter_kind="legacy_factor_bundle",
                batch_name=batch_slug,
                source_relpaths=tuple(relpaths),
                source_sha256_by_path=sha_map,
                live_approved=False,
                backtest_approved=False,
                is_failed_run=is_failed,
                diagnostics={
                    "roles_present": roles_present,
                    "has_manifest_entry": manifest is not None,
                },
            )
        )
    return records


def _is_standalone_card_json(doc: Any) -> bool:
    if not isinstance(doc, Mapping):
        return False
    return isinstance(doc.get("research_id"), str) and (
        "hypothesis" in doc or "template" in doc
    )


def _read_legacy_card(
    *,
    batch_slug: str,
    relpath: str,
    raw_bytes: bytes,
    doc: Mapping[str, Any],
    source_refs_by_hint: Mapping[str, ObjectRef],
    card_index: int | None,
    created_at_ns: int,
) -> LegacyCompatRecord:
    source_sha = format_sha256_digest(raw_bytes)
    research_id = str(doc["research_id"]).strip()
    version = _normalize_pinned_version(doc.get("version", 1))
    raw_status = str(doc.get("status", "awaiting_data")).strip().lower()
    has_study_scope = isinstance(doc.get("study_scope"), Mapping)
    has_gaps = bool(doc.get("data_gaps"))

    is_failed = raw_status in ("refuted", "rejected", "failed")
    if is_failed:
        compat_review = "rejected"
        compat_quality = "provisional"
    elif raw_status == "historical" and has_study_scope and not has_gaps:
        compat_review = "research_only"
        compat_quality = "provisional"
    else:
        compat_review = "awaiting_data"
        compat_quality = "legacy_unverified"

    deps: list[ObjectRef] = []
    for list_key in ("documents", "tables", "sources"):
        items = doc.get(list_key)
        if isinstance(items, list):
            for token in items:
                if isinstance(token, str) and token in source_refs_by_hint:
                    deps.append(source_refs_by_hint[token])

    as_of_ns = _DEFAULT_FALLBACK_AS_OF_NS
    if doc.get("as_of_ns") is not None and str(doc["as_of_ns"]).isdecimal():
        as_of_ns = min(created_at_ns, unix_nanos(int(str(doc["as_of_ns"]))))

    instruments: list[str] = []
    scope = doc.get("study_scope")
    if isinstance(scope, Mapping) and isinstance(scope.get("instrument"), str):
        inst = scope["instrument"].strip().upper()
        if _INSTRUMENT_TOKEN_RE.fullmatch(inst):
            instruments.append(inst)

    card_digest = format_sha256_digest(
        encode(
            {
                "adapter": "legacy_card_json",
                "research_id": research_id,
                "version": str(version),
                "card": dict(doc),
            }
        )
    )
    ref = ObjectRef(
        kind="library_card",
        id=_make_object_id("cards", research_id),
        version=version,
        digest=card_digest,
    )
    env = Envelope(
        ref=ref,
        source="legacy_drive_card",
        created_at_ns=created_at_ns,
        as_of_ns=as_of_ns,
        license=_unverified_legacy_license(derive_allowed=False),
        visibility_partition="dev",
        quality_status=COMPAT_QUALITY_TO_ENVELOPE[compat_quality],
        review_state=COMPAT_REVIEW_TO_ENVELOPE[compat_review],
        dependencies=tuple(deps),
        instruments=tuple(instruments),
        topics=("legacy_research_card",),
        storage_relpath=f"originals/{batch_slug}/{relpath}",
    )
    locator = relpath if card_index is None else f"{relpath}#card-{card_index}"
    old_refs: list[str] = [
        f"card:{research_id}@v{version}",
        f"legacy_card:{batch_slug}/{locator}",
        locator,
    ]
    if isinstance(doc.get("card_digest"), str):
        old_refs.append(f"card_digest:{doc['card_digest']}")
    return LegacyCompatRecord(
        old_refs=tuple(dict.fromkeys(old_refs)),
        envelope=env,
        compat_quality_status=compat_quality,
        compat_review_state=compat_review,
        adapter_kind="legacy_card",
        batch_name=batch_slug,
        source_relpaths=(relpath,),
        source_sha256_by_path={relpath: source_sha},
        live_approved=False,
        backtest_approved=False,
        is_failed_run=is_failed,
        diagnostics={
            "research_id": research_id,
            "legacy_status": raw_status,
            "study_scope_present": has_study_scope,
        },
    )


def _detect_strategy_sibling_folder(relpath: str) -> str | None:
    for part in Path(relpath).parts[:-1]:
        if part in STRATEGY_SIBLING_DIRS:
            return part
    return None


def _read_strategy_sibling_artifact(
    *,
    batch_slug: str,
    relpath: str,
    folder_name: str,
    raw_bytes: bytes,
    doc: Any,
    template_refs_by_id: Mapping[str, ObjectRef],
    created_at_ns: int,
) -> LegacyCompatRecord:
    source_sha = format_sha256_digest(raw_bytes)
    kind, default_quality, default_review, topic = STRATEGY_SIBLING_DIRS[folder_name]
    meta = doc if isinstance(doc, Mapping) else {"raw_value": doc}

    if kind == "backtest_report":
        id_candidate = (
            meta.get("run_id")
            or meta.get("report_id")
            or meta.get("backtest_id")
            or meta.get("id")
            or Path(relpath).stem
        )
    elif kind == "strategy_binding":
        id_candidate = (
            meta.get("binding_id")
            or meta.get("seat_id")
            or meta.get("id")
            or meta.get("strategy_id")
            or Path(relpath).stem
        )
    else:
        id_candidate = (
            meta.get("template_id")
            or meta.get("strategy_id")
            or meta.get("id")
            or Path(relpath).stem
        )
    raw_id = str(id_candidate).strip()
    version = _normalize_pinned_version(meta.get("version", 1))
    status_str = str(meta.get("status", "")).strip().lower()
    is_failed = status_str in ("failed", "error", "rejected", "aborted", "refuted")

    compat_review = "rejected" if is_failed else default_review
    compat_quality = default_quality

    deps: list[ObjectRef] = []
    tmpl_hint = meta.get("template_id") or meta.get("template_ref")
    if (
        kind != "strategy_template"
        and isinstance(tmpl_hint, str)
        and _slugify_segment(tmpl_hint) in template_refs_by_id
    ):
        deps.append(template_refs_by_id[_slugify_segment(tmpl_hint)])

    instruments: list[str] = []
    for inst_field in ("instruments", "symbols", "tickers"):
        raw_insts = meta.get(inst_field)
        if isinstance(raw_insts, list):
            for item in raw_insts:
                tok = str(item).strip().upper()
                if _INSTRUMENT_TOKEN_RE.fullmatch(tok):
                    instruments.append(tok)

    digest = format_sha256_digest(
        encode(
            {
                "adapter": "strategy_sibling",
                "folder": folder_name,
                "kind": kind,
                "id": raw_id,
                "version": str(version),
                "raw_sha256": source_sha,
            }
        )
    )
    obj_id = _make_object_id("strategies", topic, raw_id)
    ref = ObjectRef(
        kind=kind,
        id=obj_id,
        version=version,
        digest=digest,
    )
    env = Envelope(
        ref=ref,
        source="legacy_drive_strategy",
        created_at_ns=created_at_ns,
        as_of_ns=min(created_at_ns, _DEFAULT_FALLBACK_AS_OF_NS),
        license=_unverified_legacy_license(derive_allowed=False),
        visibility_partition="dev",
        quality_status=COMPAT_QUALITY_TO_ENVELOPE[compat_quality],
        review_state=COMPAT_REVIEW_TO_ENVELOPE[compat_review],
        dependencies=tuple(deps),
        instruments=tuple(sorted(set(instruments)))[:64],
        topics=(topic,),
        storage_relpath=f"originals/{batch_slug}/{relpath}",
    )
    old_refs = (
        f"strategy:{folder_name}/{raw_id}@v{version}",
        f"{batch_slug}/{relpath}",
        relpath,
    )
    return LegacyCompatRecord(
        old_refs=tuple(dict.fromkeys(old_refs)),
        envelope=env,
        compat_quality_status=compat_quality,
        compat_review_state=compat_review,
        adapter_kind=f"strategy_sibling:{folder_name}",
        batch_name=batch_slug,
        source_relpaths=(relpath,),
        source_sha256_by_path={relpath: source_sha},
        live_approved=False,
        backtest_approved=False,
        is_failed_run=is_failed,
        diagnostics={
            "sibling_directory": folder_name,
            "legacy_status": status_str or "unspecified",
            "execution_enabled": False,
        },
    )


def scan_legacy_drive_roots(
    source_roots: Sequence[Path],
    *,
    created_at_ns: int | None = None,
) -> MigrationScanResult:
    """Compatibly read legacy Drive batch directories strictly read-only without mutation."""
    if not source_roots:
        raise DriveMigrationError("At least one --source-root directory is required")
    now_ns = unix_nanos(time_ns() if created_at_ns is None else created_at_ns)

    resolved_roots: list[tuple[str, Path]] = []
    seen_slugs: set[str] = set()
    fingerprints_before: dict[str, str] = {}

    for idx, raw_root in enumerate(source_roots):
        root = Path(raw_root).resolve(strict=True)
        fp = _fingerprint_source_tree(root)
        base_slug = _slugify_segment(root.name, fallback=f"batch_{idx}")
        slug, suffix = base_slug, idx
        while slug in seen_slugs:
            slug = f"{base_slug}_{suffix}"
            suffix += 1
        seen_slugs.add(slug)
        resolved_roots.append((slug, root))
        fingerprints_before[root.as_posix()] = fp

    conflicts: list[dict[str, Any]] = []
    all_candidate_records: list[LegacyCompatRecord] = []
    all_source_files: list[tuple[str, Path, str, str]] = []

    for batch_slug, root in resolved_roots:
        files_in_root: list[tuple[str, Path, bytes]] = []
        for file_path in sorted(root.rglob("*")):
            if not file_path.is_file():
                continue
            rel = file_path.relative_to(root).as_posix()
            raw = file_path.read_bytes()
            file_sha = format_sha256_digest(raw)
            all_source_files.append((batch_slug, file_path, rel, file_sha))
            files_in_root.append((rel, file_path, raw))

        source_refs_by_hint: dict[str, ObjectRef] = {}
        factor_bundle_items: list[tuple[str, bytes, Mapping[str, Any], str]] = []
        deferred_cards: list[tuple[str, bytes, Mapping[str, Any], int | None]] = []
        view_inputs: list[tuple[str, str]] = []
        strategy_templates_raw: list[tuple[str, str, bytes, Any]] = []
        strategy_dependents_raw: list[tuple[str, str, bytes, Any]] = []

        for rel, _fpath, raw in files_in_root:
            suffix = Path(rel).suffix.lower()
            strat_folder = _detect_strategy_sibling_folder(rel)
            if strat_folder is not None:
                if suffix in (".json", ".yaml", ".yml"):
                    doc = parse_safe_yaml_or_json(raw)
                elif suffix == ".csv":
                    doc = {"csv_relpath": rel}
                else:
                    doc = {"text_preview_len": len(raw)}
                if strat_folder == "模板":
                    strategy_templates_raw.append((rel, strat_folder, raw, doc))
                else:
                    strategy_dependents_raw.append((rel, strat_folder, raw, doc))
                continue

            if suffix == ".csv":
                rec = _read_legacy_csv(
                    batch_slug=batch_slug,
                    relpath=rel,
                    raw_bytes=raw,
                    created_at_ns=now_ns,
                )
                all_candidate_records.append(rec)
                source_refs_by_hint[Path(rel).stem] = rec.envelope.ref
                source_refs_by_hint[rel] = rec.envelope.ref
                continue

            if suffix not in (".json", ".yaml", ".yml"):
                continue

            doc = parse_safe_yaml_or_json(raw)
            factor_role = _classify_factor_bundle_role(rel, doc)
            if factor_role is not None and isinstance(doc, Mapping):
                factor_bundle_items.append((rel, raw, doc, factor_role))
                continue

            if _is_sheet_export_json(doc):
                assert isinstance(doc, Mapping)
                rec = _read_legacy_sheet_export(
                    batch_slug=batch_slug,
                    relpath=rel,
                    raw_bytes=raw,
                    doc=doc,
                    created_at_ns=now_ns,
                )
                all_candidate_records.append(rec)
                source_refs_by_hint[Path(rel).stem] = rec.envelope.ref
                source_refs_by_hint[rel] = rec.envelope.ref
                source_refs_by_hint[str(doc["title"])] = rec.envelope.ref
                continue

            if _is_standalone_card_json(doc):
                assert isinstance(doc, Mapping)
                deferred_cards.append((rel, raw, doc, None))
                continue

            # Support legacy batch manifest.json containing inline "cards".
            if (
                isinstance(doc, Mapping)
                and doc.get("schema") == "library-sources.v2"
                and isinstance(doc.get("cards"), list)
            ):
                if isinstance(doc.get("sources"), list):
                    for s_spec in doc["sources"]:
                        if (
                            isinstance(s_spec, Mapping)
                            and isinstance(s_spec.get("input"), str)
                            and isinstance(s_spec.get("views"), list)
                        ):
                            for view in s_spec["views"]:
                                if isinstance(view, Mapping) and isinstance(
                                    view.get("id"), str
                                ):
                                    view_inputs.append((view["id"], s_spec["input"]))
                for c_idx, card_obj in enumerate(doc["cards"]):
                    if _is_standalone_card_json(card_obj):
                        deferred_cards.append((rel, raw, card_obj, c_idx))

        for alias, in_rel in view_inputs:
            target = source_refs_by_hint.get(in_rel)
            if (
                target is not None
                and source_refs_by_hint.setdefault(alias, target) != target
            ):
                raise DriveMigrationError(f"Ambiguous source view: {alias}")
        if factor_bundle_items:
            all_candidate_records.extend(
                _compile_legacy_factor_bundles(
                    batch_slug=batch_slug,
                    bundle_items=factor_bundle_items,
                    conflicts=conflicts,
                    created_at_ns=now_ns,
                )
            )

        for rel, raw, card_doc, card_index in deferred_cards:
            rec = _read_legacy_card(
                batch_slug=batch_slug,
                relpath=rel,
                card_index=card_index,
                raw_bytes=raw,
                doc=card_doc,
                source_refs_by_hint=source_refs_by_hint,
                created_at_ns=now_ns,
            )
            all_candidate_records.append(rec)

        template_refs_by_id: dict[str, ObjectRef] = {}
        for rel, strat_folder, raw, doc in strategy_templates_raw:
            rec = _read_strategy_sibling_artifact(
                batch_slug=batch_slug,
                relpath=rel,
                folder_name=strat_folder,
                raw_bytes=raw,
                doc=doc,
                template_refs_by_id=template_refs_by_id,
                created_at_ns=now_ns,
            )
            all_candidate_records.append(rec)
            raw_tid = (
                str(doc.get("template_id") or doc.get("id") or Path(rel).stem)
                if isinstance(doc, Mapping)
                else Path(rel).stem
            )
            template_refs_by_id[_slugify_segment(raw_tid)] = rec.envelope.ref

        for rel, strat_folder, raw, doc in strategy_dependents_raw:
            rec = _read_strategy_sibling_artifact(
                batch_slug=batch_slug,
                relpath=rel,
                folder_name=strat_folder,
                raw_bytes=raw,
                doc=doc,
                template_refs_by_id=template_refs_by_id,
                created_at_ns=now_ns,
            )
            all_candidate_records.append(rec)

    # Verify zero source mutation immediately after reading!
    for _, root in resolved_roots:
        after_fp = _fingerprint_source_tree(root)
        if after_fp != fingerprints_before[root.as_posix()]:
            raise SourceMutationError(f"Source directory changed during scan: {root}")

    # Build CatalogIndex, deduplicating identical digests and recording version conflicts.
    catalog = CatalogIndex()
    accepted_by_slot: dict[tuple[str, str, str], LegacyCompatRecord] = {}
    duplicates: list[dict[str, Any]] = []
    old_to_new_map: dict[str, dict[str, Any]] = {}
    failed_runs: list[dict[str, Any]] = []

    for rec in all_candidate_records:
        slot = rec.envelope.ref.identity_slot
        prior = accepted_by_slot.get(slot)
        if prior is not None:
            if (
                prior.envelope.ref.digest == rec.envelope.ref.digest
                and prior.envelope.dependencies == rec.envelope.dependencies
            ):
                duplicates.append(
                    {
                        "slot": list(slot),
                        "digest": rec.envelope.ref.digest,
                        "kept_batch": prior.batch_name,
                        "duplicate_batch": rec.batch_name,
                        "duplicate_relpaths": list(rec.source_relpaths),
                    }
                )
                for old_ref in rec.old_refs:
                    old_to_new_map[old_ref] = {
                        "new_ref": prior.envelope.ref.to_dict(),
                        "canonical_uri": prior.envelope.ref.canonical_uri,
                        "quality_status": prior.compat_quality_status,
                        "review_state": prior.compat_review_state,
                        "deduplicated": True,
                    }
                continue
            conflicts.append(
                {
                    "slot": list(slot),
                    "existing_digest": prior.envelope.ref.digest,
                    "existing_batch": prior.batch_name,
                    "conflicting_digest": rec.envelope.ref.digest,
                    "conflicting_batch": rec.batch_name,
                    "conflicting_relpaths": list(rec.source_relpaths),
                }
            )
            continue

        try:
            catalog.register(rec.envelope)
        except VersionConflictError as exc:
            conflicts.append(
                {
                    "slot": list(slot),
                    "error": str(exc),
                    "conflicting_batch": rec.batch_name,
                }
            )
            continue

        accepted_by_slot[slot] = rec
        for old_ref in rec.old_refs:
            old_to_new_map[old_ref] = {
                "new_ref": rec.envelope.ref.to_dict(),
                "canonical_uri": rec.envelope.ref.canonical_uri,
                "quality_status": rec.compat_quality_status,
                "review_state": rec.compat_review_state,
                "deduplicated": False,
            }
        if rec.is_failed_run:
            failed_runs.append(
                {
                    "ref": rec.envelope.ref.to_dict(),
                    "batch_name": rec.batch_name,
                    "adapter_kind": rec.adapter_kind,
                    "source_relpaths": list(rec.source_relpaths),
                    "review_state": rec.compat_review_state,
                }
            )

    ordered_records = tuple(accepted_by_slot[slot] for slot in sorted(accepted_by_slot))
    sorted_old_map = {k: old_to_new_map[k] for k in sorted(old_to_new_map)}
    return MigrationScanResult(
        records=ordered_records,
        catalog=catalog,
        old_to_new_map=sorted_old_map,
        duplicates=tuple(duplicates),
        conflicts=tuple(conflicts),
        failed_runs=tuple(failed_runs),
        source_files=tuple(all_source_files),
        source_fingerprints=fingerprints_before,
    )


def build_category_manifests(
    scan: MigrationScanResult,
) -> dict[str, dict[str, Any]]:
    """Build rebuildable per-category manifests across all 7 canonical research categories."""
    manifests: dict[str, dict[str, Any]] = {}
    for category in LOGICAL_CATEGORIES:
        cat_records = [
            rec.to_dict()
            for rec in scan.records
            if OBJECT_CATEGORY_BY_KIND[rec.envelope.ref.kind] == category
        ]
        body = {
            "schema_version": CATEGORY_MANIFEST_SCHEMA,
            "category": category,
            "count": len(cat_records),
            "objects": cat_records,
        }
        body["manifest_digest"] = format_sha256_digest(encode(body))
        manifests[category] = body
    return manifests


def build_lineage_index_dict(scan: MigrationScanResult) -> dict[str, Any]:
    """Compile rebuildable lineage-index.v1 wrapping CatalogIndex and old->new mappings."""
    edges: list[dict[str, Any]] = []
    for env in scan.catalog.all_envelopes():
        for dep in env.dependencies:
            edges.append(
                {
                    "edge_type": "depends_on",
                    "from": env.ref.to_dict(),
                    "to": dep.to_dict(),
                }
            )
        for out in env.outputs:
            edges.append(
                {
                    "edge_type": "produces",
                    "from": env.ref.to_dict(),
                    "to": out.to_dict(),
                }
            )

    dangling = [
        {"owner": owner.to_dict(), "missing": missing.to_dict()}
        for owner, missing in scan.catalog.detect_dangling_refs()
    ]
    cycles = [[ref.to_dict() for ref in cyc] for cyc in scan.catalog.detect_cycles()]
    holdout_leaks = [
        {"consumer": c.to_dict(), "holdout_dep": h.to_dict()}
        for c, h in scan.catalog.detect_holdout_leaks()
    ]

    payload: dict[str, Any] = {
        "schema_version": LINEAGE_INDEX_SCHEMA,
        "catalog_manifest": scan.catalog.to_manifest_dict(),
        "old_to_new_map": scan.old_to_new_map,
        "lineage_edges": edges,
        "failed_runs": list(scan.failed_runs),
        "duplicates": list(scan.duplicates),
        "conflicts": list(scan.conflicts),
        "integrity": {
            "dangling_refs": dangling,
            "cycles": cycles,
            "holdout_leaks": holdout_leaks,
        },
    }
    payload["lineage_digest"] = format_sha256_digest(encode(payload))
    return payload


def summarize_counts(scan: MigrationScanResult) -> dict[str, Any]:
    by_category: dict[str, int] = {cat: 0 for cat in LOGICAL_CATEGORIES}
    by_kind: dict[str, int] = {}
    by_review: dict[str, int] = {}
    by_quality: dict[str, int] = {}

    for rec in scan.records:
        kind = rec.envelope.ref.kind
        cat = OBJECT_CATEGORY_BY_KIND[kind]
        by_category[cat] = by_category.get(cat, 0) + 1
        by_kind[kind] = by_kind.get(kind, 0) + 1
        by_review[rec.compat_review_state] = (
            by_review.get(rec.compat_review_state, 0) + 1
        )
        by_quality[rec.compat_quality_status] = (
            by_quality.get(rec.compat_quality_status, 0) + 1
        )

    return {
        "source_files": len(scan.source_files),
        "migrated_objects": len(scan.records),
        "old_ref_mappings": len(scan.old_to_new_map),
        "duplicates": len(scan.duplicates),
        "conflicts": len(scan.conflicts),
        "failed_runs_preserved": len(scan.failed_runs),
        "by_category": dict(sorted(by_category.items())),
        "by_kind": dict(sorted(by_kind.items())),
        "by_review_state": dict(sorted(by_review.items())),
        "by_quality_status": dict(sorted(by_quality.items())),
    }


def _assert_staged_disjoint_from_sources(
    staged_root: Path, source_roots: Sequence[Path]
) -> None:
    resolved_staged = staged_root.resolve()
    for src in source_roots:
        resolved_src = Path(src).resolve()
        if (
            resolved_staged == resolved_src
            or resolved_staged.is_relative_to(resolved_src)
            or resolved_src.is_relative_to(resolved_staged)
        ):
            raise SourceMutationError(
                f"Isolated staged root {resolved_staged} must not overlap source root {resolved_src}"
            )


def _read_active_pointer(staged_root: Path) -> dict[str, Any] | None:
    pointer_path = staged_root / "active_pointer.v1.json"
    if not pointer_path.exists():
        return None
    if pointer_path.is_symlink():
        raise StagedVerificationError("active_pointer.v1.json cannot be a symlink")
    raw = decode(pointer_path.read_bytes())
    if not isinstance(raw, dict) or raw.get("schema_version") != ACTIVE_POINTER_SCHEMA:
        raise StagedVerificationError("Invalid active_pointer.v1.json schema")
    return raw


def _read_pointer_history(staged_root: Path) -> list[dict[str, Any]]:
    history_path = staged_root / "pointer_history.v1.json"
    if not history_path.exists():
        return []
    raw = decode(history_path.read_bytes())
    if (
        not isinstance(raw, dict)
        or raw.get("schema_version") != POINTER_HISTORY_SCHEMA
        or not isinstance(raw.get("transitions"), list)
    ):
        raise StagedVerificationError("Invalid pointer_history.v1.json")
    return [dict(item) for item in raw["transitions"]]


def _write_pointer_transition(
    staged_root: Path,
    *,
    new_release_id: str | None,
    new_lineage_digest: str | None,
    previous_release_id: str | None,
    action: str,
) -> None:
    now_ns = time_ns()
    pointer_doc = {
        "schema_version": ACTIVE_POINTER_SCHEMA,
        "active_release_id": new_release_id,
        "previous_release_id": previous_release_id,
        "lineage_digest": new_lineage_digest,
        "updated_at_ns": now_ns,
        "last_action": action,
    }
    transitions = _read_pointer_history(staged_root)
    transitions.append(
        {
            "action": action,
            "from_release_id": previous_release_id,
            "to_release_id": new_release_id,
            "lineage_digest": new_lineage_digest,
            "at_ns": now_ns,
        }
    )
    history_doc = {
        "schema_version": POINTER_HISTORY_SCHEMA,
        "transitions": transitions,
    }
    _atomic_write_bytes(staged_root / "pointer_history.v1.json", encode(history_doc))
    _atomic_write_bytes(staged_root / "active_pointer.v1.json", encode(pointer_doc))


def _compat_path(ref: ObjectRef, *, legacy: bool = False) -> str:
    # @ cannot occur in a validated object-id segment. The old __ mapping
    # was ambiguous when a segment contained literal underscores.
    safe_id = ref.id.replace("/", "__" if legacy else "@")
    return f"objects/{ref.kind}/{safe_id}/{ref.version_key}/compat-record.v1.json"


def stage_isolated_migration(
    source_roots: Sequence[Path],
    staged_root: Path,
    *,
    release_id: str | None = None,
    created_at_ns: int | None = None,
) -> tuple[str, dict[str, Any]]:
    """Copy originals + canonical envelopes/manifests into an isolated release directory."""
    _assert_staged_disjoint_from_sources(staged_root, source_roots)
    scan = scan_legacy_drive_roots(source_roots, created_at_ns=created_at_ns)
    lineage_dict = build_lineage_index_dict(scan)
    category_manifests = build_category_manifests(scan)

    short_hash = lineage_dict["lineage_digest"][7:19]
    resolved_release_id = (
        _slugify_segment(release_id, fallback="rel")
        if release_id is not None
        else f"rel_{time_ns()}_{short_hash}"
    )

    staged_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    release_dir = staged_root.resolve() / "releases" / resolved_release_id
    if release_dir.exists():
        raise DriveMigrationError(
            f"Staged release directory already exists: {resolved_release_id}"
        )
    release_dir.mkdir(mode=0o700, parents=True, exist_ok=False)

    file_digests: dict[str, str] = {}

    # 1. Preserve every original legacy file byte-for-byte under originals/<batch>/<relpath>.
    for batch_slug, src_abs, relpath, expected_sha in scan.source_files:
        dest_rel = f"originals/{batch_slug}/{relpath}"
        if dest_rel in file_digests:
            raise StagedVerificationError(f"Repeated original path: {dest_rel}")
        dest_path = release_dir / dest_rel
        dest_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        shutil.copyfile(src_abs, dest_path)
        os.chmod(dest_path, 0o600)
        copied_sha = format_sha256_digest(dest_path.read_bytes())
        if copied_sha != expected_sha:
            raise StagedVerificationError(
                f"SHA-256 mismatch while staging original {dest_rel}"
            )
        file_digests[dest_rel] = copied_sha

    # 2. Write normalized per-object envelopes.
    for rec in scan.records:
        ref = rec.envelope.ref
        rec_rel = _compat_path(ref)
        if rec_rel in file_digests:
            raise StagedVerificationError(f"Repeated object path: {rec_rel}")
        rec_bytes = encode(rec.to_dict())
        _atomic_write_bytes(release_dir / rec_rel, rec_bytes)
        file_digests[rec_rel] = format_sha256_digest(rec_bytes)

    # 3. Write rebuildable per-category manifests.
    for category, cat_doc in sorted(category_manifests.items()):
        cat_rel = f"categories/{category}/manifest.v1.json"
        cat_bytes = encode(cat_doc)
        _atomic_write_bytes(release_dir / cat_rel, cat_bytes)
        file_digests[cat_rel] = format_sha256_digest(cat_bytes)

    # 4. Write CatalogIndex (object-catalog.v1) + lineage-index.v1 + old->new map.
    catalog_bytes = encode(scan.catalog.to_manifest_dict())
    _atomic_write_bytes(release_dir / "catalog/object-catalog.v1.json", catalog_bytes)
    file_digests["catalog/object-catalog.v1.json"] = format_sha256_digest(catalog_bytes)

    lineage_bytes = encode(lineage_dict)
    _atomic_write_bytes(release_dir / "catalog/lineage-index.v1.json", lineage_bytes)
    file_digests["catalog/lineage-index.v1.json"] = format_sha256_digest(lineage_bytes)

    map_bytes = encode(scan.old_to_new_map)
    _atomic_write_bytes(release_dir / "mappings/old-to-new-refs.v1.json", map_bytes)
    file_digests["mappings/old-to-new-refs.v1.json"] = format_sha256_digest(map_bytes)

    checksum_manifest = {
        "release_id": resolved_release_id,
        "lineage_digest": lineage_dict["lineage_digest"],
        "source_fingerprints": scan.source_fingerprints,
        "original_count": len(scan.source_files),
        "object_path_encoding": "at-separator",
        "files": dict(sorted(file_digests.items())),
    }
    _atomic_write_bytes(release_dir / "checksums.v1.json", encode(checksum_manifest))

    # Re-verify source directories remained 100% untouched after staging!
    for src in source_roots:
        resolved_src = Path(src).resolve()
        if (
            _fingerprint_source_tree(resolved_src)
            != scan.source_fingerprints[resolved_src.as_posix()]
        ):
            raise SourceMutationError(
                f"Source directory mutated during staging: {resolved_src}"
            )

    verified_ok, verify_errors = verify_staged_release(
        staged_root,
        release_id=resolved_release_id,
        source_roots=source_roots,
        allow_conflicts=True,
    )
    active_ptr = _read_active_pointer(staged_root)
    report = {
        "schema_version": MIGRATION_REPORT_SCHEMA,
        "status": "staged",
        "staged_release_id": resolved_release_id,
        "active_release_id": None
        if active_ptr is None
        else active_ptr.get("active_release_id"),
        "previous_release_id": None
        if active_ptr is None
        else active_ptr.get("previous_release_id"),
        "lineage_digest": lineage_dict["lineage_digest"],
        "sha256_verified": verified_ok,
        "verification_errors": verify_errors,
        "counts": summarize_counts(scan),
        "old_to_new_map": scan.old_to_new_map,
        "duplicates": list(scan.duplicates),
        "conflicts": list(scan.conflicts),
        "failed_runs": list(scan.failed_runs),
    }
    _atomic_write_bytes(release_dir / "report.v1.json", encode(report))
    return resolved_release_id, report


def _select_target_release_id(staged_root: Path, release_id: str | None) -> str:
    if release_id is not None:
        return release_id
    active = _read_active_pointer(staged_root)
    if active is not None and isinstance(active.get("active_release_id"), str):
        return str(active["active_release_id"])
    releases_dir = staged_root / "releases"
    if not releases_dir.is_dir():
        raise StagedVerificationError(f"No staged releases found under {staged_root}")
    candidates = sorted(
        p.name for p in releases_dir.iterdir() if p.is_dir() and not p.is_symlink()
    )
    if not candidates:
        raise StagedVerificationError(f"No staged releases found under {releases_dir}")
    return candidates[-1]


def verify_staged_release(
    staged_root: Path,
    *,
    release_id: str | None = None,
    source_roots: Sequence[Path] = (),
    allow_conflicts: bool = False,
) -> tuple[bool, list[str]]:
    """Independently re-verify every file SHA-256, rebuild CatalogIndex, and enforce safety rules."""
    errors: list[str] = []
    try:
        target_rel_id = _select_target_release_id(staged_root, release_id)
    except Exception as exc:
        return False, [str(exc)]

    release_dir = staged_root.resolve() / "releases" / target_rel_id
    checksums_path = release_dir / "checksums.v1.json"
    if not release_dir.is_dir() or not checksums_path.is_file():
        return False, [
            f"Missing staged release or checksums.v1.json for {target_rel_id}"
        ]

    try:
        checksum_doc = decode(checksums_path.read_bytes())
    except Exception as exc:
        return False, [f"Corrupt checksums.v1.json: {exc}"]

    if not isinstance(checksum_doc, dict) or not isinstance(
        checksum_doc.get("files"), dict
    ):
        return False, ["Invalid checksums.v1.json structure"]

    # 1. Verify SHA-256 of every tracked original, object envelope, category manifest, and catalog.
    for relpath, expected_sha in sorted(checksum_doc["files"].items()):
        fpath = release_dir / str(relpath)
        if not fpath.is_file() or fpath.is_symlink():
            errors.append(f"Missing or symlinked staged file: {relpath}")
            continue
        actual_sha = format_sha256_digest(fpath.read_bytes())
        if actual_sha != expected_sha:
            errors.append(
                f"SHA-256 mismatch on {relpath}: expected {expected_sha}, got {actual_sha}"
            )

    files = checksum_doc["files"]
    original_count = sum(path.startswith("originals/") for path in files)
    if checksum_doc.get("original_count", original_count) != original_count:
        errors.append("Staged original count mismatch")
    # 2. Rebuild CatalogIndex from scratch and verify lineage-index.v1 integrity.
    lineage_path = release_dir / "catalog/lineage-index.v1.json"
    catalog_path = release_dir / "catalog/object-catalog.v1.json"
    if lineage_path.is_file() and catalog_path.is_file():
        try:
            rebuilt_catalog = CatalogIndex.from_manifest_dict(
                decode(catalog_path.read_bytes())
            )
            lineage_doc = decode(lineage_path.read_bytes())
            if not isinstance(lineage_doc, dict):
                errors.append("Invalid lineage-index.v1.json root")
            else:
                declared_ld = str(lineage_doc.get("lineage_digest", ""))
                check_prefixed_sha256(declared_ld, field_name="lineage_digest")
                copy_without_digest = {
                    k: v for k, v in lineage_doc.items() if k != "lineage_digest"
                }
                if format_sha256_digest(encode(copy_without_digest)) != declared_ld:
                    errors.append("lineage-index.v1.json digest verification failed")
                if not allow_conflicts and lineage_doc.get("conflicts"):
                    errors.append(
                        f"Unresolved version conflicts present: {len(lineage_doc['conflicts'])}"
                    )
            if rebuilt_catalog.detect_cycles():
                errors.append("Directed cycle detected in rebuilt CatalogIndex")
            if rebuilt_catalog.detect_holdout_leaks():
                errors.append("Holdout leak detected in rebuilt CatalogIndex")
            legacy = "object_path_encoding" not in checksum_doc
            expected_paths = set()
            for env in rebuilt_catalog.all_envelopes():
                rel = _compat_path(env.ref, legacy=legacy)
                if rel in expected_paths or rel not in files:
                    errors.append(f"Missing or shared staged object path: {rel}")
                    continue
                expected_paths.add(rel)
                record = decode((release_dir / rel).read_bytes())
                if (
                    record["new_ref"] != env.ref.to_dict()
                    or record["envelope"] != env.to_dict()
                ):
                    errors.append(f"Object differs from registered identity: {rel}")
                sources = record["source_sha256_by_path"]
                if set(sources) != set(record["source_relpaths"]):
                    errors.append(f"Incomplete source digests: {rel}")
                for source, digest in sources.items():
                    original = f"originals/{record['batch_name']}/{source}"
                    if files.get(original) != digest:
                        errors.append(f"Object source digest mismatch: {rel}")
                if env.review_state in FORBIDDEN_ELEVATED_STATES:
                    errors.append(
                        f"Forbidden elevated review_state on {env.ref.canonical_uri}"
                    )
        except Exception as exc:
            errors.append(f"CatalogIndex rebuild verification failed: {exc}")
    else:
        errors.append("Missing catalog/object-catalog.v1.json or lineage-index.v1.json")

    # 3. Verify legacy CSV & Sheet objects kept strict legacy_unverified / awaiting_data tags.
    objects_dir = release_dir / "objects"
    if objects_dir.is_dir():
        for rec_file in sorted(objects_dir.rglob("compat-record.v1.json")):
            try:
                rec_doc = decode(rec_file.read_bytes())
                if not isinstance(rec_doc, dict):
                    errors.append(f"Malformed compat-record: {rec_file.name}")
                    continue
                if rec_doc.get("live_approved") or rec_doc.get("backtest_approved"):
                    errors.append(f"Unauthorized live/backtest elevation in {rec_file}")
                if rec_doc.get("adapter_kind") in ("legacy_csv", "legacy_sheet_export"):
                    if (
                        rec_doc.get("quality_status") != "legacy_unverified"
                        or rec_doc.get("review_state") != "awaiting_data"
                    ):
                        errors.append(
                            f"Legacy CSV/Sheet status elevation violation in {rec_file}"
                        )
            except Exception as exc:
                errors.append(f"Failed reading {rec_file}: {exc}")

    # 4. Verify source directories were untouched if provided.
    recorded_fps = checksum_doc.get("source_fingerprints", {})
    if isinstance(recorded_fps, Mapping):
        for src in source_roots:
            resolved_src = Path(src).resolve()
            expected_fp = recorded_fps.get(resolved_src.as_posix())
            if expected_fp is not None:
                actual_fp = _fingerprint_source_tree(resolved_src)
                if actual_fp != expected_fp:
                    errors.append(
                        f"Source directory mutated since staging: {resolved_src}"
                    )

    return (len(errors) == 0), errors


def switch_active_pointer(
    staged_root: Path,
    *,
    release_id: str | None = None,
    source_roots: Sequence[Path] = (),
) -> dict[str, Any]:
    """Verify staged release and atomically switch active_pointer.v1.json; auto-rollback on failure."""
    staged_resolved = staged_root.resolve()
    prior_ptr = _read_active_pointer(staged_resolved)
    prior_release_id = (
        None
        if prior_ptr is None
        else (
            str(prior_ptr["active_release_id"])
            if isinstance(prior_ptr.get("active_release_id"), str)
            else None
        )
    )
    prior_previous_release_id = (
        None
        if prior_ptr is None
        else (
            str(prior_ptr["previous_release_id"])
            if isinstance(prior_ptr.get("previous_release_id"), str)
            else None
        )
    )
    target_release_id = _select_target_release_id(staged_resolved, release_id)

    ok, verify_errors = verify_staged_release(
        staged_resolved,
        release_id=target_release_id,
        source_roots=source_roots,
        allow_conflicts=False,
    )
    release_dir = staged_resolved / "releases" / target_release_id
    base_report: dict[str, Any] = {}
    report_path = release_dir / "report.v1.json"
    if report_path.is_file():
        try:
            loaded = decode(report_path.read_bytes())
            if isinstance(loaded, dict):
                base_report = dict(loaded)
        except Exception:
            base_report = {}

    if not ok:
        # Automatic fail-closed rollback / preservation of previous active pointer!
        prior_lineage: str | None = None
        if prior_release_id is not None:
            prior_ok, _ = verify_staged_release(
                staged_resolved, release_id=prior_release_id, allow_conflicts=False
            )
            if prior_ok:
                prior_checksums = decode(
                    (
                        staged_resolved
                        / "releases"
                        / prior_release_id
                        / "checksums.v1.json"
                    ).read_bytes()
                )
                if isinstance(prior_checksums, dict):
                    prior_lineage = str(prior_checksums.get("lineage_digest"))
        _write_pointer_transition(
            staged_resolved,
            new_release_id=prior_release_id,
            new_lineage_digest=prior_lineage,
            previous_release_id=prior_previous_release_id,
            action=f"auto_rollback_failed_switch:{target_release_id}",
        )
        return {
            "schema_version": MIGRATION_REPORT_SCHEMA,
            "status": "failed_rolled_back",
            "staged_release_id": target_release_id,
            "active_release_id": prior_release_id,
            "previous_release_id": prior_previous_release_id,
            "sha256_verified": False,
            "verification_errors": verify_errors,
            "counts": base_report.get("counts", {}),
            "old_to_new_map": base_report.get("old_to_new_map", {}),
            "duplicates": base_report.get("duplicates", []),
            "conflicts": base_report.get("conflicts", []),
        }

    checksum_doc = decode((release_dir / "checksums.v1.json").read_bytes())
    lineage_digest = (
        str(checksum_doc["lineage_digest"]) if isinstance(checksum_doc, dict) else None
    )
    if target_release_id != prior_release_id:
        _write_pointer_transition(
            staged_resolved,
            new_release_id=target_release_id,
            new_lineage_digest=lineage_digest,
            previous_release_id=prior_release_id,
            action="switch_pointer",
        )
    return {
        **base_report,
        "schema_version": MIGRATION_REPORT_SCHEMA,
        "status": "pointer_switched",
        "staged_release_id": target_release_id,
        "active_release_id": target_release_id,
        "previous_release_id": prior_previous_release_id
        if prior_release_id == target_release_id
        else prior_release_id,
        "sha256_verified": True,
        "verification_errors": [],
    }


def rollback_active_pointer(
    staged_root: Path,
    *,
    to_release_id: str | None = None,
) -> dict[str, Any]:
    """Atomically roll back active_pointer.v1.json while preserving all staged history & failed runs."""
    staged_resolved = staged_root.resolve()
    current_ptr = _read_active_pointer(staged_resolved)
    if current_ptr is None:
        raise DriveMigrationError(f"No active pointer exists under {staged_resolved}")

    current_active = (
        str(current_ptr["active_release_id"])
        if isinstance(current_ptr.get("active_release_id"), str)
        else None
    )
    target_release: str | None
    if to_release_id is not None:
        target_release = to_release_id
    else:
        prev = current_ptr.get("previous_release_id")
        target_release = str(prev) if isinstance(prev, str) else None

    target_lineage: str | None = None
    target_report: dict[str, Any] = {}
    if target_release is not None:
        ok, verify_errors = verify_staged_release(
            staged_resolved, release_id=target_release, allow_conflicts=False
        )
        if not ok:
            raise StagedVerificationError(
                f"Rollback target release {target_release} failed verification: {verify_errors}"
            )
        rel_dir = staged_resolved / "releases" / target_release
        cs_doc = decode((rel_dir / "checksums.v1.json").read_bytes())
        if isinstance(cs_doc, dict):
            target_lineage = str(cs_doc.get("lineage_digest"))
        rep_path = rel_dir / "report.v1.json"
        if rep_path.is_file():
            loaded = decode(rep_path.read_bytes())
            if isinstance(loaded, dict):
                target_report = dict(loaded)

    _write_pointer_transition(
        staged_resolved,
        new_release_id=target_release,
        new_lineage_digest=target_lineage,
        previous_release_id=current_active,
        action="operator_rollback",
    )
    return {
        "schema_version": MIGRATION_REPORT_SCHEMA,
        "status": "rolled_back",
        "staged_release_id": target_release,
        "active_release_id": target_release,
        "previous_release_id": current_active,
        "sha256_verified": True,
        "verification_errors": [],
        "counts": target_report.get("counts", {}),
        "old_to_new_map": target_report.get("old_to_new_map", {}),
        "duplicates": target_report.get("duplicates", []),
        "conflicts": target_report.get("conflicts", []),
    }


def run_dry_run_report(
    source_roots: Sequence[Path],
    *,
    created_at_ns: int | None = None,
) -> dict[str, Any]:
    """Run read-only compatible scan and return the structured JSON rehearsal report."""
    scan = scan_legacy_drive_roots(source_roots, created_at_ns=created_at_ns)
    lineage_dict = build_lineage_index_dict(scan)
    return {
        "schema_version": MIGRATION_REPORT_SCHEMA,
        "status": "dry_run",
        "staged_release_id": None,
        "active_release_id": None,
        "previous_release_id": None,
        "lineage_digest": lineage_dict["lineage_digest"],
        "sha256_verified": True,
        "verification_errors": [],
        "counts": summarize_counts(scan),
        "old_to_new_map": scan.old_to_new_map,
        "duplicates": list(scan.duplicates),
        "conflicts": list(scan.conflicts),
        "failed_runs": list(scan.failed_runs),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python3 -m fertile_finance.data_layer.drive_library_migration",
        description=__doc__,
    )
    parser.add_argument(
        "--source-root",
        action="append",
        type=Path,
        default=[],
        help="Read-only legacy Drive batch root directory (repeatable across batches)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compatibly read legacy sources and emit JSON migration report without writing",
    )
    parser.add_argument(
        "--stage-isolated",
        type=Path,
        default=None,
        metavar="STAGED_ROOT",
        help="Stage isolated rehearsal copy and rebuildable manifests into STAGED_ROOT",
    )
    parser.add_argument(
        "--staged-root",
        type=Path,
        default=None,
        help="Existing isolated STAGED_ROOT for --verify, --switch-pointer, or --rollback",
    )
    parser.add_argument(
        "--release-id",
        type=str,
        default=None,
        help="Optional explicit release identifier within STAGED_ROOT",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify SHA-256 digests, rebuilt CatalogIndex, and non-elevation invariants",
    )
    parser.add_argument(
        "--switch-pointer",
        action="store_true",
        help="Atomically switch active_pointer.v1.json after verification (rolls back on failure)",
    )
    parser.add_argument(
        "--rollback",
        action="store_true",
        help="Atomically roll back active_pointer.v1.json to previous (or --to-release) release",
    )
    parser.add_argument(
        "--to-release",
        type=str,
        default=None,
        help="Optional explicit target release ID for --rollback",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    target_staged_root: Path | None = args.stage_isolated or args.staged_root

    try:
        if args.dry_run:
            if args.stage_isolated or args.switch_pointer or args.rollback:
                raise DriveMigrationError(
                    "--dry-run cannot be combined with mutating staging/pointer flags"
                )
            report = run_dry_run_report(args.source_root)
            print(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True))
            return 1 if report["conflicts"] else 0

        if args.rollback:
            if target_staged_root is None:
                raise DriveMigrationError(
                    "--rollback requires --stage-isolated or --staged-root"
                )
            report = rollback_active_pointer(
                target_staged_root, to_release_id=args.to_release
            )
            print(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True))
            return 0

        staged_rel_id = args.release_id
        report: dict[str, Any] | None = None

        if args.stage_isolated is not None:
            staged_rel_id, report = stage_isolated_migration(
                args.source_root,
                args.stage_isolated,
                release_id=args.release_id,
            )

        if args.switch_pointer:
            if target_staged_root is None:
                raise DriveMigrationError(
                    "--switch-pointer requires --stage-isolated or --staged-root"
                )
            report = switch_active_pointer(
                target_staged_root,
                release_id=staged_rel_id,
                source_roots=args.source_root,
            )
            print(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True))
            return 0 if report["status"] == "pointer_switched" else 1

        if args.verify:
            if target_staged_root is None:
                raise DriveMigrationError(
                    "--verify requires --stage-isolated or --staged-root"
                )
            resolved_id = _select_target_release_id(target_staged_root, staged_rel_id)
            ok, errors = verify_staged_release(
                target_staged_root,
                release_id=resolved_id,
                source_roots=args.source_root,
                allow_conflicts=False,
            )
            rel_report_path = (
                target_staged_root.resolve()
                / "releases"
                / resolved_id
                / "report.v1.json"
            )
            base = (
                decode(rel_report_path.read_bytes())
                if rel_report_path.is_file()
                else {}
            )
            if not isinstance(base, dict):
                base = {}
            active_ptr = _read_active_pointer(target_staged_root.resolve())
            verify_report = {
                **base,
                "schema_version": MIGRATION_REPORT_SCHEMA,
                "status": "verified" if ok else "verification_failed",
                "staged_release_id": resolved_id,
                "active_release_id": (
                    None if active_ptr is None else active_ptr.get("active_release_id")
                ),
                "sha256_verified": ok,
                "verification_errors": errors,
            }
            print(
                json.dumps(verify_report, indent=2, ensure_ascii=False, sort_keys=True)
            )
            return 0 if ok else 1

        if report is not None:
            print(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True))
            return 0 if report["sha256_verified"] and not report["conflicts"] else 1

        raise DriveMigrationError(
            "Specify one of --dry-run, --stage-isolated, --verify, --switch-pointer, or --rollback"
        )
    except (DriveMigrationError, ObjectContractError, OSError, ValueError) as exc:
        err_payload = {
            "schema_version": MIGRATION_REPORT_SCHEMA,
            "status": "error",
            "error": str(exc),
            "sha256_verified": False,
        }
        print(json.dumps(err_payload, indent=2, ensure_ascii=False, sort_keys=True))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
