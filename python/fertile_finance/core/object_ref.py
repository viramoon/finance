"""Canonical immutable research object identity envelope and rebuildable catalog index."""

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, replace
from hashlib import sha256
import re
from typing import Any

from .epoch import unix_nanos
from .research_plan import check_int, decode, encode


OBJECT_REF_SCHEMA = "object-ref.v1"
CATALOG_MANIFEST_SCHEMA = "object-catalog.v1"

# Seven logical Drive/research categories mapped across 14 concrete object kinds.
OBJECT_CATEGORY_BY_KIND: dict[str, str] = {
    "dataset_bars": "bars",
    "dataset_options": "options",
    "dataset_macro": "macro",
    "library_card": "library",
    "library_source": "library",
    "factor_definition": "factors",
    "factor_panel": "factors",
    "factor_corr_matrix": "factors",
    "study_plan": "studies",
    "study_run": "studies",
    "model_artifact": "studies",
    "strategy_template": "strategies",
    "strategy_binding": "strategies",
    "backtest_report": "strategies",
}
OBJECT_KINDS: tuple[str, ...] = tuple(OBJECT_CATEGORY_BY_KIND)
LOGICAL_CATEGORIES: tuple[str, ...] = (
    "bars",
    "options",
    "macro",
    "library",
    "factors",
    "studies",
    "strategies",
)
VISIBILITY_PARTITIONS: tuple[str, ...] = ("dev", "holdout")
QUALITY_STATUSES: tuple[str, ...] = (
    "verified",
    "provisional",
    "degraded",
    "quarantined",
    "synthetic",
)
REVIEW_STATES: tuple[str, ...] = (
    "draft",
    "research_only",
    "candidate",
    "approved",
    "rejected",
    "archived",
    "revoked",
)

_ID_SEGMENT = r"[a-z0-9][a-z0-9_.-]{0,63}"
_OBJECT_ID_RE = re.compile(rf"{_ID_SEGMENT}(?:/{_ID_SEGMENT}){{0,7}}")
_SOURCE_RE = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
_TOPIC_RE = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
_INSTRUMENT_RE = re.compile(r"[A-Z0-9][A-Z0-9._-]{0,31}")
_SHA256_PREFIXED_RE = re.compile(r"sha256:([0-9a-f]{64})")
_HEX64_RE = re.compile(r"[0-9a-f]{64}")
_POS_INT_VERSION_RE = re.compile(r"[1-9][0-9]{0,9}")
_SEMVER_RE = re.compile(
    r"(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})"
    r"(?:-[a-z0-9][a-z0-9.-]{0,31})?"
)
_REVISION_RE = re.compile(r"(?:v|r|rev-)[1-9][0-9]{0,17}(?:\.[0-9]+){0,2}")
_MUTABLE_VERSIONS = frozenset(
    {
        "latest",
        "current",
        "head",
        "main",
        "master",
        "trunk",
        "tip",
        "mutable",
        "draft",
        "unpinned",
        "default",
        "*",
    }
)


class ObjectContractError(ValueError):
    """Base violation for canonical research object identity or envelope rules."""


class MutableVersionError(ObjectContractError):
    """A pinned execution or publication reference attempted to use a mutable alias."""


class VersionConflictError(ObjectContractError):
    """Attempted to overwrite an existing (kind, id, version) with a different digest."""


class CatalogIntegrityError(ObjectContractError):
    """Catalog dependency graph, license chain, or visibility invariant failed."""


def check_prefixed_sha256(value: str, *, field_name: str = "digest") -> str:
    if not isinstance(value, str) or not _SHA256_PREFIXED_RE.fullmatch(value):
        raise ObjectContractError(
            f"{field_name} must match 'sha256:<64 lowercase hex chars>'"
        )
    return value


def format_sha256_digest(data_or_hex: bytes | str) -> str:
    if isinstance(data_or_hex, bytes):
        return f"sha256:{sha256(data_or_hex).hexdigest()}"
    if isinstance(data_or_hex, str):
        if _SHA256_PREFIXED_RE.fullmatch(data_or_hex):
            return data_or_hex
        if _HEX64_RE.fullmatch(data_or_hex):
            return f"sha256:{data_or_hex}"
    raise ObjectContractError("Expected raw bytes, 64-char hex, or 'sha256:<64hex>'")


def check_object_id(value: str, *, field_name: str = "id") -> str:
    if (
        not isinstance(value, str)
        or len(value) > 255
        or not _OBJECT_ID_RE.fullmatch(value)
        or any(segment in {".", ".."} for segment in value.split("/"))
    ):
        raise ObjectContractError(
            f"{field_name} must be a canonical lowercase slug or slash-delimited path"
        )
    return value


def check_pinned_version(value: int | str) -> int | str:
    if type(value) is bool:
        raise ObjectContractError("version cannot be a boolean")
    if type(value) is int:
        if not 1 <= value <= 2**31 - 1:
            raise ObjectContractError("integer version must be in [1, 2147483647]")
        return value
    if not isinstance(value, str) or not value:
        raise ObjectContractError(
            "version must be a positive int or canonical version string"
        )
    lowered = value.strip().lower()
    if lowered in _MUTABLE_VERSIONS or any(
        token in lowered for token in ("latest", "*", "^", "~")
    ):
        raise MutableVersionError(
            f"Mutable version alias {value!r} is forbidden in pinned ObjectRef"
        )
    if _POS_INT_VERSION_RE.fullmatch(value):
        if int(value) > 2**31 - 1:
            raise ObjectContractError("integer version string exceeds int32 bound")
        return value
    if _SEMVER_RE.fullmatch(value):
        if value == "0.0.0":
            raise ObjectContractError(
                "semver '0.0.0' is not a valid pinned release version"
            )
        return value
    if _REVISION_RE.fullmatch(value):
        return value
    raise ObjectContractError(
        f"Unsupported version {value!r}; expected positive int, semver, or revision tag"
    )


def _check_relpath(path: str, *, field_name: str = "storage_relpath") -> str:
    if (
        not isinstance(path, str)
        or not path
        or len(path) > 512
        or "\\" in path
        or path.startswith("/")
        or path.endswith("/")
        or any(part in {"", ".", ".."} for part in path.split("/"))
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in path)
    ):
        raise ObjectContractError(f"{field_name} must be a clean relative path")
    return path


def _require_bool(value: object, name: str) -> bool:
    if type(value) is not bool:
        raise ObjectContractError(f"{name} must be a boolean")
    return value


def require_instance[T](
    value: object,
    expected: type[T],
    exc: type[Exception] = ObjectContractError,
    message: str | None = None,
) -> T:
    if not isinstance(value, expected):
        raise exc(message or f"Expected {expected.__name__} instance")
    return value


def storage_object_id(value: str) -> str:
    """Preserve unambiguous v1 paths and reserve uppercase for escaped components."""
    check_object_id(value)
    legacy = value.replace("/", "__")
    if "__" in value or "_/" in value or len(legacy) > 255:
        return "ID-" + sha256(value.encode("ascii")).hexdigest()
    return legacy


@dataclass(frozen=True, eq=False)
class ObjectRef:
    """Immutable logical reference to a versioned research object."""

    kind: str
    id: str
    version: int | str
    digest: str

    def __post_init__(self) -> None:
        if not isinstance(self.kind, str) or self.kind not in OBJECT_CATEGORY_BY_KIND:
            raise ObjectContractError(f"Unsupported object kind {self.kind!r}")
        check_object_id(self.id)
        check_pinned_version(self.version)
        check_prefixed_sha256(self.digest)

    @property
    def category(self) -> str:
        return OBJECT_CATEGORY_BY_KIND[self.kind]

    @property
    def version_key(self) -> str:
        return str(self.version)

    @property
    def hex_digest(self) -> str:
        return self.digest[7:]

    @property
    def identity_slot(self) -> tuple[str, str, str]:
        return (self.kind, self.id, self.version_key)

    @property
    def canonical_uri(self) -> str:
        return f"fertile://{self.kind}/{self.id}@{self.version_key}#{self.digest}"

    def sort_key(self) -> tuple[str, str, str, str]:
        return (self.kind, self.id, self.version_key, self.digest)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ObjectRef) and self.sort_key() == other.sort_key()

    def __hash__(self) -> int:
        return hash(self.sort_key())

    def verify_bytes(self, payload: bytes) -> None:
        actual = format_sha256_digest(payload)
        if actual != self.digest:
            raise ObjectContractError(
                f"Payload digest mismatch for {self.canonical_uri}: got {actual}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "id": self.id,
            "version": self.version,
            "digest": self.digest,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ObjectRef":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "kind",
            "id",
            "version",
            "digest",
        }:
            raise ObjectContractError(
                "ObjectRef requires exact keys {kind, id, version, digest}"
            )
        return cls(
            kind=raw["kind"],
            id=raw["id"],
            version=raw["version"],
            digest=raw["digest"],
        )


@dataclass(frozen=True)
class LicensePolicy:
    """Explicit per-object usage, transfer, and hosted-compute rights."""

    license_id: str
    cross_device: bool
    hosted_colab: bool
    display_allowed: bool
    derive_allowed: bool
    expires_at_ns: int | None = None
    revoked: bool = False
    revoked_reason: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.license_id, str) or not _SOURCE_RE.fullmatch(
            self.license_id
        ):
            raise ObjectContractError(
                "license_id must be a canonical lowercase identifier"
            )
        _require_bool(self.cross_device, "cross_device")
        _require_bool(self.hosted_colab, "hosted_colab")
        _require_bool(self.display_allowed, "display_allowed")
        _require_bool(self.derive_allowed, "derive_allowed")
        _require_bool(self.revoked, "revoked")
        if self.hosted_colab and not self.cross_device:
            raise ObjectContractError("hosted_colab=True requires cross_device=True")
        if self.expires_at_ns is not None:
            unix_nanos(self.expires_at_ns)
            if self.expires_at_ns == 0:
                raise ObjectContractError(
                    "expires_at_ns must be positive when specified"
                )
        if self.revoked:
            if self.revoked_reason is not None and (
                not isinstance(self.revoked_reason, str)
                or not self.revoked_reason.strip()
                or len(self.revoked_reason) > 256
            ):
                raise ObjectContractError(
                    "revoked_reason must be nonempty bounded text"
                )
        elif self.revoked_reason is not None:
            raise ObjectContractError("revoked_reason cannot be set when revoked=False")

    def is_active(self, at_ns: int | None = None) -> bool:
        if self.revoked:
            return False
        if at_ns is not None:
            unix_nanos(at_ns)
            if self.expires_at_ns is not None and at_ns >= self.expires_at_ns:
                return False
        return True

    def allows_target(self, target: str, *, at_ns: int | None = None) -> bool:
        if not self.is_active(at_ns):
            return False
        if target == "local":
            return self.derive_allowed
        if target == "cross_device":
            return self.derive_allowed and self.cross_device
        if target == "hosted_colab":
            return self.derive_allowed and self.cross_device and self.hosted_colab
        if target == "display":
            return self.display_allowed
        if target == "derive":
            return self.derive_allowed
        raise ObjectContractError(f"Unknown license target {target!r}")

    def is_compatible_downstream(self, upstream: "LicensePolicy") -> bool:
        """Return False if this policy escalates rights beyond an upstream dependency."""
        if not upstream.derive_allowed:
            return False
        if self.cross_device and not upstream.cross_device:
            return False
        if self.hosted_colab and not upstream.hosted_colab:
            return False
        if self.display_allowed and not upstream.display_allowed:
            return False
        if upstream.expires_at_ns is not None:
            if (
                self.expires_at_ns is None
                or self.expires_at_ns > upstream.expires_at_ns
            ):
                return False
        return not upstream.revoked

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "license_id": self.license_id,
            "cross_device": self.cross_device,
            "hosted_colab": self.hosted_colab,
            "display_allowed": self.display_allowed,
            "derive_allowed": self.derive_allowed,
            "expires_at_ns": self.expires_at_ns,
            "revoked": self.revoked,
            "revoked_reason": self.revoked_reason,
        }
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "LicensePolicy":
        required = {
            "license_id",
            "cross_device",
            "hosted_colab",
            "display_allowed",
            "derive_allowed",
        }
        optional = {"expires_at_ns", "revoked", "revoked_reason"}
        if (
            not isinstance(raw, Mapping)
            or not required <= set(raw.keys())
            or set(raw.keys()) - required - optional
        ):
            raise ObjectContractError("Invalid LicensePolicy keys")
        return cls(
            license_id=raw["license_id"],
            cross_device=raw["cross_device"],
            hosted_colab=raw["hosted_colab"],
            display_allowed=raw["display_allowed"],
            derive_allowed=raw["derive_allowed"],
            expires_at_ns=raw.get("expires_at_ns"),
            revoked=raw.get("revoked", False),
            revoked_reason=raw.get("revoked_reason"),
        )


def _normalize_ref_tuple(
    refs: Iterable[ObjectRef], *, field_name: str
) -> tuple[ObjectRef, ...]:
    if isinstance(refs, (str, bytes)) or not isinstance(refs, Iterable):
        raise ObjectContractError(f"{field_name} must be an iterable of ObjectRef")
    items = tuple(refs)
    seen_slots: dict[tuple[str, str, str], str] = {}
    unique: list[ObjectRef] = []
    for item in items:
        if not isinstance(item, ObjectRef):
            raise ObjectContractError(
                f"{field_name} entries must be ObjectRef instances"
            )
        prior_digest = seen_slots.get(item.identity_slot)
        if prior_digest is not None:
            if prior_digest != item.digest:
                raise VersionConflictError(
                    f"Conflicting digests for {item.identity_slot} inside {field_name}"
                )
            continue
        seen_slots[item.identity_slot] = item.digest
        unique.append(item)
    return tuple(unique)


def _normalize_tokens(
    values: Iterable[str], *, pattern: re.Pattern[str], field_name: str
) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        raise ObjectContractError(f"{field_name} must be an iterable of strings")
    cleaned: set[str] = set()
    for item in values:
        if not isinstance(item, str) or not pattern.fullmatch(item):
            raise ObjectContractError(f"Invalid {field_name} entry {item!r}")
        cleaned.add(item)
    return tuple(sorted(cleaned))


@dataclass(frozen=True)
class Envelope:
    """Unified metadata envelope wrapping any versioned research object."""

    ref: ObjectRef
    source: str
    created_at_ns: int
    as_of_ns: int
    license: LicensePolicy
    visibility_partition: str
    quality_status: str
    review_state: str
    dependencies: tuple[ObjectRef, ...] = ()
    outputs: tuple[ObjectRef, ...] = ()
    schema_version: str = OBJECT_REF_SCHEMA
    window_start_ns: int | None = None
    window_end_ns: int | None = None
    instruments: tuple[str, ...] = ()
    topics: tuple[str, ...] = ()
    storage_relpath: str | None = None

    def __post_init__(self) -> None:
        if self.schema_version != OBJECT_REF_SCHEMA:
            raise ObjectContractError(
                f"Expected schema_version {OBJECT_REF_SCHEMA!r}, got {self.schema_version!r}"
            )
        if not isinstance(self.ref, ObjectRef):
            raise ObjectContractError("ref must be an ObjectRef")
        if not isinstance(self.source, str) or not _SOURCE_RE.fullmatch(self.source):
            raise ObjectContractError("source must be a canonical lowercase identifier")
        unix_nanos(self.created_at_ns)
        unix_nanos(self.as_of_ns)
        if self.as_of_ns > self.created_at_ns:
            raise ObjectContractError("as_of_ns cannot exceed created_at_ns")
        if not isinstance(self.license, LicensePolicy):
            raise ObjectContractError("license must be a LicensePolicy")
        if self.visibility_partition not in VISIBILITY_PARTITIONS:
            raise ObjectContractError(
                f"visibility_partition must be one of {VISIBILITY_PARTITIONS}"
            )
        if self.quality_status not in QUALITY_STATUSES:
            raise ObjectContractError(
                f"quality_status must be one of {QUALITY_STATUSES}"
            )
        if self.review_state not in REVIEW_STATES:
            raise ObjectContractError(f"review_state must be one of {REVIEW_STATES}")

        deps = _normalize_ref_tuple(self.dependencies, field_name="dependencies")
        outs = _normalize_ref_tuple(self.outputs, field_name="outputs")
        if any(dep.identity_slot == self.ref.identity_slot for dep in deps):
            raise CatalogIntegrityError("Envelope cannot depend on itself")
        if any(out.identity_slot == self.ref.identity_slot for out in outs):
            raise CatalogIntegrityError("Envelope cannot list itself in outputs")
        object.__setattr__(self, "dependencies", deps)
        object.__setattr__(self, "outputs", outs)

        if (self.window_start_ns is None) != (self.window_end_ns is None):
            raise ObjectContractError(
                "window_start_ns and window_end_ns must both be set or both omitted"
            )
        if self.window_start_ns is not None and self.window_end_ns is not None:
            unix_nanos(self.window_start_ns)
            unix_nanos(self.window_end_ns)
            if self.window_start_ns > self.window_end_ns:
                raise ObjectContractError("window_start_ns cannot exceed window_end_ns")
            if self.window_end_ns > self.as_of_ns:
                raise ObjectContractError("window_end_ns cannot exceed as_of_ns")

        object.__setattr__(
            self,
            "instruments",
            _normalize_tokens(
                self.instruments, pattern=_INSTRUMENT_RE, field_name="instruments"
            ),
        )
        object.__setattr__(
            self,
            "topics",
            _normalize_tokens(self.topics, pattern=_TOPIC_RE, field_name="topics"),
        )
        if self.storage_relpath is not None:
            _check_relpath(self.storage_relpath)

    def logical_payload_dict(self) -> dict[str, Any]:
        """Return canonical logical representation excluding physical storage_relpath."""
        return {
            "schema_version": self.schema_version,
            "ref": self.ref.to_dict(),
            "source": self.source,
            "created_at_ns": self.created_at_ns,
            "as_of_ns": self.as_of_ns,
            "license": self.license.to_dict(),
            "visibility_partition": self.visibility_partition,
            "quality_status": self.quality_status,
            "review_state": self.review_state,
            "dependencies": [dep.to_dict() for dep in self.dependencies],
            "outputs": [out.to_dict() for out in self.outputs],
            "window_start_ns": self.window_start_ns,
            "window_end_ns": self.window_end_ns,
            "instruments": list(self.instruments),
            "topics": list(self.topics),
        }

    @property
    def logical_digest(self) -> str:
        """Content digest of logical metadata, invariant under directory relocation."""
        return format_sha256_digest(encode(self.logical_payload_dict()))

    def relocate(self, new_storage_relpath: str | None) -> "Envelope":
        """Move physical storage location without altering logical identity or digest."""
        if new_storage_relpath is not None:
            _check_relpath(new_storage_relpath)
        return replace(self, storage_relpath=new_storage_relpath)

    def to_dict(self) -> dict[str, Any]:
        payload = self.logical_payload_dict()
        payload["storage_relpath"] = self.storage_relpath
        return payload

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "Envelope":
        required = {
            "schema_version",
            "ref",
            "source",
            "created_at_ns",
            "as_of_ns",
            "license",
            "visibility_partition",
            "quality_status",
            "review_state",
            "dependencies",
            "outputs",
        }
        optional = {
            "window_start_ns",
            "window_end_ns",
            "instruments",
            "topics",
            "storage_relpath",
        }
        if (
            not isinstance(raw, Mapping)
            or not required <= set(raw.keys())
            or set(raw.keys()) - required - optional
        ):
            raise ObjectContractError("Invalid Envelope field set")
        deps_raw = raw["dependencies"]
        outs_raw = raw["outputs"]
        if not isinstance(deps_raw, list) or not isinstance(outs_raw, list):
            raise ObjectContractError("dependencies and outputs must be lists")
        return cls(
            schema_version=raw["schema_version"],
            ref=ObjectRef.from_dict(raw["ref"]),
            source=raw["source"],
            created_at_ns=raw["created_at_ns"],
            as_of_ns=raw["as_of_ns"],
            license=LicensePolicy.from_dict(raw["license"]),
            visibility_partition=raw["visibility_partition"],
            quality_status=raw["quality_status"],
            review_state=raw["review_state"],
            dependencies=tuple(ObjectRef.from_dict(item) for item in deps_raw),
            outputs=tuple(ObjectRef.from_dict(item) for item in outs_raw),
            window_start_ns=raw.get("window_start_ns"),
            window_end_ns=raw.get("window_end_ns"),
            instruments=tuple(raw.get("instruments", ())),
            topics=tuple(raw.get("topics", ())),
            storage_relpath=raw.get("storage_relpath"),
        )

    @classmethod
    def decode_canonical(cls, data: bytes) -> "Envelope":
        raw = decode(data)
        if not isinstance(raw, dict):
            raise ObjectContractError("Expected a canonical JSON Envelope object")
        return cls.from_dict(raw)


@dataclass(frozen=True)
class CatalogPage:
    """Deterministic paginated query result over CatalogIndex."""

    items: tuple[Envelope, ...]
    total: int
    next_cursor: str | None


class CatalogIndex:
    """Incremental, rebuildable manifest index over versioned research Envelopes."""

    def __init__(self, envelopes: Iterable[Envelope] = ()) -> None:
        self._by_slot: dict[tuple[str, str, str], Envelope] = {}
        self._forward: dict[tuple[str, str, str], tuple[ObjectRef, ...]] = {}
        self._reverse: dict[tuple[str, str, str], set[tuple[str, str, str]]] = {}
        for env in envelopes:
            self.register(env)

    def __len__(self) -> int:
        return len(self._by_slot)

    @classmethod
    def rebuild(cls, envelopes: Iterable[Envelope]) -> "CatalogIndex":
        """Rebuild a clean CatalogIndex deterministically from unordered envelopes."""
        return cls(envelopes)

    def register(self, envelope: Envelope) -> Envelope:
        """Insert or idempotently relocate an Envelope, refusing digest overwrites."""
        require_instance(
            envelope, Envelope, ObjectContractError, "Expected an Envelope instance"
        )
        slot = envelope.ref.identity_slot
        existing = self._by_slot.get(slot)
        if existing is not None:
            if existing.ref.digest != envelope.ref.digest:
                raise VersionConflictError(
                    f"Cannot overwrite {slot} digest {existing.ref.digest} "
                    f"with {envelope.ref.digest}"
                )
            if existing.logical_digest != envelope.logical_digest:
                raise VersionConflictError(
                    f"Cannot mutate immutable logical metadata for {slot}"
                )
            # Physical directory relocation keeps logical identity completely invariant.
            self._by_slot[slot] = envelope
            return envelope

        self._by_slot[slot] = envelope
        self._forward[slot] = envelope.dependencies
        for dep in envelope.dependencies:
            self._reverse.setdefault(dep.identity_slot, set()).add(slot)
        for out in envelope.outputs:
            # Output child depends logically on its producing parent run/plan/model.
            self._reverse.setdefault(slot, set()).add(out.identity_slot)
        return envelope

    def merge_incremental(self, envelopes: Iterable[Envelope]) -> "CatalogIndex":
        """Return a new index merging additional envelopes without mutating self on failure."""
        merged = CatalogIndex(self.all_envelopes())
        for env in envelopes:
            merged.register(env)
        return merged

    def all_envelopes(self) -> tuple[Envelope, ...]:
        return tuple(self._by_slot[slot] for slot in sorted(self._by_slot))

    def get(self, ref: ObjectRef) -> Envelope | None:
        require_instance(ref, ObjectRef, ObjectContractError, "Expected an ObjectRef")
        env = self._by_slot.get(ref.identity_slot)
        if env is None or env.ref.digest != ref.digest:
            return None
        return env

    def resolve(self, kind: str, object_id: str, version: int | str) -> Envelope:
        """Resolve pinned (kind, id, version) to its Envelope; forbids 'latest'."""
        if kind not in OBJECT_CATEGORY_BY_KIND:
            raise ObjectContractError(f"Unsupported object kind {kind!r}")
        check_object_id(object_id)
        check_pinned_version(version)
        slot = (kind, object_id, str(version))
        env = self._by_slot.get(slot)
        if env is None:
            raise KeyError(f"Object not found in catalog: {slot}")
        return env

    def versions_of(self, kind: str, object_id: str) -> tuple[Envelope, ...]:
        if kind not in OBJECT_CATEGORY_BY_KIND:
            raise ObjectContractError(f"Unsupported object kind {kind!r}")
        check_object_id(object_id)
        matches = [
            env
            for (k, oid, _), env in self._by_slot.items()
            if k == kind and oid == object_id
        ]
        matches.sort(key=lambda env: (env.created_at_ns, env.ref.version_key))
        return tuple(matches)

    def forward_dependencies(
        self, ref: ObjectRef, *, transitive: bool = False
    ) -> tuple[ObjectRef, ...]:
        """Look up direct or transitive upstream dependencies of ref."""
        env = self.get(ref)
        if env is None:
            raise KeyError(f"Unknown object reference: {ref.canonical_uri}")
        if not transitive:
            return env.dependencies
        ordered: list[ObjectRef] = []
        visited = {ref.sort_key()}
        queue: list[ObjectRef] = list(env.dependencies)
        while queue:
            current = queue.pop(0)
            if current.sort_key() in visited:
                continue
            visited.add(current.sort_key())
            ordered.append(current)
            target_env = self._by_slot.get(current.identity_slot)
            if target_env is not None and target_env.ref.digest == current.digest:
                queue.extend(target_env.dependencies)
        ordered.sort(key=ObjectRef.sort_key)
        return tuple(ordered)

    def reverse_consumers(
        self, ref: ObjectRef, *, transitive: bool = False
    ) -> tuple[ObjectRef, ...]:
        """Look up direct or transitive downstream objects consuming ref."""
        env = self.get(ref)
        if env is None:
            raise KeyError(f"Unknown object reference: {ref.canonical_uri}")

        def direct_slots(
            slot: tuple[str, str, str], expected_digest: str | None
        ) -> list[ObjectRef]:
            consumers: list[ObjectRef] = []
            for candidate_slot in sorted(self._reverse.get(slot, ())):
                candidate = self._by_slot.get(candidate_slot)
                if candidate is None:
                    continue
                dep_match = any(
                    d.identity_slot == slot
                    and (expected_digest is None or d.digest == expected_digest)
                    for d in candidate.dependencies
                )
                parent_env = self._by_slot.get(slot)
                out_match = (
                    parent_env is not None
                    and (
                        expected_digest is None
                        or parent_env.ref.digest == expected_digest
                    )
                    and any(o == candidate.ref for o in parent_env.outputs)
                )
                if dep_match or out_match:
                    consumers.append(candidate.ref)
            consumers.sort(key=ObjectRef.sort_key)
            return consumers

        if not transitive:
            return tuple(direct_slots(ref.identity_slot, ref.digest))

        visited = {ref.sort_key()}
        collected: list[ObjectRef] = []
        queue = direct_slots(ref.identity_slot, ref.digest)
        while queue:
            current = queue.pop(0)
            if current.sort_key() in visited:
                continue
            visited.add(current.sort_key())
            collected.append(current)
            queue.extend(direct_slots(current.identity_slot, current.digest))
        collected.sort(key=ObjectRef.sort_key)
        return tuple(collected)

    def detect_dangling_refs(self) -> tuple[tuple[ObjectRef, ObjectRef], ...]:
        """Return (owner_ref, missing_or_mismatched_ref) across dependencies and outputs."""
        dangling: list[tuple[ObjectRef, ObjectRef]] = []
        for env in self.all_envelopes():
            for target in (*env.dependencies, *env.outputs):
                registered = self._by_slot.get(target.identity_slot)
                if registered is None or registered.ref.digest != target.digest:
                    dangling.append((env.ref, target))
        return tuple(dangling)

    def detect_cycles(self) -> tuple[tuple[ObjectRef, ...], ...]:
        """Detect directed cycles across registered dependency edges."""
        state: dict[tuple[str, str, str], int] = {}
        stack: list[tuple[str, str, str]] = []
        stack_pos: dict[tuple[str, str, str], int] = {}
        seen_canonical: set[tuple[tuple[str, str, str], ...]] = set()
        cycles: list[tuple[ObjectRef, ...]] = []

        def dfs(slot: tuple[str, str, str]) -> None:
            state[slot] = 1
            stack_pos[slot] = len(stack)
            stack.append(slot)
            env = self._by_slot[slot]
            for dep in env.dependencies:
                dep_slot = dep.identity_slot
                dep_env = self._by_slot.get(dep_slot)
                if dep_env is None or dep_env.ref.digest != dep.digest:
                    continue
                dep_state = state.get(dep_slot, 0)
                if dep_state == 0:
                    dfs(dep_slot)
                elif dep_state == 1:
                    start = stack_pos[dep_slot]
                    loop_slots = tuple(stack[start:])
                    min_idx = min(range(len(loop_slots)), key=loop_slots.__getitem__)
                    rotated = loop_slots[min_idx:] + loop_slots[:min_idx]
                    if rotated not in seen_canonical:
                        seen_canonical.add(rotated)
                        cycles.append(
                            tuple(self._by_slot[s].ref for s in (*rotated, rotated[0]))
                        )
            stack.pop()
            del stack_pos[slot]
            state[slot] = 2

        for slot in sorted(self._by_slot):
            if state.get(slot, 0) == 0:
                dfs(slot)
        return tuple(cycles)

    def detect_revoked_or_expired_licenses(
        self, *, at_ns: int | None = None, include_transitive: bool = True
    ) -> tuple[ObjectRef, ...]:
        """Detect objects with revoked/expired/escalated licenses and tainted consumers."""
        if at_ns is not None:
            unix_nanos(at_ns)
        tainted_slots: set[tuple[str, str, str]] = set()
        for slot, env in self._by_slot.items():
            if not env.license.is_active(at_ns) or env.review_state == "revoked":
                tainted_slots.add(slot)
                continue
            for dep in env.dependencies:
                dep_env = self._by_slot.get(dep.identity_slot)
                if dep_env is not None and dep_env.ref.digest == dep.digest:
                    if not env.license.is_compatible_downstream(dep_env.license):
                        tainted_slots.add(slot)
                        break

        if include_transitive and tainted_slots:
            queue = [self._by_slot[slot].ref for slot in sorted(tainted_slots)]
            while queue:
                current = queue.pop(0)
                for consumer in self.reverse_consumers(current, transitive=False):
                    if consumer.identity_slot not in tainted_slots:
                        tainted_slots.add(consumer.identity_slot)
                        queue.append(consumer)

        refs = [self._by_slot[slot].ref for slot in sorted(tainted_slots)]
        refs.sort(key=ObjectRef.sort_key)
        return tuple(refs)

    def detect_holdout_leaks(self) -> tuple[tuple[ObjectRef, ObjectRef], ...]:
        """Return (dev_consumer_ref, holdout_dependency_ref) pairs violating partition isolation."""
        leaks: list[tuple[ObjectRef, ObjectRef]] = []
        for env in self.all_envelopes():
            if env.visibility_partition != "dev":
                continue
            for dep in env.dependencies:
                dep_env = self._by_slot.get(dep.identity_slot)
                if (
                    dep_env is not None
                    and dep_env.ref.digest == dep.digest
                    and dep_env.visibility_partition == "holdout"
                ):
                    leaks.append((env.ref, dep_env.ref))
        return tuple(leaks)

    def query(
        self,
        *,
        kind: str | Collection[str] | None = None,
        category: str | Collection[str] | None = None,
        start_ns: int | None = None,
        end_ns: int | None = None,
        instrument: str | None = None,
        topic: str | None = None,
        quality_status: str | Collection[str] | None = None,
        review_state: str | Collection[str] | None = None,
        visibility_partition: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> CatalogPage:
        """Deterministically filter and paginate catalog envelopes."""
        check_int(limit, low=1, high=500)
        if start_ns is not None:
            unix_nanos(start_ns)
        if end_ns is not None:
            unix_nanos(end_ns)
        if start_ns is not None and end_ns is not None and start_ns > end_ns:
            raise ObjectContractError("start_ns cannot exceed end_ns")

        kinds = (
            None if kind is None else ({kind} if isinstance(kind, str) else set(kind))
        )
        if kinds is not None and any(k not in OBJECT_CATEGORY_BY_KIND for k in kinds):
            raise ObjectContractError("Unknown kind filter")

        categories = (
            None
            if category is None
            else ({category} if isinstance(category, str) else set(category))
        )
        if categories is not None and any(
            c not in LOGICAL_CATEGORIES for c in categories
        ):
            raise ObjectContractError("Unknown category filter")

        qualities = (
            None
            if quality_status is None
            else (
                {quality_status}
                if isinstance(quality_status, str)
                else set(quality_status)
            )
        )
        if qualities is not None and any(q not in QUALITY_STATUSES for q in qualities):
            raise ObjectContractError("Unknown quality_status filter")

        states = (
            None
            if review_state is None
            else (
                {review_state} if isinstance(review_state, str) else set(review_state)
            )
        )
        if states is not None and any(s not in REVIEW_STATES for s in states):
            raise ObjectContractError("Unknown review_state filter")

        if (
            visibility_partition is not None
            and visibility_partition not in VISIBILITY_PARTITIONS
        ):
            raise ObjectContractError("Unknown visibility_partition filter")

        offset = 0
        if cursor is not None:
            if not isinstance(cursor, str) or not re.fullmatch(
                r"offset:(?:0|[1-9][0-9]{0,8})", cursor
            ):
                raise ObjectContractError("Invalid pagination cursor")
            offset = int(cursor.split(":", 1)[1])

        matched: list[Envelope] = []
        for env in self.all_envelopes():
            if kinds is not None and env.ref.kind not in kinds:
                continue
            if categories is not None and env.ref.category not in categories:
                continue
            if qualities is not None and env.quality_status not in qualities:
                continue
            if states is not None and env.review_state not in states:
                continue
            if (
                visibility_partition is not None
                and env.visibility_partition != visibility_partition
            ):
                continue
            if instrument is not None:
                inst_upper = instrument.upper()
                if inst_upper not in env.instruments and not any(
                    seg == instrument.lower() for seg in env.ref.id.split("/")
                ):
                    continue
            if topic is not None and topic not in env.topics:
                continue
            if start_ns is not None or end_ns is not None:
                obj_start = (
                    env.window_start_ns
                    if env.window_start_ns is not None
                    else env.as_of_ns
                )
                obj_end = (
                    env.window_end_ns if env.window_end_ns is not None else env.as_of_ns
                )
                if start_ns is not None and obj_end < start_ns:
                    continue
                if end_ns is not None and obj_start > end_ns:
                    continue
            matched.append(env)

        total = len(matched)
        page_items = tuple(matched[offset : offset + limit])
        next_cursor = f"offset:{offset + limit}" if offset + limit < total else None
        return CatalogPage(items=page_items, total=total, next_cursor=next_cursor)

    def to_manifest_dict(self) -> dict[str, Any]:
        entries = [env.to_dict() for env in self.all_envelopes()]
        manifest_digest = format_sha256_digest(
            encode({"schema_version": CATALOG_MANIFEST_SCHEMA, "entries": entries})
        )
        return {
            "schema_version": CATALOG_MANIFEST_SCHEMA,
            "count": len(entries),
            "manifest_digest": manifest_digest,
            "entries": entries,
        }

    @classmethod
    def from_manifest_dict(cls, raw: Mapping[str, Any]) -> "CatalogIndex":
        if (
            not isinstance(raw, Mapping)
            or set(raw.keys())
            != {"schema_version", "count", "manifest_digest", "entries"}
            or raw["schema_version"] != CATALOG_MANIFEST_SCHEMA
            or not isinstance(raw["entries"], list)
        ):
            raise ObjectContractError("Invalid CatalogIndex manifest structure")
        entries_raw = raw["entries"]
        check_int(raw["count"], low=0, high=1_000_000)
        if raw["count"] != len(entries_raw):
            raise ObjectContractError(
                "CatalogIndex count does not match entries length"
            )
        expected = format_sha256_digest(
            encode({"schema_version": CATALOG_MANIFEST_SCHEMA, "entries": entries_raw})
        )
        if raw["manifest_digest"] != expected:
            raise ObjectContractError("CatalogIndex manifest_digest mismatch")
        return cls(Envelope.from_dict(item) for item in entries_raw)
