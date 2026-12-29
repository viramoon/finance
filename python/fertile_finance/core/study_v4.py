"""Versioned `research.v4` matrix and GPU study plan protocol.

Preserves `research.v2` and `research.v3` byte-for-byte while providing
cross-language canonicalization, SHA-256 digesting, leak-free window validation,
exact `Decimal` economics/constraints/objectives, verified result manifests, and
synthetic positive/negative fixtures across all four matrix task types.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any

from .object_ref import (
    OBJECT_KINDS,
    Envelope,
    LicensePolicy,
    ObjectContractError,
    ObjectRef,
    VersionConflictError,
    check_object_id,
    check_pinned_version,
    check_prefixed_sha256,
    format_sha256_digest,
)
from .research_dataset import (
    DATASET_KINDS,
    DatasetLicenseError,
    HoldoutContaminationError,
    PitLookaheadError,
    PrecisionViolationError,
)
from .research_plan import check_digest, check_int, digest, encode
from .study_evidence import EvidenceRequest, load_request as load_legacy_request
from .study_request import Request

SCHEMA_V4 = "research.v4"
RESULT_SCHEMA_V4 = "research-v4-result.v1"
MAX_V4_BYTES = 65_536

TASK_TYPES: tuple[str, ...] = (
    "factor_mining",
    "factor_correlation",
    "deep_learning_factor",
    "factor_combination_search",
)
EXECUTION_VENUES: tuple[str, ...] = (
    "local_worker",
    "research_node",
    "hosted_colab",
)
MATRIX_LAYOUTS: tuple[str, ...] = (
    "panel_chunked",
    "time_major",
    "asset_major",
    "symmetric_tiles",
)
COMPUTE_DTYPES: tuple[str, ...] = (
    "decimal_exact",
    "float64",
    "float32",
)
VERIFICATION_MODES: tuple[str, ...] = (
    "exact_decimal",
    "seeded_cpu_spotcheck",
)
COMPUTE_MODES: tuple[str, ...] = (
    "cpu",
    "data_local",
    "prefer_gpu",
    "gpu_only",
)
GPU_TIERS: tuple[str, ...] = ("T4", "L4", "A100", "H100")
LIFECYCLE_STAGES: tuple[str, ...] = (
    "draft",
    "registered",
    "published",
    "claimed",
    "verified_complete",
)
SEARCH_METHODS: tuple[str, ...] = (
    "grid",
    "random",
    "sobol",
    "bayes",
    "coordinate_descent",
    "adamw_deterministic",
)
PRIMARY_METRICS: tuple[str, ...] = (
    "rank_ic",
    "ic_ir",
    "net_sharpe",
    "net_return",
    "matrix_reconstruction",
    "validation_huber_loss",
)
ALLOWED_ARCHITECTURES: tuple[str, ...] = (
    "ridge_linear_v1",
    "elastic_net_v1",
    "mlp_tabular_v1",
    "tcn_sequence_v1",
    "gru_sequence_v1",
)
ALLOWED_WEIGHTS_FORMATS: tuple[str, ...] = (
    "safetensors",
    "canonical_json_weights",
)
UNIVERSE_KINDS: tuple[str, ...] = (
    "dataset_bars",
    "dataset_options",
    "dataset_macro",
    "library_card",
    "library_source",
)
FACTOR_KINDS: tuple[str, ...] = ("factor_definition", "factor_panel")

_FORBIDDEN_UNSAFE_TOKENS: tuple[str, ...] = (
    ".pkl",
    ".pickle",
    ".pt",
    ".pth",
    ".ckpt",
    ".joblib",
    ".dill",
    ".cloudpickle",
    ".marshal",
    ".pyc",
    ".py",
    ".so",
    "pickle",
    "joblib",
    "torch.load",
    "eval(",
    "exec(",
    "__import__",
)

_RESEARCH_ID_RE = re.compile(r"[a-z][a-z0-9-]{0,47}")
_REQUEST_ID_RE = re.compile(r"[a-z][a-z0-9_-]{0,63}")
_IDENT_KEY_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_NANOS_RE = re.compile(r"0|[1-9][0-9]{0,18}")
_UNSIGNED_DEC_RE = re.compile(r"(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,16})?")
_SIGNED_DEC_RE = re.compile(r"-?(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,16})?")
_POS_INT_DIGITS_RE = re.compile(r"[1-9][0-9]{0,9}")


class StudyV4Error(ObjectContractError):
    """Base violation for `research.v4` protocol compilation or validation."""


class ExpiredStudyPlanError(StudyV4Error):
    """The `research.v4` plan has already expired at validation time."""


class MissingStudyInputError(StudyV4Error):
    """Required pinned `ObjectRef` input is absent from the plan or catalog."""


def _require_ascii_str(value: object, *, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise StudyV4Error(f"{field_name} must be a non-empty string")
    if any(ord(ch) < 32 or ord(ch) >= 127 for ch in value):
        raise StudyV4Error(f"{field_name} must contain printable ASCII only")
    return value


def _require_bool(value: object, *, field_name: str) -> bool:
    if type(value) is not bool:
        raise StudyV4Error(f"{field_name} must be a boolean")
    return value


def parse_utc_nanos_str(value: object, *, field_name: str) -> int:
    if isinstance(value, float) or type(value) is bool:
        raise PrecisionViolationError(f"{field_name} cannot be a float or bool")
    if not isinstance(value, str) or not _NANOS_RE.fullmatch(value):
        raise StudyV4Error(f"{field_name} must be a canonical UTC nanosecond string")
    parsed = int(value)
    if parsed > 2**63 - 1:
        raise StudyV4Error(f"{field_name} exceeds int64 nanosecond bound")
    return parsed


def check_decimal_str(
    value: object,
    *,
    field_name: str,
    signed: bool = False,
) -> tuple[str, Decimal]:
    if isinstance(value, float) or type(value) is bool or type(value) is int:
        raise PrecisionViolationError(
            f"{field_name} must be an exact Decimal string, never float/int/bool"
        )
    text = _require_ascii_str(value, field_name=field_name)
    pattern = _SIGNED_DEC_RE if signed else _UNSIGNED_DEC_RE
    if len(text) > 36 or not pattern.fullmatch(text):
        raise StudyV4Error(f"{field_name} must be a canonical exact decimal string")
    if text.startswith("-"):
        stripped = text[1:].replace(".", "")
        if all(ch == "0" for ch in stripped):
            raise StudyV4Error(f"{field_name} cannot encode negative zero")
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        raise StudyV4Error(f"Invalid decimal string in {field_name}") from exc
    return text, dec


def _contains_holdout_token(object_id: str) -> bool:
    return any(
        tok.lower() == "holdout" for tok in re.split(r"[/._-]", object_id) if tok
    )


def parse_pinned_object_ref(
    raw: object,
    *,
    allowed_kinds: Sequence[str],
    field_name: str,
) -> ObjectRef:
    """Parse an `ObjectRef` from object/dict or `fertile://` URI, rejecting `latest` and `holdout`."""
    if isinstance(raw, ObjectRef):
        ref = raw
    elif isinstance(raw, str):
        text = _require_ascii_str(raw, field_name=field_name)
        if not text.startswith("fertile://"):
            raise StudyV4Error(f"{field_name} URI string must start with 'fertile://'")
        rest = text[len("fertile://") :]
        if "#" not in rest or "@" not in rest:
            raise StudyV4Error(f"Malformed ObjectRef URI in {field_name}")
        left, digest_part = rest.split("#", 1)
        kind_and_id, ver_part = left.rsplit("@", 1)
        if "/" not in kind_and_id or not ver_part:
            raise StudyV4Error(f"Malformed ObjectRef URI in {field_name}")
        kind_part, id_part = kind_and_id.split("/", 1)
        version_val: int | str
        if _POS_INT_DIGITS_RE.fullmatch(ver_part) and int(ver_part) <= 2**31 - 1:
            version_val = int(ver_part)
        else:
            version_val = ver_part
        check_object_id(id_part, field_name=f"{field_name}.id")
        if _contains_holdout_token(id_part):
            raise HoldoutContaminationError(
                f"Holdout partition reference {id_part!r} is forbidden in {field_name}"
            )
        check_pinned_version(version_val)
        check_prefixed_sha256(digest_part, field_name=f"{field_name}.digest")
        ref = ObjectRef(
            kind=kind_part, id=id_part, version=version_val, digest=digest_part
        )
    elif isinstance(raw, Mapping):
        if "visibility_partition" in raw and raw["visibility_partition"] == "holdout":
            raise HoldoutContaminationError(
                f"Holdout visibility_partition is forbidden in {field_name}"
            )
        if set(raw.keys()) != {"kind", "id", "version", "digest"}:
            raise StudyV4Error(
                f"{field_name} requires exact keys {{kind, id, version, digest}}"
            )
        id_val = raw["id"]
        if isinstance(id_val, str) and _contains_holdout_token(id_val):
            raise HoldoutContaminationError(
                f"Holdout partition reference {id_val!r} is forbidden in {field_name}"
            )
        ref = ObjectRef.from_dict(raw)
    else:
        raise StudyV4Error(f"{field_name} must be an ObjectRef dict or canonical URI")

    if _contains_holdout_token(ref.id):
        raise HoldoutContaminationError(
            f"Holdout partition reference {ref.id!r} is forbidden in {field_name}"
        )
    if ref.kind not in allowed_kinds:
        raise StudyV4Error(
            f"{field_name} kind {ref.kind!r} not in allowed kinds {tuple(allowed_kinds)}"
        )
    # Match the URI representation without rewriting stored envelope bytes.
    version = ref.version_key
    if _POS_INT_DIGITS_RE.fullmatch(version) and int(version) <= 2**31 - 1:
        return ObjectRef(ref.kind, ref.id, int(version), ref.digest)
    return ref


def decode_strict_json(raw: object, *, max_bytes: int = MAX_V4_BYTES) -> dict[str, Any]:
    """Decode JSON strictly rejecting floats, NaN/Infinity, control chars, and duplicate keys."""
    if isinstance(raw, bytes):
        if len(raw) > max_bytes:
            raise StudyV4Error(f"JSON payload exceeds {max_bytes}-byte limit")
        try:
            text = raw.decode("ascii")
        except UnicodeDecodeError as exc:
            raise StudyV4Error("Expected pure ASCII JSON bytes") from exc
    elif isinstance(raw, str):
        if len(raw.encode("utf-8")) > max_bytes:
            raise StudyV4Error(f"JSON payload exceeds {max_bytes}-byte limit")
        if any(ord(ch) >= 128 for ch in raw):
            raise StudyV4Error("Non-ASCII characters are forbidden in study JSON")
        text = raw
    else:
        raise StudyV4Error("Expected str or bytes JSON input")

    if not text.lstrip().startswith("{"):
        raise StudyV4Error("Study payload must be a JSON object")

    def unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in pairs:
            if any(ord(ch) < 32 or ord(ch) >= 127 for ch in k):
                raise StudyV4Error("Control or non-ASCII character in JSON key")
            if k in out:
                raise StudyV4Error(f"Duplicate JSON key {k!r}")
            out[k] = v
        return out

    def reject_float(token: str) -> Any:
        raise PrecisionViolationError(
            f"Floating-point JSON number {token!r} is forbidden; use exact Decimal string"
        )

    def reject_constant(token: str) -> Any:
        raise PrecisionViolationError(
            f"Non-finite JSON constant {token!r} is forbidden"
        )

    try:
        parsed = json.loads(
            text,
            object_pairs_hook=unique_pairs,
            parse_float=reject_float,
            parse_constant=reject_constant,
        )
    except (PrecisionViolationError, StudyV4Error):
        raise
    except ValueError as exc:
        raise StudyV4Error("Malformed JSON document") from exc

    if not isinstance(parsed, dict):
        raise StudyV4Error("Expected top-level JSON object")

    def _check_strings(node: Any) -> None:
        if isinstance(node, str):
            if any(ord(ch) < 32 or ord(ch) >= 127 for ch in node):
                raise StudyV4Error("Control or non-ASCII character in JSON string")
        elif isinstance(node, list):
            for elem in node:
                _check_strings(elem)
        elif isinstance(node, dict):
            for val in node.values():
                _check_strings(val)

    _check_strings(parsed)
    return parsed


def _require_exact_keys(
    mapping: object, expected: set[str], *, section: str
) -> Mapping[str, Any]:
    if not isinstance(mapping, Mapping):
        raise StudyV4Error(f"{section} must be a JSON object")
    actual = set(mapping.keys())
    if actual != expected:
        extra = sorted(actual - expected)
        missing = sorted(expected - actual)
        raise StudyV4Error(
            f"Invalid keys in {section}: missing={missing}, extra={extra}"
        )
    return mapping


@dataclass(frozen=True)
class WindowSpanV4:
    start_ns: str
    end_ns: str
    bars: int

    def __post_init__(self) -> None:
        s_ns = parse_utc_nanos_str(self.start_ns, field_name="window.start_ns")
        e_ns = parse_utc_nanos_str(self.end_ns, field_name="window.end_ns")
        if s_ns <= 0 or s_ns >= e_ns:
            raise StudyV4Error("Window requires 0 < start_ns < end_ns")
        check_int(self.bars, low=1, high=1_000_000)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bars": self.bars,
            "end_ns": self.end_ns,
            "start_ns": self.start_ns,
        }


@dataclass(frozen=True)
class StudyWindowsV4:
    train: WindowSpanV4
    validation: WindowSpanV4
    bar_interval_ns: str
    label_horizon_bars: int
    purge_bars: int
    embargo_bars: int

    def validate(self, *, task_type: str, cutoff_ns: int) -> None:
        check_int(self.train.bars, low=5, high=1_000_000)
        check_int(self.validation.bars, low=3, high=1_000_000)
        bar_ns = parse_utc_nanos_str(
            self.bar_interval_ns, field_name="windows.bar_interval_ns"
        )
        if not 60_000_000_000 <= bar_ns <= 31_622_400_000_000_000:
            raise StudyV4Error("windows.bar_interval_ns out of supported range")
        check_int(self.label_horizon_bars, low=0, high=10_000)
        check_int(self.purge_bars, low=0, high=10_000)
        check_int(self.embargo_bars, low=0, high=10_000)
        if task_type != "factor_correlation" and self.label_horizon_bars < 1:
            raise StudyV4Error(f"{task_type} requires label_horizon_bars >= 1")
        if self.purge_bars < self.label_horizon_bars:
            raise PitLookaheadError(
                f"Cross-window leakage: purge_bars ({self.purge_bars}) < label_horizon_bars ({self.label_horizon_bars})"
            )
        tr_end = parse_utc_nanos_str(self.train.end_ns, field_name="train.end_ns")
        va_start = parse_utc_nanos_str(
            self.validation.start_ns, field_name="validation.start_ns"
        )
        va_end = parse_utc_nanos_str(
            self.validation.end_ns, field_name="validation.end_ns"
        )
        if va_end > cutoff_ns:
            raise PitLookaheadError(
                "validation.end_ns cannot exceed request as_of_ns cutoff"
            )
        min_va_start = tr_end + (self.purge_bars + self.embargo_bars) * bar_ns
        if va_start < min_va_start:
            raise PitLookaheadError(
                "Cross-window leakage: validation.start_ns overlaps train.end_ns + purge/embargo gap"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "bar_interval_ns": self.bar_interval_ns,
            "embargo_bars": self.embargo_bars,
            "label_horizon_bars": self.label_horizon_bars,
            "purge_bars": self.purge_bars,
            "train": self.train.to_dict(),
            "validation": self.validation.to_dict(),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "StudyWindowsV4":
        m = _require_exact_keys(
            raw,
            {
                "train",
                "validation",
                "bar_interval_ns",
                "label_horizon_bars",
                "purge_bars",
                "embargo_bars",
            },
            section="windows",
        )
        tr = _require_exact_keys(
            m["train"], {"start_ns", "end_ns", "bars"}, section="windows.train"
        )
        va = _require_exact_keys(
            m["validation"],
            {"start_ns", "end_ns", "bars"},
            section="windows.validation",
        )
        return cls(
            train=WindowSpanV4(tr["start_ns"], tr["end_ns"], tr["bars"]),
            validation=WindowSpanV4(va["start_ns"], va["end_ns"], va["bars"]),
            bar_interval_ns=m["bar_interval_ns"],
            label_horizon_bars=m["label_horizon_bars"],
            purge_bars=m["purge_bars"],
            embargo_bars=m["embargo_bars"],
        )


@dataclass(frozen=True)
class CostModelV4:
    commission_bps: str
    slippage_bps: str
    borrow_bps_annual: str
    min_trade_notional: str

    def __post_init__(self) -> None:
        _, comm = check_decimal_str(
            self.commission_bps, field_name="cost_model.commission_bps"
        )
        _, slip = check_decimal_str(
            self.slippage_bps, field_name="cost_model.slippage_bps"
        )
        _, borrow = check_decimal_str(
            self.borrow_bps_annual, field_name="cost_model.borrow_bps_annual"
        )
        _, notional = check_decimal_str(
            self.min_trade_notional, field_name="cost_model.min_trade_notional"
        )
        if (
            comm > Decimal(1000)
            or slip > Decimal(1000)
            or borrow > Decimal(10000)
            or notional > Decimal(1_000_000_000)
        ):
            raise StudyV4Error("cost_model value exceeds upper bound")

    def to_dict(self) -> dict[str, Any]:
        return {
            "borrow_bps_annual": self.borrow_bps_annual,
            "commission_bps": self.commission_bps,
            "min_trade_notional": self.min_trade_notional,
            "slippage_bps": self.slippage_bps,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "CostModelV4":
        m = _require_exact_keys(
            raw,
            {
                "commission_bps",
                "slippage_bps",
                "borrow_bps_annual",
                "min_trade_notional",
            },
            section="cost_model",
        )
        return cls(
            commission_bps=m["commission_bps"],
            slippage_bps=m["slippage_bps"],
            borrow_bps_annual=m["borrow_bps_annual"],
            min_trade_notional=m["min_trade_notional"],
        )


@dataclass(frozen=True)
class SearchSpaceV4:
    method: str
    seed: int
    trials: int
    batch_size: int
    param_grid: tuple[tuple[str, tuple[str, ...]], ...]
    architecture_id: str | None = None
    weights_format: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.param_grid, tuple) and all(
            isinstance(item, tuple) and len(item) == 2 for item in self.param_grid
        ):
            object.__setattr__(self, "param_grid", tuple(sorted(self.param_grid)))

    def validate(self, *, task_type: str) -> None:
        if self.method not in SEARCH_METHODS:
            raise StudyV4Error(f"Unsupported search_space.method {self.method!r}")
        check_int(self.seed, low=0, high=2**31 - 1)
        check_int(self.trials, low=1, high=4096)
        check_int(self.batch_size, low=1, high=self.trials)
        if not 1 <= len(self.param_grid) <= 32:
            raise StudyV4Error("search_space.param_grid must have 1..32 keys")
        seen_keys: set[str] = set()
        for key, vals in self.param_grid:
            if not isinstance(key, str) or not _IDENT_KEY_RE.fullmatch(key):
                raise StudyV4Error(f"Invalid param_grid key {key!r}")
            if key in seen_keys:
                raise StudyV4Error(f"Duplicate param_grid key {key!r}")
            seen_keys.add(key)
            if not isinstance(vals, tuple) or not 1 <= len(vals) <= 64:
                raise StudyV4Error(f"param_grid[{key!r}] must have 1..64 values")
            for item in vals:
                text = _require_ascii_str(item, field_name=f"param_grid[{key!r}]")
                if len(text) > 128:
                    raise StudyV4Error(f"param_grid[{key!r}] value exceeds 128 chars")
                lowered = text.lower()
                if any(tok in lowered for tok in _FORBIDDEN_UNSAFE_TOKENS):
                    raise StudyV4Error(
                        f"Unsafe serialization/executable token in param_grid[{key!r}]={text!r}"
                    )

        if task_type == "deep_learning_factor":
            if self.architecture_id not in ALLOWED_ARCHITECTURES:
                raise StudyV4Error(
                    "deep_learning_factor requires allowlisted search_space.architecture_id"
                )
            if self.weights_format not in ALLOWED_WEIGHTS_FORMATS:
                raise StudyV4Error(
                    "deep_learning_factor requires weights_format in ('safetensors', 'canonical_json_weights')"
                )
        else:
            if (
                self.architecture_id is not None
                and self.architecture_id not in ALLOWED_ARCHITECTURES
            ):
                raise StudyV4Error("Unsupported search_space.architecture_id")
            if (
                self.weights_format is not None
                and self.weights_format not in ALLOWED_WEIGHTS_FORMATS
            ):
                raise StudyV4Error("Unsupported search_space.weights_format")

    def to_dict(self) -> dict[str, Any]:
        return {
            "architecture_id": self.architecture_id,
            "batch_size": self.batch_size,
            "method": self.method,
            "param_grid": {k: list(v) for k, v in sorted(self.param_grid)},
            "seed": self.seed,
            "trials": self.trials,
            "weights_format": self.weights_format,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "SearchSpaceV4":
        m = _require_exact_keys(
            raw,
            {
                "method",
                "seed",
                "trials",
                "batch_size",
                "param_grid",
                "architecture_id",
                "weights_format",
            },
            section="search_space",
        )
        grid_raw = m["param_grid"]
        if not isinstance(grid_raw, Mapping):
            raise StudyV4Error("search_space.param_grid must be an object")
        grid_items: list[tuple[str, tuple[str, ...]]] = []
        for k in sorted(grid_raw.keys()):
            v = grid_raw[k]
            if not isinstance(v, list) or any(not isinstance(x, str) for x in v):
                raise PrecisionViolationError(
                    f"search_space.param_grid[{k!r}] must be a list of canonical strings"
                )
            grid_items.append((k, tuple(v)))
        return cls(
            method=m["method"],
            seed=m["seed"],
            trials=m["trials"],
            batch_size=m["batch_size"],
            param_grid=tuple(grid_items),
            architecture_id=m["architecture_id"],
            weights_format=m["weights_format"],
        )


@dataclass(frozen=True)
class ConstraintsV4:
    long_only: bool
    max_turnover: str
    max_pairwise_corr: str
    min_single_weight: str
    max_single_weight: str
    min_coverage_ratio: str

    def __post_init__(self) -> None:
        _require_bool(self.long_only, field_name="constraints.long_only")
        _, turnover = check_decimal_str(
            self.max_turnover, field_name="constraints.max_turnover"
        )
        _, corr = check_decimal_str(
            self.max_pairwise_corr, field_name="constraints.max_pairwise_corr"
        )
        _, min_w = check_decimal_str(
            self.min_single_weight,
            field_name="constraints.min_single_weight",
            signed=True,
        )
        _, max_w = check_decimal_str(
            self.max_single_weight, field_name="constraints.max_single_weight"
        )
        _, cov = check_decimal_str(
            self.min_coverage_ratio, field_name="constraints.min_coverage_ratio"
        )
        if not Decimal(0) < turnover <= Decimal(100):
            raise StudyV4Error("constraints.max_turnover must be in (0, 100]")
        if not Decimal(0) < corr <= Decimal(1):
            raise StudyV4Error("constraints.max_pairwise_corr must be in (0, 1]")
        if not Decimal(-1) <= min_w <= Decimal(1):
            raise StudyV4Error("constraints.min_single_weight must be in [-1, 1]")
        if self.long_only and min_w < Decimal(0):
            raise StudyV4Error("long_only=True requires min_single_weight >= 0")
        if not Decimal(0) < max_w <= Decimal(1) or min_w > max_w:
            raise StudyV4Error("Invalid single_weight bounds")
        if not Decimal(0) < cov <= Decimal(1):
            raise StudyV4Error("constraints.min_coverage_ratio must be in (0, 1]")

    def to_dict(self) -> dict[str, Any]:
        return {
            "long_only": self.long_only,
            "max_pairwise_corr": self.max_pairwise_corr,
            "max_single_weight": self.max_single_weight,
            "max_turnover": self.max_turnover,
            "min_coverage_ratio": self.min_coverage_ratio,
            "min_single_weight": self.min_single_weight,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ConstraintsV4":
        m = _require_exact_keys(
            raw,
            {
                "long_only",
                "max_turnover",
                "max_pairwise_corr",
                "min_single_weight",
                "max_single_weight",
                "min_coverage_ratio",
            },
            section="constraints",
        )
        return cls(
            long_only=m["long_only"],
            max_turnover=m["max_turnover"],
            max_pairwise_corr=m["max_pairwise_corr"],
            min_single_weight=m["min_single_weight"],
            max_single_weight=m["max_single_weight"],
            min_coverage_ratio=m["min_coverage_ratio"],
        )


@dataclass(frozen=True)
class ObjectiveV4:
    primary_metric: str
    direction: str
    min_accept_threshold: str
    weights: tuple[tuple[str, str], ...]

    def __post_init__(self) -> None:
        if isinstance(self.weights, tuple) and all(
            isinstance(item, tuple) and len(item) == 2 for item in self.weights
        ):
            object.__setattr__(self, "weights", tuple(sorted(self.weights)))

    def validate(self, *, n_assets: int) -> None:
        if self.primary_metric not in PRIMARY_METRICS:
            raise StudyV4Error(f"Unsupported primary_metric {self.primary_metric!r}")
        if n_assets == 1 and self.primary_metric in ("rank_ic", "ic_ir"):
            raise StudyV4Error(
                "Cross-sectional rank_ic/ic_ir is forbidden when tensor_shape N == 1"
            )
        if self.direction not in ("maximize", "minimize"):
            raise StudyV4Error("objective.direction must be 'maximize' or 'minimize'")
        check_decimal_str(
            self.min_accept_threshold,
            field_name="objective.min_accept_threshold",
            signed=True,
        )
        if not 1 <= len(self.weights) <= 16:
            raise StudyV4Error("objective.weights must contain 1..16 entries")
        has_nonzero = False
        seen: set[str] = set()
        for k, v in self.weights:
            if not isinstance(k, str) or not _IDENT_KEY_RE.fullmatch(k) or k in seen:
                raise StudyV4Error(f"Invalid objective.weights key {k!r}")
            seen.add(k)
            _, dec = check_decimal_str(
                v, field_name=f"objective.weights[{k!r}]", signed=True
            )
            if dec != Decimal(0):
                has_nonzero = True
        if not has_nonzero:
            raise StudyV4Error(
                "objective.weights requires at least one non-zero weight"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "direction": self.direction,
            "min_accept_threshold": self.min_accept_threshold,
            "primary_metric": self.primary_metric,
            "weights": {k: v for k, v in sorted(self.weights)},
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ObjectiveV4":
        m = _require_exact_keys(
            raw,
            {"primary_metric", "direction", "min_accept_threshold", "weights"},
            section="objective",
        )
        w_raw = m["weights"]
        if not isinstance(w_raw, Mapping):
            raise StudyV4Error("objective.weights must be an object")
        weights = tuple((k, w_raw[k]) for k in sorted(w_raw.keys()))
        return cls(
            primary_metric=m["primary_metric"],
            direction=m["direction"],
            min_accept_threshold=m["min_accept_threshold"],
            weights=weights,
        )


@dataclass(frozen=True)
class BudgetV4:
    max_wall_seconds: int
    max_compute_units: str
    max_attempts: int
    priority: int
    expires_at: int

    def __post_init__(self) -> None:
        check_int(self.max_wall_seconds, low=30, high=86_400)
        _, cu = check_decimal_str(
            self.max_compute_units, field_name="budget.max_compute_units"
        )
        if not Decimal(0) < cu <= Decimal(100_000):
            raise StudyV4Error("budget.max_compute_units must be in (0, 100000]")
        check_int(self.max_attempts, low=1, high=128)
        check_int(self.priority, low=0, high=9)
        check_int(self.expires_at, low=1, high=2**40)

    @property
    def max_cu_decimal(self) -> Decimal:
        return Decimal(self.max_compute_units)

    def to_dict(self) -> dict[str, Any]:
        return {
            "expires_at": self.expires_at,
            "max_attempts": self.max_attempts,
            "max_compute_units": self.max_compute_units,
            "max_wall_seconds": self.max_wall_seconds,
            "priority": self.priority,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "BudgetV4":
        m = _require_exact_keys(
            raw,
            {
                "max_wall_seconds",
                "max_compute_units",
                "max_attempts",
                "priority",
                "expires_at",
            },
            section="budget",
        )
        return cls(
            max_wall_seconds=m["max_wall_seconds"],
            max_compute_units=m["max_compute_units"],
            max_attempts=m["max_attempts"],
            priority=m["priority"],
            expires_at=m["expires_at"],
        )


@dataclass(frozen=True)
class VerificationPolicyV4:
    mode: str
    abs_tol: str
    rel_tol: str
    spotcheck_fraction: str
    deterministic_seed: int

    def validate(self, *, compute_dtype: str) -> None:
        if self.mode not in VERIFICATION_MODES:
            raise StudyV4Error(f"Unsupported verification_policy.mode {self.mode!r}")
        check_int(self.deterministic_seed, low=0, high=2**31 - 1)
        _, abs_dec = check_decimal_str(
            self.abs_tol, field_name="verification_policy.abs_tol"
        )
        _, rel_dec = check_decimal_str(
            self.rel_tol, field_name="verification_policy.rel_tol"
        )
        _, frac_dec = check_decimal_str(
            self.spotcheck_fraction, field_name="verification_policy.spotcheck_fraction"
        )
        if self.mode == "exact_decimal":
            if (
                compute_dtype != "decimal_exact"
                or abs_dec != Decimal(0)
                or rel_dec != Decimal(0)
                or frac_dec != Decimal(1)
            ):
                raise StudyV4Error(
                    "exact_decimal verification requires compute_dtype='decimal_exact', abs_tol='0', rel_tol='0', spotcheck_fraction='1'"
                )
        else:
            if not (
                Decimal(0) < abs_dec <= Decimal("0.01")
                and Decimal(0) < rel_dec <= Decimal("0.05")
                and Decimal(0) < frac_dec <= Decimal(1)
            ):
                raise StudyV4Error(
                    "seeded_cpu_spotcheck requires 0 < abs_tol <= 0.01, 0 < rel_tol <= 0.05, 0 < spotcheck_fraction <= 1"
                )

    def to_dict(self) -> dict[str, Any]:
        return {
            "abs_tol": self.abs_tol,
            "deterministic_seed": self.deterministic_seed,
            "mode": self.mode,
            "rel_tol": self.rel_tol,
            "spotcheck_fraction": self.spotcheck_fraction,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "VerificationPolicyV4":
        m = _require_exact_keys(
            raw,
            {
                "mode",
                "abs_tol",
                "rel_tol",
                "spotcheck_fraction",
                "deterministic_seed",
            },
            section="verification_policy",
        )
        return cls(
            mode=m["mode"],
            abs_tol=m["abs_tol"],
            rel_tol=m["rel_tol"],
            spotcheck_fraction=m["spotcheck_fraction"],
            deterministic_seed=m["deterministic_seed"],
        )


@dataclass(frozen=True)
class MatrixModeV4:
    layout: str
    tensor_shape: tuple[int, int, int]
    block_shape: tuple[int, int]
    max_parallel_shards: int
    compute_dtype: str
    verification_policy: VerificationPolicyV4

    def validate(self, *, windows: StudyWindowsV4) -> None:
        if self.layout not in MATRIX_LAYOUTS:
            raise StudyV4Error(f"Unsupported matrix_mode.layout {self.layout!r}")
        if self.compute_dtype not in COMPUTE_DTYPES:
            raise StudyV4Error(
                f"Unsupported matrix_mode.compute_dtype {self.compute_dtype!r}"
            )
        if len(self.tensor_shape) != 3:
            raise StudyV4Error("matrix_mode.tensor_shape must be [T, N, F]")
        t_dim, n_dim, f_dim = self.tensor_shape
        check_int(t_dim, low=1, high=1_000_000)
        check_int(n_dim, low=1, high=100_000)
        check_int(f_dim, low=1, high=100_000)
        min_bars = (
            windows.train.bars
            + windows.purge_bars
            + windows.embargo_bars
            + windows.validation.bars
        )
        if t_dim < min_bars:
            raise StudyV4Error(
                f"tensor_shape[0]={t_dim} is smaller than train+purge+embargo+validation={min_bars}"
            )
        if len(self.block_shape) != 2:
            raise StudyV4Error("matrix_mode.block_shape must be [rows, cols]")
        b_rows, b_cols = self.block_shape
        check_int(b_rows, low=1, high=65_536)
        check_int(b_cols, low=1, high=65_536)
        check_int(self.max_parallel_shards, low=1, high=32)
        if self.layout == "symmetric_tiles":
            if b_rows != b_cols or b_rows > f_dim:
                raise StudyV4Error(
                    "symmetric_tiles requires square block_shape <= F dimension"
                )
        else:
            if b_rows > t_dim or b_cols > max(n_dim, f_dim):
                raise StudyV4Error("block_shape exceeds tensor_shape dimensions")
        self.verification_policy.validate(compute_dtype=self.compute_dtype)

    def to_dict(self) -> dict[str, Any]:
        return {
            "block_shape": list(self.block_shape),
            "compute_dtype": self.compute_dtype,
            "layout": self.layout,
            "max_parallel_shards": self.max_parallel_shards,
            "tensor_shape": list(self.tensor_shape),
            "verification_policy": self.verification_policy.to_dict(),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "MatrixModeV4":
        m = _require_exact_keys(
            raw,
            {
                "layout",
                "tensor_shape",
                "block_shape",
                "max_parallel_shards",
                "compute_dtype",
                "verification_policy",
            },
            section="matrix_mode",
        )
        ts = m["tensor_shape"]
        bs = m["block_shape"]
        if not isinstance(ts, list) or len(ts) != 3:
            raise StudyV4Error("matrix_mode.tensor_shape must be a 3-integer list")
        if not isinstance(bs, list) or len(bs) != 2:
            raise StudyV4Error("matrix_mode.block_shape must be a 2-integer list")
        return cls(
            layout=m["layout"],
            tensor_shape=(ts[0], ts[1], ts[2]),
            block_shape=(bs[0], bs[1]),
            max_parallel_shards=m["max_parallel_shards"],
            compute_dtype=m["compute_dtype"],
            verification_policy=VerificationPolicyV4.from_dict(
                m["verification_policy"]
            ),
        )


@dataclass(frozen=True)
class GpuPolicyV4:
    estimated_vram_mb: int
    preferred_tiers: tuple[str, ...]
    allow_chunk_downsize: bool
    min_block_shape: tuple[int, int]

    def validate(self, *, compute: str, matrix_mode: MatrixModeV4) -> None:
        _require_bool(
            self.allow_chunk_downsize, field_name="gpu_policy.allow_chunk_downsize"
        )
        if len(self.min_block_shape) != 2:
            raise StudyV4Error("gpu_policy.min_block_shape must be [rows, cols]")
        min_r, min_c = self.min_block_shape
        b_r, b_c = matrix_mode.block_shape
        check_int(min_r, low=1, high=b_r)
        check_int(min_c, low=1, high=b_c)
        if (
            not self.allow_chunk_downsize
            and self.min_block_shape != matrix_mode.block_shape
        ):
            raise StudyV4Error(
                "allow_chunk_downsize=False requires min_block_shape == block_shape"
            )
        if matrix_mode.layout == "symmetric_tiles" and min_r != min_c:
            raise StudyV4Error("symmetric_tiles requires square min_block_shape")

        if compute in ("cpu", "data_local"):
            if (
                type(self.estimated_vram_mb) is not int
                or self.estimated_vram_mb != 0
                or len(self.preferred_tiers) != 0
                or self.allow_chunk_downsize
            ):
                raise StudyV4Error(
                    "CPU/data_local compute requires estimated_vram_mb=0, preferred_tiers=[], allow_chunk_downsize=False"
                )
        else:
            check_int(self.estimated_vram_mb, low=128, high=655_360)
            if not 1 <= len(self.preferred_tiers) <= 4:
                raise StudyV4Error(
                    "GPU compute requires 1..4 preferred_tiers from ('T4', 'L4', 'A100', 'H100')"
                )
            seen: set[str] = set()
            for tier in self.preferred_tiers:
                if tier not in GPU_TIERS or tier in seen:
                    raise StudyV4Error(
                        f"Invalid or duplicate preferred GPU tier {tier!r}"
                    )
                seen.add(tier)

    def to_dict(self) -> dict[str, Any]:
        return {
            "allow_chunk_downsize": self.allow_chunk_downsize,
            "estimated_vram_mb": self.estimated_vram_mb,
            "min_block_shape": list(self.min_block_shape),
            "preferred_tiers": list(self.preferred_tiers),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "GpuPolicyV4":
        m = _require_exact_keys(
            raw,
            {
                "estimated_vram_mb",
                "preferred_tiers",
                "allow_chunk_downsize",
                "min_block_shape",
            },
            section="gpu_policy",
        )
        tiers = m["preferred_tiers"]
        mbs = m["min_block_shape"]
        if not isinstance(tiers, list) or any(not isinstance(t, str) for t in tiers):
            raise StudyV4Error("gpu_policy.preferred_tiers must be a list of strings")
        if not isinstance(mbs, list) or len(mbs) != 2:
            raise StudyV4Error("gpu_policy.min_block_shape must be a 2-integer list")
        return cls(
            estimated_vram_mb=m["estimated_vram_mb"],
            preferred_tiers=tuple(tiers),
            allow_chunk_downsize=m["allow_chunk_downsize"],
            min_block_shape=(mbs[0], mbs[1]),
        )


@dataclass(frozen=True)
class StudyRequestV4:
    """Canonical `research.v4` matrix & GPU study plan declaration."""

    schema: str
    task_type: str
    request_id: str
    research_id: str
    version: int
    as_of_ns: str
    execution_venue: str
    universe_ref: ObjectRef
    dataset_refs: tuple[ObjectRef, ...]
    factor_refs: tuple[ObjectRef, ...]
    corr_matrix_refs: tuple[ObjectRef, ...]
    model_refs: tuple[ObjectRef, ...]
    windows: StudyWindowsV4
    cost_model: CostModelV4
    search_space: SearchSpaceV4
    constraints: ConstraintsV4
    objective: ObjectiveV4
    budget: BudgetV4
    matrix_mode: MatrixModeV4
    compute: str
    cpu_fallback: bool
    gpu_policy: GpuPolicyV4

    def __post_init__(self) -> None:
        if self.schema != SCHEMA_V4:
            raise StudyV4Error(f"Expected schema {SCHEMA_V4!r}, got {self.schema!r}")
        if self.task_type not in TASK_TYPES:
            raise StudyV4Error(f"Unsupported task_type {self.task_type!r}")
        if not isinstance(self.request_id, str) or not _REQUEST_ID_RE.fullmatch(
            self.request_id
        ):
            raise StudyV4Error("Invalid request_id format")
        if not isinstance(self.research_id, str) or not _RESEARCH_ID_RE.fullmatch(
            self.research_id
        ):
            raise StudyV4Error("Invalid research_id format")
        check_int(self.version, low=1, high=1_000_000)
        cutoff_ns = parse_utc_nanos_str(self.as_of_ns, field_name="as_of_ns")
        if cutoff_ns <= 0:
            raise StudyV4Error("as_of_ns must be positive")
        if self.execution_venue not in EXECUTION_VENUES:
            raise StudyV4Error(f"Unsupported execution_venue {self.execution_venue!r}")
        if self.compute not in COMPUTE_MODES:
            raise StudyV4Error(f"Unsupported compute mode {self.compute!r}")
        _require_bool(self.cpu_fallback, field_name="cpu_fallback")
        if self.cpu_fallback and self.compute != "prefer_gpu":
            raise StudyV4Error(
                "cpu_fallback=True is only permitted when compute='prefer_gpu'"
            )

        parse_pinned_object_ref(
            self.universe_ref, allowed_kinds=UNIVERSE_KINDS, field_name="universe_ref"
        )
        if len(self.dataset_refs) > 64:
            raise StudyV4Error("dataset_refs exceeds 64 limit")
        if len(self.factor_refs) > 256:
            raise StudyV4Error("factor_refs exceeds 256 limit")
        if len(self.corr_matrix_refs) > 16:
            raise StudyV4Error("corr_matrix_refs exceeds 16 limit")
        if len(self.model_refs) > 16:
            raise StudyV4Error("model_refs exceeds 16 limit")

        for r in self.dataset_refs:
            parse_pinned_object_ref(
                r, allowed_kinds=DATASET_KINDS, field_name="dataset_refs"
            )
        for r in self.factor_refs:
            parse_pinned_object_ref(
                r, allowed_kinds=FACTOR_KINDS, field_name="factor_refs"
            )
        for r in self.corr_matrix_refs:
            parse_pinned_object_ref(
                r, allowed_kinds=("factor_corr_matrix",), field_name="corr_matrix_refs"
            )
        for r in self.model_refs:
            parse_pinned_object_ref(
                r, allowed_kinds=("model_artifact",), field_name="model_refs"
            )

        # Cross-slot version/digest conflict check across all pinned ObjectRefs.
        slots: dict[tuple[str, str, str], str] = {}
        for item in (
            self.universe_ref,
            *self.dataset_refs,
            *self.factor_refs,
            *self.corr_matrix_refs,
            *self.model_refs,
        ):
            prior = slots.get(item.identity_slot)
            if prior is not None and prior != item.digest:
                raise VersionConflictError(
                    f"Conflicting digests for {item.identity_slot}: {prior} vs {item.digest}"
                )
            slots[item.identity_slot] = item.digest

        if self.task_type == "factor_mining" and not self.dataset_refs:
            raise MissingStudyInputError(
                "factor_mining requires at least one dataset_ref"
            )
        if self.task_type == "factor_correlation" and not (
            len(self.factor_refs) >= 2
            or (len(self.factor_refs) >= 1 and len(self.corr_matrix_refs) == 1)
        ):
            raise MissingStudyInputError(
                "factor_correlation requires >=2 factor_refs (or >=1 with 1 base corr_matrix_ref)"
            )
        if self.task_type == "deep_learning_factor" and not (
            self.dataset_refs or self.factor_refs
        ):
            raise MissingStudyInputError(
                "deep_learning_factor requires dataset_refs or factor_refs"
            )
        if self.task_type == "factor_combination_search" and not (
            len(self.factor_refs) >= 2 and (self.corr_matrix_refs or self.dataset_refs)
        ):
            raise MissingStudyInputError(
                "factor_combination_search requires >=2 factor_refs and corr_matrix_refs/dataset_refs"
            )

        if cutoff_ns > self.budget.expires_at * 1_000_000_000:
            raise StudyV4Error("as_of_ns cannot exceed budget.expires_at")

        self.windows.validate(task_type=self.task_type, cutoff_ns=cutoff_ns)
        self.matrix_mode.validate(windows=self.windows)
        self.search_space.validate(task_type=self.task_type)
        self.objective.validate(n_assets=self.matrix_mode.tensor_shape[1])
        self.gpu_policy.validate(compute=self.compute, matrix_mode=self.matrix_mode)

    @property
    def expires_at(self) -> int:
        return self.budget.expires_at

    @property
    def priority(self) -> int:
        return self.budget.priority

    @property
    def limit(self) -> int:
        return self.budget.max_attempts

    @property
    def rounds(self) -> int:
        return (
            self.search_space.trials + self.search_space.batch_size - 1
        ) // self.search_space.batch_size

    @property
    def is_synthetic(self) -> bool:
        return self.universe_ref.id.startswith("synthetic/") and all(
            r.id.startswith("synthetic/") for r in self.dataset_refs
        )

    @property
    def snapshot(self) -> str:
        return "synthetic" if self.is_synthetic else self.universe_ref.hex_digest

    def all_input_refs(self) -> tuple[ObjectRef, ...]:
        return (
            self.universe_ref,
            *self.dataset_refs,
            *self.factor_refs,
            *self.corr_matrix_refs,
            *self.model_refs,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "as_of_ns": self.as_of_ns,
            "budget": self.budget.to_dict(),
            "compute": self.compute,
            "constraints": self.constraints.to_dict(),
            "corr_matrix_refs": [r.to_dict() for r in self.corr_matrix_refs],
            "cost_model": self.cost_model.to_dict(),
            "cpu_fallback": self.cpu_fallback,
            "dataset_refs": [r.to_dict() for r in self.dataset_refs],
            "execution_venue": self.execution_venue,
            "factor_refs": [r.to_dict() for r in self.factor_refs],
            "gpu_policy": self.gpu_policy.to_dict(),
            "matrix_mode": self.matrix_mode.to_dict(),
            "model_refs": [r.to_dict() for r in self.model_refs],
            "objective": self.objective.to_dict(),
            "request_id": self.request_id,
            "research_id": self.research_id,
            "schema": self.schema,
            "search_space": self.search_space.to_dict(),
            "task_type": self.task_type,
            "universe_ref": self.universe_ref.to_dict(),
            "version": self.version,
            "windows": self.windows.to_dict(),
        }

    def canonical_bytes(self) -> bytes:
        raw = encode(self.to_canonical_dict())
        if len(raw) > MAX_V4_BYTES:
            raise StudyV4Error("Canonical research.v4 payload exceeds MAX_V4_BYTES")
        return raw

    @property
    def canonical_json(self) -> str:
        return self.canonical_bytes().decode("ascii")

    @property
    def key(self) -> str:
        return digest(self.canonical_bytes())

    def preview(self, *, now_ts: int | None = None) -> dict[str, Any]:
        if now_ts is not None and self.expires_at <= now_ts:
            raise ExpiredStudyPlanError("Cannot preview an expired research.v4 plan")
        return {
            "research_id": self.research_id,
            "version": self.version,
            "digest": self.key,
            "canonical": self.canonical_json,
            "max_attempts": self.limit,
            "rounds": self.rounds,
            "schema_version": SCHEMA_V4,
            "task_type": self.task_type,
            "request_id": self.request_id,
            "lifecycle_stage": "draft",
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "StudyRequestV4":
        m = _require_exact_keys(
            raw,
            {
                "schema",
                "task_type",
                "request_id",
                "research_id",
                "version",
                "as_of_ns",
                "execution_venue",
                "universe_ref",
                "dataset_refs",
                "factor_refs",
                "corr_matrix_refs",
                "model_refs",
                "windows",
                "cost_model",
                "search_space",
                "constraints",
                "objective",
                "budget",
                "matrix_mode",
                "compute",
                "cpu_fallback",
                "gpu_policy",
            },
            section="research.v4",
        )
        for list_field in (
            "dataset_refs",
            "factor_refs",
            "corr_matrix_refs",
            "model_refs",
        ):
            if not isinstance(m[list_field], list):
                raise StudyV4Error(f"{list_field} must be a JSON array")

        return cls(
            schema=m["schema"],
            task_type=m["task_type"],
            request_id=m["request_id"],
            research_id=m["research_id"],
            version=m["version"],
            as_of_ns=m["as_of_ns"],
            execution_venue=m["execution_venue"],
            universe_ref=parse_pinned_object_ref(
                m["universe_ref"],
                allowed_kinds=UNIVERSE_KINDS,
                field_name="universe_ref",
            ),
            dataset_refs=tuple(
                parse_pinned_object_ref(
                    x, allowed_kinds=DATASET_KINDS, field_name="dataset_refs"
                )
                for x in m["dataset_refs"]
            ),
            factor_refs=tuple(
                parse_pinned_object_ref(
                    x, allowed_kinds=FACTOR_KINDS, field_name="factor_refs"
                )
                for x in m["factor_refs"]
            ),
            corr_matrix_refs=tuple(
                parse_pinned_object_ref(
                    x,
                    allowed_kinds=("factor_corr_matrix",),
                    field_name="corr_matrix_refs",
                )
                for x in m["corr_matrix_refs"]
            ),
            model_refs=tuple(
                parse_pinned_object_ref(
                    x, allowed_kinds=("model_artifact",), field_name="model_refs"
                )
                for x in m["model_refs"]
            ),
            windows=StudyWindowsV4.from_dict(m["windows"]),
            cost_model=CostModelV4.from_dict(m["cost_model"]),
            search_space=SearchSpaceV4.from_dict(m["search_space"]),
            constraints=ConstraintsV4.from_dict(m["constraints"]),
            objective=ObjectiveV4.from_dict(m["objective"]),
            budget=BudgetV4.from_dict(m["budget"]),
            matrix_mode=MatrixModeV4.from_dict(m["matrix_mode"]),
            compute=m["compute"],
            cpu_fallback=m["cpu_fallback"],
            gpu_policy=GpuPolicyV4.from_dict(m["gpu_policy"]),
        )

    @classmethod
    def compile(
        cls, raw: str | bytes, *, now_ts: int | None = None
    ) -> "StudyRequestV4":
        parsed = decode_strict_json(raw, max_bytes=MAX_V4_BYTES)
        req = cls.from_dict(parsed)
        if now_ts is not None and req.expires_at <= now_ts:
            raise ExpiredStudyPlanError("research.v4 plan has expired")
        return req

    @classmethod
    def load(cls, data: bytes, expected_key: str) -> "StudyRequestV4":
        req = cls.compile(data)
        if req.canonical_bytes() != data or req.key != check_digest(expected_key):
            raise StudyV4Error("research.v4 canonical digest mismatch")
        return req


def load_any_study_request(
    data: bytes, expected_key: str
) -> Request | EvidenceRequest | StudyRequestV4:
    """Load `research.v2`, `research.v3`, or `research.v4` preserving v2/v3 byte-for-byte."""
    parsed = decode_strict_json(data, max_bytes=MAX_V4_BYTES)
    if parsed.get("schema") == SCHEMA_V4:
        return StudyRequestV4.load(data, expected_key)
    return load_legacy_request(data, expected_key)


def validate_v4_submission_context(
    request: StudyRequestV4,
    *,
    catalog_envelopes: Mapping[tuple[str, str, str], Envelope],
    now_ts: int,
) -> None:
    """Validate a `StudyRequestV4` against pinned catalog envelopes, venue licenses, and holdout barriers."""
    if request.expires_at <= now_ts:
        raise ExpiredStudyPlanError("research.v4 plan is expired")

    cutoff_ns = parse_utc_nanos_str(request.as_of_ns, field_name="as_of_ns")
    license_target = (
        "hosted_colab"
        if request.execution_venue == "hosted_colab"
        else "cross_device"
        if request.execution_venue == "research_node"
        else "local"
    )

    for ref in request.all_input_refs():
        env = catalog_envelopes.get(ref.identity_slot)
        if env is None:
            raise MissingStudyInputError(
                f"Missing required input {ref.canonical_uri} in catalog"
            )
        if env.ref.digest != ref.digest:
            raise VersionConflictError(
                f"Catalog digest conflict for {ref.identity_slot}: expected {ref.digest}, catalog has {env.ref.digest}"
            )
        if env.visibility_partition != "dev":
            raise HoldoutContaminationError(
                f"Input {ref.canonical_uri} belongs to visibility_partition={env.visibility_partition!r}; holdout is forbidden"
            )
        if env.as_of_ns > cutoff_ns:
            raise PitLookaheadError(
                f"Input {ref.canonical_uri} as_of_ns={env.as_of_ns} exceeds request as_of_ns={cutoff_ns}"
            )
        if not env.license.allows_target(license_target, at_ns=cutoff_ns):
            raise DatasetLicenseError(
                f"Input {ref.canonical_uri} license does not permit target {license_target!r} (hosted_colab={env.license.hosted_colab})"
            )


@dataclass(frozen=True)
class MatrixResultManifestV4:
    """Verified completion receipt for a `research.v4` study (`research-v4-result.v1`)."""

    schema: str
    task_type: str
    request_digest: str
    completed_shards: int
    total_shards: int
    verification_mode: str
    verification_passed: bool
    max_abs_error: str
    max_rel_error: str
    primary_metric_name: str
    primary_metric_value: str
    net_return: str | None
    rank_ic: str | None
    turnover: str | None
    emitted_refs: tuple[ObjectRef, ...]
    allocated_tier: str
    estimated_vram_mb: int
    peak_vram_mb: int
    wall_seconds: int
    compute_units_charged: str
    degradation_reason: str
    execution_verification: str

    def validate_against(self, request: StudyRequestV4) -> None:
        if self.schema != RESULT_SCHEMA_V4:
            raise StudyV4Error(f"Expected schema {RESULT_SCHEMA_V4!r}")
        if self.task_type != request.task_type:
            raise StudyV4Error("Result task_type mismatch")
        if check_digest(self.request_digest) != request.key:
            raise StudyV4Error("Result request_digest does not match request.key")
        check_int(
            self.total_shards, low=1, high=request.matrix_mode.max_parallel_shards
        )
        if self.completed_shards != self.total_shards:
            raise StudyV4Error("Incomplete matrix shards cannot seal a verified result")
        if self.verification_mode != request.matrix_mode.verification_policy.mode:
            raise StudyV4Error("verification_mode mismatch")
        if self.verification_passed is not True:
            raise StudyV4Error("verification_passed must be True")
        _, abs_err = check_decimal_str(self.max_abs_error, field_name="max_abs_error")
        _, rel_err = check_decimal_str(self.max_rel_error, field_name="max_rel_error")
        abs_tol = Decimal(request.matrix_mode.verification_policy.abs_tol)
        rel_tol = Decimal(request.matrix_mode.verification_policy.rel_tol)
        if abs_err > abs_tol or rel_err > rel_tol:
            raise StudyV4Error(
                "Verification spotcheck error exceeds declared tolerance"
            )

        if self.primary_metric_name != request.objective.primary_metric:
            raise StudyV4Error("primary_metric_name mismatch")
        _, primary = check_decimal_str(
            self.primary_metric_value, field_name="primary_metric_value", signed=True
        )
        if request.matrix_mode.tensor_shape[1] == 1 and self.rank_ic is not None:
            raise StudyV4Error("Single-asset result must set rank_ic=None")
        if self.rank_ic is not None:
            _, ic_val = check_decimal_str(
                self.rank_ic, field_name="rank_ic", signed=True
            )
            if ic_val.copy_abs() > Decimal(1):
                raise StudyV4Error("rank_ic out of [-1, 1] bounds")
        if self.net_return is not None:
            check_decimal_str(self.net_return, field_name="net_return", signed=True)
        if self.primary_metric_name in ("rank_ic", "net_return"):
            field = (
                self.rank_ic
                if self.primary_metric_name == "rank_ic"
                else self.net_return
            )
            if field is None or Decimal(field) != primary:
                raise StudyV4Error("primary_metric_value differs from its named metric")
        if self.turnover is not None:
            check_decimal_str(self.turnover, field_name="turnover", signed=False)
        if not 1 <= len(self.emitted_refs) <= 64:
            raise StudyV4Error("emitted_refs must contain 1..64 ObjectRefs")
        for ref in self.emitted_refs:
            parse_pinned_object_ref(
                ref, allowed_kinds=OBJECT_KINDS, field_name="emitted_refs"
            )

        check_int(self.wall_seconds, low=1, high=request.budget.max_wall_seconds)
        _, cu_charged = check_decimal_str(
            self.compute_units_charged, field_name="compute_units_charged"
        )
        if cu_charged > request.budget.max_cu_decimal:
            raise StudyV4Error("compute_units_charged exceeds budget.max_compute_units")
        if not _IDENT_KEY_RE.fullmatch(self.degradation_reason):
            raise StudyV4Error("Invalid degradation_reason token")
        if self.execution_verification not in (
            "hardware_verified",
            "simulated_verification",
            "cpu_exact",
        ):
            raise StudyV4Error("Invalid execution_verification label")

        if (
            type(self.peak_vram_mb) is not int
            or not 0 <= self.peak_vram_mb <= 1_048_576
        ):
            raise StudyV4Error("Invalid peak_vram_mb")
        if self.allocated_tier == "CPU":
            if self.peak_vram_mb or self.execution_verification != "cpu_exact":
                raise StudyV4Error("CPU requires zero peak_vram_mb and cpu_exact")
            if request.compute == "gpu_only" or (
                request.compute == "prefer_gpu" and not request.cpu_fallback
            ):
                raise StudyV4Error(
                    "CPU allocation forbidden when cpu_fallback is not permitted"
                )
        elif self.allocated_tier in GPU_TIERS:
            if (
                request.compute not in ("prefer_gpu", "gpu_only")
                or self.execution_verification == "cpu_exact"
                or self.peak_vram_mb <= 0
            ):
                raise StudyV4Error(
                    "Unexpected GPU tier allocation or zero peak_vram_mb"
                )
        else:
            raise StudyV4Error(f"Unsupported allocated_tier {self.allocated_tier!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "allocated_tier": self.allocated_tier,
            "completed_shards": self.completed_shards,
            "compute_units_charged": self.compute_units_charged,
            "degradation_reason": self.degradation_reason,
            "emitted_refs": [r.to_dict() for r in self.emitted_refs],
            "estimated_vram_mb": self.estimated_vram_mb,
            "execution_verification": self.execution_verification,
            "max_abs_error": self.max_abs_error,
            "max_rel_error": self.max_rel_error,
            "net_return": self.net_return,
            "peak_vram_mb": self.peak_vram_mb,
            "primary_metric_name": self.primary_metric_name,
            "primary_metric_value": self.primary_metric_value,
            "rank_ic": self.rank_ic,
            "request_digest": self.request_digest,
            "schema": self.schema,
            "task_type": self.task_type,
            "total_shards": self.total_shards,
            "turnover": self.turnover,
            "verification_mode": self.verification_mode,
            "verification_passed": self.verification_passed,
            "wall_seconds": self.wall_seconds,
        }


def _synthetic_ref(kind: str, slug: str, version: int | str = 1) -> ObjectRef:
    tag = format_sha256_digest(encode(["synthetic-v4", kind, slug, str(version)]))
    return ObjectRef(kind=kind, id=slug, version=version, digest=tag)


def _synthetic_envelope(
    ref: ObjectRef,
    *,
    hosted_colab: bool = True,
    visibility_partition: str = "dev",
    as_of_ns: int = 1_717_200_000_000_000_000,
) -> Envelope:
    return Envelope(
        ref=ref,
        source="synthetic",
        created_at_ns=as_of_ns,
        as_of_ns=as_of_ns,
        license=LicensePolicy(
            license_id="synthetic-research-v1",
            cross_device=True,
            hosted_colab=hosted_colab,
            display_allowed=True,
            derive_allowed=True,
            expires_at_ns=4_102_444_800_000_000_000,
        ),
        visibility_partition=visibility_partition,
        quality_status="synthetic",
        review_state="research_only",
    )


def build_synthetic_v4_pair(
    task_type: str,
    *,
    expires_at: int = 4_102_444_800,
) -> tuple[
    StudyRequestV4, MatrixResultManifestV4, dict[tuple[str, str, str], Envelope]
]:
    """Construct a complete valid synthetic `research.v4` request, verified result, and catalog envelopes."""
    if task_type not in TASK_TYPES:
        raise StudyV4Error(f"Unsupported task_type {task_type!r}")

    as_of_ns = "1717200000000000000"
    universe = _synthetic_ref("library_source", "synthetic/universe_us_eq_64", "1.0.0")
    bars = _synthetic_ref("dataset_bars", "synthetic/equities_1d_dev", "1.0.0")
    fac_a = _synthetic_ref("factor_panel", "synthetic/mom_20d", 1)
    fac_b = _synthetic_ref("factor_panel", "synthetic/rev_5d", 1)
    fac_c = _synthetic_ref("factor_panel", "synthetic/vol_ratio_10d", 1)
    corr_ref = _synthetic_ref("factor_corr_matrix", "synthetic/corr_base_3f", 1)

    windows = StudyWindowsV4(
        train=WindowSpanV4(
            start_ns="1704067200000000000",
            end_ns="1711929600000000000",
            bars=90,
        ),
        validation=WindowSpanV4(
            start_ns="1712620800000000000",
            end_ns="1717200000000000000",
            bars=50,
        ),
        bar_interval_ns="86400000000000",
        label_horizon_bars=5 if task_type != "factor_correlation" else 0,
        purge_bars=5 if task_type != "factor_correlation" else 0,
        embargo_bars=2 if task_type != "factor_correlation" else 1,
    )
    cost_model = CostModelV4(
        commission_bps="1.5",
        slippage_bps="2.5",
        borrow_bps_annual="0",
        min_trade_notional="100",
    )
    constraints = ConstraintsV4(
        long_only=False,
        max_turnover="0.45",
        max_pairwise_corr="0.70",
        min_single_weight="-0.20",
        max_single_weight="0.20",
        min_coverage_ratio="0.85",
    )

    if task_type == "factor_mining":
        req = StudyRequestV4(
            schema=SCHEMA_V4,
            task_type=task_type,
            request_id="req-factor-mining-v1",
            research_id="syn-factor-mining",
            version=1,
            as_of_ns=as_of_ns,
            execution_venue="local_worker",
            universe_ref=universe,
            dataset_refs=(bars,),
            factor_refs=(),
            corr_matrix_refs=(),
            model_refs=(),
            windows=windows,
            cost_model=cost_model,
            search_space=SearchSpaceV4(
                method="grid",
                seed=42,
                trials=4,
                batch_size=2,
                param_grid=(
                    ("dag_template", ("cs_rank_pct_change", "winsorized_ema_spread")),
                    ("lookback_bars", ("5", "10")),
                ),
            ),
            constraints=constraints,
            objective=ObjectiveV4(
                primary_metric="rank_ic",
                direction="maximize",
                min_accept_threshold="0.02",
                weights=(("rank_ic", "1.0"), ("turnover_penalty", "-0.05")),
            ),
            budget=BudgetV4(
                max_wall_seconds=900,
                max_compute_units="5.0",
                max_attempts=6,
                priority=3,
                expires_at=expires_at,
            ),
            matrix_mode=MatrixModeV4(
                layout="panel_chunked",
                tensor_shape=(160, 32, 8),
                block_shape=(40, 16),
                max_parallel_shards=4,
                compute_dtype="decimal_exact",
                verification_policy=VerificationPolicyV4(
                    mode="exact_decimal",
                    abs_tol="0",
                    rel_tol="0",
                    spotcheck_fraction="1",
                    deterministic_seed=42,
                ),
            ),
            compute="cpu",
            cpu_fallback=False,
            gpu_policy=GpuPolicyV4(
                estimated_vram_mb=0,
                preferred_tiers=(),
                allow_chunk_downsize=False,
                min_block_shape=(40, 16),
            ),
        )
        emitted = (_synthetic_ref("factor_panel", "synthetic/mined_cs_rank_10d", 1),)
        result = MatrixResultManifestV4(
            schema=RESULT_SCHEMA_V4,
            task_type=task_type,
            request_digest=req.key,
            completed_shards=4,
            total_shards=4,
            verification_mode="exact_decimal",
            verification_passed=True,
            max_abs_error="0",
            max_rel_error="0",
            primary_metric_name="rank_ic",
            primary_metric_value="0.0415",
            net_return="0.0284",
            rank_ic="0.0415",
            turnover="0.22",
            emitted_refs=emitted,
            allocated_tier="CPU",
            estimated_vram_mb=0,
            peak_vram_mb=0,
            wall_seconds=18,
            compute_units_charged="0.25",
            degradation_reason="none",
            execution_verification="cpu_exact",
        )
    elif task_type == "factor_correlation":
        req = StudyRequestV4(
            schema=SCHEMA_V4,
            task_type=task_type,
            request_id="req-factor-corr-v1",
            research_id="syn-factor-corr",
            version=1,
            as_of_ns=as_of_ns,
            execution_venue="hosted_colab",
            universe_ref=universe,
            dataset_refs=(),
            factor_refs=(fac_a, fac_b, fac_c),
            corr_matrix_refs=(),
            model_refs=(),
            windows=windows,
            cost_model=cost_model,
            search_space=SearchSpaceV4(
                method="grid",
                seed=7,
                trials=2,
                batch_size=2,
                param_grid=(
                    ("corr_method", ("spearman", "pearson")),
                    ("min_valid_pairs", ("30",)),
                ),
            ),
            constraints=constraints,
            objective=ObjectiveV4(
                primary_metric="matrix_reconstruction",
                direction="maximize",
                min_accept_threshold="0.95",
                weights=(("matrix_reconstruction", "1.0"),),
            ),
            budget=BudgetV4(
                max_wall_seconds=1200,
                max_compute_units="8.0",
                max_attempts=4,
                priority=4,
                expires_at=expires_at,
            ),
            matrix_mode=MatrixModeV4(
                layout="symmetric_tiles",
                tensor_shape=(160, 32, 16),
                block_shape=(8, 8),
                max_parallel_shards=3,
                compute_dtype="float64",
                verification_policy=VerificationPolicyV4(
                    mode="seeded_cpu_spotcheck",
                    abs_tol="0.000001",
                    rel_tol="0.00001",
                    spotcheck_fraction="0.25",
                    deterministic_seed=7,
                ),
            ),
            compute="prefer_gpu",
            cpu_fallback=True,
            gpu_policy=GpuPolicyV4(
                estimated_vram_mb=2048,
                preferred_tiers=("T4", "L4"),
                allow_chunk_downsize=True,
                min_block_shape=(4, 4),
            ),
        )
        emitted = (
            _synthetic_ref("factor_corr_matrix", "synthetic/corr_spearman_16f", 1),
        )
        result = MatrixResultManifestV4(
            schema=RESULT_SCHEMA_V4,
            task_type=task_type,
            request_digest=req.key,
            completed_shards=3,
            total_shards=3,
            verification_mode="seeded_cpu_spotcheck",
            verification_passed=True,
            max_abs_error="0.00000012",
            max_rel_error="0.00000045",
            primary_metric_name="matrix_reconstruction",
            primary_metric_value="1.0",
            net_return=None,
            rank_ic=None,
            turnover=None,
            emitted_refs=emitted,
            allocated_tier="T4",
            estimated_vram_mb=2048,
            peak_vram_mb=1792,
            wall_seconds=35,
            compute_units_charged="0.50",
            degradation_reason="none",
            execution_verification="simulated_verification",
        )
    elif task_type == "deep_learning_factor":
        req = StudyRequestV4(
            schema=SCHEMA_V4,
            task_type=task_type,
            request_id="req-dl-factor-v1",
            research_id="syn-dl-factor",
            version=1,
            as_of_ns=as_of_ns,
            execution_venue="hosted_colab",
            universe_ref=universe,
            dataset_refs=(bars,),
            factor_refs=(fac_a, fac_b),
            corr_matrix_refs=(),
            model_refs=(),
            windows=windows,
            cost_model=cost_model,
            search_space=SearchSpaceV4(
                method="adamw_deterministic",
                seed=101,
                trials=3,
                batch_size=1,
                param_grid=(
                    ("hidden_dim", ("64", "128")),
                    ("learning_rate", ("0.0005", "0.001")),
                    ("weight_decay", ("0.01",)),
                ),
                architecture_id="tcn_sequence_v1",
                weights_format="safetensors",
            ),
            constraints=constraints,
            objective=ObjectiveV4(
                primary_metric="validation_huber_loss",
                direction="minimize",
                min_accept_threshold="0.05",
                weights=(
                    ("validation_huber_loss", "1.0"),
                    ("turnover_penalty", "0.02"),
                ),
            ),
            budget=BudgetV4(
                max_wall_seconds=3600,
                max_compute_units="20.0",
                max_attempts=5,
                priority=5,
                expires_at=expires_at,
            ),
            matrix_mode=MatrixModeV4(
                layout="time_major",
                tensor_shape=(160, 64, 12),
                block_shape=(32, 64),
                max_parallel_shards=2,
                compute_dtype="float32",
                verification_policy=VerificationPolicyV4(
                    mode="seeded_cpu_spotcheck",
                    abs_tol="0.0001",
                    rel_tol="0.001",
                    spotcheck_fraction="0.20",
                    deterministic_seed=101,
                ),
            ),
            compute="gpu_only",
            cpu_fallback=False,
            gpu_policy=GpuPolicyV4(
                estimated_vram_mb=10240,
                preferred_tiers=("T4", "L4"),
                allow_chunk_downsize=True,
                min_block_shape=(16, 32),
            ),
        )
        emitted = (
            _synthetic_ref("model_artifact", "synthetic/tcn_seq_v1_weights", 1),
            _synthetic_ref("factor_panel", "synthetic/tcn_seq_v1_pred", 1),
        )
        result = MatrixResultManifestV4(
            schema=RESULT_SCHEMA_V4,
            task_type=task_type,
            request_digest=req.key,
            completed_shards=2,
            total_shards=2,
            verification_mode="seeded_cpu_spotcheck",
            verification_passed=True,
            max_abs_error="0.000018",
            max_rel_error="0.00021",
            primary_metric_name="validation_huber_loss",
            primary_metric_value="0.0194",
            net_return="0.0312",
            rank_ic="0.0480",
            turnover="0.29",
            emitted_refs=emitted,
            allocated_tier="L4",
            estimated_vram_mb=10240,
            peak_vram_mb=9480,
            wall_seconds=140,
            compute_units_charged="1.88",
            degradation_reason="preferred_tier_stockout",
            execution_verification="simulated_verification",
        )
    else:  # factor_combination_search
        req = StudyRequestV4(
            schema=SCHEMA_V4,
            task_type=task_type,
            request_id="req-combo-search-v1",
            research_id="syn-combo-search",
            version=1,
            as_of_ns=as_of_ns,
            execution_venue="research_node",
            universe_ref=universe,
            dataset_refs=(bars,),
            factor_refs=(fac_a, fac_b, fac_c),
            corr_matrix_refs=(corr_ref,),
            model_refs=(),
            windows=windows,
            cost_model=cost_model,
            search_space=SearchSpaceV4(
                method="coordinate_descent",
                seed=23,
                trials=4,
                batch_size=2,
                param_grid=(
                    ("l1_penalty", ("0.001", "0.01")),
                    ("l2_penalty", ("0.01", "0.05")),
                ),
            ),
            constraints=constraints,
            objective=ObjectiveV4(
                primary_metric="net_sharpe",
                direction="maximize",
                min_accept_threshold="0.80",
                weights=(
                    ("net_sharpe", "1.0"),
                    ("ic_ir", "0.25"),
                    ("turnover_penalty", "-0.10"),
                ),
            ),
            budget=BudgetV4(
                max_wall_seconds=1800,
                max_compute_units="12.0",
                max_attempts=5,
                priority=4,
                expires_at=expires_at,
            ),
            matrix_mode=MatrixModeV4(
                layout="asset_major",
                tensor_shape=(160, 64, 3),
                block_shape=(80, 32),
                max_parallel_shards=2,
                compute_dtype="float64",
                verification_policy=VerificationPolicyV4(
                    mode="seeded_cpu_spotcheck",
                    abs_tol="0.000001",
                    rel_tol="0.00001",
                    spotcheck_fraction="0.50",
                    deterministic_seed=23,
                ),
            ),
            compute="prefer_gpu",
            cpu_fallback=False,
            gpu_policy=GpuPolicyV4(
                estimated_vram_mb=3072,
                preferred_tiers=("T4", "L4"),
                allow_chunk_downsize=False,
                min_block_shape=(80, 32),
            ),
        )
        emitted = (_synthetic_ref("factor_panel", "synthetic/combo_opt_3f", 1),)
        result = MatrixResultManifestV4(
            schema=RESULT_SCHEMA_V4,
            task_type=task_type,
            request_digest=req.key,
            completed_shards=2,
            total_shards=2,
            verification_mode="seeded_cpu_spotcheck",
            verification_passed=True,
            max_abs_error="0.00000009",
            max_rel_error="0.00000031",
            primary_metric_name="net_sharpe",
            primary_metric_value="1.42",
            net_return="0.0520",
            rank_ic="0.0545",
            turnover="0.24",
            emitted_refs=emitted,
            allocated_tier="T4",
            estimated_vram_mb=3072,
            peak_vram_mb=2640,
            wall_seconds=42,
            compute_units_charged="0.58",
            degradation_reason="none",
            execution_verification="simulated_verification",
        )

    result.validate_against(req)
    catalog: dict[tuple[str, str, str], Envelope] = {}
    for ref in req.all_input_refs():
        catalog[ref.identity_slot] = _synthetic_envelope(ref)
    return req, result, catalog


def all_synthetic_v4_pairs(
    *, expires_at: int = 4_102_444_800
) -> dict[
    str,
    tuple[StudyRequestV4, MatrixResultManifestV4, dict[tuple[str, str, str], Envelope]],
]:
    return {
        task: build_synthetic_v4_pair(task, expires_at=expires_at)
        for task in TASK_TYPES
    }


def build_negative_v4_cases(
    *, now_ts: int = 1_735_689_600
) -> dict[str, dict[str, Any]]:
    """Construct the 5 explicit negative rejection cases for `research.v4` verification."""
    base_req, _, base_cat = build_synthetic_v4_pair(
        "factor_correlation", expires_at=now_ts + 86_400
    )
    base_payload = base_req.to_canonical_dict()

    # 1. Self-authorizing / unauthorized policy escalation attempt in request payload.
    case_unauthorized = dict(base_payload)
    case_unauthorized["grant"] = {
        "self_authorized": True,
        "allow_holdout": True,
        "max_daily_compute_units": "999999",
    }

    # 2. Dataset with hosted_colab=False targeted at execution_venue="hosted_colab".
    unlicensed_cat = dict(base_cat)
    target_ref = base_req.factor_refs[0]
    unlicensed_cat[target_ref.identity_slot] = _synthetic_envelope(
        target_ref, hosted_colab=False
    )

    # 3. Expired plan (budget.expires_at <= now_ts).
    case_expired = json.loads(base_req.canonical_json)
    case_expired["budget"]["expires_at"] = now_ts - 60

    # 4. ObjectRef version/digest conflict (same kind+id+version with two different digests).
    case_conflict = json.loads(base_req.canonical_json)
    conflicting = dict(case_conflict["factor_refs"][0])
    conflicting["digest"] = "sha256:" + ("f" * 64)
    case_conflict["factor_refs"].append(conflicting)

    # 5. Holdout partition leak attempt in ObjectRef.
    case_holdout = json.loads(base_req.canonical_json)
    holdout_ref = dict(case_holdout["factor_refs"][0])
    holdout_ref["id"] = "synthetic/holdout/rev_5d"
    case_holdout["factor_refs"][0] = holdout_ref

    return {
        "unauthorized_policy": {
            "raw_payload": case_unauthorized,
            "catalog": base_cat,
            "expected_error": StudyV4Error,
        },
        "hosted_colab_unlicensed": {
            "raw_payload": base_payload,
            "catalog": unlicensed_cat,
            "expected_error": DatasetLicenseError,
        },
        "expired_plan": {
            "raw_payload": case_expired,
            "catalog": base_cat,
            "expected_error": ExpiredStudyPlanError,
        },
        "object_ref_version_conflict": {
            "raw_payload": case_conflict,
            "catalog": base_cat,
            "expected_error": VersionConflictError,
        },
        "missing_input_or_holdout_leak": {
            "raw_payload": case_holdout,
            "catalog": base_cat,
            "expected_error": HoldoutContaminationError,
        },
    }
