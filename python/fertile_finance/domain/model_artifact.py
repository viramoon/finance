"""Safe non-executable model artifact contract forbidding pickle/code payloads and label leakage."""

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
import json
import re
import struct
from types import MappingProxyType
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    CatalogIntegrityError,
    Envelope,
    ObjectContractError,
    ObjectRef,
    check_prefixed_sha256,
    format_sha256_digest,
    require_instance,
)
from ..core.research_dataset import (
    DATASET_KINDS,
    HoldoutContaminationError,
    PrecisionViolationError,
    format_exact_decimal,
    parse_exact_decimal,
)
from ..core.research_plan import check_int, decode, encode


MODEL_ARTIFACT_SCHEMA = "model-artifact.v1"

ALLOWED_WEIGHTS_FORMATS: tuple[str, ...] = (
    "safetensors",
    "canonical_json_weights",
)
FORBIDDEN_SERIALIZATION_TOKENS: tuple[str, ...] = (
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
    ".pyo",
    ".py",
    ".so",
    ".dll",
    ".dylib",
    "pickle",
    "joblib",
    "dill",
    "cloudpickle",
    "torch.load",
    "torch_save",
    "state_dict_pkl",
)

ALLOWED_ARCHITECTURES: tuple[str, ...] = (
    "ridge_linear_v1",
    "elastic_net_v1",
    "mlp_tabular_v1",
    "tcn_sequence_v1",
    "gru_sequence_v1",
)
ALLOWED_PREPROCESSING_OPS: tuple[str, ...] = (
    "impute_median",
    "impute_zero",
    "winsorize_quantile",
    "cs_rank",
    "cs_zscore",
    "ts_standardize_train",
    "clip_range",
)
ALLOWED_COMPUTE_DTYPES: tuple[str, ...] = (
    "decimal128",
    "float64",
    "float32",
)
ALLOWED_SAFETENSORS_DTYPES: frozenset[str] = frozenset(
    {"F64", "F32", "I64", "I32", "I16", "I8", "U8", "BOOL"}
)
FEATURE_REF_KINDS: tuple[str, ...] = (
    "factor_definition",
    "factor_panel",
    *DATASET_KINDS,
)
EMITTED_FACTOR_KINDS: tuple[str, ...] = ("factor_panel", "factor_definition")

_IDENT_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_SAFE_WEIGHTS_PATH_RE = re.compile(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+){0,15}")
_CODE_PATH_MARKERS: tuple[str, ...] = (
    "::",
    ":",
    "\\",
    "..",
    "import ",
    "lambda",
    "eval(",
    "exec(",
    "__import__",
    "subprocess",
    "os.system",
)


class ModelArtifactError(ObjectContractError):
    """Base violation for model-artifact.v1 safety, leakage, or schema bounds."""


class UnsafeModelFormatError(ModelArtifactError):
    """Rejected unsafe serialization format, executable path, or pickle/archive magic bytes."""


class LabelLeakageError(ModelArtifactError):
    """Insufficient purge/embargo gap or train-only preprocessing violation caused leakage."""


def _guard_against_code_or_unsafe_format(value: str, *, field_name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ModelArtifactError(f"{field_name} must be a nonempty string")
    lowered = value.strip().lower()
    for token in FORBIDDEN_SERIALIZATION_TOKENS:
        if token in lowered:
            raise UnsafeModelFormatError(
                f"Forbidden serialization/executable token {token!r} in {field_name}={value!r}"
            )
    for marker in _CODE_PATH_MARKERS:
        if marker in lowered:
            raise UnsafeModelFormatError(
                f"Arbitrary code or callable path marker {marker!r} forbidden in {field_name}={value!r}"
            )


def check_safe_weights_format_and_path(
    weights_format: str, weights_relpath: str | None = None
) -> None:
    """Strictly enforce safetensors / canonical_json_weights and reject pickle/pt/joblib/code paths."""
    require_instance(
        weights_format,
        str,
        UnsafeModelFormatError,
        "weights_format must be a string",
    )
    _guard_against_code_or_unsafe_format(weights_format, field_name="weights_format")
    if weights_format not in ALLOWED_WEIGHTS_FORMATS:
        raise UnsafeModelFormatError(
            f"Unsupported weights_format {weights_format!r}; only {ALLOWED_WEIGHTS_FORMATS} are permitted"
        )
    if weights_relpath is not None:
        require_instance(
            weights_relpath,
            str,
            UnsafeModelFormatError,
            "weights_relpath must be a string",
        )
        if (
            weights_relpath.startswith("/")
            or weights_relpath.endswith("/")
            or not _SAFE_WEIGHTS_PATH_RE.fullmatch(weights_relpath)
            or any(seg in {".", ".."} for seg in weights_relpath.split("/"))
        ):
            raise UnsafeModelFormatError(
                f"Unsafe or non-relative weights_relpath {weights_relpath!r}"
            )
        _guard_against_code_or_unsafe_format(
            weights_relpath, field_name="weights_relpath"
        )
        if weights_format == "safetensors" and not weights_relpath.endswith(
            ".safetensors"
        ):
            raise UnsafeModelFormatError(
                "weights_format='safetensors' requires a '.safetensors' file suffix"
            )
        if weights_format == "canonical_json_weights" and not weights_relpath.endswith(
            ".json"
        ):
            raise UnsafeModelFormatError(
                "weights_format='canonical_json_weights' requires a '.json' file suffix"
            )


def verify_safe_weights_bytes(
    payload: bytes,
    *,
    weights_format: str,
    expected_sha256: str,
) -> None:
    """Verify weights payload SHA-256 and reject pickle/PyTorch-zip/executable headers."""
    if not isinstance(payload, bytes) or not payload:
        raise ModelArtifactError("Weights payload must be non-empty bytes")
    check_safe_weights_format_and_path(weights_format)
    normalized_expected = format_sha256_digest(expected_sha256)
    check_prefixed_sha256(normalized_expected, field_name="expected_sha256")

    # Reject Python pickle protocol 2..5 opcodes, ASCII pickle modules, and ZIP (.pt/.pth/.npz) magic.
    if payload[0] == 0x80 and len(payload) >= 2 and 2 <= payload[1] <= 5:
        raise UnsafeModelFormatError(
            "Pickle binary protocol header detected in weights payload"
        )
    if payload.startswith((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")):
        raise UnsafeModelFormatError(
            "ZIP/PyTorch archive header detected in weights payload; pickle archives are forbidden"
        )
    if payload.startswith(
        (b"c__builtin__", b"cbuiltins\n", b"cos\n", b"cposix\n", b"(dp0", b"(lp0")
    ):
        raise UnsafeModelFormatError("ASCII pickle stream detected in weights payload")

    actual_sha = format_sha256_digest(payload)
    if actual_sha != normalized_expected:
        raise ModelArtifactError(
            f"Weights SHA-256 mismatch: expected {normalized_expected}, got {actual_sha}"
        )

    if weights_format == "canonical_json_weights":
        try:
            parsed = json.loads(
                payload.decode("utf-8"),
                parse_constant=lambda c: (_ for _ in ()).throw(
                    UnsafeModelFormatError(f"Non-finite constant {c} forbidden")
                ),
            )
        except UnicodeDecodeError as exc:
            raise UnsafeModelFormatError(
                "canonical_json_weights must be valid UTF-8"
            ) from exc
        except ValueError as exc:
            raise ModelArtifactError("Invalid JSON in canonical_json_weights") from exc
        if (
            not isinstance(parsed, dict)
            or parsed.get("format") != "canonical_json_weights.v1"
            or not isinstance(parsed.get("tensors"), dict)
            or not parsed["tensors"]
        ):
            raise ModelArtifactError(
                "canonical_json_weights requires {'format': 'canonical_json_weights.v1', 'tensors': {...}}"
            )
        for t_name, spec in parsed["tensors"].items():
            _guard_against_code_or_unsafe_format(t_name, field_name="tensor_name")
            if not isinstance(spec, dict) or set(spec.keys()) != {"shape", "values"}:
                raise ModelArtifactError(
                    f"Tensor {t_name!r} requires exact keys {{shape, values}}"
                )
            if not isinstance(spec["shape"], list) or any(
                type(d) is not int or d < 1 for d in spec["shape"]
            ):
                raise ModelArtifactError(
                    f"Tensor {t_name!r} shape must be positive integers"
                )
    else:
        # Validate safetensors 8-byte little-endian header size + pure JSON tensor table.
        if len(payload) < 8:
            raise UnsafeModelFormatError("Truncated safetensors header")
        (header_len,) = struct.unpack("<Q", payload[:8])
        if (
            header_len == 0
            or header_len > 16 * 1024 * 1024
            or 8 + header_len > len(payload)
        ):
            raise UnsafeModelFormatError("Invalid safetensors header length")
        header_bytes = payload[8 : 8 + header_len]
        data_len = len(payload) - 8 - header_len
        try:
            header = json.loads(header_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise UnsafeModelFormatError(
                "Malformed safetensors UTF-8 JSON header"
            ) from exc
        if not isinstance(header, dict) or not header:
            raise UnsafeModelFormatError("Empty or non-object safetensors header")
        tensor_count = 0
        for key, entry in header.items():
            if key == "__metadata__":
                if not isinstance(entry, dict) or any(
                    not isinstance(mk, str) or not isinstance(mv, str)
                    for mk, mv in entry.items()
                ):
                    raise UnsafeModelFormatError(
                        "safetensors __metadata__ must be string->string"
                    )
                for mv in entry.values():
                    _guard_against_code_or_unsafe_format(mv, field_name="__metadata__")
                continue
            _guard_against_code_or_unsafe_format(key, field_name="tensor_name")
            if not isinstance(entry, dict) or set(entry.keys()) != {
                "dtype",
                "shape",
                "data_offsets",
            }:
                raise UnsafeModelFormatError(
                    f"Invalid safetensors tensor descriptor for {key!r}"
                )
            if entry["dtype"] not in ALLOWED_SAFETENSORS_DTYPES:
                raise UnsafeModelFormatError(
                    f"Unsupported safetensors dtype {entry['dtype']!r}"
                )
            if not isinstance(entry["shape"], list) or any(
                type(d) is not int or d < 0 for d in entry["shape"]
            ):
                raise UnsafeModelFormatError(f"Invalid safetensors shape on {key!r}")
            offsets = entry["data_offsets"]
            if (
                not isinstance(offsets, list)
                or len(offsets) != 2
                or type(offsets[0]) is not int
                or type(offsets[1]) is not int
                or not 0 <= offsets[0] <= offsets[1] <= data_len
            ):
                raise UnsafeModelFormatError(
                    f"Out-of-bounds safetensors data_offsets on {key!r}"
                )
            tensor_count += 1
        if tensor_count == 0:
            raise UnsafeModelFormatError("safetensors payload contains zero tensors")


def _serialize_hparam(
    val: int | bool | str | Decimal | tuple[int, ...],
) -> dict[str, Any]:
    if type(val) is bool:
        return {"type": "bool", "value": val}
    if type(val) is int:
        return {"type": "int", "value": val}
    if isinstance(val, Decimal):
        return {"type": "decimal", "value": format_exact_decimal(val)}
    if isinstance(val, str):
        return {"type": "string", "value": val}
    if isinstance(val, tuple) and all(type(x) is int for x in val):
        return {"type": "int_tuple", "value": list(val)}
    raise PrecisionViolationError(f"Unsupported hyperparameter value {val!r}")


def _deserialize_hparam(
    raw: Mapping[str, Any],
) -> int | bool | str | Decimal | tuple[int, ...]:
    if not isinstance(raw, Mapping) or set(raw.keys()) != {"type", "value"}:
        raise ModelArtifactError("Invalid serialized hyperparameter")
    htype, val = raw["type"], raw["value"]
    if htype == "bool" and type(val) is bool:
        return val
    if htype == "int" and type(val) is int:
        return val
    if htype == "decimal":
        return parse_exact_decimal(
            val, field_name="hyperparameter", allow_negative=True, allow_zero=True
        )
    if htype == "string" and isinstance(val, str):
        return val
    if (
        htype == "int_tuple"
        and isinstance(val, list)
        and all(type(x) is int for x in val)
    ):
        return tuple(val)
    raise ModelArtifactError(f"Invalid hyperparameter payload {raw!r}")


@dataclass(frozen=True)
class LabelSpec:
    """Forward label horizon and mandatory purge/embargo gap preventing cross-window leakage."""

    target_id: str
    horizon_bars: int
    purge_bars: int
    embargo_bars: int
    bar_duration_ns: int
    entry_latency_bars: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.target_id, str) or not _IDENT_RE.fullmatch(
            self.target_id
        ):
            raise ModelArtifactError(f"Invalid target_id {self.target_id!r}")
        check_int(self.horizon_bars, low=1, high=1_000)
        check_int(self.entry_latency_bars, low=0, high=100)
        check_int(self.purge_bars, low=0, high=5_000)
        check_int(self.embargo_bars, low=0, high=5_000)
        check_int(self.bar_duration_ns, low=1, high=366 * 86_400_000_000_000)
        min_required_purge = self.horizon_bars + self.entry_latency_bars
        if self.purge_bars < min_required_purge:
            raise LabelLeakageError(
                f"purge_bars={self.purge_bars} < horizon_bars + entry_latency_bars ({min_required_purge}) "
                "causes train label overlap into validation window"
            )

    @property
    def required_window_gap_ns(self) -> int:
        return (self.purge_bars + self.embargo_bars) * self.bar_duration_ns

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_id": self.target_id,
            "horizon_bars": self.horizon_bars,
            "entry_latency_bars": self.entry_latency_bars,
            "purge_bars": self.purge_bars,
            "embargo_bars": self.embargo_bars,
            "bar_duration_ns": self.bar_duration_ns,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "LabelSpec":
        expected = {
            "target_id",
            "horizon_bars",
            "entry_latency_bars",
            "purge_bars",
            "embargo_bars",
            "bar_duration_ns",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise ModelArtifactError("Invalid LabelSpec keys")
        return cls(
            target_id=raw["target_id"],
            horizon_bars=raw["horizon_bars"],
            entry_latency_bars=raw["entry_latency_bars"],
            purge_bars=raw["purge_bars"],
            embargo_bars=raw["embargo_bars"],
            bar_duration_ns=raw["bar_duration_ns"],
        )


@dataclass(frozen=True)
class PreprocessingStep:
    """Declarative feature preprocessing transform strictly fitted on train_only."""

    step_id: str
    op: str
    fit_scope: str = "train_only"
    params: Mapping[str, int | bool | str | Decimal | tuple[int, ...]] = (
        MappingProxyType({})
    )

    def __post_init__(self) -> None:
        if not isinstance(self.step_id, str) or not _IDENT_RE.fullmatch(self.step_id):
            raise ModelArtifactError(f"Invalid preprocessing step_id {self.step_id!r}")
        if not isinstance(self.op, str):
            raise ModelArtifactError("Preprocessing op must be a string")
        _guard_against_code_or_unsafe_format(self.op, field_name="preprocessing op")
        if self.op not in ALLOWED_PREPROCESSING_OPS:
            raise ModelArtifactError(
                f"Preprocessing op {self.op!r} is outside {ALLOWED_PREPROCESSING_OPS}"
            )
        if self.fit_scope != "train_only":
            raise LabelLeakageError(
                f"Preprocessing step {self.step_id!r} fit_scope={self.fit_scope!r} leaks future distribution; must be 'train_only'"
            )
        if not isinstance(self.params, Mapping):
            raise ModelArtifactError("Preprocessing params must be a mapping")
        cleaned: dict[str, int | bool | str | Decimal | tuple[int, ...]] = {}
        for k, v in sorted(self.params.items()):
            if not isinstance(k, str) or not _IDENT_RE.fullmatch(k):
                raise ModelArtifactError(f"Invalid preprocessing param key {k!r}")
            if isinstance(v, float):
                raise PrecisionViolationError(
                    f"Floating-point value forbidden in preprocessing param {k!r}"
                )
            if isinstance(v, str):
                _guard_against_code_or_unsafe_format(
                    v, field_name=f"{self.step_id}.{k}"
                )
            _serialize_hparam(v)
            cleaned[k] = v
        object.__setattr__(self, "params", MappingProxyType(cleaned))

    def to_dict(self) -> dict[str, Any]:
        return {
            "step_id": self.step_id,
            "op": self.op,
            "fit_scope": self.fit_scope,
            "params": {k: _serialize_hparam(v) for k, v in sorted(self.params.items())},
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "PreprocessingStep":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "step_id",
            "op",
            "fit_scope",
            "params",
        }:
            raise ModelArtifactError("Invalid PreprocessingStep keys")
        return cls(
            step_id=raw["step_id"],
            op=raw["op"],
            fit_scope=raw["fit_scope"],
            params={k: _deserialize_hparam(v) for k, v in raw["params"].items()},
        )


@dataclass(frozen=True)
class TimeWindow:
    """Bounded UTC nanosecond sample interval."""

    start_ns: int
    end_ns: int
    bar_count: int

    def __post_init__(self) -> None:
        unix_nanos(self.start_ns)
        unix_nanos(self.end_ns)
        if self.start_ns >= self.end_ns:
            raise ModelArtifactError("TimeWindow start_ns must strictly precede end_ns")
        check_int(self.bar_count, low=1, high=100_000_000)

    def to_dict(self) -> dict[str, Any]:
        return {
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "bar_count": self.bar_count,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "TimeWindow":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "start_ns",
            "end_ns",
            "bar_count",
        }:
            raise ModelArtifactError("Invalid TimeWindow keys")
        return cls(
            start_ns=raw["start_ns"],
            end_ns=raw["end_ns"],
            bar_count=raw["bar_count"],
        )


@dataclass(frozen=True)
class TrainingConfig:
    """Deterministic training seed, train/val windows, and compute dtype."""

    seed: int
    train_window: TimeWindow
    val_window: TimeWindow
    compute_dtype: str
    deterministic_ops: bool = True

    def __post_init__(self) -> None:
        check_int(self.seed, low=0, high=2**31 - 1)
        if not isinstance(self.train_window, TimeWindow) or not isinstance(
            self.val_window, TimeWindow
        ):
            raise ModelArtifactError(
                "train_window and val_window must be TimeWindow instances"
            )
        if self.train_window.end_ns >= self.val_window.start_ns:
            raise LabelLeakageError(
                "train_window.end_ns must strictly precede val_window.start_ns"
            )
        if self.compute_dtype not in ALLOWED_COMPUTE_DTYPES:
            raise ModelArtifactError(
                f"compute_dtype must be one of {ALLOWED_COMPUTE_DTYPES}"
            )
        if self.deterministic_ops is not True:
            raise ModelArtifactError(
                "deterministic_ops must be True for reproducible research models"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "train_window": self.train_window.to_dict(),
            "val_window": self.val_window.to_dict(),
            "compute_dtype": self.compute_dtype,
            "deterministic_ops": self.deterministic_ops,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "TrainingConfig":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "seed",
            "train_window",
            "val_window",
            "compute_dtype",
            "deterministic_ops",
        }:
            raise ModelArtifactError("Invalid TrainingConfig keys")
        return cls(
            seed=raw["seed"],
            train_window=TimeWindow.from_dict(raw["train_window"]),
            val_window=TimeWindow.from_dict(raw["val_window"]),
            compute_dtype=raw["compute_dtype"],
            deterministic_ops=raw["deterministic_ops"],
        )


@dataclass(frozen=True)
class EvaluationSummary:
    """Exact Decimal train/validation metrics recorded on a frozen model artifact."""

    train_loss: Decimal
    val_loss: Decimal
    val_ic: Decimal
    val_rank_ic: Decimal
    val_icir: Decimal
    turnover_estimate: Decimal
    val_sample_count: int
    holdout_evaluated: bool = False

    def __post_init__(self) -> None:
        for attr, allow_neg in (
            ("train_loss", False),
            ("val_loss", False),
            ("val_ic", True),
            ("val_rank_ic", True),
            ("val_icir", True),
            ("turnover_estimate", False),
        ):
            dec = parse_exact_decimal(
                getattr(self, attr),
                field_name=attr,
                allow_negative=allow_neg,
                allow_zero=True,
            )
            object.__setattr__(self, attr, dec)
        if abs(self.val_ic) > Decimal("1") or abs(self.val_rank_ic) > Decimal("1"):
            raise ModelArtifactError("val_ic and val_rank_ic must lie in [-1, 1]")
        check_int(self.val_sample_count, low=1, high=1_000_000_000)
        if type(self.holdout_evaluated) is not bool:
            raise ModelArtifactError("holdout_evaluated must be a boolean")

    def to_dict(self) -> dict[str, Any]:
        return {
            "train_loss": format_exact_decimal(self.train_loss),
            "val_loss": format_exact_decimal(self.val_loss),
            "val_ic": format_exact_decimal(self.val_ic),
            "val_rank_ic": format_exact_decimal(self.val_rank_ic),
            "val_icir": format_exact_decimal(self.val_icir),
            "turnover_estimate": format_exact_decimal(self.turnover_estimate),
            "val_sample_count": self.val_sample_count,
            "holdout_evaluated": self.holdout_evaluated,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "EvaluationSummary":
        expected = {
            "train_loss",
            "val_loss",
            "val_ic",
            "val_rank_ic",
            "val_icir",
            "turnover_estimate",
            "val_sample_count",
            "holdout_evaluated",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise ModelArtifactError("Invalid EvaluationSummary keys")
        return cls(
            train_loss=parse_exact_decimal(
                raw["train_loss"], field_name="train_loss", allow_negative=False
            ),
            val_loss=parse_exact_decimal(
                raw["val_loss"], field_name="val_loss", allow_negative=False
            ),
            val_ic=parse_exact_decimal(
                raw["val_ic"], field_name="val_ic", allow_negative=True
            ),
            val_rank_ic=parse_exact_decimal(
                raw["val_rank_ic"], field_name="val_rank_ic", allow_negative=True
            ),
            val_icir=parse_exact_decimal(
                raw["val_icir"], field_name="val_icir", allow_negative=True
            ),
            turnover_estimate=parse_exact_decimal(
                raw["turnover_estimate"],
                field_name="turnover_estimate",
                allow_negative=False,
            ),
            val_sample_count=raw["val_sample_count"],
            holdout_evaluated=raw["holdout_evaluated"],
        )


def _validate_bounded_hyperparameters(
    architecture_id: str,
    hyperparameters: Mapping[str, int | bool | str | Decimal | tuple[int, ...]],
) -> Mapping[str, int | bool | str | Decimal | tuple[int, ...]]:
    require_instance(
        hyperparameters,
        Mapping,
        ModelArtifactError,
        "hyperparameters must be a mapping",
    )
    cleaned: dict[str, int | bool | str | Decimal | tuple[int, ...]] = {}
    for k, v in sorted(hyperparameters.items()):
        if not isinstance(k, str) or not _IDENT_RE.fullmatch(k):
            raise ModelArtifactError(f"Invalid hyperparameter key {k!r}")
        if isinstance(v, float):
            raise PrecisionViolationError(
                f"Floating-point hyperparameter value forbidden for {k!r}"
            )
        if isinstance(v, str):
            _guard_against_code_or_unsafe_format(v, field_name=f"hyperparameters.{k}")
        _serialize_hparam(v)
        cleaned[k] = v

    if "l2_penalty" in cleaned:
        l2 = parse_exact_decimal(
            cleaned["l2_penalty"],
            field_name="l2_penalty",
            allow_negative=False,
            allow_zero=True,
        )
        if l2 > Decimal("1000000"):
            raise ModelArtifactError("l2_penalty exceeds upper bound 1e6")
        cleaned["l2_penalty"] = l2
    if "l1_penalty" in cleaned:
        l1 = parse_exact_decimal(
            cleaned["l1_penalty"],
            field_name="l1_penalty",
            allow_negative=False,
            allow_zero=True,
        )
        if l1 > Decimal("1000000"):
            raise ModelArtifactError("l1_penalty exceeds upper bound 1e6")
        cleaned["l1_penalty"] = l1
    if "learning_rate" in cleaned:
        lr = parse_exact_decimal(
            cleaned["learning_rate"],
            field_name="learning_rate",
            allow_negative=False,
            allow_zero=False,
        )
        if lr > Decimal("1"):
            raise ModelArtifactError("learning_rate cannot exceed 1")
        cleaned["learning_rate"] = lr
    if "dropout" in cleaned:
        dr = parse_exact_decimal(
            cleaned["dropout"],
            field_name="dropout",
            allow_negative=False,
            allow_zero=True,
        )
        if dr > Decimal("0.8"):
            raise ModelArtifactError("dropout cannot exceed 0.8")
        cleaned["dropout"] = dr
    if "epochs" in cleaned:
        check_int(cleaned["epochs"], low=1, high=200)  # type: ignore[arg-type]
    if "batch_size" in cleaned:
        check_int(cleaned["batch_size"], low=1, high=16_384)  # type: ignore[arg-type]
    if "hidden_dim" in cleaned:
        check_int(cleaned["hidden_dim"], low=1, high=512)  # type: ignore[arg-type]
    if "num_layers" in cleaned:
        check_int(cleaned["num_layers"], low=1, high=8)  # type: ignore[arg-type]
    if "sequence_length" in cleaned:
        check_int(cleaned["sequence_length"], low=1, high=256)  # type: ignore[arg-type]
    if "hidden_dims" in cleaned:
        dims = cleaned["hidden_dims"]
        if (
            not isinstance(dims, tuple)
            or not 1 <= len(dims) <= 8
            or any(type(d) is not int or not 1 <= d <= 512 for d in dims)
        ):
            raise ModelArtifactError("hidden_dims must be 1..8 ints each in [1, 512]")

    if architecture_id in ("ridge_linear_v1", "elastic_net_v1"):
        if "l2_penalty" not in cleaned and "l1_penalty" not in cleaned:
            raise ModelArtifactError(
                f"{architecture_id} requires l2_penalty or l1_penalty hyperparameter"
            )
    elif architecture_id == "mlp_tabular_v1":
        if "hidden_dims" not in cleaned and "hidden_dim" not in cleaned:
            raise ModelArtifactError(
                "mlp_tabular_v1 requires hidden_dims or hidden_dim"
            )
    elif architecture_id in ("tcn_sequence_v1", "gru_sequence_v1"):
        if "hidden_dim" not in cleaned or "sequence_length" not in cleaned:
            raise ModelArtifactError(
                f"{architecture_id} requires hidden_dim and sequence_length"
            )
    return MappingProxyType(cleaned)


@dataclass(frozen=True)
class ModelArtifact:
    """Safe, declarative, non-executable research model contract (`model-artifact.v1`)."""

    envelope: Envelope
    feature_refs: tuple[ObjectRef, ...]
    label_spec: LabelSpec
    preprocessing: tuple[PreprocessingStep, ...]
    architecture_id: str
    hyperparameters: Mapping[str, int | bool | str | Decimal | tuple[int, ...]]
    training_config: TrainingConfig
    weights_format: str
    weights_sha256: str
    evaluation_summary: EvaluationSummary
    emitted_factor_ref: ObjectRef
    weights_relpath: str | None = None
    schema_version: str = MODEL_ARTIFACT_SCHEMA

    def __post_init__(self) -> None:
        if self.schema_version != MODEL_ARTIFACT_SCHEMA:
            raise ModelArtifactError(
                f"Expected schema_version {MODEL_ARTIFACT_SCHEMA!r}"
            )
        if not isinstance(self.envelope, Envelope):
            raise ModelArtifactError("envelope must be an Envelope")
        if self.envelope.ref.kind != "model_artifact":
            raise ModelArtifactError(
                f"ModelArtifact requires envelope ref.kind='model_artifact', got {self.envelope.ref.kind!r}"
            )

        # Validate weights format & path BEFORE anything else so unsafe pickle/pt inputs fail immediately.
        check_safe_weights_format_and_path(self.weights_format, self.weights_relpath)
        normalized_w_sha = format_sha256_digest(self.weights_sha256)
        check_prefixed_sha256(normalized_w_sha, field_name="weights_sha256")
        object.__setattr__(self, "weights_sha256", normalized_w_sha)

        if not isinstance(self.architecture_id, str):
            raise UnsafeModelFormatError("architecture_id must be a string")
        _guard_against_code_or_unsafe_format(
            self.architecture_id, field_name="architecture_id"
        )
        if self.architecture_id not in ALLOWED_ARCHITECTURES:
            raise UnsafeModelFormatError(
                f"architecture_id {self.architecture_id!r} is outside closed registry {ALLOWED_ARCHITECTURES}"
            )
        bounded_hparams = _validate_bounded_hyperparameters(
            self.architecture_id, self.hyperparameters
        )
        object.__setattr__(self, "hyperparameters", bounded_hparams)

        features = tuple(self.feature_refs)
        if not features:
            raise ModelArtifactError("feature_refs must contain at least one ObjectRef")
        seen_features: set[tuple[str, str, str]] = set()
        for f_ref in features:
            if not isinstance(f_ref, ObjectRef) or f_ref.kind not in FEATURE_REF_KINDS:
                raise ModelArtifactError(
                    f"feature_refs entry must have kind in {FEATURE_REF_KINDS}"
                )
            if f_ref.identity_slot in seen_features:
                raise ModelArtifactError(f"Duplicate feature_ref {f_ref.canonical_uri}")
            seen_features.add(f_ref.identity_slot)
        object.__setattr__(self, "feature_refs", features)

        if not isinstance(self.label_spec, LabelSpec):
            raise ModelArtifactError("label_spec must be a LabelSpec")
        steps = tuple(self.preprocessing)
        seen_steps: set[str] = set()
        for step in steps:
            if not isinstance(step, PreprocessingStep):
                raise ModelArtifactError(
                    "preprocessing entries must be PreprocessingStep"
                )
            if step.step_id in seen_steps:
                raise ModelArtifactError(
                    f"Duplicate preprocessing step_id {step.step_id!r}"
                )
            seen_steps.add(step.step_id)
        object.__setattr__(self, "preprocessing", steps)

        if not isinstance(self.training_config, TrainingConfig):
            raise ModelArtifactError("training_config must be a TrainingConfig")
        actual_gap_ns = (
            self.training_config.val_window.start_ns
            - self.training_config.train_window.end_ns
        )
        if actual_gap_ns < self.label_spec.required_window_gap_ns:
            raise LabelLeakageError(
                f"Validation window starts {actual_gap_ns} ns after train_window.end_ns, "
                f"below required purge+embargo gap {self.label_spec.required_window_gap_ns} ns"
            )
        if self.training_config.val_window.end_ns > self.envelope.as_of_ns:
            raise LabelLeakageError(
                "val_window.end_ns cannot exceed model envelope.as_of_ns"
            )

        if not isinstance(self.evaluation_summary, EvaluationSummary):
            raise ModelArtifactError("evaluation_summary must be an EvaluationSummary")
        if (
            self.envelope.visibility_partition == "dev"
            and self.evaluation_summary.holdout_evaluated
        ):
            raise HoldoutContaminationError(
                "Dev model artifact cannot carry holdout_evaluated=True metrics"
            )

        if (
            not isinstance(self.emitted_factor_ref, ObjectRef)
            or self.emitted_factor_ref.kind not in EMITTED_FACTOR_KINDS
        ):
            raise ModelArtifactError(
                f"emitted_factor_ref must be an ObjectRef with kind in {EMITTED_FACTOR_KINDS}"
            )

        dep_map = {dep.identity_slot: dep.digest for dep in self.envelope.dependencies}
        for f_ref in features:
            if dep_map.get(f_ref.identity_slot) != f_ref.digest:
                raise CatalogIntegrityError(
                    f"Feature {f_ref.canonical_uri} must be listed in model envelope.dependencies"
                )
        out_map = {out.identity_slot: out.digest for out in self.envelope.outputs}
        if (
            out_map.get(self.emitted_factor_ref.identity_slot)
            != self.emitted_factor_ref.digest
        ):
            raise CatalogIntegrityError(
                f"emitted_factor_ref {self.emitted_factor_ref.canonical_uri} must be listed in model envelope.outputs"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "envelope": self.envelope.to_dict(),
            "feature_refs": [r.to_dict() for r in self.feature_refs],
            "label_spec": self.label_spec.to_dict(),
            "preprocessing": [s.to_dict() for s in self.preprocessing],
            "architecture_id": self.architecture_id,
            "hyperparameters": {
                k: _serialize_hparam(v) for k, v in sorted(self.hyperparameters.items())
            },
            "training_config": self.training_config.to_dict(),
            "weights_format": self.weights_format,
            "weights_relpath": self.weights_relpath,
            "weights_sha256": self.weights_sha256,
            "evaluation_summary": self.evaluation_summary.to_dict(),
            "emitted_factor_ref": self.emitted_factor_ref.to_dict(),
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ModelArtifact":
        expected = {
            "schema_version",
            "envelope",
            "feature_refs",
            "label_spec",
            "preprocessing",
            "architecture_id",
            "hyperparameters",
            "training_config",
            "weights_format",
            "weights_relpath",
            "weights_sha256",
            "evaluation_summary",
            "emitted_factor_ref",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise ModelArtifactError("Invalid ModelArtifact keys")
        return cls(
            schema_version=raw["schema_version"],
            envelope=Envelope.from_dict(raw["envelope"]),
            feature_refs=tuple(ObjectRef.from_dict(x) for x in raw["feature_refs"]),
            label_spec=LabelSpec.from_dict(raw["label_spec"]),
            preprocessing=tuple(
                PreprocessingStep.from_dict(x) for x in raw["preprocessing"]
            ),
            architecture_id=raw["architecture_id"],
            hyperparameters={
                k: _deserialize_hparam(v) for k, v in raw["hyperparameters"].items()
            },
            training_config=TrainingConfig.from_dict(raw["training_config"]),
            weights_format=raw["weights_format"],
            weights_relpath=raw["weights_relpath"],
            weights_sha256=raw["weights_sha256"],
            evaluation_summary=EvaluationSummary.from_dict(raw["evaluation_summary"]),
            emitted_factor_ref=ObjectRef.from_dict(raw["emitted_factor_ref"]),
        )

    @classmethod
    def decode_canonical(cls, data: bytes) -> "ModelArtifact":
        raw = decode(data)
        if not isinstance(raw, dict):
            raise ModelArtifactError("Expected canonical JSON ModelArtifact")
        return cls.from_dict(raw)
