"""Deterministic small-model training, pure-binary safetensors checkpointing, and candidate factor emission."""

from bisect import bisect_left, bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from hashlib import sha256
import importlib
import json
import math
import os
from pathlib import Path
import random
import struct
from tempfile import NamedTemporaryFile
import time
from types import MappingProxyType
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    Envelope,
    LicensePolicy,
    ObjectRef,
    check_object_id,
    check_pinned_version,
    format_sha256_digest,
    require_instance,
)
from ..core.research_dataset import (
    DATASET_KINDS,
    HoldoutContaminationError,
    PitLookaheadError,
    PrecisionViolationError,
    format_exact_decimal,
    parse_exact_decimal,
)
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int, encode
from .model_artifact import (
    FEATURE_REF_KINDS,
    EvaluationSummary,
    LabelLeakageError,
    LabelSpec,
    ModelArtifact,
    ModelArtifactError,
    PreprocessingStep,
    TimeWindow,
    TrainingConfig,
    UnsafeModelFormatError,
    _guard_against_code_or_unsafe_format,
    check_safe_weights_format_and_path,
    verify_safe_weights_bytes,
)
from .research_factors import (
    FactorDefinition,
    FactorObservation,
    FactorSnapshot,
    PointInTimeFactor,
    UniverseMembership,
)
from .research_stats import rank_correlation


DEEP_LEARNING_REPORT_SCHEMA = "matrix-deep-learning-report.v1"

ARCHITECTURE_ALIASES: dict[str, str] = {
    "mlp-v1": "mlp_tabular_v1",
    "mlp_tabular_v1": "mlp_tabular_v1",
    "tcn-v1": "tcn_sequence_v1",
    "tcn_sequence_v1": "tcn_sequence_v1",
    "gru-v1": "gru_sequence_v1",
    "gru_sequence_v1": "gru_sequence_v1",
}
SHORT_ARCHITECTURE_BY_CANONICAL: dict[str, str] = {
    "mlp_tabular_v1": "mlp-v1",
    "tcn_sequence_v1": "tcn-v1",
    "gru_sequence_v1": "gru-v1",
}
CLOSED_NEURAL_ARCHITECTURES: tuple[str, ...] = (
    "mlp_tabular_v1",
    "tcn_sequence_v1",
    "gru_sequence_v1",
)

DL_REQUESTED_BACKENDS: tuple[str, ...] = (
    "auto",
    "stdlib_neural",
    "numpy",
    "torch_cpu",
    "torch_cuda",
)
DL_ACTUAL_BACKENDS: tuple[str, ...] = (
    "stdlib_neural",
    "numpy",
    "torch_cpu",
    "torch_cuda",
)

_SAFETENSOR_SPECS: dict[str, tuple[str, int]] = {
    "F64": ("d", 8),
    "F32": ("f", 4),
    "I64": ("q", 8),
    "I32": ("i", 4),
}

_ZERO = Decimal("0")
_ONE = Decimal("1")
_NEG_ONE = Decimal("-1")
_WIRE_QUANT = Decimal("0.000000000001")


class MatrixDeepLearningError(ModelArtifactError):
    """Base error for deterministic small-model training, checkpointing, or factor emission."""


class DeepLearningSpotcheckError(MatrixDeepLearningError):
    """Frozen inference output deviated from seeded CPU reference beyond declared tolerance."""


def normalize_neural_architecture(architecture_id: str) -> tuple[str, str]:
    """Resolve an architecture identifier into (canonical_model_artifact_id, short_alias)."""
    require_instance(
        architecture_id,
        str,
        UnsafeModelFormatError,
        "architecture_id must be a string",
    )
    _guard_against_code_or_unsafe_format(architecture_id, field_name="architecture_id")
    canonical = ARCHITECTURE_ALIASES.get(architecture_id)
    if canonical is None:
        raise UnsafeModelFormatError(
            f"Unsupported neural architecture {architecture_id!r}; "
            f"allowed closed architectures: {tuple(ARCHITECTURE_ALIASES)}"
        )
    return (canonical, SHORT_ARCHITECTURE_BY_CANONICAL[canonical])


def _quantize_wire(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    if not isinstance(value, Decimal) or not value.is_finite():
        raise PrecisionViolationError(f"Expected finite Decimal, got {value!r}")
    with localcontext(RESEARCH_CONTEXT):
        q = value.quantize(_WIRE_QUANT, rounding=ROUND_HALF_EVEN)
    if q == _ZERO:
        return _ZERO
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return Decimal(text)


def _wire_str(value: Decimal | None) -> str | None:
    return format_exact_decimal(_quantize_wire(value))


def _float_to_exact_decimal(value: float) -> Decimal:
    if not math.isfinite(value):
        raise MatrixDeepLearningError(
            f"Non-finite neural output encountered: {value!r}"
        )
    with localcontext(RESEARCH_CONTEXT):
        dec = Decimal(str(value))
    q = _quantize_wire(dec)
    assert q is not None
    return q


def _contains_holdout_token(object_id: str) -> bool:
    for sep in ("/", ".", "_", "-"):
        object_id = object_id.replace(sep, "/")
    return any(seg.lower() == "holdout" for seg in object_id.split("/") if seg)


def _try_import_optional(module_name: str) -> Any | None:
    try:
        return importlib.import_module(module_name)
    except ImportError:
        return None


def probe_dl_backends() -> dict[str, bool]:
    """Probe pure-stdlib neural engine and optional numpy / torch CPU / CUDA backends."""
    np_mod = _try_import_optional("numpy")
    torch_mod = _try_import_optional("torch")
    has_torch = torch_mod is not None
    has_cuda = bool(
        has_torch
        and hasattr(torch_mod, "cuda")
        and callable(getattr(torch_mod.cuda, "is_available", None))
        and torch_mod.cuda.is_available()
    )
    return {
        "stdlib_neural": True,
        "numpy": np_mod is not None,
        "torch_cpu": has_torch,
        "torch_cuda": has_cuda,
    }


def resolve_dl_backend(requested_backend: str = "auto") -> str:
    """Resolve deterministic execution backend for small-model training and inference."""
    if requested_backend not in DL_REQUESTED_BACKENDS:
        raise MatrixDeepLearningError(
            f"requested_backend must be one of {DL_REQUESTED_BACKENDS}, got {requested_backend!r}"
        )
    avail = probe_dl_backends()
    if requested_backend == "auto":
        if avail["torch_cuda"]:
            return "torch_cuda"
        if avail["torch_cpu"]:
            return "torch_cpu"
        if avail["numpy"]:
            return "numpy"
        return "stdlib_neural"
    if not avail.get(requested_backend, False):
        raise MatrixDeepLearningError(
            f"Requested deep-learning backend {requested_backend!r} is unavailable"
        )
    return requested_backend


# ---------------------------------------------------------------------------
# Pure-Python Binary `safetensors` Serializer & Deserializer (Zero Pickle!)
# ---------------------------------------------------------------------------


def _prod(shape: Sequence[int]) -> int:
    total = 1
    for dim in shape:
        check_int(dim, low=0, high=100_000_000)
        total *= dim
    return total


@dataclass(frozen=True)
class SafetensorTensor:
    """Typed dense tensor payload for pure-binary safetensors serialization."""

    dtype: str
    shape: tuple[int, ...]
    values: tuple[float | int, ...]

    def __post_init__(self) -> None:
        if self.dtype not in _SAFETENSOR_SPECS:
            raise UnsafeModelFormatError(
                f"Unsupported safetensors dtype {self.dtype!r}; supported: {tuple(_SAFETENSOR_SPECS)}"
            )
        shape_tuple = tuple(self.shape)
        expected_len = _prod(shape_tuple)
        vals = tuple(self.values)
        if len(vals) != expected_len:
            raise MatrixDeepLearningError(
                f"Tensor values length {len(vals)} != prod(shape={shape_tuple})={expected_len}"
            )
        if self.dtype in ("F64", "F32"):
            cleaned_f: list[float] = []
            for v in vals:
                fv = float(v)
                if not math.isfinite(fv):
                    raise MatrixDeepLearningError(
                        "Non-finite NaN/Inf forbidden in safetensors weights"
                    )
                if self.dtype == "F32":
                    (fv,) = struct.unpack("<f", struct.pack("<f", fv))
                cleaned_f.append(fv)
            object.__setattr__(self, "values", tuple(cleaned_f))
        else:
            cleaned_i = tuple(int(v) for v in vals)
            object.__setattr__(self, "values", cleaned_i)
        object.__setattr__(self, "shape", shape_tuple)


def serialize_safetensors(
    tensors: Mapping[str, SafetensorTensor],
    metadata: Mapping[str, str] | None = None,
) -> bytes:
    """Serialize named tensors into standard binary safetensors format without pickle."""
    if not isinstance(tensors, Mapping) or not tensors:
        raise UnsafeModelFormatError("safetensors payload requires at least one tensor")

    header_obj: dict[str, Any] = {}
    if metadata is not None:
        require_instance(
            metadata,
            Mapping,
            UnsafeModelFormatError,
            "safetensors metadata must be a string mapping",
        )
        meta_clean: dict[str, str] = {}
        for mk, mv in sorted(metadata.items()):
            if not isinstance(mk, str) or not isinstance(mv, str):
                raise UnsafeModelFormatError(
                    "safetensors metadata keys/values must be str"
                )
            _guard_against_code_or_unsafe_format(mk, field_name="__metadata__.key")
            _guard_against_code_or_unsafe_format(mv, field_name="__metadata__.value")
            meta_clean[mk] = mv
        if meta_clean:
            header_obj["__metadata__"] = meta_clean

    raw_chunks: list[bytes] = []
    offset = 0
    for name in sorted(tensors.keys()):
        _guard_against_code_or_unsafe_format(name, field_name="tensor_name")
        if name == "__metadata__":
            raise UnsafeModelFormatError("Tensor cannot be named '__metadata__'")
        tensor = require_instance(
            tensors[name],
            SafetensorTensor,
            UnsafeModelFormatError,
            "Expected SafetensorTensor",
        )
        fmt_char, _ = _SAFETENSOR_SPECS[tensor.dtype]
        count = len(tensor.values)
        packed = (
            struct.pack(f"<{count}{fmt_char}", *tensor.values) if count > 0 else b""
        )
        begin = offset
        end = begin + len(packed)
        header_obj[name] = {
            "dtype": tensor.dtype,
            "shape": list(tensor.shape),
            "data_offsets": [begin, end],
        }
        raw_chunks.append(packed)
        offset = end

    header_bytes = json.dumps(header_obj, separators=(",", ":"), sort_keys=True).encode(
        "utf-8"
    )
    pad_len = (8 - (len(header_bytes) % 8)) % 8
    if pad_len:
        header_bytes = header_bytes + (b" " * pad_len)

    payload = struct.pack("<Q", len(header_bytes)) + header_bytes + b"".join(raw_chunks)
    verify_safe_weights_bytes(
        payload,
        weights_format="safetensors",
        expected_sha256=format_sha256_digest(payload),
    )
    return payload


def deserialize_safetensors(
    payload: bytes,
    *,
    expected_sha256: str | None = None,
) -> tuple[dict[str, SafetensorTensor], dict[str, str]]:
    """Verify safety/SHA-256 and deserialize pure-binary safetensors without pickle or torch.load."""
    if not isinstance(payload, bytes) or not payload:
        raise UnsafeModelFormatError("safetensors payload must be non-empty bytes")
    target_sha = (
        format_sha256_digest(payload)
        if expected_sha256 is None
        else format_sha256_digest(expected_sha256)
    )
    verify_safe_weights_bytes(
        payload,
        weights_format="safetensors",
        expected_sha256=target_sha,
    )

    (header_len,) = struct.unpack("<Q", payload[:8])
    header_raw = json.loads(payload[8 : 8 + header_len].decode("utf-8"))
    data_buf = memoryview(payload)[8 + header_len :]

    metadata: dict[str, str] = {}
    raw_entries: list[tuple[int, int, str, str, tuple[int, ...]]] = []
    for key, entry in header_raw.items():
        if key == "__metadata__":
            metadata = {str(k): str(v) for k, v in entry.items()}
            continue
        dtype = str(entry["dtype"])
        if dtype not in _SAFETENSOR_SPECS:
            raise UnsafeModelFormatError(
                f"Unsupported safetensors numerical dtype {dtype!r} on {key!r}"
            )
        shape = tuple(int(d) for d in entry["shape"])
        begin, end = int(entry["data_offsets"][0]), int(entry["data_offsets"][1])
        _, elem_bytes = _SAFETENSOR_SPECS[dtype]
        expected_bytes = _prod(shape) * elem_bytes
        if end - begin != expected_bytes:
            raise UnsafeModelFormatError(
                f"Tensor {key!r} byte span {end - begin} != expected {expected_bytes}"
            )
        raw_entries.append((begin, end, key, dtype, shape))

    raw_entries.sort(key=lambda item: (item[0], item[1], item[2]))
    cursor = 0
    tensors: dict[str, SafetensorTensor] = {}
    for begin, end, key, dtype, shape in raw_entries:
        if begin < cursor:
            raise UnsafeModelFormatError(
                f"Overlapping safetensors data_offsets detected at tensor {key!r}"
            )
        cursor = end
        fmt_char, _ = _SAFETENSOR_SPECS[dtype]
        count = _prod(shape)
        vals = (
            struct.unpack(f"<{count}{fmt_char}", data_buf[begin:end])
            if count > 0
            else ()
        )
        tensors[key] = SafetensorTensor(dtype=dtype, shape=shape, values=vals)

    if cursor != len(data_buf):
        raise UnsafeModelFormatError(
            f"Trailing unreferenced bytes in safetensors buffer: {cursor} != {len(data_buf)}"
        )
    return (tensors, metadata)


def save_safetensors_file(
    path: Path,
    tensors: Mapping[str, SafetensorTensor],
    metadata: Mapping[str, str] | None = None,
) -> str:
    """Atomically write a verified `.safetensors` file and return its prefixed SHA-256."""
    check_safe_weights_format_and_path("safetensors", path.name)
    if path.is_symlink():
        raise UnsafeModelFormatError(f"Refusing symlink weights path {path}")
    payload = serialize_safetensors(tensors, metadata)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="wb", dir=path.parent, prefix=".tmp-st-", delete=False
    ) as handle:
        tmp = Path(handle.name)
        try:
            os.chmod(tmp, 0o600)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
    return format_sha256_digest(payload)


def load_safetensors_file(
    path: Path,
    *,
    expected_sha256: str | None = None,
) -> tuple[dict[str, SafetensorTensor], dict[str, str], str]:
    """Read and safely deserialize a `.safetensors` file, rejecting pickle/pt/archive payloads."""
    check_safe_weights_format_and_path("safetensors", path.name)
    if path.is_symlink() or not path.is_file():
        raise UnsafeModelFormatError(f"Missing or unsafe safetensors file: {path}")
    raw = path.read_bytes()
    sha = format_sha256_digest(raw)
    tensors, meta = deserialize_safetensors(raw, expected_sha256=expected_sha256 or sha)
    return (tensors, meta, sha)


# ---------------------------------------------------------------------------
# PIT Feature/Label Binding & Train-Only Preprocessing
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeepLearningFeatureSeries:
    """Ordered feature ObjectRef with (T x N) exact Decimal values and optional visible timestamps."""

    feature_ref: ObjectRef
    values_by_asset: Mapping[str, Sequence[Decimal | str | int | None]]
    first_available_ts_by_asset: Mapping[str, Sequence[int | None]] | None = None

    def __post_init__(self) -> None:
        require_instance(
            self.feature_ref,
            ObjectRef,
            MatrixDeepLearningError,
            "feature_ref must be an ObjectRef",
        )
        if self.feature_ref.kind not in FEATURE_REF_KINDS:
            raise MatrixDeepLearningError(
                f"feature_ref kind {self.feature_ref.kind!r} not in {FEATURE_REF_KINDS}"
            )
        if _contains_holdout_token(self.feature_ref.id):
            raise HoldoutContaminationError(
                f"Holdout feature reference {self.feature_ref.id!r} is forbidden"
            )
        if not isinstance(self.values_by_asset, Mapping) or not self.values_by_asset:
            raise MatrixDeepLearningError("values_by_asset must be non-empty")

        cleaned_vals: dict[str, tuple[Decimal | None, ...]] = {}
        for aid in sorted(self.values_by_asset):
            row: list[Decimal | None] = []
            for item in self.values_by_asset[aid]:
                if item is None:
                    row.append(None)
                else:
                    row.append(
                        parse_exact_decimal(
                            item,
                            field_name=f"{self.feature_ref.id}.{aid}",
                            allow_negative=True,
                            allow_zero=True,
                        )
                    )
            cleaned_vals[aid] = tuple(row)
        object.__setattr__(self, "values_by_asset", MappingProxyType(cleaned_vals))

        if self.first_available_ts_by_asset is not None:
            if set(self.first_available_ts_by_asset.keys()) != set(cleaned_vals.keys()):
                raise MatrixDeepLearningError(
                    "first_available_ts_by_asset keys must match values_by_asset"
                )
            cleaned_vis: dict[str, tuple[int | None, ...]] = {}
            for aid in sorted(cleaned_vals):
                v_seq = self.first_available_ts_by_asset[aid]
                if len(v_seq) != len(cleaned_vals[aid]):
                    raise MatrixDeepLearningError(
                        "first_available_ts_by_asset length mismatch"
                    )
                cleaned_vis[aid] = tuple(
                    None if ts is None else unix_nanos(ts) for ts in v_seq
                )
            object.__setattr__(
                self, "first_available_ts_by_asset", MappingProxyType(cleaned_vis)
            )


@dataclass(frozen=True)
class DeepLearningPanelInput:
    """Point-in-time panel binding ordered feature ObjectRefs, label source, and visible-time cutoffs."""

    universe_ref: ObjectRef
    dataset_refs: tuple[ObjectRef, ...]
    features: tuple[DeepLearningFeatureSeries, ...]
    timestamps_ns: tuple[int, ...]
    as_of_ns: int
    asset_ids: tuple[str, ...]
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]] | None = None
    label_ref: ObjectRef | None = None
    explicit_labels_by_asset: (
        Mapping[str, Sequence[Decimal | str | int | None]] | None
    ) = None
    holdout_boundary_ns: int | None = None

    def __post_init__(self) -> None:
        require_instance(self.universe_ref, ObjectRef, MatrixDeepLearningError)
        if _contains_holdout_token(self.universe_ref.id):
            raise HoldoutContaminationError(
                f"Holdout universe_ref {self.universe_ref.id!r} is forbidden"
            )
        ds_tuple = tuple(self.dataset_refs)
        if not ds_tuple:
            raise MatrixDeepLearningError("dataset_refs must be non-empty")
        for ref in ds_tuple:
            require_instance(ref, ObjectRef, MatrixDeepLearningError)
            if ref.kind not in DATASET_KINDS:
                raise MatrixDeepLearningError(
                    f"dataset_refs expects dataset kind, got {ref.kind!r}"
                )
            if _contains_holdout_token(ref.id):
                raise HoldoutContaminationError(
                    f"Holdout dataset_ref {ref.id!r} is forbidden"
                )
        object.__setattr__(self, "dataset_refs", ds_tuple)

        resolved_label_ref = (
            self.label_ref if self.label_ref is not None else ds_tuple[0]
        )
        require_instance(resolved_label_ref, ObjectRef, MatrixDeepLearningError)
        if _contains_holdout_token(resolved_label_ref.id):
            raise HoldoutContaminationError(
                f"Holdout label_ref {resolved_label_ref.id!r} is forbidden"
            )
        object.__setattr__(self, "label_ref", resolved_label_ref)

        feats = tuple(self.features)
        if not feats:
            raise MatrixDeepLearningError("features must contain at least one feature")
        seen_slots: set[tuple[str, str, str]] = set()
        for f in feats:
            require_instance(f, DeepLearningFeatureSeries, MatrixDeepLearningError)
            if f.feature_ref.identity_slot in seen_slots:
                raise MatrixDeepLearningError(
                    f"Duplicate feature_ref {f.feature_ref.canonical_uri}"
                )
            seen_slots.add(f.feature_ref.identity_slot)
        object.__setattr__(self, "features", feats)

        ts_tuple = tuple(self.timestamps_ns)
        if len(ts_tuple) < 6:
            raise MatrixDeepLearningError("timestamps_ns requires at least 6 bars")
        prev_ts = -1
        for ts in ts_tuple:
            unix_nanos(ts)
            if ts <= prev_ts:
                raise MatrixDeepLearningError(
                    "timestamps_ns must be strictly increasing"
                )
            prev_ts = ts
        unix_nanos(self.as_of_ns)
        if ts_tuple[-1] > self.as_of_ns:
            raise PitLookaheadError(
                f"Panel timestamp {ts_tuple[-1]} exceeds as_of_ns {self.as_of_ns}"
            )
        if self.holdout_boundary_ns is not None:
            unix_nanos(self.holdout_boundary_ns)
            if (
                ts_tuple[-1] >= self.holdout_boundary_ns
                or self.as_of_ns >= self.holdout_boundary_ns
            ):
                raise HoldoutContaminationError(
                    "Deep-learning panel crossed holdout_boundary_ns"
                )
        object.__setattr__(self, "timestamps_ns", ts_tuple)

        ordered_assets = tuple(sorted(set(self.asset_ids)))
        if not ordered_assets or len(ordered_assets) != len(tuple(self.asset_ids)):
            raise MatrixDeepLearningError("asset_ids must be non-empty and unique")
        object.__setattr__(self, "asset_ids", ordered_assets)
        t_len = len(ts_tuple)

        # Verify causal PIT visible-time alignment on every feature cell!
        for feat in feats:
            if set(feat.values_by_asset.keys()) != set(ordered_assets):
                raise MatrixDeepLearningError(
                    f"Feature {feat.feature_ref.id} asset keys must match panel asset_ids"
                )
            for aid in ordered_assets:
                series = feat.values_by_asset[aid]
                if len(series) != t_len:
                    raise MatrixDeepLearningError(
                        f"Feature {feat.feature_ref.id} length != T={t_len}"
                    )
                if feat.first_available_ts_by_asset is not None:
                    vis_series = feat.first_available_ts_by_asset[aid]
                    for t_idx, (val, vis_ts) in enumerate(
                        zip(series, vis_series, strict=True)
                    ):
                        if val is not None and vis_ts is not None:
                            if vis_ts > ts_tuple[t_idx] or vis_ts > self.as_of_ns:
                                raise PitLookaheadError(
                                    f"Feature {feat.feature_ref.id} at bar {t_idx} "
                                    f"has first_available_ts_ns={vis_ts} > bar_ts={ts_tuple[t_idx]}"
                                )

        if self.close_prices is None and self.explicit_labels_by_asset is None:
            raise MatrixDeepLearningError(
                "Either close_prices or explicit_labels_by_asset must be provided"
            )

        if self.close_prices is not None:
            if set(self.close_prices.keys()) != set(ordered_assets):
                raise MatrixDeepLearningError("close_prices keys must match asset_ids")
            cleaned_closes: dict[str, tuple[Decimal | None, ...]] = {}
            for aid in ordered_assets:
                c_seq = self.close_prices[aid]
                if len(c_seq) != t_len:
                    raise MatrixDeepLearningError("close_prices length mismatch")
                c_row: list[Decimal | None] = []
                for v in c_seq:
                    if v is None:
                        c_row.append(None)
                    else:
                        dec = parse_exact_decimal(
                            v,
                            field_name=f"close_prices.{aid}",
                            allow_negative=False,
                            allow_zero=False,
                        )
                        c_row.append(dec)
                cleaned_closes[aid] = tuple(c_row)
            object.__setattr__(self, "close_prices", MappingProxyType(cleaned_closes))

        if self.explicit_labels_by_asset is not None:
            if set(self.explicit_labels_by_asset.keys()) != set(ordered_assets):
                raise MatrixDeepLearningError(
                    "explicit_labels_by_asset keys must match asset_ids"
                )
            cleaned_lbl: dict[str, tuple[Decimal | None, ...]] = {}
            for aid in ordered_assets:
                l_seq = self.explicit_labels_by_asset[aid]
                if len(l_seq) != t_len:
                    raise MatrixDeepLearningError(
                        "explicit_labels_by_asset length mismatch"
                    )
                cleaned_lbl[aid] = tuple(
                    None
                    if v is None
                    else parse_exact_decimal(
                        v,
                        field_name=f"labels.{aid}",
                        allow_negative=True,
                        allow_zero=True,
                    )
                    for v in l_seq
                )
            object.__setattr__(
                self, "explicit_labels_by_asset", MappingProxyType(cleaned_lbl)
            )

    @property
    def feature_refs(self) -> tuple[ObjectRef, ...]:
        return tuple(f.feature_ref for f in self.features)

    @property
    def num_bars(self) -> int:
        return len(self.timestamps_ns)

    @property
    def num_assets(self) -> int:
        return len(self.asset_ids)

    @property
    def num_features(self) -> int:
        return len(self.features)


@dataclass(frozen=True)
class FittedFeatureStats:
    """Train-only preprocessing statistics for one ordered input feature."""

    feature_ref: ObjectRef
    impute_value: Decimal
    mean: Decimal
    std: Decimal
    clip_low: Decimal | None
    clip_high: Decimal | None
    train_sample_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_ref": self.feature_ref.to_dict(),
            "impute_value": _wire_str(self.impute_value),
            "mean": _wire_str(self.mean),
            "std": _wire_str(self.std),
            "clip_low": _wire_str(self.clip_low),
            "clip_high": _wire_str(self.clip_high),
            "train_sample_count": self.train_sample_count,
        }


def _default_preprocessing_steps() -> tuple[PreprocessingStep, ...]:
    return (
        PreprocessingStep(
            step_id="s1_impute", op="impute_median", fit_scope="train_only"
        ),
        PreprocessingStep(
            step_id="s2_zscore", op="ts_standardize_train", fit_scope="train_only"
        ),
        PreprocessingStep(
            step_id="s3_clip",
            op="clip_range",
            fit_scope="train_only",
            params={"clip_sigma": Decimal("5")},
        ),
    )


def _fit_train_only_preprocessing(
    panel: DeepLearningPanelInput,
    train_bar_indices: Sequence[int],
    steps: Sequence[PreprocessingStep],
) -> tuple[FittedFeatureStats, ...]:
    """Fit median/mean/std/clip statistics strictly on train_bar_indices (never val/future!)."""
    if not train_bar_indices:
        raise MatrixDeepLearningError("train_bar_indices cannot be empty")
    for step in steps:
        require_instance(step, PreprocessingStep, MatrixDeepLearningError)
        if step.fit_scope != "train_only":
            raise LabelLeakageError(
                f"Preprocessing step {step.step_id!r} must use fit_scope='train_only'"
            )

    use_zero_impute = any(s.op == "impute_zero" for s in steps)
    use_zscore = any(s.op in ("ts_standardize_train", "cs_zscore") for s in steps)
    clip_sigma: Decimal | None = None
    for s in steps:
        if s.op == "clip_range":
            raw_sig = s.params.get("clip_sigma", Decimal("5"))
            clip_sigma = parse_exact_decimal(
                raw_sig,
                field_name="clip_sigma",
                allow_negative=False,
                allow_zero=False,
            )

    fitted: list[FittedFeatureStats] = []
    with localcontext(RESEARCH_CONTEXT):
        for feat in panel.features:
            train_obs: list[Decimal] = []
            for t_idx in train_bar_indices:
                for aid in panel.asset_ids:
                    v = feat.values_by_asset[aid][t_idx]
                    if isinstance(v, Decimal):
                        train_obs.append(v)
            if not train_obs:
                raise MatrixDeepLearningError(
                    f"Feature {feat.feature_ref.id} has zero non-null observations in train_window"
                )
            sorted_obs = sorted(train_obs)
            n = len(sorted_obs)
            mid = n // 2
            median_val = (
                sorted_obs[mid]
                if n % 2 == 1
                else (sorted_obs[mid - 1] + sorted_obs[mid]) / Decimal(2)
            )
            imp = _ZERO if use_zero_impute else median_val

            if use_zscore:
                mean_val = sum(train_obs, _ZERO) / Decimal(n)
                var_val = sum(
                    ((x - mean_val) * (x - mean_val) for x in train_obs), _ZERO
                ) / Decimal(max(1, n))
                std_val = var_val.sqrt() if var_val > _ZERO else _ONE
                if std_val <= Decimal("1e-12"):
                    std_val = _ONE
            else:
                mean_val = _ZERO
                std_val = _ONE

            c_low = -clip_sigma if clip_sigma is not None else None
            c_high = clip_sigma if clip_sigma is not None else None
            fitted.append(
                FittedFeatureStats(
                    feature_ref=feat.feature_ref,
                    impute_value=_quantize_wire(imp) or _ZERO,
                    mean=_quantize_wire(mean_val) or _ZERO,
                    std=_quantize_wire(std_val) or _ONE,
                    clip_low=_quantize_wire(c_low),
                    clip_high=_quantize_wire(c_high),
                    train_sample_count=n,
                )
            )
    return tuple(fitted)


def _transform_panel_features(
    panel: DeepLearningPanelInput,
    stats: Sequence[FittedFeatureStats],
) -> tuple[list[list[list[float]]], list[list[bool]]]:
    """Transform (T x N x F) panel using frozen train-only statistics, tracking valid masks."""
    t_len = panel.num_bars
    n_assets = panel.num_assets
    f_len = panel.num_features
    grid: list[list[list[float]]] = [
        [[0.0] * f_len for _ in range(n_assets)] for _ in range(t_len)
    ]
    has_any_valid: list[list[bool]] = [[False] * n_assets for _ in range(t_len)]

    with localcontext(RESEARCH_CONTEXT):
        for f_idx, (feat, st) in enumerate(zip(panel.features, stats, strict=True)):
            for a_idx, aid in enumerate(panel.asset_ids):
                series = feat.values_by_asset[aid]
                for t_idx in range(t_len):
                    raw_v = series[t_idx]
                    if isinstance(raw_v, Decimal):
                        has_any_valid[t_idx][a_idx] = True
                        val = raw_v
                    else:
                        val = st.impute_value
                    norm = (val - st.mean) / st.std
                    if st.clip_low is not None and norm < st.clip_low:
                        norm = st.clip_low
                    if st.clip_high is not None and norm > st.clip_high:
                        norm = st.clip_high
                    grid[t_idx][a_idx][f_idx] = float(norm)
    return (grid, has_any_valid)


# ---------------------------------------------------------------------------
# Training Specification & Result Contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeepLearningTrainingSpec:
    """Configuration for deterministic small-model training, checkpointing, and factor emission."""

    model_id: str
    emitted_factor_id: str
    architecture_id: str
    label_spec: LabelSpec
    train_window: TimeWindow
    val_window: TimeWindow
    model_version: int | str = "1.0.0"
    emitted_factor_version: int | str = 1
    preprocessing: tuple[PreprocessingStep, ...] = ()
    seed: int = 42
    epochs: int = 20
    batch_size: int = 32
    learning_rate: Decimal | str = Decimal("0.01")
    weight_decay: Decimal | str = Decimal("0.001")
    dropout: Decimal | str = Decimal("0")
    hidden_dim: int = 16
    hidden_dims: tuple[int, ...] | None = None
    num_layers: int = 1
    sequence_length: int = 4
    kernel_size: int = 3
    huber_delta: Decimal | str = Decimal("0.05")
    max_grad_norm: Decimal | str = Decimal("5.0")
    early_stopping_patience: int = 8
    compute_dtype: str = "float64"
    requested_backend: str = "auto"
    checkpoint_dir: Path | None = None
    checkpoint_every_epochs: int = 1
    stop_after_epoch: int | None = None
    resume_from_checkpoint: Path | None = None
    weights_relpath: str | None = None
    spotcheck_seed: int = 101
    spotcheck_fraction: Decimal | str = Decimal("0.25")
    spotcheck_abs_tol: Decimal | str = Decimal("0.0001")
    spotcheck_rel_tol: Decimal | str = Decimal("0.001")
    license_policy: LicensePolicy | None = None
    source_tag: str = "research_dl_trainer"

    def __post_init__(self) -> None:
        check_object_id(self.model_id, field_name="model_id")
        check_object_id(self.emitted_factor_id, field_name="emitted_factor_id")
        check_pinned_version(self.model_version)
        check_pinned_version(self.emitted_factor_version)
        if _contains_holdout_token(self.model_id) or _contains_holdout_token(
            self.emitted_factor_id
        ):
            raise HoldoutContaminationError(
                "Holdout identifier token is forbidden in model_id / emitted_factor_id"
            )

        canonical_arch, _ = normalize_neural_architecture(self.architecture_id)
        object.__setattr__(self, "architecture_id", canonical_arch)
        require_instance(self.label_spec, LabelSpec, MatrixDeepLearningError)
        require_instance(self.train_window, TimeWindow, MatrixDeepLearningError)
        require_instance(self.val_window, TimeWindow, MatrixDeepLearningError)

        gap_ns = self.val_window.start_ns - self.train_window.end_ns
        if gap_ns < self.label_spec.required_window_gap_ns:
            raise LabelLeakageError(
                f"val_window.start_ns - train_window.end_ns ({gap_ns} ns) < "
                f"required (purge_bars + embargo_bars) * bar_duration_ns ({self.label_spec.required_window_gap_ns} ns)"
            )

        steps = (
            tuple(self.preprocessing)
            if self.preprocessing
            else _default_preprocessing_steps()
        )
        for st in steps:
            require_instance(st, PreprocessingStep, MatrixDeepLearningError)
        object.__setattr__(self, "preprocessing", steps)

        check_int(self.seed, low=0, high=2**31 - 1)
        check_int(self.epochs, low=1, high=200)
        check_int(self.batch_size, low=1, high=16_384)
        check_int(self.hidden_dim, low=1, high=512)
        check_int(self.num_layers, low=1, high=4)
        check_int(self.sequence_length, low=1, high=256)
        check_int(self.kernel_size, low=2, high=7)
        check_int(self.early_stopping_patience, low=1, high=200)
        check_int(self.checkpoint_every_epochs, low=1, high=200)
        if self.stop_after_epoch is not None:
            check_int(self.stop_after_epoch, low=1, high=self.epochs)

        if self.hidden_dims is not None:
            dims = tuple(self.hidden_dims)
            if not 1 <= len(dims) <= 4 or any(
                type(d) is not int or not 1 <= d <= 512 for d in dims
            ):
                raise MatrixDeepLearningError(
                    "hidden_dims must contain 1..4 ints in [1, 512]"
                )
            object.__setattr__(self, "hidden_dims", dims)

        lr = parse_exact_decimal(
            self.learning_rate,
            field_name="learning_rate",
            allow_negative=False,
            allow_zero=False,
        )
        wd = parse_exact_decimal(
            self.weight_decay,
            field_name="weight_decay",
            allow_negative=False,
            allow_zero=True,
        )
        dr = parse_exact_decimal(
            self.dropout,
            field_name="dropout",
            allow_negative=False,
            allow_zero=True,
        )
        hd = parse_exact_decimal(
            self.huber_delta,
            field_name="huber_delta",
            allow_negative=False,
            allow_zero=False,
        )
        gn = parse_exact_decimal(
            self.max_grad_norm,
            field_name="max_grad_norm",
            allow_negative=False,
            allow_zero=False,
        )
        s_frac = parse_exact_decimal(
            self.spotcheck_fraction,
            field_name="spotcheck_fraction",
            allow_negative=False,
            allow_zero=False,
        )
        s_abs = parse_exact_decimal(
            self.spotcheck_abs_tol,
            field_name="spotcheck_abs_tol",
            allow_negative=False,
            allow_zero=True,
        )
        s_rel = parse_exact_decimal(
            self.spotcheck_rel_tol,
            field_name="spotcheck_rel_tol",
            allow_negative=False,
            allow_zero=True,
        )
        if lr > _ONE:
            raise MatrixDeepLearningError("learning_rate cannot exceed 1")
        if dr > Decimal("0.8"):
            raise MatrixDeepLearningError("dropout cannot exceed 0.8")
        if s_frac > _ONE:
            raise MatrixDeepLearningError("spotcheck_fraction must lie in (0, 1]")
        object.__setattr__(self, "learning_rate", lr)
        object.__setattr__(self, "weight_decay", wd)
        object.__setattr__(self, "dropout", dr)
        object.__setattr__(self, "huber_delta", hd)
        object.__setattr__(self, "max_grad_norm", gn)
        object.__setattr__(self, "spotcheck_fraction", s_frac)
        object.__setattr__(self, "spotcheck_abs_tol", s_abs)
        object.__setattr__(self, "spotcheck_rel_tol", s_rel)

        if self.compute_dtype not in ("float64", "float32"):
            raise MatrixDeepLearningError(
                "compute_dtype must be 'float64' or 'float32'"
            )
        if self.requested_backend not in DL_REQUESTED_BACKENDS:
            raise MatrixDeepLearningError(
                f"requested_backend must be in {DL_REQUESTED_BACKENDS}"
            )
        if self.weights_relpath is not None:
            check_safe_weights_format_and_path("safetensors", self.weights_relpath)
        if self.resume_from_checkpoint is not None:
            check_safe_weights_format_and_path(
                "safetensors", self.resume_from_checkpoint.name
            )
        check_object_id(self.source_tag, field_name="source_tag")


@dataclass(frozen=True)
class EpochMetricsRecord:
    """Deterministic per-epoch train/validation loss trajectory record."""

    epoch: int
    train_loss: Decimal
    val_loss: Decimal
    is_best: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch": self.epoch,
            "train_loss": _wire_str(self.train_loss),
            "val_loss": _wire_str(self.val_loss),
            "is_best": self.is_best,
        }


@dataclass(frozen=True)
class DeepLearningSpotcheckReceipt:
    """Seeded CPU pure-stdlib forward-pass spot-check verification receipt."""

    requested_backend: str
    actual_backend: str
    compute_dtype: str
    spotcheck_seed: int
    checked_cells: int
    max_abs_error: Decimal
    max_rel_error: Decimal
    abs_tol: Decimal
    rel_tol: Decimal
    passed: bool
    peak_memory_bytes: int
    runtime_ns: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_backend": self.requested_backend,
            "actual_backend": self.actual_backend,
            "compute_dtype": self.compute_dtype,
            "spotcheck_seed": self.spotcheck_seed,
            "checked_cells": self.checked_cells,
            "max_abs_error": _wire_str(self.max_abs_error),
            "max_rel_error": _wire_str(self.max_rel_error),
            "abs_tol": _wire_str(self.abs_tol),
            "rel_tol": _wire_str(self.rel_tol),
            "passed": self.passed,
            "peak_memory_bytes": self.peak_memory_bytes,
            "runtime_ns": self.runtime_ns,
        }


@dataclass(frozen=True)
class DeepLearningTrainingResult:
    """Complete output bundle of deterministic small-model training or checkpoint preemption."""

    architecture_id: str
    architecture_alias: str
    preempted: bool
    completed_epochs: int
    best_epoch: int
    early_stopped: bool
    epoch_history: tuple[EpochMetricsRecord, ...]
    fitted_preprocessing_stats: tuple[FittedFeatureStats, ...]
    weights_bytes: bytes
    weights_sha256: str
    latest_checkpoint_path: Path | None
    final_weights_path: Path | None
    model_artifact: ModelArtifact | None
    emitted_factor_envelope: Envelope | None
    factor_panel_values: Mapping[str, tuple[Decimal | None, ...]] | None
    factor_panel_rows: tuple[dict[str, Any], ...] | None
    pit_factor: PointInTimeFactor | None
    cross_sectional_val_rank_ic: Decimal | None
    model_card_markdown: str | None
    spotcheck_receipt: DeepLearningSpotcheckReceipt | None
    parameter_count: int
    review_state: str = "candidate"
    trading_enabled: bool = False

    def __post_init__(self) -> None:
        if self.review_state != "candidate":
            raise MatrixDeepLearningError(
                "Emitted deep-learning candidate factor must keep review_state='candidate'"
            )
        if self.trading_enabled is not False:
            raise MatrixDeepLearningError(
                "Deep-learning candidate factor emission must NEVER enable trading"
            )


# ---------------------------------------------------------------------------
# Pure-Stdlib / NumPy / PyTorch Analytical Neural Network Engine
# ---------------------------------------------------------------------------


def _seeded_normal(seed: int, tag: str, count: int, scale: float) -> list[float]:
    """Generate deterministic zero-mean bounded normal weights independent of Python RNG implementation."""
    out: list[float] = []
    idx = 0
    while len(out) < count:
        h1 = int.from_bytes(
            sha256(f"init:{seed}:{tag}:{idx}:a".encode("ascii")).digest()[:8], "little"
        )
        h2 = int.from_bytes(
            sha256(f"init:{seed}:{tag}:{idx}:b".encode("ascii")).digest()[:8], "little"
        )
        u1 = max(1e-12, min(1.0 - 1e-12, (h1 + 0.5) / float(1 << 64)))
        u2 = (h2 + 0.5) / float(1 << 64)
        mag = math.sqrt(-2.0 * math.log(u1)) * scale
        out.append(mag * math.cos(2.0 * math.pi * u2))
        if len(out) < count:
            out.append(mag * math.sin(2.0 * math.pi * u2))
        idx += 1
    return out


def _sigmoid(x: float) -> float:
    if x >= 0.0:
        z = math.exp(-min(x, 60.0))
        return 1.0 / (1.0 + z)
    z = math.exp(max(x, -60.0))
    return z / (1.0 + z)


def _round_tensor_dtype(values: list[float], tensor_dtype: str) -> list[float]:
    if tensor_dtype == "F32" and values:
        n = len(values)
        return list(struct.unpack(f"<{n}f", struct.pack(f"<{n}f", *values)))
    return values


class _DeclarativeSmallNet:
    """Deterministic closed-registry neural network (`mlp-v1`, `tcn-v1`, `gru-v1`) with exact analytical backprop."""

    def __init__(
        self,
        *,
        architecture_id: str,
        input_dim: int,
        hidden_dims: tuple[int, ...],
        sequence_length: int,
        kernel_size: int,
        seed: int,
        tensor_dtype: str,
    ) -> None:
        self.architecture_id = architecture_id
        self.input_dim = input_dim
        self.hidden_dims = hidden_dims
        self.sequence_length = (
            1 if architecture_id == "mlp_tabular_v1" else sequence_length
        )
        self.kernel_size = kernel_size
        self.tensor_dtype = tensor_dtype
        self.shapes: dict[str, tuple[int, ...]] = {}
        self.params: dict[str, list[float]] = {}
        self._init_parameters(seed)

    def _add_param(
        self, name: str, shape: tuple[int, ...], values: list[float]
    ) -> None:
        self.shapes[name] = shape
        self.params[name] = _round_tensor_dtype(values, self.tensor_dtype)

    def _init_parameters(self, seed: int) -> None:
        if self.architecture_id == "mlp_tabular_v1":
            in_d = self.input_dim
            for idx, out_d in enumerate(self.hidden_dims):
                scale = math.sqrt(2.0 / float(in_d + out_d))
                self._add_param(
                    f"mlp_l{idx}_weight",
                    (in_d, out_d),
                    _seeded_normal(seed, f"mlp_l{idx}_w", in_d * out_d, scale),
                )
                self._add_param(f"mlp_l{idx}_bias", (out_d,), [0.0] * out_d)
                in_d = out_d
            head_scale = math.sqrt(1.0 / float(in_d))
            self._add_param(
                "head_weight",
                (in_d, 1),
                _seeded_normal(seed, "mlp_head_w", in_d, head_scale),
            )
            self._add_param("head_bias", (1,), [0.0])

        elif self.architecture_id == "tcn_sequence_v1":
            in_c = self.input_dim
            k_sz = self.kernel_size
            for idx, out_c in enumerate(self.hidden_dims):
                scale = math.sqrt(1.0 / float(max(1, k_sz * in_c)))
                for k in range(k_sz):
                    self._add_param(
                        f"tcn_l{idx}_k{k}_weight",
                        (in_c, out_c),
                        _seeded_normal(seed, f"tcn_l{idx}_k{k}_w", in_c * out_c, scale),
                    )
                self._add_param(f"tcn_l{idx}_bias", (out_c,), [0.0] * out_c)
                if in_c != out_c:
                    p_scale = math.sqrt(1.0 / float(in_c))
                    self._add_param(
                        f"tcn_l{idx}_res_weight",
                        (in_c, out_c),
                        _seeded_normal(seed, f"tcn_l{idx}_res", in_c * out_c, p_scale),
                    )
                in_c = out_c
            head_scale = math.sqrt(1.0 / float(in_c))
            self._add_param(
                "head_weight",
                (in_c, 1),
                _seeded_normal(seed, "tcn_head_w", in_c, head_scale),
            )
            self._add_param("head_bias", (1,), [0.0])

        elif self.architecture_id == "gru_sequence_v1":
            in_d = self.input_dim
            for idx, hid_d in enumerate(self.hidden_dims):
                in_scale = math.sqrt(1.0 / float(in_d + hid_d))
                hh_scale = math.sqrt(1.0 / float(2 * hid_d))
                for gate in ("z", "r", "n"):
                    self._add_param(
                        f"gru_l{idx}_w{gate}",
                        (in_d, hid_d),
                        _seeded_normal(
                            seed, f"gru_l{idx}_w{gate}", in_d * hid_d, in_scale
                        ),
                    )
                    self._add_param(
                        f"gru_l{idx}_u{gate}",
                        (hid_d, hid_d),
                        _seeded_normal(
                            seed, f"gru_l{idx}_u{gate}", hid_d * hid_d, hh_scale
                        ),
                    )
                    self._add_param(f"gru_l{idx}_b{gate}", (hid_d,), [0.0] * hid_d)
                in_d = hid_d
            head_scale = math.sqrt(1.0 / float(in_d))
            self._add_param(
                "head_weight",
                (in_d, 1),
                _seeded_normal(seed, "gru_head_w", in_d, head_scale),
            )
            self._add_param("head_bias", (1,), [0.0])
        else:
            raise UnsafeModelFormatError(
                f"Unknown architecture {self.architecture_id!r}"
            )

    @property
    def parameter_count(self) -> int:
        return sum(len(v) for v in self.params.values())

    def clone_params(self) -> dict[str, list[float]]:
        return {k: list(v) for k, v in self.params.items()}

    def load_params(self, mapping: Mapping[str, Sequence[float]]) -> None:
        for name, shape in self.shapes.items():
            if name not in mapping:
                raise MatrixDeepLearningError(f"Missing parameter tensor {name!r}")
            vals = [float(x) for x in mapping[name]]
            if len(vals) != _prod(shape):
                raise MatrixDeepLearningError(
                    f"Parameter {name!r} size {len(vals)} != expected {_prod(shape)}"
                )
            self.params[name] = _round_tensor_dtype(vals, self.tensor_dtype)

    def export_weights_safetensors(
        self, metadata: Mapping[str, str] | None = None
    ) -> bytes:
        tensors = {
            name: SafetensorTensor(
                dtype=self.tensor_dtype,
                shape=self.shapes[name],
                values=tuple(self.params[name]),
            )
            for name in sorted(self.params)
        }
        return serialize_safetensors(tensors, metadata)

    def forward_single_stdlib(self, seq_x: Sequence[Sequence[float]]) -> float:
        """Pure-stdlib exact forward evaluation for one sample sequence (S x F)."""
        if self.architecture_id == "mlp_tabular_v1":
            h = list(seq_x[-1])
            for idx, out_d in enumerate(self.hidden_dims):
                in_d = len(h)
                w = self.params[f"mlp_l{idx}_weight"]
                b = self.params[f"mlp_l{idx}_bias"]
                nxt = [0.0] * out_d
                for o in range(out_d):
                    acc = b[o]
                    for i in range(in_d):
                        acc += h[i] * w[i * out_d + o]
                    nxt[o] = math.tanh(acc)
                h = nxt
            hw = self.params["head_weight"]
            hb = self.params["head_bias"][0]
            return hb + sum(h[i] * hw[i] for i in range(len(h)))

        if self.architecture_id == "tcn_sequence_v1":
            cur_seq = [list(step) for step in seq_x]
            s_len = len(cur_seq)
            k_sz = self.kernel_size
            for idx, out_c in enumerate(self.hidden_dims):
                in_c = len(cur_seq[0])
                dilation = 1 << idx
                b = self.params[f"tcn_l{idx}_bias"]
                res_w = self.params.get(f"tcn_l{idx}_res_weight")
                next_seq: list[list[float]] = []
                for s in range(s_len):
                    pre = list(b)
                    for k in range(k_sz):
                        src = s - k * dilation
                        if src < 0:
                            continue
                        wk = self.params[f"tcn_l{idx}_k{k}_weight"]
                        x_src = cur_seq[src]
                        for o in range(out_c):
                            acc = 0.0
                            for i in range(in_c):
                                acc += x_src[i] * wk[i * out_c + o]
                            pre[o] += acc
                    if res_w is None:
                        res_vec = cur_seq[s]
                    else:
                        x_cur = cur_seq[s]
                        res_vec = [
                            sum(x_cur[i] * res_w[i * out_c + o] for i in range(in_c))
                            for o in range(out_c)
                        ]
                    next_seq.append(
                        [math.tanh(pre[o]) + res_vec[o] for o in range(out_c)]
                    )
                cur_seq = next_seq
            last_h = cur_seq[-1]
            hw = self.params["head_weight"]
            return self.params["head_bias"][0] + sum(
                last_h[i] * hw[i] for i in range(len(last_h))
            )

        # gru_sequence_v1
        cur_seq = [list(step) for step in seq_x]
        for idx, hid_d in enumerate(self.hidden_dims):
            in_d = len(cur_seq[0])
            wz = self.params[f"gru_l{idx}_wz"]
            uz = self.params[f"gru_l{idx}_uz"]
            bz = self.params[f"gru_l{idx}_bz"]
            wr = self.params[f"gru_l{idx}_wr"]
            ur = self.params[f"gru_l{idx}_ur"]
            br = self.params[f"gru_l{idx}_br"]
            wn = self.params[f"gru_l{idx}_wn"]
            un = self.params[f"gru_l{idx}_un"]
            bn = self.params[f"gru_l{idx}_bn"]
            h_prev = [0.0] * hid_d
            next_seq = []
            for x_s in cur_seq:
                z_s = [0.0] * hid_d
                r_s = [0.0] * hid_d
                for o in range(hid_d):
                    az = (
                        bz[o]
                        + sum(x_s[i] * wz[i * hid_d + o] for i in range(in_d))
                        + sum(h_prev[j] * uz[j * hid_d + o] for j in range(hid_d))
                    )
                    ar = (
                        br[o]
                        + sum(x_s[i] * wr[i * hid_d + o] for i in range(in_d))
                        + sum(h_prev[j] * ur[j * hid_d + o] for j in range(hid_d))
                    )
                    z_s[o] = _sigmoid(az)
                    r_s[o] = _sigmoid(ar)
                g_s = [r_s[o] * h_prev[o] for o in range(hid_d)]
                h_cur = [0.0] * hid_d
                for o in range(hid_d):
                    an = (
                        bn[o]
                        + sum(x_s[i] * wn[i * hid_d + o] for i in range(in_d))
                        + sum(g_s[j] * un[j * hid_d + o] for j in range(hid_d))
                    )
                    n_val = math.tanh(an)
                    h_cur[o] = (1.0 - z_s[o]) * n_val + z_s[o] * h_prev[o]
                h_prev = h_cur
                next_seq.append(h_cur)
            cur_seq = next_seq
        last_h = cur_seq[-1]
        hw = self.params["head_weight"]
        return self.params["head_bias"][0] + sum(
            last_h[i] * hw[i] for i in range(len(last_h))
        )

    def forward_and_grad_batch_stdlib(
        self,
        batch_seqs: Sequence[Sequence[Sequence[float]]],
        batch_targets: Sequence[float],
        *,
        huber_delta: float,
    ) -> tuple[float, dict[str, list[float]]]:
        """Compute exact Huber loss and analytical parameter gradients in pure Python stdlib."""
        b_sz = len(batch_seqs)
        assert b_sz > 0 and b_sz == len(batch_targets)
        grads: dict[str, list[float]] = {
            name: [0.0] * len(vals) for name, vals in self.params.items()
        }
        total_loss = 0.0
        inv_b = 1.0 / float(b_sz)

        for seq_x, target in zip(batch_seqs, batch_targets, strict=True):
            if self.architecture_id == "mlp_tabular_v1":
                acts: list[list[float]] = [list(seq_x[-1])]
                for idx, out_d in enumerate(self.hidden_dims):
                    h_in = acts[-1]
                    in_d = len(h_in)
                    w = self.params[f"mlp_l{idx}_weight"]
                    b = self.params[f"mlp_l{idx}_bias"]
                    h_out = [
                        math.tanh(
                            b[o] + sum(h_in[i] * w[i * out_d + o] for i in range(in_d))
                        )
                        for o in range(out_d)
                    ]
                    acts.append(h_out)
                last_h = acts[-1]
                hw = self.params["head_weight"]
                pred = self.params["head_bias"][0] + sum(
                    last_h[i] * hw[i] for i in range(len(last_h))
                )
                loss_i, d_pred = _huber_loss_and_grad(pred, target, huber_delta)
                total_loss += loss_i
                d_pred *= inv_b

                ghw = grads["head_weight"]
                for i in range(len(last_h)):
                    ghw[i] += last_h[i] * d_pred
                grads["head_bias"][0] += d_pred
                dh = [hw[i] * d_pred for i in range(len(last_h))]

                for idx in range(len(self.hidden_dims) - 1, -1, -1):
                    h_out = acts[idx + 1]
                    h_in = acts[idx]
                    out_d = len(h_out)
                    in_d = len(h_in)
                    dz = [dh[o] * (1.0 - h_out[o] * h_out[o]) for o in range(out_d)]
                    gw = grads[f"mlp_l{idx}_weight"]
                    gb = grads[f"mlp_l{idx}_bias"]
                    w = self.params[f"mlp_l{idx}_weight"]
                    for o in range(out_d):
                        gb[o] += dz[o]
                    next_dh = [0.0] * in_d
                    for i in range(in_d):
                        hi = h_in[i]
                        acc = 0.0
                        base = i * out_d
                        for o in range(out_d):
                            gw[base + o] += hi * dz[o]
                            acc += dz[o] * w[base + o]
                        next_dh[i] = acc
                    dh = next_dh

            elif self.architecture_id == "tcn_sequence_v1":
                s_len = len(seq_x)
                k_sz = self.kernel_size
                layer_inputs: list[list[list[float]]] = [[list(s) for s in seq_x]]
                layer_tanhs: list[list[list[float]]] = []
                cur_seq = layer_inputs[0]
                for idx, out_c in enumerate(self.hidden_dims):
                    in_c = len(cur_seq[0])
                    dilation = 1 << idx
                    b = self.params[f"tcn_l{idx}_bias"]
                    res_w = self.params.get(f"tcn_l{idx}_res_weight")
                    t_outs: list[list[float]] = []
                    next_seq: list[list[float]] = []
                    for s in range(s_len):
                        pre = list(b)
                        for k in range(k_sz):
                            src = s - k * dilation
                            if src < 0:
                                continue
                            wk = self.params[f"tcn_l{idx}_k{k}_weight"]
                            x_src = cur_seq[src]
                            for o in range(out_c):
                                pre[o] += sum(
                                    x_src[i] * wk[i * out_c + o] for i in range(in_c)
                                )
                        th = [math.tanh(pre[o]) for o in range(out_c)]
                        t_outs.append(th)
                        if res_w is None:
                            res_v = cur_seq[s]
                        else:
                            x_cur = cur_seq[s]
                            res_v = [
                                sum(
                                    x_cur[i] * res_w[i * out_c + o] for i in range(in_c)
                                )
                                for o in range(out_c)
                            ]
                        next_seq.append([th[o] + res_v[o] for o in range(out_c)])
                    layer_tanhs.append(t_outs)
                    layer_inputs.append(next_seq)
                    cur_seq = next_seq

                last_h = cur_seq[-1]
                hw = self.params["head_weight"]
                pred = self.params["head_bias"][0] + sum(
                    last_h[i] * hw[i] for i in range(len(last_h))
                )
                loss_i, d_pred = _huber_loss_and_grad(pred, target, huber_delta)
                total_loss += loss_i
                d_pred *= inv_b

                ghw = grads["head_weight"]
                for i in range(len(last_h)):
                    ghw[i] += last_h[i] * d_pred
                grads["head_bias"][0] += d_pred

                d_seq = [[0.0] * len(last_h) for _ in range(s_len)]
                d_seq[-1] = [hw[i] * d_pred for i in range(len(last_h))]

                for idx in range(len(self.hidden_dims) - 1, -1, -1):
                    x_in = layer_inputs[idx]
                    th_seq = layer_tanhs[idx]
                    in_c = len(x_in[0])
                    out_c = self.hidden_dims[idx]
                    dilation = 1 << idx
                    d_prev = [[0.0] * in_c for _ in range(s_len)]
                    res_name = f"tcn_l{idx}_res_weight"
                    res_w = self.params.get(res_name)
                    gb = grads[f"tcn_l{idx}_bias"]

                    for s in range(s_len):
                        g_out = d_seq[s]
                        if res_w is None:
                            for i in range(in_c):
                                d_prev[s][i] += g_out[i]
                        else:
                            gres = grads[res_name]
                            xs = x_in[s]
                            for i in range(in_c):
                                base = i * out_c
                                xi = xs[i]
                                acc = 0.0
                                for o in range(out_c):
                                    gres[base + o] += xi * g_out[o]
                                    acc += g_out[o] * res_w[base + o]
                                d_prev[s][i] += acc

                        ths = th_seq[s]
                        dz = [g_out[o] * (1.0 - ths[o] * ths[o]) for o in range(out_c)]
                        for o in range(out_c):
                            gb[o] += dz[o]
                        for k in range(k_sz):
                            src = s - k * dilation
                            if src < 0:
                                continue
                            wk_name = f"tcn_l{idx}_k{k}_weight"
                            wk = self.params[wk_name]
                            gwk = grads[wk_name]
                            x_src = x_in[src]
                            for i in range(in_c):
                                base = i * out_c
                                xi = x_src[i]
                                acc = 0.0
                                for o in range(out_c):
                                    gwk[base + o] += xi * dz[o]
                                    acc += dz[o] * wk[base + o]
                                d_prev[src][i] += acc
                    d_seq = d_prev

            else:  # gru_sequence_v1
                s_len = len(seq_x)
                caches: list[
                    tuple[
                        list[list[float]],
                        list[list[float]],
                        list[list[float]],
                        list[list[float]],
                        list[list[float]],
                    ]
                ] = []
                cur_seq = [list(s) for s in seq_x]
                for idx, hid_d in enumerate(self.hidden_dims):
                    in_d = len(cur_seq[0])
                    wz = self.params[f"gru_l{idx}_wz"]
                    uz = self.params[f"gru_l{idx}_uz"]
                    bz = self.params[f"gru_l{idx}_bz"]
                    wr = self.params[f"gru_l{idx}_wr"]
                    ur = self.params[f"gru_l{idx}_ur"]
                    br = self.params[f"gru_l{idx}_br"]
                    wn = self.params[f"gru_l{idx}_wn"]
                    un = self.params[f"gru_l{idx}_un"]
                    bn = self.params[f"gru_l{idx}_bn"]

                    h_states = [[0.0] * hid_d]
                    z_list: list[list[float]] = []
                    r_list: list[list[float]] = []
                    n_list: list[list[float]] = []
                    next_seq = []
                    for x_s in cur_seq:
                        hp = h_states[-1]
                        zs = [
                            _sigmoid(
                                bz[o]
                                + sum(x_s[i] * wz[i * hid_d + o] for i in range(in_d))
                                + sum(hp[j] * uz[j * hid_d + o] for j in range(hid_d))
                            )
                            for o in range(hid_d)
                        ]
                        rs = [
                            _sigmoid(
                                br[o]
                                + sum(x_s[i] * wr[i * hid_d + o] for i in range(in_d))
                                + sum(hp[j] * ur[j * hid_d + o] for j in range(hid_d))
                            )
                            for o in range(hid_d)
                        ]
                        gs = [rs[o] * hp[o] for o in range(hid_d)]
                        ns = [
                            math.tanh(
                                bn[o]
                                + sum(x_s[i] * wn[i * hid_d + o] for i in range(in_d))
                                + sum(gs[j] * un[j * hid_d + o] for j in range(hid_d))
                            )
                            for o in range(hid_d)
                        ]
                        hc = [
                            (1.0 - zs[o]) * ns[o] + zs[o] * hp[o] for o in range(hid_d)
                        ]
                        z_list.append(zs)
                        r_list.append(rs)
                        n_list.append(ns)
                        h_states.append(hc)
                        next_seq.append(hc)
                    caches.append((cur_seq, h_states, z_list, r_list, n_list))
                    cur_seq = next_seq

                last_h = cur_seq[-1]
                hw = self.params["head_weight"]
                pred = self.params["head_bias"][0] + sum(
                    last_h[i] * hw[i] for i in range(len(last_h))
                )
                loss_i, d_pred = _huber_loss_and_grad(pred, target, huber_delta)
                total_loss += loss_i
                d_pred *= inv_b

                ghw = grads["head_weight"]
                for i in range(len(last_h)):
                    ghw[i] += last_h[i] * d_pred
                grads["head_bias"][0] += d_pred

                d_seq = [[0.0] * len(last_h) for _ in range(s_len)]
                d_seq[-1] = [hw[i] * d_pred for i in range(len(last_h))]

                for idx in range(len(self.hidden_dims) - 1, -1, -1):
                    x_seq, h_states, z_list, r_list, n_list = caches[idx]
                    in_d = len(x_seq[0])
                    hid_d = self.hidden_dims[idx]
                    wz = self.params[f"gru_l{idx}_wz"]
                    uz = self.params[f"gru_l{idx}_uz"]
                    wr = self.params[f"gru_l{idx}_wr"]
                    ur = self.params[f"gru_l{idx}_ur"]
                    wn = self.params[f"gru_l{idx}_wn"]
                    un = self.params[f"gru_l{idx}_un"]

                    gwz = grads[f"gru_l{idx}_wz"]
                    guz = grads[f"gru_l{idx}_uz"]
                    gbz = grads[f"gru_l{idx}_bz"]
                    gwr = grads[f"gru_l{idx}_wr"]
                    gur = grads[f"gru_l{idx}_ur"]
                    gbr = grads[f"gru_l{idx}_br"]
                    gwn = grads[f"gru_l{idx}_wn"]
                    gun = grads[f"gru_l{idx}_un"]
                    gbn = grads[f"gru_l{idx}_bn"]

                    d_prev_seq = [[0.0] * in_d for _ in range(s_len)]
                    dh_next = [0.0] * hid_d

                    for s in range(s_len - 1, -1, -1):
                        dh = [d_seq[s][o] + dh_next[o] for o in range(hid_d)]
                        hp = h_states[s]
                        zs = z_list[s]
                        rs = r_list[s]
                        ns = n_list[s]
                        xs = x_seq[s]
                        gs = [rs[o] * hp[o] for o in range(hid_d)]

                        dn = [dh[o] * (1.0 - zs[o]) for o in range(hid_d)]
                        dz = [dh[o] * (hp[o] - ns[o]) for o in range(hid_d)]
                        dh_prev = [dh[o] * zs[o] for o in range(hid_d)]

                        dan = [dn[o] * (1.0 - ns[o] * ns[o]) for o in range(hid_d)]
                        daz = [dz[o] * zs[o] * (1.0 - zs[o]) for o in range(hid_d)]

                        dg = [0.0] * hid_d
                        for j in range(hid_d):
                            base = j * hid_d
                            gj = gs[j]
                            acc_g = 0.0
                            for o in range(hid_d):
                                gun[base + o] += gj * dan[o]
                                acc_g += dan[o] * un[base + o]
                            dg[j] = acc_g

                        dr = [dg[o] * hp[o] for o in range(hid_d)]
                        for o in range(hid_d):
                            dh_prev[o] += dg[o] * rs[o]
                        dar = [dr[o] * rs[o] * (1.0 - rs[o]) for o in range(hid_d)]

                        for o in range(hid_d):
                            gbn[o] += dan[o]
                            gbr[o] += dar[o]
                            gbz[o] += daz[o]

                        for j in range(hid_d):
                            base = j * hid_d
                            hpj = hp[j]
                            acc_hp = 0.0
                            for o in range(hid_d):
                                gur[base + o] += hpj * dar[o]
                                guz[base + o] += hpj * daz[o]
                                acc_hp += dar[o] * ur[base + o] + daz[o] * uz[base + o]
                            dh_prev[j] += acc_hp

                        for i in range(in_d):
                            base = i * hid_d
                            xi = xs[i]
                            acc_x = 0.0
                            for o in range(hid_d):
                                gwn[base + o] += xi * dan[o]
                                gwr[base + o] += xi * dar[o]
                                gwz[base + o] += xi * daz[o]
                                acc_x += (
                                    dan[o] * wn[base + o]
                                    + dar[o] * wr[base + o]
                                    + daz[o] * wz[base + o]
                                )
                            d_prev_seq[s][i] = acc_x
                        dh_next = dh_prev
                    d_seq = d_prev_seq

        return (total_loss * inv_b, grads)

    def forward_batch_accelerated(
        self,
        batch_seqs: Sequence[Sequence[Sequence[float]]],
        *,
        actual_backend: str,
    ) -> list[float]:
        """Vectorized batch inference via torch (CUDA/CPU), numpy, or pure-stdlib fallback."""
        if not batch_seqs:
            return []
        if actual_backend in ("torch_cpu", "torch_cuda"):
            torch = _try_import_optional("torch")
            if torch is not None:
                return _torch_forward_batch(self, batch_seqs, torch, actual_backend)
        if actual_backend == "numpy":
            np = _try_import_optional("numpy")
            if np is not None:
                return _numpy_forward_batch(self, batch_seqs, np)
        return [self.forward_single_stdlib(seq) for seq in batch_seqs]

    def forward_and_grad_batch(
        self,
        batch_seqs: Sequence[Sequence[Sequence[float]]],
        batch_targets: Sequence[float],
        *,
        actual_backend: str,
        huber_delta: float,
    ) -> tuple[float, dict[str, list[float]]]:
        """Compute loss and gradients via torch autograd, numpy GEMM backprop, or pure stdlib."""
        if actual_backend in ("torch_cpu", "torch_cuda"):
            torch = _try_import_optional("torch")
            if torch is not None:
                return _torch_forward_and_grad(
                    self, batch_seqs, batch_targets, huber_delta, torch, actual_backend
                )
        if actual_backend == "numpy":
            np = _try_import_optional("numpy")
            if np is not None:
                return _numpy_forward_and_grad(
                    self, batch_seqs, batch_targets, huber_delta, np
                )
        return self.forward_and_grad_batch_stdlib(
            batch_seqs, batch_targets, huber_delta=huber_delta
        )


def _huber_loss_and_grad(
    pred: float, target: float, delta: float
) -> tuple[float, float]:
    diff = pred - target
    abs_d = abs(diff)
    if abs_d <= delta:
        return (0.5 * diff * diff, diff)
    sign = 1.0 if diff > 0.0 else -1.0
    return (delta * (abs_d - 0.5 * delta), delta * sign)


def _numpy_forward_batch(
    net: _DeclarativeSmallNet,
    batch_seqs: Sequence[Sequence[Sequence[float]]],
    np: Any,
) -> list[float]:
    dt = np.float32 if net.tensor_dtype == "F32" else np.float64
    x = np.asarray(batch_seqs, dtype=dt)  # (B, S, F)
    if net.architecture_id == "mlp_tabular_v1":
        h = x[:, -1, :]
        for idx, out_d in enumerate(net.hidden_dims):
            w = np.asarray(net.params[f"mlp_l{idx}_weight"], dtype=dt).reshape(
                h.shape[1], out_d
            )
            b = np.asarray(net.params[f"mlp_l{idx}_bias"], dtype=dt)
            h = np.tanh(h @ w + b)
        hw = np.asarray(net.params["head_weight"], dtype=dt).reshape(-1, 1)
        hb = dt(net.params["head_bias"][0])
        out = (h @ hw).reshape(-1) + hb
        return [float(v) for v in out.tolist()]

    if net.architecture_id == "tcn_sequence_v1":
        cur = x
        s_len = cur.shape[1]
        for idx, out_c in enumerate(net.hidden_dims):
            in_c = cur.shape[2]
            dilation = 1 << idx
            pre = np.broadcast_to(
                np.asarray(net.params[f"tcn_l{idx}_bias"], dtype=dt),
                (cur.shape[0], s_len, out_c),
            ).copy()
            for k in range(net.kernel_size):
                shift = k * dilation
                if shift >= s_len:
                    continue
                wk = np.asarray(
                    net.params[f"tcn_l{idx}_k{k}_weight"], dtype=dt
                ).reshape(in_c, out_c)
                pre[:, shift:, :] = pre[:, shift:, :] + (
                    cur[:, : s_len - shift, :] @ wk
                )
            res_raw = net.params.get(f"tcn_l{idx}_res_weight")
            res = (
                cur
                if res_raw is None
                else cur @ np.asarray(res_raw, dtype=dt).reshape(in_c, out_c)
            )
            cur = np.tanh(pre) + res
        hw = np.asarray(net.params["head_weight"], dtype=dt).reshape(-1, 1)
        hb = dt(net.params["head_bias"][0])
        out = (cur[:, -1, :] @ hw).reshape(-1) + hb
        return [float(v) for v in out.tolist()]

    # gru_sequence_v1
    cur = x
    b_sz, s_len, _ = cur.shape
    for idx, hid_d in enumerate(net.hidden_dims):
        in_d = cur.shape[2]
        wz = np.asarray(net.params[f"gru_l{idx}_wz"], dtype=dt).reshape(in_d, hid_d)
        uz = np.asarray(net.params[f"gru_l{idx}_uz"], dtype=dt).reshape(hid_d, hid_d)
        bz = np.asarray(net.params[f"gru_l{idx}_bz"], dtype=dt)
        wr = np.asarray(net.params[f"gru_l{idx}_wr"], dtype=dt).reshape(in_d, hid_d)
        ur = np.asarray(net.params[f"gru_l{idx}_ur"], dtype=dt).reshape(hid_d, hid_d)
        br = np.asarray(net.params[f"gru_l{idx}_br"], dtype=dt)
        wn = np.asarray(net.params[f"gru_l{idx}_wn"], dtype=dt).reshape(in_d, hid_d)
        un = np.asarray(net.params[f"gru_l{idx}_un"], dtype=dt).reshape(hid_d, hid_d)
        bn = np.asarray(net.params[f"gru_l{idx}_bn"], dtype=dt)
        hp = np.zeros((b_sz, hid_d), dtype=dt)
        steps = []
        clip_bound = 60.0
        for s in range(s_len):
            xs = cur[:, s, :]
            az = np.clip(xs @ wz + hp @ uz + bz, -clip_bound, clip_bound)
            ar = np.clip(xs @ wr + hp @ ur + br, -clip_bound, clip_bound)
            zs = 1.0 / (1.0 + np.exp(-az))
            rs = 1.0 / (1.0 + np.exp(-ar))
            ns = np.tanh(xs @ wn + (rs * hp) @ un + bn)
            hp = (1.0 - zs) * ns + zs * hp
            steps.append(hp)
        cur = np.stack(steps, axis=1)
    hw = np.asarray(net.params["head_weight"], dtype=dt).reshape(-1, 1)
    hb = dt(net.params["head_bias"][0])
    out = (cur[:, -1, :] @ hw).reshape(-1) + hb
    return [float(v) for v in out.tolist()]


def _numpy_forward_and_grad(
    net: _DeclarativeSmallNet,
    batch_seqs: Sequence[Sequence[Sequence[float]]],
    batch_targets: Sequence[float],
    huber_delta: float,
    np: Any,
) -> tuple[float, dict[str, list[float]]]:
    """Vectorized NumPy matrix analytical forward + backward pass."""
    # For small batch matrices, MLP/TCN/GRU analytical vectorization with float64 accumulation
    # keeps exact deterministic parity with the reference analytical equations.
    dt = np.float64
    x = np.asarray(batch_seqs, dtype=dt)
    y = np.asarray(batch_targets, dtype=dt)
    b_sz = float(x.shape[0])
    grads: dict[str, list[float]] = {}

    if net.architecture_id == "mlp_tabular_v1":
        acts = [x[:, -1, :]]
        for idx, out_d in enumerate(net.hidden_dims):
            w = np.asarray(net.params[f"mlp_l{idx}_weight"], dtype=dt).reshape(
                acts[-1].shape[1], out_d
            )
            b = np.asarray(net.params[f"mlp_l{idx}_bias"], dtype=dt)
            acts.append(np.tanh(acts[-1] @ w + b))
        hw = np.asarray(net.params["head_weight"], dtype=dt).reshape(-1, 1)
        hb = float(net.params["head_bias"][0])
        preds = (acts[-1] @ hw).reshape(-1) + hb
        diff = preds - y
        abs_d = np.abs(diff)
        quad = abs_d <= huber_delta
        loss_vec = np.where(
            quad, 0.5 * diff * diff, huber_delta * (abs_d - 0.5 * huber_delta)
        )
        d_pred = np.where(quad, diff, huber_delta * np.sign(diff)).reshape(-1, 1) / b_sz
        grads["head_weight"] = [float(v) for v in (acts[-1].T @ d_pred).reshape(-1)]
        grads["head_bias"] = [float(np.sum(d_pred))]
        dh = d_pred @ hw.T
        for idx in range(len(net.hidden_dims) - 1, -1, -1):
            h_out = acts[idx + 1]
            h_in = acts[idx]
            w = np.asarray(net.params[f"mlp_l{idx}_weight"], dtype=dt).reshape(
                h_in.shape[1], h_out.shape[1]
            )
            dz = dh * (1.0 - h_out * h_out)
            grads[f"mlp_l{idx}_weight"] = [float(v) for v in (h_in.T @ dz).reshape(-1)]
            grads[f"mlp_l{idx}_bias"] = [float(v) for v in np.sum(dz, axis=0)]
            dh = dz @ w.T
        return (float(np.mean(loss_vec)), grads)

    return net.forward_and_grad_batch_stdlib(
        batch_seqs, batch_targets, huber_delta=huber_delta
    )


def _torch_forward_batch(
    net: _DeclarativeSmallNet,
    batch_seqs: Sequence[Sequence[Sequence[float]]],
    torch: Any,
    actual_backend: str,
) -> list[float]:
    device = torch.device("cuda" if actual_backend == "torch_cuda" else "cpu")
    tdtype = torch.float32 if net.tensor_dtype == "F32" else torch.float64
    with torch.no_grad():
        x = torch.tensor(batch_seqs, dtype=tdtype, device=device)
        t_params = {
            name: torch.tensor(vals, dtype=tdtype, device=device).reshape(
                net.shapes[name]
            )
            for name, vals in net.params.items()
        }
        preds = _torch_graph_forward(net, x, t_params, torch)
        return [float(v) for v in preds.detach().cpu().tolist()]


def _torch_forward_and_grad(
    net: _DeclarativeSmallNet,
    batch_seqs: Sequence[Sequence[Sequence[float]]],
    batch_targets: Sequence[float],
    huber_delta: float,
    torch: Any,
    actual_backend: str,
) -> tuple[float, dict[str, list[float]]]:
    if hasattr(torch, "use_deterministic_algorithms"):
        torch.use_deterministic_algorithms(True, warn_only=True)
    device = torch.device("cuda" if actual_backend == "torch_cuda" else "cpu")
    tdtype = torch.float64
    x = torch.tensor(batch_seqs, dtype=tdtype, device=device)
    y = torch.tensor(batch_targets, dtype=tdtype, device=device)
    # Retain leaf references for gradient extraction after reshape.
    leaf_tensors: dict[str, Any] = {}
    shaped_params: dict[str, Any] = {}
    for name, vals in net.params.items():
        leaf = torch.tensor(vals, dtype=tdtype, device=device, requires_grad=True)
        leaf_tensors[name] = leaf
        shaped_params[name] = leaf.reshape(net.shapes[name])

    preds = _torch_graph_forward(net, x, shaped_params, torch)
    diff = preds - y
    abs_d = torch.abs(diff)
    loss_vec = torch.where(
        abs_d <= huber_delta,
        0.5 * diff * diff,
        huber_delta * (abs_d - 0.5 * huber_delta),
    )
    loss = torch.mean(loss_vec)
    loss.backward()
    grads = {
        name: [float(v) for v in leaf.grad.detach().cpu().reshape(-1).tolist()]
        for name, leaf in leaf_tensors.items()
    }
    return (float(loss.detach().cpu().item()), grads)


def _torch_graph_forward(
    net: _DeclarativeSmallNet,
    x: Any,
    p: Mapping[str, Any],
    torch: Any,
) -> Any:
    if net.architecture_id == "mlp_tabular_v1":
        h = x[:, -1, :]
        for idx in range(len(net.hidden_dims)):
            h = torch.tanh(h @ p[f"mlp_l{idx}_weight"] + p[f"mlp_l{idx}_bias"])
        return (h @ p["head_weight"]).reshape(-1) + p["head_bias"][0]

    if net.architecture_id == "tcn_sequence_v1":
        cur = x
        s_len = cur.shape[1]
        for idx, out_c in enumerate(net.hidden_dims):
            dilation = 1 << idx
            pre = (
                p[f"tcn_l{idx}_bias"]
                .view(1, 1, out_c)
                .expand(cur.shape[0], s_len, out_c)
            )
            acc = pre.clone()
            for k in range(net.kernel_size):
                shift = k * dilation
                if shift >= s_len:
                    continue
                contrib = cur[:, : s_len - shift, :] @ p[f"tcn_l{idx}_k{k}_weight"]
                pad = torch.zeros(
                    (cur.shape[0], shift, out_c), dtype=cur.dtype, device=cur.device
                )
                acc = acc + torch.cat([pad, contrib], dim=1)
            res_key = f"tcn_l{idx}_res_weight"
            res = cur if res_key not in p else (cur @ p[res_key])
            cur = torch.tanh(acc) + res
        return (cur[:, -1, :] @ p["head_weight"]).reshape(-1) + p["head_bias"][0]

    cur = x
    b_sz, s_len, _ = cur.shape
    for idx, hid_d in enumerate(net.hidden_dims):
        hp = torch.zeros((b_sz, hid_d), dtype=cur.dtype, device=cur.device)
        steps = []
        for s in range(s_len):
            xs = cur[:, s, :]
            zs = torch.sigmoid(
                xs @ p[f"gru_l{idx}_wz"]
                + hp @ p[f"gru_l{idx}_uz"]
                + p[f"gru_l{idx}_bz"]
            )
            rs = torch.sigmoid(
                xs @ p[f"gru_l{idx}_wr"]
                + hp @ p[f"gru_l{idx}_ur"]
                + p[f"gru_l{idx}_br"]
            )
            ns = torch.tanh(
                xs @ p[f"gru_l{idx}_wn"]
                + (rs * hp) @ p[f"gru_l{idx}_un"]
                + p[f"gru_l{idx}_bn"]
            )
            hp = (1.0 - zs) * ns + zs * hp
            steps.append(hp)
        cur = torch.stack(steps, dim=1)
    return (cur[:, -1, :] @ p["head_weight"]).reshape(-1) + p["head_bias"][0]


# ---------------------------------------------------------------------------
# Checkpoint Serialization & Deterministic AdamW Training / Inference Entrypoint
# ---------------------------------------------------------------------------


def _serialize_training_checkpoint(
    *,
    net: _DeclarativeSmallNet,
    best_params: Mapping[str, Sequence[float]],
    opt_m: Mapping[str, Sequence[float]],
    opt_v: Mapping[str, Sequence[float]],
    opt_step: int,
    completed_epoch: int,
    best_epoch: int,
    wait_epochs: int,
    best_val_loss: float,
    history: Sequence[EpochMetricsRecord],
    seed: int,
    sample_digest: str,
) -> bytes:
    tensors: dict[str, SafetensorTensor] = {}
    for name in sorted(net.params):
        shape = net.shapes[name]
        tensors[f"model_{name}"] = SafetensorTensor(
            dtype=net.tensor_dtype, shape=shape, values=tuple(net.params[name])
        )
        tensors[f"best_{name}"] = SafetensorTensor(
            dtype=net.tensor_dtype, shape=shape, values=tuple(best_params[name])
        )
        tensors[f"optm_{name}"] = SafetensorTensor(
            dtype="F64", shape=shape, values=tuple(opt_m[name])
        )
        tensors[f"optv_{name}"] = SafetensorTensor(
            dtype="F64", shape=shape, values=tuple(opt_v[name])
        )

    tensors["state_counters"] = SafetensorTensor(
        dtype="I64",
        shape=(5,),
        values=(opt_step, completed_epoch, best_epoch, wait_epochs, seed),
    )
    tensors["state_best_val_loss"] = SafetensorTensor(
        dtype="F64", shape=(1,), values=(best_val_loss,)
    )
    tensors["history_train_loss"] = SafetensorTensor(
        dtype="F64",
        shape=(len(history),),
        values=tuple(float(r.train_loss) for r in history),
    )
    tensors["history_val_loss"] = SafetensorTensor(
        dtype="F64",
        shape=(len(history),),
        values=tuple(float(r.val_loss) for r in history),
    )
    tensors["history_is_best"] = SafetensorTensor(
        dtype="I64",
        shape=(len(history),),
        values=tuple(1 if r.is_best else 0 for r in history),
    )
    meta = {
        "architecture_id": net.architecture_id,
        "completed_epoch": str(completed_epoch),
        "sample_digest": sample_digest,
        "tensor_dtype": net.tensor_dtype,
    }
    return serialize_safetensors(tensors, meta)


def _compute_forward_labels(
    panel: DeepLearningPanelInput,
    label_spec: LabelSpec,
) -> dict[str, tuple[Decimal | None, ...]]:
    if panel.explicit_labels_by_asset is not None:
        return {
            aid: tuple(
                v if isinstance(v, Decimal) else None
                for v in panel.explicit_labels_by_asset[aid]
            )
            for aid in panel.asset_ids
        }
    assert panel.close_prices is not None
    t_len = panel.num_bars
    lat = label_spec.entry_latency_bars
    hor = label_spec.horizon_bars
    out: dict[str, tuple[Decimal | None, ...]] = {}
    with localcontext(RESEARCH_CONTEXT):
        for aid in panel.asset_ids:
            closes = panel.close_prices[aid]
            row: list[Decimal | None] = [None] * t_len
            for t_idx in range(t_len):
                entry_idx = t_idx + lat
                exit_idx = entry_idx + hor
                if exit_idx >= t_len:
                    continue
                c_entry = closes[entry_idx]
                c_exit = closes[exit_idx]
                if (
                    isinstance(c_entry, Decimal)
                    and isinstance(c_exit, Decimal)
                    and c_entry > _ZERO
                ):
                    row[t_idx] = (c_exit / c_entry) - _ONE
            out[aid] = tuple(row)
    return out


def _build_model_card_markdown(
    *,
    artifact: ModelArtifact,
    short_alias: str,
    stats: Sequence[FittedFeatureStats],
    spotcheck: DeepLearningSpotcheckReceipt,
    best_epoch: int,
    completed_epochs: int,
    parameter_count: int,
) -> str:
    ev = artifact.evaluation_summary
    tw = artifact.training_config.train_window
    vw = artifact.training_config.val_window
    ls = artifact.label_spec
    lines = [
        f"# Model Card: `{artifact.envelope.ref.id}` (`{artifact.envelope.ref.version}`)",
        "",
        "## Governance & Authority Boundary",
        "- **Review State**: `candidate` (research-only candidate factor)",
        "- **Trading Authority**: `disabled` (`trading_enabled = false`; never auto-promoted to execution)",
        f"- **Architecture**: `{short_alias}` (`{artifact.architecture_id}`), `{parameter_count}` parameters",
        f"- **Weights Format**: `{artifact.weights_format}` (`{artifact.weights_sha256}`)",
        "",
        "## Point-in-Time Data & Leakage Guards",
        f"- **Input Features ({len(artifact.feature_refs)})**: "
        + ", ".join(f"`{r.canonical_uri}`" for r in artifact.feature_refs),
        f"- **Train Window**: `{tw.start_ns}` .. `{tw.end_ns}` (`{tw.bar_count}` bars)",
        f"- **Validation Window**: `{vw.start_ns}` .. `{vw.end_ns}` (`{vw.bar_count}` bars)",
        f"- **Label Horizon / Purge / Embargo**: `horizon={ls.horizon_bars}`, "
        f"`entry_latency={ls.entry_latency_bars}`, `purge={ls.purge_bars}`, `embargo={ls.embargo_bars}`",
        f"- **Preprocessing Scope**: `train_only` across `{len(stats)}` feature scalers",
        "",
        "## Validation & Spot-Check Metrics",
        f"- **Epochs**: best epoch `{best_epoch}` / `{completed_epochs}` completed",
        f"- **Train / Validation Huber Loss**: `{format_exact_decimal(ev.train_loss)}` / `{format_exact_decimal(ev.val_loss)}`",
        f"- **Validation IC / Rank-IC / ICIR**: `{format_exact_decimal(ev.val_ic)}` / "
        f"`{format_exact_decimal(ev.val_rank_ic)}` / `{format_exact_decimal(ev.val_icir)}`",
        f"- **Estimated Turnover**: `{format_exact_decimal(ev.turnover_estimate)}`",
        f"- **Seeded CPU Spot-Check**: backend=`{spotcheck.actual_backend}`, "
        f"checked_cells=`{spotcheck.checked_cells}`, max_abs_error=`{_wire_str(spotcheck.max_abs_error)}`, "
        f"passed=`{spotcheck.passed}`",
        f"- **Emitted Candidate Factor**: `{artifact.emitted_factor_ref.canonical_uri}`",
    ]
    return "\n".join(lines) + "\n"


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _visible_datetime(ts_ns: int) -> datetime:
    # The PIT API uses datetime. Never round a nanosecond vintage backwards.
    return _EPOCH + timedelta(microseconds=(ts_ns + 999) // 1000)


class _NoMatureValidationSamples(MatrixDeepLearningError):
    """The visible validation prefix has no complete sequence and label pair."""


class _NeuralReplayFactor(PointInTimeFactor):
    """Serve the final vintage or fit an independent, strictly historical vintage."""

    _panel: DeepLearningPanelInput
    _spec: DeepLearningTrainingSpec

    def __init__(
        self,
        definition: FactorDefinition,
        observations: Sequence[FactorObservation],
        members: Sequence[UniverseMembership],
        panel: DeepLearningPanelInput,
        spec: DeepLearningTrainingSpec,
    ) -> None:
        super().__init__(definition, observations, members)
        object.__setattr__(self, "_panel", panel)
        object.__setattr__(self, "_spec", spec)

    def snapshot(self, decision_ts: datetime) -> FactorSnapshot:
        visible = super().snapshot(decision_ts)
        panel, spec = self._panel, self._spec
        if visible.decision_ts >= _visible_datetime(panel.as_of_ns):
            return visible

        # A historical decision cannot use the final early-stopping epoch,
        # checkpoint or fitted parameters. Refit only on explicit replay.
        cutoff = (visible.decision_ts - _EPOCH) // timedelta(microseconds=1) * 1000
        n = bisect_right(panel.timestamps_ns, cutoff)
        start = bisect_left(panel.timestamps_ns, spec.val_window.start_ns)
        lag = spec.label_spec.entry_latency_bars + spec.label_spec.horizon_bars
        if n <= start + lag:
            if 0 < n <= self.definition.warmup_sessions:
                return replace(
                    visible,
                    rows=tuple(
                        replace(row, missing_reason="insufficient_warmup")
                        for row in visible.rows
                    ),
                )
            return visible

        def prefix[T](series: Mapping[str, Sequence[T]]) -> dict[str, Sequence[T]]:
            return {aid: vals[:n] for aid, vals in series.items()}

        validation_end = min(spec.val_window.end_ns, panel.timestamps_ns[n - 1])
        earlier = replace(
            panel,
            timestamps_ns=panel.timestamps_ns[:n],
            as_of_ns=panel.timestamps_ns[n - 1],
            features=tuple(
                replace(
                    f,
                    values_by_asset=prefix(f.values_by_asset),
                    first_available_ts_by_asset=(
                        prefix(f.first_available_ts_by_asset)
                        if f.first_available_ts_by_asset is not None
                        else None
                    ),
                )
                for f in panel.features
            ),
            close_prices=prefix(panel.close_prices)
            if panel.close_prices is not None
            else None,
            explicit_labels_by_asset=(
                {
                    aid: (*vals[: n - lag], *([None] * lag))
                    for aid, vals in panel.explicit_labels_by_asset.items()
                }
                if panel.explicit_labels_by_asset is not None
                else None
            ),
        )
        replay = replace(
            spec,
            val_window=TimeWindow(
                start_ns=spec.val_window.start_ns,
                end_ns=validation_end,
                bar_count=bisect_right(panel.timestamps_ns, validation_end) - start,
            ),
            checkpoint_dir=None,
            resume_from_checkpoint=None,
            stop_after_epoch=None,
        )
        try:
            historical = train_and_emit_deep_learning_factor(earlier, replay)
        except _NoMatureValidationSamples:
            return visible
        assert historical.pit_factor is not None
        # The prefix model is frozen at the last observable bar. Query its
        # actual vintage, without replaying this or any later model again.
        return historical.pit_factor.snapshot(visible.decision_ts)


def train_and_emit_deep_learning_factor(
    panel: DeepLearningPanelInput,
    spec: DeepLearningTrainingSpec,
) -> DeepLearningTrainingResult:
    """Run deterministic small-model training, safetensors checkpointing, CPU spot-check, and candidate factor emission."""
    require_instance(panel, DeepLearningPanelInput, MatrixDeepLearningError)
    require_instance(spec, DeepLearningTrainingSpec, MatrixDeepLearningError)

    canonical_arch, short_alias = normalize_neural_architecture(spec.architecture_id)
    actual_backend = resolve_dl_backend(spec.requested_backend)
    tensor_dtype = "F32" if spec.compute_dtype == "float32" else "F64"

    if spec.val_window.end_ns > panel.as_of_ns:
        raise LabelLeakageError(
            f"val_window.end_ns={spec.val_window.end_ns} exceeds panel.as_of_ns={panel.as_of_ns}"
        )

    seq_len = 1 if canonical_arch == "mlp_tabular_v1" else spec.sequence_length
    warmup_bars = seq_len - 1
    hidden_dims = (
        spec.hidden_dims
        if spec.hidden_dims is not None
        else tuple(spec.hidden_dim for _ in range(spec.num_layers))
    )

    # Identify train & validation bar indices strictly respecting purge + embargo!
    lat = spec.label_spec.entry_latency_bars
    hor = spec.label_spec.horizon_bars
    embargo_ns = spec.label_spec.embargo_bars * spec.label_spec.bar_duration_ns

    raw_train_feature_bars = [
        idx
        for idx, ts in enumerate(panel.timestamps_ns)
        if spec.train_window.start_ns <= ts <= spec.train_window.end_ns
    ]
    if not raw_train_feature_bars:
        raise MatrixDeepLearningError("No panel bars fall inside train_window")

    # Fit preprocessing strictly on training bars BEFORE extracting any validation sequences!
    fitted_stats = _fit_train_only_preprocessing(
        panel, raw_train_feature_bars, spec.preprocessing
    )
    feat_grid, has_valid_grid = _transform_panel_features(panel, fitted_stats)
    labels_by_asset = _compute_forward_labels(panel, spec.label_spec)

    # Build causal (sequence, target) samples for train and validation with cross-window label maturation check!
    train_samples: list[tuple[int, int, list[list[float]], float]] = []
    val_samples: list[tuple[int, int, list[list[float]], float]] = []

    for t_idx, ts in enumerate(panel.timestamps_ns):
        if t_idx < warmup_bars:
            continue
        mat_idx = t_idx + lat + hor
        if mat_idx >= panel.num_bars:
            continue
        mat_ts = panel.timestamps_ns[mat_idx]

        in_train = (
            spec.train_window.start_ns <= ts <= spec.train_window.end_ns
            and mat_ts <= spec.train_window.end_ns
            and mat_ts + embargo_ns <= spec.val_window.start_ns
        )
        in_val = (
            spec.val_window.start_ns <= ts <= spec.val_window.end_ns
            and mat_ts <= spec.val_window.end_ns
        )
        if not in_train and not in_val:
            continue

        for a_idx, aid in enumerate(panel.asset_ids):
            lbl = labels_by_asset[aid][t_idx]
            if lbl is None:
                continue
            if not all(
                has_valid_grid[tau][a_idx]
                for tau in range(t_idx - seq_len + 1, t_idx + 1)
            ):
                continue
            seq_slice = [
                feat_grid[tau][a_idx] for tau in range(t_idx - seq_len + 1, t_idx + 1)
            ]
            item = (t_idx, a_idx, seq_slice, float(lbl))
            if in_train:
                train_samples.append(item)
            elif in_val:
                val_samples.append(item)

    if len(train_samples) < 2:
        raise MatrixDeepLearningError(
            "Insufficient non-leaking training samples after warmup and label purge"
        )
    if not val_samples:
        raise _NoMatureValidationSamples(
            "Insufficient validation samples within validation window"
        )

    t0_ns = time.perf_counter_ns()

    try:
        net = _DeclarativeSmallNet(
            architecture_id=canonical_arch,
            input_dim=panel.num_features,
            hidden_dims=hidden_dims,
            sequence_length=seq_len,
            kernel_size=spec.kernel_size,
            seed=spec.seed,
            tensor_dtype=tensor_dtype,
        )

        opt_m: dict[str, list[float]] = {
            k: [0.0] * len(v) for k, v in net.params.items()
        }
        opt_v: dict[str, list[float]] = {
            k: [0.0] * len(v) for k, v in net.params.items()
        }
        opt_step = 0
        start_epoch = 1
        best_epoch = 1
        wait_epochs = 0
        best_val_loss = float("inf")
        best_params = net.clone_params()
        history: list[EpochMetricsRecord] = []

        sample_digest = ""
        if spec.checkpoint_dir is not None or spec.resume_from_checkpoint is not None:
            # A checkpoint includes validation-guided early stopping and
            # optimizer state. Reusing a later vintage backdates both.
            fingerprint = sha256(
                encode(
                    {
                        "as_of_ns": panel.as_of_ns,
                        "train": spec.train_window.to_dict(),
                        "validation": spec.val_window.to_dict(),
                        "labels": spec.label_spec.to_dict(),
                        "assets": list(panel.asset_ids),
                        "features": [ref.to_dict() for ref in panel.feature_refs],
                        "datasets": [ref.to_dict() for ref in panel.dataset_refs],
                        "seed": spec.seed,
                        "sequence_length": seq_len,
                    }
                )
            )
            # Hash the actual effective samples (including the target) in
            # network input order, without making a copy of the training set.
            for samples in (train_samples, val_samples):
                fingerprint.update(struct.pack(">Q", len(samples)))
                for t, a, sequence, target in samples:
                    fingerprint.update(
                        struct.pack(">QQd", panel.timestamps_ns[t], a, target)
                    )
                    for row in sequence:
                        fingerprint.update(struct.pack(f">{len(row)}d", *row))
            sample_digest = fingerprint.hexdigest()

        if spec.resume_from_checkpoint is not None:
            ckpt_tensors, ckpt_meta, _ = load_safetensors_file(
                spec.resume_from_checkpoint
            )
            if ckpt_meta.get("architecture_id") != canonical_arch:
                raise MatrixDeepLearningError(
                    "Checkpoint architecture_id does not match spec.architecture_id"
                )
            if ckpt_meta.get("sample_digest") != sample_digest:
                raise MatrixDeepLearningError(
                    "Checkpoint windows or samples differ from this training run"
                )
            net.load_params(
                {name: ckpt_tensors[f"model_{name}"].values for name in net.params}
            )
            best_params = {
                name: [float(x) for x in ckpt_tensors[f"best_{name}"].values]
                for name in net.params
            }
            opt_m = {
                name: [float(x) for x in ckpt_tensors[f"optm_{name}"].values]
                for name in net.params
            }
            opt_v = {
                name: [float(x) for x in ckpt_tensors[f"optv_{name}"].values]
                for name in net.params
            }
            counters = [int(x) for x in ckpt_tensors["state_counters"].values]
            opt_step = counters[0]
            completed_prev = counters[1]
            best_epoch = counters[2]
            wait_epochs = counters[3]
            best_val_loss = float(ckpt_tensors["state_best_val_loss"].values[0])
            tr_hist = ckpt_tensors["history_train_loss"].values
            va_hist = ckpt_tensors["history_val_loss"].values
            ib_hist = ckpt_tensors["history_is_best"].values
            history = [
                EpochMetricsRecord(
                    epoch=i + 1,
                    train_loss=_float_to_exact_decimal(float(tr_hist[i])),
                    val_loss=_float_to_exact_decimal(float(va_hist[i])),
                    is_best=bool(int(ib_hist[i])),
                )
                for i in range(len(tr_hist))
            ]
            start_epoch = completed_prev + 1

        lr_f = float(spec.learning_rate)
        wd_f = float(spec.weight_decay)
        delta_f = float(spec.huber_delta)
        max_gn_f = float(spec.max_grad_norm)
        beta1 = 0.9
        beta2 = 0.999
        eps = 1e-8

        val_seqs = [s[2] for s in val_samples]
        val_targets = [s[3] for s in val_samples]

        latest_ckpt_path: Path | None = spec.resume_from_checkpoint
        preempted = False
        early_stopped = False
        completed_epochs = start_epoch - 1

        for epoch in range(start_epoch, spec.epochs + 1):
            # Epoch-pure deterministic shuffle so checkpoint resume at epoch k has identical batch order!
            perm = sorted(
                range(len(train_samples)),
                key=lambda idx: sha256(
                    f"dl-batch:{spec.seed}:{epoch}:{idx}".encode("ascii")
                ).digest(),
            )

            for b_start in range(0, len(perm), spec.batch_size):
                b_indices = perm[b_start : b_start + spec.batch_size]
                b_seqs = [train_samples[i][2] for i in b_indices]
                b_tgts = [train_samples[i][3] for i in b_indices]
                _, grads = net.forward_and_grad_batch(
                    b_seqs,
                    b_tgts,
                    actual_backend=actual_backend,
                    huber_delta=delta_f,
                )

                # Deterministic global L2 gradient norm clipping:
                sq_norm = sum(g * g for g_vec in grads.values() for g in g_vec)
                g_norm = math.sqrt(sq_norm)
                clip_coef = (max_gn_f / g_norm) if g_norm > max_gn_f else 1.0

                opt_step += 1
                bc1 = 1.0 - (beta1**opt_step)
                bc2 = 1.0 - (beta2**opt_step)

                for name in sorted(net.params):
                    p_vec = net.params[name]
                    g_vec = grads[name]
                    m_vec = opt_m[name]
                    v_vec = opt_v[name]
                    apply_wd = not name.endswith("_bias")
                    for j in range(len(p_vec)):
                        gj = g_vec[j] * clip_coef
                        mj = beta1 * m_vec[j] + (1.0 - beta1) * gj
                        vj = beta2 * v_vec[j] + (1.0 - beta2) * (gj * gj)
                        m_vec[j] = mj
                        v_vec[j] = vj
                        m_hat = mj / bc1
                        v_hat = vj / bc2
                        upd = m_hat / (math.sqrt(v_hat) + eps)
                        if apply_wd and wd_f > 0.0:
                            p_vec[j] = p_vec[j] * (1.0 - lr_f * wd_f) - lr_f * upd
                        else:
                            p_vec[j] = p_vec[j] - lr_f * upd
                    net.params[name] = _round_tensor_dtype(p_vec, tensor_dtype)

            # Evaluate exact epoch train & validation Huber loss on frozen post-epoch weights:
            all_tr_preds = net.forward_batch_accelerated(
                [s[2] for s in train_samples], actual_backend=actual_backend
            )
            tr_loss_f = sum(
                _huber_loss_and_grad(p, s[3], delta_f)[0]
                for p, s in zip(all_tr_preds, train_samples, strict=True)
            ) / float(len(train_samples))

            all_va_preds = net.forward_batch_accelerated(
                val_seqs, actual_backend=actual_backend
            )
            va_loss_f = sum(
                _huber_loss_and_grad(p, y_t, delta_f)[0]
                for p, y_t in zip(all_va_preds, val_targets, strict=True)
            ) / float(len(val_targets))

            tr_dec = _float_to_exact_decimal(tr_loss_f)
            va_dec = _float_to_exact_decimal(va_loss_f)
            va_canonical_f = float(va_dec)

            is_best = va_canonical_f < best_val_loss - 1e-12
            if is_best or completed_epochs == 0:
                best_val_loss = va_canonical_f
                best_epoch = epoch
                wait_epochs = 0
                best_params = net.clone_params()
                is_best = True
            else:
                wait_epochs += 1

            history.append(
                EpochMetricsRecord(
                    epoch=epoch,
                    train_loss=tr_dec,
                    val_loss=va_dec,
                    is_best=is_best,
                )
            )
            completed_epochs = epoch

            if spec.checkpoint_dir is not None and (
                epoch % spec.checkpoint_every_epochs == 0
                or epoch == spec.stop_after_epoch
                or epoch == spec.epochs
                or wait_epochs >= spec.early_stopping_patience
            ):
                ckpt_bytes = _serialize_training_checkpoint(
                    net=net,
                    best_params=best_params,
                    opt_m=opt_m,
                    opt_v=opt_v,
                    opt_step=opt_step,
                    completed_epoch=completed_epochs,
                    best_epoch=best_epoch,
                    wait_epochs=wait_epochs,
                    best_val_loss=best_val_loss,
                    history=history,
                    seed=spec.seed,
                    sample_digest=sample_digest,
                )
                spec.checkpoint_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                ep_path = spec.checkpoint_dir / f"epoch_{epoch:04d}.safetensors"
                latest_path = spec.checkpoint_dir / "latest_checkpoint.safetensors"
                for target_p in (ep_path, latest_path):
                    check_safe_weights_format_and_path("safetensors", target_p.name)
                    target_p.write_bytes(ckpt_bytes)
                latest_ckpt_path = ep_path

            if spec.stop_after_epoch is not None and epoch >= spec.stop_after_epoch:
                preempted = True
                break

            if wait_epochs >= spec.early_stopping_patience:
                early_stopped = True
                break

        if preempted:
            ckpt_weights = net.export_weights_safetensors(
                {"architecture_id": canonical_arch, "status": "preempted"}
            )
            return DeepLearningTrainingResult(
                architecture_id=canonical_arch,
                architecture_alias=short_alias,
                preempted=True,
                completed_epochs=completed_epochs,
                best_epoch=best_epoch,
                early_stopped=False,
                epoch_history=tuple(history),
                fitted_preprocessing_stats=fitted_stats,
                weights_bytes=ckpt_weights,
                weights_sha256=format_sha256_digest(ckpt_weights),
                latest_checkpoint_path=latest_ckpt_path,
                final_weights_path=None,
                model_artifact=None,
                emitted_factor_envelope=None,
                factor_panel_values=None,
                factor_panel_rows=None,
                pit_factor=None,
                cross_sectional_val_rank_ic=None,
                model_card_markdown=None,
                spotcheck_receipt=None,
                parameter_count=net.parameter_count,
            )

        # Restore best validation epoch weights and freeze safetensors payload!
        net.load_params(best_params)
        weights_bytes = net.export_weights_safetensors(
            {
                "architecture_id": canonical_arch,
                "best_epoch": str(best_epoch),
                "tensor_dtype": tensor_dtype,
            }
        )
        weights_sha256 = format_sha256_digest(weights_bytes)
        verify_safe_weights_bytes(
            weights_bytes,
            weights_format="safetensors",
            expected_sha256=weights_sha256,
        )

        final_weights_path: Path | None = None
        if spec.checkpoint_dir is not None:
            final_weights_path = spec.checkpoint_dir / "final_weights.safetensors"
            final_weights_path.write_bytes(weights_bytes)

        # Frozen inference pass across all eligible (t, asset) cells <= panel.as_of_ns:
        infer_coords: list[tuple[int, int]] = []
        infer_seqs: list[list[list[float]]] = []
        for t_idx in range(warmup_bars, panel.num_bars):
            for a_idx in range(panel.num_assets):
                if all(
                    has_valid_grid[tau][a_idx]
                    for tau in range(t_idx - seq_len + 1, t_idx + 1)
                ):
                    infer_coords.append((t_idx, a_idx))
                    infer_seqs.append(
                        [
                            feat_grid[tau][a_idx]
                            for tau in range(t_idx - seq_len + 1, t_idx + 1)
                        ]
                    )

        raw_preds = net.forward_batch_accelerated(
            infer_seqs, actual_backend=actual_backend
        )

        # Seeded CPU pure-stdlib spot-check directly from deserialized safetensors weights!
        reloaded_tensors, _ = deserialize_safetensors(
            weights_bytes, expected_sha256=weights_sha256
        )
        ref_net = _DeclarativeSmallNet(
            architecture_id=canonical_arch,
            input_dim=panel.num_features,
            hidden_dims=hidden_dims,
            sequence_length=seq_len,
            kernel_size=spec.kernel_size,
            seed=spec.seed,
            tensor_dtype=tensor_dtype,
        )
        ref_net.load_params({k: reloaded_tensors[k].values for k in reloaded_tensors})

        total_infer = len(infer_coords)
        spot_count = max(
            1,
            min(
                total_infer,
                int(math.ceil(total_infer * float(spec.spotcheck_fraction))),
            ),
        )
        rng = random.Random(
            int.from_bytes(
                sha256(
                    f"dl-spotcheck:{spec.spotcheck_seed}:{spec.model_id}".encode(
                        "ascii"
                    )
                ).digest()[:8],
                "little",
            )
        )
        sampled_indices = sorted(rng.sample(range(total_infer), spot_count))
        max_abs_err = _ZERO
        max_rel_err = _ZERO
        with localcontext(RESEARCH_CONTEXT):
            for s_idx in sampled_indices:
                ref_val = _float_to_exact_decimal(
                    ref_net.forward_single_stdlib(infer_seqs[s_idx])
                )
                act_val = _float_to_exact_decimal(raw_preds[s_idx])
                abs_err = abs(act_val - ref_val)
                denom = max(abs(ref_val), Decimal("0.000001"))
                rel_err = abs_err / denom
                if abs_err > max_abs_err:
                    max_abs_err = abs_err
                if rel_err > max_rel_err:
                    max_rel_err = rel_err

        elapsed_ns = max(1, time.perf_counter_ns() - t0_ns)
        peak_mem = max(
            len(weights_bytes) * 4,
            net.parameter_count * 64
            + len(train_samples) * seq_len * panel.num_features * 16,
        )
    finally:
        pass

    abs_tol = spec.spotcheck_abs_tol
    rel_tol = spec.spotcheck_rel_tol
    assert isinstance(abs_tol, Decimal) and isinstance(rel_tol, Decimal)
    spot_passed = (max_abs_err <= abs_tol) and (max_rel_err <= rel_tol)
    if not spot_passed:
        raise DeepLearningSpotcheckError(
            f"Seeded CPU spot-check failed: max_abs_error={max_abs_err} (tol={abs_tol}), "
            f"max_rel_error={max_rel_err} (tol={rel_tol})"
        )

    spot_receipt = DeepLearningSpotcheckReceipt(
        requested_backend=spec.requested_backend,
        actual_backend=actual_backend,
        compute_dtype=spec.compute_dtype,
        spotcheck_seed=spec.spotcheck_seed,
        checked_cells=len(sampled_indices),
        max_abs_error=_quantize_wire(max_abs_err) or _ZERO,
        max_rel_error=_quantize_wire(max_rel_err) or _ZERO,
        abs_tol=abs_tol,
        rel_tol=rel_tol,
        passed=True,
        peak_memory_bytes=int(peak_mem),
        runtime_ns=elapsed_ns,
    )

    # Assemble exact-Decimal candidate factor panel matrix:
    panel_matrix: dict[str, list[Decimal | None]] = {
        aid: [None] * panel.num_bars for aid in panel.asset_ids
    }
    for (t_idx, a_idx), pred_f in zip(infer_coords, raw_preds, strict=True):
        panel_matrix[panel.asset_ids[a_idx]][t_idx] = _float_to_exact_decimal(pred_f)

    frozen_panel: dict[str, tuple[Decimal | None, ...]] = {
        aid: tuple(panel_matrix[aid]) for aid in panel.asset_ids
    }

    # Build snapshot rows ready for DriveResearchSnapshotPublisher & PIT Factor registration:
    panel_rows: list[dict[str, Any]] = []
    pit_obs: list[FactorObservation] = []
    pit_members: list[UniverseMembership] = []
    first_dt = _visible_datetime(panel.timestamps_ns[0])
    freeze_dt = _visible_datetime(panel.as_of_ns)
    for aid in panel.asset_ids:
        pit_members.append(
            UniverseMembership(
                asset_id=aid,
                asset_type="equity",
                effective_ts=first_dt,
                first_available_ts=first_dt,
                is_member=True,
            )
        )
        for t_idx, ts_ns in enumerate(panel.timestamps_ns):
            val = frozen_panel[aid][t_idx]
            dt = _visible_datetime(ts_ns)
            pit_obs.append(
                FactorObservation(
                    asset_id=aid,
                    observation_ts=dt,
                    first_available_ts=freeze_dt,
                    value=val,
                    history_sessions=t_idx + 1,
                )
            )
            if val is not None:
                panel_rows.append(
                    {
                        "factor_id": spec.emitted_factor_id,
                        "instrument_id": aid,
                        "listing_root": aid.split(".", 1)[0],
                        "exchange_ts_ns": ts_ns,
                        "first_available_ts_ns": panel.as_of_ns,
                        "recorded_ts_ns": panel.as_of_ns,
                        "factor_value": val.quantize(
                            Decimal("0.0000000001"), rounding=ROUND_HALF_EVEN
                        ),
                    }
                )

    pit_def = FactorDefinition(
        factor_id=spec.emitted_factor_id.replace("/", "_"),
        version=(
            spec.emitted_factor_version
            if isinstance(spec.emitted_factor_version, str)
            and spec.emitted_factor_version.count(".") == 2
            else f"{spec.emitted_factor_version}.0.0"
        ),
        definition=f"Frozen {short_alias} candidate neural factor",
        parameters={
            "architecture": short_alias,
            "sequence_length": seq_len,
            "seed": spec.seed,
        },
        unit="score",
        asset_scope=("equity",),
        data_version=panel.dataset_refs[0].version_key,
        availability_rule="model_freeze_ns <= decision_ts_ns",
        missing_policy="exclude",
        warmup_sessions=warmup_bars,
        license=(
            spec.license_policy.license_id
            if spec.license_policy
            else "research-derived-v1"
        ),
    )
    pit_factor = _NeuralReplayFactor(pit_def, pit_obs, pit_members, panel, spec)

    # Compute exact-Decimal validation IC / Rank-IC / ICIR / turnover metrics:
    best_rec = next(r for r in history if r.epoch == best_epoch)
    val_ic, val_ric, val_icir, cs_val_ric, turnover_est = _evaluate_validation_metrics(
        panel=panel,
        frozen_panel=frozen_panel,
        labels_by_asset=labels_by_asset,
        val_window=spec.val_window,
        maturity_bars=lat + hor,
    )

    eval_summary = EvaluationSummary(
        train_loss=best_rec.train_loss,
        val_loss=best_rec.val_loss,
        val_ic=val_ic,
        val_rank_ic=val_ric,
        val_icir=val_icir,
        turnover_estimate=turnover_est,
        val_sample_count=len(val_samples),
        holdout_evaluated=False,
    )

    default_license = spec.license_policy or LicensePolicy(
        license_id="research-derived-v1",
        cross_device=True,
        hosted_colab=True,
        display_allowed=True,
        derive_allowed=True,
    )
    upstream_deps = (*panel.feature_refs, *panel.dataset_refs)

    factor_commitment = {
        "emitted_factor_id": spec.emitted_factor_id,
        "emitted_factor_version": str(spec.emitted_factor_version),
        "weights_sha256": weights_sha256,
        "feature_refs": [r.to_dict() for r in panel.feature_refs],
        "timestamps_ns": list(panel.timestamps_ns),
        "first_available_ts_ns": panel.as_of_ns,
        "values": {
            aid: [_wire_str(v) for v in frozen_panel[aid]] for aid in panel.asset_ids
        },
    }
    emitted_factor_ref = ObjectRef(
        kind="factor_panel",
        id=spec.emitted_factor_id,
        version=spec.emitted_factor_version,
        digest=format_sha256_digest(encode(factor_commitment)),
    )
    emitted_factor_env = Envelope(
        ref=emitted_factor_ref,
        source=spec.source_tag,
        created_at_ns=panel.as_of_ns,
        as_of_ns=panel.as_of_ns,
        license=default_license,
        visibility_partition="dev",
        quality_status="verified",
        review_state="candidate",
        dependencies=upstream_deps,
        window_start_ns=panel.timestamps_ns[0],
        window_end_ns=panel.timestamps_ns[-1],
        instruments=panel.asset_ids,
        topics=("deep_learning", "candidate_factor"),
    )

    hparams: dict[str, int | bool | str | Decimal | tuple[int, ...]] = {
        "batch_size": spec.batch_size,
        "dropout": spec.dropout,  # type: ignore[dict-item]
        "epochs": spec.epochs,
        "hidden_dim": hidden_dims[0],
        "hidden_dims": hidden_dims,
        "l2_penalty": spec.weight_decay,  # type: ignore[dict-item]
        "learning_rate": spec.learning_rate,  # type: ignore[dict-item]
        "num_layers": len(hidden_dims),
        "sequence_length": seq_len,
    }
    train_cfg = TrainingConfig(
        seed=spec.seed,
        train_window=spec.train_window,
        val_window=spec.val_window,
        compute_dtype=spec.compute_dtype,
        deterministic_ops=True,
    )
    rel_weights = (
        spec.weights_relpath
        or f"checkpoints/{spec.model_id.replace('/', '_')}_{spec.model_version}.safetensors"
    )
    model_commitment = {
        "model_id": spec.model_id,
        "model_version": str(spec.model_version),
        "architecture_id": canonical_arch,
        "weights_sha256": weights_sha256,
        "emitted_factor_ref": emitted_factor_ref.to_dict(),
        "training_config": train_cfg.to_dict(),
        "evaluation_summary": eval_summary.to_dict(),
    }
    model_ref = ObjectRef(
        kind="model_artifact",
        id=spec.model_id,
        version=spec.model_version,
        digest=format_sha256_digest(encode(model_commitment)),
    )
    model_env = Envelope(
        ref=model_ref,
        source=spec.source_tag,
        created_at_ns=panel.as_of_ns,
        as_of_ns=panel.as_of_ns,
        license=default_license,
        visibility_partition="dev",
        quality_status="verified",
        review_state="candidate",
        dependencies=upstream_deps,
        outputs=(emitted_factor_ref,),
        window_start_ns=spec.train_window.start_ns,
        window_end_ns=spec.val_window.end_ns,
        instruments=panel.asset_ids,
        topics=("deep_learning", canonical_arch),
        storage_relpath=rel_weights,
    )
    artifact = ModelArtifact(
        envelope=model_env,
        feature_refs=panel.feature_refs,
        label_spec=spec.label_spec,
        preprocessing=spec.preprocessing,
        architecture_id=canonical_arch,
        hyperparameters=hparams,
        training_config=train_cfg,
        weights_format="safetensors",
        weights_relpath=rel_weights,
        weights_sha256=weights_sha256,
        evaluation_summary=eval_summary,
        emitted_factor_ref=emitted_factor_ref,
    )
    card_md = _build_model_card_markdown(
        artifact=artifact,
        short_alias=short_alias,
        stats=fitted_stats,
        spotcheck=spot_receipt,
        best_epoch=best_epoch,
        completed_epochs=completed_epochs,
        parameter_count=net.parameter_count,
    )

    return DeepLearningTrainingResult(
        architecture_id=canonical_arch,
        architecture_alias=short_alias,
        preempted=False,
        completed_epochs=completed_epochs,
        best_epoch=best_epoch,
        early_stopped=early_stopped,
        epoch_history=tuple(history),
        fitted_preprocessing_stats=fitted_stats,
        weights_bytes=weights_bytes,
        weights_sha256=weights_sha256,
        latest_checkpoint_path=latest_ckpt_path,
        final_weights_path=final_weights_path,
        model_artifact=artifact,
        emitted_factor_envelope=emitted_factor_env,
        factor_panel_values=MappingProxyType(frozen_panel),
        factor_panel_rows=tuple(panel_rows),
        pit_factor=pit_factor,
        cross_sectional_val_rank_ic=cs_val_ric,
        model_card_markdown=card_md,
        spotcheck_receipt=spot_receipt,
        parameter_count=net.parameter_count,
    )


def _pearson_decimal(xs: Sequence[Decimal], ys: Sequence[Decimal]) -> Decimal | None:
    n = len(xs)
    if n < 2 or n != len(ys):
        return None
    with localcontext(RESEARCH_CONTEXT):
        mx = sum(xs, _ZERO) / Decimal(n)
        my = sum(ys, _ZERO) / Decimal(n)
        cov = sum(((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)), _ZERO)
        vx = sum(((x - mx) * (x - mx) for x in xs), _ZERO)
        vy = sum(((y - my) * (y - my) for y in ys), _ZERO)
        if vx <= _ZERO or vy <= _ZERO:
            return None
        den = (vx * vy).sqrt()
        if den <= _ZERO:
            return None
        return max(_NEG_ONE, min(_ONE, cov / den))


def _evaluate_validation_metrics(
    *,
    panel: DeepLearningPanelInput,
    frozen_panel: Mapping[str, tuple[Decimal | None, ...]],
    labels_by_asset: Mapping[str, tuple[Decimal | None, ...]],
    val_window: TimeWindow,
    maturity_bars: int,
) -> tuple[Decimal, Decimal, Decimal, Decimal | None, Decimal]:
    val_bars = [
        idx
        for idx, ts in enumerate(panel.timestamps_ns)
        if val_window.start_ns <= ts <= val_window.end_ns
        and idx + maturity_bars < panel.num_bars
        and panel.timestamps_ns[idx + maturity_bars] <= val_window.end_ns
    ]
    with localcontext(RESEARCH_CONTEXT):
        # Turnover estimate across validation bars using L1-normalized scores:
        prev_weights: dict[str, Decimal] = {}
        turnovers: list[Decimal] = []
        for t_idx in val_bars:
            raw_scores = {
                aid: frozen_panel[aid][t_idx]
                for aid in panel.asset_ids
                if frozen_panel[aid][t_idx] is not None
            }
            if not raw_scores:
                continue
            if len(raw_scores) == 1:
                only_aid, only_sc = next(iter(raw_scores.items()))
                assert only_sc is not None
                cur_w = {
                    only_aid: (
                        _ONE
                        if only_sc > _ZERO
                        else (_NEG_ONE if only_sc < _ZERO else _ZERO)
                    )
                }
            else:
                mean_sc = sum(
                    (v for v in raw_scores.values() if v is not None), _ZERO
                ) / Decimal(len(raw_scores))
                centered = {
                    aid: (sc - mean_sc)
                    for aid, sc in raw_scores.items()
                    if sc is not None
                }
                l1 = sum((abs(v) for v in centered.values()), _ZERO)
                cur_w = (
                    {aid: v / l1 for aid, v in centered.items()}
                    if l1 > _ZERO
                    else {aid: _ZERO for aid in centered}
                )
            if prev_weights:
                keys = set(prev_weights) | set(cur_w)
                turn = sum(
                    (
                        abs(cur_w.get(k, _ZERO) - prev_weights.get(k, _ZERO))
                        for k in keys
                    ),
                    _ZERO,
                )
                turnovers.append(turn)
            prev_weights = cur_w

        turnover_est = (
            _quantize_wire(sum(turnovers, _ZERO) / Decimal(len(turnovers))) or _ZERO
            if turnovers
            else _ZERO
        )

        if panel.num_assets == 1:
            # HARD RULE: single-asset panels never fabricate cross_sectional_val_rank_ic!
            aid = panel.asset_ids[0]
            xs_ts: list[Decimal] = []
            ys_ts: list[Decimal] = []
            for t_idx in val_bars:
                sc = frozen_panel[aid][t_idx]
                lb = labels_by_asset[aid][t_idx]
                if sc is not None and lb is not None:
                    xs_ts.append(sc)
                    ys_ts.append(lb)
            p_corr = _pearson_decimal(xs_ts, ys_ts) or _ZERO
            r_corr = rank_correlation(xs_ts, ys_ts) or _ZERO
            return (
                _quantize_wire(p_corr) or _ZERO,
                _quantize_wire(r_corr) or _ZERO,
                _ZERO,
                None,
                turnover_est,
            )

        bar_ics: list[Decimal] = []
        bar_rics: list[Decimal] = []
        for t_idx in val_bars:
            xs: list[Decimal] = []
            ys: list[Decimal] = []
            for aid in panel.asset_ids:
                sc = frozen_panel[aid][t_idx]
                lb = labels_by_asset[aid][t_idx]
                if sc is not None and lb is not None:
                    xs.append(sc)
                    ys.append(lb)
            if len(xs) >= 2:
                ic_v = _pearson_decimal(xs, ys)
                ric_v = rank_correlation(xs, ys)
                if ic_v is not None:
                    bar_ics.append(ic_v)
                if ric_v is not None:
                    bar_rics.append(ric_v)

        mean_ic = sum(bar_ics, _ZERO) / Decimal(len(bar_ics)) if bar_ics else _ZERO
        mean_ric = sum(bar_rics, _ZERO) / Decimal(len(bar_rics)) if bar_rics else _ZERO
        if len(bar_ics) >= 2:
            var_ic = sum((v - mean_ic) * (v - mean_ic) for v in bar_ics) / Decimal(
                len(bar_ics) - 1
            )
            std_ic = var_ic.sqrt() if var_ic > _ZERO else _ZERO
            icir = (mean_ic / std_ic) if std_ic > _ZERO else _ZERO
        else:
            icir = _ZERO

        q_ic = _quantize_wire(max(_NEG_ONE, min(_ONE, mean_ic))) or _ZERO
        q_ric = _quantize_wire(max(_NEG_ONE, min(_ONE, mean_ric))) or _ZERO
        q_icir = _quantize_wire(icir) or _ZERO
        return (q_ic, q_ric, q_icir, q_ric, turnover_est)
