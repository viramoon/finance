"""Sharded block-tiled 2D factor correlation matrix computation, incremental append, and redundancy screening."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from hashlib import sha256
import importlib
import math
from pathlib import Path
import random
import time
import tracemalloc
from types import MappingProxyType
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    REVIEW_STATES,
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
    PrecisionViolationError,
    format_exact_decimal,
    parse_exact_decimal,
)
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int, decode, encode
from .factor_corr_matrix import (
    CORR_FREQUENCIES,
    CORR_METHODS,
    CORR_TARGETS,
    FACTOR_REF_KINDS,
    MISSING_PAIR_RULES,
    BlockSlicePlan,
    CorrelationMatrixError,
    CorrelationTileDescriptor,
    FactorCorrelationMatrix,
    IncrementalAppendError,
    encode_correlation_tile_payload,
    validate_incremental_factor_append,
)
from .matrix_operators import Operators, MaskPreparation, combine
from .research_stats import rank_correlation


CORRELATION_REDUNDANCY_SCHEMA = "factor-redundancy-screening.v1"

CORR_REQUESTED_BACKENDS: tuple[str, ...] = (
    "auto",
    "decimal_exact",
    "stdlib_float64",
    "numpy",
    "torch_cpu",
    "torch_cuda",
)
CORR_ACTUAL_BACKENDS: tuple[str, ...] = (
    "decimal_exact",
    "stdlib_float64",
    "numpy",
    "torch_cpu",
    "torch_cuda",
)
INSUFFICIENT_PAIRS_POLICIES: tuple[str, ...] = (
    "retain_with_warning",
    "prune_unverified",
)

_ZERO = Decimal("0")
_ONE = Decimal("1")
_NEG_ONE = Decimal("-1")
_WIRE_QUANT = Decimal("0.000000000001")  # 12 fractional digits (<= 18 contract limit)


class MatrixCorrelationKernelError(CorrelationMatrixError):
    """Base error for sharded 2D correlation computation, merge, or redundancy screening."""


class CorrelationSpotcheckError(MatrixCorrelationKernelError):
    """Tile cell deviated from seeded CPU exact Decimal reference beyond max_allowed_abs_diff."""


def _quantize_corr(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    if not isinstance(value, Decimal) or not value.is_finite():
        raise PrecisionViolationError(f"Expected finite Decimal, got {value!r}")
    clamped = max(_NEG_ONE, min(_ONE, value))
    with localcontext(RESEARCH_CONTEXT):
        q = clamped.quantize(_WIRE_QUANT, rounding=ROUND_HALF_EVEN)
    if q == _ZERO:
        return _ZERO
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return Decimal(text)


def _wire_str(value: Decimal | None) -> str | None:
    return format_exact_decimal(_quantize_corr(value))


def _quantize_nonneg(value: Decimal) -> Decimal:
    with localcontext(RESEARCH_CONTEXT):
        q = value.quantize(_WIRE_QUANT, rounding=ROUND_HALF_EVEN)
    if q <= _ZERO:
        return _ZERO
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return Decimal(text)


def _float_corr_to_decimal(val: float) -> Decimal | None:
    if not math.isfinite(val):
        return None
    clamped = max(-1.0, min(1.0, val))
    with localcontext(RESEARCH_CONTEXT):
        dec = Decimal(str(clamped))
    return _quantize_corr(dec)


def _try_import_optional(module_name: str) -> Any | None:
    try:
        return importlib.import_module(module_name)
    except ImportError:
        return None


def probe_correlation_backends() -> dict[str, bool]:
    """Probe pure-stdlib exact/float64 and optional numpy/torch CPU/CUDA backends."""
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
        "decimal_exact": True,
        "stdlib_float64": True,
        "numpy": np_mod is not None,
        "torch_cpu": has_torch,
        "torch_cuda": has_cuda,
    }


def resolve_correlation_backend(requested_backend: str = "auto") -> str:
    if requested_backend not in CORR_REQUESTED_BACKENDS:
        raise MatrixCorrelationKernelError(
            f"requested_backend must be one of {CORR_REQUESTED_BACKENDS}, got {requested_backend!r}"
        )
    avail = probe_correlation_backends()
    if requested_backend == "auto":
        if avail["torch_cuda"]:
            return "torch_cuda"
        if avail["torch_cpu"]:
            return "torch_cpu"
        if avail["numpy"]:
            return "numpy"
        return "stdlib_float64"
    if not avail.get(requested_backend, False):
        raise MatrixCorrelationKernelError(
            f"Requested correlation backend {requested_backend!r} is unavailable"
        )
    return requested_backend


# ---------------------------------------------------------------------------
# Input Factor Panel Alignment (factor_value vs factor_return)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FactorPanelSeriesInput:
    """One ordered factor ObjectRef and its (T x N) exact-Decimal panel observations."""

    factor_ref: ObjectRef
    values_by_asset: Mapping[str, Sequence[Decimal | str | int | None]]

    def __post_init__(self) -> None:
        require_instance(
            self.factor_ref,
            ObjectRef,
            MatrixCorrelationKernelError,
            "factor_ref must be an ObjectRef",
        )
        if self.factor_ref.kind not in FACTOR_REF_KINDS:
            raise MatrixCorrelationKernelError(
                f"factor_ref kind must be in {FACTOR_REF_KINDS}, got {self.factor_ref.kind!r}"
            )
        if not isinstance(self.values_by_asset, Mapping) or not self.values_by_asset:
            raise MatrixCorrelationKernelError(
                "values_by_asset must be a non-empty mapping"
            )
        cleaned: dict[str, tuple[Decimal | None, ...]] = {}
        for aid in sorted(self.values_by_asset):
            seq = self.values_by_asset[aid]
            row: list[Decimal | None] = []
            for v in seq:
                if v is None:
                    row.append(None)
                else:
                    row.append(
                        parse_exact_decimal(
                            v,
                            field_name=f"{self.factor_ref.id}.{aid}",
                            allow_negative=True,
                            allow_zero=True,
                        )
                    )
            cleaned[aid] = tuple(row)
        object.__setattr__(self, "values_by_asset", MappingProxyType(cleaned))


@dataclass(frozen=True)
class MatrixCorrelationConfig:
    """Configuration for sharded block-tiled 2D factor correlation matrix computation."""

    matrix_id: str
    matrix_version: int | str
    universe_ref: ObjectRef
    dataset_snapshot_refs: tuple[ObjectRef, ...]
    window_start_ns: int
    window_end_ns: int
    frequency: str = "1d"
    target: str = "factor_value"
    method: str = "spearman"
    missing_pair_rule: str = "pairwise_complete"
    min_valid_pairs: int = 10
    block_size: int = 32
    num_shards: int = 1
    requested_backend: str = "auto"
    max_allowed_abs_diff: Decimal | str = Decimal("0.00001")
    spotcheck_seed: int = 20261225
    spotcheck_fraction: Decimal | str = Decimal("0.25")
    min_spotcheck_cells_per_tile: int = 4
    as_of_ns: int | None = None
    created_at_ns: int | None = None
    license_policy: LicensePolicy | None = None
    review_state: str = "candidate"
    source_tag: str = "matrix_corr_worker"

    def __post_init__(self) -> None:
        check_object_id(self.matrix_id, field_name="matrix_id")
        check_pinned_version(self.matrix_version)
        require_instance(self.universe_ref, ObjectRef, MatrixCorrelationKernelError)
        ds_refs = tuple(self.dataset_snapshot_refs)
        if not ds_refs:
            raise MatrixCorrelationKernelError(
                "dataset_snapshot_refs must be non-empty"
            )
        for ref in ds_refs:
            require_instance(ref, ObjectRef, MatrixCorrelationKernelError)
            if ref.kind not in DATASET_KINDS:
                raise MatrixCorrelationKernelError(
                    f"dataset_snapshot_refs requires dataset kind, got {ref.kind!r}"
                )
        object.__setattr__(self, "dataset_snapshot_refs", ds_refs)

        unix_nanos(self.window_start_ns)
        unix_nanos(self.window_end_ns)
        if self.window_start_ns >= self.window_end_ns:
            raise MatrixCorrelationKernelError(
                "window_start_ns must strictly precede window_end_ns"
            )
        if self.frequency not in CORR_FREQUENCIES:
            raise MatrixCorrelationKernelError(
                f"frequency must be in {CORR_FREQUENCIES}"
            )
        if self.target not in CORR_TARGETS:
            raise MatrixCorrelationKernelError(f"target must be in {CORR_TARGETS}")
        if self.method not in CORR_METHODS:
            raise MatrixCorrelationKernelError(f"method must be in {CORR_METHODS}")
        if self.missing_pair_rule not in MISSING_PAIR_RULES:
            raise MatrixCorrelationKernelError(
                f"missing_pair_rule must be in {MISSING_PAIR_RULES}"
            )
        check_int(self.min_valid_pairs, low=2, high=1_000_000_000)
        check_int(self.block_size, low=1, high=4_096)
        check_int(self.num_shards, low=1, high=32)
        if self.requested_backend not in CORR_REQUESTED_BACKENDS:
            raise MatrixCorrelationKernelError(
                f"requested_backend must be in {CORR_REQUESTED_BACKENDS}"
            )
        tol = parse_exact_decimal(
            self.max_allowed_abs_diff,
            field_name="max_allowed_abs_diff",
            allow_negative=False,
            allow_zero=True,
        )
        frac = parse_exact_decimal(
            self.spotcheck_fraction,
            field_name="spotcheck_fraction",
            allow_negative=False,
            allow_zero=False,
        )
        if frac > _ONE:
            raise MatrixCorrelationKernelError("spotcheck_fraction must be in (0, 1]")
        check_int(self.spotcheck_seed, low=0, high=2**31 - 1)
        check_int(self.min_spotcheck_cells_per_tile, low=1, high=1_000_000)
        object.__setattr__(self, "max_allowed_abs_diff", tol)
        object.__setattr__(self, "spotcheck_fraction", frac)

        if self.as_of_ns is not None:
            unix_nanos(self.as_of_ns)
            if self.window_end_ns > self.as_of_ns:
                raise MatrixCorrelationKernelError(
                    "window_end_ns cannot exceed as_of_ns"
                )
        if self.created_at_ns is not None:
            unix_nanos(self.created_at_ns)
        if self.license_policy is not None:
            require_instance(
                self.license_policy, LicensePolicy, MatrixCorrelationKernelError
            )
        if self.review_state not in REVIEW_STATES:
            raise MatrixCorrelationKernelError(
                f"review_state must be in {REVIEW_STATES}"
            )
        check_object_id(self.source_tag, field_name="source_tag")


@dataclass(frozen=True)
class _AlignedFactorVectors:
    """Internal aligned 1D sample vectors (F x S) plus bar-group ranges for cross_section_intersection."""

    factor_refs: tuple[ObjectRef, ...]
    vectors: tuple[tuple[Decimal | None, ...], ...]
    observations: tuple[str, ...]
    bar_slices: tuple[tuple[int, int], ...]  # (start_idx, end_idx) per bar in window


def _align_factor_vectors(
    factor_inputs: Sequence[FactorPanelSeriesInput],
    *,
    timestamps_ns: Sequence[int],
    window_start_ns: int,
    window_end_ns: int,
    target: str,
    missing_pair_rule: str,
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]] | None = None,
) -> _AlignedFactorVectors:
    inputs = tuple(factor_inputs)
    if not inputs:
        raise MatrixCorrelationKernelError("factor_inputs must be non-empty")
    ts_tuple = tuple(timestamps_ns)
    if not ts_tuple:
        raise MatrixCorrelationKernelError("timestamps_ns must be non-empty")
    prev_ts = -1
    for ts in ts_tuple:
        unix_nanos(ts)
        if ts <= prev_ts:
            raise MatrixCorrelationKernelError(
                "timestamps_ns must be strictly increasing"
            )
        prev_ts = ts

    seen_slots: set[tuple[str, str, str]] = set()
    asset_ids: tuple[str, ...] | None = None
    t_len = len(ts_tuple)
    for item in inputs:
        require_instance(item, FactorPanelSeriesInput, MatrixCorrelationKernelError)
        if item.factor_ref.identity_slot in seen_slots:
            raise MatrixCorrelationKernelError(
                f"Duplicate factor {item.factor_ref.canonical_uri} in correlation inputs"
            )
        seen_slots.add(item.factor_ref.identity_slot)
        keys = tuple(sorted(item.values_by_asset.keys()))
        if asset_ids is None:
            asset_ids = keys
        elif keys != asset_ids:
            raise MatrixCorrelationKernelError(
                "All factor panels must share identical asset keys"
            )
        for aid in keys:
            if len(item.values_by_asset[aid]) != t_len:
                raise MatrixCorrelationKernelError(
                    f"Factor {item.factor_ref.id} asset {aid} length != T={t_len}"
                )
    assert asset_ids is not None

    # Commit raw ordered observations, including the clock and dependent prices.
    # Hash one column at a time so appending does not duplicate the full matrix.
    def column_digest(column):
        return format_sha256_digest(
            encode([None if v is None else str(v) for v in column])
        )

    observations = (
        format_sha256_digest(encode([list(ts_tuple), list(asset_ids)])),
        *(
            format_sha256_digest(
                encode([column_digest(inp.values_by_asset[a]) for a in asset_ids])
            )
            for inp in inputs
        ),
    )
    in_window_bars = [
        idx for idx, ts in enumerate(ts_tuple) if window_start_ns <= ts <= window_end_ns
    ]
    if not in_window_bars:
        raise MatrixCorrelationKernelError(
            "No panel timestamps fall inside [window_start_ns, window_end_ns]"
        )

    if target == "factor_value":
        n_assets = len(asset_ids)
        raw_vecs: list[list[Decimal | None]] = [[] for _ in inputs]
        bar_slices: list[tuple[int, int]] = []
        cursor = 0
        for t_idx in in_window_bars:
            bar_slices.append((cursor, cursor + n_assets))
            cursor += n_assets
            for f_idx, inp in enumerate(inputs):
                for aid in asset_ids:
                    v = inp.values_by_asset[aid][t_idx]
                    assert v is None or isinstance(v, Decimal)
                    raw_vecs[f_idx].append(v)
    else:  # target == "factor_return"
        if close_prices is None:
            raise MatrixCorrelationKernelError(
                "target='factor_return' requires exact close_prices panel"
            )
        if set(close_prices.keys()) != set(asset_ids):
            raise MatrixCorrelationKernelError(
                "close_prices asset keys must match factor panel asset keys"
            )
        observations = (
            format_sha256_digest(
                encode([column_digest(close_prices[a]) for a in asset_ids])
            ),
            *observations,
        )
        parsed_closes: dict[str, tuple[Decimal | None, ...]] = {}
        for aid in asset_ids:
            c_seq = close_prices[aid]
            if len(c_seq) != t_len:
                raise MatrixCorrelationKernelError(
                    f"close_prices[{aid}] length != T={t_len}"
                )
            parsed_closes[aid] = tuple(
                None
                if x is None
                else parse_exact_decimal(
                    x,
                    field_name=f"close_prices[{aid}]",
                    allow_negative=False,
                    allow_zero=False,
                )
                for x in c_seq
            )

        raw_vecs = [[] for _ in inputs]
        bar_slices = []
        cursor = 0
        with localcontext(RESEARCH_CONTEXT):
            for t_idx in in_window_bars:
                if t_idx + 1 >= t_len or ts_tuple[t_idx + 1] > window_end_ns:
                    continue
                fwd_ret: dict[str, Decimal] = {}
                for aid in asset_ids:
                    c0 = parsed_closes[aid][t_idx]
                    c1 = parsed_closes[aid][t_idx + 1]
                    if c0 is not None and c1 is not None and c0 > _ZERO:
                        fwd_ret[aid] = (c1 - c0) / c0
                bar_slices.append((cursor, cursor + 1))
                cursor += 1
                for f_idx, inp in enumerate(inputs):
                    paired = [
                        (aid, inp.values_by_asset[aid][t_idx])
                        for aid in asset_ids
                        if aid in fwd_ret
                        and inp.values_by_asset[aid][t_idx] is not None
                    ]
                    if not paired:
                        raw_vecs[f_idx].append(None)
                    elif len(asset_ids) == 1:
                        sc = paired[0][1]
                        assert isinstance(sc, Decimal)
                        d = _ONE if sc > _ZERO else (_NEG_ONE if sc < _ZERO else _ZERO)
                        raw_vecs[f_idx].append(d * fwd_ret[paired[0][0]])
                    elif len(paired) < 2:
                        raw_vecs[f_idx].append(None)
                    else:
                        scores = [sc for _, sc in paired if isinstance(sc, Decimal)]
                        m_sc = sum(scores, _ZERO) / Decimal(len(scores))
                        centered = [sc - m_sc for sc in scores]
                        l1 = sum((abs(c) for c in centered), _ZERO)
                        if l1 <= _ZERO:
                            raw_vecs[f_idx].append(None)
                        else:
                            port_ret = sum(
                                (
                                    (c / l1) * fwd_ret[aid]
                                    for (aid, _), c in zip(
                                        paired, centered, strict=True
                                    )
                                ),
                                _ZERO,
                            )
                            raw_vecs[f_idx].append(port_ret)

    if missing_pair_rule == "listwise_complete":
        s_len = len(raw_vecs[0]) if raw_vecs else 0
        keep_indices = [
            s for s in range(s_len) if all(vec[s] is not None for vec in raw_vecs)
        ]
        filtered = tuple(tuple(vec[s] for s in keep_indices) for vec in raw_vecs)
        return _AlignedFactorVectors(
            observations=observations,
            factor_refs=tuple(inp.factor_ref for inp in inputs),
            vectors=filtered,
            bar_slices=(),
        )

    return _AlignedFactorVectors(
        observations=observations,
        factor_refs=tuple(inp.factor_ref for inp in inputs),
        vectors=tuple(tuple(v) for v in raw_vecs),
        bar_slices=tuple(bar_slices),
    )


# ---------------------------------------------------------------------------
# Exact CPU Decimal Reference & Vectorized Matrix-Multiply Tile Kernels
# ---------------------------------------------------------------------------


def _extract_pair_observations(
    vec_a: tuple[Decimal | None, ...],
    vec_b: tuple[Decimal | None, ...],
    *,
    missing_pair_rule: str,
    bar_slices: tuple[tuple[int, int], ...],
) -> tuple[list[Decimal], list[Decimal]]:
    xs: list[Decimal] = []
    ys: list[Decimal] = []
    if missing_pair_rule == "cross_section_intersection" and bar_slices:
        for s0, s1 in bar_slices:
            if s1 - s0 <= 1:
                va, vb = vec_a[s0], vec_b[s0]
                if va is not None and vb is not None:
                    xs.append(va)
                    ys.append(vb)
            else:
                bx: list[Decimal] = []
                by: list[Decimal] = []
                for idx in range(s0, s1):
                    va, vb = vec_a[idx], vec_b[idx]
                    if va is not None and vb is not None:
                        bx.append(va)
                        by.append(vb)
                if len(bx) >= 2:
                    xs.extend(bx)
                    ys.extend(by)
        return (xs, ys)

    for va, vb in zip(vec_a, vec_b, strict=True):
        if va is not None and vb is not None:
            xs.append(va)
            ys.append(vb)
    return (xs, ys)


def _corr_pair_decimal_reference(
    vec_a: tuple[Decimal | None, ...],
    vec_b: tuple[Decimal | None, ...],
    *,
    same_factor: bool,
    method: str,
    missing_pair_rule: str,
    min_valid_pairs: int,
    bar_slices: tuple[tuple[int, int], ...],
) -> tuple[Decimal | None, int]:
    """Exact 34-digit CPU Decimal correlation reference for one (row, col) factor pair."""
    xs, ys = _extract_pair_observations(
        vec_a,
        vec_b,
        missing_pair_rule=missing_pair_rule,
        bar_slices=bar_slices,
    )
    cnt = len(xs)
    if cnt < min_valid_pairs:
        return (None, cnt)
    if same_factor:
        return (_ONE, cnt)

    if method == "spearman":
        rk = rank_correlation(xs, ys)
        return (_quantize_corr(rk), cnt)

    # Exact 34-digit Decimal Pearson correlation:
    ctx = RESEARCH_CONTEXT
    d_n = Decimal(cnt)
    mx = _ZERO
    my = _ZERO
    for xv, yv in zip(xs, ys, strict=True):
        mx = ctx.add(mx, xv)
        my = ctx.add(my, yv)
    mx = ctx.divide(mx, d_n)
    my = ctx.divide(my, d_n)
    cov = _ZERO
    vx = _ZERO
    vy = _ZERO
    for xv, yv in zip(xs, ys, strict=True):
        dx = ctx.subtract(xv, mx)
        dy = ctx.subtract(yv, my)
        cov = ctx.add(cov, ctx.multiply(dx, dy))
        vx = ctx.add(vx, ctx.multiply(dx, dx))
        vy = ctx.add(vy, ctx.multiply(dy, dy))
    if vx <= _ZERO or vy <= _ZERO:
        return (None, cnt)
    den = ctx.sqrt(ctx.multiply(vx, vy))
    if den <= _ZERO:
        return (None, cnt)
    corr = max(_NEG_ONE, min(_ONE, ctx.divide(cov, den)))
    return (_quantize_corr(corr), cnt)


def _average_ranks_float(values: Sequence[float]) -> list[float]:
    n = len(values)
    order = sorted(range(n), key=values.__getitem__)
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i + 1
        vi = values[order[i]]
        while j < n and values[order[j]] == vi:
            j += 1
        avg_rk = 0.5 * ((i + 1) + j)
        for k in range(i, j):
            ranks[order[k]] = avg_rk
        i = j
    return ranks


def _pearson_float64(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    n = len(xs)
    if n < 2:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    cov = 0.0
    vx = 0.0
    vy = 0.0
    for xv, yv in zip(xs, ys, strict=True):
        dx = xv - mx
        dy = yv - my
        cov += dx * dy
        vx += dx * dx
        vy += dy * dy
    if vx <= 0.0 or vy <= 0.0:
        return None
    den = math.sqrt(vx * vy)
    if den <= 0.0:
        return None
    return max(-1.0, min(1.0, cov / den))


def _compute_tile_stdlib_float64(
    row_vecs: Sequence[tuple[Decimal | None, ...]],
    col_vecs: Sequence[tuple[Decimal | None, ...]],
    *,
    is_diagonal_block: bool,
    method: str,
    missing_pair_rule: str,
    min_valid_pairs: int,
    bar_slices: tuple[tuple[int, int], ...],
) -> tuple[list[list[Decimal | None]], list[list[int]]]:
    rows = len(row_vecs)
    cols = len(col_vecs)
    vals: list[list[Decimal | None]] = [[None] * cols for _ in range(rows)]
    counts: list[list[int]] = [[0] * cols for _ in range(rows)]

    for r in range(rows):
        c_start = r if is_diagonal_block else 0
        for c in range(c_start, cols):
            same = is_diagonal_block and (r == c)
            xs_d, ys_d = _extract_pair_observations(
                row_vecs[r],
                col_vecs[c],
                missing_pair_rule=missing_pair_rule,
                bar_slices=bar_slices,
            )
            cnt = len(xs_d)
            counts[r][c] = cnt
            if is_diagonal_block and r != c:
                counts[c][r] = cnt
            if cnt < min_valid_pairs:
                continue
            if same:
                vals[r][c] = _ONE
                continue
            xf = [float(v) for v in xs_d]
            yf = [float(v) for v in ys_d]
            if method == "spearman":
                xf = _average_ranks_float(xf)
                yf = _average_ranks_float(yf)
            c_val = _pearson_float64(xf, yf)
            dec = None if c_val is None else _float_corr_to_decimal(c_val)
            vals[r][c] = dec
            if is_diagonal_block and r != c:
                vals[c][r] = dec
    return (vals, counts)


def _prepare_masked_matrix(
    vecs: Sequence[tuple[Decimal | None, ...]],
) -> tuple[list[list[float]], list[list[float]], list[int]]:
    """Build mean-shifted data matrix X0 (missing=0), mask matrix M (valid=1), and row valid counts."""
    x0_rows: list[list[float]] = []
    m_rows: list[list[float]] = []
    valid_counts: list[int] = []
    for vec in vecs:
        fin_vals = [float(v) for v in vec if v is not None]
        cnt = len(fin_vals)
        valid_counts.append(cnt)
        row_mean = (sum(fin_vals) / cnt) if cnt > 0 else 0.0
        x0_rows.append([0.0 if v is None else (float(v) - row_mean) for v in vec])
        m_rows.append([0.0 if v is None else 1.0 for v in vec])
    return (x0_rows, m_rows, valid_counts)


def _prepare_normalized_rank_rows(
    vecs: Sequence[tuple[Decimal | None, ...]],
) -> tuple[list[list[float]], list[bool]]:
    """Pre-rank complete or masked rows and L2-normalize for single-GEMM Spearman correlation."""
    norm_rows: list[list[float]] = []
    non_degenerate: list[bool] = []
    for vec in vecs:
        s_len = len(vec)
        valid_pos = [idx for idx, v in enumerate(vec) if v is not None]
        if len(valid_pos) < 2:
            norm_rows.append([0.0] * s_len)
            non_degenerate.append(False)
            continue
        rks = _average_ranks_float([float(vec[idx]) for idx in valid_pos])  # type: ignore[arg-type]
        m_rk = sum(rks) / len(rks)
        centered = [r - m_rk for r in rks]
        sq = sum(c * c for c in centered)
        if sq <= 0.0:
            norm_rows.append([0.0] * s_len)
            non_degenerate.append(False)
            continue
        inv_norm = 1.0 / math.sqrt(sq)
        full = [0.0] * s_len
        for pos, c in zip(valid_pos, centered, strict=True):
            full[pos] = c * inv_norm
        norm_rows.append(full)
        non_degenerate.append(True)
    return (norm_rows, non_degenerate)


def _compute_tile_gemm(
    row_vecs: Sequence[tuple[Decimal | None, ...]],
    col_vecs: Sequence[tuple[Decimal | None, ...]],
    *,
    actual_backend: str,
    is_diagonal_block: bool,
    method: str,
    missing_pair_rule: str,
    min_valid_pairs: int,
    bar_slices: tuple[tuple[int, int], ...],
    operators: Operators | None = None,
    reuse: MaskPreparation | None = None,
) -> tuple[list[list[Decimal | None]], list[list[int]], int]:
    """Compute a (B_r x B_c) correlation tile via vectorized numpy / torch (CPU or CUDA) GEMM."""
    rows = len(row_vecs)
    cols = len(col_vecs)
    s_len = len(row_vecs[0]) if rows else 0

    log = operators if operators is not None else Operators()
    # When cross_section_intersection has multi-asset per-bar>=2 pair filtering, delegate per-bar filtered masks.
    if (
        missing_pair_rule == "cross_section_intersection"
        and bar_slices
        and any(s1 - s0 > 1 for s0, s1 in bar_slices)
    ):
        log.fallbacks.add("cross_section_intersection")
        log.record("stdlib_float64", method)
        with log.stage("corr_intersection"):
            vals, cnts = _compute_tile_stdlib_float64(
                row_vecs,
                col_vecs,
                is_diagonal_block=is_diagonal_block,
                method=method,
                missing_pair_rule=missing_pair_rule,
                min_valid_pairs=min_valid_pairs,
                bar_slices=bar_slices,
            )
        return (vals, cnts, (rows + cols) * s_len * 8)

    with log.stage("decimal_and_masks"):
        x0_l, mx_l, vx_cnt = (
            _prepare_masked_matrix(row_vecs)
            if reuse is None
            else reuse.get(row_vecs, _prepare_masked_matrix, log)
        )
        y0_l, my_l, vy_cnt = (
            (x0_l, mx_l, vx_cnt)
            if is_diagonal_block
            else _prepare_masked_matrix(col_vecs)
        )
    log.record("host", "prepare_masks")

    device_bytes = 0
    if actual_backend == "numpy":
        np_mod = _try_import_optional("numpy")
        if np_mod is None:
            raise MatrixCorrelationKernelError("numpy backend unavailable")
        with log.stage("array_prepare"):
            x0 = np_mod.asarray(x0_l, dtype=np_mod.float64)
            mx = np_mod.asarray(mx_l, dtype=np_mod.float64)
            y0 = x0 if is_diagonal_block else np_mod.asarray(y0_l, dtype=np_mod.float64)
            my = mx if is_diagonal_block else np_mod.asarray(my_l, dtype=np_mod.float64)

        with log.stage("pair_counts"):
            n_mat = mx @ my.T
        pair_counts_2d: list[list[int]] = [
            [int(round(v)) for v in row] for row in n_mat.tolist()
        ]
        device_bytes = int(x0.nbytes + mx.nbytes + y0.nbytes + my.nbytes + n_mat.nbytes)

        if method == "pearson":
            with log.stage("pearson_gemm"):
                sx = x0 @ my.T
                sy = mx @ y0.T
                sxx = (x0 * x0) @ my.T
                syy = mx @ (y0 * y0).T
                sxy = x0 @ y0.T
                safe_n = np_mod.where(n_mat > 0.0, n_mat, 1.0)
                cov = sxy - (sx * sy) / safe_n
                var_x = sxx - (sx * sx) / safe_n
                var_y = syy - (sy * sy) / safe_n
                valid = (n_mat >= min_valid_pairs) & (var_x > 1e-30) & (var_y > 1e-30)
                denom = np_mod.sqrt(np_mod.where(valid, var_x * var_y, 1.0))
                corr_2d = np_mod.where(
                    valid, np_mod.clip(cov / denom, -1.0, 1.0), np_mod.nan
                )
            raw_corr_list: list[list[float]] = corr_2d.tolist()
        else:  # spearman
            rx_l, ok_x = _prepare_normalized_rank_rows(row_vecs)
            ry_l, ok_y = (
                (rx_l, ok_x)
                if is_diagonal_block
                else _prepare_normalized_rank_rows(col_vecs)
            )
            rx = np_mod.asarray(rx_l, dtype=np_mod.float64)
            ry = rx if is_diagonal_block else np_mod.asarray(ry_l, dtype=np_mod.float64)
            dense_corr = np_mod.clip(rx @ ry.T, -1.0, 1.0).tolist()
            raw_corr_list = [[float("nan")] * cols for _ in range(rows)]
            for r in range(rows):
                c_start = r if is_diagonal_block else 0
                for c in range(c_start, cols):
                    cnt = pair_counts_2d[r][c]
                    if cnt < min_valid_pairs:
                        continue
                    if is_diagonal_block and r == c:
                        raw_corr_list[r][c] = 1.0
                    elif cnt == vx_cnt[r] and cnt == vy_cnt[c]:
                        if ok_x[r] and ok_y[c]:
                            val = dense_corr[r][c]
                            raw_corr_list[r][c] = val
                            if is_diagonal_block:
                                raw_corr_list[c][r] = val
                    else:
                        # Pairwise missingness differs: rank on the exact joint valid mask
                        log.record("stdlib_float64", "pairwise_rank")
                        log.fallbacks.add("different_spearman_masks")
                        xs_d, ys_d = _extract_pair_observations(
                            row_vecs[r],
                            col_vecs[c],
                            missing_pair_rule=missing_pair_rule,
                            bar_slices=(),
                        )
                        c_val = _pearson_float64(
                            _average_ranks_float([float(v) for v in xs_d]),
                            _average_ranks_float([float(v) for v in ys_d]),
                        )
                        if c_val is not None:
                            raw_corr_list[r][c] = c_val
                            if is_diagonal_block:
                                raw_corr_list[c][r] = c_val
    elif actual_backend in ("torch_cpu", "torch_cuda"):
        torch_mod = _try_import_optional("torch")
        if torch_mod is None:
            raise MatrixCorrelationKernelError("torch backend unavailable")
        device = torch_mod.device("cuda" if actual_backend == "torch_cuda" else "cpu")
        if actual_backend == "torch_cuda":
            torch_mod.cuda.reset_peak_memory_stats(device)
        cuda = torch_mod.cuda if actual_backend == "torch_cuda" else None
        with log.stage("tensor_prepare"):
            hosts = [
                torch_mod.tensor(v, dtype=torch_mod.float64, device="cpu")
                for v in (
                    (x0_l, mx_l) if is_diagonal_block else (x0_l, mx_l, y0_l, my_l)
                )
            ]
        if cuda is not None:
            with log.stage("host_to_device", cuda=cuda):
                hosts = [a.to(device) for a in hosts]
        x0_t, mx_t = hosts[:2]
        y0_t, my_t = hosts[:2] if is_diagonal_block else hosts[2:]
        with log.stage("pair_counts", cuda=cuda):
            n_t = torch_mod.matmul(mx_t, my_t.T)
        if n_t.device.type != device.type:
            raise MatrixCorrelationKernelError("unexpected GEMM device")
        with log.stage(
            "device_to_host" if cuda is not None else "count_result", cuda=cuda
        ):
            n_host = n_t.detach().cpu()
        pair_counts_2d = [[int(round(v)) for v in row] for row in n_host.tolist()]
        if method == "pearson":
            with log.stage("pearson_gemm", cuda=cuda):
                sx_t = torch_mod.matmul(x0_t, my_t.T)
                sy_t = torch_mod.matmul(mx_t, y0_t.T)
                sxx_t = torch_mod.matmul(x0_t * x0_t, my_t.T)
                syy_t = torch_mod.matmul(mx_t, (y0_t * y0_t).T)
                sxy_t = torch_mod.matmul(x0_t, y0_t.T)
                safe_n_t = torch_mod.where(n_t > 0.0, n_t, torch_mod.ones_like(n_t))
                cov_t = sxy_t - (sx_t * sy_t) / safe_n_t
                vx_t = sxx_t - (sx_t * sx_t) / safe_n_t
                vy_t = syy_t - (sy_t * sy_t) / safe_n_t
                valid_t = (n_t >= min_valid_pairs) & (vx_t > 1e-30) & (vy_t > 1e-30)
                den_t = torch_mod.sqrt(
                    torch_mod.where(valid_t, vx_t * vy_t, torch_mod.ones_like(n_t))
                )
                nan_t = torch_mod.full_like(n_t, float("nan"))
                corr_t = torch_mod.where(
                    valid_t, torch_mod.clamp(cov_t / den_t, -1.0, 1.0), nan_t
                )
            with log.stage(
                "device_to_host" if cuda is not None else "corr_result", cuda=cuda
            ):
                host_corr = corr_t.detach().cpu()
            raw_corr_list = host_corr.tolist()
        else:
            rx_l, ok_x = _prepare_normalized_rank_rows(row_vecs)
            ry_l, ok_y = (
                (rx_l, ok_x)
                if is_diagonal_block
                else _prepare_normalized_rank_rows(col_vecs)
            )
            rx_t = torch_mod.tensor(rx_l, dtype=torch_mod.float64, device=device)
            ry_t = (
                rx_t
                if is_diagonal_block
                else torch_mod.tensor(ry_l, dtype=torch_mod.float64, device=device)
            )
            dense_corr = (
                torch_mod.clamp(torch_mod.matmul(rx_t, ry_t.T), -1.0, 1.0)
                .detach()
                .cpu()
                .tolist()
            )
            raw_corr_list = [[float("nan")] * cols for _ in range(rows)]
            for r in range(rows):
                c_start = r if is_diagonal_block else 0
                for c in range(c_start, cols):
                    cnt = pair_counts_2d[r][c]
                    if cnt < min_valid_pairs:
                        continue
                    if is_diagonal_block and r == c:
                        raw_corr_list[r][c] = 1.0
                    elif cnt == vx_cnt[r] and cnt == vy_cnt[c]:
                        if ok_x[r] and ok_y[c]:
                            val = dense_corr[r][c]
                            raw_corr_list[r][c] = val
                            if is_diagonal_block:
                                raw_corr_list[c][r] = val
                    else:
                        log.record("stdlib_float64", "pairwise_rank")
                        log.fallbacks.add("different_spearman_masks")
                        xs_d, ys_d = _extract_pair_observations(
                            row_vecs[r],
                            col_vecs[c],
                            missing_pair_rule=missing_pair_rule,
                            bar_slices=(),
                        )
                        c_val = _pearson_float64(
                            _average_ranks_float([float(v) for v in xs_d]),
                            _average_ranks_float([float(v) for v in ys_d]),
                        )
                        if c_val is not None:
                            raw_corr_list[r][c] = c_val
                            if is_diagonal_block:
                                raw_corr_list[c][r] = c_val
        if actual_backend == "torch_cuda":
            device_bytes = int(torch_mod.cuda.max_memory_allocated(device))
        else:
            device_bytes = int(
                (x0_t.numel() + mx_t.numel() + y0_t.numel() + my_t.numel()) * 8
            )
    else:
        raise MatrixCorrelationKernelError(
            f"Unsupported GEMM backend {actual_backend!r}"
        )

    log.record(actual_backend, method + "_gemm")
    if method == "spearman":
        log.record("host", "rank_prepare")
    with log.stage("corr_accept"):
        vals_out: list[list[Decimal | None]] = [[None] * cols for _ in range(rows)]
        for r in range(rows):
            c_start = r if is_diagonal_block else 0
            for c in range(c_start, cols):
                cnt = pair_counts_2d[r][c]
                if is_diagonal_block and r != c:
                    pair_counts_2d[c][r] = cnt
                if cnt < min_valid_pairs:
                    vals_out[r][c] = None
                elif is_diagonal_block and r == c:
                    vals_out[r][c] = _ONE
                else:
                    dec = _float_corr_to_decimal(raw_corr_list[r][c])
                    vals_out[r][c] = dec
                    if is_diagonal_block:
                        vals_out[c][r] = dec
    return (vals_out, pair_counts_2d, device_bytes)


def _spotcheck_tile_against_decimal(
    *,
    tile_coords: tuple[int, int],
    row_vecs: Sequence[tuple[Decimal | None, ...]],
    col_vecs: Sequence[tuple[Decimal | None, ...]],
    tile_values: Sequence[Sequence[Decimal | None]],
    tile_counts: Sequence[Sequence[int]],
    is_diagonal_block: bool,
    method: str,
    missing_pair_rule: str,
    min_valid_pairs: int,
    bar_slices: tuple[tuple[int, int], ...],
    seed: int,
    spotcheck_fraction: Decimal,
    min_cells: int,
    max_allowed_abs_diff: Decimal,
) -> tuple[Decimal, int]:
    """Verify a deterministic sample of tile cells against exact 34-digit CPU Decimal correlation."""
    rows = len(row_vecs)
    cols = len(col_vecs)
    candidate_cells = [
        (r, c) for r in range(rows) for c in range(r if is_diagonal_block else 0, cols)
    ]
    if not candidate_cells:
        return (_ZERO, 0)

    seed_bytes = sha256(
        f"{seed}:tile:{tile_coords[0]}:{tile_coords[1]}".encode("utf-8")
    ).digest()
    rng = random.Random(int.from_bytes(seed_bytes[:8], "big"))
    target_n = max(
        min_cells,
        int(math.ceil(len(candidate_cells) * float(spotcheck_fraction))),
    )
    sampled = (
        candidate_cells
        if target_n >= len(candidate_cells)
        else rng.sample(candidate_cells, target_n)
    )

    max_diff = _ZERO
    ctx = RESEARCH_CONTEXT
    for r, c in sampled:
        ref_val, ref_cnt = _corr_pair_decimal_reference(
            row_vecs[r],
            col_vecs[c],
            same_factor=(is_diagonal_block and r == c),
            method=method,
            missing_pair_rule=missing_pair_rule,
            min_valid_pairs=min_valid_pairs,
            bar_slices=bar_slices,
        )
        got_cnt = tile_counts[r][c]
        if got_cnt != ref_cnt:
            raise CorrelationSpotcheckError(
                f"Tile {tile_coords} cell ({r},{c}) pair_count mismatch: got {got_cnt}, expected {ref_cnt}"
            )
        got_val = tile_values[r][c]
        if got_val is None and ref_val is None:
            continue
        if (got_val is None) != (ref_val is None):
            raise CorrelationSpotcheckError(
                f"Tile {tile_coords} cell ({r},{c}) null/finite mismatch: got {got_val!r}, expected {ref_val!r}"
            )
        assert got_val is not None and ref_val is not None
        diff = abs(ctx.subtract(got_val, ref_val))
        if diff > max_diff:
            max_diff = diff
        if diff > max_allowed_abs_diff:
            raise CorrelationSpotcheckError(
                f"Tile {tile_coords} cell ({r},{c}) abs_diff={diff} exceeds tolerance={max_allowed_abs_diff}"
            )
    return (_quantize_nonneg(max_diff), len(sampled))


# ---------------------------------------------------------------------------
# Tile Store, Shard Plans, Receipts, and Bundle Data Structures
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CorrelationBackendReceipt:
    """Telemetry and spot-check evidence for correlation shard/matrix execution."""

    requested_backend: str
    actual_backend: str
    peak_memory_bytes: int
    runtime_ns: int
    runtime_ms: Decimal
    spotcheck_seed: int
    spotcheck_cells: int
    max_abs_diff: Decimal
    max_allowed_abs_diff: Decimal
    spotcheck_passed: bool
    operator_routes: tuple[tuple[str, str], ...] = ()
    fallback_reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_backend": self.requested_backend,
            "actual_backend": self.actual_backend,
            "peak_memory_bytes": self.peak_memory_bytes,
            "runtime_ns": self.runtime_ns,
            "runtime_ms": format_exact_decimal(_quantize_nonneg(self.runtime_ms)),
            "spotcheck_seed": self.spotcheck_seed,
            "spotcheck_cells": self.spotcheck_cells,
            "max_abs_diff": format_exact_decimal(_quantize_nonneg(self.max_abs_diff)),
            "max_allowed_abs_diff": format_exact_decimal(
                _quantize_nonneg(self.max_allowed_abs_diff)
            ),
            "spotcheck_passed": self.spotcheck_passed,
            "operator_routes": [list(route) for route in self.operator_routes],
            "fallback_reasons": list(self.fallback_reasons),
        }


@dataclass(frozen=True)
class ComputedTileArtifact:
    """One verified upper-triangular tile descriptor and canonical payload bytes."""

    descriptor: CorrelationTileDescriptor
    payload_bytes: bytes
    spotcheck_cells: int


@dataclass(frozen=True)
class CorrelationShardPlan:
    """Deterministic upper-triangular tile assignment for one worker shard."""

    shard_index: int
    total_shards: int
    tile_coords: tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class CorrelationShardResult:
    """Verified tile artifacts produced by one correlation shard."""

    shard_index: int
    tiles: tuple[ComputedTileArtifact, ...]
    backend_receipt: CorrelationBackendReceipt


class CorrelationTileStore:
    """SHA-256-verifying upper-triangular tile store with partial-read tracking & directory persistence."""

    def __init__(
        self,
        tiles_by_coords: Mapping[tuple[int, int], bytes] | None = None,
        *,
        backing_dir: Path | None = None,
        expected_digests: Mapping[tuple[int, int], str] | None = None,
    ) -> None:
        self._memory_tiles: dict[tuple[int, int], bytes] = dict(tiles_by_coords or {})
        self._backing_dir = backing_dir
        self._expected_digests: dict[tuple[int, int], str] = dict(
            expected_digests or {}
        )
        self._read_log: list[tuple[int, int]] = []

    @property
    def read_history(self) -> tuple[tuple[int, int], ...]:
        return tuple(self._read_log)

    def reset_read_history(self) -> None:
        self._read_log.clear()

    def available_coords(self) -> tuple[tuple[int, int], ...]:
        coords = set(self._memory_tiles.keys()) | set(self._expected_digests.keys())
        return tuple(sorted(coords))

    def read_tile(
        self, coords: tuple[int, int], *, expected_sha256: str | None = None
    ) -> bytes:
        """Read a single upper-triangular tile by coordinate and verify its SHA-256 digest."""
        if coords in self._memory_tiles:
            raw = self._memory_tiles[coords]
        elif self._backing_dir is not None:
            tile_path = self._backing_dir / f"tile_{coords[0]:04d}_{coords[1]:04d}.json"
            if not tile_path.is_file():
                raise MatrixCorrelationKernelError(
                    f"Missing tile file {tile_path.name} for coords {coords}"
                )
            raw = tile_path.read_bytes()
        else:
            raise KeyError(f"Tile {coords} not present in CorrelationTileStore")

        target_sha = expected_sha256 or self._expected_digests.get(coords)
        if target_sha is not None:
            actual_sha = format_sha256_digest(raw)
            if actual_sha != target_sha:
                raise MatrixCorrelationKernelError(
                    f"Tile {coords} SHA-256 mismatch: expected {target_sha}, got {actual_sha}"
                )
        self._read_log.append(coords)
        return raw

    def read_tiles(
        self, descriptors: Iterable[CorrelationTileDescriptor]
    ) -> dict[tuple[int, int], bytes]:
        return {
            desc.coords: self.read_tile(desc.coords, expected_sha256=desc.sha256)
            for desc in descriptors
        }

    def write_to_directory(
        self, directory: Path, matrix: FactorCorrelationMatrix
    ) -> Path:
        """Persist canonical factor-corr-matrix.v1 manifest + upper-triangular tile blobs."""
        directory.mkdir(parents=True, exist_ok=True)
        for coords, desc in sorted(matrix.tiles.items()):
            payload = self.read_tile(coords, expected_sha256=desc.sha256)
            tile_file = directory / f"tile_{coords[0]:04d}_{coords[1]:04d}.json"
            tile_file.write_bytes(payload)
        manifest_path = directory / "factor-corr-matrix.v1.json"
        manifest_path.write_bytes(matrix.encode_canonical())
        return manifest_path

    @classmethod
    def from_directory(
        cls, directory: Path
    ) -> tuple[FactorCorrelationMatrix, "CorrelationTileStore"]:
        """Open a lazy directory-backed CorrelationTileStore without eagerly reading tile blobs."""
        manifest_path = directory / "factor-corr-matrix.v1.json"
        if not manifest_path.is_file():
            raise MatrixCorrelationKernelError(f"Missing manifest {manifest_path}")
        matrix = FactorCorrelationMatrix.decode_canonical(manifest_path.read_bytes())
        store = cls(
            backing_dir=directory,
            expected_digests={c: d.sha256 for c, d in matrix.tiles.items()},
        )
        return (matrix, store)


@dataclass(frozen=True)
class ComputedCorrelationMatrixBundle:
    """Verified factor-corr-matrix.v1 manifest, tile store, reuse audit, and backend receipts."""

    matrix: FactorCorrelationMatrix
    tile_store: CorrelationTileStore
    reused_tile_coords: tuple[tuple[int, int], ...]
    computed_tile_coords: tuple[tuple[int, int], ...]
    shard_receipts: tuple[CorrelationBackendReceipt, ...]
    aggregate_receipt: CorrelationBackendReceipt
    observation_digests: tuple[str, ...] = ()

    @property
    def matrix_ref(self) -> ObjectRef:
        return self.matrix.envelope.ref


# ---------------------------------------------------------------------------
# Sharded Planning, Execution, Deterministic Merge, and Incremental Append
# ---------------------------------------------------------------------------


def plan_correlation_shards(
    num_factors: int,
    *,
    block_size: int,
    num_shards: int = 1,
    reusable_tile_coords: Iterable[tuple[int, int]] = (),
) -> tuple[CorrelationShardPlan, ...]:
    """Plan balanced deterministic shards over upper-triangular (row_block <= col_block) tiles."""
    check_int(num_factors, low=1, high=1_000_000)
    check_int(block_size, low=1, high=4_096)
    check_int(num_shards, low=1, high=32)

    reused = set(reusable_tile_coords)
    num_blocks = (num_factors + block_size - 1) // block_size
    pending: list[tuple[int, tuple[int, int]]] = []
    for i in range(num_blocks):
        r_len = min(block_size, num_factors - i * block_size)
        for j in range(i, num_blocks):
            if (i, j) in reused:
                continue
            c_len = min(block_size, num_factors - j * block_size)
            pending.append((r_len * c_len, (i, j)))

    if not pending:
        return ()

    eff_shards = min(num_shards, len(pending))
    shard_loads = [0] * eff_shards
    shard_coords: list[list[tuple[int, int]]] = [[] for _ in range(eff_shards)]
    # Greedy LPT balancing with deterministic coordinate tie-breaking:
    for weight, coords in sorted(pending, key=lambda item: (-item[0], item[1])):
        best_s = min(range(eff_shards), key=lambda s: (shard_loads[s], s))
        shard_coords[best_s].append(coords)
        shard_loads[best_s] += weight

    return tuple(
        CorrelationShardPlan(
            shard_index=s_idx,
            total_shards=eff_shards,
            tile_coords=tuple(sorted(shard_coords[s_idx])),
        )
        for s_idx in range(eff_shards)
        if shard_coords[s_idx]
    )


def _execute_aligned_correlation_shard(
    shard_plan: CorrelationShardPlan,
    aligned: _AlignedFactorVectors,
    config: MatrixCorrelationConfig,
) -> CorrelationShardResult:
    actual_backend = resolve_correlation_backend(config.requested_backend)
    num_factors = len(aligned.factor_refs)
    bs = config.block_size
    tol_dec = config.max_allowed_abs_diff
    frac_dec = config.spotcheck_fraction
    assert isinstance(tol_dec, Decimal) and isinstance(frac_dec, Decimal)

    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    else:
        tracemalloc.reset_peak()
    t0_ns = time.perf_counter_ns()

    artifacts: list[ComputedTileArtifact] = []
    max_diff = _ZERO
    total_spot_cells = 0
    max_device_bytes = 0
    operators = Operators()

    try:
        for r_blk, c_blk in shard_plan.tile_coords:
            r0 = r_blk * bs
            r1 = min(num_factors, r0 + bs)
            c0 = c_blk * bs
            c1 = min(num_factors, c0 + bs)
            row_vecs = aligned.vectors[r0:r1]
            col_vecs = aligned.vectors[c0:c1]
            is_diag = r_blk == c_blk

            if actual_backend == "decimal_exact":
                operators.record(actual_backend, config.method)
                rows_n, cols_n = len(row_vecs), len(col_vecs)
                vals: list[list[Decimal | None]] = [
                    [None] * cols_n for _ in range(rows_n)
                ]
                cnts: list[list[int]] = [[0] * cols_n for _ in range(rows_n)]
                for r in range(rows_n):
                    for c in range(r if is_diag else 0, cols_n):
                        v_dec, cnt = _corr_pair_decimal_reference(
                            row_vecs[r],
                            col_vecs[c],
                            same_factor=(is_diag and r == c),
                            method=config.method,
                            missing_pair_rule=config.missing_pair_rule,
                            min_valid_pairs=config.min_valid_pairs,
                            bar_slices=aligned.bar_slices,
                        )
                        vals[r][c] = v_dec
                        cnts[r][c] = cnt
                        if is_diag and r != c:
                            vals[c][r] = v_dec
                            cnts[c][r] = cnt
                tile_diff = _ZERO
                spot_cnt = sum(
                    1 for r in range(rows_n) for c in range(r if is_diag else 0, cols_n)
                )
            elif actual_backend == "stdlib_float64":
                operators.record(actual_backend, config.method)
                vals, cnts = _compute_tile_stdlib_float64(
                    row_vecs,
                    col_vecs,
                    is_diagonal_block=is_diag,
                    method=config.method,
                    missing_pair_rule=config.missing_pair_rule,
                    min_valid_pairs=config.min_valid_pairs,
                    bar_slices=aligned.bar_slices,
                )
                tile_diff, spot_cnt = _spotcheck_tile_against_decimal(
                    tile_coords=(r_blk, c_blk),
                    row_vecs=row_vecs,
                    col_vecs=col_vecs,
                    tile_values=vals,
                    tile_counts=cnts,
                    is_diagonal_block=is_diag,
                    method=config.method,
                    missing_pair_rule=config.missing_pair_rule,
                    min_valid_pairs=config.min_valid_pairs,
                    bar_slices=aligned.bar_slices,
                    seed=config.spotcheck_seed,
                    spotcheck_fraction=frac_dec,
                    min_cells=config.min_spotcheck_cells_per_tile,
                    max_allowed_abs_diff=tol_dec,
                )
            else:
                vals, cnts, dev_b = _compute_tile_gemm(
                    row_vecs,
                    col_vecs,
                    actual_backend=actual_backend,
                    operators=operators,
                    is_diagonal_block=is_diag,
                    method=config.method,
                    missing_pair_rule=config.missing_pair_rule,
                    min_valid_pairs=config.min_valid_pairs,
                    bar_slices=aligned.bar_slices,
                )
                if dev_b > max_device_bytes:
                    max_device_bytes = dev_b
                tile_diff, spot_cnt = _spotcheck_tile_against_decimal(
                    tile_coords=(r_blk, c_blk),
                    row_vecs=row_vecs,
                    col_vecs=col_vecs,
                    tile_values=vals,
                    tile_counts=cnts,
                    is_diagonal_block=is_diag,
                    method=config.method,
                    missing_pair_rule=config.missing_pair_rule,
                    min_valid_pairs=config.min_valid_pairs,
                    bar_slices=aligned.bar_slices,
                    seed=config.spotcheck_seed,
                    spotcheck_fraction=frac_dec,
                    min_cells=config.min_spotcheck_cells_per_tile,
                    max_allowed_abs_diff=tol_dec,
                )

            payload_bytes, tile_sha, min_pairs = encode_correlation_tile_payload(
                vals,
                cnts,
                is_diagonal_block=is_diag,
                min_valid_pairs=config.min_valid_pairs,
            )
            desc = CorrelationTileDescriptor(
                row_block=r_blk,
                col_block=c_blk,
                sha256=tile_sha,
                shape=(len(row_vecs), len(col_vecs)),
                min_pairs=min_pairs,
                max_abs_diff=tile_diff,
            )
            artifacts.append(
                ComputedTileArtifact(
                    descriptor=desc,
                    payload_bytes=payload_bytes,
                    spotcheck_cells=spot_cnt,
                )
            )
            if tile_diff > max_diff:
                max_diff = tile_diff
            total_spot_cells += spot_cnt

        elapsed_ns = max(1, time.perf_counter_ns() - t0_ns)
        _, py_peak = tracemalloc.get_traced_memory()
    finally:
        if not was_tracing:
            tracemalloc.stop()

    with localcontext(RESEARCH_CONTEXT):
        runtime_ms = Decimal(elapsed_ns) / Decimal("1000000")
    receipt = CorrelationBackendReceipt(
        requested_backend=config.requested_backend,
        actual_backend=operators.backend(actual_backend),
        peak_memory_bytes=max(int(py_peak), max_device_bytes),
        runtime_ns=elapsed_ns,
        runtime_ms=_quantize_nonneg(runtime_ms),
        spotcheck_seed=config.spotcheck_seed,
        spotcheck_cells=total_spot_cells,
        max_abs_diff=max_diff,
        max_allowed_abs_diff=tol_dec,
        spotcheck_passed=(max_diff <= tol_dec),
        **operators.fields(),
    )
    return CorrelationShardResult(
        shard_index=shard_plan.shard_index,
        tiles=tuple(artifacts),
        backend_receipt=receipt,
    )


def execute_correlation_shard(
    shard_plan: CorrelationShardPlan,
    factor_inputs: Sequence[FactorPanelSeriesInput],
    *,
    timestamps_ns: Sequence[int],
    config: MatrixCorrelationConfig,
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]] | None = None,
) -> CorrelationShardResult:
    """Execute one independent upper-triangular tile shard deterministically."""
    require_instance(shard_plan, CorrelationShardPlan, MatrixCorrelationKernelError)
    require_instance(config, MatrixCorrelationConfig, MatrixCorrelationKernelError)
    aligned = _align_factor_vectors(
        factor_inputs,
        timestamps_ns=timestamps_ns,
        window_start_ns=config.window_start_ns,
        window_end_ns=config.window_end_ns,
        target=config.target,
        missing_pair_rule=config.missing_pair_rule,
        close_prices=close_prices,
    )
    return _execute_aligned_correlation_shard(shard_plan, aligned, config)


def _matrix_digest(
    config: MatrixCorrelationConfig,
    factor_refs: tuple[ObjectRef, ...],
    observations: tuple[str, ...],
    desc_by_coords: Mapping[tuple[int, int], CorrelationTileDescriptor],
) -> str:
    matrix_commitment = {
        "observations": list(observations),
        "matrix_id": config.matrix_id,
        "matrix_version": str(config.matrix_version),
        "factor_refs": [r.to_dict() for r in factor_refs],
        "universe_ref": config.universe_ref.to_dict(),
        "window_start_ns": config.window_start_ns,
        "window_end_ns": config.window_end_ns,
        "frequency": config.frequency,
        "target": config.target,
        "method": config.method,
        "missing_pair_rule": config.missing_pair_rule,
        "min_valid_pairs": config.min_valid_pairs,
        "dataset_snapshot_refs": [r.to_dict() for r in config.dataset_snapshot_refs],
        "block_size": config.block_size,
        "tiles": [desc_by_coords[c].to_dict() for c in sorted(desc_by_coords)],
    }
    return format_sha256_digest(encode(matrix_commitment))


def _verify_and_merge_tiles(
    *,
    aligned: _AlignedFactorVectors,
    config: MatrixCorrelationConfig,
    shard_results: Sequence[CorrelationShardResult],
    reused_tiles: Mapping[
        tuple[int, int], tuple[CorrelationTileDescriptor, bytes]
    ] = MappingProxyType({}),
) -> ComputedCorrelationMatrixBundle:
    num_factors = len(aligned.factor_refs)
    bs = config.block_size
    num_blocks = (num_factors + bs - 1) // bs
    tol_dec = config.max_allowed_abs_diff
    assert isinstance(tol_dec, Decimal)

    desc_by_coords: dict[tuple[int, int], CorrelationTileDescriptor] = {}
    bytes_by_coords: dict[tuple[int, int], bytes] = {}
    reused_coords: list[tuple[int, int]] = []
    computed_coords: list[tuple[int, int]] = []

    for coords, (r_desc, r_bytes) in sorted(reused_tiles.items()):
        if format_sha256_digest(r_bytes) != r_desc.sha256:
            raise MatrixCorrelationKernelError(
                f"Reused tile {coords} SHA-256 verification failed"
            )
        desc_by_coords[coords] = r_desc
        bytes_by_coords[coords] = r_bytes
        reused_coords.append(coords)

    receipts: list[CorrelationBackendReceipt] = []
    seen_shards: set[int] = set()
    for res in sorted(shard_results, key=lambda r: r.shard_index):
        require_instance(res, CorrelationShardResult, MatrixCorrelationKernelError)
        if res.shard_index in seen_shards:
            raise MatrixCorrelationKernelError(
                f"Duplicate shard_index {res.shard_index}"
            )
        seen_shards.add(res.shard_index)
        receipts.append(res.backend_receipt)
        for art in res.tiles:
            coords = art.descriptor.coords
            if coords in desc_by_coords:
                raise MatrixCorrelationKernelError(
                    f"Duplicate tile {coords} across reused/shard outputs"
                )
            actual_sha = format_sha256_digest(art.payload_bytes)
            if actual_sha != art.descriptor.sha256:
                raise MatrixCorrelationKernelError(
                    f"Tile {coords} digest mismatch during merge: {actual_sha} != {art.descriptor.sha256}"
                )
            # Merger-side structural verification (bounds [-1,1], diagonal=1/None, symmetry, min_valid_pairs):
            parsed = decode(art.payload_bytes)
            if not isinstance(parsed, dict):
                raise MatrixCorrelationKernelError(f"Malformed JSON tile {coords}")
            re_bytes, re_sha, re_min = encode_correlation_tile_payload(
                parsed["values"],
                parsed["pair_counts"],
                is_diagonal_block=(coords[0] == coords[1]),
                min_valid_pairs=config.min_valid_pairs,
            )
            if (
                re_sha != art.descriptor.sha256
                or re_bytes != art.payload_bytes
                or re_min != art.descriptor.min_pairs
            ):
                raise MatrixCorrelationKernelError(
                    f"Tile {coords} failed canonical structural re-encoding check"
                )
            # Merger-side deterministic seeded CPU Decimal spot-check on newly computed tiles:
            r0, c0 = coords[0] * bs, coords[1] * bs
            r1, c1 = min(num_factors, r0 + bs), min(num_factors, c0 + bs)
            parsed_grid: list[list[Decimal | None]] = [
                [
                    None
                    if cell is None
                    else parse_exact_decimal(
                        cell,
                        field_name="merged_cell",
                        allow_negative=True,
                        allow_zero=True,
                    )
                    for cell in row
                ]
                for row in parsed["values"]
            ]
            _spotcheck_tile_against_decimal(
                tile_coords=coords,
                row_vecs=aligned.vectors[r0:r1],
                col_vecs=aligned.vectors[c0:c1],
                tile_values=parsed_grid,
                tile_counts=parsed["pair_counts"],
                is_diagonal_block=(coords[0] == coords[1]),
                method=config.method,
                missing_pair_rule=config.missing_pair_rule,
                min_valid_pairs=config.min_valid_pairs,
                bar_slices=aligned.bar_slices,
                seed=config.spotcheck_seed ^ 0x5A5A,
                spotcheck_fraction=Decimal("0.25"),
                min_cells=min(2, len(parsed_grid) * len(parsed_grid[0])),
                max_allowed_abs_diff=tol_dec,
            )
            desc_by_coords[coords] = art.descriptor
            bytes_by_coords[coords] = art.payload_bytes
            computed_coords.append(coords)

    expected_coords = {(i, j) for i in range(num_blocks) for j in range(i, num_blocks)}
    if set(desc_by_coords.keys()) != expected_coords:
        missing = sorted(expected_coords - set(desc_by_coords.keys()))
        raise MatrixCorrelationKernelError(
            f"Incomplete upper-triangular correlation tiles during merge; missing={missing}"
        )

    as_of_ns = config.as_of_ns if config.as_of_ns is not None else config.window_end_ns
    created_at_ns = (
        config.created_at_ns if config.created_at_ns is not None else as_of_ns
    )
    license_pol = config.license_policy or LicensePolicy(
        license_id="research-derived-v1",
        cross_device=True,
        hosted_colab=False,
        display_allowed=True,
        derive_allowed=True,
    )
    matrix_ref = ObjectRef(
        kind="factor_corr_matrix",
        id=config.matrix_id,
        version=config.matrix_version,
        digest=_matrix_digest(
            config, aligned.factor_refs, aligned.observations, desc_by_coords
        ),
    )
    env = Envelope(
        ref=matrix_ref,
        source=config.source_tag,
        created_at_ns=created_at_ns,
        as_of_ns=as_of_ns,
        license=license_pol,
        visibility_partition="dev",
        quality_status="verified",
        review_state=config.review_state,
        dependencies=(
            *aligned.factor_refs,
            config.universe_ref,
            *config.dataset_snapshot_refs,
        ),
        window_start_ns=config.window_start_ns,
        window_end_ns=config.window_end_ns,
        topics=("correlation", config.method),
    )
    matrix = FactorCorrelationMatrix(
        envelope=env,
        factor_refs=aligned.factor_refs,
        universe_ref=config.universe_ref,
        window_start_ns=config.window_start_ns,
        window_end_ns=config.window_end_ns,
        frequency=config.frequency,
        target=config.target,
        method=config.method,
        missing_pair_rule=config.missing_pair_rule,
        min_valid_pairs=config.min_valid_pairs,
        dataset_snapshot_refs=config.dataset_snapshot_refs,
        block_size=config.block_size,
        tiles=desc_by_coords,
        max_allowed_abs_diff=tol_dec,
    )
    store = CorrelationTileStore(
        bytes_by_coords,
        expected_digests={c: d.sha256 for c, d in matrix.tiles.items()},
    )

    actual_b = (
        receipts[0].actual_backend
        if receipts
        else resolve_correlation_backend(config.requested_backend)
    )
    total_ns = sum(r.runtime_ns for r in receipts)
    with localcontext(RESEARCH_CONTEXT):
        total_ms = _quantize_nonneg(Decimal(total_ns) / Decimal("1000000"))
    max_diff = max((r.max_abs_diff for r in receipts), default=_ZERO)
    agg = CorrelationBackendReceipt(
        requested_backend=config.requested_backend,
        actual_backend=actual_b,
        peak_memory_bytes=max((r.peak_memory_bytes for r in receipts), default=0),
        runtime_ns=total_ns,
        runtime_ms=total_ms,
        spotcheck_seed=config.spotcheck_seed,
        spotcheck_cells=sum(r.spotcheck_cells for r in receipts),
        max_abs_diff=max_diff,
        max_allowed_abs_diff=tol_dec,
        spotcheck_passed=all(r.spotcheck_passed for r in receipts),
        **combine(receipts),
    )
    return ComputedCorrelationMatrixBundle(
        matrix=matrix,
        tile_store=store,
        reused_tile_coords=tuple(sorted(reused_coords)),
        computed_tile_coords=tuple(sorted(computed_coords)),
        shard_receipts=tuple(receipts),
        aggregate_receipt=agg,
        observation_digests=aligned.observations,
    )


def merge_correlation_shards(
    factor_inputs: Sequence[FactorPanelSeriesInput],
    shard_results: Sequence[CorrelationShardResult],
    *,
    timestamps_ns: Sequence[int],
    config: MatrixCorrelationConfig,
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]] | None = None,
) -> ComputedCorrelationMatrixBundle:
    """Merge independent shard tile outputs into a verified factor-corr-matrix.v1 bundle."""
    aligned = _align_factor_vectors(
        factor_inputs,
        timestamps_ns=timestamps_ns,
        window_start_ns=config.window_start_ns,
        window_end_ns=config.window_end_ns,
        target=config.target,
        missing_pair_rule=config.missing_pair_rule,
        close_prices=close_prices,
    )
    return _verify_and_merge_tiles(
        aligned=aligned,
        config=config,
        shard_results=shard_results,
    )


def compute_sharded_factor_correlation_matrix(
    factor_inputs: Sequence[FactorPanelSeriesInput],
    *,
    timestamps_ns: Sequence[int],
    config: MatrixCorrelationConfig,
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]] | None = None,
) -> ComputedCorrelationMatrixBundle:
    """Plan upper-triangular shards, compute correlation tiles, spot-check, and merge."""
    aligned = _align_factor_vectors(
        factor_inputs,
        timestamps_ns=timestamps_ns,
        window_start_ns=config.window_start_ns,
        window_end_ns=config.window_end_ns,
        target=config.target,
        missing_pair_rule=config.missing_pair_rule,
        close_prices=close_prices,
    )
    shards = plan_correlation_shards(
        len(aligned.factor_refs),
        block_size=config.block_size,
        num_shards=config.num_shards,
    )
    shard_results = [
        _execute_aligned_correlation_shard(sp, aligned, config) for sp in shards
    ]
    return _verify_and_merge_tiles(
        aligned=aligned,
        config=config,
        shard_results=shard_results,
    )


def append_factors_to_correlation_matrix(
    previous_matrix: FactorCorrelationMatrix,
    previous_tile_store: CorrelationTileStore,
    *,
    existing_factor_inputs: Sequence[FactorPanelSeriesInput],
    appended_factor_inputs: Sequence[FactorPanelSeriesInput],
    new_version: int | str,
    timestamps_ns: Sequence[int],
    num_shards: int = 1,
    requested_backend: str = "auto",
    spotcheck_seed: int = 20261225,
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]] | None = None,
    as_of_ns: int | None = None,
    created_at_ns: int | None = None,
) -> ComputedCorrelationMatrixBundle:
    """Append K new factors to an F-factor matrix, reusing all complete historical upper-triangular tiles by SHA-256."""
    require_instance(previous_matrix, FactorCorrelationMatrix, IncrementalAppendError)
    require_instance(previous_tile_store, CorrelationTileStore, IncrementalAppendError)
    check_pinned_version(new_version)

    old_inputs = tuple(existing_factor_inputs)
    new_inputs = tuple(appended_factor_inputs)
    if not new_inputs:
        raise IncrementalAppendError("appended_factor_inputs must be non-empty")
    if tuple(x.factor_ref for x in old_inputs) != previous_matrix.factor_refs:
        raise IncrementalAppendError(
            "existing_factor_inputs must match previous_matrix.factor_refs in exact order"
        )
    if previous_matrix.missing_pair_rule == "listwise_complete":
        raise IncrementalAppendError(
            "Incremental factor append forbids missing_pair_rule='listwise_complete' because new factor nulls mutate historical pairs"
        )

    combined_inputs = (*old_inputs, *new_inputs)
    cfg = MatrixCorrelationConfig(
        matrix_id=previous_matrix.envelope.ref.id,
        matrix_version=new_version,
        universe_ref=previous_matrix.universe_ref,
        dataset_snapshot_refs=previous_matrix.dataset_snapshot_refs,
        window_start_ns=previous_matrix.window_start_ns,
        window_end_ns=previous_matrix.window_end_ns,
        frequency=previous_matrix.frequency,
        target=previous_matrix.target,
        method=previous_matrix.method,
        missing_pair_rule=previous_matrix.missing_pair_rule,
        min_valid_pairs=previous_matrix.min_valid_pairs,
        block_size=previous_matrix.block_size,
        num_shards=num_shards,
        requested_backend=requested_backend,
        max_allowed_abs_diff=previous_matrix.max_allowed_abs_diff,
        spotcheck_seed=spotcheck_seed,
        as_of_ns=as_of_ns or previous_matrix.envelope.as_of_ns,
        created_at_ns=created_at_ns or previous_matrix.envelope.created_at_ns,
        license_policy=previous_matrix.envelope.license,
        review_state=previous_matrix.envelope.review_state,
        source_tag=previous_matrix.envelope.source,
    )
    aligned = _align_factor_vectors(
        combined_inputs,
        timestamps_ns=timestamps_ns,
        window_start_ns=cfg.window_start_ns,
        window_end_ns=cfg.window_end_ns,
        target=cfg.target,
        missing_pair_rule=cfg.missing_pair_rule,
        close_prices=close_prices,
    )

    old_count = previous_matrix.num_factors
    expected = _matrix_digest(
        replace(cfg, matrix_version=previous_matrix.envelope.ref.version),
        previous_matrix.factor_refs,
        aligned.observations[: -len(new_inputs)],
        previous_matrix.tiles,
    )
    if expected != previous_matrix.envelope.ref.digest:
        raise IncrementalAppendError(
            "Historical observations or grid changed, or legacy matrix requires a full rebuild"
        )
    full_old_blocks = old_count // previous_matrix.block_size
    reused_tiles: dict[tuple[int, int], tuple[CorrelationTileDescriptor, bytes]] = {}
    for i in range(full_old_blocks):
        for j in range(i, full_old_blocks):
            desc = previous_matrix.tiles[(i, j)]
            raw_bytes = previous_tile_store.read_tile(
                (i, j), expected_sha256=desc.sha256
            )
            reused_tiles[(i, j)] = (desc, raw_bytes)

    shards = plan_correlation_shards(
        len(aligned.factor_refs),
        block_size=cfg.block_size,
        num_shards=num_shards,
        reusable_tile_coords=reused_tiles.keys(),
    )
    shard_results = [
        _execute_aligned_correlation_shard(sp, aligned, cfg) for sp in shards
    ]
    bundle = _verify_and_merge_tiles(
        aligned=aligned,
        config=cfg,
        shard_results=shard_results,
        reused_tiles=reused_tiles,
    )

    # Also capture any partial tail boundary tiles from previous_tile_store for cell-level historical invariance proof!
    old_boundary: dict[tuple[int, int], bytes] = {}
    new_boundary: dict[tuple[int, int], bytes] = {}
    if old_count % previous_matrix.block_size != 0:
        tail_blk = full_old_blocks
        for i in range(tail_blk + 1):
            coords = (i, tail_blk)
            old_desc = previous_matrix.tiles[coords]
            old_boundary[coords] = previous_tile_store.read_tile(
                coords, expected_sha256=old_desc.sha256
            )
            new_desc = bundle.matrix.tiles[coords]
            new_boundary[coords] = bundle.tile_store.read_tile(
                coords, expected_sha256=new_desc.sha256
            )

    validate_incremental_factor_append(
        previous_matrix,
        bundle.matrix,
        boundary_tile_bytes=(old_boundary, new_boundary) if old_boundary else None,
    )
    bundle.tile_store.reset_read_history()
    return bundle


# ---------------------------------------------------------------------------
# Block-Slice Partial Reading & Greedy/Priority Redundancy Screening
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SubmatrixQueryResult:
    """Symmetric (M x M) submatrix assembled by reading ONLY intersecting upper-triangular tiles."""

    matrix_ref: ObjectRef
    requested_factors: tuple[ObjectRef, ...]
    values: tuple[tuple[Decimal | None, ...], ...]
    pair_counts: tuple[tuple[int, ...], ...]
    touched_tile_coords: tuple[tuple[int, int], ...]
    total_matrix_tiles: int
    plan: BlockSlicePlan


def query_correlation_submatrix(
    matrix: FactorCorrelationMatrix,
    tile_store: CorrelationTileStore,
    query_factor_refs: Sequence[ObjectRef],
) -> SubmatrixQueryResult:
    """Read ONLY intersecting tiles via plan_block_slice, verify SHA-256, and assemble symmetric submatrix."""
    require_instance(matrix, FactorCorrelationMatrix, MatrixCorrelationKernelError)
    require_instance(tile_store, CorrelationTileStore, MatrixCorrelationKernelError)
    plan = matrix.plan_block_slice(query_factor_refs)
    loaded_bytes = tile_store.read_tiles(plan.required_tiles)
    values = matrix.extract_submatrix(query_factor_refs, loaded_bytes)

    decoded_counts: dict[tuple[int, int], list[list[int]]] = {}
    for coords, raw in loaded_bytes.items():
        parsed = decode(raw)
        assert isinstance(parsed, dict)
        decoded_counts[coords] = parsed["pair_counts"]

    m = len(plan.global_indices)
    bs = matrix.block_size
    counts_grid: list[list[int]] = [[0] * m for _ in range(m)]
    for r_pos, g_r in enumerate(plan.global_indices):
        b_r, off_r = divmod(g_r, bs)
        for c_pos, g_c in enumerate(plan.global_indices):
            b_c, off_c = divmod(g_c, bs)
            if b_r <= b_c:
                counts_grid[r_pos][c_pos] = decoded_counts[(b_r, b_c)][off_r][off_c]
            else:
                counts_grid[r_pos][c_pos] = decoded_counts[(b_c, b_r)][off_c][off_r]

    return SubmatrixQueryResult(
        matrix_ref=matrix.envelope.ref,
        requested_factors=plan.requested_factors,
        values=values,
        pair_counts=tuple(tuple(r) for r in counts_grid),
        touched_tile_coords=tuple(t.coords for t in plan.required_tiles),
        total_matrix_tiles=len(matrix.tiles),
        plan=plan,
    )


@dataclass(frozen=True)
class CorrelatedPeerEvidence:
    """Evidence of one retained factor exceeding |corr| > max_corr_threshold against a pruned candidate."""

    retained_ref: ObjectRef
    correlation: Decimal
    abs_correlation: Decimal
    pair_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "retained_ref": self.retained_ref.to_dict(),
            "correlation": _wire_str(self.correlation),
            "abs_correlation": _wire_str(self.abs_correlation),
            "pair_count": self.pair_count,
        }


@dataclass(frozen=True)
class RedundancyPruneDecision:
    """Audit record explaining why a factor ObjectRef was pruned during redundancy screening."""

    pruned_ref: ObjectRef
    reason: str
    dominant_retained_ref: ObjectRef | None
    trigger_correlation: Decimal | None
    trigger_pair_count: int
    exceeding_peers: tuple[CorrelatedPeerEvidence, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "pruned_ref": self.pruned_ref.to_dict(),
            "reason": self.reason,
            "dominant_retained_ref": (
                None
                if self.dominant_retained_ref is None
                else self.dominant_retained_ref.to_dict()
            ),
            "trigger_correlation": _wire_str(self.trigger_correlation),
            "trigger_pair_count": self.trigger_pair_count,
            "exceeding_peers": [p.to_dict() for p in self.exceeding_peers],
        }


@dataclass(frozen=True)
class RedundancyScreeningReport:
    """Retained vs pruned ObjectRefs and correlated peer evidence for downstream Task 4 optimization."""

    matrix_ref: ObjectRef
    max_corr_threshold: Decimal
    insufficient_pairs_policy: str
    evaluation_order: tuple[ObjectRef, ...]
    retained_refs: tuple[ObjectRef, ...]
    pruned_refs: tuple[ObjectRef, ...]
    prune_decisions: tuple[RedundancyPruneDecision, ...]
    unverified_retained_pairs: tuple[tuple[ObjectRef, ObjectRef, int], ...]
    retained_submatrix: tuple[tuple[Decimal | None, ...], ...]
    touched_tile_coords: tuple[tuple[int, int], ...]
    schema_version: str = CORRELATION_REDUNDANCY_SCHEMA

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "matrix_ref": self.matrix_ref.to_dict(),
            "max_corr_threshold": _wire_str(self.max_corr_threshold),
            "insufficient_pairs_policy": self.insufficient_pairs_policy,
            "evaluation_order": [r.to_dict() for r in self.evaluation_order],
            "retained_refs": [r.to_dict() for r in self.retained_refs],
            "pruned_refs": [r.to_dict() for r in self.pruned_refs],
            "prune_decisions": [d.to_dict() for d in self.prune_decisions],
            "unverified_retained_pairs": [
                {
                    "left_ref": left.to_dict(),
                    "right_ref": right.to_dict(),
                    "pair_count": cnt,
                }
                for left, right, cnt in self.unverified_retained_pairs
            ],
            "retained_submatrix": [
                [_wire_str(cell) for cell in row] for row in self.retained_submatrix
            ],
            "touched_tile_coords": [[r, c] for r, c in self.touched_tile_coords],
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())


def screen_redundant_factors(
    matrix: FactorCorrelationMatrix,
    tile_store: CorrelationTileStore,
    *,
    max_corr_threshold: Decimal | str,
    candidate_factor_refs: Sequence[ObjectRef] | None = None,
    priority_scores: Mapping[ObjectRef, Decimal | str | int] | None = None,
    insufficient_pairs_policy: str = "retain_with_warning",
) -> RedundancyScreeningReport:
    """Run greedy/priority redundancy screening (|corr| > max_corr_threshold) reading only intersecting tiles."""
    require_instance(matrix, FactorCorrelationMatrix, MatrixCorrelationKernelError)
    require_instance(tile_store, CorrelationTileStore, MatrixCorrelationKernelError)
    threshold = parse_exact_decimal(
        max_corr_threshold,
        field_name="max_corr_threshold",
        allow_negative=False,
        allow_zero=True,
    )
    if threshold >= _ONE:
        raise MatrixCorrelationKernelError("max_corr_threshold must lie in [0, 1)")
    if insufficient_pairs_policy not in INSUFFICIENT_PAIRS_POLICIES:
        raise MatrixCorrelationKernelError(
            f"insufficient_pairs_policy must be in {INSUFFICIENT_PAIRS_POLICIES}"
        )

    candidates = (
        tuple(candidate_factor_refs)
        if candidate_factor_refs is not None
        else matrix.factor_refs
    )
    if not candidates:
        raise MatrixCorrelationKernelError("candidate_factor_refs must be non-empty")

    parsed_priorities: dict[ObjectRef, Decimal] = {}
    if priority_scores is not None:
        for ref, raw_sc in priority_scores.items():
            require_instance(ref, ObjectRef, MatrixCorrelationKernelError)
            parsed_priorities[ref] = parse_exact_decimal(
                raw_sc,
                field_name=f"priority_scores[{ref.id}]",
                allow_negative=True,
                allow_zero=True,
            )
        # Sort by descending priority score, breaking ties by caller's candidate order:
        pos_by_ref = {ref: idx for idx, ref in enumerate(candidates)}
        missing_prio = [ref for ref in candidates if ref not in parsed_priorities]
        if missing_prio:
            raise MatrixCorrelationKernelError(
                f"priority_scores missing entry for {missing_prio[0].canonical_uri}"
            )
        ordered_candidates = tuple(
            sorted(
                candidates,
                key=lambda r: (parsed_priorities[r].copy_negate(), pos_by_ref[r]),
            )
        )
    else:
        ordered_candidates = candidates

    sub = query_correlation_submatrix(matrix, tile_store, ordered_candidates)
    n_cand = len(ordered_candidates)

    retained_indices: list[int] = []
    pruned_refs: list[ObjectRef] = []
    decisions: list[RedundancyPruneDecision] = []
    unverified_pairs: list[tuple[ObjectRef, ObjectRef, int]] = []

    for idx in range(n_cand):
        cand_ref = ordered_candidates[idx]
        diag_corr = sub.values[idx][idx]
        diag_cnt = sub.pair_counts[idx][idx]
        if diag_corr is None and insufficient_pairs_policy == "prune_unverified":
            pruned_refs.append(cand_ref)
            decisions.append(
                RedundancyPruneDecision(
                    pruned_ref=cand_ref,
                    reason="insufficient_self_observations",
                    dominant_retained_ref=None,
                    trigger_correlation=None,
                    trigger_pair_count=diag_cnt,
                    exceeding_peers=(),
                )
            )
            continue

        exceeding: list[CorrelatedPeerEvidence] = []
        unverified_against_retained: list[tuple[ObjectRef, int]] = []
        for r_idx in retained_indices:
            ret_ref = ordered_candidates[r_idx]
            corr_val = sub.values[idx][r_idx]
            p_cnt = sub.pair_counts[idx][r_idx]
            if corr_val is None:
                unverified_against_retained.append((ret_ref, p_cnt))
                continue
            abs_c = corr_val.copy_abs()
            if abs_c > threshold:
                exceeding.append(
                    CorrelatedPeerEvidence(
                        retained_ref=ret_ref,
                        correlation=corr_val,
                        abs_correlation=abs_c,
                        pair_count=p_cnt,
                    )
                )

        if exceeding:
            exceeding.sort(
                key=lambda ev: (
                    ev.abs_correlation.copy_negate(),
                    ev.retained_ref.sort_key(),
                )
            )
            dom = exceeding[0]
            pruned_refs.append(cand_ref)
            decisions.append(
                RedundancyPruneDecision(
                    pruned_ref=cand_ref,
                    reason="exceeds_max_corr_threshold",
                    dominant_retained_ref=dom.retained_ref,
                    trigger_correlation=dom.correlation,
                    trigger_pair_count=dom.pair_count,
                    exceeding_peers=tuple(exceeding),
                )
            )
        elif (
            unverified_against_retained
            and insufficient_pairs_policy == "prune_unverified"
        ):
            first_peer, first_cnt = unverified_against_retained[0]
            pruned_refs.append(cand_ref)
            decisions.append(
                RedundancyPruneDecision(
                    pruned_ref=cand_ref,
                    reason="insufficient_valid_pairs_with_retained",
                    dominant_retained_ref=first_peer,
                    trigger_correlation=None,
                    trigger_pair_count=first_cnt,
                    exceeding_peers=(),
                )
            )
        else:
            for peer_ref, p_cnt in unverified_against_retained:
                unverified_pairs.append((peer_ref, cand_ref, p_cnt))
            retained_indices.append(idx)

    retained_refs = tuple(ordered_candidates[i] for i in retained_indices)
    retained_sub = tuple(
        tuple(sub.values[i][j] for j in retained_indices) for i in retained_indices
    )
    return RedundancyScreeningReport(
        matrix_ref=matrix.envelope.ref,
        max_corr_threshold=threshold,
        insufficient_pairs_policy=insufficient_pairs_policy,
        evaluation_order=ordered_candidates,
        retained_refs=retained_refs,
        pruned_refs=tuple(pruned_refs),
        prune_decisions=tuple(decisions),
        unverified_retained_pairs=tuple(unverified_pairs),
        retained_submatrix=retained_sub,
        touched_tile_coords=sub.touched_tile_coords,
    )
