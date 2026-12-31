"""Batch Factor DAG mining and point-in-time evaluation kernel over 3D research panels."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace, fields, is_dataclass
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from hashlib import sha256
import importlib
import math
import random
from statistics import mean, stdev
import time
import tracemalloc
from types import MappingProxyType
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    Envelope,
    LicensePolicy,
    ObjectContractError,
    ObjectRef,
    check_object_id,
    check_pinned_version,
    format_sha256_digest,
    require_instance,
)
from ..core.research_dataset import (
    DATASET_KINDS,
    CorporateActionRevision,
    DatasetContractError,
    EquityBarRecord,
    HoldoutContaminationError,
    PitLookaheadError,
    PitUniverseMembershipEntry,
    PrecisionViolationError,
    format_exact_decimal,
    parse_exact_decimal,
    validate_pit_equity_slice,
    visible_ts_ns,
)
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int, encode
from .event_returns import net_amount
from .factor_dag import (
    CROSS_SECTIONAL_OPERATORS,
    TIME_SERIES_OPERATORS,
    DagNode,
    FactorDagError,
    FactorDagLookaheadError,
    FactorDefinitionVersion,
    FactorObservationSnapshot,
    FactorParameterInstance,
)
from .matrix_operators import Operators, combine, TORCH_DAG_OPS, tensor_node
from .research_factors import FactorParameter
from .research_stats import TRADING_DAYS, rank_correlation


MATRIX_FACTOR_MINING_REPORT_SCHEMA = "matrix-factor-mining-report.v1"

REQUESTED_BACKENDS: tuple[str, ...] = (
    "auto",
    "decimal_exact",
    "numpy",
    "torch_cpu",
    "torch_cuda",
)
ACTUAL_BACKENDS: tuple[str, ...] = (
    "decimal_exact",
    "numpy",
    "torch_cpu",
    "torch_cuda",
)
COMPUTE_DTYPES: tuple[str, ...] = ("decimal_exact", "float64", "float32")
EVALUATION_MODES: tuple[str, ...] = (
    "cross_sectional_panel",
    "single_asset_time_series",
    "small_cross_section_time_series",
)
IC_APPLICABILITY_CODES: tuple[str, ...] = (
    "applicable",
    "not_applicable_single_asset",
    "insufficient_cross_section",
)
CANDIDATE_FAILURE_CODES: tuple[str, ...] = (
    "insufficient_warmup",
    "degenerate_zero_variance",
    "empty_valid_observations",
    "missing_upstream_column",
    "pit_lookahead_violation",
    "invalid_candidate_contract",
    "spotcheck_tolerance_exceeded",
)

_ZERO = Decimal("0")
_ONE = Decimal("1")
_TEN_THOUSAND = Decimal("10000")
_WIRE_QUANT = Decimal("0.000000000001")  # 12 fractional digits (<= 18 contract limit)


class MatrixFactorMiningError(ObjectContractError):
    """Base error for batch matrix factor DAG mining configuration or integrity."""


class SpotcheckToleranceError(MatrixFactorMiningError):
    """Vectorized backend output deviated from exact CPU Decimal spot-check tolerance."""


def _quantize_wire(value: Decimal | None) -> Decimal | None:
    """Normalize finite Decimal to <=12 fractional digits for canonical JSON wire format."""
    if value is None:
        return None
    if not isinstance(value, Decimal) or not value.is_finite():
        raise PrecisionViolationError(f"Expected finite Decimal, got {value!r}")
    return _quantize_finite_wire(value, RESEARCH_CONTEXT.copy())


def _quantize_finite_wire(value: Decimal, context: Context) -> Decimal:
    q = value.quantize(_WIRE_QUANT, rounding=ROUND_HALF_EVEN, context=context)
    if q == _ZERO:
        return _ZERO
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return Decimal(text)


def _wire_str(value: Decimal | None) -> str | None:
    q = _quantize_wire(value)
    return format_exact_decimal(q)


def _float_to_decimal(val: float, context: Context) -> Decimal | None:
    if not math.isfinite(val):
        return None
    # Decimal parses a finite float's round-trip string exactly at any precision.
    return _quantize_finite_wire(Decimal(str(val)), context)


def _try_import_optional(module_name: str) -> Any | None:
    try:
        return importlib.import_module(module_name)
    except ImportError:
        return None


def probe_available_matrix_backends() -> dict[str, bool]:
    """Probe pure-stdlib Decimal and optional vectorized numpy / torch CPU / CUDA backends."""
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
        "numpy": np_mod is not None,
        "torch_cpu": has_torch,
        "torch_cuda": has_cuda,
    }


def resolve_matrix_backend(
    requested_backend: str = "auto",
    compute_dtype: str = "float64",
) -> tuple[str, str]:
    """Resolve (actual_backend, effective_compute_dtype) deterministically."""
    if requested_backend not in REQUESTED_BACKENDS:
        raise MatrixFactorMiningError(
            f"requested_backend must be one of {REQUESTED_BACKENDS}, got {requested_backend!r}"
        )
    if compute_dtype not in COMPUTE_DTYPES:
        raise MatrixFactorMiningError(
            f"compute_dtype must be one of {COMPUTE_DTYPES}, got {compute_dtype!r}"
        )
    avail = probe_available_matrix_backends()

    if requested_backend == "decimal_exact" or compute_dtype == "decimal_exact":
        return ("decimal_exact", "decimal_exact")

    if requested_backend == "auto":
        if avail["torch_cuda"]:
            return ("torch_cuda", compute_dtype)
        if avail["torch_cpu"]:
            return ("torch_cpu", compute_dtype)
        if avail["numpy"]:
            return ("numpy", compute_dtype)
        return ("decimal_exact", "decimal_exact")

    if not avail.get(requested_backend, False):
        raise MatrixFactorMiningError(
            f"Requested vectorized backend {requested_backend!r} is unavailable in current runtime"
        )
    return (requested_backend, compute_dtype)


def _pearson_decimal(
    left: Sequence[Decimal], right: Sequence[Decimal]
) -> Decimal | None:
    """Compute exact 34-digit Decimal Pearson correlation over paired observations."""
    n = len(left)
    if n != len(right):
        raise MatrixFactorMiningError("Pearson correlation requires paired sequences")
    if n < 2:
        return None
    ctx = RESEARCH_CONTEXT
    d_n = Decimal(n)
    mean_x = _ZERO
    mean_y = _ZERO
    for xv, yv in zip(left, right, strict=True):
        mean_x = ctx.add(mean_x, xv)
        mean_y = ctx.add(mean_y, yv)
    mean_x = ctx.divide(mean_x, d_n)
    mean_y = ctx.divide(mean_y, d_n)

    cov = _ZERO
    var_x = _ZERO
    var_y = _ZERO
    for xv, yv in zip(left, right, strict=True):
        dx = ctx.subtract(xv, mean_x)
        dy = ctx.subtract(yv, mean_y)
        cov = ctx.add(cov, ctx.multiply(dx, dy))
        var_x = ctx.add(var_x, ctx.multiply(dx, dx))
        var_y = ctx.add(var_y, ctx.multiply(dy, dy))
    if var_x <= _ZERO or var_y <= _ZERO:
        return None
    denom = ctx.sqrt(ctx.multiply(var_x, var_y))
    if denom <= _ZERO:
        return None
    corr = ctx.divide(cov, denom)
    return max(Decimal("-1"), min(_ONE, corr))


@dataclass(frozen=True)
class BackendExecutionReceipt:
    """Verified telemetry and CPU Decimal spot-check receipt for a matrix batch/shard."""

    requested_backend: str
    actual_backend: str
    compute_dtype: str
    peak_memory_bytes: int
    runtime_ns: int
    runtime_ms: Decimal
    spotcheck_seed: int
    spotcheck_cells: int
    max_abs_diff: Decimal
    abs_tol: Decimal
    spotcheck_passed: bool
    operator_routes: tuple[tuple[str, str], ...] = ()
    fallback_reasons: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.requested_backend not in REQUESTED_BACKENDS:
            raise MatrixFactorMiningError(
                f"Invalid requested_backend {self.requested_backend!r}"
            )
        if self.actual_backend not in ACTUAL_BACKENDS:
            raise MatrixFactorMiningError(
                f"Invalid actual_backend {self.actual_backend!r}"
            )
        if self.compute_dtype not in COMPUTE_DTYPES:
            raise MatrixFactorMiningError(
                f"Invalid compute_dtype {self.compute_dtype!r}"
            )
        check_int(self.peak_memory_bytes, low=0, high=10**15)
        check_int(self.runtime_ns, low=0, high=10**18)
        check_int(self.spotcheck_seed, low=0, high=2**31 - 1)
        check_int(self.spotcheck_cells, low=0, high=1_000_000_000)
        ms = parse_exact_decimal(
            self.runtime_ms,
            field_name="runtime_ms",
            allow_negative=False,
            allow_zero=True,
        )
        diff = parse_exact_decimal(
            self.max_abs_diff,
            field_name="max_abs_diff",
            allow_negative=False,
            allow_zero=True,
        )
        tol = parse_exact_decimal(
            self.abs_tol,
            field_name="abs_tol",
            allow_negative=False,
            allow_zero=True,
        )
        if type(self.spotcheck_passed) is not bool:
            raise MatrixFactorMiningError("spotcheck_passed must be bool")
        object.__setattr__(self, "runtime_ms", _quantize_wire(ms) or _ZERO)
        object.__setattr__(self, "max_abs_diff", _quantize_wire(diff) or _ZERO)
        object.__setattr__(self, "abs_tol", _quantize_wire(tol) or _ZERO)

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_backend": self.requested_backend,
            "actual_backend": self.actual_backend,
            "compute_dtype": self.compute_dtype,
            "peak_memory_bytes": self.peak_memory_bytes,
            "runtime_ns": self.runtime_ns,
            "runtime_ms": _wire_str(self.runtime_ms),
            "spotcheck_seed": self.spotcheck_seed,
            "spotcheck_cells": self.spotcheck_cells,
            "max_abs_diff": _wire_str(self.max_abs_diff),
            "abs_tol": _wire_str(self.abs_tol),
            "spotcheck_passed": self.spotcheck_passed,
            "operator_routes": [list(route) for route in self.operator_routes],
            "fallback_reasons": list(self.fallback_reasons),
        }


@dataclass(frozen=True)
class MatrixPanelInput:
    """Point-in-time (T x N x F) research panel input for batch factor DAG mining."""

    universe_ref: ObjectRef
    dataset_refs: tuple[ObjectRef, ...]
    timestamps_ns: tuple[int, ...]
    decision_cutoff_ns: int
    asset_ids: tuple[str, ...]
    columns_by_source: Mapping[
        tuple[ObjectRef, str | None], Mapping[str, tuple[Decimal | None, ...]]
    ]
    close_prices: Mapping[str, tuple[Decimal | None, ...]]
    first_available_ts_by_source: (
        Mapping[tuple[ObjectRef, str | None], Mapping[str, tuple[int | None, ...]]]
        | None
    ) = None
    holdout_boundary_ns: int | None = None
    regime_labels: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        require_instance(
            self.universe_ref,
            ObjectRef,
            MatrixFactorMiningError,
            "universe_ref must be an ObjectRef",
        )
        ds_tuple = tuple(self.dataset_refs)
        if not ds_tuple:
            raise MatrixFactorMiningError("dataset_refs must be non-empty")
        for ref in ds_tuple:
            require_instance(
                ref,
                ObjectRef,
                MatrixFactorMiningError,
                "dataset_refs must contain ObjectRef items",
            )
            if ref.kind not in DATASET_KINDS:
                raise MatrixFactorMiningError(
                    f"dataset_refs expects dataset kind, got {ref.kind!r}"
                )
        object.__setattr__(self, "dataset_refs", ds_tuple)

        ts_tuple = tuple(self.timestamps_ns)
        if len(ts_tuple) < 2:
            raise MatrixFactorMiningError(
                "timestamps_ns requires at least 2 observations for forward evaluation"
            )
        prev = -1
        for ts in ts_tuple:
            unix_nanos(ts)
            if ts <= prev:
                raise MatrixFactorMiningError(
                    "timestamps_ns must be strictly increasing"
                )
            prev = ts
        unix_nanos(self.decision_cutoff_ns)
        if ts_tuple[-1] > self.decision_cutoff_ns:
            raise PitLookaheadError(
                f"Panel timestamp {ts_tuple[-1]} exceeds decision_cutoff_ns {self.decision_cutoff_ns}"
            )
        if self.holdout_boundary_ns is not None:
            unix_nanos(self.holdout_boundary_ns)
            if (
                ts_tuple[-1] > self.holdout_boundary_ns
                or self.decision_cutoff_ns > self.holdout_boundary_ns
            ):
                raise HoldoutContaminationError(
                    "Panel timestamps or decision_cutoff_ns crossed holdout_boundary_ns"
                )
        object.__setattr__(self, "timestamps_ns", ts_tuple)

        assets = tuple(self.asset_ids)
        if not assets or len(set(assets)) != len(assets):
            raise MatrixFactorMiningError(
                "asset_ids must be non-empty and free of duplicates"
            )
        ordered_assets = tuple(sorted(assets))
        object.__setattr__(self, "asset_ids", ordered_assets)
        t_len = len(ts_tuple)

        if not isinstance(self.close_prices, Mapping) or set(
            self.close_prices.keys()
        ) != set(ordered_assets):
            raise MatrixFactorMiningError(
                "close_prices keys must exactly match panel asset_ids"
            )
        cleaned_closes: dict[str, tuple[Decimal | None, ...]] = {}
        for aid in ordered_assets:
            raw_series = self.close_prices[aid]
            if len(raw_series) != t_len:
                raise MatrixFactorMiningError(
                    f"close_prices[{aid!r}] length {len(raw_series)} != T={t_len}"
                )
            c_list: list[Decimal | None] = []
            for item in raw_series:
                if item is None:
                    c_list.append(None)
                else:
                    c_list.append(
                        parse_exact_decimal(
                            item,
                            field_name=f"close_prices[{aid}]",
                            allow_negative=False,
                            allow_zero=False,
                        )
                    )
            cleaned_closes[aid] = tuple(c_list)
        object.__setattr__(self, "close_prices", MappingProxyType(cleaned_closes))

        if (
            not isinstance(self.columns_by_source, Mapping)
            or not self.columns_by_source
        ):
            raise MatrixFactorMiningError(
                "columns_by_source must be a non-empty mapping"
            )
        cleaned_sources: dict[
            tuple[ObjectRef, str | None], Mapping[str, tuple[Decimal | None, ...]]
        ] = {}
        for key, panel in self.columns_by_source.items():
            if not isinstance(key, tuple) or len(key) != 2:
                raise MatrixFactorMiningError(
                    "columns_by_source keys must be (ObjectRef, column_or_None) tuples"
                )
            src_ref, col_name = key
            require_instance(src_ref, ObjectRef, MatrixFactorMiningError)
            if col_name is not None and not isinstance(col_name, str):
                raise MatrixFactorMiningError("Column name must be str or None")
            if not isinstance(panel, Mapping) or set(panel.keys()) != set(
                ordered_assets
            ):
                raise MatrixFactorMiningError(
                    f"Source column {(src_ref.canonical_uri, col_name)} asset keys mismatch"
                )
            cleaned_col: dict[str, tuple[Decimal | None, ...]] = {}
            for aid in ordered_assets:
                series = panel[aid]
                if len(series) != t_len:
                    raise MatrixFactorMiningError(
                        f"Column {(src_ref.id, col_name)}[{aid}] length != T={t_len}"
                    )
                s_list: list[Decimal | None] = []
                for v in series:
                    if v is None:
                        s_list.append(None)
                    else:
                        s_list.append(
                            parse_exact_decimal(
                                v,
                                field_name=f"{src_ref.id}.{col_name}.{aid}",
                                allow_negative=True,
                                allow_zero=True,
                            )
                        )
                cleaned_col[aid] = tuple(s_list)
            cleaned_sources[(src_ref, col_name)] = MappingProxyType(cleaned_col)
        object.__setattr__(self, "columns_by_source", MappingProxyType(cleaned_sources))

        if self.first_available_ts_by_source is not None:
            cleaned_vis: dict[
                tuple[ObjectRef, str | None], Mapping[str, tuple[int | None, ...]]
            ] = {}
            for key, vis_map in self.first_available_ts_by_source.items():
                if set(vis_map.keys()) != set(ordered_assets):
                    raise MatrixFactorMiningError(
                        "first_available_ts_by_source asset keys mismatch"
                    )
                inner: dict[str, tuple[int | None, ...]] = {}
                for aid in ordered_assets:
                    seq = tuple(vis_map[aid])
                    if len(seq) != t_len:
                        raise MatrixFactorMiningError(
                            "first_available_ts_by_source series length mismatch"
                        )
                    for item_ns in seq:
                        if item_ns is not None:
                            unix_nanos(item_ns)
                    inner[aid] = seq
                cleaned_vis[key] = MappingProxyType(inner)
            object.__setattr__(
                self, "first_available_ts_by_source", MappingProxyType(cleaned_vis)
            )

        if self.regime_labels is not None:
            reg = tuple(self.regime_labels)
            if len(reg) != t_len or any(
                not isinstance(lbl, str) or not lbl.strip() for lbl in reg
            ):
                raise MatrixFactorMiningError(
                    "regime_labels must match timestamps_ns length with non-empty strings"
                )
            object.__setattr__(self, "regime_labels", reg)

    @property
    def num_bars(self) -> int:
        return len(self.timestamps_ns)

    @property
    def num_assets(self) -> int:
        return len(self.asset_ids)

    @classmethod
    def from_equity_bars(
        cls,
        *,
        dataset_ref: ObjectRef,
        universe_ref: ObjectRef,
        bars: Iterable[EquityBarRecord],
        memberships: Sequence[PitUniverseMembershipEntry],
        decision_cutoff_ns: int,
        revisions: Sequence[CorporateActionRevision] = (),
        clock: str = "public",
        holdout_boundary_ns: int | None = None,
    ) -> "MatrixPanelInput":
        """Construct a PIT-validated (T x N x F) panel directly from EquityBarRecord slices."""
        validated = validate_pit_equity_slice(
            bars,
            cutoff_ns=decision_cutoff_ns,
            memberships=memberships,
            revisions=revisions,
            clock=clock,
        )
        if not validated:
            raise MatrixFactorMiningError("Equity bar slice is empty")
        timestamps = tuple(sorted({b.exchange_ts_ns for b in validated}))
        assets = tuple(sorted({b.instrument_id for b in validated}))
        ts_idx = {ts: i for i, ts in enumerate(timestamps)}
        t_len = len(timestamps)

        col_names = (
            "open_px",
            "high_px",
            "low_px",
            "close_px",
            "volume_qty",
            "amount_notional",
        )
        buffers: dict[str, dict[str, list[Decimal | None]]] = {
            c: {aid: [None] * t_len for aid in assets} for c in col_names
        }
        vis_buf: dict[str, list[int | None]] = {aid: [None] * t_len for aid in assets}

        disclosed = {
            (r.instrument_id, r.revision_id): visible_ts_ns(
                r.first_available_ts_ns, r.recorded_ts_ns, clock
            )
            for r in revisions
        }
        for bar in validated:
            ti = ts_idx[bar.exchange_ts_ns]
            known = visible_ts_ns(bar.first_available_ts_ns, bar.recorded_ts_ns, clock)
            if bar.adjustment_basis != "raw_unadjusted":
                known = max(
                    known, disclosed[bar.instrument_id, bar.corporate_action_revision]
                )
            vis_buf[bar.instrument_id][ti] = known
            for cname in col_names:
                val = getattr(bar, cname)
                assert val is None or isinstance(val, Decimal)
                buffers[cname][bar.instrument_id][ti] = val

        columns_by_source: dict[
            tuple[ObjectRef, str | None], dict[str, tuple[Decimal | None, ...]]
        ] = {}
        vis_by_source: dict[
            tuple[ObjectRef, str | None], dict[str, tuple[int | None, ...]]
        ] = {}
        for cname in col_names:
            columns_by_source[(dataset_ref, cname)] = {
                aid: tuple(buffers[cname][aid]) for aid in assets
            }
            vis_by_source[(dataset_ref, cname)] = {
                aid: tuple(vis_buf[aid]) for aid in assets
            }

        closes = {aid: tuple(buffers["close_px"][aid]) for aid in assets}
        return cls(
            universe_ref=universe_ref,
            dataset_refs=(dataset_ref,),
            timestamps_ns=timestamps,
            decision_cutoff_ns=decision_cutoff_ns,
            asset_ids=assets,
            columns_by_source=columns_by_source,
            close_prices=closes,
            first_available_ts_by_source=vis_by_source,
            holdout_boundary_ns=holdout_boundary_ns,
        )


@dataclass(frozen=True)
class FactorMiningCandidateSpec:
    """One candidate Factor DAG definition + parameter binding submitted to a mining batch."""

    candidate_id: str
    definition: FactorDefinitionVersion | Mapping[str, Any]
    parameter_values: Mapping[str, object] | None = None
    snapshot_id: str | None = None
    snapshot_version: int | str = 1

    def __post_init__(self) -> None:
        check_object_id(self.candidate_id, field_name="candidate_id")
        if self.snapshot_id is not None:
            check_object_id(self.snapshot_id, field_name="snapshot_id")
        check_pinned_version(self.snapshot_version)


@dataclass(frozen=True)
class MatrixFactorMiningConfig:
    """Deterministic sharding, backend, spot-check, and exact-cost configuration."""

    requested_backend: str = "auto"
    compute_dtype: str = "float64"
    block_shape: tuple[int, int] = (128, 64)
    candidate_batch_size: int = 8
    num_shards: int = 1
    label_horizon_bars: int = 1
    min_cross_section: int = 5
    quantile_count: int = 5
    cost_bps: Decimal | str | int = Decimal("5")
    sub_window_count: int = 2
    spotcheck_seed: int = 20261225
    spotcheck_fraction: Decimal | str = Decimal("0.25")
    min_spotcheck_cells: int = 16
    abs_tol: Decimal | str = Decimal("0.00001")
    fail_batch_on_spotcheck_breach: bool = False
    as_of_ns: int | None = None
    created_at_ns: int | None = None
    license_policy: LicensePolicy | None = None
    source_tag: str = "matrix_factor_miner"
    decision_axis: str | None = None
    evaluation_window: tuple[int, int] | None = None

    def __post_init__(self) -> None:
        if self.requested_backend not in REQUESTED_BACKENDS:
            raise MatrixFactorMiningError(
                f"requested_backend must be in {REQUESTED_BACKENDS}"
            )
        if self.compute_dtype not in COMPUTE_DTYPES:
            raise MatrixFactorMiningError(f"compute_dtype must be in {COMPUTE_DTYPES}")
        if not isinstance(self.block_shape, tuple) or len(self.block_shape) != 2:
            raise MatrixFactorMiningError(
                "block_shape must be a 2-tuple (time_block, asset_block)"
            )
        check_int(self.block_shape[0], low=1, high=100_000)
        check_int(self.block_shape[1], low=1, high=100_000)
        check_int(self.candidate_batch_size, low=1, high=1_024)
        check_int(self.num_shards, low=1, high=32)
        check_int(self.label_horizon_bars, low=1, high=5_000)
        check_int(self.min_cross_section, low=2, high=100_000)
        check_int(self.quantile_count, low=2, high=20)
        check_int(self.sub_window_count, low=1, high=32)
        check_int(self.spotcheck_seed, low=0, high=2**31 - 1)
        check_int(self.min_spotcheck_cells, low=1, high=1_000_000)
        if type(self.fail_batch_on_spotcheck_breach) is not bool:
            raise MatrixFactorMiningError(
                "fail_batch_on_spotcheck_breach must be a boolean"
            )

        cost = parse_exact_decimal(
            self.cost_bps,
            field_name="cost_bps",
            allow_negative=False,
            allow_zero=True,
        )
        if cost >= _TEN_THOUSAND:
            raise MatrixFactorMiningError("cost_bps must be < 10000 bps")
        frac = parse_exact_decimal(
            self.spotcheck_fraction,
            field_name="spotcheck_fraction",
            allow_negative=False,
            allow_zero=False,
        )
        if frac > _ONE:
            raise MatrixFactorMiningError("spotcheck_fraction must be in (0, 1]")
        tol = parse_exact_decimal(
            self.abs_tol,
            field_name="abs_tol",
            allow_negative=False,
            allow_zero=True,
        )
        object.__setattr__(self, "cost_bps", cost)
        object.__setattr__(self, "spotcheck_fraction", frac)
        object.__setattr__(self, "abs_tol", tol)
        if self.as_of_ns is not None:
            unix_nanos(self.as_of_ns)
        if self.created_at_ns is not None:
            unix_nanos(self.created_at_ns)
        if self.license_policy is not None:
            require_instance(
                self.license_policy, LicensePolicy, MatrixFactorMiningError
            )
        check_object_id(self.source_tag, field_name="source_tag")
        if self.decision_axis not in (None, "time_series", "cross_section"):
            raise MatrixFactorMiningError("Invalid decision qualification axis")


@dataclass(frozen=True)
class QuantileGroupSummary:
    """Exact-Decimal cumulative gross/net return and turnover summary for one quantile."""

    quantile_index: int
    periods: int
    cumulative_gross_return: Decimal | None
    cumulative_net_return: Decimal | None
    mean_gross_return: Decimal | None
    mean_net_return: Decimal | None
    mean_turnover: Decimal | None
    total_fee_fraction: Decimal | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "quantile_index": self.quantile_index,
            "periods": self.periods,
            "cumulative_gross_return": _wire_str(self.cumulative_gross_return),
            "cumulative_net_return": _wire_str(self.cumulative_net_return),
            "mean_gross_return": _wire_str(self.mean_gross_return),
            "mean_net_return": _wire_str(self.mean_net_return),
            "mean_turnover": _wire_str(self.mean_turnover),
            "total_fee_fraction": _wire_str(self.total_fee_fraction),
        }


@dataclass(frozen=True)
class CrossSectionalPortfolioMetrics:
    """Exact-Decimal cross-sectional quantile portfolio and top-minus-bottom spread metrics."""

    quantile_count: int
    cost_bps: Decimal
    quantiles: tuple[QuantileGroupSummary, ...]
    benchmark_cumulative_gross_return: Decimal | None
    benchmark_cumulative_net_return: Decimal | None
    top_minus_bottom_mean_gross_return: Decimal | None
    top_minus_bottom_mean_net_return: Decimal | None
    top_excess_net_return: Decimal | None
    top_mean_turnover: Decimal | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "quantile_count": self.quantile_count,
            "cost_bps": _wire_str(self.cost_bps),
            "quantiles": [q.to_dict() for q in self.quantiles],
            "benchmark_cumulative_gross_return": _wire_str(
                self.benchmark_cumulative_gross_return
            ),
            "benchmark_cumulative_net_return": _wire_str(
                self.benchmark_cumulative_net_return
            ),
            "top_minus_bottom_mean_gross_return": _wire_str(
                self.top_minus_bottom_mean_gross_return
            ),
            "top_minus_bottom_mean_net_return": _wire_str(
                self.top_minus_bottom_mean_net_return
            ),
            "top_excess_net_return": _wire_str(self.top_excess_net_return),
            "top_mean_turnover": _wire_str(self.top_mean_turnover),
        }


@dataclass(frozen=True)
class TimeSeriesEventMetrics:
    """Single-asset / small-cross-section time-series directional & exact-Decimal net return metrics."""

    active_signals: int
    evaluated_periods: int
    directional_hit_rate: Decimal | None
    mean_gross_return: Decimal | None
    mean_net_return: Decimal | None
    cumulative_gross_return: Decimal | None
    cumulative_net_return: Decimal | None
    mean_turnover: Decimal | None
    total_fee_fraction: Decimal | None
    time_series_sharpe: Decimal | None
    time_series_rank_corr: Decimal | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_signals": self.active_signals,
            "evaluated_periods": self.evaluated_periods,
            "directional_hit_rate": _wire_str(self.directional_hit_rate),
            "mean_gross_return": _wire_str(self.mean_gross_return),
            "mean_net_return": _wire_str(self.mean_net_return),
            "cumulative_gross_return": _wire_str(self.cumulative_gross_return),
            "cumulative_net_return": _wire_str(self.cumulative_net_return),
            "mean_turnover": _wire_str(self.mean_turnover),
            "total_fee_fraction": _wire_str(self.total_fee_fraction),
            "time_series_sharpe": _wire_str(self.time_series_sharpe),
            "time_series_rank_corr": _wire_str(self.time_series_rank_corr),
        }


@dataclass(frozen=True)
class SubWindowSegmentMetric:
    """Directional / IC performance summary inside one chronological sub-window or market regime."""

    label: str
    bar_count: int
    metric_kind: str
    mean_metric: Decimal | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "bar_count": self.bar_count,
            "metric_kind": self.metric_kind,
            "mean_metric": _wire_str(self.mean_metric),
        }


@dataclass(frozen=True)
class RegimeStabilityMetrics:
    """Chronological sub-window and market-regime stability diagnostics."""

    metric_kind: str
    sub_windows: tuple[SubWindowSegmentMetric, ...]
    regimes: tuple[SubWindowSegmentMetric, ...]
    positive_subwindow_ratio: Decimal | None
    sign_consistency_ratio: Decimal | None
    min_subwindow_metric: Decimal | None
    max_subwindow_metric: Decimal | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_kind": self.metric_kind,
            "sub_windows": [s.to_dict() for s in self.sub_windows],
            "regimes": [r.to_dict() for r in self.regimes],
            "positive_subwindow_ratio": _wire_str(self.positive_subwindow_ratio),
            "sign_consistency_ratio": _wire_str(self.sign_consistency_ratio),
            "min_subwindow_metric": _wire_str(self.min_subwindow_metric),
            "max_subwindow_metric": _wire_str(self.max_subwindow_metric),
        }


@dataclass(frozen=True)
class FactorCandidateEvaluation:
    """Verified evaluation result and versioned ObjectRef outputs for one valid candidate."""

    candidate_id: str
    candidate_definition: FactorDefinitionVersion
    parameter_instance: FactorParameterInstance
    observation_snapshot: FactorObservationSnapshot
    panel_values: Mapping[str, tuple[Decimal | None, ...]]
    evaluation_mode: str
    ic_applicability: str
    coverage_ratio: Decimal
    scored_observations: int
    eligible_observations: int
    warmup_bars: int
    post_warmup_bars: int
    valid_ic_sessions: int
    cross_sectional_ic: Decimal | None
    cross_sectional_rank_ic: Decimal | None
    cross_sectional_icir: Decimal | None
    cross_sectional_rank_icir: Decimal | None
    mean_turnover: Decimal | None
    portfolio_metrics: CrossSectionalPortfolioMetrics | None
    time_series_metrics: TimeSeriesEventMetrics | None
    stability_metrics: RegimeStabilityMetrics
    spotcheck_max_abs_diff: Decimal
    spotcheck_cells: int
    review_state: str = "candidate"
    verification_state: str = "independent_recomputed"
    trading_enabled: bool = False

    def __post_init__(self) -> None:
        if self.evaluation_mode not in EVALUATION_MODES:
            raise MatrixFactorMiningError(
                f"Unsupported evaluation_mode {self.evaluation_mode!r}"
            )
        if self.ic_applicability not in IC_APPLICABILITY_CODES:
            raise MatrixFactorMiningError(
                f"Unsupported ic_applicability {self.ic_applicability!r}"
            )
        if self.ic_applicability != "applicable" and any(
            v is not None
            for v in (
                self.cross_sectional_ic,
                self.cross_sectional_rank_ic,
                self.cross_sectional_icir,
                self.cross_sectional_rank_icir,
            )
        ):
            raise MatrixFactorMiningError(
                f"cross_sectional_ic must be strictly None when ic_applicability={self.ic_applicability!r}"
            )
        if self.review_state != "candidate":
            raise MatrixFactorMiningError(
                "Mined factor candidates must remain review_state='candidate'"
            )
        if self.verification_state != "independent_recomputed":
            raise MatrixFactorMiningError(
                "Mined factor candidates must carry verification_state='independent_recomputed'"
            )
        if self.trading_enabled is not False:
            raise MatrixFactorMiningError(
                "Batch factor mining must never auto-enable trading"
            )

    @property
    def definition_ref(self) -> ObjectRef:
        return self.candidate_definition.envelope.ref

    @property
    def panel_ref(self) -> ObjectRef:
        return self.observation_snapshot.envelope.ref

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": self.candidate_id,
            "definition_ref": self.definition_ref.to_dict(),
            "parameter_instance_digest": self.parameter_instance.instance_digest,
            "panel_ref": self.panel_ref.to_dict(),
            "observation_snapshot": self.observation_snapshot.to_dict(),
            "evaluation_mode": self.evaluation_mode,
            "ic_applicability": self.ic_applicability,
            "coverage_ratio": _wire_str(self.coverage_ratio),
            "scored_observations": self.scored_observations,
            "eligible_observations": self.eligible_observations,
            "warmup_bars": self.warmup_bars,
            "post_warmup_bars": self.post_warmup_bars,
            "valid_ic_sessions": self.valid_ic_sessions,
            "cross_sectional_ic": _wire_str(self.cross_sectional_ic),
            "cross_sectional_rank_ic": _wire_str(self.cross_sectional_rank_ic),
            "cross_sectional_icir": _wire_str(self.cross_sectional_icir),
            "cross_sectional_rank_icir": _wire_str(self.cross_sectional_rank_icir),
            "mean_turnover": _wire_str(self.mean_turnover),
            "portfolio_metrics": (
                None
                if self.portfolio_metrics is None
                else self.portfolio_metrics.to_dict()
            ),
            "time_series_metrics": (
                None
                if self.time_series_metrics is None
                else self.time_series_metrics.to_dict()
            ),
            "stability_metrics": self.stability_metrics.to_dict(),
            "spotcheck_max_abs_diff": _wire_str(self.spotcheck_max_abs_diff),
            "spotcheck_cells": self.spotcheck_cells,
            "review_state": self.review_state,
            "verification_state": self.verification_state,
            "trading_enabled": self.trading_enabled,
        }


@dataclass(frozen=True)
class FactorCandidateFailure:
    """Structured isolation diagnostic for a failed or rejected candidate in a mining batch."""

    candidate_id: str
    failure_code: str
    message: str
    definition_ref: ObjectRef | None = None

    def __post_init__(self) -> None:
        check_object_id(self.candidate_id, field_name="candidate_id")
        if self.failure_code not in CANDIDATE_FAILURE_CODES:
            raise MatrixFactorMiningError(
                f"Unknown candidate failure_code {self.failure_code!r}"
            )
        if not isinstance(self.message, str) or not self.message.strip():
            raise MatrixFactorMiningError("Failure message must be non-empty")

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": self.candidate_id,
            "failure_code": self.failure_code,
            "message": self.message,
            "definition_ref": (
                None if self.definition_ref is None else self.definition_ref.to_dict()
            ),
        }


@dataclass(frozen=True)
class FactorMiningShardPlan:
    """Deterministic shard assignment of candidate batches."""

    shard_index: int
    total_shards: int
    plan_digest: str
    candidate_batches: tuple[tuple[FactorMiningCandidateSpec, ...], ...]


@dataclass(frozen=True)
class FactorMiningShardResult:
    """Output of executing one deterministic factor mining shard."""

    shard_index: int
    total_shards: int
    plan_digest: str
    config_digest: str
    panel_digest: str
    expected_ids: tuple[str, ...]
    evaluations: tuple[FactorCandidateEvaluation, ...]
    failures: tuple[FactorCandidateFailure, ...]
    backend_receipt: BackendExecutionReceipt


@dataclass(frozen=True)
class BatchFactorMiningReport:
    """Merged deterministic report across all shards for a batch factor DAG mining run."""

    universe_ref: ObjectRef
    dataset_refs: tuple[ObjectRef, ...]
    window_start_ns: int
    window_end_ns: int
    decision_cutoff_ns: int
    num_bars: int
    num_assets: int
    evaluations: tuple[FactorCandidateEvaluation, ...]
    failures: tuple[FactorCandidateFailure, ...]
    shard_receipts: tuple[BackendExecutionReceipt, ...]
    aggregate_receipt: BackendExecutionReceipt
    review_state: str = "candidate"
    verification_state: str = "independent_recomputed"
    schema_version: str = MATRIX_FACTOR_MINING_REPORT_SCHEMA

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "universe_ref": self.universe_ref.to_dict(),
            "dataset_refs": [r.to_dict() for r in self.dataset_refs],
            "window_start_ns": self.window_start_ns,
            "window_end_ns": self.window_end_ns,
            "decision_cutoff_ns": self.decision_cutoff_ns,
            "num_bars": self.num_bars,
            "num_assets": self.num_assets,
            "review_state": self.review_state,
            "verification_state": self.verification_state,
            "evaluations": [e.to_dict() for e in self.evaluations],
            "failures": [f.to_dict() for f in self.failures],
            "shard_receipts": [r.to_dict() for r in self.shard_receipts],
            "aggregate_receipt": self.aggregate_receipt.to_dict(),
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())


# ---------------------------------------------------------------------------
# Vectorized 2D (T x N) numpy / torch operator engine + CPU Decimal spot-check
# ---------------------------------------------------------------------------


def _panel_to_2d_floats(
    panel_map: Mapping[str, Sequence[Decimal | None]],
    asset_ids: tuple[str, ...],
    t_len: int,
) -> list[list[float]]:
    nan = float("nan")
    rows: list[list[float]] = []
    for t in range(t_len):
        row = [
            nan if panel_map[aid][t] is None else float(panel_map[aid][t])  # type: ignore[arg-type]
            for aid in asset_ids
        ]
        rows.append(row)
    return rows


def _rank_rows(np: Any, values: Any, valid: Any, counts: Any, out: Any) -> None:
    """Assign tied midranks in input order with one sort per cross-section."""
    keys = np.where(valid, values, np.inf)
    order = np.argsort(keys, axis=1)
    ordered = np.take_along_axis(keys, order, axis=1)

    # The first column always starts a new group, even across equal row boundaries.
    starts = np.ones_like(valid)
    starts[:, 1:] = ordered[:, 1:] != ordered[:, :-1]
    offsets = np.flatnonzero(starts)
    lengths = np.diff(offsets, append=values.size)
    # A run starting at column k of length n has zero-based midrank k + (n-1)/2.
    first = offsets % values.shape[1]
    doubled = np.repeat(2 * first + lengths - 1, lengths).reshape(values.shape)
    ranks = doubled / (2 * np.maximum(counts[:, None] - 1, 1))
    np.put_along_axis(out, order, ranks, axis=1)
    out[counts == 1] = 0.5
    out[~valid] = np.nan


def _eval_node_numpy(
    np_mod: Any,
    *,
    node: DagNode,
    resolved_params: Mapping[str, FactorParameter],
    tensors: Mapping[str, Any],
    t_len: int,
    n_assets: int,
    block_shape: tuple[int, int],
    missing_policy: str,
    min_valid_obs: int,
    np_dtype: Any,
) -> Any:
    op = node.op
    t_blk, a_blk = block_shape
    out = np_mod.full((t_len, n_assets), np_mod.nan, dtype=np_dtype)

    if op in TIME_SERIES_OPERATORS:
        for a0 in range(0, n_assets, a_blk):
            a1 = min(n_assets, a0 + a_blk)
            s0_full = tensors[node.args[0]][:, a0:a1]
            if op == "lag":
                p = int(resolved_params["periods"])  # type: ignore[arg-type]
                if p == 0:
                    out[:, a0:a1] = s0_full
                elif p < t_len:
                    out[p:, a0:a1] = s0_full[: t_len - p]
            elif op == "delta":
                p = int(resolved_params["periods"])  # type: ignore[arg-type]
                if p < t_len:
                    out[p:, a0:a1] = s0_full[p:] - s0_full[: t_len - p]
            elif op == "pct_change":
                p = int(resolved_params["periods"])  # type: ignore[arg-type]
                if p < t_len:
                    cur = s0_full[p:]
                    prev = s0_full[: t_len - p]
                    valid = np_mod.isfinite(cur) & np_mod.isfinite(prev) & (prev != 0.0)
                    out[p:, a0:a1] = np_mod.where(
                        valid,
                        (cur - prev) / np_mod.where(valid, prev, 1.0),
                        np_mod.nan,
                    )
            elif op in (
                "rolling_mean",
                "rolling_sum",
                "rolling_std",
                "ts_rank",
                "decay_linear",
            ):
                w = int(resolved_params["window"])  # type: ignore[arg-type]
                ddof = int(resolved_params.get("ddof", 1))  # type: ignore[arg-type]
                if t_len < w:
                    continue
                for t0 in range(w - 1, t_len, t_blk):
                    t1 = min(t_len, t0 + t_blk)
                    seg = s0_full[t0 - w + 1 : t1]
                    # Sliding window view along axis 0 -> (num_win, a_sub, w) -> transpose to (num_win, w, a_sub)
                    win = np_mod.lib.stride_tricks.sliding_window_view(
                        seg, window_shape=w, axis=0
                    )
                    # win shape in numpy is (t1 - t0, a_sub, w)
                    mask = np_mod.isfinite(win)
                    cnt = mask.sum(axis=2)
                    if missing_policy == "skip_missing_min_obs":
                        ok = cnt >= max(min_valid_obs, 1)
                    else:
                        ok = cnt == w
                    safe_win = np_mod.where(mask, win, 0.0)
                    if op == "rolling_sum":
                        res = np_mod.where(ok, safe_win.sum(axis=2), np_mod.nan)
                    elif op == "rolling_mean":
                        denom = np_mod.where(ok, cnt, 1)
                        res = np_mod.where(ok, safe_win.sum(axis=2) / denom, np_mod.nan)
                    elif op == "rolling_std":
                        ok_std = ok & (cnt > ddof)
                        denom_m = np_mod.where(ok_std, cnt, 1)
                        mean_v = safe_win.sum(axis=2) / denom_m
                        diff = np_mod.where(mask, win - mean_v[:, :, None], 0.0)
                        denom_v = np_mod.where(ok_std, cnt - ddof, 1)
                        var_v = np_mod.maximum(0.0, (diff * diff).sum(axis=2) / denom_v)
                        res = np_mod.where(ok_std, np_mod.sqrt(var_v), np_mod.nan)
                    elif op == "ts_rank":
                        last = win[:, :, -1]
                        ok_rk = ok & np_mod.isfinite(last) & (cnt >= 2)
                        less = (mask & (win < last[:, :, None])).sum(axis=2)
                        equal = (mask & (win == last[:, :, None])).sum(axis=2)
                        denom_r = np_mod.where(ok_rk, cnt - 1, 1)
                        res = np_mod.where(
                            ok_rk,
                            (less + (equal - 1.0) / 2.0) / denom_r,
                            np_mod.nan,
                        )
                    else:  # decay_linear
                        idx_w = np_mod.cumsum(mask.astype(np_dtype), axis=2) * mask
                        num = (safe_win * idx_w).sum(axis=2)
                        den = np_mod.where(ok, cnt * (cnt + 1.0) / 2.0, 1.0)
                        res = np_mod.where(ok, num / den, np_mod.nan)
                    out[t0:t1, a0:a1] = res.astype(np_dtype, copy=False)
            elif op == "ema":
                span = int(resolved_params["span"])  # type: ignore[arg-type]
                alpha = 2.0 / (span + 1.0)
                one_minus = 1.0 - alpha
                state = np_mod.full((a1 - a0,), np_mod.nan, dtype=np_dtype)
                for t in range(t_len):
                    row = s0_full[t]
                    fin = np_mod.isfinite(row)
                    init_mask = fin & ~np_mod.isfinite(state)
                    upd_mask = fin & np_mod.isfinite(state)
                    next_state = state.copy()
                    next_state = np_mod.where(init_mask, row, next_state)
                    next_state = np_mod.where(
                        upd_mask, alpha * row + one_minus * state, next_state
                    )
                    if missing_policy == "propagate_null":
                        next_state = np_mod.where(fin, next_state, np_mod.nan)
                    state = next_state
                    out[t, a0:a1] = np_mod.where(fin, state, np_mod.nan)
            elif op == "vwap_ratio":
                w = int(resolved_params.get("window", 1))  # type: ignore[arg-type]
                if t_len < w:
                    continue
                if len(node.args) == 2:
                    sv = tensors[node.args[1]][:, a0:a1]
                    win_v = np_mod.lib.stride_tricks.sliding_window_view(
                        sv, window_shape=w, axis=0
                    )
                    m_v = np_mod.isfinite(win_v)
                    c_v = m_v.sum(axis=2)
                    ok = (
                        (c_v >= max(min_valid_obs, 1))
                        if missing_policy == "skip_missing_min_obs"
                        else (c_v == w)
                    )
                    mean_vwap = np_mod.where(m_v, win_v, 0.0).sum(
                        axis=2
                    ) / np_mod.where(ok, c_v, 1)
                    px = s0_full[w - 1 :]
                    valid = ok & np_mod.isfinite(px) & (mean_vwap != 0.0)
                    out[w - 1 :, a0:a1] = np_mod.where(
                        valid, px / np_mod.where(valid, mean_vwap, 1.0), np_mod.nan
                    )
                else:
                    sa = tensors[node.args[1]][:, a0:a1]
                    svol = tensors[node.args[2]][:, a0:a1]
                    win_a = np_mod.lib.stride_tricks.sliding_window_view(
                        sa, window_shape=w, axis=0
                    )
                    win_vol = np_mod.lib.stride_tricks.sliding_window_view(
                        svol, window_shape=w, axis=0
                    )
                    paired = np_mod.isfinite(win_a) & np_mod.isfinite(win_vol)
                    needed = (
                        max(1, min_valid_obs)
                        if missing_policy == "skip_missing_min_obs"
                        else w
                    )
                    ok = paired.sum(axis=2) >= needed
                    sum_amt = np_mod.where(paired, win_a, 0.0).sum(axis=2)
                    sum_vol = np_mod.where(paired, win_vol, 0.0).sum(axis=2)
                    valid_vol = ok & (sum_vol > 0.0)
                    vwap = np_mod.where(
                        valid_vol,
                        sum_amt / np_mod.where(valid_vol, sum_vol, 1.0),
                        np_mod.nan,
                    )
                    px = s0_full[w - 1 :]
                    valid = valid_vol & np_mod.isfinite(px) & (vwap != 0.0)
                    out[w - 1 :, a0:a1] = np_mod.where(
                        valid, px / np_mod.where(valid, vwap, 1.0), np_mod.nan
                    )
        return out

    if op in CROSS_SECTIONAL_OPERATORS:
        s0 = tensors[node.args[0]]
        for t0 in range(0, t_len, t_blk):
            t1 = min(t_len, t0 + t_blk)
            blk = s0[t0:t1]
            mask = np_mod.isfinite(blk)
            m = mask.sum(axis=1)
            if op == "cs_rank":
                _rank_rows(np_mod, blk, mask, m, out[t0:t1])
            elif op == "cs_zscore":
                ddof = int(resolved_params.get("ddof", 1))  # type: ignore[arg-type]
                ok = m > ddof
                safe = np_mod.where(mask, blk, 0.0)
                mean_v = safe.sum(axis=1) / np_mod.where(ok, m, 1.0)
                diff = np_mod.where(mask, blk - mean_v[:, None], 0.0)
                std_v = np_mod.sqrt(
                    np_mod.maximum(
                        0.0, (diff * diff).sum(axis=1) / np_mod.where(ok, m - ddof, 1.0)
                    )
                )
                valid = mask & ok[:, None] & (std_v[:, None] > 0.0)
                out[t0:t1] = np_mod.where(
                    valid,
                    (blk - mean_v[:, None]) / np_mod.where(valid, std_v[:, None], 1.0),
                    np_mod.nan,
                )
            elif op == "winsorize":
                low_q = float(
                    parse_exact_decimal(
                        resolved_params.get("lower_q", Decimal("0.01")),
                        field_name="lower_q",
                        allow_negative=False,
                        allow_zero=True,
                    )
                )
                high_q = float(
                    parse_exact_decimal(
                        resolved_params.get("upper_q", Decimal("0.99")),
                        field_name="upper_q",
                        allow_negative=False,
                        allow_zero=False,
                    )
                )
                for idx_local in range(t1 - t0):
                    row = blk[idx_local]
                    fin = np_mod.isfinite(row)
                    cnt = int(fin.sum())
                    if cnt == 0:
                        continue
                    sv = np_mod.sort(row[fin])
                    lo_pos = low_q * (cnt - 1)
                    hi_pos = high_q * (cnt - 1)
                    lo_i, hi_i = int(lo_pos), int(hi_pos)
                    lo_f, hi_f = lo_pos - lo_i, hi_pos - hi_i
                    lo_b = (
                        sv[lo_i]
                        if lo_i + 1 >= cnt
                        else sv[lo_i] + lo_f * (sv[lo_i + 1] - sv[lo_i])
                    )
                    hi_b = (
                        sv[hi_i]
                        if hi_i + 1 >= cnt
                        else sv[hi_i] + hi_f * (sv[hi_i + 1] - sv[hi_i])
                    )
                    out[t0 + idx_local] = np_mod.where(
                        fin, np_mod.clip(row, lo_b, hi_b), np_mod.nan
                    )
            elif op == "neutralize":
                add_intercept = bool(resolved_params.get("add_intercept", True))
                xs_full = [tensors[arg][t0:t1] for arg in node.args[1:]]
                for idx_local in range(t1 - t0):
                    yv = blk[idx_local]
                    fin = np_mod.isfinite(yv)
                    for xm in xs_full:
                        fin = fin & np_mod.isfinite(xm[idx_local])
                    cnt = int(fin.sum())
                    cols = (1 if add_intercept else 0) + len(xs_full)
                    if cnt <= cols:
                        continue
                    y_sub = yv[fin].astype(np_mod.float64)
                    x_cols = (
                        [np_mod.ones(cnt, dtype=np_mod.float64)]
                        if add_intercept
                        else []
                    ) + [xm[idx_local][fin].astype(np_mod.float64) for xm in xs_full]
                    x_mat = np_mod.column_stack(x_cols)
                    xtx = x_mat.T @ x_mat
                    xty = x_mat.T @ y_sub
                    if abs(float(np_mod.linalg.det(xtx))) <= 1e-24:
                        continue
                    try:
                        beta = np_mod.linalg.solve(xtx, xty)
                    except np_mod.linalg.LinAlgError:
                        continue
                    resid = y_sub - (x_mat @ beta)
                    out[t0 + idx_local, fin] = resid.astype(np_dtype, copy=False)
        return out

    # Elementwise conditioning and arithmetic in (time_block, asset_block) tiles.
    for t0 in range(0, t_len, t_blk):
        t1 = min(t_len, t0 + t_blk)
        for a0 in range(0, n_assets, a_blk):
            a1 = min(n_assets, a0 + a_blk)
            s0 = tensors[node.args[0]][t0:t1, a0:a1]
            if op == "clip":
                low_raw = resolved_params.get("low")
                high_raw = resolved_params.get("high")
                res = s0.copy()
                if low_raw is not None:
                    lo_v = float(
                        parse_exact_decimal(
                            low_raw,
                            field_name="low",
                            allow_negative=True,
                            allow_zero=True,
                        )
                    )
                    res = np_mod.where(
                        np_mod.isfinite(res), np_mod.maximum(res, lo_v), np_mod.nan
                    )
                if high_raw is not None:
                    hi_v = float(
                        parse_exact_decimal(
                            high_raw,
                            field_name="high",
                            allow_negative=True,
                            allow_zero=True,
                        )
                    )
                    res = np_mod.where(
                        np_mod.isfinite(res), np_mod.minimum(res, hi_v), np_mod.nan
                    )
                out[t0:t1, a0:a1] = res
            elif op == "where_regime":
                thr = float(
                    parse_exact_decimal(
                        resolved_params.get("threshold", _ZERO),
                        field_name="threshold",
                        allow_negative=True,
                        allow_zero=True,
                    )
                )
                tr = tensors[node.args[1]][t0:t1, a0:a1]
                fa = tensors[node.args[2]][t0:t1, a0:a1]
                out[t0:t1, a0:a1] = np_mod.where(
                    np_mod.isfinite(s0), np_mod.where(s0 > thr, tr, fa), np_mod.nan
                )
            elif op in ("add", "sub", "mul", "safe_div"):
                sb = tensors[node.args[1]][t0:t1, a0:a1]
                fin = np_mod.isfinite(s0) & np_mod.isfinite(sb)
                if op == "add":
                    out[t0:t1, a0:a1] = np_mod.where(fin, s0 + sb, np_mod.nan)
                elif op == "sub":
                    out[t0:t1, a0:a1] = np_mod.where(fin, s0 - sb, np_mod.nan)
                elif op == "mul":
                    out[t0:t1, a0:a1] = np_mod.where(fin, s0 * sb, np_mod.nan)
                else:
                    eps = float(
                        parse_exact_decimal(
                            resolved_params.get("eps", _ZERO),
                            field_name="eps",
                            allow_negative=False,
                            allow_zero=True,
                        )
                    )
                    ok = fin & (np_mod.abs(sb) > eps)
                    out[t0:t1, a0:a1] = np_mod.where(
                        ok, s0 / np_mod.where(ok, sb, 1.0), np_mod.nan
                    )
            elif op == "abs":
                out[t0:t1, a0:a1] = np_mod.where(
                    np_mod.isfinite(s0), np_mod.abs(s0), np_mod.nan
                )
            elif op == "log1p":
                ok = np_mod.isfinite(s0) & (s0 > -1.0)
                out[t0:t1, a0:a1] = np_mod.where(
                    ok, np_mod.log1p(np_mod.where(ok, s0, 0.0)), np_mod.nan
                )
            elif op == "sign":
                out[t0:t1, a0:a1] = np_mod.where(
                    np_mod.isfinite(s0), np_mod.sign(s0), np_mod.nan
                )
    return out


def _evaluate_instance_vectorized(
    instance: FactorParameterInstance,
    inputs_by_alias: Mapping[str, Mapping[str, Sequence[Decimal | None]]],
    *,
    asset_ids: tuple[str, ...],
    t_len: int,
    actual_backend: str,
    compute_dtype: str,
    block_shape: tuple[int, int],
    operators: Operators | None = None,
) -> tuple[dict[str, tuple[Decimal | None, ...]], int]:
    """Run a complete supported DAG on-device or identify the actual host fallback."""
    log = operators if operators is not None else Operators()
    nodes = instance.definition.nodes
    want_tensor = actual_backend in ("torch_cpu", "torch_cuda")
    supported = all(node.op in TORCH_DAG_OPS for node in nodes)
    device_path = want_tensor and supported
    np_mod = None if device_path else _try_import_optional("numpy")
    if want_tensor and not supported:
        log.fallbacks.add("unsupported_tensor_dag")
        if np_mod is None:
            log.fallbacks.add("numpy_unavailable")
            with log.stage("dag_decimal"):
                raw = instance.evaluate_panel(
                    inputs_by_alias, timestamps_ns=tuple(range(1, t_len + 1))
                )
            for node in nodes:
                log.record("decimal_exact", node.op)
            return {
                aid: tuple(_quantize_wire(v) for v in raw[aid]) for aid in asset_ids
            }, 0
    if not device_path and (
        np_mod is None or not (want_tensor or actual_backend == "numpy")
    ):
        raise MatrixFactorMiningError("unavailable vectorized backend")
    with log.stage("feature_prepare"):
        host = {
            alias: _panel_to_2d_floats(values, asset_ids, t_len)
            for alias, values in inputs_by_alias.items()
        }
    tensors: dict[str, Any]
    cuda = None
    torch_mod: Any = None
    if device_path:
        torch_mod = _try_import_optional("torch")
        if torch_mod is None:
            raise MatrixFactorMiningError("torch backend unavailable")
        device = torch_mod.device("cuda" if actual_backend == "torch_cuda" else "cpu")
        if actual_backend == "torch_cuda":
            cuda = torch_mod.cuda
            cuda.reset_peak_memory_stats(device)
        dtype = torch_mod.float32 if compute_dtype == "float32" else torch_mod.float64
        with log.stage("tensor_prepare"):
            tensors = {
                alias: torch_mod.tensor(v, dtype=dtype, device="cpu")
                for alias, v in host.items()
            }
        if cuda is not None:
            with log.stage("host_to_device", cuda=cuda):
                tensors = {k: v.to(device) for k, v in tensors.items()}
    else:
        assert np_mod is not None
        dtype = np_mod.float32 if compute_dtype == "float32" else np_mod.float64
        with log.stage("array_prepare"):
            tensors = {
                alias: np_mod.asarray(v, dtype=dtype) for alias, v in host.items()
            }
    del host

    # Every panel shares the output shape and dtype. Count each result while its
    # operands are still live, before the iterator releases their last uses.
    peak_panels = len(tensors)
    for node in instance.definition._nodes_releasing_panels(tensors):
        resolved = instance.definition._resolve_node_params(
            node, instance.parameter_values
        )
        with log.stage("dag_" + node.op, cuda=cuda):
            if device_path:
                result = tensor_node(
                    torch_mod,
                    tensors[node.args[0]],
                    node.op,
                    resolved,
                    block_shape,
                    instance.definition.missing_policy,
                    instance.definition.min_valid_obs,
                )
                if result.device.type != device.type:
                    raise MatrixFactorMiningError("unexpected tensor device")
            else:
                result = _eval_node_numpy(
                    np_mod,
                    node=node,
                    resolved_params=resolved,
                    tensors=tensors,
                    t_len=t_len,
                    n_assets=len(asset_ids),
                    block_shape=block_shape,
                    missing_policy=instance.definition.missing_policy,
                    min_valid_obs=instance.definition.min_valid_obs,
                    np_dtype=dtype,
                )
            tensors[node.node_id] = result
            del result
            peak_panels = max(peak_panels, len(tensors))
        log.record(actual_backend if device_path else "numpy", node.op)

    output = tensors[instance.definition.output_node]
    if cuda is not None:
        with log.stage("device_to_host", cuda=cuda):
            output = output.detach().cpu()
        device_bytes = int(cuda.max_memory_allocated())
    elif device_path:
        device_bytes = peak_panels * int(output.numel() * output.element_size())
    else:
        device_bytes = peak_panels * int(output.nbytes)
    with log.stage("dag_result"):
        rows = output.tolist()
        warmup = min(instance.warmup_bars, t_len)
        # Keep rounding flags private to this result without entering two
        # separate Decimal contexts for every output cell.
        wire_context = RESEARCH_CONTEXT.copy()
        values = {
            aid: tuple(
                None if t < warmup else _float_to_decimal(rows[t][i], wire_context)
                for t in range(t_len)
            )
            for i, aid in enumerate(asset_ids)
        }
    return values, device_bytes


def _spotcheck_candidate_panel(
    *,
    candidate_id: str,
    instance: FactorParameterInstance,
    inputs_by_alias: Mapping[str, Mapping[str, Sequence[Decimal | None]]],
    timestamps_ns: tuple[int, ...],
    asset_ids: tuple[str, ...],
    candidate_panel: Mapping[str, tuple[Decimal | None, ...]],
    seed: int,
    spotcheck_fraction: Decimal,
    min_spotcheck_cells: int,
) -> tuple[Decimal, int]:
    """Deterministically spot-check vectorized candidate output against 34-digit CPU Decimal reference."""
    # Sampling flat row-major positions preserves the seeded draw without
    # allocating a Python tuple per cell, including for a complete check.
    width = len(asset_ids)
    all_cells = range((len(timestamps_ns) - instance.warmup_bars) * width)
    if not all_cells:
        return (_ZERO, 0)

    seed_bytes = sha256(f"{seed}:{candidate_id}".encode("utf-8")).digest()
    rng = random.Random(int.from_bytes(seed_bytes[:8], "big"))
    target_count = max(
        min_spotcheck_cells,
        int(math.ceil(len(all_cells) * float(spotcheck_fraction))),
    )
    sample_cells = (
        all_cells
        if target_count >= len(all_cells)
        else rng.sample(all_cells, target_count)
    )

    ref_panel = instance.evaluate_panel(inputs_by_alias, timestamps_ns=timestamps_ns)
    max_diff = _ZERO
    ctx = RESEARCH_CONTEXT
    for position in sample_cells:
        row, column = divmod(position, width)
        t_idx = row + instance.warmup_bars
        aid = asset_ids[column]
        vec_val = candidate_panel[aid][t_idx]
        ref_val = ref_panel[aid][t_idx]
        if vec_val is None and ref_val is None:
            continue
        if (vec_val is None) != (ref_val is None):
            raise SpotcheckToleranceError(
                f"Candidate {candidate_id!r} null/finite mismatch at t={t_idx}, asset={aid!r}: "
                f"vectorized={vec_val!r} vs decimal_ref={ref_val!r}"
            )
        assert vec_val is not None and ref_val is not None
        diff = abs(ctx.subtract(vec_val, ref_val))
        if diff > max_diff:
            max_diff = diff
    return (_quantize_wire(max_diff) or _ZERO, len(sample_cells))


# ---------------------------------------------------------------------------
# Portfolio, Time-Series, and Stability Metric Evaluators (Exact Decimal)
# ---------------------------------------------------------------------------


def _equal_weights(assets: Sequence[str]) -> dict[str, Decimal]:
    ordered = sorted(assets)
    if not ordered:
        return {}
    with localcontext(RESEARCH_CONTEXT):
        w = _ONE / Decimal(len(ordered))
        weights = {aid: w for aid in ordered}
        weights[ordered[-1]] += _ONE - sum(weights.values(), _ZERO)
    return weights


def _quantile_groups(
    scores_at_t: Mapping[str, Decimal], quantiles: int
) -> list[dict[str, Decimal]]:
    if len(scores_at_t) < quantiles:
        return [{} for _ in range(quantiles)]
    ordered = sorted(scores_at_t.keys(), key=lambda aid: (scores_at_t[aid], aid))
    q_size, rem = divmod(len(ordered), quantiles)
    groups: list[dict[str, Decimal]] = []
    start = 0
    for idx in range(quantiles):
        end = start + q_size + (1 if idx < rem else 0)
        groups.append(_equal_weights(ordered[start:end]))
        start = end
    return groups


def _step_portfolio(
    target: Mapping[str, Decimal],
    prior: Mapping[str, Decimal] | None,
    fwd_returns: Mapping[str, Decimal],
    cost_bps: Decimal,
) -> tuple[
    Decimal | None,
    Decimal | None,
    Decimal | None,
    Decimal | None,
    dict[str, Decimal] | None,
]:
    """Return (gross, net, turnover, fee, drifted_weights) in exact 34-digit Decimal."""
    with localcontext(RESEARCH_CONTEXT):
        gross: Decimal | None = None
        if not target:
            gross = _ZERO
        elif all(aid in fwd_returns for aid in target):
            gross = mean(fwd_returns[aid] for aid in target)

        turnover: Decimal | None = None
        fee: Decimal | None = None
        if prior is not None:
            turnover = sum(
                (
                    abs(target.get(aid, _ZERO) - prior.get(aid, _ZERO))
                    for aid in sorted(set(target) | set(prior))
                ),
                _ZERO,
            )
            fee = turnover * cost_bps / _TEN_THOUSAND
            if fee >= _ONE:
                raise MatrixFactorMiningError(
                    "Modeled transaction cost exhausts portfolio equity"
                )
        net: Decimal | None = None
        if gross is not None and fee is not None:
            net = gross if fee == _ZERO else (_ONE + gross) * (_ONE - fee) - _ONE

        drifted: dict[str, Decimal] | None = None
        if gross is not None and (_ONE + gross) != _ZERO:
            growth = _ONE + gross
            drifted = {
                aid: w * (_ONE + fwd_returns[aid]) / growth
                for aid, w in target.items()
                if aid in fwd_returns
            }
        return (gross, net, turnover, fee, drifted)


def _compound_returns(series: Sequence[Decimal]) -> Decimal | None:
    if not series:
        return None
    with localcontext(RESEARCH_CONTEXT):
        growth = _ONE
        for r in series:
            growth *= _ONE + r
            if growth <= _ZERO:
                break
        return growth - _ONE


def _evaluate_cross_sectional_portfolios(
    *,
    panel_values: Mapping[str, tuple[Decimal | None, ...]],
    close_prices: Mapping[str, tuple[Decimal | None, ...]],
    asset_ids: tuple[str, ...],
    start_bar: int,
    t_len: int,
    horizon: int,
    quantile_count: int,
    cost_bps: Decimal,
) -> CrossSectionalPortfolioMetrics:
    eff_q = min(quantile_count, len(asset_ids))
    prior_q: list[dict[str, Decimal] | None] = [{} for _ in range(eff_q)]
    prior_bm: dict[str, Decimal] | None = {}

    q_gross: list[list[Decimal]] = [[] for _ in range(eff_q)]
    q_net: list[list[Decimal]] = [[] for _ in range(eff_q)]
    q_turn: list[list[Decimal]] = [[] for _ in range(eff_q)]
    q_fee: list[list[Decimal]] = [[] for _ in range(eff_q)]
    bm_gross: list[Decimal] = []
    bm_net: list[Decimal] = []
    ls_gross: list[Decimal] = []
    ls_net: list[Decimal] = []

    step = max(1, horizon)
    for t in range(start_bar, t_len - horizon, step):
        fwd: dict[str, Decimal] = {}
        scores_t: dict[str, Decimal] = {}
        with localcontext(RESEARCH_CONTEXT):
            for aid in asset_ids:
                c0 = close_prices[aid][t]
                c1 = close_prices[aid][t + horizon]
                if c0 is not None and c0 > _ZERO:
                    if c1 is not None:
                        fwd[aid] = c1 / c0 - _ONE
                    sc = panel_values[aid][t]
                    if sc is not None:
                        scores_t[aid] = sc

        groups = _quantile_groups(scores_t, eff_q)
        period_q_gross: list[Decimal | None] = []
        period_q_net: list[Decimal | None] = []
        period_q_fee: list[Decimal | None] = []
        for qi in range(eff_q):
            g, n_ret, turn, fee, drifted = _step_portfolio(
                groups[qi], prior_q[qi], fwd, cost_bps
            )
            prior_q[qi] = drifted
            period_q_gross.append(g)
            period_q_net.append(n_ret)
            period_q_fee.append(fee)
            if g is not None:
                q_gross[qi].append(g)
            if n_ret is not None:
                q_net[qi].append(n_ret)
            if turn is not None:
                q_turn[qi].append(turn)
            if fee is not None:
                q_fee[qi].append(fee)

        bm_target = _equal_weights(
            tuple(a for a in asset_ids if close_prices[a][t] is not None)
        )
        bg, bn, _, _, bm_drifted = _step_portfolio(bm_target, prior_bm, fwd, cost_bps)
        prior_bm = bm_drifted
        if bg is not None:
            bm_gross.append(bg)
        if bn is not None:
            bm_net.append(bn)

        if (
            scores_t
            and len(scores_t) >= eff_q
            and period_q_gross[-1] is not None
            and period_q_gross[0] is not None
        ):
            with localcontext(RESEARCH_CONTEXT):
                sp_g = period_q_gross[-1] - period_q_gross[0]
                ls_gross.append(sp_g)
                fee_top = period_q_fee[-1] or _ZERO
                fee_bot = period_q_fee[0] or _ZERO
                ls_net.append(sp_g - fee_top - fee_bot)

    summaries: list[QuantileGroupSummary] = []
    with localcontext(RESEARCH_CONTEXT):
        for qi in range(eff_q):
            summaries.append(
                QuantileGroupSummary(
                    quantile_index=qi + 1,
                    periods=len(q_net[qi]),
                    cumulative_gross_return=_compound_returns(q_gross[qi]),
                    cumulative_net_return=_compound_returns(q_net[qi]),
                    mean_gross_return=mean(q_gross[qi]) if q_gross[qi] else None,
                    mean_net_return=mean(q_net[qi]) if q_net[qi] else None,
                    mean_turnover=mean(q_turn[qi]) if q_turn[qi] else None,
                    total_fee_fraction=(sum(q_fee[qi], _ZERO) if q_fee[qi] else None),
                )
            )
        bm_cum_g = _compound_returns(bm_gross)
        bm_cum_n = _compound_returns(bm_net)
        top_cum_n = summaries[-1].cumulative_net_return
        top_excess = (
            top_cum_n - bm_cum_n
            if top_cum_n is not None and bm_cum_n is not None
            else None
        )
        return CrossSectionalPortfolioMetrics(
            quantile_count=eff_q,
            cost_bps=cost_bps,
            quantiles=tuple(summaries),
            benchmark_cumulative_gross_return=bm_cum_g,
            benchmark_cumulative_net_return=bm_cum_n,
            top_minus_bottom_mean_gross_return=(mean(ls_gross) if ls_gross else None),
            top_minus_bottom_mean_net_return=(mean(ls_net) if ls_net else None),
            top_excess_net_return=top_excess,
            top_mean_turnover=summaries[-1].mean_turnover,
        )


def _evaluate_time_series_events(
    *,
    panel_values: Mapping[str, tuple[Decimal | None, ...]],
    close_prices: Mapping[str, tuple[Decimal | None, ...]],
    asset_ids: tuple[str, ...],
    start_bar: int,
    t_len: int,
    horizon: int,
    cost_bps: Decimal,
) -> tuple[TimeSeriesEventMetrics, dict[int, Decimal]]:
    """Compute exact-Decimal directional & net-return metrics for N==1 or N < min_cross_section."""
    periods: dict[int, list[tuple[Decimal, Decimal, Decimal, Decimal]]] = {}
    paired_scores: list[Decimal] = []
    paired_fwd: list[Decimal] = []

    hits = 0
    active_signals = 0

    step = max(1, horizon)
    with localcontext(RESEARCH_CONTEXT):
        for aid in asset_ids:
            prior_pos = _ZERO
            for t in range(start_bar, t_len - horizon, step):
                sc = panel_values[aid][t]
                c0 = close_prices[aid][t]
                c1 = close_prices[aid][t + horizon]
                if c0 is None or c1 is None or c0 <= _ZERO:
                    continue
                fwd_ret = (c1 - c0) / c0
                if sc is None:
                    pos = _ZERO
                else:
                    paired_scores.append(sc)
                    paired_fwd.append(fwd_ret)
                    pos = (
                        _ONE if sc > _ZERO else (Decimal("-1") if sc < _ZERO else _ZERO)
                    )

                turnover = abs(pos - prior_pos)
                prior_pos = pos
                fee = turnover * cost_bps / _TEN_THOUSAND
                if fee >= _ONE:
                    raise MatrixFactorMiningError(
                        "Modeled transaction cost exhausts time-series equity"
                    )
                gross = pos * fwd_ret
                net = gross if fee == _ZERO else (_ONE + gross) * (_ONE - fee) - _ONE

                # Event directional hit follows docs/math-index.md exact net profit N > 0:
                if pos != _ZERO:
                    active_signals += 1
                    if net_amount(c0, c1, int(pos), cost_bps) > _ZERO:
                        hits += 1
                periods.setdefault(t, []).append((gross, net, turnover, fee))
        gross_list, net_list, turn_list, fee_list = [], [], [], []
        bar_means = {}
        for t, samples in sorted(periods.items()):
            gross, net, turnover, fee = (
                mean(col) for col in zip(*samples, strict=True)
            )
            gross_list.append(gross)
            net_list.append(net)
            turn_list.append(turnover)
            fee_list.append(fee)
            bar_means[t] = net
            if net <= -_ONE:
                break

        hit_rate = (
            Decimal(hits) / Decimal(active_signals) if active_signals > 0 else None
        )
        ts_sharpe: Decimal | None = None
        if len(net_list) >= 2:
            sd = stdev(net_list)
            if sd > _ZERO:
                ts_sharpe = mean(net_list) / sd * TRADING_DAYS.sqrt()
        ts_rk = (
            rank_correlation(paired_scores, paired_fwd)
            if len(paired_scores) >= 2
            else None
        )
        metrics = TimeSeriesEventMetrics(
            active_signals=active_signals,
            evaluated_periods=len(net_list),
            directional_hit_rate=hit_rate,
            mean_gross_return=mean(gross_list) if gross_list else None,
            mean_net_return=mean(net_list) if net_list else None,
            cumulative_gross_return=_compound_returns(gross_list),
            cumulative_net_return=_compound_returns(net_list),
            mean_turnover=mean(turn_list) if turn_list else None,
            total_fee_fraction=sum(fee_list, _ZERO) if fee_list else None,
            time_series_sharpe=ts_sharpe,
            time_series_rank_corr=ts_rk,
        )
        return (metrics, bar_means)


def _derive_regime_labels(panel: MatrixPanelInput) -> tuple[str, ...]:
    """Derive deterministic 'low_vol' / 'high_vol' bar labels when explicit regimes are omitted."""
    if panel.regime_labels is not None:
        return panel.regime_labels
    t_len = panel.num_bars
    abs_rets: list[Decimal] = [_ZERO] * t_len
    with localcontext(RESEARCH_CONTEXT):
        for t in range(1, t_len):
            vals: list[Decimal] = []
            for aid in panel.asset_ids:
                c0 = panel.close_prices[aid][t - 1]
                c1 = panel.close_prices[aid][t]
                if c0 is not None and c1 is not None and c0 > _ZERO:
                    vals.append(abs((c1 - c0) / c0))
            abs_rets[t] = mean(vals) if vals else _ZERO
        sorted_abs = sorted(abs_rets[1:])
        median_vol = sorted_abs[len(sorted_abs) // 2] if sorted_abs else _ZERO
    return tuple(
        "high_vol" if abs_rets[t] > median_vol else "low_vol" for t in range(t_len)
    )


def _compute_stability_metrics(
    *,
    metric_by_bar: Mapping[int, Decimal],
    metric_kind: str,
    post_warmup_bars: Sequence[int],
    regime_labels: tuple[str, ...],
    sub_window_count: int,
) -> RegimeStabilityMetrics:
    total = len(post_warmup_bars)
    eff_sub = min(max(1, sub_window_count), max(1, total))
    chunk, rem = divmod(total, eff_sub)

    sub_metrics: list[SubWindowSegmentMetric] = []
    observed_means: list[Decimal] = []
    start = 0
    with localcontext(RESEARCH_CONTEXT):
        for idx in range(eff_sub):
            end = start + chunk + (1 if idx < rem else 0)
            bars_slice = post_warmup_bars[start:end]
            start = end
            vals = [metric_by_bar[b] for b in bars_slice if b in metric_by_bar]
            m_val = mean(vals) if vals else None
            if m_val is not None:
                observed_means.append(m_val)
            sub_metrics.append(
                SubWindowSegmentMetric(
                    label=f"subwindow_{idx + 1}",
                    bar_count=len(bars_slice),
                    metric_kind=metric_kind,
                    mean_metric=m_val,
                )
            )

        by_reg_bars: dict[str, list[int]] = {}
        for b in post_warmup_bars:
            by_reg_bars.setdefault(regime_labels[b], []).append(b)
        reg_metrics: list[SubWindowSegmentMetric] = []
        for lbl in sorted(by_reg_bars):
            r_bars = by_reg_bars[lbl]
            r_vals = [metric_by_bar[b] for b in r_bars if b in metric_by_bar]
            reg_metrics.append(
                SubWindowSegmentMetric(
                    label=lbl,
                    bar_count=len(r_bars),
                    metric_kind=metric_kind,
                    mean_metric=mean(r_vals) if r_vals else None,
                )
            )

        pos_ratio: Decimal | None = None
        sign_consistency: Decimal | None = None
        min_m: Decimal | None = None
        max_m: Decimal | None = None
        if observed_means:
            pos_cnt = sum(1 for v in observed_means if v > _ZERO)
            neg_cnt = sum(1 for v in observed_means if v < _ZERO)
            n_obs = Decimal(len(observed_means))
            pos_ratio = Decimal(pos_cnt) / n_obs
            sign_consistency = Decimal(max(pos_cnt, neg_cnt)) / n_obs
            min_m = min(observed_means)
            max_m = max(observed_means)

    return RegimeStabilityMetrics(
        metric_kind=metric_kind,
        sub_windows=tuple(sub_metrics),
        regimes=tuple(reg_metrics),
        positive_subwindow_ratio=pos_ratio,
        sign_consistency_ratio=sign_consistency,
        min_subwindow_metric=min_m,
        max_subwindow_metric=max_m,
    )


# ---------------------------------------------------------------------------
# Single-candidate evaluation with structured fault isolation
# ---------------------------------------------------------------------------


def _first_variation(
    scores: Mapping[str, Sequence[Decimal | None]],
    indices: Sequence[int],
    axis: str,
) -> int | None:
    """Return the first decision with evidence of a nonconstant candidate."""
    initial: dict[str, Decimal] = {}
    for i in indices:
        reference: Decimal | None = None
        for asset, series in scores.items():
            value = series[i]
            if value is None:
                continue
            if axis == "time_series":
                if value != initial.setdefault(asset, value):
                    return i
            elif reference is None:
                reference = value
            elif value != reference:
                return i
    return None


def _normalize_candidate_definition(
    definition: FactorDefinitionVersion,
    *,
    as_of_ns: int,
    created_at_ns: int,
    license_policy: LicensePolicy,
    source_tag: str,
) -> FactorDefinitionVersion:
    """Ensure candidate FactorDefinitionVersion carries review_state='candidate'."""
    env = definition.envelope
    if env.visibility_partition != "dev":
        raise HoldoutContaminationError(
            "Candidate factor definition cannot target holdout visibility_partition"
        )
    cand_env = Envelope(
        ref=env.ref,
        source=env.source or source_tag,
        created_at_ns=max(created_at_ns, env.created_at_ns),
        as_of_ns=max(as_of_ns, env.as_of_ns)
        if env.window_end_ns is not None and env.window_end_ns > as_of_ns
        else as_of_ns,
        license=env.license if env.license is not None else license_policy,
        visibility_partition="dev",
        quality_status=env.quality_status,
        review_state="candidate",
        dependencies=env.dependencies,
        outputs=env.outputs,
        window_start_ns=env.window_start_ns,
        window_end_ns=env.window_end_ns,
        instruments=env.instruments,
        topics=env.topics,
        storage_relpath=env.storage_relpath,
    )
    return replace(definition, envelope=cand_env)


def _evaluate_single_candidate(
    spec: FactorMiningCandidateSpec,
    panel: MatrixPanelInput,
    config: MatrixFactorMiningConfig,
    *,
    actual_backend: str,
    effective_dtype: str,
    regime_labels: tuple[str, ...],
    as_of_ns: int,
    created_at_ns: int,
    default_license: LicensePolicy,
    operators: Operators,
) -> tuple[FactorCandidateEvaluation | None, FactorCandidateFailure | None, int]:
    """Evaluate one candidate with full per-candidate fault isolation; returns (eval, failure, device_bytes)."""
    def_ref: ObjectRef | None = None
    try:
        if isinstance(spec.definition, FactorDefinitionVersion):
            raw_def = spec.definition
        elif isinstance(spec.definition, Mapping):
            raw_def = FactorDefinitionVersion.from_dict(spec.definition)
        else:
            raise FactorDagError(
                "Candidate definition must be FactorDefinitionVersion or dict"
            )
        def_ref = raw_def.envelope.ref
        cand_def = _normalize_candidate_definition(
            raw_def,
            as_of_ns=as_of_ns,
            created_at_ns=created_at_ns,
            license_policy=default_license,
            source_tag=config.source_tag,
        )
        instance = cand_def.instantiate(
            None if spec.parameter_values is None else dict(spec.parameter_values)  # type: ignore[arg-type]
        )
    except (
        FactorDagLookaheadError,
        PitLookaheadError,
        HoldoutContaminationError,
    ) as exc:
        return (
            None,
            FactorCandidateFailure(
                candidate_id=spec.candidate_id,
                failure_code="pit_lookahead_violation",
                message=str(exc),
                definition_ref=def_ref,
            ),
            0,
        )
    except (
        FactorDagError,
        DatasetContractError,
        ObjectContractError,
        PrecisionViolationError,
        ValueError,
    ) as exc:
        return (
            None,
            FactorCandidateFailure(
                candidate_id=spec.candidate_id,
                failure_code="invalid_candidate_contract",
                message=str(exc),
                definition_ref=def_ref,
            ),
            0,
        )

    t_len = panel.num_bars
    n_assets = panel.num_assets
    if instance.warmup_bars >= t_len - config.label_horizon_bars:
        return (
            None,
            FactorCandidateFailure(
                candidate_id=spec.candidate_id,
                failure_code="insufficient_warmup",
                message=(
                    f"warmup_bars={instance.warmup_bars} leaves zero evaluable bars "
                    f"for T={t_len} and label_horizon_bars={config.label_horizon_bars}"
                ),
                definition_ref=def_ref,
            ),
            0,
        )

    # Bind inputs from panel.columns_by_source and check PIT visibility timestamps.
    inputs_by_alias: dict[str, Mapping[str, tuple[Decimal | None, ...]]] = {}
    for inp in cand_def.inputs:
        lookup_key = (
            (inp.ref, inp.column)
            if inp.source_kind == "dataset_column"
            else (inp.ref, None)
        )
        if lookup_key not in panel.columns_by_source:
            return (
                None,
                FactorCandidateFailure(
                    candidate_id=spec.candidate_id,
                    failure_code="missing_upstream_column",
                    message=(
                        f"Missing upstream binding for alias {inp.alias!r}: "
                        f"ref={inp.ref.canonical_uri}, column={inp.column!r}"
                    ),
                    definition_ref=def_ref,
                ),
                0,
            )
        if (
            panel.first_available_ts_by_source is not None
            and lookup_key in panel.first_available_ts_by_source
        ):
            vis_map = panel.first_available_ts_by_source[lookup_key]
            for aid in panel.asset_ids:
                for bar_idx, vis_ns in enumerate(vis_map[aid]):
                    if vis_ns is not None and vis_ns > panel.decision_cutoff_ns:
                        return (
                            None,
                            FactorCandidateFailure(
                                candidate_id=spec.candidate_id,
                                failure_code="pit_lookahead_violation",
                                message=(
                                    f"Input {inp.alias!r} asset {aid!r} bar={bar_idx} "
                                    f"first_available_ts_ns={vis_ns} exceeds cutoff={panel.decision_cutoff_ns}"
                                ),
                                definition_ref=def_ref,
                            ),
                            0,
                        )
        inputs_by_alias[inp.alias] = panel.columns_by_source[lookup_key]

    # Execute DAG on selected backend + CPU Decimal spot-check verification.
    extra_bytes = 0
    if actual_backend == "decimal_exact":
        raw_panel = instance.evaluate_panel(
            inputs_by_alias, timestamps_ns=panel.timestamps_ns
        )
        panel_values: dict[str, tuple[Decimal | None, ...]] = {
            aid: tuple(_quantize_wire(v) for v in raw_panel[aid])
            for aid in panel.asset_ids
        }
        for node in instance.definition.nodes:
            operators.record("decimal_exact", node.op)
        spot_diff = _ZERO
        spot_cells = (t_len - instance.warmup_bars) * n_assets
    else:
        panel_values, extra_bytes = _evaluate_instance_vectorized(
            instance,
            inputs_by_alias,
            asset_ids=panel.asset_ids,
            t_len=t_len,
            actual_backend=actual_backend,
            compute_dtype=effective_dtype,
            block_shape=config.block_shape,
            operators=operators,
        )
        try:
            spot_diff, spot_cells = _spotcheck_candidate_panel(
                candidate_id=spec.candidate_id,
                instance=instance,
                inputs_by_alias=inputs_by_alias,
                timestamps_ns=panel.timestamps_ns,
                asset_ids=panel.asset_ids,
                candidate_panel=panel_values,
                seed=config.spotcheck_seed,
                spotcheck_fraction=config.spotcheck_fraction,  # type: ignore[arg-type]
                min_spotcheck_cells=config.min_spotcheck_cells,
            )
            if spot_diff > config.abs_tol:  # type: ignore[operator]
                raise SpotcheckToleranceError(
                    f"Candidate {spec.candidate_id!r} spot-check max_abs_diff={spot_diff} "
                    f"exceeds abs_tol={config.abs_tol}"
                )
        except SpotcheckToleranceError as exc:
            if config.fail_batch_on_spotcheck_breach:
                raise
            return (
                None,
                FactorCandidateFailure(
                    candidate_id=spec.candidate_id,
                    failure_code="spotcheck_tolerance_exceeded",
                    message=str(exc),
                    definition_ref=def_ref,
                ),
                extra_bytes,
            )

    post_warmup_indices = list(range(instance.warmup_bars, t_len))
    post_warmup_bars = len(post_warmup_indices)
    eligible_obs = post_warmup_bars * n_assets
    scored_vals_all: list[Decimal] = []
    for t_idx in post_warmup_indices:
        for aid in panel.asset_ids:
            v = panel_values[aid][t_idx]
            if v is not None:
                scored_vals_all.append(v)
    scored_obs = len(scored_vals_all)

    if scored_obs == 0:
        return (
            None,
            FactorCandidateFailure(
                candidate_id=spec.candidate_id,
                failure_code="empty_valid_observations",
                message="Candidate produced zero non-null observations after warmup",
                definition_ref=def_ref,
            ),
            extra_bytes,
        )

    # SDK publication must not make a tied prefix observable just because a
    # later price or a new listing eventually qualifies the candidate.
    if config.decision_axis is not None:
        ready = _first_variation(
            panel_values, post_warmup_indices, config.decision_axis
        )
        if ready is None:
            return (
                None,
                FactorCandidateFailure(
                    candidate_id=spec.candidate_id,
                    failure_code="degenerate_zero_variance",
                    message=f"No post-warmup variation along {config.decision_axis}",
                    definition_ref=def_ref,
                ),
                extra_bytes,
            )
        panel_values = {
            aid: (None,) * ready + series[ready:]
            for aid, series in panel_values.items()
        }
        scored_obs = sum(
            val is not None for series in panel_values.values() for val in series
        )
    elif n_assets >= config.min_cross_section:
        has_nondegenerate_cs = False
        for t_idx in post_warmup_indices:
            cs_vals = [
                panel_values[aid][t_idx]
                for aid in panel.asset_ids
                if panel_values[aid][t_idx] is not None
            ]
            if len(cs_vals) >= 2 and len(set(cs_vals)) >= 2:
                has_nondegenerate_cs = True
                break
        if not has_nondegenerate_cs:
            return (
                None,
                FactorCandidateFailure(
                    candidate_id=spec.candidate_id,
                    failure_code="degenerate_zero_variance",
                    message="All post-warmup cross-sections have zero variance or <2 distinct scores",
                    definition_ref=def_ref,
                ),
                extra_bytes,
            )
    else:
        if len(set(scored_vals_all)) < 2:
            return (
                None,
                FactorCandidateFailure(
                    candidate_id=spec.candidate_id,
                    failure_code="degenerate_zero_variance",
                    message="Post-warmup time-series scores are constant (zero variance)",
                    definition_ref=def_ref,
                ),
                extra_bytes,
            )

    # Build canonical FactorObservationSnapshot (review_state='candidate').
    serialized_panel = {
        "timestamps_ns": list(panel.timestamps_ns),
        "values": {
            aid: [_wire_str(v) for v in panel_values[aid]] for aid in panel.asset_ids
        },
    }
    partition_digest = format_sha256_digest(encode(serialized_panel))
    snap_id = (
        spec.snapshot_id
        or f"{cand_def.envelope.ref.id}/panel_{spec.candidate_id.replace('/', '_')}"
    )
    if spec.snapshot_id is None:
        try:
            check_object_id(snap_id)
        except ObjectContractError:
            snap_id = (
                "panels/"
                + sha256(
                    encode([cand_def.envelope.ref.id, spec.candidate_id])
                ).hexdigest()
            )
    snapshot_commitment = {
        "definition_ref": cand_def.envelope.ref.to_dict(),
        "parameter_instance_digest": instance.instance_digest,
        "dataset_refs": [r.to_dict() for r in panel.dataset_refs],
        "window_start_ns": panel.timestamps_ns[0],
        "window_end_ns": panel.timestamps_ns[-1],
        "decision_cutoff_ns": panel.decision_cutoff_ns,
        "partition_manifest_digest": partition_digest,
    }
    snap_ref = ObjectRef(
        kind="factor_panel",
        id=snap_id,
        version=spec.snapshot_version,
        digest=format_sha256_digest(encode(snapshot_commitment)),
    )
    snap_deps = (
        cand_def.envelope.ref,
        *panel.dataset_refs,
        *cand_def.upstream_factor_refs,
    )
    snap_env = Envelope(
        ref=snap_ref,
        source=config.source_tag,
        created_at_ns=created_at_ns,
        as_of_ns=as_of_ns,
        license=cand_def.envelope.license,
        visibility_partition="dev",
        quality_status=cand_def.envelope.quality_status,
        review_state="candidate",
        dependencies=snap_deps,
        window_start_ns=panel.timestamps_ns[0],
        window_end_ns=panel.timestamps_ns[-1],
        instruments=panel.asset_ids,
        topics=cand_def.envelope.topics or ("factor_mining",),
    )
    snapshot = instance.create_observation_snapshot(
        envelope=snap_env,
        dataset_snapshot_refs=panel.dataset_refs,
        window_start_ns=panel.timestamps_ns[0],
        window_end_ns=panel.timestamps_ns[-1],
        decision_cutoff_ns=panel.decision_cutoff_ns,
        observation_count=scored_obs,
        asset_count=n_assets,
        partition_manifest_digest=partition_digest,
    )

    # HARD RULE: Single-asset (N == 1) or small cross-section (N < min_cross_section)
    # MUST NEVER fabricate cross_sectional_ic!
    h = config.label_horizon_bars
    eval_start = instance.warmup_bars
    if config.evaluation_window is not None:
        left, right = config.evaluation_window
        post_warmup_indices = [
            i for i in post_warmup_indices if left <= panel.timestamps_ns[i] <= right
        ]
        if len(post_warmup_indices) <= h:
            return (
                None,
                FactorCandidateFailure(
                    candidate_id=spec.candidate_id,
                    failure_code="empty_valid_observations",
                    message="No complete labels in evaluation window",
                    definition_ref=def_ref,
                ),
                extra_bytes,
            )
        eval_start, t_len = post_warmup_indices[0], post_warmup_indices[-1] + 1
        post_warmup_bars = len(post_warmup_indices)
        scored_obs = sum(
            panel_values[a][i] is not None
            for a in panel.asset_ids
            for i in post_warmup_indices
        )
        eligible_obs = post_warmup_bars * n_assets
    # Coverage belongs to the evaluation window. The snapshot above intentionally
    # commits to all post-warmup observations, even for a windowed report.
    with localcontext(RESEARCH_CONTEXT):
        coverage_ratio = Decimal(scored_obs) / Decimal(eligible_obs)
    cost_dec = config.cost_bps
    assert isinstance(cost_dec, Decimal)

    if n_assets == 1:
        ts_metrics, bar_net_map = _evaluate_time_series_events(
            panel_values=panel_values,
            close_prices=panel.close_prices,
            asset_ids=panel.asset_ids,
            start_bar=eval_start,
            t_len=t_len,
            horizon=h,
            cost_bps=cost_dec,
        )
        stability = _compute_stability_metrics(
            metric_by_bar=bar_net_map,
            metric_kind="time_series_net_return",
            post_warmup_bars=post_warmup_indices,
            regime_labels=regime_labels,
            sub_window_count=config.sub_window_count,
        )
        return (
            FactorCandidateEvaluation(
                candidate_id=spec.candidate_id,
                candidate_definition=cand_def,
                parameter_instance=instance,
                observation_snapshot=snapshot,
                panel_values=MappingProxyType(panel_values),
                evaluation_mode="single_asset_time_series",
                ic_applicability="not_applicable_single_asset",
                coverage_ratio=coverage_ratio,
                scored_observations=scored_obs,
                eligible_observations=eligible_obs,
                warmup_bars=instance.warmup_bars,
                post_warmup_bars=post_warmup_bars,
                valid_ic_sessions=0,
                cross_sectional_ic=None,
                cross_sectional_rank_ic=None,
                cross_sectional_icir=None,
                cross_sectional_rank_icir=None,
                mean_turnover=ts_metrics.mean_turnover,
                portfolio_metrics=None,
                time_series_metrics=ts_metrics,
                stability_metrics=stability,
                spotcheck_max_abs_diff=spot_diff,
                spotcheck_cells=spot_cells,
            ),
            None,
            extra_bytes,
        )

    if n_assets < config.min_cross_section:
        ts_metrics, bar_net_map = _evaluate_time_series_events(
            panel_values=panel_values,
            close_prices=panel.close_prices,
            asset_ids=panel.asset_ids,
            start_bar=eval_start,
            t_len=t_len,
            horizon=h,
            cost_bps=cost_dec,
        )
        stability = _compute_stability_metrics(
            metric_by_bar=bar_net_map,
            metric_kind="time_series_net_return",
            post_warmup_bars=post_warmup_indices,
            regime_labels=regime_labels,
            sub_window_count=config.sub_window_count,
        )
        return (
            FactorCandidateEvaluation(
                candidate_id=spec.candidate_id,
                candidate_definition=cand_def,
                parameter_instance=instance,
                observation_snapshot=snapshot,
                panel_values=MappingProxyType(panel_values),
                evaluation_mode="small_cross_section_time_series",
                ic_applicability="insufficient_cross_section",
                coverage_ratio=coverage_ratio,
                scored_observations=scored_obs,
                eligible_observations=eligible_obs,
                warmup_bars=instance.warmup_bars,
                post_warmup_bars=post_warmup_bars,
                valid_ic_sessions=0,
                cross_sectional_ic=None,
                cross_sectional_rank_ic=None,
                cross_sectional_icir=None,
                cross_sectional_rank_icir=None,
                mean_turnover=ts_metrics.mean_turnover,
                portfolio_metrics=None,
                time_series_metrics=ts_metrics,
                stability_metrics=stability,
                spotcheck_max_abs_diff=spot_diff,
                spotcheck_cells=spot_cells,
            ),
            None,
            extra_bytes,
        )

    # Full cross-sectional panel mode (n_assets >= min_cross_section):
    pearson_ics: list[Decimal] = []
    rank_ics: list[Decimal] = []
    rank_ic_by_bar: dict[int, Decimal] = {}
    with localcontext(RESEARCH_CONTEXT):
        for t_idx in range(eval_start, t_len - h):
            x_scores: list[Decimal] = []
            y_rets: list[Decimal] = []
            for aid in panel.asset_ids:
                sc = panel_values[aid][t_idx]
                c0 = panel.close_prices[aid][t_idx]
                c1 = panel.close_prices[aid][t_idx + h]
                if sc is not None and c0 is not None and c1 is not None and c0 > _ZERO:
                    x_scores.append(sc)
                    y_rets.append(c1 / c0 - _ONE)
            if len(x_scores) < config.min_cross_section:
                continue
            p_ic = _pearson_decimal(x_scores, y_rets)
            r_ic = rank_correlation(x_scores, y_rets)
            if p_ic is not None:
                pearson_ics.append(p_ic)
            if r_ic is not None:
                rank_ics.append(r_ic)
                rank_ic_by_bar[t_idx] = r_ic

    if not rank_ics and not pearson_ics:
        # Active paired cross-section never reached min_cross_section -> refuse cross-sectional IC!
        ts_metrics, bar_net_map = _evaluate_time_series_events(
            panel_values=panel_values,
            close_prices=panel.close_prices,
            asset_ids=panel.asset_ids,
            start_bar=eval_start,
            t_len=t_len,
            horizon=h,
            cost_bps=cost_dec,
        )
        stability = _compute_stability_metrics(
            metric_by_bar=bar_net_map,
            metric_kind="time_series_net_return",
            post_warmup_bars=post_warmup_indices,
            regime_labels=regime_labels,
            sub_window_count=config.sub_window_count,
        )
        return (
            FactorCandidateEvaluation(
                candidate_id=spec.candidate_id,
                candidate_definition=cand_def,
                parameter_instance=instance,
                observation_snapshot=snapshot,
                panel_values=MappingProxyType(panel_values),
                evaluation_mode="small_cross_section_time_series",
                ic_applicability="insufficient_cross_section",
                coverage_ratio=coverage_ratio,
                scored_observations=scored_obs,
                eligible_observations=eligible_obs,
                warmup_bars=instance.warmup_bars,
                post_warmup_bars=post_warmup_bars,
                valid_ic_sessions=0,
                cross_sectional_ic=None,
                cross_sectional_rank_ic=None,
                cross_sectional_icir=None,
                cross_sectional_rank_icir=None,
                mean_turnover=ts_metrics.mean_turnover,
                portfolio_metrics=None,
                time_series_metrics=ts_metrics,
                stability_metrics=stability,
                spotcheck_max_abs_diff=spot_diff,
                spotcheck_cells=spot_cells,
            ),
            None,
            extra_bytes,
        )

    with localcontext(RESEARCH_CONTEXT):
        cs_ic = mean(pearson_ics) if pearson_ics else None
        cs_ic_std = stdev(pearson_ics) if len(pearson_ics) >= 2 else None
        cs_icir = (
            cs_ic / cs_ic_std
            if cs_ic is not None and cs_ic_std is not None and cs_ic_std > _ZERO
            else None
        )
        cs_ric = mean(rank_ics) if rank_ics else None
        cs_ric_std = stdev(rank_ics) if len(rank_ics) >= 2 else None
        cs_ricir = (
            cs_ric / cs_ric_std
            if cs_ric is not None and cs_ric_std is not None and cs_ric_std > _ZERO
            else None
        )

    port_metrics = _evaluate_cross_sectional_portfolios(
        panel_values=panel_values,
        close_prices=panel.close_prices,
        asset_ids=panel.asset_ids,
        start_bar=eval_start,
        t_len=t_len,
        horizon=h,
        quantile_count=config.quantile_count,
        cost_bps=cost_dec,
    )
    stability = _compute_stability_metrics(
        metric_by_bar=rank_ic_by_bar,
        metric_kind="cross_sectional_rank_ic",
        post_warmup_bars=post_warmup_indices,
        regime_labels=regime_labels,
        sub_window_count=config.sub_window_count,
    )
    return (
        FactorCandidateEvaluation(
            candidate_id=spec.candidate_id,
            candidate_definition=cand_def,
            parameter_instance=instance,
            observation_snapshot=snapshot,
            panel_values=MappingProxyType(panel_values),
            evaluation_mode="cross_sectional_panel",
            ic_applicability="applicable",
            coverage_ratio=coverage_ratio,
            scored_observations=scored_obs,
            eligible_observations=eligible_obs,
            warmup_bars=instance.warmup_bars,
            post_warmup_bars=post_warmup_bars,
            valid_ic_sessions=max(len(rank_ics), len(pearson_ics)),
            cross_sectional_ic=cs_ic,
            cross_sectional_rank_ic=cs_ric,
            cross_sectional_icir=cs_icir,
            cross_sectional_rank_icir=cs_ricir,
            mean_turnover=port_metrics.top_mean_turnover,
            portfolio_metrics=port_metrics,
            time_series_metrics=None,
            stability_metrics=stability,
            spotcheck_max_abs_diff=spot_diff,
            spotcheck_cells=spot_cells,
        ),
        None,
        extra_bytes,
    )


# ---------------------------------------------------------------------------
# Public Sharding, Execution, and Merging APIs
# ---------------------------------------------------------------------------


def _mining_identity(obj: Any) -> str:
    """Deterministic identity for nested dataclasses, including tuple-keyed source maps."""

    def canonical(value: Any) -> Any:
        if isinstance(value, ObjectRef):
            return value.to_dict()
        if isinstance(value, Decimal):
            return {"decimal": str(value)}
        if is_dataclass(value):
            return {f.name: canonical(getattr(value, f.name)) for f in fields(value)}
        if isinstance(value, Mapping):
            return sorted(
                [[canonical(k), canonical(v)] for k, v in value.items()],
                key=lambda kv: encode(kv[0]),
            )
        if isinstance(value, (list, tuple)):
            return [canonical(v) for v in value]
        if value is None or isinstance(value, (str, int, bool)):
            return value
        return {"unsupported": type(value).__name__}

    return format_sha256_digest(encode(canonical(obj)))


def plan_factor_mining_shards(
    candidates: Sequence[FactorMiningCandidateSpec],
    *,
    candidate_batch_size: int = 8,
    num_shards: int = 1,
) -> tuple[FactorMiningShardPlan, ...]:
    """Partition candidate DAG specs deterministically into batches across num_shards."""
    check_int(candidate_batch_size, low=1, high=1_024)
    check_int(num_shards, low=1, high=32)
    specs = tuple(candidates)
    if not specs:
        raise MatrixFactorMiningError("candidates must be non-empty")
    seen_ids: set[str] = set()
    for sp in specs:
        require_instance(
            sp,
            FactorMiningCandidateSpec,
            MatrixFactorMiningError,
            "Expected FactorMiningCandidateSpec entries",
        )
        if sp.candidate_id in seen_ids:
            raise MatrixFactorMiningError(
                f"Duplicate candidate_id {sp.candidate_id!r} in mining batch"
            )
        seen_ids.add(sp.candidate_id)

    batches: list[tuple[FactorMiningCandidateSpec, ...]] = [
        specs[i : i + candidate_batch_size]
        for i in range(0, len(specs), candidate_batch_size)
    ]
    eff_shards = min(num_shards, len(batches))
    buckets: list[list[tuple[FactorMiningCandidateSpec, ...]]] = [
        [] for _ in range(eff_shards)
    ]
    for b_idx, batch in enumerate(batches):
        buckets[b_idx % eff_shards].append(batch)

    plan_digest = _mining_identity(buckets)
    return tuple(
        FactorMiningShardPlan(
            plan_digest=plan_digest,
            shard_index=s_idx,
            total_shards=eff_shards,
            candidate_batches=tuple(buckets[s_idx]),
        )
        for s_idx in range(eff_shards)
    )


def execute_factor_mining_shard(
    panel: MatrixPanelInput,
    shard_plan: FactorMiningShardPlan,
    config: MatrixFactorMiningConfig | None = None,
) -> FactorMiningShardResult:
    """Execute one deterministic factor DAG mining shard with memory/runtime/spot-check telemetry."""
    require_instance(panel, MatrixPanelInput, MatrixFactorMiningError)
    require_instance(shard_plan, FactorMiningShardPlan, MatrixFactorMiningError)
    cfg = config or MatrixFactorMiningConfig()
    require_instance(cfg, MatrixFactorMiningConfig, MatrixFactorMiningError)

    actual_backend, eff_dtype = resolve_matrix_backend(
        cfg.requested_backend, cfg.compute_dtype
    )
    as_of_ns = cfg.as_of_ns if cfg.as_of_ns is not None else panel.decision_cutoff_ns
    created_at_ns = cfg.created_at_ns if cfg.created_at_ns is not None else as_of_ns
    default_license = cfg.license_policy or LicensePolicy(
        license_id="research-derived-v1",
        cross_device=True,
        hosted_colab=False,
        display_allowed=True,
        derive_allowed=True,
    )
    regime_labels = _derive_regime_labels(panel)

    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    else:
        tracemalloc.reset_peak()
    t0_ns = time.perf_counter_ns()

    evals: list[FactorCandidateEvaluation] = []
    failures: list[FactorCandidateFailure] = []
    max_diff = _ZERO
    total_spot_cells = 0
    max_extra_bytes = 0
    operators = Operators()

    try:
        for batch in shard_plan.candidate_batches:
            for spec in batch:
                ev, fail, extra_b = _evaluate_single_candidate(
                    spec,
                    panel,
                    cfg,
                    actual_backend=actual_backend,
                    effective_dtype=eff_dtype,
                    regime_labels=regime_labels,
                    as_of_ns=as_of_ns,
                    created_at_ns=created_at_ns,
                    default_license=default_license,
                    operators=operators,
                )
                if extra_b > max_extra_bytes:
                    max_extra_bytes = extra_b
                if ev is not None:
                    evals.append(ev)
                    if ev.spotcheck_max_abs_diff > max_diff:
                        max_diff = ev.spotcheck_max_abs_diff
                    total_spot_cells += ev.spotcheck_cells
                if fail is not None:
                    failures.append(fail)
        elapsed_ns = max(1, time.perf_counter_ns() - t0_ns)
        _, py_peak = tracemalloc.get_traced_memory()
    finally:
        if not was_tracing:
            tracemalloc.stop()

    peak_mem = max(int(py_peak), max_extra_bytes)
    with localcontext(RESEARCH_CONTEXT):
        runtime_ms = Decimal(elapsed_ns) / Decimal("1000000")
    tol_dec = cfg.abs_tol
    assert isinstance(tol_dec, Decimal)
    receipt = BackendExecutionReceipt(
        requested_backend=cfg.requested_backend,
        actual_backend=operators.backend(actual_backend),
        compute_dtype=eff_dtype,
        peak_memory_bytes=peak_mem,
        runtime_ns=elapsed_ns,
        runtime_ms=runtime_ms,
        spotcheck_seed=cfg.spotcheck_seed,
        spotcheck_cells=total_spot_cells,
        max_abs_diff=max_diff,
        abs_tol=tol_dec,
        spotcheck_passed=(max_diff <= tol_dec),
        **operators.fields(),
    )
    return FactorMiningShardResult(
        total_shards=shard_plan.total_shards,
        plan_digest=shard_plan.plan_digest,
        config_digest=_mining_identity(cfg),
        panel_digest=_mining_identity(panel),
        expected_ids=tuple(
            c.candidate_id for b in shard_plan.candidate_batches for c in b
        ),
        shard_index=shard_plan.shard_index,
        evaluations=tuple(evals),
        failures=tuple(failures),
        backend_receipt=receipt,
    )


def merge_factor_mining_shards(
    panel: MatrixPanelInput,
    shard_results: Sequence[FactorMiningShardResult],
    *,
    ordered_candidate_ids: Sequence[str] | None = None,
) -> BatchFactorMiningReport:
    """Deterministically merge shard results, restoring canonical candidate order."""
    require_instance(panel, MatrixPanelInput, MatrixFactorMiningError)
    results = tuple(shard_results)
    if not results:
        raise MatrixFactorMiningError("shard_results must be non-empty")

    seen_shards: set[int] = set()
    eval_by_id: dict[str, FactorCandidateEvaluation] = {}
    fail_by_id: dict[str, FactorCandidateFailure] = {}
    receipts: list[BackendExecutionReceipt] = []

    panel_digest = _mining_identity(panel)
    if {r.shard_index for r in results} != set(range(len(results))):
        raise MatrixFactorMiningError("Missing or duplicate mining shard")
    for res in sorted(results, key=lambda r: r.shard_index):
        require_instance(res, FactorMiningShardResult, MatrixFactorMiningError)
        if (
            res.total_shards != len(results)
            or res.plan_digest != results[0].plan_digest
            or res.config_digest != results[0].config_digest
            or res.panel_digest != panel_digest
            or set(res.expected_ids)
            != {x.candidate_id for x in (*res.evaluations, *res.failures)}
        ):
            raise MatrixFactorMiningError("Incomplete or mismatched mining shard")
        if res.shard_index in seen_shards:
            raise MatrixFactorMiningError(f"Duplicate shard_index {res.shard_index}")
        seen_shards.add(res.shard_index)
        receipts.append(res.backend_receipt)
        for ev in res.evaluations:
            if ev.candidate_id in eval_by_id or ev.candidate_id in fail_by_id:
                raise MatrixFactorMiningError(
                    f"Duplicate candidate result {ev.candidate_id!r} across shards"
                )
            eval_by_id[ev.candidate_id] = ev
        for fl in res.failures:
            if fl.candidate_id in eval_by_id or fl.candidate_id in fail_by_id:
                raise MatrixFactorMiningError(
                    f"Duplicate candidate failure {fl.candidate_id!r} across shards"
                )
            fail_by_id[fl.candidate_id] = fl

    if ordered_candidate_ids is not None:
        id_order = list(ordered_candidate_ids)
        if len(id_order) != len(set(id_order)) or set(id_order) != (
            set(eval_by_id) | set(fail_by_id)
        ):
            raise MatrixFactorMiningError("Expected each candidate exactly once")
    else:
        id_order = sorted(set(eval_by_id) | set(fail_by_id))

    ordered_evals = tuple(eval_by_id[cid] for cid in id_order if cid in eval_by_id)
    ordered_fails = tuple(fail_by_id[cid] for cid in id_order if cid in fail_by_id)

    first = receipts[0]
    total_ns = sum(r.runtime_ns for r in receipts)
    with localcontext(RESEARCH_CONTEXT):
        total_ms = Decimal(total_ns) / Decimal("1000000")
    max_diff = max((r.max_abs_diff for r in receipts), default=_ZERO)
    agg_receipt = BackendExecutionReceipt(
        requested_backend=first.requested_backend,
        actual_backend=first.actual_backend,
        compute_dtype=first.compute_dtype,
        peak_memory_bytes=max(r.peak_memory_bytes for r in receipts),
        runtime_ns=total_ns,
        runtime_ms=total_ms,
        spotcheck_seed=first.spotcheck_seed,
        spotcheck_cells=sum(r.spotcheck_cells for r in receipts),
        max_abs_diff=max_diff,
        abs_tol=first.abs_tol,
        spotcheck_passed=all(r.spotcheck_passed for r in receipts),
        **combine(receipts),
    )
    return BatchFactorMiningReport(
        universe_ref=panel.universe_ref,
        dataset_refs=panel.dataset_refs,
        window_start_ns=panel.timestamps_ns[0],
        window_end_ns=panel.timestamps_ns[-1],
        decision_cutoff_ns=panel.decision_cutoff_ns,
        num_bars=panel.num_bars,
        num_assets=panel.num_assets,
        evaluations=ordered_evals,
        failures=ordered_fails,
        shard_receipts=tuple(receipts),
        aggregate_receipt=agg_receipt,
    )


def run_batch_factor_mining(
    panel: MatrixPanelInput,
    candidates: Sequence[FactorMiningCandidateSpec],
    config: MatrixFactorMiningConfig | None = None,
) -> BatchFactorMiningReport:
    """Plan deterministic shards, execute batch factor DAG mining, verify spot-checks, and merge."""
    cfg = config or MatrixFactorMiningConfig()
    shards = plan_factor_mining_shards(
        candidates,
        candidate_batch_size=cfg.candidate_batch_size,
        num_shards=cfg.num_shards,
    )
    shard_results = [execute_factor_mining_shard(panel, sp, cfg) for sp in shards]
    return merge_factor_mining_shards(
        panel,
        shard_results,
        ordered_candidate_ids=[c.candidate_id for c in candidates],
    )
