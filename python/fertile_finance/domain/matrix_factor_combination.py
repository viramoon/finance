"""Constrained multi-factor combination & multi-parameter optimizer with exact Decimal economics and isolated Holdout audit."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from hashlib import sha256
import os
from pathlib import Path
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
    HoldoutContaminationError,
    PitLookaheadError,
    PrecisionViolationError,
    format_exact_decimal,
    parse_exact_decimal,
)
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int, decode, digest, encode
from .factor_corr_matrix import FACTOR_REF_KINDS, FactorCorrelationMatrix
from .matrix_factor_correlation import (
    CorrelationTileStore,
    FactorPanelSeriesInput,
    query_correlation_submatrix,
)
from .model_artifact import LabelLeakageError, TimeWindow
from .research_search import METHODS as LEGACY_SEARCH_METHODS, freeze_round
from .research_search_statistics import cscv, excess_diagnostics, holm
from .research_stats import TRADING_DAYS, rank_correlation


FACTOR_COMBINATION_MANIFEST_SCHEMA = "factor-combination-manifest.v1"
HOLDOUT_REVEAL_RECORD_SCHEMA = "evaluator-holdout-reveal.v1"

COMBINATION_SEARCH_METHODS: tuple[str, ...] = (
    *LEGACY_SEARCH_METHODS,
    "coordinate_descent",
)
COMBINATION_OBJECTIVES: tuple[str, ...] = (
    "net_sharpe",
    "net_return",
    "min_risk",
    "calmar_drawdown",
    "min_turnover",
)
OBJECTIVE_DEFAULT_DIRECTION: dict[str, str] = {
    "net_sharpe": "maximize",
    "net_return": "maximize",
    "min_risk": "minimize",
    "calmar_drawdown": "maximize",
    "min_turnover": "minimize",
}

_ZERO = Decimal("0")
_ONE = Decimal("1")
_NEG_ONE = Decimal("-1")
_TEN_THOUSAND = Decimal("10000")
_WIRE_QUANT = Decimal("0.000000000001")
_WEIGHT_QUANT = Decimal("0.00000001")
_WEIGHT_SUM_TOL = Decimal("0.000001")


class FactorCombinationError(ObjectContractError):
    """Base error for constrained multi-factor combination optimization."""


class HoldoutAccessDeniedError(HoldoutContaminationError, PermissionError):
    """Non-evaluator or unauthorized caller attempted to reveal Holdout evaluation."""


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


def _contains_holdout_token(object_id: str) -> bool:
    for sep in ("/", ".", "_", "-"):
        object_id = object_id.replace(sep, "/")
    return any(seg.lower() == "holdout" for seg in object_id.split("/") if seg)


# ---------------------------------------------------------------------------
# Exact Decimal Economics, Constraints & Strategy Parameter Contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CombinationCostModel:
    """Exact Decimal transaction & short-borrow cost specification."""

    commission_bps: Decimal | str = Decimal("1.5")
    slippage_bps: Decimal | str = Decimal("2.5")
    borrow_bps_annual: Decimal | str = Decimal("0")
    periods_per_year: int = int(TRADING_DAYS)

    def __post_init__(self) -> None:
        comm = parse_exact_decimal(
            self.commission_bps,
            field_name="commission_bps",
            allow_negative=False,
            allow_zero=True,
        )
        slip = parse_exact_decimal(
            self.slippage_bps,
            field_name="slippage_bps",
            allow_negative=False,
            allow_zero=True,
        )
        bor = parse_exact_decimal(
            self.borrow_bps_annual,
            field_name="borrow_bps_annual",
            allow_negative=False,
            allow_zero=True,
        )
        if comm > Decimal("1000") or slip > Decimal("1000") or bor > _TEN_THOUSAND:
            raise FactorCombinationError("Cost model bps exceeds safety upper bound")
        check_int(self.periods_per_year, low=1, high=525_600)
        object.__setattr__(self, "commission_bps", comm)
        object.__setattr__(self, "slippage_bps", slip)
        object.__setattr__(self, "borrow_bps_annual", bor)

    @property
    def total_linear_bps(self) -> Decimal:
        assert isinstance(self.commission_bps, Decimal) and isinstance(
            self.slippage_bps, Decimal
        )
        return self.commission_bps + self.slippage_bps

    def to_dict(self) -> dict[str, Any]:
        assert (
            isinstance(self.commission_bps, Decimal)
            and isinstance(self.slippage_bps, Decimal)
            and isinstance(self.borrow_bps_annual, Decimal)
        )
        return {
            "commission_bps": _wire_str(self.commission_bps),
            "slippage_bps": _wire_str(self.slippage_bps),
            "borrow_bps_annual": _wire_str(self.borrow_bps_annual),
            "periods_per_year": self.periods_per_year,
        }


@dataclass(frozen=True)
class CombinationConstraints:
    """Hard exact-Decimal portfolio weight, turnover, and pairwise correlation constraints."""

    long_only: bool = True
    sum_weights: Decimal | str = Decimal("1")
    min_weight: Decimal | str = Decimal("0")
    max_weight: Decimal | str = Decimal("0.70")
    max_turnover: Decimal | str = Decimal("1.50")
    max_pairwise_corr: Decimal | str = Decimal("0.80")
    min_coverage_ratio: Decimal = Decimal("0")

    def __post_init__(self) -> None:
        if type(self.long_only) is not bool:
            raise FactorCombinationError("long_only must be a boolean")
        sum_w = parse_exact_decimal(
            self.sum_weights,
            field_name="sum_weights",
            allow_negative=True,
            allow_zero=True,
        )
        min_w = parse_exact_decimal(
            self.min_weight,
            field_name="min_weight",
            allow_negative=True,
            allow_zero=True,
        )
        max_w = parse_exact_decimal(
            self.max_weight,
            field_name="max_weight",
            allow_negative=False,
            allow_zero=False,
        )
        max_to = parse_exact_decimal(
            self.max_turnover,
            field_name="max_turnover",
            allow_negative=False,
            allow_zero=False,
        )
        max_c = parse_exact_decimal(
            self.max_pairwise_corr,
            field_name="max_pairwise_corr",
            allow_negative=False,
            allow_zero=False,
        )
        if (
            not isinstance(self.min_coverage_ratio, Decimal)
            or not _ZERO <= self.min_coverage_ratio <= _ONE
        ):
            raise FactorCombinationError("Invalid minimum coverage")
        if self.long_only and min_w < _ZERO:
            raise FactorCombinationError("long_only=True requires min_weight >= 0")
        if min_w > max_w:
            raise FactorCombinationError("min_weight cannot exceed max_weight")
        if max_c > _ONE:
            raise FactorCombinationError("max_pairwise_corr must lie in (0, 1]")
        object.__setattr__(self, "sum_weights", sum_w)
        object.__setattr__(self, "min_weight", min_w)
        object.__setattr__(self, "max_weight", max_w)
        object.__setattr__(self, "max_turnover", max_to)
        object.__setattr__(self, "max_pairwise_corr", max_c)

    @property
    def effective_min_weight(self) -> Decimal:
        assert isinstance(self.min_weight, Decimal)
        return max(_ZERO, self.min_weight) if self.long_only else self.min_weight

    def to_dict(self) -> dict[str, Any]:
        assert (
            isinstance(self.sum_weights, Decimal)
            and isinstance(self.min_weight, Decimal)
            and isinstance(self.max_weight, Decimal)
            and isinstance(self.max_turnover, Decimal)
            and isinstance(self.max_pairwise_corr, Decimal)
        )
        return {
            "long_only": self.long_only,
            "sum_weights": _wire_str(self.sum_weights),
            "min_weight": _wire_str(self.min_weight),
            "max_weight": _wire_str(self.max_weight),
            "max_turnover": _wire_str(self.max_turnover),
            "max_pairwise_corr": _wire_str(self.max_pairwise_corr),
            "min_coverage_ratio": _wire_str(self.min_coverage_ratio),
        }


@dataclass(frozen=True)
class CombinationStrategyParams:
    """Jointly searched strategy execution parameters alongside factor weights."""

    rebalance_horizon: int = 1
    turnover_penalty: Decimal | str = Decimal("0")
    shrinkage: Decimal | str = Decimal("0")
    threshold: Decimal | str = Decimal("0")

    def __post_init__(self) -> None:
        check_int(self.rebalance_horizon, low=1, high=252)
        tp = parse_exact_decimal(
            self.turnover_penalty,
            field_name="turnover_penalty",
            allow_negative=False,
            allow_zero=True,
        )
        sh = parse_exact_decimal(
            self.shrinkage,
            field_name="shrinkage",
            allow_negative=False,
            allow_zero=True,
        )
        th = parse_exact_decimal(
            self.threshold,
            field_name="threshold",
            allow_negative=False,
            allow_zero=True,
        )
        if tp >= _ONE:
            raise FactorCombinationError("turnover_penalty damping must lie in [0, 1)")
        if sh > _ONE:
            raise FactorCombinationError("shrinkage must lie in [0, 1]")
        object.__setattr__(self, "turnover_penalty", tp)
        object.__setattr__(self, "shrinkage", sh)
        object.__setattr__(self, "threshold", th)

    def to_dict(self) -> dict[str, Any]:
        assert (
            isinstance(self.turnover_penalty, Decimal)
            and isinstance(self.shrinkage, Decimal)
            and isinstance(self.threshold, Decimal)
        )
        return {
            "rebalance_horizon": self.rebalance_horizon,
            "turnover_penalty": _wire_str(self.turnover_penalty),
            "shrinkage": _wire_str(self.shrinkage),
            "threshold": _wire_str(self.threshold),
        }


@dataclass(frozen=True)
class ConstraintViolation:
    """Structured violation detail when a candidate trial breaches a hard constraint."""

    constraint_name: str
    limit: str
    observed: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "constraint_name": self.constraint_name,
            "limit": self.limit,
            "observed": self.observed,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class PortfolioWindowMetrics:
    """Exact-Decimal post-cost portfolio return, risk, drawdown, and turnover metrics."""

    evaluated_periods: int
    net_return: Decimal
    gross_return: Decimal
    mean_period_net_return: Decimal
    annualized_volatility: Decimal
    net_sharpe: Decimal
    max_drawdown: Decimal
    calmar_drawdown: Decimal
    mean_turnover: Decimal
    total_fee_cost: Decimal
    rank_ic: Decimal | None
    period_net_returns: tuple[Decimal, ...]
    liquidated: bool = False
    missing_periods: int = 0

    def metric_for_objective(self, objective: str) -> Decimal:
        if objective == "net_sharpe":
            return self.net_sharpe
        if objective == "net_return":
            return self.net_return
        if objective == "min_risk":
            return self.annualized_volatility
        if objective == "calmar_drawdown":
            return self.calmar_drawdown
        if objective == "min_turnover":
            return self.mean_turnover
        raise FactorCombinationError(f"Unsupported objective {objective!r}")

    def to_dict(self, *, include_series: bool = False) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "evaluated_periods": self.evaluated_periods,
            "liquidated": self.liquidated,
            "missing_periods": self.missing_periods,
            "net_return": _wire_str(self.net_return),
            "gross_return": _wire_str(self.gross_return),
            "mean_period_net_return": _wire_str(self.mean_period_net_return),
            "annualized_volatility": _wire_str(self.annualized_volatility),
            "net_sharpe": _wire_str(self.net_sharpe),
            "max_drawdown": _wire_str(self.max_drawdown),
            "calmar_drawdown": _wire_str(self.calmar_drawdown),
            "mean_turnover": _wire_str(self.mean_turnover),
            "total_fee_cost": _wire_str(self.total_fee_cost),
            "rank_ic": _wire_str(self.rank_ic),
        }
        if include_series:
            payload["period_net_returns"] = [
                _wire_str(r) for r in self.period_net_returns
            ]
        return payload


# ---------------------------------------------------------------------------
# Projected Simplex / Box Exact-Decimal Weight Optimizer
# ---------------------------------------------------------------------------


def project_weights_to_box_sum(
    raw_weights: Sequence[Decimal],
    *,
    low: Decimal,
    high: Decimal,
    target_sum: Decimal,
) -> tuple[Decimal, ...]:
    """Deterministically project raw Decimal weights onto {low <= w_i <= high, sum(w) == target_sum}."""
    k = len(raw_weights)
    if k == 0:
        raise FactorCombinationError("raw_weights must be non-empty")
    with localcontext(RESEARCH_CONTEXT):
        min_possible = low * Decimal(k)
        max_possible = high * Decimal(k)
        if (
            target_sum < min_possible - _WEIGHT_SUM_TOL
            or target_sum > max_possible + _WEIGHT_SUM_TOL
        ):
            # Infeasible box-sum geometry: clamp to [low, high] without claiming exact sum satisfaction.
            return tuple(
                max(low, min(high, w.quantize(_WEIGHT_QUANT, rounding=ROUND_HALF_EVEN)))
                for w in raw_weights
            )

        # Exact bisection on Lagrange shift tau for sum_i clip(w_i - tau, low, high) == target_sum:
        lo_tau = min(raw_weights) - high - _ONE
        hi_tau = max(raw_weights) - low + _ONE
        for _ in range(96):
            mid_tau = (lo_tau + hi_tau) / Decimal(2)
            cur_sum = sum(
                (max(low, min(high, w - mid_tau)) for w in raw_weights), _ZERO
            )
            if cur_sum > target_sum:
                lo_tau = mid_tau
            else:
                hi_tau = mid_tau

        tau = (lo_tau + hi_tau) / Decimal(2)
        projected = [
            max(
                low,
                min(
                    high,
                    (w - tau).quantize(_WEIGHT_QUANT, rounding=ROUND_HALF_EVEN),
                ),
            )
            for w in raw_weights
        ]
        residual = target_sum - sum(projected, _ZERO)
        # Distribute exact quantized residual deterministically across coordinates with slack:
        step_dir = _ONE if residual >= _ZERO else _NEG_ONE
        rem = abs(residual)
        order = sorted(
            range(k),
            key=lambda idx: (
                -(high - projected[idx])
                if step_dir > _ZERO
                else -(projected[idx] - low),
                idx,
            ),
        )
        for idx in order:
            if rem == _ZERO:
                break
            cap = (
                (high - projected[idx]) if step_dir > _ZERO else (projected[idx] - low)
            )
            if cap <= _ZERO:
                continue
            delta = min(rem, cap)
            projected[idx] = projected[idx] + step_dir * delta
            rem -= delta

        return tuple(projected)


# ---------------------------------------------------------------------------
# Input Panel, Search Spec & Exact Decimal Portfolio Evaluation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FactorCombinationPanelInput:
    """Point-in-time aligned multi-factor panels, asset close prices, and optional correlation matrix."""

    universe_ref: ObjectRef
    dataset_refs: tuple[ObjectRef, ...]
    factor_inputs: tuple[FactorPanelSeriesInput, ...]
    timestamps_ns: tuple[int, ...]
    as_of_ns: int
    asset_ids: tuple[str, ...]
    close_prices: Mapping[str, Sequence[Decimal | str | int | None]]
    corr_matrix: FactorCorrelationMatrix | None = None
    corr_tile_store: CorrelationTileStore | None = None
    visibility_partition: str = "dev"
    holdout_boundary_ns: int | None = None

    def __post_init__(self) -> None:
        require_instance(self.universe_ref, ObjectRef, FactorCombinationError)
        if self.visibility_partition not in ("dev", "holdout"):
            raise FactorCombinationError(
                "visibility_partition must be 'dev' or 'holdout'"
            )
        ds_tuple = tuple(self.dataset_refs)
        if not ds_tuple:
            raise FactorCombinationError("dataset_refs must be non-empty")
        for ref in ds_tuple:
            require_instance(ref, ObjectRef, FactorCombinationError)
            if ref.kind not in DATASET_KINDS:
                raise FactorCombinationError(f"Invalid dataset_ref kind {ref.kind!r}")
        object.__setattr__(self, "dataset_refs", ds_tuple)

        factors = tuple(self.factor_inputs)
        if len(factors) < 2:
            raise FactorCombinationError(
                "Multi-factor combination requires at least 2 factor_inputs"
            )
        seen_slots: set[tuple[str, str, str]] = set()
        for f_in in factors:
            require_instance(f_in, FactorPanelSeriesInput, FactorCombinationError)
            if f_in.factor_ref.kind not in FACTOR_REF_KINDS:
                raise FactorCombinationError("Invalid factor_ref kind")
            if f_in.factor_ref.identity_slot in seen_slots:
                raise FactorCombinationError(
                    f"Duplicate factor_ref {f_in.factor_ref.canonical_uri}"
                )
            seen_slots.add(f_in.factor_ref.identity_slot)
        object.__setattr__(self, "factor_inputs", factors)

        if self.visibility_partition == "dev":
            for check_ref in (
                self.universe_ref,
                *ds_tuple,
                *(f.factor_ref for f in factors),
            ):
                if _contains_holdout_token(check_ref.id):
                    raise HoldoutContaminationError(
                        f"Holdout reference {check_ref.id!r} forbidden in dev combination panel"
                    )

        ts_tuple = tuple(self.timestamps_ns)
        if len(ts_tuple) < 4:
            raise FactorCombinationError("timestamps_ns requires at least 4 bars")
        prev_ts = -1
        for ts in ts_tuple:
            unix_nanos(ts)
            if ts <= prev_ts:
                raise FactorCombinationError(
                    "timestamps_ns must be strictly increasing"
                )
            prev_ts = ts
        unix_nanos(self.as_of_ns)
        if ts_tuple[-1] > self.as_of_ns:
            raise PitLookaheadError("Panel timestamp exceeds as_of_ns")
        if self.visibility_partition == "dev" and self.holdout_boundary_ns is not None:
            unix_nanos(self.holdout_boundary_ns)
            if ts_tuple[-1] >= self.holdout_boundary_ns:
                raise HoldoutContaminationError(
                    "Dev combination panel crossed holdout_boundary_ns"
                )
        object.__setattr__(self, "timestamps_ns", ts_tuple)

        ordered_assets = tuple(sorted(set(self.asset_ids)))
        if not ordered_assets or len(ordered_assets) != len(tuple(self.asset_ids)):
            raise FactorCombinationError("asset_ids must be non-empty and unique")
        object.__setattr__(self, "asset_ids", ordered_assets)
        t_len = len(ts_tuple)

        for f_in in factors:
            if set(f_in.values_by_asset.keys()) != set(ordered_assets):
                raise FactorCombinationError(
                    f"Factor {f_in.factor_ref.id} asset keys mismatch"
                )
            for aid in ordered_assets:
                if len(f_in.values_by_asset[aid]) != t_len:
                    raise FactorCombinationError("Factor series length != T")

        if set(self.close_prices.keys()) != set(ordered_assets):
            raise FactorCombinationError("close_prices keys must match asset_ids")
        cleaned_closes: dict[str, tuple[Decimal | None, ...]] = {}
        for aid in ordered_assets:
            seq = self.close_prices[aid]
            if len(seq) != t_len:
                raise FactorCombinationError("close_prices length != T")
            cleaned_closes[aid] = tuple(
                None
                if v is None
                else parse_exact_decimal(
                    v,
                    field_name=f"close_prices.{aid}",
                    allow_negative=False,
                    allow_zero=False,
                )
                for v in seq
            )
        object.__setattr__(self, "close_prices", MappingProxyType(cleaned_closes))

        if self.corr_matrix is not None:
            require_instance(
                self.corr_matrix, FactorCorrelationMatrix, FactorCombinationError
            )
            if self.corr_tile_store is None:
                raise FactorCombinationError(
                    "corr_tile_store is required when corr_matrix is provided"
                )
            require_instance(
                self.corr_tile_store, CorrelationTileStore, FactorCombinationError
            )

    @property
    def factor_refs(self) -> tuple[ObjectRef, ...]:
        return tuple(f.factor_ref for f in self.factor_inputs)

    @property
    def num_factors(self) -> int:
        return len(self.factor_inputs)

    @property
    def num_bars(self) -> int:
        return len(self.timestamps_ns)

    @property
    def num_assets(self) -> int:
        return len(self.asset_ids)


@dataclass(frozen=True)
class FactorCombinationSearchSpec:
    """Search space, objective, constraints, and window specification for Task 4 optimization."""

    combination_id: str
    emitted_factor_id: str
    train_window: TimeWindow
    val_window: TimeWindow
    bar_duration_ns: int
    label_horizon_bars: int = 1
    purge_bars: int = 1
    embargo_bars: int = 1
    combination_version: int | str = 1
    emitted_factor_version: int | str = 1
    objective: str = "net_sharpe"
    direction: str | None = None
    search_method: str = "sobol"
    seed: int = 42
    max_trials: int = 16
    batch_size: int = 4
    rebalance_horizons: tuple[int, ...] = (1,)
    turnover_penalties: tuple[Decimal | str, ...] = (Decimal("0"), Decimal("0.20"))
    shrinkages: tuple[Decimal | str, ...] = (Decimal("0"), Decimal("0.25"))
    thresholds: tuple[Decimal | str, ...] = (Decimal("0"),)
    explicit_weight_candidates: tuple[tuple[Decimal | str, ...], ...] = ()
    project_generated_weights: bool = True
    constraints: CombinationConstraints = CombinationConstraints()
    cost_model: CombinationCostModel = CombinationCostModel()
    audit_folds: int = 4
    audit_block_size: int = 2
    audit_bootstrap_draws: int = 199
    license_policy: LicensePolicy | None = None
    source_tag: str = "research_combo_optimizer"

    def __post_init__(self) -> None:
        check_object_id(self.combination_id, field_name="combination_id")
        check_object_id(self.emitted_factor_id, field_name="emitted_factor_id")
        check_pinned_version(self.combination_version)
        check_pinned_version(self.emitted_factor_version)
        if _contains_holdout_token(self.combination_id) or _contains_holdout_token(
            self.emitted_factor_id
        ):
            raise HoldoutContaminationError(
                "Holdout token forbidden in combination_id / emitted_factor_id"
            )
        require_instance(self.train_window, TimeWindow, FactorCombinationError)
        require_instance(self.val_window, TimeWindow, FactorCombinationError)
        check_int(self.bar_duration_ns, low=1, high=366 * 86_400_000_000_000)
        check_int(self.label_horizon_bars, low=1, high=5_000)
        check_int(self.purge_bars, low=0, high=5_000)
        check_int(self.embargo_bars, low=0, high=5_000)
        if self.purge_bars < self.label_horizon_bars:
            raise LabelLeakageError(
                f"purge_bars ({self.purge_bars}) < label_horizon_bars ({self.label_horizon_bars})"
            )
        req_gap = (self.purge_bars + self.embargo_bars) * self.bar_duration_ns
        if self.val_window.start_ns - self.train_window.end_ns < req_gap:
            raise LabelLeakageError(
                "Validation window overlaps train_window + (purge_bars + embargo_bars)"
            )

        if self.objective not in COMBINATION_OBJECTIVES:
            raise FactorCombinationError(
                f"Unsupported objective {self.objective!r}; expected {COMBINATION_OBJECTIVES}"
            )
        resolved_dir = (
            OBJECTIVE_DEFAULT_DIRECTION[self.objective]
            if self.direction is None
            else self.direction
        )
        if resolved_dir not in ("maximize", "minimize"):
            raise FactorCombinationError("direction must be 'maximize' or 'minimize'")
        object.__setattr__(self, "direction", resolved_dir)

        if self.search_method not in COMBINATION_SEARCH_METHODS:
            raise FactorCombinationError(
                f"search_method must be one of {COMBINATION_SEARCH_METHODS}"
            )
        check_int(self.seed, low=0, high=2**31 - 1)
        check_int(self.max_trials, low=1, high=251)
        check_int(self.batch_size, low=1, high=self.max_trials)
        check_int(self.audit_folds, low=2, high=12)
        check_int(self.audit_block_size, low=1, high=64)
        check_int(self.audit_bootstrap_draws, low=99, high=1999)

        if not self.rebalance_horizons:
            raise FactorCombinationError("rebalance_horizons must be non-empty")
        for rh in self.rebalance_horizons:
            check_int(rh, low=1, high=252)

        tp_clean = tuple(
            parse_exact_decimal(
                x,
                field_name="turnover_penalties",
                allow_negative=False,
                allow_zero=True,
            )
            for x in self.turnover_penalties
        )
        sh_clean = tuple(
            parse_exact_decimal(
                x, field_name="shrinkages", allow_negative=False, allow_zero=True
            )
            for x in self.shrinkages
        )
        th_clean = tuple(
            parse_exact_decimal(
                x, field_name="thresholds", allow_negative=False, allow_zero=True
            )
            for x in self.thresholds
        )
        exp_clean = tuple(
            tuple(
                parse_exact_decimal(
                    w,
                    field_name="explicit_weight_candidates",
                    allow_negative=True,
                    allow_zero=True,
                )
                for w in vec
            )
            for vec in self.explicit_weight_candidates
        )
        object.__setattr__(self, "turnover_penalties", tp_clean)
        object.__setattr__(self, "shrinkages", sh_clean)
        object.__setattr__(self, "thresholds", th_clean)
        object.__setattr__(self, "explicit_weight_candidates", exp_clean)
        require_instance(
            self.constraints, CombinationConstraints, FactorCombinationError
        )
        require_instance(self.cost_model, CombinationCostModel, FactorCombinationError)
        check_object_id(self.source_tag, field_name="source_tag")


@dataclass(frozen=True)
class CombinationTrialResult:
    """Complete evaluation & constraint audit record for one candidate trial."""

    trial_id: str
    trial_index: int
    round_number: int
    origin: str
    factor_refs: tuple[ObjectRef, ...]
    weights: tuple[Decimal, ...]
    strategy_params: CombinationStrategyParams
    train_metrics: PortfolioWindowMetrics
    val_metrics: PortfolioWindowMetrics
    train_objective_value: Decimal
    val_objective_value: Decimal
    active_factor_count: int
    active_max_pairwise_corr: Decimal | None
    constraints_satisfied: bool
    constraint_violations: tuple[ConstraintViolation, ...]

    def weights_by_factor_id(self) -> dict[str, str]:
        return {
            ref.id: (_wire_str(w) or "0")
            for ref, w in zip(self.factor_refs, self.weights, strict=True)
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "trial_id": self.trial_id,
            "trial_index": self.trial_index,
            "round_number": self.round_number,
            "origin": self.origin,
            "weights": [_wire_str(w) for w in self.weights],
            "weights_by_factor": self.weights_by_factor_id(),
            "strategy_params": self.strategy_params.to_dict(),
            "train_metrics": self.train_metrics.to_dict(),
            "val_metrics": self.val_metrics.to_dict(),
            "train_objective_value": _wire_str(self.train_objective_value),
            "val_objective_value": _wire_str(self.val_objective_value),
            "active_factor_count": self.active_factor_count,
            "active_max_pairwise_corr": _wire_str(self.active_max_pairwise_corr),
            "constraints_satisfied": self.constraints_satisfied,
            "constraint_violations": [v.to_dict() for v in self.constraint_violations],
        }


@dataclass(frozen=True)
class FactorCombinationSearchManifest:
    """Full candidate trial set, baselines, multiple-testing audit, and scope disclaimer (`factor-combination-manifest.v1`)."""

    combination_id: str
    combination_version: int | str
    manifest_digest: str
    factor_refs: tuple[ObjectRef, ...]
    corr_matrix_ref: ObjectRef | None
    objective: str
    direction: str
    search_method: str
    seed: int
    constraints: CombinationConstraints
    cost_model: CombinationCostModel
    train_window: TimeWindow
    val_window: TimeWindow
    trials: tuple[CombinationTrialResult, ...]
    selected_trial: CombinationTrialResult | None
    equal_weight_baseline: CombinationTrialResult
    best_single_factor_baseline: CombinationTrialResult
    single_factor_baselines: tuple[CombinationTrialResult, ...]
    selection_rationale: dict[str, Any]
    multiple_testing_audit: dict[str, Any]
    optimality_scope: dict[str, Any]
    search_round_keys: tuple[str, ...]
    emitted_factor_envelope: Envelope | None
    emitted_panel_values: Mapping[str, tuple[Decimal | None, ...]] | None
    emitted_panel_rows: tuple[dict[str, Any], ...] | None
    uses_holdout: bool = False
    review_state: str = "candidate"
    trading_enabled: bool = False
    schema_version: str = FACTOR_COMBINATION_MANIFEST_SCHEMA

    def __post_init__(self) -> None:
        if self.uses_holdout is not False:
            raise HoldoutContaminationError(
                "Development combination search manifest must NEVER consume Holdout"
            )
        if self.trading_enabled is not False:
            raise FactorCombinationError(
                "Combination search output must NEVER auto-enable trading"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "combination_id": self.combination_id,
            "combination_version": self.combination_version,
            "manifest_digest": self.manifest_digest,
            "uses_holdout": self.uses_holdout,
            "review_state": self.review_state,
            "trading_enabled": self.trading_enabled,
            "factor_refs": [r.to_dict() for r in self.factor_refs],
            "corr_matrix_ref": (
                None if self.corr_matrix_ref is None else self.corr_matrix_ref.to_dict()
            ),
            "objective": self.objective,
            "direction": self.direction,
            "search_method": self.search_method,
            "seed": self.seed,
            "constraints": self.constraints.to_dict(),
            "cost_model": self.cost_model.to_dict(),
            "train_window": self.train_window.to_dict(),
            "val_window": self.val_window.to_dict(),
            "trials": [t.to_dict() for t in self.trials],
            "selected_trial": (
                None if self.selected_trial is None else self.selected_trial.to_dict()
            ),
            "baselines": {
                "equal_weight": self.equal_weight_baseline.to_dict(),
                "best_single_factor": self.best_single_factor_baseline.to_dict(),
                "all_single_factors": [
                    b.to_dict() for b in self.single_factor_baselines
                ],
            },
            "selection_rationale": self.selection_rationale,
            "multiple_testing_audit": self.multiple_testing_audit,
            "optimality_scope": self.optimality_scope,
            "search_round_keys": list(self.search_round_keys),
            "emitted_factor_ref": (
                None
                if self.emitted_factor_envelope is None
                else self.emitted_factor_envelope.ref.to_dict()
            ),
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())


# ---------------------------------------------------------------------------
# Exact Decimal Portfolio Simulation & Constraint Verifier
# ---------------------------------------------------------------------------


def _compute_composite_panel(
    panel: FactorCombinationPanelInput,
    weights: Sequence[Decimal],
) -> dict[str, tuple[Decimal | None, ...]]:
    out: dict[str, tuple[Decimal | None, ...]] = {}
    with localcontext(RESEARCH_CONTEXT):
        for aid in panel.asset_ids:
            row: list[Decimal | None] = []
            for t_idx in range(panel.num_bars):
                acc = _ZERO
                active = False
                for w, f_in in zip(weights, panel.factor_inputs, strict=True):
                    if w == _ZERO:
                        continue
                    v = f_in.values_by_asset[aid][t_idx]
                    if isinstance(v, Decimal):
                        acc += w * v
                        active = True
                row.append((_quantize_wire(acc) or _ZERO) if active else None)
            out[aid] = tuple(row)
    return out


def _evaluate_exact_decimal_portfolio(
    panel: FactorCombinationPanelInput,
    composite_scores: Mapping[str, tuple[Decimal | None, ...]],
    *,
    bar_indices: Sequence[int],
    strategy_params: CombinationStrategyParams,
    cost_model: CombinationCostModel,
    long_only_assets: bool,
) -> PortfolioWindowMetrics:
    """Evaluate post-cost portfolio returns, turnover, Sharpe, drawdown, and Rank-IC strictly in Decimal."""
    if not bar_indices:
        raise FactorCombinationError("Evaluation bar_indices must be non-empty")

    damp = strategy_params.turnover_penalty
    thresh = strategy_params.threshold
    assert isinstance(damp, Decimal) and isinstance(thresh, Decimal)
    fee_rate = cost_model.total_linear_bps / _TEN_THOUSAND
    borrow_per_bar = (
        (cost_model.borrow_bps_annual / _TEN_THOUSAND)
        / Decimal(cost_model.periods_per_year)
        if isinstance(cost_model.borrow_bps_annual, Decimal)
        else _ZERO
    )

    period_nets: list[Decimal] = []
    period_grosses: list[Decimal] = []
    turnovers: list[Decimal] = []
    bar_rics: list[Decimal] = []
    missing_periods = 0
    total_fees = _ZERO

    current_pos: dict[str, Decimal] = {aid: _ZERO for aid in panel.asset_ids}

    with localcontext(RESEARCH_CONTEXT):
        for step_offset, (t_idx, end) in enumerate(zip(bar_indices, bar_indices[1:])):
            if end != t_idx + 1:
                raise FactorCombinationError("Non-contiguous evaluation window")
            if t_idx + 1 >= panel.num_bars:
                break

            # Compute asset 1-bar simple forward returns r_{t -> t+1}:
            asset_rets: dict[str, Decimal] = {}
            valid_scores: dict[str, Decimal] = {}
            for aid in panel.asset_ids:
                c0 = panel.close_prices[aid][t_idx]
                c1 = panel.close_prices[aid][t_idx + 1]
                if isinstance(c0, Decimal) and c0 > _ZERO:
                    if isinstance(c1, Decimal):
                        asset_rets[aid] = (c1 / c0) - _ONE
                    sc = composite_scores[aid][t_idx]
                    if sc is not None:
                        valid_scores[aid] = sc

            paired = sorted(valid_scores.keys() & asset_rets.keys())
            if panel.num_assets >= 2 and len(paired) >= 2:
                xs = [valid_scores[aid] for aid in paired]
                ys = [asset_rets[aid] for aid in paired]
                ric = rank_correlation(xs, ys)
                if ric is not None:
                    bar_rics.append(ric)

            # Rebalance on schedule (step_offset % rebalance_horizon == 0), otherwise hold drifted positions:
            if step_offset % strategy_params.rebalance_horizon == 0:
                target_pos: dict[str, Decimal] = {aid: _ZERO for aid in panel.asset_ids}
                if panel.num_assets == 1:
                    only_aid = panel.asset_ids[0]
                    sc_val = valid_scores.get(only_aid)
                    if sc_val is not None and abs(sc_val) > thresh:
                        if sc_val > _ZERO:
                            target_pos[only_aid] = _ONE
                        elif not long_only_assets:
                            target_pos[only_aid] = _NEG_ONE
                elif valid_scores:
                    if long_only_assets:
                        pos_raw = {
                            aid: (sc if sc > thresh else _ZERO)
                            for aid, sc in valid_scores.items()
                        }
                        if all(v == _ZERO for v in pos_raw.values()):
                            # Rank-shifted positive tilt across valid cross-section when raw scores <= threshold:
                            min_sc = min(valid_scores.values())
                            pos_raw = {
                                aid: (
                                    (sc - min_sc) if (sc - min_sc) > thresh else _ZERO
                                )
                                for aid, sc in valid_scores.items()
                            }
                        l1 = sum(pos_raw.values(), _ZERO)
                        if l1 > _ZERO:
                            for aid, val in pos_raw.items():
                                target_pos[aid] = val / l1
                    else:
                        mean_sc = sum(valid_scores.values(), _ZERO) / Decimal(
                            len(valid_scores)
                        )
                        centered = {
                            aid: (
                                (sc - mean_sc) if abs(sc - mean_sc) > thresh else _ZERO
                            )
                            for aid, sc in valid_scores.items()
                        }
                        l1 = sum((abs(v) for v in centered.values()), _ZERO)
                        if l1 > _ZERO:
                            for aid, val in centered.items():
                                target_pos[aid] = val / l1

                exec_pos = {
                    aid: (_ONE - damp) * target_pos[aid] + damp * current_pos[aid]
                    for aid in panel.asset_ids
                }
            else:
                exec_pos = dict(current_pos)

            step_turnover = sum(
                (abs(exec_pos[aid] - current_pos[aid]) for aid in panel.asset_ids),
                _ZERO,
            )
            short_exposure = sum(
                (
                    abs(exec_pos[aid])
                    for aid in panel.asset_ids
                    if exec_pos[aid] < _ZERO
                ),
                _ZERO,
            )
            fee_cost = step_turnover * fee_rate + short_exposure * borrow_per_bar
            turnovers.append(step_turnover)
            total_fees += fee_cost
            if any(
                weight and aid not in asset_rets for aid, weight in exec_pos.items()
            ):
                # The decision and costs are known, but drift and subsequent P&L are not.
                missing_periods += 1
                break
            gross_ret = sum(
                (exec_pos[aid] * asset_rets.get(aid, _ZERO) for aid in panel.asset_ids),
                _ZERO,
            )
            net_ret = (_ONE + gross_ret) * (
                _ONE - min(Decimal("0.9999"), fee_cost)
            ) - _ONE

            period_grosses.append(gross_ret)
            period_nets.append(net_ret)

            # Drift asset weights through realized asset return to next bar open/close:
            denom = _ONE + gross_ret
            if denom <= _ZERO or net_ret <= -_ONE:
                # Retain the terminal loss, including short-side deficits. There is
                # no remaining capital to fund another rebalance.
                break
            current_pos = {
                aid: (exec_pos[aid] * (_ONE + asset_rets.get(aid, _ZERO))) / denom
                for aid in panel.asset_ids
            }

        n_per = len(period_nets)
        if n_per == 0:
            return PortfolioWindowMetrics(
                evaluated_periods=0,
                net_return=_ZERO,
                gross_return=_ZERO,
                mean_period_net_return=_ZERO,
                annualized_volatility=_ZERO,
                net_sharpe=_ZERO,
                max_drawdown=_ZERO,
                calmar_drawdown=_ZERO,
                mean_turnover=turnovers[0] if turnovers else _ZERO,
                total_fee_cost=total_fees,
                missing_periods=missing_periods,
                rank_ic=None,
                period_net_returns=(),
            )

        eq_net = _ONE
        eq_gross = _ONE
        peak_eq = _ONE
        max_dd = _ZERO
        for gr, nr in zip(period_grosses, period_nets, strict=True):
            eq_gross *= _ONE + gr
            eq_net *= _ONE + nr
            if eq_net > peak_eq:
                peak_eq = eq_net
            dd = (peak_eq - eq_net) / peak_eq if peak_eq > _ZERO else _ZERO
            if dd > max_dd:
                max_dd = dd

        cum_net = eq_net - _ONE
        cum_gross = eq_gross - _ONE
        mean_net = sum(period_nets, _ZERO) / Decimal(n_per)
        if n_per >= 2:
            var_net = sum(
                ((r - mean_net) * (r - mean_net) for r in period_nets), _ZERO
            ) / Decimal(n_per - 1)
            std_net = var_net.sqrt() if var_net > _ZERO else _ZERO
        else:
            std_net = _ZERO

        ann_factor = Decimal(cost_model.periods_per_year).sqrt()
        ann_vol = std_net * ann_factor
        sharpe = (
            (mean_net / std_net) * ann_factor if std_net > Decimal("1e-15") else _ZERO
        )
        calmar = (
            (cum_net / max_dd)
            if max_dd > Decimal("1e-9")
            else (cum_net * Decimal("100") if cum_net > _ZERO else _ZERO)
        )
        mean_to = sum(turnovers, _ZERO) / Decimal(len(turnovers))
        mean_ric = (
            None
            if panel.num_assets == 1 or not bar_rics
            else (
                _quantize_wire(sum(bar_rics, _ZERO) / Decimal(len(bar_rics))) or _ZERO
            )
        )

        return PortfolioWindowMetrics(
            evaluated_periods=n_per,
            net_return=_quantize_wire(cum_net) or _ZERO,
            gross_return=_quantize_wire(cum_gross) or _ZERO,
            mean_period_net_return=_quantize_wire(mean_net) or _ZERO,
            annualized_volatility=_quantize_wire(ann_vol) or _ZERO,
            net_sharpe=_quantize_wire(sharpe) or _ZERO,
            max_drawdown=_quantize_wire(max_dd) or _ZERO,
            calmar_drawdown=_quantize_wire(calmar) or _ZERO,
            mean_turnover=_quantize_wire(mean_to) or _ZERO,
            total_fee_cost=_quantize_wire(total_fees) or _ZERO,
            rank_ic=mean_ric,
            period_net_returns=tuple(_quantize_wire(r) or _ZERO for r in period_nets),
            liquidated=period_nets[-1] <= -_ONE,
            missing_periods=missing_periods,
        )


def _check_trial_constraints(
    *,
    factor_refs: Sequence[ObjectRef],
    weights: Sequence[Decimal],
    val_metrics: PortfolioWindowMetrics,
    constraints: CombinationConstraints,
    corr_submatrix: Sequence[Sequence[Decimal | None]] | None,
) -> tuple[bool, tuple[ConstraintViolation, ...], Decimal | None]:
    violations: list[ConstraintViolation] = []
    assert (
        isinstance(constraints.sum_weights, Decimal)
        and isinstance(constraints.min_weight, Decimal)
        and isinstance(constraints.max_weight, Decimal)
        and isinstance(constraints.max_turnover, Decimal)
        and isinstance(constraints.max_pairwise_corr, Decimal)
    )

    with localcontext(RESEARCH_CONTEXT):
        w_sum = sum(weights, _ZERO)
        if abs(w_sum - constraints.sum_weights) > _WEIGHT_SUM_TOL:
            violations.append(
                ConstraintViolation(
                    constraint_name="sum_weights",
                    limit=_wire_str(constraints.sum_weights) or "0",
                    observed=_wire_str(w_sum) or "0",
                    detail=f"Sum of factor weights {_wire_str(w_sum)} != required {_wire_str(constraints.sum_weights)}",
                )
            )

        for ref, w in zip(factor_refs, weights, strict=True):
            if constraints.long_only and w < _ZERO:
                violations.append(
                    ConstraintViolation(
                        constraint_name="long_only",
                        limit="0",
                        observed=_wire_str(w) or "0",
                        detail=f"Factor {ref.id} has negative weight {_wire_str(w)} under long_only=True",
                    )
                )
            if w < constraints.min_weight - _WEIGHT_SUM_TOL:
                violations.append(
                    ConstraintViolation(
                        constraint_name="min_weight",
                        limit=_wire_str(constraints.min_weight) or "0",
                        observed=_wire_str(w) or "0",
                        detail=f"Factor {ref.id} weight {_wire_str(w)} < min_weight {_wire_str(constraints.min_weight)}",
                    )
                )
            if w > constraints.max_weight + _WEIGHT_SUM_TOL:
                violations.append(
                    ConstraintViolation(
                        constraint_name="max_weight",
                        limit=_wire_str(constraints.max_weight) or "0",
                        observed=_wire_str(w) or "0",
                        detail=f"Factor {ref.id} weight {_wire_str(w)} > max_weight {_wire_str(constraints.max_weight)}",
                    )
                )

        if val_metrics.mean_turnover > constraints.max_turnover:
            violations.append(
                ConstraintViolation(
                    constraint_name="max_turnover",
                    limit=_wire_str(constraints.max_turnover) or "0",
                    observed=_wire_str(val_metrics.mean_turnover) or "0",
                    detail=(
                        f"Observed validation mean_turnover {_wire_str(val_metrics.mean_turnover)} "
                        f"exceeds max_turnover {_wire_str(constraints.max_turnover)}"
                    ),
                )
            )

        max_active_corr: Decimal | None = None
        if corr_submatrix is not None:
            active_indices = [
                i for i, w in enumerate(weights) if abs(w) > Decimal("1e-9")
            ]
            for pos_a, i in enumerate(active_indices):
                for j in active_indices[pos_a + 1 :]:
                    c_ij = corr_submatrix[i][j]
                    if c_ij is None:
                        continue
                    abs_c = abs(c_ij)
                    if max_active_corr is None or abs_c > max_active_corr:
                        max_active_corr = abs_c
                    if abs_c > constraints.max_pairwise_corr:
                        violations.append(
                            ConstraintViolation(
                                constraint_name="max_pairwise_corr",
                                limit=_wire_str(constraints.max_pairwise_corr) or "0",
                                observed=_wire_str(abs_c) or "0",
                                detail=(
                                    f"Active factors ({factor_refs[i].id}, {factor_refs[j].id}) "
                                    f"have |corr|={_wire_str(abs_c)} > {_wire_str(constraints.max_pairwise_corr)}"
                                ),
                            )
                        )

    return (len(violations) == 0, tuple(violations), max_active_corr)


# ---------------------------------------------------------------------------
# Candidate Pool Generation, Search Round Replay & Multiple-Testing Audit
# ---------------------------------------------------------------------------


def _greedy_noncollinear_subsets(
    num_factors: int,
    corr_submatrix: Sequence[Sequence[Decimal | None]] | None,
    max_pairwise_corr: Decimal,
) -> list[tuple[int, ...]]:
    """Build greedy independent factor index subsets where all active pairs obey |corr| <= max_pairwise_corr."""
    if corr_submatrix is None:
        return [tuple(range(num_factors))]
    subsets: list[tuple[int, ...]] = []
    seen: set[tuple[int, ...]] = set()
    for start in range(num_factors):
        kept = [start]
        for offset in range(1, num_factors):
            cand = (start + offset) % num_factors
            ok = True
            for r in kept:
                c_val = corr_submatrix[cand][r]
                if c_val is not None and abs(c_val) > max_pairwise_corr:
                    ok = False
                    break
            if ok:
                kept.append(cand)
        ordered = tuple(sorted(kept))
        if ordered not in seen:
            seen.add(ordered)
            subsets.append(ordered)
    subsets.sort(key=lambda s: (-len(s), s))
    return subsets


def _project_sparse_subset_weights(
    num_factors: int,
    active_subset: Sequence[int],
    raw_active: Sequence[Decimal],
    *,
    low: Decimal,
    high: Decimal,
    target_sum: Decimal,
) -> tuple[Decimal, ...]:
    proj_sub = project_weights_to_box_sum(
        raw_active, low=low, high=high, target_sum=target_sum
    )
    full = [_ZERO] * num_factors
    for idx, val in zip(active_subset, proj_sub, strict=True):
        full[idx] = val
    return tuple(full)


def _generate_candidate_catalog(
    num_factors: int,
    spec: FactorCombinationSearchSpec,
    *,
    corr_submatrix: Sequence[Sequence[Decimal | None]] | None = None,
) -> list[tuple[str, tuple[Decimal, ...], CombinationStrategyParams]]:
    """Build deterministic joint (weights, strategy_params) candidate pool."""
    assert (
        isinstance(spec.constraints.sum_weights, Decimal)
        and isinstance(spec.constraints.max_weight, Decimal)
        and isinstance(spec.constraints.max_pairwise_corr, Decimal)
    )
    low_b = spec.constraints.effective_min_weight
    high_b = spec.constraints.max_weight
    sum_b = spec.constraints.sum_weights
    max_c = spec.constraints.max_pairwise_corr

    eq_raw = tuple(sum_b / Decimal(num_factors) for _ in range(num_factors))
    eq_proj = project_weights_to_box_sum(
        eq_raw, low=low_b, high=high_b, target_sum=sum_b
    )

    param_combos: list[CombinationStrategyParams] = []
    for rh in spec.rebalance_horizons:
        for tp in spec.turnover_penalties:
            for sh in spec.shrinkages:
                for th in spec.thresholds:
                    param_combos.append(
                        CombinationStrategyParams(
                            rebalance_horizon=rh,
                            turnover_penalty=tp,
                            shrinkage=sh,
                            threshold=th,
                        )
                    )

    candidates: list[tuple[str, tuple[Decimal, ...], CombinationStrategyParams]] = []
    seen_sigs: set[bytes] = set()

    def _add(
        origin: str, w_vec: tuple[Decimal, ...], sp: CombinationStrategyParams
    ) -> None:
        sig = encode(
            {
                "w": [_wire_str(w) for w in w_vec],
                "p": sp.to_dict(),
            }
        )
        if sig not in seen_sigs and len(candidates) < 251:
            seen_sigs.add(sig)
            candidates.append((origin, w_vec, sp))

    # 1. Include caller's explicit weight candidates verbatim (preserving unprojected infeasible tests when requested):
    default_sp = param_combos[0]
    for idx, raw_vec in enumerate(spec.explicit_weight_candidates):
        if len(raw_vec) != num_factors:
            raise FactorCombinationError(
                f"explicit_weight_candidates[{idx}] length {len(raw_vec)} != num_factors={num_factors}"
            )
        w_cand = tuple(_quantize_wire(Decimal(w)) or _ZERO for w in raw_vec)
        _add("explicit_candidate", w_cand, default_sp)

    # 1b. When 0 is a valid inactive weight (low_b <= 0 <= high_b), seed correlation-screened sparse subsets first:
    if low_b <= _ZERO <= high_b and corr_submatrix is not None:
        subsets = _greedy_noncollinear_subsets(num_factors, corr_submatrix, max_c)
        for s_i, sub in enumerate(subsets):
            if len(sub) == num_factors or not low_b * len(sub) <= sum_b <= high_b * len(
                sub
            ):
                continue
            eq_sub = tuple(sum_b / Decimal(len(sub)) for _ in sub)
            sparse_w = _project_sparse_subset_weights(
                num_factors,
                sub,
                eq_sub,
                low=low_b,
                high=high_b,
                target_sum=sum_b,
            )
            for sp in param_combos[:2]:
                _add(f"corr_screened_subset_{s_i}", sparse_w, sp)

    # 2. Generate shrunk & projected multi-factor weight templates across strategy param grid:
    raw_templates: list[tuple[str, tuple[Decimal, ...]]] = [("equal_prior", eq_raw)]
    for i in range(num_factors):
        tilt = [
            sum_b
            * (
                Decimal("0.65")
                if j == i
                else Decimal("0.35") / Decimal(max(1, num_factors - 1))
            )
            for j in range(num_factors)
        ]
        raw_templates.append((f"factor_tilt_{i}", tuple(tilt)))

    for p_idx in range(min(24, max(6, spec.max_trials * 2))):
        pseudo: list[Decimal] = []
        for f_idx in range(num_factors):
            u_int = int.from_bytes(
                sha256(
                    f"combo-dirichlet:{spec.seed}:{p_idx}:{f_idx}".encode("ascii")
                ).digest()[:4],
                "little",
            )
            u_dec = Decimal(u_int + 1) / Decimal((1 << 32) + 2)
            if spec.constraints.long_only:
                pseudo.append(u_dec)
            else:
                pseudo.append(u_dec * Decimal(2) - _ONE)
        tot = sum(pseudo, _ZERO)
        if abs(tot) > Decimal("1e-6"):
            scaled = tuple((x / tot) * sum_b for x in pseudo)
        else:
            scaled = eq_raw
        raw_templates.append((f"seeded_simplex_{p_idx}", scaled))

    with localcontext(RESEARCH_CONTEXT):
        for origin, tmpl_w in raw_templates:
            for sp in param_combos:
                assert isinstance(sp.shrinkage, Decimal)
                blended = tuple(
                    (_ONE - sp.shrinkage) * w + sp.shrinkage * eq_w
                    for w, eq_w in zip(tmpl_w, eq_proj, strict=True)
                )
                final_w = (
                    project_weights_to_box_sum(
                        blended, low=low_b, high=high_b, target_sum=sum_b
                    )
                    if spec.project_generated_weights
                    else tuple(_quantize_wire(x) or _ZERO for x in blended)
                )
                _add(origin, final_w, sp)
                if len(candidates) >= 251:
                    break
            if len(candidates) >= 251:
                break

    return candidates


def _normalize_score_for_research_search(
    objective_value: Decimal, *, direction: str
) -> str:
    """Squash arbitrary exact Decimal objective into [-1, 1] strictly for `research_search.freeze_round`."""
    with localcontext(RESEARCH_CONTEXT):
        signed = objective_value if direction == "maximize" else -objective_value
        bounded = signed / (_ONE + abs(signed))
        q = bounded.quantize(Decimal("0.00000001"), rounding=ROUND_HALF_EVEN)
        q = max(_NEG_ONE, min(_ONE, q))
        return format_exact_decimal(q) or "0"


def _build_multiple_testing_audit(
    *,
    trials: Sequence[CombinationTrialResult],
    equal_weight_baseline: CombinationTrialResult,
    selected_trial: CombinationTrialResult | None,
    spec: FactorCombinationSearchSpec,
) -> dict[str, Any]:
    """Run Holm step-down bootstrap adjustment, CSCV PBO across even folds, and Deflated Sharpe audit."""
    base_rets = equal_weight_baseline.val_metrics.period_net_returns
    n_periods = len(base_rets)

    # 1. Excess return moving-block bootstrap + Holm step-down familywise error adjustment:
    p_values_by_idx: dict[int, Decimal | None] = {}
    bootstrap_by_idx: dict[int, dict[str, Any]] = {}
    for tr in trials:
        cand_rets = tr.val_metrics.period_net_returns
        paired_len = min(len(cand_rets), len(base_rets))
        if paired_len >= 4:
            excess_series = [cand_rets[i] - base_rets[i] for i in range(paired_len)]
            # Split into 2 disjoint halves if large enough, else single fold:
            if paired_len >= max(4, 2 * spec.audit_block_size):
                mid = paired_len // 2
                folds_seq: Sequence[Sequence[Decimal]] = (
                    (excess_series[:mid], excess_series[mid : 2 * mid])
                    if mid >= 2
                    else (excess_series,)
                )
            else:
                folds_seq = (excess_series,)
            diag = excess_diagnostics(
                folds_seq,
                block=min(spec.audit_block_size, max(1, paired_len // 4)),
                draws=spec.audit_bootstrap_draws,
                seed=spec.seed,
            )
            bootstrap_by_idx[tr.trial_index] = diag
            p_raw = diag.get("p_one_sided")
            p_values_by_idx[tr.trial_index] = (
                Decimal(p_raw) if isinstance(p_raw, str) else None
            )
        else:
            bootstrap_by_idx[tr.trial_index] = {
                "status": "insufficient_periods",
                "p_one_sided": None,
                "draws": 0,
            }
            p_values_by_idx[tr.trial_index] = None

    holm_adj = holm(p_values_by_idx)
    holm_table = [
        {
            "trial_id": tr.trial_id,
            "status": bootstrap_by_idx[tr.trial_index]["status"],
            "p_one_sided": bootstrap_by_idx[tr.trial_index].get("p_one_sided"),
            "holm_adjusted_p": _wire_str(holm_adj[tr.trial_index]),
        }
        for tr in trials
    ]

    # 2. CSCV Probability of Backtest Overfitting across even equal validation folds:
    even_folds = spec.audit_folds if spec.audit_folds % 2 == 0 else 4
    fold_len = n_periods // even_folds if even_folds >= 4 else 0
    if fold_len >= 2 and len(trials) >= 2:
        by_trial_scores: dict[int, list[Decimal | None]] = {}
        with localcontext(RESEARCH_CONTEXT):
            for tr in trials:
                c_rets = tr.val_metrics.period_net_returns
                f_scores: list[Decimal | None] = []
                for f_i in range(even_folds):
                    seg = c_rets[f_i * fold_len : (f_i + 1) * fold_len]
                    if len(seg) < fold_len:
                        f_scores.append(None)
                    else:
                        m_seg = sum(seg, _ZERO) / Decimal(len(seg))
                        # Bound to [-1, 1] as exact normalized fold mean return score for CSCV:
                        f_scores.append(m_seg / (_ONE + abs(m_seg)))
                by_trial_scores[tr.trial_index] = f_scores
        cscv_report = cscv(by_trial_scores, [fold_len] * even_folds)
    else:
        cscv_report = {
            "status": "need_even_equal_folds",
            "pbo": None,
            "splits": 0,
        }

    # 3. Exact Decimal multiple-testing Sharpe haircut / deflation diagnostic:
    with localcontext(RESEARCH_CONTEXT):
        sharpes = [tr.val_metrics.net_sharpe for tr in trials]
        m_trials = len(sharpes)
        mean_sr = sum(sharpes, _ZERO) / Decimal(max(1, m_trials))
        if m_trials >= 2:
            var_sr = sum(
                ((s - mean_sr) * (s - mean_sr) for s in sharpes), _ZERO
            ) / Decimal(m_trials - 1)
            std_sr = var_sr.sqrt() if var_sr > _ZERO else _ZERO
            # Deterministic Euler-Mascheroni / Extreme-Value multiple-testing hurdle sqrt(2 * ln(M)) * std_sr:
            ln_m = Decimal(m_trials).ln()
            expected_max_null = std_sr * (Decimal(2) * ln_m).sqrt()
        else:
            std_sr = _ZERO
            expected_max_null = _ZERO

        sel_sr = (
            selected_trial.val_metrics.net_sharpe
            if selected_trial is not None
            else _ZERO
        )
        deflated_excess = sel_sr - expected_max_null

    return {
        "uses_holdout": False,
        "total_trials_audited": len(trials),
        "holm_step_down": holm_table,
        "cscv": cscv_report,
        "deflated_sharpe": {
            "trial_count": m_trials,
            "cross_trial_sharpe_std": _wire_str(std_sr),
            "expected_max_sharpe_hurdle": _wire_str(expected_max_null),
            "selected_val_net_sharpe": (
                None if selected_trial is None else _wire_str(sel_sr)
            ),
            "deflated_sharpe_excess": (
                None if selected_trial is None else _wire_str(deflated_excess)
            ),
        },
    }


def run_factor_combination_search(
    panel: FactorCombinationPanelInput,
    spec: FactorCombinationSearchSpec,
) -> FactorCombinationSearchManifest:
    """Search constrained multi-factor weights & strategy parameters strictly on dev partitions."""
    require_instance(panel, FactorCombinationPanelInput, FactorCombinationError)
    require_instance(spec, FactorCombinationSearchSpec, FactorCombinationError)

    if panel.visibility_partition != "dev":
        raise HoldoutContaminationError(
            "run_factor_combination_search strictly forbids non-dev visibility_partition"
        )
    if spec.val_window.end_ns > panel.as_of_ns:
        raise PitLookaheadError("val_window.end_ns cannot exceed panel.as_of_ns")

    train_bars = [
        idx
        for idx, ts in enumerate(panel.timestamps_ns)
        if spec.train_window.start_ns <= ts <= spec.train_window.end_ns
    ]
    val_bars = [
        idx
        for idx, ts in enumerate(panel.timestamps_ns)
        if spec.val_window.start_ns <= ts <= spec.val_window.end_ns
    ]
    if len(train_bars) < 2 or len(val_bars) < 2:
        raise FactorCombinationError(
            "Both train_window and val_window require >= 2 panel bars"
        )

    corr_submatrix: tuple[tuple[Decimal | None, ...], ...] | None = None
    corr_ref: ObjectRef | None = None
    if panel.corr_matrix is not None and panel.corr_tile_store is not None:
        corr_ref = panel.corr_matrix.envelope.ref
        matrix_factor_set = set(panel.corr_matrix.factor_refs)
        covered_refs = [r for r in panel.factor_refs if r in matrix_factor_set]
        if len(covered_refs) >= 2:
            sub_res = query_correlation_submatrix(
                panel.corr_matrix, panel.corr_tile_store, covered_refs
            )
            cov_pos = {r: idx for idx, r in enumerate(covered_refs)}
            full_grid: list[tuple[Decimal | None, ...]] = []
            for r_row in panel.factor_refs:
                row_cells: list[Decimal | None] = []
                for r_col in panel.factor_refs:
                    if r_row == r_col:
                        row_cells.append(_ONE)
                    elif r_row in cov_pos and r_col in cov_pos:
                        row_cells.append(sub_res.values[cov_pos[r_row]][cov_pos[r_col]])
                    else:
                        row_cells.append(None)
                full_grid.append(tuple(row_cells))
            corr_submatrix = tuple(full_grid)

    assert isinstance(spec.direction, str)
    direction = spec.direction

    def _eval_candidate(
        trial_id: str,
        trial_index: int,
        round_num: int,
        origin: str,
        weights: tuple[Decimal, ...],
        sp: CombinationStrategyParams,
    ) -> CombinationTrialResult:
        comp = _compute_composite_panel(panel, weights)
        tr_m = _evaluate_exact_decimal_portfolio(
            panel,
            comp,
            bar_indices=train_bars,
            strategy_params=sp,
            cost_model=spec.cost_model,
            long_only_assets=False,
        )
        va_m = _evaluate_exact_decimal_portfolio(
            panel,
            comp,
            bar_indices=val_bars,
            strategy_params=sp,
            cost_model=spec.cost_model,
            long_only_assets=False,
        )
        ok, violations, max_corr = _check_trial_constraints(
            factor_refs=panel.factor_refs,
            weights=weights,
            val_metrics=va_m,
            constraints=spec.constraints,
            corr_submatrix=corr_submatrix,
        )
        for phase, window in (("train", train_bars), ("validation", val_bars)):
            total = (len(window) - 1) * len(panel.asset_ids)
            observed = sum(
                comp[a][i] is not None
                and panel.close_prices[a][i] is not None
                and panel.close_prices[a][i + 1] is not None
                for a in panel.asset_ids
                for i in window[:-1]
            )
            if not observed or observed < spec.constraints.min_coverage_ratio * total:
                ok = False
                violations += (
                    ConstraintViolation(
                        constraint_name="min_coverage_ratio",
                        limit=str(spec.constraints.min_coverage_ratio),
                        observed=str(Decimal(observed) / Decimal(total)),
                        detail=f"Insufficient decision and label pairs during {phase}",
                    ),
                )
        if tr_m.missing_periods or va_m.missing_periods:
            ok = False
            violations += (
                ConstraintViolation(
                    constraint_name="missing_return",
                    limit="0",
                    observed=str(tr_m.missing_periods + va_m.missing_periods),
                    detail="Missing label on a held asset",
                ),
            )
        if tr_m.liquidated or va_m.liquidated:
            ok = False
            violations += (
                ConstraintViolation(
                    constraint_name="positive_equity",
                    limit="0",
                    observed=str(min(tr_m.net_return, va_m.net_return) + _ONE),
                    detail="Capital exhausted in training or validation",
                ),
            )
        active_cnt = sum(1 for w in weights if abs(w) > Decimal("1e-9"))
        return CombinationTrialResult(
            trial_id=trial_id,
            trial_index=trial_index,
            round_number=round_num,
            origin=origin,
            factor_refs=panel.factor_refs,
            weights=weights,
            strategy_params=sp,
            train_metrics=tr_m,
            val_metrics=va_m,
            train_objective_value=tr_m.metric_for_objective(spec.objective),
            val_objective_value=va_m.metric_for_objective(spec.objective),
            active_factor_count=active_cnt,
            active_max_pairwise_corr=max_corr,
            constraints_satisfied=ok,
            constraint_violations=violations,
        )

    # Evaluate baselines (equal-weight and every single factor):
    assert isinstance(spec.constraints.sum_weights, Decimal)
    sum_w = spec.constraints.sum_weights
    k_fac = panel.num_factors
    base_sp = CombinationStrategyParams(
        rebalance_horizon=spec.rebalance_horizons[0],
        turnover_penalty=Decimal("0"),
        shrinkage=Decimal("0"),
        threshold=Decimal("0"),
    )
    with localcontext(RESEARCH_CONTEXT):
        eq_w_raw = [
            (sum_w / Decimal(k_fac)).quantize(_WEIGHT_QUANT, rounding=ROUND_HALF_EVEN)
            for _ in range(k_fac)
        ]
        eq_w_raw[0] += sum_w - sum(eq_w_raw, _ZERO)
    eq_baseline = _eval_candidate(
        trial_id="baseline_equal_weight",
        trial_index=-1,
        round_num=0,
        origin="baseline_equal_weight",
        weights=tuple(eq_w_raw),
        sp=base_sp,
    )

    single_baselines: list[CombinationTrialResult] = []
    for idx in range(k_fac):
        s_weights = tuple(sum_w if j == idx else _ZERO for j in range(k_fac))
        single_baselines.append(
            _eval_candidate(
                f"baseline_single_{idx}",
                -(idx + 2),
                0,
                f"baseline_single:{panel.factor_refs[idx].id}",
                s_weights,
                base_sp,
            )
        )

    def _rank_key(val: Decimal) -> Decimal:
        return val if direction == "maximize" else -val

    best_single = max(
        single_baselines,
        key=lambda b: (_rank_key(b.train_objective_value), -abs(b.trial_index)),
    )

    # Execute replayable candidate search via `domain/research_search.py` or projected coordinate descent:
    catalog = _generate_candidate_catalog(k_fac, spec, corr_submatrix=corr_submatrix)
    budget = min(spec.max_trials, len(catalog))
    batch_sz = min(spec.batch_size, budget)

    evaluated_trials: list[CombinationTrialResult] = []
    round_keys: list[str] = []

    if spec.search_method in LEGACY_SEARCH_METHODS:
        explicit_items = [item for item in catalog if item[0] == "explicit_candidate"]
        generated_items = [item for item in catalog if item[0] != "explicit_candidate"]
        for origin, w_vec, sp in explicit_items:
            if len(evaluated_trials) >= budget:
                break
            tr_idx = len(evaluated_trials)
            evaluated_trials.append(
                _eval_candidate(f"trial_{tr_idx:03d}", tr_idx, 0, origin, w_vec, sp)
            )
        if evaluated_trials:
            round_keys.append(
                digest(
                    encode(
                        [
                            "explicit-round-v1",
                            spec.combination_id,
                            [t.trial_id for t in evaluated_trials],
                        ]
                    )
                )
            )

        rem_budget = min(budget - len(evaluated_trials), len(generated_items))
        if rem_budget > 0:
            rem_batch = min(batch_sz, rem_budget)
            space_slots = tuple(range(2, 2 + len(generated_items)))
            ctx_digest = digest(
                encode(
                    [
                        "combo-search-v1",
                        spec.combination_id,
                        str(spec.combination_version),
                        [r.to_dict() for r in panel.factor_refs],
                    ]
                )
            )
            scores_so_far: dict[int, str | None] = {}
            while len(scores_so_far) < rem_budget:
                frozen = freeze_round(
                    space_slots,
                    context=ctx_digest,
                    method=spec.search_method,
                    seed=spec.seed,
                    budget=rem_budget,
                    batch_size=rem_batch,
                    scores=scores_so_far,
                )
                round_keys.append(frozen.key)
                if not frozen.candidates:
                    break
                for slot in frozen.candidates:
                    c_idx = slot - 2
                    origin, w_vec, sp = generated_items[c_idx]
                    tr_idx = len(evaluated_trials)
                    tr_res = _eval_candidate(
                        f"trial_{tr_idx:03d}",
                        tr_idx,
                        frozen.number,
                        origin,
                        w_vec,
                        sp,
                    )
                    evaluated_trials.append(tr_res)
                    scores_so_far[slot] = _normalize_score_for_research_search(
                        tr_res.train_objective_value, direction=direction
                    )
    else:
        # Projected coordinate_descent starting from correlation-screened projected equal-weight:
        low_b = spec.constraints.effective_min_weight
        high_b = spec.constraints.max_weight
        max_c = spec.constraints.max_pairwise_corr
        assert isinstance(high_b, Decimal) and isinstance(max_c, Decimal)
        active_sub = (
            _greedy_noncollinear_subsets(k_fac, corr_submatrix, max_c)[0]
            if (low_b <= _ZERO <= high_b and corr_submatrix is not None)
            else tuple(range(k_fac))
        )
        cur_w = _project_sparse_subset_weights(
            k_fac,
            active_sub,
            tuple(sum_w / Decimal(len(active_sub)) for _ in active_sub),
            low=low_b,
            high=high_b,
            target_sum=sum_w,
        )
        cur_sp = CombinationStrategyParams(
            rebalance_horizon=spec.rebalance_horizons[0],
            turnover_penalty=spec.turnover_penalties[0],  # type: ignore[arg-type]
            shrinkage=spec.shrinkages[0],  # type: ignore[arg-type]
            threshold=spec.thresholds[0],  # type: ignore[arg-type]
        )
        # First include any explicit candidates so constraint audits cover them too:
        for origin, w_vec, sp in catalog:
            if origin != "explicit_candidate" or len(evaluated_trials) >= budget:
                break
            tr_idx = len(evaluated_trials)
            evaluated_trials.append(
                _eval_candidate(f"trial_{tr_idx:03d}", tr_idx, 1, origin, w_vec, sp)
            )

        if len(evaluated_trials) < budget:
            tr_idx = len(evaluated_trials)
            best_cd = _eval_candidate(
                f"trial_{tr_idx:03d}", tr_idx, 1, "coordinate_init", cur_w, cur_sp
            )
            evaluated_trials.append(best_cd)
            step_sizes = (Decimal("0.15"), Decimal("0.05"))
            round_no = 1
            for step in step_sizes:
                round_no += 1
                for i in active_sub:
                    for j in active_sub:
                        if i == j or len(evaluated_trials) >= budget:
                            continue
                        sub_cur = [cur_w[idx] for idx in active_sub]
                        pos_i = active_sub.index(i)
                        pos_j = active_sub.index(j)
                        sub_cur[pos_i] = sub_cur[pos_i] + step
                        sub_cur[pos_j] = sub_cur[pos_j] - step
                        proj_w = _project_sparse_subset_weights(
                            k_fac,
                            active_sub,
                            sub_cur,
                            low=low_b,
                            high=high_b,
                            target_sum=sum_w,
                        )
                        if proj_w == cur_w:
                            continue
                        sp_cand = catalog[len(evaluated_trials) % len(catalog)][2]
                        tr_idx = len(evaluated_trials)
                        cand_res = _eval_candidate(
                            f"trial_{tr_idx:03d}",
                            tr_idx,
                            round_no,
                            f"coordinate_step_{i}_{j}",
                            proj_w,
                            sp_cand,
                        )
                        evaluated_trials.append(cand_res)
                        if cand_res.constraints_satisfied and (
                            not best_cd.constraints_satisfied
                            or _rank_key(cand_res.train_objective_value)
                            > _rank_key(best_cd.train_objective_value)
                        ):
                            cur_w = proj_w
                            best_cd = cand_res
            # If active_sub had size 1 and remaining budget exists, test alternative screened subsets:
            if len(evaluated_trials) < budget:
                for origin, w_vec, sp in catalog:
                    if len(evaluated_trials) >= budget:
                        break
                    if origin.startswith("corr_screened_subset_") and w_vec != cur_w:
                        tr_idx = len(evaluated_trials)
                        evaluated_trials.append(
                            _eval_candidate(
                                f"trial_{tr_idx:03d}",
                                tr_idx,
                                round_no + 1,
                                origin,
                                w_vec,
                                sp,
                            )
                        )
            round_keys.append(
                digest(
                    encode(
                        [
                            "coordinate-descent-v1",
                            spec.combination_id,
                            [t.trial_id for t in evaluated_trials],
                        ]
                    )
                )
            )

    feasible_trials = [t for t in evaluated_trials if t.constraints_satisfied]
    selected: CombinationTrialResult | None = None
    if feasible_trials:
        selected = max(
            feasible_trials,
            key=lambda t: (_rank_key(t.val_objective_value), -t.trial_index),
        )

    audit = _build_multiple_testing_audit(
        trials=evaluated_trials,
        equal_weight_baseline=eq_baseline,
        selected_trial=selected,
        spec=spec,
    )

    if selected is not None:
        vs_eq = selected.val_objective_value - eq_baseline.val_objective_value
        vs_single = selected.val_objective_value - best_single.val_objective_value
        rationale = {
            "status": "feasible_candidate_selected",
            "selected_trial_id": selected.trial_id,
            "feasible_trial_count": len(feasible_trials),
            "rejected_infeasible_count": len(evaluated_trials) - len(feasible_trials),
            "val_objective_value": _wire_str(selected.val_objective_value),
            "delta_vs_equal_weight": _wire_str(vs_eq),
            "delta_vs_best_single_factor": _wire_str(vs_single),
            "active_factor_count": selected.active_factor_count,
            "active_max_pairwise_corr": _wire_str(selected.active_max_pairwise_corr),
            "mean_turnover": _wire_str(selected.val_metrics.mean_turnover),
            "summary": (
                f"Selected {selected.trial_id} ({spec.objective}={_wire_str(selected.val_objective_value)}) "
                f"among {len(feasible_trials)}/{len(evaluated_trials)} constraint-satisfying trials."
            ),
        }
    else:
        rationale = {
            "status": "no_feasible_trial",
            "selected_trial_id": None,
            "feasible_trial_count": 0,
            "rejected_infeasible_count": len(evaluated_trials),
            "val_objective_value": None,
            "delta_vs_equal_weight": None,
            "delta_vs_best_single_factor": None,
            "active_factor_count": 0,
            "active_max_pairwise_corr": None,
            "mean_turnover": None,
            "summary": "Zero candidate trials satisfied all hard constraints; selection left empty.",
        }

    scope_disclaimer = {
        "bounded_to_search_space": True,
        "search_method": spec.search_method,
        "seed": spec.seed,
        "trial_budget": budget,
        "evaluated_trials": len(evaluated_trials),
        "feasible_trials": len(feasible_trials),
        "objective": spec.objective,
        "direction": direction,
        "partition_scope": "dev_only",
        "trading_authority": "none",
        "statement": (
            "Any selected combination is strictly conditional on the declared factor set, "
            "search method, parameter grid, cost model, constraint bounds, and trial budget "
            "on the development partition only; global optimality outside this space and "
            "live trading readiness are not claimed."
        ),
    }

    emitted_env: Envelope | None = None
    emitted_values: Mapping[str, tuple[Decimal | None, ...]] | None = None
    emitted_rows: tuple[dict[str, Any], ...] | None = None

    if selected is not None:
        comp_panel = _compute_composite_panel(panel, selected.weights)
        emitted_values = MappingProxyType(comp_panel)
        rows_list: list[dict[str, Any]] = []
        for aid in panel.asset_ids:
            for t_idx, ts_ns in enumerate(panel.timestamps_ns):
                val = comp_panel[aid][t_idx]
                if val is not None:
                    rows_list.append(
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
        emitted_rows = tuple(rows_list)
        panel_commit = {
            "emitted_factor_id": spec.emitted_factor_id,
            "emitted_factor_version": str(spec.emitted_factor_version),
            "factor_refs": [r.to_dict() for r in panel.factor_refs],
            "weights": [_wire_str(w) for w in selected.weights],
            "strategy_params": selected.strategy_params.to_dict(),
            "timestamps_ns": list(panel.timestamps_ns),
        }
        emitted_ref = ObjectRef(
            kind="factor_panel",
            id=spec.emitted_factor_id,
            version=spec.emitted_factor_version,
            digest=format_sha256_digest(encode(panel_commit)),
        )
        default_lic = spec.license_policy or LicensePolicy(
            license_id="research-derived-v1",
            cross_device=True,
            hosted_colab=True,
            display_allowed=True,
            derive_allowed=True,
        )
        deps = (
            *panel.factor_refs,
            *panel.dataset_refs,
            *((corr_ref,) if corr_ref is not None else ()),
        )
        emitted_env = Envelope(
            ref=emitted_ref,
            source=spec.source_tag,
            created_at_ns=panel.as_of_ns,
            as_of_ns=panel.as_of_ns,
            license=default_lic,
            visibility_partition="dev",
            quality_status="verified",
            review_state="candidate",
            dependencies=deps,
            window_start_ns=panel.timestamps_ns[0],
            window_end_ns=panel.timestamps_ns[-1],
            instruments=panel.asset_ids,
            topics=("factor_combination", spec.objective),
        )

    manifest_commit = {
        "combination_id": spec.combination_id,
        "combination_version": str(spec.combination_version),
        "factor_refs": [r.to_dict() for r in panel.factor_refs],
        "corr_matrix_ref": None if corr_ref is None else corr_ref.to_dict(),
        "trials": [t.to_dict() for t in evaluated_trials],
        "selected_trial_id": None if selected is None else selected.trial_id,
    }
    manifest_digest = format_sha256_digest(encode(manifest_commit))

    return FactorCombinationSearchManifest(
        combination_id=spec.combination_id,
        combination_version=spec.combination_version,
        manifest_digest=manifest_digest,
        factor_refs=panel.factor_refs,
        corr_matrix_ref=corr_ref,
        objective=spec.objective,
        direction=direction,
        search_method=spec.search_method,
        seed=spec.seed,
        constraints=spec.constraints,
        cost_model=spec.cost_model,
        train_window=spec.train_window,
        val_window=spec.val_window,
        trials=tuple(evaluated_trials),
        selected_trial=selected,
        equal_weight_baseline=eq_baseline,
        best_single_factor_baseline=best_single,
        single_factor_baselines=tuple(single_baselines),
        selection_rationale=rationale,
        multiple_testing_audit=audit,
        optimality_scope=scope_disclaimer,
        search_round_keys=tuple(round_keys),
        emitted_factor_envelope=emitted_env,
        emitted_panel_values=emitted_values,
        emitted_panel_rows=emitted_rows,
    )


# ---------------------------------------------------------------------------
# Isolated Sole-Evaluator Holdout Evaluation & Append-Only Reveal Audit Log
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EvaluatorHoldoutAuthorization:
    """Explicit manual sole-evaluator credential required to reveal Holdout metrics."""

    evaluator_id: str
    grant_id: str
    role: str
    sole_evaluator: bool
    purpose: str
    expires_at_ns: int

    def verify_for_reveal(self, *, at_ns: int) -> None:
        check_object_id(self.evaluator_id, field_name="evaluator_id")
        check_object_id(self.grant_id, field_name="grant_id")
        unix_nanos(self.expires_at_ns)
        unix_nanos(at_ns)
        if (
            self.role != "sole_evaluator"
            or self.sole_evaluator is not True
            or self.purpose != "holdout"
        ):
            raise HoldoutAccessDeniedError(
                "Holdout evaluation is restricted exclusively to role='sole_evaluator', "
                "sole_evaluator=True, purpose='holdout' (worker/Colab/auto-policy grants are forbidden)"
            )
        if at_ns >= self.expires_at_ns:
            raise HoldoutAccessDeniedError(
                "Evaluator holdout authorization has expired"
            )


@dataclass(frozen=True)
class HoldoutEvaluationReceipt:
    """Append-only hash-chained receipt for a single frozen selection Holdout reveal."""

    reveal_sequence: int
    prior_reveals_for_manifest: int
    prev_reveal_sha256: str | None
    reveal_sha256: str
    manifest_digest: str
    combination_id: str
    selected_trial_id: str
    evaluator_id: str
    grant_id: str
    revealed_at_ns: int
    holdout_start_ns: int
    holdout_end_ns: int
    frozen_weights: tuple[Decimal, ...]
    frozen_strategy_params: CombinationStrategyParams
    holdout_metrics: PortfolioWindowMetrics
    input_identity: Mapping[str, Any]
    schema_version: str = HOLDOUT_REVEAL_RECORD_SCHEMA

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "reveal_sequence": self.reveal_sequence,
            "prior_reveals_for_manifest": self.prior_reveals_for_manifest,
            "prev_reveal_sha256": self.prev_reveal_sha256,
            "reveal_sha256": self.reveal_sha256,
            "manifest_digest": self.manifest_digest,
            "combination_id": self.combination_id,
            "selected_trial_id": self.selected_trial_id,
            "evaluator_id": self.evaluator_id,
            "grant_id": self.grant_id,
            "revealed_at_ns": self.revealed_at_ns,
            "holdout_start_ns": self.holdout_start_ns,
            "holdout_end_ns": self.holdout_end_ns,
            "frozen_weights": [_wire_str(w) for w in self.frozen_weights],
            "frozen_strategy_params": self.frozen_strategy_params.to_dict(),
            "holdout_metrics": self.holdout_metrics.to_dict(),
            "input_identity": dict(self.input_identity),
        }


def read_holdout_reveal_history(reveal_ledger_path: Path) -> tuple[dict[str, Any], ...]:
    """Read and verify the hash-chained append-only Holdout reveal audit log."""
    if not reveal_ledger_path.exists():
        return ()
    if reveal_ledger_path.is_symlink():
        raise HoldoutAccessDeniedError("Refusing symlink Holdout reveal ledger")
    entries: list[dict[str, Any]] = []
    prev_sha: str | None = None
    lines = reveal_ledger_path.read_bytes().splitlines()
    for idx, raw_line in enumerate(lines, start=1):
        if not raw_line.strip():
            continue
        parsed = decode(raw_line)
        if (
            not isinstance(parsed, dict)
            or parsed.get("schema_version") != HOLDOUT_REVEAL_RECORD_SCHEMA
        ):
            raise FactorCombinationError("Corrupt Holdout reveal ledger entry")
        if (
            parsed.get("reveal_sequence") != idx
            or parsed.get("prev_reveal_sha256") != prev_sha
        ):
            raise FactorCombinationError("Holdout reveal ledger hash-chain broken")
        claimed_sha = parsed["reveal_sha256"]
        body = {k: v for k, v in parsed.items() if k != "reveal_sha256"}
        actual_sha = format_sha256_digest(encode(body))
        if actual_sha != claimed_sha:
            raise FactorCombinationError("Holdout reveal entry SHA-256 tampered")
        prev_sha = claimed_sha
        entries.append(parsed)
    return tuple(entries)


def evaluate_frozen_selection_on_holdout(
    manifest: FactorCombinationSearchManifest,
    holdout_panel: FactorCombinationPanelInput,
    *,
    authorization: EvaluatorHoldoutAuthorization,
    reveal_ledger_path: Path,
    revealed_at_ns: int,
) -> HoldoutEvaluationReceipt:
    """Evaluate a frozen dev-selected combination once on Holdout and append an immutable reveal record."""
    require_instance(manifest, FactorCombinationSearchManifest, FactorCombinationError)
    require_instance(holdout_panel, FactorCombinationPanelInput, FactorCombinationError)
    require_instance(
        authorization, EvaluatorHoldoutAuthorization, HoldoutAccessDeniedError
    )
    authorization.verify_for_reveal(at_ns=revealed_at_ns)

    if manifest.selected_trial is None:
        raise FactorCombinationError(
            "Cannot evaluate Holdout when manifest.selected_trial is None"
        )
    if holdout_panel.visibility_partition != "holdout":
        raise HoldoutContaminationError(
            "evaluate_frozen_selection_on_holdout requires holdout_panel.visibility_partition='holdout'"
        )
    if holdout_panel.timestamps_ns[0] <= manifest.val_window.end_ns:
        raise HoldoutContaminationError(
            "Holdout panel timestamps overlap or precede dev val_window.end_ns"
        )
    if holdout_panel.as_of_ns > revealed_at_ns:
        raise PitLookaheadError("Holdout evidence postdates the reveal")
    if holdout_panel.factor_refs != manifest.factor_refs:
        raise FactorCombinationError("Holdout factor identity or order changed")
    input_identity = dict(
        as_of_ns=holdout_panel.as_of_ns,
        universe_ref=holdout_panel.universe_ref.to_dict(),
        dataset_refs=[r.to_dict() for r in holdout_panel.dataset_refs],
        factor_refs=[r.to_dict() for r in holdout_panel.factor_refs],
    )
    if len(holdout_panel.factor_inputs) != len(manifest.factor_refs):
        raise FactorCombinationError(
            "Holdout panel factor count does not match frozen manifest.factor_refs"
        )

    sel = manifest.selected_trial
    comp_holdout = _compute_composite_panel(holdout_panel, sel.weights)
    all_bars = tuple(range(holdout_panel.num_bars))
    holdout_metrics = _evaluate_exact_decimal_portfolio(
        holdout_panel,
        comp_holdout,
        bar_indices=all_bars,
        strategy_params=sel.strategy_params,
        cost_model=manifest.cost_model,
        long_only_assets=False,
    )

    existing = read_holdout_reveal_history(reveal_ledger_path)
    seq_no = len(existing) + 1
    prev_sha = existing[-1]["reveal_sha256"] if existing else None
    prior_same = sum(
        1
        for item in existing
        if item.get("manifest_digest") == manifest.manifest_digest
    )

    unsigned_payload = {
        "schema_version": HOLDOUT_REVEAL_RECORD_SCHEMA,
        "reveal_sequence": seq_no,
        "prior_reveals_for_manifest": prior_same,
        "prev_reveal_sha256": prev_sha,
        "manifest_digest": manifest.manifest_digest,
        "combination_id": manifest.combination_id,
        "selected_trial_id": sel.trial_id,
        "evaluator_id": authorization.evaluator_id,
        "grant_id": authorization.grant_id,
        "revealed_at_ns": revealed_at_ns,
        "holdout_start_ns": holdout_panel.timestamps_ns[0],
        "holdout_end_ns": holdout_panel.timestamps_ns[-1],
        "frozen_weights": [_wire_str(w) for w in sel.weights],
        "frozen_strategy_params": sel.strategy_params.to_dict(),
        "holdout_metrics": holdout_metrics.to_dict(),
        "input_identity": input_identity,
    }
    rev_sha = format_sha256_digest(encode(unsigned_payload))

    receipt = HoldoutEvaluationReceipt(
        reveal_sequence=seq_no,
        prior_reveals_for_manifest=prior_same,
        prev_reveal_sha256=prev_sha,
        reveal_sha256=rev_sha,
        manifest_digest=manifest.manifest_digest,
        combination_id=manifest.combination_id,
        selected_trial_id=sel.trial_id,
        evaluator_id=authorization.evaluator_id,
        grant_id=authorization.grant_id,
        revealed_at_ns=revealed_at_ns,
        holdout_start_ns=holdout_panel.timestamps_ns[0],
        holdout_end_ns=holdout_panel.timestamps_ns[-1],
        frozen_weights=sel.weights,
        frozen_strategy_params=sel.strategy_params,
        holdout_metrics=holdout_metrics,
        input_identity=input_identity,
    )

    reveal_ledger_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(
        reveal_ledger_path,
        os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW,
        0o600,
    )
    try:
        os.chmod(fd, 0o600)
        os.write(fd, encode(receipt.to_dict()) + b"\n")
        os.fsync(fd)
    finally:
        os.close(fd)

    return receipt
