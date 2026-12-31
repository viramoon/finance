"""Executable restricted (non-Turing-complete) factor operator DAG and three-tier lifecycle contracts."""

from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
import re
from types import MappingProxyType
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    CatalogIndex,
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
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int, decode, encode
from .research_factors import FactorParameter
from .research_stats import _doubled_average_ranks


FACTOR_DAG_SCHEMA = "factor-dag.v1"
FACTOR_OBSERVATION_SNAPSHOT_SCHEMA = "factor-observation-snapshot.v1"

TIME_SERIES_OPERATORS: tuple[str, ...] = (
    "lag",
    "delta",
    "pct_change",
    "rolling_mean",
    "rolling_std",
    "rolling_sum",
    "ema",
    "ts_rank",
    "vwap_ratio",
    "decay_linear",
)
CROSS_SECTIONAL_OPERATORS: tuple[str, ...] = (
    "cs_rank",
    "cs_zscore",
    "winsorize",
    "neutralize",
)
CONDITIONING_OPERATORS: tuple[str, ...] = (
    "clip",
    "where_regime",
)
ARITHMETIC_OPERATORS: tuple[str, ...] = (
    "add",
    "sub",
    "mul",
    "safe_div",
    "abs",
    "log1p",
    "sign",
)
ALLOWED_OPERATORS: frozenset[str] = frozenset(
    TIME_SERIES_OPERATORS
    + CROSS_SECTIONAL_OPERATORS
    + CONDITIONING_OPERATORS
    + ARITHMETIC_OPERATORS
)
FORBIDDEN_LOOKAHEAD_OPERATORS: frozenset[str] = frozenset(
    {"lead", "future", "shift_forward", "forward_return", "next_bar", "peek_ahead"}
)
MISSING_POLICIES: tuple[str, ...] = (
    "propagate_null",
    "skip_missing_min_obs",
    "cross_section_omit",
)
FACTOR_FREQUENCIES: tuple[str, ...] = ("1d", "1m", "event")
PARAMETER_TYPES: tuple[str, ...] = ("int", "decimal", "bool", "string")

_IDENT_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_PARAM_REF_RE = re.compile(r"\$([a-z][a-z0-9_]{0,63})")
_CALENDAR_RE = re.compile(r"[A-Z0-9]{2,16}")


class FactorDagError(ObjectContractError):
    """Base validation error for factor-dag.v1 definitions, instances, and snapshots."""


class UnsupportedOperatorError(FactorDagError):
    """DAG referenced an operator outside the closed non-Turing-complete whitelist."""


class AmbiguousAliasError(FactorDagError):
    """Duplicate, colliding, or unresolved input alias / node_id in a Factor DAG."""


class FactorDagCycleError(FactorDagError):
    """Directed cycle detected inside a Factor DAG or across upstream factor definitions."""


class FactorDagLookaheadError(FactorDagError):
    """Negative lag, forward shift, or future timestamp lookahead detected in a Factor DAG."""


class DanglingReferenceError(CatalogIntegrityError, FactorDagError):
    """Referenced upstream dataset or factor ObjectRef is missing or digest-mismatched."""


class FactorLicenseError(FactorDagError):
    """Upstream dataset or factor license is expired, revoked, or incompatible."""


def _check_ident(value: str, *, field_name: str) -> str:
    if not isinstance(value, str) or not _IDENT_RE.fullmatch(value):
        raise FactorDagError(
            f"{field_name} must match '[a-z][a-z0-9_]{{0,63}}', got {value!r}"
        )
    return value


def _serialize_param_value(value: FactorParameter) -> dict[str, Any]:
    if type(value) is bool:
        return {"type": "bool", "value": value}
    if type(value) is int:
        return {"type": "int", "value": value}
    if isinstance(value, Decimal):
        return {"type": "decimal", "value": format_exact_decimal(value)}
    if isinstance(value, str):
        return {"type": "string", "value": value}
    raise PrecisionViolationError(f"Unsupported parameter value {value!r}")


def _deserialize_param_value(raw: Mapping[str, Any]) -> FactorParameter:
    if not isinstance(raw, Mapping) or set(raw.keys()) != {"type", "value"}:
        raise FactorDagError("Invalid serialized parameter value")
    ptype = raw["type"]
    val = raw["value"]
    if ptype == "bool":
        if type(val) is not bool:
            raise FactorDagError("Expected bool parameter")
        return val
    if ptype == "int":
        if type(val) is not int:
            raise FactorDagError("Expected int parameter")
        return val
    if ptype == "decimal":
        return parse_exact_decimal(
            val, field_name="decimal_param", allow_negative=True, allow_zero=True
        )
    if ptype == "string":
        if not isinstance(val, str):
            raise FactorDagError("Expected string parameter")
        return val
    raise FactorDagError(f"Unknown parameter type {ptype!r}")


@dataclass(frozen=True)
class ParameterSpec:
    """Typed, bounded parameter declaration for a FactorDefinitionVersion."""

    name: str
    param_type: str
    default: FactorParameter | None = None
    min_value: int | Decimal | None = None
    max_value: int | Decimal | None = None

    def __post_init__(self) -> None:
        _check_ident(self.name, field_name="parameter name")
        if self.param_type not in PARAMETER_TYPES:
            raise FactorDagError(f"param_type must be one of {PARAMETER_TYPES}")
        if self.param_type in ("bool", "string") and (
            self.min_value is not None or self.max_value is not None
        ):
            raise FactorDagError(
                f"{self.param_type} parameter cannot specify min/max bounds"
            )
        if self.param_type == "int":
            if self.min_value is not None and type(self.min_value) is not int:
                raise FactorDagError("int parameter min_value must be int")
            if self.max_value is not None and type(self.max_value) is not int:
                raise FactorDagError("int parameter max_value must be int")
            if (
                type(self.min_value) is int
                and type(self.max_value) is int
                and self.min_value > self.max_value
            ):
                raise FactorDagError("min_value cannot exceed max_value")
        elif self.param_type == "decimal":
            min_d = (
                None
                if self.min_value is None
                else parse_exact_decimal(
                    self.min_value,
                    field_name=f"{self.name}.min_value",
                    allow_negative=True,
                    allow_zero=True,
                )
            )
            max_d = (
                None
                if self.max_value is None
                else parse_exact_decimal(
                    self.max_value,
                    field_name=f"{self.name}.max_value",
                    allow_negative=True,
                    allow_zero=True,
                )
            )
            object.__setattr__(self, "min_value", min_d)
            object.__setattr__(self, "max_value", max_d)
            if min_d is not None and max_d is not None and min_d > max_d:
                raise FactorDagError("min_value cannot exceed max_value")

        if self.default is not None:
            validated = self.validate_value(self.default)
            object.__setattr__(self, "default", validated)

    def validate_value(self, value: object) -> FactorParameter:
        if isinstance(value, float):
            raise PrecisionViolationError(
                f"Floating-point parameter value forbidden for {self.name!r}"
            )
        if self.param_type == "bool":
            if type(value) is not bool:
                raise FactorDagError(f"Parameter {self.name!r} expects bool")
            return value
        if self.param_type == "int":
            if type(value) is not int:
                raise FactorDagError(f"Parameter {self.name!r} expects int")
            if type(self.min_value) is int and value < self.min_value:
                raise FactorDagError(
                    f"Parameter {self.name!r}={value} below min_value={self.min_value}"
                )
            if type(self.max_value) is int and value > self.max_value:
                raise FactorDagError(
                    f"Parameter {self.name!r}={value} exceeds max_value={self.max_value}"
                )
            return value
        if self.param_type == "decimal":
            dec = parse_exact_decimal(
                value,
                field_name=self.name,
                allow_negative=True,
                allow_zero=True,
            )
            if isinstance(self.min_value, Decimal) and dec < self.min_value:
                raise FactorDagError(
                    f"Parameter {self.name!r}={dec} below min_value={self.min_value}"
                )
            if isinstance(self.max_value, Decimal) and dec > self.max_value:
                raise FactorDagError(
                    f"Parameter {self.name!r}={dec} exceeds max_value={self.max_value}"
                )
            return dec
        if not isinstance(value, str) or not value.strip() or len(value) > 128:
            raise FactorDagError(f"Parameter {self.name!r} expects nonempty string")
        return value

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "param_type": self.param_type,
            "default": (
                None if self.default is None else _serialize_param_value(self.default)
            ),
            "min_value": (
                format_exact_decimal(self.min_value)
                if isinstance(self.min_value, Decimal)
                else self.min_value
            ),
            "max_value": (
                format_exact_decimal(self.max_value)
                if isinstance(self.max_value, Decimal)
                else self.max_value
            ),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ParameterSpec":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "name",
            "param_type",
            "default",
            "min_value",
            "max_value",
        }:
            raise FactorDagError("Invalid ParameterSpec keys")
        default_val = (
            None if raw["default"] is None else _deserialize_param_value(raw["default"])
        )
        return cls(
            name=raw["name"],
            param_type=raw["param_type"],
            default=default_val,
            min_value=raw["min_value"],
            max_value=raw["max_value"],
        )


@dataclass(frozen=True)
class UniverseScope:
    """Explicit universe, calendar, and asset-class domain for a factor DAG."""

    universe_id: str
    asset_classes: tuple[str, ...]
    calendar: str
    min_listing_age_bars: int = 0

    def __post_init__(self) -> None:
        _check_ident(self.universe_id, field_name="universe_id")
        if not isinstance(self.calendar, str) or not _CALENDAR_RE.fullmatch(
            self.calendar
        ):
            raise FactorDagError(f"Invalid calendar {self.calendar!r}")
        check_int(self.min_listing_age_bars, low=0, high=10_000)
        classes = tuple(self.asset_classes)
        if not classes or len(set(classes)) != len(classes):
            raise FactorDagError("asset_classes must be non-empty and unique")
        for item in classes:
            _check_ident(item, field_name="asset_class")
        object.__setattr__(self, "asset_classes", tuple(sorted(classes)))

    def to_dict(self) -> dict[str, Any]:
        return {
            "universe_id": self.universe_id,
            "asset_classes": list(self.asset_classes),
            "calendar": self.calendar,
            "min_listing_age_bars": self.min_listing_age_bars,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "UniverseScope":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "universe_id",
            "asset_classes",
            "calendar",
            "min_listing_age_bars",
        }:
            raise FactorDagError("Invalid UniverseScope keys")
        if not isinstance(raw["asset_classes"], list):
            raise FactorDagError("asset_classes must be a list")
        return cls(
            universe_id=raw["universe_id"],
            asset_classes=tuple(raw["asset_classes"]),
            calendar=raw["calendar"],
            min_listing_age_bars=raw["min_listing_age_bars"],
        )


@dataclass(frozen=True)
class FactorInputBinding:
    """Explicit leaf binding to a PIT dataset column or an upstream factor ObjectRef."""

    alias: str
    source_kind: str
    ref: ObjectRef
    column: str | None = None
    upstream_warmup_bars: int = 0
    lookahead_offset_bars: int = 0

    def __post_init__(self) -> None:
        _check_ident(self.alias, field_name="input alias")
        if not isinstance(self.ref, ObjectRef):
            raise FactorDagError("Input ref must be an ObjectRef")
        if self.lookahead_offset_bars != 0:
            raise FactorDagLookaheadError(
                f"Input {self.alias!r} specifies non-zero lookahead_offset_bars={self.lookahead_offset_bars}"
            )
        check_int(self.upstream_warmup_bars, low=0, high=100_000)
        if self.source_kind == "dataset_column":
            if self.ref.kind not in DATASET_KINDS:
                raise FactorDagError(
                    f"dataset_column input {self.alias!r} requires dataset ObjectRef kind, got {self.ref.kind!r}"
                )
            if self.column is None:
                raise FactorDagError(
                    f"dataset_column input {self.alias!r} requires column name"
                )
            _check_ident(self.column, field_name="column")
        elif self.source_kind == "upstream_factor":
            if self.ref.kind not in ("factor_definition", "factor_panel"):
                raise FactorDagError(
                    f"upstream_factor input {self.alias!r} requires factor_definition or factor_panel ref"
                )
            if self.column is not None:
                raise FactorDagError(
                    "upstream_factor input cannot specify dataset column"
                )
        else:
            raise FactorDagError(
                "source_kind must be 'dataset_column' or 'upstream_factor'"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "alias": self.alias,
            "source_kind": self.source_kind,
            "ref": self.ref.to_dict(),
            "column": self.column,
            "upstream_warmup_bars": self.upstream_warmup_bars,
            "lookahead_offset_bars": self.lookahead_offset_bars,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "FactorInputBinding":
        expected = {
            "alias",
            "source_kind",
            "ref",
            "column",
            "upstream_warmup_bars",
            "lookahead_offset_bars",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise FactorDagError("Invalid FactorInputBinding keys")
        return cls(
            alias=raw["alias"],
            source_kind=raw["source_kind"],
            ref=ObjectRef.from_dict(raw["ref"]),
            column=raw["column"],
            upstream_warmup_bars=raw["upstream_warmup_bars"],
            lookahead_offset_bars=raw["lookahead_offset_bars"],
        )


@dataclass(frozen=True)
class DagNode:
    """Single restricted operator call inside a Factor DAG AST."""

    node_id: str
    op: str
    args: tuple[str, ...]
    params: Mapping[str, FactorParameter] = MappingProxyType({})

    def __post_init__(self) -> None:
        _check_ident(self.node_id, field_name="node_id")
        if not isinstance(self.op, str):
            raise UnsupportedOperatorError("Operator name must be a string")
        if self.op in FORBIDDEN_LOOKAHEAD_OPERATORS:
            raise FactorDagLookaheadError(
                f"Lookahead operator {self.op!r} is strictly forbidden"
            )
        if self.op not in ALLOWED_OPERATORS:
            raise UnsupportedOperatorError(
                f"Operator {self.op!r} is outside the closed factor-dag.v1 whitelist"
            )
        arg_tuple = tuple(self.args)
        if not arg_tuple:
            raise FactorDagError(
                f"Node {self.node_id!r} ({self.op}) requires at least one argument"
            )
        for arg in arg_tuple:
            _check_ident(arg, field_name=f"{self.node_id} arg")
        object.__setattr__(self, "args", arg_tuple)

        if not isinstance(self.params, Mapping):
            raise FactorDagError("Node params must be a mapping")
        cleaned_params: dict[str, FactorParameter] = {}
        for k, v in sorted(self.params.items()):
            _check_ident(k, field_name="node param key")
            if isinstance(v, float):
                raise PrecisionViolationError(
                    f"Floating-point literal forbidden in node {self.node_id!r} param {k!r}"
                )
            if type(v) in (int, bool) or isinstance(v, str):
                cleaned_params[k] = v
            elif isinstance(v, Decimal):
                if not v.is_finite():
                    raise PrecisionViolationError(
                        "Node Decimal parameter must be finite"
                    )
                cleaned_params[k] = v
            else:
                raise FactorDagError(
                    f"Unsupported param value {v!r} on node {self.node_id!r}"
                )
        object.__setattr__(self, "params", MappingProxyType(cleaned_params))
        _validate_node_arity_and_static_params(self)

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "op": self.op,
            "args": list(self.args),
            "params": {
                k: _serialize_param_value(v) for k, v in sorted(self.params.items())
            },
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "DagNode":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "node_id",
            "op",
            "args",
            "params",
        }:
            raise FactorDagError("Invalid DagNode keys")
        if not isinstance(raw["args"], list) or not isinstance(raw["params"], Mapping):
            raise FactorDagError("DagNode args must be list and params must be mapping")
        return cls(
            node_id=raw["node_id"],
            op=raw["op"],
            args=tuple(raw["args"]),
            params={k: _deserialize_param_value(v) for k, v in raw["params"].items()},
        )


def _is_param_ref(val: FactorParameter) -> str | None:
    if isinstance(val, str):
        m = _PARAM_REF_RE.fullmatch(val)
        if m:
            return m.group(1)
    return None


def _validate_node_arity_and_static_params(node: DagNode) -> None:
    op = node.op
    arity = len(node.args)
    unary_ops = {
        "lag",
        "delta",
        "pct_change",
        "rolling_mean",
        "rolling_std",
        "rolling_sum",
        "ema",
        "ts_rank",
        "decay_linear",
        "cs_rank",
        "cs_zscore",
        "winsorize",
        "clip",
        "abs",
        "log1p",
        "sign",
    }
    binary_ops = {"add", "sub", "mul", "safe_div"}
    if op in unary_ops and arity != 1:
        raise FactorDagError(f"Operator {op!r} expects 1 argument, got {arity}")
    if op in binary_ops and arity != 2:
        raise FactorDagError(f"Operator {op!r} expects 2 arguments, got {arity}")
    if op == "where_regime" and arity != 3:
        raise FactorDagError(
            f"Operator 'where_regime' expects 3 arguments, got {arity}"
        )
    if op == "vwap_ratio" and arity not in (2, 3):
        raise FactorDagError(
            f"Operator 'vwap_ratio' expects 2 or 3 arguments, got {arity}"
        )
    if op == "neutralize" and not 2 <= arity <= 16:
        raise FactorDagError(
            f"Operator 'neutralize' expects 2..16 arguments, got {arity}"
        )

    # Immediate lookahead / window guard for concrete integer literals.
    if op == "lag":
        if "periods" not in node.params:
            raise FactorDagError(
                f"Node {node.node_id!r} ('lag') requires 'periods' param"
            )
        p = node.params["periods"]
        if _is_param_ref(p) is None:
            if type(p) is not int:
                raise FactorDagError("'lag' periods must be an int")
            if p < 0:
                raise FactorDagLookaheadError(
                    f"Negative lag periods={p} on node {node.node_id!r} introduces future lookahead"
                )
            if p > 5_000:
                raise FactorDagError("lag periods exceeds 5000 bound")
    elif op in ("delta", "pct_change"):
        if "periods" not in node.params:
            raise FactorDagError(
                f"Node {node.node_id!r} ({op!r}) requires 'periods' param"
            )
        p = node.params["periods"]
        if _is_param_ref(p) is None:
            if type(p) is not int:
                raise FactorDagError(f"{op!r} periods must be an int")
            if p < 0:
                raise FactorDagLookaheadError(
                    f"Negative {op} periods={p} on node {node.node_id!r} introduces future lookahead"
                )
            if p == 0 or p > 5_000:
                raise FactorDagError(f"{op} periods must be in [1, 5000]")
    elif op in (
        "rolling_mean",
        "rolling_sum",
        "decay_linear",
        "rolling_std",
        "ts_rank",
    ):
        if "window" not in node.params:
            raise FactorDagError(
                f"Node {node.node_id!r} ({op!r}) requires 'window' param"
            )
        w = node.params["window"]
        min_w = 2 if op in ("rolling_std", "ts_rank") else 1
        if _is_param_ref(w) is None:
            if type(w) is not int:
                raise FactorDagError(f"{op!r} window must be an int")
            if w < 0:
                raise FactorDagLookaheadError(
                    f"Negative window={w} on node {node.node_id!r} introduces future lookahead"
                )
            if w < min_w or w > 5_000:
                raise FactorDagError(f"{op} window must be in [{min_w}, 5000]")
    elif op == "ema":
        if "span" not in node.params:
            raise FactorDagError(f"Node {node.node_id!r} ('ema') requires 'span' param")
        s = node.params["span"]
        if _is_param_ref(s) is None:
            if type(s) is not int:
                raise FactorDagError("'ema' span must be an int")
            if s < 0:
                raise FactorDagLookaheadError("Negative ema span introduces lookahead")
            if s < 1 or s > 5_000:
                raise FactorDagError("'ema' span must be in [1, 5000]")
    elif op == "vwap_ratio":
        w = node.params.get("window", 1)
        if _is_param_ref(w) is None:
            if type(w) is not int or not 1 <= w <= 5_000:
                raise FactorDagError("'vwap_ratio' window must be an int in [1, 5000]")


def _node_warmup_contribution(
    op: str, resolved_params: Mapping[str, FactorParameter]
) -> int:
    if op == "lag":
        periods = resolved_params["periods"]
        if type(periods) is not int:
            raise FactorDagError("lag periods must resolve to int")
        if periods < 0:
            raise FactorDagLookaheadError(
                f"Negative lag periods={periods} introduces future lookahead"
            )
        return periods
    if op in ("delta", "pct_change"):
        periods = resolved_params["periods"]
        if type(periods) is not int:
            raise FactorDagError(f"{op} periods must resolve to int")
        if periods < 0:
            raise FactorDagLookaheadError(
                f"Negative {op} periods={periods} introduces future lookahead"
            )
        if periods < 1:
            raise FactorDagError(f"{op} periods must be >= 1")
        return periods
    if op in ("rolling_mean", "rolling_sum", "decay_linear", "rolling_std", "ts_rank"):
        window = resolved_params["window"]
        min_w = 2 if op in ("rolling_std", "ts_rank") else 1
        if type(window) is not int:
            raise FactorDagError(f"{op} window must resolve to int")
        if window < 0:
            raise FactorDagLookaheadError(
                f"Negative {op} window={window} introduces lookahead"
            )
        if window < min_w:
            raise FactorDagError(f"{op} window must be >= {min_w}")
        return window - 1
    if op == "ema":
        span = resolved_params["span"]
        if type(span) is not int:
            raise FactorDagError("ema span must resolve to int")
        if span < 0:
            raise FactorDagLookaheadError("Negative ema span introduces lookahead")
        if span < 1:
            raise FactorDagError("ema span must be >= 1")
        warmup = resolved_params.get("warmup", span - 1)
        if type(warmup) is not int or warmup < span - 1:
            raise FactorDagError("ema warmup must be an int >= span - 1")
        return warmup
    if op == "vwap_ratio":
        window = resolved_params.get("window", 1)
        if type(window) is not int or window < 1:
            raise FactorDagError("vwap_ratio window must be an int >= 1")
        return window - 1
    if op == "winsorize":
        low_q = parse_exact_decimal(
            resolved_params.get("lower_q", Decimal("0.01")),
            field_name="lower_q",
            allow_negative=False,
            allow_zero=True,
        )
        high_q = parse_exact_decimal(
            resolved_params.get("upper_q", Decimal("0.99")),
            field_name="upper_q",
            allow_negative=False,
            allow_zero=False,
        )
        if not (Decimal("0") <= low_q < high_q <= Decimal("1")):
            raise FactorDagError("winsorize requires 0 <= lower_q < upper_q <= 1")
        return 0
    if op == "clip":
        low = resolved_params.get("low")
        high = resolved_params.get("high")
        if low is None and high is None:
            raise FactorDagError("clip requires at least one of 'low' or 'high'")
        low_d = (
            None
            if low is None
            else parse_exact_decimal(
                low, field_name="low", allow_negative=True, allow_zero=True
            )
        )
        high_d = (
            None
            if high is None
            else parse_exact_decimal(
                high, field_name="high", allow_negative=True, allow_zero=True
            )
        )
        if low_d is not None and high_d is not None and low_d > high_d:
            raise FactorDagError("clip low cannot exceed high")
        return 0
    return 0


@dataclass(frozen=True)
class FactorDefinitionVersion:
    """Tier 1: Versioned declarative Factor DAG AST template (`factor_definition`)."""

    envelope: Envelope
    inputs: tuple[FactorInputBinding, ...]
    nodes: tuple[DagNode, ...]
    output_node: str
    unit: str
    frequency: str
    universe_scope: UniverseScope
    missing_policy: str = "propagate_null"
    min_valid_obs: int = 1
    param_specs: tuple[ParameterSpec, ...] = ()
    declared_warmup_bars: int | None = None
    schema_version: str = FACTOR_DAG_SCHEMA

    def __post_init__(self) -> None:
        if self.schema_version != FACTOR_DAG_SCHEMA:
            raise FactorDagError(f"Expected schema_version {FACTOR_DAG_SCHEMA!r}")
        if not isinstance(self.envelope, Envelope):
            raise FactorDagError("envelope must be an Envelope")
        if self.envelope.ref.kind != "factor_definition":
            raise FactorDagError(
                f"FactorDefinitionVersion requires envelope ref.kind='factor_definition', got {self.envelope.ref.kind!r}"
            )
        if (
            not isinstance(self.unit, str)
            or not self.unit.strip()
            or len(self.unit) > 64
        ):
            raise FactorDagError("unit must be nonempty bounded text")
        if self.frequency not in FACTOR_FREQUENCIES:
            raise FactorDagError(f"frequency must be one of {FACTOR_FREQUENCIES}")
        if not isinstance(self.universe_scope, UniverseScope):
            raise FactorDagError("universe_scope must be a UniverseScope")
        if self.missing_policy not in MISSING_POLICIES:
            raise FactorDagError(f"missing_policy must be one of {MISSING_POLICIES}")
        check_int(self.min_valid_obs, low=1, high=10_000)

        specs = tuple(self.param_specs)
        spec_by_name: dict[str, ParameterSpec] = {}
        for spec in specs:
            if not isinstance(spec, ParameterSpec):
                raise FactorDagError("param_specs must contain ParameterSpec entries")
            if spec.name in spec_by_name:
                raise AmbiguousAliasError(f"Duplicate ParameterSpec {spec.name!r}")
            spec_by_name[spec.name] = spec
        object.__setattr__(self, "param_specs", specs)

        inp_tuple = tuple(self.inputs)
        if not inp_tuple:
            raise FactorDagError("FactorDefinitionVersion requires at least one input")
        input_by_alias: dict[str, FactorInputBinding] = {}
        seen_source_columns: dict[tuple[tuple[str, str, str], str | None], str] = {}
        for inp in inp_tuple:
            if not isinstance(inp, FactorInputBinding):
                raise FactorDagError("inputs must contain FactorInputBinding entries")
            if inp.alias in input_by_alias:
                raise AmbiguousAliasError(f"Duplicate input alias {inp.alias!r}")
            src_key = (inp.ref.identity_slot, inp.column)
            if src_key in seen_source_columns:
                raise AmbiguousAliasError(
                    f"Ambiguous duplicate aliases {seen_source_columns[src_key]!r} and {inp.alias!r} "
                    f"for identical source {inp.ref.canonical_uri} column={inp.column!r}"
                )
            seen_source_columns[src_key] = inp.alias
            input_by_alias[inp.alias] = inp
        object.__setattr__(self, "inputs", inp_tuple)

        node_tuple = tuple(self.nodes)
        if not node_tuple:
            raise FactorDagError(
                "FactorDefinitionVersion requires at least one DagNode"
            )
        node_by_id: dict[str, DagNode] = {}
        for node in node_tuple:
            if not isinstance(node, DagNode):
                raise FactorDagError("nodes must contain DagNode entries")
            if node.node_id in input_by_alias:
                raise AmbiguousAliasError(
                    f"Node ID {node.node_id!r} collides with input alias {node.node_id!r}"
                )
            if node.node_id in node_by_id:
                raise AmbiguousAliasError(f"Duplicate node_id {node.node_id!r}")
            for pv in node.params.values():
                pname = _is_param_ref(pv)
                if pname is not None and pname not in spec_by_name:
                    raise FactorDagError(
                        f"Node {node.node_id!r} references undeclared parameter '${pname}'"
                    )
            node_by_id[node.node_id] = node
        object.__setattr__(self, "nodes", node_tuple)

        _check_ident(self.output_node, field_name="output_node")
        if self.output_node not in node_by_id:
            raise AmbiguousAliasError(
                f"output_node {self.output_node!r} does not match any DagNode"
            )

        known_symbols = set(input_by_alias) | set(node_by_id)
        for node in node_tuple:
            for arg in node.args:
                if arg not in known_symbols:
                    raise AmbiguousAliasError(
                        f"Node {node.node_id!r} references unknown symbol {arg!r}"
                    )

        # Topological sort & cycle check over internal AST nodes.
        topo_order = _topological_sort_nodes(node_by_id)
        object.__setattr__(self, "nodes", tuple(node_by_id[nid] for nid in topo_order))

        # Every input ObjectRef must be explicitly declared in envelope.dependencies.
        dep_map = {dep.identity_slot: dep.digest for dep in self.envelope.dependencies}
        for inp in inp_tuple:
            if dep_map.get(inp.ref.identity_slot) != inp.ref.digest:
                raise DanglingReferenceError(
                    f"Input {inp.alias!r} ref {inp.ref.canonical_uri} is missing from envelope.dependencies"
                )

        if self.declared_warmup_bars is not None:
            check_int(self.declared_warmup_bars, low=0, high=100_000)

        # When all parameters are concrete or have defaults, validate warmup derivation immediately.
        if all(spec.default is not None for spec in specs):
            default_map = {
                spec.name: spec.default for spec in specs if spec.default is not None
            }
            derived = self._derive_warmup_for_params(default_map)
            if (
                self.declared_warmup_bars is not None
                and self.declared_warmup_bars < derived
            ):
                raise FactorDagError(
                    f"declared_warmup_bars={self.declared_warmup_bars} is smaller than derived warmup_bars={derived}"
                )

    @property
    def dataset_refs(self) -> tuple[ObjectRef, ...]:
        refs = {inp.ref for inp in self.inputs if inp.source_kind == "dataset_column"}
        return tuple(sorted(refs, key=ObjectRef.sort_key))

    @property
    def upstream_factor_refs(self) -> tuple[ObjectRef, ...]:
        refs = {inp.ref for inp in self.inputs if inp.source_kind == "upstream_factor"}
        return tuple(sorted(refs, key=ObjectRef.sort_key))

    def _resolve_node_params(
        self, node: DagNode, bound_params: Mapping[str, FactorParameter]
    ) -> dict[str, FactorParameter]:
        resolved: dict[str, FactorParameter] = {}
        for k, v in node.params.items():
            pname = _is_param_ref(v)
            if pname is not None:
                resolved[k] = bound_params[pname]
            else:
                resolved[k] = v
        return resolved

    def _derive_warmup_for_params(
        self, bound_params: Mapping[str, FactorParameter]
    ) -> int:
        warmup_by_symbol: dict[str, int] = {
            inp.alias: inp.upstream_warmup_bars for inp in self.inputs
        }
        for node in self.nodes:
            resolved = self._resolve_node_params(node, bound_params)
            own = _node_warmup_contribution(node.op, resolved)
            upstream_max = max(warmup_by_symbol[arg] for arg in node.args)
            warmup_by_symbol[node.node_id] = upstream_max + own
        return warmup_by_symbol[self.output_node]

    def _nodes_releasing_panels(self, tensors: dict[str, Any]) -> Iterator[DagNode]:
        """Yield every node, then release panels after the caller stores its result."""
        remaining = Counter(arg for node in self.nodes for arg in node.args)
        remaining[self.output_node] += 1  # Reading the final result is also a use.
        for alias in tuple(tensors):
            if alias not in remaining:
                del tensors[alias]
        for node in self.nodes:
            yield node
            for arg in node.args:
                remaining[arg] -= 1
                if remaining[arg] == 0:
                    del tensors[arg]
            if node.node_id not in remaining:
                del tensors[node.node_id]

    def instantiate(
        self,
        parameter_values: Mapping[str, FactorParameter] | None = None,
    ) -> "FactorParameterInstance":
        """Bind concrete parameters to create a Tier-2 FactorParameterInstance with derived warmup_bars."""
        supplied = dict(parameter_values or {})
        spec_by_name = {spec.name: spec for spec in self.param_specs}
        unknown = set(supplied) - set(spec_by_name)
        if unknown:
            raise FactorDagError(f"Unknown parameter(s) {sorted(unknown)}")
        bound: dict[str, FactorParameter] = {}
        for name, spec in sorted(spec_by_name.items()):
            if name in supplied:
                bound[name] = spec.validate_value(supplied[name])
            elif spec.default is not None:
                bound[name] = spec.default
            else:
                raise FactorDagError(f"Missing required parameter {name!r}")

        for node in self.nodes:
            params = self._resolve_node_params(node, bound)
            _validate_node_arity_and_static_params(replace(node, params=params))
            if node.op in ("rolling_std", "cs_zscore"):
                ddof = params.get("ddof", 1)
                if type(ddof) is not int or ddof < 0:
                    raise FactorDagError("ddof must be a nonnegative integer")
        derived_warmup = self._derive_warmup_for_params(bound)
        effective_warmup = (
            max(derived_warmup, self.declared_warmup_bars)
            if self.declared_warmup_bars is not None
            else derived_warmup
        )
        if (
            self.declared_warmup_bars is not None
            and self.declared_warmup_bars < derived_warmup
        ):
            raise FactorDagError(
                f"declared_warmup_bars={self.declared_warmup_bars} < derived warmup_bars={derived_warmup}"
            )
        return FactorParameterInstance(
            definition=self,
            parameter_values=MappingProxyType(bound),
            derived_warmup_bars=derived_warmup,
            warmup_bars=effective_warmup,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "envelope": self.envelope.to_dict(),
            "inputs": [inp.to_dict() for inp in self.inputs],
            "nodes": [n.to_dict() for n in self.nodes],
            "output_node": self.output_node,
            "unit": self.unit,
            "frequency": self.frequency,
            "universe_scope": self.universe_scope.to_dict(),
            "missing_policy": self.missing_policy,
            "min_valid_obs": self.min_valid_obs,
            "param_specs": [s.to_dict() for s in self.param_specs],
            "declared_warmup_bars": self.declared_warmup_bars,
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "FactorDefinitionVersion":
        expected = {
            "schema_version",
            "envelope",
            "inputs",
            "nodes",
            "output_node",
            "unit",
            "frequency",
            "universe_scope",
            "missing_policy",
            "min_valid_obs",
            "param_specs",
            "declared_warmup_bars",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise FactorDagError("Invalid FactorDefinitionVersion keys")
        return cls(
            schema_version=raw["schema_version"],
            envelope=Envelope.from_dict(raw["envelope"]),
            inputs=tuple(FactorInputBinding.from_dict(x) for x in raw["inputs"]),
            nodes=tuple(DagNode.from_dict(x) for x in raw["nodes"]),
            output_node=raw["output_node"],
            unit=raw["unit"],
            frequency=raw["frequency"],
            universe_scope=UniverseScope.from_dict(raw["universe_scope"]),
            missing_policy=raw["missing_policy"],
            min_valid_obs=raw["min_valid_obs"],
            param_specs=tuple(ParameterSpec.from_dict(x) for x in raw["param_specs"]),
            declared_warmup_bars=raw["declared_warmup_bars"],
        )

    @classmethod
    def decode_canonical(cls, data: bytes) -> "FactorDefinitionVersion":
        raw = decode(data)
        if not isinstance(raw, dict):
            raise FactorDagError("Expected canonical JSON FactorDefinitionVersion")
        return cls.from_dict(raw)


def _topological_sort_nodes(node_by_id: Mapping[str, DagNode]) -> tuple[str, ...]:
    finished: set[str] = set()
    order: list[str] = []

    for root, node in node_by_id.items():
        if root in finished:
            continue
        # Resume each parent's arguments in order to preserve canonical DFS order.
        stack = [(root, iter(node.args))]
        active = {root}
        while stack:
            arg = next(stack[-1][1], None)
            if arg is None:
                nid, _ = stack.pop()
                active.remove(nid)
                finished.add(nid)
                order.append(nid)
            elif arg in active:
                raise FactorDagCycleError(
                    f"Cycle detected in Factor DAG involving node {arg!r}"
                )
            elif arg in node_by_id and arg not in finished:
                active.add(arg)
                stack.append((arg, iter(node_by_id[arg].args)))
    return tuple(order)


def validate_factor_dag_in_catalog(
    definition: FactorDefinitionVersion,
    catalog: CatalogIndex,
    *,
    at_ns: int,
    target: str = "local",
) -> None:
    """Validate upstream catalog presence, cross-factor cycles, holdout isolation, and license compatibility."""
    require_instance(
        definition,
        FactorDefinitionVersion,
        FactorDagError,
        "Expected FactorDefinitionVersion",
    )
    require_instance(catalog, CatalogIndex, FactorDagError, "Expected CatalogIndex")
    unix_nanos(at_ns)

    if not definition.envelope.license.allows_target(target, at_ns=at_ns):
        raise FactorLicenseError(
            f"Factor {definition.envelope.ref.canonical_uri} license is expired/revoked or forbids target={target!r}"
        )

    # Check direct inputs and all transitive dependencies in catalog.
    visited_slots: set[tuple[str, str, str]] = {definition.envelope.ref.identity_slot}
    stack_slots: set[tuple[str, str, str]] = {definition.envelope.ref.identity_slot}

    def dfs_ref(current_env: Envelope) -> None:
        for dep_ref in current_env.dependencies:
            if dep_ref.identity_slot in stack_slots:
                raise FactorDagCycleError(
                    f"Cross-factor dependency cycle detected at {dep_ref.canonical_uri}"
                )
            dep_env = catalog.get(dep_ref)
            if dep_env is None:
                raise DanglingReferenceError(
                    f"Dangling or digest-mismatched upstream reference {dep_ref.canonical_uri}"
                )
            if (
                definition.envelope.visibility_partition == "dev"
                and dep_env.visibility_partition == "holdout"
            ):
                raise HoldoutContaminationError(
                    f"Dev factor {definition.envelope.ref.canonical_uri} cannot depend on holdout {dep_ref.canonical_uri}"
                )
            if (
                not dep_env.license.allows_target(target, at_ns=at_ns)
                or dep_env.review_state == "revoked"
            ):
                raise FactorLicenseError(
                    f"Upstream dependency {dep_ref.canonical_uri} license is expired, revoked, or forbids target={target!r}"
                )
            if not current_env.license.is_compatible_downstream(dep_env.license):
                raise FactorLicenseError(
                    f"Downstream {current_env.ref.canonical_uri} escalates license rights beyond {dep_ref.canonical_uri}"
                )
            if dep_ref.identity_slot not in visited_slots:
                visited_slots.add(dep_ref.identity_slot)
                stack_slots.add(dep_ref.identity_slot)
                dfs_ref(dep_env)
                stack_slots.remove(dep_ref.identity_slot)

    dfs_ref(definition.envelope)


@dataclass(frozen=True)
class FactorParameterInstance:
    """Tier 2: Bound parameter instantiation of a FactorDefinitionVersion with exact warmup_bars."""

    definition: FactorDefinitionVersion
    parameter_values: Mapping[str, FactorParameter]
    derived_warmup_bars: int
    warmup_bars: int

    @property
    def definition_ref(self) -> ObjectRef:
        return self.definition.envelope.ref

    @property
    def instance_digest(self) -> str:
        payload = {
            "definition_ref": self.definition_ref.to_dict(),
            "parameters": {
                k: _serialize_param_value(v)
                for k, v in sorted(self.parameter_values.items())
            },
            "warmup_bars": self.warmup_bars,
        }
        return format_sha256_digest(encode(payload))

    def evaluate_panel(
        self,
        inputs_by_alias: Mapping[str, Mapping[str, Sequence[Decimal | None]]],
        *,
        timestamps_ns: Sequence[int],
    ) -> dict[str, tuple[Decimal | None, ...]]:
        """Execute the restricted operator DAG deterministically in 34-digit Decimal arithmetic."""
        t_len = len(timestamps_ns)
        if t_len == 0:
            raise FactorDagError("timestamps_ns must be non-empty")
        prev_ts = -1
        for ts in timestamps_ns:
            unix_nanos(ts)
            if ts <= prev_ts:
                raise FactorDagError("timestamps_ns must be strictly increasing")
            prev_ts = ts

        expected_aliases = {inp.alias for inp in self.definition.inputs}
        if set(inputs_by_alias.keys()) != expected_aliases:
            raise FactorDagError(
                f"Expected input aliases {sorted(expected_aliases)}, got {sorted(inputs_by_alias.keys())}"
            )

        asset_ids: tuple[str, ...] | None = None
        tensors: dict[str, dict[str, list[Decimal | None]]] = {}
        for alias in sorted(expected_aliases):
            panel = inputs_by_alias[alias]
            keys = tuple(sorted(panel.keys()))
            if not keys:
                raise FactorDagError(f"Input panel {alias!r} has zero assets")
            if asset_ids is None:
                asset_ids = keys
            elif keys != asset_ids:
                raise FactorDagError("All input panels must share identical asset keys")
            tensors[alias] = {}
            for aid in keys:
                series = panel[aid]
                if len(series) != t_len:
                    raise FactorDagError(
                        f"Input series {alias}.{aid} length {len(series)} != {t_len}"
                    )
                tensors[alias][aid] = [
                    None
                    if item is None
                    else parse_exact_decimal(
                        item,
                        field_name=f"{alias}.{aid}",
                        allow_negative=True,
                        allow_zero=True,
                    )
                    for item in series
                ]

        assert asset_ids is not None
        for node in self.definition._nodes_releasing_panels(tensors):
            resolved = self.definition._resolve_node_params(node, self.parameter_values)
            tensors[node.node_id] = _eval_dag_node(
                node=node,
                resolved_params=resolved,
                tensors=tensors,
                asset_ids=asset_ids,
                t_len=t_len,
                missing_policy=self.definition.missing_policy,
                min_valid_obs=self.definition.min_valid_obs,
            )

        raw_out = tensors[self.definition.output_node]
        masked_out: dict[str, tuple[Decimal | None, ...]] = {}
        for aid in asset_ids:
            col = list(raw_out[aid])
            for idx in range(min(self.warmup_bars, t_len)):
                col[idx] = None
            masked_out[aid] = tuple(col)
        return masked_out

    def create_observation_snapshot(
        self,
        *,
        envelope: Envelope,
        dataset_snapshot_refs: Iterable[ObjectRef],
        window_start_ns: int,
        window_end_ns: int,
        decision_cutoff_ns: int,
        observation_count: int,
        asset_count: int,
        partition_manifest_digest: str,
    ) -> "FactorObservationSnapshot":
        """Create a Tier-3 FactorObservationSnapshot bound to this parameter instance."""
        return FactorObservationSnapshot(
            envelope=envelope,
            definition_ref=self.definition_ref,
            parameter_instance_digest=self.instance_digest,
            parameter_values=self.parameter_values,
            warmup_bars=self.warmup_bars,
            dataset_snapshot_refs=tuple(dataset_snapshot_refs),
            window_start_ns=window_start_ns,
            window_end_ns=window_end_ns,
            decision_cutoff_ns=decision_cutoff_ns,
            observation_count=observation_count,
            asset_count=asset_count,
            partition_manifest_digest=partition_manifest_digest,
        )


@dataclass(frozen=True)
class FactorObservationSnapshot:
    """Tier 3: Frozen PIT materialized observation panel (`factor_panel`) for one parameter instance."""

    envelope: Envelope
    definition_ref: ObjectRef
    parameter_instance_digest: str
    parameter_values: Mapping[str, FactorParameter]
    warmup_bars: int
    dataset_snapshot_refs: tuple[ObjectRef, ...]
    window_start_ns: int
    window_end_ns: int
    decision_cutoff_ns: int
    observation_count: int
    asset_count: int
    partition_manifest_digest: str
    schema_version: str = FACTOR_OBSERVATION_SNAPSHOT_SCHEMA

    def __post_init__(self) -> None:
        if self.schema_version != FACTOR_OBSERVATION_SNAPSHOT_SCHEMA:
            raise FactorDagError(
                f"Expected schema_version {FACTOR_OBSERVATION_SNAPSHOT_SCHEMA!r}"
            )
        if not isinstance(self.envelope, Envelope):
            raise FactorDagError("envelope must be an Envelope")
        if self.envelope.ref.kind != "factor_panel":
            raise FactorDagError(
                f"FactorObservationSnapshot requires envelope ref.kind='factor_panel', got {self.envelope.ref.kind!r}"
            )
        if (
            not isinstance(self.definition_ref, ObjectRef)
            or self.definition_ref.kind != "factor_definition"
        ):
            raise FactorDagError("definition_ref must be a factor_definition ObjectRef")
        check_prefixed_sha256(
            self.parameter_instance_digest, field_name="parameter_instance_digest"
        )
        check_prefixed_sha256(
            self.partition_manifest_digest, field_name="partition_manifest_digest"
        )
        check_int(self.warmup_bars, low=0, high=100_000)
        check_int(self.observation_count, low=0, high=1_000_000_000)
        check_int(self.asset_count, low=1, high=1_000_000)
        unix_nanos(self.window_start_ns)
        unix_nanos(self.window_end_ns)
        unix_nanos(self.decision_cutoff_ns)
        if self.window_start_ns > self.window_end_ns:
            raise FactorDagError("window_start_ns cannot exceed window_end_ns")
        if self.window_end_ns > self.decision_cutoff_ns:
            raise FactorDagLookaheadError(
                "Observation window_end_ns cannot exceed decision_cutoff_ns"
            )
        if self.decision_cutoff_ns > self.envelope.as_of_ns:
            raise FactorDagLookaheadError(
                "decision_cutoff_ns cannot exceed envelope.as_of_ns"
            )

        ds_refs = tuple(self.dataset_snapshot_refs)
        if not ds_refs:
            raise FactorDagError("dataset_snapshot_refs must be non-empty")
        for ref in ds_refs:
            if not isinstance(ref, ObjectRef) or ref.kind not in DATASET_KINDS:
                raise FactorDagError(
                    "dataset_snapshot_refs must contain dataset ObjectRefs"
                )
        object.__setattr__(self, "dataset_snapshot_refs", ds_refs)

        dep_map = {dep.identity_slot: dep.digest for dep in self.envelope.dependencies}
        if dep_map.get(self.definition_ref.identity_slot) != self.definition_ref.digest:
            raise DanglingReferenceError(
                "definition_ref must be declared in snapshot envelope.dependencies"
            )
        for ref in ds_refs:
            if dep_map.get(ref.identity_slot) != ref.digest:
                raise DanglingReferenceError(
                    f"dataset_snapshot_ref {ref.canonical_uri} missing from envelope.dependencies"
                )
        object.__setattr__(
            self, "parameter_values", MappingProxyType(dict(self.parameter_values))
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "envelope": self.envelope.to_dict(),
            "definition_ref": self.definition_ref.to_dict(),
            "parameter_instance_digest": self.parameter_instance_digest,
            "parameter_values": {
                k: _serialize_param_value(v)
                for k, v in sorted(self.parameter_values.items())
            },
            "warmup_bars": self.warmup_bars,
            "dataset_snapshot_refs": [r.to_dict() for r in self.dataset_snapshot_refs],
            "window_start_ns": self.window_start_ns,
            "window_end_ns": self.window_end_ns,
            "decision_cutoff_ns": self.decision_cutoff_ns,
            "observation_count": self.observation_count,
            "asset_count": self.asset_count,
            "partition_manifest_digest": self.partition_manifest_digest,
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "FactorObservationSnapshot":
        expected = {
            "schema_version",
            "envelope",
            "definition_ref",
            "parameter_instance_digest",
            "parameter_values",
            "warmup_bars",
            "dataset_snapshot_refs",
            "window_start_ns",
            "window_end_ns",
            "decision_cutoff_ns",
            "observation_count",
            "asset_count",
            "partition_manifest_digest",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise FactorDagError("Invalid FactorObservationSnapshot keys")
        return cls(
            schema_version=raw["schema_version"],
            envelope=Envelope.from_dict(raw["envelope"]),
            definition_ref=ObjectRef.from_dict(raw["definition_ref"]),
            parameter_instance_digest=raw["parameter_instance_digest"],
            parameter_values={
                k: _deserialize_param_value(v)
                for k, v in raw["parameter_values"].items()
            },
            warmup_bars=raw["warmup_bars"],
            dataset_snapshot_refs=tuple(
                ObjectRef.from_dict(x) for x in raw["dataset_snapshot_refs"]
            ),
            window_start_ns=raw["window_start_ns"],
            window_end_ns=raw["window_end_ns"],
            decision_cutoff_ns=raw["decision_cutoff_ns"],
            observation_count=raw["observation_count"],
            asset_count=raw["asset_count"],
            partition_manifest_digest=raw["partition_manifest_digest"],
        )


def _extract_window(
    series: Sequence[Decimal | None],
    end_idx: int,
    window: int,
    *,
    missing_policy: str,
    min_valid_obs: int,
) -> list[Decimal] | None:
    if end_idx + 1 < window:
        return None
    segment = series[end_idx - window + 1 : end_idx + 1]
    if missing_policy == "skip_missing_min_obs":
        valid = [v for v in segment if v is not None]
        if len(valid) < max(min_valid_obs, 1):
            return None
        return valid
    if any(v is None for v in segment):
        return None
    return [v for v in segment if v is not None]


def _solve_linear_decimal(
    xtx: list[list[Decimal]], xty: list[Decimal]
) -> list[Decimal] | None:
    """Solve (X^T X) beta = X^T y via 34-digit Decimal Gaussian elimination with partial pivoting."""
    ctx = RESEARCH_CONTEXT
    k = len(xty)
    aug = [row[:] + [xty[i]] for i, row in enumerate(xtx)]
    eps = Decimal("1e-24")
    for col in range(k):
        pivot = max(range(col, k), key=lambda r: aug[r][col].copy_abs())
        if aug[pivot][col].copy_abs() <= eps:
            return None
        if pivot != col:
            aug[col], aug[pivot] = aug[pivot], aug[col]
        piv_val = aug[col][col]
        for row in range(col + 1, k):
            factor = ctx.divide(aug[row][col], piv_val)
            for j in range(col, k + 1):
                aug[row][j] = ctx.subtract(
                    aug[row][j], ctx.multiply(factor, aug[col][j])
                )
    beta = [Decimal("0")] * k
    for row in range(k - 1, -1, -1):
        acc = aug[row][k]
        for j in range(row + 1, k):
            acc = ctx.subtract(acc, ctx.multiply(aug[row][j], beta[j]))
        beta[row] = ctx.divide(acc, aug[row][row])
    return beta


def _eval_dag_node(
    *,
    node: DagNode,
    resolved_params: Mapping[str, FactorParameter],
    tensors: Mapping[str, Mapping[str, Sequence[Decimal | None]]],
    asset_ids: tuple[str, ...],
    t_len: int,
    missing_policy: str,
    min_valid_obs: int,
) -> dict[str, list[Decimal | None]]:
    ctx = RESEARCH_CONTEXT
    op = node.op
    result: dict[str, list[Decimal | None]] = {aid: [None] * t_len for aid in asset_ids}

    if op in TIME_SERIES_OPERATORS:
        for aid in asset_ids:
            s0 = tensors[node.args[0]][aid]
            out = result[aid]
            if op == "lag":
                periods = int(resolved_params["periods"])  # type: ignore[arg-type]
                for t in range(periods, t_len):
                    out[t] = s0[t - periods]
            elif op == "delta":
                periods = int(resolved_params["periods"])  # type: ignore[arg-type]
                for t in range(periods, t_len):
                    cur, prev = s0[t], s0[t - periods]
                    if cur is not None and prev is not None:
                        out[t] = ctx.subtract(cur, prev)
            elif op == "pct_change":
                periods = int(resolved_params["periods"])  # type: ignore[arg-type]
                for t in range(periods, t_len):
                    cur, prev = s0[t], s0[t - periods]
                    if cur is not None and prev is not None and prev != 0:
                        out[t] = ctx.divide(ctx.subtract(cur, prev), prev)
            elif op in (
                "rolling_mean",
                "rolling_sum",
                "rolling_std",
                "ts_rank",
                "decay_linear",
            ):
                window = int(resolved_params["window"])  # type: ignore[arg-type]
                ddof = int(resolved_params.get("ddof", 1))  # type: ignore[arg-type]
                for t in range(window - 1, t_len):
                    vals = _extract_window(
                        s0,
                        t,
                        window,
                        missing_policy=missing_policy,
                        min_valid_obs=min_valid_obs,
                    )
                    if vals is None:
                        continue
                    n = len(vals)
                    if op == "rolling_sum":
                        acc = Decimal("0")
                        for v in vals:
                            acc = ctx.add(acc, v)
                        out[t] = acc
                    elif op == "rolling_mean":
                        acc = Decimal("0")
                        for v in vals:
                            acc = ctx.add(acc, v)
                        out[t] = ctx.divide(acc, Decimal(n))
                    elif op == "rolling_std":
                        if n <= ddof:
                            continue
                        mean = Decimal("0")
                        for v in vals:
                            mean = ctx.add(mean, v)
                        mean = ctx.divide(mean, Decimal(n))
                        sq = Decimal("0")
                        for v in vals:
                            diff = ctx.subtract(v, mean)
                            sq = ctx.add(sq, ctx.multiply(diff, diff))
                        out[t] = ctx.sqrt(ctx.divide(sq, Decimal(n - ddof)))
                    elif op == "ts_rank":
                        if s0[t] is None or n < 2:
                            continue
                        last = s0[t]
                        assert last is not None
                        less = sum(1 for v in vals if v < last)
                        equal = sum(1 for v in vals if v == last)
                        avg_pos = ctx.add(
                            Decimal(less),
                            ctx.divide(Decimal(equal - 1), Decimal(2)),
                        )
                        out[t] = ctx.divide(avg_pos, Decimal(n - 1))
                    elif op == "decay_linear":
                        num = Decimal("0")
                        den = Decimal(n * (n + 1) // 2)
                        for idx, v in enumerate(vals, start=1):
                            num = ctx.add(num, ctx.multiply(Decimal(idx), v))
                        out[t] = ctx.divide(num, den)
            elif op == "ema":
                span = int(resolved_params["span"])  # type: ignore[arg-type]
                alpha = ctx.divide(Decimal(2), Decimal(span + 1))
                one_minus = ctx.subtract(Decimal(1), alpha)
                ema_val: Decimal | None = None
                for t in range(t_len):
                    v = s0[t]
                    if v is None:
                        if missing_policy == "propagate_null":
                            ema_val = None
                        out[t] = None
                        continue
                    ema_val = (
                        v
                        if ema_val is None
                        else ctx.add(
                            ctx.multiply(alpha, v),
                            ctx.multiply(one_minus, ema_val),
                        )
                    )
                    out[t] = ema_val
            elif op == "vwap_ratio":
                window = int(resolved_params.get("window", 1))  # type: ignore[arg-type]
                if len(node.args) == 2:
                    s_vwap = tensors[node.args[1]][aid]
                    for t in range(window - 1, t_len):
                        px = s0[t]
                        vwap_vals = _extract_window(
                            s_vwap,
                            t,
                            window,
                            missing_policy=missing_policy,
                            min_valid_obs=min_valid_obs,
                        )
                        if px is None or vwap_vals is None:
                            continue
                        mean_vwap = Decimal("0")
                        for v in vwap_vals:
                            mean_vwap = ctx.add(mean_vwap, v)
                        mean_vwap = ctx.divide(mean_vwap, Decimal(len(vwap_vals)))
                        if mean_vwap != 0:
                            out[t] = ctx.divide(px, mean_vwap)
                else:
                    s_amt = tensors[node.args[1]][aid]
                    s_vol = tensors[node.args[2]][aid]
                    for t in range(window - 1, t_len):
                        px = s0[t]
                        pairs = [
                            (a, v)
                            for a, v in zip(
                                s_amt[t - window + 1 : t + 1],
                                s_vol[t - window + 1 : t + 1],
                                strict=True,
                            )
                            if a is not None and v is not None
                        ]
                        needed = (
                            max(1, min_valid_obs)
                            if missing_policy == "skip_missing_min_obs"
                            else window
                        )
                        if px is None or len(pairs) < needed:
                            continue
                        sum_amt = Decimal("0")
                        sum_vol = Decimal("0")
                        for a_v, v_v in pairs:
                            sum_amt = ctx.add(sum_amt, a_v)
                            sum_vol = ctx.add(sum_vol, v_v)
                        if sum_vol > 0:
                            vwap = ctx.divide(sum_amt, sum_vol)
                            if vwap != 0:
                                out[t] = ctx.divide(px, vwap)
        return result

    if op in CROSS_SECTIONAL_OPERATORS:
        for t in range(t_len):
            if op == "cs_rank":
                source = tensors[node.args[0]]
                rank_assets: list[str] = []
                rank_values: list[Decimal] = []
                for aid in asset_ids:
                    value = source[aid][t]
                    if value is not None:
                        rank_assets.append(aid)
                        rank_values.append(value)
                m = len(rank_values)
                if m == 1:
                    result[rank_assets[0]][t] = Decimal("0.5")
                elif m > 1:
                    # The shared helper returns twice each one-based midrank.
                    ranks = _doubled_average_ranks(rank_values)
                    denominator = Decimal(2 * (m - 1))
                    for aid, rank in zip(rank_assets, ranks, strict=True):
                        result[aid][t] = ctx.divide(Decimal(rank - 2), denominator)
            elif op == "cs_zscore":
                ddof = int(resolved_params.get("ddof", 1))  # type: ignore[arg-type]
                pairs = [
                    (aid, tensors[node.args[0]][aid][t])
                    for aid in asset_ids
                    if tensors[node.args[0]][aid][t] is not None
                ]
                m = len(pairs)
                if m > ddof:
                    mean = Decimal("0")
                    for _, v in pairs:
                        assert v is not None
                        mean = ctx.add(mean, v)
                    mean = ctx.divide(mean, Decimal(m))
                    sq = Decimal("0")
                    for _, v in pairs:
                        assert v is not None
                        d = ctx.subtract(v, mean)
                        sq = ctx.add(sq, ctx.multiply(d, d))
                    std = ctx.sqrt(ctx.divide(sq, Decimal(m - ddof)))
                    if std > 0:
                        for aid, v in pairs:
                            assert v is not None
                            result[aid][t] = ctx.divide(ctx.subtract(v, mean), std)
            elif op == "winsorize":
                low_q = parse_exact_decimal(
                    resolved_params.get("lower_q", Decimal("0.01")),
                    field_name="lower_q",
                    allow_negative=False,
                    allow_zero=True,
                )
                high_q = parse_exact_decimal(
                    resolved_params.get("upper_q", Decimal("0.99")),
                    field_name="upper_q",
                    allow_negative=False,
                    allow_zero=False,
                )
                pairs = [
                    (aid, tensors[node.args[0]][aid][t])
                    for aid in asset_ids
                    if tensors[node.args[0]][aid][t] is not None
                ]
                if pairs:
                    sorted_vals = sorted(v for _, v in pairs if v is not None)
                    m = len(sorted_vals)
                    low_pos = ctx.multiply(low_q, Decimal(m - 1))
                    high_pos = ctx.multiply(high_q, Decimal(m - 1))
                    lo_idx = int(low_pos)
                    hi_idx = int(high_pos)
                    lo_frac = ctx.subtract(low_pos, Decimal(lo_idx))
                    hi_frac = ctx.subtract(high_pos, Decimal(hi_idx))
                    lo_bound = (
                        sorted_vals[lo_idx]
                        if lo_idx + 1 >= m
                        else ctx.add(
                            sorted_vals[lo_idx],
                            ctx.multiply(
                                lo_frac,
                                ctx.subtract(
                                    sorted_vals[lo_idx + 1], sorted_vals[lo_idx]
                                ),
                            ),
                        )
                    )
                    hi_bound = (
                        sorted_vals[hi_idx]
                        if hi_idx + 1 >= m
                        else ctx.add(
                            sorted_vals[hi_idx],
                            ctx.multiply(
                                hi_frac,
                                ctx.subtract(
                                    sorted_vals[hi_idx + 1], sorted_vals[hi_idx]
                                ),
                            ),
                        )
                    )
                    for aid, v in pairs:
                        assert v is not None
                        result[aid][t] = min(max(v, lo_bound), hi_bound)
            elif op == "neutralize":
                add_intercept = bool(resolved_params.get("add_intercept", True))
                valid_aids: list[str] = []
                y_vec: list[Decimal] = []
                x_mat: list[list[Decimal]] = []
                for aid in asset_ids:
                    yv = tensors[node.args[0]][aid][t]
                    xvs = [tensors[arg][aid][t] for arg in node.args[1:]]
                    if yv is None or any(xv is None for xv in xvs):
                        continue
                    valid_aids.append(aid)
                    y_vec.append(yv)
                    row = ([Decimal("1")] if add_intercept else []) + [
                        xv for xv in xvs if xv is not None
                    ]
                    x_mat.append(row)
                if valid_aids:
                    cols = len(x_mat[0])
                    if len(valid_aids) > cols:
                        xtx = [[Decimal("0") for _ in range(cols)] for _ in range(cols)]
                        xty = [Decimal("0") for _ in range(cols)]
                        for r_idx, x_row in enumerate(x_mat):
                            yv = y_vec[r_idx]
                            for i in range(cols):
                                xty[i] = ctx.add(xty[i], ctx.multiply(x_row[i], yv))
                                for j in range(cols):
                                    xtx[i][j] = ctx.add(
                                        xtx[i][j],
                                        ctx.multiply(x_row[i], x_row[j]),
                                    )
                        beta = _solve_linear_decimal(xtx, xty)
                        if beta is not None:
                            for r_idx, aid in enumerate(valid_aids):
                                fitted = Decimal("0")
                                for j in range(cols):
                                    fitted = ctx.add(
                                        fitted,
                                        ctx.multiply(x_mat[r_idx][j], beta[j]),
                                    )
                                result[aid][t] = ctx.subtract(y_vec[r_idx], fitted)
        return result

    # Elementwise conditioning and arithmetic operators.
    for aid in asset_ids:
        out = result[aid]
        if op == "clip":
            low_raw = resolved_params.get("low")
            high_raw = resolved_params.get("high")
            low_d = (
                None
                if low_raw is None
                else parse_exact_decimal(
                    low_raw, field_name="low", allow_negative=True, allow_zero=True
                )
            )
            high_d = (
                None
                if high_raw is None
                else parse_exact_decimal(
                    high_raw,
                    field_name="high",
                    allow_negative=True,
                    allow_zero=True,
                )
            )
            s0 = tensors[node.args[0]][aid]
            for t in range(t_len):
                v = s0[t]
                if v is None:
                    continue
                if low_d is not None and v < low_d:
                    v = low_d
                if high_d is not None and v > high_d:
                    v = high_d
                out[t] = v
        elif op == "where_regime":
            threshold = parse_exact_decimal(
                resolved_params.get("threshold", Decimal("0")),
                field_name="threshold",
                allow_negative=True,
                allow_zero=True,
            )
            cond_s = tensors[node.args[0]][aid]
            true_s = tensors[node.args[1]][aid]
            false_s = tensors[node.args[2]][aid]
            for t in range(t_len):
                cv = cond_s[t]
                if cv is None:
                    continue
                out[t] = true_s[t] if cv > threshold else false_s[t]
        elif op in ("add", "sub", "mul", "safe_div"):
            sa = tensors[node.args[0]][aid]
            sb = tensors[node.args[1]][aid]
            eps = parse_exact_decimal(
                resolved_params.get("eps", Decimal("0")),
                field_name="eps",
                allow_negative=False,
                allow_zero=True,
            )
            for t in range(t_len):
                va, vb = sa[t], sb[t]
                if va is None or vb is None:
                    continue
                if op == "add":
                    out[t] = ctx.add(va, vb)
                elif op == "sub":
                    out[t] = ctx.subtract(va, vb)
                elif op == "mul":
                    out[t] = ctx.multiply(va, vb)
                elif vb.copy_abs() > eps:
                    out[t] = ctx.divide(va, vb)
        elif op == "abs":
            s0 = tensors[node.args[0]][aid]
            for t in range(t_len):
                if s0[t] is not None:
                    out[t] = s0[t].copy_abs()  # type: ignore[union-attr]
        elif op == "log1p":
            s0 = tensors[node.args[0]][aid]
            for t in range(t_len):
                v = s0[t]
                if v is not None and v > Decimal("-1"):
                    out[t] = ctx.ln(ctx.add(Decimal("1"), v))
        elif op == "sign":
            s0 = tensors[node.args[0]][aid]
            for t in range(t_len):
                v = s0[t]
                if v is not None:
                    out[t] = (
                        Decimal("1")
                        if v > 0
                        else (Decimal("-1") if v < 0 else Decimal("0"))
                    )
    return result
