"""Point-in-time columnar research dataset schemas, alignment guards, and partition manifests."""

from bisect import bisect_right
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from operator import itemgetter
import re
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .epoch import unix_nanos
from .object_ref import (
    VISIBILITY_PARTITIONS,
    Envelope,
    ObjectContractError,
    check_prefixed_sha256,
    format_sha256_digest,
    require_instance,
)
from .research_plan import check_int, decode, encode


RESEARCH_DATASET_SCHEMA = "research-dataset.v1"

DATASET_KINDS: tuple[str, ...] = ("dataset_bars", "dataset_options", "dataset_macro")
BAR_FREQUENCIES: tuple[str, ...] = ("1d", "1m")
BAR_GAP_STATUSES: tuple[str, ...] = (
    "bar",
    "explicit_zero_volume",
    "settled_sparse",
    "market_closed",
    "unlisted",
    "missing",
)
ADJUSTMENT_BASES: tuple[str, ...] = (
    "raw_unadjusted",
    "split_adjusted",
    "point_in_time_split",
    "point_in_time_total_return",
)
CORPORATE_ACTION_KINDS: tuple[str, ...] = (
    "split",
    "reverse_split",
    "cash_dividend",
    "special_dividend",
    "spinoff",
    "symbol_change",
    "merger",
)
OPTION_RIGHTS: tuple[str, ...] = ("C", "P")
MACRO_CATEGORIES: tuple[str, ...] = ("macro", "earnings")
PIT_CLOCKS: tuple[str, ...] = ("public", "recorded")
PARTITION_FORMATS: tuple[str, ...] = ("parquet", "matrix_block")
EXPORT_TARGETS: tuple[str, ...] = (
    "local_worker",
    "research_node_cross_device",
    "hosted_colab",
    "evaluator_holdout",
)

LOGICAL_COLUMN_TYPES: tuple[str, ...] = (
    "string",
    "bool",
    "int64",
    "utc_ns",
    "date_iso",
    "decimal128",
    "fixed_int64",
)
FORBIDDEN_FLOAT_TYPES: frozenset[str] = frozenset(
    {"float", "float16", "float32", "float64", "double", "real", "bfloat16"}
)
MONETARY_QUANTITY_ROLES: frozenset[str] = frozenset(
    {"price", "volume", "amount", "strike", "multiplier", "open_interest", "value"}
)

_STABLE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,95}")
_ROOT_SYMBOL_RE = re.compile(r"[A-Z0-9][A-Z0-9._-]{0,31}")
_COLUMN_NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_CALENDAR_RE = re.compile(r"[A-Z0-9]{2,16}")
_DECIMAL_TEXT_RE = re.compile(r"[+-]?(?:0|[1-9][0-9]{0,29})(?:\.[0-9]{1,18})?")
_RELPATH_RE = re.compile(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+){0,15}")


class DatasetContractError(ObjectContractError):
    """Base violation for research dataset schemas, partitions, or PIT contracts."""


class PrecisionViolationError(DatasetContractError):
    """A floating-point type or value was used for an exact trading/market quantity."""


class PitLookaheadError(DatasetContractError):
    """Data not yet visible or effective at cutoff_ns leaked into a PIT slice."""


class SurvivorshipBackfillError(PitLookaheadError):
    """Future universe constituent or corporate action was backfilled into past bars."""


class QuarantinedRecordError(DatasetContractError):
    """A quarantined macro or earnings row entered an active research dataset slice."""


class HoldoutContaminationError(DatasetContractError):
    """Holdout partition or timestamp boundary leaked into a development manifest or export."""


class DatasetLicenseError(DatasetContractError):
    """Dataset export violated cross_device, hosted_colab, or active license policy."""


def parse_exact_decimal(
    value: object,
    *,
    field_name: str,
    allow_negative: bool = False,
    allow_zero: bool = True,
) -> Decimal:
    """Convert exact Decimal, canonical string, or int to Decimal; strictly forbid float."""
    if type(value) is bool or isinstance(value, float):
        raise PrecisionViolationError(
            f"{field_name} forbids floating-point or boolean values: {value!r}"
        )
    if type(value) is int:
        dec = Decimal(value)
    elif isinstance(value, Decimal):
        if not value.is_finite():
            raise PrecisionViolationError(f"{field_name} must be a finite Decimal")
        dec = value
    elif isinstance(value, str):
        if not _DECIMAL_TEXT_RE.fullmatch(value):
            raise PrecisionViolationError(
                f"{field_name} must be a canonical exact decimal string, got {value!r}"
            )
        try:
            dec = Decimal(value)
        except InvalidOperation as exc:
            raise PrecisionViolationError(
                f"Invalid decimal string for {field_name}: {value!r}"
            ) from exc
    else:
        raise PrecisionViolationError(
            f"{field_name} requires exact Decimal, decimal string, or int"
        )
    if not allow_negative and dec < 0:
        raise DatasetContractError(f"{field_name} cannot be negative")
    if not allow_zero and dec == 0:
        raise DatasetContractError(f"{field_name} must be nonzero")
    return dec


def format_exact_decimal(value: Decimal | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, Decimal) or not value.is_finite():
        raise PrecisionViolationError("Expected finite Decimal")
    return format(value, "f")


def _check_iso_date(text: str, *, field_name: str) -> str:
    if (
        not isinstance(text, str)
        or len(text) != 10
        or date.fromisoformat(text).isoformat() != text
    ):
        raise DatasetContractError(f"{field_name} must be an ISO YYYY-MM-DD date")
    return text


def _check_timezone(tz_name: str) -> str:
    if not isinstance(tz_name, str) or not tz_name:
        raise DatasetContractError("timezone must be a nonempty IANA timezone name")
    try:
        ZoneInfo(tz_name)
    except ZoneInfoNotFoundError as exc:
        raise DatasetContractError(f"Unknown IANA timezone {tz_name!r}") from exc
    return tz_name


def _check_stable_id(text: str, *, field_name: str) -> str:
    if not isinstance(text, str) or not _STABLE_ID_RE.fullmatch(text):
        raise DatasetContractError(f"Invalid {field_name}: {text!r}")
    return text


def _check_root_symbol(text: str, *, field_name: str = "listing_root") -> str:
    if not isinstance(text, str) or not _ROOT_SYMBOL_RE.fullmatch(text):
        raise DatasetContractError(f"Invalid {field_name}: {text!r}")
    return text


def visible_ts_ns(first_available_ts_ns: int, recorded_ts_ns: int, clock: str) -> int:
    """Compute effective visibility timestamp under 'public' or 'recorded' PIT clock."""
    unix_nanos(first_available_ts_ns)
    unix_nanos(recorded_ts_ns)
    if clock == "public":
        return first_available_ts_ns
    if clock == "recorded":
        return max(first_available_ts_ns, recorded_ts_ns)
    raise DatasetContractError(f"clock must be one of {PIT_CLOCKS}, got {clock!r}")


@dataclass(frozen=True)
class ColumnSpec:
    """Columnar Parquet / Arrow field specification enforcing exact numeric types."""

    name: str
    logical_type: str
    nullable: bool = False
    semantic_role: str = "dimension"
    precision: int | None = None
    scale: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _COLUMN_NAME_RE.fullmatch(self.name):
            raise DatasetContractError(f"Invalid column name {self.name!r}")
        if type(self.nullable) is not bool:
            raise DatasetContractError("nullable must be a boolean")
        if not isinstance(self.logical_type, str):
            raise DatasetContractError("logical_type must be a string")
        lowered_type = self.logical_type.lower()
        if lowered_type in FORBIDDEN_FLOAT_TYPES or "float" in lowered_type:
            raise PrecisionViolationError(
                f"Floating-point column type {self.logical_type!r} is forbidden on raw dataset column {self.name!r}"
            )
        if self.logical_type not in LOGICAL_COLUMN_TYPES:
            raise DatasetContractError(
                f"Unsupported logical_type {self.logical_type!r} on {self.name!r}"
            )
        if self.semantic_role in MONETARY_QUANTITY_ROLES and self.logical_type not in (
            "decimal128",
            "fixed_int64",
        ):
            raise PrecisionViolationError(
                f"Column {self.name!r} with role {self.semantic_role!r} must use decimal128 or fixed_int64"
            )
        if self.logical_type == "decimal128":
            if self.precision is None or self.scale is None:
                raise DatasetContractError(
                    f"decimal128 column {self.name!r} requires precision and scale"
                )
            check_int(self.precision, low=1, high=38)
            check_int(self.scale, low=0, high=self.precision)
        elif self.logical_type == "fixed_int64":
            if self.precision is not None:
                raise DatasetContractError(
                    "fixed_int64 does not take decimal128 precision"
                )
            if self.scale is None:
                raise DatasetContractError(
                    f"fixed_int64 column {self.name!r} requires scale"
                )
            check_int(self.scale, low=0, high=18)
        elif self.precision is not None or self.scale is not None:
            raise DatasetContractError(
                f"Non-decimal column {self.name!r} cannot specify precision or scale"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "logical_type": self.logical_type,
            "nullable": self.nullable,
            "semantic_role": self.semantic_role,
            "precision": self.precision,
            "scale": self.scale,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ColumnSpec":
        required = {"name", "logical_type", "nullable", "semantic_role"}
        optional = {"precision", "scale"}
        if (
            not isinstance(raw, Mapping)
            or not required <= set(raw.keys())
            or set(raw.keys()) - required - optional
        ):
            raise DatasetContractError("Invalid ColumnSpec keys")
        return cls(
            name=raw["name"],
            logical_type=raw["logical_type"],
            nullable=raw["nullable"],
            semantic_role=raw["semantic_role"],
            precision=raw.get("precision"),
            scale=raw.get("scale"),
        )


@dataclass(frozen=True)
class DatasetSchema:
    """Typed columnar schema for a PIT research dataset category."""

    dataset_kind: str
    table_name: str
    columns: tuple[ColumnSpec, ...]
    primary_key: tuple[str, ...]
    frequency: str | None = None

    def __post_init__(self) -> None:
        if self.dataset_kind not in DATASET_KINDS:
            raise DatasetContractError(f"dataset_kind must be one of {DATASET_KINDS}")
        if not isinstance(self.table_name, str) or not _COLUMN_NAME_RE.fullmatch(
            self.table_name
        ):
            raise DatasetContractError("Invalid table_name")
        if self.dataset_kind == "dataset_bars":
            if self.frequency not in BAR_FREQUENCIES:
                raise DatasetContractError(
                    f"dataset_bars requires frequency in {BAR_FREQUENCIES}"
                )
        elif self.frequency is not None and self.frequency not in (
            "1d",
            "1m",
            "tick",
            "event",
        ):
            raise DatasetContractError(f"Unsupported frequency {self.frequency!r}")

        cols = tuple(self.columns)
        if not cols:
            raise DatasetContractError("DatasetSchema requires at least one column")
        names: list[str] = []
        for col in cols:
            if not isinstance(col, ColumnSpec):
                raise DatasetContractError("columns must contain ColumnSpec entries")
            if col.name in names:
                raise DatasetContractError(f"Duplicate column {col.name!r}")
            names.append(col.name)
        object.__setattr__(self, "columns", cols)

        required_pit = {"first_available_ts_ns", "recorded_ts_ns"}
        if not required_pit <= set(names):
            raise DatasetContractError(
                "Every PIT research dataset schema must include first_available_ts_ns and recorded_ts_ns"
            )
        pks = tuple(self.primary_key)
        if not pks or any(pk not in names for pk in pks) or len(set(pks)) != len(pks):
            raise DatasetContractError(
                "primary_key must be a unique non-empty subset of columns"
            )
        object.__setattr__(self, "primary_key", pks)

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_kind": self.dataset_kind,
            "table_name": self.table_name,
            "frequency": self.frequency,
            "primary_key": list(self.primary_key),
            "columns": [c.to_dict() for c in self.columns],
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "DatasetSchema":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "dataset_kind",
            "table_name",
            "frequency",
            "primary_key",
            "columns",
        }:
            raise DatasetContractError("Invalid DatasetSchema keys")
        if not isinstance(raw["columns"], list) or not isinstance(
            raw["primary_key"], list
        ):
            raise DatasetContractError("columns and primary_key must be lists")
        return cls(
            dataset_kind=raw["dataset_kind"],
            table_name=raw["table_name"],
            frequency=raw["frequency"],
            primary_key=tuple(raw["primary_key"]),
            columns=tuple(ColumnSpec.from_dict(item) for item in raw["columns"]),
        )


def build_equity_bars_schema(frequency: str) -> DatasetSchema:
    """Return canonical exact-Decimal128 PIT schema for 1d or 1m equity/ETF bars."""
    if frequency not in BAR_FREQUENCIES:
        raise DatasetContractError(f"Unsupported bar frequency {frequency!r}")
    return DatasetSchema(
        dataset_kind="dataset_bars",
        table_name=f"equity_bars_{frequency}",
        frequency=frequency,
        primary_key=("instrument_id", "exchange_ts_ns", "corporate_action_revision"),
        columns=(
            ColumnSpec("instrument_id", "string"),
            ColumnSpec("listing_root", "string"),
            ColumnSpec("timezone", "string"),
            ColumnSpec("calendar", "string"),
            ColumnSpec("adjustment_basis", "string"),
            ColumnSpec("corporate_action_revision", "string"),
            ColumnSpec("exchange_ts_ns", "utc_ns"),
            ColumnSpec("first_available_ts_ns", "utc_ns"),
            ColumnSpec("recorded_ts_ns", "utc_ns"),
            ColumnSpec("gap_status", "string"),
            ColumnSpec(
                "open_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=10,
            ),
            ColumnSpec(
                "high_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=10,
            ),
            ColumnSpec(
                "low_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=10,
            ),
            ColumnSpec(
                "close_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=10,
            ),
            ColumnSpec(
                "volume_qty",
                "decimal128",
                nullable=True,
                semantic_role="volume",
                precision=38,
                scale=8,
            ),
            ColumnSpec(
                "amount_notional",
                "decimal128",
                nullable=True,
                semantic_role="amount",
                precision=38,
                scale=10,
            ),
        ),
    )


OPTION_EVIDENCE_SCHEMA = "option-evidence.v2"
OPTION_ORDER_FIELDS = (
    "stream_start_ns",
    "quote_order",
    "source_sequence",
    "trade_order",
    "trade_sequence",
    "trade_exchange",
    "trade_condition",
    "bid_exchange",
    "ask_exchange",
    "bid_condition",
    "ask_condition",
    "revision",
)
OPTION_AUDIT_FIELDS = ("sealed", "correction", "conflict")
QUOTE_EXTRA_FIELDS = (
    "bid_size",
    "ask_size",
    "quote_kind",
    "sequence_domain",
    *OPTION_ORDER_FIELDS,
    *OPTION_AUDIT_FIELDS,
)


def build_options_quotes_schema() -> DatasetSchema:
    """Return canonical exact-Decimal128 PIT schema for option chain/quote/OI records."""
    return DatasetSchema(
        dataset_kind="dataset_options",
        table_name="option_pit_records_v2",
        frequency="tick",
        primary_key=("contract_id", "exchange_ts_ns", "first_available_ts_ns"),
        columns=(
            ColumnSpec("contract_id", "string"),
            ColumnSpec("listing_root", "string"),
            ColumnSpec("underlying_id", "string"),
            ColumnSpec("expiry_date", "date_iso"),
            ColumnSpec(
                "strike",
                "decimal128",
                semantic_role="strike",
                precision=38,
                scale=8,
            ),
            ColumnSpec("right", "string"),
            ColumnSpec(
                "multiplier",
                "decimal128",
                semantic_role="multiplier",
                nullable=True,
                precision=38,
                scale=4,
            ),
            ColumnSpec("exchange_ts_ns", "utc_ns"),
            ColumnSpec("quote_ts_ns", "utc_ns", nullable=True),
            ColumnSpec("first_available_ts_ns", "utc_ns"),
            ColumnSpec("recorded_ts_ns", "utc_ns"),
            ColumnSpec(
                "bid_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=8,
            ),
            ColumnSpec(
                "ask_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=8,
            ),
            ColumnSpec("evidence_schema", "string", nullable=True),
            ColumnSpec("record_type", "string", nullable=True),
            ColumnSpec("quote_kind", "string", nullable=True),
            ColumnSpec("sequence_domain", "string", nullable=True),
            *(
                ColumnSpec(
                    name,
                    "decimal128",
                    nullable=True,
                    semantic_role="volume",
                    precision=38,
                    scale=0,
                )
                for name in ("bid_size", "ask_size")
            ),
            *(ColumnSpec(name, "int64", nullable=True) for name in OPTION_ORDER_FIELDS),
            *(ColumnSpec(name, "bool", nullable=True) for name in OPTION_AUDIT_FIELDS),
            ColumnSpec(
                "trade_px",
                "decimal128",
                nullable=True,
                semantic_role="price",
                precision=38,
                scale=8,
            ),
            ColumnSpec(
                "trade_qty",
                "decimal128",
                nullable=True,
                semantic_role="volume",
                precision=38,
                scale=4,
            ),
            ColumnSpec(
                "open_interest",
                "decimal128",
                nullable=True,
                semantic_role="open_interest",
                precision=38,
                scale=4,
            ),
        ),
    )


def build_macro_earnings_schema() -> DatasetSchema:
    """Return canonical exact-Decimal128 PIT schema for macro & earnings events."""
    return DatasetSchema(
        dataset_kind="dataset_macro",
        table_name="macro_earnings_pit",
        frequency="event",
        primary_key=("series_id", "period", "revision_seq"),
        columns=(
            ColumnSpec("event_id", "string"),
            ColumnSpec("category", "string"),
            ColumnSpec("series_id", "string"),
            ColumnSpec("period", "string"),
            ColumnSpec("instrument_id", "string", nullable=True),
            ColumnSpec("revision_seq", "int64"),
            ColumnSpec(
                "numeric_value",
                "decimal128",
                nullable=True,
                semantic_role="value",
                precision=38,
                scale=10,
            ),
            ColumnSpec("unit", "string"),
            ColumnSpec("release_ts_ns", "utc_ns"),
            ColumnSpec("first_available_ts_ns", "utc_ns"),
            ColumnSpec("recorded_ts_ns", "utc_ns"),
            ColumnSpec("quarantined", "bool"),
        ),
    )


@dataclass(frozen=True)
class CorporateActionRevision:
    """Immutable corporate-action adjustment lineage record with PIT disclosure clock."""

    revision_id: str
    instrument_id: str
    action_kind: str
    effective_date: str
    factor_numerator: Decimal
    factor_denominator: Decimal
    first_available_ts_ns: int
    recorded_ts_ns: int
    parent_revision_id: str | None = None

    def __post_init__(self) -> None:
        _check_stable_id(self.revision_id, field_name="revision_id")
        _check_stable_id(self.instrument_id, field_name="instrument_id")
        if self.action_kind not in CORPORATE_ACTION_KINDS:
            raise DatasetContractError(
                f"action_kind must be one of {CORPORATE_ACTION_KINDS}"
            )
        _check_iso_date(self.effective_date, field_name="effective_date")
        num = parse_exact_decimal(
            self.factor_numerator,
            field_name="factor_numerator",
            allow_negative=False,
            allow_zero=False,
        )
        den = parse_exact_decimal(
            self.factor_denominator,
            field_name="factor_denominator",
            allow_negative=False,
            allow_zero=False,
        )
        object.__setattr__(self, "factor_numerator", num)
        object.__setattr__(self, "factor_denominator", den)
        unix_nanos(self.first_available_ts_ns)
        unix_nanos(self.recorded_ts_ns)
        if self.parent_revision_id is not None:
            _check_stable_id(self.parent_revision_id, field_name="parent_revision_id")
            if self.parent_revision_id == self.revision_id:
                raise DatasetContractError(
                    "CorporateActionRevision cannot parent itself"
                )


@dataclass(frozen=True)
class EquityBarRecord:
    """Point-in-time 1d/1m equity or ETF bar record with explicit gap status and zero float."""

    instrument_id: str
    listing_root: str
    frequency: str
    timezone: str
    calendar: str
    adjustment_basis: str
    corporate_action_revision: str
    exchange_ts_ns: int
    first_available_ts_ns: int
    recorded_ts_ns: int
    gap_status: str
    open_px: Decimal | str | int | None = None
    high_px: Decimal | str | int | None = None
    low_px: Decimal | str | int | None = None
    close_px: Decimal | str | int | None = None
    volume_qty: Decimal | str | int | None = None
    amount_notional: Decimal | str | int | None = None

    def __post_init__(self) -> None:
        _check_stable_id(self.instrument_id, field_name="instrument_id")
        _check_root_symbol(self.listing_root)
        if self.frequency not in BAR_FREQUENCIES:
            raise DatasetContractError(f"frequency must be in {BAR_FREQUENCIES}")
        _check_timezone(self.timezone)
        if not isinstance(self.calendar, str) or not _CALENDAR_RE.fullmatch(
            self.calendar
        ):
            raise DatasetContractError(f"Invalid calendar {self.calendar!r}")
        if self.adjustment_basis not in ADJUSTMENT_BASES:
            raise DatasetContractError(
                f"adjustment_basis must be in {ADJUSTMENT_BASES}"
            )
        _check_stable_id(
            self.corporate_action_revision, field_name="corporate_action_revision"
        )
        unix_nanos(self.exchange_ts_ns)
        unix_nanos(self.first_available_ts_ns)
        unix_nanos(self.recorded_ts_ns)
        if self.first_available_ts_ns < self.exchange_ts_ns:
            raise DatasetContractError(
                "first_available_ts_ns cannot precede exchange_ts_ns"
            )
        if self.recorded_ts_ns < self.exchange_ts_ns:
            raise DatasetContractError("recorded_ts_ns cannot precede exchange_ts_ns")
        if self.gap_status not in BAR_GAP_STATUSES:
            raise DatasetContractError(f"gap_status must be one of {BAR_GAP_STATUSES}")

        parsed: dict[str, Decimal | None] = {}
        for name, allow_zero in (
            ("open_px", False),
            ("high_px", False),
            ("low_px", False),
            ("close_px", False),
            ("volume_qty", True),
            ("amount_notional", True),
        ):
            raw_val = getattr(self, name)
            if raw_val is None:
                parsed[name] = None
            else:
                dec = parse_exact_decimal(
                    raw_val,
                    field_name=name,
                    allow_negative=False,
                    allow_zero=allow_zero,
                )
                parsed[name] = dec
            object.__setattr__(self, name, parsed[name])

        o = parsed["open_px"]
        h = parsed["high_px"]
        low = parsed["low_px"]
        c = parsed["close_px"]
        vol = parsed["volume_qty"]
        amt = parsed["amount_notional"]

        if self.gap_status == "bar":
            if (
                o is None
                or h is None
                or low is None
                or c is None
                or vol is None
                or amt is None
            ):
                raise DatasetContractError(
                    "gap_status='bar' requires non-null exact open_px/high_px/low_px/close_px/volume_qty/amount_notional"
                )
            if not (low <= o <= h and low <= c <= h):
                raise DatasetContractError(
                    "Bar price envelope low_px <= open_px, close_px <= high_px violated"
                )
        elif self.gap_status == "explicit_zero_volume":
            if any(px is not None for px in (o, h, low, c)):
                raise DatasetContractError(
                    "explicit_zero_volume must not fabricate synthetic prices; keep prices None"
                )
            if vol != Decimal("0") or (amt is not None and amt != Decimal("0")):
                raise DatasetContractError(
                    "explicit_zero_volume requires volume_qty == 0 and null/zero amount_notional"
                )
        else:
            if any(val is not None for val in (o, h, low, c, vol, amt)):
                raise DatasetContractError(
                    f"gap_status={self.gap_status!r} forbids zero-fill or populated numeric values"
                )


@dataclass(frozen=True)
class PitUniverseMembershipEntry:
    """Historical universe membership vintage preventing survivorship backfill."""

    instrument_id: str
    listing_root: str
    effective_ts_ns: int
    first_available_ts_ns: int
    recorded_ts_ns: int
    is_member: bool

    def __post_init__(self) -> None:
        _check_stable_id(self.instrument_id, field_name="instrument_id")
        _check_root_symbol(self.listing_root)
        unix_nanos(self.effective_ts_ns)
        unix_nanos(self.first_available_ts_ns)
        unix_nanos(self.recorded_ts_ns)
        if type(self.is_member) is not bool:
            raise DatasetContractError("is_member must be a boolean")


type _MembershipRevision = tuple[tuple[int, int], PitUniverseMembershipEntry | None]


def _newer_membership(
    prior: _MembershipRevision | None, entry: PitUniverseMembershipEntry, visible: int
) -> _MembershipRevision:
    rank = entry.effective_ts_ns, visible
    if prior is None or rank > prior[0]:
        return rank, entry
    if rank == prior[0] and entry != prior[1]:
        # Defer conflicts until lookup. A later revision may resolve the tie.
        return rank, None
    return prior


def _active_member(
    revision: _MembershipRevision | None,
) -> PitUniverseMembershipEntry | None:
    if revision is None:
        return None
    entry = revision[1]
    if entry is None:
        raise SurvivorshipBackfillError(
            "Conflicting membership at the same visible time"
        )
    return entry if entry.is_member else None


def _membership_index(
    memberships: Iterable[PitUniverseMembershipEntry], cutoff_ns: int, clock: str
) -> dict[str, list[_MembershipRevision]]:
    """Keep each effective time's latest visible revision, including unresolved ties."""
    revisions: dict[str, dict[int, _MembershipRevision]] = {}
    for entry in memberships:
        effective = entry.effective_ts_ns
        if effective > cutoff_ns:
            continue
        visible = visible_ts_ns(
            entry.first_available_ts_ns, entry.recorded_ts_ns, clock
        )
        if visible > cutoff_ns:
            continue
        history = revisions.setdefault(entry.instrument_id, {})
        history[effective] = _newer_membership(history.get(effective), entry, visible)
    return {
        instrument: sorted(history.values(), key=itemgetter(0))
        for instrument, history in revisions.items()
    }


def is_pit_universe_member(
    instrument_id: str,
    *,
    bar_ts_ns: int,
    cutoff_ns: int,
    memberships: Sequence[PitUniverseMembershipEntry],
    clock: str = "public",
) -> bool:
    """Evaluate whether instrument_id was an active, visible universe constituent at bar_ts_ns as known by cutoff_ns."""
    unix_nanos(bar_ts_ns)
    unix_nanos(cutoff_ns)
    if bar_ts_ns > cutoff_ns:
        return False
    latest = None
    for entry in memberships:
        if entry.instrument_id != instrument_id or entry.effective_ts_ns > bar_ts_ns:
            continue
        visible = visible_ts_ns(
            entry.first_available_ts_ns, entry.recorded_ts_ns, clock
        )
        if visible <= cutoff_ns:
            latest = _newer_membership(latest, entry, visible)
    return _active_member(latest) is not None


def validate_pit_equity_slice(
    bars: Iterable[EquityBarRecord],
    *,
    cutoff_ns: int,
    memberships: Sequence[PitUniverseMembershipEntry],
    revisions: Sequence[CorporateActionRevision] = (),
    clock: str = "public",
) -> tuple[EquityBarRecord, ...]:
    """Validate an equity bar slice against lookahead, corporate-action leaks, and survivorship backfill."""
    unix_nanos(cutoff_ns)
    revision_map: dict[tuple[str, str], CorporateActionRevision] = {}
    for rev in revisions:
        if revision_map.setdefault((rev.instrument_id, rev.revision_id), rev) != rev:
            raise SurvivorshipBackfillError("Conflicting corporate action revision")

    members = _membership_index(memberships, cutoff_ns, clock)
    cells: dict[tuple[int, str], EquityBarRecord] = {}
    for bar in bars:
        if not isinstance(bar, EquityBarRecord):
            raise DatasetContractError("Expected EquityBarRecord instances")
        vis_ns = visible_ts_ns(bar.first_available_ts_ns, bar.recorded_ts_ns, clock)
        if bar.exchange_ts_ns > cutoff_ns or vis_ns > cutoff_ns:
            raise PitLookaheadError(
                f"Equity bar {bar.instrument_id}@{bar.exchange_ts_ns} visible at {vis_ns} exceeds cutoff {cutoff_ns}"
            )
        history = members.get(bar.instrument_id, ())
        stop = bisect_right(history, (bar.exchange_ts_ns, cutoff_ns), key=itemgetter(0))
        member = _active_member(history[stop - 1] if stop else None)
        if member is None:
            raise SurvivorshipBackfillError(
                f"Instrument {bar.instrument_id} was not a visible universe member at bar={bar.exchange_ts_ns}, cutoff={cutoff_ns}"
            )
        if member.listing_root != bar.listing_root:
            raise SurvivorshipBackfillError(
                f"Bar listing_root conflicts with membership for {bar.instrument_id} at {bar.exchange_ts_ns}"
            )
        if bar.adjustment_basis == "split_adjusted":
            raise PitLookaheadError(
                "Supplier-adjusted history requires independent PIT reconstruction"
            )
        if bar.adjustment_basis != "raw_unadjusted":
            rev = revision_map.get((bar.instrument_id, bar.corporate_action_revision))
            if rev is None:
                raise SurvivorshipBackfillError(
                    f"Missing corporate action lineage {bar.corporate_action_revision!r} for {bar.instrument_id}"
                )
            rev_vis = visible_ts_ns(
                rev.first_available_ts_ns, rev.recorded_ts_ns, clock
            )
            if rev_vis > cutoff_ns:
                raise SurvivorshipBackfillError(
                    f"Corporate action {rev.revision_id} visible at {rev_vis} leaked before cutoff {cutoff_ns}"
                )
        key = (bar.exchange_ts_ns, bar.instrument_id)
        if cells.setdefault(key, bar) != bar:
            raise DatasetContractError("Conflicting equity panel cell")

    return tuple(cells[k] for k in sorted(cells))


def _validate_option_identity(
    *,
    contract_id: str,
    listing_root: str,
    underlying_id: str,
    expiry_date: str,
    strike: Decimal | str | int,
    right: str,
    multiplier: Decimal | str | int | None,
    quote_evidence: bool = False,
) -> tuple[Decimal, Decimal | None]:
    _check_stable_id(contract_id, field_name="contract_id")
    _check_root_symbol(listing_root)
    _check_stable_id(underlying_id, field_name="underlying_id")
    _check_iso_date(expiry_date, field_name="expiry_date")
    if right not in OPTION_RIGHTS:
        raise DatasetContractError(f"Option right must be 'C' or 'P', got {right!r}")
    strike_dec = parse_exact_decimal(
        strike, field_name="strike", allow_negative=False, allow_zero=False
    )
    if quote_evidence and multiplier is None:
        return strike_dec, None
    mult_dec = parse_exact_decimal(
        multiplier, field_name="multiplier", allow_negative=False, allow_zero=False
    )
    return strike_dec, mult_dec


@dataclass(frozen=True)
class OptionChainEntry:
    """PIT option contract listing entry."""

    contract_id: str
    listing_root: str
    underlying_id: str
    expiry_date: str
    strike: Decimal
    right: str
    multiplier: Decimal
    exchange_ts_ns: int
    first_available_ts_ns: int
    recorded_ts_ns: int
    is_listed: bool = True

    def __post_init__(self) -> None:
        strike_dec, mult_dec = _validate_option_identity(
            contract_id=self.contract_id,
            listing_root=self.listing_root,
            underlying_id=self.underlying_id,
            expiry_date=self.expiry_date,
            strike=self.strike,
            right=self.right,
            multiplier=self.multiplier,
        )
        object.__setattr__(self, "strike", strike_dec)
        object.__setattr__(self, "multiplier", mult_dec)
        unix_nanos(self.exchange_ts_ns)
        unix_nanos(self.first_available_ts_ns)
        unix_nanos(self.recorded_ts_ns)
        if self.first_available_ts_ns < self.exchange_ts_ns:
            raise DatasetContractError(
                "OptionChainEntry first_available_ts_ns precedes exchange_ts_ns"
            )
        if type(self.is_listed) is not bool:
            raise DatasetContractError("is_listed must be a boolean")


@dataclass(frozen=True)
class OptionTradeRecord:
    """PIT option trade execution print with exact Decimal price and size."""

    contract_id: str
    listing_root: str
    underlying_id: str
    expiry_date: str
    strike: Decimal
    right: str
    multiplier: Decimal
    price: Decimal
    size: Decimal
    exchange_ts_ns: int
    quote_ts_ns: int
    first_available_ts_ns: int
    recorded_ts_ns: int

    def __post_init__(self) -> None:
        strike_dec, mult_dec = _validate_option_identity(
            contract_id=self.contract_id,
            listing_root=self.listing_root,
            underlying_id=self.underlying_id,
            expiry_date=self.expiry_date,
            strike=self.strike,
            right=self.right,
            multiplier=self.multiplier,
        )
        px = parse_exact_decimal(
            self.price, field_name="price", allow_negative=False, allow_zero=False
        )
        sz = parse_exact_decimal(
            self.size, field_name="size", allow_negative=False, allow_zero=False
        )
        object.__setattr__(self, "strike", strike_dec)
        object.__setattr__(self, "multiplier", mult_dec)
        object.__setattr__(self, "price", px)
        object.__setattr__(self, "size", sz)
        for ts in (
            self.exchange_ts_ns,
            self.quote_ts_ns,
            self.first_available_ts_ns,
            self.recorded_ts_ns,
        ):
            unix_nanos(ts)
        if self.quote_ts_ns > self.exchange_ts_ns:
            raise DatasetContractError(
                "Associated quote_ts_ns cannot follow trade exchange_ts_ns"
            )
        if self.first_available_ts_ns < self.exchange_ts_ns:
            raise DatasetContractError(
                "OptionTradeRecord first_available_ts_ns precedes exchange_ts_ns"
            )


@dataclass(frozen=True)
class OptionQuoteRecord:
    """PIT option NBBO/quote snapshot with exact Decimal bid/ask prices and sizes."""

    contract_id: str
    listing_root: str
    underlying_id: str
    expiry_date: str
    strike: Decimal
    right: str
    multiplier: Decimal | None
    bid_px: Decimal
    ask_px: Decimal
    bid_size: Decimal | None
    ask_size: Decimal | None
    exchange_ts_ns: int
    quote_ts_ns: int
    first_available_ts_ns: int
    recorded_ts_ns: int
    quote_kind: str = "unknown"
    bid_exchange: int | None = None
    ask_exchange: int | None = None
    bid_condition: int | None = None
    ask_condition: int | None = None
    stream_start_ns: int | None = None
    quote_order: int | None = None
    sequence_domain: str | None = None
    source_sequence: int | None = None
    trade_order: int | None = None
    trade_sequence: int | None = None
    trade_exchange: int | None = None
    trade_condition: int | None = None
    revision: int | None = None
    sealed: bool | None = None
    correction: bool | None = None
    conflict: bool | None = None

    def __post_init__(self) -> None:
        strike_dec, mult_dec = _validate_option_identity(
            contract_id=self.contract_id,
            listing_root=self.listing_root,
            underlying_id=self.underlying_id,
            expiry_date=self.expiry_date,
            strike=self.strike,
            right=self.right,
            multiplier=self.multiplier,
            quote_evidence=True,
        )
        bid = parse_exact_decimal(
            self.bid_px, field_name="bid_px", allow_negative=False, allow_zero=True
        )
        ask = parse_exact_decimal(
            self.ask_px, field_name="ask_px", allow_negative=False, allow_zero=True
        )
        if self.quote_kind not in ("unknown", "nbbo", "sampled", "trade_quote"):
            raise DatasetContractError("unknown quote kind")
        if bid > ask and self.quote_kind == "unknown":
            raise DatasetContractError("Inverted option quote: bid_px > ask_px")
        for field in ("bid_size", "ask_size"):
            size = getattr(self, field)
            if size is not None:
                exact = parse_exact_decimal(size, field_name=field)
                if exact != exact.to_integral_value():
                    raise DatasetContractError("fractional displayed contracts")
                object.__setattr__(self, field, exact)
        for field in OPTION_ORDER_FIELDS:
            value = getattr(self, field)
            if value is not None:
                low = (
                    -(2**63)
                    if field.endswith(("_condition", "_exchange"))
                    or field == "trade_sequence"
                    else 0
                )
                check_int(value, low=low, high=2**63 - 1)
        if self.sequence_domain is not None:
            _check_stable_id(self.sequence_domain, field_name="sequence_domain")
        for field in OPTION_AUDIT_FIELDS:
            value = getattr(self, field)
            if value is not None and type(value) is not bool:
                raise DatasetContractError("invalid quote audit flag")
        object.__setattr__(self, "strike", strike_dec)
        object.__setattr__(self, "multiplier", mult_dec)
        object.__setattr__(self, "bid_px", bid)
        object.__setattr__(self, "ask_px", ask)
        for ts in (
            self.exchange_ts_ns,
            self.quote_ts_ns,
            self.first_available_ts_ns,
            self.recorded_ts_ns,
        ):
            unix_nanos(ts)
        if self.quote_ts_ns > self.exchange_ts_ns:
            raise DatasetContractError("quote_ts_ns cannot exceed exchange_ts_ns")
        if self.first_available_ts_ns < self.quote_ts_ns:
            raise DatasetContractError(
                "first_available_ts_ns cannot precede quote_ts_ns"
            )

    def execution_issue(self) -> str | None:
        """Independent quote evidence, before time, licensing and strategy gates."""
        if self.conflict is True:
            return "conflict"
        if self.correction is True or self.trade_condition in (40, 41, 42, 43, 44, 117):
            return "correction"
        if self.sealed is not True:
            return "unsealed"
        if self.conflict is not False or self.correction is not False:
            return "unknown_audit"
        if self.multiplier is None:
            return "unknown_multiplier"
        if self.quote_kind != "nbbo":
            return "not_independent"
        if self.bid_px <= 0 or self.ask_px <= 0:
            return "withdrawn"
        if self.bid_px >= self.ask_px:
            return "locked" if self.bid_px == self.ask_px else "crossed"
        if self.bid_size is None or self.ask_size is None:
            return "unknown_size"
        if not self.bid_size or not self.ask_size:
            return "zero_size"
        if self.bid_condition not in (0, 1, 50) or self.ask_condition not in (0, 1, 50):
            return "nonfirm_condition"
        return None


def resolve_quote_tie(quotes: Sequence[OptionQuoteRecord]) -> OptionQuoteRecord | None:
    """Resolve only a single latest quote time. Never use iteration order as evidence."""
    distinct = set(quotes)
    if len(distinct) == 1:
        return next(iter(distinct))
    if not distinct:
        return None
    winners = set()
    for scope, order in (
        ("sequence_domain", "source_sequence"),
        ("stream_start_ns", "quote_order"),
    ):
        scopes = {getattr(q, scope) for q in distinct}
        if (
            len(scopes) != 1
            or None in scopes
            or any(getattr(q, order) is None for q in distinct)
        ):
            continue
        last = max(getattr(q, order) for q in distinct)
        winners.update(q for q in distinct if getattr(q, order) == last)
    if len(winners) == 1:
        return next(iter(winners))
    return None


@dataclass(frozen=True)
class OptionOpenInterestRecord:
    """PIT option open interest record enforcing T+1 publication first_available_ts_ns."""

    contract_id: str
    listing_root: str
    underlying_id: str
    expiry_date: str
    strike: Decimal
    right: str
    multiplier: Decimal
    as_of_session_date: str
    open_interest: Decimal
    exchange_ts_ns: int
    quote_ts_ns: int | None
    first_available_ts_ns: int
    recorded_ts_ns: int

    def __post_init__(self) -> None:
        strike_dec, mult_dec = _validate_option_identity(
            contract_id=self.contract_id,
            listing_root=self.listing_root,
            underlying_id=self.underlying_id,
            expiry_date=self.expiry_date,
            strike=self.strike,
            right=self.right,
            multiplier=self.multiplier,
        )
        _check_iso_date(self.as_of_session_date, field_name="as_of_session_date")
        oi = parse_exact_decimal(
            self.open_interest,
            field_name="open_interest",
            allow_negative=False,
            allow_zero=True,
        )
        object.__setattr__(self, "strike", strike_dec)
        object.__setattr__(self, "multiplier", mult_dec)
        object.__setattr__(self, "open_interest", oi)
        unix_nanos(self.exchange_ts_ns)
        if self.quote_ts_ns is not None:
            unix_nanos(self.quote_ts_ns)
        unix_nanos(self.first_available_ts_ns)
        unix_nanos(self.recorded_ts_ns)
        if self.first_available_ts_ns < self.exchange_ts_ns:
            raise DatasetContractError(
                "OI first_available_ts_ns cannot precede exchange_ts_ns"
            )


@dataclass(frozen=True)
class MacroEarningsRecord:
    """Dual-clock PIT macro or earnings release row with revision sequence and quarantine flag."""

    event_id: str
    category: str
    series_id: str
    period: str
    instrument_id: str | None
    revision_seq: int
    value: Decimal | None
    unit: str
    release_ts_ns: int
    first_available_ts_ns: int
    recorded_ts_ns: int
    quarantined: bool = False
    quarantine_reason: str | None = None

    def __post_init__(self) -> None:
        _check_stable_id(self.event_id, field_name="event_id")
        if self.category not in MACRO_CATEGORIES:
            raise DatasetContractError(f"category must be one of {MACRO_CATEGORIES}")
        _check_stable_id(self.series_id, field_name="series_id")
        if (
            not isinstance(self.period, str)
            or not self.period.strip()
            or len(self.period) > 64
        ):
            raise DatasetContractError("period must be nonempty bounded text")
        if self.category == "earnings":
            if self.instrument_id is None:
                raise DatasetContractError("earnings records require instrument_id")
            _check_stable_id(self.instrument_id, field_name="instrument_id")
        elif self.instrument_id is not None:
            _check_stable_id(self.instrument_id, field_name="instrument_id")
        check_int(self.revision_seq, low=1, high=100_000)
        if self.value is not None:
            dec = parse_exact_decimal(
                self.value,
                field_name="value",
                allow_negative=True,
                allow_zero=True,
            )
            object.__setattr__(self, "value", dec)
        if (
            not isinstance(self.unit, str)
            or not self.unit.strip()
            or len(self.unit) > 64
        ):
            raise DatasetContractError("unit must be nonempty bounded text")
        unix_nanos(self.release_ts_ns)
        unix_nanos(self.first_available_ts_ns)
        unix_nanos(self.recorded_ts_ns)
        if self.first_available_ts_ns < self.release_ts_ns:
            raise DatasetContractError(
                "first_available_ts_ns cannot precede release_ts_ns"
            )
        if type(self.quarantined) is not bool:
            raise DatasetContractError("quarantined must be a boolean")
        if self.quarantined:
            if self.quarantine_reason is not None and (
                not isinstance(self.quarantine_reason, str)
                or not self.quarantine_reason.strip()
            ):
                raise DatasetContractError(
                    "quarantine_reason must be nonempty when provided"
                )
        elif self.quarantine_reason is not None:
            raise DatasetContractError("quarantine_reason requires quarantined=True")


def resolve_pit_macro_events(
    records: Iterable[MacroEarningsRecord],
    *,
    cutoff_ns: int,
    clock: str = "public",
    instrument_id: str | None = None,
    latest_revision_only: bool = True,
) -> tuple[MacroEarningsRecord, ...]:
    """Filter macro/earnings events under public vs recorded PIT clock, excluding quarantined rows."""
    unix_nanos(cutoff_ns)
    if clock not in PIT_CLOCKS:
        raise DatasetContractError(f"clock must be in {PIT_CLOCKS}")

    seen_revisions: dict[tuple[str, str, str | None, int], MacroEarningsRecord] = {}
    visible_rows: list[MacroEarningsRecord] = []
    for row in records:
        if not isinstance(row, MacroEarningsRecord):
            raise DatasetContractError("Expected MacroEarningsRecord instances")
        rev_key = (row.series_id, row.period, row.instrument_id, row.revision_seq)
        prior = seen_revisions.get(rev_key)
        if prior is not None and prior != row:
            raise DatasetContractError(
                f"Conflicting duplicate revision_seq {row.revision_seq} for {row.series_id}/{row.period}"
            )
        seen_revisions[rev_key] = row
        # Mandatory exclusion of quarantined rows from all research queries.
        if row.quarantined:
            continue
        if (
            instrument_id is not None
            and row.instrument_id is not None
            and row.instrument_id != instrument_id
        ):
            continue
        if clock == "public":
            is_visible = row.first_available_ts_ns <= cutoff_ns
        else:
            is_visible = (
                row.first_available_ts_ns <= cutoff_ns
                and row.recorded_ts_ns <= cutoff_ns
            )
        if is_visible:
            visible_rows.append(row)

    visible_rows.sort(
        key=lambda r: (
            r.series_id,
            r.period,
            r.instrument_id or "",
            r.revision_seq,
            r.first_available_ts_ns,
            r.event_id,
        )
    )
    if not latest_revision_only:
        return tuple(visible_rows)

    latest_by_series_period: dict[tuple[str, str, str | None], MacroEarningsRecord] = {}
    for row in visible_rows:
        latest_by_series_period[(row.series_id, row.period, row.instrument_id)] = row
    result = list(latest_by_series_period.values())
    result.sort(
        key=lambda r: (
            visible_ts_ns(r.first_available_ts_ns, r.recorded_ts_ns, clock),
            r.series_id,
            r.period,
            r.event_id,
        )
    )
    return tuple(result)


def validate_pit_macro_slice(
    records: Iterable[MacroEarningsRecord],
    *,
    cutoff_ns: int,
    clock: str = "public",
) -> tuple[MacroEarningsRecord, ...]:
    """Validate an already-materialized macro/earnings slice, failing hard on quarantined or future rows."""
    unix_nanos(cutoff_ns)
    if clock not in PIT_CLOCKS:
        raise DatasetContractError(f"clock must be in {PIT_CLOCKS}")
    checked: list[MacroEarningsRecord] = []
    for row in records:
        if not isinstance(row, MacroEarningsRecord):
            raise DatasetContractError("Expected MacroEarningsRecord instances")
        if row.quarantined:
            raise QuarantinedRecordError(
                f"Quarantined event {row.event_id} is forbidden in active research slice"
            )
        if row.first_available_ts_ns > cutoff_ns:
            raise PitLookaheadError(
                f"Event {row.event_id} first_available_ts_ns {row.first_available_ts_ns} > cutoff {cutoff_ns}"
            )
        if clock == "recorded" and row.recorded_ts_ns > cutoff_ns:
            raise PitLookaheadError(
                f"Event {row.event_id} recorded_ts_ns {row.recorded_ts_ns} > cutoff {cutoff_ns} under recorded clock"
            )
        checked.append(row)
    return tuple(checked)


@dataclass(frozen=True)
class PitOptionSnapshot:
    """Deterministic PIT option chain, trade, fresh quote, OI, and underlying/macro reverse links."""

    underlying_id: str
    cutoff_ns: int
    clock: str
    max_staleness_ns: int
    chain: tuple[OptionChainEntry, ...]
    trades: tuple[OptionTradeRecord, ...]
    quotes: Mapping[str, OptionQuoteRecord]
    stale_quote_contracts: tuple[str, ...]
    ambiguous_quote_contracts: tuple[str, ...]
    quote_exclusions: Mapping[str, str]
    open_interest: Mapping[str, OptionOpenInterestRecord]
    underlying_bar: EquityBarRecord | None
    macro_events: tuple[MacroEarningsRecord, ...]


def _option_link(chain, evidence):
    fields = (
        "underlying_id",
        "listing_root",
        "expiry_date",
        "right",
        "strike",
        "multiplier",
    )
    if any(getattr(chain, k) != getattr(evidence, k) for k in fields):
        raise DatasetContractError("Evidence conflicts with listed contract")


def _oi_visible(oi, cutoff_ns, clock):
    vis = visible_ts_ns(oi.first_available_ts_ns, oi.recorded_ts_ns, clock)
    return (
        max(oi.exchange_ts_ns, oi.quote_ts_ns or 0, oi.first_available_ts_ns, vis)
        <= cutoff_ns
        and (oi.quote_ts_ns or 0) <= oi.first_available_ts_ns
        and oi.as_of_session_date
        <= datetime.fromtimestamp(oi.first_available_ts_ns // 10**9, UTC)
        .date()
        .isoformat()
    )


def lookup_pit_option_state(
    *,
    underlying_id: str,
    cutoff_ns: int,
    max_staleness_ns: int,
    chain_entries: Iterable[OptionChainEntry],
    trades: Iterable[OptionTradeRecord] = (),
    quotes: Iterable[OptionQuoteRecord] = (),
    open_interests: Iterable[OptionOpenInterestRecord] = (),
    underlying_bars: Iterable[EquityBarRecord] = (),
    macro_events: Iterable[MacroEarningsRecord] = (),
    clock: str = "public",
    include_expired: bool = False,
) -> PitOptionSnapshot:
    """Deterministically resolve the PIT-visible option surface and reverse-linked context at cutoff_ns."""
    _check_stable_id(underlying_id, field_name="underlying_id")
    unix_nanos(cutoff_ns)
    unix_nanos(max_staleness_ns)
    if clock not in PIT_CLOCKS:
        raise DatasetContractError(f"clock must be in {PIT_CLOCKS}")

    cutoff_utc_date = (
        datetime.fromtimestamp(cutoff_ns // 1_000_000_000, UTC).date().isoformat()
    )

    observations = {}

    def unique(key, row):
        if observations.setdefault(key, row) != row:
            raise DatasetContractError("Conflicting revisions at the same visible time")

    latest_chain: dict[str, OptionChainEntry] = {}
    for entry in chain_entries:
        if not isinstance(entry, OptionChainEntry):
            raise DatasetContractError("Expected OptionChainEntry")
        if entry.underlying_id != underlying_id:
            continue
        vis = visible_ts_ns(entry.first_available_ts_ns, entry.recorded_ts_ns, clock)
        if entry.exchange_ts_ns > cutoff_ns or vis > cutoff_ns:
            continue
        unique(("chain", entry.contract_id, entry.exchange_ts_ns, vis), entry)
        prior = latest_chain.get(entry.contract_id)
        if prior is None or (entry.exchange_ts_ns, vis) >= (
            prior.exchange_ts_ns,
            visible_ts_ns(prior.first_available_ts_ns, prior.recorded_ts_ns, clock),
        ):
            latest_chain[entry.contract_id] = entry

    active_chain = [
        entry
        for entry in latest_chain.values()
        if entry.is_listed and (include_expired or entry.expiry_date >= cutoff_utc_date)
    ]
    active_chain.sort(key=lambda c: (c.expiry_date, c.strike, c.right, c.contract_id))
    visible_contracts = {c.contract_id for c in active_chain}

    visible_trades: list[OptionTradeRecord] = []
    for trade in trades:
        if not isinstance(trade, OptionTradeRecord):
            raise DatasetContractError("Expected OptionTradeRecord")
        if trade.contract_id not in visible_contracts:
            continue
        vis = visible_ts_ns(trade.first_available_ts_ns, trade.recorded_ts_ns, clock)
        if max(trade.exchange_ts_ns, trade.quote_ts_ns, vis) <= cutoff_ns:
            _option_link(latest_chain[trade.contract_id], trade)
            visible_trades.append(trade)
    visible_trades.sort(key=lambda t: (t.exchange_ts_ns, t.contract_id))

    latest: dict[str, list[OptionQuoteRecord]] = {}
    for quote in quotes:
        if not isinstance(quote, OptionQuoteRecord):
            raise DatasetContractError("Expected OptionQuoteRecord")
        cid = quote.contract_id
        if cid not in visible_contracts:
            continue
        vis = visible_ts_ns(quote.first_available_ts_ns, quote.recorded_ts_ns, clock)
        if max(quote.exchange_ts_ns, quote.quote_ts_ns, vis) > cutoff_ns:
            continue
        chain = latest_chain[cid]
        _option_link(chain, quote)
        group = latest.get(cid)
        if not group or group[0].quote_ts_ns < quote.quote_ts_ns:
            latest[cid] = [quote]
        elif group[0].quote_ts_ns == quote.quote_ts_ns:
            group.append(quote)

    fresh_quotes: dict[str, OptionQuoteRecord] = {}
    stale_contracts: list[str] = []
    ambiguous: list[str] = []
    exclusions: dict[str, str] = {}
    for cid in sorted(visible_contracts):
        if cid not in latest:
            exclusions[cid] = "missing"
            continue
        q = resolve_quote_tie(latest[cid])
        if q is None:
            ambiguous.append(cid)
            exclusions[cid] = "ambiguous_order"
        elif cutoff_ns - q.quote_ts_ns > max_staleness_ns:
            stale_contracts.append(cid)
            exclusions[cid] = "stale"
        else:
            fresh_quotes[cid] = q
            if issue := q.execution_issue():
                exclusions[cid] = issue

    # OI must satisfy first_available_ts_ns <= cutoff_ns so next-day T+1 published OI
    # never leaks into day-T intraday decisions.
    latest_oi_by_contract: dict[str, OptionOpenInterestRecord] = {}
    for oi in open_interests:
        if not isinstance(oi, OptionOpenInterestRecord):
            raise DatasetContractError("Expected OptionOpenInterestRecord")
        if oi.contract_id not in visible_contracts:
            continue
        vis = visible_ts_ns(oi.first_available_ts_ns, oi.recorded_ts_ns, clock)
        if not _oi_visible(oi, cutoff_ns, clock):
            continue
        _option_link(latest_chain[oi.contract_id], oi)
        unique(
            ("oi", oi.contract_id, oi.as_of_session_date, oi.exchange_ts_ns, vis), oi
        )
        prior_oi = latest_oi_by_contract.get(oi.contract_id)
        if prior_oi is None or (oi.as_of_session_date, oi.exchange_ts_ns, vis) >= (
            prior_oi.as_of_session_date,
            prior_oi.exchange_ts_ns,
            visible_ts_ns(
                prior_oi.first_available_ts_ns, prior_oi.recorded_ts_ns, clock
            ),
        ):
            latest_oi_by_contract[oi.contract_id] = oi

    ordered_oi = {
        cid: latest_oi_by_contract[cid] for cid in sorted(latest_oi_by_contract)
    }

    latest_underlying: EquityBarRecord | None = None
    for bar in underlying_bars:
        if not isinstance(bar, EquityBarRecord):
            raise DatasetContractError("Expected EquityBarRecord")
        if bar.instrument_id != underlying_id or bar.gap_status != "bar":
            continue
        vis = visible_ts_ns(bar.first_available_ts_ns, bar.recorded_ts_ns, clock)
        if bar.exchange_ts_ns > cutoff_ns or vis > cutoff_ns:
            continue
        # This reverse lookup has no corporate action lineage input.
        if bar.adjustment_basis != "raw_unadjusted":
            raise PitLookaheadError(
                "An underlying bar must have independently verified adjustments"
            )
        unique(("bar", bar.exchange_ts_ns, vis), bar)
        if latest_underlying is None or (bar.exchange_ts_ns, vis) > (
            latest_underlying.exchange_ts_ns,
            visible_ts_ns(
                latest_underlying.first_available_ts_ns,
                latest_underlying.recorded_ts_ns,
                clock,
            ),
        ):
            latest_underlying = bar

    linked_macro = resolve_pit_macro_events(
        macro_events,
        cutoff_ns=cutoff_ns,
        clock=clock,
        instrument_id=underlying_id,
        latest_revision_only=True,
    )

    return PitOptionSnapshot(
        underlying_id=underlying_id,
        cutoff_ns=cutoff_ns,
        clock=clock,
        max_staleness_ns=max_staleness_ns,
        chain=tuple(active_chain),
        trades=tuple(visible_trades),
        quotes=fresh_quotes,
        stale_quote_contracts=tuple(stale_contracts),
        ambiguous_quote_contracts=tuple(ambiguous),
        quote_exclusions=exclusions,
        open_interest=ordered_oi,
        underlying_bar=latest_underlying,
        macro_events=linked_macro,
    )


def validate_pit_option_slice(
    *,
    cutoff_ns: int,
    max_staleness_ns: int,
    quotes: Iterable[OptionQuoteRecord] = (),
    open_interests: Iterable[OptionOpenInterestRecord] = (),
    trades: Iterable[OptionTradeRecord] = (),
    clock: str = "public",
) -> None:
    """Reject any pre-assembled option slice containing future quotes, stale quotes, or T+1 leaked OI."""
    unix_nanos(cutoff_ns)
    unix_nanos(max_staleness_ns)
    if clock not in PIT_CLOCKS:
        raise DatasetContractError(f"clock must be in {PIT_CLOCKS}")
    for q in quotes:
        vis = visible_ts_ns(q.first_available_ts_ns, q.recorded_ts_ns, clock)
        if max(q.quote_ts_ns, q.exchange_ts_ns, vis) > cutoff_ns:
            raise PitLookaheadError(
                f"Option quote {q.contract_id}@{q.quote_ts_ns} (visible {vis}) exceeds cutoff {cutoff_ns}"
            )
        if cutoff_ns - q.quote_ts_ns > max_staleness_ns:
            raise DatasetContractError(
                f"Option quote {q.contract_id}@{q.quote_ts_ns} exceeds max_staleness_ns={max_staleness_ns}"
            )
    for t in trades:
        vis = visible_ts_ns(t.first_available_ts_ns, t.recorded_ts_ns, clock)
        if max(t.exchange_ts_ns, t.quote_ts_ns, vis) > cutoff_ns:
            raise PitLookaheadError(
                f"Option trade {t.contract_id}@{t.exchange_ts_ns} (visible {vis}) exceeds cutoff {cutoff_ns}"
            )
    for oi in open_interests:
        if not _oi_visible(oi, cutoff_ns, clock):
            raise PitLookaheadError(
                f"Option OI {oi.contract_id} for {oi.as_of_session_date} published at {oi.first_available_ts_ns} "
                f"leaked before cutoff {cutoff_ns}"
            )


@dataclass(frozen=True)
class PartitionDescriptor:
    """Validated columnar Parquet or matrix block partition metadata."""

    partition_id: str
    format: str
    relpath: str
    visibility_partition: str
    row_count: int
    columns: tuple[str, ...]
    start_ts_ns: int
    end_ts_ns: int
    max_first_available_ts_ns: int
    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        _check_stable_id(self.partition_id, field_name="partition_id")
        if self.format not in PARTITION_FORMATS:
            raise DatasetContractError(
                f"Partition format must be one of {PARTITION_FORMATS}"
            )
        if (
            not isinstance(self.relpath, str)
            or not _RELPATH_RE.fullmatch(self.relpath)
            or ".." in self.relpath.split("/")
        ):
            raise DatasetContractError(f"Invalid partition relpath {self.relpath!r}")
        if self.visibility_partition not in VISIBILITY_PARTITIONS:
            raise DatasetContractError(
                f"visibility_partition must be one of {VISIBILITY_PARTITIONS}"
            )
        check_int(self.row_count, low=0, high=1_000_000_000)
        check_int(self.size_bytes, low=1, high=100 * 1024 * 1024 * 1024)
        cols = tuple(self.columns)
        if not cols or len(set(cols)) != len(cols):
            raise DatasetContractError("Partition columns must be non-empty and unique")
        for col in cols:
            if not isinstance(col, str) or not _COLUMN_NAME_RE.fullmatch(col):
                raise DatasetContractError(f"Invalid partition column name {col!r}")
        object.__setattr__(self, "columns", cols)
        unix_nanos(self.start_ts_ns)
        unix_nanos(self.end_ts_ns)
        unix_nanos(self.max_first_available_ts_ns)
        if self.start_ts_ns > self.end_ts_ns:
            raise DatasetContractError("Partition start_ts_ns cannot exceed end_ts_ns")
        normalized_sha = format_sha256_digest(self.sha256)
        check_prefixed_sha256(normalized_sha, field_name="sha256")
        object.__setattr__(self, "sha256", normalized_sha)

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition_id": self.partition_id,
            "format": self.format,
            "relpath": self.relpath,
            "visibility_partition": self.visibility_partition,
            "row_count": self.row_count,
            "columns": list(self.columns),
            "start_ts_ns": self.start_ts_ns,
            "end_ts_ns": self.end_ts_ns,
            "max_first_available_ts_ns": self.max_first_available_ts_ns,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "PartitionDescriptor":
        expected = {
            "partition_id",
            "format",
            "relpath",
            "visibility_partition",
            "row_count",
            "columns",
            "start_ts_ns",
            "end_ts_ns",
            "max_first_available_ts_ns",
            "sha256",
            "size_bytes",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise DatasetContractError("Invalid PartitionDescriptor keys")
        if not isinstance(raw["columns"], list):
            raise DatasetContractError("columns must be a list")
        return cls(
            partition_id=raw["partition_id"],
            format=raw["format"],
            relpath=raw["relpath"],
            visibility_partition=raw["visibility_partition"],
            row_count=raw["row_count"],
            columns=tuple(raw["columns"]),
            start_ts_ns=raw["start_ts_ns"],
            end_ts_ns=raw["end_ts_ns"],
            max_first_available_ts_ns=raw["max_first_available_ts_ns"],
            sha256=raw["sha256"],
            size_bytes=raw["size_bytes"],
        )


@dataclass(frozen=True)
class DatasetPartitionManifest:
    """Partitioned dataset manifest enforcing schema conformance and dev/holdout isolation."""

    envelope: Envelope
    dataset_schema: DatasetSchema
    partitions: tuple[PartitionDescriptor, ...]
    holdout_boundary_ns: int | None = None
    schema_version: str = RESEARCH_DATASET_SCHEMA

    def __post_init__(self) -> None:
        if self.schema_version != RESEARCH_DATASET_SCHEMA:
            raise DatasetContractError(
                f"Expected schema_version {RESEARCH_DATASET_SCHEMA!r}"
            )
        if not isinstance(self.envelope, Envelope):
            raise DatasetContractError("envelope must be an Envelope")
        if not isinstance(self.dataset_schema, DatasetSchema):
            raise DatasetContractError("dataset_schema must be a DatasetSchema")
        if self.envelope.ref.kind != self.dataset_schema.dataset_kind:
            raise DatasetContractError(
                f"Envelope kind {self.envelope.ref.kind!r} does not match dataset_schema {self.dataset_schema.dataset_kind!r}"
            )
        if self.holdout_boundary_ns is not None:
            unix_nanos(self.holdout_boundary_ns)

        parts = tuple(self.partitions)
        if not parts:
            raise DatasetContractError(
                "DatasetPartitionManifest requires at least one partition"
            )
        allowed_columns = set(self.dataset_schema.column_names)
        required_cols = {"first_available_ts_ns", "recorded_ts_ns"}
        seen_ids: set[str] = set()
        seen_paths: set[str] = set()

        for part in parts:
            if not isinstance(part, PartitionDescriptor):
                raise DatasetContractError(
                    "partitions must contain PartitionDescriptor entries"
                )
            if part.partition_id in seen_ids:
                raise DatasetContractError(
                    f"Duplicate partition_id {part.partition_id!r}"
                )
            if part.relpath in seen_paths:
                raise DatasetContractError(
                    f"Duplicate partition relpath {part.relpath!r}"
                )
            seen_ids.add(part.partition_id)
            seen_paths.add(part.relpath)

            if part.visibility_partition != self.envelope.visibility_partition:
                raise HoldoutContaminationError(
                    f"Cannot mix {part.visibility_partition!r} partition {part.partition_id!r} "
                    f"into {self.envelope.visibility_partition!r} dataset manifest"
                )
            if (
                self.envelope.visibility_partition == "dev"
                and self.holdout_boundary_ns is not None
                and (
                    part.end_ts_ns >= self.holdout_boundary_ns
                    or part.max_first_available_ts_ns >= self.holdout_boundary_ns
                )
            ):
                raise HoldoutContaminationError(
                    f"Dev partition {part.partition_id!r} crosses holdout_boundary_ns={self.holdout_boundary_ns}"
                )
            if not set(part.columns) <= allowed_columns:
                unknown = sorted(set(part.columns) - allowed_columns)
                raise DatasetContractError(
                    f"Partition {part.partition_id!r} contains undeclared columns {unknown}"
                )
            if not required_cols <= set(part.columns):
                raise DatasetContractError(
                    f"Partition {part.partition_id!r} omits required PIT timestamp columns"
                )
            if (
                part.end_ts_ns > self.envelope.as_of_ns
                or part.max_first_available_ts_ns > self.envelope.as_of_ns
            ):
                raise PitLookaheadError(
                    f"Partition {part.partition_id!r} extends beyond envelope as_of_ns={self.envelope.as_of_ns}"
                )

        object.__setattr__(self, "partitions", parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "envelope": self.envelope.to_dict(),
            "dataset_schema": self.dataset_schema.to_dict(),
            "holdout_boundary_ns": self.holdout_boundary_ns,
            "partitions": [p.to_dict() for p in self.partitions],
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "DatasetPartitionManifest":
        if not isinstance(raw, Mapping) or set(raw.keys()) != {
            "schema_version",
            "envelope",
            "dataset_schema",
            "holdout_boundary_ns",
            "partitions",
        }:
            raise DatasetContractError("Invalid DatasetPartitionManifest keys")
        if not isinstance(raw["partitions"], list):
            raise DatasetContractError("partitions must be a list")
        return cls(
            schema_version=raw["schema_version"],
            envelope=Envelope.from_dict(raw["envelope"]),
            dataset_schema=DatasetSchema.from_dict(raw["dataset_schema"]),
            holdout_boundary_ns=raw["holdout_boundary_ns"],
            partitions=tuple(
                PartitionDescriptor.from_dict(item) for item in raw["partitions"]
            ),
        )

    @classmethod
    def decode_canonical(cls, data: bytes) -> "DatasetPartitionManifest":
        raw = decode(data)
        if not isinstance(raw, dict):
            raise DatasetContractError(
                "Expected canonical JSON DatasetPartitionManifest"
            )
        return cls.from_dict(raw)


def validate_dataset_export(
    manifest: DatasetPartitionManifest,
    *,
    target: str,
    at_ns: int,
) -> None:
    """Enforce holdout isolation and hosted_colab / cross_device license gates before export."""
    require_instance(
        manifest,
        DatasetPartitionManifest,
        DatasetContractError,
        "Expected a DatasetPartitionManifest",
    )
    if target not in EXPORT_TARGETS:
        raise DatasetContractError(f"target must be one of {EXPORT_TARGETS}")
    unix_nanos(at_ns)

    lic = manifest.envelope.license
    if not lic.is_active(at_ns) or manifest.envelope.review_state == "revoked":
        raise DatasetLicenseError(
            f"Dataset {manifest.envelope.ref.canonical_uri} license is expired or revoked at {at_ns}"
        )
    if not lic.derive_allowed:
        raise DatasetLicenseError(
            f"Dataset {manifest.envelope.ref.canonical_uri} forbids derived research computation"
        )

    vis = manifest.envelope.visibility_partition
    if target == "evaluator_holdout":
        if vis != "holdout":
            raise HoldoutContaminationError(
                "evaluator_holdout target only accepts pure holdout manifests"
            )
        return

    # All non-evaluator worker targets strictly forbid holdout data!
    if vis != "dev" or any(
        part.visibility_partition != "dev" for part in manifest.partitions
    ):
        raise HoldoutContaminationError(
            f"Holdout dataset {manifest.envelope.ref.canonical_uri} cannot be exported to {target}"
        )

    if target == "hosted_colab":
        if not lic.hosted_colab or not lic.cross_device:
            raise DatasetLicenseError(
                f"Dataset {manifest.envelope.ref.canonical_uri} forbids hosted_colab export"
            )
    elif target == "research_node_cross_device":
        if not lic.cross_device:
            raise DatasetLicenseError(
                f"Dataset {manifest.envelope.ref.canonical_uri} forbids cross_device export"
            )
