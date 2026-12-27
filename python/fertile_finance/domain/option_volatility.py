"""Optional, observed IV points for a fixed decision. No pricing or interpolation."""

from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from decimal import Decimal
from types import MappingProxyType

from ..core.epoch import unix_nanos
from ..core.object_ref import ObjectRef
from ..core.option_contract import OptionContract
from ..core.research_dataset import (
    HoldoutContaminationError,
    parse_exact_decimal,
    visible_ts_ns,
)
from ..core.research_plan import check_digest, check_int, digest, encode
from .option_replay import _wire


def _decimal(value: object) -> None:
    if not isinstance(value, Decimal):
        raise ValueError("use exact decimals for IV inputs")
    parse_exact_decimal(value, field_name="iv_input", allow_negative=True)


@dataclass(frozen=True)
class SurfacePlan:
    """Preselected strikes and rule receipt, never inferred from future quotes."""

    anchor: OptionContract
    put: OptionContract
    call: OptionContract
    far: OptionContract
    model_sha256: str
    error_min: Decimal
    error_max: Decimal
    max_age_ns: int
    max_spot_age_ns: int

    def __post_init__(self):
        check_digest(self.model_sha256)
        _decimal(self.error_min)
        _decimal(self.error_max)
        unix_nanos(self.max_age_ns)
        unix_nanos(self.max_spot_age_ns)
        a = self.anchor
        if not (
            self.error_min <= self.error_max
            and a.root == self.put.root == self.call.root == self.far.root
            and a.expiry == self.put.expiry == self.call.expiry < self.far.expiry
            and a.strike == self.far.strike
            and a.right == self.far.right
            and self.put.right == "P"
            and self.call.right == "C"
            and self.put.strike < a.strike < self.call.strike
        ):
            raise ValueError("incompatible volatility references")

    def contracts(self, selected: OptionContract):
        a = self.anchor
        if (selected.root, selected.expiry, selected.right) != (
            a.root,
            a.expiry,
            a.right,
        ):
            raise ValueError(
                "reference and selected contract must share root, maturity and side"
            )
        return {
            "selected": selected,
            "anchor": a,
            "put": self.put,
            "call": self.call,
            "far": self.far,
        }


@dataclass(frozen=True)
class IVMark:
    """Normalized, entitlement-checked quote IV. The sample time is not its quote time."""

    contract: OptionContract
    multiplier: int
    sample_ns: int
    quote_ns: int | None
    spot_ns: int | None
    spot: Decimal | None
    iv: Decimal | None
    iv_error: Decimal | None
    source: str
    model_sha256: str
    first_available_ts_ns: int
    recorded_ts_ns: int
    model_available_ns: int
    model_recorded_ns: int

    def __post_init__(self):
        unix_nanos(self.model_available_ns)
        unix_nanos(self.model_recorded_ns)
        check_digest(self.model_sha256)
        check_int(self.multiplier, low=1, high=10**6)
        if self.source not in (
            "own_quote",
            "out_of_the_money",
            "interpolated",
            "extrapolated",
            "unknown",
        ):
            raise ValueError("unknown IV origin")
        for value in (self.spot, self.iv, self.iv_error):
            if value is not None:
                _decimal(value)
        sample = unix_nanos(self.sample_ns)
        if any(
            t is not None and unix_nanos(t) > sample
            for t in (self.quote_ns, self.spot_ns)
        ):
            raise ValueError("future quote or underlying in IV")
        if (
            min(unix_nanos(self.first_available_ts_ns), unix_nanos(self.recorded_ts_ns))
            < sample
        ):
            raise ValueError("IV visible before calculation inputs")

    def ready(self, clock: str) -> int:
        return max(
            visible_ts_ns(self.first_available_ts_ns, self.recorded_ts_ns, clock),
            visible_ts_ns(self.model_available_ns, self.model_recorded_ns, clock),
        )


def surface_digest(marks: Iterable[IVMark]) -> str:
    """Digest for the normalized private dataset, stable across input permutations."""
    leaves = sorted(digest(encode(_wire(asdict(m)))) for m in marks)
    return digest(encode(["option.iv-marks.v1", leaves]))


class Surface:
    def __init__(
        self, ref: ObjectRef, marks: tuple[IVMark, ...], *, blind_start_ns: int
    ):
        groups: dict[OptionContract, list[IVMark]] = {}
        for m in marks:
            if m.sample_ns >= blind_start_ns:
                raise HoldoutContaminationError("IV observation outside development")
            groups.setdefault(m.contract, []).append(m)
        if ref.kind != "dataset_options" or surface_digest(marks) != ref.hex_digest:
            raise ValueError("wrong IV dataset or digest")
        self.points = MappingProxyType(
            {
                c: tuple(sorted(rows, key=lambda m: m.sample_ns))
                for c, rows in groups.items()
            }
        )

    def observe(
        self,
        plan: SurfacePlan | None,
        selected: OptionContract,
        *,
        clock: str,
        now: int,
        opens: int,
        multiplier: int,
    ) -> tuple[dict[str, Decimal], str | None]:
        if plan is None:
            return {}, "iv_not_planned"
        points: dict[str, Decimal] = {}
        basis = None
        for role, contract in plan.contracts(selected).items():
            rows = self.points.get(contract, ())
            hi = bisect_right(rows, now, key=lambda row: row.sample_ns)
            # Examine the most recent visible sample, then its latest revision.
            # Do not backfill a bad point, nor revive a superseded observation.
            latest = None
            winners: set[IVMark] = set()
            for i in range(hi - 1, -1, -1):
                m = rows[i]
                if m.sample_ns < opens or (
                    latest is not None and m.sample_ns < latest[0]
                ):
                    break
                ready = m.ready(clock)
                if ready > now:
                    continue
                rank = m.sample_ns, ready
                if latest is None or rank > latest:
                    latest = rank
                    winners.clear()
                if rank == latest:
                    winners.add(m)
            if not winners:
                return {}, f"{role}.unavailable"
            if len(winners) != 1:
                return {}, f"{role}.conflict"
            m = winners.pop()
            if m.model_sha256 != plan.model_sha256 or m.multiplier != multiplier:
                return {}, f"{role}.basis"
            if m.source != "own_quote":
                return {}, f"{role}.indirect"
            if m.quote_ns is None or m.spot_ns is None:
                return {}, f"{role}.unknown_age"
            if (
                min(m.quote_ns, m.spot_ns) < opens
                or now - m.quote_ns > plan.max_age_ns
                or now - m.spot_ns > plan.max_spot_age_ns
            ):
                return {}, f"{role}.stale"
            if (
                m.iv is None
                or m.iv <= 0
                or m.spot is None
                or m.spot <= 0
                or m.iv_error is None
                or not plan.error_min <= m.iv_error <= plan.error_max
            ):
                return {}, f"{role}.invalid"
            current = m.sample_ns, m.spot_ns, m.spot
            if basis is not None and current != basis:
                return {}, f"{role}.unaligned"
            basis = current
            points[role] = m.iv
        return points, None
