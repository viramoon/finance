"""Point-in-time inputs for the XNYS portfolio research API."""

from bisect import bisect_left, bisect_right
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal, localcontext
from fractions import Fraction
from types import MappingProxyType

from ..core.portfolio_contracts import (
    DataGap,
    FactorValue,
    SignalContext,
    TargetFunction,
    TargetWeights,
    UniverseSnapshot,
)
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT

# Keep direct imports of the asset adapter independent of Nautilus initialization.
with localcontext(RESEARCH_CONTEXT):
    from nautilus_trader.model.currencies import USD
    from nautilus_trader.model.data import Bar
    from nautilus_trader.model.instruments import Equity
    from nautilus_trader.model.objects import FIXED_PRECISION, Price, Quantity

    from .collector_store import NS_PER_DAY, unix_nanos
    from .session_calendar import valid_catalog_reference
    from .replay_session import (
        DailyQuote,
        FrozenSeries,
        MembershipBinding,
        ReplaySession,
    )
    from .research_catalog import (
        CENT,
        EPOCH,
        ID,
        LATEST,
        ResearchError,
        bar_type,
        cash_equity,
        nyse,
    )


_RAW_SHARE = 10**FIXED_PRECISION
_RAW_CENT = _RAW_SHARE // 100


@dataclass(frozen=True)
class PortfolioAsset:
    """A cash equity and its reviewed, original daily OHLCV bars."""

    instrument: Equity
    bars: Sequence[Bar]
    raw_split_free_reviewed: bool
    _session: ReplaySession | None = field(
        default=None, repr=False, compare=False, kw_only=True
    )

    def __post_init__(self):
        # Admission and the binding check must inspect the same native sequence.
        object.__setattr__(self, "bars", tuple(self.bars))

    @classmethod
    def from_session(
        cls,
        session: ReplaySession,
        instrument_id: str,
        *,
        raw_split_free_reviewed: bool,
        fixture_zero_volume: bool = False,
        include_warmup: bool = False,
    ) -> "PortfolioAsset":
        """Read only the asset role. The session verifies identity, basis and clocks."""
        if raw_split_free_reviewed is not True:
            raise ResearchError(
                "invalid_source", "Require raw price review before trading"
            )
        series = session.daily("asset", instrument_id)
        if fixture_zero_volume and series.data_kind != "fixture":
            raise ResearchError(
                "invalid_source", "Zero volume fixtures require synthetic inputs"
            )
        with localcontext(EXACT_RESEARCH_CONTEXT):
            kind = bar_type(instrument_id)
            bars = tuple(
                _native_quote(kind, row, row.close_ns)
                for row in series.rows
                if isinstance(row, DailyQuote)
                and (include_warmup or row.session >= session.start)
            )
            return cls(
                cash_equity(instrument_id),
                bars,
                raw_split_free_reviewed=True,
                _session=session,
            )


def native_session(
    inputs,
    assets,
    start,
    end,
    rate: FrozenSeries | None,
    *,
    history_start=None,
    bars_ref=None,
    universe=(),
    universe_ref=None,
):
    """Preserve reviewed bindings across native conversion. Pin plain injections once."""
    if any(
        ref is not None and not valid_catalog_reference(ref)
        for ref in (bars_ref, universe_ref)
    ):
        raise ResearchError("invalid_source", "Expected immutable catalog references")
    checked_calendars = set()
    clock = {}
    series = []
    expected = None
    for asset in assets:
        key = str(asset.instrument.id)
        prior = asset._session
        if prior is not None:
            if id(prior) not in checked_calendars:
                prior.check_calendar()
                checked_calendars.add(id(prior))
            options = dict(
                visibility=prior.visibility,
                frozen_ns=prior.frozen_ns,
                history_start=prior.history_start,
            )
            if (
                (prior.start, prior.end) != (start, end)
                or (history_start is not None and prior.history_start != history_start)
                or (clock and options != clock)
            ):
                raise ResearchError(
                    "binding_mismatch",
                    "Portfolio assets require the same replay clock and interval",
                )
            clock = options
            bound = prior.binding("asset", key)
            if history_start is not None and bound.data_kind == "strategy_snapshot":
                # The bundle was approved as a single snapshot, including warmup.
                if bars_ref is not None and bound.source != bars_ref:
                    raise ResearchError(
                        "binding_mismatch", "Strategy plan requires another snapshot"
                    )
                if expected is None:
                    expected = prior.manifest
            series.append(bound)
            continue
        quotes = tuple(
            DailyQuote(
                day,
                bar.ts_event,
                bar.ts_init,
                None,
                bar.open.as_decimal(),
                bar.high.as_decimal(),
                bar.low.as_decimal(),
                bar.close.as_decimal(),
                bar.volume.as_decimal(),
            )
            for day, by_asset in inputs.bars.items()
            if (bar := by_asset.get(key)) is not None
        )
        series.append(
            FrozenSeries("asset", key, "stock", "native_memory", 1, quotes, sparse=True)
        )
    if rate is not None:
        series.append(rate)
    if not clock:
        clock["history_start"] = history_start
    if history_start is not None:
        # Direct configured runs also depend on membership throughout warmup.
        if universe_ref is None:
            universe_ref = (
                expected.get("universe_ref")
                if expected is not None
                else "native_memory"
            )
        clock["membership"] = MembershipBinding.from_snapshots(universe_ref, universe)
    session = ReplaySession(series, start, end, expected=expected, **clock)
    session.require(inputs.assets, None, rate is not None, start, end)
    if rate is not None and any(
        row.available_ns > session.frozen_ns for row in rate.rows
    ):
        raise ResearchError(
            "binding_mismatch", "Rate injection exceeds the frozen clock"
        )
    for asset in assets:
        key = str(asset.instrument.id)
        if asset._session is not None:
            approved = PortfolioAsset.from_session(
                session,
                key,
                raw_split_free_reviewed=True,
                include_warmup=history_start is not None,
            )
            if asset.bars != approved.bars:
                raise ResearchError(
                    "binding_mismatch", "Native bars differ from their reviewed binding"
                )
        elif any(
            bar.ts_init > session.frozen_ns
            for daily in inputs.bars.values()
            if (bar := daily.get(key)) is not None
        ):
            raise ResearchError(
                "binding_mismatch", "Native injection exceeds the frozen clock"
            )
    return session


def _native_quote(kind, row, when):
    prices = (row.open, row.high, row.low, row.close)
    volume = row.volume
    if any(
        not isinstance(value, Decimal) or not value.is_finite()
        for value in (*prices, volume)
    ):
        raise ResearchError(
            "invalid_bar",
            f"{kind} {row.session}: expected a complete finite OHLCV quote",
        )
    try:
        cents = tuple(value.quantize(CENT) for value in prices)
        shares = volume.quantize(Decimal(1))
        if any(value <= 0 for value in cents) or shares < 0:
            raise ValueError("invalid quote")
        native_prices = tuple(Price.from_decimal(value) for value in cents)
        native_volume = Quantity.from_decimal(shares)
        if (
            tuple(value.as_decimal() for value in native_prices) != cents
            or native_volume.as_decimal() != shares
        ):
            raise ValueError("native quote conversion changed the input")
        return Bar(kind, *native_prices, native_volume, when, when)
    except (ArithmeticError, ValueError, OverflowError) as exc:
        raise ResearchError(
            "invalid_bar",
            f"{kind} {row.session}: expected representable USD cents and whole shares",
        ) from exc


@dataclass
class _CashEquityInputs:
    assets: dict[str, Equity]
    bars: dict[date, dict[str, Bar]]
    opens: dict[date, int]
    closes: dict[date, int]
    members: dict[date, frozenset[str]]
    _entered: dict[date, dict[str, date]]
    _price_dates: dict[str, list[date]]
    fixture_zero_volume: bool

    def _prior_date(self, day, instrument_id, dates):
        entered = self._entered[day].get(instrument_id)
        previous = bisect_left(dates, day) - 1
        if entered is not None and previous >= 0 and entered <= dates[previous]:
            return dates[previous]
        return None

    def signal_bar(self, day, instrument_id, *, fill_missing=False):
        """Return an eligible current bar or an explicitly carried earlier bar."""
        if instrument_id not in self.members[day]:
            return None, None
        bar = self.bars[day].get(instrument_id)
        if bar is not None and (bar.volume.raw > 0 or self.fixture_zero_volume):
            return bar, day
        if fill_missing:
            previous = self._prior_date(
                day, instrument_id, self._price_dates[instrument_id]
            )
            if previous is not None:
                return self.bars[previous][instrument_id], previous
        return None, None


@dataclass
class _PortfolioInputs(_CashEquityInputs):
    _target_dates: list[date]
    _weights: dict[date, dict[str, Decimal]]
    _factors: dict[str, dict[date, Decimal]]
    _factor_dates: dict[str, list[date]]
    _top_n: int | None
    _target_fn: TargetFunction | None
    _signed_weights: bool

    def resolve_targets(self, day, *, fill_missing=False, equity=None):
        """Select weights from eligible members and return the observed input gaps."""
        gaps = []
        eligible = []
        callback_closes = {}
        for instrument_id in sorted(self.members[day]):
            raw = self.bars[day].get(instrument_id)
            if raw is not None and raw.volume.raw == 0 and not self.fixture_zero_volume:
                gaps.append(DataGap(day, instrument_id, "zero_volume"))
                continue
            bar, price_date = self.signal_bar(
                day, instrument_id, fill_missing=fill_missing
            )
            if price_date != day:
                gaps.append(DataGap(day, instrument_id, "missing_price", price_date))

            factor_date = day
            if self._top_n is not None and day not in self._factors[instrument_id]:
                factor_date = None
                if fill_missing:
                    factor_date = self._prior_date(
                        day, instrument_id, self._factor_dates[instrument_id]
                    )
                gaps.append(DataGap(day, instrument_id, "missing_factor", factor_date))
            if bar is not None and factor_date is not None:
                eligible.append((instrument_id, factor_date))
                if self._target_fn is not None:
                    callback_closes[instrument_id] = bar.close.as_decimal()

        if self._target_fn is not None:
            context = SignalContext(
                day,
                self.closes[day],
                self.members[day],
                MappingProxyType(callback_closes),
                equity,
            )
            with localcontext(RESEARCH_CONTEXT):
                targets = self._target_fn(context)
            weights = _validated_weights(
                targets, self.assets, signed=self._signed_weights
            )
            return {key: weights[key] for key, _ in eligible if key in weights}, gaps

        if self._top_n is not None:
            ranked = sorted(
                eligible, key=lambda item: self._factors[item[0]][item[1]], reverse=True
            )
            selected = ranked[: self._top_n]
            if not selected:
                return {}, gaps
            weight = Fraction(1, len(selected))
            return {key: weight for key, _ in selected}, gaps

        index = bisect_right(self._target_dates, day) - 1
        if index < 0:
            return {}, gaps
        target_day = self._target_dates[index]
        weights = self._weights[target_day]
        return (
            {
                key: weights[key]
                for key, _ in eligible
                if key in weights and self._entered[day][key] <= target_day
            },
            gaps,
        )


def _valid_date(day):
    if type(day) is not date or not EPOCH <= day <= LATEST:
        raise ResearchError(
            "invalid_date", "Use a date from 1970-01-01 through 2100-12-31"
        )
    return day


def _session_time(schedule, day, field):
    _valid_date(day)
    try:
        return unix_nanos(schedule.at[day.isoformat(), field].value)
    except KeyError:
        raise ResearchError(
            "invalid_session", f"{day} is not an XNYS session"
        ) from None


def _require_known(available_ts, deadline, description):
    try:
        unix_nanos(available_ts)
    except ValueError as exc:
        raise ResearchError("invalid_timestamp", f"{description}: {exc}") from None
    if available_ts > deadline:
        raise ResearchError(
            "lookahead",
            f"{description} is only available after its required session time",
        )


def _prepare_assets(assets, schedule, closes, *, min_assets):
    instruments = {}
    bars = {day: {} for day in closes}
    for asset in assets:
        if not isinstance(asset, PortfolioAsset):
            raise ResearchError(
                "invalid_instrument", "Supply each equity as a PortfolioAsset"
            )
        instrument = asset.instrument
        if (
            not isinstance(instrument, Equity)
            or not ID.fullmatch(str(instrument.id))
            or (
                instrument.quote_currency != USD
                or instrument.price_precision != 2
                or instrument.price_increment.raw != _RAW_CENT
                or instrument.size_precision != 0
                or instrument.lot_size.raw != _RAW_SHARE
            )
        ):
            raise ResearchError(
                "invalid_instrument",
                "Expected cent-priced XNYS equities in USD with one-share lots",
            )
        if asset.raw_split_free_reviewed is not True:
            raise ResearchError(
                "invalid_source",
                "Review supplied prices as raw, unadjusted and split-free",
            )
        key = str(instrument.id)
        if key in instruments:
            raise ResearchError("invalid_instrument", f"Duplicate instrument {key}")
        instruments[key] = instrument
        expected_type = bar_type(key)
        observed = set()
        for bar in asset.bars:
            if (
                not isinstance(bar, Bar)
                or bar.bar_type != expected_type
                or bar.is_revision
            ):
                raise ResearchError(
                    "invalid_bar",
                    f"Expected an original external daily LAST bar for {key}",
                )
            try:
                when = unix_nanos(bar.ts_event)
            except ValueError as exc:
                raise ResearchError("invalid_bar", f"{key}: {exc}") from None
            day = EPOCH + timedelta(days=when // NS_PER_DAY)
            if when != _session_time(schedule, day, "close") or day in observed:
                raise ResearchError(
                    "invalid_bar",
                    f"Expected one bar at the official close for {key} on {day}",
                )
            if bar.ts_init != when:
                raise ResearchError(
                    "invalid_bar",
                    f"Bar availability must equal the official close for {key} on {day}",
                )
            prices = (bar.open, bar.high, bar.low, bar.close)
            opening, high, low, close = (value.raw for value in prices)
            if (
                any(
                    value.precision != instrument.price_precision
                    or value.raw % _RAW_CENT
                    for value in prices
                )
                or not 0 < low <= min(opening, close) <= max(opening, close) <= high
                or bar.volume.precision != instrument.size_precision
                or bar.volume.raw % _RAW_SHARE
            ):
                raise ResearchError(
                    "invalid_bar",
                    f"Invalid cent USD OHLC or whole-share volume for {key} on {day}",
                )
            observed.add(day)
            if day in bars:
                bars[day][key] = bar
    if len(instruments) < min_assets:
        if min_assets == 1:
            raise ResearchError("invalid_instrument", "Supply at least one XNYS equity")
        raise ResearchError(
            "invalid_instrument", "Supply at least two distinct XNYS equities"
        )
    if not any(bars.values()):
        raise ResearchError("no_data", "No portfolio bars in the requested range")
    return instruments, bars


def _prepare_universe(universe, instruments, schedule, opens):
    snapshots = {}
    for row in universe:
        if (
            not isinstance(row, UniverseSnapshot)
            or not isinstance(row.members, Collection)
            or (
                isinstance(row.members, (str, bytes))
                or any(not isinstance(key, str) for key in row.members)
            )
        ):
            raise ResearchError(
                "invalid_universe",
                "Supply UniverseSnapshot rows with a collection of instrument IDs",
            )
        deadline = _session_time(schedule, row.date, "open")
        _require_known(row.available_ts, deadline, f"Universe snapshot for {row.date}")
        members = frozenset(row.members)
        if (
            row.date in snapshots
            or len(members) != len(row.members)
            or not members <= instruments.keys()
        ):
            raise ResearchError(
                "invalid_universe",
                "Use one snapshot per date with unique, supplied instrument IDs",
            )
        snapshots[row.date] = members
    if not snapshots or min(snapshots) > min(opens):
        raise ResearchError(
            "invalid_universe",
            "A point-in-time snapshot is required by the first session open",
        )

    changes = iter(sorted(snapshots.items()))
    next_change = next(changes)
    members_by_date = {}
    entered_by_date = {}
    current = frozenset()
    entered = {}
    for day in opens:
        while next_change is not None and next_change[0] <= day:
            effective, current = next_change
            entered = {key: entered.get(key, effective) for key in current}
            next_change = next(changes, None)
        members_by_date[day] = current
        entered_by_date[day] = entered
    return members_by_date, entered_by_date


def _validated_weights(weights, instruments, *, signed):
    if not isinstance(weights, Mapping) or not weights.keys() <= instruments.keys():
        raise ResearchError(
            "invalid_weights", "Supply a target mapping with supplied instrument IDs"
        )
    values = weights.values()
    if any(not isinstance(value, Decimal) or not value.is_finite() for value in values):
        raise ResearchError(
            "invalid_weights", "Each target weight must be a finite Decimal"
        )
    if signed:
        return dict(weights)
    if any(not 0 <= value <= 1 for value in values):
        raise ResearchError(
            "invalid_weights",
            "Each target weight must be a finite Decimal between zero and one",
        )
    if sum(map(Fraction, values)) > 1:
        raise ResearchError("invalid_weights", "Total target weight cannot exceed one")
    return dict(weights)


def _prepare_weights(rows, instruments, schedule, *, signed):
    weights = {}
    for row in rows:
        if not isinstance(row, TargetWeights) or not isinstance(row.weights, Mapping):
            raise ResearchError(
                "invalid_weights",
                "Supply TargetWeights rows with an instrument-to-weight mapping",
            )
        deadline = _session_time(schedule, row.date, "close")
        _require_known(row.available_ts, deadline, f"Target weights for {row.date}")
        if row.date in weights or not row.weights.keys() <= instruments.keys():
            raise ResearchError(
                "invalid_weights",
                "Use at most one target per date and supplied instrument IDs",
            )
        weights[row.date] = _validated_weights(row.weights, instruments, signed=signed)
    if not weights:
        raise ResearchError(
            "invalid_weights", "Provide at least one dated target weight row"
        )
    return weights


def _prepare_factors(rows, instruments, schedule):
    factors = {key: {} for key in instruments}
    for row in rows:
        if not isinstance(row, FactorValue) or not isinstance(row.instrument_id, str):
            raise ResearchError(
                "invalid_factor", "Supply FactorValue rows with an instrument ID"
            )
        deadline = _session_time(schedule, row.date, "close")
        _require_known(
            row.available_ts, deadline, f"Factor for {row.instrument_id} on {row.date}"
        )
        values = factors.get(row.instrument_id)
        if (
            values is None
            or row.date in values
            or not isinstance(row.value, Decimal)
            or not row.value.is_finite()
        ):
            raise ResearchError(
                "invalid_factor",
                "Use one finite Decimal factor per supplied instrument and date",
            )
        values[row.date] = row.value
    return factors


def prepare_cash_equity_inputs(
    assets, *, start, end, universe, min_assets, fixture_zero_volume=False
):
    _valid_date(start)
    _valid_date(end)
    if start > end:
        raise ResearchError("invalid_date", "Portfolio start must be on or before end")
    schedule = nyse().schedule
    days = schedule.loc[start.isoformat() : end.isoformat()]
    opens = {
        label.date(): unix_nanos(value.value) for label, value in days["open"].items()
    }
    closes = {
        label.date(): unix_nanos(value.value) for label, value in days["close"].items()
    }
    if len(opens) < 2:
        raise ResearchError("no_data", "Require at least two XNYS sessions")
    instruments, bars = _prepare_assets(assets, schedule, closes, min_assets=min_assets)
    members, entered = _prepare_universe(universe, instruments, schedule, opens)
    price_dates = {key: [] for key in instruments}
    for day, by_instrument in bars.items():
        for key, bar in by_instrument.items():
            if bar.volume.raw > 0 or fixture_zero_volume:
                price_dates[key].append(day)
    return _CashEquityInputs(
        instruments,
        bars,
        opens,
        closes,
        members,
        entered,
        price_dates,
        fixture_zero_volume,
    )


def prepare_portfolio(
    assets,
    *,
    start,
    end,
    universe,
    target_weights=None,
    factors=None,
    top_n=None,
    target_fn=None,
    min_assets=2,
    fixture_zero_volume=False,
    signed_weights=False,
):
    """Validate chronological input contracts before running Nautilus."""
    _valid_date(start)
    _valid_date(end)
    if start > end:
        raise ResearchError("invalid_date", "Portfolio start must be on or before end")
    if sum(source is not None for source in (target_weights, factors, target_fn)) != 1:
        raise ResearchError(
            "invalid_parameters",
            "Choose dated target weights, a target function or cross-sectional factors",
        )
    if factors is not None and (type(top_n) is not int or top_n < 1):
        raise ResearchError(
            "invalid_parameters", "Factor ranking requires a positive integer top_n"
        )
    if factors is None and top_n is not None:
        raise ResearchError("invalid_parameters", "top_n applies to factor ranking")
    inputs = prepare_cash_equity_inputs(
        assets,
        start=start,
        end=end,
        universe=universe,
        min_assets=min_assets,
        fixture_zero_volume=fixture_zero_volume,
    )
    schedule = nyse().schedule
    weights = (
        _prepare_weights(target_weights, inputs.assets, schedule, signed=signed_weights)
        if target_weights is not None
        else {}
    )
    scores = (
        _prepare_factors(factors, inputs.assets, schedule)
        if factors is not None
        else {}
    )
    return _PortfolioInputs(
        inputs.assets,
        inputs.bars,
        inputs.opens,
        inputs.closes,
        inputs.members,
        inputs._entered,
        inputs._price_dates,
        inputs.fixture_zero_volume,
        sorted(weights),
        weights,
        scores,
        {key: sorted(values) for key, values in scores.items()},
        top_n,
        target_fn,
        signed_weights,
    )
