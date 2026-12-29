"""Portfolio research over a local, immutable replay session."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from itertools import pairwise
from typing import Any, Literal, cast

from .portfolio_backtest import (
    FillTiming,
    PortfolioConfig,
    RebalanceAudit,
    _run_portfolio_backtest,
    rate_binding,
)
from .fill_audit import AuditedFill
from ..domain.backtest_account import MarginCarryAudit
from ..domain.backtest_liquidity import VolumeAudit
from ..data_layer.replay_session import DailyQuote, RatePoint, ReplaySession
from ..core.portfolio_contracts import (
    DataGap,
    TargetFunction,
    TargetWeights,
    UniverseSnapshot,
)
from ..data_layer.portfolio_inputs import PortfolioAsset
from ..data_layer.research_catalog import ResearchError, iso_date, sessions
from ..core.research_decimal import RESEARCH_CONTEXT
from ..domain.research_metrics import RiskFreeRate, RiskFreeSeries, daily_risk_free
from ..domain.research_windows import coverage_windows


_DEFAULT_CONFIG = PortfolioConfig()


@dataclass(frozen=True)
class BacktestMetadata:
    instruments: tuple[str, ...]
    start: date
    end: date
    fill_timing: FillTiming
    initial_cash: Decimal
    costs: Decimal
    risk_free: dict[str, str]
    benchmark: str | None
    fixture_zero_volume: bool
    account: dict
    liquidity_model: str
    impact_model: str
    input_manifest: dict


@dataclass(frozen=True)
class BacktestResult:
    metadata: BacktestMetadata
    nav: dict[date, Decimal | None]
    weights: dict[date, dict[str, Decimal] | None]
    targets: tuple[RebalanceAudit, ...]
    positions: dict[str, Decimal]
    cash: Decimal
    fill_audit: tuple[AuditedFill, ...]
    gaps: tuple[DataGap, ...]
    total_orders: int
    windows: list[dict]
    benchmark_nav: dict[date, Decimal | None] | None
    benchmark_windows: list[dict] | None
    volume_audit: tuple[VolumeAudit, ...]
    margin_carry: tuple[MarginCarryAudit, ...]

    def analyze_factors(
        self, factors, *, as_of: date | str | None = None, regression: bool = False
    ):
        """Analyze simple close-to-close returns, leaving unvalued intervals missing."""
        import pandas as pd

        from ..domain.factor_analysis import analyze_factors

        with localcontext(RESEARCH_CONTEXT):
            returns = {
                day: value / prior - 1 if value is not None and prior else None
                for (_, prior), (day, value) in pairwise(self.nav.items())
            }
        series = pd.Series(returns, dtype=object)
        return analyze_factors(
            series,
            factors,
            as_of=self.metadata.end if as_of is None else as_of,
            regression=regression,
        )


def run_backtest(
    strategy: TargetFunction | Sequence[TargetWeights],
    instruments: Sequence[str],
    start: date | str,
    end: date | str,
    *,
    benchmark: str | None = None,
    costs: Decimal | int | None = None,
    rf: Literal["bound"] | RiskFreeSeries | None = "bound",
    fill_timing: FillTiming = _DEFAULT_CONFIG.fill_timing,
    session: ReplaySession,
    universe: Sequence[UniverseSnapshot],
    raw_split_free_reviewed: bool = False,
    fixture_zero_volume: bool = False,
    account_type: Any = "cash",
    margin: Any = None,
    enforce_volume: Any = False,
) -> BacktestResult:
    """Run reviewed snapshots with point-in-time targets and execution.

    Enable fixture_zero_volume only for synthetic equity data in a research fixture.
    """
    with localcontext(RESEARCH_CONTEXT):
        if costs is not None and not (
            (type(costs) is int and costs == 0)
            or (isinstance(costs, Decimal) and costs.is_zero())
        ):
            raise ResearchError(
                "unsupported_costs", "Research backtests support only zero costs"
            )
        if type(cast(object, fixture_zero_volume)) is not bool:
            raise ResearchError(
                "invalid_parameters", "fixture_zero_volume must be a boolean"
            )
        config = PortfolioConfig(
            fill_timing=fill_timing,
            account_type=account_type,
            margin=margin,
            enforce_volume=enforce_volume,
        )
        start = iso_date(start.isoformat() if type(start) is date else start)
        end = iso_date(end.isoformat() if type(end) is date else end)
        if start > end:
            raise ResearchError(
                "invalid_date", "Portfolio start must be on or before end"
            )
        if (
            not isinstance(instruments, Sequence)
            or isinstance(instruments, (str, bytes))
            or (
                not instruments
                or any(not isinstance(instrument, str) for instrument in instruments)
                or len(set(instruments)) != len(instruments)
            )
        ):
            raise ResearchError(
                "invalid_instrument",
                "Supply a sequence of distinct bound instrument IDs",
            )
        instruments = tuple(instruments)
        if raw_split_free_reviewed is not True:
            raise ResearchError(
                "invalid_source",
                "Review supplied prices as raw, unadjusted and split-free",
            )
        if benchmark is not None and not isinstance(cast(object, benchmark), str):
            raise ResearchError(
                "invalid_instrument", "Supply a bound instrument ID for the benchmark"
            )
        target_fn = strategy if callable(strategy) else None
        if target_fn is None and (
            not isinstance(strategy, Sequence) or isinstance(strategy, (str, bytes))
        ):
            raise ResearchError(
                "invalid_weights",
                "Supply a target function or a sequence of TargetWeights",
            )

        if not isinstance(cast(object, session), ReplaySession):
            raise ResearchError("unbound_input", "Supply a frozen replay session")
        if isinstance(rf, RiskFreeSeries):
            session = session.with_rates(rate_binding(rf))
        elif rf is not None and cast(object, rf) != "bound":
            raise ResearchError(
                "invalid_risk_free", "Use a bound series, RiskFreeSeries or None"
            )
        session.require(instruments, benchmark, rf is not None, start, end)
        universe = session.checked_universe(universe)
        risk_free = _risk_free(session) if rf is not None else None
        assets = tuple(
            PortfolioAsset.from_session(
                session,
                key,
                raw_split_free_reviewed=raw_split_free_reviewed,
                fixture_zero_volume=fixture_zero_volume,
            )
            for key in instruments
        )
        benchmark_nav, benchmark_windows = (
            _benchmark(session, benchmark, sessions(start, end), risk_free)
            if benchmark is not None
            else (None, None)
        )
        portfolio, weights, fills, cash = _run_portfolio_backtest(
            assets=assets,
            universe=universe,
            start=start,
            end=end,
            config=config,
            targets=strategy if target_fn is None else None,
            target_fn=target_fn,
            rf=risk_free,
            research_details=True,
            session=session,
            fixture_zero_volume=fixture_zero_volume,
        )
        return BacktestResult(
            metadata=BacktestMetadata(
                instruments,
                start,
                end,
                config.fill_timing,
                config.initial_cash,
                Decimal(0),
                portfolio.risk_free,
                benchmark,
                fixture_zero_volume,
                portfolio.account,
                portfolio.liquidity_model,
                portfolio.impact_model,
                portfolio.input_manifest,
            ),
            nav=portfolio.equity,
            weights=weights,
            targets=portfolio.rebalances,
            positions=portfolio.positions,
            cash=cash,
            fill_audit=fills,
            gaps=portfolio.gaps,
            total_orders=portfolio.total_orders,
            windows=portfolio.windows,
            benchmark_nav=benchmark_nav,
            benchmark_windows=benchmark_windows,
            volume_audit=portfolio.volume_audit,
            margin_carry=portfolio.margin_carry,
        )


def _risk_free(session: ReplaySession):
    series = session.rates()
    rates = tuple(
        RiskFreeRate(row.observation_date, row.available_ns, row.rate)
        for row in series.rows
        if isinstance(row, RatePoint)
    )
    if not rates:
        raise ResearchError(
            "missing_risk_free", "No rate observations in the requested range"
        )
    return RiskFreeSeries(
        series.source, cast(Literal["daily", "annual"], series.price_basis), rates
    )


def _benchmark(
    session: ReplaySession,
    instrument_id: str,
    closes: dict[date, int],
    rf: RiskFreeSeries | None,
):
    series = session.daily("benchmark", instrument_id)
    observed = {
        row.session: row.close
        for row in series.rows
        if isinstance(row, DailyQuote)
        and row.session in closes
        and row.close is not None
        and (
            series.asset_type == "index" or (row.volume is not None and row.volume > 0)
        )
    }
    nav = {day: observed.get(day) for day in closes}
    aligned_rf = daily_risk_free(closes, rf) if rf is not None else None
    windows = coverage_windows(
        observed,
        next(reversed(closes)),
        rf=aligned_rf,
        rf_source=rf.source if rf is not None else None,
        turnover=dict.fromkeys(closes, Decimal(0)),
        longest_through_end=True,
    )
    return nav, windows
