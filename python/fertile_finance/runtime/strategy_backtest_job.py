"""Execute the compiled strategy and its pinned replay in the worker child."""

from dataclasses import asdict, is_dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from importlib.metadata import version
from pathlib import Path
import sqlite3
from time import time_ns
from uuid import uuid4

from ..data_layer.research_catalog import EPOCH, LATEST, ResearchError, sessions
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..domain.strategy_indicators import BUILTIN_EVALUATOR_ID
from ..domain.backtest_liquidity import VolumeAudit
from ..domain.strategy_plan import SHA256, checked_bundle_plan
from ..domain.strategy_replay import MAX_REPLAY_BYTES, load_strategy_replay
from .backtest_queue import pinned_snapshot_row
from .backtest_review import configured_activity, review_payload


def _checked_plan(request):
    try:
        return checked_bundle_plan(request["plan"])
    except ResearchError:
        raise
    except (ValueError, TypeError, KeyError):
        raise ResearchError(
            "strategy_plan_invalid", "Could not verify the stored compiled plan"
        ) from None


def _request_interval(request):
    def midnight(value):
        stamp = datetime.fromisoformat(value)
        if stamp.utcoffset() != timedelta(0) or stamp.time() != datetime.min.time():
            raise ValueError("Expected midnight UTC")
        return stamp.date()

    try:
        start, end = midnight(request["start"]), midnight(request["end"])
        if EPOCH <= start < end <= LATEST + timedelta(days=1):
            return start, end
    except (ValueError, TypeError, KeyError):
        pass
    raise ResearchError(
        "invalid_date",
        "Use an increasing UTC midnight interval within 1970–2100 sessions",
    )


def _pinned_bytes(digest, snapshot, queue):
    if not isinstance(digest, str) or not SHA256.fullmatch(digest):
        raise ResearchError("strategy_snapshot_invalid", "Invalid stored replay digest")
    try:
        if queue is not None:
            marker = Path(queue).parent / "revoked" / digest
            if marker.parent.is_symlink():
                raise ResearchError("license_denied", "Invalid revocation directory")
            try:
                marker.lstat()
            except FileNotFoundError:
                pass
            else:
                raise ResearchError("license_denied", "Local replay permission revoked")
        if isinstance(snapshot, bytes):
            return snapshot
        if snapshot is not None:
            with Path(snapshot).open("rb") as handle:
                return handle.read(MAX_REPLAY_BYTES + 1)
        if queue is not None:
            row = pinned_snapshot_row(queue, digest, MAX_REPLAY_BYTES)
            if row is not None:
                if not isinstance(row[0], bytes):
                    raise ResearchError(
                        "strategy_snapshot_invalid", "Invalid stored replay bytes"
                    )
                return row[0]
    except (OSError, sqlite3.Error):
        pass
    raise ResearchError(
        "strategy_snapshot_missing", "Could not read the pinned local replay"
    )


def _wire(value):
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Backtest report requires finite Decimal values")
        return format(value, "f")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, VolumeAudit):
        return {
            "session": value.session.isoformat(),
            "instrument": value.instrument,
            "reason": value.reason,
            "requested_quantity": str(value.requested_quantity),
            "filled_quantity": str(value.filled_quantity),
            "unfilled_quantity": str(value.unfilled_quantity),
            "volume_limit": str(value.volume_limit),
        }
    if is_dataclass(value):
        return _wire(asdict(value))
    if isinstance(value, dict):
        return {_wire(key): _wire(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_wire(item) for item in value]
    if value is None or type(value) in (bool, int, str):
        return value
    raise TypeError("Unsupported or inexact backtest report value")


def _nautilus_source_commit():
    toolchain = Path(__file__).resolve().parents[3] / "toolchain.env"
    return next(
        line.removeprefix("NAUTILUS_COMMIT=")
        for line in toolchain.read_text().splitlines()
        if line.startswith("NAUTILUS_COMMIT=")
    )


def _manifest(plan, replay, request, result):
    bundle = plan["bundle"]
    spec = bundle["spec"]
    execution = spec["execution"]
    components = {row["component"] for row in (*plan["factors"], *plan["modules"])}
    components.add(plan["execution"])
    return {
        "schema": "fertile.finance/run-manifest/v1",
        "plan_version": plan["plan_version"],
        "content_sha256": plan["content_sha256"],
        "source_sha256": plan["source_sha256"],
        "bundle": bundle,
        "components": sorted(components),
        "indicator_evaluator": BUILTIN_EVALUATOR_ID,
        "engine": {
            "id": spec["engine"],
            "nautilus_version": version("nautilus_trader"),
            "nautilus_source_commit": _nautilus_source_commit(),
            "strategy_executor_version": "fertile.finance/config-strategy-backtest/v1",
        },
        "data": replay.data,
        "calendar": {
            **replay.calendar,
            "provider": "exchange_calendars",
            "provider_version": version("exchange-calendars"),
        },
        "interval": {
            "start_inclusive": request["start"],
            "end_exclusive": request["end"],
            "first_session": str(replay.start),
            "last_session": str(replay.end),
            "warmup_sessions": spec["clock"]["warmup_sessions"],
        },
        "availability": replay.availability,
        "account": result.account,
        "costs": {
            "execution_model": plan["execution"],
            "commission_bps": execution["commission_bps"],
            "slippage_bps": execution["slippage_bps"],
            "currency": "USD",
            "commission_rounding": "half_up_to_cent_per_external_fill",
            "slippage_price_rounding": "half_up_to_cent_with_one_cent_sell_floor",
            "market_impact_model": "none",
            "internal_netting_price": "raw_close_without_commission_or_slippage",
        },
        "liquidity_model": result.liquidity_model,
        "conflict_rules": plan["conflict_rules"],
    }


def run_strategy_backtest_job(
    request, *, snapshot=None, queue=None, signal_observer=None
):
    now = time_ns()
    plan = _checked_plan(request)
    start, end = _request_interval(request)
    # A recovered job must never gain observations by adopting the retry clock.
    frozen_ns = request.get("frozen_ns", now if queue is None else None)
    if type(frozen_ns) is not int or not 0 < frozen_ns <= now:
        raise ResearchError(
            "strategy_snapshot_invalid", "Missing or invalid replay freeze time"
        )
    digest = request.get("snapshot_sha256")
    raw = _pinned_bytes(digest, snapshot, queue)
    replay = load_strategy_replay(raw, digest, plan, start, end, frozen_ns=frozen_ns)
    from .strategy_backtest import run_config_strategy_backtest

    result = run_config_strategy_backtest(
        plan=plan,
        assets=replay.assets,
        universe=replay.membership,
        start=replay.start,
        end=replay.end,
        history_start=replay.history_start,
        signal_observer=signal_observer,
    )
    equity = {
        day: value
        for day, value in result.equity.items()
        if replay.start <= day <= replay.end
    }
    last_mark = max(
        (day for day, value in equity.items() if value is not None), default=None
    )
    if last_mark is None:
        raise ResearchError(
            "no_data", "No complete portfolio valuation in the requested interval"
        )
    with localcontext(EXACT_RESEARCH_CONTEXT):
        pnl = equity[last_mark] - result.initial_cash
    fills, blocked = configured_activity(
        result.fills,
        result.attribution,
        result.review_observations,
        result.volume_audit,
    )
    bars_allowed = replay.data.get("review_bars_allowed") is True
    review = review_payload(
        account_kind=result.account["account_type"],
        price_basis=replay.data["price_basis"],
        equity=equity,
        fills=fills,
        blocked=blocked,
        bars_allowed=bars_allowed,
        instrument_bars=(
            (str(asset.instrument.id), asset.bars) for asset in replay.assets
        ),
        days={
            stamp: day
            for day, stamp in sessions(replay.history_start, replay.end).items()
        }
        if bars_allowed
        else {},
    )
    return _wire(
        {
            "run_id": str(uuid4()),
            "strategy": "StrategyBundle",
            "instrument": "PORTFOLIO",
            "start": request["start"],
            "end": request["end"],
            "total_orders": result.total_orders,
            "total_positions": result.total_positions,
            "pnl": pnl,
            "currency": "USD",
            "generated_at": datetime.now(timezone.utc),
            "run_manifest": _manifest(plan, replay, request, result),
            "review": review,
            "strategy_report": {
                "initial_cash": result.initial_cash,
                "cash": result.cash,
                "equity": equity,
                "pnl_as_of": last_mark,
                "positions": result.positions,
                "fills": result.fills,
                "attribution": result.attribution,
                "sleeves": result.sleeves,
                "gaps": result.gaps,
                "windows": result.windows,
                "volume_audit": result.volume_audit,
                "margin_carry": result.margin_carry,
            },
        }
    )
