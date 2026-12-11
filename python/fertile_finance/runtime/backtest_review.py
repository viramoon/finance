"""Serialize review evidence from the audited run and its exact inputs."""

from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date
from decimal import Decimal, localcontext

from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT
from .backtest_sample import timestamp


REVIEW_SCHEMA = "fertile.finance/backtest-review/v1"


def decimal_text(value: Decimal | int | None) -> str | None:
    if value is None:
        return None
    return format(value, "f") if isinstance(value, Decimal) else str(value)


def decision_snapshot(
    *,
    signal_session,
    signal_ts,
    signal_close=None,
    close_price=None,
    execution_price=None,
    commission=None,
    slippage_cost=None,
    target_quantity=None,
    requested_quantity=None,
    filled_quantity=None,
    reason=None,
    indicators=None,
    factor_rank=None,
    claims=(),
):
    return {
        "signal_session": str(signal_session),
        "signal_at": timestamp(int(signal_ts)),
        "signal_close_price": decimal_text(signal_close),
        "close_price": decimal_text(close_price),
        "execution_price": decimal_text(execution_price),
        "commission": decimal_text(commission),
        "slippage_cost": decimal_text(slippage_cost),
        "target_quantity": decimal_text(target_quantity),
        "target_weight": None,
        "requested_quantity": decimal_text(requested_quantity),
        "filled_quantity": decimal_text(filled_quantity),
        "reason": reason,
        "indicators": (
            {key: decimal_text(value) for key, value in indicators.items()}
            if indicators
            else None
        ),
        "factor_rank": decimal_text(factor_rank),
        "claims": list(claims),
    }


def blocked_order(
    *,
    instrument_id,
    signal_session,
    execution_session,
    reason,
    status,
    requested_quantity,
    filled_quantity,
    available_volume=None,
    cash_shortfall=None,
):
    return {
        "instrument_id": instrument_id,
        "signal_session": str(signal_session),
        "execution_session": None
        if execution_session is None
        else str(execution_session),
        "reason": reason,
        "status": status,
        "requested_quantity": decimal_text(abs(requested_quantity)),
        "filled_quantity": decimal_text(
            None if filled_quantity is None else abs(filled_quantity)
        ),
        "available_volume": decimal_text(available_volume),
        "cash_shortfall": decimal_text(cash_shortfall),
    }


def equity_series(
    equity: Mapping[date, Decimal | None],
    benchmark: Mapping[date, Decimal | None] | None = None,
) -> list[dict]:
    peak = None
    rows = []
    with localcontext(RESEARCH_CONTEXT):
        for session, value in sorted(equity.items()):
            drawdown = None
            if value is not None:
                peak = value if peak is None else max(peak, value)
                if peak > 0:
                    drawdown = (value / peak - 1) * 100
            rows.append(
                {
                    "session": session.isoformat(),
                    "net_equity": decimal_text(value),
                    "drawdown_pct": decimal_text(drawdown),
                    "benchmark_equity": decimal_text(
                        None if benchmark is None else benchmark.get(session)
                    ),
                }
            )
    return rows


def review_bars(instrument_bars, days):
    return {
        instrument: [
            {
                "session": days[bar.ts_event].isoformat(),
                **{
                    field: decimal_text(getattr(bar, field).as_decimal())
                    for field in ("open", "high", "low", "close", "volume")
                },
            }
            for bar in bars
        ]
        for instrument, bars in instrument_bars
        if bars
    }


def review_payload(
    *,
    account_kind,
    price_basis,
    equity,
    fills,
    blocked,
    bars_allowed,
    instrument_bars,
    days,
    benchmark=None,
    benchmark_title=None,
):
    bars = review_bars(instrument_bars, days) if bars_allowed else {}
    return {
        "schema": REVIEW_SCHEMA,
        "account_kind": account_kind,
        "price_basis": price_basis,
        "equity": equity_series(equity, benchmark),
        "benchmark_reason": "not_configured" if benchmark is None else None,
        "benchmark_title": benchmark_title,
        "fills": fills,
        "blocked": blocked,
        "bars_reason": (None if bars else "no_bars")
        if bars_allowed
        else "source_not_allowed",
        "bars": bars,
    }


def configured_activity(
    fills: Iterable[dict],
    attribution: Iterable[dict],
    observations: Iterable[dict],
    volume_audit,
) -> tuple[list[dict], list[dict]]:
    """Join evidence to audited external executions in native order; virtual matches aren't fills."""
    rows_by_order = defaultdict(list)
    signal_details = {
        (row["instrument_id"], row["recipe"], row["signal_ts"]): row
        for row in observations
    }
    volumes = {(row.instrument, row.session): row.volume_limit for row in volume_audit}
    blocked = []
    for row in attribution:
        order_id = row.get("order_id")
        if order_id is not None:
            rows_by_order[order_id].append(row)
        status = row["status"]
        if status in ("clipped", "rejected", "deferred", "cancelled", "unfilled"):
            blocked.append(
                blocked_order(
                    instrument_id=row["instrument_id"],
                    signal_session=row["signal_date"],
                    execution_session=row["execution_date"],
                    reason=row["reason"],
                    status="reduced" if status == "clipped" else "blocked",
                    requested_quantity=row["requested_quantity"],
                    filled_quantity=row.get("accepted_quantity", 0),
                    available_volume=volumes.get(
                        (row["instrument_id"], row["execution_date"])
                    )
                    if row["reason"] == "insufficient_volume"
                    else row.get("available_volume"),
                    cash_shortfall=row.get("cash_shortfall"),
                )
            )

    orders = []
    for fill in fills:
        order_id = fill["order_id"]
        rows = rows_by_order[order_id]
        single = rows[0] if len(rows) == 1 else None
        claims = []
        for row in rows:
            evidence = signal_details.get(
                (row["instrument_id"], row["recipe"], row["signal_ts"]), {}
            )
            snapshot = decision_snapshot(
                signal_session=row["signal_date"],
                signal_ts=row["signal_ts"],
                signal_close=evidence.get("signal_close"),
                target_quantity=evidence.get("target_quantity"),
                requested_quantity=abs(row["requested_quantity"]),
                filled_quantity=abs(row["accepted_quantity"]),
                reason=row["reason"]
                if row["status"] == "clipped"
                else row["intent_reason"],
                indicators=evidence.get("indicators"),
                factor_rank=evidence.get("factor_rank"),
            )
            claims.append(
                {
                    "recipe": row["recipe"],
                    **{
                        key: snapshot[key]
                        for key in (
                            "signal_session",
                            "signal_at",
                            "signal_close_price",
                            "target_quantity",
                            "requested_quantity",
                            "filled_quantity",
                            "reason",
                            "indicators",
                            "factor_rank",
                        )
                    },
                }
            )
        evidence = (
            signal_details.get(
                (single["instrument_id"], single["recipe"], single["signal_ts"]), {}
            )
            if single
            else {}
        )
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
            slippage = (
                sum((row["slippage_cost"] for row in rows), Decimal(0))
                if rows
                else None
            )
        decision = decision_snapshot(
            signal_session=fill["signal_date"],
            signal_ts=fill["signal_ts"],
            signal_close=evidence.get("signal_close"),
            close_price=rows[0]["close_price"] if rows else None,
            execution_price=fill["price"],
            commission=fill["commission"],
            slippage_cost=slippage,
            target_quantity=evidence.get("target_quantity"),
            requested_quantity=abs(single["requested_quantity"]) if single else None,
            filled_quantity=fill["quantity"],
            reason=claims[0]["reason"] if single else None,
            indicators=evidence.get("indicators"),
            factor_rank=evidence.get("factor_rank"),
            claims=claims,
        )
        orders.append(
            {
                "instrument_id": fill["instrument_id"],
                "order_id": order_id,
                "execution_session": fill["fill_date"].isoformat(),
                "executed_at": timestamp(int(fill["fill_ts"])),
                "side": fill["side"],
                "quantity": decimal_text(fill["quantity"]),
                "price": decimal_text(fill["price"]),
                "commission": decimal_text(fill["commission"]),
                "slippage_cost": decimal_text(slippage),
                "decision": decision,
            }
        )
    return orders, blocked
