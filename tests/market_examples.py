"""Synthetic terms and broker evidence. These are never a live configuration."""

from dataclasses import replace
from typing import Any
from datetime import datetime
from decimal import Decimal as D

from fertile_finance.core.contract_spec import ContractSpec, Tick, SECOND
from fertile_finance.core.market_policy import FUTURES
from fertile_finance.domain.capital import Fee, Fx, Limits, Margin, Quote
from fertile_finance.domain.contract_ledger import ClearingBook, Event, Order


def ns(stamp):
    return int(datetime.fromisoformat(stamp).timestamp()) * SECOND


NOW = ns("2026-12-29T18:30:00Z")
DAY = 86400 * SECOND
FX = Fx("USD", "USD", D(1), NOW - 100 * DAY, NOW + 400 * DAY, "same-currency")


def future(root="ES", last="2027-03-19", ident=42, **values):
    policy = FUTURES[root]
    raw: dict[str, Any] = dict(
        asset="future",
        root=root,
        underlying_id="US.FUT." + root,
        contract_id=f"fut-{ident}",
        name=root + "-" + last.replace("-", ""),
        source="ibkr",
        source_id=str(ident),
        original=policy["class"] + "H7",
        venue=policy["venue"],
        currency="USD",
        calendar="synthetic-session.v1",
        zone="America/Chicago",
        valid_from=NOW - 100 * DAY,
        valid_until=NOW + 1000 * DAY,
        known_ns=NOW - 2 * DAY,
        received_ns=NOW - 2 * DAY,
        revision_ns=NOW - 2 * DAY,
        evidence="exchange-and-details.v1",
        settlement="cash",
        unit="points",
        scale=D(1),
        step=1,
        ticks=(Tick(None, D(policy["ticks"][0])),),
        multiplier=D(policy["point"]),
        trading_class=policy["class"],
        month=last[:7].replace("-", ""),
        expiration=last,
        last_trade_ns=ns(last + "T13:30:00Z"),
        buffer_ns=60 * SECOND,
        series="standard",
        reference_start=last,
        listing_since="2026-01-02",
    )
    return ContractSpec(**(raw | values))


def option(root="QQQ", ident=43, **values):
    raw: dict[str, Any] = dict(
        asset="option",
        root=root,
        underlying_id="US.EQ." + root,
        contract_id=f"opt-{ident}",
        name=f"{root}:2027-03-19:6000000:C",
        source="thetadata",
        source_id=f"theta-{ident}",
        original=f"{root}270319C06000000",
        venue="OPRA",
        currency="USD",
        calendar="synthetic-session.v1",
        zone="America/New_York",
        valid_from=NOW - 100 * DAY,
        valid_until=NOW + 400 * DAY,
        known_ns=NOW - DAY,
        received_ns=NOW - DAY,
        revision_ns=NOW - DAY,
        evidence="series.v1",
        settlement="physical",
        unit="premium",
        scale=D(1),
        step=1,
        ticks=(Tick(None, D("0.01")),),
        multiplier=D(100),
        trading_class=root,
        expiration="2027-03-19",
        last_trade_ns=ns("2027-03-19T20:00:00Z"),
        series="standard",
        exercise="american",
        deliverable_shares=D(100),
        deliverable_cash=D(0),
        exercise_multiplier=D(100),
    )
    return ContractSpec(**(raw | values))


def book(cash=600000, cap=2000000, strict=True):
    limits = Limits(
        per_order=D(cap),
        gross=D(2000000),
        net=D(2000000),
        per_contract=D(2000000),
        turnover=D(10000000),
        daily_loss=D(100000),
        stress=D(100000),
    )
    return ClearingBook(
        "demo", "USD", D(cash), limits, {"alpha": limits, "beta": limits}, strict=strict
    )


def reserve(
    spec, qty, px, *, key="entry", now=NOW, fee=2, session="day1", sleeve="alpha"
):
    quote = Quote(
        contract_id=spec.contract_id,
        version=spec.version,
        currency="USD",
        unit=spec.unit,
        product="ibkr.l1" if spec.asset == "future" else "thetadata.nbbo",
        observed=now - 1,
        available=now,
        raw=D(px),
        realtime=True,
        source_id=spec.source_id,
        authorization="synthetic-grant",
        depth=200,
    )
    order = Order(
        id=key,
        sleeve=sleeve,
        contract_id=spec.contract_id,
        version=spec.version,
        target=qty,
        quote=quote,
        fx=FX,
        fee=Fee(minimum=D(fee)),
        stress_per_unit=D(50),
    )
    return Event(
        id="reserve-" + key, kind="reserve", now=now, order=order, session=session
    )


def fact(
    spec,
    name,
    qty,
    px,
    *,
    order="entry",
    now=NOW + 1,
    fee=2,
    session="day1",
    kind="fill",
):
    return Event(
        id=name,
        kind=kind,
        order_id=order,
        contract_id=spec.contract_id,
        version=spec.version,
        quantity=qty,
        price=D(px),
        fx=FX,
        now=now,
        session=session,
        fee=D(fee),
        evidence="synthetic-receipt",
    )


def proved(b, event, initial=20000, maintenance=16000, **overrides):
    fixture: dict[str, Any] = dict(
        account=b.account,
        currency=b.currency,
        portfolio=b.portfolio,
        candidate=event.candidate(),
        session=event.session,
        rule="illustrative.v1",
        source="historical_rule",
        valid_from=event.now,
        available=event.now,
        until=event.now + DAY,
        initial_before=b.initial,
        maintenance_before=b.maintenance,
        initial_after=D(initial),
        maintenance_after=D(maintenance),
        available_before=b.cash - b.initial,
        available_after=b.cash - D(initial),
        excess_before=b.cash - b.maintenance,
        excess_after=b.cash - D(maintenance),
        worst_initial=D(initial),
        worst_maintenance=D(maintenance),
        worst_available=b.cash - D(initial),
        worst_excess=b.cash - D(maintenance),
    )
    return replace(event, margin=Margin(**(fixture | overrides)))


def future_roundtrip(spec):
    return [
        reserve(spec, 1, 6000),
        fact(spec, "buy", 1, 6000),
        fact(spec, "settle", 0, 6002, kind="settlement", fee=0, now=NOW + 2),
        reserve(spec, 0, 6003, key="exit", session="day2", now=NOW + DAY),
        fact(spec, "sell", -1, 6003, order="exit", now=NOW + DAY + 1, session="day2"),
    ]
