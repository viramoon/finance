"""Projection of one private ledger. Views have no provider ids, payloads or keys."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import Decimal, localcontext

from ...domain.accounting import DAY, EXTERNAL, ZERO, day, fmt, pct, token


@dataclass
class Results:
    count: int = 0
    covered: int = 0
    wins: int = 0
    losses: int = 0
    gain: Decimal = ZERO
    loss: Decimal = ZERO
    gross: Decimal = ZERO
    fees: Decimal = ZERO
    funding: Decimal = ZERO
    min_net: Decimal | None = None
    max_net: Decimal | None = None
    best_sum: Decimal = ZERO
    worst_sum: Decimal = ZERO
    samples: int = 0

    def record(self, m):
        self.count += 1
        result = m.net
        if result is None:
            return
        self.covered += 1
        self.gross += m.gross
        self.fees += m.fees
        self.funding += m.funding
        if result > 0:
            self.gain += result
            self.wins += 1
        if result < 0:
            self.loss -= result
            self.losses += 1
        if self.min_net is None or result < self.min_net:
            self.min_net = result
        if self.max_net is None or result > self.max_net:
            self.max_net = result
        if m.samples:
            self.best_sum += m.best
            self.worst_sum += m.worst
            self.samples += 1

    def view(self, dimension, name, currency):
        ratio = None
        if self.losses and self.wins:
            ratio = (self.gain * self.losses) / (self.loss * self.wins)
        return dict(
            dimension=dimension,
            name=name,
            currency=currency,
            trades=self.count,
            known=self.covered,
            wins=self.wins,
            losses=self.losses,
            gain=fmt(self.gain),
            loss=fmt(self.loss),
            win_pct=fmt(pct(Decimal(self.wins), self.covered)),
            payoff=fmt(ratio),
            known_net=fmt(self.gain - self.loss) if self.covered else None,
            gross=fmt(self.gross) if self.covered else None,
            fees=fmt(self.fees) if self.covered else None,
            funding=fmt(self.funding) if self.covered else None,
            min_net=fmt(self.min_net),
            max_net=fmt(self.max_net),
            samples=self.samples,
            avg_mfe=fmt(self.best_sum / self.samples) if self.samples else None,
            avg_mae=fmt(self.worst_sum / self.samples) if self.samples else None,
        )


def band(change):
    if change is None:
        return "unknown"
    if change == 0:
        return "flat"
    if change < 0:
        return (
            "negative_5"
            if change <= -5
            else "negative_1"
            if change <= -1
            else "small_loss"
        )
    return (
        "positive_5" if change >= 5 else "positive_1" if change >= 1 else "small_gain"
    )


def details(fills, moves, book, orders):
    stats = defaultdict(Results)
    activity = list(orders)
    groups = defaultdict(list)
    conflicts = set()
    open_groups = {
        lot.fill.group
        for queue in book.pending.values()
        for lot in queue
        if lot.fill and lot.fill.group
    }
    for f in fills:
        if f.opening:
            continue
        item = f.instrument
        activity.append(
            dict(
                kind="fill",
                event_id=f.key,
                at_ms=f.at,
                action="buy" if f.quantity > 0 else "sell",
                symbol=item.symbol,
                asset=item.asset,
                bucket=item.bucket,
                sector=item.sector,
                currency=item.currency,
                quantity=fmt(f.quantity),
                price=fmt(f.price),
                amount=fmt(f.notional),
                fee=fmt(f.fee),
                fee_currency=f.fee_currency,
                strategy=f.strategy,
                group_id=f.group,
                order_key=f.order,
                reference=fmt(f.reference),
                slippage=fmt(f.slippage),
                check="fee_missing" if f.cost is None else "recorded",
            )
        )
    for m in moves:
        activity.append(
            dict(
                kind="flow",
                event_id=m.key,
                at_ms=m.at,
                action=m.category,
                currency=m.currency,
                symbol=m.symbol,
                strategy=m.strategy,
                amount=None
                if m.category == "adjustment" and not m.amount
                else fmt(m.amount),
                group_id=m.group,
            )
        )
    unknown_ids = Counter()
    for t in book.matches:
        f = t.exit
        item = f.instrument
        change = pct(t.net, t.invested)
        dimensions = dict(
            all="all",
            asset=item.asset,
            symbol=item.symbol,
            strategy=t.strategy,
            sector=item.sector,
            day=day(f.at),
            band=band(change),
        )
        for key, value in dimensions.items():
            stats[key, value, item.currency].record(t)
        first = t.entry
        if not first:
            unknown_ids[f.key] += 1
        rec = dict(
            kind="trade",
            event_id=token(
                "trade", first.key if first else f"prior-{unknown_ids[f.key]}", f.key
            ),
            at_ms=f.at,
            opened_ms=first.at if first else None,
            action="long" if t.quantity > 0 else "short",
            symbol=item.symbol,
            asset=item.asset,
            bucket=item.bucket,
            sector=item.sector,
            currency=item.currency,
            quantity=fmt(t.quantity),
            entry_price=fmt(first.price) if first else None,
            price=fmt(f.price),
            amount=fmt(t.invested),
            gross=fmt(t.gross),
            fee=fmt(t.fees),
            fee_currency=item.currency,
            funding=fmt(t.funding) if t.funding_known else None,
            net=fmt(t.net),
            return_pct=fmt(change),
            mfe=fmt(t.best),
            mae=fmt(t.worst),
            observations=t.samples,
            slippage=fmt(t.slip),
            strategy=t.strategy,
            order_key=f.order,
            group_id=t.group,
            check="group_conflict"
            if t.group_conflict
            else "missing_basis"
            if not first
            else "fee_missing"
            if t.fees is None
            else "funding_unknown"
            if not t.funding_known
            else "matched",
        )
        activity.append(rec)
        if t.group_conflict:
            for label in (first.group, f.group):
                conflicts.add((label, item.currency))
                groups[label, item.currency].append(t)
        elif t.group:
            groups[t.group, item.currency].append(t)
    for (name, currency), legs in groups.items():
        known = (
            (name, currency) not in conflicts
            and name not in open_groups
            and all(t.net is not None for t in legs)
        )
        total = sum((t.net for t in legs), ZERO) if known else None
        cost = sum((t.invested for t in legs), ZERO) if known else None
        strategies = {t.strategy for t in legs}
        activity.append(
            dict(
                kind="group",
                event_id=token(name, currency),
                at_ms=max(t.exit.at for t in legs),
                opened_ms=min((t.entry.at for t in legs if t.entry), default=None),
                action="group",
                group_id=name,
                currency=currency,
                amount=fmt(cost),
                net=fmt(total),
                return_pct=fmt(pct(total, cost)),
                fee=fmt(sum((t.fees for t in legs), ZERO)) if known else None,
                fee_currency=currency,
                gross=fmt(sum((t.gross for t in legs), ZERO)) if known else None,
                funding=fmt(sum((t.funding for t in legs), ZERO)) if known else None,
                strategy=next(iter(strategies)) if len(strategies) == 1 else "mixed",
                observations=len({t.exit.instrument.key for t in legs}),
                check="group_conflict"
                if (name, currency) in conflicts
                else "open"
                if name in open_groups
                else "matched"
                if known
                else "incomplete",
            )
        )
    return activity, [v.view(*key) for key, v in sorted(stats.items())]


def _link_returns(series):
    """Close-to-close TWR under the ledger's existing end-of-interval flow convention.

    Keep both cumulative products in integer ticks. Round only the displayed
    percentage, using the same 32-place half-even rule as the account ledger.
    An unverified interval permanently breaks the chain from the initial NAV.
    """
    numerator = denominator = 1
    base = None
    cancel_base = False

    def ticks(text):
        return None if text is None else int(Decimal(text).scaleb(32))

    with localcontext() as ctx:
        ctx.prec = 96
        for i, row in enumerate(series):
            equity = ticks(row["equity"])
            flow = ticks(row["external"])
            if flow is not None:
                row["net_cash_flow"] = row["external"]
            if not i:
                if equity is None or equity <= 0:
                    numerator = 0
            elif (
                numerator
                and base is not None
                and base > 0
                and equity is not None
                and equity >= 0
                and flow is not None
                and equity >= flow
            ):
                # Adjacent marks telescope between cash transfers. Cancel
                # only the exact whole previous NAV, never a rounded factor.
                if cancel_base:
                    numerator //= base
                else:
                    denominator *= base
                numerator *= equity - flow
                cancel_base = flow == 0
            else:
                numerator = 0
                base = equity
                continue
            if i or numerator:
                scaled, remainder = divmod(numerator * 10**34, denominator)
                if 2 * remainder > denominator or (
                    2 * remainder == denominator and scaled % 2
                ):
                    scaled += 1
                scaled -= 10**34
                if abs(scaled) < 10**80:
                    row["twr_return_pct"] = fmt(Decimal(scaled).scaleb(-32))
                else:
                    numerator = 0
            base = equity


def _series(balance, points, moves, realized, warnings, intervals):
    # Use actual snapshot cutoffs for the flow interval (including overnight
    # transfers). No zero fill for missing trading days or unknown FX rates.
    series = []
    previous = None
    j = 0
    moved = ZERO
    cursor = 0
    for at, equity, unrealized in points:
        flow = ZERO
        covered = (
            previous is None
            or "cash_history" not in warnings
            or any(start <= previous[0] + 1 and at <= end for start, end in intervals)
        )
        while j < len(moves) and moves[j].at <= at:
            m = moves[j]
            j += 1
            if m.category in EXTERNAL:
                if m.currency != balance.currency:
                    covered = False
                else:
                    flow += m.amount
            if m.category == "adjustment":
                covered = False
        valid = True
        net = ZERO
        while cursor < len(realized) and realized[cursor][0] <= at:
            amount = realized[cursor][1]
            if amount is None:
                valid = False
            else:
                net += amount
            cursor += 1
        profit = change = daily_realized = daily_unrealized = None
        if previous is not None:
            if not covered:
                warnings.add("unvalued_flow")
                moved = None
            if moved is not None:
                moved += flow
            if covered and previous[1] is not None and equity is not None:
                profit = equity - previous[1] - flow
                change = pct(profit, previous[1])
            if previous[2] is not None and unrealized is not None:
                daily_unrealized = unrealized - previous[2]
            if valid:
                daily_realized = net
        series.append(
            dict(
                day=day(at),
                at_ms=at,
                equity=fmt(equity),
                external=fmt(flow) if previous and covered else None,
                pnl=fmt(profit),
                return_pct=fmt(change),
                realized=fmt(daily_realized),
                unrealized=fmt(daily_unrealized),
                gap=bool(previous and at // DAY - previous[0] // DAY > 1),
            )
        )
        previous = (at, equity, unrealized)
    _link_returns(series)
    start = points[0][1]
    total = (
        balance.equity - start - moved
        if len(points) > 1
        and moved is not None
        and start is not None
        and balance.equity is not None
        else None
    )
    return series, total, pct(total, start)


def _position(p, book, equity):
    item = p.instrument
    return dict(
        symbol=item.symbol,
        asset=item.asset,
        currency=item.currency,
        bucket=item.bucket,
        sector=item.sector,
        quantity=fmt(p.quantity),
        expected=fmt(book.expected.get(item.key, ZERO)),
        multiplier=fmt(item.multiplier),
        weight_pct=fmt(pct(p.value, equity)),
        **{
            key: fmt(getattr(p, key))
            for key in (
                "cost",
                "mark",
                "value",
                "unrealized",
                "realized",
                "gamma",
                "vega",
                "delta",
                "theta",
                "rho",
            )
        },
    )


def exposure(balance):
    """Signed market exposure, never combining quotes in different units."""
    groups = defaultdict(list)
    for p in balance.positions:
        if not p.quantity:
            continue
        item = p.instrument
        asset = (
            item.asset
            if item.asset in ("stock", "etf", "option")
            else ("crypto" if item.asset in ("spot", "perpetual") else "other")
        )
        value = p.value if item.currency == balance.currency else None
        groups["asset", asset].append(value)
        groups["sector", item.sector].append(value)
    for (axis, name), values in sorted(groups.items()):
        value = sum(values, ZERO) if None not in values else None
        yield dict(
            axis=axis,
            name=name,
            value=fmt(value),
            weight_pct=fmt(pct(value, balance.equity)),
        )


def project(
    plan,
    balance,
    points,
    fills,
    moves,
    book,
    orders,
    comparison,
    warnings,
    first,
    intervals=(),
):
    activity, stats = details(fills, moves, book, orders)
    if any(m.group_conflict for m in book.matches):
        warnings.add("group_conflict")
    currency = plan.currency
    # Funding/cash adjustments are recorded once at their own timestamps.
    # Trade rows include allocated funding as attribution only.
    cash_events = []
    costs = ZERO
    funding = ZERO
    for m in moves:
        if m.category in EXTERNAL:
            continue
        if m.category == "funding" and m.currency == currency:
            funding += m.amount
        cash_events.append(
            (
                m.at,
                m.amount
                if m.currency == currency and m.category != "adjustment"
                else None,
            )
        )
    for f in fills:
        if not f.opening and f.cost is not None and f.instrument.currency == currency:
            costs += f.cost
    for t in book.matches:
        ok = (
            t.exit.instrument.currency == currency
            and t.gross is not None
            and t.fees is not None
        )
        if t.exit.instrument.currency != currency:
            warnings.add("foreign_currency")
        cash_events.append((t.exit.at, t.gross - t.fees if ok else None))
    cash_events.sort(key=lambda e: e[0])
    series, total, change = _series(
        balance, points, moves, cash_events, warnings, intervals
    )
    realized = sum((v for _, v in cash_events if v is not None), ZERO)
    observed = all(v is not None for _, v in cash_events)
    warnings.update(book.issues)
    holdings = [
        _position(
            p, book, balance.equity if p.instrument.currency == currency else None
        )
        for p in balance.positions
        if p.quantity
    ]
    differences = [
        dict(symbol=k[0], bucket=k[1], expected=fmt(a), actual=fmt(b))
        for k, (a, b) in sorted(book.differences.items())
    ]
    if not observed:
        warnings.add("partial_realized")
    summary = dict(
        id=plan.name,
        source=plan.source,
        mode=plan.mode,
        account_type=plan.kind,
        currency=currency,
        as_of_ms=balance.at,
        from_ms=first,
        state="ready",
        issues=sorted(warnings),
        equity=fmt(balance.equity),
        cash=fmt(balance.cash),
        margin_used=fmt(balance.used),
        margin_available=fmt(balance.available),
        unrealized=fmt(balance.unrealized),
        realized=fmt(realized) if observed else None,
        known_fees=fmt(costs),
        funding=fmt(funding),
        period_pnl=fmt(total),
        period_return_pct=fmt(change),
        period_start_ms=points[0][0],
        fills=sum(not f.opening for f in fills),
        flows=len(moves),
        history=series,
        positions=holdings,
        exposures=list(exposure(balance)),
        differences=differences,
        statistics=stats,
        reconciliation=comparison,
    )
    if balance.settled_cash is not None:
        summary["settled_cash"] = fmt(balance.settled_cash)
    if balance.excess_liquidity is not None:
        summary["excess_liquidity"] = fmt(balance.excess_liquidity)
    return summary, activity


def unavailable(plan):
    return dict(
        id=plan.name,
        source=plan.source,
        mode=plan.mode,
        account_type=plan.kind,
        currency=plan.currency,
        state="error",
        issues=[],
        fills=0,
        flows=0,
        history=[],
        positions=[],
        exposures=[],
        statistics=[],
        differences=[],
    )
