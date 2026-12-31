"""Turn the bound evaluator's decision and actual FIFO lots into a coordinated target."""

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import Decimal

from ..core.market_protocol import DecimalText
from ..domain.minute_strategy import Candle, MinuteEvaluator
from .execution_checks import Halt, require
from .lab_files import digest
from .pretrade_quotes import Equity, NY, SECOND
from .subaccount_coordinator import SubAccountTargetIntent
from .unified.data import MINUTE, parse_utc


@dataclass(frozen=True)
class Target:
    stamp: int
    expires: int
    reason: str
    shares: int
    stop: Decimal | None = None
    fee: Decimal = Decimal(0)
    frame: str | None = None

    def intent(self, sub, quote, held, *, asset="stock"):
        return SubAccountTargetIntent(
            sub.sub_account_id,
            quote.symbol,
            self.shares,
            self.stamp,
            quote.ask if self.shares > held else quote.bid,
            estimated_fee=self.fee,
            asset=asset,
        )


def _date(stamp):
    return datetime.fromtimestamp(stamp // SECOND, NY).date()


def _session(now):
    from ..data_layer.history_partitions import sessions

    day = _date(now)
    today = sessions(day, day, allow_empty=True)
    require(today and today[0].opens <= now < today[0].closes, "outside_session")
    return today[0]


def stop_price(chosen, position):
    """The stop for a declaration is fixed against the actual weighted fill price."""
    if position and chosen.config is not None:
        fraction = Decimal(chosen.config["stop_loss"])
        if fraction:
            return position.cost_basis * (1 - fraction) / position.quantity
    return None


def _hold(chosen, quote, position, session, now):
    from ..data_layer.history_partitions import sessions

    stop = stop_price(chosen, position)
    if stop and quote.bid <= stop:
        return Target(quote.observed_ns, session.closes, "stop_loss", 0, stop)
    first = position.lots[0].at_ms * 1_000_000
    days = sessions(_date(first), session.day)
    require(
        days[0].opens <= first < days[0].closes and first <= now, "position_mismatch"
    )
    through = chosen.metadata["holding_bars"]
    if chosen.metadata["frequency"] == "1d":
        due = len(days) > through or (
            len(days) == through and now >= session.closes - MINUTE
        )
    else:
        start = first - first % MINUTE
        elapsed = sum((s.closes - s.opens) // MINUTE for s in days)
        elapsed -= (start - days[0].opens + session.closes - now + MINUTE - 1) // MINUTE
        # A closed-minute target has no lookahead into the last holding bar.
        due = elapsed >= through or (
            elapsed + 1 == through and now >= session.closes - 5 * SECOND
        )
    if due:
        return Target(quote.observed_ns, session.closes, "holding_period", 0, stop)
    return Target(0, session.closes, "holding", int(position.quantity), stop)


def _entry(chosen, sub, quote, session, now):
    from ..data_layer.history_partitions import sessions

    rows = chosen.rows
    if chosen.metadata["frequency"] == "1d":
        calendar = sessions(date.fromisoformat(rows[0]["date"]), session.day)
        require(
            len(calendar) == len(rows) + 1
            and all(row["date"] == s.day.isoformat() for row, s in zip(rows, calendar)),
            "stale_input",
        )
        stamp = session.opens
    else:
        stamp = parse_utc(rows[-1]["date"])
        if stamp < session.opens:
            prior = sessions(session.day - timedelta(days=14), session.day)[-2]
            require(stamp == prior.closes, "stale_input")
            stamp = session.opens
    require(stamp <= now < stamp + MINUTE, "stale_input")
    require(quote.observed_ns >= stamp, "stale_quote")
    require(sub.available_cash > 0, "insufficient_cash")
    decision = chosen.signal(sub.available_cash)
    require(decision["as_of"] == rows[-1]["date"], "stale_input")
    fee = Decimal(chosen.config["cost_bps"]) / 10000
    qty = int(Decimal(decision["amount"]) // (quote.ask * (1 + fee)))
    return Target(
        stamp,
        stamp + MINUTE,
        "entry" if qty else "no_signal",
        qty,
        fee=qty * quote.ask * fee,
    )


def _bars(db, feed, session, now, count, name, asset):
    from ..data_layer.history_partitions import document

    require(Equity.supports(name), "source_unavailable")
    symbol, venue = name.split(".")
    venues = {"XNAS": "NASDAQ", "XNYS": "NYSE", "ARCX": "ARCA"}
    key = feed, str(session.day), symbol
    info = db.execute(
        """SELECT venue,asset,definition,instrument,bound_ns,expected FROM received
        WHERE feed=? AND day=? AND symbol=?""",
        key,
    ).fetchone()
    require(
        info
        and venues.get(info[0], info[0]) == venues.get(venue, venue)
        and info[1] == asset
        and info[2]
        and info[3] is not None
        and info[3] > 0
        and info[4] <= now
        and info[5] == (session.closes - session.opens) // MINUTE,
        "source_unavailable",
    )
    values, proof = [], [tuple(info)]
    for slot, raw, available in db.execute(
        """SELECT slot,values_json,available FROM bars WHERE feed=? AND day=? AND symbol=?
        AND slot<? ORDER BY slot""",
        (*key, count),
    ):
        require(
            slot == len(values)
            and session.opens + (slot + 1) * MINUTE
            <= available
            <= min(now, session.opens + (slot + 2) * MINUTE),
            "stale_input",
        )
        row = document(raw)
        require(
            set(row) == {"open", "high", "low", "close", "volume"}, "source_unavailable"
        )
        candle = Candle(**{k: DecimalText(v).decimal for k, v in row.items()})
        require(
            0
            < candle.low
            <= min(candle.open, candle.close)
            <= max(candle.open, candle.close)
            <= candle.high
            and candle.volume >= 0
            and candle.volume == int(candle.volume),
            "source_unavailable",
        )
        values.append(candle)
        proof.append((slot, row, available))
    require(len(values) == count, "waiting_for_bar")
    return values, digest(proof), info[3]


def _minute(plan, feed, quote, session, now):
    """Replay precisely the current session from the approved local minute ledger."""
    from ..data_layer.databento_store import store

    series = feed.series
    count = (now - session.opens) // MINUTE
    stamp = session.opens + count * MINUTE
    require(count, "waiting_for_bar")
    require(quote.observed_ns >= stamp, "stale_quote")
    evidence, inputs = {}, {}
    with store(feed.directory) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        for role, name in plan.instruments.items():
            inputs[role], evidence[role], instrument_id = _bars(
                db,
                series.identity,
                session,
                now,
                count,
                name,
                plan.spec["inputs"][role],
            )
            if role == "target":
                # Both values identify this session's EQUS.MINI instrument.
                # The independently reviewed IB conId belongs to the route.
                require(quote.instrument_id == instrument_id, "wrong_quote_source")
    evaluator = MinuteEvaluator(plan)
    decision = None
    for index, bar in enumerate(inputs["target"]):
        end = session.opens + (index + 1) * MINUTE
        decision = evaluator.evaluate(
            bar,
            end,
            session.day.isoformat(),
            index + 1,
            (session.closes - end) // MINUTE,
            references={role: inputs[role][index] for role in plan.references},
        )
    if decision is None or decision.ts_event != stamp:
        raise Halt("waiting_for_bar")
    cap = Decimal(plan.spec["risk"]["max_position_usd"])
    shares = min(int(decision.target_shares), int(cap // quote.ask))
    stops = set()
    for leg in plan.spec["sleeves"]:
        state = evaluator.portfolio[leg["id"]]
        if state.shares:
            stops.add(
                max(
                    state.entry * (10000 - leg["stop_bps"]),
                    state.peak * (10000 - leg["trail_bps"]),
                )
                / 10000
            )
    stop = next(iter(stops)) if len(stops) == 1 else None
    return Target(
        stamp,
        stamp + MINUTE,
        "entry" if shares else "no_signal",
        shares,
        stop,
        frame=digest(evidence),
    )


def _reserve_buy(target, sub, quote, reserve):
    """Leave room for actual USD commissions, even with zero research costs."""
    held = int(sub.position_quantity(quote.symbol))
    if target.shares <= held:
        return target
    cash = sub.available_cash
    require(reserve is not None, "invalid_fee_reserve")
    minimum, per_share = reserve
    quantity = min(
        target.shares - held,
        int((cash - minimum) // quote.ask),
        int(cash // (quote.ask + per_share)),
    )
    require(quantity > 0, "insufficient_cash")
    fee = max(target.fee, minimum, quantity * per_share)
    require(quantity * quote.ask + fee <= cash, "insufficient_cash")
    return replace(target, shares=held + quantity, fee=fee)


def evaluate(chosen, sub, feed, quote, now):
    session = _session(now)
    if chosen.plan is not None:
        return _reserve_buy(
            _minute(chosen.plan, feed, quote, session, now), sub, quote, chosen.reserve
        )
    position = sub.positions.get(quote.symbol)
    if position is None:
        return _reserve_buy(
            _entry(chosen, sub, quote, session, now), sub, quote, chosen.reserve
        )
    target = _hold(chosen, quote, position, session, now)
    if target.shares == 0:
        fee = Decimal(chosen.config["cost_bps"]) / 10000
        return Target(
            target.stamp,
            target.expires,
            target.reason,
            0,
            target.stop,
            position.quantity * quote.bid * fee,
        )
    return target
