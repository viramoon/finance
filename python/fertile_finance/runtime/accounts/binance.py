"""Binance international read-only spot and USDT linear accounts."""

from datetime import datetime, timezone
import re

from ...domain.accounting import (
    Balance,
    DAY,
    Fill,
    Instrument,
    Invalid,
    Movement,
    Position,
    ZERO,
    dec,
    derived,
    ensure,
    maybe,
    token,
)
from .transport import sampled, windows
from .inputs import HistoryPage, Snapshot


def _permissions(remote):
    caps = remote.get("/sapi/v1/account/apiRestrictions")
    ensure(
        caps.get("enableReading") is True
        and caps.get("enableWithdrawals") is False
        and caps.get("enableSpotAndMarginTrading") is False
        and not any(
            value is not False
            for name, value in caps.items()
            if name not in ("enableReading", "enableFixReadOnly")
            and name.startswith(("enable", "permits"))
        ),
        "read_only_required",
    )


def _perp(row, symbol):
    bucket = {"BOTH": "net", "LONG": "long", "SHORT": "short"}[row["positionSide"]]
    return Instrument(symbol, "perpetual", "USDT", bucket=bucket)


def _trades(remote, symbols, start, end, spot):
    path = "/api/v3/myTrades" if spot else "/fapi/v1/userTrades"
    for symbol in sorted(symbols):

        def fetch(a, b, pair=symbol):
            return remote.get(path, symbol=pair, startTime=a, endTime=b, limit=1000)

        for r in windows(start, end, (1 if spot else 7) * DAY, 1000, fetch):
            ensure(symbol == r["symbol"] and start <= r["time"] <= end)
            price, quantity = dec(r["price"]), dec(r["qty"])
            buy = r["isBuyer"] if spot else {"BUY": True, "SELL": False}[r["side"]]
            ensure(type(buy) is bool and quantity > ZERO)
            fee, asset = maybe(r.get("commission")), r.get("commissionAsset") or "USDT"
            if fee and not r.get("commissionAsset"):
                fee = None
            item = Instrument(symbol, "spot", "USDT") if spot else _perp(r, symbol)
            yield Fill(
                token(symbol, r["id"]),
                r["time"],
                item,
                quantity if buy else -quantity,
                price,
                fee,
                asset,
                order=token("order", symbol, r["orderId"]),
                inventory_fee=fee if spot and fee and asset == symbol[:-4] else ZERO,
                sequence=int(r["id"]),
            )


def _amounts(account):
    return {x["asset"]: dec(x["free"]) + dec(x["locked"]) for x in account["balances"]}


def _balance_spot(remote, account, watch, warnings):
    cash = ZERO
    equity = ZERO
    positions = []
    for r in account["balances"]:
        qty = dec(r["free"]) + dec(r["locked"])
        asset = r["asset"]
        if qty == 0:
            continue
        if asset == "USDT":
            cash = qty
            continue
        if not re.fullmatch("[A-Z0-9]{1,16}", asset):
            warnings.add("unpriced_asset")
            continue
        symbol = asset + "USDT"
        if symbol not in watch:
            warnings.add("symbol_scope")
        mark = None
        if len(positions) < 100:
            try:
                q = remote.get("/api/v3/ticker/price", symbol=symbol)
                ensure(q["symbol"] == symbol and dec(q["price"]) > 0)
                mark = dec(q["price"])
            except Invalid as err:
                if str(err) != "provider_response":
                    raise
        if mark is None:
            warnings.add("unpriced_asset")
        value = derived(mark * qty) if mark is not None else None
        positions.append(
            Position(Instrument(symbol, "spot", "USDT"), qty, None, mark, value, None)
        )
        if value is not None:
            equity += value
    return (None if "unpriced_asset" in warnings else equity + cash), cash, positions


def _spot_moves(remote, start, end):
    for deposit in (True, False):
        path = "/sapi/v1/capital/" + (
            "deposit/hisrec" if deposit else "withdraw/history"
        )

        def fetch(a, b, p=path):
            return remote.get(p, startTime=a, endTime=b, limit=1000)

        for r in windows(start, end, 89 * DAY, 1000, fetch):
            if (
                r["status"] not in ((1, 6) if deposit else (6,))
                or r.get("walletType", 0) != 0
            ):
                continue
            if deposit:
                at = r.get("completeTime") or r["insertTime"]
            else:
                t = datetime.strptime(
                    r.get("completeTime") or r["applyTime"], "%Y-%m-%d %H:%M:%S"
                )
                at = int(t.replace(tzinfo=timezone.utc).timestamp()) * 1000
            amount = dec(r["amount"])
            ensure(amount >= 0)
            yield Movement(
                token(path, r["id"]),
                at,
                "deposit" if deposit else "withdrawal",
                amount if deposit else -amount,
                r["coin"],
            )
            if not deposit and (fee := maybe(r.get("transactionFee"))):
                yield Movement(
                    token(path, r["id"], "fee"), at, "commission", -fee, r["coin"]
                )
    # Internal transfers to and from linked wallets must not enter returns.
    wallets = ("UMFUTURE", "FUNDING", "CMFUTURE", "MARGIN")
    for kind, sign in (
        (t, s) for w in wallets for t, s in ((f"MAIN_{w}", -1), (f"{w}_MAIN", 1))
    ):

        def transfers(a, b, t=kind):
            result = remote.get(
                "/sapi/v1/asset/transfer", type=t, startTime=a, endTime=b, size=100
            )
            ensure(
                result["total"] == len(result.get("rows", []))
                or len(result.get("rows", [])) >= 100,
                "history_limit",
            )
            return result.get("rows", [])

        for r in windows(start, end, 7 * DAY, 100, transfers):
            if r["status"] == "CONFIRMED":
                yield Movement(
                    token("transfer", kind, r["tranId"]),
                    r["timestamp"],
                    "transfer",
                    sign * dec(r["amount"]),
                    r["asset"],
                )


def _income(remote, start, end, symbols, warnings, expected):
    def fetch(a, b):
        return remote.get("/fapi/v1/income", startTime=a, endTime=b, limit=1000)

    for r in windows(start, end, 7 * DAY, 1000, fetch):
        kind = r["incomeType"]
        symbol = r.get("symbol") or None
        if kind in {"REALIZED_PNL", "COMMISSION"}:
            if symbol and re.fullmatch("[A-Z0-9]{1,16}USDT", symbol):
                symbols.add(symbol)
                if r.get("tradeId") not in (None, ""):
                    expected.add(token(symbol, r["tradeId"]))
            continue
        category = {
            "FUNDING_FEE": "funding",
            "TRANSFER": "transfer",
            "INTERNAL_TRANSFER": "transfer",
            "COMMISSION_REBATE": "rebate",
            "INTEREST": "interest",
        }.get(kind, "adjustment")
        if category == "adjustment":
            warnings.add("unclassified_flow")
        yield Movement(
            token(kind, r["tranId"]),
            r["time"],
            category,
            dec(r["income"]),
            r["asset"],
            symbol,
        )


def read(plan, remote, start, end):
    _permissions(remote)
    warnings = {"bounded_history"}
    watch = set(plan.options["symbols"])
    spot = plan.source == "binance_spot"
    # Account UID, never the API key, anchors the ledger across credential rotation.
    identity = remote.get("/api/v3/account", omitZeroBalances="true")
    subject = token(plan.source, int(identity["uid"]))
    end = sampled(remote, end)
    # A single poll must fit in the bounded transport and exchange weight
    # budgets even with 40 pairs and a 90-day lookback. Split into complete
    # intervals and checkpoint the next millisecond only after all pairs arrive.
    # Income and open positions discover additional USDM pairs dynamically.
    # One weekly interval avoids multiplying future discoveries across 90 days.
    span = max(1, 84 // len(watch)) * DAY if spot else 7 * DAY
    expected = set()

    def trades(until):
        fills = list(_trades(remote, watch, start, until, spot))
        ensure(expected <= {f.key for f in fills}, "history_limit")
        return fills

    if start + span <= end:
        until = start + span - 1
        if spot:
            moves = list(_spot_moves(remote, start, until))
        else:
            ensure(
                remote.get("/fapi/v1/multiAssetsMargin")["multiAssetsMargin"] is False,
                "unsupported_margin",
            )
            moves = list(_income(remote, start, until, watch, warnings, expected))
        return HistoryPage(
            subject,
            start,
            until,
            trades(until),
            moves,
            warnings,
        )
    if spot:
        warnings.add("cash_history")
        if hasattr(remote, "now_ms"):
            # Check the quantity vector on both sides of the cutoff. An
            # intervening execution must not be counted in the opening lot.
            updated = remote.get("/api/v3/account", omitZeroBalances="true")
            ensure(updated["uid"] == identity["uid"], "account_mismatch")
            ensure(_amounts(updated) == _amounts(identity), "snapshot_changed")
        equity, cash, positions = _balance_spot(remote, identity, watch, warnings)
        balance = Balance(end, "USDT", equity, cash, positions)
        moves = list(_spot_moves(remote, start, end))
        transfers = {
            s[:-4]: s for s in watch | {p.instrument.symbol for p in positions}
        }
        warnings.add("symbol_scope")
    else:
        ensure(
            remote.get("/fapi/v1/multiAssetsMargin")["multiAssetsMargin"] is False,
            "unsupported_margin",
        )
        account = remote.get("/fapi/v3/account")
        end = sampled(remote, end)
        ensure(
            not any(
                x["asset"] != "USDT" and dec(x["walletBalance"])
                for x in account["assets"]
            ),
            "unsupported_margin",
        )
        positions = []
        for r in remote.get("/fapi/v3/positionRisk"):
            qty = dec(r["positionAmt"])
            if qty == 0:
                continue
            symbol = r["symbol"]
            ensure(re.fullmatch(r"[A-Z0-9]{1,16}USDT", symbol), "unsupported_margin")
            watch.add(symbol)
            mark = dec(r["markPrice"])
            positions.append(
                Position(
                    _perp(r, symbol),
                    qty,
                    dec(r["entryPrice"]),
                    mark,
                    derived(mark * qty),
                    dec(r["unRealizedProfit"]),
                )
            )
        if "positions" in account:
            reported = {
                _perp(r, r["symbol"]).key: dec(r["positionAmt"])
                for r in account["positions"]
                if dec(r["positionAmt"])
            }
            ensure(
                reported == {p.instrument.key: p.quantity for p in positions},
                "snapshot_changed",
            )
        balance = Balance(
            end,
            "USDT",
            dec(account["totalMarginBalance"]),
            dec(account["totalWalletBalance"]),
            positions,
            dec(account["totalInitialMargin"]),
            dec(account["availableBalance"]),
            dec(account["totalUnrealizedProfit"]),
        )
        moves = list(_income(remote, start, end, watch, warnings, expected))
        transfers = {}
    fills = trades(end)
    return Snapshot(
        subject, balance, fills, moves, warnings, transfers, history_start=start
    )
