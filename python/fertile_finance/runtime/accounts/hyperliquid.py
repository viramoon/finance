"""Hyperliquid main venue. Public /info reads use an address, never a signing key."""

from collections import Counter
import re

from ...domain.accounting import (
    Balance,
    DAY,
    Fill,
    Instrument,
    Movement,
    Position,
    ZERO,
    dec,
    derived,
    ensure,
    maybe,
    token,
)
from .inputs import Snapshot
from .transport import sampled, windows


def _perps(remote, at, warnings):
    state = remote.info("clearinghouseState")
    at = sampled(remote, at)
    if "time" in state:
        stamp = state["time"]
        ensure(type(stamp) is int and 0 < stamp <= at + 10000, "invalid_time")
        at = stamp
    elif hasattr(remote, "now_ms"):

        def sizes(snapshot):
            return {
                item["position"]["coin"]: dec(item["position"]["szi"])
                for item in snapshot["assetPositions"]
            }

        ensure(
            sizes(state) == sizes(remote.info("clearinghouseState")), "snapshot_changed"
        )
    positions = []
    pnl = ZERO
    for row in state["assetPositions"]:
        p = row["position"]
        qty = dec(p["szi"])
        if not qty:
            continue
        name = p["coin"]
        value = abs(dec(p["positionValue"]))
        mark = derived(value / abs(qty)) if value else None
        if mark is None:
            warnings.add("unpriced_asset")
        pl = dec(p["unrealizedPnl"])
        pnl += pl
        positions.append(
            Position(
                Instrument(name, "perpetual", "USDC"),
                qty,
                maybe(p["entryPx"]),
                mark,
                value if qty > 0 else -value,
                pl,
            )
        )
    summary = state["marginSummary"]
    equity = dec(summary["accountValue"])
    return Balance(
        at,
        "USDC",
        equity,
        equity - pnl,
        positions,
        dec(summary["totalMarginUsed"]),
        dec(state["withdrawable"]),
        pnl,
    )


def _spot(remote, at, warnings):
    meta, contexts = remote.info("spotMetaAndAssetCtxs")
    coins = {r["index"]: r["name"] for r in meta["tokens"]}
    ensure(
        coins.get(0) == "USDC" and len(coins) == len(meta["tokens"]),
        "provider_response",
    )
    counts = Counter(coins.values())
    unique = {
        v: k
        for k, v in coins.items()
        if counts[v] == 1 and re.fullmatch("[a-zA-Z0-9]{1,16}", v)
    }
    names = {}
    assets = {}
    marks = {}
    for market, ctx in zip(meta["universe"], contexts, strict=True):
        base_id, quote_id = market["tokens"]
        base = coins[base_id]
        # HIP-1 permits same-name tokens. Never collapse distinct inventories
        # or quote with any other token whose name happens to be USDC.
        if quote_id != 0 or base_id == 0 or base not in unique:
            continue
        symbol = base + "/USDC"
        raw = market["name"]
        names[raw] = symbol
        names[symbol] = symbol
        assets[base] = symbol
        marks[base_id] = maybe(ctx.get("markPx"))
    state = remote.info("spotClearinghouseState")
    at = sampled(remote, at)
    if hasattr(remote, "now_ms"):

        def amounts(snapshot):
            return {
                (row.get("token"), row["coin"]): dec(row["total"])
                for row in snapshot["balances"]
            }

        ensure(
            amounts(state) == amounts(remote.info("spotClearinghouseState")),
            "snapshot_changed",
        )
    cash = ZERO
    holdings = ZERO
    positions = []
    for b in state["balances"]:
        base = b["coin"]
        qty = dec(b["total"])
        if qty == 0:
            continue
        index = b.get("token", unique.get(base))
        if index == 0 and base == "USDC":
            cash = qty
            continue
        if index is None or unique.get(base) != index or base == "USDC":
            warnings.update({"symbol_scope", "unpriced_asset"})
            continue
        mark = marks.get(index)
        if mark is None:
            warnings.add("unpriced_asset")
        value = derived(qty * mark) if mark is not None else None
        entry = maybe(b.get("entryNtl"))
        if entry is not None and entry <= 0:
            entry = None
        positions.append(
            Position(
                Instrument(assets.get(base, base + "/USDC"), "spot", "USDC"),
                qty,
                None if entry is None else derived(entry / qty),
                mark,
                value,
                None if value is None or entry is None else value - entry,
            )
        )
        if value is not None:
            holdings += value
    equity = None if "unpriced_asset" in warnings else cash + holdings
    return Balance(at, "USDC", equity, cash, positions), names, assets


def _moves(rows, spot, address, warnings):
    for row in rows:
        delta = row["delta"]
        kind = delta["type"]
        currency = "USDC"
        fee = ZERO
        if kind == "accountClassTransfer":
            ensure(type(delta["toPerp"]) is bool)
            amount = dec(delta["usdc"]) * (1 if delta["toPerp"] != spot else -1)
            category = "transfer"
        elif kind in {"deposit", "withdraw"}:
            # Legacy standard accounts bridge USDC into/out of the perp wallet.
            if spot:
                continue
            category = "deposit" if kind == "deposit" else "withdrawal"
            amount = abs(dec(delta["usdc"])) * (1 if kind == "deposit" else -1)
            fee = dec(delta.get("fee", "0"))
        elif kind in {"internalTransfer", "subAccountTransfer", "spotTransfer", "send"}:
            if kind == "send":
                a, b = delta.get("sourceDex", ""), delta.get("destinationDex", "")
                venue = "spot" if spot else ""
                src = delta["user"].lower() == address and a == venue
                dst = delta["destination"].lower() == address and b == venue
            else:
                if (kind == "spotTransfer") != spot:
                    continue
                src = delta["user"].lower() == address
                dst = delta["destination"].lower() == address
            if src == dst:
                continue
            category = "transfer"
            currency = delta.get("token", "USDC").split(":")[0]
            amount = abs(dec(delta.get("amount", delta.get("usdc")))) * (
                1 if dst else -1
            )
            if src:
                fee = dec(delta.get("fee", "0"))
        else:
            # The balance change may be external. Retain an unknown
            # interval in the journal even after the overlap window passes.
            warnings.add("unclassified_flow")
            amount = ZERO
            category = "adjustment"
        key = token("ledger", row["hash"], row["time"], kind, currency)
        yield Movement(key, row["time"], category, amount, currency)
        if fee:
            yield Movement(
                token(key, "fee"),
                row["time"],
                "commission",
                -fee,
                delta.get("feeToken") or currency,
            )


def read(plan, remote, start, end):
    spot = plan.source == "hyperliquid_spot"
    address = plan.credentials["address"].lower()
    # Unified collateral is shared. Summing the two wallet marks would count it twice.
    mode = remote.info("userAbstraction")
    ensure(
        mode in ("disabled", "default", "dexAbstraction", "legacy"),
        "unsupported_margin",
    )
    warnings = {"bounded_history"}
    names = {}
    transfers = {}
    if spot:
        balance, names, transfers = _spot(remote, end, warnings)
    else:
        balance = _perps(remote, end, warnings)

    end = balance.at
    ensure(start <= end, "regressed_snapshot")

    def history(kind, cap):
        extra = {"aggregateByTime": False} if kind == "userFillsByTime" else {}

        def fetch(a, b):
            return remote.info(kind, startTime=a, endTime=b, **extra)

        return windows(start, end, 7 * DAY, cap, fetch)

    fills = []
    for r in history("userFillsByTime", 500):
        raw = r["coin"]
        if (raw.startswith("@") or "/" in raw) != spot:
            continue
        if (spot and raw not in names) or ":" in raw or raw.startswith("#"):
            warnings.add("symbol_scope")
            continue
        symbol = names[raw] if spot else raw
        currency = r.get("feeToken") or "USDC"
        asset = Instrument(symbol, "spot" if spot else "perpetual", "USDC")
        qty = dec(r["sz"])
        ensure(qty > 0 and start <= r["time"] <= end)
        fee = maybe(r.get("fee"))
        if fee and not r.get("feeToken"):
            fee = None
        fills.append(
            Fill(
                token(raw, r["tid"], r["time"]),
                r["time"],
                asset,
                qty * {"B": 1, "A": -1}[r["side"]],
                dec(r["px"]),
                fee,
                currency,
                before=maybe(r.get("startPosition")),
                order=token("order", raw, r["oid"]),
                # tid is a hash, never a temporal sequence. The journal
                # reconstructs equal-timestamp order across refreshes.
                inventory_fee=fee
                if fee and spot and currency == symbol.split("/")[0]
                else ZERO,
            )
        )
    moves = list(
        _moves(history("userNonFundingLedgerUpdates", 500), spot, address, warnings)
    )
    if not spot:
        for r in history("userFunding", 500):
            d = r["delta"]
            if ":" in d["coin"]:
                warnings.add("symbol_scope")
                continue
            moves.append(
                Movement(
                    token("funding", d["coin"], r["time"]),
                    r["time"],
                    "funding",
                    dec(d["usdc"]),
                    "USDC",
                    d["coin"],
                )
            )
    return Snapshot(
        token(plan.source, address), balance, fills, moves, warnings, transfers
    )
