"""Normalize OPRA evidence. A public print does not identify either participant."""

from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
import json
import re

from ...core.market_protocol import DecimalText
from .store import DAY, MS, close_minute, exact, midnight, root_name

CORRECTIONS = {40, 41, 42, 43, 44, 117}
ELIGIBLE = {0, 18, 95, 145, 146}
# Regular, automatically executable, or national BBO.
# A legacy stream may omit both conditions. Never promote an unknown code.
FIRM = {0, 1, 50}
SIDES = {"call": "C", "put": "P", "c": "C", "p": "P"}
HALF = Decimal("0.5")
MICRO = Decimal("0.000001")
MONEY_LIMIT = Decimal("100000000")
EMPTY = ("", None, "null", "NaN", "nan")


def dump(v):
    return json.dumps(v, separators=(",", ":"), allow_nan=False)


def fixed(value, *, allow_zero=False):
    d = DecimalText(value).decimal
    if d < 0 or d > MONEY_LIMIT or (d == 0 and not allow_zero):
        raise ValueError("invalid price")
    return exact(d)


def estimate(value, limit=Decimal("10000000")):
    # Greeks can be scientific notation; unknown model values never become zero.
    if value in EMPTY:
        return None
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError("invalid estimate")
    try:
        n = Decimal(value)
        if not n.is_finite() or abs(n) > limit:
            return None
        return exact(n.quantize(Decimal("1e-16")))
    except InvalidOperation as e:
        raise ValueError("bad estimate") from e


def count(value, signed=False, limit=2**63 - 1):
    s = str(value)
    if not re.fullmatch(r"-?[0-9]{1,20}", s):
        raise ValueError("invalid size or id")
    v = int(s)
    if not (-limit - 1 if signed else 0) <= v <= limit:
        raise ValueError("out of range")
    return v


def at(ts: str, day: date):
    # Theta v3 uses naive New York timestamps, with millisecond resolution.
    x = datetime.fromisoformat(ts)
    if x.tzinfo or len(ts) < 19 or x.date() != day or x.microsecond % 1000:
        raise ValueError("wrong session or precision")
    return (x.hour * 3600 + x.minute * 60 + x.second) * 1000 + x.microsecond // 1000


def identity(row, root, day):
    expiry = date.fromisoformat(row["expiration"])
    strike = DecimalText(row["strike"]).decimal * 1000
    right = SIDES.get(row["right"].lower())
    if (
        row["symbol"] != root
        or expiry < day
        or not right
        or not 0 < strike <= 100_000_000_000
        or strike != int(strike)
    ):
        raise ValueError("invalid listed contract")
    return str(expiry), int(strike), right


def key(ms, contract, t):
    return (
        ms,
        *contract,
        count(t["sequence"], True),
        count(t["exchange"], limit=65535),
        count(t["condition"], limit=65535),
    )


def firm(q):
    return all(q.get(side + "_condition") in FIRM | {None} for side in ("bid", "ask"))


def classify(p, q, cond, ms):
    if cond in CORRECTIONS:
        return "correction", None
    if cond not in ELIGIBLE:
        return "condition", None
    if q is None:
        return "missing", None
    if not 0 <= ms - q["quote_ms"] <= 1500:
        return "stale", None
    if not firm(q):
        return "nonfirm", None
    if not all(q.get(x) not in (None, "0") for x in ("bid_size", "ask_size")):
        return "thin", None
    bid, ask = Decimal(q["bid"]), Decimal(q["ask"])
    if not 0 < bid < ask:
        return "locked", None
    if not bid <= p <= ask:
        return "outside", None
    w = (2 * p - bid - ask) / (ask - bid)
    if abs(w) < HALF:
        return "mid", None
    if (w > 0 and cond == 146) or (w < 0 and cond == 145):
        return "contradiction", None
    return "buy" if w > 0 else "sell", w


class EmptyTrade(ValueError):
    """A zero-size or zero-price non-correction is retained as rejected evidence."""


def sample(t, ms, cond, book, ns, orders=None):
    price = fixed(t["price"], allow_zero=True)
    size = count(t["size"], limit=10**9)
    if (price == "0" or not size) and cond not in CORRECTIONS:
        raise EmptyTrade("empty trade")
    q = None
    if (
        book
        and book.get("bid") not in EMPTY
        and book.get("ask") not in EMPTY
        and book.get("ms_of_day") is not None
    ):
        quote_ms = count(book["ms_of_day"], limit=DAY - 1)
        if quote_ms > ms:
            raise ValueError("look-ahead quote")
        q = dict(
            quote_ms=quote_ms,
            bid=fixed(book["bid"], allow_zero=True),
            ask=fixed(book["ask"], allow_zero=True),
        )
        for side in ("bid", "ask"):
            size_key = side + "_size"
            if book.get(size_key) not in EMPTY:
                q[size_key] = str(count(book[size_key], limit=2**64 - 1))
            for suffix in ("_condition", "_exchange"):
                if book.get(side + suffix) not in EMPTY:
                    q[side + suffix] = count(book[side + suffix], True, 2**31 - 1)
    status, w = classify(Decimal(price), q, cond, ms)
    out: dict[str, str | int | None] = dict(
        price=price, size=str(size), available_ns=str(ns), side=status
    )
    if q:
        out.update(q)
    if orders:
        out.update(orders)
    if w is not None:
        out["dealer"] = exact((-w * size).quantize(MICRO, rounding=ROUND_HALF_EVEN))
    return out


def live(row, day, root):
    t = json.loads(row["payload"])
    expiry = date.fromisoformat(t["expiry"])
    contract = (str(expiry), count(t["strike_millis"], limit=10**11), t["right"])
    if (
        root_name(t["root"]) != root
        or expiry < day
        or not contract[1]
        or contract[2] not in ("C", "P")
        or row["contract"] != f"{root}:{expiry}:{contract[1]}:{contract[2]}"
        or row["day"] != str(day)
        or row["received_ns"] <= 0
        or t["ms_of_day"] != row["ms"]
        or (t["sequence"], t["exchange"], t["condition"])
        != (row["seq"], row["exchange"], row["condition"])
    ):
        raise ValueError("tape identity mismatch")
    q = t["quote"]
    orders = {}
    if "trade_order" in t:
        orders = dict(
            stream_start_ns=str(count(t["stream_start_ns"])),
            trade_order=str(count(t["trade_order"])),
        )
        if q:
            if not 0 < q["quote_order"] < t["trade_order"]:
                raise ValueError("bad delivery order")
            orders["quote_order"] = str(count(q["quote_order"]))
    i = key(count(t["ms_of_day"], limit=DAY - 1), contract, t)
    available = max(row["received_ns"], midnight(day) + i[0] * MS)
    return i, sample(t, i[0], i[-1], q, available, orders)


def historical(t, day, root, kind, lo, hi, ns):
    ms = at(t["trade_timestamp"], day)
    if not lo <= ms < hi:
        raise ValueError("outside request")
    i = key(ms, identity(t, root, day), t)
    book = None
    qt = t["quote_timestamp"]
    if qt not in EMPTY and not qt.startswith(("1970-01-01", "0001-01-01")):
        qms = at(qt, day)
        if kind == "strict" and qms == ms:
            raise ValueError("strict quote order not honored")
        book = {**t, "ms_of_day": qms}
    return i, sample(t, ms, i[-1], book, max(ns, midnight(day) + ms * MS))


def greek(r, day, root, kind, lo, hi, ns):
    c = identity(r, root, day)
    ms = at(r["timestamp"], day)
    if not lo <= ms < hi:
        raise ValueError("outside request")
    spot_ms = None
    if r["underlying_timestamp"] not in EMPTY and not r[
        "underlying_timestamp"
    ].startswith(("1970-01-01", "0001-01-01")):
        spot_ms = at(r["underlying_timestamp"], day)
    gamma = estimate(r["gamma"])
    spot = estimate(r["underlying_price"], MONEY_LIMIT)
    iv = estimate(r["implied_vol"])
    cutoff = min(ms, close_minute(day) * 60000) if kind == "eod" else ms
    valid = (
        spot is not None
        and Decimal(spot) > 0
        and spot_ms is not None
        and 0 <= cutoff - spot_ms <= 90000
    )
    data = dict(
        ms=ms,
        available_ns=str(max(ns, midnight(day) + ms * MS)),
        source=kind,
        spot_ms=spot_ms,
        spot=spot if valid else None,
        gamma=gamma if valid and gamma and Decimal(gamma) >= 0 else None,
        iv=iv if iv is not None and 0 < Decimal(iv) < 10 else None,
    )
    if kind == "eod":
        data["volume"] = str(count(r["volume"]))
    # Preserve the other published risk sensitivities for offline research.
    for k in (
        "delta",
        "theta",
        "rho",
        "vega",
        "vanna",
        "charm",
        "vomma",
        "veta",
        "iv_error",
        "bid",
        "ask",
    ):
        if k in r:
            data[k] = estimate(r[k], MONEY_LIMIT)
    return c, ms, data


def archived_print(frame, d, root):
    """Validate paired tape evidence without loading collection or recovery code."""
    payload = frame["payload"]
    start = midnight(d)
    ms = count(payload["ms_of_day"])
    when = start + ms * MS
    received = count(payload["received_ns"])
    if count(frame["exchange_ts"]) != when or count(frame["first_available_ts"]) != max(
        received, when
    ):
        raise ValueError("archive clock mismatch")
    q = None
    if payload["quote_status"] in ("paired", "incomplete"):
        at = count(payload["quote_ts"]) - start
        if at < 0 or at > ms * MS or at % MS:
            raise ValueError("invalid archived book clock")
        q = {**payload, "ms_of_day": at // MS}
    elif payload["quote_status"] != "missing":
        raise ValueError("invalid archived book")
    row = dict(
        payload=dump({**payload, "quote": q}),
        contract=frame["contract"],
        day=str(d),
        ms=ms,
        received_ns=received,
        seq=payload["sequence"],
        exchange=payload["exchange"],
        condition=payload["condition"],
    )
    return live(row, d, root)
