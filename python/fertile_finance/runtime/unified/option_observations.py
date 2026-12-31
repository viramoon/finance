"""Read exact measurements from approved, immutable native market deliveries."""

from datetime import date, datetime
import re
from zoneinfo import ZoneInfo

from ...core.market_identity import Asset
from ...core.market_protocol import DecimalText
from ...core.research_plan import decode
from ...data_layer.option_history.products import PRODUCTS
from .cleaning import SHA, read_cleaning, require

GREEKS = (
    "spot",
    "gamma",
    "iv",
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
)
# Keep metadata and categorical codes out of the numeric field namespace.
FIELDS = {
    "option_chain": ("strike",),
    "option_oi": ("strike", "open_interest"),
    "option_greeks": ("strike", *GREEKS, "volume"),
    "option_greeks_second_order": ("strike", *GREEKS),
    "option_trade_quote": (
        "strike",
        "price",
        "size",
        "bid",
        "ask",
        "bid_size",
        "ask_size",
        "dealer",
    ),
}
MEASUREMENTS = frozenset(name for names in FIELDS.values() for name in names)
IDENTITY = (
    "instrument_id",
    "record_id",
    "exchange_ts_ns",
    "first_available_ts_ns",
    "recorded_ts_ns",
)


def product(manifest):
    """The publisher sorts the dataset name and two digests into topics."""
    env = manifest.envelope
    if (
        env.source != "thetadata"
        or not re.fullmatch(r"feeds/market/[0-9a-f]{64}", env.ref.id)
        or len(env.topics) != 3
    ):
        return None
    names = [name for name in env.topics if not SHA.fullmatch(name)]
    if len(names) != 1 or names[0] not in PRODUCTS:
        return None
    name = names[0]
    if manifest.frequency not in PRODUCTS[name][2]:
        return None
    if name == "option_ohlc":
        return name if env.ref.kind == "dataset_bars" else None
    columns = {c.name for c in manifest.columns}
    if (
        name in FIELDS
        and env.ref.kind == "dataset_options"
        and manifest.primary_key == ("instrument_id", "exchange_ts_ns", "record_id")
        and {*IDENTITY, "payload_json", "listing_root"} <= columns
        and MEASUREMENTS.isdisjoint(columns)
    ):
        return name
    return None


def catalog(manifest):
    name = product(manifest)
    if name in FIELDS:
        return dict(option_dataset=name, option_fields=list(FIELDS[name]))
    return {}


def _payload(row, dataset):
    raw = row["payload_json"]
    require(isinstance(raw, str), "invalid native payload")
    payload = decode(raw.encode())
    require(isinstance(payload, dict), "invalid native payload")
    stream, kind, _ = PRODUCTS[dataset]
    require(
        (payload.keys() & MEASUREMENTS).issubset(FIELDS[dataset]),
        "measurements conflict with option product",
    )
    stamp = row["exchange_ts_ns"]
    local = datetime.fromtimestamp(stamp // 10**9, ZoneInfo("America/New_York"))
    day = local.date()
    ms = (
        local.hour * 3600 + local.minute * 60 + local.second
    ) * 1000 + stamp // 10**6 % 1000
    expiry = payload.get("expiry")
    strike = payload.get("strike")
    right = payload.get("right")
    asset = Asset("option", row["listing_root"], "OPRA")
    require(
        payload.get("stream") == stream
        and stamp % 10**6 == 0
        and isinstance(expiry, str)
        and date.fromisoformat(expiry) >= day
        and len(expiry) == 10
        and isinstance(strike, str)
        and re.fullmatch(r"[0-9]+\.[0-9]{3}", strike)
        and 0 < DecimalText(strike).decimal <= 10**8
        and right in ("C", "P")
        and row["instrument_id"] == f"{asset.id}:{expiry}:{strike}:{right}",
        "option stream, contract or event mismatch",
    )
    identifier = kind
    if kind == "chain":
        require(payload.get("quoted") is True, "unverified option chain")
    elif kind == "oi":
        business = payload.get("business_date")
        require(
            type(payload.get("publication_ms")) is int
            and payload["publication_ms"] == ms
            and isinstance(business, str)
            and date.fromisoformat(business) < day,
            "invalid open interest publication",
        )
    elif kind == "strict":
        keys = ("seq", "exchange", "condition")
        quote = payload.get("quote_ms")
        require(
            all(type(payload.get(k)) is int for k in keys)
            and 0 <= payload["exchange"] <= 65535
            and 0 <= payload["condition"] <= 65535
            and type(quote) is int
            and 0 <= quote < ms,
            "unverified trade or prior quote",
        )
        identifier = ":".join(str(payload[k]) for k in keys)
    else:
        spot = payload.get("spot_ms")
        require(
            payload.get("source") == kind
            and type(payload.get("ms")) is int
            and payload["ms"] == ms
            and (spot is None or type(spot) is int and 0 <= spot <= ms),
            "invalid Greek source or clock",
        )
    require(row["record_id"] == identifier, "option record mismatch")
    return payload


def measurements(query, dataset, report, fields):
    """Use the same selected rows and evidence for counts and explicit value reads."""
    require(
        dataset in FIELDS and "payload_json" in query.fields,
        "project payload_json from a supported native market option stream",
    )
    require(
        isinstance(fields, (tuple, list))
        and fields
        and all(isinstance(name, str) and name in FIELDS[dataset] for name in fields)
        and len(set(fields)) == len(fields),
        "select unique numeric fields for this option product",
    )
    require(
        report is not None and (query.cleaning is None or query.cleaning == report),
        "missing or changed option cleaning evidence",
    )
    rows = query._read(("payload_json", "record_id", "listing_root"))
    for i, (event, visible, row) in enumerate(rows):
        payload = _payload(row, dataset)
        result = {name: row[name] for name in IDENTITY}
        # A narrow result must not bypass validation of a conflicting row.
        for name in FIELDS[dataset]:
            if name not in payload:
                continue
            value = payload[name]
            number = DecimalText(value).decimal if value is not None else None
            if number is not None:
                if name in ("open_interest", "volume", "size", "bid_size", "ask_size"):
                    require(
                        number >= 0 and number == int(number), "invalid option quantity"
                    )
                if dataset == "option_trade_quote" and name in ("price", "bid", "ask"):
                    require(number >= 0, "invalid option price")
            if name in fields:
                result[name] = number
        rows[i] = (event, visible, result)
    if query.cleaning is None:
        require(
            read_cleaning(query.transport, query.manifest) == report,
            "changed option cleaning evidence",
        )
    return rows


def observations(query, fields):
    dataset = product(query.manifest)
    report = read_cleaning(query.transport, query.manifest)
    rows = measurements(query, dataset, report, fields)
    query.recheck()
    keep = set(IDENTITY).intersection(query.fields).union(fields)
    return [{k: v for k, v in row.items() if k in keep} for _, _, row in rows]
