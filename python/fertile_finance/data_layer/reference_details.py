"""Pair a bounded broker response with independent, time-stamped exchange evidence."""

from collections import Counter
from datetime import date
from typing import Any
from zoneinfo import ZoneInfoNotFoundError

from ..core.contract_spec import (
    ContractSpec,
    Tick,
    Unverified,
    amount,
    at_zone,
    fingerprint,
    require,
    time_ns,
)
from ..core.market_policy import FUTURES, INDEXES
from .contract_catalog import ContractCatalog


def verified(
    root: str, response: dict[str, Any], calendar: dict[str, Any], now: int
) -> ContractSpec:
    """Use exact exchange terms. A broker tick hint can veto, never supply, an amount."""
    c, d = calendar, response
    kind = "index" if root in INDEXES else "future"
    family = FUTURES.get(root, {})
    venue = INDEXES.get(root) or family.get("venue")
    require(venue and (kind == "index" or family["depth"] > 0), "unsupported_family")
    require(
        c["root"] == root
        and c["venue"] == d["exchange"] == venue
        and c["currency"] == d["currency"] == "USD"
        and c["local"] == d["local"]
        and c["symbol"] == d["symbol"]
        and c["class"] == d["class"]
        and d["type"] == ("FUT" if kind == "future" else "IND")
        and not d.get("combo")
        and c["series"] == "standard",
        "different_product",
    )
    require(
        c["evidence"]
        and c["calendar"]
        and c["source"] == venue
        and c["rule"]
        and d["rule"] == c["rule"],
        "missing_market_rule",
    )
    require(type(d["con_id"]) is int and 0 < d["con_id"] < 2**31, "invalid_conid")
    require(
        time_ns(c["published_ns"]) <= time_ns(c["received_ns"]) <= time_ns(now)
        and time_ns(d["received_ns"]) <= now < time_ns(c["review_ns"]),
        "stale_reference",
    )
    ticks = tuple(Tick(**v) for v in c["ticks"])
    require(
        ticks and any(t.step == amount(d["tick_hint"], positive=True) for t in ticks),
        "tick_conflict",
    )
    extra: dict[str, Any] = {}
    name = root
    if kind == "future":
        require(
            d["symbol"] in family.get("symbols", [family["symbol"]])
            and d["class"] == family["class"]
            and amount(d["point"], positive=True) == amount(c["point"], positive=True),
            "wrong_future",
        )
        end = at_zone(c["last_trade_ns"], c["zone"])
        require(
            (d["last_date"], d["month"], d["expiration"])
            == (
                end.strftime("%Y%m%d"),
                c["month"],
                date.fromisoformat(c["expiration"]).strftime("%Y%m%d"),
            )
            and d["zone"] in {c["zone"], *c.get("zone_aliases", [])}
            and d["last_time"] == end.strftime("%H:%M:%S"),
            "calendar_mismatch",
        )
        require(
            c["session_start_ns"] < c["last_trade_ns"] <= c["session_end_ns"]
            and c["trading_day"] == end.date().isoformat()
            and not c["closed"]
            and c["final_settlement_ns"] >= c["last_trade_ns"],
            "closed_session",
        )
        require(
            c["settlement"] == "cash"
            or (
                c["settlement"] == "physical"
                and c.get("delivery_ns")
                and (c.get("notice_ns") or c.get("broker_close_ns"))
            ),
            "delivery_unverified",
        )
        if family["model"] == "rate3m":
            start = date.fromisoformat(c["reference_start"])
            finish = date.fromisoformat(c["reference_end"])
            require(
                80 <= (finish - start).days <= 100
                and start.month % 3 == 0
                and finish.month % 3 == 0
                and abs((end.date() - finish).days) <= 7,
                "wrong_reference_period",
            )
        name = f"{root}-{d['last_date']}"
        extra = dict(
            month=c["month"],
            expiration=c["expiration"],
            last_trade_ns=c["last_trade_ns"],
            notice_ns=c.get("notice_ns"),
            delivery_ns=c.get("delivery_ns"),
            broker_close_ns=c.get("broker_close_ns"),
            buffer_ns=c["buffer_ns"],
            roll_ns=c["roll_ns"],
            reference_start=c.get("reference_start", ""),
            multiplier=c["point"],
            final_settlement_ns=c["final_settlement_ns"],
        )
        require(c["valid_from"] <= c["roll_ns"] <= c["last_trade_ns"], "invalid_roll")
    else:
        require(d["symbol"] == root and not d["last_date"], "wrong_index")
    identity = str(d["con_id"])
    version = fingerprint(
        {"broker": {k: v for k, v in d.items() if k != "received_ns"}, "exchange": c}
    )
    return ContractSpec(
        asset=kind,
        underlying_id=f"US.{kind.upper()}.{venue}.{root}",
        root=root,
        contract_id=f"ibkr.{identity}",
        name=name,
        source="ibkr",
        source_id=identity,
        original=d["local"],
        venue=venue,
        currency=c["currency"],
        calendar=c["calendar"],
        zone=c["zone"],
        valid_from=c["valid_from"],
        valid_until=min(c["valid_until"], c["review_ns"]),
        known_ns=c["published_ns"],
        received_ns=max(d["received_ns"], c["received_ns"]),
        revision_ns=c["revision_ns"],
        evidence=version,
        settlement=c["settlement"],
        unit=c["unit"],
        scale=c["scale"],
        step=c["step"],
        ticks=ticks,
        aliases=(d["symbol"],),
        trading_class=d["class"],
        series=c["series"],
        listing_since=c["listing_since"],
        **extra,
    )


def discover(
    catalog: ContractCatalog,
    root: str,
    responses: list[dict],
    calendars: list[dict],
    now: int,
):
    """Store only an unambiguous batch. Reject individual failures, never choose the first hit."""
    require(len(responses) <= 4096 and len(calendars) <= 4096, "discovery_size")
    failed: dict[str, str] = {}
    valid: list[tuple[ContractSpec, dict]] = []

    def reject(row, reason):
        key = fingerprint(row)
        failed[key] = reason
        catalog.quarantine("ibkr", key, now, reason, row)

    for raw in responses:
        try:
            matching = [
                c
                for c in calendars
                if c.get("root") == root
                and c.get("local") == raw.get("local")
                and c["revision_ns"] <= now
                and c["received_ns"] <= now
            ]
            require(matching, "missing_session")
            revision = max(c["revision_ns"] for c in matching)
            exact = [c for c in matching if c["revision_ns"] == revision]
            require(len(exact) == 1, "ambiguous_session")
            valid.append((verified(root, raw, exact[0], now), raw))
        except Unverified as exc:
            reject(raw, str(exc))
        except (KeyError, ValueError, TypeError, ZoneInfoNotFoundError, OverflowError):
            reject(raw, "invalid_details")
    counts = Counter((s.name) for s, _ in valid)
    ids = Counter(s.source_id for s, _ in valid)
    accepted = []
    for s, raw in valid:
        if counts[s.name] != 1 or ids[s.source_id] != 1:
            reject(raw, "ambiguous_details")
            continue
        prior = catalog.find(now, contract_id=s.contract_id)
        if prior and prior[0].evidence == s.evidence:
            accepted.append(prior[0])
            continue
        try:
            catalog.append([s])
            accepted.append(s)
        except Unverified as exc:
            reject(raw, str(exc))
    return accepted, failed
