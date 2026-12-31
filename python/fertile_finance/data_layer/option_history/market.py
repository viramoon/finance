"""Task bindings and verified projections of the canonical option study archive."""

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date
import json
from typing import TypedDict

from ...core.market_protocol import AssetKind, DecimalText
from ...core.research_dataset import ColumnSpec
from .. import ingest_continuity as continuity
from .. import source_plan as plan
from ..history_partitions import canonical
from ..ingest_minutes import session_for
from ..market_binding import Binding, Evidence, Need, _row
from ..demand_storage import Blocked
from . import demands
from .store import DAY, MS, midnight, prior


@dataclass(frozen=True)
class OptionBinding(Binding):
    release_ns: int


def resolve(catalog, part, rule, *, as_of_ns, now_ns, data_only):
    cfg = catalog.sources.options
    if cfg is None:
        raise Blocked("unconfigured")
    root = part.asset.symbol
    if (
        part.asset.kind != "option"
        or part.asset.venue != "OPRA"
        or part.dataset not in demands.PRODUCTS
    ):
        raise Blocked("identity_conflict")
    stream, kind, frequencies = demands.PRODUCTS[part.dataset]
    if (
        part.frequency not in frequencies
        or rule.minimum not in ("1m", "1d")
        or part.frequency == "1d"
        and (
            rule.minimum == "1m" or kind == "ohlc" and not rule.allow_daily_aggregation
        )
    ):
        raise Blocked("insufficient_granularity")
    listed = catalog.option_roots.get(root)
    if listed and not listed[0] <= part.day <= listed[1]:
        raise Blocked("unlisted")
    if not listed and not cfg.all_roots and root not in cfg.focus:
        raise Blocked("unlisted")
    need = Need("thetadata", root, part.day, part.frequency, option_kind=kind)
    alias, series = catalog.sources.grant(need)
    feed = plan.Feed("thetadata", "options", stream)
    candidates = [
        s
        for s in plan.CAPABILITIES
        if s.feed == feed
        and AssetKind.OPTION in s.assets
        and s.mode == "history"
        and "research" in s.purposes
        and s.implemented
    ]
    if len(candidates) != 1:
        raise Blocked("ambiguous_source")
    spec = candidates[0]
    if (rule.basis and rule.basis != spec.basis) or rule.volume not in (
        "any",
        spec.volume,
    ):
        raise Blocked("basis_conflict")
    request = plan.Request(
        root,
        AssetKind.OPTION,
        part.day,
        part.day,
        as_of_ns,
        feed=feed,
        basis=spec.basis,
        volume="any" if spec.volume == "unknown" else spec.volume,
        channel=spec.channel,
        frequency=spec.frequency,
        hours=spec.hours,
    )
    grants = [
        g
        for g in catalog.access
        if g.feed == feed and g.policy.license_id == series.license
    ]
    if len(grants) != 1:
        raise Blocked("ambiguous_source" if grants else "permission")
    access = grants[0]
    if (
        not access.configured
        or access.synthetic
        or not access.permits(request, now_ns)
        or not access.policy.allows_target(
            "cross_device" if data_only else "hosted_colab", at_ns=now_ns
        )
    ):
        raise Blocked("permission")
    return OptionBinding(
        part,
        need,
        alias,
        series,
        access,
        cfg.projection_version(),
        spec.volume,
        max(session_for(part.day).closes, demands.bounds(cfg, part.day, root, kind)[2]),
    )


def due(binding):
    return binding.release_ns


def read(sources, b, now_ns):
    if now_ns < due(b):
        raise Blocked("as_of")
    result = sources.resolve(b.need, None, now_ns)
    if result is None and b.need.option_kind in ("chain", "oi"):
        from . import daily_evidence

        return daily_evidence.read(sources, b)
    return result


def queue(sources, b, demand, now_ns, expires_ns):
    if "backfill" not in b.access.operations or not b.access.policy.allows_target(
        "local", at_ns=now_ns
    ):
        raise Blocked("permission")
    expires = min(expires_ns, b.access.policy.expires_at_ns or expires_ns)
    demands.register(
        sources.base,
        sources.options,
        demand,
        b.need.day,
        b.need.symbol,
        b.need.option_kind,
        now_ns,
        expires,
    )


def release(base, task):
    demands.release(base, task)


def _payload(kind, row, day):
    """Select exactly the requested observation, even from shared contract/pair rows."""
    if kind == "chain":
        return session_for(day).closes, row["available_ns"], kind, {"quoted": True}
    if kind == "oi":
        if row["oi"] is None:
            return None
        if (
            type(row["oi"]) is not int
            or row["oi"] < 0
            or not 0 <= row["publication_ms"] < DAY
        ):
            raise Blocked("invalid")
        return (
            midnight(day) + row["publication_ms"] * MS,
            row["oi_ns"],
            kind,
            dict(
                open_interest=str(row["oi"]),
                business_date=str(prior(day)),
                publication_ms=row["publication_ms"],
            ),
        )
    body = row["body" if kind == "minute" else kind]
    if body is None:
        return None
    payload = json.loads(body)
    available = int(payload.pop("available_ns"))
    if kind == "strict":
        ms = row["ms"]
        if (
            row["disputed"]
            or "quote_ms" not in payload
            or not 0 <= payload["quote_ms"] < ms
        ):
            raise Blocked("partial_coverage")
        for field in ("price", "size", "bid", "ask"):
            if DecimalText(payload[field]).decimal < 0:
                raise Blocked("invalid")
        fields = ("seq", "exchange", "condition")
        payload.update({k: row[k] for k in fields})
        identifier = ":".join(str(row[k]) for k in fields)
    else:
        ms = payload["ms"]
        if (
            payload["source"] != kind
            or kind == "minute"
            and ms != row["ms"]
            or payload["spot_ms"] is not None
            and not 0 <= payload["spot_ms"] <= ms
        ):
            raise Blocked("invalid")
        for field, value in payload.items():
            if field not in ("source", "ms", "spot_ms") and value is not None:
                DecimalText(value)
        if payload.get("gamma") is None:
            raise Blocked("partial_coverage")
        identifier = kind
    if type(ms) is not int or not 0 <= ms < DAY:
        raise Blocked("invalid")
    return midnight(day) + ms * MS, available, identifier, payload


def native_evidence(index, record, need, leaves):
    """Count the authenticated rows in every native leaf, including empty slices."""
    kind = need.option_kind
    table = {
        "chain": "quoted_contracts",
        "oi": "contracts",
        "eod": "contracts",
        "minute": "greeks",
        "strict": "pairs",
    }[kind]
    starts = [leaf["lo"] for leaf in leaves]
    expected = [leaf["rows"] for leaf in leaves]
    total = sum(expected)

    def values():
        counts = [0] * len(leaves)
        for item in continuity.read(index, *need.target, record=record):
            if kind == "strict" and item["table"] == "rejected_history":
                if _row("study", "rejected_history", item["values"])["kind"] == kind:
                    raise Blocked("partial_coverage")
            if item["table"] != table:
                continue
            row = _row("study", table, item["values"])
            if (
                (row["day"], row["root"]) != need.target
                or date.fromisoformat(row["expiry"]) < need.day
                or row["right"] not in ("C", "P")
                or type(row["strike"]) is not int
                or not 0 < row["strike"] <= 10**11
            ):
                raise Blocked("invalid")
            try:
                result = _payload(kind, row, need.day)
            except Blocked:
                raise
            except (TypeError, KeyError, ValueError) as exc:
                raise Blocked("invalid") from exc
            if result is None:
                continue
            event, available, identifier, payload = result
            offset = 0 if kind in ("oi", "eod", "chain") else row["ms"]
            pos = bisect_right(starts, offset) - 1
            if (
                pos < 0
                or offset >= leaves[pos]["hi"]
                or type(available) is not int
                or not event <= available <= leaves[pos]["completed_ns"]
            ):
                raise Blocked("invalid")
            counts[pos] += 1
            strike = row["strike"]
            yield dict(
                expiry=row["expiry"],
                strike=f"{strike // 1000}.{strike % 1000:03d}",
                right=row["right"],
                event=event,
                available_ns=available,
                record_id=identifier,
                payload=payload,
            )
        if counts != expected:
            raise Blocked("invalid")

    return Evidence(
        dict(
            asset="option",
            status="collected" if total else "empty",
            observed=total,
            slices=len(leaves),
            first_available_ns=max(leaf["completed_ns"] for leaf in leaves),
        ),
        values(),
    )


class Publication(TypedDict):
    columns: tuple[ColumnSpec, ...]
    primary_key: tuple[str, ...]


def publication(binding) -> Publication:
    if binding.need.option_kind == "ohlc":
        raise ValueError("OHLC requires the bar schema")
    columns = (
        "instrument_id",
        "listing_root",
        "timezone",
        "calendar",
        "adjustment_basis",
        "corporate_action_revision",
        "exchange_ts_ns",
        "first_available_ts_ns",
        "recorded_ts_ns",
        "record_id",
        "payload_json",
    )
    return Publication(
        columns=tuple(
            ColumnSpec(k, "utc_ns" if k.endswith("_ts_ns") else "string")
            for k in columns
        ),
        primary_key=("instrument_id", "exchange_ts_ns", "record_id"),
    )


def rows(binding, evidence, cutoff_ns):
    meta = evidence.metadata
    if meta["first_available_ns"] > cutoff_ns:
        raise Blocked("as_of")
    if not meta["observed"]:
        raise Blocked("no_observations")
    if meta["status"] != "collected" or not meta["slices"]:
        raise Blocked("partial_coverage")
    asset = binding.part.asset
    observed = 0
    for row in evidence.rows:
        available = row["available_ns"]
        if not row["event"] <= available <= cutoff_ns:
            raise Blocked("as_of")
        contract = {k: row[k] for k in ("expiry", "strike", "right")}
        observed += 1
        yield dict(
            instrument_id=":".join((asset.id, *contract.values())),
            listing_root=asset.symbol,
            timezone="America/New_York",
            calendar="XNYS",
            adjustment_basis=binding.series.basis,
            corporate_action_revision=binding.definition,
            exchange_ts_ns=row["event"],
            first_available_ts_ns=available,
            recorded_ts_ns=available,
            record_id=row["record_id"],
            payload_json=canonical(
                dict(contract, stream=binding.access.feed.stream, **row["payload"])
            ).decode(),
        )
    if observed != meta["observed"]:
        raise Blocked("partial_coverage")
