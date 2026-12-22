"""Review a time-bounded, licensed projection of the existing history inventory."""

from collections.abc import Callable, Iterable
from datetime import date
from itertools import chain

from ..core.epoch import unix_nanos
from ..core.market_protocol import U64Text
from ..core.research_plan import check_digest, check_int, digest, encode
from ..data_layer.history_archive import MAX_PARTITION, Receipt
from ..data_layer.history_partitions import (
    HOT_SESSIONS,
    INSTRUMENT,
    MINUTE,
    TOKEN,
    VERSION,
    Partition,
    Series,
    Session,
    sessions,
)


def _fields(row: dict, names: str):
    if not isinstance(row, dict) or set(row) != set(names.split()):
        raise ValueError("invalid inventory fields")


def _list(rows, limit: int):
    if not isinstance(rows, list) or len(rows) > limit:
        raise ValueError("invalid inventory size")
    return rows


def _day(value: str) -> date:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("invalid effective date")
    return date.fromisoformat(value)


def _clock(stamp: str) -> int:
    return unix_nanos(U64Text(stamp).integer)


def _ref(value: str) -> str:
    if not isinstance(value, str) or not TOKEN.fullmatch(value):
        raise ValueError("invalid inventory reference")
    return value


def _check_revision(manifest: dict, previous: dict | None):
    _fields(manifest, "schema revision previous as_of_ns start end assets links series")
    if manifest["schema"] != "fertile.finance/coverage/v1":
        raise ValueError("unknown coverage protocol")
    n = manifest["revision"]
    check_int(n, low=1, high=2**31 - 1)
    if n == 1:
        if previous is not None or manifest["previous"] is not None:
            raise ValueError("unexpected parent")
        return
    if not previous:
        raise ValueError("missing inventory parent")
    check_int(previous["revision"], low=1, high=2**31 - 1)
    if (
        previous["schema"] != manifest["schema"]
        or manifest["previous"] != digest(encode(previous))
        or previous["revision"] != n - 1
        or _clock(previous["as_of_ns"]) > _clock(manifest["as_of_ns"])
    ):
        raise ValueError("inventory chain mismatch")
    # A new window can omit old partition receipts, never historical names,
    # exits or component changes. Correct old assertions with a new vintage.
    old_assets = {a["id"]: a for a in previous["assets"]}
    assets = {a["id"]: a for a in manifest["assets"]}
    if not old_assets.keys() <= assets.keys():
        raise ValueError("lost historical constituent")
    for key, old in old_assets.items():
        new = assets[key]
        if dict(new, history=new["history"][: len(old["history"])]) != old:
            raise ValueError("rewritten reference history")
    if manifest["links"][: len(previous["links"])] != previous["links"]:
        raise ValueError("rewritten relationship history")


def _roster(items: list[dict]) -> dict[str, dict]:
    assets = {}
    for item in _list(items, 50_000):
        _fields(item, "id asset_kind market calendar industry history")
        key = _ref(item["id"])
        _ref(item["industry"])
        _ref(item["market"])
        if (
            key in assets
            or item["calendar"] != "XNYS"
            or item["asset_kind"] not in ("stock", "etf", "index", "option", "future")
        ):
            raise ValueError("unsupported or duplicate asset")
        prior = date.min
        active = False
        for event in _list(item["history"], 1_000):
            _fields(event, "action instrument effective available_ns")
            action = event["action"]
            day = _day(event["effective"])
            _clock(event["available_ns"])
            if (
                day <= prior
                or action not in ("list", "rename", "corporate_action", "delist")
                or (action == "list") == active
            ):
                raise ValueError("inconsistent listing history")
            active = action != "delist"
            symbol = event["instrument"]
            if active:
                if not isinstance(symbol, str) or not INSTRUMENT.fullmatch(symbol):
                    raise ValueError("invalid instrument identity")
            elif symbol is not None:
                raise ValueError("unexpected delisting identifier")
            prior = day
        if not item["history"]:
            raise ValueError("empty listing history")
        assets[key] = item
    if not assets:
        raise ValueError("empty roster")
    return assets


def instrument_at(item: dict, day: Session) -> str | None:
    """Use only listings effective and first visible by this session's close."""
    return next(
        (
            change["instrument"]
            for change in reversed(item["history"])
            if _day(change["effective"]) <= day.day
            and _clock(change["available_ns"]) <= day.closes
        ),
        None,
    )


def relationships_at(
    links: list[dict], assets: dict[str, dict], day: Session | None
) -> list[tuple]:
    """Retain direct/proxy distinction and never infer a tradable instrument."""
    current = {}
    seen = set()
    for link in _list(links, 200_000):
        _fields(link, "kind source target active effective available_ns")
        a, b, kind = link["source"], link["target"], link["kind"]
        effective = _day(link["effective"])
        when = _clock(link["available_ns"])
        identity = a, b, kind
        if (
            a == b
            or a not in assets
            or b not in assets
            or kind not in ("direct", "proxy", "member")
            or type(link["active"]) is not bool
            or (identity, effective) in seen
        ):
            raise ValueError("invalid asset relationship")
        seen.add((identity, effective))
        if day and effective <= day.day and when <= day.closes:
            if identity not in current or current[identity][0] < effective:
                current[identity] = effective, link["active"]
    if not day or not current:
        return []
    listed = {key for key, asset in assets.items() if instrument_at(asset, day)}
    return sorted(
        key
        for key, (_, active) in current.items()
        if active and key[0] in listed and key[1] in listed
    )


def _series(item: dict) -> Series:
    _fields(item, "asset source product channel license version basis receipts")
    series = Series(
        _ref(item["source"]),
        _ref(item["product"]),
        _ref(item["channel"]),
        _ref(item["license"]),
        item["version"],
        None,
        item["basis"],
    )
    if (
        series.channel not in HOT_SESSIONS
        or not isinstance(series.version, str)
        or not VERSION.fullmatch(series.version)
        or series.basis
        not in ("raw_unadjusted", "native", "split_adjusted", "raw_split_free_reviewed")
    ):
        raise ValueError("unsupported inventory series")
    return series


def _receipt(row: dict) -> Receipt:
    _fields(row, "key sha256 size rows available")
    receipt = Receipt(**row)
    check_digest(receipt.key)
    check_digest(receipt.sha256)
    check_int(receipt.size, low=1, high=MAX_PARTITION)
    check_int(receipt.rows, low=1, high=2**31 - 1)
    unix_nanos(receipt.available)
    return receipt


def _witnesses(
    manifest: dict, previous: dict | None, ancestors: Iterable[dict]
) -> dict[str, str]:
    """Rebuild immutable commitments from the pinned chain, even across gaps."""
    known: dict[str, str] = {}
    newer = manifest
    if previous is None:
        _check_revision(manifest, None)
        if any(True for _ in ancestors):
            raise ValueError("unexpected inventory ancestors")
        return known
    for older in chain((previous,), ancestors):
        _check_revision(newer, older)
        seen = set()
        for entry in _list(older["series"], 100_000):
            stable = _ref(entry["asset"])
            for raw in _list(entry["receipts"], 366):
                key = _receipt(raw).key
                witness = digest(encode([stable, raw]))
                if key in seen or known.setdefault(key, witness) != witness:
                    raise ValueError("conflicting historical partition")
                seen.add(key)
        newer = older
    _check_revision(newer, None)
    return known


def _allowed(grant: dict, scope: str, now_ns: int) -> bool:
    _fields(grant, "record_local derive_non_display cross_device hosted expires_ns")
    if not all(type(grant[k]) is bool for k in grant if k != "expires_ns"):
        raise ValueError("invalid rights")
    return (
        now_ns < _clock(grant["expires_ns"])
        and grant["record_local"]
        and grant["derive_non_display"]
        and (scope == "local" or grant["cross_device"])
        and (scope != "hosted" or grant["hosted"])
    )


def check_approval(approval: dict, now_ns: int, *, transfer: bool = False) -> str:
    """Preflight the locally reviewed digest and rights before reading a remote."""
    unix_nanos(now_ns)
    _fields(approval, "manifest_sha256 grants scope")
    scope = approval["scope"]
    grants = approval["grants"]
    if scope not in ("local", "cross_device", "hosted") or not isinstance(grants, dict):
        raise PermissionError("invalid permission scope")
    if transfer and (scope != "cross_device" or not grants):
        raise PermissionError("expected explicit inter-device metadata approval")
    for identity, grant in grants.items():
        check_digest(identity)
        if not _allowed(grant, scope, now_ns) and transfer:
            raise PermissionError("unapproved metadata use")
    return check_digest(approval["manifest_sha256"])


def inspect_inventory(
    manifest: dict,
    approval: dict,
    *,
    now_ns: int,
    previous: dict | None = None,
    ancestors: Iterable[dict] = (),
    verify_object: Callable[[Partition, Receipt, str], bool] | None = None,
) -> dict:
    """Compare reviewed history receipts with the XNYS sessions due in this shard.

    The caller supplies local policy, never copied from the manifest. Only
    verified, visible objects count. Details remain in the protected process.
    """
    key = digest(encode(manifest))
    if check_approval(approval, now_ns) != key:
        raise PermissionError("no matching local permission")
    scope = approval["scope"]
    prior = _witnesses(manifest, previous, ancestors)
    start, end = _day(manifest["start"]), _day(manifest["end"])
    as_of = _clock(manifest["as_of_ns"])
    if as_of > now_ns or not 0 <= (end - start).days <= 366:
        raise ValueError("invalid coverage window")
    days = sessions(start, end, allow_empty=True)
    window = [d for d in days if d.closes <= as_of]
    assets = _roster(manifest["assets"])
    active = relationships_at(manifest["links"], assets, window[-1] if window else None)
    seen_series = set()
    expected = {}
    reports = {}
    issues = set()
    candidates = {}
    gaps = {}
    ownership = {}
    entries = _list(manifest["series"], 100_000)
    if len(entries) * len(window) > 300_000:
        raise ValueError("split coverage into smaller shards")
    for entry in entries:
        series = _series(entry)
        stream = series.identity
        stable = entry["asset"]
        if stable not in assets or (stable, stream) in seen_series:
            raise ValueError("unknown or duplicate series")
        seen_series.add((stable, stream))
        grant = approval["grants"].get(stream)
        allowed = grant is not None and _allowed(grant, scope, now_ns)
        if not allowed:
            issues.add("permission")
        if series.channel.startswith("option.") != (
            assets[stable]["asset_kind"] == "option"
        ):
            raise ValueError("inconsistent asset class")
        parts = {}
        for day in window:
            instrument = instrument_at(assets[stable], day)
            if instrument is None:
                continue
            identity = day.day, instrument
            if ownership.setdefault(identity, stable) != stable:
                raise ValueError("ambiguous instrument on session")
            part = Partition(series, instrument, day)
            partition_key = part.key
            if partition_key in expected:
                raise ValueError("duplicate inventory partition")
            parts[partition_key] = part
            expected[partition_key] = (stable, day.day.isoformat(), stream)
            if not allowed:
                gaps[partition_key] = "permission"
        for raw in _list(entry["receipts"], 366):
            item = _receipt(raw)
            if item.key not in parts or item.key in candidates:
                raise ValueError("unknown, duplicate or inconsistent receipt")
            candidates[item.key] = parts[item.key], item, allowed
    if set(assets) - {stable for stable, _ in seen_series}:
        issues.add("untracked")
    # Check all commitments before opening even the first Parquet object.
    for name in candidates.keys() & prior.keys():
        if prior[name] != digest(
            encode([expected[name][0], vars(candidates[name][1])])
        ):
            raise ValueError("a corrected partition requires a new series version")
    for name, (part, receipt, allowed) in candidates.items():
        if not allowed:
            continue
        if receipt.available > as_of:
            gaps[name] = "not_visible"
            continue
        if part.series.channel.startswith("bars."):
            count = (
                (part.session.closes - part.session.opens) // MINUTE
                if part.series.channel == "bars.1m"
                else 1
            )
            if receipt.rows != count or receipt.available < part.session.closes:
                gaps[name] = "incomplete"
                continue
        else:
            issues.add("option_scope")
        kind = assets[expected[name][0]]["asset_kind"]
        if verify_object is None or not verify_object(part, receipt, kind):
            gaps[name] = "unverified"
            continue
        reports[name] = receipt.sha256
    for name in expected.keys() - candidates.keys():
        gaps.setdefault(name, "missing")
    issues.update(gaps.values())
    if not expected:
        issues.add("no_observation")
    return {
        "revision": manifest["revision"],
        "as_of_ns": manifest["as_of_ns"],
        "summary_ref": key,
        "expected": len(expected),
        "verified": len(reports),
        "added": sorted(reports.keys() - prior.keys()),
        "gaps": [
            dict(
                key=k,
                asset=expected[k][0],
                session=expected[k][1],
                series=expected[k][2],
                reason=gaps[k],
            )
            for k in sorted(gaps)
        ],
        "active_links": active,
        "issues": sorted(issues),
    }
