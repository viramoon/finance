"""Point-in-time, offline checks. No broker or subscription owner is started here."""

from bisect import bisect_left
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, timedelta
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from itertools import groupby

from ..core.epoch import unix_nanos
from ..core.market_protocol import AssetKind, BarClosed, DecimalText, Event, U64Text
from ..core.research_plan import check_digest, check_int, digest, encode
from ..data_layer.history_partitions import MINUTE, Session, document, sessions
from ..data_layer.option_history.analysis import valid_book
from ..data_layer.option_history.restore import _native
from ..data_layer.option_history.rows import CORRECTIONS
from ..data_layer.option_history.store import ALIASES

# Keep the whole sum of products of two 28-digit protocol numbers, including
# widely different scales. Round only the final division, never each minute.
_CONTEXT = Context(prec=128, rounding=ROUND_HALF_EVEN)


def _buckets(start: date, end: date, period: int | str):
    if not 0 <= (end - start).days <= 366:
        raise ValueError("expected a bounded session range")
    if type(period) is int:
        check_int(period, low=1, high=390)
        for day in sessions(start, end, allow_empty=True):
            for left in range(day.opens, day.closes, period * MINUTE):
                yield [Session(day.day, left, min(left + period * MINUTE, day.closes))]
        return
    if period not in ("day", "week", "month"):
        raise ValueError("unsupported calendar period")

    def key(d: Session):
        if period == "week":
            return d.day.isocalendar()[:2]
        if period == "month":
            return d.day.year, d.day.month
        return d.day

    # A partial edge week/month must not pass as a complete period. Include
    # neighboring sessions when deciding where a calendar bucket really ends.
    first = max(date(1970, 1, 1), start - timedelta(days=31))
    last = min(date(2100, 12, 31), end + timedelta(days=31))
    for _, group in groupby(sessions(first, last), key):
        bucket = list(group)
        if start <= bucket[0].day and bucket[-1].day <= end:
            yield bucket


def _ohlcv(rows: list[BarClosed], amounts: list[Decimal | None], index: bool):
    volume = None
    vwap = None
    basis = "unavailable"
    with localcontext(_CONTEXT):
        if not index:
            quantity = sum((r.volume.decimal for r in rows), start=Decimal(0))
            volume = format(quantity, "f")
            if quantity:
                if all(v is not None for v in amounts):
                    value = sum(v for v in amounts if v is not None) / quantity
                    basis = "turnover"
                else:
                    value = sum(
                        (r.high.decimal + r.low.decimal + r.close.decimal)
                        * r.volume.decimal
                        for r in rows
                    ) / (3 * quantity)
                    basis = "estimated_hlc3"
                vwap = format(value.quantize(Decimal("1e-16")), "f")
    return {
        "open": str(rows[0].open),
        "high": str(max(rows, key=lambda r: r.high.decimal).high),
        "low": str(min(rows, key=lambda r: r.low.decimal).low),
        "close": str(rows[-1].close),
        "volume": volume,
        "vwap": vwap,
        "vwap_basis": basis,
    }


def resample(
    events: Iterable[Event],
    start: date,
    end: date,
    *,
    as_of_ns: int,
    period: int | str,
    turnover: Mapping[int, tuple[str, int]] | None = None,
    empty_minutes: Mapping[int, int] | None = None,
) -> list[dict]:
    """Aggregate F1 bars from a single approved vintage, never patched future data.

    turnover maps close to (notional, first available ns). empty_minutes maps
    a provider-confirmed non-trading minute close to its first available ns.
    """
    unix_nanos(as_of_ns)
    buckets = list(_buckets(start, end, period))
    trading = sessions(start, end, allow_empty=True)
    closes_at = [d.closes for d in trading]
    latest: dict[int, tuple[int, Event]] = {}
    seen: dict[int, tuple[BarClosed, int, Decimal | None]] = {}
    identity = None
    index = False
    for event in events:
        visible = unix_nanos(event.first_available_ts.integer)
        if visible > as_of_ns:
            continue
        bar = event.payload
        if (
            event.channel != "bars.1m"
            or not isinstance(bar, BarClosed)
            or event.exchange_ts is None
            or event.asset_kind
            not in (
                AssetKind.STOCK,
                AssetKind.ETF,
                AssetKind.INDEX,
                AssetKind.OPTION,
                AssetKind.FUTURE,
            )
        ):
            raise ValueError("expected one closed-minute F1 stream")
        close = unix_nanos(event.exchange_ts.integer)
        key = event.stream_key, event.license, event.asset_kind, event.venue
        if (
            (identity is not None and key != identity)
            or close != bar.open_ts.integer + MINUTE
            or close % MINUTE
            or close in seen
            or not close <= event.receive_ts.integer <= visible
        ):
            raise ValueError("mixed, duplicate or mistimed minutes")
        session = bisect_left(closes_at, close)
        if session < len(trading) and trading[session].opens < close:
            prior = latest.get(session)
            if prior is not None:
                last, before = prior
                distance = (close - last) // MINUTE
                if distance == 1:
                    event.validate_successor(before)
                elif (
                    event.epoch != before.epoch
                    or not 0 < event.seq.integer - before.seq.integer <= distance
                ):
                    # Sparse streams can number either visible events or all
                    # minute slots. Neither permits a reset or a repeated id.
                    raise ValueError("inconsistent sparse minute sequence")
            latest[session] = close, event
        identity, index = key, event.asset_kind == AssetKind.INDEX
        amount = None
        if turnover and close in turnover:
            raw, at = turnover[close]
            if unix_nanos(at) < close or index:
                raise ValueError("invalid turnover clock or index turnover")
            if at <= as_of_ns:
                amount = DecimalText(raw).decimal
                with localcontext(_CONTEXT):
                    if not (
                        bar.low.decimal * bar.volume.decimal
                        <= amount
                        <= bar.high.decimal * bar.volume.decimal
                    ):
                        raise ValueError("turnover inconsistent with minute")
                visible = max(visible, at)
        seen[close] = bar, visible, amount

    empty = {}
    for close, at in (empty_minutes or {}).items():
        if unix_nanos(close) % MINUTE or unix_nanos(at) < close:
            raise ValueError("invalid confirmed empty minute")
        if at <= as_of_ns:
            if close in seen or index:
                raise ValueError("conflicting empty-minute evidence")
            empty[close] = at

    output = []
    for group in buckets:
        if group[-1].closes > as_of_ns:
            continue
        closes = [
            t for s in group for t in range(s.opens + MINUTE, s.closes + 1, MINUTE)
        ]
        covered = [seen[t] for t in closes if t in seen]
        confirmed = [empty[t] for t in closes if t in empty]
        gaps = len(closes) - len(covered) - len(confirmed)
        # A missing print is not a zero. Never derive an opening or closing
        # observation from an incomplete prefix or a partially sampled tape.
        output.append(
            {
                "open_ns": str(group[0].opens),
                "close_ns": str(group[-1].closes),
                "minutes": len(covered),
                "no_trade": len(confirmed),
                "missing": gaps,
                "available_ns": None
                if gaps
                else str(max([t for _, t, _ in covered] + confirmed)),
                "bar": _ohlcv(
                    [r for r, _, _ in covered], [v for _, _, v in covered], index
                )
                if covered and not gaps
                else None,
            }
        )
    return output


def inspect_print(row: dict, day: Session, *, symbol: str, license_id: str) -> tuple:
    """Validate a visible native archive row and classify its prior book."""
    trade = row["payload"]
    root = trade["root"]
    if (
        (row["source"], row["product"], row["channel"], row["license"])
        != ("thetadata", "options", "option.trade_quote", license_id)
        or row["instrument_id"] != symbol
        or ALIASES.get(root, root) != symbol
    ):
        raise ValueError("different native option stream")
    # Reuse ingestion's canonical identity, delivery order, bid/ask and
    # timestamp checks. A reset or disconnect does not supply missing data.
    with localcontext(_CONTEXT):
        key, sample = _native(row, day.day, root)
    identity = root, key
    ms = key[0]
    correction = key[-1] in CORRECTIONS
    if trade["correction"] is not correction:
        raise ValueError("inconsistent correction flag")
    book = trade["quote_status"]
    if book == "missing":
        if any(
            trade[k] is not None
            for k in ("bid", "ask", "bid_size", "ask_size", "quote_ts")
        ):
            raise ValueError("inferred missing book")
        return identity, "correction" if correction else "missing", None
    if (book == "incomplete") != (
        trade["bid_size"] is None or trade["ask_size"] is None
    ):
        raise ValueError("inconsistent book size evidence")
    if correction:
        return identity, "correction", None
    if "quote_order" not in sample:
        return identity, "order_unknown", None
    if (
        type(trade["quote_order"]) is not int
        or type(trade["trade_order"]) is not int
        or not 0
        < U64Text(sample["stream_start_ns"]).integer
        <= int(trade["received_ns"])
    ):
        raise ValueError("unproven capture session")
    quote_ms = sample["quote_ms"]
    if type(quote_ms) is not int:
        raise ValueError("invalid quote time")
    if book == "incomplete":
        reason = "incomplete"
    elif valid_book(sample, ms):
        reason = "paired"
    else:
        reason = "stale" if sample["side"] == "stale" else "invalid_quote"
    return identity, reason, ms - quote_ms


def audit_prints(
    frames: Iterable[dict],
    day: Session,
    *,
    symbol: str,
    license_id: str,
    as_of_ns: int,
    interruptions: int | None,
) -> dict:
    """Recheck the capture order of native trade/quote evidence, not an NBBO tape."""
    unix_nanos(as_of_ns)
    if interruptions is not None:
        check_int(interruptions, low=0, high=2**63 - 1)
    seen = {}
    findings: dict[str, int] = defaultdict(int)
    oldest = None
    for row in frames:
        if unix_nanos(U64Text(row["first_available_ts"]).integer) > as_of_ns:
            continue
        identity, reason, age = inspect_print(
            row, day, symbol=symbol, license_id=license_id
        )
        signature = digest(encode(row))
        if identity in seen:
            if seen[identity] != signature:
                raise ValueError("conflicting option evidence")
            findings["duplicate"] += 1
            continue
        seen[identity] = signature
        if age is not None:
            oldest = age if oldest is None else max(age, oldest)
        findings[reason] += 1
    return {
        "trades": len(seen),
        "classification": dict(findings),
        "oldest_quote_ms": oldest,
        "interruptions": interruptions,
        "continuous_quotes": "unverified",
    }


def seat_plan(
    *,
    ceiling: int,
    external: int,
    reserve: int,
    requests: Iterable[tuple[int, str]],
    active: Iterable[int],
    cooldown: Mapping[int, int],
    as_of_ns: int,
    retry_ns: int,
    single_owner: bool,
    rotation: int = 0,
) -> dict:
    """Preview only. The existing scheduler must confirm cancellation before reuse."""
    for n in (ceiling, external, reserve, rotation):
        check_int(n, low=0, high=2**31 - 1)
    unix_nanos(as_of_ns)
    unix_nanos(retry_ns)
    current = set()
    for c in active:
        check_int(c, low=1, high=2**31 - 1)
        current.add(c)
    for c, until in cooldown.items():
        check_int(c, low=1, high=2**31 - 1)
        unix_nanos(until)
    priorities = ("holding", "reference", "fixed", "dynamic", "candidate")
    ranks: dict[int, int] = {}
    for contract, pool in requests:
        check_int(contract, low=1, high=2**31 - 1)
        rank = priorities.index(pool)
        ranks[contract] = min(rank, ranks.get(contract, rank))
    capacity = max(0, ceiling - external - reserve)
    protected = {c for c, rank in ranks.items() if rank < 2}
    order: list[int] = []
    for rank in range(len(priorities)):
        pool = sorted(c for c, r in ranks.items() if r == rank)
        if rank >= 3 and pool:
            offset = rotation % len(pool)
            pool = pool[offset:] + pool[:offset]
        order.extend(pool)
    desired = [
        c
        for c in order
        if c in current or c in protected or cooldown.get(c, 0) <= as_of_ns
    ][:capacity]
    missing = protected - set(desired)
    blocked = (
        single_owner is not True
        or retry_ns > as_of_ns
        or external + reserve > ceiling
        or bool(missing)
    )
    keep = current & set(desired)
    # Never spend an unconfirmed cancellation. No ordinary additions during
    # a protection shortfall. The operator can reduce external demand first.
    pending = [c for c in desired if c not in current]
    if any(c in protected and cooldown.get(c, 0) > as_of_ns for c in pending):
        blocked = True
    return {
        "blocked": blocked,
        "keep": sorted(current if blocked else keep),
        "release": [] if blocked else sorted(current - keep),
        "add": [] if blocked else pending[: max(0, capacity - len(current))],
        "protection_gap": sorted(protected - current),
    }


def match_evidence(
    preview: dict,
    binding: dict,
    *,
    data_sha256: str,
    details_sha256: str,
    report_sha256: str,
    report: bytes,
) -> str:
    """Compare a compiled Paper v2 preview to an independently pinned report.

    This check cannot approve a trade, alter a binding or certify authenticity.
    """
    template = document(preview["canonical"].encode())
    meta = preview["strategy"]
    check_digest(data_sha256)
    check_digest(details_sha256)
    check_digest(report_sha256)
    if digest(report) != report_sha256:
        raise ValueError("invalid report bytes")
    if (
        template["apiVersion"] != "fertile.finance/paper-strategy/v2"
        or binding.get("apiVersion") != "fertile.finance/paper-binding/v1"
        or binding.get("kind") != "PaperBinding"
        or set(binding)
        != {
            "apiVersion",
            "kind",
            "id",
            "version",
            "strategy_sha256",
            "instruments",
            "backtest_id",
        }
        or digest(preview["canonical"].encode()) != meta["content_sha256"]
        or (binding["id"], binding["version"], binding["strategy_sha256"])
        != (meta["id"], meta["version"], meta["content_sha256"])
        or (template["metadata"]["id"], template["metadata"]["version"])
        != (meta["id"], meta["version"])
    ):
        return "version_mismatch"
    record = next(
        (
            r
            for r in template["evidence"]["backtests"]
            if r["id"] == binding["backtest_id"]
        ),
        None,
    )
    if record is None:
        return "missing_record"
    if record["instruments"] != binding["instruments"]:
        return "role_mismatch"
    if (
        record["spec_sha256"] != meta["spec_sha256"]
        or record["data_sha256"] != data_sha256
    ):
        return "data_or_spec_mismatch"
    receipt = document(report)
    if (
        set(receipt) != {"strategy_sha256", "run", "details_sha256"}
        or receipt["strategy_sha256"] != meta["content_sha256"]
        or receipt["details_sha256"] != details_sha256
        or encode(receipt["run"]) != encode(record)
        or record["kind"] not in ("historical", "synthetic")
    ):
        return "report_mismatch"
    return record["kind"]
