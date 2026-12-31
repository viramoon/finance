"""Check projected market rows before either publication target can see them."""

from decimal import Decimal
from hashlib import sha256

from ...core.research_plan import encode
from ...data_layer.market_requirements import MINUTE, reference_session
from ...data_layer.task_demands import Blocked


def expected_closes(parts):
    for part in parts:
        session = reference_session(part.day, part.asset.symbol)
        if part.frequency == "1d":
            yield session.closes
        else:
            yield from range(session.opens + MINUTE, session.closes + 1, MINUTE)


def check_bar(row, identity, end, cutoff):
    if (
        row["instrument_id"] != identity
        or row["exchange_ts_ns"] != end
        or not end <= row["first_available_ts_ns"] <= row["recorded_ts_ns"] <= cutoff
        or row["gap_status"] != "bar"
    ):
        raise Blocked("partial_coverage")
    raw = [row[f"{name}_px"] for name in ("open", "high", "low", "close")]
    if any(v is None for v in raw):
        raise Blocked("invalid")
    prices = [Decimal(v) for v in raw]
    volume = row["volume_qty"]
    if any(not p.is_finite() for p in prices) or (
        volume is None and not identity.startswith("index:")
    ):
        raise Blocked("invalid")
    op, high, low, close = prices
    if not (low <= min(op, close) <= max(op, close) <= high) or (
        volume is not None and (not Decimal(volume).is_finite() or Decimal(volume) < 0)
    ):
        raise Blocked("invalid")


def validate_rows(rows, bindings, cutoff):
    """Counts refer to the canonical candidate bars, after native aggregation.

    No deletion or gap filling. Reject the entire publication on a bad session.
    """
    parts = [b.part for b in bindings]
    hash_ = sha256()
    option = parts[0].asset.kind == "option"
    if not option:
        for row, end in zip(rows, expected_closes(parts), strict=True):
            check_bar(row, parts[0].asset.id, end, cutoff)
    if not rows:
        raise Blocked("no_observations")
    for row in rows:
        if option and (
            not (
                row["instrument_id"] == parts[0].asset.id
                or row["instrument_id"].startswith(parts[0].asset.id + ":")
            )
            or row["listing_root"] != parts[0].asset.symbol
            or not row["exchange_ts_ns"]
            <= row["first_available_ts_ns"]
            <= row["recorded_ts_ns"]
            <= cutoff
        ):
            raise Blocked("identity_conflict")
        hash_.update(
            encode({k: str(v) if isinstance(v, Decimal) else v for k, v in row.items()})
        )
        hash_.update(b"\n")
    return dict(
        input_rows=len(rows),
        input_sha256=hash_.hexdigest(),
        excluded={},
        checks=[
            "native_evidence",
            "instrument_and_basis",
            *(
                ["native_option_slices"]
                if option
                else ["complete_session_grid", "exact_ohlc_volume"]
            ),
            "cutoff_and_availability",
            "immutable_readback",
        ],
    )


def _selection(series, day, symbol):
    return "dev-" + sha256(encode([series, str(day), symbol])).hexdigest() + ".json"


def _partition(binding):
    # Several option products share a native ingest.rows series.
    series = binding.series.identity
    if binding.series.source == "thetadata":
        return series + "." + binding.access.feed.stream
    return series


def reserve(journal, binding, now, expires, base):
    """Opt-in, *before* acquisition, only after a negative local + archive lookup.

    Partially collected partitions and prior history must keep their original
    split. The publisher checks this same owner-side marker before its ordinary
    minute export so one partition cannot enter both populations.
    """
    from ...data_layer import databento_store as stocks

    b = binding
    if b.series.source == "ibkr":
        from ...data_layer.ingest_minutes import MINUTES, ledger

        with ledger(base, MINUTES) as db:
            if db.execute(
                """SELECT 1 FROM jobs WHERE day=? AND symbol=?
                AND (actual>0 OR state='running' OR bars IS NOT NULL OR archive IS NOT NULL OR updated_ns IS NOT NULL)""",
                (str(b.part.day), b.part.asset.symbol),
            ).fetchone():
                return
    key = _selection(_partition(b), b.part.day, b.part.asset.symbol)
    from contextlib import nullcontext

    with stocks.store(base) if b.series.source == "databento" else nullcontext() as db:
        if (
            db is not None
            and db.execute(
                """SELECT 1 FROM received WHERE feed=? AND day=? AND symbol=?
                   AND (actual>0 OR archive IS NOT NULL)""",
                (b.series.identity, str(b.part.day), b.part.asset.symbol),
            ).fetchone()
        ):
            return
        from ...core.research_plan import decode
        from ..strategy_library import _write

        prior = journal.get(key)
        if prior is None:
            journal.put(key, encode({"since": now, "expires": expires}))
        else:
            marker = decode(prior)
            if expires > marker["expires"]:
                # Reauthorize only an as-yet empty native partition, under the
                # owner writer lock. A stale window cannot cover an interim row.
                start = marker["since"] if now < marker["expires"] else now
                _write(
                    journal.root / key,
                    encode({"since": start, "expires": expires}),
                    replace=True,
                )


def reserved(journal, series, day, symbol, received):
    from ...core.research_plan import decode

    raw = journal.get(_selection(series, day, symbol))
    if raw is None:
        return False
    marker = decode(raw)
    return marker["since"] <= received < marker["expires"]


def delivery_cutoff(journal, binding, evidence, cutoff, now):
    """Late native data is observational only. Never modify event or arrival times."""
    if evidence.metadata["first_available_ns"] <= cutoff:
        return cutoff
    # Inspect *all* native arrival timestamps, including an earlier partial
    # download. A generator must remain available for the later readback.
    rows = evidence.rows = list(evidence.rows)
    if not rows or not reserved(
        journal,
        _partition(binding),
        binding.part.day,
        binding.part.asset.symbol,
        min(int(row["available_ns"]) for row in rows),
    ):
        raise Blocked("as_of")
    stamp = max(
        evidence.metadata["first_available_ns"],
        max(int(row["available_ns"]) for row in rows),
    )
    if (
        stamp > now
        or not reserved(
            journal,
            _partition(binding),
            binding.part.day,
            binding.part.asset.symbol,
            stamp,
        )
        or next(expected_closes([binding.part])) > cutoff
    ):
        raise Blocked("as_of")
    return stamp
