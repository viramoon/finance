"""Resolve dated instrument requirements against approved, homogeneous bar streams.

Only the publisher has a Catalog and actual grants. Requests can narrow a route. They cannot supply paths, grants, credentials,
or native download parameters.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date

from ..core.epoch import unix_nanos
from ..core.market_identity import Asset as Asset
from ..core.market_protocol import AssetKind
from . import databento_store as stocks
from . import source_plan as plan
from .history_partitions import (
    MINUTE,
    VERSION,
    Partition,
    document,
    frames,
    futures_days,
    sessions,
)
from .ingest_minutes import reference_session
from .market_binding import Binding as Binding, Part as Part
from .research_bars import Evidence, Need, Sources
from .task_demands import Blocked, Demand

OPTION = plan.Feed("thetadata", "options", "ohlc")
FREQUENCIES = ("1d", "1m", "1s", "trade", "quote", "mbo", "mbp-5")
MAX_PARTS = 100_000


# Only approved native histories. Trade-minute projections, quote-only streams and
# consolidated equity volume are deliberately absent as substitutes.
def _route(row, asset, *, strict):
    from .option_history.demands import PRODUCTS

    kind = asset.kind
    option = kind == "option"
    equity = kind in ("stock", "etf")
    source = "thetadata" if option else "databento" if equity else "ibkr"
    default = "option_ohlc" if option else f"{kind}_bars"
    dataset = row.get("dataset", default)
    product = row.get(
        "product", "options" if option else "summary" if equity else "underlying"
    )
    version = row.get("version", "")
    frequency = row["frequency"]
    if (
        row.get("source", source) != source
        or product
        not in (
            ("summary", "mini")
            if equity
            else ("options",)
            if option
            else ("underlying",)
        )
        or not isinstance(dataset, str)
        or (dataset not in PRODUCTS if option else dataset != default)
        or (
            "version" in row
            and (not isinstance(version, str) or not VERSION.fullmatch(version))
        )
        or frequency
        not in (
            PRODUCTS[dataset][2] if option else ("1m", "1d") if strict else FREQUENCIES
        )
        or product == "mini"
        and frequency != "1m"
    ):
        raise ValueError("unsupported market route")
    return dataset, source, product, version, "product" in row


def requirements(
    rows: list[dict], *, start_date=None, end_date=None, strict=False
) -> tuple[Part, ...]:
    if not isinstance(rows, list) or not 1 <= len(rows) <= 500:
        raise ValueError("invalid requirement count")
    result: dict[tuple, Part] = {}
    budget = MAX_PARTS
    fields = {
        "instrument_id",
        "start_date",
        "end_date",
        "frequency",
        "dataset",
        "source",
        "product",
        "version",
    }
    for row in rows:
        if (
            not isinstance(row, dict)
            or set(row) - fields
            or not {"instrument_id", "frequency"} <= set(row)
        ):
            raise ValueError("unknown market request fields")
        asset = Asset.parse(row["instrument_id"])
        route = _route(row, asset, strict=strict)
        first, last = row.get("start_date", start_date), row.get("end_date", end_date)
        if not isinstance(first, str) or not isinstance(last, str):
            raise ValueError("invalid date")
        start, end = date.fromisoformat(first), date.fromisoformat(last)
        if (
            not date(2007, 1, 1) <= start <= end <= date(2100, 12, 31)
            or str(start) != first
            or str(end) != last
            or (start_date is not None and first < start_date)
            or (end_date is not None and last > end_date)
            or strict
            and (end - start).days > (7305 if row["frequency"] == "1d" else 1080)
        ):
            raise ValueError("invalid market window or frequency")
        days = (
            futures_days(start, end)
            if asset.kind == "future"
            else tuple(s.day for s in sessions(start, end))
        )
        budget -= len(days)
        if not days or budget < 0:
            raise ValueError("invalid session count")
        for day in days:
            part = Part(asset, day, row["frequency"], *route)
            key = (part.group, day)
            if part.product_explicit or key not in result:
                result[key] = part
    return tuple(sorted(result.values()))


@dataclass(frozen=True)
class Rule:
    """Requirements inherited from approved factors, separate from a user's query."""

    volume: str = "any"
    basis: str | None = None
    minimum: str = "1d"
    allow_daily_aggregation: bool = True

    def __post_init__(self):
        if (
            self.minimum not in FREQUENCIES
            or type(self.allow_daily_aggregation) is not bool
        ):
            raise ValueError("invalid market constraints")


class Catalog:
    """Trusted production-side view. Query the dated reference, never the tape."""

    def __init__(
        self,
        sources: Sources,
        access: Iterable[plan.Access],
        *,
        option_roots: Mapping[str, tuple[date, date]] | None = None,
    ):
        self.sources = sources
        self.access = tuple(access)
        self.option_roots = dict(option_roots or {})

    def identities(self, day: date, as_of_ns: int) -> tuple[str, ...]:
        """Only list identities effective for the requested session."""
        unix_nanos(as_of_ns)
        base = self.sources.base
        assets = set()
        if (base / stocks.STORE).exists():
            with stocks.store(base) as db:
                secret = self.sources.history.secret
                for symbol in stocks.members(db, secret, day, as_of_ns):
                    row = stocks.definition(db, secret, symbol, day, as_of_ns)
                    assets.add(Asset(row["asset"], symbol, row["venue"]).id)
        from . import reference_demand

        assets.update(reference_demand.identities(base, day, as_of_ns))
        assets.update(
            Asset("option", root, "OPRA").id
            for root, (start, end) in self.option_roots.items()
            if start <= day <= end
        )
        return tuple(sorted(assets))

    def _stock(
        self, part: Part, rule: Rule, as_of_ns: int, now_ns: int, data_only: bool
    ):
        base = self.sources.base
        if not (base / stocks.STORE).exists():
            raise Blocked("catalog_missing")
        with stocks.store(base) as db:
            try:
                info = stocks.definition(
                    db,
                    self.sources.history.secret,
                    part.asset.symbol,
                    part.day,
                    as_of_ns,
                )
            except ValueError as error:
                if str(error) == "unlisted":
                    raise Blocked("unlisted") from None
                raise Blocked("identity_conflict") from None
        if (info["venue"], info["asset"]) != (part.asset.venue, part.asset.kind):
            raise Blocked("identity_conflict")
        if rule.volume not in ("any", "observed", "consolidated"):
            raise Blocked("basis_conflict")
        # Consolidated volume is the registered research default. Observed-only
        # data may be selected by an explicit same-scope requirement, never as a fallback.
        if (
            part.product_explicit
            and part.product == "summary"
            and rule.volume == "observed"
        ):
            raise Blocked("basis_conflict")
        feed = (
            plan.MINI
            if part.product == "mini" or rule.volume == "observed"
            else plan.SUMMARY
        )
        if part.day < stocks.START[feed.product]:
            raise Blocked("outside_lifecycle")
        channel = "bars.1m"
        if (
            part.frequency == "1d"
            and feed == plan.SUMMARY
            and any(
                s.product == feed.product
                and s.source == feed.source
                and s.channel == "bars.1d"
                and s.basis == "raw_unadjusted"
                and any(
                    grant.feed == plan.SUMMARY_DAILY
                    and grant.policy.license_id == s.license
                    and grant.configured
                    and not grant.synthetic
                    and "history" in grant.operations
                    and grant.policy.allows_target("local", at_ns=now_ns)
                    and grant.policy.allows_target(
                        "cross_device" if data_only else "hosted_colab", at_ns=now_ns
                    )
                    for grant in self.access
                )
                for s in self.sources.history.series.values()
            )
        ):
            feed = plan.SUMMARY_DAILY
            channel = "bars.1d"
        if (
            part.frequency == "1d"
            and channel == "bars.1m"
            and not rule.allow_daily_aggregation
        ):
            raise Blocked("insufficient_granularity")
        choices = [
            (name, s)
            for name, s in self.sources.history.series.items()
            if (s.source, s.product, s.channel, s.basis)
            == (feed.source, feed.product, channel, "raw_unadjusted")
            and (not part.version or s.version == part.version)
        ]
        if not choices:
            raise Blocked("identity_conflict" if part.version else "permission")
        if len(choices) != 1:
            raise Blocked("ambiguous_source")
        alias, series = choices[0]
        return feed, alias, series, info["version"]

    def resolve(
        self,
        part: Part,
        rule: Rule,
        *,
        as_of_ns: int,
        now_ns: int,
        data_only: bool = False,
    ) -> Binding:
        if part.source == "thetadata":
            from .option_history import market

            binding = market.resolve(
                self, part, rule, as_of_ns=as_of_ns, now_ns=now_ns, data_only=data_only
            )
        else:
            binding = self._resolve_bars(
                part, rule, as_of_ns=as_of_ns, now_ns=now_ns, data_only=data_only
            )
        if (
            not part.product_explicit
            and rule.volume == "observed"
            and binding.series.product == "equs.mini"
        ):
            # The route recorded in the manifest must identify the chosen feed.
            part = replace(part, product="mini")
            binding = replace(binding, part=part)
        if (
            part.source != binding.series.source
            or (part.version and binding.series.version != part.version)
            or part.product != binding.series.product.removeprefix("equs.")
        ):
            raise Blocked("identity_conflict")
        return binding

    def _resolve_bars(
        self, part: Part, rule: Rule, *, as_of_ns: int, now_ns: int, data_only: bool
    ):
        asset, day, freq = part.asset, part.day, part.frequency
        if (
            freq not in ("1m", "1d")
            or rule.minimum not in ("1d", "1m")
            or (freq == "1d" and rule.minimum == "1m")
        ):
            raise Blocked("insufficient_granularity")
        kind = AssetKind(asset.kind)
        if kind in plan.EQUITIES:
            feed, alias, series, definition = self._stock(
                part, rule, as_of_ns, now_ns, data_only
            )
            need = Need(feed.source, asset.symbol, day, freq, feed.product)
        else:
            if freq == "1d" and not rule.allow_daily_aggregation:
                raise Blocked("insufficient_granularity")
            from . import reference_demand

            feed = plan.TRADES
            need = Need(feed.source, asset.symbol, day, freq)
            alias, series = self.sources.grant(need)
            venue, classified, _, definition = reference_demand.listing(
                self.sources.base, day, asset.symbol, series.license, now_ns
            )
            if (venue, classified) != (asset.venue, asset.kind):
                raise Blocked("identity_conflict")
        candidates = [
            s
            for s in plan.CAPABILITIES
            if s.feed == feed
            and kind in s.assets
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
            asset.symbol,
            kind,
            day,
            day,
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
            for g in self.access
            if g.feed == feed and g.policy.license_id == series.license
        ]
        if len(grants) != 1:
            raise Blocked("permission" if not grants else "ambiguous_source")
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
        return Binding(part, need, alias, series, access, definition, spec.volume)

    def due(self, b: Binding):
        if b.need.source == "thetadata":
            from .option_history import market

            return market.due(b)
        return reference_session(b.need.day, b.need.symbol).closes

    def minute_input(
        self,
        b: Binding,
        index: dict,
        publisher,
        cutoff: int,
        now_ns: int,
        *,
        data_only=False,
    ):
        """An existing dev projection binds a feed and version by Partition.key."""
        if b.series.source != "databento" or b.series.channel != "bars.1m":
            return None
        instrument = f"{b.need.symbol}.{b.part.asset.venue}"
        session = reference_session(b.need.day, b.need.symbol)
        part = Partition(b.series, instrument, session)
        dep_id = f"minutes/{part.key}/parquet"
        candidates = [
            env
            for env in index.get(dep_id, ())
            if env.source == b.series.source
            and env.license == b.access.policy
            and b.series.basis in env.topics
            and env.as_of_ns <= cutoff
        ]
        if not candidates:
            return None
        if len(candidates) != 1:
            raise Blocked("ambiguous_source")
        env = candidates[0]
        with stocks.store(self.sources.base) as db:
            identity = db.execute(
                "SELECT venue,asset,definition,archive FROM received WHERE feed=? AND day=? AND symbol=?",
                stocks.key(b.series, b.need.symbol, b.need.day),
            ).fetchone()
        if identity is None or not identity["archive"]:
            # No bound local evidence. Fall back to validating the original frames.
            return None
        if tuple(identity)[:3] != (b.part.asset.venue, b.part.asset.kind, b.definition):
            raise Blocked("identity_conflict")
        receipt = self.sources.history.cached_receipt(part)
        if receipt is None:
            return None
        if identity["archive"] != f"{part.key}:{receipt.sha256}":
            raise Blocked("identity_conflict")
        if receipt is not None:
            from .ingest_archive import _equity_candidate

            pinned = _equity_candidate(
                part, b.access.feed, receipt, AssetKind(b.part.asset.kind)
            )
            if env.dependencies != (pinned.ref,):
                raise Blocked("identity_conflict")
        rows = publisher.verify_dev_input(env.ref, now_ns, data_only=data_only)
        expected = (session.closes - session.opens) // MINUTE
        if len(rows) != expected:
            raise Blocked("partial_coverage")
        projected = []
        for i, row in enumerate(rows):
            close = session.opens + (i + 1) * MINUTE
            available = max(row["first_available_ts_ns"], row["recorded_ts_ns"])
            if (
                row["instrument_id"] != instrument
                or row["listing_root"] != b.need.symbol
                or row["adjustment_basis"] != b.series.basis
                or row["gap_status"] != "bar"
                or row["exchange_ts_ns"] != close
                or not close <= available <= cutoff
            ):
                raise Blocked("identity_conflict")
            projected.append(
                dict(
                    minute=570 + i,
                    available_ns=available,
                    volume=format(row["volume_qty"], "f"),
                    **{
                        k: format(row[k + "_px"], "f")
                        for k in ("open", "high", "low", "close")
                    },
                )
            )
        return (
            Evidence(
                dict(
                    expected=expected,
                    observed=expected,
                    status="complete",
                    first_available_ns=max(r["available_ns"] for r in projected),
                ),
                projected,
            ),
            env.ref,
        )

    def read(self, b: Binding, now_ns: int) -> Evidence | None:
        """Resolve verified local or archive evidence before registering work."""
        need = b.need
        if need.source == "thetadata":
            from .option_history import market

            return market.read(self.sources, b, now_ns)
        if need.source == "ibkr":
            from . import reference_demand

            return reference_demand.read(self.sources, need, now_ns, b.definition)
        history = self.sources.history
        part = stocks.resolve(
            self.sources.base, history, b.alias, need.symbol, need.day
        )
        if part is None:
            return None
        if part.instrument != f"{need.symbol}.{b.part.asset.venue}":
            raise Blocked("identity_conflict")
        session = part.session
        step = (
            session.closes - session.opens
            if b.series.channel == "bars.1d"
            else 60_000_000_000
        )
        expected = (session.closes - session.opens) // step
        with history.lease(part) as (path, receipt):
            rows = []
            for i, raw in enumerate(frames(path, receipt.rows)):
                record = document(raw)
                end = session.opens + (i + 1) * step
                if (
                    (
                        record["channel"],
                        record["product"],
                        record["source"],
                        record["instrument_id"],
                        record["asset_kind"],
                        record["license"],
                    )
                    != (
                        b.series.channel,
                        b.series.product,
                        b.series.source,
                        part.instrument,
                        b.part.asset.kind,
                        b.series.license,
                    )
                    or record["cursor"]
                    != f"equs/{b.series.identity}/{b.definition}/{end - step}"
                    or int(record["exchange_ts"]) != end
                ):
                    raise Blocked("identity_conflict")
                rows.append(
                    dict(
                        record["payload"],
                        minute=570 + i,
                        available_ns=int(record["first_available_ts"]),
                    )
                )
            if len(rows) != expected:
                raise Blocked("partial_coverage")
            return Evidence(
                dict(
                    expected=expected,
                    observed=expected,
                    status="complete",
                    first_available_ns=receipt.available,
                ),
                rows,
            )

    def queue(self, b: Binding, request: Demand, now_ns: int, expires_ns: int):
        from .task_demands import register

        if request.expires_ms is None or expires_ns != request.expires_ms * 1_000_000:
            raise Blocked("expired")
        register(self.sources, b, request, now_ns)


def bar_rows(binding: Binding, evidence: Evidence, cutoff_ns: int):
    """Emit verified PIT bars only, never fill gaps or introduce synthetic trades."""
    from .option_history.store import midnight
    from .research_bar_rows import CONTRACT, PRICES, daily, minutes

    p = binding.part
    option = p.asset.kind == "option"
    if option and p.dataset != "option_ohlc":
        from .option_history import market

        yield from market.rows(binding, evidence, cutoff_ns)
        return
    meta = evidence.metadata
    session = reference_session(p.day, p.asset.symbol)
    if meta["first_available_ns"] > cutoff_ns:
        raise Blocked("as_of")
    if not meta["observed"]:
        raise Blocked("no_observations")
    if option:
        if meta["status"] != "collected" or not meta["slices"]:
            raise Blocked("partial_coverage")
    elif (
        meta["status"] != "complete"
        or meta["observed"] != meta["expected"]
        or (
            binding.series.channel != "bars.1d"
            and meta["expected"] * MINUTE != session.closes - session.opens
        )
    ):
        raise Blocked("partial_coverage")

    transform = minutes if p.frequency == "1m" else daily
    for row in transform(binding.need, evidence):
        if option:
            identity = ":".join([p.asset.id, *(str(row[k]) for k in CONTRACT)])
            minute = meta["end_minute"] if p.frequency == "1d" else row["minute"] + 1
            close = midnight(p.day) + minute * MINUTE
        else:
            identity = p.asset.id
            close = (
                session.closes
                if p.frequency == "1d"
                else session.opens + (row["minute"] - 569) * MINUTE
            )
        available = unix_nanos(row["available_ns"])
        if not close <= available <= cutoff_ns:
            raise Blocked("as_of")
        yield dict(
            instrument_id=identity,
            listing_root=p.asset.symbol,
            timezone="America/New_York",
            calendar="CMES" if p.asset.kind == "future" else "XNYS",
            adjustment_basis=binding.series.basis,
            corporate_action_revision=binding.definition,
            exchange_ts_ns=close,
            first_available_ts_ns=available,
            recorded_ts_ns=available,
            gap_status="bar" if row["open"] is not None else "settled_sparse",
            volume_qty=row["volume"],
            amount_notional=None,
            **{f"{key}_px": row[key] for key in PRICES},
        )
