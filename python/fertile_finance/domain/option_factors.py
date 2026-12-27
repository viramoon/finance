"""Dev-only, exact option factor inputs. Materialize before attaching forward labels."""

from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal as D, localcontext
from types import MappingProxyType

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    CatalogIndex,
    Envelope,
    LicensePolicy,
    ObjectRef,
    check_object_id,
    format_sha256_digest,
)
from ..core.option_timeline import QuoteTimeline
from ..core.research_dataset import (
    EquityBarRecord,
    HoldoutContaminationError,
    OptionChainEntry,
    OptionOpenInterestRecord,
    parse_exact_decimal,
    visible_ts_ns,
)
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_plan import check_int, digest, encode
from .factor_dag import (
    DagNode,
    FactorDefinitionVersion,
    FactorInputBinding,
    FactorParameterInstance,
    UniverseScope,
    validate_factor_dag_in_catalog,
)
from .option_volatility import IVMark, Surface, SurfacePlan
from .option_replay import Assumptions, IOC, NY, ReplaySession, _wire, replay

SCHEMA = "option-intraday.v2"
IV_COLUMNS = {
    "iv_relative": ("selected", "anchor", "safe_div", "ratio"),
    "iv_skew": ("put", "call", "sub", "annual_volatility"),
    "iv_term": ("far", "anchor", "sub", "annual_volatility"),
}


@dataclass(frozen=True)
class Inputs:
    bars: ObjectRef
    benchmark: ObjectRef
    options: ObjectRef
    clock: str
    blind_start_ns: int
    volatility: ObjectRef | None = None

    def __post_init__(self):
        if (self.bars.kind, self.benchmark.kind, self.options.kind) != (
            "dataset_bars",
            "dataset_bars",
            "dataset_options",
        ):
            raise ValueError(
                "expected separate instrument, benchmark and option snapshots"
            )
        if self.bars.identity_slot == self.benchmark.identity_slot:
            raise ValueError("benchmark must be independently identified")
        if self.volatility is not None and (
            self.volatility.kind != "dataset_options"
            or self.volatility.identity_slot == self.options.identity_slot
        ):
            raise ValueError("use a separate reviewed IV snapshot")
        visible_ts_ns(0, 0, self.clock)
        unix_nanos(self.blind_start_ns)


@dataclass(frozen=True)
class Plan:
    key: str
    session: ReplaySession
    asset: str
    benchmark: str
    selection: OptionChainEntry
    prior_close_ns: int
    bar_close_ns: int
    decision_ns: int
    exit_ns: int
    label_available_ns: int
    quantity: int
    buy_limit: D
    sell_limit: D
    terms: Assumptions
    no_trade: str | None = None
    surface: SurfacePlan | None = None

    def __post_init__(self):
        check_object_id(self.key)
        if self.no_trade is not None:
            check_object_id(self.no_trade)
        check_int(self.quantity, low=1, high=10**9)
        for limit in (self.buy_limit, self.sell_limit):
            parse_exact_decimal(limit, field_name="limit", allow_zero=False)
        latency = self.terms.latency_ns
        if not (
            unix_nanos(self.prior_close_ns)
            < self.session.opens
            <= unix_nanos(self.bar_close_ns)
            <= unix_nanos(self.decision_ns)
            and self.decision_ns + latency < unix_nanos(self.exit_ns)
            and self.exit_ns + latency <= self.session.closes
            and self.exit_ns + latency <= unix_nanos(self.label_available_ns)
        ):
            raise ValueError("invalid signal or label window")
        if self.asset == self.benchmark or self.terms.initial_quantity:
            raise ValueError("expected distinct benchmark and flat execution scenario")
        if self._slot(self.prior_close_ns) != self._slot(self.bar_close_ns):
            raise ValueError("prior session must use the same exchange clock slot")
        c = self.terms.contract
        if self.surface is not None:
            self.surface.contracts(c)
        entry = self.selection
        if (
            entry.contract_id,
            entry.listing_root,
            entry.underlying_id,
            entry.right,
            entry.expiry_date,
            entry.strike,
            entry.multiplier,
        ) != (
            c.contract_id,
            c.root,
            c.underlying,
            c.right,
            str(c.expiry),
            c.strike,
            self.terms.multiplier,
        ):
            raise ValueError("contract selection mismatch")

    @staticmethod
    def _slot(ns):
        return (datetime.fromtimestamp(ns // 10**9, NY).time(), ns % 10**9)


@dataclass(frozen=True)
class Signal:
    key: str
    contract_id: str
    decision_ns: int
    price: D | None
    values: Mapping[str, D | None]
    quote_issue: str | None
    oi_issue: str | None
    bar_issue: str | None
    no_trade: str | None
    surface_issue: str | None = None


@dataclass(frozen=True)
class Label:
    key: str
    direction: int | None
    executable: bool | None
    complete: bool | None
    entry: int
    exit: int
    remaining: int
    net: D | None
    zero_recovery_pnl: D | None
    reason: str | None
    through_ns: int
    available_ns: int
    run_sha256: str | None


def _definitions(refs: Inputs):
    def column(alias, source, name):
        return FactorInputBinding(alias, "dataset_column", source, column=name)

    yield (
        "relative_strength",
        (
            column("underlying", refs.bars, "close_px"),
            column("benchmark", refs.benchmark, "close_px"),
        ),
        (
            DagNode("own", "pct_change", ("underlying",), {"periods": 1}),
            DagNode("base", "pct_change", ("benchmark",), {"periods": 1}),
            DagNode("feature", "sub", ("own", "base")),
        ),
        "ratio",
    )
    yield (
        "volume_surprise",
        (column("volume", refs.bars, "volume_qty"),),
        (DagNode("feature", "pct_change", ("volume",), {"periods": 1}),),
        "ratio",
    )
    yield (
        "spread",
        (column("bid", refs.options, "bid_px"), column("ask", refs.options, "ask_px")),
        (DagNode("feature", "sub", ("ask", "bid")),),
        "usd",
    )
    for field in ("bid_size", "ask_size", "open_interest"):
        yield (
            field,
            (column("units", refs.options, field),),
            (DagNode("feature", "abs", ("units",)),),
            "contracts",
        )

    if refs.volatility is not None:
        for name, (left, right, operation, unit) in IV_COLUMNS.items():
            yield (
                name,
                (
                    column("lhs", refs.volatility, f"iv_{left}"),
                    column("rhs", refs.volatility, f"iv_{right}"),
                ),
                (DagNode("feature", operation, ("lhs", "rhs")),),
                unit,
            )


def candidates(refs: Inputs, catalog: CatalogIndex, *, version: str, at_ns: int):
    """Build Tier 1/2 using existing DAGs. No rights escalation or approvals."""
    factors: dict[str, FactorParameterInstance] = {}
    for name, bindings, nodes, unit in _definitions(refs):
        deps = tuple(dict.fromkeys(b.ref for b in bindings))
        expiration = []
        synthetic = False
        for ref in deps:
            env = catalog.get(ref)
            if (
                not env
                or env.as_of_ns > at_ns
                or env.as_of_ns >= refs.blind_start_ns
                or env.visibility_partition != "dev"
                or env.quality_status not in ("verified", "synthetic")
                or not env.license.derive_allowed
            ):
                raise ValueError("unapproved PIT dependency")
            synthetic |= env.quality_status == "synthetic"
            if env.license.expires_at_ns is not None:
                expiration.append(env.license.expires_at_ns)
        policy = LicensePolicy(
            "option.candidate", False, False, False, True, min(expiration, default=None)
        )
        data = encode(
            [
                SCHEMA,
                name,
                unit,
                [b.to_dict() for b in bindings],
                [n.to_dict() for n in nodes],
            ]
        )
        ref = ObjectRef(
            "factor_definition", f"option/{name}", version, format_sha256_digest(data)
        )
        envelope = Envelope(
            ref,
            "option.factor",
            at_ns,
            at_ns,
            policy,
            "dev",
            "synthetic" if synthetic else "verified",
            "research_only",
            dependencies=deps,
        )
        definition = FactorDefinitionVersion(
            envelope,
            bindings,
            nodes,
            "feature",
            unit,
            "event",
            UniverseScope("option_etf", ("equity", "option"), "XNYS"),
        )
        validate_factor_dag_in_catalog(definition, catalog, at_ns=at_ns)
        factors[name] = definition.instantiate()
    return factors


def _visible(rows, clock, cutoff):
    pairs = [
        (visible_ts_ns(x.first_available_ts_ns, x.recorded_ts_ns, clock), x)
        for x in rows
    ]
    valid = [
        (ts, row) for ts, row in pairs if ts <= cutoff and row.exchange_ts_ns <= cutoff
    ]
    if not valid:
        return None
    last = max(ts for ts, _ in valid)
    unique = {row for ts, row in valid if ts == last}
    return next(iter(unique)) if len(unique) == 1 else None


class Evidence:
    def __init__(
        self,
        refs: Inputs,
        bars: Iterable[EquityBarRecord],
        books: Mapping[str, QuoteTimeline],
        oi: Iterable[OptionOpenInterestRecord],
        factors: Mapping[str, FactorParameterInstance],
        *,
        marks: Iterable[IVMark] = (),
    ):
        self.refs = refs
        rows = tuple(marks)
        if rows and refs.volatility is None:
            raise ValueError("IV data requires a pinned dataset")
        self.surface = (
            Surface(refs.volatility, rows, blind_start_ns=refs.blind_start_ns)
            if refs.volatility is not None
            else None
        )
        self.factors = MappingProxyType(dict(factors))
        self.books = MappingProxyType(dict(books))
        if set(self.factors) != {name for name, *_ in _definitions(refs)}:
            raise ValueError("unexpected factor set")
        roots = []
        self.bars: dict[tuple[str, int], list[EquityBarRecord]] = {}
        self.oi: dict[str, list[OptionOpenInterestRecord]] = {}
        for row in bars:
            if row.frequency != "1m" or row.exchange_ts_ns >= refs.blind_start_ns:
                raise ValueError("only dev one-minute bars stamped at close")
            roots.append(digest(encode(_wire(asdict(row)))))
            self.bars.setdefault((row.instrument_id, row.exchange_ts_ns), []).append(
                row
            )
        for record in oi:
            if record.exchange_ts_ns >= refs.blind_start_ns:
                raise HoldoutContaminationError("OI outside development")
            roots.append(digest(encode(_wire(asdict(record)))))
            self.oi.setdefault(record.contract_id, []).append(record)
        self._data_sha256 = digest(encode(sorted(roots)))
        if any(
            book.clock != refs.clock
            or cid != book.contract_id
            or any(s.stop > refs.blind_start_ns for s in book.spans)
            for cid, book in books.items()
        ):
            raise ValueError("wrong clock, contract or visibility partition")
        for name, bindings, nodes, _ in _definitions(refs):
            definition = self.factors[name].definition
            if (
                definition.inputs != bindings
                or definition.nodes != nodes
                or definition.envelope.review_state != "research_only"
                or definition.envelope.visibility_partition != "dev"
                or self.factors[name] != definition.instantiate()
            ):
                raise ValueError("DAG not bound to these inputs")

    def _bar(self, asset, when, cutoff):
        bar = _visible(self.bars.get((asset, when), ()), self.refs.clock, cutoff)
        if not bar or bar.gap_status != "bar":
            return None
        # Check only the revision selected at this cutoff. A later invalid
        # replacement cannot suppress a signal that was already observable.
        if bar.adjustment_basis != "raw_unadjusted" and (
            bar.adjustment_basis
            not in ("point_in_time_split", "point_in_time_total_return")
            or bar.corporate_action_revision in ("unverified", "unknown")
        ):
            raise ValueError("unverified adjustment needs point-in-time price evidence")
        return bar

    def _interest(self, plan):
        c = plan.terms.contract
        rows = [
            r
            for r in self.oi.get(c.contract_id, ())
            if r.as_of_session_date < str(plan.session.day)
            and visible_ts_ns(
                r.first_available_ts_ns, r.recorded_ts_ns, self.refs.clock
            )
            <= plan.decision_ns
        ]
        if not rows:
            return None
        day = max(r.as_of_session_date for r in rows)
        current = _visible(
            (r for r in rows if r.as_of_session_date == day),
            self.refs.clock,
            plan.decision_ns,
        )
        if current and (
            current.listing_root,
            current.underlying_id,
            current.strike,
            current.expiry_date,
            current.right,
            current.multiplier,
        ) != (
            c.root,
            c.underlying,
            c.strike,
            str(c.expiry),
            c.right,
            plan.terms.multiplier,
        ):
            raise ValueError("OI identity mismatch")
        return current

    def signal(self, plan: Plan) -> Signal:
        now = plan.decision_ns
        c = plan.terms.contract
        entry = plan.selection
        if plan.label_available_ns >= self.refs.blind_start_ns:
            raise HoldoutContaminationError("label would enter blind interval")
        if (
            max(
                entry.exchange_ts_ns,
                visible_ts_ns(
                    entry.first_available_ts_ns, entry.recorded_ts_ns, self.refs.clock
                ),
            )
            > now
        ):
            raise ValueError("contract not visible at selection")
        stamps = (plan.prior_close_ns, plan.bar_close_ns)
        own = [self._bar(plan.asset, t, now) for t in stamps]
        peer = [self._bar(plan.benchmark, t, now) for t in stamps]
        if any(row and row.listing_root != c.underlying for row in own):
            raise ValueError("wrong underlying")
        for pair in (own, peer):
            if (
                len(
                    {
                        (b.adjustment_basis, b.corporate_action_revision)
                        for b in pair
                        if b
                    }
                )
                > 1
            ):
                raise ValueError("adjustment revision mismatch")
        book = self.books.get(c.contract_id)
        obs = book.at(now, max_age_ns=plan.terms.max_age_ns) if book else None
        q = obs.quote if obs else None
        if q and (
            q.listing_root,
            q.underlying_id,
            q.strike,
            q.right,
            q.expiry_date,
            q.multiplier,
        ) != (
            c.root,
            c.underlying,
            c.strike,
            c.right,
            str(c.expiry),
            plan.terms.multiplier,
        ):
            raise ValueError("quote identity mismatch")
        oi = self._interest(plan)
        price = own[-1].close_px if own[-1] else None
        slots = {
            "relative_strength": {
                "underlying": [b.close_px if b else None for b in own],
                "benchmark": [b.close_px if b else None for b in peer],
            },
            "volume_surprise": {"volume": [b.volume_qty if b else None for b in own]},
            "spread": {
                "ask": [q.ask_px if q else None],
                "bid": [q.bid_px if q else None],
            },
            "bid_size": {"units": [q.bid_size if q else None]},
            "ask_size": {"units": [q.ask_size if q else None]},
            "open_interest": {"units": [oi.open_interest if oi else None]},
        }
        surface_issue = None
        if self.surface is not None:
            points, surface_issue = self.surface.observe(
                plan.surface,
                c,
                clock=self.refs.clock,
                now=now,
                opens=plan.session.opens,
                multiplier=plan.terms.multiplier,
            )
            for name, (left, right, _, _) in IV_COLUMNS.items():
                slots[name] = {"lhs": [points.get(left)], "rhs": [points.get(right)]}
        elif plan.surface is not None:
            raise ValueError("missing volatility dataset for these anchors")
        values = {}
        for name, seq in slots.items():
            ticks = (
                stamps if name in ("relative_strength", "volume_surprise") else (now,)
            )
            panel = {k: {c.contract_id: v} for k, v in seq.items()}
            values[name] = self.factors[name].evaluate_panel(
                panel, timestamps_ns=ticks
            )[c.contract_id][-1]
        values["age_ns"] = D(now - q.quote_ts_ns) if q else None
        return Signal(
            plan.key,
            c.contract_id,
            now,
            price,
            MappingProxyType(values),
            obs.issue if obs else "uncovered",
            None if oi else "not_published_or_missing",
            None if all(own + peer) else "missing_or_conflicting_bar",
            plan.no_trade if entry.is_listed else "unlisted",
            surface_issue,
        )

    def label(self, plan: Plan) -> Label:
        before = self.signal(plan)
        final = self._bar(plan.asset, plan.exit_ns, plan.label_available_ns)
        initial = self._bar(plan.asset, plan.bar_close_ns, plan.decision_ns)
        through = plan.exit_ns + plan.terms.latency_ns
        direction = None
        if (
            initial
            and final
            and final.close_px is not None
            and before.price is not None
        ):
            if (
                initial.listing_root,
                initial.adjustment_basis,
                initial.corporate_action_revision,
            ) != (
                final.listing_root,
                final.adjustment_basis,
                final.corporate_action_revision,
            ):
                raise ValueError("inconsistent forward price basis")
            endpoint = D(final.close_px)
            direction = int(endpoint > before.price) - int(endpoint < before.price)
        book = self.books.get(plan.terms.contract.contract_id)
        if before.no_trade or book is None:
            return Label(
                plan.key,
                direction,
                None,
                None,
                0,
                0,
                0,
                None,
                None,
                before.no_trade or "uncovered",
                through,
                plan.label_available_ns,
                None,
            )
        buy = IOC("entry", 0, plan.decision_ns, "buy", plan.quantity, plan.buy_limit)
        run = replay(
            plan.terms,
            book,
            (plan.session,),
            (buy,),
            through_ns=plan.decision_ns + plan.terms.latency_ns,
        )
        entry = run.outcomes()[0]
        unknown = (
            "unknown_size",
            "coverage_gap",
            "unknown_prior",
            "ambiguous_order",
            "quality_invalid",
            "quality_pending_review",
            "quality_unevaluated",
            "unknown_audit",
            "previous_session",
            "unsealed",
            "conflict",
        )
        executable = None if entry.quote.issue in unknown else entry.quote.issue is None
        sold = 0
        why = entry.reason
        if entry.simulated:
            sell = IOC(
                "exit", 1, plan.exit_ns, "sell", entry.simulated, plan.sell_limit
            )
            run = replay(
                plan.terms, book, (plan.session,), (buy, sell), through_ns=through
            )
            last = run.outcomes()[1]
            sold = last.simulated
            why = last.reason or why
        full = None if why in unknown else sold == plan.quantity
        with localcontext(EXACT_RESEARCH_CONTEXT):
            stress = run.final.cash - plan.terms.cash if entry.simulated else None
        return Label(
            plan.key,
            direction,
            executable,
            full,
            entry.simulated,
            sold,
            run.final.quantity,
            stress if full else None,
            stress,
            why,
            through,
            plan.label_available_ns,
            run.checkpoint.run_sha256,
        )

    def identity(self, plan: Plan):
        book = self.books.get(plan.terms.contract.contract_id)
        return digest(
            encode(
                _wire(
                    [
                        SCHEMA,
                        asdict(self.refs),
                        self._data_sha256,
                        asdict(plan),
                        book.fingerprint if book else None,
                        {k: v.instance_digest for k, v in self.factors.items()},
                    ]
                )
            )
        )
