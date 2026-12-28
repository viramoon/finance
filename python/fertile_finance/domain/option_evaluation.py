"""Development-only time-series baselines with purged labels and matched support."""

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, replace
from decimal import Decimal as D, localcontext

from ..core.epoch import unix_nanos
from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import digest, encode
from .option_factors import Evidence, IV_COLUMNS, Label, Plan, Signal
from .option_replay import Cost
from .research_stats import rank_correlation

GROUPS = {
    "underlying": ("relative_strength", "volume_surprise"),
    "liquidity": ("spread", "bid_size", "ask_size", "age_ns"),
    "interest": ("open_interest",),
    "volatility": tuple(IV_COLUMNS),
}


@dataclass(frozen=True)
class Trial:
    trial_sha256: str
    groups: tuple[str, ...]
    fees: Cost
    training: int
    eligible: int
    scored: int
    coverage: D
    directional_accuracy: D | None
    time_rank_correlation: D | None
    selected: int
    settled: int
    unknown: int
    unresolved: int
    conditional_net: D | None
    conditional_equity: D | None
    worst_zero_recovery: D | None
    cross_sectional_ic: None = None


@dataclass(frozen=True)
class Report:
    training_keys: tuple[str, ...]
    purged: tuple[str, ...]
    validation: tuple[Signal, ...]
    labels_by_cost: tuple[tuple[Label, ...], ...]
    trials: tuple[Trial, ...]


def _usable(s: Signal, names: tuple[str, ...]) -> bool:
    if s.bar_issue or any(s.values[name] is None for name in names):
        return False
    if s.quote_issue and any(name in GROUPS["liquidity"] for name in names):
        return False
    return True


def _fit(pairs, names):
    """Fixed rule. Fit univariate rank weights using only mature training labels."""
    observed = [
        (s, label)
        for s, label in pairs
        if label.direction is not None and _usable(s, names)
    ]
    model = {}
    if len(observed) >= 2:
        for name in names:
            values = [s.values[name] for s, _ in observed]
            y = [D(label.direction) for _, label in observed]
            weight = rank_correlation(values, y)
            if weight is not None:
                model[name] = (sorted(values), weight)
    return len(observed), model


def _score(model, s: Signal):
    if not model:
        return None
    result = D(0)
    for name, (history, weight) in model.items():
        v = s.values[name]
        if v is None:
            return None
        quantile = (
            D(bisect_left(history, v) + bisect_right(history, v)) / len(history) - 1
        )
        result += weight * quantile
    return result


def compare(
    data: Evidence,
    plans: tuple[Plan, ...],
    *,
    fit_ns: int,
    validation_start_ns: int,
    embargo_ns: int,
    costs: tuple[Cost, ...],
    include_interest: bool = False,
    include_volatility: bool = False,
) -> Report:
    """One selected contract per decision. Never consume a blind sample."""
    if unix_nanos(fit_ns) + unix_nanos(embargo_ns) >= unix_nanos(validation_start_ns):
        raise ValueError("insufficient embargo")
    if not costs or len(set(costs)) != len(costs):
        raise ValueError("expected distinct cost scenarios")
    if (
        len({p.key for p in plans}) != len(plans)
        or len({p.asset for p in plans}) != 1
        or len({p.terms.cash for p in plans}) != 1
        or len({p.decision_ns for p in plans}) != len(plans)
    ):
        raise ValueError("freeze one instrument, capital and contract per decision")
    if any(p.label_available_ns >= data.refs.blind_start_ns for p in plans):
        raise ValueError("blind data cannot be compared")
    training = []
    purged = []
    validation = []
    for plan in sorted(plans, key=lambda p: p.decision_ns):
        if plan.decision_ns >= validation_start_ns:
            validation.append(plan)
        elif (
            plan.label_available_ns <= fit_ns
            and plan.exit_ns + plan.terms.latency_ns + embargo_ns < validation_start_ns
        ):
            training.append(plan)
        else:
            purged.append(plan.key)
    if not training or not validation:
        raise ValueError("empty train or validation interval")
    if any(
        a.exit_ns + a.terms.latency_ns >= b.decision_ns
        for block in (training, validation)
        for a, b in zip(block, block[1:])
    ):
        raise ValueError("overlapping label windows")
    fit = [(data.signal(p), data.label(p)) for p in training]
    signals = tuple(data.signal(p) for p in validation)
    groups: tuple[str, ...] = ("underlying", "liquidity")
    if include_interest:
        groups += ("interest",)
    if include_volatility:
        if data.refs.volatility is None:
            raise ValueError("IV comparison requires a reviewed snapshot")
        groups += ("volatility",)
    variants = tuple(
        dict.fromkeys(
            [
                ("underlying",),
                groups,
                *(tuple(g for g in groups if g != drop) for drop in groups),
            ]
        )
    )
    names = tuple(name for group in groups for name in GROUPS[group])
    common = [_usable(s, names) for s in signals]
    fit_common = [(s, y) for s, y in fit if _usable(s, names)]
    trials = []
    scenarios = []
    with localcontext(RESEARCH_CONTEXT):
        for fees in costs:
            stressed = [
                replace(p, terms=replace(p.terms, fees=fees)) for p in validation
            ]
            labels = tuple(data.label(p) for p in stressed)
            scenarios.append(labels)
            for variant in variants:
                active = tuple(n for g in variant for n in GROUPS[g])
                n_train, model = _fit(fit_common, active)
                trial_id = digest(
                    encode(
                        [
                            "option-rank.v1",
                            groups,
                            variant,
                            fit_ns,
                            validation_start_ns,
                            embargo_ns,
                            [data.identity(p) for p in training],
                            [data.identity(p) for p in stressed],
                        ]
                    )
                )
                predictions = []
                directions = []
                selected = []
                for p, signal, label, keep in zip(
                    stressed, signals, labels, common, strict=True
                ):
                    score = _score(model, signal) if keep else None
                    if score is None:
                        continue
                    if label.direction is not None:
                        predictions.append(score)
                        directions.append(D(label.direction))
                    desired = 1 if p.terms.contract.right == "C" else -1
                    if score * desired > 0 and not signal.no_trade:
                        selected.append(label)
                net = [r.net for r in selected if r.net is not None]
                stress = [
                    r.zero_recovery_pnl
                    for r in selected
                    if r.zero_recovery_pnl is not None
                ]
                total = sum(net, D(0)) if net else None
                hits = sum(
                    int(a > 0) - int(a < 0) == b
                    for a, b in zip(predictions, directions, strict=True)
                )
                trials.append(
                    Trial(
                        trial_id,
                        variant,
                        fees,
                        n_train,
                        len(validation),
                        len(predictions),
                        D(len(predictions)) / len(validation),
                        D(hits) / len(predictions) if predictions else None,
                        rank_correlation(predictions, directions),
                        len(selected),
                        len(net),
                        sum(r.complete is None for r in selected),
                        sum(r.remaining > 0 for r in selected),
                        total,
                        stressed[0].terms.cash + total if total is not None else None,
                        min(stress, default=None),
                    )
                )
    return Report(
        tuple(p.key for p in training),
        tuple(purged),
        signals,
        tuple(scenarios),
        tuple(trials),
    )
