"""Replayable bounded search over an approved set of daily-ridge lags."""

from bisect import bisect_left
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from decimal import Decimal, localcontext
import re
from statistics import mean, pstdev

from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_digest, check_int, digest, encode

METHODS = ("grid", "random", "sobol", "bayes")
SEARCH_VERSION = "lag-search-v1"
type Scores = Mapping[int, str | None] | Sequence[tuple[int, str | None]]


@dataclass(frozen=True)
class FrozenRound:
    """Bind upstream identity, every complete round and this round's entire batch."""

    version: str
    context: str
    method: str
    seed: int
    lookbacks: tuple[int, ...]
    budget: int
    batch_size: int
    number: int
    accepted: tuple[tuple[int, str | None], ...]
    evidence: tuple[tuple[int, str], ...]
    candidates: tuple[int, ...]

    @property
    def key(self) -> str:
        return digest(encode(asdict(self)))

    def check_proposals(self, proposals: Iterable[str]) -> None:
        """Compare with local replay, never elect a proposal by arrival order."""
        expected = self.key
        for proposal in proposals:
            if check_digest(proposal) != expected:
                raise ValueError("Conflicting round proposal")


def _score(text: str | None) -> str | None:
    if text is None:
        return None
    if (
        not isinstance(text, str)
        or len(text) > 80
        or not re.fullmatch(r"-?(0|[1-9][0-9]*)(\.[0-9]+)?(E[+-]?[0-9]{1,3})?", text)
    ):
        raise ValueError("Expected a decimal rank IC or null")
    value = Decimal(text)
    if value.copy_abs() > 1 or len(value.as_tuple().digits) > RESEARCH_CONTEXT.prec:
        raise ValueError("Rank IC outside its range or research precision")
    return str(value.normalize()) if value else "0"


def _accepted(lookbacks: tuple[int, ...], scores: Scores) -> dict[int, str | None]:
    values = scores.items() if isinstance(scores, Mapping) else scores
    result = {}
    for lag, text in values:
        if type(lag) is not int or lag not in lookbacks:
            raise ValueError("Candidate was not approved")
        value = _score(text)
        if result.setdefault(lag, value) != value:
            raise ValueError("Conflicting candidate results")
    return result


def _order(
    space: tuple[int, ...], method: str, budget: int, seed: int
) -> tuple[int, ...]:
    size = len(space)
    if method == "grid":
        if budget == 1:
            return (space[(size - 1) // 2],)
        intervals = budget - 1
        return tuple(
            space[(index * (size - 1) + intervals // 2) // intervals]
            for index in range(budget)
        )
    if method == "random":
        # An independent fixed pseudorandom priority per lag, without replacement.
        return tuple(
            sorted(space, key=lambda lag: digest(encode(["random", seed, lag])))
        )
    # First dimension of Sobol, Gray-code order with a seeded digital shift.
    # At 2**bits >= size the dyadic net hits every bucket. Keep first visits.
    bits = (size - 1).bit_length()
    shift = int(digest(encode(["shift", seed]))[:8], 16) if seed else 0
    points = {}
    for index in range(1 << bits):
        gray = index ^ (index >> 1)
        point = shift
        for bit in range(bits):
            if gray & (1 << bit):
                point ^= 1 << (31 - bit)
        points[space[(point * size) >> 32]] = None
    return tuple(points)


def _conditional(
    lag: int,
    knots: list[int],
    residuals: dict[int, Decimal],
    kernel: dict[int, Decimal],
) -> tuple[Decimal, Decimal]:
    """Mean residual and relative variance under an exponential GP covariance."""
    index = bisect_left(knots, lag)
    if index == 0 or index == len(knots):
        endpoint = knots[0] if index == 0 else knots[-1]
        p = kernel[abs(lag - endpoint)]
        return p * residuals[endpoint], 1 - p * p

    # The 1-D exponential kernel is Markov. Conditioning on both neighbors is
    # equivalent to conditioning on all points for noiseless evaluations.
    left, right = knots[index - 1], knots[index]
    p, q = kernel[lag - left], kernel[right - lag]
    a, b = 1 - p * p, 1 - q * q
    denominator = 1 - (p * q) ** 2
    prediction = p * b * residuals[left] + q * a * residuals[right]
    return prediction / denominator, a * b / denominator


def _batch(
    order: tuple[int, ...],
    prior: dict[int, str | None],
    size: int,
    kernel: dict[int, Decimal],
) -> tuple[int, ...]:
    available = [lag for lag in order if lag not in prior]
    data = {lag: Decimal(v) for lag, v in prior.items() if v is not None}
    if not kernel or len(data) < 2:
        return tuple(available[:size])

    center = mean(data.values())
    scale = max(pstdev(data.values()), Decimal("0.001"))
    residuals = {lag: value - center for lag, value in data.items()}
    batch = []
    for _ in range(size):
        knots = sorted(residuals)
        predictions = {
            lag: _conditional(lag, knots, residuals, kernel) for lag in available
        }

        def acquisition(lag: int) -> Decimal:
            prediction, variance = predictions[lag]
            return prediction + 2 * scale * variance.sqrt()

        chosen = max(available, key=acquisition)
        # Kriging believer. Reserve at the conditional mean without observing
        # the actual score until every outcome from the batch is accepted.
        residuals[chosen] = predictions[chosen][0]
        batch.append(chosen)
        available.remove(chosen)
    return tuple(batch)


def _space(lookbacks: Sequence[int]) -> tuple[int, ...]:
    space = tuple(lookbacks)
    check_int(len(space), low=1, high=251)
    for lag in space:
        check_int(lag, low=2, high=252)
    if space != tuple(sorted(set(space))):
        raise ValueError("Lookbacks must be unique and increasing")
    return space


def selection_diagnostics(lookbacks: Sequence[int], scores: Scores) -> dict:
    """Use daily-ridge's IC, then shortest lag. Do not interpolate untested lags."""
    space = _space(lookbacks)
    with localcontext(RESEARCH_CONTEXT):
        values = _accepted(space, scores)
        observed = {lag: Decimal(v) for lag, v in values.items() if v is not None}
        if not observed:
            return {
                "best_lag": None,
                "best_score": None,
                "tied": 0,
                "boundary": None,
                "neighbors": [],
            }
        best = max(observed.values())
        ties = sorted(k for k, v in observed.items() if v == best)
        chosen = ties[0]
        index = space.index(chosen)
        neighbors = []
        for j in (index - 1, index + 1):
            if 0 <= j < len(space):
                lag = space[j]
                neighbors.append(
                    {
                        "lag": lag,
                        "evaluated": lag in values,
                        "gap": str(best - observed[lag]) if lag in observed else None,
                    }
                )
        return {
            "best_lag": chosen,
            "best_score": str(best),
            "tied": len(ties),
            "boundary": chosen in (space[0], space[-1]),
            "neighbors": neighbors,
        }


def freeze_round(
    lookbacks: Sequence[int],
    *,
    context: str,
    method: str,
    seed: int,
    budget: int,
    batch_size: int,
    scores: Scores,
    evidence: Mapping[int, str] | None = None,
) -> FrozenRound:
    """Replay the prefix and reject out-of-round results. Empty means exhausted.

    Call after upstream authorization and result verification. A missing key is
    still pending. A verified but undefined IC (None) spends one observation.
    The caller must separately enforce cancellation, attempts and resource caps.
    """
    check_digest(context)
    if method not in METHODS:
        raise ValueError("Unknown search method")
    space = _space(lookbacks)
    check_int(seed, low=0, high=2**31 - 1)
    check_int(budget, low=1, high=len(space))
    check_int(batch_size, low=1, high=len(space))
    with localcontext(RESEARCH_CONTEXT):
        received = _accepted(space, scores)
        if len(received) > budget:
            raise ValueError("Accepted results exceed the frozen budget")
        if evidence is not None:
            if evidence.keys() != received.keys():
                raise ValueError("Incomplete evidence for accepted scores")
            for lag, key in evidence.items():
                check_int(lag, low=2, high=252)
                check_digest(key)

        order = _order(space, method, budget, seed)
        kernel = {}
        if method == "bayes":
            span = space[-1] - space[0]
            length = max(Decimal(1), Decimal(span) / 4)
            kernel = {d: (-Decimal(d) / length).exp() for d in range(1, span + 1)}

        prior = {}
        number = 1
        candidates = ()
        while len(prior) < budget:
            size = min(batch_size, budget - len(prior))
            candidates = _batch(order, prior, size, kernel)
            if not all(lag in received for lag in candidates):
                if received.keys() - prior.keys() - set(candidates):
                    raise ValueError("Result from an unfrozen future round")
                break
            prior.update((lag, received[lag]) for lag in candidates)
            number += 1
            candidates = ()
        return FrozenRound(
            SEARCH_VERSION,
            context,
            method,
            seed,
            space,
            budget,
            batch_size,
            number,
            tuple(sorted(prior.items())),
            tuple((lag, evidence[lag]) for lag in sorted(prior)) if evidence else (),
            candidates,
        )


def propose(
    lookbacks: Sequence[int],
    *,
    method: str,
    seed: int,
    budget: int,
    batch_size: int,
    scores: Scores,
) -> tuple[int, ...]:
    """Return the whole frozen batch, including previously completed siblings."""
    return freeze_round(
        lookbacks,
        context=digest(encode(SEARCH_VERSION)),
        method=method,
        seed=seed,
        budget=budget,
        batch_size=batch_size,
        scores=scores,
    ).candidates
