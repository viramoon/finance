"""Seeded discrete search. Only previously measured training scores guide proposals."""

from collections import Counter
from decimal import Decimal
from math import prod
from random import Random


def _decode(index, widths):
    code = []
    for width in reversed(widths):
        index, digit = divmod(index, width)
        code.append(digit)
    return tuple(reversed(code))


def _untried(rng, widths, size, tried):
    # Select a rank among unused indices without materializing the product.
    rank = rng.randrange(size - len(tried))
    for used in sorted(tried):
        if used > rank:
            break
        rank += 1
    return rank


def _posterior(rng, widths, size, tried, ranked):
    # A categorical tree-structured Parzen estimator, independent dimensions.
    # Uniform Dirichlet pseudo-counts avoid a zero likelihood for unseen levels.
    count = max(1, (len(ranked) + 3) // 4)
    good = [Counter(p[i] for p in ranked[:count]) for i in range(len(widths))]
    rest = [Counter(p[i] for p in ranked[count:]) for i in range(len(widths))]
    if size - len(tried) <= 128:
        pool = [k for k in range(size) if k not in tried]
        rng.shuffle(pool)
    else:
        choices = {}
        for _ in range(64):
            proposal = 0
            for width, levels in zip(widths, good, strict=True):
                sample = rng.randrange(width + count)
                if sample < width:
                    digit = sample
                else:
                    sample -= width
                    digit = 0
                    for digit, frequency in levels.items():
                        sample -= frequency
                        if sample < 0:
                            break
                proposal = proposal * width + digit
            if proposal not in tried:
                choices[proposal] = None
        for _ in range(16):
            proposal = rng.randrange(size)
            if proposal not in tried:
                choices[proposal] = None
        pool = list(choices)
    if not pool:
        return _untried(rng, widths, size, tried)

    # The categorical normalizers do not depend on the proposed point.
    # Compare exact integer ratios without rounding a likelihood to float.
    pick = None
    numerator, denominator = 0, 1
    for index in pool:
        point = _decode(index, widths)
        a = prod(levels[v] + 1 for levels, v in zip(good, point, strict=True))
        b = prod(levels[v] + 1 for levels, v in zip(rest, point, strict=True))
        if a * denominator > b * numerator:
            pick = index
            numerator, denominator = a, b
    return pick


def search(spec, measure):
    """Return all distinct trials and the index of the best eligible training objective."""
    keys = sorted(spec["space"])
    options = [spec["space"][name] for name in keys]
    widths = [len(levels) for levels in options]
    size = prod(widths)
    rng = Random(spec["seed"])
    method = spec["method"]
    tried = set()
    records = []
    ranking = []
    warmup = min(8, max(3, len(widths) + 1))
    for i in range(min(size, spec["budget"])):
        phase = method
        if method == "grid":
            index = i
        elif method == "bayes" and i >= warmup and len(ranking) >= 2 and (i + 1) % 5:
            index = _posterior(rng, widths, size, tried, [r[2] for r in ranking])
        else:
            phase = (
                "random"
                if method == "random"
                else ("warmup" if i < warmup else "explore")
            )
            index = _untried(rng, widths, size, tried)
        tried.add(index)
        digits = _decode(index, widths)
        params = {
            name: levels[d]
            for name, levels, d in zip(keys, options, digits, strict=True)
        }
        row = measure(params)
        records.append(dict(number=i + 1, phase=phase, parameters=params, **row))
        if row["score"] is not None:
            ranking.append((Decimal(row["score"]), i, digits))
            # Stable ties prefer the first tested choice.
            ranking.sort(key=lambda r: r[0], reverse=spec["direction"] == "max")
    return records, ranking[0][1] if ranking else None, size
