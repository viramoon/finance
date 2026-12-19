"""Frozen-IV spot scenarios for eligible equity contracts; no inventory inference."""

from datetime import date
from decimal import Decimal as D, localcontext
from functools import lru_cache

from .store import MORNING, close_minute, exact

# Constant in the standard normal density, rounded to 30 decimal places.
ROOT_TWO_PI = D("2.506628274631000502415765284811")
YEAR_MS = 365 * 86400000


def exposure(greek, multiplier, quantity):
    if (
        not greek
        or not multiplier
        or quantity is None
        or greek.get("gamma") is None
        or not greek.get("spot")
    ):
        return None
    unit = D(greek["gamma"]) * D(greek["spot"]) ** 2 * multiplier / 100
    return exact((unit * quantity).quantize(D("0.000001")))


@lru_cache(maxsize=4096)
def hours(day, expiry):
    # Keep wall-clock conventions fixed across DST transitions.
    return (expiry - day).days * 86400000 + close_minute(expiry) * 60000


def flip(day: date, root: str, quote, legs):
    """Each leg holds expiry, strike in mills, signed OI * multiplier and its own IV.
    Only signs are needed; common positive factors cancel at each grid point.
    A smaller covered subset must be disclosed separately.
    """
    if root in MORNING or not quote or not legs:
        return []
    when = (
        min(quote["ms"], close_minute(day) * 60000)
        if quote["source"] == "eod"
        else quote["ms"]
    )
    return list(_curve(day, root, when, quote["spot"], tuple(legs)))


@lru_cache(maxsize=12)
def _curve(day, root, when, price, legs):
    # A burst of prints does not change the OI / frozen IV scenario. Retain
    # only a few exact input sets and do not reuse across clocks or roots.
    with localcontext() as ctx:
        ctx.prec = 28
        spot = D(price)
        grid = [spot * i / 100 for i in range(90, 111)]
        # Thin 0DTE reversals can live entirely between one-percent grid points.
        near = {
            D(strike) / 1000
            for expiry, strike, _, _ in legs
            if expiry == str(day) and grid[0] < D(strike) / 1000 < grid[-1]
        }
        grid = sorted(
            set(grid) | set(sorted(near, key=lambda k: (abs(k - spot), k))[:80])
        )
        logs = [s.ln() for s in grid]
        scores = [D(0)] * len(grid)
        used = 0
        for expiry, strike, signed, iv in legs:
            left = hours(day, date.fromisoformat(expiry)) - when
            if not signed or left <= 0:
                continue
            vol = D(iv) * (D(left) / YEAR_MS).sqrt()
            logk = (D(strike) / 1000).ln()
            scale = D(signed) / (vol * ROOT_TWO_PI)
            used += 1
            for i, logspot in enumerate(logs):
                d1 = (logspot - logk) / vol + vol / 2
                if abs(d1) < 24:
                    scores[i] += scale * (-(d1**2) / 2).exp()
        if not used:
            return ()
        return tuple(
            dict(spot=exact(s), net=exact((v * s / 100).quantize(D("0.000001"))))
            for s, v in zip(grid, scores)
        )
