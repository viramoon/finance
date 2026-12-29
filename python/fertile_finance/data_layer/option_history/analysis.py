"""Reconcile prints by identity. Never count a recovered trade twice or sign a conflict."""

from __future__ import annotations
from collections import Counter, defaultdict, deque
from decimal import Decimal as D
from typing import TypedDict
import json

from ...core.option_contract import tape_time_ns
from ..option_terms import OptionTerms
from .rows import CORRECTIONS, dump, firm
from .store import VARIANTS, exact

# The first source is the comparison baseline. Denominators are explicit
# so users can combine days by volume, not by averaging percentages.
TESTS = (
    ("live", "ordered"),
    ("live", "strict"),
    ("live", "inclusive"),
    ("ordered", "strict"),
    ("ordered", "inclusive"),
    ("strict", "inclusive"),
)
STATS = (
    "base",
    "other",
    "matched",
    "conflicts",
    "quoted",
    "same_quote",
    "signed",
    "agreed",
    "weighted",
    "agreed_weight",
    "largest",
    "squares",
    "unpriced",
)
COUNTS = (
    "trades",
    "live",
    "recovered",
    "missing",
    "corrections",
    "conflicts",
    "same_ms",
    "unstable",
    "signed",
    "unusual",
)
AMOUNTS = (
    "volume",
    "premium",
    "buy",
    "sell",
    "dealer",
    "unknown",
    "unpriced",
    "priced",
    "known_premium",
)
SIDES = {"buy", "sell"}


def match(a, b):
    return a["price"] == b["price"] and a["size"] == b["size"]


def valid_book(a, ms):
    return (
        a.get("quote_ms") is not None
        and 0 <= ms - a["quote_ms"] <= 1500
        and firm(a)
        and a.get("bid_size", "0") != "0"
        and a.get("ask_size", "0") != "0"
        and 0 < D(a["bid"]) < D(a["ask"])
    )


def ratio(n, d):
    return exact((D(n) / d).quantize(D("0.00000001"))) if d else None


class Audit(TypedDict):
    counts: dict[str, int]
    tests: dict[str, dict[str, int | D]]


def audit() -> Audit:
    return Audit(
        counts=dict.fromkeys(COUNTS, 0),
        tests={b + "_" + t: dict.fromkeys(STATS, 0) for b, t in TESTS},
    )


def compare(v, a, b, ms, multiplier):
    if a:
        v["base"] += 1
    if b:
        v["other"] += 1
    if not a or not b:
        return
    if not match(a, b):
        v["conflicts"] += 1
        return
    v["matched"] += 1
    if valid_book(a, ms) and valid_book(b, ms):
        v["quoted"] += 1
        if a["bid"] == b["bid"] and a["ask"] == b["ask"]:
            v["same_quote"] += 1
    if a["side"] not in SIDES or b["side"] not in SIDES:
        return
    v["signed"] += 1
    if not multiplier:
        v["unpriced"] += 1
        if a["side"] == b["side"]:
            v["agreed"] += 1
        return
    weight = D(a["price"]) * int(a["size"]) * multiplier
    v["weighted"] += weight
    v["squares"] += weight * weight
    v["largest"] = max(v["largest"], weight)
    if a["side"] == b["side"]:
        v["agreed"] += 1
        v["agreed_weight"] += weight


def merge_audit(values):
    merged = audit()
    for item in values:
        for k, n in item["counts"].items():
            merged["counts"][k] += n
        for test, stats in item["tests"].items():
            target = merged["tests"][test]
            for k, n in stats.items():
                if k == "largest":
                    target[k] = max(target[k], D(n))
                else:
                    target[k] = target[k] + D(n)
    comparisons = []
    for pair, s in merged["tests"].items():
        comparisons.append(
            dict(
                pair=pair,
                base=int(s["base"]),
                other=int(s["other"]),
                matched=int(s["matched"]),
                conflicts=int(s["conflicts"]),
                quoted=int(s["quoted"]),
                same_quote=int(s["same_quote"]),
                signed=int(s["signed"]),
                agreed=int(s["agreed"]),
                unpriced=int(s["unpriced"]),
                premium=None if s["unpriced"] else exact(s["weighted"]),
                agreed_premium=None if s["unpriced"] else exact(s["agreed_weight"]),
                coverage=ratio(s["matched"], s["other"]),
                quote_rate=ratio(s["same_quote"], s["quoted"]),
                signed_rate=ratio(s["signed"], s["matched"]),
                agreement=ratio(s["agreed"], s["signed"]),
                weighted=None
                if s["unpriced"]
                else ratio(s["agreed_weight"], s["weighted"]),
                max_weight=None
                if s["unpriced"]
                else ratio(s["largest"], s["weighted"]),
                effective=None
                if s["unpriced"]
                else ratio(s["weighted"] ** 2, s["squares"]),
            )
        )
    return {**merged["counts"], "comparisons": comparisons}


def amounts():
    return dict.fromkeys(AMOUNTS, D(0))


def assess(row, multiplier, current):
    variants = {k: json.loads(row[k]) for k in VARIANTS if row[k] is not None}
    choice = next(iter(variants))
    best = variants[choice]
    m = row["ms"]
    if row["condition"] in CORRECTIONS:
        if current:
            current["counts"]["corrections"] += 1
        return best, "correction"
    if row["disputed"]:
        return best, "conflict"
    if current:
        for k, v in current["tests"].items():
            left, right = k.split("_")
            if left in variants or right in variants:
                compare(v, variants.get(left), variants.get(right), m, multiplier)
    if any(not match(x, best) for x in variants.values()):
        return best, "conflict"
    if "strict" in variants and "inclusive" in variants:
        a, b = variants["strict"], variants["inclusive"]
        if (a["side"], a.get("bid"), a.get("ask")) != (
            b["side"],
            b.get("bid"),
            b.get("ask"),
        ):
            return best, "unstable"
    if any(x["side"] != best["side"] for x in variants.values()):
        return best, "unstable"
    if best["side"] not in SIDES:
        return best, "unknown"
    if choice in ("live", "ordered"):
        return best, "ordered"
    if len(variants) == 1:
        return best, "single"
    return best, "consistent"


def rebuild(db, cfg, day: str, root: str, lo: int, hi: int):
    """Recompute changed whole minutes plus a trailing minute for 500 ms sweep clusters."""
    reader = OptionTerms(cfg.contract_catalog)
    start_ns = tape_time_ns(day, 0)
    minimum = D(cfg.premium)
    first = lo // 60000
    end = min(1440, (hi + 59999) // 60000 + 1)
    start = first * 60000
    db.execute(
        "DELETE FROM checks WHERE day=? AND root=? AND minute>=? AND minute<?",
        (day, root, first, end),
    )
    db.execute(
        "DELETE FROM minutes WHERE day=? AND root=? AND minute>=? AND minute<?",
        (day, root, first, end),
    )
    groups = defaultdict(amounts)
    metrics = defaultdict(audit)
    updates = []
    windows = {}
    carry_changed = False

    def save():
        db.executemany(
            "UPDATE pairs SET unusual=?,cluster=?,quality=? WHERE id=?", updates
        )
        updates.clear()

    # A single cross-minute sweep is seeded from the last 500 ms. Every
    # contributing leg is retained, but a cluster is never another trade.
    for r in db.execute(
        """SELECT * FROM pairs INDEXED BY by_time
        WHERE day=? AND root=? AND ms>=? AND ms<? ORDER BY ms,
        CAST(json_extract(live,'$.stream_start_ns') AS INTEGER) NULLS LAST,
        CAST(json_extract(live,'$.trade_order') AS INTEGER) NULLS LAST,seq,exchange,condition,expiry,strike,right""",
        (day, root, start - 500, end * 60000),
    ):
        m = r["ms"]
        minute = m // 60000
        key = (r["expiry"], r["strike"], r["right"])
        name = f"{root}:{key[0]}:{key[1]}:{key[2]}"
        terms = cfg.terms(reader, name, start_ns + m * 1_000_000)
        mult = terms.multiplier
        result = metrics[minute] if m >= start else None
        best, quality = assess(r, mult, result)
        vol = int(best["size"])
        premium = D(best["price"]) * vol * mult if mult else None
        signed = quality in ("ordered", "consistent")
        cluster = None
        if signed and premium is not None:
            identity = (key, terms.version, best["side"])
            if identity not in windows:
                windows[identity] = (deque(), Counter(), D(0))
            legs, venues, total = windows[identity]
            while legs and legs[0][0] < m - 500:
                _, venue, amount = legs.popleft()
                total -= amount
                venues[venue] -= 1
                if not venues[venue]:
                    del venues[venue]
            legs.append((m, r["exchange"], premium))
            venues[r["exchange"]] += 1
            total += premium
            # A previous sweep may have started before the 500 ms seed.
            consumed = (
                r["cluster"] is not None
                if result is None
                else len(venues) > 1 and total >= minimum
            )
            if consumed:
                cluster = exact(total)
                del windows[identity]
            else:
                windows[identity] = (legs, venues, total)
        if result is None:
            continue
        stats = result["counts"]
        usable = quality not in ("conflict", "correction")
        large = (
            usable
            and premium is not None
            and (premium >= minimum or cluster is not None)
        )
        if (large, cluster, quality) != (r["unusual"], r["cluster"], r["quality"]):
            if m >= end * 60000 - 500 and (
                r["cluster"] is not None or cluster is not None
            ):
                carry_changed = True
            updates.append((large, cluster, quality, r["id"]))
            if len(updates) >= 4096:
                save()
        if quality == "correction":
            continue
        if not usable:
            stats["conflicts"] += 1
            continue
        stats["trades"] += 1
        stats["live"] += int(bool(r["live"]))
        stats["recovered"] += int(not r["live"])
        stats["same_ms"] += int(best.get("quote_ms") == m)
        stats["unstable"] += int(quality in ("unstable", "single"))
        stats["missing"] += int(not valid_book(best, m))
        stats["signed"] += int(signed)
        stats["unusual"] += int(large)
        totals = groups[(*key, minute)]
        totals["volume"] += vol
        if premium is None:
            totals["unpriced"] += vol
        else:
            totals["priced"] += vol
            totals["premium"] += premium
            totals["known_premium"] += premium
            if signed:
                totals[best["side"]] += premium
        if signed:
            totals["dealer"] += D(best["dealer"])
        else:
            totals["unknown"] += vol
    save()
    db.executemany(
        "INSERT INTO minutes VALUES(?,?,?,?,?,?,?)",
        (
            (
                day,
                root,
                *key,
                dump(
                    {
                        k: exact(v)
                        if k not in ("premium", "buy", "sell") or not totals["unpriced"]
                        else None
                        for k, v in totals.items()
                    }
                ),
            )
            for key, totals in groups.items()
        ),
    )
    db.executemany(
        "INSERT INTO checks VALUES(?,?,?,?)",
        (
            (day, root, minute, json.dumps(value, default=exact, separators=(",", ":")))
            for minute, value in metrics.items()
        ),
    )
    dirty(db, day, root)
    if carry_changed and end < 1440:
        rebuild(db, cfg, day, root, end * 60000, (end + 1) * 60000)


def dirty(db, day, root):
    db.execute("INSERT OR IGNORE INTO dirty VALUES(?,?)", (str(day), root))
