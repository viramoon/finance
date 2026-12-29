"""Materialize full, uncapped per-contract daily cards and independent method comparisons."""

from collections import defaultdict
from datetime import date
from decimal import Decimal as D
import json
from time import time_ns

from ...core.option_contract import tape_time_ns
from ..option_terms import OptionTerms
from ..ingest_continuity import hydrate
from .analysis import amounts, merge_audit, rebuild
from .exposure import exposure, flip
from .rows import dump
from .store import close_minute, exact, last_trade, prior, writable


def risk_inputs(rows):
    quotes = [
        (json.loads(r["eod"] or r["latest"])) for r in rows if r["eod"] or r["latest"]
    ]
    good = [q for q in quotes if q.get("spot") and q.get("gamma") is not None]
    return max(good, key=lambda q: (q["source"] == "eod", q["ms"])) if good else None


def work_counts(db, day, root):
    return [
        dict(x)
        for x in db.execute(
            """SELECT kind,COUNT(*) AS total,
        SUM(state='done') AS ready,SUM(state='empty') AS empty, SUM(state='paused') AS paused,
        SUM(state IN ('blocked','expired','retry')) AS failed,MAX(completed_ns) AS latest
        FROM work WHERE day=? AND root=? AND state!='split'
        AND kind NOT IN ('ohlc','ohlc_live') GROUP BY kind ORDER BY kind""",
            (day, root),
        )
    ]


def materialize(db, cfg, day, root):
    writable(db, cfg)
    d = date.fromisoformat(day)
    previous = str(prior(d))
    hydrate(db, cfg, day, root)
    hydrate(db, cfg, previous, root)
    reader = OptionTerms(cfg.contract_catalog)
    if (
        cfg.contract_catalog is not None
        and db.execute(
            "SELECT 1 FROM amount_repairs WHERE day=? AND root=? AND completed_ns IS NULL",
            (day, root),
        ).fetchone()
    ):
        with db:
            rebuild(db, cfg, day, root, 0, 86_400_000)
    points = set()
    unpriced = priced = 0
    evidence = db.execute(
        "SELECT * FROM source_days LEFT JOIN stream_status USING(day,root) WHERE day=? AND root=?",
        (day, root),
    ).fetchone()
    counts = merge_audit(
        json.loads(row[0])
        for row in db.execute(
            "SELECT body FROM checks WHERE day=? AND root=?", (day, root)
        )
    )
    risks = db.execute(
        "SELECT * FROM contracts WHERE day=? AND root=?", (day, root)
    ).fetchall()
    best = risk_inputs(risks)
    by_key = {(x["expiry"], x["strike"], x["right"]): x for x in risks}
    older = {
        tuple(row[:3]): row[3]
        for row in db.execute(
            "SELECT expiry,strike,right,oi FROM contracts WHERE day=? AND root=? AND oi IS NOT NULL AND expiry>=?",
            (previous, root, day),
        )
    }
    totals = defaultdict(amounts)
    at_mark = defaultdict(amounts)
    end_ms = (
        min(best["ms"], close_minute(d) * 60000)
        if best and best["source"] == "eod"
        else best["ms"]
        if best
        else 0
    )
    for r in db.execute(
        "SELECT expiry,strike,right,body,minute FROM minutes WHERE day=? AND root=?",
        (day, root),
    ):
        group = totals[tuple(r[:3])]
        for k, v in json.loads(r[3]).items():
            if v is None:
                continue
            group[k] += D(v)
            if (r[4] + 1) * 60000 <= end_ms:
                at_mark[tuple(r[:3])][k] += D(v)
    keys = sorted(by_key.keys() | totals.keys() | older.keys())
    reference = (best["source"], best["ms"], best["spot"]) if best else None
    legs = []
    eligible = 0
    positive = 0
    projected = []
    for contract in keys:
        expiry, strike, right = contract
        name = f"{root}:{expiry}:{strike}:{right}"
        terms = cfg.terms(
            reader,
            name,
            tape_time_ns(
                day, max(end_ms - 1, 0) if end_ms else close_minute(d) * 60_000 - 1
            ),
        )
        mult = terms.multiplier
        points.add(mult)
        end = terms.last or str(last_trade(root, date.fromisoformat(expiry)))
        curr = by_key.get(contract)
        oi = curr["oi"] if curr else None
        prev = older.get(contract)
        flow = totals.get(contract)
        complete = bool(flow and not flow["unpriced"])
        if flow:
            unpriced += int(flow["unpriced"])
            priced += int(flow["priced"])
        greek = (
            json.loads(curr["eod"] or curr["latest"])
            if curr and (curr["eod"] or curr["latest"])
            else None
        )
        eod_volume = greek.get("volume") if greek else None
        calibrated = (
            greek
            if (
                greek
                and curr
                and end >= day
                and reference == (greek["source"], greek["ms"], greek["spot"])
                and (
                    day != expiry
                    or (
                        greek["source"] != "eod"
                        and greek["ms"] < close_minute(d) * 60000
                    )
                )
            )
            else None
        )
        # An OI release changes the stock of open contracts. It has no
        # bearing on already observed, signed intraday flow.
        published = (
            curr is not None
            and curr["publication_ms"] is not None
            and curr["publication_ms"] <= end_ms
        )
        oi_gex = exposure(calibrated, mult, oi) if published else None
        if oi_gex is not None:
            eligible += 1
        if oi and end >= day:
            positive += 1
        if (
            oi
            and published
            and mult
            and calibrated
            and calibrated["iv"]
            and calibrated["gamma"] is not None
        ):
            try:
                close_minute(date.fromisoformat(expiry))
            except (IndexError, ValueError):
                # Do not guess a settlement clock on a non-session.
                pass
            else:
                legs.append(
                    (
                        expiry,
                        strike,
                        oi * mult * (1 if right == "C" else -1),
                        calibrated["iv"],
                    )
                )
        row = dict(
            native_id=name,
            spec_version=terms.version,
            contract_id=terms.contract_id,
            underlying_id=terms.underlying_id,
            verified_last_trade=terms.last,
            multiplier=mult,
            amount_reason=("unknown_multiplier" if flow and not complete else None),
            unpriced=exact(flow["unpriced"]) if flow else None,
            known_premium=exact(flow["known_premium"])
            if flow and flow["priced"]
            else None,
            expiry=expiry,
            strike=exact(D(strike) / 1000),
            right=right,
            last_trade=end,
            oi=str(oi) if oi is not None else None,
            previous=str(prev) if prev is not None else None,
            change=str(oi - prev) if oi is not None and prev is not None else None,
            publication_ms=curr["publication_ms"] if curr else None,
            oi_ns=str(curr["oi_ns"]) if curr and curr["oi_ns"] else None,
            volume=eod_volume or (exact(flow["volume"]) if flow else None),
            tape_volume=exact(flow["volume"]) if flow else None,
            eod_volume=eod_volume,
            premium=exact(flow["premium"]) if flow and complete else None,
            buy=exact(flow["buy"]) if flow and complete else None,
            sell=exact(flow["sell"]) if flow and complete else None,
            dealer=exact(flow["dealer"])
            if flow and flow["volume"] > flow["unknown"]
            else None,
            unknown=exact(flow["unknown"]) if flow else None,
            gamma=greek["gamma"] if greek else None,
            iv=greek["iv"] if greek else None,
            spot=greek["spot"] if greek else None,
            greek_ms=greek["ms"] if greek else None,
            spot_ms=greek["spot_ms"] if greek else None,
            greek_ns=greek["available_ns"] if greek else None,
            greek_source=greek["source"] if greek else None,
            gex=oi_gex,
        )
        marked = at_mark.get(contract)
        row["flow_gex"] = exposure(
            calibrated,
            mult,
            marked["dealer"]
            if marked and marked["volume"] > marked["unknown"]
            else None,
        )
        projected.append((day, root, *contract, end, dump(row)))
    state = work_counts(db, day, root)
    for part in state:
        part["latest"] = str(part["latest"]) if part["latest"] else None
    curve = flip(d, root, best, legs) if root in cfg.focus else []
    body = dict(
        session_date=day,
        pending=False,
        crossings=[],
        prior_date=previous,
        business_date=previous,
        multiplier=next(iter(points)) if len(points) == 1 else None,
        priced_contracts=priced,
        unpriced_contracts=unpriced,
        generated_ns=str(time_ns()),
        sources=state,
        interruptions=evidence["interruptions"] if evidence else None,
        source_conflicts=evidence["conflicts"] if evidence else None,
        stream_invalid=evidence["invalid"] if evidence else None,
        stream_open=bool(evidence["open"])
        if evidence and evidence["open"] is not None
        else None,
        released=bool(evidence and evidence["released"]),
        rejected=db.execute(
            """SELECT MAX(COALESCE(SUM(rejected),0),
                COALESCE((SELECT rejected FROM restored WHERE day=?1 AND root=?2),0))
                + (SELECT COUNT(*) FROM rejected_history WHERE day=?1 AND root=?2)
                FROM revisions WHERE day=?1 AND root=?2""",
            (day, root),
        ).fetchone()[0],
        contracts=len(keys),
        eligible=eligible,
        positive_oi=positive,
        modelled=len(legs) if curve else 0,
        spot=best["spot"] if best else None,
        valuation_ms=end_ms if best else None,
        curve=curve,
        **counts,
    )
    with db:
        db.execute("DELETE FROM cells WHERE day=? AND root=?", (day, root))
        db.executemany("INSERT INTO cells VALUES(?,?,?,?,?,?,?)", projected)
        db.execute(
            "INSERT OR REPLACE INTO reports VALUES(?,?,?)", (day, root, dump(body))
        )
        if cfg.contract_catalog is not None:
            db.execute(
                "UPDATE amount_repairs SET completed_ns=? WHERE day=? AND root=? AND completed_ns IS NULL",
                (time_ns(), day, root),
            )
        db.execute("DELETE FROM dirty WHERE day=? AND root=?", (day, root))
    return body


def publish(db, cfg, limit=100):
    if cfg.contract_catalog is not None:
        from .repair import update

        with db:
            owner = db.execute(
                "SELECT license,settings FROM option_owner WHERE id=1 AND version=1"
            ).fetchone()
            if owner:
                update(db, cfg, tuple(owner))
    rows = db.execute(
        "SELECT day,root FROM dirty ORDER BY day DESC,root LIMIT ?", (limit,)
    ).fetchall()
    for row in rows:
        materialize(db, cfg, *row)
    return len(rows)
