"""Publish one reviewed record at a time. No panel, function, model or session transfer."""

from dataclasses import fields
from decimal import Decimal
from pathlib import Path
import time

from ...domain.strategy_lab import validate_config
from ..lab_files import digest, encode, load, locked, store
from ..strategy_library import _private
from .data import Source, day_ns, from_pin, parse_utc, require
from .forms import (
    SHA,
    RELATED,
    related,
    identified,
    feedback,
    numeric,
    plain,
    reference,
    slug,
    validated_exhibits,
)
from .ledger import LIMIT, REVIEW, Ledger, _head, _history, _round
from . import model_evidence

SCHEMA = "research-round.v1"
REGISTRATION = "number parent registered_at change expected hypothesis method".split()
DECISION = "verdict finding counterexample next_step feedback".split()
EVIDENCE = "data scope venue trials exhibits models failure_count".split()


def _fields(row, expected):
    require(
        isinstance(row, dict) and set(row) == set(expected),
        "unexpected fields in research delivery",
    )


def _list(seq, n):
    require(isinstance(seq, list) and len(seq) <= n, "invalid or oversized collection")
    return seq


def _decimal(v):
    require(isinstance(v, str), "decimal metrics must be exact strings")
    return Decimal(numeric(v))


def _numbers(row, keys):
    _fields(row, keys.split())
    for k, v in row.items():
        if k in ("date", "start", "end"):
            day_ns(v)
        elif k in (
            "trades",
            "bucket",
            "count",
            "periods",
            "passed_gates",
            "passed_score",
            "funded",
        ):
            require(type(v) is int and 0 <= v <= 500000, "invalid count")
        elif v is not None:
            _decimal(v)


def _groups(seq):
    require(len(_list(seq, 5)) == 5, "expected five groups")
    for i, g in enumerate(seq, 1):
        _numbers(g, "bucket count mean_return")
        require(
            g["bucket"] == i and (g["count"] == 0) == (g["mean_return"] is None),
            "invalid group count or number",
        )


def _stamp(row, key, intraday):
    day = row[key]
    ns = day_ns(day)
    if not intraday:
        return ns
    stamp = row["at" if key == "date" else key + "_at"]
    require(len(stamp) == 30 and stamp[:10] == day, "inconsistent bar timestamp")
    return parse_utc(stamp)


def _curve(t, data):
    run = t["result"]
    full = "validation_start" in run
    intraday = "start_at" in data
    boundary = _stamp(data, "validation_start", intraday)
    start = _stamp(data, "start", intraday) if full else boundary
    end = _stamp(data, "end", intraday)
    curve = _list(t["curve"], 1500 if full else 120)
    require(
        curve and (full or "equity_curve" not in run and "curve_digest" not in t),
        "missing path or boundary",
    )
    times = []
    for p in curve:
        expected = {"date", "total_return", "drawdown"}
        if intraday:
            expected.add("at")
        if full and "benchmark_return" in p:
            expected.add("benchmark_return")
            require(_decimal(p["benchmark_return"]) > -1, "invalid buy-and-hold return")
        _fields(p, expected)
        require(
            _decimal(p["total_return"]) >= -1 and 0 <= _decimal(p["drawdown"]) <= 1,
            "invalid path value",
        )
        times.append(_stamp(p, "date", intraday))
    require(
        times == sorted(set(times))
        and times[0] == start
        and times[-1] == end
        and boundary in times,
        "invalid path coverage",
    )
    if full:
        require(
            run.get("equity_curve", curve) == curve
            and run["validation_start"] == data["validation_start"]
            and curve[0]["total_return"] == curve[0]["drawdown"] == "0"
            and curve[-1]["total_return"] == run["metrics"]["total_return"],
            "inconsistent full-window evidence",
        )
    parts = _list(t["segments"], 3)
    prior = boundary - 1
    for p in parts:
        extras = {"start_at", "end_at"} if intraday else set()
        _fields(p, {"start", "end", "total_return", "trades"} | extras)
        _numbers(
            {k: v for k, v in p.items() if k not in extras},
            "start end total_return trades",
        )
        first, last = (_stamp(p, k, intraday) for k in ("start", "end"))
        require(prior < first <= last <= end, "invalid segment order")
        prior = last
    require(
        parts
        and _stamp(parts[0], "start", intraday) == boundary
        and prior == end
        and sum(p["trades"] for p in parts) == t["funnel"]["funded"],
        "invalid segment coverage",
    )


def _trial(t, data):
    _fields(
        t,
        "label result factors primary_factor curve segments stops horizon_days horizon_groups path_digest replayable funnel".split()
        + [
            k
            for k in (
                "holding_bars",
                "missing_signals",
                "missing_labels",
                "curve_digest",
            )
            if k in t
        ],
    )
    plain(t["label"], 192)
    require(
        SHA.fullmatch(t["path_digest"]) and type(t["replayable"]) is bool,
        "invalid trial",
    )
    for k in ("stops", "missing_signals", "missing_labels"):
        require(
            type(t.get(k, 0)) is int and 0 <= t.get(k, 0) <= 500000,
            "invalid trial metrics",
        )
    for k in ("horizon_days", "holding_bars"):
        require(
            type(t.get(k, 1)) is int and 1 <= t.get(k, 1) <= 100000,
            "invalid horizon or holding period",
        )
    require(
        not t["replayable"]
        or t.get("holding_bars", 1) == 1
        and not t.get("missing_signals")
        and "start_at" not in data,
        "unregistered execution mode",
    )
    factors = [reference(**f) for f in _list(t["factors"], 32)]
    require(reference(**t["primary_factor"]) in factors, "missing primary factor")
    _groups(t["horizon_groups"])
    _curve(t, data)
    run = t["result"]
    _fields(
        run,
        "run_id strategy_id version config metrics factors validation_metrics validation_sharpe training_periods validation_periods".split()
        + [k for k in ("equity_curve", "validation_start") if k in run],
    )
    reference(run["strategy_id"], run["version"])
    validate_config(run["config"], len(factors))
    require(
        SHA.fullmatch(run["run_id"])
        and all(
            type(run[k]) is int and 0 < run[k] <= 500000
            for k in ("training_periods", "validation_periods")
        ),
        "invalid period count",
    )
    if "curve_digest" in t:
        require(
            SHA.fullmatch(t["curve_digest"])
            and len(t["curve"])
            < min(1500, run["training_periods"] + run["validation_periods"] + 1),
            "unexpected enhanced path digest",
        )
    for metric in ("metrics", "validation_metrics"):
        _numbers(
            run[metric],
            "annual_return total_return sharpe max_drawdown p95_drawdown trades",
        )
    val = run["validation_metrics"]
    require(
        run["validation_sharpe"] == (val["sharpe"] if val["trades"] else None),
        "sharpe mismatch",
    )
    f = t["funnel"]
    _numbers(f, "periods passed_gates passed_score funded")
    require(
        run["validation_periods"]
        == f["periods"]
        >= f["passed_gates"]
        >= f["passed_score"]
        >= f["funded"]
        == val["trades"]
        >= t["stops"],
        "trade count mismatch",
    )
    missing = t.get("missing_signals", 0)
    missing_labels = t.get("missing_labels", 0)
    require(
        missing_labels <= missing <= f["periods"]
        and sum(g["count"] for g in t["horizon_groups"]) + missing_labels
        == max(0, f["periods"] - t["horizon_days"] + 1),
        "horizon count mismatch",
    )
    for link, item in zip(factors, _list(run["factors"], 32), strict=True):
        expected = {"id", "quintiles", "p95_drawdown"}
        require(
            set(item) in (expected, expected | {"cutpoints"})
            and item["id"] == link["id"],
            "factor mismatch",
        )
        if item["p95_drawdown"] is not None:
            _decimal(item["p95_drawdown"])
        for v in _list(item.get("cutpoints", []), 4):
            _decimal(v)
        _groups(item["quintiles"])
        require(
            sum(g["count"] for g in item["quintiles"]) + missing == f["periods"],
            "factor count mismatch",
        )


def _model(meta):
    expected = set(
        "id version digest architecture venue validation_loss loss_limit meets_threshold inputs outputs strategy_id strategy_version trained_through".split()
    )
    _fields(
        meta,
        expected | (meta.keys() & {"object_ref", "effects", *model_evidence.FIELDS}),
    )
    if "object_ref" in meta:
        bare = {k: v for k, v in meta.items() if k != "object_ref"}
        require(identified("model_artifact", bare) == meta, "invalid model reference")
    reference(meta["id"], meta["version"])
    day_ns(meta["trained_through"])
    plain(meta["architecture"], 128)
    require(
        SHA.fullmatch(meta["digest"])
        and meta["venue"] in ("local_worker", "simulated_colab", "hosted_colab"),
        "invalid model identity",
    )
    a, b = [_decimal(meta[k]) for k in ("validation_loss", "loss_limit")]
    require(
        min(a, b) >= 0 and (a <= b) is meta["meets_threshold"],
        "inconsistent technical limit",
    )
    for s in _list(meta["inputs"], 32):
        plain(s, 128)
    if meta["strategy_id"] is not None:
        reference(meta["strategy_id"], meta["strategy_version"])
        require("effects" not in meta, "not a standalone experiment")
    else:
        require(meta["strategy_version"] is None, "partial strategy reference")
    for field in ("outputs", "effects"):
        for v in _list(meta.get(field, []), 8):
            _fields(v, "name role unit horizon limit".split())
            slug(v["name"])
            plain(v["unit"], 64)
            require(
                type(v["horizon"]) is int
                and 1 <= v["horizon"] <= 64
                and v["role"]
                in ("forecast", "feature", "score", "risk_cap", "risk_filter"),
                "unrecognized model role",
            )
            if v["limit"] is not None:
                _decimal(v["limit"])
    model_evidence.validate(
        {k: v for k, v in meta.items() if k in model_evidence.FIELDS},
        meta["inputs"],
        [v["name"] for v in meta["outputs"]],
        meta["validation_loss"],
    )


def validate(payload, transport):
    _fields(payload, ["schema", "header", "round", "inputs"])
    require(
        payload["schema"] == SCHEMA and len(encode(payload)) < LIMIT,
        "invalid or oversized delivery",
    )
    header, r = payload["header"], payload["round"]
    _fields(header, ["id", "title", "question", "documents"])
    slug(header["id"])
    plain(header["title"], 256)
    plain(header["question"])
    for doc in _list(header["documents"], 32):
        reference(**doc)
    links = {k: r[k] for k in RELATED if k in r}
    require(related(**links) == links, "invalid round links")
    _fields(r, [*REGISTRATION, *links, *DECISION, *EVIDENCE, "digest"])
    require(
        digest({k: v for k, v in r.items() if k != "digest"}) == r["digest"]
        and SHA.fullmatch(r["scope"])
        and type(r["number"]) is int
        and 1 <= r["number"] <= 999999
        and type(r["failure_count"]) is int
        and r["failure_count"] >= 0
        and r["venue"] in ("local_worker", "simulated_colab", "hosted_colab"),
        "invalid round",
    )
    require(
        (r["number"] == 1 and r["parent"] is None)
        or (r["number"] > 1 and SHA.fullmatch(r["parent"])),
        "unexpected parent",
    )
    for name in (
        "hypothesis",
        "method",
        "expected",
        "change",
        "finding",
        "counterexample",
        "next_step",
    ):
        plain(r[name])
    checked = {
        k: v["observation"] if v["status"] == "clear" else v
        for k, v in r["feedback"].items()
    }
    require(
        r["verdict"] in REVIEW | {"aborted"}
        and feedback(**checked, verdict=r["verdict"]) == r["feedback"],
        "unreviewed delivery",
    )
    validated_exhibits(r["exhibits"])
    require(
        (r["verdict"] == "aborted") == (not r["trials"] and not r["exhibits"]),
        "missing evidence",
    )
    for m in _list(r["models"], 32):
        _model(m)
    d = r["data"]
    intraday = "start_at" in d
    time_fields = {"start_at", "end_at", "validation_start_at"} if intraday else set()
    optional_dates = (
        set() if intraday else {"first_signal", "first_settlement", "first_target"}
    )
    _fields(
        d,
        set(
            "domain instrument frequency version digest start end validation_start annual_periods as_of fields clock".split()
        )
        | (optional_dates & d.keys())
        | time_fields
        | ({"observations_only"} & d.keys()),
    )
    if optional_dates & d.keys():
        require(
            "first_signal" in d
            and d["validation_start"] == d.get("first_settlement", d["first_signal"])
            and day_ns(d["start"]) <= day_ns(d["first_signal"]) <= day_ns(d["end"])
            and all(
                day_ns(d["first_signal"]) < day_ns(d[k]) <= day_ns(d["end"])
                for k in ("first_settlement", "first_target")
                if k in d
            ),
            "invalid validation dates",
        )
    require(
        _stamp(d, "start", intraday)
        <= _stamp(d, "validation_start", intraday)
        <= _stamp(d, "end", intraday)
        and (not intraday or d["frequency"] == "1m")
        and type(d["annual_periods"]) is int
        and 1 <= d["annual_periods"] <= (1000000 if d["frequency"] == "1m" else 366)
        and (d["frequency"] != "1m" or intraday or r["verdict"] == "aborted")
        and parse_utc(d["as_of"]) <= parse_utc(r["registered_at"]) <= time.time_ns(),
        "invalid sample",
    )
    if "observations_only" in d:
        require(
            d["observations_only"] is True and not r["trials"] and not r["models"],
            "observations cannot be trades",
        )
    for t in _list(r["trials"], 32):
        _trial(t, d)
    pins = payload["inputs"]
    require(
        isinstance(pins, dict) and 1 <= len(pins) <= 32, "source references missing"
    )
    primary = False
    for alias, pin in pins.items():
        slug(alias)
        require(
            set(pin) <= {v.name for v in fields(Source)} | {"manifest"},
            "unsupported pin",
        )
        q = from_pin(transport, pin)
        require(
            q.pin() == pin and q.manifest.envelope.license.cross_device,
            "no current cross-device permission",
        )
        primary |= (
            q.ref.id == d["domain"]
            and q.ref.hex_digest == d["digest"]
            and q.ref.version_key == d["version"]
            and q.request.instrument == d["instrument"]
            and q.request.clock == d["clock"]
            and q.request.as_of == d["as_of"]
            and (q.request.frequency or "event") == d["frequency"]
            and list(q.fields) == d["fields"]
            and q.request.start <= d["start"] <= d["end"] <= q.request.end
        )
    require(primary, "no matching primary input")


def export_round(workspace, id, number):
    ledger = Ledger(workspace.root, id)
    rows = ledger.rounds()
    require(type(number) is int and 1 <= number <= len(rows), "unknown round")
    plan, _ = ledger.retained(number)
    pins = plan["inputs"] if "inputs" in plan else {"primary": plan["query"]}
    payload = dict(
        schema=SCHEMA, header=ledger.header, round=rows[number - 1], inputs=pins
    )
    validate(payload, workspace.transport)
    key = digest(payload)
    name = f"{id}@{number}-{key}.json"
    with locked(workspace.root):
        store(workspace.root, f"study-outbox/{name}", payload)
    return dict(name=name, sha256=key, round=number, id=id, bytes=len(encode(payload)))


def receive(workspace, approved_sha256):
    """Append only to an exact reviewed prefix. A receipt never installs a binding."""
    require(SHA.fullmatch(approved_sha256), "expected approved delivery SHA-256")
    inbox = Path(workspace.root) / "study-inbox"
    _private(inbox, directory=True)
    payload = load(inbox / (approved_sha256 + ".json"), LIMIT)
    require(digest(payload) == approved_sha256, "unapproved delivery")
    validate(payload, workspace.transport)
    ledger = Ledger(workspace.root, **payload["header"])
    r = payload["round"]
    with locked(workspace.root):
        head = _head(ledger.folder)
        current = _history(ledger.folder, head)
        n = r["number"]
        if n <= len(current):
            node = head["rounds"][n - 1]
            require(
                current[n - 1] == r and node.get("received") == approved_sha256,
                "conflicting history",
            )
            return r["digest"]
        require(
            not head["pending"]
            and n == len(current) + 1
            and (
                not current
                or (
                    current[-1]["digest"] == r["parent"]
                    and current[-1]["verdict"] != "pending"
                    and parse_utc(current[-1]["registered_at"])
                    <= parse_utc(r["registered_at"])
                )
            ),
            "missing prefix or outstanding review",
        )
        intent = ledger.put(
            dict(
                header=digest(ledger.header),
                plan=dict(schema=SCHEMA, inputs=payload["inputs"], sample=r["data"]),
                display={k: r[k] for k in [*REGISTRATION, *RELATED] if k in r},
            )
        )
        outcome = ledger.put(
            dict(
                intent=intent,
                display={k: r[k] for k in EVIDENCE},
                metrics=ledger.put({"delivery": approved_sha256}),
                series=None,
                failures=[],
            )
        )
        review = ledger.put(dict(outcome=outcome, **{k: r[k] for k in DECISION}))
        node = dict(
            intent=intent,
            outcome=outcome,
            review=review,
            digest=r["digest"],
            registered_at=r["registered_at"],
            received=approved_sha256,
        )
        require(_round(ledger.folder, node) == r, "invalid reconstructed review")
        head["rounds"].append(node)
        ledger.head(head)
        return r["digest"]
