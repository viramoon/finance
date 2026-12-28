"""Publish one reviewed record at a time. No panel, function, model or session transfer."""

from dataclasses import fields
from decimal import Decimal
from pathlib import Path
import time

from ...domain.strategy_lab import validate_config
from ..lab_files import digest, encode, load, locked, store
from ..strategy_library import _private
from .data import Source, day_ns, from_pin, parse_utc, require
from .forms import SHA, feedback, numeric, plain, reference, slug, validated_exhibits
from .ledger import LIMIT, REVIEW, Ledger, _head, _history, _round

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
            require(type(v) is int and 0 <= v <= 100000, "invalid count")
        elif v is not None:
            numeric(v)


def _groups(seq):
    require(len(_list(seq, 5)) == 5, "expected five groups")
    for i, g in enumerate(seq, 1):
        _numbers(g, "bucket count mean_return")
        require(g["bucket"] == i, "invalid group number")


def _trial(t):
    _fields(
        t,
        "label result factors primary_factor curve segments stops horizon_days horizon_groups path_digest replayable funnel".split(),
    )
    plain(t["label"], 192)
    require(
        SHA.fullmatch(t["path_digest"]) and type(t["replayable"]) is bool,
        "invalid trial",
    )
    for k in ("horizon_days", "stops"):
        require(type(t[k]) is int and 0 <= t[k] <= 100000, "invalid trial metrics")
    require(1 <= t["horizon_days"] <= 365, "invalid horizon")
    factors = [reference(**f) for f in _list(t["factors"], 32)]
    require(reference(**t["primary_factor"]) in factors, "missing primary factor")
    _groups(t["horizon_groups"])
    for p in _list(t["curve"], 120):
        _numbers(p, "date total_return drawdown")
    for p in _list(t["segments"], 3):
        _numbers(p, "start end total_return trades")
    run = t["result"]
    _fields(
        run,
        "run_id strategy_id version config metrics factors validation_metrics validation_sharpe training_periods validation_periods".split(),
    )
    reference(run["strategy_id"], run["version"])
    validate_config(run["config"], len(factors))
    require(
        SHA.fullmatch(run["run_id"])
        and all(
            type(run[k]) is int and 0 < run[k] <= 100000
            for k in ("training_periods", "validation_periods")
        ),
        "invalid period count",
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
    for link, item in zip(factors, _list(run["factors"], 32), strict=True):
        expected = {"id", "quintiles", "p95_drawdown"}
        require(
            set(item) in (expected, expected | {"cutpoints"})
            and item["id"] == link["id"],
            "factor mismatch",
        )
        if item["p95_drawdown"] is not None:
            numeric(item["p95_drawdown"])
        for v in _list(item.get("cutpoints", []), 4):
            numeric(v)
        _groups(item["quintiles"])


def _model(meta):
    expected = set(
        "id version digest architecture venue validation_loss loss_limit meets_threshold inputs outputs strategy_id strategy_version trained_through".split()
    )
    require(set(meta) in (expected, expected | {"effects"}), "unexpected model payload")
    reference(meta["id"], meta["version"])
    day_ns(meta["trained_through"])
    plain(meta["architecture"], 128)
    require(
        SHA.fullmatch(meta["digest"])
        and meta["venue"] in ("local_worker", "simulated_colab", "hosted_colab"),
        "invalid model identity",
    )
    a, b = [Decimal(numeric(meta[k])) for k in ("validation_loss", "loss_limit")]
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
                numeric(v["limit"])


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
    _fields(r, [*REGISTRATION, *DECISION, *EVIDENCE, "digest"])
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
    for t in _list(r["trials"], 32):
        _trial(t)
    for m in _list(r["models"], 32):
        _model(m)
    d = r["data"]
    optional_dates = {"first_signal", "first_settlement", "first_target"}
    _fields(
        d,
        set(
            "domain instrument frequency version digest start end validation_start annual_periods as_of fields clock".split()
        )
        | (optional_dates & d.keys()),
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
        day_ns(d["start"]) <= day_ns(d["validation_start"]) <= day_ns(d["end"])
        and type(d["annual_periods"]) is int
        and 1 <= d["annual_periods"] <= 366
        and parse_utc(d["as_of"]) <= parse_utc(r["registered_at"]) <= time.time_ns(),
        "invalid sample",
    )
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
                display={k: r[k] for k in REGISTRATION},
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
