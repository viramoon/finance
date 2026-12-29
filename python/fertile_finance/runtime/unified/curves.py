"""Bounded evidence linked to a reviewed trial. No access to the private series store."""

from hashlib import sha256

from ..lab_files import check, decode, digest, encode, load, locked, store
from ..strategy_library import _private, _read
from .data import local, require
from .exchange import _curve
from .forms import SHA, reading_projection, slug, strategy_only
from .ledger import LIMIT, REVIEW, _head, _round, round_source

KEYS = ("study", "number", "digest", "trial")


def _name(study, key):
    return f"studies/{slug(study)}/curves/{key}.json"


def seal(ledger, display, view):
    """Save bounded reading copies only after the full round has been committed."""
    with locked(ledger.root):
        for i, t in enumerate(view["trials"]):
            key = t.get("curve_digest")
            if key:
                curve = display["trials"][i]["curve"]
                check(key == digest(curve) and len(curve) <= 1500)
                store(ledger.root, _name(ledger.header["id"], key), curve)


def _context(root, transport, request, *, transfer):
    check(isinstance(request, dict) and set(request) == set(KEYS))
    study = slug(request["study"])
    n = request["number"]
    index = request["trial"]
    check(type(n) is int and n > 0 and type(index) is int and 0 <= index < 32)
    folder = root / "studies" / study
    _private(folder, directory=True)
    nodes = _head(folder)["rounds"]
    check(n <= len(nodes), "unavailable")
    node = nodes[n - 1]
    row = _round(folder, node)
    check(row["number"] == n and request["digest"] == row["digest"], "conflict")
    check(row["verdict"] in REVIEW and index < len(row["trials"]), "unavailable")
    trial = row["trials"][index]
    check(
        "curve_digest" in trial and SHA.fullmatch(trial["curve_digest"]), "unavailable"
    )
    # As with round delivery, recheck the current pinned DEV grants for
    # every dependency. No bars are loaded by the reading endpoint.
    source = round_source(transport, folder, node, row, transfer=transfer)
    return row["data"], trial, source


def _profile(request, data, trial, curve):
    result = trial["result"]
    original = result["training_periods"] + result["validation_periods"] + 1
    key = trial["curve_digest"]
    check(
        isinstance(curve, list)
        and len(curve) == min(original, 1500)
        and digest(curve) == key,
        "conflict",
    )
    projected = {
        **trial,
        "curve": curve,
        "result": {k: v for k, v in result.items() if k != "equity_curve"},
    }
    _curve(projected, data)
    points = {p.get("at", p["date"]): p for p in curve}
    check(
        all(points.get(p.get("at", p["date"])) == p for p in trial["curve"]), "conflict"
    )
    response = dict(
        schema="strategy-curve.v1",
        **request,
        label=trial["label"],
        original_points=original,
        curve_digest=key,
        validation_start=data["validation_start"],
        curve=curve,
    )
    if "validation_start_at" in data:
        response["validation_start_at"] = data["validation_start_at"]
    check(len(encode(response)) <= LIMIT, "unavailable")
    return response


def _detail(root, transport, request, *, transfer):
    data, trial, source = _context(root, transport, request, transfer=transfer)
    path = root / _name(request["study"], trial["curve_digest"])
    _private(path.parent, directory=True)
    profile = _profile(request, data, trial, load(path, LIMIT))
    points = profile["curve"]
    if (
        transfer
        or source.may_display_close()
        or not any("benchmark_return" in p for p in points)
    ):
        return profile
    return reading_projection({**profile, "curve": strategy_only(points)})


def read_curve(root, request):
    """Owner-only, under the lab lock. An older summary has no enhancement."""
    return _detail(root, local(root), request, transfer=False)


def export_curve(workspace, id, number, trial) -> dict:
    root = workspace.root
    with locked(root):
        folder = root / "studies" / slug(id)
        _private(folder, directory=True)
        rows = _head(folder)["rounds"]
        require(type(number) is int and 1 <= number <= len(rows), "unknown round")
        request = dict(
            study=id, number=number, digest=rows[number - 1]["digest"], trial=trial
        )
        profile = _detail(root, workspace.transport, request, transfer=True)
        key = digest(profile)
        name = f"{id}@{number}-trial-{trial}-{key}.json"
        store(root, "study-outbox/" + name, profile)
    return dict(
        name=name,
        sha256=key,
        id=id,
        round=number,
        trial=trial,
        bytes=len(encode(profile)),
    )


def receive_curve(workspace, key):
    require(isinstance(key, str) and SHA.fullmatch(key), "expected an approved SHA-256")
    root = workspace.root
    with locked(root):
        folder = root / "study-inbox"
        _private(folder, directory=True)
        raw = _read(folder / (key + ".json"), LIMIT)
        require(sha256(raw).hexdigest() == key, "unapproved evidence bytes")
        profile = decode(raw)
        request = {k: profile[k] for k in KEYS}
        data, trial, _ = _context(root, workspace.transport, request, transfer=True)
        curve = profile["curve"]
        require(
            encode(_profile(request, data, trial, curve)) == raw,
            "inconsistent curve delivery",
        )
        store(root, _name(request["study"], trial["curve_digest"]), curve)
        return trial["curve_digest"]
