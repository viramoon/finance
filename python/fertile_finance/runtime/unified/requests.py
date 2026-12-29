"""Operator review of binding and extension requests under the workspace lock."""

from ..lab_files import digest, load, optional, store
from ..strategy_lab import Lab
from .bindings import extend, extension
from .data import from_pin, local, require
from .forms import SHA


def _preview(workspace, q, action, options):
    root = workspace.root
    base = digest(
        [
            optional(root / name)
            for name in ("binding.json", "next-source.json", "catalog.json")
        ]
    )
    require(action in ("bind", "extend"), "unknown binding action")
    if action == "bind":
        record = workspace._prepare_binding(q, **options)
        preview = {k: v for k, v in record.items() if k != "generation"}
    else:
        require(not options, "unexpected extension controls")
        record = Lab.for_instrument(root, q.request.instrument).binding
        require(
            "query" in record
            and record["catalog"] == digest(load(root / "catalog.json")),
            "no current domain binding",
        )
        preview = {"last_date": extend(root, record, q, preview=True)}
        if record != optional(root / "binding.json"):
            base = digest(
                [record, extension(root, record), optional(root / "catalog.json")]
            )
    return dict(
        schema="domain-request.v1",
        base=base,
        action=action,
        query=q.pin(),
        options=options,
        preview=preview,
    ), record


def stage(workspace, q, action, options):
    request, _ = _preview(workspace, q, action, options)
    code = digest(request)
    store(workspace.root, f"domain-requests/{code}.json", request)
    return dict(sha256=code, request=request)


def apply(workspace, action, code):
    require(SHA.fullmatch(code), "expected reviewed request SHA-256")
    root = workspace.root
    request = load(root / "domain-requests" / (code + ".json"))
    require(
        digest(request) == code and request["action"] == action,
        "unapproved binding request",
    )
    q = from_pin(local(root), request["query"])
    replay, record = _preview(workspace, q, action, request["options"])
    require(digest(replay) == code, "stale binding request")
    if action == "bind":
        Lab.install(root, record)
        return dict(panel=record["panel"], local_signals=record["local_signals"])
    return dict(last_date=extend(root, record, q))
