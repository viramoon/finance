"""Local operator import of reviewed, declarative weights. Never evaluate model code."""

from decimal import Decimal, localcontext
from pathlib import Path

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain import hosted_neural as nn
from ...domain.forecast_evaluation import explain
from ...domain.strategy_lab import Adjustment, _decimal
from ..lab_files import decode, digest, encode, load, locked, optional, store
from . import model_evidence
from .data import require, utc
from .forms import SHA, numeric, reference, slug

ROLES = {
    "forecast_return": "score",
    "volatility": "risk_cap",
    "drawdown": "risk_filter",
}
FACTOR_NAMES = {k: "model-" + k.replace("_", "-") for k in ROLES}


def _path(ref):
    r = reference(ref["id"], ref["version"])
    return f"models/{r['id']}/{r['version']}"


def _length(model):
    return model["train_bars"] + model["purge_bars"] + model["validation_bars"]


def _validate_output(name, declared, horizon) -> dict:
    role, limit = declared
    require(role in ("feature", ROLES[name]), "incompatible model output role")
    if role == "feature":
        require(limit is None, "a feature is consumed as an explicit strategy factor")
    else:
        limit = numeric(limit)
        value = _decimal(limit, "model parameter")
        if role == "score":
            require(
                value != 0 and abs(value) <= 10000,
                "expected nonzero return coefficient",
            )
        else:
            require(
                0 < value <= 1,
                "risk limit must be a positive fraction no greater than one",
            )
    return dict(name=name, role=role, unit="fraction", horizon=horizon, limit=limit)


def _import(
    root, q, model, *, id, version, expected_sha256, loss_limit, venue, plan=None
):
    ref = reference(id, version)
    nn.validate(model, expected_sha256=expected_sha256)
    n = _length(model)
    sessions = q.sessions()
    require(
        n + 9 <= len(sessions), "model selection leaves no independent scoring suffix"
    )
    limit = numeric(loss_limit)
    require(
        _decimal(limit, "validation loss limit") >= 0,
        "expected nonnegative maximum loss",
    )
    if plan is not None:
        from ...core.study_v4 import parse_pinned_object_ref

        w = plan["windows"]
        pinned = parse_pinned_object_ref(
            q.ref, allowed_kinds=("dataset_bars",), field_name="dataset_refs"
        )
        # Historic intents captured the original envelope. Both references must
        # be exactly that representation or both its canonical v4 encoding.
        pair = encode([plan["universe_ref"], plan["dataset_refs"]])
        require(
            pair in (encode([r, [r]]) for r in (q.ref.to_dict(), pinned.to_dict()))
            and int(w["train"]["start_ns"]) == sessions[0][0]
            and int(w["validation"]["end_ns"]) == sessions[n - 1][0]
            and plan["search_space"]["param_grid"].get("instrument")
            == [q.request.instrument],
            "model plan is not the selected data prefix",
        )
    prices = [Decimal(row["close"]) for _, _, row in sessions]
    losses = []
    nn.validate(
        model,
        expected_sha256=expected_sha256,
        closes=prices[:n],
        history=losses,
    )
    evidence = dict(loss_curve=losses, **explain(model, prices))
    loss = model["metrics"]["validation_huber_loss"]
    meta = dict(
        **ref,
        digest=expected_sha256,
        architecture=model["architecture"],
        inputs=model["inputs"],
        trained_through=sessions[n - 1][2]["date"],
        venue=venue,
        validation_loss=loss,
        loss_limit=limit,
        meets_threshold=Decimal(loss) <= Decimal(limit),
    )
    record: dict = dict(
        schema="research-model.v1",
        metadata=meta,
        data=q.pin(),
        plan=digest(plan) if plan else None,
        training_start=utc(sessions[0][0]),
        trained_through=utc(sessions[n - 1][0]),
    )
    model_evidence.validate(evidence, model["inputs"], model["targets"], loss)
    q.recheck()
    path = _path(ref)
    with locked(root):
        # Keep a historical record byte-identical when reimported. Its digest
        # may already be referenced by a separately approved binding.
        if optional(root / path / "record.json") != record:
            record["evidence"] = evidence
        store(root, path + "/model.json", model)
        store(root, path + "/record.json", record)
    return ref


def import_local(root, q, model, *, id, version, expected_sha256, loss_limit):
    """Reproduce an operator supplied local candidate against the exact pinned prefix."""
    return _import(
        root,
        q,
        model,
        id=id,
        version=version,
        expected_sha256=expected_sha256,
        loss_limit=loss_limit,
        venue="local_worker",
    )


def import_simulation(root: Path, q, plan_hash, *, id, version):
    from ..research import neural_sim

    require(SHA.fullmatch(plan_hash), "invalid simulation receipt")
    summary = neural_sim.run(root, plan_hash)
    require(
        summary["simulated"] and summary["status"] == "simulation_complete",
        "simulation not verified",
    )
    plan = load(root / "in" / "plans" / (plan_hash + ".json"))
    model = load(root / summary["model_path"])
    return _import(
        root,
        q,
        model,
        id=id,
        version=version,
        expected_sha256=summary["model_sha256"],
        loss_limit=plan["objective"]["min_accept_threshold"],
        venue="simulated_colab",
        plan=plan,
    )


def import_hosted(root, q, runtime, plan, outcome, *, id, version):
    """Only the controller may supply the dispatcher and released shard receipts."""
    from ..research.neural_shard import read_model

    require(
        not runtime.simulation
        and outcome.status == "computation_verified"
        and plan.execution_venue == "hosted_colab",
        "real managed receipts required",
    )
    model = read_model(runtime, plan, outcome)
    details = decode(plan.canonical_bytes())
    return _import(
        root,
        q,
        model,
        id=id,
        version=version,
        expected_sha256=outcome.result_manifest.training["model_sha256"],
        loss_limit=details["objective"]["min_accept_threshold"],
        venue="hosted_colab",
        plan=details,
    )


def revoke(root, ref):
    """Revocation is local and irreversible for this version."""
    with locked(root):
        path = _path(ref)
        record = load(root / path / "record.json")
        store(root, path + "/revoked.json", {"record": digest(record)})


def _read(root, ref, q):
    path = _path(ref)
    record = load(root / path / "record.json")
    require(
        record["schema"] == "research-model.v1"
        and not (root / path / "revoked.json").exists(),
        "unknown or revoked model",
    )
    meta = record["metadata"]
    require(
        meta["id"] == ref["id"]
        and meta["version"] == ref["version"]
        and record["data"] == q.pin(),
        "model does not match the pinned input",
    )
    model = nn.validate(
        load(root / path / "model.json"), expected_sha256=meta["digest"]
    )
    require(
        model["metrics"]["validation_huber_loss"] == meta["validation_loss"]
        and meta["meets_threshold"]
        == (Decimal(meta["validation_loss"]) <= Decimal(meta["loss_limit"])),
        "model validation metadata mismatch",
    )
    evidence = record.get("evidence", {})
    model_evidence.validate(
        evidence, model["inputs"], model["targets"], meta["validation_loss"]
    )
    if "loss_curve" in evidence:
        points = evidence["loss_curve"]
        require(
            len(points) == points[-1]["epoch"] == model["epochs"]
            and points[-1]["train_loss"] == model["metrics"]["training_huber_loss"],
            "changed training history",
        )
    return model, record


def link(root, q, strategy, ref, outputs):
    model, record = _read(root, ref, q)
    require(set(outputs) == set(model["targets"]), "map every trained output")
    spec = [_validate_output(k, outputs[k], model["horizon"]) for k in model["targets"]]
    ids = {FACTOR_NAMES[o["name"]] for o in spec if o["role"] == "feature"}
    expected = set(strategy["factor_ids"]) & set(FACTOR_NAMES.values())
    require(
        ids == expected, "model features and strategy inputs must correspond exactly"
    )
    return dict(
        summary={
            **record["metadata"],
            **record.get("evidence", {}),
            "outputs": spec,
            "strategy_id": slug(strategy["id"]),
            "strategy_version": strategy["version"],
        },
        record=digest(record),
    )


def resolve(root, q, links, *, signals):
    result = []
    for item in links:
        summary = item["summary"]
        model, record = _read(root, summary, q)
        require(
            digest(record) == item["record"]
            and all(summary[k] == v for k, v in record["metadata"].items())
            and {k: v for k, v in summary.items() if k in model_evidence.FIELDS}
            == record.get("evidence", {}),
            "changed model record",
        )
        if signals:
            require(
                summary["meets_threshold"] and summary["venue"] != "simulated_colab",
                "a failed or simulated candidate is research-only",
            )
        result.append((summary, model))
    return result


def predict(loaded, bars, start):
    """Use the same close-aligned output in research, Web replays and the host worker."""
    adjustments = {}
    features = {}
    prices = [Decimal(b["close"]) for b in bars]
    with localcontext(RESEARCH_CONTEXT):
        for meta, model in loaded:
            n = _length(model)
            require(
                n <= start and bars[n - 1]["date"] == meta["trained_through"],
                "do not trade inside the model fitting, purge or selection windows",
            )
            path = []
            extra = {}
            for i in range(start, len(bars)):
                outputs = nn.predict(model, prices[i - model["warmup"] + 1 : i + 1])
                for entry in meta["outputs"]:
                    if entry["role"] == "feature":
                        key = FACTOR_NAMES[entry["name"]]
                        extra.setdefault(key, []).append(outputs[entry["name"]])
                path.append(adjustment(meta["outputs"], outputs))
            for key, values in extra.items():
                require(
                    key not in features or features[key] == values,
                    "ambiguous feature bindings",
                )
                features[key] = values
            adjustments[meta["strategy_id"]] = path
    return features, adjustments


def adjustment(entries, outputs):
    """Use identical model-to-order semantics in all three evaluation paths."""
    with localcontext(RESEARCH_CONTEXT):
        delta, scale, allowed = Decimal(0), Decimal(1), True
        for entry in entries:
            value = Decimal(outputs[entry["name"]])
            role = entry["role"]
            if role == "feature":
                continue
            limit = Decimal(entry["limit"])
            if role == "score":
                delta = value * limit
            elif role == "risk_cap":
                if value > limit:
                    scale = limit / value
            elif role == "risk_filter":
                allowed = value <= limit
            else:
                raise ValueError("unrecognized model output role")
        return Adjustment(delta, scale, allowed)
