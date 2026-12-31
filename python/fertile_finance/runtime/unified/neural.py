"""Registered neural experiments. Training uses only Finance models and approved bars."""

from dataclasses import dataclass, replace
from decimal import Decimal
import time

from ...core.research_plan import decode
from ...core.study_v4 import StudyRequestV4
from ...domain import hosted_neural as nn
from ...domain.forecast_evaluation import score_forecasts, pair_forecasts
from ..lab_files import digest, load, locked, optional, store
from . import models
from .data import PRICE, Query, from_pin, require
from .forms import SHA, numeric, reference, related
from .forecast_reports import exhibits
from . import presentation
from .evidence import cleaning_exhibits
from .effects import impact, prespecify, views, compare_effects
from .ledger import Ledger


@dataclass(frozen=True)
class TrainingRequest:
    key: str
    estimate: dict


def _linked(details, plan, pending):
    if not plan.get("program"):
        return details
    token = StudyRequestV4.from_dict(plan["program"]).key
    links = list(details.get("plan_digests", ()))
    # A pending intent from a prior SDK must remain resumable without rewriting it.
    if pending and token not in pending["display"].get("plan_digests", ()):
        return details
    if token not in links:
        links.append(token)
    return {**details, **related(plan_digests=links)}


def _store_request(root, study_id, key):
    # Existing pending requests can already have a receipt at the former
    # version. Only newly registered candidates use a pinned semver.
    name = f"neural-requests/{key}.json"
    legacy = dict(id=study_id, intent=key)
    item = dict(**legacy, version="0.0.0-candidate-" + key[:20])
    with locked(root):
        old = optional(root / name)
        require(old in (None, legacy, item), "changed neural request")
        if old is None:
            store(root, name, item)


def prepare(
    workspace,
    study,
    source,
    details,
    sample,
    *,
    target,
    train_bars,
    validation_bars,
    horizon=1,
    warmup=16,
    hidden_dims=(8,),
    epochs=20,
    seed=42,
    learning_rate="0.05",
    purge_bars=None,
    baseline="historical_mean",
    baseline_window=20,
    loss_limit="0.0001",
    venue="local_worker",
    annual_periods=None,
    effects=None,
    cost_bps="5",
    percent="1",
    stop_loss="0",
):
    """Build one version-pinned, deterministic trial grid. No external job is submitted."""
    require(
        venue in ("local_worker", "simulated_colab"),
        "use the operator for managed execution",
    )
    targets = [target] if isinstance(target, str) else list(target)
    require(
        baseline in ("mean_absolute_return", "historical_mean", "persistence"),
        "unknown benchmark",
    )
    require(
        baseline != "mean_absolute_return"
        or (targets == ["volatility"] and horizon == 1),
        "mean_absolute_return is a one-day volatility benchmark",
    )
    if baseline == "persistence":
        baseline_window = 1
    if purge_bars is None:
        purge_bars = horizon
    limit = numeric(loss_limit)
    require(Decimal(limit) >= 0, "loss limit must be nonnegative")
    require(
        isinstance(hidden_dims, (tuple, list))
        and 1 <= len(hidden_dims) <= 8
        and len(set(hidden_dims)) == len(hidden_dims),
        "expected 1..8 distinct candidate widths",
    )
    base: dict = dict(
        train_bars=train_bars,
        validation_bars=validation_bars,
        purge_bars=purge_bars,
        horizon=horizon,
        warmup=warmup,
        epochs=epochs,
        seed=seed,
        learning_rate=numeric(learning_rate),
        targets=targets,
    )
    specs = [dict(**base, hidden_dim=d) for d in hidden_dims]
    for config in specs:
        nn.check_config(config)
    n = train_bars + validation_bars + purge_bars
    require(
        type(baseline_window) is int and 1 <= baseline_window <= n - horizon + 1,
        "insufficient history for benchmark",
    )
    if source.fields:
        require(
            set(source.fields) <= set(PRICE) | set(PRICE.values()),
            "neural inputs require daily OHLCV",
        )
        source = replace(source, fields=tuple(PRICE))
    q = Query(workspace.transport, source)
    require(
        q.manifest.frequency == "1d" and q.ref.kind == "dataset_bars",
        "expected approved daily prices",
    )
    facts = {}
    sessions = q.sessions(facts=facts)
    require(
        len(sessions) >= n + max(9, horizon + 2),
        "selection leaves insufficient suffix for evaluation",
    )
    pending = study.pending()
    if annual_periods is None:
        annual_periods = (
            pending["plan"]["sample"]["annual_periods"]
            if pending
            else facts["annual_periods"]
        )
    program = None
    if venue == "simulated_colab":
        from ..research.neural_sim import make_plan

        previous = pending["plan"].get("program") if pending else None
        prefix = sessions[:n]
        require(len(prefix) == n, "not enough bars in selected data")
        task = make_plan(
            q.manifest,
            instrument=q.request.instrument,
            timestamps=[s[0] for s in prefix],
            research_id=study.id,
            request_id="nn-"
            + digest([study.id, len(study.rounds()), specs, q.pin()])[:32],
            expires_at=previous["budget"]["expires_at"]
            if previous
            else int(time.time()) + 86400,
            parallel=min(4, len(specs)),
            hidden_dims=hidden_dims,
            min_accept_threshold=limit,
            **base,
        )
        program = decode(task.canonical_bytes())
    plan = dict(
        schema="research-forecast.v1",
        inputs={"primary": q.pin()},
        sample=sample(q, annual_periods),
        configurations=specs,
        benchmark=baseline,
        baseline_window=baseline_window,
        venue=venue,
        loss_limit=limit,
        program=program,
    )
    effect = prespecify(effects, targets, horizon, cost_bps, percent, stop_loss)
    if effect:
        plan["effects"] = effect
    key = study._ledger.register(
        plan, _linked(details, plan, pending), resume=bool(pending)
    )
    _store_request(workspace.root, study.id, key)
    return TrainingRequest(
        key,
        {
            **q.estimate(),
            "venue": venue,
            "candidates": len(specs),
            "prefix": n,
            "scoring_samples": len(sessions) - n - horizon,
            "unpriced_tail": horizon,
            "first_signal": sessions[n][2]["date"],
            "last_scored_signal": sessions[-1 - horizon][2]["date"],
            "last_outcome": sessions[-1][2]["date"],
            "annual_periods": annual_periods,
            "training_samples": train_bars - warmup - horizon + 1,
            "selection_samples": validation_bars - horizon,
        },
    )


def _request(workspace, key):
    require(
        isinstance(key, str) and SHA.fullmatch(key), "expected neural request digest"
    )
    info = load(workspace.root / "neural-requests" / f"{key}.json")
    ledger = Ledger(workspace.root, info["id"])
    pending = ledger.pending()
    if pending is None:
        raise ValueError("no pending training request")
    require(
        pending
        and pending["intent"] == info["intent"] == key
        and pending["header"] == digest(ledger.header)
        and pending["plan"]["schema"] == "research-forecast.v1",
        "not a pending training request",
    )
    plan = pending["plan"]
    q = from_pin(workspace.transport, plan["inputs"]["primary"])
    version = "candidate-" + key[:20]
    if "version" in info:
        version = "0.0.0-" + version
        require(info["version"] == version, "changed model version")
    ref = reference(info["id"], version)
    return ledger, plan, q, ref


def simulate(workspace, key, *, confirm_local_simulation):
    """Controller only. No implicit approval in the researcher-facing test method."""
    from ..research import neural_sim as sim

    ledger, plan, q, ref = _request(workspace, key)
    require(
        not plan.get("reuse")
        and plan["venue"] == "simulated_colab"
        and confirm_local_simulation is True,
        "only explicitly confirmed local simulations are supported",
    )
    try:
        request = StudyRequestV4.from_dict(plan["program"])
        root = workspace.root
        sim.approve(root, request, confirm_local_simulation=True)
        summary = sim.run(root, request.key)
        require(
            summary["simulated"]
            and summary["status"] == "simulation_complete"
            and summary["plan"] == request.key,
            "no completed simulation evidence",
        )
        model = load(root / summary["model_path"])
        models._import(
            root,
            q,
            model,
            **ref,
            expected_sha256=summary["model_sha256"],
            loss_limit=plan["loss_limit"],
            venue="simulated_colab",
            plan=plan["program"],
        )
        receipt = dict(
            intent=key,
            ref=ref,
            request=request.key,
            program=summary["program"],
            model=summary["model_sha256"],
            venue=plan["venue"],
            status=summary["status"],
        )
        q.recheck()
        with locked(root):
            store(root, f"neural-receipts/{key}.json", receipt)
        return dict(
            **receipt,
            sessions_started=summary["sessions_started"],
            meets_threshold=summary["meets_threshold"],
        )
    except Exception as exc:
        ledger.failed(key, exc)
        raise


def _candidate(root, plan, key, q, ref, prices):
    if plan.get("reuse"):
        prior = plan["reuse"]["model"]
        model, record = models._read(root, prior, q)
        require(
            record["metadata"] == prior and prior["venue"] == plan["venue"],
            "replay model changed",
        )
        return model, prior, record.get("evidence", {}), []
    candidates = []
    if plan["venue"] == "local_worker":
        for spec in plan["configurations"]:
            model = nn.train(prices, **spec)
            candidates.append(model)
        chosen = min(
            candidates, key=lambda m: Decimal(m["metrics"]["validation_huber_loss"])
        )
        models.import_local(
            root,
            q,
            chosen,
            **ref,
            expected_sha256=nn.model_digest(chosen),
            loss_limit=plan["loss_limit"],
        )
    model, record = models._read(root, ref, q)
    meta = record["metadata"]
    require(
        meta["loss_limit"] == plan["loss_limit"]
        and meta["venue"] == plan["venue"]
        and {k: model[k] for k in nn.CONFIG} in plan["configurations"],
        "candidate metadata changed",
    )
    if plan["venue"] == "simulated_colab":
        from ..research.neural_sim import review_candidates

        receipt = load(root / "neural-receipts" / f"{key}.json")
        request = StudyRequestV4.from_dict(plan["program"])
        require(
            receipt["status"] == "simulation_complete"
            and receipt["venue"] == plan["venue"]
            and receipt["request"] == request.key
            and receipt["intent"] == key
            and receipt["ref"] == ref
            and receipt["model"] == nn.model_digest(model)
            and record["plan"] == digest(plan["program"]),
            "receipt does not match registered training plan",
        )
        nn.validate(model, closes=prices, expected_sha256=receipt["model"])
        if len(plan["configurations"]) > 1:
            candidates = review_candidates(
                root,
                request,
                q.manifest,
                program_sha256=receipt["program"],
                model_sha256=receipt["model"],
            )
    comparison = [
        dict(
            hidden_dim=m["hidden_dim"],
            training_loss=m["metrics"]["training_huber_loss"],
            validation_loss=m["metrics"]["validation_huber_loss"],
            selected=nn.model_digest(m) == meta["digest"],
        )
        for m in candidates
    ]
    return model, meta, record.get("evidence", {}), comparison


def _paired(ledger, plan, paths):
    number = len(ledger.rounds())
    if not number:
        return None
    prev, key = ledger.retained(number)
    shared = ("schema", "inputs", "benchmark", "baseline_window")
    if not key or any(prev.get(k) != plan[k] for k in shared):
        return dict(
            available=False, reason="前一轮没有相同主源、时钟和基准的完整预测。"
        )
    spec = plan["configurations"][0]
    old = prev["configurations"][0]
    if any(
        spec[k] != old[k]
        for k in ("targets", "horizon", "train_bars", "validation_bars", "purge_bars")
    ):
        return dict(available=False, reason="两轮预测目标、期限或训练分界有变化。")
    return dict(
        available=True,
        prior=number,
        targets=pair_forecasts(
            paths,
            {k: v for k, v in ledger.series(key).items() if k != "effects"},
            spec["horizon"],
        ),
    )


def run(workspace, key):
    ledger, plan, q, ref = _request(workspace, key)
    if not plan.get("reuse") and plan["venue"] == "simulated_colab":
        require(
            optional(workspace.root / "neural-receipts" / f"{key}.json"),
            "awaiting operator simulation receipt",
        )
    try:
        audit = []
        sessions = q.sessions(audit=audit)
        dates = [bar["date"] for _, _, bar in sessions]
        prices = [Decimal(bar["close"]) for _, _, bar in sessions]
        spec = plan["configurations"][0]
        n = models._length(spec)
        require(
            len(prices) >= n + max(9, spec["horizon"] + 2),
            "selection leaves insufficient suffix for evaluation",
        )
        model, meta, diagnostics, comparison = _candidate(
            workspace.root, plan, key, q, ref, prices[:n]
        )
        scores, paths = score_forecasts(
            model, prices, dates, baseline_window=plan["baseline_window"]
        )
        summary = dict(
            model=meta,
            diagnostics=diagnostics,
            candidate_scores=comparison,
            fit=model["metrics"],
            targets=scores,
            paired=_paired(ledger, plan, paths),
            benchmark=plan["benchmark"],
            baseline_window=plan["baseline_window"],
            chosen={k: model[k] for k in nn.CONFIG},
            train_start=dates[0],
            train_end=dates[spec["train_bars"] - 1],
            selection_start=dates[n - spec["validation_bars"]],
            selection_end=dates[n - 1],
            scoring_start=dates[n],
            scoring_end=dates[-1],
            observations=len(dates),
            recorded_late=sum(stamp < recorded for stamp, _, _, recorded in audit),
            candidates=[v["hidden_dim"] for v in plan["configurations"]],
        )
        data = {
            **plan["sample"],
            "start": dates[0],
            "end": dates[-1],
            "validation_start": dates[n + 1] if plan.get("effects") else dates[n],
            "first_signal": dates[n],
            "first_target": dates[n + model["horizon"]],
            **({"first_settlement": dates[n + 1]} if plan.get("effects") else {}),
        }
        summary["reused_round"] = plan.get("reuse", {}).get("number")
        display: dict = dict(
            data=data,
            scope=digest(plan),
            trials=[],
            models=[
                dict(
                    **meta,
                    **diagnostics,
                    strategy_id=None,
                    strategy_version=None,
                    outputs=[
                        dict(
                            name=k,
                            role="forecast",
                            unit="fraction",
                            horizon=model["horizon"],
                            limit=None,
                        )
                        for k in model["targets"]
                    ],
                )
            ],
            venue=plan["venue"],
        )
        if plan.get("effects"):
            summary["effects"], paths["effects"] = impact(
                plan["effects"], plan["sample"]["annual_periods"], sessions, n, paths
            )
            display["models"][0]["effects"] = plan["effects"]["roles"]
            compare_effects(ledger, summary, paths)

        q.recheck()
        saved = presentation.finish(
            ledger,
            key,
            display,
            summary,
            paths,
            builtins=(
                lambda: exhibits(summary, paths),
                lambda: cleaning_exhibits({"primary": q}),
                lambda: views(summary, paths) if plan.get("effects") else [],
            ),
        )
        return saved, summary, paths, workspace.study(ledger.header["id"]), key
    except Exception as exc:
        ledger.failed(key, exc)
        raise


def replay(
    workspace,
    study,
    number,
    details,
    *,
    effects=None,
    cost_bps=None,
    percent=None,
    stop_loss=None,
):
    """Recompute inference and outcomes with the reviewed immutable model, no fitting."""
    history = study.rounds()
    require(
        type(number) is int and 1 <= number <= len(history), "unknown forecast round"
    )
    row = history[number - 1]
    plan, key = study._ledger.retained(number)
    require(
        key
        and plan["schema"] == "research-forecast.v1"
        and row["verdict"] not in ("pending", "aborted"),
        "replay requires a completed and reviewed forecast",
    )
    q = from_pin(workspace.transport, plan["inputs"]["primary"])
    previous = study.metrics(number)["model"]
    _, record = models._read(workspace.root, previous, q)
    require(previous == record["metadata"], "replay model changed")
    old = plan.get("effects", {})
    if effects is None:
        effects = {v["name"]: (v["role"], v["limit"]) for v in old.get("roles", ())}
    require(effects, "provide the forecast roles to compare")
    settings = old.get("settings", {})
    c = plan["configurations"][0]
    opt = dict(cost_bps=cost_bps, percent=percent, stop_loss=stop_loss)
    controls = {
        k: v
        if v is not None
        else settings.get(k, {"cost_bps": "5", "percent": "1", "stop_loss": "0"}[k])
        for k, v in opt.items()
    }
    plan["effects"] = prespecify(effects, c["targets"], c["horizon"], **controls)
    plan["reuse"] = dict(number=number, round_digest=row["digest"], model=previous)
    pending = study.pending()
    key = study._ledger.register(
        plan, _linked(details, plan, pending), resume=bool(pending)
    )
    _store_request(workspace.root, study.id, key)
    return run(workspace, key)
