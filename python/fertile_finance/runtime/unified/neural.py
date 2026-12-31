"""Registered neural experiments. Training uses only Finance models and approved bars."""

from dataclasses import dataclass, replace
from decimal import Decimal
import sqlite3
import time

from ...core.research_plan import decode
from ...core.study_v4 import StudyRequestV4
from ...domain import hosted_neural as nn
from ...domain.forecast_evaluation import score_forecasts, pair_forecasts
from ..lab_files import digest, load, locked, optional, store
from ..strategy_library import _private
from . import ledger as history, models
from .data import INPUT_ERRORS, PRICE, Query, from_pin, local, require
from .forms import SHA, numeric, reference, related, slug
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


def _missing_request(root, study_id, key):
    # Existing pending requests can already have a receipt at the former
    # version. Only newly registered candidates use a pinned semver.
    name = f"neural-requests/{key}.json"
    legacy = dict(id=study_id, intent=key)
    item = dict(**legacy, version="0.0.0-candidate-" + key[:20])
    try:
        old = load(root / name)
    except FileNotFoundError:
        return name, item
    require(old in (legacy, item), "changed neural request")
    return None


def _store_request(root, study_id, key):
    with locked(root):
        missing = _missing_request(root, study_id, key)
        if missing:
            store(root, *missing)


@dataclass(frozen=True)
class _Prepared:
    ledger: Ledger
    plan: dict
    details: dict
    resume: bool
    estimate: dict

    def preview(self):
        self.ledger.check_registration(self.plan, self.details, resume=self.resume)
        return self.estimate

    def register(self):
        key = self.ledger.register(self.plan, self.details, resume=self.resume)
        _store_request(self.ledger.root, self.ledger.header["id"], key)
        return TrainingRequest(key, self.estimate)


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
    with locked(workspace.root):
        directory = workspace.root / "neural-requests"
        if directory.exists() or directory.is_symlink():
            _private(directory, directory=True)
        if pending and pending["plan"].get("schema") == "research-forecast.v1":
            _missing_request(workspace.root, study.id, pending["intent"])
    if annual_periods is None:
        annual_periods = (
            pending["plan"]["sample"]["annual_periods"]
            if pending
            else facts["annual_periods"]
        )
    program = None
    shard_count = 0
    if venue == "simulated_colab":
        from ..research.colab_dispatcher import split_v4_plan_into_shards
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
        shard_count = len(split_v4_plan_into_shards(task))
        program = decode(task.canonical_bytes())
        if previous is not None:
            # Reproduce the original intent byte for byte, but never resume a
            # changed plan just because its input is still the same.
            original = q.ref.to_dict()
            legacy = dict(program, universe_ref=original, dataset_refs=[original])
            if digest(previous) == digest(legacy):
                program = previous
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
    return _Prepared(
        study._ledger,
        plan,
        _linked(details, plan, pending),
        bool(pending),
        {
            **q.estimate(),
            "venue": venue,
            "execution_scope": "local_cpu",
            "requires_operator_confirmation": venue == "simulated_colab",
            "shard_count": shard_count,
            "source_ref": q.ref.to_dict(),
            "instrument": q.request.instrument,
            "clock": q.request.clock,
            "frequency": q.manifest.frequency,
            "candidates": len(specs),
            "hidden_dims": list(hidden_dims),
            "epochs": epochs,
            "candidate_epochs": epochs * len(specs),
            "training_scale": n * sum(hidden_dims) * epochs,
            "observations": len(sessions),
            "train_bars": train_bars,
            "validation_bars": validation_bars,
            "train_start": sessions[0][2]["date"],
            "train_end": sessions[train_bars - 1][2]["date"],
            "warmup": warmup,
            "purge_bars": purge_bars,
            "horizon": horizon,
            "selection_start": sessions[n - validation_bars][2]["date"],
            "selection_end": sessions[n - 1][2]["date"],
            "prefix": n,
            "scoring_samples": len(sessions) - n - horizon,
            "unpriced_tail": horizon,
            "first_signal": sessions[n][2]["date"],
            "first_target": sessions[n + horizon][2]["date"],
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
    return ledger, plan, q, _reference(info, key)


def _reference(info, key):
    version = "candidate-" + key[:20]
    if "version" in info:
        version = "0.0.0-" + version
        require(info["version"] == version, "changed model version")
    return reference(info["id"], version)


_NEXT = {
    "local_ready": "本机待计算。按原意向调用 test_neural，无需另行派单。",
    "awaiting_receipt": "尚无本机模拟回执。向操作员核对原意向，勿重复登记。",
    "receipt_ready": "本机模拟回执核对通过。按原意向调用 test_neural 完成本地评估。",
    "review": "评估已完成。用 study.result(number) 重读结果并复核，无需再算。",
    "reviewed": "该轮已复核。按轮次重读原结果，复核结论不代表正式采信。",
    "aborted": "该意向已撤回。核对撤回原因，勿重试原意向。",
    "interrupted": "已有失败记录。先核对 study.pending()，按原意向恢复或记录撤回。",
    "expired": "原计划已过期。请核对原记录和许可，勿用旧回执继续。",
    "unverified": "工作区或会话账本尚未稳定。稍后只读重查，不能据此推断执行失败。",
    "invalid_evidence": "原登记、输入许可或回执证据未通过核对。请操作员核查，勿重派。",
}


def _pending(root, key, plan, request, ref, failures):
    q = from_pin(local(root), plan["inputs"]["primary"])
    if plan.get("reuse"):
        _replay_model(root, plan, q)
    if request is None or plan.get("reuse"):
        return "interrupted" if failures else "local_ready"
    if request.expires_at <= int(time.time()):
        return "expired"
    try:
        receipt = load(root / "neural-receipts" / f"{key}.json")
    except FileNotFoundError:
        return "interrupted" if failures else "awaiting_receipt"
    from ..research.neural_sim import verify_receipt

    require(
        set(receipt)
        == {"status", "venue", "intent", "request", "program", "ref", "model"},
        "unexpected receipt fields",
    )
    model, record = _registered_model(root, plan, ref, q)
    _match_receipt(receipt, request, key, plan, ref, model, record)
    verify_receipt(
        root, request, program_sha256=receipt["program"], model_sha256=receipt["model"]
    )
    return "receipt_ready"


def _status(root, info, key, result):
    folder = root / "studies" / slug(info["id"])
    ref = _reference(info, key)
    intent = history._read(folder, key)
    require(
        info["intent"] == key and intent["header"] == digest(history._header(folder)),
        "changed neural intent",
    )
    plan = intent["plan"]
    venue = plan["venue"]
    require(
        plan["schema"] == "research-forecast.v1"
        and venue in ("simulated_colab", "local_worker"),
        "unknown neural plan",
    )
    request = StudyRequestV4.from_dict(plan["program"]) if plan.get("program") else None
    require(
        (request is None) == (venue == "local_worker")
        and (request is None or request.execution_venue == "local_worker"),
        "not a local forecast request",
    )
    number = intent["display"]["number"]
    head = history._head(folder)
    require(
        type(number) is int and 1 <= number <= len(head["rounds"]) + 1,
        "invalid round number",
    )
    node = (
        head["pending"] if number > len(head["rounds"]) else head["rounds"][number - 1]
    )
    parent = head["rounds"][number - 2]["digest"] if number > 1 else None
    require(
        node and node["intent"] == key and intent["display"]["parent"] == parent,
        "detached neural request",
    )
    require(
        isinstance(node["failures"], list)
        and all(
            history._read(folder, failure)["intent"] == key
            for failure in node["failures"]
        ),
        "wrong failure history",
    )
    result.update(
        id=info["id"],
        number=number,
        venue=venue,
        failure_count=len(node["failures"]),
        plan_digest=request.key if request else None,
    )
    if number <= len(head["rounds"]):
        row = history._round(folder, node)
        verdict = row["verdict"]
        require(verdict in history.REVIEW | {"pending", "aborted"}, "invalid review")
        result.update(digest=row["digest"], verdict=verdict)
        return {"aborted": "aborted", "pending": "review"}.get(verdict, "reviewed")
    return _pending(root, key, plan, request, ref, node["failures"])


def status(root, key):
    """Inspect one immutable local intent. Never instantiate a worker or evaluate."""
    from ..research.storage import Local

    require(
        isinstance(key, str) and SHA.fullmatch(key), "expected neural intent digest"
    )
    result = dict(
        scope="local_workspace",
        intent=key,
        id=None,
        number=None,
        venue=None,
        failure_count=None,
        plan_digest=None,
    )
    try:
        with Local(root, create=False).locked():
            info = load(root / "neural-requests" / f"{key}.json")
            try:
                state = _status(root, info, key, result)
            except (BlockingIOError, sqlite3.OperationalError):
                state = "unverified"
            except (*INPUT_ERRORS, RuntimeError, sqlite3.Error):
                state = "invalid_evidence"
    except BlockingIOError:
        state = "unverified"
    except INPUT_ERRORS:
        raise ValueError(
            "unknown neural intent; use plan.key, not a v4 plan digest"
        ) from None
    return {**result, "state": state, "next_step": _NEXT[state]}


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


def _registered_model(root, plan, ref, q):
    model, record = models._read(root, ref, q)
    meta = record["metadata"]
    require(
        meta["loss_limit"] == plan["loss_limit"]
        and meta["venue"] == plan["venue"]
        and {k: model[k] for k in nn.CONFIG} in plan["configurations"],
        "candidate metadata changed",
    )
    return model, record


def _match_receipt(receipt, request, key, plan, ref, model, record):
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


def _replay_model(root, plan, q):
    prior = plan["reuse"]["model"]
    model, record = models._read(root, prior, q)
    require(
        record["metadata"] == prior and prior["venue"] == plan["venue"],
        "replay model changed",
    )
    return model, prior, record.get("evidence", {}), []


def _candidate(root, plan, key, q, ref, prices):
    if plan.get("reuse"):
        return _replay_model(root, plan, q)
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
    model, record = _registered_model(root, plan, ref, q)
    meta = record["metadata"]
    if plan["venue"] == "simulated_colab":
        from ..research.neural_sim import review_candidates

        receipt = load(root / "neural-receipts" / f"{key}.json")
        request = StudyRequestV4.from_dict(plan["program"])
        _match_receipt(receipt, request, key, plan, ref, model, record)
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
