"""Use an immutable, reviewed forecast as a causal input, without exposing its outcomes."""

from dataclasses import dataclass
from decimal import Decimal

from ..lab_files import digest
from .data import from_pin, require
from .forms import reference, slug
from . import models


@dataclass(frozen=True)
class Forecast:
    id: str
    version: str
    study: str
    number: int
    round_digest: str
    model_digest: str
    target: str
    horizon: int
    component: str

    @property
    def needs(self) -> list[str]:
        return []

    def spec(self):
        require(
            self.component in ("forecast", "baseline") and self.target in models.ROLES,
            "only a frozen prediction or its causal benchmark may be a factor",
        )
        ref = dict(
            study=slug(self.study),
            number=self.number,
            round_digest=self.round_digest,
            model_digest=self.model_digest,
            target=self.target,
            horizon=self.horizon,
            component=self.component,
        )
        label = "冻结网络预测" if self.component == "forecast" else "已到期样本基准"
        return {
            **reference(self.id, self.version),
            "forecast": ref,
            "algorithm": digest(ref),
            "needs": [],
            "lookback": 1,
            "description": f"{label} · {self.target} · {self.horizon} 期 · {self.study} 第 {self.number} 轮",
        }


def _parent(workspace, study, number):
    s = workspace.study(study)
    rows = s.rounds()
    require(type(number) is int and 1 <= number <= len(rows), "unknown forecast round")
    r = rows[number - 1]
    plan, key = s._ledger.retained(number)
    require(
        key
        and plan["schema"] == "research-forecast.v1"
        and r["verdict"] in ("retain", "revise", "inconclusive")
        and all(v["status"] != "blocked" for v in r["feedback"].values()),
        "use a reviewed, unblocked local forecast, excluding rejected results",
    )
    pin = plan["inputs"]["primary"]
    q = from_pin(workspace.transport, pin)
    summary = {k: v for k, v in r["models"][0].items() if k != "effects"}
    model, record = models._read(workspace.root, summary, q)
    require(
        all(summary[k] == v for k, v in record["metadata"].items()),
        "changed forecast model",
    )
    return s, r, model, pin, summary


def declare(
    workspace, study, number, target, *, name=None, version="1", component="forecast"
):
    _, r, model, _, meta = _parent(workspace, study, number)
    require(target in model["targets"], "unavailable forecast target")
    node = Forecast(
        name or component + "-" + target.replace("_", "-"),
        version,
        study,
        number,
        r["digest"],
        meta["digest"],
        target,
        model["horizon"],
        component,
    )
    node.spec()
    return node


def _sample(pin):
    return {k: v for k, v in pin.items() if k != "fields"}


def resolve(workspace, idea, primary):
    """Skip all fit, purge and selection dates. Do not expose labels, residuals or exits."""
    parents = {}
    data = {}
    summaries = {}
    for node in idea.steps:
        if not isinstance(node, Forecast):
            continue
        node.spec()
        key = (node.study, node.number)
        if key not in parents:
            s, r, model, pin, meta = _parent(workspace, *key)
            require(
                _sample(pin) == _sample(primary.pin()),
                "forecast must use exactly the primary data, dates and clock",
            )
            parents[key] = (r, model, meta, s.series(node.number))
        r, model, meta, paths = parents[key]
        require(
            node.target in model["targets"]
            and node.round_digest == r["digest"]
            and node.horizon == model["horizon"]
            and node.model_digest == meta["digest"],
            "forecast source or model changed",
        )
        summaries[(meta["id"], meta["version"])] = meta
        data[node.id] = (
            models._length(model),
            [(v["signal"], Decimal(v[node.component])) for v in paths[node.target]],
        )
    require(len(summaries) <= 32, "too many distinct models")
    return data, list(summaries.values())


def values(projection, sessions):
    n, rows = projection
    require(
        [s[2]["date"] for s in sessions[n:]] == [d for d, _ in rows],
        "forecast scoring calendar differs from input",
    )
    return [None] * n + [v for _, v in rows]
