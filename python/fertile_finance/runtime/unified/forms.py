"""Research declarations and the bounded, non-executable Web contract."""

from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from hashlib import sha256
import inspect
import marshal
import re
from typing import Callable

from ...core.object_ref import ObjectContractError, ObjectRef
from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.strategy_lab import _decimal, _text, validate_config
from ..lab_files import digest
from .data import require

ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
VER = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,39}")
SHA = re.compile(r"[a-f0-9]{64}")
REGIME = "regime-sma200-vol-state"
UNITS = {"text", "date", "decimal", "percent", "count", "bps"}


def plain(value, limit=4096, *, empty=False):
    require(
        isinstance(value, str)
        and len(value) <= limit
        and (empty or value.strip())
        and all(c in "\t\n\r" or c.isprintable() or c == "\u3000" for c in value)
        and not re.search(
            r"(?i)https?://|javascript:|file://|<\s*[/!]?[a-z][^>]*>"
            r"|\b(?:bearer\s+|password\s*[:=]|token\s*[:=]|api[_-]?key\s*[:=]|d?u[0-9]{6,}\b)"
            r"|(?:/(?:home|workspace|run|etc|tmp|root|var|Users|mnt|opt)/|[a-z]:\\|\.\./)"
            r"|\b(?:eval|exec|__import__)\s*\(|\.(?:pkl|pickle)\b",
            value,
        ),
        "expected bounded plain research text",
    )
    return value


def slug(v):
    require(
        isinstance(v, str) and ID.fullmatch(v),
        "use an id of up to 64 lower-case letters, digits, '_' or '-'",
    )
    return v


def reference(id, version):
    require(
        isinstance(version, str) and VER.fullmatch(version), "expected a fixed version"
    )
    return dict(id=slug(id), version=version)


def identified(kind, definition):
    """Reference the immutable definition, excluding changing Web status fields."""
    sha = definition["digest"] if kind == "model_artifact" else digest(definition)
    try:
        ref = ObjectRef(
            kind, definition["id"], definition.get("version", "1"), "sha256:" + sha
        )
    except ObjectContractError:
        # Some historical catalogs used versions outside the pinned identity grammar.
        return definition
    return {**definition, "object_ref": ref.to_dict()}


RELATED = ("plan_digests", "transfer_requests")


def related(plan_digests=(), transfer_requests=()):
    result = {}
    for name, seq in zip(RELATED, (plan_digests, transfer_requests), strict=True):
        require(
            type(seq) in (list, tuple)
            and len(seq) <= 128
            and all(isinstance(s, str) and SHA.fullmatch(s) for s in seq)
            and len(seq) == len(set(seq)),
            "expected up to 128 unique SHA-256 links per collection",
        )
        if seq:
            result[name] = list(seq)
    return result


def strategy_only(points):
    return [{k: v for k, v in p.items() if k != "benchmark_return"} for p in points]


def reading_projection(record):
    # The original digest(s) remain in the bytes being committed. This is
    # a reading copy only, never an input to review, replay or delivery.
    return {**record, "projection_digest": digest(record)}


def numeric(v) -> str:
    if isinstance(v, Decimal):
        require(
            v.is_finite() and abs(v.adjusted()) <= 256, "invalid finite decimal result"
        )
        txt = _text(v)
        if txt is None or len(txt) > 320:
            raise ValueError("missing decimal")
        return txt
    if type(v) is int:
        require(len(str(v)) <= 320, "numeric output too large")
        return str(v)
    require(
        isinstance(v, str)
        and len(v) <= 320
        and re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", v),
        "expected decimal string, integer or Decimal, never float",
    )
    return v


def factor_value(v) -> str:
    with localcontext(RESEARCH_CONTEXT):
        d = Decimal(numeric(v))
        require(
            d.copy_abs() < Decimal("1e18"), "factor scale outside strategy precision"
        )
        txt = _text(d.quantize(Decimal("1e-16")))
        if txt is None:
            raise ValueError("non-finite factor")
        _decimal(txt, "factor")
        return txt


def _cell(raw, unit):
    if raw is None or raw == "":
        return ""
    if unit == "text":
        return plain(raw, 512)
    if unit == "date":
        require(date.fromisoformat(raw).isoformat() == raw, "use ISO dates")
        return raw
    value = numeric(raw)
    if unit == "count":
        require(value.isdigit(), "expected unsigned count")
    return value


_private_view = ContextVar("private_view", default=False)


def exhibit(*, title, description, kind, columns, rows):
    require(
        kind in ("line", "bar", "table", "metrics")
        and len(columns) > 0
        and len(rows) > 0
        and (_private_view.get() or (len(columns) <= 10 and len(rows) <= 120)),
        "invalid exhibit bounds",
    )
    cols = [dict(name=plain(c, 128), unit=u) for c, u in columns]
    units = [c["unit"] for c in cols]
    require(
        set(units) <= UNITS and len(set(c["name"] for c in cols)) == len(cols),
        "unknown unit or duplicate column",
    )
    if kind == "metrics":
        require(len(rows) == 1, "metrics require exactly one row")
    if kind in ("bar", "line"):
        require(
            len(cols) >= 2
            and len(set(units[1:])) == 1
            and units[-1] not in ("date", "text"),
            "chart lines must share a numeric unit",
        )
    data = [[_cell(v, u) for v, u in zip(row, units, strict=True)] for row in rows]
    return dict(
        title=plain(title, 256),
        description=plain(description),
        kind=kind,
        columns=cols,
        rows=data,
    )


def appendix(**fields):
    """Construct an unbounded local table outside a report callback."""
    token = _private_view.set(True)
    try:
        return exhibit(**fields)
    finally:
        _private_view.reset(token)


def report_identity(fn):
    # An optional rendering callback can close over plotting/library objects.
    # Never make its serializability a prerequisite for saving the computation.
    try:
        return fingerprint(fn)
    except Exception:
        return digest({"local_only": "untracked_report"})


def validated_exhibits(items):
    require(len(items) <= 24, "at most 24 exhibits per round")
    for e in items:
        require(
            e
            == exhibit(
                **{**e, "columns": [(c["name"], c["unit"]) for c in e["columns"]]}
            ),
            "invalid exhibit",
        )
    return items


def issue(observation, impact, follow_up, *, blocked=False):
    return dict(
        status="blocked" if blocked else "issue",
        observation=plain(observation),
        impact=plain(impact),
        follow_up=plain(follow_up),
    )


def _review_item(item):
    if isinstance(item, str):
        return dict(status="clear", observation=plain(item), impact="", follow_up="")
    require(
        item["status"] in ("issue", "blocked"),
        "use a clear observation or issue(...) for each review",
    )
    return issue(
        item["observation"],
        item["impact"],
        item["follow_up"],
        blocked=item["status"] == "blocked",
    )


def feedback(framework, data, verdict):
    items = dict(framework=_review_item(framework), data=_review_item(data))
    require(
        verdict != "retain" or all(i["status"] != "blocked" for i in items.values()),
        "blocked evidence cannot be retained",
    )
    return items


def config(
    *,
    weights,
    mode="linear",
    gates=None,
    threshold="0",
    neural=None,
    sizing="fixed_percent",
    amount="1000",
    percent="1",
    stop_loss="0",
    initial_cash="10000",
    cost_bps="5",
):
    weights = [numeric(v) for v in weights]
    if gates is None:
        gates = ["0"] * len(weights)
    if neural is None:
        neural = dict(
            weights=[weights.copy()],
            bias=["0"],
            output=["1"],
            output_bias="0",
            activation="tanh",
        )
    cfg = dict(
        weights=weights,
        gates=[numeric(v) for v in gates],
        mode=mode,
        threshold=numeric(threshold),
        neural=neural,
        sizing=sizing,
        amount=numeric(amount),
        percent=numeric(percent),
        stop_loss=numeric(stop_loss),
        initial_cash=numeric(initial_cash),
        cost_bps=numeric(cost_bps),
    )
    validate_config(cfg, len(weights))
    return cfg


def _capture(v):
    if isinstance(v, Decimal):
        return {"decimal": numeric(v)}
    if v is None or type(v) in (int, str, bool):
        return v
    if isinstance(v, (list, tuple)):
        return [_capture(e) for e in v]
    if isinstance(v, dict) and all(isinstance(k, str) for k in v):
        return {k: _capture(e) for k, e in v.items()}
    raise ValueError(
        "declare closure constants as exact scalars or use a versioned pure function"
    )


def fingerprint(fn):
    """Fingerprint an operator's own callable; never load code from research data.

    Bytecode is hashed only. No serialized code or globals go to the worker.
    A digest cannot guarantee purity of I/O, helpers or ambient global state.
    """
    require(inspect.isfunction(fn), "expected a plain function or lambda")
    code = fn.__code__
    stable = code.replace(co_filename="", co_firstlineno=1)
    constants = {
        k: _capture(v)
        for k, v in inspect.getclosurevars(fn).globals.items()
        if not inspect.ismodule(v)
        and not inspect.isroutine(v)
        and not isinstance(v, type)
    }
    return digest(
        dict(
            code=sha256(marshal.dumps(stable)).hexdigest(),
            defaults=_capture(fn.__defaults__),
            keywords=_capture(fn.__kwdefaults__),
            closure=[_capture(v.cell_contents) for v in (fn.__closure__ or [])],
            globals=constants,
        )
    )


@dataclass(frozen=True)
class Feature:
    id: str
    compute: Callable
    version: str = "1"

    def spec(self):
        return {
            **reference(self.id, self.version),
            "algorithm": fingerprint(self.compute),
        }


@dataclass(frozen=True)
class Trial:
    label: str
    features: list[Feature]
    config: dict
    horizon_days: int = 1
    primary_factor: str | None = None
    holding_bars: int = 1

    def spec(self):
        fs = [f.spec() for f in self.features]
        return trial_spec(
            self.label,
            fs,
            self.config,
            self.horizon_days,
            self.primary_factor,
            holding_bars=self.holding_bars,
        )


def trial_spec(
    label,
    features,
    cfg,
    horizon,
    primary=None,
    strategy=None,
    *,
    holding_bars=1,
    sparse=False,
):
    names = [f["id"] for f in features]
    validate_config(cfg, len(names))
    require(
        len(names) == len(set(names))
        and type(horizon) is int
        and 1 <= horizon <= 100000
        and type(holding_bars) is int
        and 1 <= holding_bars <= 100000
        and type(sparse) is bool
        and (strategy is None or holding_bars == 1 and not sparse),
        "invalid factor list or horizon",
    )
    if primary is None:
        primary = next((n for n in names if n != REGIME), None)
    require(
        primary in names and primary != REGIME, "choose a directional primary factor"
    )
    if REGIME in names:
        require(
            cfg["mode"] == "sequential"
            and Decimal(cfg["weights"][names.index(REGIME)]) == 0,
            "a regime only filters",
        )
    params = dict(
        features=features,
        config=cfg,
        horizon_days=horizon,
        primary_factor=primary,
        **({"holding_bars": holding_bars} if holding_bars != 1 else {}),
        **({"sparse": True} if sparse else {}),
    )
    return dict(
        label=plain(label, 192),
        **params,
        strategy=strategy or dict(id="experiment-" + digest(params)[:20], version="1"),
        registered=strategy is not None,
    )
