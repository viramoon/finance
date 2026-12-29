"""Private Strategy Lab bridge. No Drive, broker, network or account access."""

from __future__ import annotations

from decimal import Decimal
from hashlib import sha256
import os
from pathlib import Path
import re
import sys
import time
from secrets import token_hex

from ..domain.research_diagnostics import equity_view
from ..domain.strategy_lab import (
    evaluate,
    next_signal,
    select,
    validate_config,
    validate_rows,
)
from .unified import bindings
from .unified.data import INPUT_ERRORS
from .unified.forms import identified, strategy_only
from .unified.ledger import read_studies
from .strategy_library import _read, LibraryError
from .lab_files import (
    Refused,
    check,
    encode,
    digest,
    decode,
    locked,
    load,
    optional,
    store,
)

ENGINE = "strategy-lab.v1.0"
MAX_PANEL = 64 * 1024**2
HASH = re.compile("[0-9a-f]{64}")
REGIME = "regime-sma200-vol-state"


def check_config(strategy, config):
    ids = strategy["factor_ids"]
    validate_config(config, len(ids))
    if REGIME in ids:
        # A volatility regime may filter a signal but must never contribute direction.
        check(
            config["mode"] == "sequential"
            and Decimal(config["weights"][ids.index(REGIME)]) == 0
        )


def projection(root):
    book = load(root / "catalog.json")
    check(book["schema"] == "strategy-lab.v1", "unavailable")
    nodes = set()
    for kind, group in (
        ("document", "documents"),
        ("factor", "factors"),
        ("strategy", "strategies"),
    ):
        ids = set()
        for obj in book[group]:
            check(
                obj["id"] not in ids
                and re.fullmatch("[a-z0-9][a-z0-9_-]{0,63}", obj["id"])
                and re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,39}", obj["version"]),
                "unavailable",
            )
            ids.add(obj["id"])
            nodes.add(f"{kind}:{obj['id']}@{obj['version']}")
    for edge in book["links"]:
        check(edge["from"] in nodes and edge["to"] in nodes, "unavailable")
    for s in book["strategies"]:
        ref = f"strategy:{s['id']}@{s['version']}"
        required = [
            e["to"].split(":")[1].split("@")[0]
            for e in book["links"]
            if e["relation"] == "uses"
            and e["from"] == ref
            and e["to"].startswith("factor:")
        ]
        check(
            sorted(required) == sorted(s["factor_ids"])
            and len(set(required)) == len(required),
            "unavailable",
        )
        check_config(s, s["config"])
    return book


def _registration_key(binding):
    """Compare aliases for supersession only. Pins and route keys remain exact."""
    from .pretrade_quotes import Equity

    name = binding.get("instrument")
    if not name:
        return None
    symbol = Equity.instrument(name)
    if not Equity.supports(symbol):
        return name
    ticker, venue = symbol.split(".")
    return ticker, {"NYSE": "XNYS", "NASDAQ": "XNAS", "ARCA": "ARCX"}.get(venue, venue)


class Lab:
    @staticmethod
    def install(root, binding):
        """Change the preview. Retain explicit selections on other instruments."""
        old = optional(root / "binding.json") or {}
        instrument = _registration_key(binding)
        # Registration is an operator action. A new generation on the same
        # instrument retires every earlier approval for it, including archives.
        for path in (root / "selections/sources").glob("*.json"):
            saved = load(path)
            if saved and (
                _registration_key(saved) == instrument
                or saved["catalog"] != binding["catalog"]
            ):
                store(root, f"selections/sources/{path.name}", None, replace=True)
        if (
            old.get("instrument")
            and _registration_key(old) != instrument
            and old.get("local_signals") is True
            and old["catalog"] == binding["catalog"]
        ):
            scope = digest([ENGINE, old])
            if any(
                optional(
                    root / f"selections/{digest([scope, ident, version])}-active.json"
                )
                for ident, version in old["allowed"]
            ):
                if "query" in old:
                    ext = bindings.extension(root, old)
                    if ext is not None:
                        store(
                            root,
                            f"selections/extensions/{digest(old)}.json",
                            ext,
                            replace=True,
                        )
                store(root, f"selections/sources/{scope}.json", old, replace=True)
        store(root, "binding.json", binding, replace=True)

    @classmethod
    def for_run(cls, root, key):
        check(isinstance(key, str) and HASH.fullmatch(key))
        run = optional(root / "strategies/backtests" / f"{key}.json")
        if run is None:
            raise Refused("not_found")
        scope = run["scope"]
        check(digest(run) == key and HASH.fullmatch(scope), "conflict")
        current = optional(root / "binding.json") or {}
        if digest([ENGINE, current]) == scope:
            return cls(root, binding=current)
        saved = optional(root / f"selections/sources/{scope}.json")
        check(
            saved
            and digest([ENGINE, saved]) == scope
            and _registration_key(saved) != _registration_key(current),
            "conflict",
        )
        return cls(root, binding=saved)

    @classmethod
    def sources(cls, root):
        current = optional(root / "binding.json") or {}
        if current:
            yield current
        for path in sorted((root / "selections/sources").glob("*.json")):
            saved = optional(path)
            if (
                saved
                and _registration_key(saved) != _registration_key(current)
                and digest([ENGINE, saved]) == path.stem
            ):
                yield saved

    @classmethod
    def for_instrument(cls, root, instrument):
        for record in cls.sources(root):
            if record.get("instrument") == instrument:
                return cls(root, binding=record)
        raise ValueError("no current domain binding")

    def __init__(self, root, *, binding=None):
        self.root = root
        self.book = projection(root)
        self.binding = (
            binding if binding is not None else optional(root / "binding.json") or {}
        )
        self.panel = {}
        self.enabled = False
        self.scope = None
        self.adjustments = {}
        self.models = []
        self.venue = "local_worker"
        if self.binding and self.binding["catalog"] == digest(self.book):
            key = self.binding["panel"]
            check(HASH.fullmatch(key), "unavailable")
            if "query" in self.binding:
                self.panel, self.adjustments, self.models, self.venue = bindings.render(
                    root, self.binding
                )
            else:
                self.panel = load(root / "panels" / f"{key}.json", MAX_PANEL)
            check(
                digest(self.panel) == key
                and self.panel["partition"] == "development"
                and self.panel["schema"] == "strategy-panel.v1",
                "unavailable",
            )
            self.enabled = self.binding["local_signals"] is True
            self.scope = digest([ENGINE, self.binding])

    def _ready(self, strategy):
        return (
            bool(self.panel)
            and [strategy["id"], strategy["version"]] in self.binding["allowed"]
        )

    def _path(self, strategy, key):
        return f"selections/{digest([self.scope, strategy['id'], strategy['version']])}-{key}.json"

    def _run(self, strategy, run_id):
        check(isinstance(run_id, str) and HASH.fullmatch(run_id))
        record = optional(self.root / "strategies/backtests" / f"{run_id}.json")
        if record is None:
            raise Refused("not_found")
        check(
            digest(record) == run_id
            and record["scope"] == self.scope
            and record["strategy_id"] == strategy["id"]
            and record["version"] == strategy["version"],
            "conflict",
        )
        return record

    def selected_runs(self, strategy):
        """One current preview, with independently selected exact runs in this scope."""
        if not self._ready(strategy) or not self.enabled:
            return None, []
        value = optional(self.root / self._path(strategy, "active"))
        if value is None:
            return None, []
        if isinstance(value, str):
            # A pre-account single selection retains its exact identity.
            check(HASH.fullmatch(value), "conflict")
            return value, [value]
        check(isinstance(value, dict) and set(value) == {"active", "runs"}, "conflict")
        runs = value["runs"]
        check(
            isinstance(runs, list)
            and all(isinstance(k, str) and HASH.fullmatch(k) for k in runs)
            and len(set(runs)) == len(runs) <= 512
            and (value["active"] is None or value["active"] in runs),
            "conflict",
        )
        return value["active"], runs

    def _selection(self, strategy, key):
        if not self._ready(strategy) or (key == "active" and not self.enabled):
            return None
        run_id = (
            self.selected_runs(strategy)[0]
            if key == "active"
            else optional(self.root / self._path(strategy, key))
        )
        if run_id is None:
            return None
        run = self._run(strategy, run_id)
        result = {"run_id": run_id, "config": run["config"]}
        if key == "best":
            result["validation_sharpe"] = run["validation_sharpe"]
        return result

    def catalog(self):
        data = None
        if self.panel:
            rows = self.panel["rows"]
            data = {k: self.panel[k] for k in ("id", "version", "annual_periods")}
            data.update(rows=len(rows), start=rows[0]["date"], end=rows[-1]["date"])
        strategies = [
            dict(
                identified("strategy_template", s),
                ready=self._ready(s),
                best=self._selection(s, "best"),
                active=self._selection(s, "active"),
            )
            for s in self.book["strategies"]
        ]
        return dict(
            self.book,
            strategies=strategies,
            dataset=data,
            scope=self.scope,
            can_activate=self.enabled,
            factors=[
                dict(identified("factor_definition", f), gate_only=f["id"] == REGIME)
                for f in self.book["factors"]
            ],
        )

    def _evaluate(self, strategy, config, *, trace=None):
        check_config(strategy, config)
        outcome = evaluate(
            select(self.panel["rows"], strategy),
            config,
            annual_periods=self.panel["annual_periods"],
            adjustments=self.adjustments.get(strategy["id"]),
            trace=trace,
        )
        return dict(
            engine=ENGINE,
            scope=self.scope,
            panel=self.binding["panel"],
            catalog=self.binding["catalog"],
            strategy_id=strategy["id"],
            version=strategy["version"],
            config=config,
            **outcome,
        )

    def backtest(self, strategy, config):
        trace = []
        run = self._evaluate(strategy, config, trace=trace)
        run_id = digest(run)
        store(self.root, f"strategies/backtests/{run_id}.json", run)
        store(
            self.root,
            f"factors/evaluations/{run_id}.json",
            {"run_id": run_id, "panel": run["panel"], "factors": run["factors"]},
        )
        score = run["validation_sharpe"]
        best = self._selection(strategy, "best")
        # A lower cost assumption or a larger starting budget cannot win a comparison.
        comparable = all(
            Decimal(config[k]) == Decimal(strategy["config"][k])
            for k in ("cost_bps", "initial_cash")
        )
        if (
            comparable
            and score is not None
            and (best is None or Decimal(score) > Decimal(best["validation_sharpe"]))
        ):
            store(self.root, self._path(strategy, "best"), run_id, replace=True)
        view = equity_view(self.panel["rows"], trace, run["training_periods"])
        if not bindings.display_allowed(self.root, self.binding, self.panel):
            view["equity_curve"] = strategy_only(view["equity_curve"])
        return {
            "run_id": run_id,
            **view,
            **{
                k: run[k]
                for k in (
                    "strategy_id",
                    "version",
                    "config",
                    "metrics",
                    "factors",
                    "validation_sharpe",
                    "validation_metrics",
                    "training_periods",
                    "validation_periods",
                )
            },
        }

    def switch(self, strategy, request, on):
        check(request["confirm"] is True and self.enabled, "forbidden")
        run_id = request["run_id"]
        run = self._run(strategy, run_id)
        active, runs = self.selected_runs(strategy)
        if on:
            check(
                run["validation_sharpe"] is not None
                and run["validation_metrics"]["trades"] > 0,
                "conflict",
            )
            check(self._evaluate(strategy, run["config"]) == run, "conflict")
            active = run_id
            if run_id not in runs:
                check(len(runs) < 512, "conflict")
                store(
                    self.root,
                    f"selections/activated/{run_id}.json",
                    time.time_ns(),
                    replace=True,
                )
                runs.append(run_id)
        else:
            check(active is None or run_id in runs, "conflict")
            if run_id in runs:
                runs.remove(run_id)
            if active == run_id:
                active = None
        store(
            self.root,
            self._path(strategy, "active"),
            dict(active=active, runs=runs) if runs else None,
            replace=True,
        )
        return {
            "strategy_id": strategy["id"],
            "version": strategy["version"],
            "run_id": run_id,
            "status": "active" if on else "inactive",
        }

    def extension(self):
        if "query" in self.binding:
            return bindings.extension(self.root, self.binding)
        return optional(self.root / "next.json")

    def current_rows(self):
        rows = self.panel["rows"]
        self.current_adjustments = self.adjustments
        if "query" in self.binding:
            value = self.extension()
            if value is None:
                return rows
            panel, self.current_adjustments, _, _ = bindings.render(
                self.root, self.binding, extension=value
            )
            check(panel["rows"][: len(rows)] == rows, "conflict")
            return panel["rows"]
        extension = optional(self.root / "next.json")
        if extension is not None:
            check(
                set(extension) == {"panel", "rows", "partition", "factor_versions"}
                and extension["factor_versions"] == self.panel["factor_versions"],
                "conflict",
            )
            check(
                extension["panel"] == self.binding["panel"]
                and extension["rows"]
                and extension["partition"] == "development",
                "conflict",
            )
            rows = rows + extension["rows"]
            expected = sorted(self.panel["factor_versions"])
            check(
                all(sorted(bar["factors"]) == expected for bar in extension["rows"]),
                "conflict",
            )
            validate_rows(select(rows, {"factor_ids": expected}))
        return rows

    def signal(self, strategy, request):
        """Local consumer only. Never accept a config or unapproved prices over HTTP."""
        active = self._selection(strategy, "active")
        if active is None:
            raise Refused("forbidden")
        run = self._run(strategy, active["run_id"])
        rows = self.current_rows()
        check(rows[-1]["date"] == request["as_of"], "conflict")
        check(isinstance(request["equity"], str))
        result = next_signal(
            select(rows, strategy),
            run["config"],
            training_periods=run["training_periods"],
            equity=request["equity"],
            adjustments=self.current_adjustments.get(strategy["id"]),
        )
        return {
            "strategy_id": strategy["id"],
            "version": strategy["version"],
            "run_id": active["run_id"],
            "decision": result,
            "execution": "signals_only",
        }

    def handle(self, action, request):
        check(isinstance(request, dict))
        if action == "signals":
            # Only the host scheduler may call this action. Take the selection and
            # compute its close under the same lock as activate/deactivate.
            check(
                set(request) == {"as_of", "budgets"}
                and isinstance(request["budgets"], dict)
            )
            check(self.enabled, "forbidden")
            active = [
                s for s in self.book["strategies"] if self._selection(s, "active")
            ]
            keys = [f"{s['id']}@{s['version']}" for s in active]
            check(set(request["budgets"]) == set(keys), "conflict")
            decisions = [
                self.signal(
                    s, {"as_of": request["as_of"], "equity": request["budgets"][key]}
                )
                for s, key in zip(active, keys, strict=True)
            ]
            receipt = {
                "scope": self.scope,
                "as_of": request["as_of"],
                "signals": decisions,
            }
            if decisions:
                store(self.root, f"signals/{digest(receipt)}.json", receipt)
            return receipt
        if action == "catalog":
            check(not request)
            return self.catalog()
        if action == "backtest" and "scope" in request:
            request = dict(request)
            check(
                self.scope is not None and request.pop("scope") == self.scope,
                "conflict",
            )
        fields = {
            "backtest": {"config"},
            "activate": {"run_id", "confirm"},
            "deactivate": {"run_id", "confirm"},
            "signal": {"as_of", "equity"},
        }
        check(
            action in fields
            and set(request) == fields[action] | {"strategy_id", "version"}
        )
        strategy = next(
            (
                s
                for s in self.book["strategies"]
                if s["id"] == request["strategy_id"]
                and s["version"] == request["version"]
            ),
            None,
        )
        check(strategy is not None, "not_found")
        check(self._ready(strategy), "conflict")
        if action == "backtest":
            return self.backtest(strategy, request["config"])
        if action == "signal":
            return self.signal(strategy, request)
        return self.switch(strategy, request, action == "activate")


EXECUTION_STATE = "execution.json"
EXECUTION_IDENT = ("strategy_id", "version", "run_id", "channel")
ACTIVE_STATES = ("armed", "waiting", "executed")


def reviewed_signal(lab, spec):
    """Replay the approved run and freeze its next-day decision independently of local previews."""
    strategy = next(
        (
            s
            for s in lab.book["strategies"]
            if s["id"] == spec["strategy_id"] and s["version"] == spec["version"]
        ),
        None,
    )
    if strategy is None or not lab._ready(strategy):
        raise Refused("conflict")
    if "query" in lab.binding:
        check(lab.enabled, "forbidden")
    run = lab._run(strategy, spec["run_id"])
    check(
        run["validation_sharpe"] is not None
        and run["validation_metrics"]["trades"] > 0
        and lab._evaluate(strategy, run["config"]) == run,
        "conflict",
    )
    rows = lab.current_rows()
    decision = next_signal(
        select(rows, strategy),
        run["config"],
        training_periods=run["training_periods"],
        equity=spec["equity"],
        adjustments=lab.current_adjustments.get(strategy["id"]),
    )
    return dict(
        scope=lab.scope,
        extension=digest(lab.extension()),
        decision=decision,
        reference=rows[-1]["close"],
        cost_bps=run["config"]["cost_bps"],
    )


def execution_current(root, plan):
    """Cheap revocation checks, also repeated by the worker before reserving a target."""
    spec, signal = plan["spec"], plan["signal"]
    binding = load(root / "binding.json")
    check(
        binding.get("instrument") == spec["instrument"]
        and spec["channel"] in ("simulate", "paper")
    )
    if "query" in binding:
        check(binding["local_signals"] is True, "forbidden")
        bindings.verify(root, binding)
        extension = bindings.extension(root, binding)
        if extension is not None:
            bindings.render(root, binding, extension=extension)
    else:
        extension = optional(root / "next.json")
    if spec["channel"] == "paper":
        policy = load(root / "execution-policy.json", 65536)
        risk = {
            k: spec[k]
            for k in (
                "max_shares",
                "max_order_usd",
                "max_deviation_bps",
                "max_signal_age_seconds",
                "max_session_buys",
                "max_session_buy_usd",
            )
        }
        check(
            encode(policy)
            == encode(
                dict(
                    risk,
                    plan_sha256=digest(plan),
                    contracts={spec["instrument"]: spec["contract_id"]},
                )
            )
            and sha256(_read(root / "execution-grant.json", 65536)).hexdigest()
            == spec["quote_sha256"],
            "forbidden",
        )
    check(
        digest([ENGINE, binding]) == signal["scope"]
        and binding["catalog"] == digest(load(root / "catalog.json"))
        and digest(extension) == signal["extension"]
        and digest(load(root / "strategies/backtests" / (spec["run_id"] + ".json")))
        == spec["run_id"],
        "conflict",
    )


def execution_enabled(state):
    return state["status"] in ACTIVE_STATES and not state["finished"]


def execution_view(root, state) -> dict:
    if not state:
        return dict.fromkeys(
            (*EXECUTION_IDENT, "binding_revision", "last_receipt")
        ) | dict(ready=False, enabled=False, status="unbound")
    plan = state["plan"]
    spec = plan["spec"]
    now = time.time_ns()
    valid = (
        state["plan_sha256"] == digest(plan)
        and state["bound_ns"] <= now
        and now < min(int(spec["expires_ns"]), plan["closes"])
        and (state["held"] > 0 or now < plan["entry_deadline"])
    )
    if valid:
        try:
            execution_current(root, plan)
        except (Refused, OSError, ValueError, KeyError, TypeError):
            valid = False
    status = state["status"]
    if not valid and execution_enabled(state):
        status = "reconcile_required" if state["held"] else "blocked"
    ready = (
        valid
        and status not in ("blocked", "reconcile_required")
        and not state["finished"]
    )
    return dict(
        {k: spec[k] for k in EXECUTION_IDENT},
        binding_revision=state["binding_revision"],
        ready=ready,
        enabled=ready and execution_enabled(state),
        status=status,
        last_receipt=state["last_receipt"],
    )


def execution_control(root, action, request):
    """Only accept an exact confirmation of a local binding. This process has no broker."""
    check(isinstance(request, dict))
    state = optional(root / EXECUTION_STATE)
    if action == "execution":
        check(not request)
        return execution_view(root, state)
    check(set(request) == {*EXECUTION_IDENT, "binding_revision", "confirm"})
    check(request["confirm"] is True, "forbidden")
    if not state:
        raise Refused("conflict")
    plan = state["plan"]
    spec = plan["spec"]
    check(
        all(request[k] == spec[k] for k in EXECUTION_IDENT)
        and request["binding_revision"] == state["binding_revision"],
        "conflict",
    )
    if action == "execution-start":
        check(
            spec["channel"] == "simulate"
            or (
                spec["channel"] == "paper"
                and os.environ.get("FERTILE_ENABLE_ACCOUNTS") == "1"
            ),
            "forbidden",
        )
        check(
            state["status"] in ("inactive", "stopped")
            and execution_view(root, state)["ready"]
            and state["last_receipt"] is None,
            "conflict",
        )
        check(reviewed_signal(Lab(root), spec) == plan["signal"], "conflict")
        state.update(status="armed", armed_ns=time.time_ns())
        check(execution_view(root, state)["enabled"], "conflict")
    else:
        # Never translate a stop request into a new liquidation order.
        if state["held"] or state["status"] == "reconcile_required":
            state.update(status="reconcile_required", finished=True)
        else:
            state.update(status="stopped")
    state["binding_revision"] = token_hex(32)
    view = execution_view(root, state)
    check(action != "execution-start" or view["enabled"], "conflict")
    store(root, EXECUTION_STATE, state, replace=True)
    return view


def studies_view(root, *, cursor=None, paged=True):
    """Read under the lab lock. A lost binding must not take down past reviews."""
    scope = None
    models = []
    if (root / "catalog.json").exists():
        try:
            lab = Lab(root)
            scope = lab.scope
            models = lab.models
        except INPUT_ERRORS:
            pass
    return read_studies(root, scope, models, cursor=cursor, paged=paged)


def dispatch(root, action, request) -> dict:
    with locked(root):
        if action == "account-strategies":
            from .account_strategies import catalog
            from .execution_checks import Halt

            check(request == {})
            try:
                return catalog(root, laboratory=Lab)
            except Halt:
                raise Refused("unavailable") from None
        if action in ("execution", "execution-start", "execution-stop"):
            return execution_control(root, action, request)
        if action == "feedback":
            from .unified.feedback import report

            check(request == {})
            return report(root)
        if action == "study-curve":
            from .unified.curves import read_curve

            return read_curve(root, request)
        if action == "studies":
            check(
                isinstance(request, dict)
                and (
                    not request
                    or (
                        set(request) == {"cursor"}
                        and isinstance(request["cursor"], str)
                    )
                )
            )
            return studies_view(root, cursor=request.get("cursor"))
        if action == "deactivate" and isinstance(request, dict) and "run_id" in request:
            return Lab.for_run(root, request["run_id"]).handle(action, request)
        return Lab(root).handle(action, request)


def main():
    os.umask(0o077)
    try:
        check(len(sys.argv) == 2)
        raw = sys.stdin.buffer.read(65537)
        check(len(raw) <= 65536)
        result = dispatch(
            Path(os.environ.get("FERTILE_LAB_ROOT", "")), sys.argv[1], decode(raw)
        )
        sys.stdout.buffer.write(encode(result))
        return 0
    except Refused as exc:
        code = str(exc)
    except (LibraryError, OSError):
        code = "unavailable"
    except (
        ValueError,
        KeyError,
        TypeError,
        ArithmeticError,
        RecursionError,
        IndexError,
    ):
        code = "invalid_request"
    sys.stdout.buffer.write(encode({"error": code}))
    return 2


if __name__ == "__main__":
    sys.exit(main())
