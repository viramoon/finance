"""Resolve a bound digest locally. A catalog entry or a research receipt alone never trades."""

from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
import re
import time

from ..core.research_dataset import DatasetLicenseError
from ..data_layer.research_drive_snapshot import SnapshotObjectNotFoundError
from ..domain.strategy_lab import Adjustment, next_signal, select
from ..domain.minute_strategy import MinutePlan
from ..domain.subaccount_ledger import validate_account_alias, validate_strategy_ref
from . import pretrade_quotes, strategy_library
from .execution_checks import Halt, require
from .execution_layer import money
from .lab_files import Refused, decode, digest, encode, load, locked, optional, store
from .unified.forms import SHA as HASH
from .unified import bindings
from .unified.data import SourceUnavailable, from_pin, local

FAILURES = (
    Refused,
    Halt,
    ValueError,
    TypeError,
    KeyError,
    IndexError,
    OSError,
    ArithmeticError,
    RecursionError,
    ImportError,
    StopIteration,
)
SYMBOL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")


class ApprovalRequired(Halt):
    """Keep the public receipt code stable. Only local operators see the cause."""

    def __init__(self, reason):
        super().__init__("approval_required")
        self.reason = reason


def operator_reason(exc):
    """Never echo paths, candidate content or transport diagnostics to the CLI."""
    if isinstance(exc, ApprovalRequired):
        return exc.reason
    if isinstance(exc, DatasetLicenseError):
        return "source_license_required"
    if isinstance(
        exc, (FileNotFoundError, SnapshotObjectNotFoundError, SourceUnavailable)
    ):
        return "source_unavailable"
    if isinstance(exc, Halt) and str(exc) in {
        "approval_required",
        "binding_changed",
        "source_unavailable",
        "unsupported_execution_asset",
        "unknown_strategy",
    }:
        return str(exc)
    return "verification_failed"


def operator_error(action, exc):
    return encode(dict(action=action, status="blocked", reason=operator_reason(exc)))


def market_symbol(name):
    """Explicit instrument IDs from data requests carry the venue in a separate field."""
    require(SYMBOL.fullmatch(name), "unsupported_execution_asset")
    return pretrade_quotes.Equity.instrument(name)


def _metadata(rule, key, kind, instrument, frequency, holding, inputs):
    ident, version = rule["id"], rule["version"]
    validate_strategy_ref(f"{ident}@v{version}")
    target = market_symbol(instrument)
    names = list(dict.fromkeys(market_symbol(v) for v in inputs))
    require(
        HASH.fullmatch(key)
        and isinstance(rule["title"], str)
        and rule["title"].strip()
        and len(rule["title"]) <= 192
        and frequency in {"1d", "1m"}
        and target in names
        and 1 <= len(names) <= 32
        and (holding is None or type(holding) is int and 1 <= holding <= 100000),
        "unknown_strategy",
    )
    return dict(
        strategy_id=ident,
        strategy_version=version,
        strategy_digest=key,
        title=rule["title"],
        kind=kind,
        instrument=target,
        frequency=frequency,
        holding_bars=holding,
        inputs=names,
    )


@dataclass
class Selection:
    metadata: dict
    evidence: str
    rows: list | None = None
    config: dict | None = None
    split: int = 0
    sparse: bool = False
    adjustments: list[Adjustment] | None = None
    plan: MinutePlan | None = None
    effective_ns: int = 0
    reserve: tuple[Decimal, Decimal] | None = (Decimal("1.00"), Decimal("0.01"))
    asset: str = "stock"

    def signal(self, cash):
        if self.rows is None or self.config is None:
            raise Halt("unknown_strategy")
        if self.metadata["kind"] == "lab":
            return next_signal(
                self.rows,
                self.config,
                training_periods=self.split,
                equity=format(cash, "f"),
                adjustments=self.adjustments,
            )
        from ..domain.research_execution import next_decision

        return next_decision(
            self.rows,
            self.config,
            training_periods=self.split,
            holding_bars=self.metadata["holding_bars"],
            equity=cash,
            sparse=self.sparse,
            minute=self.metadata["frequency"] == "1m",
        )


def _lab(lab, rule, key):
    require(lab.enabled and lab._ready(rule), "approval_required")
    require(key in lab.selected_runs(rule)[1], "approval_required")
    run = lab._run(rule, key)
    require(
        run["validation_sharpe"] is not None
        and run["validation_metrics"]["trades"] > 0
        and lab._evaluate(rule, run["config"]) == run,
        "approval_required",
    )
    if "query" in lab.binding:
        ext = lab.extension()
        q = from_pin(local(lab.root), (ext or lab.binding)["query"])
        require(q.at <= time.time_ns(), "stale_input")
        bindings._execution_policy(q, True)
    else:
        # Legacy reviewed panels have no signed append protocol. Never consume an
        # arbitrary next.json as a production feature calculation.
        require(lab.extension() is None, "source_unavailable")
    rows = lab.current_rows()
    m = _metadata(
        rule,
        key,
        "lab",
        lab.binding["instrument"],
        "1d",
        1,
        [lab.binding["instrument"]],
    )
    return Selection(
        m,
        digest([key, lab.scope, lab.extension()]),
        select(rows, rule),
        run["config"],
        run["training_periods"],
        adjustments=lab.current_adjustments.get(rule["id"]),
        asset=pretrade_quotes.Equity.asset(lab.binding["instrument"]),
    )


def _read_candidate(root, key):
    if not isinstance(key, str) or not HASH.fullmatch(key):
        raise ApprovalRequired("invalid_candidate_digest")
    try:
        raw = strategy_library._read(root / "compiled" / f"{key}.json", 4 * 1024**2)
    except FileNotFoundError:
        raise ApprovalRequired("candidate_missing") from None
    if sha256(raw).hexdigest() != key:
        raise ApprovalRequired("candidate_mismatch")
    candidate = decode(raw)
    if encode(candidate) != raw:
        raise ApprovalRequired("candidate_mismatch")
    return candidate


def _eligible(inputs):
    for q in inputs.values():
        if q.request.clock != "recorded":
            raise ApprovalRequired("recorded_clock_required")
        try:
            bindings._execution_policy(q, True)
        except ValueError:
            raise ApprovalRequired("source_not_eligible") from None
        if q.at > time.time_ns():
            raise ApprovalRequired("future_input")
        license = q.manifest.envelope.license
        if not license.derive_allowed or not license.cross_device:
            raise ApprovalRequired("source_license_required")


def replay_receipt(root, key):
    receipt = optional(root / "replayed" / f"{key}.json")
    if not receipt:
        raise ApprovalRequired("replay_required")
    return receipt


def replay_candidate(workspace, key):
    """Reproduce a local declaration and report readiness without approving it."""
    _read_candidate(workspace.root, key)
    receipt = workspace.replay_candidate(key)
    reason = None
    try:
        with locked(workspace.root):
            evidence, _ = _declaration(workspace.root, key)
            require(evidence["receipt"] == digest(receipt), "binding_changed")
    except FAILURES as exc:
        reason = operator_reason(exc)
    return dict(
        action="replay-candidate",
        status="verified",
        candidate_sha256=key,
        receipt_sha256=digest(receipt),
        eligible_for_approval=reason is None,
        reason=reason,
    )


def _append(transport, prior, pins):
    """Extensions cannot change clock, projections, source, or a single historical value."""
    require(prior.keys() == pins.keys(), "binding_changed")
    updates = {}
    for name, old in prior.items():
        pin = pins[name]
        new = from_pin(transport, pin)
        require(
            new.pin() == pin
            and new.at >= old.at
            and new.end >= old.end
            and new.manifest.envelope.source == old.manifest.envelope.source
            and (not old.cleaning or new.cleaning)
            and all(
                old.pin().get(k) == pin.get(k)
                for k in (
                    "domain",
                    "instrument",
                    "kind",
                    "frequency",
                    "clock",
                    "start",
                    "fields",
                    "max_age_seconds",
                    "max_age_days",
                )
            ),
            "binding_changed",
        )
        if old.pin() != pin:
            fields = set(old.fields)
            if old.ref.kind == "dataset_bars":
                fields.update(
                    (
                        "timezone",
                        "calendar",
                        "adjustment_basis",
                        "corporate_action_revision",
                    )
                )
            before = old._read(fields)
            after = new._read(fields)
            require(after[: len(before)] == before, "binding_changed")
            if len(after) > len(before):
                require(after[len(before)][0] > before[-1][0], "binding_changed")
        updates[name] = new
    _eligible(updates)
    return updates


def _declaration(root, key, approval=None, extension=None):
    from .unified import replay
    from .unified.ideas import graph

    transport = local(root)
    recipe = _read_candidate(root, key)
    receipt = replay_receipt(root, key)
    require(
        receipt["candidate_sha256"] == key
        and receipt["proof"] == recipe["proof"]
        and receipt["state"] == "verified",
        "approval_required",
    )
    metrics = receipt["validation_metrics"]
    if type(metrics["trades"]) is not int or metrics["trades"] <= 0:
        raise ApprovalRequired("no_validation_trades")
    if metrics["sharpe"] is None:
        raise ApprovalRequired("undefined_validation_sharpe")
    idea, _, inputs = replay._rebuild(transport, recipe)
    _eligible(inputs)
    trial = recipe["trial"]
    start = trial.get("alignment_start")
    baseline, _, _ = graph(inputs, idea, start=start)
    rule = recipe["strategy"]
    primary = inputs[recipe["primary"]]
    info = _metadata(
        rule,
        key,
        "declaration",
        primary.request.instrument,
        primary.request.frequency,
        trial["holding_bars"],
        [q.request.instrument for q in inputs.values()],
    )
    proof = dict(
        schema="account-declaration.v1",
        selection=info,
        receipt=digest(receipt),
        prefix=digest(baseline),
    )
    if approval is not None:
        require(proof == approval, "approval_required")
    previous = optional(root / "account-sources" / f"{key}.json")
    if previous is not None:
        inputs = _append(transport, inputs, previous)
    if extension is not None:
        inputs = _append(transport, inputs, extension)
    current = baseline
    if extension is not None or previous is not None:
        current, _, _ = graph(inputs, idea, start=start)
        require(current[: len(baseline)] == baseline, "binding_changed")
    for q in inputs.values():
        q.recheck()
    return proof, Selection(
        info,
        digest([proof, extension or previous]),
        select(current, rule),
        rule["config"],
        trial["training_periods"],
        idea.evaluate.sparse,
        asset=pretrade_quotes.Equity.asset(primary.request.instrument),
    )


def _minute(key):
    raw = strategy_library._read(strategy_library._binding_path(key), 4096)
    require(sha256(raw).hexdigest() == key, "approval_required")
    req = decode(raw)
    plan = strategy_library.load_plan(raw, pinned=True)
    require(
        plan.match == "historical" and plan.content_sha256 == key, "approval_required"
    )
    # The account reader can only verify EQUS.MINI cash-equity candles.
    # Index roles remain valid for historical replay, never for this approval.
    require(
        plan.instruments is not None
        and all(
            plan.spec["inputs"][role] in ("stock", "etf")
            and pretrade_quotes.Equity.supports(name)
            for role, name in plan.instruments.items()
        ),
        "unsupported_execution_asset",
    )
    info = _metadata(
        dict(id=req["id"], version=req["version"], title=req["id"]),
        key,
        "minute",
        plan.instrument_id,
        "1m",
        None,
        [plan.instrument_id, *plan.references.values()],
    )
    return Selection(info, key, plan=plan, asset=plan.spec["inputs"]["target"])


def revoke(root, key):
    require(HASH.fullmatch(key), "unknown_strategy")
    with locked(root):
        store(root, f"account-approvals/{key}.json", None, replace=True)
    return {"status": "revoked"}


def extend(root, value, approved_sha256):
    """Approve one complete replacement vector of exact local query pins."""
    require(
        set(value) == {"strategy_digest", "inputs"}
        and digest(value) == approved_sha256,
        "approval_required",
    )
    key = value["strategy_digest"]
    require(
        HASH.fullmatch(key) and isinstance(value["inputs"], dict), "unknown_strategy"
    )
    with locked(root):
        approval = load(root / "account-approvals" / f"{key}.json")
        require(
            approval and approval["schema"] == "account-declaration.v1",
            "approval_required",
        )
        _, selection = _declaration(root, key, approval, value["inputs"])
        store(root, f"account-sources/{key}.json", value["inputs"], replace=True)
    return {"strategy_digest": key, "evidence": selection.evidence}


def resolve(root, ident, version, key, *, laboratory):
    require(HASH.fullmatch(key), "unknown_strategy")
    path = root / "account-approvals" / f"{key}.json"
    if path.exists():
        approval = load(path)
        require(approval, "approval_required")
        if approval["schema"] == "account-minute.v1":
            selected = _minute(key)
            require(selected.metadata == approval["selection"], "binding_changed")
        else:
            _, selected = _declaration(root, key, approval)
    else:
        try:
            lab = laboratory.for_run(root, key)
        except Refused:
            raise Halt("approval_required") from None
        rule = next(
            (
                s
                for s in lab.book["strategies"]
                if s["id"] == ident and s["version"] == version
            ),
            None,
        )
        require(rule is not None, "unknown_strategy")
        selected = _lab(lab, rule, key)
    info = selected.metadata
    require(
        (info["strategy_id"], info["strategy_version"], info["strategy_digest"])
        == (ident, version, key),
        "binding_changed",
    )
    stamp = optional(root / f"selections/activated/{key}.json")
    if stamp is not None:
        require(type(stamp) is int and stamp > 0, "approval_required")
        selected.effective_ns = stamp
    try:
        reserve = load(root / "account-fee-reserve.json")
        require(set(reserve) == {"minimum_usd", "per_share_usd"}, "invalid_fee_reserve")
        selected.reserve = (
            money(reserve["minimum_usd"]),
            money(reserve["per_share_usd"]),
        )
    except FileNotFoundError:
        pass
    except FAILURES:
        # A malformed entry budget cannot disable a protective exit.
        selected.reserve = None
    return selected


def order_result(requested, filled):
    if filled == requested:
        return "filled"
    return "partially_filled_cancelled" if filled else "cancelled"


def _valid_order(order):
    if order is None:
        return True
    if not isinstance(order, dict) or order.keys() != {
        "status",
        "side",
        "requested",
        "filled",
        "at_ns",
    }:
        return False
    requested, filled = order["requested"], order["filled"]
    return (
        type(requested) is int
        and type(filled) is int
        and 0 <= filled <= requested < 2**53
        and requested > 0
        and order["side"] in ("buy", "sell")
        and re.fullmatch("[1-9][0-9]{0,18}", order["at_ns"])
        and order["status"] == order_result(requested, filled)
    )


def _receipt(row, channel):
    fields = {
        "channel",
        "account_id",
        "sub_account_id",
        "strategy_id",
        "strategy_version",
        "strategy_digest",
        "binding_revision",
        "instrument",
        "inputs",
        "status",
        "reason",
        "at_ns",
        "signal_ns",
        "held",
        "target",
        "stop_price",
    }
    require(
        isinstance(row, dict)
        and set(row) in (fields, fields | {"last_order"})
        and row["channel"] == channel
        and _valid_order(row.get("last_order")),
        "invalid_receipt",
    )
    validate_account_alias(row["account_id"])
    validate_account_alias(row["sub_account_id"])
    validate_strategy_ref(f"{row['strategy_id']}@v{row['strategy_version']}")
    stop, reason, names = row["stop_price"], row["reason"], row["inputs"]
    require(
        isinstance(row["strategy_id"], str)
        and isinstance(row["strategy_version"], str)
        and HASH.fullmatch(row["strategy_digest"])
        and type(row["binding_revision"]) is int
        and 0 <= row["binding_revision"] < 2**53
        and isinstance(names, list)
        and len(names) <= 32
        and all(SYMBOL.fullmatch(s) for s in names)
        and len(set(names)) == len(names)
        and (row["instrument"] in names if names else row["instrument"] is None)
        and row["status"]
        in {
            "disabled",
            "signal_only",
            "waiting",
            "submitted",
            "partially_filled_cancelled",
            "cancelled",
            "holding",
            "filled",
            "blocked",
            "reconcile_required",
        }
        and (reason is None or re.fullmatch("[a-z][a-z0-9_]{0,79}", reason))
        and re.fullmatch("[1-9][0-9]{0,18}", row["at_ns"])
        and (
            row["signal_ns"] is None
            or re.fullmatch("[1-9][0-9]{0,18}", row["signal_ns"])
        )
        and all(
            n is None or type(n) is int and 0 <= n < 2**53
            for n in (row["held"], row["target"])
        )
        and (
            stop is None
            or re.fullmatch(r"[0-9]{1,64}(?:\.[0-9]{1,128})?", stop)
            and Decimal(stop) > 0
        ),
        "invalid_receipt",
    )
    return row


def catalog(root, *, laboratory):
    """Owner projection only. Never expose a broker identifier, a raw pin, or a path."""
    choices = []
    if (root / "catalog.json").is_file():
        for source in laboratory.sources(root):
            try:
                lab = laboratory(root, binding=source)
                for rule in lab.book["strategies"]:
                    for key in lab.selected_runs(rule)[1]:
                        try:
                            if not (
                                root / "account-approvals" / f"{key}.json"
                            ).exists():
                                choices.append(_lab(lab, rule, key).metadata)
                        except FAILURES:
                            continue
            except FAILURES:
                continue
    for path in sorted((root / "account-approvals").glob("*.json")):
        try:
            if not HASH.fullmatch(path.stem):
                continue
            approval = load(path)
            if not approval:
                continue
            info = approval["selection"]
            if approval["schema"] == "account-minute.v1":
                # Web deliberately has no access to the account database or SDK.
                if not all(
                    pretrade_quotes.Equity.supports(name) for name in info["inputs"]
                ):
                    continue
                choices.append(
                    _metadata(
                        dict(
                            id=info["strategy_id"],
                            version=info["strategy_version"],
                            title=info["title"],
                        ),
                        path.stem,
                        "minute",
                        info["instrument"],
                        "1m",
                        None,
                        info["inputs"],
                    )
                )
            else:
                _, selection = _declaration(root, path.stem, approval)
                choices.append(selection.metadata)
        except FAILURES:
            continue
    receipts = []
    for channel in ("paper", "live"):
        page = optional(root / f"account-receipts/{channel}.json") or []
        require(isinstance(page, list), "invalid_receipt")
        receipts.extend(_receipt(item, channel) for item in page)
    require(len(choices) <= 512 and len(receipts) <= 512, "result_too_large")
    return dict(schema="account-strategies.v1", strategies=choices, receipts=receipts)
