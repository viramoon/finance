"""Privacy-limited, best-effort evidence emitted only outside order checks.

Use one O_APPEND write per bounded record. The protected local file is also
the handoff to the supervisor. No general-purpose message, context or exception
serialization. The archive applies a separate schema before encryption.
"""

from collections import Counter
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import sys
import time

from ..domain.accounting import token
from ..domain.minute_strategy import MinuteEvaluator
from .execution_checks import BUY_BLOCKS

PHASES = frozenset(
    "feed indicator filter decision risk execution account reconciliation".split()
)
CODES = frozenset(
    """
paper_reference_unavailable invalid_paper_reference paper_reference_wait invalid_minute_sequence
paper_binding_required invalid_paper_binding binding_not_pinned paper_backtest_mismatch
strategy_digest_mismatch strategy_changed paper_version_missing paper_storage
paper_version_conflict paper_library_full missing_subscription_boundary
unknown published no_regular_minute feed_changed minute_gap unconfirmed_minute
collector_changed incomplete_feed invalid_minute invalid_bar invalid_price
feed_baseline_required invalid_collector_time missing_feed_permissions wrong_bar
waiting warmup fast_above fast_not_above evaluated no_target target exposure_flat
recipe_entry recipe_exit target_weight universe_exit portfolio_asset_limit
portfolio_gross_limit sleeve_asset_limit sleeve_gross_limit valuation_price missing_price
zero_volume missing_factor filter_blocked held_or_no_reentry threshold_miss outside_rank
budget_too_small missing_equity no_change permitted checked submitted verified
probe_offline closed closed_skip execution_unavailable decision_failed
checkpoint_regressed inactive_decision incomplete_fill incomplete_reduction
inconsistent_bundle_frame inconsistent_fill inconsistent_target_count inconsistent_target_time
invalid_contract invalid_increment invalid_limit invalid_plan invalid_policy invalid_quote
live_minute_required order_limit order_unconfirmed outside_regular_session
paper_account_required plan_changed position_limit price_deviation route_mismatch
session_changed signal_unavailable stale_signal superseded target_changed unapproved_target
unknown_fill unsupported_position unsupported_quantity invalid_snapshot non_realtime_quote
quote_changed stale_quote wrong_quote_source ambiguous_contract client_id_conflict
contract_mismatch empty_quote gateway_timeout gateway_unavailable disconnected
invalid_order_id missing_market_rule open_orders order_mismatch position_changed
gateway_backlog invalid_gateway_message
unknown_session unsupported_precision ready partial confirmed pending mismatch fee_missing
account_mismatch conflicting_record credentials currency_mismatch decision_mismatch
duplicate_account duplicate_key future_snapshot gateway_error gateway_offline history_limit
instrument_changed invalid_alias invalid_configuration invalid_currency invalid_data
invalid_label invalid_number invalid_opening invalid_size invalid_time missing_multiplier
opening_only permissions provider_response rate_limit read_only_required regressed_snapshot
response_limit sdk_version single_gateway source_changed unsafe_file unsafe_ledger
unsafe_root unsupported_instrument unsupported_margin unsupported_operation
storage private_file unreachable ambiguous_sequence history_backfill price_revision_pending snapshot_changed
invalid_data_root invalid_feed_file missing_instrument no_new_regular_minute paper_feed_unavailable
unsafe_feed_output unsafe_feed_path unsafe_grant wrong_collector duplicate_contract
intraday_policy_required invalid_contracts invalid_probe_interval invalid_venue missing_paper_ledger
no_checkpoint order_permission paper_follow_required unsafe_path unsafe_policy unsupported_venue
broker_error client_id_in_use duplicate_order_id invalid_client_id invalid_open_order invalid_position
order_rejected paper_endpoint_required paper_sdk_version quote_permission unknown_timezone
whole_share_rounding
stop_loss trailing_stop take_profit holding_limit cooldown exit_priority held target_cap entry_limit
opening_window volume_floor range_shock gap_shock session_drawdown session_flatten
entry_votes exit_votes session_buy_count session_buy_budget position_value_limit
inconsistent_minute invalid_paper_strategy minute_policy_required ledger_clock inconsistent_ledger strategy_not_verified
""".split()
)
# The v1 archive reader still needs codes from before the Paper/Live split.
ACTIVE_CODES = CODES.difference({"single_gateway"})
SOURCES = frozenset(
    "ibkr binance_spot binance_usdm hyperliquid hyperliquid_spot statement".split()
)
CAP = 32 * 1024 * 1024
_dropped = None


def mode():
    level = os.environ.get("FERTILE_RUN_MODE", "normal")
    return level if level in {"observation", "debug"} else "normal"


def _append(record):
    root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
    if not root.is_absolute() or root.resolve() != root:
        raise OSError
    base = root / "private-diagnostics"
    base.mkdir(mode=0o700, exist_ok=True)
    meta = base.lstat()
    if (
        not stat.S_ISDIR(meta.st_mode)
        or meta.st_uid != os.getuid()
        or stat.S_IMODE(meta.st_mode) != 0o700
    ):
        raise OSError
    data = (
        json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)
        + "\n"
    ).encode()
    path = base / f"finance-{record['at_ms'] // 3600000}.jsonl"
    with os.fdopen(
        os.open(
            path,
            os.O_NOFOLLOW | os.O_APPEND | os.O_NONBLOCK | os.O_WRONLY | os.O_CREAT,
            0o600,
        ),
        "ab",
        buffering=0,
    ) as stream:
        # One append per writer. Bound lock contention so recording never
        # waits indefinitely in a decision or execution worker.
        for attempt in range(3):
            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if attempt == 2:
                    raise
                time.sleep(0.001)
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or len(data) > 1024
            or info.st_size + len(data) > CAP
        ):
            raise OSError
        if stream.write(data) != len(data):
            raise OSError


def _lost():
    global _dropped
    hour = time.time_ns() // 3_600_000_000_000
    if _dropped != hour:
        _dropped = hour
        try:
            print("diagnostic_record_dropped", file=sys.stderr, flush=True)
        except Exception:
            pass


def log(
    phase,
    code,
    *,
    trace=None,
    source=None,
    count=None,
    total=None,
    age_ms=None,
    elapsed_us=None,
):
    try:
        level = mode()
        if level == "normal" or phase not in PHASES:
            return
        record = dict(
            v=1,
            at_ms=time.time_ns() // 1_000_000,
            mode=level,
            phase=phase,
            code=code if code in ACTIVE_CODES else "unknown",
        )
        if trace and re.fullmatch(r"[0-9a-f]{32}", trace):
            record["trace"] = trace
        if source in SOURCES:
            record["source"] = source
        for name, value in (
            ("count", count),
            ("total", total),
            ("age_ms", age_ms),
            ("elapsed_us", elapsed_us),
        ):
            if level != "debug" and name in ("age_ms", "elapsed_us"):
                continue
            if type(value) is int and 0 <= value <= 1_000_000_000_000:
                record[name] = value
        _append(record)
    except Exception:
        _lost()


def published(plan, end):
    if mode() != "normal":
        log(
            "feed",
            "published",
            trace=token("decision", plan, end),
            age_ms=(time.time_ns() - end) // 1_000_000,
        )


def _minute(trace, evidence, signal, age, elapsed):
    if "warmup" in evidence["reasons"]:
        log(
            "indicator",
            "warmup",
            trace=trace,
            count=evidence["warmed"],
            total=evidence["required"],
        )
    else:
        values = evidence["factors"].values()
        log(
            "indicator",
            "evaluated",
            trace=trace,
            count=sum(v is not None for v in values),
            total=len(values),
        )
    sleeves = evidence["sleeves"]
    for side in ("entry", "exit"):
        votes = [v for sleeve in sleeves for v in sleeve[side]]
        if votes:
            log(
                "filter",
                side + "_votes",
                trace=trace,
                count=votes.count(True),
                total=len(votes),
            )
    for reason in evidence["reasons"]:
        if reason != "warmup":
            log("risk", reason, trace=trace)
    for reason, count in Counter(row["reason"] for row in sleeves).items():
        if reason not in evidence["reasons"]:
            phase = (
                "filter"
                if reason in {"threshold_miss", "held", "recipe_entry", "recipe_exit"}
                else "risk"
            )
            log(phase, reason, trace=trace, count=count)
    event = (
        "no_target"
        if signal is None
        else "target"
        if signal.target_shares
        else "exposure_flat"
    )
    log("decision", event, trace=trace, age_ms=age, elapsed_us=elapsed)


def decision(replay, frame, signal, sma, started, executable):
    if mode() == "normal":
        return
    try:
        at = frame.exchange_ts.integer if sma else frame.ts_event
        trace = token("decision", replay.plan_sha256, at)
        elapsed = (time.monotonic_ns() - started) // 1000
        age = (time.time_ns() - int(at)) // 1_000_000
        if sma and isinstance(replay.evaluator, MinuteEvaluator):
            _minute(trace, replay.evaluator.evidence, signal, age, elapsed)
            return
        if sma:
            if signal is None:
                log(
                    "indicator",
                    "warmup",
                    trace=trace,
                    count=len(replay.evaluator.slow),
                    total=replay.plan.slow_period,
                )
                event = "no_target"
            else:
                above = signal.target_shares > 0
                log(
                    "indicator",
                    "fast_above" if above else "fast_not_above",
                    trace=trace,
                )
                event = "target" if above else "exposure_flat"
            log("decision", event, trace=trace, age_ms=age, elapsed_us=elapsed)
            return
        if not frame.emit:
            log(
                "indicator",
                "warmup",
                trace=trace,
                count=replay.warmed,
                total=replay.warmup_sessions,
            )
            return
        if signal.equity is None:
            log("filter", "missing_equity", trace=trace)
        log(
            "indicator",
            "evaluated",
            trace=trace,
            count=len(frame.bars),
            total=len(frame.members),
        )
        for counts in (
            Counter(g.kind for g in signal.gaps),
            replay.evaluator.filter_counts,
            Counter(signal.reasons.values()),
        ):
            for reason, n in counts.items():
                log(
                    "risk" if reason.endswith("_limit") else "filter",
                    reason,
                    trace=trace,
                    count=n,
                )
        for reason, n in replay.evaluator.allocation_counts.items():
            log("risk", reason, trace=trace, count=n)
        # In a cash bundle a zero target is executable, an absent target
        # leaves the position untouched. Count instruments, not sleeves.
        quantities = Counter()
        for (symbol, _), shares in executable.targets.items():
            quantities[symbol] += shares
        event = (
            "no_target"
            if not quantities
            else "target"
            if any(quantities.values())
            else "exposure_flat"
        )
        log(
            "decision",
            event,
            trace=trace,
            count=sum(bool(q) for q in quantities.values()),
            total=len(quantities),
            elapsed_us=elapsed,
            age_ms=age,
        )
    except Exception:
        _lost()


def execution(
    source,
    plan,
    offset,
    result,
    submitted=None,
    total=None,
    started=None,
    *,
    ledger=None,
    probe=False,
):
    if mode() == "normal":
        return
    try:
        try:
            row = source.execute(
                "SELECT event_ns FROM trial_frames WHERE replay_offset=? AND plan_sha256=?",
                (offset, plan),
            ).fetchone()
            trace = token("decision", plan, row[0]) if row and row[0] else None
        except Exception:
            # Missing checkpoints and unavailable trial stores are themselves
            # useful failures. They have no trustworthy correlation key.
            trace = None
        elapsed = (
            (time.monotonic_ns() - started) // 1000 if started is not None else None
        )
        if result == "checked":
            if ledger is not None and total and trace is not None:
                blocked = Counter(
                    status
                    for (status,) in ledger.execute(
                        "SELECT status FROM executions WHERE signal_ns=? AND plan=?",
                        (row[0], plan),
                    )
                    if status in BUY_BLOCKS
                )
                for reason, number in blocked.items():
                    log("risk", reason, trace=trace, count=number)
                if blocked and not submitted:
                    log(
                        "execution",
                        "no_target" if not total else "filter_blocked",
                        trace=trace,
                        count=0,
                        total=total,
                    )
                    return
            log("risk", "checked", trace=trace, total=total)
            log(
                "execution",
                "submitted" if submitted else "no_change" if total else "no_target",
                trace=trace,
                count=submitted,
                total=total,
                elapsed_us=elapsed,
            )
        else:
            log(
                "execution"
                if probe or result in {"verified", "probe_offline"}
                else "risk",
                result,
                trace=trace,
                total=total,
                elapsed_us=elapsed,
            )
    except Exception:
        _lost()
