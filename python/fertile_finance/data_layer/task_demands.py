"""Admit, prioritize and release one time-bounded native collection request."""

from pathlib import Path
import sqlite3

from .option_history.store import MS
from .demand_storage import (
    Blocked as Blocked,
    reference as reference,
    healthy as healthy,
    MAX_FAILURES as MAX_FAILURES,
    SECOND as SECOND,
    Demand as Demand,
    MAILBOX as MAILBOX,
    has_table as has_table,
    market_symbol as market_symbol,
    listing as listing,
    ib_status as ib_status,
    ib_demand as ib_demand,
    option_bounds as option_bounds,
    mailbox as mailbox,
    theta_demand as theta_demand,
    attach_mailbox as attach_mailbox,
    cleanup as cleanup,
)


def register(sources, binding, request: Demand, now_ns: int):
    """Admission is shared. Native collectors remain the only job owners."""
    from . import databento_store as stocks, reference_demand

    base = sources.base

    if request.expires_ms is None or now_ns >= request.expires_ms * MS:
        raise Blocked("expired")
    expires = request.expires_ms * MS
    policy = binding.access.policy
    if "backfill" not in binding.access.operations or not policy.allows_target(
        "local", at_ns=now_ns
    ):
        raise Blocked("permission")
    if policy.expires_at_ns is not None:
        expires = min(expires, policy.expires_at_ns)
    need = binding.need
    if need.source == "databento":
        stocks.demand(
            base,
            binding.series,
            need.symbol,
            need.day,
            request.priority,
            task=request.task,
            expires_ns=expires,
        )
    elif need.source == "thetadata":
        from .option_history import market

        market.queue(sources, binding, request, now_ns, expires)
    elif need.source == "ibkr":
        reference_demand.queue(
            base,
            binding.series.license,
            request,
            need.day,
            need.symbol,
            now_ns,
            expires,
            definition=binding.definition,
        )
    else:
        raise Blocked("unconfigured")


def release(base: Path, task: str):
    """Idempotent even after interruption between the native transactions."""
    from . import databento_store, reference_demand
    from .option_history import demands

    # Try all three before reporting a transient writer failure to the caller.
    error = None
    for remove in (databento_store.release, reference_demand.release, demands.release):
        try:
            remove(base, task)
        except (OSError, sqlite3.Error, ValueError) as failure:
            error = failure
    if error is not None:
        raise error
