"""Production channel selection. Only the host writes channels.json."""

from dataclasses import replace
import os

from ...domain.accounting import DAY, ensure, token, unit
from . import ibkr, inputs, store


def _read(root):
    path = store.private_dir(root, create=False) / "channels.json"
    try:
        version = inputs.file_version(path.lstat())
    except FileNotFoundError:
        return None, {}
    raw = inputs.private_bytes(path, 4096, expected_version=version)
    data = inputs.unpack(raw)
    ensure(
        isinstance(data, dict) and data.keys() <= ibkr.PORTS.keys(),
        "invalid_configuration",
    )
    ensure(inputs.file_version(path.lstat()) == version, "snapshot_changed")
    return version, data


def _channel(mode, row):
    ensure(
        isinstance(row, dict)
        and set(row) == {"id", "account", "currency", "type"}
        and row["type"] in ("cash", "margin", "unknown")
        and isinstance(row["account"], str),
        "invalid_configuration",
    )
    plan = inputs.Account(
        inputs.alias(row["id"]),
        "ibkr",
        mode,
        row["type"],
        unit(row["currency"]),
        start=7 * DAY,
        ibkr_account=row["account"],
    )
    ibkr.identity(plan)
    ensure(plan.name != row["account"].lower(), "invalid_alias")
    return plan


def _merge(legacy, channel, db):
    """Keep an existing source's alias and attachments only for that exact account."""
    if os.environ.get("IB_ACCOUNT_MODE") == legacy.mode:
        ensure(ibkr.identity(legacy)[0] == channel.ibkr_account, "account_mismatch")
    elif legacy.name != channel.name:
        prior = (
            db.execute(
                "SELECT subject FROM sources WHERE id=?", (legacy.name,)
            ).fetchone()
            if db is not None
            else None
        )
        ensure(
            prior and prior[0] == token("ibkr", channel.ibkr_account),
            "account_mismatch",
        )
    ensure(legacy.currency == channel.currency, "currency_mismatch")
    ensure(channel.kind in ("unknown", legacy.kind), "unsupported_margin")
    return replace(legacy, ibkr_account=channel.ibkr_account)


def selections(root, static, db=None):
    """Resolve channels independently. A malformed selection never picks a fallback account."""
    try:
        version, rows = _read(root)
    except (OSError, ValueError, RecursionError):
        return None, [p for p in static if p.source != "ibkr"], True
    plans = list(static)
    failed = False
    for mode, row in rows.items():
        legacy = next(
            (p for p in static if p.source == "ibkr" and p.mode == mode), None
        )
        try:
            channel = _channel(mode, row)
            if legacy:
                plans[plans.index(legacy)] = _merge(legacy, channel, db)
            else:
                ensure(len(plans) < 24, "invalid_configuration")
                ensure(all(p.name != channel.name for p in plans), "duplicate_account")
                plans.append(channel)
        except (TypeError, ValueError, KeyError):
            failed = True
            if legacy:
                plans.remove(legacy)
    return version, plans, failed


def current(root, version):
    """Recheck the file selection after a potentially slow Gateway read."""
    try:
        return _read(root)[0] == version
    except (OSError, ValueError, RecursionError):
        return False
