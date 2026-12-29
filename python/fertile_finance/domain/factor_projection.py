"""Bounded, permission-neutral aggregate projections of approved F8 reports."""

from decimal import Decimal, localcontext
from hashlib import sha256
import json

from ..core.object_ref import ObjectContractError, ObjectRef
from ..core.research_decimal import RESEARCH_CONTEXT


def factor_reference(record):
    """Bind definitions independently of later approval events and read grants."""
    version = record["version"]
    identity = record["factor_id"]
    if "evaluation_id" in record:
        kind = "study_run"
        identity += "/" + record["evaluation_id"]
        material = {k: v for k, v in record.items() if k != "object_ref"}
    else:
        kind = "factor_definition"
        material = {
            "factor_id": identity,
            "version": version,
            "details": {k: v for k, v in record["details"].items() if k != "history"},
        }
    wire = json.dumps(
        material,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()
    try:
        return {
            "object_ref": ObjectRef(
                kind, identity, version, "sha256:" + sha256(wire).hexdigest()
            ).to_dict()
        }
    except ObjectContractError:
        # Legacy F8 accepts 0.0.0 and ten-digit components not valid in ObjectRef.
        return {}


def evaluation_series(row, decimal_wire):
    """Realised net equity is dated at the next mark. Never skip an unknown return."""
    if row.window.phase not in ("train", "validation") or not row.periods:
        # F8 has no independent holdout release ledger for per-period observations.
        return {}
    ic, equity = [], []
    with localcontext(RESEARCH_CONTEXT):
        growth = [Decimal(1)] * len(row.quantiles)
        for index, period in enumerate(row.periods):
            date = period.session.isoformat()
            if index >= len(row.periods) - 1500:
                for horizon, score in sorted(period.ic.items()):
                    if score is not None:
                        if not score.is_finite() or score.copy_abs() > 1:
                            raise ValueError("Invalid rank correlation")
                        ic.append(
                            {
                                "date": date,
                                "horizon": horizon,
                                "ic": decimal_wire(score),
                            }
                        )
                for quantile, value in enumerate(growth, 1):
                    if value is not None:
                        equity.append(
                            {
                                "date": date,
                                "quantile": quantile,
                                "equity": decimal_wire(value),
                            }
                        )
            if period.quantiles is None:
                if index + 1 != len(row.periods):
                    raise ValueError("Missing portfolio period")
                break
            growth = [
                value * (1 + portfolio.net_return)
                if value is not None and portfolio.net_return is not None
                else None
                for value, portfolio in zip(growth, period.quantiles, strict=True)
            ]
    return {
        **({"rolling_ic_series": ic} if ic else {}),
        **({"quantile_equity_series": equity} if equity else {}),
    }


def original_summary(record):
    """Permit an upgrade of the exact same reviewed summaries from a v1 snapshot."""
    return {
        **{k: v for k, v in record.items() if k not in {"object_ref", "windows"}},
        "windows": [
            {
                k: v
                for k, v in w.items()
                if k not in {"rolling_ic_series", "quantile_equity_series"}
            }
            for w in record["windows"]
        ],
    }
