"""Closed, optional network diagnostics. Never model parameters or raw observations."""

from decimal import Decimal

from .data import require
from .forms import numeric

FIELDS = frozenset(("loss_curve", "feature_importance", "calibration_bins"))


def _exact(value):
    require(isinstance(value, str), "expected an exact evidence decimal")
    return Decimal(numeric(value))


def _rows(item, limit):
    require(
        isinstance(item, list) and 0 < len(item) <= limit,
        "invalid model evidence count",
    )
    return item


def without_series(model):
    return {k: v for k, v in model.items() if k not in FIELDS}


def validate(evidence, inputs, outputs, validation_loss):
    require(
        isinstance(evidence, dict) and evidence.keys() <= FIELDS,
        "unexpected model diagnostics",
    )
    if "loss_curve" in evidence:
        previous = 0
        for p in _rows(evidence["loss_curve"], 1500):
            require(
                isinstance(p, dict)
                and set(p)
                in ({"epoch", "train_loss"}, {"epoch", "train_loss", "validation_loss"})
                and type(p["epoch"]) is int
                and previous < p["epoch"] < 2**53
                and _exact(p["train_loss"]) >= 0
                and ("validation_loss" not in p or _exact(p["validation_loss"]) >= 0),
                "invalid epoch loss",
            )
            previous = p["epoch"]
        require(
            evidence["loss_curve"][-1].get("validation_loss", validation_loss)
            == validation_loss,
            "final loss disagrees with the selected model",
        )
    if "feature_importance" in evidence:
        seen = set()
        for p in _rows(evidence["feature_importance"], 32):
            require(
                isinstance(p, dict)
                and set(p) == {"feature", "importance"}
                and p["feature"] in inputs
                and p["feature"] not in seen,
                "invalid feature attribution",
            )
            seen.add(p["feature"])
            _exact(p["importance"])
    if "calibration_bins" in evidence:
        last = {}
        counts = {}
        for p in _rows(evidence["calibration_bins"], 80):
            require(
                isinstance(p, dict)
                and set(p) == {"output", "count", "predicted", "observed"}
                and p["output"] in outputs
                and type(p["count"]) is int
                and 1 <= p["count"] <= 500000,
                "invalid calibration bin",
            )
            name = p["output"]
            pred = _exact(p["predicted"])
            actual = _exact(p["observed"])
            require(
                name not in last or pred > last[name],
                "calibration predictions must increase",
            )
            for value in (pred, actual):
                if name == "drawdown":
                    require(0 <= value <= 1, "invalid drawdown level")
                elif name == "volatility":
                    require(value >= 0, "negative volatility")
                elif name == "forecast_return":
                    require(value >= -1, "invalid forecast return")
            last[name] = pred
            counts[name] = counts.get(name, 0) + p["count"]
        require(max(counts.values()) <= 500000, "excessive calibration count")
