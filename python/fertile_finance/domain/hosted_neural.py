"""Bounded, deterministic close-only neural research models, with no deployment rights."""

from decimal import Decimal
from math import isqrt

from ..core.research_plan import check_digest, digest, encode, exact
from .hosted_neural_kernel import (
    MAX_BARS,
    MAX_WORK,
    SCALE,
    _gradients,
    _update,
    fit,
    integer,
    require,
    rounded,
)

TARGETS = ("forecast_return", "volatility", "drawdown")
UNIT = 10**10
CONFIG = (
    "train_bars",
    "validation_bars",
    "purge_bars",
    "horizon",
    "warmup",
    "hidden_dim",
    "epochs",
    "seed",
    "learning_rate",
    "targets",
)
SCHEMA = "hosted-neural.v1"
ARCHITECTURE = "mlp_tabular_v1"


def _inputs(warmup):
    return [f"return_{lag}" for lag in (1, warmup // 2, warmup - 1)] + [
        f"volatility_{warmup - 1}",
        f"drawdown_{warmup - 1}",
    ]


def _rate(rate):
    num, den = exact(rate).as_integer_ratio()
    require(len(rate.partition(".")[2]) <= 6)
    return integer(num * SCALE // den, 100, SCALE // 2)


def _spec(config):
    return dict(
        seed=config["seed"],
        epochs=config["epochs"],
        hidden_dim=config["hidden_dim"],
        rate=_rate(config["learning_rate"]),
    )


def check_config(config):
    """Validate the entire trial before allocating a session or loading a panel."""
    require(isinstance(config, dict) and set(config) == set(CONFIG))
    warmup = integer(config["warmup"], low=4, high=128)
    h = integer(config["horizon"], low=1, high=64)
    t = integer(config["train_bars"], low=warmup + h + 7, high=MAX_BARS)
    v = integer(config["validation_bars"], low=h + 4, high=MAX_BARS)
    p = integer(config["purge_bars"], low=h, high=MAX_BARS)
    width = integer(config["hidden_dim"], low=1, high=32)
    epochs = integer(config["epochs"], low=1, high=256)
    integer(config["seed"], low=0, high=2**31 - 1)
    _rate(config["learning_rate"])
    require(t + p + v <= MAX_BARS and (t + p + v) * width * epochs <= MAX_WORK)
    targets = config["targets"]
    require(isinstance(targets, list) and 1 <= len(targets) <= len(TARGETS))
    require(all(t in TARGETS for t in targets) and len(set(targets)) == len(targets))


def _prices(closes):
    pairs = []
    for close in closes:
        require(isinstance(close, Decimal) and close.is_finite() and close > 0)
        require(-24 <= close.adjusted() <= 12 and len(close.as_tuple().digits) <= 38)
        pairs.append(close.as_integer_ratio())
    # Arithmetic on integer ratios never depends on the caller's decimal context.
    return pairs


def _change(last, first):
    top = last[0] * first[1]
    bottom = last[1] * first[0]
    return rounded(top * UNIT, bottom) - UNIT


def _path(prices):
    peak = prices[0]
    loss = variance = 0
    for i in range(1, len(prices)):
        price = prices[i]
        if price[0] * peak[1] > peak[0] * price[1]:
            peak = price
        loss = max(loss, -_change(price, peak))
        variance += _change(price, prices[i - 1]) ** 2
    return [_change(prices[-1], prices[0]), isqrt(variance), loss]


def _features(prices):
    last = prices[-1]
    return [
        _change(last, prices[-2]),
        _change(last, prices[-1 - len(prices) // 2]),
        *_path(prices),
    ]


def _normalization(rows):
    n = len(rows)
    output = []
    for values in zip(*rows, strict=True):
        mean = rounded(sum(values), n)
        sigma = isqrt(sum((v - mean) ** 2 for v in values) // n)
        output.append([mean, max(sigma, 1)])
    return output


def _transform(row, norms):
    return [
        max(-4 * SCALE, min(4 * SCALE, rounded((v - m) * SCALE, s)))
        for v, (m, s) in zip(row, norms, strict=True)
    ]


def prepare(closes, config) -> dict:
    """Build labels within each window; only train-fitted transforms reach validation."""
    check_config(config)
    n, w, h = (config[k] for k in ("train_bars", "warmup", "horizon"))
    require(
        isinstance(closes, (list, tuple))
        and len(closes) == n + config["purge_bars"] + config["validation_bars"]
    )
    prices = _prices(closes)
    indices = [TARGETS.index(t) for t in config["targets"]]

    def examples(begin, end):
        x, y = [], []
        for t in range(begin, end - h):
            x.append(_features(prices[t - w + 1 : t + 1]))
            label = _path(prices[t : t + h + 1])
            y.append([label[i] for i in indices])
        return x, y

    train_x, train_y = examples(w - 1, n)
    valid_x, valid_y = examples(n + config["purge_bars"], len(prices))
    norm = dict(inputs=_normalization(train_x), targets=_normalization(train_y))
    return dict(
        data_sha256=digest(encode(prices)),
        normalization=norm,
        x=[_transform(row, norm["inputs"]) for row in train_x],
        y=[_transform(row, norm["targets"]) for row in train_y],
        train_y=train_y,
        valid_x=[_transform(row, norm["inputs"]) for row in valid_x],
        valid_y=valid_y,
    )


def _infer(model, features):
    # Independently score final weights, without the training kernel or a GPU.
    def layer(row, name):
        return [
            w[-1]
            + rounded(
                sum(v * weight for v, weight in zip(row, w[:-1], strict=True)), SCALE
            )
            for w in model["weights"][name]
        ]

    hidden = [max(0, min(4 * SCALE, value)) for value in layer(features, "hidden")]
    heads = layer(hidden, "output")
    values = []
    for name, value, (mean, sigma) in zip(
        model["targets"], heads, model["normalization"]["targets"], strict=True
    ):
        raw = mean + rounded(value * sigma, SCALE)
        if name == "forecast_return":
            raw = max(-UNIT, raw)
        elif name == "drawdown":
            raw = min(UNIT, max(0, raw))
        else:
            raw = max(0, raw)
        values.append(raw)
    return values


def _text(value, places=10):
    digits = str(abs(value)).zfill(places + 1)
    raw = (digits[:-places] + "." + digits[-places:]).rstrip("0").rstrip(".")
    return ("-" if value < 0 else "") + raw


def _metrics(model, x, y):
    # Huber residual delta = 1 percentage point in *unstandardized* units.
    delta, twice_loss = UNIT // 100, 0
    absolute = dict.fromkeys(model["targets"], 0)
    for row, truth in zip(x, y, strict=True):
        for name, actual, predicted in zip(
            model["targets"], truth, _infer(model, row), strict=True
        ):
            a = abs(actual - predicted)
            absolute[name] += a
            twice_loss += a * a if a <= delta else delta * (2 * a - delta)
    avg = rounded(twice_loss * 10**16, 2 * UNIT * UNIT * len(x) * len(absolute))
    return _text(avg, 16), {k: _text(rounded(v, len(x))) for k, v in absolute.items()}


def _assemble(config, data, weights):
    model: dict = dict(
        schema=SCHEMA,
        architecture=ARCHITECTURE,
        inputs=_inputs(config["warmup"]),
        **config,
        data_sha256=data["data_sha256"],
        normalization=data["normalization"],
        weights=weights,
    )
    training, _ = _metrics(model, data["x"], data["train_y"])
    validation, mae = _metrics(model, data["valid_x"], data["valid_y"])
    model["metrics"] = dict(
        training_samples=len(data["x"]),
        validation_samples=len(data["valid_x"]),
        training_huber_loss=training,
        validation_huber_loss=validation,
        validation_mae=mae,
    )
    return validate(model)


def fit_history(config, data):
    """Replay one fit locally and measure each epoch without changing the pinned worker.

    Accepts the trusted output of prepare(). Only standardized training samples
    enter updates. Losses are measured separately, in the unstandardized units
    used for final candidate selection. They never alter the number of epochs.
    """
    check_config(config)
    require(
        len(data["x"])
        == config["train_bars"] - config["warmup"] - config["horizon"] + 1
        and len(data["valid_x"]) == config["validation_bars"] - config["horizon"]
        and len(data["y"][0]) == len(config["targets"])
    )
    spec = _spec(config)
    weights = fit(data["x"], data["y"], {**spec, "epochs": 1})
    inputs = [row + [SCALE] for row in data["x"]]
    model = dict(
        targets=config["targets"],
        normalization=data["normalization"],
        weights=weights,
    )
    points = []
    for epoch in range(1, spec["epochs"] + 1):
        if epoch > 1:
            hidden, output = weights["hidden"], weights["output"]
            first, second = _gradients(inputs, data["y"], hidden, output)
            _update(hidden, first, spec["rate"], len(inputs))
            _update(output, second, spec["rate"], len(inputs))
        train, _ = _metrics(model, data["x"], data["train_y"])
        validation, _ = _metrics(model, data["valid_x"], data["valid_y"])
        points.append(dict(epoch=epoch, train_loss=train, validation_loss=validation))
    return weights, points


def train(
    closes,
    *,
    train_bars,
    validation_bars,
    purge_bars,
    horizon=5,
    warmup=16,
    hidden_dim=8,
    epochs=20,
    seed=42,
    learning_rate="0.05",
    targets=TARGETS,
):
    """Fit one candidate. Reserve a subsequent, unseen period for strategy evaluation."""
    require(isinstance(targets, (list, tuple)))
    config = dict(
        train_bars=train_bars,
        validation_bars=validation_bars,
        purge_bars=purge_bars,
        horizon=horizon,
        warmup=warmup,
        hidden_dim=hidden_dim,
        epochs=epochs,
        seed=seed,
        learning_rate=learning_rate,
        targets=list(targets),
    )
    data = prepare(closes, config)
    return _assemble(config, data, fit(data["x"], data["y"], _spec(config)))


def _rows(matrix, n, m):
    require(isinstance(matrix, list) and len(matrix) == n)
    for row in matrix:
        require(isinstance(row, list) and len(row) == m)


def validate(model, *, expected_sha256=None, closes=None, history=None):
    """Check closed structure and bounds. Pass trusted digest and closes for provenance."""
    require(
        isinstance(model, dict)
        and set(model)
        == {
            *CONFIG,
            "schema",
            "architecture",
            "inputs",
            "data_sha256",
            "normalization",
            "weights",
            "metrics",
        }
    )
    config = {k: model[k] for k in CONFIG}
    check_config(config)
    check_digest(model["data_sha256"])
    require(
        model["architecture"] == ARCHITECTURE
        and model["schema"] == SCHEMA
        and model["inputs"] == _inputs(model["warmup"])
    )
    norm, weights, metrics = model["normalization"], model["weights"], model["metrics"]
    require(isinstance(norm, dict) and set(norm) == {"inputs", "targets"})
    require(isinstance(weights, dict) and set(weights) == {"hidden", "output"})
    heads, features, width = (
        len(model["targets"]),
        len(model["inputs"]),
        model["hidden_dim"],
    )
    for key, n in (("inputs", features), ("targets", heads)):
        _rows(norm[key], n, 2)
        for mean, sigma in norm[key]:
            integer(mean, -(10**24), 10**24)
            integer(sigma, 1, 10**24)
    for key, n, m in (("hidden", width, features + 1), ("output", heads, width + 1)):
        _rows(weights[key], n, m)
        for row in weights[key]:
            for value in row:
                integer(value, -2 * SCALE, 2 * SCALE)
    require(
        isinstance(metrics, dict)
        and set(metrics)
        == {
            "training_samples",
            "validation_samples",
            "training_huber_loss",
            "validation_huber_loss",
            "validation_mae",
        }
    )
    require(
        integer(metrics["training_samples"], 8, MAX_BARS)
        == model["train_bars"] - model["warmup"] + 1 - model["horizon"]
    )
    require(
        integer(metrics["validation_samples"], 4, MAX_BARS)
        == model["validation_bars"] - model["horizon"]
    )
    mae = metrics["validation_mae"]
    require(isinstance(mae, dict) and set(mae) == set(model["targets"]))
    for value in [
        metrics["training_huber_loss"],
        metrics["validation_huber_loss"],
        *mae.values(),
    ]:
        exact(value)
    if expected_sha256 is not None:
        require(digest(encode(model)) == check_digest(expected_sha256))
    if history is not None:
        require(type(history) is list and not history and closes is not None)
        prepared = prepare(closes, config)
        weights, points = fit_history(config, prepared)
        require(encode(_assemble(config, prepared, weights)) == encode(model))
        history.extend(points)
    elif closes is not None:
        require(encode(train(closes, **config)) == encode(model))
    return model


def model_digest(model):
    return digest(encode(validate(model)))


def predict(model, closes):
    """Use the latest warmup closed bars only. No lookahead, signal or execution rights."""
    validate(model)
    w = model["warmup"]
    require(isinstance(closes, (tuple, list)) and len(closes) >= w)
    x = _transform(_features(_prices(closes[-w:])), model["normalization"]["inputs"])
    return dict(
        zip(model["targets"], (_text(v) for v in _infer(model, x)), strict=True)
    )


def realized(closes):
    """One realized forward path, rounded exactly as the labels used for fitting."""
    require(isinstance(closes, (tuple, list)) and 2 <= len(closes) <= 65)
    return dict(zip(TARGETS, (_text(v) for v in _path(_prices(closes))), strict=True))
