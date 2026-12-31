"""Read-only local checks on the archived validation clock, never on returns."""

from collections import Counter
from dataclasses import dataclass, field
from itertools import islice, pairwise

from ...data_layer.research_drive_snapshot import SnapshotLicenseGateError
from ..lab_files import digest, locked
from . import declarations
from .data import INPUT_ERRORS, SourceUnavailable, parse_utc
from .ledger import _head, _read, _round, round_source

_SCOPE = (
    "本机同题先前轮次及明确指定的更早同源轮次。按信号与结算或到期时点"
    "核对验证日历，含未评分、未成交的时段。未见不代表独立。"
)


class _Unavailable(Exception):
    pass


_ERRORS = (_Unavailable, *INPUT_ERRORS)


def _reason(exc):
    # Input and archive exceptions can contain private paths or source identifiers.
    if isinstance(exc, declarations.MissingFunction):
        return "local_function"
    if isinstance(exc, SnapshotLicenseGateError):
        return "permission_denied"
    if isinstance(exc, SourceUnavailable):
        return "source_unavailable"
    return str(exc) if isinstance(exc, _Unavailable) else "unverifiable"


def _need(ok, reason="incomplete_path"):
    if not ok:
        raise _Unavailable(reason)


def _nodes(study):
    # Snapshot only the head. All referenced objects are immutable and hash checked.
    with locked(study.workspace.root):
        return _head(study._ledger.folder)["rounds"]


def _dates(row, metrics, series):
    data = row["data"]
    trial = row["trials"][0]["result"]
    split, periods = trial["training_periods"], trial["validation_periods"]
    paths = series.get("daily")
    _need(paths and len(paths) == len(row["trials"]), "missing_path")
    _need(periods > 0 and all(len(p) == periods for p in paths))
    clock = [paths[0][0].get("signal_date"), *(p["date"] for p in paths[0])]
    _need(all(isinstance(d, str) and d for d in clock))
    _need(all(a < b for a, b in pairwise(clock)))
    _need(
        all(
            p.get("signal_date") == clock[i] and p["date"] == clock[i + 1]
            for path in paths
            for i, p in enumerate(path)
        )
    )
    _need(
        clock[1] == data.get("validation_start_at", data["validation_start"])
        and clock[-1] == data.get("end_at", data["end"])
        and clock[0] == data.get("first_signal", clock[0])
        and split == metrics.get("training_signals", split)
        and periods == metrics.get("validation_periods", periods)
    )
    if "dates" in series:
        _need(series["dates"][split:] == clock)
    return clock


def _scored(clock, horizons, series):
    """Require actual horizon evidence, even when the signal was missing."""
    result = {}
    for key, stats in horizons.items():
        h = int(key)
        _need(h > 0 and str(h) == key)
        result[h] = None
        points = series.get(f"labels_{h}")
        size = max(0, len(clock) - h)
        if (
            not isinstance(points, list)
            or stats.get("signals") != len(clock)
            or stats.get("count") != len(points)
            or stats.get("missing_labels") != size - len(points)
            or stats.get("unpriced_tail") != min(len(clock), h)
        ):
            continue
        # Verify each scored label against its actual maturity. Missing scores do
        # not make the underlying validation dates new observations.
        # Consuming one iterator checks order and uniqueness in a single pass.
        windows = zip(clock, islice(clock, h, None))
        if all((p.get("signal"), p.get("exit")) in windows for p in points):
            result[h] = len(points)
    return result


@dataclass
class _Calendar:
    row: dict
    metrics: dict
    source: dict
    dates: list
    scored: dict


def _validation_round(study, nodes, number, expected):
    _need(type(number) is int and 1 <= number <= len(nodes), "unknown_round")
    node = nodes[number - 1]
    ledger = study._ledger
    row = _round(ledger.folder, node)
    _need(
        row["number"] == number
        and row["parent"] == (nodes[number - 2]["digest"] if number > 1 else None)
        and expected == row["digest"]
        and (row["verdict"] != "pending" or number == len(nodes)),
        "changed_round",
    )
    _need(row["verdict"] != "aborted", "aborted")
    _need("received" not in node, "received")
    _need(not row["data"].get("observations_only"), "observations_only")
    return node, row


def _calendar(study, nodes, number, expected, *, against=None, folds=False):
    node, row = _validation_round(study, nodes, number, expected)
    ledger = study._ledger
    _need(row["trials"], "no_validation")
    if against is not None:
        _need(
            parse_utc(row["registered_at"]) < parse_utc(against.row["registered_at"]),
            "not_earlier",
        )
    query = round_source(study.workspace.transport, ledger.folder, node, row)
    source = query.pin()
    # The same primary release can be projected or sliced differently.
    del source["start"], source["end"], source["fields"]
    if against is not None:
        _need(source["version"] == against.source["version"], "different_source")
        _need(
            all(source[k] == against.source[k] for k in ("clock", "as_of")),
            "different_clock",
        )
        _need(source == against.source, "different_source")
    outcome = _read(ledger.folder, node["outcome"])
    metrics = _read(ledger.folder, outcome["metrics"])
    if folds:
        _need(metrics.get("walk_forward"), "no_folds")
    _need(outcome.get("series"), "missing_path")
    series = ledger.series(outcome["series"])
    clock = _dates(row, metrics, series)
    scored = {} if folds else _scored(clock, metrics.get("horizons", {}), series)
    return _Calendar(row, metrics, source, clock, scored)


@dataclass
class _Windows:
    lag: int
    checked: int = 0
    total: int = 0
    unique: set = field(default_factory=set)
    excluded: Counter = field(default_factory=Counter)

    def include(self, prior):
        self.checked += 1
        self.total += len(prior) - self.lag
        self.unique.update(zip(prior, islice(prior, self.lag, None)))

    def summary(self, dates, excluded):
        excluded = excluded + self.excluded
        if self.checked:
            status = "partial" if excluded else "checked"
        else:
            status = "unavailable" if excluded else "no_history"
        current = len(dates) - self.lag
        seen = sum(
            pair in self.unique for pair in zip(dates, islice(dates, self.lag, None))
        )
        return dict(
            status=status,
            checked=self.checked,
            excluded=dict(excluded),
            current=current,
            seen=seen if status == "checked" or seen else None,
            unseen=current - seen if status == "checked" else None,
            prior_total=self.total if self.checked else None,
            prior_unique=len(self.unique) if self.checked else None,
        )


def overlap(result, others):
    study = result.study
    workspace = study.workspace
    try:
        nodes = _nodes(study)
        number = result.round["number"]
        current = _calendar(study, nodes, number, result.round["digest"])
    except _ERRORS as exc:
        return dict(
            status="unavailable",
            reason=_reason(exc),
            checked=0,
            excluded={},
            sessions=None,
            horizons={},
            scope=_SCOPE,
        )

    sessions = _Windows(1)
    horizons = {
        h: _Windows(h)
        for h, scored in current.scored.items()
        if scored is not None and h < len(current.dates)
    }
    excluded = Counter()
    snapshots = {study.id: (study, nodes)}
    checked = set()

    def include(owner, n, expected):
        key = owner.workspace.root, owner.id, n
        if key in checked:
            return
        checked.add(key)
        _need(owner.workspace.root == workspace.root, "different_workspace")
        _need(owner.id != study.id or n < number, "not_earlier")
        if owner.id not in snapshots:
            prior = workspace.study(owner.id)
            snapshots[owner.id] = prior, _nodes(prior)
        earlier = _calendar(*snapshots[owner.id], n, expected, against=current)
        sessions.include(earlier.dates)
        for h, windows in horizons.items():
            if h not in earlier.scored:
                windows.excluded["no_horizon"] += 1
            elif earlier.scored[h] is None:
                windows.excluded["incomplete_horizon"] += 1
            elif len(earlier.dates) <= h:
                windows.excluded["no_maturity"] += 1
            else:
                windows.include(earlier.dates)

    for n in range(1, number):
        try:
            include(study, n, nodes[n - 1]["digest"])
        except _ERRORS as exc:
            excluded[_reason(exc)] += 1
    for other in others:
        try:
            include(other.study, other.round["number"], other.round["digest"])
        except _ERRORS as exc:
            excluded[_reason(exc)] += 1

    calendar = sessions.summary(current.dates, excluded)
    windows = {}
    for h, scored in current.scored.items():
        if h not in horizons:
            reason = "incomplete_horizon" if scored is None else "no_maturity"
            windows[str(h)] = dict(status="unavailable", reason=reason)
        else:
            info = horizons[h].summary(current.dates, excluded)
            windows[str(h)] = dict(
                **info, scored=scored, missing=info["current"] - scored
            )
    return dict(
        status=calendar["status"],
        checked=calendar["checked"],
        excluded=calendar["excluded"],
        sessions=calendar,
        horizons=windows,
        scope=_SCOPE,
    )


def fold_capacity(result):
    try:
        saved = _calendar(
            result.study,
            _nodes(result.study),
            result.round["number"],
            result.round["digest"],
            folds=True,
        )
        folds = saved.metrics["walk_forward"]
        trials = saved.row["trials"]
        split = saved.metrics["training_signals"]
        starts = [f["training_periods"] - split for f in folds]
        _need(starts[0] == 0, "incomplete_folds")
        result_folds = []
        for fold, start, end in zip(
            folds, starts, [*starts[1:], len(saved.dates) - 1], strict=True
        ):
            _need(
                start < end
                and saved.dates[start + 1] == fold["start"]
                and saved.dates[end] == fold["end"],
                "incomplete_folds",
            )
            periods = end - start
            strategies = []
            for trial, value in zip(trials, fold["strategies"], strict=True):
                holding = trial.get("holding_bars")
                trades = value["trades"]
                _need(
                    type(holding) is int
                    and holding > 0
                    and trial["label"] == value["label"]
                    and type(trades) is int
                    and 0 <= trades <= periods
                    and (not trades or holding <= periods),
                    "incomplete_folds",
                )
                strategies.append(
                    dict(
                        label=value["label"],
                        trades=trades,
                        holding_bars=holding,
                        possible_starts=max(0, periods - holding + 1),
                        fits=holding <= periods,
                    )
                )
            result_folds.append(
                dict(
                    start=fold["start"],
                    end=fold["end"],
                    periods=periods,
                    strategies=strategies,
                )
            )
        return dict(status="checked", folds=result_folds)
    except _ERRORS as exc:
        return dict(status="unavailable", reason=_reason(exc), folds=[])


def _windows(steps, factors):
    """Trace the union of causal lookbacks for each raw input of this trial."""
    # Each Step requires *every* slot from i - lookback + 1 through i.
    # Consecutive windows compose by adding lags. Shared branches overlap
    # at i, so only their longest span matters. Forecast leaves have no
    # raw column here and must not be reported as missing market data.
    spans = dict.fromkeys(factors, 0)
    warmup = 0
    for step in reversed(steps):
        if step.id not in spans:
            continue
        lag = spans.pop(step.id)
        if step.needs:
            lag += step.lookback - 1
            warmup = max(warmup, lag)
            for dependency in step.needs:
                spans[dependency] = max(lag, spans.get(dependency, 0))
    _need(all("." in name for name in spans), "signal_mismatch")
    return spans, warmup


def _causes(steps, factors, prepared, missing):
    spans, warmup = _windows(steps, factors)
    sessions, sources, _ = prepared
    counts = dict(
        current_missing=0, lookback_missing=0, both_missing=0, warmup=0, unexplained=0
    )
    if not missing:
        return counts
    # Use the aligned, full source calendar, including observations before
    # the first validation signal. Only the nearest earlier gap can matter.
    last = {}
    for i, (_, _, bar) in enumerate(sessions):
        current = previous = False
        for column, lag in spans.items():
            if column in last and i - last[column] <= lag:
                previous = True
            if sources[column][i] is None:
                last[column] = i
                current = True
        if bar["date"] not in missing:
            continue
        if i < warmup:
            counts["warmup"] += 1
        elif current and previous:
            counts["both_missing"] += 1
        elif current:
            counts["current_missing"] += 1
        elif previous:
            counts["lookback_missing"] += 1
        else:
            counts["unexplained"] += 1
    _need(sum(counts.values()) == len(missing), "incomplete_path")
    return counts


def signal_gaps(result, label):
    """Inspect only the original validation path, without executing trades or searches."""
    try:
        study = result.study
        n = result.round["number"]
        node, row = _validation_round(study, _nodes(study), n, result.round["digest"])
        registration = declarations.read(study, n, False)
        plan = registration[2]
        _need(plan["schema"] == "research-idea.v1", "not_idea")
        _need(row["scope"] == digest(plan), "changed_round")
        ledger = study._ledger
        outcome = _read(ledger.folder, node["outcome"])
        metrics = _read(ledger.folder, outcome["metrics"])
        labels = metrics.get("labels")
        _need(labels, "no_validation")
        _need(isinstance(label, str) and labels.count(label) == 1, "unknown_label")
        _need(outcome.get("series"), "missing_path")
        series = ledger.series(outcome["series"])
        # A compact reading copy may omit trials. Keep the original trial order.
        trials = series.get("trial_details", row["trials"])
        _need(labels == [t["label"] for t in trials], "incomplete_path")
        _dates({**row, "trials": trials}, metrics, series)
        index = labels.index(label)
        path = series["daily"][index]
        _need(
            all(type(p.get("missing_signal")) is bool for p in path), "signal_mismatch"
        )
        missing = {p["signal_date"] for p in path if p["missing_signal"]}
        trial = trials[index]
        _need(
            trial["result"]["training_periods"] == metrics["training_signals"]
            and trial["result"]["validation_periods"] == len(path),
            "incomplete_path",
        )
        recorded = [metrics["trade_stats"][index].get("missing_signals")]
        if "missing_signals" in trial or plan["graph"]["evaluation"].get("sparse"):
            recorded.append(trial.get("missing_signals"))
        _need(
            all(type(value) is int and value == len(missing) for value in recorded),
            "signal_mismatch",
        )
        idea, prepared, rows, _ = result._rebuild(registration, series["dates"])
        if "factor_search" in metrics:
            _need(
                series["frozen_graph"]["steps"] == [step.spec() for step in idea.steps],
                "signal_mismatch",
            )
        evaluation = idea.evaluate
        # Built-in controls share the declared factor. Named trials may
        # reference any ordered subset of intermediate outputs.
        factors = next(
            (rule.factors for rule in evaluation.strategies if rule.label == label),
            (evaluation.factor,),
        )
        _need(list(factors) == [f["id"] for f in trial["factors"]], "signal_mismatch")
        by_date = {r["date"]: r["factors"] for r in rows}
        _need(
            all(
                any(by_date[p["signal_date"]][k] is None for k in factors)
                == p["missing_signal"]
                for p in path
            ),
            "signal_mismatch",
        )
        return dict(
            status="checked",
            label=label,
            checked=len(path),
            usable=len(path) - len(missing),
            missing=len(missing),
            **_causes(idea.steps, factors, prepared, missing),
        )
    except _ERRORS as exc:
        return dict(status="unavailable", reason=_reason(exc))
