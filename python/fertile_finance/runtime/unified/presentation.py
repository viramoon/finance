"""Lossless, private appendices and deterministic, bounded reading copies."""

from copy import deepcopy

from ..lab_files import encode
from .data import require
from .forms import exhibit, validated_exhibits, _private_view

# Leave space on the 3 MiB page for the study, review, input pins and active
# models. The full numeric result is stored separately from this projection.
VIEW_BYTES = 768 * 1024
VIEW_COUNT = 24
EVIDENCE_BYTES = 1536 * 1024


def _collect(make):
    token = _private_view.set(True)
    try:
        raw = make()
        items = raw if isinstance(raw, (list, tuple)) else [raw]
        return [
            exhibit(**{**v, "columns": [(c["name"], c["unit"]) for c in v["columns"]]})
            for v in items
        ]
    finally:
        _private_view.reset(token)


def _preview(item, n):
    wide = len(item["columns"]) > 10
    long = len(item["rows"]) > n
    if not (long or wide):
        return item
    rows = item["rows"]
    sample = long and item["kind"] in ("bar", "line") and n > 1
    if long:
        rows = (
            [rows[j * (len(rows) - 1) // (n - 1)] for j in range(n)]
            if sample
            else rows[:n]
        )
    prefix = f"预览 {len(rows)} / {len(item['rows'])} 行，{min(len(item['columns']), 10)} / {len(item['columns'])} 列。"
    if sample:
        prefix += "按序等距取样。"
    return {
        **item,
        "description": (prefix + item["description"])[:4096],
        "columns": item["columns"][:10],
        "rows": [r[:10] for r in rows],
    }


def notice(message):
    return exhibit(
        kind="table",
        title="附表展示范围",
        description="完整计算已另存于原研究工作区。",
        columns=[("状态", "text")],
        rows=[[message]],
    )


def project(items, failures=(), *, condensed=False):
    """Build a bounded copy without rerunning the experiment or a user function."""
    views = []
    trimmed = []
    used = 0
    for block in items:
        if len(views) == VIEW_COUNT:
            break
        n = min(120, len(block["rows"]))
        while n:
            piece = _preview(block, n)
            size = len(encode(piece)) + 1
            if used + size <= VIEW_BYTES - 2048:
                views.append(piece)
                trimmed.append(piece is not block)
                used += size
                break
            n //= 2
    if len(views) < len(items) or any(trimmed) or failures or condensed:
        if len(views) == VIEW_COUNT:
            views.pop()
            trimmed.pop()
        extra = " 已精简试验视图，完整记录见本地结果。" if condensed else ""
        views.append(
            notice(
                f"完整附表 {len(items)} 项，预览 {sum(trimmed)} 项，未展示 {len(items) - len(trimmed)} 项，生成失败 {len(failures)} 项。"
                "在本机用 result.appendix 读取原表，用 result.render 重建。" + extra
            )
        )
    stats = dict(
        total=len(items),
        trimmed=sum(trimmed),
        omitted=len(items) - len(trimmed),
        failures=list(failures),
        condensed=condensed,
    )
    return validated_exhibits(views), stats


def _evidence(display, series):
    if len(encode(display)) <= EVIDENCE_BYTES:
        return display, False
    # A collection of full 1500-point curves can exceed a page. Save the
    # original trial/model summaries privately before reducing the view.
    from ...domain.research_diagnostics import thin

    series["trial_details"] = display["trials"]
    series["model_details"] = display["models"]
    view = deepcopy(display)
    for limit in (600, 250, 100, 30, 5):
        for trial, original in zip(view["trials"], display["trials"], strict=True):
            curve = original["curve"]
            selected = thin(curve, limit)
            boundary = display["data"].get(
                "validation_start_at", display["data"]["validation_start"]
            )
            for point in curve:
                if point.get("at", point["date"]) == boundary and point not in selected:
                    selected.append(point)
                    selected.sort(key=lambda p: p.get("at", p["date"]))
                    break
            trial["curve"] = selected
            if "equity_curve" in trial["result"]:
                trial["result"]["equity_curve"] = selected
        if len(encode(view)) <= EVIDENCE_BYTES:
            return view, True
    # Only extreme network configurations can still exceed this budget.
    while view["trials"] and len(encode(view)) > EVIDENCE_BYTES:
        view["trials"].pop()
    while view["models"] and len(encode(view)) > EVIDENCE_BYTES:
        view["models"].pop()
    return view, True


def finish(
    ledger,
    key,
    display,
    metrics,
    series,
    *,
    builtins=(),
    callbacks=(),
    intermediate=None,
):
    """Commit the calculation first. Even an interrupted renderer leaves a reviewable round."""
    view, condensed = _evidence(display, series)
    pending = notice("附表尚未生成。如需重建，请在原工作区重开结果。")
    saved = ledger.finish(key, {**view, "exhibits": [pending]}, metrics, series=series)
    complete = []
    failures = []
    for source, functions in (("custom", callbacks), ("standard", builtins)):
        for i, fn in enumerate(functions):
            try:
                if source == "custom":
                    complete.extend(render(fn, metrics, series, intermediate))
                else:
                    complete.extend(_collect(fn))
            except Exception:
                # A traceback or exception string may contain raw data or private paths.
                failures.append(dict(source=source, index=i))
    try:
        views, stats = project(complete, failures, condensed=condensed)
    except Exception:
        failures.append(dict(source="preview", index=0))
        views = [notice("附表预览失败。可从原工作区的完整附表重建。")]
        stats = dict(
            total=len(complete),
            trimmed=0,
            omitted=len(complete),
            failures=failures,
            condensed=condensed,
        )
    # If all views already fit and none were user-defined the saved reading
    # copy is also the full set. Do not duplicate it in every private result.
    extra = complete if callbacks or stats["omitted"] or stats["trimmed"] else []
    saved = ledger.present(key, saved["digest"], views, extra, stats)
    if extra:
        series["appendices"] = extra
    metrics["presentation"] = stats
    return saved


def render(callback, metrics, series, intermediate=None):
    return _collect(
        lambda: callback(
            deepcopy(metrics), deepcopy({**series, "intermediate": intermediate})
        )
    )


def appendix(result, index, *, offset=0, limit=None):
    tables = result.series.get("appendices", result.round["exhibits"])
    require(
        type(index) is int
        and 0 <= index < len(tables)
        and type(offset) is int
        and offset >= 0
        and (limit is None or type(limit) is int and limit > 0),
        "invalid private appendix range",
    )
    table = tables[index]
    return deepcopy(
        {
            **table,
            "rows": table["rows"][offset : None if limit is None else offset + limit],
        }
    )
