"""Lossless, private appendices and deterministic, bounded reading copies."""

from copy import deepcopy

from ..lab_files import encode, digest
from .data import require
from .forms import exhibit, identified, validated_exhibits, _private_view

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


def _paired_notice(pair):
    change = (
        pair.get("secondary_missing_change") if pair and pair.get("available") else None
    )
    if change == {"prior": "joint", "current": "field"}:
        rules = "对照轮按整行判断，本轮逐列判断。"
    elif change == {"prior": "field", "current": "joint"}:
        rules = "对照轮逐列判断，本轮按整行判断。"
    else:
        return ""
    return f"次源缺值规则已变。对已选中的有效记录，{rules}请核对信号覆盖，不能仅凭配对差异判断策略优劣。"


def paired_description(pair):
    text = (
        f"本轮减第 {pair['prior']} 轮，逐日扣费收益差的日均值。"
        "Bartlett HAC 近似 95% 区间，滞后 5 期。只比较主数据、时钟与验证日期一致的轮次。"
        + _paired_notice(pair)
    )
    skipped = [f"「{v['label']}」{v['reason']}" for v in pair["skipped"]]
    # Up to 58 unmatched labels of 96 characters each. Keep complete entries.
    # A byte-limited preview can still prepend its row/column counts.
    limit = 4096 - len("预览 32 / 32 行，5 / 5 列。")
    for n in range(len(skipped), -1, -1):
        note = " 未配对的方案有" + "、".join(skipped[:n]) + "。" if n else ""
        if n < len(skipped):
            note += f'另有 {len(skipped) - n} 项未列出，完整清单见 result.metrics["paired"]["skipped"]。'
        if len(text) + len(note) <= limit:
            return text + note
    return text


def notice(message, paired_note=""):
    return exhibit(
        kind="table",
        title="附表展示范围",
        description="完整计算已另存于原研究工作区。" + paired_note,
        columns=[("状态", "text")],
        rows=[[message]],
    )


def project(items, failures=(), *, condensed=False, curves=(), paired=None):
    """Build a bounded copy without rerunning the experiment or a user function."""
    views = []
    trimmed = []
    details = []
    if curves:
        details.append(
            exhibit(
                title="策略净值曲线取样",
                description="首尾和验证分界两侧保留。原工作区用 result.equity 读取全量，复盘后可按试验读取单条增强曲线。",
                kind="table",
                columns=[
                    ("方案", "text"),
                    ("原始点数", "count"),
                    ("摘要点数", "count"),
                    ("单条上限", "count"),
                ],
                rows=[
                    [v["label"], v["original"], v["displayed"], v["detail"]]
                    for v in curves
                ],
            )
        )
    used = len(encode(details))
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
    if len(views) < len(items) or any(trimmed) or failures or condensed or curves:
        while len(views) + len(details) >= VIEW_COUNT:
            views.pop()
            trimmed.pop()
        extra = " 已精简试验视图，完整记录见本地结果。" if condensed else ""
        views.extend(details)
        warning = _paired_notice(paired)
        if warning and any(warning in v["description"] for v in views):
            warning = ""
        views.append(
            notice(
                f"完整附表 {len(items)} 项，预览 {sum(trimmed)} 项，未展示 {len(items) - len(trimmed)} 项，生成失败 {len(failures)} 项。"
                "在本机用 result.appendix 读取原表，用 result.render 重建。" + extra,
                warning,
            )
        )
    stats = dict(
        total=len(items),
        trimmed=sum(trimmed),
        omitted=len(items) - len(trimmed),
        failures=list(failures),
        condensed=condensed,
        **({"curves": list(curves)} if curves else {}),
    )
    return validated_exhibits(views), stats


def _evidence(display, series):
    if len(encode(display)) <= EVIDENCE_BYTES:
        return display, False
    from ...domain.research_diagnostics import curve_sample

    # A nested result need not repeat LabTrial.curve. Keep the direct
    # backtest response unchanged and try the full arrays once before sampling.
    view = {
        **display,
        "models": list(display["models"]),
        "trials": [
            {
                **t,
                "result": {k: v for k, v in t["result"].items() if k != "equity_curve"},
            }
            for t in display["trials"]
        ],
    }
    if len(encode(view)) <= EVIDENCE_BYTES:
        return view, False
    series["trial_details"] = view["trials"]
    series["model_details"] = display["models"]
    view["trials"] = [dict(t) for t in view["trials"]]
    hashes = [digest(t["curve"]) for t in display["trials"]]
    boundary = display["data"].get(
        "validation_start_at", display["data"]["validation_start"]
    )

    def fits(limit):
        for i, trial in enumerate(view["trials"]):
            curve = display["trials"][i]["curve"]
            trial["curve"] = curve_sample(curve, boundary, limit)
            if len(curve) > limit:
                trial["curve_digest"] = hashes[i]
            else:
                trial.pop("curve_digest", None)
        return len(encode(view)) <= EVIDENCE_BYTES

    # The trial count, decimal widths and network configurations vary. Fit
    # well within a page by measuring actual bytes, not a fixed 120-row table.
    left, right = 4, 1500
    if not fits(left) and view["models"]:
        from .model_evidence import without_series

        # Keep every identity and role before considering a smaller trial set.
        view["models"] = [without_series(m) for m in view["models"]]
    while not fits(left):
        if view["models"]:
            view["models"].pop()
        elif view["trials"]:
            view["trials"].pop()
        else:
            raise ValueError("oversized research sample")
    while left < right:
        mid = (left + right + 1) // 2
        if fits(mid):
            left = mid
        else:
            right = mid - 1
    fits(left)
    return view, True


def _resolution(display, view):
    sizes = []
    for i, trial in enumerate(display["trials"]):
        result = trial["result"]
        full = result["training_periods"] + result["validation_periods"] + 1
        shown = len(view["trials"][i]["curve"]) if i < len(view["trials"]) else 0
        if full > shown:
            sizes.append(
                dict(
                    label=trial["label"],
                    original=full,
                    displayed=shown,
                    detail=len(trial["curve"]),
                )
            )
    return sizes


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
    display = {
        **display,
        "models": [identified("model_artifact", m) for m in display["models"]],
    }
    view, condensed = _evidence(display, series)
    paired = metrics.get("paired")
    warning = _paired_notice(paired)
    pending = notice("附表尚未生成。如需重建，请在原工作区重开结果。", warning)
    saved = ledger.finish(key, {**view, "exhibits": [pending]}, metrics, series=series)
    complete = []
    stats: dict
    failures = []
    sizes = _resolution(display, view)
    if any("curve_digest" in t for t in view["trials"]):
        from .curves import seal

        try:
            seal(ledger, display, view)
        except Exception:
            failures.append(dict(source="curve", index=0))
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
        views, stats = project(
            complete, failures, condensed=condensed, curves=sizes, paired=paired
        )
    except Exception:
        failures.append(dict(source="preview", index=0))
        views = [notice("附表预览失败。可从原工作区的完整附表重建。", warning)]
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
    try:
        saved = ledger.present(key, saved["digest"], views, extra, stats)
    except OSError:
        # The calculation was committed already. Keep it accessible even
        # when the optional reading copy cannot be attached (e.g. disk full).
        stats["failures"].append(dict(source="attachment", index=0))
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
