"""Apply prespecified forecast roles to daily positions without creating a strategy."""

from decimal import localcontext
from statistics import mean

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.research_diagnostics import describe_trace, paired_returns, thin
from ...domain.strategy_lab import Adjustment, _text, evaluate
from .data import require
from .forms import config, exhibit
from .models import _validate_output, adjustment

LABELS = {"daily": "每日开仓", "forecast": "网络调仓", "baseline": "均值调仓"}


def prespecify(effects, targets, horizon, cost_bps, percent, stop_loss):
    if effects is None:
        require(
            (cost_bps, percent, stop_loss) == ("5", "1", "0"),
            "declare effects to use strategy controls",
        )
        return None
    require(
        isinstance(effects, dict) and bool(effects) and set(effects) <= set(targets),
        "effects must map declared forecasts to risk or score controls",
    )
    specs = [
        _validate_output(name, effects[name], horizon)
        for name in targets
        if name in effects
    ]
    require(
        all(s["role"] != "feature" for s in specs),
        "use a named factor for feature combinations",
    )
    return dict(
        roles=specs,
        settings=config(
            weights=["1"], cost_bps=cost_bps, percent=percent, stop_loss=stop_loss
        ),
    )


def _mask(roles, paths, kind, i):
    if kind == "daily":
        return Adjustment()
    return adjustment(
        roles, {k: seq[i][kind] for k, seq in paths.items() if k != "effects"}
    )


def impact(spec, annual, sessions, n, paths):
    """Use all priced next sessions after selection, independently of the label horizon."""
    bars = [
        {
            **{k: r[k] for k in ("date", "open", "high", "low", "close")},
            "factors": {"daily-entry": "1"},
        }
        for _, _, r in sessions
    ]
    detail = {}
    summary = dict(
        **spec,
        periods=len(bars) - 1 - n,
        start=bars[n + 1]["date"],
        end=bars[-1]["date"],
    )
    with localcontext(RESEARCH_CONTEXT):
        for kind in LABELS:
            series = [
                _mask(spec["roles"], paths, kind, i) for i in range(len(bars) - n)
            ]
            # A return score replaces the default always-on score, without
            # changing the gross potential exposure of the daily control.
            score = kind != "daily" and any(s["role"] == "score" for s in spec["roles"])
            cfg = {**spec["settings"], "weights": ["0" if score else "1"]}
            trace = []
            run = evaluate(
                bars,
                cfg,
                annual_periods=annual,
                validation_split=n,
                trace=trace,
                adjustments=[Adjustment(permitted=False)] * n + series,
            )
            days = trace[n:]
            flags = series[:-1]
            info, path = describe_trace(trace, n)
            records = []
            for i, (t, a, point) in enumerate(zip(days, flags, path, strict=True)):
                records.append(
                    dict(
                        **point,
                        signal_date=bars[i + n]["date"],
                        net_return=_text(t.change),
                        funded=t.funded,
                        stopped=t.stopped,
                        exposure=_text(t.exposure),
                        permitted=a.permitted,
                        scale=_text(a.risk_scale),
                        score_delta=_text(a.score_delta),
                    )
                )
            detail[kind] = records
            summary[kind] = {
                **run["validation_metrics"],
                "stops": info["stops"],
                "segments": info["segments"],
                "risk_filter": sum(not a.permitted for a in flags),
                "risk_cap": sum(
                    a.risk_scale < 1 and t.funded
                    for a, t in zip(flags, days, strict=True)
                ),
                "mean_exposure": _text(mean(t.exposure for t in days)),
                "funnel": info["funnel"],
                "status": "traded" if any(t.funded for t in days) else "cash_only",
            }
        summary["cash"] = dict(
            status="cash_control",
            trades=0,
            annual_return="0",
            total_return="0",
            max_drawdown="0",
            p95_drawdown="0",
            sharpe=None,
            risk_cap=0,
            risk_filter=0,
            mean_exposure="0",
        )
        summary["paired"] = {
            f"{left}_minus_{right}": paired_returns(detail[left], detail[right])
            for left, right in (
                ("forecast", "daily"),
                ("baseline", "daily"),
                ("forecast", "baseline"),
            )
        }
    return summary, detail


def compare_effects(ledger, summary, paths):
    paired = summary.get("paired")
    if not paired or not paired.get("available"):
        return
    _, key = ledger.retained(paired["prior"])
    previous = ledger.series(key).get("effects")
    if previous:
        paired["effects"] = {
            name: paired_returns(paths["effects"][name], previous[name])
            for name in LABELS
        }


def views(summary, paths):
    e = summary["effects"]
    cfg = e["settings"]
    note = "、".join(f"{s['name']} → {s['role']} {s['limit']}" for s in e["roles"])
    empty = [label for k, label in LABELS.items() if e[k]["status"] == "cash_only"]
    warning = (
        "、".join(empty)
        + "无交易，全程持有现金。收益差仅反映现金对照，无法证明预测有效。"
        if empty
        else ""
    )
    items = [
        exhibit(
            title="预测用于调仓后的结果",
            description=(
                f"{warning}次日开盘至收盘，共 {e['periods']} 个有成交价格的交易日。单边成本 {cfg['cost_bps']} 基点，"
                f"初始仓位比例 {cfg['percent']}，单次止损比例 {cfg['stop_loss']}。{note}。"
                "使用全部有次日行情的信号，即使多日预测尚未到期。限仓只计实际入场日，否决计风险条件拒绝的天数。"
            ),
            kind="table",
            columns=[
                ("方案", "text"),
                ("收益", "percent"),
                ("年化", "percent"),
                ("夏普", "decimal"),
                ("最大回撤", "percent"),
                ("P95 回撤", "percent"),
                ("入场", "count"),
                ("限仓", "count"),
                ("否决", "count"),
                ("平均仓位", "percent"),
            ],
            rows=[
                [
                    label + ("（无交易）" if v["status"] == "cash_only" else ""),
                    v["total_return"],
                    v["annual_return"],
                    v["sharpe"],
                    v["max_drawdown"],
                    v["p95_drawdown"],
                    v["trades"],
                    v["risk_cap"],
                    v["risk_filter"],
                    v["mean_exposure"],
                ]
                for k, label in {**LABELS, "cash": "持有现金"}.items()
                for v in [e[k]]
            ],
        ),
        exhibit(
            title="调仓后累计净收益",
            description="三个方案共用可交易日期、基础仓位和费用假设，均从选模结束后的第一个信号起算。曲线等距抽样。",
            kind="line",
            columns=[("结算日", "date")] + [(v, "percent") for v in LABELS.values()],
            rows=thin(
                [
                    [record[0]["date"], *[p["total_return"] for p in record]]
                    for record in zip(
                        *(paths["effects"][k] for k in LABELS), strict=True
                    )
                ]
            ),
        ),
        exhibit(
            title="调仓后日均净收益差",
            description="同日配对，前者减后者。Bartlett HAC 近似 95% 区间，未做多重比较校正。",
            kind="table",
            columns=[
                ("方案", "text"),
                ("对照", "text"),
                ("日均差", "percent"),
                ("下限", "percent"),
                ("上限", "percent"),
            ],
            rows=[
                [LABELS[a], LABELS[b], v["mean"], v["low"], v["high"]]
                for name, v in e["paired"].items()
                for a, b in [name.split("_minus_")]
            ],
        ),
    ]

    pair = summary.get("paired")
    if pair and pair.get("effects"):
        items.append(
            exhibit(
                title="调仓假设的跨轮差异",
                description=f"本轮减第 {pair['prior']} 轮。日均净差按同一成交日期配对，区间为 Bartlett HAC 近似 95%。",
                kind="table",
                columns=[
                    ("方案", "text"),
                    ("日均净差", "percent"),
                    ("下限", "percent"),
                    ("上限", "percent"),
                    ("本轮独有", "count"),
                    ("上轮独有", "count"),
                ],
                rows=[
                    [
                        label,
                        d["mean"],
                        d["low"],
                        d["high"],
                        d["entries"]["current_only"]["count"],
                        d["entries"]["prior_only"]["count"],
                    ]
                    for k, label in LABELS.items()
                    for d in [pair["effects"][k]]
                ],
            )
        )
    return items
