"""Bounded views of the same full precision diagnostic series used by the researcher."""

from ...domain.research_diagnostics import thin
from .forms import exhibit

TARGETS = {
    "volatility": "实现波动",
    "drawdown": "最大回撤",
    "forecast_return": "累计收益",
}
SEGMENTS = {"overall": "全段", "first_half": "前半段", "second_half": "后半段"}


def exhibits(summary, paths):
    views = []

    def add(title, note, columns, rows, kind="table"):
        views.append(
            exhibit(
                title=title, description=note, kind=kind, columns=columns, rows=rows
            )
        )

    s, m, fit = summary, summary["model"], summary["fit"]
    cfg = s["chosen"]
    n = cfg["horizon"]
    add(
        "预测模型与用途",
        "选择段只用于选择参数。此处记录研究候选，不授予策略执行权限。",
        [("项目", "text"), ("内容", "text")],
        [
            ["版本", m["id"] + " @ " + m["version"]],
            ["模型摘要", m["digest"]],
            [
                "拟合方式",
                f"复用第 {summary['reused_round']} 轮固定模型"
                if summary.get("reused_round")
                else "按登记计划训练与选模",
            ],
            ["输入", "、".join(m["inputs"])],
            ["输出", "、".join(TARGETS[k] for k in cfg["targets"])],
            [
                "结构",
                f"{m['architecture']}，候选宽度 {', '.join(map(str, s['candidates']))}，选定 {cfg['hidden_dim']}",
            ],
            [
                "训练参数",
                f"每次使用 {cfg['warmup']} 根收盘价，预测未来 {n} 期。训练 {cfg['epochs']} 轮，学习率 {cfg['learning_rate']}，随机种子 {cfg['seed']}",
            ],
            [
                "训练段",
                f"{s['train_start']} 至 {s['train_end']}，有效样本 {fit['training_samples']}，隔离 {cfg['purge_bars']} 期",
            ],
            [
                "选择段",
                f"{s['selection_start']} 至 {s['selection_end']}，有效样本 {fit['validation_samples']}",
            ],
            [
                "评分数据",
                f"{s['scoring_start']} 至 {s['scoring_end']}。复用这段数据探索会引入选择偏差。",
            ],
            [
                "入库时差",
                f"共 {s['observations']} 条，{s['recorded_late']} 条在收盘后入库。按公开时间回放时不代表当时已入库。",
            ],
            [
                "选择段 Huber 损失",
                f"{m['validation_loss']}，上限 {m['loss_limit']}，"
                + ("达到预设门槛" if m["meets_threshold"] else "未通过，仅供研究"),
            ],
        ],
    )
    if s.get("candidate_scores"):
        add(
            "模型宽度对照",
            "按选择段 Huber 损失从已登记候选中选取。同分时采用先登记者。后续评分段没有参与选择。",
            [
                ("隐藏层宽度", "count"),
                ("训练损失", "decimal"),
                ("选择损失", "decimal"),
                ("入选", "text"),
            ],
            [
                [
                    v["hidden_dim"],
                    v["training_loss"],
                    v["validation_loss"],
                    "是" if v["selected"] else "否",
                ]
                for v in s["candidate_scores"]
            ],
        )
    if s.get("diagnostics"):
        add(
            "模型解释口径",
            "损失按原始比例计算。输入关联、尺度和非线性可影响贡献值，不能据此推断因果效应。",
            [("证据", "text"), ("定义", "text")],
            [
                [
                    "逐轮损失",
                    "每轮更新权重后计算训练段和选择段 Huber 损失，阈值为一个百分点。选择段损失仅参与选模。",
                ],
                [
                    "输入贡献",
                    "在独立评分段将该输入替换为训练均值，取各输出平均绝对误差的增量。正值表示替换后误差增大。",
                ],
                [
                    "校准分组",
                    "仅用评分段已到期样本，按各输出预测值从低到高分组，相同预测不拆分。预测均值和实测均值保留原单位。",
                ],
            ],
        )
    for key, metrics in s["targets"].items():
        name = TARGETS[key]
        add(
            f"{name}预测误差",
            f"基准取最近 {s['baseline_window']} 个已知同期限结果的均值。预测与标签以比例表示，波动为简单收益平方和的平方根，未经年化。共 {metrics['signals']} 个信号，末尾 {metrics['unpriced_tail']} 个未到期。"
            "MAE 为平均绝对误差，RMSE 为均方根误差。偏差为预测减实测。",
            [
                ("区间", "text"),
                ("首日", "date"),
                ("末日", "date"),
                ("样本", "count"),
                ("网络 MAE", "percent"),
                ("基准 MAE", "percent"),
                ("网络 RMSE", "percent"),
                ("基准 RMSE", "percent"),
                ("网络偏差", "percent"),
                ("秩 IC", "decimal"),
            ],
            [
                [
                    label,
                    v["start"],
                    v["end"],
                    v["count"],
                    v["forecast"]["mae"],
                    v["baseline"]["mae"],
                    v["forecast"]["rmse"],
                    v["baseline"]["rmse"],
                    v["forecast"]["bias"],
                    v["forecast"]["rank_ic"],
                ]
                for k, label in SEGMENTS.items()
                for v in [metrics[k]]
            ],
        )
        add(
            f"{name}同日误差差值",
            "网络绝对误差减基准绝对误差。负值表示网络误差更小。按信号日配对，Bartlett HAC 近似 95% 区间，未校正重复筛选。胜率仅计严格更优。",
            [
                ("区间", "text"),
                ("平均差", "percent"),
                ("下限", "percent"),
                ("上限", "percent"),
                ("滞后", "count"),
                ("胜率", "percent"),
                ("持平", "count"),
            ],
            [
                [
                    label,
                    c["mean"],
                    c["low"],
                    c["high"],
                    c["lag"],
                    metrics[k]["win_rate"],
                    metrics[k]["ties"],
                ]
                for k, label in SEGMENTS.items()
                for c in [metrics[k]["mae_difference"]]
            ],
        )
        path = paths[key]
        add(
            f"{name}预测与实测",
            "按信号日对齐。曲线最多展示 120 个等距样本，统计使用全部已到期信号。",
            [
                ("信号日期", "date"),
                ("网络", "percent"),
                ("基准", "percent"),
                ("实测", "percent"),
            ],
            [
                [r["signal"], r["forecast"], r["baseline"], r["actual"]]
                for r in thin(path[:-n])
            ],
            "line",
        )
        rolling = [r for r in path if r["trailing_mae_difference"] is not None]
        if rolling:
            add(
                f"{name}近 30 期误差差值",
                "按结果确认日对齐。低于零表示网络最近 30 期平均误差更小。曲线等距抽样。",
                [("到期日", "date"), ("网络减基准", "percent")],
                [[r["exit"], r["trailing_mae_difference"]] for r in thin(rolling)],
                "line",
            )
    paired = summary.get("paired")
    if paired and paired.get("available"):
        add(
            "与上轮的同日误差对比",
            f"本轮绝对误差减第 {paired['prior']} 轮绝对误差。负值表示改善。使用相同的输入、分界、信号日期、标签和基准，区间未校正重复研究。",
            [
                ("指标", "text"),
                ("区间", "text"),
                ("样本数", "count"),
                ("平均差", "percent"),
                ("下限", "percent"),
                ("上限", "percent"),
            ],
            [
                [TARGETS[name], title, e["count"], e["mean"], e["low"], e["high"]]
                for name, value in paired["targets"].items()
                for k, title in SEGMENTS.items()
                for e in [value[k]["mae_difference"]]
            ],
        )
    elif paired:
        add(
            "跨轮比较不可用",
            "保留原样本，不拼接不同实验。",
            [("原因", "text")],
            [[paired["reason"]]],
        )
    return views
