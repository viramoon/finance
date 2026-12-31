"""Generate an isolated development workspace for end-to-end UI and SDK tests."""

from decimal import Decimal
import os
from pathlib import Path
from time import time_ns

from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    LicensePolicy,
)
from fertile_finance.runtime.lab_files import store
from fertile_finance.runtime.unified import (
    Evaluation,
    Idea,
    Source,
    Step,
    Workspace,
    config,
    issue,
)
from fertile_finance.runtime.unified.data import DAY, day_ns, utc

START = day_ns("2021-01-01")


def seed(
    root,
    *,
    n=362,
    frequency="1d",
    mutate=None,
    version="1",
    quality="verified",
    review="approved",
    domain="synthetic/asset",
    instrument="SYNTH",
    clock_delay=0,
    offset=0,
    topics=(),
    display_allowed=False,
    cross_device=True,
):
    pub = DriveResearchSnapshotPublisher(
        dev_transport=LocalDirectoryTransport(root / "dev"),
        holdout_transport=LocalDirectoryTransport(root / "isolated"),
        state_dir=root / "state",
        prefer_parquet=False,
        max_rows_per_partition=100,
    )
    stamp = time_ns()
    lic = LicensePolicy(
        license_id="synthetic-development",
        cross_device=cross_device,
        hosted_colab=False,
        display_allowed=display_allowed,
        derive_allowed=True,
        expires_at_ns=stamp + DAY,
    )
    rows = []
    for i in range(n):
        t = START + (i + 1) * DAY - 1 + offset
        base = Decimal(200 + i % 21 + i * i % 13)
        change = Decimal((i * 17 % 23) - 11) / 10
        rows.append(
            dict(
                instrument_id=instrument,
                listing_root=instrument,
                timezone="UTC",
                calendar="24x7",
                adjustment_basis="unadjusted",
                corporate_action_revision="first",
                exchange_ts_ns=t,
                first_available_ts_ns=t,
                recorded_ts_ns=t + clock_delay,
                gap_status="bar",
                open_px=base,
                high_px=base + 2,
                low_px=base - 2,
                close_px=base + change,
                volume_qty=Decimal(100 + i * 29 % 31),
                amount_notional=None,
            )
        )
    if mutate:
        mutate(rows)
    return pub.publish_dataset(
        kind="dataset_bars",
        object_id=domain,
        version=version,
        source="synthetic",
        license_policy=lic,
        dev_cutoff_ns=stamp,
        rows=rows,
        frequency=frequency,
        export_target="local_worker",
        created_at_ns=stamp,
        quality_status=quality,
        review_state=review,
        topics=topics,
    )


def catalog(root):
    factor = "vol-poc-reversion-30-40"
    store(
        root,
        "catalog.json",
        {
            "schema": "strategy-lab.v1",
            "documents": [
                dict(
                    id="note",
                    version="1",
                    title="合成研究",
                    summary="测试材料",
                    body="均为合成数据。",
                    url="",
                )
            ],
            "factors": [
                dict(
                    id=factor,
                    version="1",
                    title="成交量锚",
                    summary="合成示例",
                    formula="双窗口平均",
                )
            ],
            "strategies": [
                dict(
                    id="anchor",
                    version="1",
                    title="均值回归",
                    summary="仅用于自动化测试",
                    factor_ids=[factor],
                    config=config(weights=["1"]),
                )
            ],
            "links": [
                {
                    "from": "strategy:anchor@1",
                    "to": "factor:" + factor + "@1",
                    "relation": "uses",
                    "anchor": "成交量锚",
                },
                {
                    "from": "document:note@1",
                    "to": "factor:" + factor + "@1",
                    "relation": "proposes",
                    "anchor": "依据",
                },
            ],
        },
    )


def source(**kwargs):
    return Source(
        **{
            **dict(
                domain="synthetic/asset",
                instrument="SYNTH",
                version="1",
                start="2021-01-01",
                end=utc(START + 362 * DAY - 1)[:10],
            ),
            **kwargs,
        }
    )


def momentum(h):
    return h["asset"].close[-1] / h["asset"].close[0] - 1


def idea(**kwargs):
    return Idea(
        **{
            **dict(
                id="momentum",
                title="动量反例",
                question="加速是否影响收益？",
                hypothesis="短期加速以后次日更强。",
                expected="次日分组应单调递增。",
                data={"asset": source()},
                documents=[{"id": "note", "version": "1"}],
                steps=[
                    Step("trend", momentum, ["asset.close"], 6, description="五天变动")
                ],
                evaluate=Evaluation("trend", annual_periods=365),
            ),
            **kwargs,
        }
    )


def demo(root):
    os.umask(0o077)
    root.mkdir(mode=0o700)
    seed(root)
    catalog(root)
    ws = Workspace(root)
    ws.bind(
        ws.query(
            "synthetic/asset",
            instrument="SYNTH",
            start=source().start,
            end=source().end,
        ),
        strategies=["anchor"],
        annual_periods=365,
    )
    result = ws.test(idea())
    result.review(
        verdict="revise",
        finding="样本仅用于流程验证。",
        counterexample="分组未必单调。",
        next_step="换用内置策略。",
        framework="首轮已核查步骤和结果。",
        data=issue("合成序列存在重复取值", "不宜解释真实收益", "仅用于回归测试"),
    )
    r = result.study.register(
        ws.active_query(),
        hypothesis="成交量过滤能降低回撤。",
        method="按同日复测。",
        change="使用内置规则。",
        expected="较低回撤。",
        annual_periods=365,
        trials=[
            ws.trial("anchor", label="基准", horizon_days=5),
            ws.trial(
                "anchor", label="半仓", config=config(weights=["1"], percent="0.5")
            ),
        ],
    )
    r.run()
    r.review(
        verdict="inconclusive",
        finding="不支持实盘判断。",
        counterexample="仅有合成行情。",
        next_step="优先检查数据。",
        framework="已核查复测。",
        data="已核查时间顺序和来源。",
    )
    print("Synthetic workspace ready")


def _sample(workspace, role, n, *, delay=0, minute=False, display_allowed=False):
    from fertile_finance.runtime.lab_files import digest
    from fertile_finance.runtime.unified.cleaning import publish_cleaning
    from fertile_finance.runtime.unified.data import MINUTE

    inputs = []

    def prepare(rows):
        for i, row in enumerate(rows):
            if minute:
                t = START + (i + 1) * MINUTE
                row.update(exchange_ts_ns=t, first_available_ts_ns=t, recorded_ts_ns=t)
            if role == "peer":
                row["close_px"] = row["open_px"] + Decimal((i * 11 + 5) % 21 - 10) / 10
            inputs.append(
                {k: str(v) if isinstance(v, Decimal) else v for k, v in row.items()}
            )
        assert all(r["low_px"] <= r["close_px"] <= r["high_px"] for r in rows)
        assert len({r["exchange_ts_ns"] for r in rows}) == len(rows)

    name = role.upper()
    domain = "synthetic/" + role
    seed(
        workspace.root,
        domain=domain,
        instrument=name,
        n=n,
        frequency="1m" if minute else "1d",
        mutate=prepare,
        clock_delay=delay,
        topics=("research-only",),
        display_allowed=display_allowed,
    )
    before = workspace.source(domain, name)
    publish_cleaning(
        workspace.transport,
        workspace.query(before).manifest,
        input_rows=len(inputs),
        excluded={},
        checks=["unique timestamps", "close within range"],
        input_sha256=digest(inputs),
    )
    return workspace.source(domain, name)


def _readings(metrics, series):
    from fertile_finance.runtime.unified import exhibit

    trial = series["daily"][0]
    return [
        exhibit(
            title=f"合成对照前 {n} 期",
            kind="table",
            description="仅作读取验证，查看净收益与累积区间。",
            columns=[("结算日", "date"), ("净收益", "percent")],
            rows=[[row["date"], row["net_return"]] for row in trial[:n]],
        )
        for n in (21, 121)
    ]


def _sparse(history):
    return None if history["asset"].volume[-1] % 7 == 0 else history["trend"][-1]


def _review(result):
    result.review(
        verdict="inconclusive",
        finding="合成流程已完成，不作投资判断。",
        counterexample="单一合成样本不足以支持结论。",
        next_step="独立复核方法和覆盖。",
        framework="已核查来源、时间和阅读范围。",
        data=issue("合成样本", "仅用于流程验收", "核对实际许可和交易时刻"),
    )
    assert result.metrics["presentation"]["failures"] == []


def extended(root):
    """Exercise actual private readers and local simulation with synthetic data only."""
    from dataclasses import replace
    from time import time
    from fertile_finance.runtime.research.data_request import MarketRequest
    from fertile_finance.runtime.unified import Search, expression, indicator, strategy
    from fertile_finance.runtime.unified.feedback import transfer
    from fertile_finance.runtime.unified.neural import simulate

    os.umask(0o077)
    root.mkdir(mode=0o700)
    catalog(root)
    ws = Workspace(root)
    src = _sample(ws, "asset", 1712, display_allowed=True)
    peer = _sample(ws, "peer", 1712)
    minute = _sample(ws, "minute", 210, minute=True)
    late = _sample(ws, "late", 120, delay=2 * DAY)
    ws.bind(src, strategies=["anchor"])
    # Local fixture progress only. No inbox or remote request is created.
    start = int(time())
    ticket = MarketRequest(
        "2024-01-02",
        "2024-01-04",
        [dict(instrument_id="etf:SYNTH:ARCX", frequency="1d")],
        start,
        start + 86400,
    )
    transfer(
        root,
        ticket,
        dict(
            request=ticket.key, state="pending", code="missing", required=3, verified=1
        ),
    )
    dense = idea(
        id="dense-research",
        title="多源窗口和持仓",
        question="相对变化是否指向后续风险？",
        hypothesis="次源的波动与主源有关。",
        expected="核对验证段波动相关与双边费用。",
        transfer_requests=(ticket.key,),
        data={"asset": src, "peer": peer},
        steps=[
            indicator("r", "return", "asset.close", period=7),
            indicator("other", "return", "peer.close", period=7),
            expression("gap", ("sub", "other", ("mul", "r", "0.5"))),
        ],
        evaluate=Evaluation(
            "gap",
            target="volatility",
            horizons=(2, 7, 13),
            holding_bars=3,
            strategies=tuple(
                strategy(f"rule-{n}", {"gap": "-1"}, holding_bars=n)
                for n in (2, 4, 7, 9, 13, 18)
            ),
            focus="rule-2",
            reports=(_readings,),
            factor_search=Search(
                {
                    "period.r": (2, 7, 13),
                    "parameter.gap.0": ("0.5", "1"),
                    "horizon": (2, 7, 13),
                },
                budget=8,
                seed=17,
                min_pairs=60,
            ),
            search=Search(
                {
                    "threshold": ("-0.01", "0", "0.01"),
                    "stop_loss": ("0", "0.02", "0.05"),
                },
                budget=8,
                seed=37,
                objective="total_return",
            ),
        ),
    )
    _review(ws.test(dense))
    move = idea(
        id="minute-research",
        title="稀疏分钟信号",
        data={"asset": minute},
        steps=[
            indicator("trend", "return", "asset.close", period=5),
            Step("selected", _sparse, ["trend", "asset.volume"]),
        ],
        evaluate=Evaluation(
            "selected",
            sparse=True,
            horizons=(2, 7, 37),
            holding_bars=3,
            target="adverse_excursion",
            validation_start="2021-01-01T02:05:00Z",
        ),
    )
    _review(ws.test(move))
    _review(
        ws.test(
            replace(
                move,
                id="late-observation",
                title="事后关联观察",
                data={"asset": late},
                steps=[indicator("trend", "return", "asset.close", period=5)],
                evaluate=Evaluation(
                    "trend", observations=True, horizons=(2, 7, 13), target="drawdown"
                ),
            )
        )
    )
    # The isolated controller simulation uses the real approved-candidate
    # checker, keeps the worker local and does not grant execution rights.
    job = ws.plan_neural(
        replace(src, end="2021-09-01"),
        id="network-explanation",
        title="合成训练解释",
        question="网络是否改善预测？",
        hypothesis="多输出有助于区分风险。",
        method="与历史均值比较。",
        change="首次试算。",
        expected="评分段误差更小。",
        venue="simulated_colab",
        target=("forecast_return", "volatility", "drawdown"),
        train_bars=120,
        validation_bars=30,
        horizon=3,
        purge_bars=3,
        epochs=8,
        hidden_dims=(3, 5),
    )
    simulate(ws, job.key, confirm_local_simulation=True)
    _review(ws.test_neural(job.key))
    print("Extended synthetic workspace ready")


if __name__ == "__main__":
    import argparse

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument(
        "--extended",
        action="store_true",
        help="include dense cross-source readings and isolated local neural simulation",
    )
    args = cli.parse_args()
    (extended if args.extended else demo)(args.root)
