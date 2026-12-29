"""Generate an isolated development workspace for end-to-end UI and SDK tests."""

from decimal import Decimal
import os
from pathlib import Path
import sys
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
        cross_device=True,
        hosted_colab=False,
        display_allowed=False,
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


if __name__ == "__main__":
    demo(Path(sys.argv[1]))
