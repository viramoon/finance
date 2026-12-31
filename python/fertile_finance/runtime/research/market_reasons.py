"""Shared public reason codes for owner-side preparation and read-only feedback."""

REASONS = {
    "catalog_missing": "历史标的目录未就绪",
    "unlisted": "该日期尚未上市、已退市或不在名录",
    "identity_conflict": "标的身份或版本不一致",
    "outside_lifecycle": "超出合约存续或可用历史范围",
    "ambiguous_source": "无法唯一确定行情口径",
    "basis_conflict": "价格或成交量口径不符",
    "insufficient_granularity": "可用行情粒度或深度不足",
    "permission": "缺少有效的研究或托管计算授权",
    "unconfigured": "所需行情尚未配置",
    "contract": "合约信息不一致",
    "as_of": "该研究时点尚不可见",
    "partial_coverage": "交易时段覆盖不完整",
    "no_observations": "未发现可用成交记录",
    "syncing": "等待归档或同步核验",
    "deferred": "等待采集资源或实时任务让行",
    "missing": "已登记待补交易日",
    "invalid": "数据核验未通过",
    "expired": "任务已过期",
    "limit": "请缩小研究范围或拆分任务",
}
