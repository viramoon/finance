use super::{MAX_AT, types::*};
use regex::Regex;
use std::sync::LazyLock;

pub(super) fn alias(s: &str) -> bool {
    static ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9_-]{0,30}$").unwrap());
    static PRIVATE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^d?u[0-9]+$").unwrap());
    ID.is_match(s) && !PRIVATE.is_match(s)
}

pub(super) fn hash(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
}

pub(super) fn label(s: &str) -> bool {
    static PATTERN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9_./:+@ -]{0,78}$").unwrap());
    static PRIVATE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(^|[^A-Za-z])(D?U[0-9]{4,}|0x[0-9a-f]{40})($|[^A-Za-z])").unwrap()
    });
    PATTERN.is_match(s) && s.trim() == s && !PRIVATE.is_match(s)
}

fn currency(s: &str) -> bool {
    (2..=15).contains(&s.len())
        && s.as_bytes()[0].is_ascii_uppercase()
        && s.bytes()
            .all(|v| v.is_ascii_uppercase() || v.is_ascii_digit())
}

fn payment_unit(s: &str) -> bool {
    (1..=16).contains(&s.len()) && s.bytes().all(|v| v.is_ascii_alphanumeric()) && label(s)
}

fn asset(s: &str) -> bool {
    matches!(
        s,
        "stock" | "etf" | "option" | "future" | "forex" | "spot" | "perpetual" | "other"
    )
}
fn bucket(s: &str) -> bool {
    matches!(s, "net" | "long" | "short")
}
fn code(s: &str) -> bool {
    (1..=48).contains(&s.len()) && s.bytes().all(|v| v.is_ascii_lowercase() || v == b'_')
}
fn valid_time(t: i64) -> bool {
    (1..MAX_AT).contains(&t)
}

pub(super) fn summary(s: &AccountSummary) -> bool {
    let source = match s.source.as_str() {
        "ibkr" => {
            matches!(s.mode.as_str(), "live" | "paper")
                && matches!(s.account_type.as_str(), "cash" | "margin" | "unknown")
        }
        "binance_spot" | "binance_usdm" | "hyperliquid" | "hyperliquid_spot" => {
            s.mode == "live"
                && s.account_type
                    == if s.source.ends_with("_spot") {
                        "spot"
                    } else {
                        "perpetual"
                    }
                && s.currency
                    == if s.source.starts_with("binance") {
                        "USDT"
                    } else {
                        "USDC"
                    }
        }
        "statement" => {
            matches!(
                s.mode.as_str(),
                "paper" | "live" | "simulation" | "backtest"
            ) && matches!(
                s.account_type.as_str(),
                "cash" | "margin" | "spot" | "perpetual" | "portfolio"
            )
        }
        _ => false,
    };
    source
        && alias(&s.id)
        && hash(&s.view_id)
        && currency(&s.currency)
        && matches!(s.state.as_str(), "ready" | "error")
        && s.as_of_ms.is_none_or(valid_time)
        && s.from_ms.is_none_or(valid_time)
        && s.period_start_ms.is_none_or(valid_time)
        && s.issues.iter().all(|v| code(v))
        && s.failure.as_deref().is_none_or(code)
        && s.history.len() <= 1500
        && super::subaccounts::returns::valid_returns(&s.history)
        && s.history.windows(2).all(|w| w[0].at_ms < w[1].at_ms)
        && s.history.iter().all(|v| {
            chrono::DateTime::from_timestamp_millis(v.at_ms)
                .is_some_and(|t| t.date_naive().to_string() == v.day)
        })
        && s.positions.iter().all(|v| {
            label(&v.symbol)
                && currency(&v.currency)
                && asset(&v.asset)
                && bucket(&v.bucket)
                && label(&v.sector)
        })
        && s.exposures
            .iter()
            .all(|v| matches!(v.axis.as_str(), "asset" | "sector") && label(&v.name))
        && s.differences
            .iter()
            .all(|v| label(&v.symbol) && bucket(&v.bucket))
        && s.statistics.iter().all(|v| {
            matches!(
                v.dimension.as_str(),
                "all" | "asset" | "sector" | "strategy" | "symbol" | "day" | "band"
            ) && label(&v.name)
                && currency(&v.currency)
                && v.known <= v.trades
                && v.samples <= v.known
                && v.wins.checked_add(v.losses).is_some_and(|n| n <= v.known)
        })
        && s.reconciliation
            .as_ref()
            .is_none_or(|r| s.mode == "paper" && r.confirmed <= r.orders)
}

pub(super) fn event(e: &AccountEvent) -> bool {
    let action = match e.kind.as_str() {
        "trade" => matches!(e.action.as_str(), "long" | "short"),
        "order" | "fill" => matches!(e.action.as_str(), "buy" | "sell"),
        "group" => e.action == "group",
        "flow" => matches!(
            e.action.as_str(),
            "deposit"
                | "withdrawal"
                | "transfer"
                | "funding"
                | "interest"
                | "commission"
                | "dividend"
                | "tax"
                | "rebate"
                | "adjustment"
        ),
        _ => false,
    };
    action
        && hash(&e.event_id)
        && valid_time(e.at_ms)
        && e.opened_ms.is_none_or(|t| valid_time(t) && t <= e.at_ms)
        && (if e.kind == "flow" {
            payment_unit(&e.currency)
        } else {
            currency(&e.currency)
        })
        && e.fee_currency.as_deref().is_none_or(payment_unit)
        && e.bucket.as_deref().is_none_or(bucket)
        && e.asset.as_deref().is_none_or(asset)
        && [
            e.strategy.as_deref(),
            e.symbol.as_deref(),
            e.sector.as_deref(),
            e.group_id.as_deref(),
        ]
        .into_iter()
        .flatten()
        .all(label)
        && e.order_key.as_deref().is_none_or(hash)
        && e.trace.as_deref().is_none_or(hash)
        && e.status.as_deref().is_none_or(|s| {
            matches!(
                s,
                "pending"
                    | "not_sent"
                    | "Filled"
                    | "Cancelled"
                    | "ApiCancelled"
                    | "session_buy_count"
                    | "session_buy_budget"
                    | "position_value_limit"
            )
        })
        && e.check.as_deref().is_none_or(code)
}
