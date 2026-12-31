//! Approved reference families. These names describe capabilities, never
//! permission to subscribe. Futures are always keyed by the actual last date.
use chrono::NaiveDate;

use serde_json::Value;
use std::sync::LazyLock;

static POLICY: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../python/fertile_finance/core/market_policy.json"
    ))
    .expect("release market policy")
});

pub fn index_venue(symbol: &str) -> Option<&'static str> {
    POLICY["indexes"]
        .get(symbol)
        .or_else(|| POLICY["legacy_indexes"].get(symbol))?
        .as_str()
}

/// Supported names for new role assignments, excluding retired replay-only names.
pub fn resident_index_roots() -> impl Iterator<Item = &'static str> {
    POLICY["indexes"]
        .as_object()
        .expect("release index policy")
        .keys()
        .map(String::as_str)
}

pub fn resident_index(symbol: &str) -> bool {
    POLICY["indexes"].get(symbol).is_some()
}

pub fn listing_underlying(root: &str) -> &str {
    POLICY["aliases"]
        .get(root)
        .and_then(Value::as_str)
        .unwrap_or(root)
}

pub fn morning_series(root: &str) -> bool {
    POLICY["morning"]
        .as_array()
        .is_some_and(|items| items.iter().any(|item| item == root))
}

pub(super) fn family(root: &str) -> Option<&'static Value> {
    POLICY["futures"].get(root)
}

/// Include malformed family requests and unknown dated contracts. They must
/// never fall through to equity lookup, allocation or stock-only replay.
pub fn dated_candidate(name: &str) -> bool {
    name.split_once('-')
        .is_some_and(|(root, _)| family(root).is_some())
        || name.rsplit_once('-').is_some_and(|(_, suffix)| {
            (6..=8).contains(&suffix.len()) && suffix.bytes().all(|b| b.is_ascii_digit())
        })
}

pub fn resident_future(name: &str) -> bool {
    name.split_once('-')
        .and_then(|(root, _)| family(root))
        .is_some_and(|f| f["depth"].as_u64().is_some_and(|n| n > 0))
        && future_spec(name).is_some()
}

pub fn signed_reference(symbol: &str) -> bool {
    matches!(symbol, "TICK-NYSE" | "TICK-NASD")
}

pub fn breadth_components(symbol: &str) -> bool {
    matches!(symbol, "AD-NYSE" | "AD-NASD" | "VOL-NYSE" | "VOL-NASD")
}

pub(super) struct DatedFuture {
    pub exchange: &'static str,
    pub symbol: &'static str,
    pub multiplier: &'static str,
    pub expiry: NaiveDate,
}

pub(super) fn dated_future(name: &str) -> Option<DatedFuture> {
    let (root, date) = name.split_once('-')?;
    if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let expiry = NaiveDate::parse_from_str(date, "%Y%m%d").ok()?;
    let terms = family(root)?;
    let exchange = terms["venue"].as_str()?;
    // Only the legacy exact-date reader uses the old broker spelling.
    // New discovery always verifies the returned product class and conId.
    let symbol = terms
        .get("legacy_symbol")
        .unwrap_or(&terms["symbol"])
        .as_str()?;
    let multiplier = terms["point"].as_str()?;
    Some(DatedFuture {
        exchange,
        symbol,
        multiplier,
        expiry,
    })
}

pub fn future_spec(symbol: &str) -> Option<(&'static str, NaiveDate)> {
    let spec = dated_future(symbol)?;
    Some((spec.exchange, spec.expiry))
}
