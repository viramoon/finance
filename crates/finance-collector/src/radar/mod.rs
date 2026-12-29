//! Event-driven selection. An instrument being watched, having a market-data
//! line and having enough closed bars to evaluate a signal are independent.
pub mod bars;
pub mod flow;
pub mod pool;

use rust_decimal::Decimal;

/// A root is a lookup key, never a path or an IB order identifier.
pub fn valid_root(s: &str) -> bool {
    (1..=24).contains(&s.len())
        && (s.as_bytes()[0].is_ascii_uppercase() || finance_ib::market::future_spec(s).is_some())
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
        && !s.contains("..")
        && !s
            .strip_prefix("DU")
            .or_else(|| s.strip_prefix('U'))
            .is_some_and(|v| !v.is_empty() && v.bytes().all(|x| x.is_ascii_digit()))
}

pub use finance_ib::market::{
    listing_underlying as underlying, morning_series as morning_settlement,
};

pub fn exact(v: Decimal) -> String {
    v.normalize().to_string()
}

pub fn positive_price(s: &str) -> Option<Decimal> {
    let p = Decimal::from_str_exact(s).ok()?;
    (p > Decimal::ZERO && p <= Decimal::from(100_000_000u32)).then_some(p)
}
#[cfg(test)]
mod tests;
