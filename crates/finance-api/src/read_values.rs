//! Exact comparison after validating the fixed-point grammar. Never narrow to a 96-bit coefficient.
use std::cmp::Ordering;

pub(crate) fn compare(a: &str, b: &str) -> Ordering {
    fn parts(text: &str) -> (bool, &str, &str) {
        let magnitude = text.trim_start_matches('-');
        let (whole, fraction) = magnitude.split_once('.').unwrap_or((magnitude, ""));
        let fraction = fraction.trim_end_matches('0');
        (
            text.starts_with('-') && (whole != "0" || !fraction.is_empty()),
            whole,
            fraction,
        )
    }
    let (na, wa, fa) = parts(a);
    let (nb, wb, fb) = parts(b);
    if na != nb {
        return nb.cmp(&na);
    }
    let order = (wa.len(), wa, fa).cmp(&(wb.len(), wb, fb));
    if na { order.reverse() } else { order }
}

pub(crate) fn within_unit(text: &str) -> bool {
    compare(text.trim_start_matches('-'), "1") != Ordering::Greater
}

pub(crate) fn display_text(value: &str, max: usize) -> bool {
    static UNSAFE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)(?:(?:^|[^a-z])(?:du|u)[0-9]+|[/\\]|\.\.|\.pkl|\.pickle|\beval\s*\(|\bexec\s*\(|__import__|torch\.load|\.joblib|[\p{C}])",
        )
        .unwrap()
    });
    !value.is_empty()
        && value.trim() == value
        && value.chars().count() <= max
        && !UNSAFE.is_match(value)
}

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Half-open UTC interval backed by explicit session or research evidence.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct GapSpan {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub reason: GapReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum GapReason {
    MarketClosed,
    SettledSparse,
    PendingBackfill,
    NotSubscribed,
}

pub(crate) fn valid_spans(spans: &[GapSpan]) -> bool {
    spans.len() <= 4096
        && spans.iter().all(|s| {
            s.start.timestamp() >= 0 && s.start < s.end && s.end.timestamp_nanos_opt().is_some()
        })
        && spans.windows(2).all(|p| p[0].end <= p[1].start)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn precision_extends_beyond_trading_decimal() {
        assert_eq!(compare("-0", "0.000"), Ordering::Equal);
        assert_eq!(compare("-10.100", "-9.9"), Ordering::Less);
        assert_eq!(
            compare("0.1", "0.1000000000000000000000000000001"),
            Ordering::Less
        );
        assert!(!within_unit("-1.00000000000000000000000000000001"));
    }
}
