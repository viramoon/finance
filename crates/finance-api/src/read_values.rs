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
            r"(?i)(?:\b(?:du|u)[0-9]+|[/\\]|\.\.|\.pkl|\.pickle|\beval\s*\(|\bexec\s*\(|[\p{C}])",
        )
        .unwrap()
    });
    !value.is_empty()
        && value.trim() == value
        && value.chars().count() <= max
        && !UNSAFE.is_match(value)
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
