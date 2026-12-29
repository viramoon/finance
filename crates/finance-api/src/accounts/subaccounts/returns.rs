//! Verify the Python close-to-close time-weighted return without rounding
//! intermediate returns or passing through the broker's narrower Decimal.
use super::{BigInt, ScaledDec, Sign, Zero, scale_factor};
use crate::accounts::types::{AccountDay, MoneyText};

fn ticks(value: Option<&MoneyText>) -> Option<BigInt> {
    Some(ScaledDec::from_money(value?).ok()?.0)
}

pub(in crate::accounts) fn valid_returns(days: &[AccountDay]) -> bool {
    if !days
        .iter()
        .any(|d| d.net_cash_flow.is_some() || d.twr_return_pct.is_some())
    {
        return true;
    }
    let mut numerator = BigInt::from(1);
    let mut denominator = BigInt::from(1);
    let mut chain = true;
    let mut cancel_base = false;
    for (i, day) in days.iter().enumerate() {
        let flow = ticks(day.external.as_ref());
        if day.net_cash_flow.is_some()
            && (i == 0 || flow.is_none() || flow != ticks(day.net_cash_flow.as_ref()))
        {
            return false;
        }
        let equity = ticks(day.equity.as_ref());
        if i == 0 {
            chain = equity.is_some_and(|n| n.sign() == Sign::Plus);
        } else if chain {
            let base = ticks(days[i - 1].equity.as_ref());
            if let (Some(base), Some(equity), Some(flow)) = (base, equity, flow)
                && base.sign() == Sign::Plus
                && equity.sign() != Sign::Minus
                && equity >= flow
                && !numerator.is_zero()
            {
                // A flow-free interval ended in exactly the next base.
                if cancel_base {
                    numerator /= base;
                } else {
                    denominator *= base;
                }
                cancel_base = flow.is_zero();
                numerator *= equity - flow;
            } else {
                chain = false;
            }
        }
        if let Some(value) = &day.twr_return_pct {
            let Some(claimed) = ticks(Some(value)) else {
                return false;
            };
            if !chain {
                return false;
            }
            // Exactly the nearest 32-place percentage. Ties round half to even.
            let expected = (&numerator - &denominator) * BigInt::from(100) * scale_factor();
            let twice = ScaledDec(expected - &claimed * &denominator).abs().0 * BigInt::from(2);
            if twice > denominator
                || (twice == denominator && !(claimed % BigInt::from(2)).is_zero())
            {
                return false;
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn external_flows_and_rounding_are_rechecked_across_missing_history() {
        let row = |eq: &str, external: Option<&str>, pct: Option<&str>| {
            serde_json::from_value::<AccountDay>(json!({
                "day":"2025-11-26","at_ms":1,"gap": false,
                "equity":eq,"external":external,"net_cash_flow":external,
                "twr_return_pct":pct
            }))
            .unwrap()
        };
        let mut days = vec![
            row("3", None, Some("0")),
            row("7", Some("3"), Some("33.33333333333333333333333333333333")),
            row(
                "14",
                Some("0"),
                Some("166.66666666666666666666666666666667"),
            ),
            row("20", None, None),
            row("22", Some("0"), None),
        ];
        assert!(valid_returns(&days));
        days[4] = row("22", Some("0"), Some("10"));
        assert!(!valid_returns(&days));
        days.truncate(3);
        days[2] = row(
            "14",
            Some("0"),
            Some("166.66666666666666666666666666666666"),
        );
        assert!(!valid_returns(&days));
        days.truncate(2);
        days[1].external = None;
        assert!(!valid_returns(&days));
        assert!(valid_returns(&[row("0", None, None), row("3", None, None)]));
        assert!(!valid_returns(&[row("0", None, Some("0"))]));
    }
}
