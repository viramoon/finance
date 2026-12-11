use finance_market_protocol::DecimalText;
use num_bigint_dig::BigInt;
use num_integer::Integer;
use num_traits::{Signed, Zero};

pub(super) const SCALE: u32 = 28;
pub(super) const RATIO_SCALE: u32 = 12;

pub(super) fn amount(value: &DecimalText) -> BigInt {
    let value = value.value();
    BigInt::from(value.mantissa()) * 10u128.pow(SCALE - value.scale())
}

pub(super) fn fixed(value: &BigInt, scale: u32) -> String {
    if value.is_zero() {
        return "0".into();
    }
    let digits = value.abs().to_str_radix(10);
    let mut text = if value.is_negative() {
        String::from("-")
    } else {
        String::new()
    };
    if scale == 0 {
        text.push_str(&digits);
        return text;
    }
    let scale = scale as usize;
    if digits.len() <= scale {
        text.push_str("0.");
        text.extend(std::iter::repeat_n('0', scale - digits.len()));
        text.push_str(&digits);
    } else {
        let (whole, rest) = digits.split_at(digits.len() - scale);
        text.push_str(whole);
        text.push('.');
        text.push_str(rest);
    }
    text.truncate(text.trim_end_matches('0').trim_end_matches('.').len());
    text
}

/// Round a dimensionless rational to the requested output scale, ties to even.
pub(super) fn ratio(num: &BigInt, den: &BigInt, scale: u32) -> Option<String> {
    if den.is_zero() {
        return None;
    }
    let sign_negative = num.is_negative() != den.is_negative();
    let n = num.abs() * 10u128.pow(scale);
    let d = den.abs();
    let (mut q, r) = n.div_rem(&d);
    let double = r * 2u8;
    if double > d || (double == d && q.is_odd()) {
        q += 1u8;
    }
    if sign_negative {
        q = -q;
    }
    Some(fixed(&q, scale))
}

/// Divide a price times quantity on the double-scale grid by quantity.
pub(super) fn weighted_price(notional: &BigInt, quantity: &BigInt) -> Option<String> {
    ratio(notional, &(quantity * 10u128.pow(SCALE)), SCALE)
}

pub(super) fn average_scaled(sum: &BigInt, count: u64) -> Option<String> {
    ratio(sum, &(BigInt::from(count) * 10u128.pow(SCALE)), SCALE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_and_rounded_outputs_keep_sign_and_precision() {
        assert_eq!(fixed(&BigInt::from(100), 2), "1");
        assert_eq!(fixed(&BigInt::from(-1), 4), "-0.0001");
        assert_eq!(fixed(&BigInt::from(0), 3), "0");
        assert_eq!(ratio(&5.into(), &4.into(), 1).as_deref(), Some("1.2"));
        assert_eq!(ratio(&(-7).into(), &4.into(), 1).as_deref(), Some("-1.8"));
    }
}
