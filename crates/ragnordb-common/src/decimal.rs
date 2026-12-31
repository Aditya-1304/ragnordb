use std::fmt;

const DIGITS: usize = 12;
const UNIT: i128 = 1_000_000_000_000;

pub const MAX_DECIMAL_SCALE: u8 = DIGITS as u8;
pub const MAX_DECIMAL_PRECISION: u8 = 26;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(Rust, packed(8))]
pub struct Decimal(i128);

fn divide_rounded(numerator: i128, denominator: i128) -> Option<i128> {
    let quotient = numerator.checked_div(denominator)?;
    let remainder = numerator.checked_rem(denominator)?.unsigned_abs();
    if remainder >= denominator.unsigned_abs() - remainder {
        let step = if (numerator < 0) == (denominator < 0) {
            1
        } else {
            -1
        };
        return quotient.checked_add(step);
    }
    Some(quotient)
}

impl Decimal {
    pub const ZERO: Self = Self(0);

    pub fn from_raw(raw: i128) -> Self {
        Self(raw)
    }

    pub fn raw(self) -> i128 {
        self.0
    }

    pub fn parse(text: &str) -> Option<Self> {
        let (negative, digits) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        if whole.len() + fraction.len() == 0
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let whole = if whole.is_empty() {
            0
        } else {
            whole.parse::<i128>().ok()?
        };
        let mut raw = whole.checked_mul(UNIT)?;
        let mut unit = UNIT;
        for digit in fraction.bytes().take(DIGITS) {
            unit /= 10;
            raw = raw.checked_add(i128::from(digit - b'0') * unit)?;
        }
        if fraction
            .as_bytes()
            .get(DIGITS)
            .is_some_and(|digit| *digit >= b'5')
        {
            raw = raw.checked_add(1)?;
        }
        Some(Self(if negative { -raw } else { raw }))
    }

    pub fn round(self, scale: u8) -> Option<Self> {
        let step = 10_i128.pow(DIGITS.saturating_sub(usize::from(scale)) as u32);
        divide_rounded(self.0, step)?.checked_mul(step).map(Self)
    }

    pub fn floor(self) -> Option<Self> {
        self.0.div_euclid(UNIT).checked_mul(UNIT).map(Self)
    }

    pub fn fits(self, precision: u8, scale: u8) -> bool {
        self.0.unsigned_abs() < 10_u128.pow(u32::from(precision - scale)) * UNIT as u128
    }

    pub fn to_int(self) -> Option<i64> {
        divide_rounded(self.0, UNIT)?.try_into().ok()
    }

    pub fn ratio(numerator: i128, count: i64) -> Option<Self> {
        Self(numerator).checked_div(Self(i128::from(count)))
    }

    pub fn checked_neg(self) -> Option<Self> {
        self.0.checked_neg().map(Self)
    }

    pub fn checked_add(self, other: Self) -> Option<Self> {
        self.0.checked_add(other.0).map(Self)
    }

    pub fn checked_sub(self, other: Self) -> Option<Self> {
        self.0.checked_sub(other.0).map(Self)
    }

    pub fn checked_mul(self, other: Self) -> Option<Self> {
        let whole = (self.0 / UNIT).checked_mul(other.0)?;
        let part = divide_rounded((self.0 % UNIT).checked_mul(other.0)?, UNIT)?;
        whole.checked_add(part).map(Self)
    }

    pub fn checked_div(self, other: Self) -> Option<Self> {
        let whole = self.0.checked_div(other.0)?.checked_mul(UNIT)?;
        let part = divide_rounded((self.0 % other.0).checked_mul(UNIT)?, other.0)?;
        whole.checked_add(part).map(Self)
    }

    pub fn checked_rem(self, other: Self) -> Option<Self> {
        self.0.checked_rem(other.0).map(Self)
    }
}

impl From<i64> for Decimal {
    fn from(value: i64) -> Self {
        Self(i128::from(value) * UNIT)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let magnitude = self.0.unsigned_abs();
        let (whole, fraction) = (magnitude / UNIT as u128, magnitude % UNIT as u128);
        if self.0 < 0 {
            formatter.write_str("-")?;
        }
        write!(formatter, "{whole}")?;
        if fraction != 0 {
            let digits = format!("{fraction:0DIGITS$}");
            write!(formatter, ".{}", digits.trim_end_matches('0'))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arithmetic_is_exact_and_rounds_half_away_from_zero() {
        let d = |text: &str| Decimal::parse(text).unwrap();
        assert_eq!(d("0.1").checked_add(d("0.2")), Some(d("0.3")));
        assert_eq!(d("-1.50").to_string(), "-1.5");
        assert_eq!(d("19.99").checked_mul(d("-3")), Some(d("-59.97")));
        assert_eq!(
            d("99999999.99").checked_mul(d("99999999.99")),
            Some(d("9999999998000000.0001"))
        );
        assert_eq!(
            d("2").checked_div(d("3")).unwrap().to_string(),
            "0.666666666667"
        );
        assert_eq!(d("-7").checked_div(d("2")), Some(d("-3.5")));
        assert_eq!(d("1").checked_div(Decimal::ZERO), None);
        assert_eq!(d("2.345").round(2), Some(d("2.35")));
        assert_eq!(d("-2.345").round(2), Some(d("-2.35")));
        assert_eq!(d("-2.5").to_int(), Some(-3));
        assert_eq!(Decimal::ratio(7, 2), Some(d("3.5")));
        assert!(d("99.99").fits(4, 2) && !d("100").fits(4, 2));
        assert!(
            ["", "-", ".", "1e5", "1.2.3", "x"]
                .iter()
                .all(|t| Decimal::parse(t).is_none())
        );
    }
}
