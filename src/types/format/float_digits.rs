use std::fmt::Write;
use std::str::FromStr;

use crate::error::PgWireError;
use smol_str::SmolStr;

/// extra_float_digits sets the number of digits displayed for floating-point
/// values.
///
/// Valid values [-15, 3], default value: 1
#[derive(Debug)]
pub struct ExtraFloatDigits(pub i8);

impl FromStr for ExtraFloatDigits {
    type Err = PgWireError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value
            .parse::<i8>()
            .map_err(|_| PgWireError::InvalidOptionValue(value.to_string()))?;

        if !(-15..=3).contains(&value) {
            Err(PgWireError::InvalidOptionValue(value.to_string()))
        } else {
            Ok(Self(value))
        }
    }
}

/// Alias of [`FromStr`], kept for backward compatibility.
impl TryFrom<&str> for ExtraFloatDigits {
    type Error = PgWireError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        <Self as FromStr>::from_str(value)
    }
}

impl ExtraFloatDigits {
    /// Format an f64 value the same way PostgreSQL's `float8out` does.
    pub fn format_f64(&self, value: f64) -> SmolStr {
        format_float(value, self.0)
    }

    /// Format an f32 value the same way PostgreSQL's `float4out` does.
    pub fn format_f32(&self, value: f32) -> SmolStr {
        format_float(value, self.0)
    }
}

/// What the formatting needs to know about `f32` (float4) and `f64` (float8).
trait PgFloat: Copy + PartialEq + std::str::FromStr + ryu::Float {
    /// `FLT_DIG` / `DBL_DIG`
    const DIG: i32;
    /// Significant digits that always identify a value uniquely.
    const MAX_DIGITS: usize;

    fn to_f64(self) -> f64;
    fn abs(self) -> Self;
    /// The exact value of a finite, non-negative float as
    /// `mantissa * 2^exp`, and whether the next float down is closer than the
    /// next one up (true at the bottom of each binade except the lowest).
    fn decode(self) -> (u64, i32, bool);
}

impl PgFloat for f64 {
    const DIG: i32 = 15;
    const MAX_DIGITS: usize = 17;

    fn to_f64(self) -> f64 {
        self
    }

    fn abs(self) -> Self {
        f64::abs(self)
    }

    fn decode(self) -> (u64, i32, bool) {
        let bits = self.to_bits();
        let biased_exp = ((bits >> 52) & 0x7ff) as i32;
        let fraction = bits & ((1 << 52) - 1);
        if biased_exp == 0 {
            (fraction, -1074, false)
        } else {
            (
                fraction | (1 << 52),
                biased_exp - 1075,
                fraction == 0 && biased_exp > 1,
            )
        }
    }
}

impl PgFloat for f32 {
    const DIG: i32 = 6;
    const MAX_DIGITS: usize = 9;

    fn to_f64(self) -> f64 {
        self as f64
    }

    fn abs(self) -> Self {
        f32::abs(self)
    }

    fn decode(self) -> (u64, i32, bool) {
        let bits = self.to_bits();
        let biased_exp = ((bits >> 23) & 0xff) as i32;
        let fraction = (bits & ((1 << 23) - 1)) as u64;
        if biased_exp == 0 {
            (fraction, -149, false)
        } else {
            (
                fraction | (1 << 23),
                biased_exp - 150,
                fraction == 0 && biased_exp > 1,
            )
        }
    }
}

fn format_float<F: PgFloat>(value: F, extra_float_digits: i8) -> SmolStr {
    if let Some(s) = format_non_finite(value.to_f64()) {
        return s;
    }

    let extra = extra_float_digits.clamp(-15, 3) as i32;
    if extra > 0 {
        let (negative, digits, exp) = shortest_digits(value);
        layout(negative, &digits, exp, F::DIG)
    } else {
        // PostgreSQL passes float4 to snprintf, which promotes it to double.
        format_with_precision(value.to_f64(), F::DIG + extra)
    }
}

/// The shortest digits that read back as `value`, as PostgreSQL's `d2s.c` /
/// `f2s.c` choose them.
///
/// Both are Ryu, but PostgreSQL sets `STRICTLY_SHORTEST` to 0 in
/// `src/common/ryu_common.h`, so a decimal lying exactly halfway between two
/// floats is never chosen: reading it back would rely on the reader rounding
/// ties to even, which PostgreSQL avoids for portability. The ryu crate does
/// choose such a decimal when the significand is even (e.g. `1e23`, `5e22`,
/// float4 `1.5e10`), so in that case search for the shortest decimal
/// strictly between the halfway points instead.
fn shortest_digits<F: PgFloat>(value: F) -> (bool, Vec<u8>, i32) {
    let mut buffer = ryu::Buffer::new();
    let (negative, digits, exp) = decompose(buffer.format_finite(value));
    if digits.is_empty() {
        return (negative, digits, exp);
    }

    let value = value.abs();
    if !is_halfway(value, Decimal::new(&digits, exp, digits.len())) {
        return (negative, digits, exp);
    }

    for len in digits.len()..=F::MAX_DIGITS {
        // the closest decimal with `len` digits, and its neighbours
        let formatted = format!("{:.*e}", len - 1, value.to_f64());
        let (_, nearest_digits, nearest_exp) = decompose(&formatted);
        let nearest = Decimal::new(&nearest_digits, nearest_exp, len);
        for candidate in [Some(nearest), nearest.prev(len), Some(nearest.next())]
            .into_iter()
            .flatten()
        {
            if candidate.to_string().parse::<F>().ok() == Some(value)
                && !is_halfway(value, candidate)
            {
                let (_, digits, exp) = decompose(&candidate.to_string());
                return (negative, digits, exp);
            }
        }
    }

    // MAX_DIGITS always identifies the value; not reached.
    (negative, digits, exp)
}

/// `mantissa * 10^exp`
#[derive(Clone, Copy)]
struct Decimal {
    mantissa: u64,
    exp: i32,
}

impl Decimal {
    /// From significant digits (ASCII) and the decimal exponent of the first
    /// one, padded with zeros to `len` digits.
    fn new(digits: &[u8], first_digit_exp: i32, len: usize) -> Self {
        let mantissa = (0..len).fold(0u64, |m, i| {
            m * 10 + digits.get(i).map_or(0, |d| (d - b'0') as u64)
        });
        Decimal {
            mantissa,
            exp: first_digit_exp - (len as i32 - 1),
        }
    }

    /// The next smaller decimal with `len` digits.
    fn prev(self, len: usize) -> Option<Self> {
        if self.mantissa == 10u64.pow(len as u32 - 1) {
            // 1000 -> 9999 (one place further right)
            Some(Decimal {
                mantissa: 10u64.pow(len as u32) - 1,
                exp: self.exp - 1,
            })
        } else {
            self.mantissa.checked_sub(1).map(|mantissa| Decimal {
                mantissa,
                exp: self.exp,
            })
        }
    }

    /// The next larger decimal with the same number of digits (9999 -> 10000
    /// is the same value as 1000 one place further left).
    fn next(self) -> Self {
        Decimal {
            mantissa: self.mantissa + 1,
            exp: self.exp,
        }
    }

    /// Whether this is exactly `odd * 2^exp2`, for an odd `odd`.
    fn equals_dyadic(self, odd: u64, exp2: i32) -> bool {
        if self.mantissa == 0 {
            return false;
        }
        // mantissa * 10^exp == q * 2^exp, with q = mantissa * 5^exp
        let pow5 = match 5u128.checked_pow(self.exp.unsigned_abs()) {
            Some(p) => p,
            None => return false,
        };
        let q = if self.exp >= 0 {
            match (self.mantissa as u128).checked_mul(pow5) {
                Some(q) => q,
                None => return false,
            }
        } else if (self.mantissa as u128).is_multiple_of(pow5) {
            self.mantissa as u128 / pow5
        } else {
            return false;
        };
        let twos = q.trailing_zeros() as i32;
        q >> twos == odd as u128 && twos + self.exp == exp2
    }
}

impl std::fmt::Display for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}e{}", self.mantissa, self.exp)
    }
}

/// Whether `decimal` lies exactly halfway between finite, positive `value`
/// and one of its neighbouring floats.
fn is_halfway<F: PgFloat>(value: F, decimal: Decimal) -> bool {
    let (mantissa, exp, closer_below) = value.decode();
    // halfway up: (2m + 1) * 2^(e - 1)
    if decimal.equals_dyadic(2 * mantissa + 1, exp - 1) {
        return true;
    }
    // halfway down: (2m - 1) * 2^(e - 1), or (4m - 1) * 2^(e - 2) when the
    // float below is only half as far away
    if closer_below {
        decimal.equals_dyadic(4 * mantissa - 1, exp - 2)
    } else {
        decimal.equals_dyadic(2 * mantissa - 1, exp - 1)
    }
}

fn format_non_finite(value: f64) -> Option<SmolStr> {
    if value.is_nan() {
        Some(SmolStr::new_static("NaN"))
    } else if value == f64::INFINITY {
        Some(SmolStr::new_static("Infinity"))
    } else if value == f64::NEG_INFINITY {
        Some(SmolStr::new_static("-Infinity"))
    } else {
        None
    }
}

/// Equivalent of C's `%.*g`, which PostgreSQL uses when
/// `extra_float_digits <= 0`.
fn format_with_precision(value: f64, precision: i32) -> SmolStr {
    // `%g` treats a precision of 0 as 1.
    let precision = precision.max(1);
    // Rust rounds exact ties to even here, like glibc does.
    let formatted = format!("{:.*e}", (precision - 1) as usize, value);
    let (negative, digits, exp) = decompose(&formatted);
    layout(negative, &digits, exp, precision)
}

/// Split a decimal float string, in fixed or scientific notation, into its
/// sign, its significant digits (without leading or trailing zeros), and the
/// decimal exponent of the first significant digit.
fn decompose(s: &str) -> (bool, Vec<u8>, i32) {
    let (negative, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    let (mantissa, exp) = match s.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().unwrap_or(0)),
        None => (s, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));

    let mut exp = exp + int_part.len() as i32 - 1;
    let mut digits = Vec::with_capacity(int_part.len() + frac_part.len());
    for d in int_part.bytes().chain(frac_part.bytes()) {
        if digits.is_empty() && d == b'0' {
            exp -= 1;
        } else {
            digits.push(d);
        }
    }
    while digits.last() == Some(&b'0') {
        digits.pop();
    }

    (negative, digits, exp)
}

/// Lay out the digits the way PostgreSQL does: fixed notation iff
/// `-4 <= exp < limit`, otherwise `d[.ddd]e±XX`. There are never trailing
/// zeros after the decimal point.
fn layout(negative: bool, digits: &[u8], exp: i32, limit: i32) -> SmolStr {
    let mut out = String::with_capacity(32);
    if negative {
        out.push('-');
    }

    if digits.is_empty() {
        // zero, keeping its sign
        out.push('0');
        return out.into();
    }

    let push_digits = |out: &mut String, digits: &[u8]| {
        out.extend(digits.iter().map(|&d| char::from(d)));
    };

    if (-4..limit).contains(&exp) {
        if exp < 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-exp - 1) as usize));
            push_digits(&mut out, digits);
        } else {
            let int_len = exp as usize + 1;
            if digits.len() > int_len {
                push_digits(&mut out, &digits[..int_len]);
                out.push('.');
                push_digits(&mut out, &digits[int_len..]);
            } else {
                push_digits(&mut out, digits);
                out.extend(std::iter::repeat_n('0', int_len - digits.len()));
            }
        }
    } else {
        push_digits(&mut out, &digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            push_digits(&mut out, &digits[1..]);
        }
        let sign = if exp < 0 { '-' } else { '+' };
        let _ = write!(out, "e{sign}{:02}", exp.unsigned_abs());
    }

    out.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extra_float_digits_from_str() {
        assert_eq!("-15".parse::<ExtraFloatDigits>().unwrap().0, -15);
        assert_eq!("0".parse::<ExtraFloatDigits>().unwrap().0, 0);
        assert_eq!("3".parse::<ExtraFloatDigits>().unwrap().0, 3);

        for invalid in ["-16", "4", "128", "abc", "", " 1"] {
            assert!(
                invalid.parse::<ExtraFloatDigits>().is_err(),
                "{invalid:?} should be rejected"
            );
        }
    }

    #[test]
    fn test_format() {
        let v = std::f64::consts::PI; //3.1415926535897931

        let formatted = &[
            "3",                 // -15
            "3",                 // -14
            "3.1",               // -13
            "3.14",              // -12
            "3.142",             // -11
            "3.1416",            // -10
            "3.14159",           // -9
            "3.141593",          // -8
            "3.1415927",         // -7
            "3.14159265",        // -6
            "3.141592654",       // -5
            "3.1415926536",      // -4
            "3.14159265359",     // -3
            "3.14159265359",     // -2
            "3.1415926535898",   // -1
            "3.14159265358979",  // 0
            "3.141592653589793", // 1
            "3.141592653589793", // 2
            "3.141592653589793", // 3
        ];

        for (i, e) in (-15..=3).enumerate() {
            let extra_float_digit = ExtraFloatDigits(e);
            assert_eq!(extra_float_digit.format_f64(v), formatted[i]);
        }

        assert_eq!(ExtraFloatDigits(0).format_f64(f64::NAN), "NaN");
        assert_eq!(ExtraFloatDigits(0).format_f64(f64::INFINITY), "Infinity");
        assert_eq!(ExtraFloatDigits(0).format_f64(-f64::INFINITY), "-Infinity");

        let v = std::f32::consts::PI; //3.1415926535897931

        let formatted = &[
            "3",         // -15
            "3",         // -14
            "3",         // -13
            "3",         // -12
            "3",         // -11
            "3",         // -10
            "3",         // -9
            "3",         // -8
            "3",         // -7
            "3",         // -6
            "3",         // -5
            "3.1",       // -4
            "3.14",      // -3
            "3.142",     // -2
            "3.1416",    // -1
            "3.14159",   // 0
            "3.1415927", // 1
            "3.1415927", // 2
            "3.1415927", // 3
        ];

        for (i, e) in (-15..=3).enumerate() {
            let extra_float_digit = ExtraFloatDigits(e);
            assert_eq!(extra_float_digit.format_f32(v), formatted[i]);
        }
    }

    /// Expected values are PostgreSQL 18 `float8out` output.
    #[test]
    fn test_format_f64_matches_postgres() {
        let cases: &[(i8, f64, &str)] = &[
            (1, 1.0, "1"),
            (1, 123456789012.0, "123456789012"),
            (1, 1e15, "1e+15"),
            (1, 1e14, "100000000000000"),
            (1, 1e20, "1e+20"),
            (1, 1e-4, "0.0001"),
            (1, 1e-5, "1e-05"),
            (1, 0.3, "0.3"),
            (1, -1.5, "-1.5"),
            (1, 1.7976931348623157e308, "1.7976931348623157e+308"),
            (1, 5e-324, "5e-324"),
            (1, 0.0, "0"),
            (1, -0.0, "-0"),
            (1, f64::NAN, "NaN"),
            (1, f64::INFINITY, "Infinity"),
            (1, f64::NEG_INFINITY, "-Infinity"),
            (3, 1e100, "1e+100"),
            // halfway between two floats: PostgreSQL's Ryu excludes these
            (1, 1e23, "9.999999999999999e+22"),
            (1, 5e22, "4.9999999999999996e+22"),
            (1, 2.5e22, "2.4999999999999998e+22"),
            (1, 9.5e21, "9.500000000000001e+21"),
            (1, 9.999995e19, "9.999995000000001e+19"),
            (1, 4.881978970290374e16, "4.8819789702903744e+16"),
            (3, -2.116609353316843e16, "-2.1166093533168432e+16"),
            (1, 9007199254740992.0, "9.007199254740992e+15"),
            (0, 1.0, "1"),
            (0, 1e20, "1e+20"),
            (0, 1.7976931348623157e308, "1.79769313486232e+308"),
            (0, 5e-324, "4.94065645841247e-324"),
            (0, 0.1, "0.1"),
            (0, 1e-5, "1e-05"),
            (0, 0.0001234, "0.0001234"),
            (0, -0.0, "-0"),
            (0, f64::INFINITY, "Infinity"),
            (-3, 1e13, "1e+13"),
            (-3, 1e11, "100000000000"),
            (-15, 0.3, "0.3"),
            (-15, 0.5, "0.5"),
            (-15, 2.5, "2"),
            (-15, 3.5, "4"),
            (-15, 123.0, "1e+02"),
            (-15, 9.5, "1e+01"),
            (-14, 9.96, "1e+01"),
            (-13, 9.96, "10"),
            (-14, 999.0, "1e+03"),
        ];

        for &(efd, value, expected) in cases {
            assert_eq!(
                ExtraFloatDigits(efd).format_f64(value),
                expected,
                "float8 {value:e} with extra_float_digits = {efd}"
            );
        }
    }

    /// Expected values are PostgreSQL 18 `float4out` output.
    #[test]
    fn test_format_f32_matches_postgres() {
        let cases: &[(i8, f32, &str)] = &[
            (1, 1.0, "1"),
            (1, 123456.0, "123456"),
            (1, 1e6, "1e+06"),
            (1, 1e-4, "0.0001"),
            (1, 1e-5, "1e-05"),
            (1, 0.3, "0.3"),
            (1, f32::MAX, "3.4028235e+38"),
            (1, -0.0, "-0"),
            (1, f32::INFINITY, "Infinity"),
            (1, f32::NEG_INFINITY, "-Infinity"),
            // halfway between two floats: PostgreSQL's Ryu excludes these
            (1, 1.5e10, "1.5000001e+10"),
            (1, 9.99995e7, "9.9999504e+07"),
            (2, 9.995e8, "9.9950003e+08"),
            (1, -5.772479e7, "-5.7724792e+07"),
            (1, 1e-45, "1e-45"),
            (1, f32::MIN_POSITIVE, "1.1754944e-38"),
            (0, 0.3, "0.3"),
            (0, 1e6, "1e+06"),
            (0, 123456.0, "123456"),
            (-2, 12345.0, "1.234e+04"),
            (-10, 0.3, "0.3"),
            (-10, 7.0, "7"),
            (-15, 12.0, "1e+01"),
        ];

        for &(efd, value, expected) in cases {
            assert_eq!(
                ExtraFloatDigits(efd).format_f32(value),
                expected,
                "float4 {value:e} with extra_float_digits = {efd}"
            );
        }
    }
}
