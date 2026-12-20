use std::fmt::Write;

use crate::error::PgWireError;
use smol_str::SmolStr;

/// extra_float_digits sets the number of digits displayed for floating-point
/// values.
///
/// Valid values [-15, 3], default value: 1
#[derive(Debug)]
pub struct ExtraFloatDigits(pub i8);

impl TryFrom<&str> for ExtraFloatDigits {
    type Error = PgWireError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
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

impl ExtraFloatDigits {
    const FLT_DIG: i32 = 6;
    const DBL_DIG: i32 = 15;

    /// Format an f64 value the same way PostgreSQL's `float8out` does.
    pub fn format_f64(&self, value: f64) -> SmolStr {
        if let Some(s) = format_non_finite(value) {
            return s;
        }

        let extra = self.0.clamp(-15, 3) as i32;
        if extra > 0 {
            // Shortest round-trip digits, as PostgreSQL's d2s.c (also ryu).
            let mut buffer = ryu::Buffer::new();
            let (negative, digits, exp) = decompose(buffer.format_finite(value));
            layout(negative, &digits, exp, Self::DBL_DIG)
        } else {
            format_with_precision(value, Self::DBL_DIG + extra)
        }
    }

    /// Format an f32 value the same way PostgreSQL's `float4out` does.
    pub fn format_f32(&self, value: f32) -> SmolStr {
        if let Some(s) = format_non_finite(value as f64) {
            return s;
        }

        let extra = self.0.clamp(-15, 3) as i32;
        if extra > 0 {
            // Shortest round-trip digits, as PostgreSQL's f2s.c (also ryu).
            let mut buffer = ryu::Buffer::new();
            let (negative, digits, exp) = decompose(buffer.format_finite(value));
            layout(negative, &digits, exp, Self::FLT_DIG)
        } else {
            // PostgreSQL passes the float4 to snprintf, which promotes it to
            // double.
            format_with_precision(value as f64, Self::FLT_DIG + extra)
        }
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
