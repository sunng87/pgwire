use std::error::Error;
use std::fmt;
#[cfg(feature = "pg-type-chrono")]
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(feature = "pg-type-chrono")]
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Offset, Utc};
use pg_interval::Interval;
#[cfg(feature = "pg-type-serde-json")]
use postgres_types::Json;
use postgres_types::Type;
#[cfg(feature = "pg-type-rust-decimal")]
use rust_decimal::Decimal;
#[cfg(feature = "pg-type-serde-json")]
use serde::Deserialize;
#[cfg(feature = "pg-type-serde-json")]
use serde_json::Value;
#[cfg(feature = "pg-type-uuid")]
use uuid::Uuid;

use crate::types::format::{FormatOptions, interval_style::IntervalStyle};

/// Trait for parsing PostgreSQL text format into Rust types.
pub trait FromSqlText<'a>: fmt::Debug {
    /// Converts value from postgres text format to rust.
    ///
    /// This trait is modelled after `FromSql` from postgres-types, which is
    /// for binary encoding.
    fn from_sql_text(
        ty: &Type,
        input: &'a [u8],
        format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized;
}

fn to_str(f: &[u8]) -> Result<&str, Box<dyn Error + Sync + Send>> {
    std::str::from_utf8(f).map_err(Into::into)
}

// PostgreSQL renders years before 1 AD with a trailing " BC", e.g.
// "0044-03-15 BC" or "0044-03-15 12:00:00+00 BC". Chrono uses
// astronomical year numbering (1 BC is year 0, 44 BC is year -43), so
// rewrite the year before parsing: "0044-03-15 BC" becomes
// "-0043-03-15" and "0001-01-01 BC" becomes "0000-01-01". Converting
// after parsing would validate Feb 29 against the AD year, whose leap
// years are disjoint from the BC ones PostgreSQL accepts (1 BC, 5 BC,
// 9 BC, ...), and reject every BC leap day.
#[cfg(feature = "pg-type-chrono")]
fn rewrite_bc_year(value: &str) -> Result<String, Box<dyn Error + Sync + Send>> {
    let Some(stripped) = value.strip_suffix(" BC") else {
        return Ok(value.to_string());
    };
    let (year, rest) = stripped
        .split_once('-')
        .ok_or_else(|| format!("Unable to parse BC date: {value}"))?;
    let year: i64 = year
        .parse()
        .map_err(|_| format!("Unable to parse BC date: {value}"))?;
    let astronomical = 1 - year;
    if astronomical < 0 {
        Ok(format!("-{:04}-{rest}", -astronomical))
    } else {
        Ok(format!("{astronomical:04}-{rest}"))
    }
}

// PostgreSQL writes years after 9999 without a sign, but chrono's `%Y`
// only reads more than four digits after one, so add it before parsing.
#[cfg(feature = "pg-type-chrono")]
fn sign_wide_year(mut value: String) -> String {
    let digits = value.bytes().take_while(u8::is_ascii_digit).count();
    if digits > 4 && !value.starts_with('0') && value[digits..].starts_with('-') {
        value.insert(0, '+');
    }
    value
}

impl<'a> FromSqlText<'a> for bool {
    fn from_sql_text(
        _ty: &Type,
        input: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let len = input.len();

        if len == 0 {
            return Ok(false);
        }

        match input[0].to_ascii_lowercase() {
            // --- Cases 't' and 'f' ---
            b't' if input.eq_ignore_ascii_case(b"true") || input.eq_ignore_ascii_case(b"t") => {
                return Ok(true);
            }
            b'f' if input.eq_ignore_ascii_case(b"false") || input.eq_ignore_ascii_case(b"f") => {
                return Ok(false);
            }

            // --- Cases 'y' and 'n' ---
            b'y' if input.eq_ignore_ascii_case(b"yes") || input.eq_ignore_ascii_case(b"y") => {
                return Ok(true);
            }
            b'n' if input.eq_ignore_ascii_case(b"no") || input.eq_ignore_ascii_case(b"n") => {
                return Ok(false);
            }

            // --- Case 'o' ---
            b'o' => {
                // Check 'on' (length must be exactly 2)
                if len == 2 && input.eq_ignore_ascii_case(b"on") {
                    return Ok(true);
                }
                // Check 'off' (length must be exactly 3)
                if len == 3 && input.eq_ignore_ascii_case(b"off") {
                    return Ok(false);
                }
            }

            // --- Cases '1' and '0' ---
            b'1' if len == 1 => {
                return Ok(true);
            }
            b'0' if len == 1 => {
                return Ok(false);
            }

            _ => {}
        }

        Err("Invalid text value for bool".into())
    }
}

impl<'a> FromSqlText<'a> for String {
    fn from_sql_text(
        _ty: &Type,
        input: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        // Text format carries the raw value, not a SQL string literal,
        // so doubled single quotes are data, not an escape sequence.
        // `ToSqlText` likewise writes strings unescaped.
        to_str(input).map(str::to_owned)
    }
}

macro_rules! impl_from_sql_text {
    ($t:ty) => {
        impl<'a> FromSqlText<'a> for $t {
            fn from_sql_text(
                _ty: &Type,
                input: &[u8],
                _format_options: &FormatOptions,
            ) -> Result<Self, Box<dyn Error + Sync + Send>> {
                to_str(input).and_then(|s| s.parse::<$t>().map_err(Into::into))
            }
        }
    };
}

impl_from_sql_text!(i8);
impl_from_sql_text!(i16);
impl_from_sql_text!(i32);
impl_from_sql_text!(i64);
impl_from_sql_text!(u32);
impl_from_sql_text!(f32);
impl_from_sql_text!(f64);
impl_from_sql_text!(char);

#[cfg(feature = "pg-type-rust-decimal")]
impl<'a> FromSqlText<'a> for Decimal {
    fn from_sql_text(
        _ty: &Type,
        input: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        Decimal::from_str_exact(to_str(input)?).map_err(Into::into)
    }
}

#[cfg(feature = "pg-type-uuid")]
impl<'a> FromSqlText<'a> for Uuid {
    fn from_sql_text(
        _ty: &Type,
        input: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Uuid::try_parse_ascii(input).map_err(Into::into)
    }
}

impl<'a> FromSqlText<'a> for Vec<u8> {
    fn from_sql_text(
        _ty: &Type,
        input: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        // PostgreSQL accepts bytea in both hex format (leading `\x`) and
        // escape format, which `ToSqlText` already emits when
        // `bytea_output = escape`: printable bytes as themselves, a
        // backslash doubled, and every other byte as `\ooo` octal.
        if let Some(data) = input.strip_prefix(b"\\x") {
            return hex::decode(data).map_err(|e| e.to_string().into());
        }

        let mut result = Vec::with_capacity(input.len());
        let mut i = 0;
        while i < input.len() {
            if input[i] != b'\\' {
                result.push(input[i]);
                i += 1;
            } else if input.get(i + 1) == Some(&b'\\') {
                result.push(b'\\');
                i += 2;
            } else {
                let digits = input
                    .get(i + 1..i + 4)
                    .filter(|d| d.iter().all(|b| (b'0'..=b'7').contains(b)))
                    .ok_or("invalid escape sequence in bytea")?;
                let value = digits
                    .iter()
                    .fold(0u16, |acc, b| acc * 8 + u16::from(b - b'0'));
                result.push(u8::try_from(value).map_err(|_| "octal escape out of range in bytea")?);
                i += 4;
            }
        }
        Ok(result)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<'a> FromSqlText<'a> for SystemTime {
    fn from_sql_text(
        ty: &Type,
        value: &[u8],
        format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let datetime = NaiveDateTime::from_sql_text(ty, value, format_options)?;
        // PostgreSQL timestamps carry microsecond precision and may predate
        // the Unix epoch, so keep the sign instead of casting to `u64`.
        let micros = datetime.and_utc().timestamp_micros();
        let system_time = if micros >= 0 {
            UNIX_EPOCH.checked_add(Duration::from_micros(micros as u64))
        } else {
            UNIX_EPOCH.checked_sub(Duration::from_micros(micros.unsigned_abs()))
        }
        .ok_or("timestamp out of range for SystemTime")?;

        Ok(system_time)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<'a> FromSqlText<'a> for DateTime<FixedOffset> {
    fn from_sql_text(
        _ty: &Type,
        value: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let value_str = sign_wide_year(rewrite_bc_year(to_str(value)?)?);

        // Handle ISO 8601 Z suffix (UTC) by replacing Z with +00:00
        let normalized_str = if value_str.ends_with('Z') {
            value_str.replace('Z', "+00:00")
        } else {
            value_str.to_string()
        };

        // For TIMESTAMPTZ, parse with timezone and preserve it
        let timezone_formats = [
            // ISO 8601 formats with T separator
            "%Y-%m-%dT%H:%M:%S%.f%:::z", // "2024-11-24T11:00:00.123456+08:00:00"
            "%Y-%m-%dT%H:%M:%S%.f%:z",   // "2024-11-24T11:00:00.123456+08:00"
            "%Y-%m-%dT%H:%M:%S%.f%#z",   // "2024-11-24T11:00:00.123456+08"
            "%Y-%m-%dT%H:%M:%S%.f%z",    // "2024-11-24T11:00:00.123456+0800"
            "%Y-%m-%dT%H:%M:%S%:z",      // "2024-11-24T11:00:00+08:00"
            "%Y-%m-%dT%H:%M:%S%#z",      // "2024-11-24T11:00:00+08"
            "%Y-%m-%dT%H:%M:%S%z",       // "2024-11-24T11:00:00+0800"
            // PostgreSQL standard format with space separator
            "%Y-%m-%d %H:%M:%S%.f%:::z", // "2024-11-24 11:00:00.123456+08:00:00"
            "%Y-%m-%d %H:%M:%S%.f%:z",   // "2024-11-24 11:00:00.123456+08:00"
            "%Y-%m-%d %H:%M:%S%.f%#z",   // "2024-11-24 11:00:00.123456+08"
            "%Y-%m-%d %H:%M:%S%.f%z",    // "2024-11-24 11:00:00.123456+0800"
            "%Y-%m-%d %H:%M:%S%:z",      // "2024-11-24 11:00:00+08:00"
            "%Y-%m-%d %H:%M:%S%#z",      // "2024-11-24 11:00:00+08"
            "%Y-%m-%d %H:%M:%S%z",       // "2024-11-24 11:00:00+0800"
        ];

        for format in &timezone_formats {
            if let Ok(datetime) = DateTime::parse_from_str(&normalized_str, format) {
                return Ok(datetime);
            }
        }

        // Fallback: try without timezone and assume UTC
        let naive_formats = [
            // ISO 8601 formats with T separator
            "%Y-%m-%dT%H:%M:%S%.f", // "2024-11-24T11:00:00.123456"
            "%Y-%m-%dT%H:%M:%S",    // "2024-11-24T11:00:00"
            // PostgreSQL standard format with space separator
            "%Y-%m-%d %H:%M:%S%.f", // "2024-11-24 11:00:00.123456"
            "%Y-%m-%d %H:%M:%S",    // "2024-11-24 11:00:00"
        ];

        for format in &naive_formats {
            if let Ok(datetime) = NaiveDateTime::parse_from_str(&normalized_str, format) {
                return Ok(DateTime::from_naive_utc_and_offset(datetime, Utc.fix()));
            }
        }

        // Handle DATE types
        if let Ok(date) = NaiveDate::parse_from_str(&value_str, "%Y-%m-%d") {
            let datetime = date.and_hms_opt(0, 0, 0).unwrap();
            return Ok(DateTime::from_naive_utc_and_offset(datetime, Utc.fix()));
        }

        Err(format!("Unable to parse datetime: {}", value_str).into())
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<'a> FromSqlText<'a> for NaiveDate {
    fn from_sql_text(
        _ty: &Type,
        value: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let value_str = sign_wide_year(rewrite_bc_year(to_str(value)?)?);

        // Handle ISO 8601 Z suffix (UTC) by replacing Z with +00:00
        let normalized_str = if value_str.ends_with('Z') {
            value_str.replace('Z', "+00:00")
        } else {
            value_str.to_string()
        };

        // Try parsing date without timezone first (same format for both ISO 8601 and PostgreSQL)
        if let Ok(date) = NaiveDate::parse_from_str(&normalized_str, "%Y-%m-%d") {
            return Ok(date);
        }

        // Handle pgjdbc format with timezone: "2024-06-20 +08"
        // Split on whitespace to separate date from timezone
        if let Some((date_part, _tz_part)) = normalized_str.split_once(' ')
            && let Ok(date) = NaiveDate::parse_from_str(date_part, "%Y-%m-%d")
        {
            return Ok(date);
        }

        // Handle formats with time components that might include timezone
        let datetime_formats = [
            // ISO 8601 formats with T separator
            "%Y-%m-%dT%H:%M:%S%.f%:z", // "2024-06-20T11:00:00.123456+08:00"
            "%Y-%m-%dT%H:%M:%S%.f%#z", // "2024-06-20T11:00:00.123456+08"
            "%Y-%m-%dT%H:%M:%S%.f%z",  // "2024-06-20T11:00:00.123456+0800"
            "%Y-%m-%dT%H:%M:%S%:z",    // "2024-06-20T11:00:00+08:00"
            "%Y-%m-%dT%H:%M:%S%#z",    // "2024-06-20T11:00:00+08"
            "%Y-%m-%dT%H:%M:%S%z",     // "2024-06-20T11:00:00+0800"
            "%Y-%m-%dT%H:%M:%S%.f",    // "2024-06-20T11:00:00.123456"
            "%Y-%m-%dT%H:%M:%S",       // "2024-06-20T11:00:00"
            // PostgreSQL standard format with space separator
            "%Y-%m-%d %H:%M:%S%.f%:z", // "2024-06-20 11:00:00.123456+08:00"
            "%Y-%m-%d %H:%M:%S%.f%#z", // "2024-06-20 11:00:00.123456+08"
            "%Y-%m-%d %H:%M:%S%.f%z",  // "2024-06-20 11:00:00.123456+0800"
            "%Y-%m-%d %H:%M:%S%:z",    // "2024-06-20 11:00:00+08:00"
            "%Y-%m-%d %H:%M:%S%#z",    // "2024-06-20 11:00:00+08"
            "%Y-%m-%d %H:%M:%S%z",     // "2024-06-20 11:00:00+0800"
            "%Y-%m-%d %H:%M:%S%.f",    // "2024-06-20 11:00:00.123456"
            "%Y-%m-%d %H:%M:%S",       // "2024-06-20 11:00:00"
        ];

        for format in &datetime_formats {
            if let Ok(datetime) = NaiveDateTime::parse_from_str(&normalized_str, format) {
                return Ok(datetime.date());
            }
        }

        Err(format!("Unable to parse date: {}", value_str).into())
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<'a> FromSqlText<'a> for NaiveTime {
    fn from_sql_text(
        _ty: &Type,
        value: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let value_str = to_str(value)?;
        // PostgreSQL trims trailing zeros from the fractional part, so
        // accept any number of fractional digits, not exactly six.
        let time = NaiveTime::parse_from_str(value_str, "%H:%M:%S%.f")
            // Handle pgjdbc format with timezone: "14:30:45+08"
            .or_else(|_| NaiveTime::parse_from_str(value_str, "%H:%M:%S%.f%#z"))?;
        Ok(time)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<'a> FromSqlText<'a> for NaiveDateTime {
    fn from_sql_text(
        _ty: &Type,
        value: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let value_str = sign_wide_year(rewrite_bc_year(to_str(value)?)?);

        // Handle ISO 8601 Z suffix (UTC) by replacing Z with +00:00
        let normalized_str = if value_str.ends_with('Z') {
            value_str.replace('Z', "+00:00")
        } else {
            value_str.to_string()
        };

        // For TIMESTAMP, ignore timezone and parse as naive datetime
        let naive_formats = [
            // ISO 8601 formats with T separator
            "%Y-%m-%dT%H:%M:%S%.f", // "2024-11-24T11:00:00.123456"
            "%Y-%m-%dT%H:%M:%S",    // "2024-11-24T11:00:00"
            // PostgreSQL standard format with space separator
            "%Y-%m-%d %H:%M:%S%.f", // "2024-11-24 11:00:00.123456"
            "%Y-%m-%d %H:%M:%S",    // "2024-11-24 11:00:00"
        ];

        for format in &naive_formats {
            if let Ok(parsed) = NaiveDateTime::parse_from_str(&normalized_str, format) {
                return Ok(parsed);
            }
        }

        // Fallback: try to parse with timezone and extract naive part
        let timezone_formats = [
            // ISO 8601 formats with T separator
            "%Y-%m-%dT%H:%M:%S%.f%:z", // "2024-11-24T11:00:00.123456+08:00"
            "%Y-%m-%dT%H:%M:%S%.f%#z", // "2024-11-24T11:00:00.123456+08"
            "%Y-%m-%dT%H:%M:%S%.f%z",  // "2024-11-24T11:00:00.123456+0800"
            "%Y-%m-%dT%H:%M:%S%:z",    // "2024-11-24T11:00:00+08:00"
            "%Y-%m-%dT%H:%M:%S%#z",    // "2024-11-24T11:00:00+08"
            "%Y-%m-%dT%H:%M:%S%z",     // "2024-11-24T11:00:00+0800"
            // PostgreSQL standard format with space separator
            "%Y-%m-%d %H:%M:%S%.f%:z", // "2024-11-24 11:00:00.123456+08:00"
            "%Y-%m-%d %H:%M:%S%.f%#z", // "2024-11-24 11:00:00.123456+08"
            "%Y-%m-%d %H:%M:%S%.f%z",  // "2024-11-24 11:00:00.123456+0800"
            "%Y-%m-%d %H:%M:%S%:z",    // "2024-11-24 11:00:00+08:00"
            "%Y-%m-%d %H:%M:%S%#z",    // "2024-11-24 11:00:00+08"
            "%Y-%m-%d %H:%M:%S%z",     // "2024-11-24 11:00:00+0800"
        ];

        for format in &timezone_formats {
            if let Ok(parsed) = DateTime::<FixedOffset>::parse_from_str(&normalized_str, format) {
                return Ok(parsed.naive_local());
            }
        }

        Err(format!("Unable to parse datetime: {}", value_str).into())
    }
}

#[cfg(feature = "pg-type-serde-json")]
impl<'a, T: Deserialize<'a> + fmt::Debug> FromSqlText<'a> for Json<T> {
    fn from_sql_text(
        _ty: &Type,
        input: &'a [u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        serde_json::de::from_slice::<T>(input)
            .map(Json)
            .map_err(Into::into)
    }
}

#[cfg(feature = "pg-type-serde-json")]
impl<'a> FromSqlText<'a> for Value {
    fn from_sql_text(
        _ty: &Type,
        input: &[u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        serde_json::de::from_slice::<Value>(input).map_err(Into::into)
    }
}

impl<'a> FromSqlText<'a> for Interval {
    fn from_sql_text(
        _ty: &Type,
        input: &'a [u8],
        format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let interval_style =
            IntervalStyle::try_from(format_options.interval_style.as_str()).map_err(Box::new)?;
        let input = to_str(input)?;

        match interval_style {
            IntervalStyle::Postgres => {
                let result = Interval::from_postgres(input).map_err(Box::new)?;
                Ok(result)
            }

            IntervalStyle::PostgresVerbose => {
                let result = Interval::from_postgres_verbose(input).map_err(Box::new)?;
                Ok(result)
            }
            IntervalStyle::ISO8601 => {
                let result = Interval::from_iso(input).map_err(Box::new)?;
                Ok(result)
            }
            IntervalStyle::SQLStandard => {
                let result = Interval::from_sql(input).map_err(Box::new)?;
                Ok(result)
            }
        }
    }
}

impl<'a, T> FromSqlText<'a> for Option<T>
where
    T: FromSqlText<'a>,
{
    fn from_sql_text(
        ty: &Type,
        input: &'a [u8],
        format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        if input.is_empty() {
            Ok(None)
        } else {
            T::from_sql_text(ty, input, format_options).map(Some)
        }
    }
}

// Helper function to extract array elements including NULL values for Option types.
// Each element is returned with a flag telling whether it was quoted:
// PostgreSQL quotes the string "NULL" and the empty string in array output,
// while a real NULL element is emitted unquoted, so the distinction has to
// survive extraction.
fn extract_array_elements_with_nulls(
    input: &str,
) -> Result<Vec<(String, bool)>, Box<dyn Error + Sync + Send>> {
    if input.is_empty() {
        return Ok(Vec::new());
    }

    let mut elements = Vec::new();
    let mut current = String::new();
    let mut current_quoted = false;
    let mut in_quotes = false;
    let mut escape_next = false;
    let mut depth = 0; // For nested arrays

    for ch in input.chars() {
        match ch {
            // Inside a nested array, quotes and escapes are kept: the nested
            // literal is parsed again and still needs them.
            '\\' if !escape_next => {
                escape_next = true;
                if depth > 0 {
                    current.push(ch);
                }
            }
            '"' if !escape_next => {
                in_quotes = !in_quotes;
                if depth > 0 {
                    current.push(ch);
                } else {
                    // Don't include the quotes in the output
                    current_quoted = true;
                }
            }
            '{' if !in_quotes && !escape_next => {
                depth += 1;
                current.push(ch);
            }
            '}' if !in_quotes && !escape_next => {
                depth -= 1;
                current.push(ch);
            }
            ',' if !in_quotes && depth == 0 && !escape_next => {
                // End of current element - include NULL values for Option types
                elements.push((std::mem::take(&mut current), current_quoted));
                current_quoted = false;
            }
            _ => {
                current.push(ch);
                escape_next = false;
            }
        }
    }

    // Process the last element
    if current_quoted || !current.is_empty() {
        elements.push((current, current_quoted));
    }

    Ok(elements)
}

// Strips a leading dimension prefix such as "[0:2]=" or "[0:1][0:1]=",
// returning the remaining array literal and the declared length of the
// outer dimension (None when there is no prefix).
fn strip_dimension_prefix(
    input: &str,
) -> Result<(&str, Option<i64>), Box<dyn Error + Sync + Send>> {
    if !input.starts_with('[') {
        return Ok((input, None));
    }

    let mut rest = input;
    let mut outer_len = None;
    while let Some(after_bracket) = rest.strip_prefix('[') {
        let (dimension, after) = after_bracket
            .split_once(']')
            .ok_or("Invalid array format: unterminated dimension prefix")?;
        let (lower, upper) = dimension
            .split_once(':')
            .ok_or("Invalid array format: dimension must be [lower:upper]")?;
        let lower: i64 = lower
            .parse()
            .map_err(|_| "Invalid array format: dimension bound is not an integer")?;
        let upper: i64 = upper
            .parse()
            .map_err(|_| "Invalid array format: dimension bound is not an integer")?;
        let len = upper
            .checked_sub(lower)
            .and_then(|diff| diff.checked_add(1))
            .filter(|len| *len >= 0)
            .ok_or("Invalid array format: dimension upper bound below lower bound")?;
        if outer_len.is_none() {
            outer_len = Some(len);
        }
        rest = after;
    }

    let rest = rest
        .strip_prefix('=')
        .ok_or("Invalid array format: dimension prefix must be followed by '='")?;
    Ok((rest, outer_len))
}

impl<'a, T> FromSqlText<'a> for Vec<Option<T>>
where
    for<'b> T: FromSqlText<'b>,
{
    fn from_sql_text(
        ty: &Type,
        input: &'a [u8],
        format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let input_str = to_str(input)?;

        if input_str.is_empty() {
            return Ok(Vec::new());
        }

        // PostgreSQL prepends dimension info when any lower bound is not 1,
        // e.g. [0:2]={1,2,3} or [0:1][0:1]={{1,2},{3,4}}. A Vec does not
        // carry the lower bound, but the declared length of the outer
        // dimension still has to match the element count.
        let (input_str, outer_len) = strip_dimension_prefix(input_str)?;

        if !input_str.starts_with('{') || !input_str.ends_with('}') {
            return Err("Invalid array format: must start with '{' and end with '}'".into());
        }

        let inner = &input_str[1..input_str.len() - 1];

        if inner.is_empty() {
            if outer_len.is_some_and(|len| len != 0) {
                return Err(
                    "Invalid array format: dimension length does not match elements".into(),
                );
            }
            return Ok(Vec::new());
        }

        let elements = extract_array_elements_with_nulls(inner)?;
        if outer_len.is_some_and(|len| len != elements.len() as i64) {
            return Err("Invalid array format: dimension length does not match elements".into());
        }
        let mut result = Vec::new();

        for (element_str, quoted) in elements {
            if !quoted
                && (element_str.trim().eq_ignore_ascii_case("NULL") || element_str.is_empty())
            {
                result.push(None);
            } else {
                // Parse as T directly instead of Option<T>: a quoted empty
                // string is a real value, not a NULL.
                let element = T::from_sql_text(ty, element_str.as_bytes(), format_options)?;
                result.push(Some(element));
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "pg-type-chrono")]
    use chrono::TimeZone;

    #[cfg(feature = "pg-type-chrono")]
    macro_rules! test_parse_naive_date {
        ($sql_text:expr, $expected:expr) => {
            let result =
                NaiveDate::from_sql_text(&Type::DATE, $sql_text, &FormatOptions::default())
                    .unwrap();
            assert_eq!(result, $expected);
        };
    }

    #[cfg(feature = "pg-type-chrono")]
    macro_rules! test_parse_naive_datetime {
        ($sql_text:expr, $expected:expr) => {
            let result = NaiveDateTime::from_sql_text(
                &Type::TIMESTAMP,
                $sql_text,
                &FormatOptions::default(),
            )
            .unwrap();
            assert_eq!(result, $expected);
        };
    }

    #[cfg(feature = "pg-type-chrono")]
    macro_rules! test_parse_datetime_fixed_offset {
        ($sql_text:expr, $expected:expr) => {
            let result = DateTime::<FixedOffset>::from_sql_text(
                &Type::TIMESTAMPTZ,
                $sql_text,
                &FormatOptions::default(),
            )
            .unwrap();
            assert_eq!(result, $expected);
        };
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_system_time_pre_epoch_and_micros() {
        let parsed = SystemTime::from_sql_text(
            &Type::TIMESTAMP,
            b"1960-01-01 00:00:00.123456",
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            UNIX_EPOCH.duration_since(parsed).unwrap(),
            Duration::from_micros(315_619_199_876_544)
        );

        let parsed = SystemTime::from_sql_text(
            &Type::TIMESTAMP,
            b"2023-12-25 14:30:45.123456",
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            parsed.duration_since(UNIX_EPOCH).unwrap(),
            Duration::from_micros(1_703_514_645_123_456)
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_naive_time_trimmed_fraction() {
        // PostgreSQL trims trailing zeros in time output, so a stored
        // 14:30:45.123000 comes back as "14:30:45.123", not with all
        // six fractional digits.
        for (input, micros) in [
            (&b"14:30:45"[..], 0),
            (b"14:30:45.1", 100_000),
            (b"14:30:45.12", 120_000),
            (b"14:30:45.123", 123_000),
            (b"14:30:45.123456", 123_456),
        ] {
            let parsed =
                NaiveTime::from_sql_text(&Type::TIME, input, &FormatOptions::default()).unwrap();
            assert_eq!(
                parsed,
                NaiveTime::from_hms_micro_opt(14, 30, 45, micros).unwrap(),
                "input: {}",
                String::from_utf8_lossy(input)
            );
        }
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_naive_time_with_offset() {
        for (input, micros) in [
            ("14:30:45+08", Some(0)),
            ("14:30:45.123-04:30", Some(123_000)),
            ("14:30:45+08x", None),
        ] {
            let parsed =
                NaiveTime::from_sql_text(&Type::TIME, input.as_bytes(), &FormatOptions::default());
            let expected = micros.and_then(|m| NaiveTime::from_hms_micro_opt(14, 30, 45, m));
            assert_eq!(parsed.ok(), expected, "input: {input}");
        }
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_bc_dates() {
        // PostgreSQL renders years before 1 AD with a BC suffix, e.g.
        // DATE '0044-03-15 BC'. Chrono uses astronomical year numbering,
        // so 44 BC is year -43 and 1 BC is year 0. Dropping the suffix
        // would silently read the value back as AD.
        test_parse_naive_date!(
            b"0044-03-15 BC",
            NaiveDate::from_ymd_opt(-43, 3, 15).unwrap()
        );
        test_parse_naive_date!(b"0001-01-01 BC", NaiveDate::from_ymd_opt(0, 1, 1).unwrap());
        // BC leap years are 1 BC, 5 BC, 9 BC, ... (astronomical years
        // 0, -4, -8): PostgreSQL accepts these Feb 29s, 4 BC is not leap
        test_parse_naive_date!(b"0001-02-29 BC", NaiveDate::from_ymd_opt(0, 2, 29).unwrap());
        test_parse_naive_date!(
            b"0005-02-29 BC",
            NaiveDate::from_ymd_opt(-4, 2, 29).unwrap()
        );
        assert!(
            NaiveDate::from_sql_text(&Type::DATE, b"0004-02-29 BC", &FormatOptions::default())
                .is_err()
        );
        test_parse_naive_datetime!(
            b"0001-02-29 12:00:00 BC",
            NaiveDate::from_ymd_opt(0, 2, 29)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
        );
        test_parse_datetime_fixed_offset!(
            b"0005-02-29 12:00:00+00 BC",
            FixedOffset::east_opt(0)
                .unwrap()
                .with_ymd_and_hms(-4, 2, 29, 12, 0, 0)
                .unwrap()
        );
        test_parse_naive_datetime!(
            b"0044-03-15 12:00:00 BC",
            NaiveDate::from_ymd_opt(-43, 3, 15)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
        );
        test_parse_datetime_fixed_offset!(
            b"0044-03-15 12:00:00+00 BC",
            FixedOffset::east_opt(0)
                .unwrap()
                .with_ymd_and_hms(-43, 3, 15, 12, 0, 0)
                .unwrap()
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_five_digit_years() {
        use crate::types::ToSqlText;
        use bytes::BytesMut;

        let noon = |year| {
            NaiveDate::from_ymd_opt(year, 12, 31)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
        };

        // what `ToSqlText` writes can be read back, in every ISO order
        for order in ["ISO, MDY", "ISO, DMY", "ISO, YMD"] {
            let options = FormatOptions {
                date_style: order.into(),
                ..Default::default()
            };

            for year in [9999, 10000, 100000, 262142] {
                let datetime = noon(year);
                let datetime_tz = datetime.and_utc().fixed_offset();

                let mut out = BytesMut::new();
                datetime
                    .date()
                    .to_sql_text(&Type::DATE, &mut out, &options)
                    .unwrap();
                assert_eq!(
                    NaiveDate::from_sql_text(&Type::DATE, &out, &options).unwrap(),
                    datetime.date()
                );

                let mut out = BytesMut::new();
                datetime
                    .to_sql_text(&Type::TIMESTAMP, &mut out, &options)
                    .unwrap();
                assert_eq!(
                    NaiveDateTime::from_sql_text(&Type::TIMESTAMP, &out, &options).unwrap(),
                    datetime
                );

                let mut out = BytesMut::new();
                datetime_tz
                    .to_sql_text(&Type::TIMESTAMPTZ, &mut out, &options)
                    .unwrap();
                assert_eq!(
                    DateTime::<FixedOffset>::from_sql_text(&Type::TIMESTAMPTZ, &out, &options)
                        .unwrap(),
                    datetime_tz
                );

                let dates = vec![Some(datetime.date()), None];
                let mut out = BytesMut::new();
                dates
                    .to_sql_text(&Type::DATE_ARRAY, &mut out, &options)
                    .unwrap();
                assert_eq!(
                    Vec::<Option<NaiveDate>>::from_sql_text(&Type::DATE_ARRAY, &out, &options)
                        .unwrap(),
                    dates
                );

                let datetimes = vec![Some(datetime), None];
                let mut out = BytesMut::new();
                datetimes
                    .to_sql_text(&Type::TIMESTAMP_ARRAY, &mut out, &options)
                    .unwrap();
                assert_eq!(
                    Vec::<Option<NaiveDateTime>>::from_sql_text(
                        &Type::TIMESTAMP_ARRAY,
                        &out,
                        &options
                    )
                    .unwrap(),
                    datetimes
                );

                let datetimes_tz = vec![Some(datetime_tz), None];
                let mut out = BytesMut::new();
                datetimes_tz
                    .to_sql_text(&Type::TIMESTAMPTZ_ARRAY, &mut out, &options)
                    .unwrap();
                assert_eq!(
                    Vec::<Option<DateTime<FixedOffset>>>::from_sql_text(
                        &Type::TIMESTAMPTZ_ARRAY,
                        &out,
                        &options
                    )
                    .unwrap(),
                    datetimes_tz
                );
            }
        }

        // the `T` separator and the signed form
        test_parse_naive_datetime!(b"10000-12-31T12:00:00", noon(10000));
        test_parse_naive_date!(b"+10000-12-31", noon(10000).date());
        test_parse_naive_date!(b"10000-12-31 +08", noon(10000).date());

        // past the range of chrono, and compact forms, are still errors
        for input in ["262144-01-01", "5874897-12-31", "100001231"] {
            let options = FormatOptions::default();
            let input = input.as_bytes();
            assert!(NaiveDate::from_sql_text(&Type::DATE, input, &options).is_err());
            assert!(NaiveDateTime::from_sql_text(&Type::TIMESTAMP, input, &options).is_err());
            assert!(
                DateTime::<FixedOffset>::from_sql_text(&Type::TIMESTAMPTZ, input, &options)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_from_sql_text_for_string() {
        let sql_text = "Hello, World!".as_bytes();
        let result =
            String::from_sql_text(&Type::VARCHAR, sql_text, &FormatOptions::default()).unwrap();
        assert_eq!(result, "Hello, World!");
    }

    #[test]
    fn test_from_sql_text_for_string_keeps_doubled_single_quotes() {
        // Text format on the wire is the raw value, not a SQL string
        // literal: a stored value containing two single quotes is sent
        // as-is and must not collapse to one, matching `ToSqlText`,
        // which writes the value unescaped.
        for value in ["a''b", "''", "it's ''quoted''"] {
            let result =
                String::from_sql_text(&Type::VARCHAR, value.as_bytes(), &FormatOptions::default())
                    .unwrap();
            assert_eq!(result, value);
        }

        // Array elements go through the same decoder.
        let result = Vec::<Option<String>>::from_sql_text(
            &Type::VARCHAR_ARRAY,
            br#"{"a''b",c}"#,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            result,
            vec![Some("a''b".to_string()), Some("c".to_string())]
        );
    }

    #[test]
    fn test_from_sql_text_for_i32() {
        let sql_text = "42".as_bytes();
        let result =
            i32::from_sql_text(&Type::VARCHAR, sql_text, &FormatOptions::default()).unwrap();
        assert_eq!(result, 42);
    }

    #[test]
    fn test_from_sql_text_for_i32_invalid() {
        let sql_text = "not_a_number".as_bytes();
        let result = i32::from_sql_text(&Type::INT4, sql_text, &FormatOptions::default());
        assert!(result.is_err());
    }

    #[test]
    fn test_from_sql_text_for_f64() {
        let sql_text = "1.23".as_bytes();
        let result =
            f64::from_sql_text(&Type::FLOAT8, sql_text, &FormatOptions::default()).unwrap();
        assert_eq!(result, 1.23);
    }

    #[test]
    fn test_from_sql_text_for_f64_invalid() {
        let sql_text = "not_a_number".as_bytes();
        let result = f64::from_sql_text(&Type::FLOAT8, sql_text, &FormatOptions::default());
        assert!(result.is_err());
    }

    #[test]
    fn test_from_sql_text_for_bool() {
        let sql_text = "t".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(result);

        let sql_text = "f".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(!result);

        let sql_text = "TRUE".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(result);

        let sql_text = "FALSE".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(!result);

        let sql_text = "on".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(result);

        let sql_text = "off".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(!result);

        let sql_text = "1".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(result);

        let sql_text = "0".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(!result);

        let sql_text = "y".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(result);

        let sql_text = "n".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(!result);

        let sql_text = "yes".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(result);

        let sql_text = "no".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default()).unwrap();
        assert!(!result);
    }

    #[test]
    fn test_from_sql_text_for_bool_invalid() {
        let sql_text = "not_a_boolean".as_bytes();
        let result = bool::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default());
        assert!(result.is_err());
    }

    #[test]
    fn test_from_sql_text_for_option_string() {
        let sql_text = "Some text".as_bytes();
        let result =
            Option::<String>::from_sql_text(&Type::VARCHAR, sql_text, &FormatOptions::default())
                .unwrap();
        assert_eq!(result, Some("Some text".to_string()));

        let sql_text = "".as_bytes();
        let result =
            Option::<String>::from_sql_text(&Type::VARCHAR, sql_text, &FormatOptions::default())
                .unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_from_sql_text_for_option_i32() {
        let sql_text = "42".as_bytes();
        let result =
            Option::<i32>::from_sql_text(&Type::INT4, sql_text, &FormatOptions::default()).unwrap();
        assert_eq!(result, Some(42));

        let sql_text = "".as_bytes();
        let result =
            Option::<i32>::from_sql_text(&Type::INT4, sql_text, &FormatOptions::default()).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_from_sql_text_for_option_f64() {
        let sql_text = "1.23".as_bytes();
        let result =
            Option::<f64>::from_sql_text(&Type::FLOAT8, sql_text, &FormatOptions::default())
                .unwrap();
        assert_eq!(result, Some(1.23));

        let sql_text = "".as_bytes();
        let result =
            Option::<f64>::from_sql_text(&Type::FLOAT8, sql_text, &FormatOptions::default())
                .unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_from_sql_text_for_option_bool() {
        let sql_text = "t".as_bytes();
        let result =
            Option::<bool>::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default())
                .unwrap();
        assert_eq!(result, Some(true));

        let sql_text = "".as_bytes();
        let result =
            Option::<bool>::from_sql_text(&Type::BOOL, sql_text, &FormatOptions::default())
                .unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_from_sql_text_for_bytea_escape_format() {
        // Hex format keeps working.
        let result =
            Vec::<u8>::from_sql_text(&Type::BYTEA, b"\\x68656c6c6f", &FormatOptions::default())
                .unwrap();
        assert_eq!(result, b"hello");

        // Escape format (bytea_output = escape): printable bytes as-is,
        // backslash doubled, other bytes as \ooo octal.
        let result = Vec::<u8>::from_sql_text(
            &Type::BYTEA,
            b"abcklm*\\251T\\\\\\001",
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, [97, 98, 99, 107, 108, 109, 42, 169, 84, 92, 1]);

        // Empty bytea in escape format.
        let result =
            Vec::<u8>::from_sql_text(&Type::BYTEA, b"", &FormatOptions::default()).unwrap();
        assert_eq!(result, Vec::<u8>::new());

        // Malformed escapes are rejected.
        for invalid in [&b"abc\\"[..], b"abc\\12", b"abc\\xyz"] {
            assert!(
                Vec::<u8>::from_sql_text(&Type::BYTEA, invalid, &FormatOptions::default()).is_err(),
                "expected error for {invalid:?}"
            );
        }
    }

    #[test]
    fn test_from_sql_text_for_vec_option_i32() {
        let sql_text = "{1,2,3}".as_bytes();
        let result = Vec::<Option<i32>>::from_sql_text(
            &Type::INT4_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, vec![Some(1), Some(2), Some(3)]);

        let sql_text = "{}".as_bytes();
        let result = Vec::<Option<i32>>::from_sql_text(
            &Type::INT4_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, Vec::<Option<i32>>::new());

        let sql_text = "".as_bytes();
        let result = Vec::<Option<i32>>::from_sql_text(
            &Type::INT4_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, Vec::<Option<i32>>::new());
    }

    #[test]
    fn test_from_sql_text_for_vec_option_string() {
        let sql_text = "{hello,world}".as_bytes();
        let result = Vec::<Option<String>>::from_sql_text(
            &Type::VARCHAR_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            result,
            vec![Some("hello".to_string()), Some("world".to_string())]
        );

        // Test with quoted strings containing commas
        let sql_text = r#"{"hello,world",test}"#.as_bytes();
        let result = Vec::<Option<String>>::from_sql_text(
            &Type::VARCHAR_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            result,
            vec![Some("hello,world".to_string()), Some("test".to_string())]
        );

        // Test with empty array
        let sql_text = "{}".as_bytes();
        let result = Vec::<Option<String>>::from_sql_text(
            &Type::VARCHAR_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, Vec::<Option<String>>::new());
    }

    #[test]
    fn test_from_sql_text_for_vec_option_bool() {
        let sql_text = "{t,f,true,false}".as_bytes();
        let result = Vec::<Option<bool>>::from_sql_text(
            &Type::BOOL_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            result,
            vec![Some(true), Some(false), Some(true), Some(false)]
        );
    }

    #[test]
    fn test_from_sql_text_for_vec_option_f64() {
        let sql_text = "{1.23,4.56,7.89}".as_bytes();
        let result = Vec::<Option<f64>>::from_sql_text(
            &Type::FLOAT8_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, vec![Some(1.23), Some(4.56), Some(7.89)]);
    }

    #[test]
    fn test_from_sql_text_for_vec_option_with_nulls() {
        // Test that NULL values are converted to None
        let sql_text = "{1,NULL,3,NULL,5}".as_bytes();
        let result = Vec::<Option<i32>>::from_sql_text(
            &Type::INT4_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(result, vec![Some(1), None, Some(3), None, Some(5)]);
    }

    #[test]
    fn test_from_sql_text_for_vec_option_with_dimension_prefix() {
        // PostgreSQL prepends dimension info when a lower bound is not 1,
        // e.g. '[0:2]={1,2,3}'::int[] is output as [0:2]={1,2,3}. The
        // elements are the same; only the indexing differs, which a Vec
        // does not carry.
        for sql_text in ["[0:2]={1,2,3}", "[-2:0]={1,NULL,3}", "[5:7]={1,2,3}"] {
            let result = Vec::<Option<i32>>::from_sql_text(
                &Type::INT4_ARRAY,
                sql_text.as_bytes(),
                &FormatOptions::default(),
            )
            .unwrap();
            let expected = if sql_text.contains("NULL") {
                vec![Some(1), None, Some(3)]
            } else {
                vec![Some(1), Some(2), Some(3)]
            };
            assert_eq!(result, expected, "input: {sql_text}");
        }

        // A dimension whose length disagrees with the element count, or a
        // malformed prefix, is rejected instead of silently misparsed.
        for sql_text in ["[0:1]={1,2,3}", "[0:2]={1,2}", "[0:2]{1,2,3}", "[x:y]={1}"] {
            assert!(
                Vec::<Option<i32>>::from_sql_text(
                    &Type::INT4_ARRAY,
                    sql_text.as_bytes(),
                    &FormatOptions::default(),
                )
                .is_err(),
                "expected error for {sql_text}"
            );
        }
    }

    #[test]
    fn test_from_sql_text_for_nested_array_with_quoted_elements() {
        // Text form, by the array output rules, of
        // select array[array['a,b', 'c'], array['NULL', null], array['x"y', 'z\w'], array['{}', '']]
        let sql_text = br#"{{"a,b",c},{"NULL",NULL},{"x\"y","z\\w"},{"{}",""}}"#;
        let result = Vec::<Option<Vec<Option<String>>>>::from_sql_text(
            &Type::TEXT_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();

        let some = |s: &str| Some(s.to_string());
        assert_eq!(
            result,
            vec![
                Some(vec![some("a,b"), some("c")]),
                Some(vec![some("NULL"), None]),
                Some(vec![some("x\"y"), some("z\\w")]),
                Some(vec![some("{}"), some("")]),
            ]
        );

        let mut out = bytes::BytesMut::new();
        crate::types::ToSqlText::to_sql_text(
            &result,
            &Type::TEXT_ARRAY,
            &mut out,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(&out[..], sql_text);
    }

    #[test]
    fn test_from_sql_text_for_vec_option_string_quoted_null_and_empty() {
        // PostgreSQL quotes the string "NULL" (any case) and the empty
        // string in array output so they can be told apart from a real
        // NULL element, which is emitted unquoted.
        let sql_text = r#"{"NULL",NULL,"","null",hello}"#.as_bytes();
        let result = Vec::<Option<String>>::from_sql_text(
            &Type::VARCHAR_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            result,
            vec![
                Some("NULL".to_string()),
                None,
                Some(String::new()),
                Some("null".to_string()),
                Some("hello".to_string()),
            ]
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_naive_datetime_with_timezone() {
        test_parse_naive_datetime!(
            "2024-11-24 11:00:00+08".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 11, 24)
                .unwrap()
                .and_hms_opt(11, 0, 0)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2024-11-24 11:00:00.123456+08:00".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 11, 24)
                .unwrap()
                .and_hms_micro_opt(11, 0, 0, 123456)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2024-11-24 11:00:00".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 11, 24)
                .unwrap()
                .and_hms_opt(11, 0, 0)
                .unwrap()
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_datetime_fixed_offset_with_timezone() {
        let offset_plus_8 = FixedOffset::east_opt(8 * 3600).unwrap();
        let offset_minus_5 = FixedOffset::west_opt(5 * 3600).unwrap();

        test_parse_datetime_fixed_offset!(
            "2024-11-24 11:00:00+08".as_bytes(),
            offset_plus_8.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2024, 11, 24)
                    .unwrap()
                    .and_hms_opt(3, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2024-11-24 11:00:00+08:00".as_bytes(),
            offset_plus_8.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2024, 11, 24)
                    .unwrap()
                    .and_hms_opt(3, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2024-11-24 11:00:00.123456+08:00".as_bytes(),
            offset_plus_8.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2024, 11, 24)
                    .unwrap()
                    .and_hms_micro_opt(3, 0, 0, 123456)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2024-11-24 11:00:00".as_bytes(),
            Utc.fix().from_utc_datetime(
                &NaiveDate::from_ymd_opt(2024, 11, 24)
                    .unwrap()
                    .and_hms_opt(11, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2024-11-24 11:00:00-05:00".as_bytes(),
            offset_minus_5.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2024, 11, 24)
                    .unwrap()
                    .and_hms_opt(16, 0, 0)
                    .unwrap()
            )
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_datetime_various_formats() {
        // Test various timezone formats that pgjdbc might send
        let test_cases = vec![
            ("2024-11-24 11:00:00+08", "UTC+8"),
            ("2024-11-24 11:00:00+0800", "UTC+8"),
            ("2024-11-24 11:00:00+08:00", "UTC+8"),
            ("2024-11-24 11:00:00-05", "UTC-5"),
            ("2024-11-24 11:00:00-0500", "UTC-5"),
            ("2024-11-24 11:00:00-05:00", "UTC-5"),
            (
                "2024-11-24 11:00:00.123456+08:00",
                "UTC+8 with microseconds",
            ),
            ("2024-11-24 11:00:00", "no timezone (UTC)"),
        ];

        for (input, description) in test_cases {
            let result = DateTime::<FixedOffset>::from_sql_text(
                &Type::TIMESTAMP,
                input.as_bytes(),
                &FormatOptions::default(),
            );
            assert!(
                result.is_ok(),
                "Failed to parse {}: {}",
                description,
                result.unwrap_err()
            );
        }
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_datetime_type_specific_behavior() {
        use chrono::Timelike;

        // Test that DateTime<FixedOffset> preserves timezone
        let sql_text = "2024-11-24 11:00:00+08";

        let result = DateTime::<FixedOffset>::from_sql_text(
            &Type::TIMESTAMPTZ,
            sql_text.as_bytes(),
            &FormatOptions::default(),
        )
        .unwrap();
        let offset = FixedOffset::east_opt(8 * 3600).unwrap();
        assert_eq!(result.offset(), &offset);
        assert_eq!(result.hour(), 11); // Should preserve local time
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_naive_date_with_timezone() {
        test_parse_naive_date!(
            "2024-06-20 +08".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 6, 20).unwrap()
        );
        test_parse_naive_date!(
            "2024-06-20 -05".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 6, 20).unwrap()
        );
        test_parse_naive_date!(
            "2024-06-20 11:00:00+08:00".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 6, 20).unwrap()
        );
        test_parse_naive_date!(
            "2024-06-20".as_bytes(),
            NaiveDate::from_ymd_opt(2024, 6, 20).unwrap()
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_naive_date_iso8601() {
        let expected = NaiveDate::from_ymd_opt(2026, 3, 16).unwrap();
        test_parse_naive_date!("2026-03-16".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00.123".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00.123456".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00+08:00".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00Z".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00.000Z".as_bytes(), expected);
        test_parse_naive_date!("2026-03-16T10:00:00-05:00".as_bytes(), expected);
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_naive_datetime_iso8601() {
        test_parse_naive_datetime!(
            "2026-03-16T10:00:00".as_bytes(),
            NaiveDate::from_ymd_opt(2026, 3, 16)
                .unwrap()
                .and_hms_opt(10, 0, 0)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2026-03-16T10:00:00.123".as_bytes(),
            NaiveDate::from_ymd_opt(2026, 3, 16)
                .unwrap()
                .and_hms_milli_opt(10, 0, 0, 123)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2026-03-16T10:00:00.123456".as_bytes(),
            NaiveDate::from_ymd_opt(2026, 3, 16)
                .unwrap()
                .and_hms_micro_opt(10, 0, 0, 123456)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2026-03-16T10:00:00+08:00".as_bytes(),
            NaiveDate::from_ymd_opt(2026, 3, 16)
                .unwrap()
                .and_hms_opt(10, 0, 0)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2026-03-16T10:00:00Z".as_bytes(),
            NaiveDate::from_ymd_opt(2026, 3, 16)
                .unwrap()
                .and_hms_opt(10, 0, 0)
                .unwrap()
        );
        test_parse_naive_datetime!(
            "2026-03-16T10:00:00.000Z".as_bytes(),
            NaiveDate::from_ymd_opt(2026, 3, 16)
                .unwrap()
                .and_hms_micro_opt(10, 0, 0, 0)
                .unwrap()
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_datetime_fixed_offset_iso8601() {
        let offset_plus_8 = FixedOffset::east_opt(8 * 3600).unwrap();
        let offset_minus_5 = FixedOffset::west_opt(5 * 3600).unwrap();

        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00Z".as_bytes(),
            Utc.fix().from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_opt(10, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00.000Z".as_bytes(),
            Utc.fix().from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_micro_opt(10, 0, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00.123456Z".as_bytes(),
            Utc.fix().from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_micro_opt(10, 0, 0, 123456)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00+08:00".as_bytes(),
            offset_plus_8.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_opt(2, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00.123456+08:00".as_bytes(),
            offset_plus_8.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_micro_opt(2, 0, 0, 123456)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00-05:00".as_bytes(),
            offset_minus_5.from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_opt(15, 0, 0)
                    .unwrap()
            )
        );
        test_parse_datetime_fixed_offset!(
            "2026-03-16T10:00:00".as_bytes(),
            Utc.fix().from_utc_datetime(
                &NaiveDate::from_ymd_opt(2026, 3, 16)
                    .unwrap()
                    .and_hms_opt(10, 0, 0)
                    .unwrap()
            )
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_vec_option_naive_datetime() {
        let sql_text =
            "{2024-01-01 12:30:45,NULL,2024-12-31 23:59:59.123456,2024-12-31 23:59:59.0}"
                .as_bytes();
        let result = Vec::<Option<NaiveDateTime>>::from_sql_text(
            &Type::TIMESTAMP_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            result,
            vec![
                Some(
                    NaiveDate::from_ymd_opt(2024, 1, 1)
                        .unwrap()
                        .and_hms_opt(12, 30, 45)
                        .unwrap()
                ),
                None,
                Some(
                    NaiveDate::from_ymd_opt(2024, 12, 31)
                        .unwrap()
                        .and_hms_micro_opt(23, 59, 59, 123456)
                        .unwrap()
                ),
                Some(
                    NaiveDate::from_ymd_opt(2024, 12, 31)
                        .unwrap()
                        .and_hms_micro_opt(23, 59, 59, 0)
                        .unwrap()
                )
            ]
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_from_sql_text_for_vec_option_datetime_fixed_offset() {
        let sql_text =
            "{2024-01-01 12:30:45+08:00,NULL,2024-12-31 23:59:59.123456-05:00}".as_bytes();
        let result = Vec::<Option<DateTime<FixedOffset>>>::from_sql_text(
            &Type::TIMESTAMPTZ_ARRAY,
            sql_text,
            &FormatOptions::default(),
        )
        .unwrap();

        let offset_plus_8 = FixedOffset::east_opt(8 * 3600).unwrap();
        let offset_minus_5 = FixedOffset::west_opt(5 * 3600).unwrap();

        assert_eq!(result.len(), 3);
        assert!(result[0].is_some());
        assert!(result[1].is_none());
        assert!(result[2].is_some());

        assert_eq!(result[0].as_ref().unwrap().offset(), &offset_plus_8);
        assert_eq!(result[2].as_ref().unwrap().offset(), &offset_minus_5);
    }
}
