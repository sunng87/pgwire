#[cfg(feature = "pg-type-chrono")]
use std::borrow::Cow;
use std::error::Error;
use std::fmt;
#[cfg(feature = "pg-type-chrono")]
use std::time::SystemTime;

use bytes::{BufMut, BytesMut};
#[cfg(feature = "pg-type-chrono")]
use chrono::offset::Utc;
#[cfg(feature = "pg-type-chrono")]
use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone};
use lazy_regex::{Lazy, Regex, lazy_regex};
use pg_interval::Interval;
#[cfg(feature = "pg-type-serde-json")]
use postgres_types::Json;
use postgres_types::{IsNull, Kind, Type};
#[cfg(feature = "pg-type-rust-decimal")]
use rust_decimal::Decimal;
#[cfg(feature = "pg-type-serde-json")]
use serde::Serialize;
#[cfg(feature = "pg-type-serde-json")]
use serde_json::Value;
#[cfg(feature = "pg-type-uuid")]
use uuid::Uuid;

use crate::types::format::FormatOptions;
use crate::types::format::bytea_output::ByteaOutput;
use crate::types::format::float_digits::ExtraFloatDigits;
use crate::types::format::interval_style::IntervalStyle;

/// Regex to check if an array element needs quoting.
pub static QUOTE_CHECK: Lazy<Regex> = lazy_regex!(r#"^$|["{},\\\s]|^null$"#i);
/// Regex to escape special characters in quoted array elements.
pub static QUOTE_ESCAPE: Lazy<Regex> = lazy_regex!(r#"(["\\])"#);

/// Trait for serializing Rust types to PostgreSQL text format.
pub trait ToSqlText: fmt::Debug {
    /// Converts value to text format of Postgres type.
    ///
    /// This trait is modelled after `ToSql` from postgres-types, which is
    /// for binary encoding.
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized;
}

impl<T> ToSqlText for &T
where
    T: ToSqlText,
{
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        (*self).to_sql_text(ty, out, format_options)
    }
}

impl<T: ToSqlText> ToSqlText for Option<T> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match *self {
            Some(ref val) => val.to_sql_text(ty, out, format_options),
            None => Ok(IsNull::Yes),
        }
    }
}

impl ToSqlText for bool {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        if *self {
            out.put_slice(b"t");
        } else {
            out.put_slice(b"f");
        }
        Ok(IsNull::No)
    }
}

impl ToSqlText for String {
    fn to_sql_text(
        &self,
        ty: &Type,
        w: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&str as ToSqlText>::to_sql_text(&&**self, ty, w, format_options)
    }
}

impl ToSqlText for &str {
    fn to_sql_text(
        &self,
        ty: &Type,
        w: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let quote = matches!(ty.kind(), Kind::Array(_)) && QUOTE_CHECK.is_match(self);

        if quote {
            w.put_u8(b'"');
            w.put_slice(QUOTE_ESCAPE.replace_all(self, r#"\$1"#).as_bytes());
            w.put_u8(b'"');
        } else {
            w.put_slice(self.as_bytes());
        }

        Ok(IsNull::No)
    }
}

macro_rules! impl_to_sql_text {
    ($t:ty) => {
        impl ToSqlText for $t {
            fn to_sql_text(
                &self,
                _ty: &Type,
                w: &mut BytesMut,
                _format_options: &FormatOptions,
            ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
                use std::fmt::Write;
                write!(w, "{}", self)?;
                Ok(IsNull::No)
            }
        }
    };
}

impl_to_sql_text!(i8);
impl_to_sql_text!(i16);
impl_to_sql_text!(i32);
impl_to_sql_text!(i64);
impl_to_sql_text!(u32);

impl ToSqlText for char {
    fn to_sql_text(
        &self,
        ty: &Type,
        w: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // Delegate to `&str` so a char that is an array delimiter, quote,
        // brace, backslash or whitespace is quoted as an array element the
        // same way: unquoted, `vec![',', 'a']` would be written as `{,,a}`
        // and read back as three elements.
        let mut buf = [0u8; 4];
        let text: &str = self.encode_utf8(&mut buf);
        <&str as ToSqlText>::to_sql_text(&text, ty, w, format_options)
    }
}

impl ToSqlText for f32 {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let extra_float_digits = ExtraFloatDigits(format_options.extra_float_digits);
        out.put_slice(extra_float_digits.format_f32(*self).as_bytes());
        Ok(IsNull::No)
    }
}

impl ToSqlText for f64 {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let extra_float_digits = ExtraFloatDigits(format_options.extra_float_digits);
        out.put_slice(extra_float_digits.format_f64(*self).as_bytes());
        Ok(IsNull::No)
    }
}

/// Write the text form of a `bytea` value into `out`.
fn put_bytea_text(bytes: &[u8], mode: ByteaOutput, out: &mut BytesMut) {
    match mode {
        ByteaOutput::Hex => {
            out.put_slice(b"\\x");
            out.put_slice(hex::encode(bytes).as_bytes());
        }
        ByteaOutput::Escape => {
            bytes.iter().for_each(|b| match b {
                0..=31 | 127..=255 => {
                    out.put_slice(b"\\");
                    out.put_slice(format!("{b:03o}").as_bytes());
                }
                92 => out.put_slice(b"\\\\"),
                32..=126 => out.put_u8(*b),
            });
        }
    }
}

impl ToSqlText for &[u8] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let bytea_output =
            ByteaOutput::try_from(format_options.bytea_output.as_str()).map_err(Box::new)?;

        if ty == &Type::BYTEA_ARRAY {
            // As an array element the value is enclosed in quotes, and the
            // array parser treats \" and \\ as escapes, so quotes and
            // backslashes in the element text (the \x prefix, doubled
            // backslashes and \ooo octal escapes in escape format, or a
            // literal quote byte) have to be escaped again.
            let mut content = BytesMut::new();
            put_bytea_text(self, bytea_output, &mut content);
            out.put_u8(b'"');
            for b in &content {
                if matches!(b, b'"' | b'\\') {
                    out.put_u8(b'\\');
                }
                out.put_u8(*b);
            }
            out.put_u8(b'"');
        } else {
            // Scalar values write straight into `out`, with no temp buffer.
            put_bytea_text(self, bytea_output, out);
        }

        Ok(IsNull::No)
    }
}

impl ToSqlText for Vec<u8> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[u8] as ToSqlText>::to_sql_text(&&**self, ty, out, format_options)
    }
}

impl<const N: usize> ToSqlText for [u8; N] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[u8] as ToSqlText>::to_sql_text(&&self[..], ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for SystemTime {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let datetime: DateTime<Utc> = DateTime::<Utc>::from(*self);
        datetime.to_sql_text(ty, out, format_options)
    }
}

// PostgreSQL renders years before 1 AD with a trailing " BC" and never
// signs the year, e.g. "0044-03-15 BC" or "10000-01-01". Chrono uses
// astronomical year numbering (1 BC is year 0, 44 BC is year -43) and
// formats `%Y` with a sign outside of 0 to 9999, so put the year into the
// format string for those.
#[cfg(feature = "pg-type-chrono")]
fn rewrite_year_format(fmt: &str, year: i32) -> Cow<'_, str> {
    if (1..=9999).contains(&year) || !fmt.contains("%Y") {
        Cow::Borrowed(fmt)
    } else if year < 1 {
        let year = format!("{:04}", 1 - year);
        Cow::Owned(format!("{} BC", fmt.replace("%Y", &year)))
    } else {
        Cow::Owned(fmt.replace("%Y", &year.to_string()))
    }
}

/// Write formatted date, time or interval text into `out`, quoted like any
/// other text when it is an array element with a space, e.g.
/// `{"0044-03-15 BC"}` or `{"1 day"}`.
pub(crate) fn write_date_time_text(
    text: impl fmt::Display,
    ty: &Type,
    out: &mut BytesMut,
    format_options: &FormatOptions,
) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
    use std::fmt::Write;

    if matches!(ty.kind(), Kind::Array(_)) {
        text.to_string().to_sql_text(ty, out, format_options)
    } else {
        write!(out, "{text}")?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<Tz: TimeZone> ToSqlText for DateTime<Tz>
where
    Tz::Offset: std::fmt::Display,
{
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use crate::types::format::date_style::DateStyle;

        let date_style = DateStyle::new(&format_options.date_style);

        let fmt = match *ty {
            Type::TIMESTAMP | Type::TIMESTAMP_ARRAY => date_style.full_format_str(),
            Type::TIMESTAMPTZ | Type::TIMESTAMPTZ_ARRAY => &date_style.full_tz_format_smolstr(),
            Type::DATE | Type::DATE_ARRAY => date_style.date_format_str(),
            Type::TIME | Type::TIME_ARRAY => "%H:%M:%S%.6f",
            Type::TIMETZ | Type::TIMETZ_ARRAY => date_style.time_tz_format_str(),
            _ => Err(Box::new(postgres_types::WrongType::new::<DateTime<Tz>>(
                ty.clone(),
            )))?,
        };
        // PostgreSQL adds the minutes and seconds of the offset when they are
        // not zero (`+05:30`), but chrono's `%:::z` always drops them.
        let offset = self.offset().fix().local_minus_utc();
        let fmt: Cow<'_, str> = if offset % 60 != 0 {
            Cow::Owned(fmt.replace("%:::z", "%::z"))
        } else if offset % 3600 != 0 {
            Cow::Owned(fmt.replace("%:::z", "%:z"))
        } else {
            Cow::Borrowed(fmt)
        };
        let fmt = rewrite_year_format(&fmt, self.year());
        write_date_time_text(self.format(&fmt), ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for NaiveDateTime {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use crate::types::format::date_style::DateStyle;

        let date_style = DateStyle::new(&format_options.date_style);

        let fmt = match *ty {
            Type::TIMESTAMP | Type::TIMESTAMP_ARRAY => date_style.full_format_str(),
            Type::DATE | Type::DATE_ARRAY => date_style.date_format_str(),
            Type::TIME | Type::TIME_ARRAY => "%H:%M:%S%.6f",
            _ => Err(Box::new(postgres_types::WrongType::new::<NaiveDateTime>(
                ty.clone(),
            )))?,
        };
        let fmt = rewrite_year_format(fmt, self.year());
        write_date_time_text(self.format(&fmt), ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for NaiveDate {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use crate::types::format::date_style::DateStyle;

        if !matches!(*ty, Type::DATE | Type::DATE_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<NaiveDate>(
                ty.clone(),
            )));
        }

        let date_style = DateStyle::new(&format_options.date_style);
        let fmt = rewrite_year_format(date_style.date_format_str(), self.year());
        write_date_time_text(self.format(&fmt), ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for NaiveTime {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use std::fmt::Write;

        if !matches!(*ty, Type::TIME | Type::TIME_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<NaiveTime>(
                ty.clone(),
            )));
        }
        write!(out, "{}", self.format("%H:%M:%S%.6f"))?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for Duration {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // Convert Duration to Interval and delegate to Interval's implementation
        let interval = Interval::from_duration(*self).ok_or_else(|| {
            Box::new(std::io::Error::other(
                "Duration overflow, cannot convert to Interval",
            ))
        })?;

        interval.to_sql_text(ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-rust-decimal")]
impl ToSqlText for Decimal {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        use std::fmt::Write;

        if !matches!(*ty, Type::NUMERIC | Type::NUMERIC_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<Decimal>(
                ty.clone(),
            )));
        }

        write!(out, "{}", self)?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-uuid")]
impl ToSqlText for Uuid {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        if !matches!(*ty, Type::UUID | Type::UUID_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<Uuid>(ty.clone())));
        }

        out.put_slice(
            self.hyphenated()
                .encode_lower(&mut Uuid::encode_buffer())
                .as_bytes(),
        );
        Ok(IsNull::No)
    }
}

// Serialized JSON contains braces, commas and quotes, so as an array
// element it has to be quoted and escaped the way PostgreSQL emits it,
// e.g. {"{\"a\":1}"}; unquoted it corrupts the array literal.
#[cfg(feature = "pg-type-serde-json")]
fn write_json_text<T: Serialize>(
    value: &T,
    ty: &Type,
    out: &mut BytesMut,
) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
    if matches!(ty.kind(), Kind::Array(_)) {
        let json = serde_json::to_string(value)?;
        out.put_u8(b'"');
        out.put_slice(QUOTE_ESCAPE.replace_all(&json, r#"\$1"#).as_bytes());
        out.put_u8(b'"');
    } else {
        serde_json::ser::to_writer(out.writer(), value)?;
    }
    Ok(IsNull::No)
}

#[cfg(feature = "pg-type-serde-json")]
impl<T: Serialize + fmt::Debug> ToSqlText for Json<T> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        write_json_text(&self.0, ty, out)
    }
}

#[cfg(feature = "pg-type-serde-json")]
impl ToSqlText for Value {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        write_json_text(self, ty, out)
    }
}

impl<T: ToSqlText> ToSqlText for &[T] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(b"{");
        for (i, val) in self.iter().enumerate() {
            if i > 0 {
                out.put_slice(b",");
            }
            // put NULL for null value in array
            if let IsNull::Yes = val.to_sql_text(ty, out, format_options)? {
                out.put_slice(b"NULL");
            }
        }
        out.put_slice(b"}");
        Ok(IsNull::No)
    }
}

impl<T: ToSqlText> ToSqlText for Vec<T> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[T] as ToSqlText>::to_sql_text(&&**self, ty, out, format_options)
    }
}

impl<T: ToSqlText, const N: usize> ToSqlText for [T; N] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[T] as ToSqlText>::to_sql_text(&&self[..], ty, out, format_options)
    }
}

impl ToSqlText for Interval {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let interval_style =
            IntervalStyle::try_from(format_options.interval_style.as_str()).map_err(Box::new)?;
        let text = match interval_style {
            IntervalStyle::Postgres => self.to_postgres(),
            IntervalStyle::PostgresVerbose => self.to_postgres_verbose(),
            IntervalStyle::ISO8601 => self.to_iso_8601(),
            IntervalStyle::SQLStandard => self.to_sql(),
        };
        write_date_time_text(text, ty, out, format_options)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    #[cfg(feature = "pg-type-chrono")]
    use chrono::offset::FixedOffset;

    #[test]
    #[cfg(feature = "pg-type-chrono")]
    fn test_date_time_format() {
        let date = NaiveDate::from_ymd_opt(2023, 3, 5).unwrap();
        let mut buf = BytesMut::new();
        date.to_sql_text(&Type::DATE, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("2023-03-05", String::from_utf8_lossy(buf.freeze().as_ref()));

        let date = NaiveDate::from_ymd_opt(2023, 3, 5).unwrap();
        let mut buf = BytesMut::new();
        assert!(
            date.to_sql_text(&Type::INT8, &mut buf, &FormatOptions::default())
                .is_err()
        );

        let date = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2023, 3, 5).unwrap(),
            NaiveTime::from_hms_opt(10, 20, 00).unwrap(),
        )
        .and_local_timezone(FixedOffset::east_opt(8 * 3600).unwrap())
        .unwrap();

        let mut buf = BytesMut::new();
        date.to_sql_text(&Type::TIMESTAMPTZ, &mut buf, &FormatOptions::default())
            .unwrap();
        // format: 2023-02-01 22:31:49.479895+08
        assert_eq!(
            "2023-03-05 10:20:00.000000+08",
            String::from_utf8_lossy(buf.freeze().as_ref())
        );
    }

    #[cfg(feature = "pg-type-chrono")]
    #[test]
    fn test_date_time_format_years() {
        use crate::types::FromSqlText;

        fn encode(value: &impl ToSqlText, ty: &Type, date_style: &str) -> String {
            let format_options = FormatOptions {
                date_style: date_style.to_string(),
                ..Default::default()
            };
            let mut buf = BytesMut::new();
            value.to_sql_text(ty, &mut buf, &format_options).unwrap();
            String::from_utf8_lossy(&buf).into_owned()
        }

        // chrono year -43 is 44 BC and year 0 is 1 BC
        let datetimes = [(-43, 3, 15), (0, 2, 29), (2023, 12, 25), (10000, 12, 31)].map(
            |(year, month, day)| {
                NaiveDate::from_ymd_opt(year, month, day)
                    .unwrap()
                    .and_hms_opt(12, 0, 0)
                    .unwrap()
            },
        );

        // date, timestamp and timestamptz, as PostgreSQL writes them apart
        // from the fraction digits
        let cases = [
            (
                "ISO, MDY",
                [
                    "0044-03-15 BC|0044-03-15 12:00:00.000000 BC|0044-03-15 12:00:00.000000+00 BC",
                    "0001-02-29 BC|0001-02-29 12:00:00.000000 BC|0001-02-29 12:00:00.000000+00 BC",
                    "2023-12-25|2023-12-25 12:00:00.000000|2023-12-25 12:00:00.000000+00",
                    "10000-12-31|10000-12-31 12:00:00.000000|10000-12-31 12:00:00.000000+00",
                ],
            ),
            (
                "SQL, MDY",
                [
                    "03/15/0044 BC|03/15/0044 12:00:00.000000 BC|03/15/0044 12:00:00.000000 UTC BC",
                    "02/29/0001 BC|02/29/0001 12:00:00.000000 BC|02/29/0001 12:00:00.000000 UTC BC",
                    "12/25/2023|12/25/2023 12:00:00.000000|12/25/2023 12:00:00.000000 UTC",
                    "12/31/10000|12/31/10000 12:00:00.000000|12/31/10000 12:00:00.000000 UTC",
                ],
            ),
            (
                "SQL, DMY",
                [
                    "15/03/0044 BC|15/03/0044 12:00:00.000000 BC|15/03/0044 12:00:00.000000 UTC BC",
                    "29/02/0001 BC|29/02/0001 12:00:00.000000 BC|29/02/0001 12:00:00.000000 UTC BC",
                    "25/12/2023|25/12/2023 12:00:00.000000|25/12/2023 12:00:00.000000 UTC",
                    "31/12/10000|31/12/10000 12:00:00.000000|31/12/10000 12:00:00.000000 UTC",
                ],
            ),
            (
                "German, DMY",
                [
                    "15.03.0044 BC|15.03.0044 12:00:00.000000 BC|15.03.0044 12:00:00.000000 UTC BC",
                    "29.02.0001 BC|29.02.0001 12:00:00.000000 BC|29.02.0001 12:00:00.000000 UTC BC",
                    "25.12.2023|25.12.2023 12:00:00.000000|25.12.2023 12:00:00.000000 UTC",
                    "31.12.10000|31.12.10000 12:00:00.000000|31.12.10000 12:00:00.000000 UTC",
                ],
            ),
            (
                "Postgres, MDY",
                [
                    "03-15-0044 BC|Fri Mar 15 12:00:00.000000 0044 BC|Fri Mar 15 12:00:00.000000 0044 UTC BC",
                    "02-29-0001 BC|Tue Feb 29 12:00:00.000000 0001 BC|Tue Feb 29 12:00:00.000000 0001 UTC BC",
                    "12-25-2023|Mon Dec 25 12:00:00.000000 2023|Mon Dec 25 12:00:00.000000 2023 UTC",
                    "12-31-10000|Sun Dec 31 12:00:00.000000 10000|Sun Dec 31 12:00:00.000000 10000 UTC",
                ],
            ),
            (
                "Postgres, DMY",
                [
                    "15-03-0044 BC|Fri 15 Mar 12:00:00.000000 0044 BC|Fri 15 Mar 12:00:00.000000 0044 UTC BC",
                    "29-02-0001 BC|Tue 29 Feb 12:00:00.000000 0001 BC|Tue 29 Feb 12:00:00.000000 0001 UTC BC",
                    "25-12-2023|Mon 25 Dec 12:00:00.000000 2023|Mon 25 Dec 12:00:00.000000 2023 UTC",
                    "31-12-10000|Sun 31 Dec 12:00:00.000000 10000|Sun 31 Dec 12:00:00.000000 10000 UTC",
                ],
            ),
        ];
        for (style, expected) in cases {
            let encoded = datetimes.map(|datetime| {
                let utc = datetime.and_utc();
                let date = encode(&datetime.date(), &Type::DATE, style);
                let timestamp = encode(&datetime, &Type::TIMESTAMP, style);
                assert_eq!(encode(&datetime, &Type::DATE, style), date);
                assert_eq!(encode(&utc, &Type::DATE, style), date);
                assert_eq!(encode(&utc, &Type::TIMESTAMP, style), timestamp);
                let timestamptz = encode(&utc, &Type::TIMESTAMPTZ, style);
                format!("{date}|{timestamp}|{timestamptz}")
            });
            assert_eq!(encoded, expected, "{style}");
        }

        // BC values round trip through the decoder
        for datetime in &datetimes[..2] {
            let format_options = FormatOptions::default();
            let utc = datetime.and_utc();

            let text = encode(&datetime.date(), &Type::DATE, "ISO, MDY");
            let decoded =
                NaiveDate::from_sql_text(&Type::DATE, text.as_bytes(), &format_options).unwrap();
            assert_eq!(decoded, datetime.date());

            let text = encode(datetime, &Type::TIMESTAMP, "ISO, MDY");
            let decoded =
                NaiveDateTime::from_sql_text(&Type::TIMESTAMP, text.as_bytes(), &format_options)
                    .unwrap();
            assert_eq!(decoded, *datetime);

            let text = encode(&utc, &Type::TIMESTAMPTZ, "ISO, MDY");
            let decoded = DateTime::<FixedOffset>::from_sql_text(
                &Type::TIMESTAMPTZ,
                text.as_bytes(),
                &format_options,
            )
            .unwrap();
            assert_eq!(decoded, utc);
        }

        // array elements with a space are quoted
        let datetimes_with_bc = vec![datetimes[0], datetimes[2]];
        let dates = datetimes_with_bc
            .iter()
            .map(|d| d.date())
            .collect::<Vec<_>>();
        let utcs = datetimes_with_bc
            .iter()
            .map(|d| d.and_utc())
            .collect::<Vec<_>>();
        let cases = [
            (
                "ISO, MDY",
                r#"{"0044-03-15 BC",2023-12-25}"#,
                r#"{"0044-03-15 12:00:00.000000 BC","2023-12-25 12:00:00.000000"}"#,
                r#"{"0044-03-15 12:00:00.000000+00 BC","2023-12-25 12:00:00.000000+00"}"#,
            ),
            (
                "Postgres, MDY",
                r#"{"03-15-0044 BC",12-25-2023}"#,
                r#"{"Fri Mar 15 12:00:00.000000 0044 BC","Mon Dec 25 12:00:00.000000 2023"}"#,
                r#"{"Fri Mar 15 12:00:00.000000 0044 UTC BC","Mon Dec 25 12:00:00.000000 2023 UTC"}"#,
            ),
        ];
        for (style, date, timestamp, timestamptz) in cases {
            assert_eq!(encode(&dates, &Type::DATE_ARRAY, style), date);
            assert_eq!(encode(&datetimes_with_bc, &Type::DATE_ARRAY, style), date);
            assert_eq!(encode(&utcs, &Type::DATE_ARRAY, style), date);
            assert_eq!(
                encode(&datetimes_with_bc, &Type::TIMESTAMP_ARRAY, style),
                timestamp
            );
            assert_eq!(encode(&utcs, &Type::TIMESTAMP_ARRAY, style), timestamp);
            assert_eq!(encode(&utcs, &Type::TIMESTAMPTZ_ARRAY, style), timestamptz);
        }
        let text = encode(&datetimes_with_bc, &Type::TIMESTAMP_ARRAY, "ISO, MDY");
        let decoded = Vec::<Option<NaiveDateTime>>::from_sql_text(
            &Type::TIMESTAMP_ARRAY,
            text.as_bytes(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(decoded, [Some(datetimes[0]), Some(datetimes[2])]);

        // the time types have no year
        let bc = datetimes[0];
        assert_eq!(encode(&bc, &Type::TIME, "ISO, MDY"), "12:00:00.000000");
        assert_eq!(
            encode(&bc.and_utc(), &Type::TIMETZ, "ISO, MDY"),
            "12:00:00.000000+00"
        );
    }

    #[test]
    #[cfg(feature = "pg-type-chrono")]
    fn test_time_zone_offset_format() {
        for (seconds, expected) in [
            (0, "+00"),
            (-5 * 3600, "-05"),
            (5 * 3600 + 1800, "+05:30"),
            (-(3 * 3600 + 1800), "-03:30"),
            (-1800, "-00:30"),
            (4772, "+01:19:32"),
        ] {
            let date = FixedOffset::east_opt(seconds)
                .unwrap()
                .with_ymd_and_hms(2023, 3, 5, 10, 20, 0)
                .unwrap();

            let mut buf = BytesMut::new();
            date.to_sql_text(&Type::TIMESTAMPTZ, &mut buf, &FormatOptions::default())
                .unwrap();
            assert_eq!(
                format!("2023-03-05 10:20:00.000000{expected}"),
                String::from_utf8_lossy(&buf)
            );

            buf.clear();
            date.to_sql_text(&Type::TIMETZ, &mut buf, &FormatOptions::default())
                .unwrap();
            assert_eq!(
                format!("10:20:00.000000{expected}"),
                String::from_utf8_lossy(&buf)
            );
        }
    }

    #[test]
    fn test_interval_array_quoting() {
        use crate::types::FromSqlText;

        fn encode(value: &impl ToSqlText, ty: &Type, interval_style: &str) -> String {
            let format_options = FormatOptions {
                interval_style: interval_style.to_string(),
                ..Default::default()
            };
            let mut buf = BytesMut::new();
            value.to_sql_text(ty, &mut buf, &format_options).unwrap();
            String::from_utf8_lossy(&buf).into_owned()
        }

        // interval, timestamp and timestamptz, as PostgreSQL writes them
        let intervals = [
            Interval::new(1, 2, 50 * 60 * 1_000_000),
            Interval::new(0, 0, 0),
            Interval::new(0, 1, 0),
            Interval::new(0, 0, 1_000_000),
        ];
        let cases = [
            (
                "postgres",
                "1 day",
                r#"{"1 mon 2 days 00:50:00",00:00:00,"1 day",00:00:01}"#,
            ),
            (
                "postgres_verbose",
                "@ 1 day",
                r#"{"@ 1 mon 2 days 50 mins","@ 0","@ 1 day","@ 1 sec"}"#,
            ),
            ("iso_8601", "P1D", "{P1M2DT50M,PT0S,P1D,PT1S}"),
            (
                "sql_standard",
                "1 0:00:00",
                r#"{"+0-1 +2 +0:50:00",0,"1 0:00:00",0:00:01}"#,
            ),
        ];
        for (style, scalar, expected) in cases {
            assert_eq!(
                encode(&intervals.to_vec(), &Type::INTERVAL_ARRAY, style),
                expected,
                "{style}"
            );
            // scalars are not affected
            assert_eq!(
                encode(&intervals[2], &Type::INTERVAL, style),
                scalar,
                "{style}"
            );
        }

        // quoted elements round trip through the decoder
        let text = encode(&intervals.to_vec(), &Type::INTERVAL_ARRAY, "postgres");
        let decoded = Vec::<Option<Interval>>::from_sql_text(
            &Type::INTERVAL_ARRAY,
            text.as_bytes(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(decoded, intervals.map(Some));

        // chrono::Duration delegates to Interval
        #[cfg(feature = "pg-type-chrono")]
        assert_eq!(
            encode(
                &vec![Duration::try_days(1).unwrap()],
                &Type::INTERVAL_ARRAY,
                "postgres"
            ),
            r#"{"1 day"}"#
        );
    }

    #[test]
    fn test_null() {
        let data = vec![None::<i8>, Some(8)];
        let mut buf = BytesMut::new();
        data.to_sql_text(&Type::INT2, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("{NULL,8}", String::from_utf8_lossy(buf.freeze().as_ref()));
    }

    #[test]
    fn test_bool() {
        let yes = true;
        let no = false;

        let mut buf = BytesMut::new();
        yes.to_sql_text(&Type::BOOL, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("t", String::from_utf8_lossy(buf.freeze().as_ref()));

        let mut buf = BytesMut::new();
        no.to_sql_text(&Type::BOOL, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("f", String::from_utf8_lossy(buf.freeze().as_ref()));
    }

    #[test]
    #[cfg(feature = "pg-type-chrono")]
    fn test_array() {
        let date = &[
            NaiveDate::from_ymd_opt(2023, 3, 5).unwrap(),
            NaiveDate::from_ymd_opt(2023, 3, 6).unwrap(),
        ];
        let mut buf = BytesMut::new();
        date.to_sql_text(&Type::DATE_ARRAY, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!(
            "{2023-03-05,2023-03-06}",
            String::from_utf8_lossy(buf.freeze().as_ref())
        );

        let chars = &[
            "{", "abc", "}", "\"", "", "a,b", "null", "NULL", "NULL!", "\\", " ", "\"\"",
        ];
        let mut buf = BytesMut::new();
        chars
            .to_sql_text(&Type::VARCHAR_ARRAY, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!(
            r#"{"{",abc,"}","\"","","a,b","null","NULL",NULL!,"\\"," ","\"\""}"#,
            String::from_utf8_lossy(buf.freeze().as_ref())
        );
    }

    #[test]
    fn test_bytea_array() {
        let data = vec![b"hello", b"world"];
        let mut buf = BytesMut::new();
        data.to_sql_text(&Type::BYTEA_ARRAY, &mut buf, &FormatOptions::default())
            .unwrap();

        assert_eq!(
            "{\"\\\\x68656c6c6f\",\"\\\\x776f726c64\"}",
            String::from_utf8_lossy(buf.freeze().as_ref())
        );
    }

    #[test]
    fn test_bytea_array_escape_format() {
        use crate::types::FromSqlText;

        // With bytea_output = escape, an element's text can contain a
        // double quote, doubled backslashes and \ooo octal escapes.
        // Inside a quoted array element, PostgreSQL treats \" and \\
        // as escapes, so the element text itself has to be escaped
        // again; otherwise the quote ends the element early and the
        // backslashes are eaten by the array parser.
        let data: Vec<&[u8]> = vec![b"a\"b\\c", &[169, 1]];
        let format_options = FormatOptions {
            bytea_output: "escape".to_string(),
            ..FormatOptions::default()
        };
        let mut buf = BytesMut::new();
        data.to_sql_text(&Type::BYTEA_ARRAY, &mut buf, &format_options)
            .unwrap();
        assert_eq!(
            r#"{"a\"b\\\\c","\\251\\001"}"#,
            String::from_utf8_lossy(&buf)
        );

        let decoded =
            Vec::<Option<Vec<u8>>>::from_sql_text(&Type::BYTEA_ARRAY, &buf, &format_options)
                .unwrap();
        assert_eq!(decoded, vec![Some(b"a\"b\\c".to_vec()), Some(vec![169, 1])]);
    }
}
