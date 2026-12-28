use std::error::Error;
use std::io::Cursor;

use bytes::{BufMut, BytesMut};
use postgis::ewkb::{
    self, AsEwkbGeometry, AsEwkbGeometryCollection, AsEwkbLineString, AsEwkbMultiLineString,
    AsEwkbMultiPoint, AsEwkbMultiPolygon, AsEwkbPoint, AsEwkbPolygon, EwkbRead, EwkbWrite,
};
use postgis::srid::WithSrid;
use postgres_types::Type;

use crate::types::format::FormatOptions;
use crate::types::{FromSqlText, ToSqlText};

/// Implements `FromSqlText`/`ToSqlText` for a postgis geometry type and its
/// `WithSrid<_>` wrapper.
///
/// Since postgis 1.0 the geometry types carry coordinates only: reading a
/// bare geometry ignores the SRID in the EWKB and writing one emits none. Use
/// `WithSrid<T>` to keep the SRID in both directions.
macro_rules! impl_postgis_type {
    ($type:ty) => {
        impl<'a> FromSqlText<'a> for $type {
            fn from_sql_text(
                _ty: &Type,
                input: &'a [u8],
                _format_options: &FormatOptions,
            ) -> Result<Self, Box<dyn Error + Sync + Send>>
            where
                Self: Sized,
            {
                read_ewkb::<Self>(input)
            }
        }

        impl ToSqlText for $type {
            fn to_sql_text(
                &self,
                _ty: &Type,
                out: &mut BytesMut,
                _format_options: &FormatOptions,
            ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>>
            where
                Self: Sized,
            {
                write_ewkb(&self.as_ewkb(), out)
            }
        }

        impl<'a> FromSqlText<'a> for WithSrid<$type> {
            fn from_sql_text(
                _ty: &Type,
                input: &'a [u8],
                _format_options: &FormatOptions,
            ) -> Result<Self, Box<dyn Error + Sync + Send>>
            where
                Self: Sized,
            {
                read_ewkb_with_srid::<$type>(input)
            }
        }

        impl ToSqlText for WithSrid<$type> {
            fn to_sql_text(
                &self,
                _ty: &Type,
                out: &mut BytesMut,
                _format_options: &FormatOptions,
            ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>>
            where
                Self: Sized,
            {
                // Write the wrapper itself rather than `self.as_ewkb()`: the
                // latter derefs to the bare geometry and would drop the SRID.
                write_ewkb(self, out)
            }
        }
    };
}

fn read_ewkb<T: EwkbRead>(input: &[u8]) -> Result<T, Box<dyn Error + Sync + Send>> {
    let bytes = hex::decode(input).map_err(Box::new)?;
    let mut cursor = Cursor::new(bytes.as_slice());
    T::read_ewkb(&mut cursor).map_err(|e| Box::new(e) as Box<dyn Error + Sync + Send>)
}

/// `WithSrid<T>` does not implement `EwkbRead`, so this goes through its
/// inherent `read_ewkb` instead.
fn read_ewkb_with_srid<T: EwkbRead>(
    input: &[u8],
) -> Result<WithSrid<T>, Box<dyn Error + Sync + Send>> {
    let bytes = hex::decode(input).map_err(Box::new)?;
    let mut cursor = Cursor::new(bytes.as_slice());
    WithSrid::<T>::read_ewkb(&mut cursor).map_err(|e| Box::new(e) as Box<dyn Error + Sync + Send>)
}

fn write_ewkb<T: EwkbWrite>(
    data: &T,
    out: &mut BytesMut,
) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
    let hex = data.to_hex_ewkb();
    out.put_slice(hex.as_bytes());
    Ok(postgres_types::IsNull::No)
}

impl_postgis_type!(ewkb::Point);
impl_postgis_type!(ewkb::PointZ);
impl_postgis_type!(ewkb::PointM);
impl_postgis_type!(ewkb::PointZM);
impl_postgis_type!(ewkb::LineString);
impl_postgis_type!(ewkb::LineStringZ);
impl_postgis_type!(ewkb::LineStringM);
impl_postgis_type!(ewkb::LineStringZM);
impl_postgis_type!(ewkb::Polygon);
impl_postgis_type!(ewkb::PolygonZ);
impl_postgis_type!(ewkb::PolygonM);
impl_postgis_type!(ewkb::PolygonZM);
impl_postgis_type!(ewkb::MultiPoint);
impl_postgis_type!(ewkb::MultiPointZ);
impl_postgis_type!(ewkb::MultiPointM);
impl_postgis_type!(ewkb::MultiPointZM);
impl_postgis_type!(ewkb::MultiLineString);
impl_postgis_type!(ewkb::MultiLineStringZ);
impl_postgis_type!(ewkb::MultiLineStringM);
impl_postgis_type!(ewkb::MultiLineStringZM);
impl_postgis_type!(ewkb::MultiPolygon);
impl_postgis_type!(ewkb::MultiPolygonZ);
impl_postgis_type!(ewkb::MultiPolygonM);
impl_postgis_type!(ewkb::MultiPolygonZM);
impl_postgis_type!(ewkb::Geometry);
impl_postgis_type!(ewkb::GeometryZ);
impl_postgis_type!(ewkb::GeometryM);
impl_postgis_type!(ewkb::GeometryZM);
impl_postgis_type!(ewkb::GeometryCollection);
impl_postgis_type!(ewkb::GeometryCollectionZ);
impl_postgis_type!(ewkb::GeometryCollectionM);
impl_postgis_type!(ewkb::GeometryCollectionZM);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_point_to_hex() {
        let point = ewkb::Point::new(1.0, 2.0);
        let mut buf = BytesMut::new();
        point
            .to_sql_text(&Type::TEXT, &mut buf, &FormatOptions::default())
            .unwrap();
        let output = String::from_utf8_lossy(&buf[..]);
        assert_eq!(output, "0101000000000000000000F03F0000000000000040");
    }

    #[test]
    fn test_point_with_srid_to_hex() {
        let point = WithSrid::new(ewkb::Point::new(1.0, 2.0), Some(4326));
        let mut buf = BytesMut::new();
        point
            .to_sql_text(&Type::TEXT, &mut buf, &FormatOptions::default())
            .unwrap();
        let output = String::from_utf8_lossy(&buf[..]);
        // 0x20000001: POINT with the SRID flag, followed by SRID 4326.
        assert_eq!(output, "0101000020E6100000000000000000F03F0000000000000040");
    }

    #[test]
    fn test_point_with_srid_roundtrip() {
        let format_options = FormatOptions::default();

        for srid in [Some(4326), None] {
            let point = WithSrid::new(ewkb::Point::new(1.0, 2.0), srid);
            let mut buf = BytesMut::new();
            point
                .to_sql_text(&Type::TEXT, &mut buf, &format_options)
                .unwrap();

            let decoded =
                <WithSrid<ewkb::Point>>::from_sql_text(&Type::TEXT, &buf, &format_options).unwrap();
            assert_eq!(decoded, point);
        }
    }

    #[test]
    fn test_point_without_srid_ignores_srid_on_read() {
        // A bare geometry has no SRID since postgis 1.0, so an SRID in the
        // input is dropped rather than rejected.
        let with_srid = WithSrid::new(ewkb::Point::new(1.0, 2.0), Some(4326));
        let mut buf = BytesMut::new();
        with_srid
            .to_sql_text(&Type::TEXT, &mut buf, &FormatOptions::default())
            .unwrap();

        let decoded =
            ewkb::Point::from_sql_text(&Type::TEXT, &buf, &FormatOptions::default()).unwrap();
        assert_eq!(decoded, ewkb::Point::new(1.0, 2.0));
    }
}
