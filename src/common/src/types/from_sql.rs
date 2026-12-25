// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use postgres_types::{FromSql, Type};
use risingwave_common::types::{
    Date, Interval, JsonbVal, ScalarImpl, Time, Timestamp, Timestamptz,
};

impl<'a> FromSql<'a> for ScalarImpl {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(match *ty {
            Type::BOOL => ScalarImpl::from(bool::from_sql(ty, raw)?),
            Type::INT2 => ScalarImpl::from(i16::from_sql(ty, raw)?),
            Type::INT4 => ScalarImpl::from(i32::from_sql(ty, raw)?),
            Type::INT8 => ScalarImpl::from(i64::from_sql(ty, raw)?),
            Type::FLOAT4 => ScalarImpl::from(f32::from_sql(ty, raw)?),
            Type::FLOAT8 => ScalarImpl::from(f64::from_sql(ty, raw)?),
            Type::DATE => ScalarImpl::from(Date::from_sql(ty, raw)?),
            Type::TIME => ScalarImpl::from(Time::from_sql(ty, raw)?),
            Type::TIMESTAMP => ScalarImpl::from(Timestamp::from_sql(ty, raw)?),
            Type::TIMESTAMPTZ => ScalarImpl::from(Timestamptz::from_sql(ty, raw)?),
            Type::JSON | Type::JSONB => ScalarImpl::from(JsonbVal::from_sql(ty, raw)?),
            Type::INTERVAL => ScalarImpl::from(Interval::from_sql(ty, raw)?),
            Type::BYTEA => ScalarImpl::from(Vec::<u8>::from_sql(ty, raw)?.into_boxed_slice()),
            Type::VARCHAR | Type::TEXT | Type::BPCHAR => {
                ScalarImpl::from(String::from_sql(ty, raw)?)
            }
            ref ty
                if (ty.name() == "citext"
                    || ty.name() == "ltree"
                    || ty.name() == "lquery"
                    || ty.name() == "ltxtquery") =>
            {
                ScalarImpl::from(String::from_sql(ty, raw)?)
            }
            // PostGIS spatial types: read as EWKB bytes.
            ref ty if matches!(ty.name(), "geometry" | "geography") => {
                ScalarImpl::from(Vec::<u8>::from_sql(ty, raw)?.into_boxed_slice())
            }
            // Serial, Int256, Struct, List and Decimal are not supported here
            // Note: The Decimal type is specially handled in the `ScalarAdapter`.
            _ => {
                bail_not_implemented!("the postgres decoding for {ty} is unsupported")
            }
        })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::BOOL
                | Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::DATE
                | Type::TIME
                | Type::TIMESTAMP
                | Type::TIMESTAMPTZ
                | Type::JSON
                | Type::JSONB
                | Type::INTERVAL
                | Type::BYTEA
                | Type::VARCHAR
                | Type::TEXT
                | Type::BPCHAR
        ) || (ty.name() == "citext"
            || ty.name() == "ltree"
            || ty.name() == "lquery"
            || ty.name() == "ltxtquery"
            || ty.name() == "geography"
            || ty.name() == "geometry")
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    use postgres_types::{FromSql, IsNull, ToSql, Type};
    use proptest::prelude::*;
    use rust_decimal::Decimal as RustDecimal;

    use crate::types::{
        Date, Decimal, Interval, JsonbVal, ScalarImpl, Serial, Time, Timestamp, Timestamptz,
    };

    /// Encodes `value` as a postgres binary value of type `ty`, then decodes it back.
    fn round_trip(value: &ScalarImpl, ty: &Type) -> Result<ScalarImpl, TestCaseError> {
        let mut buf = BytesMut::new();
        let is_null = value
            .to_sql(ty, &mut buf)
            .map_err(|e| TestCaseError::fail(format!("failed to encode {value:?} as {ty}: {e}")))?;
        prop_assert!(matches!(is_null, IsNull::No));
        ScalarImpl::from_sql(ty, &buf)
            .map_err(|e| TestCaseError::fail(format!("failed to decode {value:?} as {ty}: {e}")))
    }

    fn assert_round_trip(value: ScalarImpl, ty: &Type) -> Result<(), TestCaseError> {
        let decoded = round_trip(&value, ty)?;
        prop_assert_eq!(decoded, value);
        Ok(())
    }

    fn arb_date() -> impl Strategy<Value = NaiveDate> {
        (NaiveDate::MIN.num_days_from_ce()..=NaiveDate::MAX.num_days_from_ce())
            .prop_map(|days| NaiveDate::from_num_days_from_ce_opt(days).unwrap())
    }

    /// Postgres stores times with microsecond precision, so sub-microsecond
    /// parts and leap seconds are not generated.
    fn arb_time() -> impl Strategy<Value = NaiveTime> {
        (0..86_400u32, 0..1_000_000u32).prop_map(|(secs, micros)| {
            NaiveTime::from_num_seconds_from_midnight_opt(secs, micros * 1_000).unwrap()
        })
    }

    fn arb_decimal() -> impl Strategy<Value = Decimal> {
        // The largest mantissa `rust_decimal` can hold is 2^96 - 1.
        const MAX_MANTISSA: i128 = (1 << 96) - 1;
        prop_oneof![
            Just(Decimal::NaN),
            Just(Decimal::PositiveInf),
            Just(Decimal::NegativeInf),
            (-MAX_MANTISSA..=MAX_MANTISSA, 0..=28u32).prop_map(|(mantissa, scale)| {
                Decimal::Normalized(RustDecimal::from_i128_with_scale(mantissa, scale))
            }),
        ]
    }

    fn arb_json() -> impl Strategy<Value = serde_json::Value> {
        use serde_json::Value;
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::from),
            any::<f64>()
                .prop_filter("JSON numbers are finite", |f| f.is_finite())
                .prop_map(Value::from),
            any::<String>().prop_map(Value::String),
        ];
        leaf.prop_recursive(4, 32, 8, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..8).prop_map(Value::Array),
                prop::collection::btree_map(any::<String>(), inner, 0..8)
                    .prop_map(|map| Value::Object(map.into_iter().collect())),
            ]
        })
    }

    proptest! {
        #[test]
        fn bool_round_trip(v in any::<bool>()) {
            assert_round_trip(ScalarImpl::Bool(v), &Type::BOOL)?;
        }

        #[test]
        fn int16_round_trip(v in any::<i16>()) {
            assert_round_trip(ScalarImpl::Int16(v), &Type::INT2)?;
        }

        #[test]
        fn int32_round_trip(v in any::<i32>()) {
            assert_round_trip(ScalarImpl::Int32(v), &Type::INT4)?;
        }

        #[test]
        fn int64_round_trip(v in any::<i64>()) {
            assert_round_trip(ScalarImpl::Int64(v), &Type::INT8)?;
        }

        #[test]
        fn serial_decodes_as_int64(v in any::<i64>()) {
            // There is no postgres serial type on the wire, so a serial comes back as an int8.
            let decoded = round_trip(&ScalarImpl::Serial(Serial::from(v)), &Type::INT8)?;
            prop_assert_eq!(decoded, ScalarImpl::Int64(v));
        }

        #[test]
        fn float32_round_trip(v in any::<f32>()) {
            assert_round_trip(ScalarImpl::Float32(v.into()), &Type::FLOAT4)?;
        }

        #[test]
        fn float64_round_trip(v in any::<f64>()) {
            assert_round_trip(ScalarImpl::Float64(v.into()), &Type::FLOAT8)?;
        }

        #[test]
        fn utf8_round_trip(
            v in any::<String>(),
            ty in prop_oneof![Just(Type::TEXT), Just(Type::VARCHAR), Just(Type::BPCHAR)],
        ) {
            assert_round_trip(ScalarImpl::Utf8(v.into()), &ty)?;
        }

        #[test]
        fn bytea_round_trip(v in any::<Vec<u8>>()) {
            assert_round_trip(ScalarImpl::Bytea(v.into()), &Type::BYTEA)?;
        }

        #[test]
        fn date_round_trip(v in arb_date()) {
            assert_round_trip(ScalarImpl::Date(Date::from(v)), &Type::DATE)?;
        }

        #[test]
        fn time_round_trip(v in arb_time()) {
            assert_round_trip(ScalarImpl::Time(Time::from(v)), &Type::TIME)?;
        }

        #[test]
        fn timestamp_round_trip(date in arb_date(), time in arb_time()) {
            let v = Timestamp::from(NaiveDateTime::new(date, time));
            assert_round_trip(ScalarImpl::Timestamp(v), &Type::TIMESTAMP)?;
        }

        #[test]
        fn timestamptz_round_trip(
            micros in DateTime::<Utc>::MIN_UTC.timestamp_micros()
                ..=DateTime::<Utc>::MAX_UTC.timestamp_micros(),
        ) {
            let v = Timestamptz::from_micros(micros).unwrap();
            assert_round_trip(ScalarImpl::Timestamptz(v), &Type::TIMESTAMPTZ)?;
        }

        #[test]
        fn interval_round_trip(months in any::<i32>(), days in any::<i32>(), usecs in any::<i64>()) {
            let v = Interval::from_month_day_usec(months, days, usecs);
            // `Interval` equality normalizes months and days, so compare each field.
            let ScalarImpl::Interval(decoded) = round_trip(&ScalarImpl::Interval(v), &Type::INTERVAL)?
            else {
                return Err(TestCaseError::fail("decoded value is not an interval"));
            };
            prop_assert_eq!(
                (decoded.months(), decoded.days(), decoded.usecs()),
                (months, days, usecs)
            );
        }

        #[test]
        fn jsonb_round_trip(
            v in arb_json(),
            ty in prop_oneof![Just(Type::JSON), Just(Type::JSONB)],
        ) {
            assert_round_trip(ScalarImpl::Jsonb(JsonbVal::from(v)), &ty)?;
        }

        #[test]
        fn decimal_round_trip(v in arb_decimal()) {
            // `ScalarImpl` can only encode a numeric. Decoding one goes through
            // `ScalarAdapter` in the connector crate, so check `Decimal` directly here.
            let mut buf = BytesMut::new();
            ScalarImpl::Decimal(v).to_sql(&Type::NUMERIC, &mut buf).unwrap();
            prop_assert_eq!(Decimal::from_sql(&Type::NUMERIC, &buf).unwrap(), v);
        }
    }
}
