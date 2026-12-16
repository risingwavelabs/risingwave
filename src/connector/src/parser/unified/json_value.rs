// Copyright 2026 RisingWave Labs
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

use std::fmt::Display;

use jsonbb::ValueRef;
use risingwave_common::types::JsonbVal;
use simd_json::prelude::{
    TypedValue, ValueAsArray, ValueAsObject, ValueAsScalar, ValueObjectAccess,
};
use simd_json::{BorrowedValue, ValueType};

/// A copyable handle to a node whose strings and children borrow the input.
pub(super) trait JsonValue<'a>: Copy + Display {
    fn value_type(self) -> ValueType;
    fn as_str(self) -> Option<&'a str>;
    fn as_bool(self) -> Option<bool>;
    fn as_i64(self) -> Option<i64>;
    fn as_i128(self) -> Option<i128>;
    fn as_u128(self) -> Option<u128>;
    fn as_f64(self) -> Option<f64>;

    fn get(self, key: &str) -> Option<Self>;
    fn object_iter(self) -> Option<impl Iterator<Item = (&'a str, Self)>>;
    fn array_iter(self) -> Option<impl ExactSizeIterator<Item = Self>>;

    /// Materialize only when a SQL JSONB column takes the JSON value directly.
    fn to_jsonb(self) -> Option<JsonbVal>;
}

/// Apply the same checked narrowing conversions to every JSON representation.
pub(super) trait JsonValueExt: Copy {
    fn as_i16(self) -> Option<i16>;
    fn as_i32(self) -> Option<i32>;
    fn as_f32(self) -> Option<f32>;
}

impl<'a, V: JsonValue<'a>> JsonValueExt for V {
    fn as_i16(self) -> Option<i16> {
        self.as_i64()?.try_into().ok()
    }

    fn as_i32(self) -> Option<i32> {
        self.as_i64()?.try_into().ok()
    }

    fn as_f32(self) -> Option<f32> {
        // Keep simd-json's range check when narrowing a double.
        simd_json::StaticNode::F64(self.as_f64()?).as_f32()
    }
}

impl<'a> JsonValue<'a> for &'a BorrowedValue<'a> {
    fn value_type(self) -> ValueType {
        TypedValue::value_type(self)
    }

    fn as_str(self) -> Option<&'a str> {
        ValueAsScalar::as_str(self)
    }

    fn as_bool(self) -> Option<bool> {
        ValueAsScalar::as_bool(self)
    }

    fn as_i64(self) -> Option<i64> {
        ValueAsScalar::as_i64(self)
    }

    fn as_i128(self) -> Option<i128> {
        ValueAsScalar::as_i128(self)
    }

    fn as_u128(self) -> Option<u128> {
        ValueAsScalar::as_u128(self)
    }

    fn as_f64(self) -> Option<f64> {
        ValueAsScalar::as_f64(self)
    }

    fn get(self, key: &str) -> Option<Self> {
        ValueObjectAccess::get(self, key)
    }

    fn object_iter(self) -> Option<impl Iterator<Item = (&'a str, Self)>> {
        Some(self.as_object()?.iter().map(|(k, v)| (k.as_ref(), v)))
    }

    fn array_iter(self) -> Option<impl ExactSizeIterator<Item = Self>> {
        Some(self.as_array()?.iter())
    }

    fn to_jsonb(self) -> Option<JsonbVal> {
        let value: serde_json::Value = self.clone().try_into().ok()?;
        Some(value.into())
    }
}

impl<'a> JsonValue<'a> for ValueRef<'a> {
    fn value_type(self) -> ValueType {
        match self {
            ValueRef::Null => ValueType::Null,
            ValueRef::Bool(_) => ValueType::Bool,
            ValueRef::String(_) => ValueType::String,
            ValueRef::Array(_) => ValueType::Array,
            ValueRef::Object(_) => ValueType::Object,
            // Match simd-json, which reports nonnegative integer tokens as unsigned.
            ValueRef::Number(n) if n.is_u64() => ValueType::U64,
            ValueRef::Number(n) if n.is_i64() => ValueType::I64,
            ValueRef::Number(_) => ValueType::F64,
        }
    }

    fn as_str(self) -> Option<&'a str> {
        ValueRef::as_str(self)
    }

    fn as_bool(self) -> Option<bool> {
        ValueRef::as_bool(self)
    }

    fn as_i64(self) -> Option<i64> {
        ValueRef::as_i64(self)
    }

    fn as_i128(self) -> Option<i128> {
        self.as_i64()
            .map(i128::from)
            .or_else(|| self.as_u64().map(i128::from))
    }

    fn as_u128(self) -> Option<u128> {
        self.as_u64().map(u128::from)
    }

    fn as_f64(self) -> Option<f64> {
        ValueRef::as_f64(self)
    }

    fn get(self, key: &str) -> Option<Self> {
        ValueRef::get(self, key)
    }

    fn object_iter(self) -> Option<impl Iterator<Item = (&'a str, Self)>> {
        Some(self.as_object()?.iter())
    }

    fn array_iter(self) -> Option<impl ExactSizeIterator<Item = Self>> {
        Some(self.as_array()?.iter())
    }

    fn to_jsonb(self) -> Option<JsonbVal> {
        Some(self.to_owned().into())
    }
}
