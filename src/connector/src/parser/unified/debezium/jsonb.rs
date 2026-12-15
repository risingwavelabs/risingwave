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

use std::cell::OnceCell;
use std::collections::HashMap;

use itertools::Itertools;
use jsonbb::ValueRef;
use risingwave_common::types::{DataType, DatumCow};
use simd_json::ObjectHasher;
use unicase::Ascii;

use super::{AFTER, BEFORE, OP, SOURCE};
use crate::parser::unified::json::{JsonParseOptions, json_object_get_case_insensitive};
use crate::parser::unified::{Access, AccessError, AccessResult};

/// Shared CDC already stores the Debezium envelope as JSONB.
pub(crate) struct DebeziumJsonbAccess<'a> {
    root: ValueRef<'a>,
    op: Option<ValueRef<'a>>,
    before: Option<RowImage<'a>>,
    after: Option<RowImage<'a>>,
    source: Option<ValueRef<'a>>,
    options: &'a JsonParseOptions,
}

impl<'a> DebeziumJsonbAccess<'a> {
    pub(crate) fn new(event: ValueRef<'a>, options: &'a JsonParseOptions) -> Self {
        // Match the optional envelope handled by DebeziumJsonAccessBuilder.
        let root = event.get("payload").unwrap_or(event);
        // One pass avoids a separate case-insensitive scan for every absent prefix.
        let (mut op, mut before, mut after, mut source) = (None, None, None, None);
        if let Some(object) = root.as_object() {
            for (key, value) in object.iter() {
                let (slot, canonical) = if key.eq_ignore_ascii_case(OP) {
                    (&mut op, OP)
                } else if key.eq_ignore_ascii_case(BEFORE) {
                    (&mut before, BEFORE)
                } else if key.eq_ignore_ascii_case(AFTER) {
                    (&mut after, AFTER)
                } else if key.eq_ignore_ascii_case(SOURCE) {
                    (&mut source, SOURCE)
                } else {
                    continue;
                };
                // Prefer exact spelling, otherwise keep the first case-insensitive match.
                if key == canonical || slot.is_none() {
                    *slot = Some(value);
                }
            }
        }
        Self {
            root,
            op,
            before: before.map(RowImage::new),
            after: after.map(RowImage::new),
            source,
            options,
        }
    }
}

// An update can carry two wide images. Only index the one requested by DebeziumChangeEvent.
struct RowImage<'a> {
    value: ValueRef<'a>,
    index: OnceCell<HashMap<Ascii<&'a str>, Option<ValueRef<'a>>, ObjectHasher>>,
}

impl<'a> RowImage<'a> {
    fn new(value: ValueRef<'a>) -> Self {
        Self {
            value,
            index: OnceCell::new(),
        }
    }

    fn get(&self, name: &str) -> Option<ValueRef<'a>> {
        let row = self.value.as_object()?;
        let index = self.index.get_or_init(|| {
            let mut fields = HashMap::with_capacity_and_hasher(row.len(), ObjectHasher::default());
            for (key, value) in row.iter() {
                // Mark the entry as ambiguous when keys like "id" and "ID" share it.
                fields
                    .entry(Ascii::new(key))
                    .and_modify(|v| *v = None)
                    .or_insert(Some(value));
            }
            fields
        });
        match index.get(&Ascii::new(name)) {
            None => None,
            Some(Some(value)) => Some(*value),
            // For ambiguous keys, prefer an exact match. Otherwise the first
            // case-insensitive match wins, which can differ between JSONB and
            // SIMD JSON because they iterate over keys in different orders.
            Some(None) => json_object_get_case_insensitive(self.value, name),
        }
    }
}

impl<'data> Access for DebeziumJsonbAccess<'data> {
    fn access<'a>(&'a self, path: &[&str], type_expected: &DataType) -> AccessResult<DatumCow<'a>> {
        let missing = |idx: usize| AccessError::Undefined {
            name: path[idx].to_owned(),
            path: path[..idx].iter().join("."),
        };
        let field = |image: &Option<RowImage<'data>>, name: &str| {
            image
                .as_ref()
                .ok_or_else(|| missing(0))?
                .get(name)
                .ok_or_else(|| missing(1))
        };
        let value = match path {
            [OP] => self.op.ok_or_else(|| missing(0))?,
            [BEFORE, name] => field(&self.before, name)?,
            [AFTER, name] => field(&self.after, name)?,
            [SOURCE, name] => {
                let source = self.source.ok_or_else(|| missing(0))?;
                json_object_get_case_insensitive(source, name).ok_or_else(|| missing(1))?
            }
            // Transaction fields (status and id) and any other paths start at the root.
            _ => {
                let mut value = self.root;
                for (idx, key) in path.iter().enumerate() {
                    value =
                        json_object_get_case_insensitive(value, key).ok_or_else(|| missing(idx))?;
                }
                value
            }
        };
        self.options.parse(value, type_expected)
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::types::{
        DEBEZIUM_UNAVAILABLE_VALUE, JsonbVal, Scalar, ScalarRefImpl, StructType,
    };

    use super::*;
    use crate::parser::unified::json::{
        BigintUnsignedHandlingMode, JsonAccess, JsonParseOptions, NumericHandling, TimeHandling,
        TimestampHandling, TimestamptzHandling,
    };

    #[test]
    fn test_index_only_requested_image() {
        let jsonb: JsonbVal = r#"{"payload":{
            "OP":"d","op":"u","BEFORE":{"ID":1},"AFTER":{"ID":2},"SOURCE":{"DB":"test"}
        }}"#
        .parse()
        .unwrap();
        let options = JsonParseOptions::DEFAULT;
        let access = DebeziumJsonbAccess::new(jsonb.as_scalar_ref().into(), &options);
        let before = access.before.as_ref().unwrap();
        let after = access.after.as_ref().unwrap();
        for (path, expected) in [(&["op"][..], "u"), (&["source", "db"][..], "test")] {
            assert_eq!(
                access.access(path, &DataType::Varchar).unwrap(),
                DatumCow::Borrowed(Some(ScalarRefImpl::Utf8(expected)))
            );
        }
        assert!(after.index.get().is_none());
        assert_eq!(
            access.access(&["after", "id"], &DataType::Int64).unwrap(),
            DatumCow::Owned(Some(2_i64.into()))
        );
        assert!(after.index.get().is_some());
        assert!(before.index.get().is_none());
    }

    #[test]
    fn test_missing_prefix_and_field() {
        let jsonb: JsonbVal = r#"{"op":"c","before":null,"source":{}}"#.parse().unwrap();
        let options = JsonParseOptions::DEFAULT;
        let access = DebeziumJsonbAccess::new(jsonb.as_scalar_ref().into(), &options);
        for (keys, missing_name, missing_path) in [
            (["after", "id"], "after", ""),
            (["before", "id"], "id", "before"),
            (["source", "db"], "db", "source"),
        ] {
            assert!(matches!(
                access.access(&keys, &DataType::Varchar),
                Err(AccessError::Undefined { name, path }) if name == missing_name && path == missing_path
            ));
        }
    }

    #[test]
    fn test_debezium_jsonb_access() {
        let options = JsonParseOptions::new_for_debezium(
            TimestamptzHandling::Milli,
            TimestampHandling::Micro,
            TimeHandling::Micro,
            NumericHandling::Relax {
                string_parsing: false,
            },
            BigintUnsignedHandlingMode::Long,
            true,
        );
        let event = serde_json::json!({
            "op": "u",
            "before": {"id": 0},
            "after": {
                "ID": 9_007_199_254_740_993_i64, "id": 1, "big": u64::MAX,
                "small": 32767, "int": 32768, "real": 1.25, "large_float": 3.5e38,
                "name": "café", "empty": null, "flag": true, "ts": 1_695_277_757_000_000_i64,
                "doc": r#"{"nested":[1,2]}"#, "toast": DEBEZIUM_UNAVAILABLE_VALUE,
                "nested": {"items": [1.5, null, -2.75]},
                "geo": {"srid": 4326, "wkb": "AQID"},
            },
            "source": {"ts_ms": 1_695_277_757_000_i64},
        });
        let jsonb = JsonbVal::from(event);
        let mut bytes = jsonb.to_string().into_bytes();
        let simd = JsonAccess::new_with_options(
            simd_json::to_borrowed_value(&mut bytes).unwrap(),
            &options,
        );
        let root: jsonbb::ValueRef<'_> = jsonb.as_scalar_ref().into();
        let direct = DebeziumJsonbAccess::new(root, &options);
        for (name, ty) in [
            ("ID", DataType::Int64),
            ("id", DataType::Int64),
            ("small", DataType::Int16),
            ("int", DataType::Int32),
            ("real", DataType::Float32),
            ("NAME", DataType::Varchar),
            ("empty", DataType::Varchar),
            ("ts", DataType::Timestamp),
            ("doc", DataType::Jsonb),
            ("toast", DataType::Jsonb),
            ("geo", DataType::Bytea),
            (
                "nested",
                DataType::Struct(StructType::new([(
                    "ITEMS",
                    DataType::list(DataType::Float64),
                )])),
            ),
        ] {
            let path = ["after", name];
            let expected = simd.access(&path, &ty).unwrap();
            assert_eq!(direct.access(&path, &ty).unwrap(), expected, "{name}");
        }
        for (name, ty) in [
            ("int", DataType::Int16),
            ("ID", DataType::Int32),
            ("large_float", DataType::Float32),
        ] {
            assert!(matches!(
                simd.access(&["after", name], &ty),
                Err(AccessError::TypeError { .. })
            ));
            assert!(matches!(
                direct.access(&["after", name], &ty),
                Err(AccessError::TypeError { .. })
            ));
        }
        for (path, ty) in [
            (&["op"][..], DataType::Varchar),
            (&["before", "id"][..], DataType::Int64),
            (&["source", "ts_ms"][..], DataType::Int64),
        ] {
            let expected = simd.access(path, &ty).unwrap();
            assert_eq!(direct.access(path, &ty).unwrap(), expected);
        }
        // Compare the indexed path with an unindexed lookup on the same JSONB object.
        assert_eq!(
            direct.access(&["after", "Id"], &DataType::Int64).unwrap(),
            direct.access(&["AFTER", "Id"], &DataType::Int64).unwrap()
        );
        assert_eq!(
            direct
                .access(&["after", "EMPTY"], &DataType::Int64)
                .unwrap(),
            DatumCow::NULL
        );
        assert!(matches!(
            direct
                .access(&["after", "name"], &DataType::Varchar)
                .unwrap(),
            DatumCow::Borrowed(Some(ScalarRefImpl::Utf8("café")))
        ));
        for (name, ty) in [("id", DataType::Bytea), ("name", DataType::Int16)] {
            let path = ["after", name];
            assert_eq!(
                direct.access(&path, &ty).unwrap_err().to_string(),
                simd.access(&path, &ty).unwrap_err().to_string(),
            );
        }
        for accessor in [&direct as &dyn Access, &simd] {
            assert_eq!(
                accessor
                    .access(&["after", "empty"], &DataType::Int64)
                    .unwrap(),
                DatumCow::NULL
            );
            assert!(matches!(
                accessor.access(&["after", "flag"], &DataType::Int64),
                Err(AccessError::TypeError { .. })
            ));
            assert!(matches!(
                accessor.access(&["after", "big"], &DataType::Int64),
                Err(AccessError::TypeError { .. })
            ));
            assert!(
                matches!(accessor.access(&["after", "missing"], &DataType::Int64),
                Err(AccessError::Undefined { name, path }) if name == "missing" && path == "after")
            );
        }
    }
}
