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

use risingwave_common::types::{Datum, ListRef, ScalarRefImpl, StructValue};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_expr::aggregate::AggStateDyn;
use risingwave_expr::{ExprError, aggregate};

/// Note that different from `min` and `max`, `first_value` doesn't ignore `NULL` values.
///
/// ```slt
/// statement ok
/// create table t(v1 int, ts int);
///
/// statement ok
/// insert into t values (null, 1), (2, 2), (null, 3);
///
/// query I
/// select first_value(v1 order by ts) from t;
/// ----
/// NULL
///
/// statement ok
/// drop table t;
/// ```
#[aggregate("first_value(any) -> any")]
fn first_value(state: &mut FirstValueState, input: Option<ScalarRefImpl<'_>>) {
    if state.0.is_none() {
        state.0 = Some(input.map(|x| x.into_scalar_impl()));
    }
}

#[derive(Debug, Clone, Default, EstimateSize)]
struct FirstValueState(Option<Datum>);

impl AggStateDyn for FirstValueState {}

impl From<&FirstValueState> for Datum {
    fn from(state: &FirstValueState) -> Self {
        if let Some(state) = &state.0 {
            state.clone()
        } else {
            None
        }
    }
}

/// Note that different from `min` and `max`, `last_value` doesn't ignore `NULL` values.
///
/// ```slt
/// statement ok
/// create table t(v1 int, ts int);
///
/// statement ok
/// insert into t values (null, 1), (2, 2), (null, 3);
///
/// query I
/// select last_value(v1 order by ts) from t;
/// ----
/// NULL
///
/// statement ok
/// drop table t;
/// ```
#[aggregate(
    "last_value(*) -> auto",
    state = "ref",
    type_infer = "|args| Ok(args[0].clone())"
)] // TODO(rc): `last_value(any) -> any`
fn last_value<T>(_: Option<T>, input: Option<T>) -> Option<T> {
    input
}

#[aggregate(
    "internal_last_seen_value(*) -> auto",
    state = "ref",
    internal,
    type_infer = "|args| Ok(args[0].clone())"
)]
fn internal_last_seen_value<T>(state: T, input: T, retract: bool) -> T {
    if retract { state } else { input }
}

/// Selects each struct field from its first eligible row in input order. A selected NULL is
/// a result, not an indication that later rows should be searched. The boolean array contains
/// one eligibility flag per field; false and NULL flags both exclude a row for that field.
///
/// Created by `UnifyFirstLastValueRule` for streaming first/last calls with different FILTERs.
#[aggregate("internal_first_value_fields(any, boolean[]) -> any", internal)]
fn internal_first_value_fields(
    state: &mut FirstValueFieldsState,
    input: Option<ScalarRefImpl<'_>>,
    eligibility: Option<ListRef<'_>>,
) -> Result<(), ExprError> {
    let (Some(input), Some(eligibility)) = (input, eligibility) else {
        return Ok(());
    };
    let ScalarRefImpl::Struct(input) = input else {
        return Err(ExprError::InvalidParam {
            name: "input",
            reason: format!("expect struct input, got {:?}", input).into(),
        });
    };
    let values = input.iter_fields_ref();
    if values.len() != eligibility.len() {
        return Err(ExprError::InvalidParam {
            name: "eligibility",
            reason: "expected one eligibility flag per struct field".into(),
        });
    }
    let fields = state.0.get_or_insert_with(|| vec![None; values.len()]);
    for ((field, value), eligible) in fields
        .iter_mut()
        .zip_eq_fast(values)
        .zip_eq_fast(eligibility.iter())
    {
        if field.is_none() && eligible == Some(ScalarRefImpl::Bool(true)) {
            *field = Some(value.map(|v| v.into_scalar_impl()));
        }
    }
    Ok(())
}

/// For each field, None means no row has been selected; Some(None) means a NULL was selected.
#[derive(Debug, Clone, Default)]
struct FirstValueFieldsState(Option<Vec<Option<Datum>>>);

impl EstimateSize for FirstValueFieldsState {
    fn estimated_heap_size(&self) -> usize {
        self.0.as_ref().map_or(0, |fields| {
            fields.capacity() * std::mem::size_of::<Option<Datum>>()
                + fields
                    .iter()
                    .map(EstimateSize::estimated_heap_size)
                    .sum::<usize>()
        })
    }
}

impl AggStateDyn for FirstValueFieldsState {}

impl From<&FirstValueFieldsState> for Datum {
    fn from(state: &FirstValueFieldsState) -> Self {
        state.0.as_ref().map(|fields| {
            StructValue::new(fields.iter().cloned().map(Option::flatten).collect()).into()
        })
    }
}

#[aggregate("arg_min(any, any) -> any", rewritten)]
fn _arg_min() {}

#[aggregate("arg_max(any, any) -> any", rewritten)]
fn _arg_max() {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use risingwave_common::array::{
        ArrayImpl, BoolArray, DataChunk, ListArray, Op, StreamChunk, StructArray,
    };
    use risingwave_common::test_prelude::DataChunkTestExt;
    use risingwave_common::types::{DataType, ListValue, StructType, StructValue};
    use risingwave_expr::Result;
    use risingwave_expr::aggregate::{AggCall, AggType, PbAggKind, build_append_only};

    fn first_value_fields_call() -> AggCall {
        let struct_type = DataType::Struct(StructType::unnamed([DataType::Int32, DataType::Int32]));
        AggCall {
            agg_type: AggType::Builtin(PbAggKind::InternalFirstValueFields),
            args: [
                (struct_type.clone(), 0),
                (DataType::list(DataType::Boolean), 1),
            ]
            .into_iter()
            .collect(),
            return_type: struct_type,
            column_orders: vec![],
            filter: None,
            distinct: false,
            direct_args: vec![],
        }
    }

    fn struct_chunk(fields: &str, flags: &[[Option<bool>; 2]]) -> StreamChunk {
        let fields = DataChunk::from_pretty(fields);
        let len = fields.capacity();
        assert_eq!(len, flags.len());
        let structs: ArrayImpl = StructArray::from(fields).into();
        let flags: ListArray = flags
            .iter()
            .map(|row| ListValue::new(BoolArray::from_iter(row.iter().copied()).into()))
            .collect();
        StreamChunk::new(
            vec![Op::Insert; len],
            vec![Arc::new(structs), Arc::new(flags.into())],
        )
    }

    #[tokio::test]
    async fn test_first_value_fields_qualifying_null() -> Result<()> {
        let agg = build_append_only(&first_value_fields_call())?;
        let mut state = agg.create_state()?;
        assert_eq!(agg.get_result(&state).await?, None);
        // The first field accepts a NULL. The second skips a non-null value on an
        // ineligible row, and selects a value from a later chunk.
        agg.update(
            &mut state,
            &struct_chunk(
                "i i\n . 9\n 2 8",
                &[[Some(true), Some(false)], [Some(true), None]],
            ),
        )
        .await?;
        agg.update(
            &mut state,
            &struct_chunk(
                "i i\n 3 7\n 4 6",
                &[[Some(true), Some(true)], [Some(true), Some(true)]],
            ),
        )
        .await?;
        assert_eq!(
            agg.get_result(&state).await?,
            Some(StructValue::new(vec![None, Some(7.into())]).into())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_first_value_fields_no_eligible_rows() -> Result<()> {
        let agg = build_append_only(&first_value_fields_call())?;
        let mut state = agg.create_state()?;
        agg.update(
            &mut state,
            &struct_chunk(
                "i i\n 1 5\n 2 6",
                &[[Some(false), None], [None, Some(false)]],
            ),
        )
        .await?;
        assert_eq!(
            agg.get_result(&state).await?,
            Some(StructValue::new(vec![None, None]).into())
        );
        // Ineligible rows must not mark either field as found.
        agg.update(
            &mut state,
            &struct_chunk("i i\n 3 7", &[[Some(true), Some(true)]]),
        )
        .await?;
        assert_eq!(
            agg.get_result(&state).await?,
            Some(StructValue::new(vec![Some(3.into()), Some(7.into())]).into())
        );
        Ok(())
    }
}
