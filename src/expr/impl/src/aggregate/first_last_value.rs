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

use risingwave_common::types::{Datum, ScalarRefImpl, StructValue};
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

/// Takes a struct as input and returns a struct of the same type, where each field is the first
/// non-null value of that field, in input order. A field that is null in every input row is null
/// in the output, and the result is null when there is no input row.
///
/// This is an internal function. The optimizer creates it to merge multiple
/// `first_value(x ORDER BY ..) FILTER (WHERE x IS NOT NULL AND ..)` calls into one aggregation
/// state. See `UnifyFirstLastValueRule`.
#[aggregate("internal_first_non_null_fields(any) -> any", internal)]
fn internal_first_non_null_fields(
    state: &mut FirstNonNullFieldsState,
    input: Option<ScalarRefImpl<'_>>,
) -> Result<(), ExprError> {
    let Some(input) = input else {
        return Ok(());
    };
    let ScalarRefImpl::Struct(input) = input else {
        return Err(ExprError::InvalidParam {
            name: "input",
            reason: format!("expect struct input, got {:?}", input).into(),
        });
    };
    let fields = state
        .0
        .get_or_insert_with(|| vec![None; input.iter_fields_ref().len()]);
    for (field, value) in fields.iter_mut().zip_eq_fast(input.iter_fields_ref()) {
        if field.is_none()
            && let Some(value) = value
        {
            *field = Some(value.into_scalar_impl());
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
struct FirstNonNullFieldsState(Option<Vec<Datum>>);

impl EstimateSize for FirstNonNullFieldsState {
    fn estimated_heap_size(&self) -> usize {
        self.0.as_ref().map_or(0, |fields| {
            fields.capacity() * std::mem::size_of::<Datum>()
                + fields
                    .iter()
                    .map(|f| f.estimated_heap_size())
                    .sum::<usize>()
        })
    }
}

impl AggStateDyn for FirstNonNullFieldsState {}

impl From<&FirstNonNullFieldsState> for Datum {
    fn from(state: &FirstNonNullFieldsState) -> Self {
        state
            .0
            .as_ref()
            .map(|fields| StructValue::new(fields.clone()).into())
    }
}

#[aggregate("arg_min(any, any) -> any", rewritten)]
fn _arg_min() {}

#[aggregate("arg_max(any, any) -> any", rewritten)]
fn _arg_max() {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use risingwave_common::array::{ArrayImpl, DataChunk, Op, StreamChunk, StructArray};
    use risingwave_common::test_prelude::DataChunkTestExt;
    use risingwave_common::types::{DataType, StructType, StructValue};
    use risingwave_expr::Result;
    use risingwave_expr::aggregate::{AggCall, AggType, PbAggKind, build_append_only};

    fn first_non_null_fields_call() -> AggCall {
        let struct_type = DataType::Struct(StructType::unnamed([DataType::Int32, DataType::Int32]));
        AggCall {
            agg_type: AggType::Builtin(PbAggKind::InternalFirstNonNullFields),
            args: [(struct_type.clone(), 0)].into_iter().collect(),
            return_type: struct_type,
            column_orders: vec![],
            filter: None,
            distinct: false,
            direct_args: vec![],
        }
    }

    fn struct_chunk(fields: &str) -> StreamChunk {
        let fields = DataChunk::from_pretty(fields);
        let len = fields.capacity();
        let structs: ArrayImpl = StructArray::from(fields).into();
        StreamChunk::new(vec![Op::Insert; len], vec![Arc::new(structs)])
    }

    #[tokio::test]
    async fn test_first_non_null_fields() -> Result<()> {
        let agg = build_append_only(&first_non_null_fields_call())?;
        let mut state = agg.create_state()?;
        assert_eq!(agg.get_result(&state).await?, None);

        // Each field takes its first non-null value, which may come from different rows.
        agg.update(
            &mut state,
            &struct_chunk(
                "i i
                 . .
                 1 .
                 2 3
                 . 4",
            ),
        )
        .await?;
        assert_eq!(
            agg.get_result(&state).await?,
            Some(StructValue::new(vec![Some(1.into()), Some(3.into())]).into())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_first_non_null_fields_all_null() -> Result<()> {
        let agg = build_append_only(&first_non_null_fields_call())?;
        let mut state = agg.create_state()?;
        agg.update(
            &mut state,
            &struct_chunk(
                "i i
                 . 5
                 . .",
            ),
        )
        .await?;
        assert_eq!(
            agg.get_result(&state).await?,
            Some(StructValue::new(vec![None, Some(5.into())]).into())
        );
        Ok(())
    }
}
