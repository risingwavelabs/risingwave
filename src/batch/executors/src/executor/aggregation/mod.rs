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

//! This module contains wrappers over `AggregateFunction` trait that implement `order by`, `distinct`
//! and project, and [`agg_inputs`], which implements `filter`.

mod distinct;
mod orderby;
mod projection;

use risingwave_common::array::StreamChunk;
use risingwave_common::types::DataType;
use risingwave_expr::Result;
use risingwave_expr::aggregate::{
    AggCall, AggregateFunction, BoxedAggregateFunction, build_append_only,
};
use risingwave_expr::expr::BoxedExpression;

use self::distinct::Distinct;
use self::orderby::ProjectionOrderBy;
use self::projection::Projection;

/// An aggregate function, and the condition of its `FILTER` clause.
pub struct Aggregate {
    /// Does not check the condition: [`agg_inputs`] applies it to the input.
    pub function: BoxedAggregateFunction,
    condition: Option<BoxedExpression>,
}

/// Pairs each aggregate function with `chunk`, in which the rows that do not satisfy the condition are
/// hidden. As `update_range` may be called row by row, call this once per chunk.
pub async fn agg_inputs<'a>(
    aggs: &'a [Aggregate],
    chunk: &StreamChunk,
) -> Result<Vec<(&'a dyn AggregateFunction, StreamChunk)>> {
    let mut inputs = Vec::with_capacity(aggs.len());
    for agg in aggs {
        let input = match &agg.condition {
            Some(condition) => {
                let satisfied = condition.eval(chunk).await?.as_bool().to_bitmap();
                chunk.clone_with_vis(chunk.visibility() & satisfied)
            }
            None => chunk.clone(),
        };
        inputs.push((&*agg.function, input));
    }
    Ok(inputs)
}

/// Build an [`Aggregate`] from `AggCall`.
pub fn build(agg: &AggCall) -> Result<Aggregate> {
    let mut aggregator = build_append_only(agg)?;

    if agg.distinct {
        aggregator = Box::new(Distinct::new(aggregator));
    }
    if agg.column_orders.is_empty() {
        aggregator = Box::new(Projection::new(agg.args.val_indices().to_vec(), aggregator));
    } else {
        aggregator = Box::new(ProjectionOrderBy::new(
            agg.args.arg_types().to_vec(),
            agg.args.val_indices().to_vec(),
            agg.column_orders.clone(),
            aggregator,
        ));
    }
    let condition = agg.filter.clone();
    if let Some(condition) = &condition {
        assert_eq!(condition.return_type(), DataType::Boolean);
    }

    Ok(Aggregate {
        function: aggregator,
        condition,
    })
}
