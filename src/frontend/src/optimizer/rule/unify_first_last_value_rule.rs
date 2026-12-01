// Copyright 2025 RisingWave Labs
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

use std::collections::HashMap;

use risingwave_common::array::ListValue;
use risingwave_common::types::{DataType, StructType};
use risingwave_common::util::sort_util::ColumnOrder;
use risingwave_expr::aggregate::{AggType, PbAggKind};

use super::prelude::{PlanRef, *};
use crate::expr::{
    Expr, ExprImpl, ExprType, FunctionCall, FunctionCallWithLambda, InputRef, Literal,
};
use crate::optimizer::plan_node::generic::{Agg, GenericPlanRef, PlanAggCall};
use crate::optimizer::plan_node::{LogicalProject, PlanTreeNodeUnary};
use crate::utils::Condition;

/// Unifies `FIRST_VALUE` and `LAST_VALUE` aggregation calls with the same ordering to reuse a single aggregation call with ROW construction.
///
/// This rule is particularly beneficial for streaming queries as it reduces the number of states maintained.
/// It specifically targets `FIRST_VALUE` and `LAST_VALUE` aggregation functions that have identical ordering clauses.
///
/// # Example transformation:
///
/// ## Before:
/// ```sql
/// SELECT
///   LAST_VALUE(col1 ORDER BY col2) AS last_col1,
///   LAST_VALUE(col3 ORDER BY col2) AS last_col3,
///   LAST_VALUE(col4 ORDER BY col2) AS last_col4,
///   LAST_VALUE(col5 ORDER BY col2) AS last_col5
/// FROM table_name
/// GROUP BY group_col;
/// ```
///
/// ## After:
/// ```sql
/// SELECT
///   (unified_last).f0 AS last_col1,
///   (unified_last).f1 AS last_col3,
///   (unified_last).f2 AS last_col4,
///   (unified_last).f3 AS last_col5
/// FROM (
///   SELECT
///     LAST_VALUE(ROW(col1, col3, col4, col5) ORDER BY col2) AS unified_last
///   FROM table_name GROUP BY group_col
/// ) sub;
/// ```
///
/// # Plan transformation:
///
/// ## Before:
/// ```text
/// LogicalAgg [group_col]
///  ├─agg_calls:
///  │  ├─ LAST_VALUE(col1 ORDER BY col2)     -- State 1
///  │  ├─ LAST_VALUE(col3 ORDER BY col2)     -- State 2
///  │  ├─ LAST_VALUE(col4 ORDER BY col2)     -- State 3
///  │  └─ LAST_VALUE(col5 ORDER BY col2)     -- State 4
///  └─LogicalScan { table: table_name }
/// ```
///
/// ## After:
/// ```text
/// LogicalProject
///  ├─exprs: [(unified_last).f0, (unified_last).f1, (unified_last).f2, (unified_last).f3]
///  └─LogicalAgg [group_col]
///     ├─agg_calls:
///     │  └─ LAST_VALUE(ROW(col1,col3,col4,col5) ORDER BY col2)  -- Single State!
///     └─LogicalProject
///        ├─exprs: [group_col, col1, col2, col3, col4, col5, ROW(col1,col3,col4,col5)]
///        └─LogicalScan { table: table_name }
/// ```
///
/// The key benefit: **4 aggregation states → 1 aggregation state** for streaming performance!
///
/// # Streaming-only extensions
///
/// When created with [`UnifyFirstLastValueRule::create_for_stream`], the rule also merges the
/// following calls, which only pays off when every agg call keeps its own state table:
///
/// - With `streaming_merge_filtered_first_last_value`, calls with different infallible FILTERs
///   and the same effective ordering share `INTERNAL_FIRST_VALUE_FIELDS(values, eligibility)`.
///   Each field selects its first eligible row, even when the selected value is NULL.
///   Eligibility is computed in a projection and stored with the values. Rows eligible for
///   no call are excluded. `LAST_VALUE` reverses the ordering, including NULL placement.
///   Identical FILTERs still use the cheaper ordinary `FIRST_VALUE(ROW(..))` path.
///   This is opt-in because the merged state keeps and scans all eligible rows of a group.
/// - `ARRAY_AGG(x ORDER BY o) FILTER (WHERE p)` and `JSONB_AGG(x ORDER BY o) FILTER (WHERE p)`
///   calls that share `o` and a pure `p`, mixed in any way. They are merged into
///   `ARRAY_AGG(ROW(x1, .., xn) ORDER BY o) FILTER (WHERE p)`, and each original output is read
///   back as `ARRAY_TRANSFORM(merged, |r| (r).fi)`. For `JSONB_AGG`, it is further wrapped in
///   `TO_JSONB(COALESCE(.., ARRAY[]))`, since `JSONB_AGG` returns `[]` instead of NULL when no row
///   is aggregated.
pub struct UnifyFirstLastValueRule {
    /// Whether to apply the streaming-only extensions.
    for_stream: bool,
}

/// How a group of agg calls is merged into a single agg call.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum MergeKind {
    /// `FIRST_VALUE` or `LAST_VALUE` over `ROW(..)`, read back with field access.
    FirstLast(AggType),
    /// Per-field eligibility over ordered input, read back with field access.
    FilteredFirst,
    /// `ARRAY_AGG` over `ROW(..)`, read back with `ARRAY_TRANSFORM`.
    OrderedList,
}

/// How to read an original agg call's output back from the merged agg call's output.
#[derive(Clone, Copy, Debug)]
enum ReadBack {
    /// The call was not merged.
    Direct,
    /// Field access on the merged struct.
    Field(usize),
    /// `ARRAY_TRANSFORM` on the merged array of structs, optionally converted to jsonb.
    ArrayField { field_idx: usize, to_jsonb: bool },
}

impl Rule<Logical> for UnifyFirstLastValueRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let agg = plan.as_logical_agg()?;

        let calls = agg.agg_calls();
        if calls.len() < 2 {
            // Need at least 2 calls to merge
            return None;
        }

        // Group calls by their "pattern" (merge kind + order_by + distinct + filter)
        let mut pattern_groups: HashMap<AggPattern, Vec<(usize, &PlanAggCall)>> = HashMap::new();

        let merge_filtered = self.for_stream
            && agg
                .base
                .ctx()
                .session_ctx()
                .config()
                .streaming_merge_filtered_first_last_value();
        for (idx, call) in calls.iter().enumerate() {
            if let Some(pattern) = self.pattern_of(call, merge_filtered) {
                pattern_groups.entry(pattern).or_default().push((idx, call));
            }
        }

        // Find ALL patterns with multiple calls that can be merged
        let mut mergeable_patterns: Vec<(AggPattern, Vec<(usize, &PlanAggCall)>)> = pattern_groups
            .into_iter()
            .filter(|(_, calls_in_pattern)| calls_in_pattern.len() >= 2)
            .collect();

        // Identical predicates select the same row for every field. Preserve the existing
        // bounded first-value cache instead of using the full-group filtered aggregate.
        for (pattern, calls) in &mut mergeable_patterns {
            if pattern.kind == MergeKind::FilteredFirst
                && calls
                    .iter()
                    .all(|(_, call)| call.filter == calls[0].1.filter)
            {
                pattern.kind = MergeKind::FirstLast(PbAggKind::FirstValue.into());
                pattern.filter = calls[0].1.filter.clone();
            }
        }

        // Sort by the minimum original index in each pattern to ensure stable optimization results
        mergeable_patterns.sort_by_key(|(_, calls_in_pattern)| {
            calls_in_pattern.iter().map(|(idx, _)| *idx).min().unwrap()
        });

        // Also sort calls within each pattern by their original index
        for (_, calls_in_pattern) in &mut mergeable_patterns {
            calls_in_pattern.sort_by_key(|(idx, _)| *idx);
        }

        if mergeable_patterns.is_empty() {
            return None;
        }

        // Build the complete transformation pipeline:
        // 1. Pre-projection: Construct ROW expressions for each mergeable pattern
        // 2. Aggregation: Apply aggregation functions on ROW expressions
        // 3. Post-projection: Extract individual fields from ROW results

        // Step 1: Build pre-projection that constructs ROW expressions
        let input_plan = agg.input();
        let input_schema = input_plan.schema();
        let mut pre_proj_exprs = Vec::new();

        // Add all original input columns first
        for i in 0..input_schema.len() {
            pre_proj_exprs
                .push(InputRef::new(i, input_schema.fields()[i].data_type.clone()).into());
        }

        // Add ROW construction expressions for each mergeable pattern
        let mut pattern_to_row_col_idx = HashMap::new();
        let mut pattern_to_eligibility_col_idx = HashMap::new();
        for (pattern, mergeable_calls) in &mergeable_patterns {
            // Create ROW expression with inputs from this pattern
            let row_inputs: Vec<ExprImpl> = mergeable_calls
                .iter()
                .map(|(_, call)| call.inputs[0].clone().into())
                .collect();

            let field_types = mergeable_calls
                .iter()
                .map(|(_, call)| call.inputs[0].return_type());
            let row_data_type = DataType::Struct(StructType::unnamed(field_types));

            let row_expr = FunctionCall::new_unchecked(ExprType::Row, row_inputs, row_data_type);

            let row_col_idx = pre_proj_exprs.len();
            pre_proj_exprs.push(row_expr.into());
            pattern_to_row_col_idx.insert(pattern.clone(), row_col_idx);
            if pattern.kind == MergeKind::FilteredFirst {
                let flags = mergeable_calls
                    .iter()
                    .map(|(_, call)| {
                        FunctionCall::new_unchecked(
                            ExprType::IsTrue,
                            vec![call.filter.clone().into()],
                            DataType::Boolean,
                        )
                        .into()
                    })
                    .collect();
                let flags_expr = FunctionCall::new_unchecked(
                    ExprType::Array,
                    flags,
                    DataType::list(DataType::Boolean),
                );
                pattern_to_eligibility_col_idx.insert(pattern.clone(), pre_proj_exprs.len());
                pre_proj_exprs.push(flags_expr.into());
            }
        }

        // Create pre-projection
        let pre_projection = LogicalProject::create(input_plan.clone(), pre_proj_exprs);

        // Step 2: Build new aggregation calls operating on ROW columns
        let mut new_calls = Vec::new();
        let mut original_to_output_mapping = Vec::new();

        // Process mergeable patterns
        for (pattern, mergeable_calls) in &mergeable_patterns {
            let row_col_idx = pattern_to_row_col_idx[pattern];
            let row_data_type = pre_projection.schema().fields()[row_col_idx]
                .data_type
                .clone();

            let (agg_type, return_type, filter) = match &pattern.kind {
                MergeKind::FirstLast(agg_type) => (
                    agg_type.clone(),
                    row_data_type.clone(),
                    pattern.filter.clone(),
                ),
                MergeKind::FilteredFirst => {
                    // Reuse the computed eligibility flags for both persistence filtering and
                    // field selection. A qualifying NULL value must remain in the state table.
                    let flags_idx = pattern_to_eligibility_col_idx[pattern];
                    let any_eligible = ExprImpl::or((0..mergeable_calls.len()).map(|i| {
                        FunctionCall::new_unchecked(
                            ExprType::ArrayAccess,
                            vec![
                                InputRef::new(flags_idx, DataType::list(DataType::Boolean)).into(),
                                Literal::new(Some(((i + 1) as i32).into()), DataType::Int32).into(),
                            ],
                            DataType::Boolean,
                        )
                        .into()
                    }));
                    (
                        PbAggKind::InternalFirstValueFields.into(),
                        row_data_type.clone(),
                        Condition::with_expr(any_eligible),
                    )
                }
                MergeKind::OrderedList => (
                    PbAggKind::ArrayAgg.into(),
                    DataType::list(row_data_type.clone()),
                    pattern.filter.clone(),
                ),
            };

            let mut inputs = vec![InputRef::new(row_col_idx, row_data_type)];
            if let Some(&flags_idx) = pattern_to_eligibility_col_idx.get(pattern) {
                inputs.push(InputRef::new(flags_idx, DataType::list(DataType::Boolean)));
            }

            // Create aggregation call that operates on the ROW column.
            let merged_call = PlanAggCall {
                agg_type,
                return_type,
                inputs,
                distinct: pattern.distinct,
                order_by: pattern.order_by.clone(),
                filter,
                direct_args: vec![],
            };

            let merged_call_idx = new_calls.len();
            new_calls.push(merged_call);

            // Map each original call to its field in the merged result
            for (field_idx, (original_idx, call)) in mergeable_calls.iter().enumerate() {
                let read_back = match pattern.kind {
                    MergeKind::FirstLast(_) | MergeKind::FilteredFirst => {
                        ReadBack::Field(field_idx)
                    }
                    MergeKind::OrderedList => ReadBack::ArrayField {
                        field_idx,
                        to_jsonb: call.agg_type == AggType::Builtin(PbAggKind::JsonbAgg),
                    },
                };
                original_to_output_mapping.push((*original_idx, merged_call_idx, read_back));
            }
        }

        // Add non-mergeable calls
        for (original_idx, call) in calls.iter().enumerate() {
            // Check if this call was already handled in mergeable patterns
            if !original_to_output_mapping
                .iter()
                .any(|(idx, _, _)| *idx == original_idx)
            {
                let new_call_idx = new_calls.len();
                new_calls.push(call.clone());
                original_to_output_mapping.push((original_idx, new_call_idx, ReadBack::Direct));
            }
        }

        // Sort mapping by original index to maintain order
        original_to_output_mapping.sort_by_key(|(original_idx, _, _)| *original_idx);

        // Create aggregation on pre-projection
        let new_agg: PlanRef = Agg::new(new_calls, agg.group_key().clone(), pre_projection)
            .with_enable_two_phase(agg.core().two_phase_agg_enabled())
            .into();

        // Step 3: Build post-projection to extract fields from ROW results
        let mut post_proj_exprs = Vec::new();

        // Add group key columns
        for i in 0..agg.group_key().len() {
            let group_col_idx = agg.group_key().indices().nth(i).unwrap();
            post_proj_exprs.push(
                InputRef::new(i, input_schema.fields()[group_col_idx].data_type.clone()).into(),
            );
        }

        // Add aggregation result columns with proper field extraction
        for (original_idx, new_call_idx, read_back) in original_to_output_mapping {
            let original_return_type = calls[original_idx].return_type.clone();
            let merged_ref = InputRef::new(
                agg.group_key().len() + new_call_idx,
                new_agg.schema().fields()[agg.group_key().len() + new_call_idx]
                    .data_type
                    .clone(),
            );

            let expr: ExprImpl = match read_back {
                ReadBack::Direct => merged_ref.into(),
                ReadBack::Field(field_idx) => {
                    field_access(merged_ref.into(), field_idx, original_return_type)
                }
                ReadBack::ArrayField {
                    field_idx,
                    to_jsonb,
                } => {
                    let DataType::List(list_type) = merged_ref.return_type() else {
                        unreachable!("merged array_agg must return a list");
                    };
                    let row_type = list_type.into_elem();
                    let elem_type = calls[original_idx].inputs[0].return_type();
                    // The lambda argument is bound as `InputRef(0)` of the element type.
                    let lambda = field_access(
                        InputRef::new(0, row_type).into(),
                        field_idx,
                        elem_type.clone(),
                    );
                    let list_type = DataType::list(elem_type.clone());
                    let transform: ExprImpl = FunctionCallWithLambda::new_unchecked(
                        ExprType::ArrayTransform,
                        vec![merged_ref.into()],
                        lambda,
                        list_type.clone(),
                    )
                    .into();
                    if to_jsonb {
                        // `jsonb_agg` returns `[]` when no row is aggregated, while `array_agg`
                        // returns NULL and `to_jsonb(NULL)` returns jsonb `null`.
                        let empty_list = Literal::new(
                            Some(ListValue::empty(&elem_type).into()),
                            list_type.clone(),
                        );
                        let transform = FunctionCall::new_unchecked(
                            ExprType::Coalesce,
                            vec![transform, empty_list.into()],
                            list_type,
                        );
                        FunctionCall::new_unchecked(
                            ExprType::ToJsonb,
                            vec![transform.into()],
                            original_return_type,
                        )
                        .into()
                    } else {
                        transform
                    }
                }
            };
            post_proj_exprs.push(expr);
        }

        Some(LogicalProject::create(new_agg, post_proj_exprs))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct AggPattern {
    kind: MergeKind,
    order_by: Vec<ColumnOrder>,
    distinct: bool,
    filter: Condition,
}

fn field_access(input: ExprImpl, field_idx: usize, return_type: DataType) -> ExprImpl {
    FunctionCall::new_unchecked(
        ExprType::Field,
        vec![
            input,
            Literal::new(Some((field_idx as i32).into()), DataType::Int32).into(),
        ],
        return_type,
    )
    .into()
}

/// A stream project handles errors at each subexpression; an aggregate FILTER handles them
/// at the predicate root. Only move expressions composed entirely of infallible operations.
fn can_project_filter_expr(expr: &ExprImpl) -> bool {
    use ExprType::*;

    match expr {
        ExprImpl::InputRef(_) | ExprImpl::Literal(_) => true,
        ExprImpl::FunctionCall(call) => {
            matches!(
                call.func_type(),
                And | Or
                    | Not
                    | IsNull
                    | IsNotNull
                    | IsTrue
                    | IsNotTrue
                    | IsFalse
                    | IsNotFalse
                    | Equal
                    | NotEqual
                    | LessThan
                    | LessThanOrEqual
                    | GreaterThan
                    | GreaterThanOrEqual
                    | IsDistinctFrom
                    | IsNotDistinctFrom
                    | Coalesce
            ) && call.inputs().iter().all(can_project_filter_expr)
        }
        _ => false,
    }
}

impl UnifyFirstLastValueRule {
    /// Creates the rule for batch queries, which only merges `FIRST_VALUE`/`LAST_VALUE` calls
    /// with identical FILTERs and ordering.
    pub fn create() -> BoxedRule {
        Box::new(Self { for_stream: false })
    }

    /// Creates the rule for streaming queries, which also applies the streaming-only extensions.
    pub fn create_for_stream() -> BoxedRule {
        Box::new(Self { for_stream: true })
    }

    /// Returns the pattern of an agg call, or `None` if the call can't be merged with others.
    ///
    /// `merge_filtered` enables merging calls with independent FILTERs that are safe to project.
    fn pattern_of(&self, call: &PlanAggCall, merge_filtered: bool) -> Option<AggPattern> {
        let PlanAggCall {
            agg_type,
            return_type: _,
            inputs,
            distinct,
            order_by,
            filter,
            direct_args: _,
        } = call;

        // Only support single input aggregations for now
        if inputs.len() != 1 {
            return None;
        }

        match agg_type {
            AggType::Builtin(PbAggKind::FirstValue | PbAggKind::LastValue) => {
                if merge_filtered
                    && !*distinct
                    && !order_by.is_empty()
                    && filter.conjunctions.iter().all(can_project_filter_expr)
                {
                    // Normalize last-value scans to first-value scans in reversed order.
                    let order_by = if *agg_type == AggType::Builtin(PbAggKind::LastValue) {
                        order_by
                            .iter()
                            .map(|o| ColumnOrder::new(o.column_index, o.order_type.reverse()))
                            .collect()
                    } else {
                        order_by.clone()
                    };
                    return Some(AggPattern {
                        kind: MergeKind::FilteredFirst,
                        order_by,
                        distinct: false,
                        filter: Condition::true_cond(),
                    });
                }
                Some(AggPattern {
                    kind: MergeKind::FirstLast(agg_type.clone()),
                    order_by: order_by.clone(),
                    distinct: *distinct,
                    filter: filter.clone(),
                })
            }
            // `DISTINCT` on the merged row is not the same as `DISTINCT` on each field.
            AggType::Builtin(PbAggKind::ArrayAgg | PbAggKind::JsonbAgg)
                if self.for_stream
                    && !*distinct
                    && filter.conjunctions.iter().all(ExprImpl::is_pure) =>
            {
                Some(AggPattern {
                    kind: MergeKind::OrderedList,
                    order_by: order_by.clone(),
                    distinct: false,
                    filter: filter.clone(),
                })
            }
            _ => None,
        }
    }
}
