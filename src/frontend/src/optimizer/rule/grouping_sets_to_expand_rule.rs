// Copyright 2023 RisingWave Labs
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

use itertools::Itertools;
use risingwave_common::types::DataType;
use risingwave_common::util::column_index_mapping::ColIndexMapping;
use risingwave_expr::aggregate::{AggType, PbAggKind};

use super::prelude::{PlanRef, *};
use crate::expr::{ExprImpl, ExprType, FunctionCall, InputRef};
use crate::optimizer::plan_node::generic::{Agg, GenericPlanNode, GenericPlanRef, Project};
use crate::optimizer::plan_node::*;
use crate::utils::Condition;

pub struct GroupingSetsToExpandRule {}

impl GroupingSetsToExpandRule {
    pub fn create() -> BoxedRule {
        Box::new(Self {})
    }

    /// Add a placeholder for each empty grouping set to preserve it on empty input.
    ///
    /// Example for `GROUPING SETS ((k), ())`
    /// ```text
    /// expanded     | original     | flag | is_input_row
    /// (k, NULL)    | (k, v)       | 0    | true
    /// (NULL, NULL) | (k, v)       | 1    | true
    /// (NULL, NULL) | (NULL, NULL) | 1    | false
    /// ```
    fn seed_empty_sets(expand: PlanRef, subsets: &[Vec<usize>]) -> (PlanRef, Option<ExprImpl>) {
        let mut empty_set_indices = subsets.iter().positions(Vec::is_empty).peekable();
        if empty_set_indices.peek().is_none() {
            return (expand, None);
        }

        let marker_idx = expand.schema().len();
        let exprs = Project::out_col_idx_exprs(&expand, 0..marker_idx)
            .chain([ExprImpl::literal_bool(true)])
            .collect();
        let marked_rows = LogicalProject::create(expand, exprs);

        let flag_idx = marker_idx - 1;
        let nulls = marked_rows.schema().fields()[..flag_idx]
            .iter()
            .map(|field| ExprImpl::literal_null(field.data_type()))
            .collect_vec();
        let placeholder_row = empty_set_indices
            .map(|flag| {
                let mut row = nulls.clone();
                row.push(ExprImpl::literal_bigint(flag as i64));
                row.push(ExprImpl::literal_bool(false));
                row
            })
            .collect();
        let placeholder_rows = LogicalValues::create(
            placeholder_row,
            marked_rows.schema().clone(),
            marked_rows.ctx(),
        );
        let input = LogicalUnion::create(true, vec![marked_rows, placeholder_rows]);
        let marker_ref = InputRef::new(marker_idx, DataType::Boolean).into();
        (input, Some(marker_ref))
    }
}

impl Rule<Logical> for GroupingSetsToExpandRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let agg: &LogicalAgg = plan.as_logical_agg()?;
        if agg.grouping_sets().is_empty() {
            return None;
        }

        if agg.group_key().is_empty() {
            let num_sets = agg.grouping_sets().len();
            let global_agg: PlanRef = agg.core().clone().with_grouping_sets(vec![]).into();
            if num_sets == 1 {
                return Some(global_agg);
            }

            let width = global_agg.schema().len();
            let expand = LogicalExpand::create(global_agg, vec![vec![]; num_sets]);
            // Keep only the original aggregate columns between the NULL-filled columns and the flag.
            return Some(LogicalProject::with_out_col_idx(expand, width..2 * width).into());
        }

        let (old_agg_calls, old_group_keys, grouping_sets, input, enable_two_phase) =
            agg.clone().decompose();

        let old_input_schema_len = input.schema().len();
        let flag_col_idx = old_group_keys.len();

        let column_subset = grouping_sets
            .iter()
            .map(|set| set.indices().collect_vec())
            .collect_vec();

        let expand = LogicalExpand::create(input, column_subset.clone());
        let new_group_keys = {
            let mut k = old_group_keys.clone();
            // Add the expand flag.
            k.extend(std::iter::once(expand.schema().len() - 1));
            k
        };

        // Map from old input ref to expanded input (`LogicalExpand` prepends the same number of fields
        // as expanded ones with NULLs before the real input fields).
        let input_col_change =
            ColIndexMapping::with_shift_offset(old_input_schema_len, old_input_schema_len as isize);
        let (agg_input, marker_ref) = Self::seed_empty_sets(expand, &column_subset);

        // Grouping agg calls need to be transformed into a project expression, and other agg calls
        // need to shift their `input_ref`.
        let mut project_agg_call_exprs = vec![];
        let mut new_agg_calls = vec![];
        for agg_call in old_agg_calls {
            // Deal with grouping agg call for grouping sets.
            if matches!(agg_call.agg_type, AggType::Builtin(PbAggKind::Grouping)) {
                let mut grouping_values = vec![];
                let args = agg_call
                    .inputs
                    .iter()
                    .map(|input_ref| input_ref.index)
                    .collect_vec();
                for subset in &column_subset {
                    let mut value = 0;
                    for arg in &args {
                        value <<= 1;
                        if !subset.contains(arg) {
                            value += 1;
                        }
                    }
                    grouping_values.push(value);
                }

                let mut case_inputs = vec![];
                for (i, grouping_value) in grouping_values.into_iter().enumerate() {
                    let condition = ExprImpl::FunctionCall(
                        FunctionCall::new_unchecked(
                            ExprType::Equal,
                            vec![
                                ExprImpl::literal_bigint(i as i64),
                                ExprImpl::InputRef(
                                    InputRef::new(flag_col_idx, DataType::Int64).into(),
                                ),
                            ],
                            DataType::Boolean,
                        )
                        .into(),
                    );
                    let value = ExprImpl::literal_int(grouping_value);
                    case_inputs.push(condition);
                    case_inputs.push(value);
                }

                let case_expr = ExprImpl::FunctionCall(
                    FunctionCall::new_unchecked(ExprType::Case, case_inputs, DataType::Int32)
                        .into(),
                );
                project_agg_call_exprs.push(case_expr);
            } else {
                let mut new_agg_call = agg_call;
                new_agg_call.rewrite_input_index(input_col_change.clone());
                if let Some(marker_ref) = &marker_ref {
                    let filter = if new_agg_call.filter.always_true() {
                        marker_ref.clone()
                    } else {
                        FunctionCall::new_unchecked(
                            ExprType::Case,
                            vec![
                                marker_ref.clone(),
                                new_agg_call.filter.into(),
                                ExprImpl::literal_bool(false),
                            ],
                            DataType::Boolean,
                        )
                        .into()
                    };
                    new_agg_call.filter = Condition::with_expr(filter);
                }
                project_agg_call_exprs.push(ExprImpl::InputRef(
                    InputRef::new(
                        new_group_keys.len() + new_agg_calls.len(),
                        new_agg_call.return_type.clone(),
                    )
                    .into(),
                ));
                new_agg_calls.push(new_agg_call);
            }
        }

        let new_agg = Agg::new(new_agg_calls, new_group_keys, agg_input)
            .with_enable_two_phase(enable_two_phase);
        let project_exprs = (0..old_group_keys.len())
            .map(|i| ExprImpl::InputRef(InputRef::new(i, new_agg.schema()[i].data_type()).into()))
            .chain(project_agg_call_exprs)
            .collect();

        let project = LogicalProject::new(new_agg.into(), project_exprs);

        Some(project.into())
    }
}
