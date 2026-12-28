// Copyright 2022 RisingWave Labs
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

use risingwave_common::types::DataType;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::plan_common::JoinType;

use super::prelude::{PlanRef, *};
use super::{ApplyResult, FallibleRule};
use crate::error::ErrorCode;
use crate::expr::{ExprImpl, ExprType, FunctionCall, ImpureAnalyzer, InputRef};
use crate::optimizer::plan_node::generic::{Agg, GenericPlanRef};
use crate::optimizer::plan_node::{
    LogicalApply, LogicalJoin, LogicalProject, LogicalScan, LogicalShare, PlanTreeNodeBinary,
    PlanTreeNodeUnary, VisitExprsRecursive,
};
use crate::utils::{ColIndexMapping, Condition};

/// General Unnesting based on the paper Unnesting Arbitrary Queries:
/// Translate the apply into a canonical form.
///
/// Before:
///
/// ```text
///     LogicalApply
///    /            \
///  LHS           RHS
/// ```
///
/// After:
///
/// ```text
///      LogicalJoin
///    /            \
///  LHS        LogicalApply
///             /           \
///          Domain         RHS
/// ```
pub struct TranslateApplyRule {
    enable_share_plan: bool,
}

impl FallibleRule<Logical> for TranslateApplyRule {
    fn apply(&self, plan: PlanRef) -> ApplyResult<PlanRef> {
        let apply: &LogicalApply = plan.as_logical_apply()?;
        if apply.translated() {
            return ApplyResult::NotApplicable;
        }
        let mut left: PlanRef = apply.left();
        let right: PlanRef = apply.right();
        let apply_left_len = left.schema().len();
        let correlated_indices = apply.correlated_indices();

        let mut index_mapping =
            ColIndexMapping::new(vec![None; apply_left_len], correlated_indices.len());
        let mut data_types = HashMap::new();
        let mut index = 0;

        // First try to rewrite the left side of the apply.
        // TODO: remove the rewrite and always use the general way to calculate the domain
        //      after we support DAG.
        let rewritten_left = self
            .rewrite(
                &left,
                correlated_indices.clone(),
                0,
                &mut index_mapping,
                &mut data_types,
                &mut index,
            )
            .filter(|plan| {
                // Rewriting removes Filter nodes, but a Scan can still contain a pushed-down
                // impure predicate. Such a domain must share the outer evaluation as well.
                let mut impurity = ImpureAnalyzer::default();
                plan.visit_exprs_recursive(&mut impurity);
                impurity.impure_expr_desc().is_none()
            });
        let domain: PlanRef = if let Some(rewritten_left) = rewritten_left {
            // This `LogicalProject` is used to make sure that after `LogicalApply`'s left was
            // rewritten, the new index of `correlated_index` is always at its position in
            // `correlated_indices`.
            let exprs = correlated_indices
                .clone()
                .into_iter()
                .enumerate()
                .map(|(i, correlated_index)| {
                    let index = index_mapping.map(correlated_index);
                    let data_type = rewritten_left.schema().fields()[index].data_type.clone();
                    index_mapping.put(correlated_index, Some(i));
                    InputRef::new(index, data_type).into()
                })
                .collect();
            let project = LogicalProject::create(rewritten_left, exprs);
            let distinct = Agg::new(vec![], (0..project.schema().len()).collect(), project);
            distinct.into()
        } else {
            // The left side cannot be safely rewritten. Use the general way to calculate
            // the domain: Distinct + Project + The Left of Apply.

            if !self.enable_share_plan {
                let mut impurity = ImpureAnalyzer::default();
                left.visit_exprs_recursive(&mut impurity);
                if let Some(expr) = impurity.impure_expr_desc() {
                    // Without Share, the domain and the final join evaluate the outer plan
                    // independently and may produce different correlated keys.
                    return ApplyResult::Err(
                        ErrorCode::NotSupported(
                            format!(
                                "correlated subquery would evaluate the impure outer expression ({expr}) more than once"
                            ),
                            "Store the outer query result in a table before running this correlated subquery."
                                .into(),
                        )
                        .into(),
                    );
                }
                if Self::has_row_limit(&left) {
                    return ApplyResult::Err(
                        ErrorCode::NotSupported(
                            "correlated subquery would evaluate an outer LIMIT or TopN more than once"
                                .into(),
                            "Store the outer query result in a table before running this correlated subquery."
                                .into(),
                        )
                        .into(),
                    );
                }
            }

            // Use Share
            left = if self.enable_share_plan {
                let logical_share = LogicalShare::new(left);
                logical_share.into()
            } else {
                left
            };

            let exprs = correlated_indices
                .clone()
                .into_iter()
                .map(|correlated_index| {
                    let data_type = left.schema().fields()[correlated_index].data_type.clone();
                    InputRef::new(correlated_index, data_type).into()
                })
                .collect();
            let project = LogicalProject::create(left.clone(), exprs);
            let distinct = Agg::new(vec![], (0..project.schema().len()).collect(), project);
            distinct.into()
        };

        let eq_predicates = correlated_indices
            .into_iter()
            .enumerate()
            .map(|(i, correlated_index)| {
                let shifted_index = i + apply_left_len;
                let data_type = domain.schema().fields()[i].data_type.clone();
                let left = InputRef::new(correlated_index, data_type.clone());
                let right = InputRef::new(shifted_index, data_type);
                // use null-safe equal
                FunctionCall::new_unchecked(
                    ExprType::IsNotDistinctFrom,
                    vec![left.into(), right.into()],
                    DataType::Boolean,
                )
                .into()
            })
            .collect::<Vec<ExprImpl>>();

        let new_apply = apply.clone_with_left_right(left, right);
        let new_node = new_apply.translate_apply(domain, eq_predicates);
        ApplyResult::Ok(new_node)
    }
}

impl TranslateApplyRule {
    pub fn create(enable_share_plan: bool) -> BoxedRule {
        Box::new(TranslateApplyRule { enable_share_plan })
    }

    fn has_row_limit(plan: &PlanRef) -> bool {
        // Even pure plans can select different rows: LIMIT has no ordering guarantee,
        // and TopN may have ties. Do not duplicate them without proving determinism.
        plan.as_logical_limit().is_some()
            || plan.as_logical_top_n().is_some()
            || plan.inputs().iter().any(Self::has_row_limit)
    }

    /// Rewrite `LogicalApply`'s left according to `correlated_indices`.
    ///
    /// The rewritten domain may be a superset of the correlated keys. In particular, filters
    /// and row limits can be removed, so that sampling is only evaluated on the outer side.
    /// Only traverse projections and row limits when Share is unavailable; otherwise, share
    /// the outer result instead of potentially expanding the domain to the entire input.
    fn rewrite(
        &self,
        plan: &PlanRef,
        correlated_indices: Vec<usize>,
        offset: usize,
        index_mapping: &mut ColIndexMapping,
        data_types: &mut HashMap<usize, DataType>,
        index: &mut usize,
    ) -> Option<PlanRef> {
        if let Some(join) = plan.as_logical_join() {
            self.rewrite_join(
                join,
                correlated_indices,
                offset,
                index_mapping,
                data_types,
                index,
            )
        } else if let Some(apply) = plan.as_logical_apply() {
            self.rewrite_apply(
                apply,
                correlated_indices,
                offset,
                index_mapping,
                data_types,
                index,
            )
        } else if let Some(scan) = plan.as_logical_scan() {
            Self::rewrite_scan(
                scan,
                correlated_indices,
                offset,
                index_mapping,
                data_types,
                index,
            )
        } else if let Some(filter) = plan.as_logical_filter() {
            self.rewrite(
                &filter.input(),
                correlated_indices,
                offset,
                index_mapping,
                data_types,
                index,
            )
        } else if self.enable_share_plan {
            None
        } else if let Some(limit) = plan.as_logical_limit() {
            self.rewrite(
                &limit.input(),
                correlated_indices,
                offset,
                index_mapping,
                data_types,
                index,
            )
        } else if let Some(top_n) = plan.as_logical_top_n() {
            self.rewrite(
                &top_n.input(),
                correlated_indices,
                offset,
                index_mapping,
                data_types,
                index,
            )
        } else if let Some(project) = plan.as_logical_project() {
            // Only the correlated columns matter. An unused random() ordering expression
            // must not prevent us from deriving the domain from the underlying scan.
            let input_indices = correlated_indices
                .iter()
                .map(|&i| project.exprs()[i].as_input_ref().map(|r| r.index()))
                .collect::<Option<Vec<_>>>()?;
            let mut input_mapping =
                ColIndexMapping::empty(project.input().schema().len(), index_mapping.target_size());
            let rewritten = self.rewrite(
                &project.input(),
                input_indices.clone(),
                0,
                &mut input_mapping,
                data_types,
                index,
            )?;
            for (output, input) in correlated_indices.into_iter().zip_eq_fast(input_indices) {
                index_mapping.put(output + offset, Some(input_mapping.map(input)));
            }
            Some(rewritten)
        } else {
            // TODO: better to return an error.
            None
        }
    }

    fn rewrite_join(
        &self,
        join: &LogicalJoin,
        required_col_idx: Vec<usize>,
        offset: usize,
        index_mapping: &mut ColIndexMapping,
        data_types: &mut HashMap<usize, DataType>,
        index: &mut usize,
    ) -> Option<PlanRef> {
        // TODO: Do we need to take the `on` into account?
        let left_len = join.left().schema().len();
        // The internal columns of a right semi/anti join are the right input's only. Shift them
        // so that they can be told apart from the left input's like in other join types.
        let internal_offset = match join.join_type() {
            JoinType::RightSemi | JoinType::RightAnti => left_len,
            _ => 0,
        };
        // `required_col_idx` are positions in the join's output, which can differ from the
        // positions in its inputs. Keep both: (output position, position in `left ++ right`).
        let (left_idxs, right_idxs): (Vec<_>, Vec<_>) = required_col_idx
            .into_iter()
            .map(|idx| (idx, join.output_indices()[idx] + internal_offset))
            .partition(|(_, internal_idx)| *internal_idx < left_len);
        let mut rewrite =
            |plan: PlanRef, indices: Vec<(usize, usize)>, is_right: bool| -> Option<PlanRef> {
                let input_offset = if is_right { left_len } else { 0 };
                let (output_indices, input_indices): (Vec<_>, Vec<_>) = indices
                    .into_iter()
                    .map(|(output_idx, internal_idx)| (output_idx, internal_idx - input_offset))
                    .unzip();
                let mut input_mapping =
                    ColIndexMapping::empty(plan.schema().len(), index_mapping.target_size());
                let rewritten = self.rewrite(
                    &plan,
                    input_indices.clone(),
                    0,
                    &mut input_mapping,
                    data_types,
                    index,
                )?;
                for (output, input) in output_indices.into_iter().zip_eq_fast(input_indices) {
                    index_mapping.put(output + offset, Some(input_mapping.map(input)));
                }
                Some(rewritten)
            };
        match (left_idxs.is_empty(), right_idxs.is_empty()) {
            (true, false) => {
                // Only accept join which doesn't generate null columns.
                match join.join_type() {
                    JoinType::Inner
                    | JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
                    | JoinType::RightOuter
                    | JoinType::AsofInner => rewrite(join.right(), right_idxs, true),
                    JoinType::LeftOuter | JoinType::FullOuter | JoinType::AsofLeftOuter => None,
                    JoinType::Unspecified => unreachable!(),
                }
            }
            (false, true) => {
                // Only accept join which doesn't generate null columns.
                match join.join_type() {
                    JoinType::Inner
                    | JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
                    | JoinType::LeftOuter
                    | JoinType::AsofInner
                    | JoinType::AsofLeftOuter => rewrite(join.left(), left_idxs, false),
                    JoinType::RightOuter | JoinType::FullOuter => None,
                    JoinType::Unspecified => unreachable!(),
                }
            }
            (false, false) => {
                // The domain would be a cross join of the two sides, which streaming can't run.
                // Fall back to sharing the whole left side of the apply instead.
                if self.enable_share_plan {
                    return None;
                }
                // Only accept join which doesn't generate null columns.
                match join.join_type() {
                    JoinType::Inner
                    | JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
                    | JoinType::AsofInner => {
                        let left = rewrite(join.left(), left_idxs, false)?;
                        let right = rewrite(join.right(), right_idxs, true)?;
                        let new_join =
                            LogicalJoin::new(left, right, join.join_type(), Condition::true_cond());
                        Some(new_join.into())
                    }
                    JoinType::LeftOuter
                    | JoinType::RightOuter
                    | JoinType::FullOuter
                    | JoinType::AsofLeftOuter => None,
                    JoinType::Unspecified => unreachable!(),
                }
            }
            _ => None,
        }
    }

    /// ```text
    ///             LogicalApply
    ///            /            \
    ///     LogicalApply       RHS1
    ///    /            \
    ///  LHS           RHS2
    /// ```
    ///
    /// A common structure of multi scalar subqueries is a chain of `LogicalApply`. To avoid exponential growth of the domain operator, we need to rewrite the apply and try to simplify the domain as much as possible.
    /// We use a top-down apply order to rewrite the apply, so that we don't need to handle operator like project and aggregation generated by the domain calculation.
    /// As a cost, we need to add a flag `translated` to the apply operator to remind `translate_apply_rule` that the apply has been translated.
    fn rewrite_apply(
        &self,
        apply: &LogicalApply,
        required_col_idx: Vec<usize>,
        offset: usize,
        index_mapping: &mut ColIndexMapping,
        data_types: &mut HashMap<usize, DataType>,
        index: &mut usize,
    ) -> Option<PlanRef> {
        // TODO: Do we need to take the `on` into account?
        let left_len = apply.left().schema().len();
        let (left_idxs, right_idxs): (Vec<_>, Vec<_>) = required_col_idx
            .into_iter()
            .partition(|idx| *idx < left_len);
        if !left_idxs.is_empty() && right_idxs.is_empty() {
            // Deal with multi scalar subqueries
            match apply.join_type() {
                JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftOuter
                | JoinType::AsofInner
                | JoinType::AsofLeftOuter => {
                    let plan = apply.left();
                    self.rewrite(&plan, left_idxs, offset, index_mapping, data_types, index)
                }
                JoinType::RightOuter
                | JoinType::RightAnti
                | JoinType::RightSemi
                | JoinType::FullOuter => None,
                JoinType::Unspecified => unreachable!(),
            }
        } else {
            None
        }
    }

    fn rewrite_scan(
        scan: &LogicalScan,
        required_col_idx: Vec<usize>,
        offset: usize,
        index_mapping: &mut ColIndexMapping,
        data_types: &mut HashMap<usize, DataType>,
        index: &mut usize,
    ) -> Option<PlanRef> {
        for i in &required_col_idx {
            let correlated_index = *i + offset;
            index_mapping.put(correlated_index, Some(*index));
            data_types.insert(
                correlated_index,
                scan.schema().fields()[*i].data_type.clone(),
            );
            *index += 1;
        }

        Some(scan.clone_with_output_indices(required_col_idx).into())
    }
}
