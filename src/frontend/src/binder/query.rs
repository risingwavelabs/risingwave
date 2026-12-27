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

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use risingwave_common::catalog::Schema;
use risingwave_common::types::DataType;
use risingwave_common::util::sort_util::{ColumnOrder, OrderType};
use risingwave_sqlparser::ast::{
    Cte, CteInner, Expr, Fetch, Ident, OrderByExpr, Query, Value, With,
};
use thiserror_ext::AsReport;

use super::BoundValues;
use super::bind_context::BindingCteState;
use super::statement::RewriteExprsRecursive;
use crate::binder::bind_context::BindingCte;
use crate::binder::{Binder, BoundDistinct, BoundSetExpr};
use crate::error::{ErrorCode, Result, RwError};
use crate::expr::{CorrelatedId, ExprImpl, ExprRewriter, ScopeId};

/// A validated sql query, including order and union.
/// An example of its relationship with `BoundSetExpr` and `BoundSelect` can be found here: <https://bit.ly/3GQwgPz>
#[derive(Debug, Clone)]
pub struct BoundQuery {
    pub body: BoundSetExpr,
    pub order: Vec<ColumnOrder>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    pub with_ties: bool,
    pub extra_order_exprs: Vec<ExprImpl>,
}

impl BoundQuery {
    /// The schema returned by this [`BoundQuery`].
    pub fn schema(&self) -> std::borrow::Cow<'_, Schema> {
        self.body.schema()
    }

    /// The types returned by this [`BoundQuery`].
    pub fn data_types(&self) -> Vec<DataType> {
        self.schema().data_types()
    }

    /// Checks whether this query references columns owned by `scope`, and so cannot be evaluated
    /// independently of it. With `scope` being the query `from a`:
    /// ```sql
    /// select 1 from a where exists (
    ///   select 1 from b where exists ( -- this is self
    ///     select b1 from c
    ///   )
    /// );
    ///
    /// select 1 from a where exists (
    ///   select 1 from b where exists ( -- this is self
    ///     select a1 from c
    ///   )
    /// );
    /// ```
    /// The first `self` is not correlated by `scope`, although it contains a correlated input ref
    /// (`b1`). The second one is, because of `a1`, even though the reference sits in a nested
    /// subquery.
    pub fn is_correlated_by_scope(&self, scope: ScopeId) -> bool {
        self.body.is_correlated_by_scope(scope)
            || self
                .extra_order_exprs
                .iter()
                .any(|e| e.has_correlated_input_ref_by_scope(scope))
    }

    pub fn is_correlated_by_correlated_id(&self, correlated_id: CorrelatedId) -> bool {
        self.body.is_correlated_by_correlated_id(correlated_id)
            || self
                .extra_order_exprs
                .iter()
                .any(|e| e.has_correlated_input_ref_by_correlated_id(correlated_id))
    }

    pub fn collect_correlated_indices_by_scope_and_assign_id(
        &mut self,
        scope: ScopeId,
        correlated_id: CorrelatedId,
    ) -> Vec<usize> {
        let mut correlated_indices = vec![];

        correlated_indices.extend(
            self.body
                .collect_correlated_indices_by_scope_and_assign_id(scope, correlated_id),
        );

        correlated_indices.extend(self.extra_order_exprs.iter_mut().flat_map(|expr| {
            expr.collect_correlated_indices_by_scope_and_assign_id(scope, correlated_id)
        }));
        correlated_indices
    }

    /// Simple `VALUES` without other clauses.
    pub fn with_values(values: BoundValues) -> Self {
        BoundQuery {
            body: BoundSetExpr::Values(values.into()),
            order: vec![],
            limit: None,
            offset: None,
            with_ties: false,
            extra_order_exprs: vec![],
        }
    }
}

impl RewriteExprsRecursive for BoundQuery {
    fn rewrite_exprs_recursive(&mut self, rewriter: &mut impl ExprRewriter) {
        let new_extra_order_exprs = std::mem::take(&mut self.extra_order_exprs)
            .into_iter()
            .map(|expr| rewriter.rewrite_expr(expr))
            .collect::<Vec<_>>();
        self.extra_order_exprs = new_extra_order_exprs;

        self.body.rewrite_exprs_recursive(rewriter);
    }
}

impl Binder {
    /// Bind a [`Query`].
    ///
    /// Before binding the [`Query`], we push the current [`BindContext`](super::BindContext) to the
    /// stack and create a new context, because it may be a subquery.
    ///
    /// After finishing binding, we pop the previous context from the stack.
    pub fn bind_query(&mut self, query: &Query) -> Result<BoundQuery> {
        self.push_context();
        let result = self.bind_query_inner(query);
        self.pop_context()?;
        result
    }

    /// Bind a [`Query`] for view.
    /// TODO: support `SECURITY INVOKER` for view.
    pub fn bind_query_for_view(&mut self, query: &Query) -> Result<BoundQuery> {
        self.push_context();
        self.context.disable_security_invoker = true;
        let result = self.bind_query_inner(query);
        self.pop_context()?;
        result
    }

    /// Bind a [`Query`] using the current [`BindContext`](super::BindContext).
    pub(super) fn bind_query_inner(
        &mut self,
        Query {
            with,
            body,
            order_by,
            limit,
            offset,
            fetch,
        }: &Query,
    ) -> Result<BoundQuery> {
        let mut with_ties = false;
        let limit = match (limit, fetch) {
            (None, None) => None,
            (
                None,
                Some(Fetch {
                    with_ties: fetch_with_ties,
                    quantity,
                }),
            ) => {
                with_ties = *fetch_with_ties;
                match quantity {
                    Some(v) => Some(Expr::Value(Value::Number(v.clone()))),
                    None => Some(Expr::Value(Value::Number("1".to_owned()))),
                }
            }
            (Some(limit), None) => Some(limit.clone()),
            (Some(_), Some(_)) => unreachable!(), // parse error
        };
        let limit_expr = limit.map(|expr| self.bind_expr(&expr)).transpose()?;
        let limit = if let Some(limit_expr) = limit_expr {
            // wrong type error is handled here
            let limit_cast_to_bigint = limit_expr.cast_assign(&DataType::Int64).map_err(|_| {
                RwError::from(ErrorCode::ExprError(
                    "expects an integer or expression that can be evaluated to an integer after LIMIT"
                        .into(),
                ))
            })?;
            let limit = match limit_cast_to_bigint.try_fold_const() {
                Some(Ok(Some(datum))) => {
                    let value = datum.as_int64();
                    if *value < 0 {
                        return Err(ErrorCode::ExprError(
                            format!("LIMIT must not be negative, but found: {}", *value).into(),
                        )
                            .into());
                    }
                    *value as u64
                }
                // If evaluated to NULL, we follow PG to treat NULL as no limit
                Some(Ok(None)) => {
                    u64::MAX
                }
                // not const error
                None => return Err(ErrorCode::ExprError(
                    "expects an integer or expression that can be evaluated to an integer after LIMIT, but found non-const expression"
                        .into(),
                ).into()),
                // eval error
                Some(Err(e)) => {
                    return Err(ErrorCode::ExprError(
                        format!("expects an integer or expression that can be evaluated to an integer after LIMIT,\nbut the evaluation of the expression returns error:{}", e.as_report()
                        ).into(),
                    ).into())
                }
            };
            Some(limit)
        } else {
            None
        };

        let offset = offset
            .as_ref()
            .map(|s| parse_non_negative_i64("OFFSET", s))
            .transpose()?
            .map(|v| v as u64);

        if let Some(with) = with {
            self.bind_with(with)?;
        }
        let mut body = self.bind_set_expr(body)?;
        let name_to_index =
            Self::build_name_to_index(body.schema().fields().iter().map(|f| f.name.clone()));
        let mut extra_order_exprs = vec![];
        let mut distinct_on_order_columns = HashMap::new();
        let visible_output_num = body.schema().len();
        let order = order_by
            .iter()
            .map(|order_by_expr| {
                self.bind_order_by_expr_in_query(
                    order_by_expr,
                    &body,
                    &name_to_index,
                    &mut extra_order_exprs,
                    &mut distinct_on_order_columns,
                    visible_output_num,
                )
            })
            .collect::<Result<_>>()?;
        if let BoundSetExpr::Select(select) = &mut body
            && let BoundDistinct::DistinctOn(entries) = &mut select.distinct
        {
            for (entry_index, column_index) in distinct_on_order_columns {
                entries[entry_index].column_index = Some(column_index);
            }
        }
        Ok(BoundQuery {
            body,
            order,
            limit,
            offset,
            with_ties,
            extra_order_exprs,
        })
    }

    pub fn build_name_to_index(names: impl Iterator<Item = String>) -> HashMap<String, usize> {
        let mut m = HashMap::new();
        names.enumerate().for_each(|(index, name)| {
            m.entry(name)
                // Ambiguous (duplicate) output names are marked with usize::MAX.
                // This is not necessarily an error as long as not actually referenced.
                .and_modify(|v| *v = usize::MAX)
                .or_insert(index);
        });
        m
    }

    /// Bind an `ORDER BY` expression in a [`Query`], which can be either:
    /// * an output-column name
    /// * index of an output column
    /// * an arbitrary expression
    ///
    /// Refer to `bind_group_by_expr_in_select` to see their similarities and differences.
    ///
    /// # Arguments
    ///
    /// * `name_to_index` - visible output column name -> index. Ambiguous (duplicate) output names
    ///   are marked with `usize::MAX`.
    /// * `visible_output_num` - the number of all visible output columns, including duplicates.
    fn bind_order_by_expr_in_query(
        &mut self,
        OrderByExpr {
            expr,
            asc,
            nulls_first,
        }: &OrderByExpr,
        body: &BoundSetExpr,
        name_to_index: &HashMap<String, usize>,
        extra_order_exprs: &mut Vec<ExprImpl>,
        distinct_on_order_columns: &mut HashMap<usize, usize>,
        visible_output_num: usize,
    ) -> Result<ColumnOrder> {
        let order_type = OrderType::from_bools(*asc, *nulls_first);

        // If the query body is a simple `SELECT`, we can reuse an existing select item by
        // expression equality, instead of always appending a new hidden column for ORDER BY.
        //
        // This is only safe for pure expressions. For example, `ORDER BY random()` must not be
        // rewritten to reuse `SELECT random()` because they should be evaluated independently.
        let select_items_for_match = match body {
            BoundSetExpr::Select(s) => Some(&s.select_items[..]),
            _ => None,
        };

        let column_index = match expr {
            Expr::Identifier(name) if let Some(index) = name_to_index.get(&name.real_value()) => {
                match *index != usize::MAX {
                    true => *index,
                    false => {
                        return Err(ErrorCode::BindError(format!(
                            "ORDER BY \"{}\" is ambiguous",
                            name.real_value()
                        ))
                        .into());
                    }
                }
            }
            Expr::Value(Value::Number(number)) => match number.parse::<usize>() {
                Ok(index) if 1 <= index && index <= visible_output_num => index - 1,
                _ => {
                    return Err(ErrorCode::InvalidInputSyntax(format!(
                        "Invalid ordinal number in ORDER BY: {}",
                        number
                    ))
                    .into());
                }
            },
            expr => {
                fn unwrap_nested(expr: &Expr) -> &Expr {
                    match expr {
                        Expr::Nested(inner) => unwrap_nested(inner),
                        _ => expr,
                    }
                }
                let distinct_entries = match body {
                    BoundSetExpr::Select(select) => match &select.distinct {
                        BoundDistinct::DistinctOn(entries) => entries.clone(),
                        _ => vec![],
                    },
                    _ => vec![],
                };
                let bound_expr = self.bind_expr(expr)?;
                let distinct_matches: Vec<usize> = distinct_entries
                    .iter()
                    .enumerate()
                    .filter(|(_, entry)| {
                        entry.source_expr.as_ref().is_some_and(|source| {
                            unwrap_nested(source) == unwrap_nested(expr)
                        }) || (bound_expr.is_pure()
                            && !bound_expr.has_subquery()
                            && entry.expr.is_pure()
                            && !entry.expr.has_subquery()
                            && entry.expr == bound_expr)
                    })
                    .map(|(index, _)| index)
                    .collect();
                if !distinct_matches.is_empty() {
                    let column_index = distinct_matches
                        .iter()
                        .find_map(|index| distinct_entries[*index].column_index)
                        .or_else(|| {
                            distinct_matches
                                .iter()
                                .find_map(|index| distinct_on_order_columns.get(index).copied())
                        })
                        .unwrap_or_else(|| {
                            extra_order_exprs.push(bound_expr.clone());
                            visible_output_num + extra_order_exprs.len() - 1
                        });
                    for index in distinct_matches {
                        if distinct_entries[index].column_index.is_none() {
                            distinct_on_order_columns.insert(index, column_index);
                        }
                    }
                    column_index
                } else if bound_expr.is_pure()
                    && !bound_expr.has_subquery()
                    && let Some(select_items) = select_items_for_match
                    && let Some(existing_idx) = select_items.iter().position(|e| e == &bound_expr)
                {
                    existing_idx
                } else {
                    extra_order_exprs.push(bound_expr);
                    visible_output_num + extra_order_exprs.len() - 1
                }
            }
        };
        Ok(ColumnOrder::new(column_index, order_type))
    }

    fn bind_with(&mut self, with: &With) -> Result<()> {
        if with.recursive {
            return Err(ErrorCode::BindError("RECURSIVE CTE is not supported".to_owned()).into());
        }

        let mut cte_names: HashSet<String> = HashSet::new();

        for cte_table in &with.cte_tables {
            let share_id = self.next_share_id();
            let Cte { alias, cte_inner } = cte_table;
            let table_name = alias.name.real_value();

            // Check whether there are duplicate CTE names within the same WITH clause.
            if cte_names.contains(&table_name) {
                return Err(ErrorCode::DuplicateRelationName(format!(
                    "WITH query name \"{}\" specified more than once",
                    table_name
                ))
                .into());
            }

            cte_names.insert(table_name.clone());

            match cte_inner {
                CteInner::Query(query) => {
                    let bound_query = self.bind_query(query)?;
                    self.context.cte_to_relation.insert(
                        table_name,
                        Rc::new(RefCell::new(BindingCte {
                            share_id,
                            state: BindingCteState::Bound { query: bound_query },
                            alias: alias.clone(),
                        })),
                    );
                }
                CteInner::ChangeLog {
                    from,
                    key,
                    distributed_by,
                } => {
                    self.push_context();
                    let from_table_relation = self.bind_relation_by_name(from, None, None, true)?;
                    let key_indices = key
                        .as_ref()
                        .map(|key| self.bind_changelog_columns(key, "key"))
                        .transpose()?;

                    let distribution_key_indices = distributed_by
                        .as_ref()
                        .map(|columns| self.bind_changelog_columns(columns, "distribution"))
                        .transpose()?;
                    if let (Some(key), Some(distribution_key)) =
                        (&key_indices, &distribution_key_indices)
                    {
                        let invalid_columns = distribution_key
                            .iter()
                            .filter(|index| !key.contains(index))
                            .map(|&index| {
                                Ident::with_quote_unchecked(
                                    '"',
                                    self.context.columns[index].field.name.clone(),
                                )
                                .to_string()
                            })
                            .collect::<Vec<_>>();
                        if !invalid_columns.is_empty() {
                            return Err(ErrorCode::BindError(format!(
                                "Changelog DISTRIBUTED BY columns {} are not included in KEY",
                                invalid_columns.join(", "),
                            ))
                            .into());
                        }
                    }
                    self.pop_context()?;
                    self.context.cte_to_relation.insert(
                        table_name,
                        Rc::new(RefCell::new(BindingCte {
                            share_id,
                            state: BindingCteState::ChangeLog {
                                table: from_table_relation,
                                key_indices,
                                distribution_key_indices,
                            },
                            alias: alias.clone(),
                        })),
                    );
                }
            }
        }
        Ok(())
    }

    fn bind_changelog_columns(&self, columns: &[Ident], kind: &str) -> Result<Vec<usize>> {
        let mut seen = HashSet::new();

        columns
            .iter()
            .map(|ident| {
                let name = ident.real_value();
                let index = self.context.get_column_binding_index(&None, &None, &name)?;
                let column = &self.context.columns[index];

                if column.is_hidden {
                    return Err(ErrorCode::BindError(format!(
                        "Changelog {kind} column \"{name}\" must not be hidden"
                    ))
                    .into());
                }

                if !seen.insert(column.index) {
                    return Err(ErrorCode::BindError(format!(
                        "Changelog {kind} column \"{name}\" specified more than once"
                    ))
                    .into());
                }

                Ok(index)
            })
            .collect()
    }
}

// TODO: Make clause a const generic param after <https://github.com/rust-lang/rust/issues/95174>.
fn parse_non_negative_i64(clause: &str, s: &str) -> Result<i64> {
    match s.parse::<i64>() {
        Ok(v) => {
            if v < 0 {
                Err(ErrorCode::InvalidInputSyntax(format!("{clause} must not be negative")).into())
            } else {
                Ok(v)
            }
        }
        Err(e) => Err(ErrorCode::InvalidInputSyntax(e.to_report_string()).into()),
    }
}
