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

use anyhow::{Result, bail};
use itertools::Itertools;
use rand::{Rng, RngExt as _};
use risingwave_sqlparser::ast::Expr::BinaryOp;
use risingwave_sqlparser::ast::{
    Assignment, AssignmentValue, BinaryOperator, Expr, ObjectName, Query, SetExpr, Statement,
    Values,
};

use crate::Table;
use crate::sql_gen::SqlGenerator;
use crate::sql_gen::expr::typed_null;

impl<'a, R: Rng + 'a> SqlGenerator<'a, R> {
    pub(crate) fn generate_insert_statement(
        &mut self,
        table: &Table,
        row_count: usize,
    ) -> Statement {
        let table_name = ObjectName(vec![table.name.as_str().into()]);
        let values = self.gen_values(table, row_count);
        let source = Query {
            with: None,
            body: SetExpr::Values(Values(values)),
            order_by: vec![],
            limit: None,
            offset: None,
            fetch: None,
        };
        Statement::Insert {
            table_name,
            columns: vec![],
            source: Box::new(source),
            returning: vec![],
        }
    }

    pub(crate) fn generate_update_statements(
        &mut self,
        tables: &[Table],
        inserts: &[Statement],
    ) -> Result<Vec<Statement>> {
        let mut updates = vec![];
        for insert in inserts {
            if self.rng.random_bool(0.2) {
                match insert {
                    Statement::Insert {
                        table_name, source, ..
                    } => {
                        let values = Self::extract_insert_values(source)?;
                        let table = tables
                            .iter()
                            .find(|table| table.name == table_name.real_value())
                            .expect("Inserted values should always have an existing table");
                        let pk_indices = &table.pk_indices;
                        let mut updates_for_insert =
                            self.generate_update_statements_inner(table, values, pk_indices);
                        updates.append(&mut updates_for_insert);
                    }
                    _ => bail!("Should only have insert statements"),
                }
            }
        }
        Ok(updates)
    }

    pub(crate) fn generate_update_statements_inner(
        &mut self,
        table: &Table,
        values: &[Vec<Expr>],
        pk_indices: &[usize],
    ) -> Vec<Statement> {
        if pk_indices.is_empty() {
            // do delete for a random subset of rows.
            let delete_statements = self.generate_delete_statements(table, values);
            // then insert back some number of rows.
            let insert_statements = if delete_statements.is_empty() {
                vec![]
            } else {
                let insert_statement =
                    self.generate_insert_statement(table, delete_statements.len());
                vec![insert_statement]
            };
            delete_statements
                .into_iter()
                .chain(insert_statements)
                .collect()
        } else {
            let value_indices = (0..table.columns.len())
                .filter(|i| !pk_indices.contains(i))
                .collect_vec();
            values
                .iter()
                .filter_map(|row| {
                    if !self.rng.random_bool(0.1) {
                        return None;
                    }
                    if self.flip_coin() {
                        return Some(Self::row_to_delete_statement(table, pk_indices, row));
                    }
                    let mut updated_row = row.clone();
                    for value_index in &value_indices {
                        updated_row[*value_index] = self.gen_column_value(table, *value_index);
                    }
                    Some(Self::row_to_update_statement(
                        table,
                        pk_indices,
                        &value_indices,
                        &updated_row,
                    ))
                })
                .collect_vec()
        }
    }

    fn row_to_delete_statement(
        table: &Table,
        selected_indices: &[usize],
        row: &[Expr],
    ) -> Statement {
        Statement::Delete {
            table_name: ObjectName::from_test_str(&table.name),
            selection: Some(Self::create_selection_expr(table, selected_indices, row)),
            returning: vec![],
        }
    }

    fn row_to_update_statement(
        table: &Table,
        pk_indices: &[usize],
        value_indices: &[usize],
        row: &[Expr],
    ) -> Statement {
        let assignments = value_indices
            .iter()
            .copied()
            .map(|i| {
                let id = vec![table.columns[i].base_name()];
                let value = AssignmentValue::Expr(row[i].clone());
                Assignment { id, value }
            })
            .collect_vec();
        assert!(!assignments.is_empty());
        Statement::Update {
            table_name: ObjectName::from_test_str(&table.name),
            assignments,
            selection: Some(Self::create_selection_expr(table, pk_indices, row)),
            returning: vec![],
        }
    }

    fn create_selection_expr(table: &Table, selected_indices: &[usize], row: &[Expr]) -> Expr {
        assert!(!selected_indices.is_empty());
        let match_exprs = selected_indices
            .iter()
            .copied()
            .map(|i| {
                let match_val = row[i].clone();
                let match_col = table.columns[i].name_expr();

                // `=` never matches NULL.
                Expr::IsNotDistinctFrom(Box::new(match_col), Box::new(match_val))
            })
            .collect_vec();
        match_exprs
            .into_iter()
            .reduce(|l, r| BinaryOp {
                left: Box::new(l),
                op: BinaryOperator::And,
                right: Box::new(r),
            })
            .expect("selected columns should be non empty")
    }

    fn generate_delete_statements(
        &mut self,
        table: &Table,
        values: &[Vec<Expr>],
    ) -> Vec<Statement> {
        let selected = (0..table.columns.len()).collect_vec();
        values
            .iter()
            .filter(|_| self.rng.random_bool(0.1))
            .map(|row| Self::row_to_delete_statement(table, &selected, row))
            .collect()
    }

    fn extract_insert_values(source: &Query) -> Result<&[Vec<Expr>]> {
        let body = &source.body;
        match body {
            SetExpr::Values(values) => Ok(&values.0),
            _ => bail!("Should not have insert values"),
        }
    }

    fn gen_values(&mut self, table: &Table, row_count: usize) -> Vec<Vec<Expr>> {
        (0..row_count).map(|_| self.gen_row(table)).collect()
    }

    fn gen_row(&mut self, table: &Table) -> Vec<Expr> {
        (0..table.columns.len())
            .map(|index| self.gen_column_value(table, index))
            .collect()
    }

    /// Generates a value for a table column, which may be NULL unless the column is part of the
    /// primary key.
    fn gen_column_value(&mut self, table: &Table, index: usize) -> Expr {
        let data_type = &table.columns[index].data_type;
        if !table.pk_indices.contains(&index) && self.rng.random_bool(0.1) {
            typed_null(data_type)
        } else {
            self.gen_simple_scalar(data_type)
        }
    }
}
