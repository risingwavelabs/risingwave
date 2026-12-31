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

//! Repairs the catalogs and the stream plans that a sink into a table relies on.
//!
//! A sink records the columns it emits in `original_target_columns`, and the target table maps
//! them to its own columns by id. Sinks created before that field existed have it empty. Their
//! target tables have not been altered since, so these are the table's current columns.
//!
//! A column the sink does not emit takes its default in the target table's fragment, from the
//! expression stored in the table's catalog. Tables created before `DEFAULT now()` was stored as
//! `proctime()` still hold `now()` there, which a stream executor cannot evaluate.
//!
//! A sink does not emit the generated columns of the target table either. The `UpstreamSinkUnion`
//! node of the table computes them, with the project that the frontend stores in it. Tables
//! planned before that have no such project. They do have one over their `Dml` node, which
//! computes the same columns for the rows of DML statements from a row without them. This
//! migration copies it, with its input references pointed at the columns of the table.

use std::collections::HashMap;

use prost::Message;
use risingwave_pb::expr::expr_node::{PbType, RexNode};
use risingwave_pb::expr::{FunctionCall, PbExprNode};
use risingwave_pb::plan_common::PbColumnCatalog;
use risingwave_pb::plan_common::column_desc::GeneratedOrDefaultColumn;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{ProjectNode, StreamNode};
use sea_orm::{FromQueryResult, Statement};
use sea_orm_migration::prelude::*;
use thiserror_ext::AsReport;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let connection = manager.get_connection();
        let database_backend = connection.get_database_backend();

        let (sql, values) = Query::select()
            .columns([
                (Sink::Table, Sink::SinkId),
                (Sink::Table, Sink::OriginalTargetColumns),
            ])
            .expr_as(
                Expr::col((Table::Table, Table::Columns)),
                Alias::new("table_columns"),
            )
            .from(Sink::Table)
            .inner_join(
                Table::Table,
                Expr::col((Table::Table, Table::TableId)).equals((Sink::Table, Sink::TargetTable)),
            )
            .build_any(&*database_backend.get_query_builder());
        let rows = connection
            .query_all(Statement::from_sql_and_values(
                database_backend,
                sql,
                values,
            ))
            .await?;
        for row in rows {
            let sink = SinkRow::from_query_result(&row, "")?;
            if sink.original_target_columns.is_some_and(|c| !c.is_empty()) {
                continue;
            }
            manager
                .exec_stmt(
                    Query::update()
                        .table(Sink::Table)
                        .value(Sink::OriginalTargetColumns, sink.table_columns)
                        .and_where(Expr::col(Sink::SinkId).eq(sink.sink_id))
                        .to_owned(),
                )
                .await?;
        }

        let (sql, values) = Query::select()
            .columns([Table::TableId, Table::Columns])
            .from(Table::Table)
            .and_where(Expr::col(Table::TableType).eq("TABLE"))
            .build_any(&*database_backend.get_query_builder());
        let rows = connection
            .query_all(Statement::from_sql_and_values(
                database_backend,
                sql,
                values,
            ))
            .await?;
        let mut generated_columns = HashMap::new();
        for row in rows {
            let table = TableRow::from_query_result(&row, "")?;
            let mut columns =
                ColumnCatalogArray::decode(table.columns.as_slice()).map_err(|err| {
                    DbErr::Custom(format!(
                        "failed to decode columns for table {}: {}",
                        table.table_id,
                        err.as_report()
                    ))
                })?;
            let generated = columns
                .inner
                .iter()
                .map(|column| {
                    matches!(
                        column
                            .column_desc
                            .as_ref()
                            .and_then(|desc| desc.generated_or_default_column.as_ref()),
                        Some(GeneratedOrDefaultColumn::GeneratedColumn(_))
                    )
                })
                .collect::<Vec<_>>();
            if generated.contains(&true) {
                generated_columns.insert(table.table_id, generated);
            }
            let mut rewritten = false;
            for column in &mut columns.inner {
                if let Some(GeneratedOrDefaultColumn::DefaultColumn(default)) = column
                    .column_desc
                    .as_mut()
                    .and_then(|desc| desc.generated_or_default_column.as_mut())
                    && let Some(expr) = default.expr.as_mut()
                {
                    rewritten |= rewrite_now_to_proctime(expr);
                }
            }
            if !rewritten {
                continue;
            }
            manager
                .exec_stmt(
                    Query::update()
                        .table(Table::Table)
                        .value(Table::Columns, columns.encode_to_vec())
                        .and_where(Expr::col(Table::TableId).eq(table.table_id))
                        .to_owned(),
                )
                .await?;
        }

        let (sql, values) = Query::select()
            .columns([Fragment::FragmentId, Fragment::JobId, Fragment::StreamNode])
            .from(Fragment::Table)
            .and_where(Expr::col(Fragment::JobId).is_in(generated_columns.keys().copied()))
            .build_any(&*database_backend.get_query_builder());
        let rows = connection
            .query_all(Statement::from_sql_and_values(
                database_backend,
                sql,
                values,
            ))
            .await?;
        let mut fragments = vec![];
        for row in rows {
            let fragment = FragmentRow::from_query_result(&row, "")?;
            let stream_node =
                StreamNode::decode(fragment.stream_node.as_slice()).map_err(|err| {
                    DbErr::Custom(format!(
                        "failed to decode stream node for fragment {}: {}",
                        fragment.fragment_id,
                        err.as_report()
                    ))
                })?;
            fragments.push((fragment.fragment_id, fragment.job_id, stream_node));
        }
        let mut generated_column_projects = HashMap::new();
        for (_, job_id, stream_node) in &fragments {
            let Some(dml_project) = find_dml_project(stream_node) else {
                continue;
            };
            let generated = &generated_columns[job_id];
            let dml_to_table = generated
                .iter()
                .enumerate()
                .filter(|(_, generated)| !**generated)
                .map(|(idx, _)| idx as u32)
                .collect::<Vec<_>>();
            let mut select_list = dml_project.select_list.clone();
            if select_list.len() == generated.len()
                && select_list
                    .iter_mut()
                    .all(|expr| repoint_input_refs(expr, &dml_to_table))
                && select_list
                    .iter()
                    .zip(generated)
                    .enumerate()
                    .all(|(idx, (expr, generated))| {
                        *generated || expr.rex_node == Some(RexNode::InputRef(idx as u32))
                    })
            {
                generated_column_projects.insert(
                    *job_id,
                    ProjectNode {
                        select_list,
                        nondecreasing_exprs: dml_project.nondecreasing_exprs.clone(),
                        ..Default::default()
                    },
                );
            }
        }
        for (fragment_id, job_id, mut stream_node) in fragments {
            if let Some(generated_column_project) = generated_column_projects.get(&job_id)
                && set_generated_column_project(&mut stream_node, generated_column_project)
            {
                manager
                    .exec_stmt(
                        Query::update()
                            .table(Fragment::Table)
                            .value(Fragment::StreamNode, stream_node.encode_to_vec())
                            .and_where(Expr::col(Fragment::FragmentId).eq(fragment_id))
                            .to_owned(),
                    )
                    .await?;
            }
        }

        Ok(())
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

fn rewrite_now_to_proctime(expr: &mut PbExprNode) -> bool {
    let children = match expr.rex_node.as_mut() {
        Some(RexNode::Now(_)) => {
            expr.function_type = PbType::Proctime.into();
            expr.rex_node = Some(RexNode::FuncCall(FunctionCall { children: vec![] }));
            return true;
        }
        Some(RexNode::FuncCall(call)) => &mut call.children,
        Some(RexNode::Udf(udf)) => &mut udf.children,
        _ => return false,
    };
    children.iter_mut().fold(false, |rewritten, child| {
        rewrite_now_to_proctime(child) | rewritten
    })
}

/// Finds the project that computes the generated columns of a table over its `Dml` node.
fn find_dml_project(node: &StreamNode) -> Option<&ProjectNode> {
    if let Some(NodeBody::Project(project)) = &node.node_body
        && let [input] = node.input.as_slice()
        && matches!(input.node_body, Some(NodeBody::Dml(_)))
    {
        return Some(project);
    }
    node.input.iter().find_map(find_dml_project)
}

/// Points the input references of `expr` at the columns of the table, given the table column of
/// each `Dml` column. The body of a lambda, the last child of its function, refers to the
/// arguments of the lambda and is kept. Returns false if a reference is out of range.
fn repoint_input_refs(expr: &mut PbExprNode, dml_to_table: &[u32]) -> bool {
    let has_lambda = matches!(
        expr.function_type(),
        PbType::ArrayTransform | PbType::MapFilter
    );
    let children = match expr.rex_node.as_mut() {
        Some(RexNode::InputRef(idx)) => {
            let Some(table_idx) = dml_to_table.get(*idx as usize) else {
                return false;
            };
            *idx = *table_idx;
            return true;
        }
        Some(RexNode::FuncCall(call)) => &mut call.children,
        Some(RexNode::Udf(udf)) => &mut udf.children,
        _ => return true,
    };
    let input_count = children.len().saturating_sub(has_lambda as usize);
    children[..input_count]
        .iter_mut()
        .all(|child| repoint_input_refs(child, dml_to_table))
}

/// Sets the project of the `UpstreamSinkUnion` node in `node` if it has none. Returns whether it
/// was set.
fn set_generated_column_project(
    node: &mut StreamNode,
    generated_column_project: &ProjectNode,
) -> bool {
    if let Some(NodeBody::UpstreamSinkUnion(upstream_sink_union)) = &mut node.node_body
        && upstream_sink_union.generated_column_project.is_none()
    {
        upstream_sink_union.generated_column_project = Some(generated_column_project.clone());
        return true;
    }
    node.input
        .iter_mut()
        .any(|input| set_generated_column_project(input, generated_column_project))
}

#[derive(Clone, PartialEq, Message)]
struct ColumnCatalogArray {
    #[prost(message, repeated, tag = "1")]
    inner: Vec<PbColumnCatalog>,
}

#[derive(FromQueryResult)]
struct SinkRow {
    sink_id: i32,
    original_target_columns: Option<Vec<u8>>,
    table_columns: Vec<u8>,
}

#[derive(FromQueryResult)]
struct TableRow {
    table_id: i32,
    columns: Vec<u8>,
}

#[derive(FromQueryResult)]
struct FragmentRow {
    fragment_id: i32,
    job_id: i32,
    stream_node: Vec<u8>,
}

#[derive(DeriveIden)]
enum Sink {
    Table,
    SinkId,
    TargetTable,
    OriginalTargetColumns,
}

#[derive(DeriveIden)]
enum Table {
    Table,
    TableId,
    TableType,
    Columns,
}

#[derive(DeriveIden)]
enum Fragment {
    Table,
    FragmentId,
    JobId,
    StreamNode,
}
