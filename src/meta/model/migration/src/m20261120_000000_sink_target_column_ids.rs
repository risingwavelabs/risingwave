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

//! A sink into a table persists the ids of the target table columns it writes, so that a change of
//! the target table can be rejected exactly when it affects such a column. This migration adds the
//! column and backfills it from the sink's definition: the column list of
//! `CREATE SINK ... INTO t(cols)` when there is one, otherwise the first DML columns of the target
//! table, as many as the sink has visible columns. Columns the table has lost since then are left
//! out, so that a table whose sink-written column was already dropped by an auto schema change keeps
//! accepting changes.
//!
//! It also fills in `original_target_columns` for sinks created before that field existed. Their
//! target tables have not been altered since, so these are the table's current columns.

use std::collections::HashSet;

use prost::Message;
use risingwave_common::catalog::{ColumnCatalog, ColumnId};
use risingwave_pb::plan_common::PbColumnCatalog;
use risingwave_sqlparser::ast::Statement as SqlStatement;
use risingwave_sqlparser::parser::Parser;
use sea_orm::{FromQueryResult, Statement};
use sea_orm_migration::prelude::{Table as MigrationTable, *};
use thiserror_ext::AsReport;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if !manager.has_column("sink", "target_column_ids").await? {
            manager
                .alter_table(
                    MigrationTable::alter()
                        .table(Sink::Table)
                        .add_column(ColumnDef::new(Sink::TargetColumnIds).json_binary())
                        .to_owned(),
                )
                .await?;
        }

        let connection = manager.get_connection();
        let database_backend = connection.get_database_backend();
        let (sql, values) = Query::select()
            .columns([
                (Sink::Table, Sink::SinkId),
                (Sink::Table, Sink::Definition),
                (Sink::Table, Sink::Columns),
                (Sink::Table, Sink::OriginalTargetColumns),
            ])
            .expr_as(
                Expr::col((Table::Table, Table::Columns)),
                Alias::new("table_columns"),
            )
            .from(Sink::Table)
            .left_join(
                Table::Table,
                Expr::col((Table::Table, Table::TableId)).equals((Sink::Table, Sink::TargetTable)),
            )
            .and_where(Expr::col((Sink::Table, Sink::TargetTable)).is_not_null())
            .and_where(Expr::col((Sink::Table, Sink::TargetColumnIds)).is_null())
            .build_any(&*database_backend.get_query_builder());

        let rows = connection
            .query_all(Statement::from_sql_and_values(
                database_backend,
                sql,
                values,
            ))
            .await?;
        for row in rows {
            let mut sink = SinkRow::from_query_result(&row, "")?;
            if sink
                .original_target_columns
                .as_ref()
                .is_none_or(|c| c.is_empty())
            {
                sink.original_target_columns = sink.table_columns.clone();
            }
            let target_column_ids = sink.target_column_ids()?;
            manager
                .exec_stmt(
                    Query::update()
                        .table(Sink::Table)
                        .value(
                            Sink::TargetColumnIds,
                            serde_json::to_value(target_column_ids).unwrap(),
                        )
                        .value(Sink::OriginalTargetColumns, sink.original_target_columns)
                        .and_where(Expr::col(Sink::SinkId).eq(sink.sink_id))
                        .to_owned(),
                )
                .await?;
        }

        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                MigrationTable::alter()
                    .table(Sink::Table)
                    .drop_column(Sink::TargetColumnIds)
                    .to_owned(),
            )
            .await
    }
}

#[derive(Clone, PartialEq, Message)]
struct ColumnCatalogArray {
    #[prost(message, repeated, tag = "1")]
    inner: Vec<PbColumnCatalog>,
}

fn decode_columns(sink_id: i32, bytes: &[u8]) -> Result<Vec<ColumnCatalog>, DbErr> {
    let columns = ColumnCatalogArray::decode(bytes).map_err(|err| {
        DbErr::Custom(format!(
            "failed to decode columns for sink {}: {}",
            sink_id,
            err.as_report()
        ))
    })?;
    Ok(columns.inner.into_iter().map(ColumnCatalog::from).collect())
}

#[derive(FromQueryResult)]
struct SinkRow {
    sink_id: i32,
    definition: String,
    columns: Vec<u8>,
    original_target_columns: Option<Vec<u8>>,
    table_columns: Option<Vec<u8>>,
}

impl SinkRow {
    /// The list may contain a column the sink does not write, but never misses one it writes:
    /// - if the definition cannot be parsed, all columns are taken as written;
    /// - sinks created before generated columns were skipped when matching by position write a
    ///   subset of the columns listed here.
    fn target_column_ids(&self) -> Result<Vec<i32>, DbErr> {
        let table_columns = match &self.table_columns {
            Some(bytes) => decode_columns(self.sink_id, bytes)?,
            None => vec![],
        };
        let target_columns = match &self.original_target_columns {
            Some(bytes) => decode_columns(self.sink_id, bytes)?,
            None => vec![],
        };

        let visible_column_count = decode_columns(self.sink_id, &self.columns)?
            .iter()
            .filter(|c| !c.is_hidden())
            .count();
        let (column_list, written_count) = match Parser::parse_exactly_one(&self.definition) {
            Ok(SqlStatement::CreateSink { stmt }) if !stmt.columns.is_empty() => {
                (stmt.columns.iter().map(|c| c.real_value()).collect(), 0)
            }
            Ok(SqlStatement::CreateSink { .. }) => (HashSet::new(), visible_column_count),
            _ => (HashSet::new(), usize::MAX),
        };

        let table_column_ids: HashSet<ColumnId> =
            table_columns.iter().map(|c| c.column_id()).collect();
        Ok(target_columns
            .iter()
            .filter(|c| c.can_dml())
            .enumerate()
            .filter(|(i, c)| *i < written_count || column_list.contains(c.name()))
            .filter(|(_, c)| table_column_ids.contains(&c.column_id()))
            .map(|(_, c)| c.column_id().get_id())
            .collect())
    }
}

#[derive(DeriveIden)]
enum Sink {
    Table,
    SinkId,
    Definition,
    Columns,
    TargetTable,
    OriginalTargetColumns,
    TargetColumnIds,
}

#[derive(DeriveIden)]
enum Table {
    Table,
    TableId,
    Columns,
}
