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

//! Prepare auto schema change for Iceberg pk-index sinks:
//! - create the table of schema changes that the sinks have not reached yet;
//! - make the internal pk-index sink of every Iceberg engine table follow the table's schema, as
//!   the internal sinks without a pk index already do. The parent table is identified by
//!   `object.belong_to_oid`, not by the sink name, because the name may drift.

use std::collections::BTreeMap;

use sea_orm::{FromJsonQueryResult, FromQueryResult, Statement};
use sea_orm_migration::prelude::*;
use serde::{Deserialize, Serialize};

use crate::utils::ColumnDefExt;

// Keep these synchronized with `risingwave_connector::sink::iceberg::ENABLE_PK_INDEX`.
const ENABLE_PK_INDEX: &str = "enable_pk_index";

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table(PendingSinkSchemaChange::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(PendingSinkSchemaChange::SinkId)
                            .integer()
                            .primary_key(),
                    )
                    .col(
                        ColumnDef::new(PendingSinkSchemaChange::SwitchEpoch)
                            .big_integer()
                            .not_null(),
                    )
                    .col(
                        ColumnDef::new(PendingSinkSchemaChange::NewPlan)
                            .rw_binary(manager)
                            .not_null(),
                    )
                    .foreign_key(
                        &mut ForeignKey::create()
                            .name("FK_pending_sink_schema_change_object_id")
                            .from(
                                PendingSinkSchemaChange::Table,
                                PendingSinkSchemaChange::SinkId,
                            )
                            .to(Object::Table, Object::Oid)
                            .on_delete(ForeignKeyAction::Cascade)
                            .to_owned(),
                    )
                    .to_owned(),
            )
            .await?;
        backfill_engine_sink_auto_refresh_schema(manager).await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // The backfilled `auto_refresh_schema_from_table` values stay. Older versions cannot change
        // the schema of pk-index sinks, and reject schema changes of the tables these sinks follow.
        manager
            .drop_table(
                Table::drop()
                    .table(PendingSinkSchemaChange::Table)
                    .to_owned(),
            )
            .await
    }
}

#[derive(Clone, Debug, PartialEq, FromJsonQueryResult, Serialize, Deserialize, Default)]
struct Property(BTreeMap<String, String>);

#[derive(Debug, FromQueryResult)]
struct EngineSinkRow {
    sink_id: i32,
    properties: Property,
    table_id: i32,
}

async fn backfill_engine_sink_auto_refresh_schema(
    manager: &SchemaManager<'_>,
) -> Result<(), DbErr> {
    let connection = manager.get_connection();
    let backend = connection.get_database_backend();
    let (sql, values) = Query::select()
        .expr_as(
            Expr::col((Sink::Table, Sink::SinkId)),
            Alias::new("sink_id"),
        )
        .expr_as(
            Expr::col((Sink::Table, Sink::Properties)),
            Alias::new("properties"),
        )
        .expr_as(
            Expr::col((TableIden::Table, TableIden::TableId)),
            Alias::new("table_id"),
        )
        .from(Sink::Table)
        .inner_join(
            Object::Table,
            Expr::col((Object::Table, Object::Oid)).equals((Sink::Table, Sink::SinkId)),
        )
        .inner_join(
            TableIden::Table,
            Expr::col((TableIden::Table, TableIden::TableId))
                .equals((Object::Table, Object::BelongToOid)),
        )
        .and_where(Expr::col((TableIden::Table, TableIden::Engine)).eq("ICEBERG"))
        .and_where(Expr::col((Sink::Table, Sink::AutoRefreshSchemaFromTable)).is_null())
        .build_any(&*backend.get_query_builder());

    for row in connection
        .query_all(Statement::from_sql_and_values(backend, sql, values))
        .await?
    {
        let row = EngineSinkRow::from_query_result(&row, "")?;
        let enable_pk_index = row
            .properties
            .0
            .get(ENABLE_PK_INDEX)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        if !enable_pk_index {
            continue;
        }
        manager
            .exec_stmt(
                Query::update()
                    .table(Sink::Table)
                    .value(Sink::AutoRefreshSchemaFromTable, row.table_id)
                    .and_where(Expr::col(Sink::SinkId).eq(row.sink_id))
                    .to_owned(),
            )
            .await?;
    }
    Ok(())
}

#[derive(DeriveIden)]
enum PendingSinkSchemaChange {
    Table,
    SinkId,
    SwitchEpoch,
    NewPlan,
}

#[derive(DeriveIden)]
enum Sink {
    Table,
    SinkId,
    Properties,
    AutoRefreshSchemaFromTable,
}

#[derive(DeriveIden)]
enum Object {
    Table,
    Oid,
    BelongToOid,
}

#[derive(DeriveIden)]
enum TableIden {
    #[sea_orm(iden = "table")]
    Table,
    TableId,
    Engine,
}
