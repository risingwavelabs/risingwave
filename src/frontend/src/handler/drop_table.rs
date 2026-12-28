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

use pgwire::pg_response::StatementType;
use risingwave_common::bail;
use risingwave_sqlparser::ast::ObjectName;

use super::RwPgResponse;
use super::util::{LongRunningNotificationAction, execute_with_long_running_notification};
use crate::binder::Binder;
use crate::catalog::RelationKind;
use crate::catalog::root_catalog::SchemaPath;
use crate::catalog::table_catalog::TableType;
use crate::error::{ErrorCode, Result};
use crate::handler::HandlerArgs;
use crate::handler::purge_iceberg_table::IcebergSinkTarget;

pub async fn handle_drop_table(
    handler_args: HandlerArgs,
    table_name: ObjectName,
    if_exists: bool,
    cascade: bool,
    purge: bool,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let db_name = &session.database();
    let (schema_name, table_name) = Binder::resolve_schema_qualified_name(db_name, &table_name)?;
    let search_path = session.config().search_path();
    let user_name = &session.user_name();

    let schema_path = SchemaPath::new(schema_name.as_deref(), &search_path, user_name);

    let (source_id, table_id, iceberg_sink) = {
        let reader = session.env().catalog_reader().read_guard();
        let (table, schema_name) =
            match reader.get_created_table_by_name(db_name, schema_path, &table_name) {
                Ok((t, s)) => (t, s),
                Err(e) => {
                    return if if_exists {
                        Ok(RwPgResponse::builder(StatementType::DROP_TABLE)
                            .notice(format!("table \"{}\" does not exist, skipping", table_name))
                            .into())
                    } else {
                        Err(reader
                            .wrong_kind_for_drop(
                                db_name,
                                schema_path,
                                &table_name,
                                RelationKind::Table,
                            )
                            .unwrap_or(e)
                            .into())
                    };
                }
            };

        session.check_privilege_for_drop_alter(schema_name, &**table)?;

        if table.table_type() != TableType::Table {
            return Err(table.bad_drop_error());
        }

        if purge && !table.is_iceberg_engine_table() {
            return Err(ErrorCode::InvalidInputSyntax(format!(
                "DROP TABLE ... PURGE is only supported for Iceberg engine tables, but table \"{}\" is not",
                table_name
            ))
            .into());
        }

        // The internal sink through which an Iceberg engine table writes to its Iceberg table.
        let iceberg_sink = table.iceberg_sink_name().and_then(|sink_name| {
            reader
                .get_schema_by_name(db_name, schema_name)
                .ok()?
                .get_any_sink_by_name(&sink_name)
                .cloned()
        });

        (table.associated_source_id(), table.id(), iceberg_sink)
    };

    let iceberg_target = match iceberg_sink {
        Some(sink) => IcebergSinkTarget::resolve_for_drop(&session, &sink, purge)?,
        None if purge => bail!(
            "cannot find the Iceberg sink of Iceberg engine table \"{}\"",
            table_name
        ),
        None => None,
    };

    let catalog_writer = session.catalog_writer()?;
    execute_with_long_running_notification(
        catalog_writer.drop_table(source_id, table_id, cascade),
        &session,
        "DROP TABLE",
        LongRunningNotificationAction::SuggestRecover,
    )
    .await?;

    let mut builder = RwPgResponse::builder(StatementType::DROP_TABLE);
    if let Some(target) = iceberg_target
        && let Some(notice) = target.finish_drop(purge).await
    {
        builder = builder.notice(notice);
    }
    Ok(builder.into())
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::{DEFAULT_DATABASE_NAME, DEFAULT_SCHEMA_NAME};

    use crate::catalog::root_catalog::SchemaPath;
    use crate::test_utils::LocalFrontend;

    #[tokio::test]
    async fn test_drop_table_handler() {
        let sql_create_table = "create table t (v1 smallint);";
        let sql_drop_table = "drop table t;";
        let frontend = LocalFrontend::new(Default::default()).await;
        frontend.run_sql(sql_create_table).await.unwrap();
        frontend.run_sql(sql_drop_table).await.unwrap();

        let session = frontend.session_ref();
        let catalog_reader = session.env().catalog_reader().read_guard();
        let schema_path = SchemaPath::Name(DEFAULT_SCHEMA_NAME);

        let source = catalog_reader.get_source_by_name(DEFAULT_DATABASE_NAME, schema_path, "t");
        assert!(source.is_err());

        let table =
            catalog_reader.get_created_table_by_name(DEFAULT_DATABASE_NAME, schema_path, "t");
        assert!(table.is_err());
    }

    #[tokio::test]
    async fn test_drop_table_purge_requires_iceberg_engine() {
        let frontend = LocalFrontend::new(Default::default()).await;
        frontend.run_sql("create table t (v1 int);").await.unwrap();

        let err = frontend.run_sql("drop table t purge;").await.unwrap_err();
        assert!(
            err.to_string()
                .contains("only supported for Iceberg engine tables"),
            "{err}"
        );

        // The table is not dropped when `PURGE` is rejected.
        frontend.run_sql("drop table t;").await.unwrap();
    }
}
