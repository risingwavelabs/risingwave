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

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_sqlparser::ast::ObjectName;

use super::RwPgResponse;
use crate::binder::Binder;
use crate::catalog::OwnedByUserCatalog;
use crate::error::{ErrorCode, Result};
use crate::handler::HandlerArgs;
use crate::handler::purge_iceberg_table::iceberg_engine_tables_kept_notice;

pub async fn handle_drop_database(
    handler_args: HandlerArgs,
    database_name: ObjectName,
    if_exists: bool,
) -> Result<RwPgResponse> {
    let session = handler_args.session;
    let catalog_reader = session.env().catalog_reader();
    let database_name = Binder::resolve_database_name(database_name)?;
    if session.database() == database_name {
        return Err(ErrorCode::PermissionDenied(
            "cannot drop the currently open database".to_owned(),
        )
        .into());
    }
    let database = {
        let reader = catalog_reader.read_guard();
        match reader.get_database_by_name(&database_name) {
            Ok(db) => db.clone(),
            Err(err) => {
                // Unable to find this database. If `if_exists` is true,
                // we can just return success.
                return if if_exists {
                    Ok(PgResponse::builder(StatementType::DROP_DATABASE)
                        .notice(format!(
                            "database \"{}\" does not exist, skipping",
                            database_name
                        ))
                        .into())
                } else {
                    Err(err.into())
                };
            }
        }
    };

    // Check if database was created by an admin user, if so, require admin privilege to drop
    {
        let user_reader = session.env().user_info_reader().read_guard();
        let current_user = user_reader
            .get_user_by_name(&session.user_name())
            .ok_or_else(|| ErrorCode::PermissionDenied("Session user is invalid".to_owned()))?;

        // If the database owner was an admin, only admin users can delete it
        if let Some(database_owner) = user_reader.get_user_by_id(&database.owner())
            && database_owner.is_admin
            && !current_user.is_admin
        {
            return Err(ErrorCode::PermissionDenied(
                "only admin users can drop databases created by admin users".to_owned(),
            )
            .into());
        }
    }

    session.check_privilege_for_drop_alter_db_schema(&database)?;

    let catalog_writer = session.catalog_writer()?;
    catalog_writer.drop_database(database.id()).await?;

    let mut builder = RwPgResponse::builder(StatementType::DROP_DATABASE);
    if let Some(notice) = iceberg_engine_tables_kept_notice(
        database
            .iter_schemas()
            .flat_map(|schema| schema.iter_user_table()),
    ) {
        builder = builder.notice(format!(
            "{notice} Tables in a hosted catalog can only be purged from a database with the same name, so recreate the database \"{database_name}\" and the connection first."
        ));
    }
    Ok(builder.into())
}

#[cfg(test)]
mod tests {
    use crate::test_utils::LocalFrontend;

    #[tokio::test]
    async fn test_drop_database() {
        let frontend = LocalFrontend::new(Default::default()).await;
        let session = frontend.session_ref();
        let catalog_reader = session.env().catalog_reader();

        frontend.run_sql("CREATE DATABASE database").await.unwrap();

        frontend.run_sql("CREATE SCHEMA schema").await.unwrap();

        frontend.run_sql("DROP SCHEMA public").await.unwrap();

        frontend.run_sql("CREATE USER user WITH NOSUPERUSER NOCREATEDB PASSWORD 'md5827ccb0eea8a706c4c34a16891f84e7b'").await.unwrap();
        let user_id = {
            let user_reader = session.env().user_info_reader();
            user_reader
                .read_guard()
                .get_user_by_name("user")
                .unwrap()
                .id
        };
        let res = frontend
            .run_user_sql(
                "DROP DATABASE database",
                "dev".to_owned(),
                "user".to_owned(),
                user_id,
            )
            .await;
        assert!(res.is_err());

        frontend.run_sql("DROP DATABASE database").await.unwrap();

        let database = catalog_reader
            .read_guard()
            .get_database_by_name("database")
            .ok()
            .cloned();
        assert!(database.is_none());
    }
}
