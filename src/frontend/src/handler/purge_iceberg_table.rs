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

//! `PURGE ICEBERG TABLE` and the purge step of `DROP TABLE ... PURGE` / `DROP SINK ... PURGE`.
//!
//! Dropping a RisingWave table or sink never deletes the Iceberg table it writes to. Deleting an
//! Iceberg table and its data is a separate operation on the Iceberg catalog, so it works for any
//! Iceberg table, whether or not RisingWave created it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use iceberg::{NamespaceIdent, TableIdent};
use itertools::Itertools;
use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::bail;
use risingwave_common::catalog::ICEBERG_SINK_PREFIX;
use risingwave_common::secret::LocalSecretManager;
use risingwave_common::system_param::reader::SystemParamsRead;
use risingwave_connector::connector_common::{
    create_catalog_from_options, enforce_secret_catalog_options, is_iceberg_catalog_option,
};
use risingwave_connector::error::ConnectorError;
use risingwave_connector::sink::SinkParam;
use risingwave_connector::sink::catalog::SinkCatalog;
use risingwave_connector::sink::iceberg::IcebergConfig;
use risingwave_pb::catalog::connection::Info as ConnectionInfo;
use risingwave_pb::catalog::connection_params::PbConnectionType;
use risingwave_sqlparser::ast::{ConnectionRefValue, Ident, ObjectName, SqlOption};
use thiserror_ext::AsReport;

use super::RwPgResponse;
use crate::WithOptions;
use crate::catalog::OwnedByUserCatalog;
use crate::catalog::table_catalog::TableCatalog;
use crate::error::{ErrorCode, Result};
use crate::handler::HandlerArgs;
use crate::handler::create_table::hosted_iceberg_catalog_options;
use crate::session::SessionImpl;
use crate::utils::resolve_connection_ref_and_secret_ref;

const HOSTED_CATALOG_KEY: &str = "hosted_catalog";

/// Whether the options, including those of the connection, enable the hosted catalog.
pub(crate) fn uses_hosted_catalog(options: &BTreeMap<String, String>) -> bool {
    options
        .get(HOSTED_CATALOG_KEY)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

pub async fn handle_purge_iceberg_table(
    handler_args: HandlerArgs,
    if_exists: bool,
    table_name: ObjectName,
    with_options: Vec<SqlOption>,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let table_ident = iceberg_table_ident(&table_name)?;
    let catalog_options = resolve_catalog_options(&session, &table_ident, with_options).await?;
    let catalog = create_catalog_from_options(&catalog_options).await?;

    let exists = catalog
        .table_exists(&table_ident)
        .await
        .map_err(ConnectorError::from)?;
    if !exists {
        return if if_exists {
            Ok(PgResponse::builder(StatementType::PURGE_ICEBERG_TABLE)
                .notice(format!(
                    "Iceberg table \"{}\" does not exist, skipping",
                    table_ident
                ))
                .into())
        } else {
            Err(ErrorCode::CatalogError(
                format!("Iceberg table \"{}\" does not exist", table_ident).into(),
            )
            .into())
        };
    }

    catalog
        .purge_table(&table_ident)
        .await
        .map_err(ConnectorError::from)?;

    Ok(PgResponse::empty_result(StatementType::PURGE_ICEBERG_TABLE))
}

/// Converts `namespace.table` to an Iceberg table identifier. A nested namespace has more parts.
fn iceberg_table_ident(table_name: &ObjectName) -> Result<TableIdent> {
    if table_name.0.len() < 2 {
        bail!(
            "Iceberg table name \"{}\" must be qualified with its namespace, e.g. `namespace.table`",
            table_name
        );
    }
    let parts = table_name.0.iter().map(|ident| ident.real_value());
    Ok(TableIdent::from_strs(parts).map_err(ConnectorError::from)?)
}

/// Whether the user is a superuser or owns the schema that `namespace` of the hosted catalog
/// corresponds to in the current database.
pub(crate) fn is_hosted_namespace_owner(session: &SessionImpl, namespace: &NamespaceIdent) -> bool {
    if session.is_super_user() {
        return true;
    }
    let [schema_name] = namespace.as_ref().as_slice() else {
        return false;
    };
    let reader = session.env().catalog_reader().read_guard();
    reader
        .get_schema_by_name(&session.database(), schema_name)
        .is_ok_and(|schema| schema.owner() == session.user_id())
}

/// The type of the catalog and the options that identify it. Other options do not affect which
/// table a name refers to, so they are left out.
fn catalog_identity(options: &BTreeMap<String, String>) -> Vec<String> {
    let get = |key: &str| {
        options
            .get(key)
            .map(|v| v.trim_end_matches('/').to_owned())
            .unwrap_or_default()
    };
    let warehouse = || get("warehouse.path").replacen("s3a://", "s3://", 1);
    let catalog_type = options.get("catalog.type").map_or("storage", |v| v);
    // `rest_rust` and `glue_rust` are other clients for the same catalogs.
    let catalog_type = catalog_type.trim_end_matches("_rust").to_owned();
    let identity = match catalog_type.as_str() {
        "storage" => vec![warehouse()],
        "glue" => {
            let region = get("glue.region");
            let region = if region.is_empty() {
                get("s3.region")
            } else {
                region
            };
            vec![get("glue.id"), region]
        }
        "rest" => vec![get("catalog.uri"), warehouse()],
        "jdbc" => vec![get("catalog.uri"), get("catalog.name")],
        _ => vec![get("catalog.uri")],
    };
    std::iter::once(catalog_type).chain(identity).collect()
}

/// Rejects purging the Iceberg table of an Iceberg engine table that is not dropped. Otherwise its
/// internal sink would silently recreate an empty Iceberg table.
fn check_not_used_by_engine_table(
    session: &SessionImpl,
    table_ident: &TableIdent,
    catalog_options: &BTreeMap<String, String>,
) -> Result<()> {
    let is_hosted = uses_hosted_catalog(catalog_options);
    let is_target = |sink: &SinkCatalog| {
        let get = |key: &str| sink.properties.get(key).map(String::as_str);
        sink.name.starts_with(ICEBERG_SINK_PREFIX)
            && get("table.name") == Some(table_ident.name())
            && get("database.name") == Some(table_ident.namespace().iter().join(".").as_str())
            && uses_hosted_catalog(&sink.properties) == is_hosted
            && (is_hosted
                || catalog_identity(&sink.properties) == catalog_identity(catalog_options))
    };

    let current_database = session.database();
    let reader = session.env().catalog_reader().read_guard();
    for database in reader.iter_databases() {
        // Each database has its own hosted catalog, while the others can be shared.
        if is_hosted && database.name() != current_database {
            continue;
        }
        for schema in database.iter_schemas() {
            let Some(sink) = schema.iter_sink().find(|sink| is_target(sink)) else {
                continue;
            };
            let table_name = ObjectName(vec![
                Ident::from_real_value(schema.name().as_str()),
                Ident::from_real_value(&sink.name[ICEBERG_SINK_PREFIX.len()..]),
            ]);
            return Err(ErrorCode::InvalidInputSyntax(format!(
                "Iceberg table \"{}\" is used by an Iceberg engine table, use `DROP TABLE {} PURGE` in database \"{}\" instead",
                table_ident,
                table_name,
                database.name()
            ))
            .into());
        }
    }
    Ok(())
}

/// The hosted catalog is accessed with the credentials of the meta store, and any user who can
/// create a connection can reach it, so purging from it requires a privilege on its own. The Iceberg
/// engine table is already dropped and its owner is unknown, which leaves the schema owner and
/// superusers.
fn check_privilege_for_hosted_table(session: &SessionImpl, table_ident: &TableIdent) -> Result<()> {
    if !is_hosted_namespace_owner(session, table_ident.namespace()) {
        return Err(ErrorCode::PermissionDenied(format!(
            "Only the schema owner and superuser can purge Iceberg table \"{table_ident}\" from the hosted catalog."
        ))
        .into());
    }
    Ok(())
}

/// Resolves the options of the Iceberg catalog to purge `table_ident` from. Without `WITH` options,
/// it uses the connection of the `iceberg_engine_connection` session variable, which Iceberg engine
/// tables use.
async fn resolve_catalog_options(
    session: &SessionImpl,
    table_ident: &TableIdent,
    with_options: Vec<SqlOption>,
) -> Result<BTreeMap<String, String>> {
    let with_options = if with_options.is_empty() {
        let connection = session.config().iceberg_engine_connection();
        if connection.is_empty() {
            bail!(
                "Specify the Iceberg catalog with `WITH (connection = <iceberg connection>)`, or set `iceberg_engine_connection`."
            );
        }
        let connection_name = ObjectName(connection.split('.').map(Ident::from).collect_vec());
        WithOptions::new(
            BTreeMap::new(),
            BTreeMap::new(),
            BTreeMap::from([(
                "connection".to_owned(),
                ConnectionRefValue { connection_name },
            )]),
        )
    } else {
        WithOptions::try_from(with_options.as_slice())?
    };

    // Like for Iceberg engine tables, the hosted catalog is only available through a connection.
    if with_options.contains_key(HOSTED_CATALOG_KEY) {
        return Err(ErrorCode::InvalidInputSyntax(format!(
            "`{HOSTED_CATALOG_KEY}` cannot be specified in `PURGE ICEBERG TABLE`, use an Iceberg connection with `{HOSTED_CATALOG_KEY}` instead"
        ))
        .into());
    }
    if session
        .env()
        .system_params_manager()
        .get_params()
        .load()
        .enforce_secret()
    {
        enforce_secret_catalog_options(with_options.keys().map(|key| key.as_str()))?;
    }

    let (resolved, connection_type, _) =
        resolve_connection_ref_and_secret_ref(with_options, session, None)?;
    if !matches!(
        connection_type,
        PbConnectionType::Iceberg | PbConnectionType::Unspecified
    ) {
        bail!("Only Iceberg connections can be used to purge an Iceberg table");
    }

    let (options, secret_refs) = resolved.into_parts();
    check_not_used_by_engine_table(session, table_ident, &options)?;
    let hosted_catalog = uses_hosted_catalog(&options);
    let mut options = LocalSecretManager::global().fill_secrets(options, secret_refs)?;
    if hosted_catalog {
        check_privilege_for_hosted_table(session, table_ident)?;
        options.extend(hosted_iceberg_catalog_options(session, session.database()).await?);
    }
    Ok(options)
}

/// Quotes the parts of an option key that are not plain words. Unlike other identifiers, keywords
/// such as `access` need no quotes here.
fn quote_option_key(key: &str) -> ObjectName {
    let quote_part = |part: &str| {
        let is_plain = part.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
            && part
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if is_plain {
            Ident::new_unchecked(part)
        } else {
            Ident::with_quote_unchecked('"', part)
        }
    };
    ObjectName(key.split('.').map(quote_part).collect())
}

/// The Iceberg table that an Iceberg sink writes to.
pub(crate) struct IcebergSinkTarget {
    config: IcebergConfig,
    table_ident: TableIdent,
    /// Tells how to delete the table with `PURGE ICEBERG TABLE`.
    purge_hint: String,
}

impl IcebergSinkTarget {
    /// Returns the target of `sink`, which is about to be dropped, if it is an Iceberg sink.
    pub(crate) fn resolve_for_drop(
        session: &SessionImpl,
        sink: &SinkCatalog,
        purge: bool,
    ) -> Result<Option<Self>> {
        let target = Self::from_sink(session, sink);
        if purge {
            return target;
        }
        // The target is only used for the notice, which must not fail the drop.
        Ok(target
            .inspect_err(|e| {
                tracing::warn!(
                    error = %e.as_report(),
                    sink = %sink.name,
                    "failed to resolve the Iceberg table of a dropped sink"
                )
            })
            .ok()
            .flatten())
    }

    /// Purges the Iceberg table if `purge` is set, after the sink is dropped. Returns the notice
    /// for the user, if any.
    pub(crate) async fn finish_drop(&self, purge: bool) -> Option<String> {
        if purge {
            self.purge().await
        } else {
            Some(self.kept_notice())
        }
    }

    fn from_sink(session: &SessionImpl, sink: &SinkCatalog) -> Result<Option<Self>> {
        if !sink
            .properties
            .get("connector")
            .is_some_and(|c| c.eq_ignore_ascii_case("iceberg"))
        {
            return Ok(None);
        }

        let sink_param = SinkParam::try_from_sink_catalog(sink.clone())?;
        let config = IcebergConfig::from_btreemap(sink_param.properties)?;
        let table_ident = config.full_table_name()?;

        let table_name = ObjectName(
            table_ident
                .namespace()
                .iter()
                .map(String::as_str)
                .chain(std::iter::once(table_ident.name()))
                .map(Ident::from_real_value)
                .collect(),
        );
        let is_engine_table = sink.name.starts_with(ICEBERG_SINK_PREFIX);
        let is_hosted = uses_hosted_catalog(&sink.properties);
        // Only Iceberg engine tables use the hosted catalog. `PURGE` through a hosted catalog
        // connection cannot find the tables of other sinks, so do not suggest that connection.
        let connection_id = sink.connection_id.filter(|_| !is_hosted || is_engine_table);
        let connection = connection_id.and_then(|connection_id| {
            let reader = session.env().catalog_reader().read_guard();
            let database = reader.get_database_by_id(sink.database_id).ok()?;
            database.iter_schemas().find_map(|schema| {
                let connection = schema.get_connection_by_id(connection_id)?;
                let name = ObjectName(vec![
                    Ident::from_real_value(schema.name().as_str()),
                    Ident::from_real_value(&connection.name),
                ]);
                Some((name, connection.clone()))
            })
        });

        // The catalog options that the connection does not provide. Only show their names, since
        // the values may be sensitive. Iceberg engine tables take all of them from the connection.
        let mut options: BTreeSet<&str> = BTreeSet::new();
        if !is_engine_table {
            options.extend(
                sink.properties
                    .keys()
                    .chain(sink.secret_refs.keys())
                    .map(String::as_str)
                    .filter(|key| is_iceberg_catalog_option(key)),
            );
        }
        if let Some((_, connection)) = &connection
            && let ConnectionInfo::ConnectionParams(params) = &connection.info
        {
            options.retain(|key| {
                !params.properties.contains_key(*key) && !params.secret_refs.contains_key(*key)
            });
        }
        let with_options = connection
            .iter()
            .map(|(name, _)| format!("connection = {name}"))
            .chain(
                options
                    .iter()
                    .map(|key| format!("{} = '...'", quote_option_key(key))),
            )
            .join(", ");
        let mut purge_hint =
            format!("run `PURGE ICEBERG TABLE {table_name} WITH ({with_options})`");
        if !options.is_empty() {
            purge_hint.push_str(", filling in the option values of the sink");
        }
        if is_engine_table
            && is_hosted
            && !is_hosted_namespace_owner(session, table_ident.namespace())
        {
            purge_hint.push_str(" as the schema owner or a superuser");
        }

        Ok(Some(Self {
            config,
            table_ident,
            purge_hint,
        }))
    }

    /// The notice for a drop that keeps the Iceberg table.
    fn kept_notice(&self) -> String {
        format!(
            "The Iceberg table \"{}\" and its data are not deleted. To delete them, {}.",
            self.table_ident, self.purge_hint
        )
    }

    /// Deletes the Iceberg table and its data. Returns a notice on failure, since the RisingWave
    /// object is already dropped and the statement cannot fail as a whole.
    async fn purge(&self) -> Option<String> {
        let result = async {
            let catalog = self.config.create_catalog().await?;
            catalog
                .purge_table(&self.table_ident)
                .await
                .map_err(ConnectorError::from)?;
            Ok::<_, crate::error::RwError>(())
        }
        .await;
        result.err().map(|e| {
            format!(
                "Failed to purge the Iceberg table \"{}\": {}. To retry, {}.",
                self.table_ident,
                e.as_report(),
                self.purge_hint
            )
        })
    }
}

/// The notice for dropping a schema or database that contains Iceberg engine tables, whose Iceberg
/// tables are not deleted.
pub(crate) fn iceberg_engine_tables_kept_notice<'a>(
    tables: impl Iterator<Item = &'a Arc<TableCatalog>>,
) -> Option<String> {
    let count = tables
        .filter(|table| table.is_iceberg_engine_table())
        .count();
    (count > 0).then(|| {
        format!(
            "The Iceberg tables of {count} dropped Iceberg engine table(s) and their data are not deleted. To delete them, run `PURGE ICEBERG TABLE` for each."
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_catalog_identity() {
        let identity = |options: &[(&str, &str)]| {
            catalog_identity(
                &options
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            )
        };
        let storage = identity(&[("warehouse.path", "s3://a/b")]);
        for options in [
            &[("catalog.type", "storage"), ("warehouse.path", "s3://a/b/")][..],
            &[("warehouse.path", "s3a://a/b"), ("s3.region", "x")],
            // Ignored by the storage catalog.
            &[("warehouse.path", "s3://a/b"), ("catalog.uri", "unused")],
        ] {
            assert_eq!(storage, identity(options));
        }
        assert_ne!(storage, identity(&[("warehouse.path", "s3://a/c")]));

        let rest = [("catalog.uri", "http://a"), ("warehouse.path", "w")];
        assert_eq!(
            identity(&[&rest[..], &[("catalog.type", "rest")]].concat()),
            identity(&[&rest[..], &[("catalog.type", "rest_rust")]].concat())
        );
        assert_eq!(
            identity(&[("catalog.type", "glue"), ("glue.region", "x")]),
            identity(&[
                ("catalog.type", "glue"),
                ("s3.region", "x"),
                ("warehouse.path", "s3://a")
            ])
        );
        assert_ne!(
            identity(&[("catalog.type", "jdbc"), ("catalog.name", "a")]),
            identity(&[("catalog.type", "jdbc"), ("catalog.name", "b")])
        );
    }

    #[test]
    fn test_quote_option_key() {
        let quote = |key| quote_option_key(key).to_string();
        for key in ["s3.access.key", "s3.path.style.access", "catalog.type"] {
            assert_eq!(quote(key), key);
        }
        assert_eq!(
            quote("catalog.s3.path-style-access"),
            r#"catalog.s3."path-style-access""#
        );
    }
}
