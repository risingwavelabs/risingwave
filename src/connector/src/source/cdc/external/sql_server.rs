// Copyright 2024 RisingWave Labs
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

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, anyhow};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, pin_mut, stream};
use futures_async_stream::try_stream;
use itertools::Itertools;
use risingwave_common::bail;
use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema};
use risingwave_common::row::OwnedRow;
use risingwave_common::types::ScalarImpl;
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};
use tiberius::{Config, Query, QueryItem};

use crate::connector_common::sql_server::{MssqlTimeouts, mssql_type_to_rw_type};
use crate::error::{ConnectorError, ConnectorResult};
use crate::parser::{ScalarImplTiberiusWrapper, SqlServerRowDecoder};
use crate::sink::sqlserver::SqlServerClient;
use crate::source::CdcTableSnapshotSplit;
use crate::source::cdc::external::{
    CdcOffset, CdcOffsetParseFunc, CdcTableSnapshotSplitOption, DebeziumOffset,
    ExternalTableConfig, ExternalTableReader, SchemaTableName,
};

// The maximum commit_lsn value in Sql Server
const MAX_COMMIT_LSN: &str = "ffffffff:ffffffff:ffff";

/// Timeouts of the connections that RisingWave opens to SQL Server itself: schema discovery, LSN
/// queries and backfill. The change stream uses the Debezium connector's own settings.
#[serde_as]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
pub struct SqlServerCdcTimeouts {
    /// Milliseconds allowed to establish a connection: TCP connect, TLS and login. Unset or 0
    /// means no limit.
    #[serde(rename = "database.connect.timeout.ms", default)]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub connect_timeout_ms: Option<u64>,
    /// Milliseconds to wait for each response of SQL Server while a statement runs, including the
    /// first one. This does not limit the total time of a statement. Unset or 0 means no limit.
    #[serde(rename = "database.command.timeout.ms", default)]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub command_timeout_ms: Option<u64>,
}

impl SqlServerCdcTimeouts {
    pub fn from_properties(properties: &BTreeMap<String, String>) -> ConnectorResult<Self> {
        let options = serde_json::from_value(serde_json::to_value(properties)?)
            .context("invalid `database.connect.timeout.ms` or `database.command.timeout.ms`")?;
        Ok(options)
    }

    pub fn timeouts(&self) -> MssqlTimeouts {
        MssqlTimeouts::from_millis(self.connect_timeout_ms, self.command_timeout_ms)
    }
}

// max_length is the declared byte length, including for SQL alias types.
type SqlServerCatalogColumn = (String, String, bool, Option<String>, i16);

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SqlServerOffset {
    // https://learn.microsoft.com/en-us/answers/questions/1328359/how-to-accurately-sequence-change-data-capture-dat
    pub change_lsn: String,
    pub commit_lsn: String,
}

// only compare the lsn field
impl PartialOrd for SqlServerOffset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.change_lsn.partial_cmp(&other.change_lsn) {
            Some(Ordering::Equal) => self.commit_lsn.partial_cmp(&other.commit_lsn),
            other => other,
        }
    }
}

impl SqlServerOffset {
    pub fn parse_debezium_offset(offset: &str) -> ConnectorResult<Self> {
        let dbz_offset: DebeziumOffset = serde_json::from_str(offset)
            .with_context(|| format!("invalid upstream offset: {}", offset))?;

        Ok(Self {
            change_lsn: dbz_offset
                .source_offset
                .change_lsn
                .context("invalid sql server change_lsn")?,
            commit_lsn: dbz_offset
                .source_offset
                .commit_lsn
                .context("invalid sql server commit_lsn")?,
        })
    }
}

pub struct SqlServerExternalTable {
    column_descs: Vec<ColumnDesc>,
    pk_names: Vec<String>,
}

impl SqlServerExternalTable {
    pub async fn connect(config: ExternalTableConfig) -> ConnectorResult<Self> {
        tracing::debug!("connect to sql server");

        let mut client_config = Config::new();

        client_config.host(&config.host);
        client_config.database(&config.database);
        client_config.port(config.port.parse::<u16>().unwrap());
        client_config.authentication(tiberius::AuthMethod::sql_server(
            &config.username,
            &config.password,
        ));
        // TODO(kexiang): use trust_cert_ca, trust_cert is not secure
        if config.encrypt == "true" {
            client_config.encryption(tiberius::EncryptionLevel::Required);
        }
        client_config.trust_cert();

        let mut client =
            SqlServerClient::new_with_config(client_config, config.sql_server_timeouts.timeouts())
                .await?;

        let mut column_descs = vec![];
        let mut pk_names = vec![];
        {
            let sql = Query::new(format!(
                "SELECT
                    COLUMN_NAME,
                    DATA_TYPE
                FROM
                    INFORMATION_SCHEMA.COLUMNS
                WHERE
                    TABLE_SCHEMA = '{}'
                    AND TABLE_NAME = '{}'
                ORDER BY
                    ORDINAL_POSITION",
                config.schema.clone(),
                config.table.clone(),
            ));

            let mut stream = sql.query(&mut client.inner_client).await?;
            while let Some(item) = stream.try_next().await? {
                match item {
                    QueryItem::Metadata(_) => {}
                    QueryItem::Row(row) => {
                        let col_name: &str = row.try_get(0)?.unwrap();
                        let col_type: &str = row.try_get(1)?.unwrap();
                        column_descs.push(ColumnDesc::named(
                            col_name,
                            ColumnId::placeholder(),
                            mssql_type_to_rw_type(col_type).with_context(|| {
                                format!(
                                    "unsupported SQL Server data type {col_type:?}, column name: {col_name}"
                                )
                            })?,
                        ));
                    }
                }
            }
        }
        {
            let sql = Query::new(format!(
                "SELECT kcu.COLUMN_NAME
                FROM
                    INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS tc
                JOIN
                    INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS kcu
                    ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME AND
                    tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA AND
                    tc.TABLE_NAME = kcu.TABLE_NAME
                WHERE
                    tc.CONSTRAINT_TYPE = 'PRIMARY KEY' AND
                    tc.TABLE_SCHEMA = '{}' AND tc.TABLE_NAME = '{}'
                ORDER BY
                    kcu.ORDINAL_POSITION",
                config.schema, config.table,
            ));

            let mut stream = sql.query(&mut client.inner_client).await?;
            while let Some(item) = stream.try_next().await? {
                match item {
                    QueryItem::Metadata(_) => {}
                    QueryItem::Row(row) => {
                        let pk_name: &str = row.try_get(0)?.unwrap();
                        pk_names.push(pk_name.to_owned());
                    }
                }
            }
        }

        // The table does not exist
        if column_descs.is_empty() {
            bail!(
                "Sql Server table '{}'.'{}' not found in '{}'",
                config.schema,
                config.table,
                config.database
            );
        }

        Ok(Self {
            column_descs,
            pk_names,
        })
    }

    pub fn column_descs(&self) -> &Vec<ColumnDesc> {
        &self.column_descs
    }

    pub fn pk_names(&self) -> &Vec<String> {
        &self.pk_names
    }
}

#[derive(Debug)]
pub struct SqlServerExternalTableReader {
    rw_schema: Schema,
    pk_indices: Vec<usize>,
    field_names: String,
    pk_column_types: HashMap<String, SqlServerCatalogColumn>,
    client: tokio::sync::Mutex<SqlServerClient>,
}

impl ExternalTableReader for SqlServerExternalTableReader {
    async fn current_cdc_offset(&self) -> ConnectorResult<CdcOffset> {
        let mut client = self.client.lock().await;
        // start a transaction to read max start_lsn.
        let row = client
            .inner_client
            .simple_query(String::from("SELECT sys.fn_cdc_get_max_lsn()"))
            .await?
            .into_row()
            .await?
            .expect("No result returned by `SELECT sys.fn_cdc_get_max_lsn()`");
        // An example of change_lsn or commit_lsn: "00000027:00000ac0:0002" from debezium
        // sys.fn_cdc_get_max_lsn() returns a 10 bytes array, we convert it to a hex string here.
        let max_lsn = match row.try_get::<&[u8], usize>(0)? {
            Some(bytes) => {
                let mut hex_string = String::with_capacity(bytes.len() * 2 + 2);
                assert_eq!(
                    bytes.len(),
                    10,
                    "sys.fn_cdc_get_max_lsn() should return a 10 bytes array."
                );
                for byte in &bytes[0..4] {
                    hex_string.push_str(&format!("{:02x}", byte));
                }
                hex_string.push(':');
                for byte in &bytes[4..8] {
                    hex_string.push_str(&format!("{:02x}", byte));
                }
                hex_string.push(':');
                for byte in &bytes[8..10] {
                    hex_string.push_str(&format!("{:02x}", byte));
                }
                hex_string
            }
            None => bail!(
                "None is returned by `SELECT sys.fn_cdc_get_max_lsn()`, please ensure Sql Server Agent is running."
            ),
        };

        tracing::debug!("current max_lsn: {}", max_lsn);

        Ok(CdcOffset::SqlServer(SqlServerOffset {
            change_lsn: max_lsn,
            commit_lsn: MAX_COMMIT_LSN.into(),
        }))
    }

    fn snapshot_read(
        &self,
        table_name: SchemaTableName,
        start_pk: Option<OwnedRow>,
        primary_keys: Vec<String>,
        limit: u32,
    ) -> BoxStream<'_, ConnectorResult<OwnedRow>> {
        self.snapshot_read_inner(table_name, start_pk, primary_keys, limit)
    }

    fn get_parallel_cdc_splits(
        &self,
        _options: CdcTableSnapshotSplitOption,
    ) -> BoxStream<'_, ConnectorResult<CdcTableSnapshotSplit>> {
        // TODO(zw): feat: impl
        stream::empty::<ConnectorResult<CdcTableSnapshotSplit>>().boxed()
    }

    fn split_snapshot_read(
        &self,
        _table_name: SchemaTableName,
        _left: OwnedRow,
        _right: OwnedRow,
        _split_columns: Vec<Field>,
    ) -> BoxStream<'_, ConnectorResult<OwnedRow>> {
        todo!("implement SqlServer CDC parallelized backfill")
    }
}

impl SqlServerExternalTableReader {
    pub async fn new(
        config: ExternalTableConfig,
        rw_schema: Schema,
        pk_indices: Vec<usize>,
    ) -> ConnectorResult<Self> {
        tracing::info!(
            ?rw_schema,
            ?pk_indices,
            "create sql server external table reader"
        );
        let mut client_config = Config::new();

        client_config.host(&config.host);
        client_config.database(&config.database);
        client_config.port(config.port.parse::<u16>().unwrap());
        client_config.authentication(tiberius::AuthMethod::sql_server(
            &config.username,
            &config.password,
        ));
        // TODO(kexiang): use trust_cert_ca, trust_cert is not secure
        if config.encrypt == "true" {
            client_config.encryption(tiberius::EncryptionLevel::Required);
        }
        client_config.trust_cert();

        let mut client =
            SqlServerClient::new_with_config(client_config, config.sql_server_timeouts.timeouts())
                .await?;

        let primary_keys = pk_indices
            .iter()
            .map(|index| rw_schema.fields[*index].name.clone())
            .collect_vec();
        let pk_column_types = Self::discover_pk_columns(
            &mut client,
            &config.schema,
            &config.table,
            &primary_keys,
            config.bypass_pk_order_validation,
        )
        .await?;

        let field_names = rw_schema
            .fields
            .iter()
            .map(|f| Self::quote_column(&f.name))
            .join(",");

        Ok(Self {
            rw_schema,
            pk_indices,
            field_names,
            pk_column_types,
            client: tokio::sync::Mutex::new(client),
        })
    }

    async fn discover_pk_columns(
        client: &mut SqlServerClient,
        schema: &str,
        table: &str,
        primary_keys: &[String],
        bypass_pk_order_validation: bool,
    ) -> ConnectorResult<HashMap<String, SqlServerCatalogColumn>> {
        let mut column_types = HashMap::new();
        for primary_key in primary_keys {
            let mut query = Query::new(
                "SELECT col.name, COALESCE(base_schema.name, type_schema.name), \
                    COALESCE(base_typ.name, typ.name), typ.is_assembly_type, \
                    col.collation_name, col.max_length \
             FROM sys.columns col \
             JOIN sys.tables tbl ON tbl.object_id = col.object_id \
             JOIN sys.schemas table_schema ON table_schema.schema_id = tbl.schema_id \
             JOIN sys.types typ ON typ.user_type_id = col.user_type_id \
             LEFT JOIN sys.types base_typ ON base_typ.user_type_id = typ.system_type_id \
               AND base_typ.is_user_defined = 0 AND typ.is_assembly_type = 0 \
             LEFT JOIN sys.schemas base_schema ON base_schema.schema_id = base_typ.schema_id \
             JOIN sys.schemas type_schema ON type_schema.schema_id = typ.schema_id \
             WHERE table_schema.name = @P1 AND tbl.name = @P2 AND col.name = @P3",
            );
            query.bind(schema.to_owned());
            query.bind(table.to_owned());
            // Let SQL Server resolve the identifier using its catalog collation, including
            // case/accent sensitivity. Rust string folding does not implement that contract.
            query.bind(primary_key.to_owned());
            let mut stream = query.query(&mut client.inner_client).await?;
            while let Some(item) = stream.try_next().await? {
                if let QueryItem::Row(row) = item {
                    let _column_name: &str = row
                        .try_get(0)?
                        .context("SQL Server system catalog returned a column without a name")?;
                    let type_schema: &str = row
                        .try_get(1)?
                        .context("SQL Server system catalog returned a type without a schema")?;
                    let type_name: &str = row
                        .try_get(2)?
                        .context("SQL Server system catalog returned a type without a name")?;
                    let is_assembly_type: bool = row.try_get(3)?.unwrap_or(false);
                    let collation_name: Option<&str> = row.try_get(4)?;
                    let max_length: i16 = row
                        .try_get(5)?
                        .context("SQL Server system catalog returned a column without a length")?;
                    // Snapshot cursors must use bounded VARCHAR to retain index seeks.
                    // Reject invalid lengths even when ordering validation is bypassed.
                    if !is_assembly_type
                        && (type_name == "text"
                            || (matches!(type_name, "char" | "varchar")
                                && !(1..=8000).contains(&max_length)))
                    {
                        return Err(anyhow!(
                            "SQL Server snapshot key `{primary_key}` requires a bounded character type; got {type_name} with max_length {max_length}"
                        ).into());
                    }
                    // COLLATE requires an unquoted collation name in SQL Server. Only
                    // interpolate the identifier characters used by its built-in collations.
                    if let Some(name) = collation_name
                        && (name.is_empty()
                            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
                    {
                        return Err(
                            anyhow!("Invalid SQL Server catalog collation name: {name}").into()
                        );
                    }
                    if column_types
                        .insert(
                            primary_key.to_owned(),
                            (
                                type_schema.to_owned(),
                                type_name.to_owned(),
                                is_assembly_type,
                                collation_name.map(str::to_owned),
                                max_length,
                            ),
                        )
                        .is_some()
                    {
                        return Err(anyhow!("SQL Server catalog returned ambiguous primary-key column `{primary_key}`").into());
                    }
                }
            }
        }

        if !bypass_pk_order_validation {
            Self::validate_pk_ordering_catalog(&column_types, schema, table, primary_keys)?;
        }
        Ok(column_types)
    }

    fn validate_pk_ordering_catalog(
        column_types: &HashMap<String, SqlServerCatalogColumn>,
        schema: &str,
        table: &str,
        primary_keys: &[String],
    ) -> ConnectorResult<()> {
        for column_name in primary_keys {
            let (type_schema, type_name, is_assembly_type, collation_name, _) =
                column_types.get(column_name).ok_or_else(|| {
                    anyhow!(
                        "SQL Server system catalog did not return primary-key column \
                         `{column_name}` from table `{schema}`.`{table}`"
                    )
                })?;
            if let Some(reason) = Self::unsupported_pk_ordering_reason(
                type_name,
                *is_assembly_type,
                collation_name.as_deref(),
            ) {
                return Err(anyhow!(
                    "SQL Server CDC primary-key column `{column_name}` has type \
                     `{type_schema}`.`{type_name}`, which is not supported because {reason}"
                )
                .into());
            }
        }
        Ok(())
    }

    fn unsupported_pk_ordering_reason(
        type_name: &str,
        is_assembly_type: bool,
        collation_name: Option<&str>,
    ) -> Option<String> {
        if is_assembly_type {
            // CLR types are not rejected solely because their order is unknown.
            // SQL alias types are resolved to their base system type by the catalog query.
            return None;
        }
        // Accept the space-padding corner case for variable-length keys containing
        // characters below U+0020. Other collation/code-page mismatches remain rejected.
        match type_name.to_ascii_lowercase().as_str() {
            "char" | "varchar" | "text"
                if Self::sql_server_utf8_text_order_matches_rw(collation_name) =>
            {
                None
            }
            "char" | "varchar" | "text" => Some(format!(
                "its collation `{}` is not a UTF-8 BIN2 collation; use a `*_BIN2_UTF8` collation",
                collation_name.unwrap_or("unknown"),
            )),
            "nchar" | "nvarchar" | "ntext" => Some(
                "SQL Server Unicode text ordering, including BIN2 UTF-16 ordering, does not \
                 match RisingWave UTF-8 ordering for supplementary characters; use VARCHAR \
                 with a `*_BIN2_UTF8` collation instead"
                    .to_owned(),
            ),
            "xml" => Some("SQL Server XML ordering is not canonical".to_owned()),
            "uniqueidentifier" => Some(
                "SQL Server uniqueidentifier ordering does not match the canonical string \
                 representation used by RisingWave"
                    .to_owned(),
            ),
            _ => None,
        }
    }

    /// Non-Unicode text additionally requires UTF8 to avoid code-page ordering differences.
    fn sql_server_utf8_text_order_matches_rw(collation_name: Option<&str>) -> bool {
        collation_name.is_some_and(|name| name.to_ascii_uppercase().ends_with("_BIN2_UTF8"))
    }

    pub fn get_cdc_offset_parser() -> CdcOffsetParseFunc {
        Box::new(move |offset| {
            Ok(CdcOffset::SqlServer(
                SqlServerOffset::parse_debezium_offset(offset)?,
            ))
        })
    }

    #[try_stream(boxed, ok = OwnedRow, error = ConnectorError)]
    async fn snapshot_read_inner(
        &self,
        table_name: SchemaTableName,
        start_pk_row: Option<OwnedRow>,
        primary_keys: Vec<String>,
        limit: u32,
    ) {
        let order_key = primary_keys
            .iter()
            .map(|col| Self::quote_column(col))
            .join(",");
        let mut sql = Query::new(if start_pk_row.is_none() {
            format!(
                "SELECT {} FROM {} ORDER BY {} OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY",
                self.field_names,
                Self::get_normalized_table_name(&table_name),
                order_key,
            )
        } else {
            let filter_expr = Self::filter_expression(&primary_keys, &self.pk_column_types);
            format!(
                "SELECT {} FROM {} WHERE {} ORDER BY {} OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY",
                self.field_names,
                Self::get_normalized_table_name(&table_name),
                filter_expr,
                order_key,
            )
        });

        let mut client = self.client.lock().await;

        // FIXME(kexiang): Set session timezone to UTC
        if let Some(pk_row) = start_pk_row {
            let params: Vec<Option<ScalarImpl>> = pk_row.into_iter().collect();
            for (index, param) in params.into_iter().enumerate() {
                let param = param.with_context(|| {
                    format!(
                        "SQL Server snapshot primary-key position at index {index} cannot be NULL"
                    )
                })?;
                sql.bind(ScalarImplTiberiusWrapper::from(param));
            }
        }

        let mut query_stream = sql.query(&mut client.inner_client).await?;
        let decoder = SqlServerRowDecoder::new(
            query_stream
                .columns()
                .await?
                .context("SQL Server snapshot query returned no result metadata")?,
            &self.rw_schema,
        )?;
        let stream = query_stream.into_row_stream();

        let row_stream = stream.map(|res| {
            // convert sql server row into OwnedRow
            let mut row = res?;
            decoder
                .decode_with_strict_pk(&mut row, &self.pk_indices)
                .map_err(ConnectorError::from)
        });

        pin_mut!(row_stream);

        #[for_await]
        for row in row_stream {
            let row = row?;
            yield row;
        }
    }

    pub fn get_normalized_table_name(table_name: &SchemaTableName) -> String {
        format!(
            "\"{}\".\"{}\"",
            table_name.schema_name.replace('"', "\"\""),
            table_name.table_name.replace('"', "\"\"")
        )
    }

    // sql server cannot leverage the given key to narrow down the range of scan,
    // we need to rewrite the comparison conditions by our own.
    // (a, b) > (x, y) => ("a" > @P1) OR (("a" = @P1) AND ("b" > @P2))
    fn filter_expression(
        columns: &[String],
        column_types: &HashMap<String, SqlServerCatalogColumn>,
    ) -> String {
        let parameters = columns
            .iter()
            .enumerate()
            .map(|(i, column)| {
                let parameter = format!("@P{}", i + 1);
                if let Some((_, type_name, false, Some(collation), max_length)) =
                    column_types.get(column)
                    && matches!(type_name.as_str(), "char" | "varchar")
                {
                    // Tiberius binds strings as NVARCHAR. Without this conversion, type
                    // precedence converts the column to UTF-16 and changes the range order.
                    // Apply the column's code page BEFORE converting. A cursor from
                    // this column fits its byte length; MAX can turn seeks into scans.
                    format!("CAST({parameter} COLLATE {collation} AS VARCHAR({max_length}))")
                } else {
                    parameter
                }
            })
            .collect_vec();
        let mut conditions = vec![];
        // push the first condition
        conditions.push(format!(
            "({} > {})",
            Self::quote_column(&columns[0]),
            parameters[0]
        ));
        for i in 2..=columns.len() {
            // '=' condition
            let mut condition = String::new();
            for (j, col) in columns.iter().enumerate().take(i - 1) {
                if j == 0 {
                    condition.push_str(&format!(
                        "({} = {})",
                        Self::quote_column(col),
                        parameters[j]
                    ));
                } else {
                    condition.push_str(&format!(
                        " AND ({} = {})",
                        Self::quote_column(col),
                        parameters[j]
                    ));
                }
            }
            // '>' condition
            condition.push_str(&format!(
                " AND ({} > {})",
                Self::quote_column(&columns[i - 1]),
                parameters[i - 1]
            ));
            conditions.push(format!("({})", condition));
        }
        if columns.len() > 1 {
            conditions.join(" OR ")
        } else {
            conditions.join("")
        }
    }

    fn quote_column(column: &str) -> String {
        format!("\"{}\"", column.replace('"', "\"\""))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::source::cdc::external::SqlServerExternalTableReader;

    /// Run against both CI and CS catalog databases using an ADO connection string.
    #[tokio::test]
    #[ignore = "requires SQLSERVER_TEST_CONNECTION_STRING and permission to create schemas/types"]
    async fn test_sql_server_pk_catalog_aliases_and_identifiers() -> anyhow::Result<()> {
        use futures::TryStreamExt;
        use risingwave_common::catalog::{Field, Schema};
        use risingwave_common::row::OwnedRow;
        use risingwave_common::types::{DataType, ScalarImpl};

        use crate::connector_common::sql_server::MssqlTimeouts;
        use crate::sink::sqlserver::SqlServerClient;
        use crate::source::cdc::external::{ExternalTableReader, SchemaTableName};

        let config =
            tiberius::Config::from_ado_string(&std::env::var("SQLSERVER_TEST_CONNECTION_STRING")?)?;
        let mut client = SqlServerClient::new_with_config(config, MssqlTimeouts::default()).await?;
        let schema = format!(
            "cdc_order_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        client
            .inner_client
            .simple_query(format!("CREATE SCHEMA [{schema}]"))
            .await?
            .into_results()
            .await?;
        // Create each type in a separate batch before compiling statements that use it.
        // SQL Server does not allow COLLATE on alias-typed columns; use an NVARCHAR
        // alias for rejection and a base VARCHAR column for the explicit UTF-8 collation.
        for ddl in [
            format!("CREATE TYPE [{schema}].[text_key] FROM nvarchar(40) NOT NULL"),
            format!("CREATE TYPE [{schema}].[integer_key] FROM int NOT NULL"),
            format!("CREATE TYPE [{schema}].[varchar_key] FROM varchar(123) NOT NULL"),
            format!(
                "CREATE TABLE [{schema}].[varchar_alias] ([Id] [{schema}].[varchar_key] PRIMARY KEY)"
            ),
            format!("CREATE TABLE [{schema}].[names] ([Id] int PRIMARY KEY)"),
            format!("CREATE TABLE [{schema}].[bad_alias] ([Id] [{schema}].[text_key] PRIMARY KEY)"),
            format!(
                "CREATE TABLE [{schema}].[utf8_text] ([Id] varchar(200)
                COLLATE Latin1_General_100_BIN2_UTF8 PRIMARY KEY)"
            ),
            format!(
                "CREATE TABLE [{schema}].[numeric_alias] ([Id] [{schema}].[integer_key] PRIMARY KEY)"
            ),
        ] {
            client
                .inner_client
                .simple_query(ddl)
                .await?
                .into_results()
                .await?;
        }

        // Use actual identifier binding as the oracle for either catalog collation.
        let snapshot_resolves_lowercase = match client
            .inner_client
            .simple_query(format!("SELECT TOP (0) [id] FROM [{schema}].[names]"))
            .await
        {
            Ok(stream) => stream.into_results().await.is_ok(),
            Err(_) => false,
        };
        let lowercase = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "names",
            &["id".into()],
            false,
        )
        .await;
        let exact = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "names",
            &["Id".into()],
            false,
        )
        .await;
        let missing = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "names",
            &["missing".into()],
            false,
        )
        .await;
        let bad_alias = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "bad_alias",
            &["Id".into()],
            false,
        )
        .await;
        let utf8_text = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "utf8_text",
            &["Id".into()],
            false,
        )
        .await;
        let numeric_alias = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "numeric_alias",
            &["Id".into()],
            false,
        )
        .await;

        let varchar_alias = SqlServerExternalTableReader::discover_pk_columns(
            &mut client,
            &schema,
            "varchar_alias",
            &["Id".into()],
            true,
        )
        .await?;
        assert_eq!(varchar_alias["Id"].1, "varchar");
        assert_eq!(varchar_alias["Id"].4, 123);
        assert!(
            SqlServerExternalTableReader::filter_expression(&["Id".into()], &varchar_alias,)
                .contains("AS VARCHAR(123)")
        );
        let utf8_text = utf8_text?;
        assert_eq!(utf8_text["Id"].4, 200);

        // Exercise actual NVARCHAR parameter binding against a VARCHAR column, regardless
        // of the database code page. The long key catches accidental CAST length truncation.
        client
            .inner_client
            .simple_query(format!(
                "INSERT INTO [{schema}].[utf8_text] VALUES (REPLICATE('a', 80)),
             (NCHAR(57344)), (CONVERT(NVARCHAR(2), 0x00D800DC)),
             (REPLICATE(CONVERT(NVARCHAR(2), 0x00D800DC), 50))",
            ))
            .await?
            .into_results()
            .await?;
        let reader = SqlServerExternalTableReader {
            rw_schema: Schema {
                fields: vec![Field::with_name(DataType::Varchar, "Id")],
            },
            pk_indices: vec![0],
            field_names: "\"Id\"".into(),
            pk_column_types: utf8_text,
            client: tokio::sync::Mutex::new(client),
        };
        let expected = [
            "a".repeat(80),
            "\u{e000}".to_owned(),
            "\u{10000}".to_owned(),
            "\u{10000}".repeat(50),
        ]
        .into_iter()
        .map(|s| OwnedRow::new(vec![Some(ScalarImpl::from(s))]))
        .collect::<Vec<_>>();
        let mut actual = vec![];
        let mut cursor = None;
        for _ in 0..=expected.len() {
            let page = reader
                .snapshot_read(
                    SchemaTableName {
                        schema_name: schema.clone(),
                        table_name: "utf8_text".into(),
                    },
                    cursor,
                    vec!["Id".into()],
                    1,
                )
                .try_collect::<Vec<_>>()
                .await?;
            if page.is_empty() {
                break;
            }
            cursor = page.last().cloned();
            actual.extend(page);
        }
        client = reader.client.into_inner();

        client
            .inner_client
            .simple_query(format!(
                "DROP TABLE [{schema}].[names], [{schema}].[bad_alias],
                 [{schema}].[utf8_text], [{schema}].[numeric_alias], [{schema}].[varchar_alias];
                 DROP TYPE [{schema}].[varchar_key];
             DROP TYPE [{schema}].[text_key]; DROP TYPE [{schema}].[integer_key];
             DROP SCHEMA [{schema}];"
            ))
            .await?
            .into_results()
            .await?;
        assert_eq!(lowercase.is_ok(), snapshot_resolves_lowercase);
        exact?;
        assert!(missing.unwrap_err().to_string().contains("did not return"));
        assert!(
            bad_alias
                .unwrap_err()
                .to_string()
                .contains("Unicode text ordering")
        );
        assert_eq!(actual, expected);
        numeric_alias?;
        Ok(())
    }

    #[test]
    fn test_sql_server_filter_expr() {
        let cols = vec!["id".to_owned()];
        let expr = SqlServerExternalTableReader::filter_expression(&cols, &HashMap::new());
        assert_eq!(expr, "(\"id\" > @P1)");

        let cols = vec!["aa".to_owned(), "bb".to_owned(), "cc".to_owned()];
        let expr = SqlServerExternalTableReader::filter_expression(&cols, &HashMap::new());
        assert_eq!(
            expr,
            "(\"aa\" > @P1) OR ((\"aa\" = @P1) AND (\"bb\" > @P2)) OR ((\"aa\" = @P1) AND (\"bb\" = @P2) AND (\"cc\" > @P3))"
        );
    }

    #[test]
    fn test_sql_server_text_pk_ordering_checks_collation() {
        for type_name in ["char", "varchar", "text", "nchar", "nvarchar", "ntext"] {
            let unicode = type_name.starts_with('n');
            for (collation_name, accepted) in [
                (Some("Latin1_General_100_BIN2_UTF8"), !unicode),
                (Some("Latin1_General_100_BIN2"), false),
                (Some("Latin1_General_100_CI_AS_SC_UTF8"), false),
                (Some("Latin1_General_100_CI_AS_SC"), false),
                (None, false),
            ] {
                assert_eq!(
                    SqlServerExternalTableReader::unsupported_pk_ordering_reason(
                        type_name,
                        false,
                        collation_name,
                    )
                    .is_none(),
                    accepted,
                    "{type_name}/{collation_name:?}",
                );
            }
        }
        for type_name in ["xml", "uniqueidentifier"] {
            assert!(
                SqlServerExternalTableReader::unsupported_pk_ordering_reason(
                    type_name, false, None,
                )
                .is_some()
            );
        }
        assert!(
            SqlServerExternalTableReader::unsupported_pk_ordering_reason("int", false, None)
                .is_none()
        );
        assert!(
            SqlServerExternalTableReader::unsupported_pk_ordering_reason("custom_id", true, None,)
                .is_none()
        );
    }

    #[test]
    fn test_sql_server_catalog_column_names_preserve_case() {
        let column_types = HashMap::from([
            (
                "A".to_owned(),
                (
                    "sys".to_owned(),
                    "varchar".to_owned(),
                    false,
                    Some("Latin1_General_100_BIN2_UTF8".to_owned()),
                    200,
                ),
            ),
            (
                "a".to_owned(),
                (
                    "sys".to_owned(),
                    "varchar".to_owned(),
                    false,
                    Some("Latin1_General_100_CI_AS_SC".to_owned()),
                    200,
                ),
            ),
        ]);

        SqlServerExternalTableReader::validate_pk_ordering_catalog(
            &column_types,
            "dbo",
            "case_sensitive_pk",
            &["A".to_owned()],
        )
        .unwrap();
        let error = SqlServerExternalTableReader::validate_pk_ordering_catalog(
            &column_types,
            "dbo",
            "case_sensitive_pk",
            &["A".to_owned(), "a".to_owned()],
        )
        .unwrap_err();
        assert!(error.to_string().contains("`a`"));
        assert!(error.to_string().contains("Latin1_General_100_CI_AS_SC"));
    }
}
