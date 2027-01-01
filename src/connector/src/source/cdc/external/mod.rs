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

pub mod mock_external_table;
pub mod oracle;
pub mod postgres;
pub mod sql_server;

pub mod mysql;

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, anyhow};
use futures::stream::BoxStream;
use risingwave_common::bail;
use risingwave_common::catalog::{CdcKeyComparison, ColumnDesc, Field, Schema};
use risingwave_common::row::OwnedRow;
use risingwave_common::secret::LocalSecretManager;
use risingwave_pb::catalog::table::CdcTableType as PbCdcTableType;
use risingwave_pb::secret::PbSecretRef;
use rw_futures_util::try_stream;
use serde::{Deserialize, Serialize};

use crate::WithPropertiesExt;
use crate::connector_common::{PgConnectionConfig, PostgresExternalTable, SslMode};
use crate::error::{ConnectorError, ConnectorResult};
use crate::source::CdcTableSnapshotSplit;
use crate::source::cdc::external::mock_external_table::MockExternalTableReader;
use crate::source::cdc::external::mysql::{
    MysqlExternalTable, MysqlExternalTableReader, MysqlOffset,
};
use crate::source::cdc::external::oracle::{
    OracleExternalTable, OracleExternalTableReader, OracleOffset,
};
use crate::source::cdc::external::postgres::{PostgresExternalTableReader, PostgresOffset};
use crate::source::cdc::external::sql_server::{
    SqlServerCdcTimeouts, SqlServerExternalTable, SqlServerExternalTableReader, SqlServerOffset,
};
use crate::source::cdc::mysql::mysql_ssl_mode;
use crate::source::cdc::{CdcSourceType, MYSQL_CDC_CONNECTOR};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ExternalCdcTableType {
    Unspecified,
    Mock,
    Mysql,
    Mariadb,
    Postgres,
    SqlServer,
    Mongodb,
    Oracle,
}

impl ExternalCdcTableType {
    pub fn from_properties(with_properties: &impl WithPropertiesExt) -> Self {
        let connector = with_properties.get_connector().unwrap_or_default();
        match connector.as_str() {
            "mysql-cdc" => Self::Mysql,
            "mariadb-cdc" => Self::Mariadb,
            "postgres-cdc" => Self::Postgres,
            "sqlserver-cdc" => Self::SqlServer,
            "mongodb-cdc" => Self::Mongodb,
            "oracle-cdc" => Self::Oracle,
            _ => Self::Unspecified,
        }
    }

    pub fn get_cdc_offset_parser(&self) -> ConnectorResult<CdcOffsetParseFunc> {
        match self {
            Self::Mysql | Self::Mariadb => Ok(MysqlExternalTableReader::get_cdc_offset_parser()),
            Self::Postgres => Ok(PostgresExternalTableReader::get_cdc_offset_parser()),
            Self::SqlServer => Ok(SqlServerExternalTableReader::get_cdc_offset_parser()),
            Self::Oracle => Ok(OracleExternalTableReader::get_cdc_offset_parser()),
            Self::Mock => Ok(MockExternalTableReader::get_cdc_offset_parser()),
            Self::Unspecified | Self::Mongodb => {
                bail!("invalid external table type: {:?}", *self)
            }
        }
    }

    pub async fn create_table_reader(
        &self,
        config: ExternalTableConfig,
        schema: Schema,
        pk_indices: Vec<usize>,
        schema_table_name: SchemaTableName,
        table_id: u32,
    ) -> ConnectorResult<ExternalTableReaderImpl> {
        match self {
            Self::Mysql | Self::Mariadb => Ok(ExternalTableReaderImpl::Mysql(
                MysqlExternalTableReader::new(config, schema, pk_indices).await?,
            )),
            Self::Postgres => Ok(ExternalTableReaderImpl::Postgres(
                PostgresExternalTableReader::new(
                    config,
                    schema,
                    pk_indices,
                    schema_table_name,
                    table_id,
                )
                .await?,
            )),
            Self::SqlServer => Ok(ExternalTableReaderImpl::SqlServer(
                SqlServerExternalTableReader::new(config, schema, pk_indices).await?,
            )),
            Self::Oracle => Ok(ExternalTableReaderImpl::Oracle(
                OracleExternalTableReader::new(config, schema, pk_indices)?,
            )),
            Self::Mock => Ok(ExternalTableReaderImpl::Mock(MockExternalTableReader::new())),
            Self::Unspecified | Self::Mongodb => {
                bail!("invalid external table type: {:?}", *self)
            }
        }
    }
}

impl From<ExternalCdcTableType> for PbCdcTableType {
    fn from(cdc_table_type: ExternalCdcTableType) -> Self {
        match cdc_table_type {
            ExternalCdcTableType::Postgres => Self::Postgres,
            ExternalCdcTableType::Mysql => Self::Mysql,
            ExternalCdcTableType::Mariadb => Self::Mariadb,
            ExternalCdcTableType::SqlServer => Self::SqlServer,
            ExternalCdcTableType::Mongodb => Self::Mongodb,
            ExternalCdcTableType::Oracle => Self::Oracle,
            ExternalCdcTableType::Unspecified | ExternalCdcTableType::Mock => Self::Unspecified,
        }
    }
}

impl From<PbCdcTableType> for ExternalCdcTableType {
    fn from(cdc_table_type: PbCdcTableType) -> Self {
        match cdc_table_type {
            PbCdcTableType::Postgres => Self::Postgres,
            PbCdcTableType::Mysql => Self::Mysql,
            PbCdcTableType::Mariadb => Self::Mariadb,
            PbCdcTableType::SqlServer => Self::SqlServer,
            PbCdcTableType::Mongodb => Self::Mongodb,
            PbCdcTableType::Oracle => Self::Oracle,
            PbCdcTableType::Unspecified => Self::Unspecified,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaTableName {
    // namespace of the table, e.g. database in mysql, schema in postgres
    pub schema_name: String,
    pub table_name: String,
}

pub const TABLE_NAME_KEY: &str = "table.name";
pub const SCHEMA_NAME_KEY: &str = "schema.name";
pub const DATABASE_NAME_KEY: &str = "database.name";

impl SchemaTableName {
    pub fn from_properties(properties: &BTreeMap<String, String>) -> Self {
        let table_type = ExternalCdcTableType::from_properties(properties);
        let table_name = properties.get(TABLE_NAME_KEY).cloned().unwrap_or_default();

        let schema_name = match table_type {
            ExternalCdcTableType::Mysql | ExternalCdcTableType::Mariadb => properties
                .get(DATABASE_NAME_KEY)
                .cloned()
                .unwrap_or_default(),
            ExternalCdcTableType::Postgres
            | ExternalCdcTableType::Oracle
            | ExternalCdcTableType::SqlServer => {
                properties.get(SCHEMA_NAME_KEY).cloned().unwrap_or_default()
            }
            ExternalCdcTableType::Unspecified
            | ExternalCdcTableType::Mock
            | ExternalCdcTableType::Mongodb => {
                unreachable!("invalid external table type: {:?}", table_type);
            }
        };

        Self {
            schema_name,
            table_name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum CdcOffset {
    // The variant name is the JSON tag persisted in the CDC backfill state table,
    // so keep the historical spelling for serde.
    #[serde(rename = "MySql")]
    Mysql(MysqlOffset),
    Postgres(PostgresOffset),
    SqlServer(SqlServerOffset),
    Oracle(OracleOffset),
}

// Example debezium offset for Postgres:
// {
//     "sourcePartition":
//     {
//         "server": "RW_CDC_1004"
//     },
//     "sourceOffset":
//     {
//         "last_snapshot_record": false,
//         "lsn": 29973552,
//         "txId": 1046,
//         "ts_usec": 1670826189008456,
//         "snapshot": true
//     }
// }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DebeziumOffset {
    #[serde(rename = "sourcePartition")]
    pub source_partition: HashMap<String, String>,
    #[serde(rename = "sourceOffset")]
    pub source_offset: DebeziumSourceOffset,
    #[serde(rename = "isHeartbeat")]
    pub is_heartbeat: bool,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct DebeziumSourceOffset {
    // postgres snapshot progress
    pub last_snapshot_record: Option<bool>,
    // mysql snapshot progress
    pub snapshot: Option<bool>,

    // mysql binlog offset
    pub file: Option<String>,
    pub pos: Option<u64>,

    // postgres offset
    pub lsn: Option<u64>,
    #[serde(rename = "txId")]
    pub txid: Option<i64>,
    pub tx_usec: Option<u64>,
    pub lsn_commit: Option<u64>,
    pub lsn_proc: Option<u64>,

    // sql server offset
    pub commit_lsn: Option<String>,
    pub change_lsn: Option<String>,
    // oracle offset
    // Oracle's sourceOffset can emit a string txId, which conflicts with the
    // PostgreSQL txid field above using the same serde name. Oracle offsets are
    // parsed directly with serde_json::Value instead of declaring this field here;
    // the comparison SCN is read as a string and converted to u64.
    // pub decoded_commit_scn: Option<u64>
}

pub type CdcOffsetParseFunc = Box<dyn Fn(&str) -> ConnectorResult<CdcOffset> + Send>;

pub trait ExternalTableReader: Sized {
    async fn current_cdc_offset(&self) -> ConnectorResult<CdcOffset>;

    // Currently, MySQL cdc uses a connection pool to manage connections to MySQL, and other CDC processes do not require the disconnect step for now.

    async fn disconnect(self) -> ConnectorResult<()> {
        Ok(())
    }

    fn snapshot_read(
        &self,
        table_name: SchemaTableName,
        start_pk: Option<OwnedRow>,
        primary_keys: Vec<String>,
        limit: u32,
    ) -> BoxStream<'_, ConnectorResult<OwnedRow>>;

    fn get_parallel_cdc_splits(
        &self,
        options: CdcTableSnapshotSplitOption,
    ) -> BoxStream<'_, ConnectorResult<CdcTableSnapshotSplit>>;

    fn split_snapshot_read(
        &self,
        table_name: SchemaTableName,
        left: OwnedRow,
        right: OwnedRow,
        split_columns: Vec<Field>,
    ) -> BoxStream<'_, ConnectorResult<OwnedRow>>;
}

pub struct CdcTableSnapshotSplitOption {
    pub backfill_num_rows_per_split: u64,
    pub backfill_as_even_splits: bool,
    pub backfill_split_pk_column_index: u32,
}

pub enum ExternalTableReaderImpl {
    Mysql(MysqlExternalTableReader),
    Postgres(PostgresExternalTableReader),
    SqlServer(SqlServerExternalTableReader),
    Oracle(OracleExternalTableReader),
    Mock(MockExternalTableReader),
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ExternalTableConfig {
    pub connector: String,

    /// Skip CDC primary-key ordering validation, accepting possible snapshot/CDC inconsistencies.
    /// This does not change snapshot ordering expressions or relax type decoding.
    #[serde(default, deserialize_with = "crate::deserialize_bool_from_string")]
    pub bypass_pk_order_validation: bool,

    #[serde(rename = "hostname")]
    pub host: String,
    pub port: String,
    pub username: String,
    pub password: String,
    #[serde(rename = "database.name")]
    pub database: String,
    #[serde(rename = "schema.name", default = "Default::default")]
    pub schema: String,
    /// The Oracle pluggable database name. This field is only used by the Oracle CDC connector.
    #[serde(rename = "database.pdb.name")]
    pub pdb_name: Option<String>,
    #[serde(rename = "table.name")]
    pub table: String,
    /// `ssl.mode` specifies the SSL/TLS encryption level for secure CDC connections.
    /// Choices include `disabled`, `preferred`, `required`, `verify-ca`, and `verify-full`.
    /// MySQL also accepts `verify_ca` and `verify_identity`.
    #[serde(rename = "ssl.mode", default = "postgres_ssl_mode_default")]
    #[serde(alias = "debezium.database.sslmode")]
    pub ssl_mode: SslMode,

    /// Optional path to a trusted root CA certificate for verified SSL modes.
    #[serde(rename = "ssl.root.cert")]
    #[serde(alias = "debezium.database.sslrootcert")]
    pub ssl_root_cert: Option<String>,

    /// `encrypt` specifies whether connect to SQL Server using SSL.
    /// Only "true" means using SSL. All other values are treated as "false".
    #[serde(rename = "database.encrypt", default = "Default::default")]
    pub encrypt: String,

    /// Only used by the SQL Server CDC connector.
    #[serde(flatten)]
    pub sql_server_timeouts: SqlServerCdcTimeouts,
}

fn postgres_ssl_mode_default() -> SslMode {
    // NOTE(StrikeW): Default to `disabled` for backward compatibility
    SslMode::Disabled
}

impl ExternalTableConfig {
    pub fn try_from_btreemap(
        connect_properties: BTreeMap<String, String>,
        secret_refs: BTreeMap<String, PbSecretRef>,
    ) -> ConnectorResult<Self> {
        let mut options_with_secret =
            LocalSecretManager::global().fill_secrets(connect_properties, secret_refs)?;
        if options_with_secret.get_connector().as_deref() == Some(MYSQL_CDC_CONNECTOR) {
            // The table descriptor also accepts this legacy alias. The MySQL
            // monitor and Debezium have always read only `ssl.mode`.
            if let Some(alias) = options_with_secret.remove("debezium.database.sslmode")
                && options_with_secret
                    .insert("ssl.mode".into(), alias)
                    .is_some()
            {
                bail!("duplicate MySQL `ssl.mode`");
            }
            let mode = mysql_ssl_mode(&options_with_secret)?;
            options_with_secret.insert("ssl.mode".into(), mode.to_string());
        }
        let json_value = serde_json::to_value(options_with_secret)?;
        let config = serde_json::from_value::<ExternalTableConfig>(json_value)?;
        if config.bypass_pk_order_validation {
            tracing::warn!(connector = %config.connector, table = %config.table,
                "CDC primary-key ordering validation is bypassed; snapshot/CDC ordering may be inconsistent");
        }
        Ok(config)
    }

    /// Project the Postgres-specific subset of this config so it can drive the
    /// shared `create_pg_client` / `PostgresExternalTable` helpers. Only meaningful
    /// for the Postgres CDC connector; other connectors ignore the fields.
    pub fn pg_connection_config(&self) -> ConnectorResult<PgConnectionConfig> {
        let port = self
            .port
            .parse::<u16>()
            .with_context(|| format!("invalid postgres port `{}`", self.port))?;
        Ok(PgConnectionConfig {
            host: self.host.clone(),
            port,
            user: self.username.clone(),
            password: self.password.clone(),
            database: self.database.clone(),
            ssl_mode: self.ssl_mode.clone(),
            ssl_root_cert: self.ssl_root_cert.clone(),
        })
    }
}

impl ExternalTableReader for ExternalTableReaderImpl {
    async fn current_cdc_offset(&self) -> ConnectorResult<CdcOffset> {
        match self {
            ExternalTableReaderImpl::Mysql(mysql) => mysql.current_cdc_offset().await,
            ExternalTableReaderImpl::Postgres(postgres) => postgres.current_cdc_offset().await,
            ExternalTableReaderImpl::SqlServer(sql_server) => sql_server.current_cdc_offset().await,
            ExternalTableReaderImpl::Oracle(oracle) => oracle.current_cdc_offset().await,
            ExternalTableReaderImpl::Mock(mock) => mock.current_cdc_offset().await,
        }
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
        options: CdcTableSnapshotSplitOption,
    ) -> BoxStream<'_, ConnectorResult<CdcTableSnapshotSplit>> {
        self.get_parallel_cdc_splits_inner(options)
    }

    fn split_snapshot_read(
        &self,
        table_name: SchemaTableName,
        left: OwnedRow,
        right: OwnedRow,
        split_columns: Vec<Field>,
    ) -> BoxStream<'_, ConnectorResult<OwnedRow>> {
        self.split_snapshot_read_inner(table_name, left, right, split_columns)
    }
}

impl ExternalTableReaderImpl {
    /// Recover comparison semantics for primary-key columns from the live reader.
    pub fn pk_column_comparisons(
        &self,
        pk_names: &[String],
    ) -> ConnectorResult<Vec<CdcKeyComparison>> {
        match self {
            ExternalTableReaderImpl::Mysql(mysql) => mysql.pk_column_comparisons(pk_names),
            ExternalTableReaderImpl::Postgres(_)
            | ExternalTableReaderImpl::SqlServer(_)
            | ExternalTableReaderImpl::Oracle(_)
            | ExternalTableReaderImpl::Mock(_) => {
                Ok(vec![CdcKeyComparison::Native; pk_names.len()])
            }
        }
    }

    pub fn get_cdc_offset_parser(&self) -> CdcOffsetParseFunc {
        match self {
            ExternalTableReaderImpl::Mysql(_) => MysqlExternalTableReader::get_cdc_offset_parser(),
            ExternalTableReaderImpl::Postgres(_) => {
                PostgresExternalTableReader::get_cdc_offset_parser()
            }
            ExternalTableReaderImpl::SqlServer(_) => {
                SqlServerExternalTableReader::get_cdc_offset_parser()
            }
            ExternalTableReaderImpl::Oracle(_) => {
                OracleExternalTableReader::get_cdc_offset_parser()
            }
            ExternalTableReaderImpl::Mock(_) => MockExternalTableReader::get_cdc_offset_parser(),
        }
    }

    #[try_stream(boxed, ok = OwnedRow, error = ConnectorError)]
    async fn snapshot_read_inner(
        &self,
        table_name: SchemaTableName,
        start_pk: Option<OwnedRow>,
        primary_keys: Vec<String>,
        limit: u32,
    ) {
        let stream = match self {
            ExternalTableReaderImpl::Mysql(mysql) => {
                mysql.snapshot_read(table_name, start_pk, primary_keys, limit)
            }
            ExternalTableReaderImpl::Postgres(postgres) => {
                postgres.snapshot_read(table_name, start_pk, primary_keys, limit)
            }
            ExternalTableReaderImpl::SqlServer(sql_server) => {
                sql_server.snapshot_read(table_name, start_pk, primary_keys, limit)
            }
            ExternalTableReaderImpl::Oracle(oracle) => {
                oracle.snapshot_read(table_name, start_pk, primary_keys, limit)
            }
            ExternalTableReaderImpl::Mock(mock) => {
                mock.snapshot_read(table_name, start_pk, primary_keys, limit)
            }
        };

        yield_from!(stream);
    }

    #[try_stream(boxed, ok = CdcTableSnapshotSplit, error = ConnectorError)]
    async fn get_parallel_cdc_splits_inner(&self, options: CdcTableSnapshotSplitOption) {
        let stream = match self {
            ExternalTableReaderImpl::Mysql(e) => e.get_parallel_cdc_splits(options),
            ExternalTableReaderImpl::Postgres(e) => e.get_parallel_cdc_splits(options),
            ExternalTableReaderImpl::SqlServer(e) => e.get_parallel_cdc_splits(options),
            ExternalTableReaderImpl::Oracle(e) => e.get_parallel_cdc_splits(options),
            ExternalTableReaderImpl::Mock(e) => e.get_parallel_cdc_splits(options),
        };
        yield_from!(stream);
    }

    #[try_stream(boxed, ok = OwnedRow, error = ConnectorError)]
    async fn split_snapshot_read_inner(
        &self,
        table_name: SchemaTableName,
        left: OwnedRow,
        right: OwnedRow,
        split_columns: Vec<Field>,
    ) {
        let stream = match self {
            ExternalTableReaderImpl::Mysql(mysql) => {
                mysql.split_snapshot_read(table_name, left, right, split_columns)
            }
            ExternalTableReaderImpl::Postgres(postgres) => {
                postgres.split_snapshot_read(table_name, left, right, split_columns)
            }
            ExternalTableReaderImpl::SqlServer(sql_server) => {
                sql_server.split_snapshot_read(table_name, left, right, split_columns)
            }
            ExternalTableReaderImpl::Oracle(oracle) => {
                oracle.split_snapshot_read(table_name, left, right, split_columns)
            }
            ExternalTableReaderImpl::Mock(mock) => {
                mock.split_snapshot_read(table_name, left, right, split_columns)
            }
        };

        yield_from!(stream);
    }
}

pub enum ExternalTableImpl {
    Mysql(MysqlExternalTable),
    Postgres(PostgresExternalTable),
    SqlServer(SqlServerExternalTable),
    Oracle(OracleExternalTable),
}

impl ExternalTableImpl {
    pub async fn connect(config: ExternalTableConfig) -> ConnectorResult<Self> {
        let cdc_source_type = CdcSourceType::from(config.connector.as_str());
        match cdc_source_type {
            CdcSourceType::Mysql | CdcSourceType::Mariadb => Ok(ExternalTableImpl::Mysql(
                MysqlExternalTable::connect(config).await?,
            )),
            CdcSourceType::Postgres => {
                let pg_conn = config.pg_connection_config()?;
                Ok(ExternalTableImpl::Postgres(
                    PostgresExternalTable::connect(
                        &pg_conn,
                        &config.schema,
                        &config.table,
                        false,
                        Some("SELECT"),
                    )
                    .await?,
                ))
            }
            CdcSourceType::SqlServer => Ok(ExternalTableImpl::SqlServer(
                SqlServerExternalTable::connect(config).await?,
            )),
            CdcSourceType::Oracle => Ok(ExternalTableImpl::Oracle(
                OracleExternalTable::connect(config).await?,
            )),
            CdcSourceType::Mongodb | CdcSourceType::Unspecified => {
                Err(anyhow!("Unsupported cdc connector type: {}", config.connector).into())
            }
        }
    }

    pub fn column_descs(&self) -> &Vec<ColumnDesc> {
        match self {
            ExternalTableImpl::Mysql(mysql) => mysql.column_descs(),
            ExternalTableImpl::Postgres(postgres) => postgres.column_descs(),
            ExternalTableImpl::SqlServer(sql_server) => sql_server.column_descs(),
            ExternalTableImpl::Oracle(oracle) => oracle.column_descs(),
        }
    }

    pub fn pk_names(&self) -> &Vec<String> {
        match self {
            ExternalTableImpl::Mysql(mysql) => mysql.pk_names(),
            ExternalTableImpl::Postgres(postgres) => postgres.pk_names(),
            ExternalTableImpl::SqlServer(sql_server) => sql_server.pk_names(),
            ExternalTableImpl::Oracle(oracle) => oracle.pk_names(),
        }
    }

    /// Return CDC backfill comparison semantics in the requested `pk_names` order.
    /// Reuses metadata loaded by [`Self::connect`], without querying upstream again.
    ///
    /// MySQL `BIGINT UNSIGNED` keys use `UnsignedInt64` to preserve upstream ordering
    /// when represented as signed `i64` values; other types use `Native`. MySQL names
    /// are matched case-insensitively, and missing upstream PK names return an error.
    /// PostgreSQL, SQL Server, and Oracle return `Native` for every requested name.
    pub fn pk_column_comparisons(
        &self,
        pk_names: &[String],
    ) -> ConnectorResult<Vec<CdcKeyComparison>> {
        match self {
            ExternalTableImpl::Mysql(mysql) => mysql.pk_column_comparisons(pk_names),
            ExternalTableImpl::Postgres(_)
            | ExternalTableImpl::SqlServer(_)
            | ExternalTableImpl::Oracle(_) => Ok(vec![CdcKeyComparison::Native; pk_names.len()]),
        }
    }

    /// Discover CDC backfill comparison semantics without loading the full table schema.
    /// Used when SQL defines the columns explicitly, so there is no existing table
    /// instance whose metadata can be reused via [`Self::pk_column_comparisons`].
    ///
    /// For MySQL, queries upstream PK names and types and returns the same comparison
    /// modes in the requested `pk_names` order, with case-insensitive name matching and
    /// an error for missing upstream PK names. Other connectors return `Native` for
    /// every requested name without querying upstream.
    pub async fn discover_pk_column_comparisons(
        config: &ExternalTableConfig,
        pk_names: &[String],
    ) -> ConnectorResult<Vec<CdcKeyComparison>> {
        match CdcSourceType::from(config.connector.as_str()) {
            CdcSourceType::Mysql | CdcSourceType::Mariadb => {
                MysqlExternalTable::discover_pk_column_comparisons(config, pk_names).await
            }
            CdcSourceType::Postgres
            | CdcSourceType::Mongodb
            | CdcSourceType::SqlServer
            | CdcSourceType::Oracle
            | CdcSourceType::Unspecified => Ok(vec![CdcKeyComparison::Native; pk_names.len()]),
        }
    }
}

pub const CDC_TABLE_SPLIT_ID_START: i64 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cdc_offset_persisted_mysql_tag() {
        let json = r#"{"MySql":{"filename":"binlog.000001","position":4}}"#;
        let offset = CdcOffset::Mysql(MysqlOffset::new("binlog.000001".to_owned(), 4));
        assert_eq!(serde_json::to_string(&offset).unwrap(), json);
        assert_eq!(serde_json::from_str::<CdcOffset>(json).unwrap(), offset);
    }

    #[test]
    fn test_mysql_ssl_mode_in_external_table_config() {
        use SslMode::{Preferred, Required, VerifyCa, VerifyFull};

        use crate::source::cdc::{CdcSourceDdlValidator, Mysql};

        for (key, value, legacy, current) in [
            ("ssl.mode", "PREFERRED", Preferred, Preferred),
            ("ssl.mode", "verify_ca", Required, VerifyCa),
            ("ssl.mode", "VERIFY_IDENTITY", Required, VerifyFull),
            (
                "debezium.database.sslmode",
                "verify-full",
                Required,
                VerifyFull,
            ),
        ] {
            let mut properties = BTreeMap::from([
                ("connector".into(), "mysql-cdc".into()),
                ("hostname".into(), "localhost".into()),
                ("port".into(), "3306".into()),
                ("username".into(), "user".into()),
                ("password".into(), String::new()),
                ("database.name".into(), "db".into()),
                ("table.name".into(), "t".into()),
                (key.into(), value.into()),
            ]);
            // Recovery reads the saved descriptor directly. Only new sources run DDL validation.
            let restored =
                ExternalTableConfig::try_from_btreemap(properties.clone(), BTreeMap::new())
                    .unwrap();
            assert_eq!(restored.ssl_mode, legacy);
            Mysql::check_and_fill_create_with_options(&mut properties, &BTreeMap::new()).unwrap();
            assert_eq!(properties[key], value);
            let created =
                ExternalTableConfig::try_from_btreemap(properties, BTreeMap::new()).unwrap();
            assert_eq!(created.ssl_mode, current);
        }
    }

    #[test]
    fn test_bypass_pk_order_validation_config() {
        // Connection properties arrive from persisted CDC table descriptors as strings.
        let mut properties = serde_json::json!({
            "connector": "postgres-cdc", "hostname": "localhost", "port": "5432",
            "username": "user", "password": "", "database.name": "db", "table.name": "t"
        });
        assert!(
            !serde_json::from_value::<ExternalTableConfig>(properties.clone())
                .unwrap()
                .bypass_pk_order_validation
        );
        for (value, expected) in [("true", true), ("false", false), ("TRUE", true)] {
            properties["bypass_pk_order_validation"] = value.into();
            assert_eq!(
                serde_json::from_value::<ExternalTableConfig>(properties.clone())
                    .unwrap()
                    .bypass_pk_order_validation,
                expected
            );
        }
        properties["bypass_pk_order_validation"] = "typo".into();
        assert!(serde_json::from_value::<ExternalTableConfig>(properties).is_err());
    }
}
