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

use std::collections::HashMap;

use anyhow::{Context, anyhow};
use chrono::{DateTime, NaiveDateTime};
use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use itertools::Itertools;
use mysql_async::prelude::*;
use mysql_async::{Params, Value};
use risingwave_common::bail;
use risingwave_common::catalog::{
    CDC_OFFSET_COLUMN_NAME, CdcKeyComparison, ColumnDesc, ColumnId, Field, Schema,
};
use risingwave_common::row::OwnedRow;
use risingwave_common::types::{DataType, Datum, Decimal, F32, ScalarImpl};
use risingwave_common::util::iter_util::ZipEqFast;
use rw_futures_util::try_stream;
use sea_schema::mysql::def::{ColumnDefault, ColumnType, IndexInfo, NumericAttr};
use sea_schema::mysql::discovery::SchemaDiscovery;
use sea_schema::mysql::query::SchemaQueryBuilder;
use sea_schema::sea_query::{Alias, IntoIden};
use serde::{Deserialize, Serialize};
use sqlx::MySqlPool;
use sqlx::mysql::MySqlConnectOptions;
use thiserror_ext::AsReport;

use crate::connector_common::SslMode;
// Re-export SslMode for convenience
pub use crate::connector_common::SslMode as MySqlSslMode;
use crate::error::{ConnectorError, ConnectorResult};
use crate::parser::mysql_row_to_owned_row_with_strict_pk;
use crate::source::CdcTableSnapshotSplit;
use crate::source::cdc::MARIADB_CDC_CONNECTOR;
use crate::source::cdc::external::{
    CdcOffset, CdcOffsetParseFunc, CdcTableSnapshotSplitOption, DebeziumOffset,
    ExternalTableConfig, ExternalTableReader, SchemaTableName,
};

/// Map Debezium's MySQL mode names to the spellings accepted by the shared `SslMode`.
pub(in crate::source::cdc) fn normalize_mysql_ssl_mode(mode: &str) -> String {
    let mode = mode.trim().to_ascii_lowercase();
    match mode.as_str() {
        "verify_ca" => "verify-ca".to_owned(),
        "verify_identity" => "verify-full".to_owned(),
        _ => mode,
    }
}

/// Each mysql_async pool has fixed TLS settings. Keep the TLS pool available
/// after fallback so a later checkout can use TLS again after failover.
pub(in crate::source::cdc) struct MysqlConnectionPool {
    primary: mysql_async::Pool,
    plaintext_fallback: Option<mysql_async::Pool>,
}

impl MysqlConnectionPool {
    fn new(opts: mysql_async::OptsBuilder, mode: &SslMode, root_cert: Option<&str>) -> Self {
        let plaintext_fallback = (*mode == SslMode::Preferred)
            .then(|| mysql_async::Pool::new(opts.clone().ssl_opts(None)));
        Self {
            primary: mysql_async::Pool::new(opts.ssl_opts(mysql_ssl_opts(mode, root_cert))),
            plaintext_fallback,
        }
    }

    async fn get_conn(&self) -> mysql_async::Result<mysql_async::Conn> {
        self.get_conn_with(async |pool| pool.get_conn().await).await
    }

    async fn get_conn_with<T>(
        &self,
        connect: impl AsyncFn(&mysql_async::Pool) -> mysql_async::Result<T>,
    ) -> mysql_async::Result<T> {
        // Retry only when the server greeting lacks CLIENT_SSL. TLS handshake
        // and authentication failures must propagate without a plaintext retry.
        match connect(&self.primary).await {
            Err(mysql_async::Error::Driver(
                mysql_async::DriverError::NoClientSslFlagFromServer,
            )) if let Some(fallback) = &self.plaintext_fallback => connect(fallback).await,
            result => result,
        }
    }

    pub(in crate::source::cdc) async fn disconnect(self) -> mysql_async::Result<()> {
        self.primary.disconnect().await?;
        if let Some(fallback) = self.plaintext_fallback {
            fallback.disconnect().await?;
        }
        Ok(())
    }
}

/// Omit the database for server-wide queries such as SHOW BINARY LOGS.
pub(in crate::source::cdc) async fn connect_mysql(
    host: &str,
    port: u16,
    username: &str,
    password: &str,
    database: Option<&str>,
    ssl_mode: SslMode,
    ssl_root_cert: Option<&str>,
) -> mysql_async::Result<(MysqlConnectionPool, mysql_async::Conn)> {
    let opts = mysql_async::OptsBuilder::default()
        .user(Some(username))
        .pass(Some(password))
        .ip_or_hostname(host)
        .tcp_port(port)
        .db_name(database);
    let pool = MysqlConnectionPool::new(opts, &ssl_mode, ssl_root_cert);
    let conn = pool.get_conn().await?;
    Ok((pool, conn))
}

/// Build a `MariaDB` pool with certificate verification for `verify-ca` and `verify-full`.
/// Use `None` for server-wide queries and a concrete database for table access.
pub fn build_mariadb_connection_pool(
    host: &str,
    port: u16,
    username: &str,
    password: &str,
    database: Option<&str>,
    ssl_mode: SslMode,
    ssl_root_cert: Option<&str>,
) -> mysql_async::Pool {
    let opts_builder = mysql_async::OptsBuilder::default()
        .user(Some(username))
        .pass(Some(password))
        .ip_or_hostname(host)
        .tcp_port(port)
        .db_name(database)
        .ssl_opts(mariadb_ssl_opts(ssl_mode, ssl_root_cert));
    mysql_async::Pool::new(opts_builder)
}

fn mariadb_ssl_opts(
    ssl_mode: SslMode,
    ssl_root_cert: Option<&str>,
) -> Option<mysql_async::SslOpts> {
    // MariaDB does not negotiate preferred TLS. Preserve its existing default.
    match ssl_mode {
        SslMode::Preferred => None,
        _ => mysql_ssl_opts(&ssl_mode, ssl_root_cert),
    }
}

fn mysql_ssl_opts(ssl_mode: &SslMode, ssl_root_cert: Option<&str>) -> Option<mysql_async::SslOpts> {
    match ssl_mode {
        SslMode::Disabled => None,
        SslMode::Preferred | SslMode::Required => Some(
            mysql_async::SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ),
        SslMode::VerifyCa | SslMode::VerifyFull => {
            let mut ssl_opts = mysql_async::SslOpts::default();
            if let Some(root_cert) = ssl_root_cert {
                ssl_opts =
                    ssl_opts.with_root_certs(vec![std::path::PathBuf::from(root_cert).into()]);
            }
            if matches!(ssl_mode, SslMode::VerifyCa) {
                ssl_opts = ssl_opts.with_danger_skip_domain_validation(true);
            }
            Some(ssl_opts)
        }
    }
}

async fn connect_external_table(
    config: &ExternalTableConfig,
) -> mysql_async::Result<(MysqlConnectionPool, mysql_async::Conn)> {
    if config.connector == MARIADB_CDC_CONNECTOR {
        let pool = build_mariadb_connection_pool(
            &config.host,
            config.port.parse::<u16>().unwrap(),
            &config.username,
            &config.password,
            Some(&config.database),
            config.ssl_mode.clone(),
            config.ssl_root_cert.as_deref(),
        );
        let pool = MysqlConnectionPool {
            primary: pool,
            plaintext_fallback: None,
        };
        let conn = pool.get_conn().await?;
        Ok((pool, conn))
    } else {
        connect_mysql(
            &config.host,
            config.port.parse::<u16>().unwrap(),
            &config.username,
            &config.password,
            Some(&config.database),
            config.ssl_mode.clone(),
            config.ssl_root_cert.as_deref(),
        )
        .await
    }
}

fn schema_ssl_mode(mode: &SslMode) -> sqlx::mysql::MySqlSslMode {
    match mode {
        SslMode::Disabled => sqlx::mysql::MySqlSslMode::Disabled,
        SslMode::Preferred => sqlx::mysql::MySqlSslMode::Preferred,
        SslMode::Required => sqlx::mysql::MySqlSslMode::Required,
        SslMode::VerifyCa => sqlx::mysql::MySqlSslMode::VerifyCa,
        SslMode::VerifyFull => sqlx::mysql::MySqlSslMode::VerifyIdentity,
    }
}

#[derive(Debug, Clone, Default, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MysqlOffset {
    pub filename: String,
    pub position: u64,
}

impl MysqlOffset {
    pub fn new(filename: String, position: u64) -> Self {
        Self { filename, position }
    }
}

impl MysqlOffset {
    pub fn parse_debezium_offset(offset: &str) -> ConnectorResult<Self> {
        let dbz_offset: DebeziumOffset = serde_json::from_str(offset)
            .with_context(|| format!("invalid upstream offset: {}", offset))?;

        Ok(Self {
            filename: dbz_offset
                .source_offset
                .file
                .context("binlog file not found in offset")?,
            position: dbz_offset
                .source_offset
                .pos
                .context("binlog position not found in offset")?,
        })
    }
}

pub struct MysqlExternalTable {
    column_descs: Vec<ColumnDesc>,
    pk_names: Vec<String>,
    pk_comparisons: Vec<CdcKeyComparison>,
}

impl MysqlExternalTable {
    pub async fn connect(config: ExternalTableConfig) -> ConnectorResult<Self> {
        tracing::debug!("connect to mysql");
        let mut options = MySqlConnectOptions::new()
            .username(&config.username)
            .password(&config.password)
            .host(&config.host)
            .port(config.port.parse::<u16>().unwrap())
            .database(&config.database)
            .ssl_mode(schema_ssl_mode(&config.ssl_mode));

        if matches!(config.ssl_mode, SslMode::VerifyCa | SslMode::VerifyFull)
            && let Some(root_cert) = &config.ssl_root_cert
        {
            options = options.ssl_ca(root_cert);
        }

        let connection = MySqlPool::connect_with(options).await?;
        let mut schema_discovery = SchemaDiscovery::new(connection, config.database.as_str());

        // discover system version first
        let system_info = schema_discovery.discover_system().await?;
        schema_discovery.query = SchemaQueryBuilder::new(system_info.clone());
        let schema = Alias::new(config.database.as_str()).into_iden();
        let table = Alias::new(config.table.as_str()).into_iden();
        let columns = schema_discovery
            .discover_columns(schema.clone(), table.clone(), &system_info)
            .await?;
        let indexes = schema_discovery.discover_indexes(schema, table).await?;
        let pk_names = primary_key_names(&indexes)
            .ok_or_else(|| anyhow!("MySQL table doesn't define the primary key"))?;
        let pk_comparisons = pk_names
            .iter()
            .map(|pk_name| {
                let column = columns
                    .iter()
                    .find(|column| column.name.eq_ignore_ascii_case(pk_name))
                    .ok_or_else(|| {
                        anyhow!("primary key column `{pk_name}` not found in upstream MySQL schema")
                    })?;
                Ok(if mysql_type_is_unsigned_bigint(&column.col_type) {
                    CdcKeyComparison::UnsignedInt64
                } else {
                    CdcKeyComparison::Native
                })
            })
            .collect::<ConnectorResult<Vec<_>>>()?;
        let mut column_descs = vec![];
        for col in columns {
            let data_type = mysql_type_to_rw_type(&col.col_type)?;
            // column name in mysql is case-insensitive, convert to lowercase
            let col_name = col.name.to_lowercase();
            let column_desc = if let Some(default) = col.default {
                let snapshot_value = derive_default_value(default.clone(), &data_type)
                    .unwrap_or_else(|e| {
                        tracing::warn!(
                            column = col_name,
                            ?default,
                            %data_type,
                            error = %e.as_report(),
                            "failed to derive column default value, fallback to `NULL`",
                        );
                        None
                    });

                ColumnDesc::named_with_default_value(
                    col_name,
                    ColumnId::placeholder(),
                    data_type,
                    snapshot_value,
                )
            } else {
                ColumnDesc::named(col_name, ColumnId::placeholder(), data_type)
            };

            column_descs.push(column_desc);
        }

        Ok(Self {
            column_descs,
            pk_names,
            pk_comparisons,
        })
    }

    pub fn column_descs(&self) -> &Vec<ColumnDesc> {
        &self.column_descs
    }

    pub fn pk_names(&self) -> &Vec<String> {
        &self.pk_names
    }

    pub fn pk_column_comparisons(
        &self,
        pk_names: &[String],
    ) -> ConnectorResult<Vec<CdcKeyComparison>> {
        pk_names
            .iter()
            .map(|pk_name| {
                self.pk_names
                    .iter()
                    .position(|name| name.eq_ignore_ascii_case(pk_name))
                    .map(|idx| self.pk_comparisons[idx])
                    .ok_or_else(|| {
                        anyhow!("primary key column `{pk_name}` not found in upstream MySQL schema")
                            .into()
                    })
            })
            .collect()
    }

    pub async fn discover_pk_column_comparisons(
        config: &ExternalTableConfig,
        pk_names: &[String],
    ) -> ConnectorResult<Vec<CdcKeyComparison>> {
        let (pool, mut conn) = connect_external_table(config).await?;
        let pk_infos = MysqlExternalTableReader::query_upstream_pk_infos(
            &mut conn,
            &config.database,
            &config.table,
        )
        .await?;
        drop(conn);
        pool.disconnect().await?;

        pk_column_comparisons_from_infos(&pk_infos, pk_names)
    }
}

fn primary_key_names(indexes: &[IndexInfo]) -> Option<Vec<String>> {
    indexes
        .iter()
        .find(|index| index.name.eq_ignore_ascii_case("PRIMARY"))
        .map(|index| {
            index
                .parts
                .iter()
                .map(|part| part.column.to_lowercase())
                .collect()
        })
        .filter(|names: &Vec<_>| !names.is_empty())
}

fn derive_default_value(default: ColumnDefault, data_type: &DataType) -> ConnectorResult<Datum> {
    let datum = match default {
        ColumnDefault::Null => None,
        ColumnDefault::Int(val) => match data_type {
            DataType::Int16 => Some(ScalarImpl::Int16(val as _)),
            DataType::Int32 => Some(ScalarImpl::Int32(val as _)),
            DataType::Int64 => Some(ScalarImpl::Int64(val)),
            DataType::Varchar => {
                // should be the Enum type which is mapped to Varchar
                Some(ScalarImpl::from(val.to_string()))
            }
            _ => bail!("unexpected default value type for integer"),
        },
        ColumnDefault::Real(val) => match data_type {
            DataType::Float32 => Some(ScalarImpl::Float32(F32::from(val as f32))),
            DataType::Float64 => Some(ScalarImpl::Float64(val.into())),
            DataType::Decimal => Some(ScalarImpl::Decimal(
                Decimal::try_from(val).context("failed to convert default value to decimal")?,
            )),
            _ => bail!("unexpected default value type for real"),
        },
        ColumnDefault::String(mut val) => {
            // mysql timestamp is mapped to timestamptz, we use UTC timezone to
            // interpret its value
            if data_type == &DataType::Timestamptz {
                val = timestamp_val_to_timestamptz(val.as_str())?;
            }
            Some(ScalarImpl::from_text(val.as_str(), data_type).map_err(|e| anyhow!(e)).context(
                "failed to parse mysql default value expression, only constant is supported",
            )?)
        }
        ColumnDefault::CurrentTimestamp | ColumnDefault::CustomExpr(_) => {
            bail!("MySQL CURRENT_TIMESTAMP and custom expression default value not supported")
        }
    };
    Ok(datum)
}

pub fn timestamp_val_to_timestamptz(value_text: &str) -> ConnectorResult<String> {
    let format = "%Y-%m-%d %H:%M:%S";
    let naive_datetime = NaiveDateTime::parse_from_str(value_text, format)
        .map_err(|err| anyhow!("failed to parse mysql timestamp value").context(err))?;
    let postgres_timestamptz: DateTime<chrono::Utc> =
        DateTime::<chrono::Utc>::from_naive_utc_and_offset(naive_datetime, chrono::Utc);
    Ok(postgres_timestamptz
        .format("%Y-%m-%d %H:%M:%S%:z")
        .to_string())
}

pub fn type_name_to_mysql_type(ty_name: &str) -> Option<ColumnType> {
    // Debezium schema change message may include extra qualifiers, e.g. `BIGINT UNSIGNED`,
    // `BIGINT(20) UNSIGNED`, `INT UNSIGNED ZEROFILL`, etc.
    let ty = ty_name.trim().to_lowercase();
    let tokens = ty
        .split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | ','))
        .filter(|token| !token.is_empty())
        .collect_vec();
    let base = tokens.first().copied().unwrap_or_default();
    let second = tokens.get(1).copied();
    let is_unsigned = tokens.contains(&"unsigned");
    let is_zero_fill = tokens.contains(&"zerofill");

    let make_numeric_attr = || {
        let mut attr = NumericAttr::default();
        if is_unsigned {
            attr.unsigned = Some(true);
        }
        if is_zero_fill {
            attr.zero_fill = Some(true);
        }
        attr
    };

    match (base, second) {
        ("character", Some("varying")) => return Some(ColumnType::Varchar(Default::default())),
        ("double", Some("precision")) => return Some(ColumnType::Double(make_numeric_attr())),
        ("long", Some("varchar")) => return Some(ColumnType::MediumText(Default::default())),
        ("long", Some("varbinary")) => return Some(ColumnType::MediumBlob),
        _ => {}
    }

    match base {
        "serial" => Some(ColumnType::Serial),
        "bit" => Some(ColumnType::Bit(make_numeric_attr())),
        "tinyint" | "int1" => Some(ColumnType::TinyInt(make_numeric_attr())),
        "bool" | "boolean" => Some(ColumnType::Bool),
        "smallint" | "int2" => Some(ColumnType::SmallInt(make_numeric_attr())),
        "mediumint" | "middleint" | "int3" => Some(ColumnType::MediumInt(make_numeric_attr())),
        "int" | "integer" | "int4" => Some(ColumnType::Int(make_numeric_attr())),
        "bigint" | "int8" => Some(ColumnType::BigInt(make_numeric_attr())),
        "decimal" | "dec" | "fixed" | "numeric" => Some(ColumnType::Decimal(make_numeric_attr())),
        "float" | "float4" => Some(ColumnType::Float(make_numeric_attr())),
        "double" | "float8" | "real" => Some(ColumnType::Double(make_numeric_attr())),
        "time" => Some(ColumnType::Time(Default::default())),
        "datetime" => Some(ColumnType::DateTime(Default::default())),
        "timestamp" => Some(ColumnType::Timestamp(Default::default())),
        "year" => Some(ColumnType::Year),
        "char" | "character" => Some(ColumnType::Char(Default::default())),
        "nchar" => Some(ColumnType::NChar(Default::default())),
        "varchar" => Some(ColumnType::Varchar(Default::default())),
        "nvarchar" => Some(ColumnType::NVarchar(Default::default())),
        "binary" => Some(ColumnType::Binary(Default::default())),
        "varbinary" => Some(ColumnType::Varbinary(Default::default())),
        "text" => Some(ColumnType::Text(Default::default())),
        "tinytext" => Some(ColumnType::TinyText(Default::default())),
        "mediumtext" => Some(ColumnType::MediumText(Default::default())),
        "longtext" => Some(ColumnType::LongText(Default::default())),
        "blob" => Some(ColumnType::Blob(Default::default())),
        "tinyblob" => Some(ColumnType::TinyBlob),
        "mediumblob" => Some(ColumnType::MediumBlob),
        "longblob" => Some(ColumnType::LongBlob),
        "enum" => Some(ColumnType::Enum(Default::default())),
        "set" => Some(ColumnType::Set(Default::default())),
        "json" => Some(ColumnType::Json),
        "date" => Some(ColumnType::Date),
        "geometry" => Some(ColumnType::Geometry(Default::default())),
        "point" => Some(ColumnType::Point(Default::default())),
        "linestring" => Some(ColumnType::LineString(Default::default())),
        "polygon" => Some(ColumnType::Polygon(Default::default())),
        "multipoint" => Some(ColumnType::MultiPoint(Default::default())),
        "multilinestring" => Some(ColumnType::MultiLineString(Default::default())),
        "multipolygon" => Some(ColumnType::MultiPolygon(Default::default())),
        "geometrycollection" => Some(ColumnType::GeometryCollection(Default::default())),
        _ => None,
    }
}

fn mysql_type_is_unsigned_bigint(col_type: &ColumnType) -> bool {
    match col_type {
        // MySQL SERIAL is an alias for BIGINT UNSIGNED NOT NULL AUTO_INCREMENT UNIQUE.
        ColumnType::Serial => true,
        ColumnType::BigInt(attr) => attr.unsigned == Some(true),
        _ => false,
    }
}

fn pk_column_comparisons_from_infos(
    pk_infos: &[MySqlPkInfo],
    pk_names: &[String],
) -> ConnectorResult<Vec<CdcKeyComparison>> {
    pk_names
        .iter()
        .map(|pk_name| {
            pk_infos
                .iter()
                .find(|info| info.column_name.eq_ignore_ascii_case(pk_name))
                .map(|info| {
                    if mysql_type_is_unsigned_bigint(&info.column_type) {
                        CdcKeyComparison::UnsignedInt64
                    } else {
                        CdcKeyComparison::Native
                    }
                })
                .ok_or_else(|| {
                    anyhow!(
                        "primary key column `{pk_name}` not found in upstream MySQL primary key info"
                    )
                    .into()
                })
        })
        .collect()
}

pub fn mysql_type_to_rw_type(col_type: &ColumnType) -> ConnectorResult<DataType> {
    let dtype = match col_type {
        ColumnType::Serial => DataType::Decimal,
        ColumnType::Bit(attr) => {
            if let Some(1) = attr.maximum {
                DataType::Boolean
            } else {
                return Err(
                    anyhow!("BIT({}) type not supported", attr.maximum.unwrap_or(0)).into(),
                );
            }
        }
        // Unsigned integer family needs promotion to avoid overflow.
        ColumnType::TinyInt(_) => DataType::Int16,
        ColumnType::SmallInt(attr) => {
            if attr.unsigned == Some(true) {
                DataType::Int32
            } else {
                DataType::Int16
            }
        }
        ColumnType::Bool => DataType::Boolean,
        ColumnType::MediumInt(_) => DataType::Int32,
        ColumnType::Int(attr) => {
            if attr.unsigned == Some(true) {
                DataType::Int64
            } else {
                DataType::Int32
            }
        }
        ColumnType::BigInt(attr) => {
            if attr.unsigned == Some(true) {
                DataType::Decimal
            } else {
                DataType::Int64
            }
        }
        ColumnType::Decimal(_) => DataType::Decimal,
        ColumnType::Float(_) => DataType::Float32,
        ColumnType::Double(_) => DataType::Float64,
        ColumnType::Date => DataType::Date,
        ColumnType::Time(_) => DataType::Time,
        ColumnType::DateTime(_) => DataType::Timestamp,
        ColumnType::Timestamp(_) => DataType::Timestamptz,
        ColumnType::Year => DataType::Int32,
        ColumnType::Char(_)
        | ColumnType::NChar(_)
        | ColumnType::Varchar(_)
        | ColumnType::NVarchar(_) => DataType::Varchar,
        ColumnType::Binary(_) | ColumnType::Varbinary(_) => DataType::Bytea,
        ColumnType::Text(_)
        | ColumnType::TinyText(_)
        | ColumnType::MediumText(_)
        | ColumnType::LongText(_) => DataType::Varchar,
        ColumnType::Blob(_)
        | ColumnType::TinyBlob
        | ColumnType::MediumBlob
        | ColumnType::LongBlob => DataType::Bytea,
        ColumnType::Enum(_) => DataType::Varchar,
        ColumnType::Json => DataType::Jsonb,
        ColumnType::Set(_) => {
            return Err(anyhow!("SET type not supported").into());
        }
        ColumnType::Geometry(_) => {
            return Err(anyhow!("GEOMETRY type not supported").into());
        }
        ColumnType::Point(_) => {
            return Err(anyhow!("POINT type not supported").into());
        }
        ColumnType::LineString(_) => {
            return Err(anyhow!("LINE string type not supported").into());
        }
        ColumnType::Polygon(_) => {
            return Err(anyhow!("POLYGON type not supported").into());
        }
        ColumnType::MultiPoint(_) => {
            return Err(anyhow!("MULTI POINT type not supported").into());
        }
        ColumnType::MultiLineString(_) => {
            return Err(anyhow!("MULTI LINE STRING type not supported").into());
        }
        ColumnType::MultiPolygon(_) => {
            return Err(anyhow!("MULTI POLYGON type not supported").into());
        }
        ColumnType::GeometryCollection(_) => {
            return Err(anyhow!("GEOMETRY COLLECTION type not supported").into());
        }
        ColumnType::Unknown(_) => {
            return Err(anyhow!("Unknown MySQL data type").into());
        }
    };

    Ok(dtype)
}

pub struct MysqlExternalTableReader {
    rw_schema: Schema,
    pk_indices: Vec<usize>,
    field_names: String,
    pool: MysqlConnectionPool,
    upstream_mysql_pk_infos: Vec<MySqlPkInfo>,
    mysql_version: (u8, u8),
    is_mariadb: bool,
}

#[derive(Debug)]
struct MySqlPkInfo {
    column_name: String,
    column_type: ColumnType,
    text_ordering: Option<MySqlTextOrdering>,
}

#[derive(Debug)]
struct MySqlTextOrdering {
    character_set_name: String,
    collation_name: String,
}

impl ExternalTableReader for MysqlExternalTableReader {
    async fn current_cdc_offset(&self) -> ConnectorResult<CdcOffset> {
        let mut conn = self.pool.get_conn().await?;

        // Choose SQL command based on MySQL version
        let sql = if !self.is_mariadb && self.is_mysql_8_4_or_later() {
            "SHOW BINARY LOG STATUS"
        } else {
            "SHOW MASTER STATUS"
        };

        tracing::debug!(
            "Using SQL command: {} for MySQL version {}.{} (is_mariadb={})",
            sql,
            self.mysql_version.0,
            self.mysql_version.1,
            self.is_mariadb
        );
        let mut rs = conn.query::<mysql_async::Row, _>(sql).await?;
        let row = Itertools::exactly_one(rs.iter_mut())
            .ok()
            .context("expect exactly one row when reading binlog offset")?;
        drop(conn);
        Ok(CdcOffset::Mysql(MysqlOffset {
            filename: row.take("File").unwrap(),
            position: row.take("Position").unwrap(),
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

    async fn disconnect(self) -> ConnectorResult<()> {
        self.pool.disconnect().await.map_err(|e| e.into())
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
        todo!("implement MySQL CDC parallelized backfill")
    }
}

impl MysqlExternalTableReader {
    /// Get MySQL version from the connection
    async fn get_mysql_version(conn: &mut mysql_async::Conn) -> ConnectorResult<(u8, u8, bool)> {
        let result: Option<String> = conn.query_first("SELECT VERSION()").await?;

        if let Some(version_str) = result {
            let parts: Vec<&str> = version_str.split('.').collect();
            if parts.len() >= 2 {
                let major_version = parts[0]
                    .parse::<u8>()
                    .context("Failed to parse major version")?;
                let minor_version = parts[1]
                    .parse::<u8>()
                    .context("Failed to parse minor version")?;
                let is_mariadb = version_str.to_lowercase().contains("mariadb");
                return Ok((major_version, minor_version, is_mariadb));
            }
        }
        Err(anyhow!("Failed to get MySQL version").into())
    }

    /// Check if MySQL version is 8.4 or later
    fn is_mysql_8_4_or_later(&self) -> bool {
        let (major, minor) = self.mysql_version;
        major > 8 || (major == 8 && minor >= 4)
    }

    pub async fn new(
        config: ExternalTableConfig,
        rw_schema: Schema,
        pk_indices: Vec<usize>,
    ) -> ConnectorResult<Self> {
        let database = config.database.clone();
        let table = config.table.clone();
        let (pool, mut conn) = connect_external_table(&config).await?;

        let field_names = rw_schema
            .fields
            .iter()
            .filter(|f| f.name != CDC_OFFSET_COLUMN_NAME)
            .map(|f| Self::quote_column(f.name.as_str()))
            .join(",");

        // Query MySQL primary key infos for type casting.
        let upstream_mysql_pk_infos =
            Self::query_upstream_pk_infos(&mut conn, &database, &table).await?;
        Self::validate_upstream_pk_columns(&upstream_mysql_pk_infos, &rw_schema, &pk_indices)?;
        // Get MySQL version
        let (major_version, minor_version, is_mariadb) = Self::get_mysql_version(&mut conn).await?;
        if !config.bypass_pk_order_validation {
            Self::validate_pk_ordering(&upstream_mysql_pk_infos, is_mariadb)?;
        }
        let mysql_version = (major_version, minor_version);
        tracing::info!(
            "MySQL version detected: {}.{} (is_mariadb={})",
            mysql_version.0,
            mysql_version.1,
            is_mariadb
        );

        Ok(Self {
            rw_schema,
            pk_indices,
            field_names,
            pool,
            upstream_mysql_pk_infos,
            mysql_version,
            is_mariadb,
        })
    }

    pub fn get_normalized_table_name(table_name: &SchemaTableName) -> String {
        // schema name is the database name in mysql
        format!(
            "`{}`.`{}`",
            table_name.schema_name.replace('`', "``"),
            table_name.table_name.replace('`', "``")
        )
    }

    pub fn get_cdc_offset_parser() -> CdcOffsetParseFunc {
        Box::new(move |offset| {
            Ok(CdcOffset::Mysql(MysqlOffset::parse_debezium_offset(
                offset,
            )?))
        })
    }

    /// Query upstream primary key data types, used for generating filter conditions with proper type casting.
    async fn query_upstream_pk_infos(
        conn: &mut mysql_async::Conn,
        database: &str,
        table: &str,
    ) -> ConnectorResult<Vec<MySqlPkInfo>> {
        // Query primary key columns and their data types.
        let sql = "SELECT s.COLUMN_NAME, c.COLUMN_TYPE, c.CHARACTER_SET_NAME, c.COLLATION_NAME
            FROM INFORMATION_SCHEMA.STATISTICS AS s
            JOIN INFORMATION_SCHEMA.COLUMNS AS c
              ON c.TABLE_SCHEMA = s.TABLE_SCHEMA
             AND c.TABLE_NAME = s.TABLE_NAME
             AND c.COLUMN_NAME = s.COLUMN_NAME
            WHERE s.TABLE_SCHEMA = ?
              AND s.TABLE_NAME = ?
              AND s.INDEX_NAME = 'PRIMARY'
            ORDER BY s.SEQ_IN_INDEX";

        let rs: Vec<mysql_async::Row> = conn.exec(sql, (database, table)).await?;

        rs.into_iter().map(Self::decode_pk_info).collect()
    }

    fn validate_upstream_pk_columns(
        upstream_pk_infos: &[MySqlPkInfo],
        rw_schema: &Schema,
        pk_indices: &[usize],
    ) -> ConnectorResult<()> {
        let expected_pk_names = pk_indices
            .iter()
            .map(|&index| rw_schema.fields[index].name.as_str())
            .collect_vec();
        let upstream_pk_names = upstream_pk_infos
            .iter()
            .map(|info| info.column_name.as_str())
            .collect_vec();

        if upstream_pk_names.is_empty() {
            return Err(anyhow!(
                "upstream MySQL primary key metadata is empty; expected columns {:?}",
                expected_pk_names
            )
            .into());
        }

        if upstream_pk_names.len() != expected_pk_names.len()
            || upstream_pk_names
                .iter()
                .zip_eq_fast(&expected_pk_names)
                .any(|(upstream, expected)| !upstream.eq_ignore_ascii_case(expected))
        {
            return Err(anyhow!(
                "upstream MySQL primary key columns {:?} do not match expected columns {:?}",
                upstream_pk_names,
                expected_pk_names
            )
            .into());
        }

        Ok(())
    }

    fn decode_pk_info(row: mysql_async::Row) -> ConnectorResult<MySqlPkInfo> {
        // The catalog returns SQL NULL for charset/collation on non-character keys.
        // Row::get::<String> panics on SQL NULL; its outer Option only means a missing cell.
        let (column_name, column_type, character_set_name, collation_name): (
            String,
            String,
            Option<String>,
            Option<String>,
        ) = mysql_async::from_row_opt(row)
            .context("failed to decode MySQL primary-key catalog metadata")?;
        let column_type =
            type_name_to_mysql_type(&column_type).unwrap_or(ColumnType::Unknown(column_type));
        let text_ordering = match (character_set_name, collation_name) {
            (Some(character_set_name), Some(collation_name)) => Some(MySqlTextOrdering {
                character_set_name,
                collation_name,
            }),
            (None, None) => None,
            _ => {
                return Err(
                    anyhow!("incomplete MySQL character set/collation catalog metadata").into(),
                );
            }
        };
        Ok(MySqlPkInfo {
            column_name,
            column_type,
            text_ordering,
        })
    }

    fn validate_pk_ordering(primary_keys: &[MySqlPkInfo], is_mariadb: bool) -> ConnectorResult<()> {
        for primary_key in primary_keys {
            if let Some(reason) = Self::unsupported_pk_ordering_reason(
                &primary_key.column_type,
                primary_key.text_ordering.as_ref(),
                is_mariadb,
            ) {
                return Err(anyhow!(
                    "MySQL CDC primary-key column `{}` has type {:?}, which \
                     is not supported because {reason}",
                    primary_key.column_name,
                    primary_key.column_type,
                )
                .into());
            }
        }
        Ok(())
    }

    fn unsupported_pk_ordering_reason(
        column_type: &ColumnType,
        text_ordering: Option<&MySqlTextOrdering>,
        is_mariadb: bool,
    ) -> Option<String> {
        match column_type {
            ColumnType::Char(_)
            | ColumnType::NChar(_)
            | ColumnType::Varchar(_)
            | ColumnType::NVarchar(_)
            | ColumnType::Text(_)
            | ColumnType::TinyText(_)
            | ColumnType::MediumText(_)
            | ColumnType::LongText(_) => {
                if Self::mysql_text_order_matches_rw(text_ordering, is_mariadb) {
                    None
                } else {
                    Some(format!(
                        "its character set/collation `{}`/`{}` is not proven equivalent to \
                         RisingWave UTF-8 byte ordering; use `utf8mb4_0900_bin` on MySQL or a \
                         UTF-8 `*_nopad_bin` collation on MariaDB",
                        text_ordering
                            .map_or("unknown", |ordering| ordering.character_set_name.as_str()),
                        text_ordering
                            .map_or("unknown", |ordering| ordering.collation_name.as_str()),
                    ))
                }
            }
            ColumnType::Enum(_) => Some(
                "MySQL orders ENUM values by declaration index while RisingWave orders their \
                 decoded strings by UTF-8 bytes"
                    .to_owned(),
            ),
            _ => None,
        }
    }

    /// MySQL's `utf8mb4_0900_bin` and `MariaDB`'s UTF-8 `*_nopad_bin`
    /// collations compare every character by its Unicode/UTF-8 value and keep
    /// trailing spaces significant, matching RisingWave's UTF-8 byte ordering.
    fn mysql_text_order_matches_rw(
        text_ordering: Option<&MySqlTextOrdering>,
        is_mariadb: bool,
    ) -> bool {
        let Some(MySqlTextOrdering {
            character_set_name,
            collation_name,
        }) = text_ordering
        else {
            return false;
        };
        if !matches!(
            character_set_name.to_ascii_lowercase().as_str(),
            "utf8mb4" | "utf8mb3" | "utf8"
        ) {
            return false;
        }

        let collation_name = collation_name.to_ascii_lowercase();
        collation_name.ends_with("_nopad_bin")
            || (!is_mariadb && collation_name == "utf8mb4_0900_bin")
    }

    /// Check whether a column is `BIGINT UNSIGNED`.
    ///
    /// Frontend up-casts narrower unsigned integer types, and non-integer unsigned types
    /// (`FLOAT`/`DOUBLE`/`DECIMAL UNSIGNED`) keep their own comparison semantics. Only
    /// `BIGINT UNSIGNED` can be represented as a negative `i64` in RisingWave and needs
    /// unsigned `u64` comparison/conversion.
    fn needs_unsigned_i64_compare(&self, column_name: &str) -> ConnectorResult<bool> {
        self.upstream_mysql_pk_infos
            .iter()
            .find(|info| info.column_name.eq_ignore_ascii_case(column_name))
            .map(|info| mysql_type_is_unsigned_bigint(&info.column_type))
            .ok_or_else(|| {
                anyhow!(
                    "primary key column `{column_name}` not found in upstream MySQL primary key info"
                )
                .into()
            })
    }

    pub(crate) fn pk_column_comparisons(
        &self,
        pk_names: &[String],
    ) -> ConnectorResult<Vec<CdcKeyComparison>> {
        pk_column_comparisons_from_infos(&self.upstream_mysql_pk_infos, pk_names)
    }

    /// Convert negative i64 to unsigned u64 based on column type
    fn convert_negative_to_unsigned(&self, negative_val: i64) -> u64 {
        negative_val as u64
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
        let sql = if start_pk_row.is_none() {
            format!(
                "SELECT {} FROM {} ORDER BY {} LIMIT {limit}",
                self.field_names,
                Self::get_normalized_table_name(&table_name),
                order_key,
            )
        } else {
            let filter_expr = Self::filter_expression(&primary_keys);
            format!(
                "SELECT {} FROM {} WHERE {} ORDER BY {} LIMIT {limit}",
                self.field_names,
                Self::get_normalized_table_name(&table_name),
                filter_expr,
                order_key,
            )
        };
        let mut conn = self.pool.get_conn().await?;
        // Set session timezone to UTC
        conn.exec_drop("SET time_zone = \"+00:00\"", ()).await?;

        if let Some(start_pk_row) = start_pk_row {
            let field_map = self
                .rw_schema
                .fields
                .iter()
                .map(|f| (f.name.as_str(), f.data_type.clone()))
                .collect::<HashMap<_, _>>();

            // fill in start primary key params
            let params: Vec<_> = primary_keys
                .iter()
                .enumerate()
                .zip_eq_fast(start_pk_row.into_iter())
                .map(|((idx, pk), datum)| {
                    if let Some(value) = datum {
                        let ty = field_map.get(pk.as_str()).unwrap();
                        let val = match ty {
                            DataType::Boolean => Value::from(value.into_bool()),
                            DataType::Int16 => Value::from(value.into_int16()),
                            DataType::Int32 => Value::from(value.into_int32()),
                            DataType::Int64 => {
                                let int64_val = value.into_int64();
                                if int64_val < 0 && self.needs_unsigned_i64_compare(pk.as_str())? {
                                    Value::from(self.convert_negative_to_unsigned(int64_val))
                                } else {
                                    Value::from(int64_val)
                                }
                            }
                            DataType::Float32 => Value::from(value.into_float32().into_inner()),
                            DataType::Float64 => Value::from(value.into_float64().into_inner()),
                            DataType::Varchar => Value::from(String::from(value.into_utf8())),
                            DataType::Date => Value::from(value.into_date().0),
                            DataType::Time => Value::from(value.into_time().0),
                            DataType::Timestamp => Value::from(value.into_timestamp().0),
                            DataType::Decimal => Value::from(value.into_decimal().to_string()),
                            DataType::Timestamptz => {
                                // Convert timestamptz to NaiveDateTime for MySQL TIMESTAMP comparison
                                // MySQL expects NaiveDateTime for TIMESTAMP parameters
                                let ts = value.into_timestamptz();
                                let datetime_utc = ts.to_datetime_utc();
                                let naive_datetime = datetime_utc.naive_utc();
                                Value::from(naive_datetime)
                            }
                            _ => bail!("unsupported primary key data type: {}", ty),
                        };
                        ConnectorResult::Ok((format!("p{}", idx), val))
                    } else {
                        bail!("primary key {} cannot be null", pk);
                    }
                })
                .try_collect::<_, _, ConnectorError>()?;

            tracing::debug!("snapshot read params: {:?}", &params);
            let rs_stream = sql
                .with(Params::from(params))
                .stream::<mysql_async::Row, _>(&mut conn)
                .await?;

            let row_stream = rs_stream.map(|row| {
                // convert mysql row into OwnedRow
                let mut row = row?;
                mysql_row_to_owned_row_with_strict_pk(&mut row, &self.rw_schema, &self.pk_indices)
                    .map_err(ConnectorError::from)
            });
            yield_from!(row_stream);
        } else {
            let rs_stream = sql.stream::<mysql_async::Row, _>(&mut conn).await?;
            let row_stream = rs_stream.map(|row| {
                // convert mysql row into OwnedRow
                let mut row = row?;
                mysql_row_to_owned_row_with_strict_pk(&mut row, &self.rw_schema, &self.pk_indices)
                    .map_err(ConnectorError::from)
            });
            yield_from!(row_stream);
        }
        drop(conn);
    }

    // mysql cannot leverage the given key to narrow down the range of scan,
    // we need to rewrite the comparison conditions by our own.
    // (a, b) > (x, y) => (`a` > x) OR ((`a` = x) AND (`b` > y))
    fn filter_expression(columns: &[String]) -> String {
        let mut conditions = vec![];
        // push the first condition
        conditions.push(format!("({} > :p0)", Self::quote_column(&columns[0])));
        for i in 2..=columns.len() {
            // '=' condition
            let mut condition = String::new();
            for (j, col) in columns.iter().enumerate().take(i - 1) {
                if j == 0 {
                    condition.push_str(&format!("({} = :p{})", Self::quote_column(col), j));
                } else {
                    condition.push_str(&format!(" AND ({} = :p{})", Self::quote_column(col), j));
                }
            }
            // '>' condition
            condition.push_str(&format!(
                " AND ({} > :p{})",
                Self::quote_column(&columns[i - 1]),
                i - 1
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
        format!("`{}`", column.replace('`', "``"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use futures::pin_mut;
    use futures_async_stream::for_await;
    use maplit::{convert_args, hashmap};
    use risingwave_common::catalog::{CdcKeyComparison, ColumnDesc, ColumnId, Field, Schema};
    use risingwave_common::types::DataType;
    use sea_schema::mysql::def::{ColumnType, IndexInfo, IndexOrder, IndexPart, IndexType};

    use super::{
        MySqlPkInfo, MySqlTextOrdering, MysqlConnectionPool, mariadb_ssl_opts, mysql_ssl_opts,
        mysql_type_is_unsigned_bigint, mysql_type_to_rw_type, pk_column_comparisons_from_infos,
        primary_key_names, schema_ssl_mode, type_name_to_mysql_type,
    };
    use crate::connector_common::SslMode;
    use crate::source::cdc::external::mysql::MysqlExternalTable;
    use crate::source::cdc::external::{
        CdcOffset, ExternalTableConfig, ExternalTableReader, MysqlExternalTableReader, MysqlOffset,
        SchemaTableName,
    };

    #[test]
    fn test_mysql_ssl_modes() {
        assert!(mysql_ssl_opts(&SslMode::Disabled, None).is_none());

        for mode in [SslMode::Preferred, SslMode::Required] {
            let opts = mysql_ssl_opts(&mode, None).unwrap();
            assert!(opts.accept_invalid_certs());
            assert!(opts.skip_domain_validation());
            assert!(opts.root_certs().is_empty());
        }
        for (mode, skip_hostname) in [(SslMode::VerifyCa, true), (SslMode::VerifyFull, false)] {
            let opts = mysql_ssl_opts(&mode, Some("/tmp/ca.pem")).unwrap();
            assert!(!opts.accept_invalid_certs());
            assert_eq!(opts.skip_domain_validation(), skip_hostname);
            assert_eq!(opts.root_certs().len(), 1);
        }
    }

    #[tokio::test]
    async fn test_mysql_ssl_negotiation() {
        use mysql_async::DriverError::NoClientSslFlagFromServer;

        #[derive(Debug, Clone, Copy)]
        enum ServerTls {
            Required,
            Optional,
            Unavailable,
        }

        // A successful connection returns whether it used TLS.
        for (mode, server, expected) in [
            (SslMode::Disabled, ServerTls::Required, None),
            (SslMode::Preferred, ServerTls::Required, Some(true)),
            (SslMode::Preferred, ServerTls::Optional, Some(true)),
            (SslMode::Preferred, ServerTls::Unavailable, Some(false)),
            (SslMode::Required, ServerTls::Required, Some(true)),
            (SslMode::Required, ServerTls::Unavailable, None),
            (SslMode::VerifyCa, ServerTls::Unavailable, None),
            (SslMode::VerifyFull, ServerTls::Unavailable, None),
        ] {
            let pool = MysqlConnectionPool::new(Default::default(), &mode, None);
            let result = pool
                .get_conn_with(async |candidate| {
                    let tls = mode != SslMode::Disabled && std::ptr::eq(candidate, &pool.primary);
                    match (server, tls) {
                        (ServerTls::Unavailable, true) => Err(NoClientSslFlagFromServer.into()),
                        (ServerTls::Required, false) => {
                            Err(mysql_async::Error::Server(mysql_async::ServerError {
                                code: 3159,
                                state: "HY000".to_owned(),
                                message: "Insecure transport prohibited".to_owned(),
                            }))
                        }
                        (_, tls) => Ok(tls),
                    }
                })
                .await;
            assert_eq!(result.ok(), expected, "{mode:?}, {server:?}");
        }
    }

    #[tokio::test]
    async fn test_mysql_ssl_preferred_rechecks_tls_after_failover() {
        let pool = MysqlConnectionPool::new(Default::default(), &SslMode::Preferred, None);
        for supports_tls in [true, false, true] {
            let used_tls = pool
                .get_conn_with(async |candidate| {
                    let tls = std::ptr::eq(candidate, &pool.primary);
                    if tls && !supports_tls {
                        return Err(mysql_async::DriverError::NoClientSslFlagFromServer.into());
                    }
                    Ok(tls)
                })
                .await
                .unwrap();
            assert_eq!(used_tls, supports_tls);
        }
    }

    #[tokio::test]
    async fn test_mysql_ssl_preferred_propagates_other_errors() {
        let pool = MysqlConnectionPool::new(Default::default(), &SslMode::Preferred, None);
        let result = pool
            .get_conn_with(async |candidate| {
                assert!(
                    std::ptr::eq(candidate, &pool.primary),
                    "unexpected plaintext retry"
                );
                Err::<(), _>(mysql_async::DriverError::ConnectionClosed.into())
            })
            .await;
        assert!(matches!(
            result,
            Err(mysql_async::Error::Driver(
                mysql_async::DriverError::ConnectionClosed
            ))
        ));
    }

    #[test]
    fn test_mariadb_ssl_modes() {
        assert!(mariadb_ssl_opts(SslMode::Disabled, None).is_none());
        assert!(mariadb_ssl_opts(SslMode::Preferred, None).is_none());

        let required = mariadb_ssl_opts(SslMode::Required, None).unwrap();
        assert!(required.accept_invalid_certs());
        assert!(required.skip_domain_validation());

        let verify_ca = mariadb_ssl_opts(SslMode::VerifyCa, Some("/tmp/ca.pem")).unwrap();
        assert!(!verify_ca.accept_invalid_certs());
        assert!(verify_ca.skip_domain_validation());
        assert_eq!(verify_ca.root_certs().len(), 1);

        let verify_full = mariadb_ssl_opts(SslMode::VerifyFull, None).unwrap();
        assert!(!verify_full.accept_invalid_certs());
        assert!(!verify_full.skip_domain_validation());
    }

    #[test]
    fn test_schema_ssl_modes() {
        for (mode, expected) in [
            (SslMode::Disabled, sqlx::mysql::MySqlSslMode::Disabled),
            (SslMode::Preferred, sqlx::mysql::MySqlSslMode::Preferred),
            (SslMode::Required, sqlx::mysql::MySqlSslMode::Required),
            (SslMode::VerifyCa, sqlx::mysql::MySqlSslMode::VerifyCa),
            (
                SslMode::VerifyFull,
                sqlx::mysql::MySqlSslMode::VerifyIdentity,
            ),
        ] {
            assert_eq!(
                std::mem::discriminant(&schema_ssl_mode(&mode)),
                std::mem::discriminant(&expected)
            );
        }
    }

    fn parse_mysql_type_name(ty_name: &str) -> ColumnType {
        type_name_to_mysql_type(ty_name).unwrap()
    }

    #[test]
    fn test_unknown_mysql_pk_type_is_not_rejected_by_ordering_policy() {
        assert!(
            MysqlExternalTableReader::unsupported_pk_ordering_reason(
                &ColumnType::Unknown("custom_id".into()),
                None,
                false
            )
            .is_none()
        );
    }

    #[test]
    fn test_primary_key_names_preserve_index_order() {
        let indexes = vec![IndexInfo {
            unique: true,
            name: "PRIMARY".to_owned(),
            parts: ["RelatedID", "TypeID", "ClientID"]
                .into_iter()
                .map(|column| IndexPart {
                    column: column.to_owned(),
                    order: IndexOrder::Ascending,
                    sub_part: None,
                })
                .collect(),
            nullable: false,
            idx_type: IndexType::BTree,
            comment: String::new(),
            functional: false,
        }];

        assert_eq!(
            primary_key_names(&indexes),
            Some(vec![
                "relatedid".to_owned(),
                "typeid".to_owned(),
                "clientid".to_owned(),
            ])
        );
    }

    #[test]
    fn test_pk_column_comparisons_follow_requested_order() {
        let table = MysqlExternalTable {
            column_descs: vec![],
            pk_names: vec!["signed_id".to_owned(), "unsigned_id".to_owned()],
            pk_comparisons: vec![CdcKeyComparison::Native, CdcKeyComparison::UnsignedInt64],
        };

        assert_eq!(
            table
                .pk_column_comparisons(&["UNSIGNED_ID".to_owned(), "SIGNED_ID".to_owned(),])
                .unwrap(),
            vec![CdcKeyComparison::UnsignedInt64, CdcKeyComparison::Native,]
        );
    }

    #[test]
    fn test_reader_pk_column_comparisons_follow_requested_order() {
        let pk_infos = vec![
            ("Signed_ID".to_owned(), parse_mysql_type_name("BIGINT")),
            (
                "Unsigned_ID".to_owned(),
                parse_mysql_type_name("BIGINT UNSIGNED"),
            ),
            (
                "Narrow_Unsigned".to_owned(),
                parse_mysql_type_name("INTEGER UNSIGNED"),
            ),
        ];

        let pk_infos = pk_infos
            .into_iter()
            .map(|(column_name, column_type)| MySqlPkInfo {
                column_name,
                column_type,
                text_ordering: None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            pk_column_comparisons_from_infos(
                &pk_infos,
                &[
                    "UNSIGNED_id".to_owned(),
                    "signed_id".to_owned(),
                    "narrow_unsigned".to_owned(),
                ],
            )
            .unwrap(),
            vec![
                CdcKeyComparison::UnsignedInt64,
                CdcKeyComparison::Native,
                CdcKeyComparison::Native,
            ]
        );
    }

    #[test]
    fn test_validate_upstream_pk_columns() {
        let rw_schema = Schema::new(vec![
            Field::with_name(DataType::Int64, "id"),
            Field::with_name(DataType::Varchar, "tenant"),
        ]);
        let int_type = || ColumnType::BigInt(Default::default());
        let validate = |pk_infos: &[(String, ColumnType)]| {
            let pk_infos = pk_infos
                .iter()
                .map(|(column_name, column_type)| MySqlPkInfo {
                    column_name: column_name.clone(),
                    column_type: column_type.clone(),
                    text_ordering: None,
                })
                .collect::<Vec<_>>();
            MysqlExternalTableReader::validate_upstream_pk_columns(&pk_infos, &rw_schema, &[0, 1])
        };

        let valid_pk_infos = vec![
            ("id".to_owned(), int_type()),
            ("tenant".to_owned(), int_type()),
        ];
        assert!(validate(&valid_pk_infos).is_ok());

        for invalid_pk_infos in [
            // incorrect order
            vec![
                ("tenant".to_owned(), int_type()),
                ("id".to_owned(), int_type()),
            ],
            // incomplete
            vec![("id".to_owned(), int_type())],
            // extra index
            vec![
                ("id".to_owned(), int_type()),
                ("tenant".to_owned(), int_type()),
                ("extra".to_owned(), int_type()),
            ],
        ] {
            assert!(
                validate(&invalid_pk_infos).is_err(),
                "unexpectedly accepted {invalid_pk_infos:?}"
            );
        }
    }

    #[test]
    fn test_mysql_unsigned_bigint_type_detection() {
        for ty_name in [
            "SERIAL",
            "BIGINT UNSIGNED",
            "BIGINT(20) UNSIGNED",
            "BIGINT UNSIGNED ZEROFILL",
            "INT8 UNSIGNED",
        ] {
            assert!(
                mysql_type_is_unsigned_bigint(&parse_mysql_type_name(ty_name)),
                "{ty_name}"
            );
        }

        for ty_name in [
            "BIGINT",
            "INTEGER UNSIGNED",
            "INT4 UNSIGNED",
            "MEDIUMINT UNSIGNED",
            "DECIMAL UNSIGNED",
            "FLOAT8 UNSIGNED",
        ] {
            assert!(
                !mysql_type_is_unsigned_bigint(&parse_mysql_type_name(ty_name)),
                "{ty_name}"
            );
        }
    }

    #[test]
    fn test_mysql_type_aliases() {
        assert!(matches!(
            parse_mysql_type_name("INTEGER UNSIGNED"),
            ColumnType::Int(attr) if attr.unsigned == Some(true)
        ));
        assert!(matches!(
            parse_mysql_type_name("INT1 UNSIGNED"),
            ColumnType::TinyInt(attr) if attr.unsigned == Some(true)
        ));
        assert!(matches!(
            parse_mysql_type_name("INT2 UNSIGNED"),
            ColumnType::SmallInt(attr) if attr.unsigned == Some(true)
        ));
        assert!(matches!(
            parse_mysql_type_name("INT3 UNSIGNED"),
            ColumnType::MediumInt(attr) if attr.unsigned == Some(true)
        ));
        assert!(matches!(
            parse_mysql_type_name("INT4 UNSIGNED"),
            ColumnType::Int(attr) if attr.unsigned == Some(true)
        ));
        assert!(matches!(
            parse_mysql_type_name("INT8 UNSIGNED"),
            ColumnType::BigInt(attr) if attr.unsigned == Some(true)
        ));
        assert!(matches!(
            parse_mysql_type_name("MIDDLEINT"),
            ColumnType::MediumInt(_)
        ));
        assert!(matches!(
            parse_mysql_type_name("NUMERIC"),
            ColumnType::Decimal(_)
        ));
        assert!(matches!(
            parse_mysql_type_name("CHARACTER VARYING(64)"),
            ColumnType::Varchar(_)
        ));
        assert!(matches!(
            parse_mysql_type_name("LONG VARBINARY"),
            ColumnType::MediumBlob
        ));
    }

    #[test]
    fn test_mysql_serial_maps_as_unsigned_bigint() {
        let col_type = parse_mysql_type_name("SERIAL");
        assert!(mysql_type_is_unsigned_bigint(&col_type));

        let serial_type = mysql_type_to_rw_type(&col_type).unwrap();
        let unsigned_bigint_type =
            mysql_type_to_rw_type(&parse_mysql_type_name("BIGINT UNSIGNED")).unwrap();
        assert_eq!(serial_type, DataType::Decimal);
        assert_eq!(serial_type, unsigned_bigint_type);
    }

    #[ignore]
    #[tokio::test]
    async fn test_mysql_schema() {
        let config = ExternalTableConfig {
            connector: "mysql-cdc".to_owned(),
            host: "localhost".to_owned(),
            port: "8306".to_owned(),
            username: "root".to_owned(),
            password: "123456".to_owned(),
            database: "mydb".to_owned(),
            schema: "".to_owned(),
            pdb_name: None,
            table: "part".to_owned(),
            ssl_mode: Default::default(),
            ssl_root_cert: None,
            encrypt: "false".to_owned(),
            sql_server_timeouts: Default::default(),
            bypass_pk_order_validation: false,
        };

        let table = MysqlExternalTable::connect(config).await.unwrap();
        println!("columns: {:?}", table.column_descs);
        println!("primary keys: {:?}", table.pk_names);
    }

    #[test]
    fn test_mysql_filter_expr() {
        let cols = vec!["id".to_owned()];
        let expr = MysqlExternalTableReader::filter_expression(&cols);
        assert_eq!(expr, "(`id` > :p0)");

        let cols = vec!["aa".to_owned(), "bb".to_owned(), "cc".to_owned()];
        let expr = MysqlExternalTableReader::filter_expression(&cols);
        assert_eq!(
            expr,
            "(`aa` > :p0) OR ((`aa` = :p0) AND (`bb` > :p1)) OR ((`aa` = :p0) AND (`bb` = :p1) AND (`cc` > :p2))"
        );
    }

    #[test]
    fn test_mysql_pk_catalog_nullable_metadata() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType as MySqlColumnType;
        use mysql_async::{Column, Value};

        use crate::parser::mysql_new_row;

        let decode = |values: Vec<Value>| {
            let columns = (0..values.len())
                .map(|_| Column::new(MySqlColumnType::MYSQL_TYPE_VAR_STRING))
                .collect::<Vec<_>>();
            MysqlExternalTableReader::decode_pk_info(mysql_new_row(values, Arc::from(columns)))
        };
        for key_type in [
            "int",
            "bigint unsigned",
            "timestamp",
            "datetime",
            "varbinary(16)",
        ] {
            let info = decode(vec![
                Value::from("id"),
                Value::from(key_type),
                Value::NULL,
                Value::NULL,
            ])
            .unwrap();
            assert_eq!(info.column_name, "id");
            assert!(info.text_ordering.is_none());
            MysqlExternalTableReader::validate_pk_ordering(&[info], false).unwrap();
        }
        for (collation, accepted) in [("utf8mb4_0900_bin", true), ("utf8mb4_0900_ai_ci", false)] {
            let info = decode(vec![
                Value::from("id"),
                Value::from("varchar(40)"),
                Value::from("utf8mb4"),
                Value::from(collation),
            ])
            .unwrap();
            let ordering = info.text_ordering.as_ref().unwrap();
            assert_eq!(ordering.character_set_name, "utf8mb4");
            assert_eq!(ordering.collation_name, collation);
            assert_eq!(
                MysqlExternalTableReader::validate_pk_ordering(&[info], false).is_ok(),
                accepted
            );
        }
        for (charset, collation) in [
            (Value::from("utf8mb4"), Value::NULL),
            (Value::NULL, Value::from("utf8mb4_0900_bin")),
        ] {
            assert!(
                decode(vec![
                    Value::from("id"),
                    Value::from("varchar(40)"),
                    charset,
                    collation,
                ])
                .is_err()
            );
        }
        // Malformed required fields return an error rather than aborting the executor.
        assert!(
            decode(vec![
                Value::NULL,
                Value::from("int"),
                Value::NULL,
                Value::NULL
            ])
            .is_err()
        );
        assert!(decode(vec![Value::from("id")]).is_err());
    }

    #[test]
    fn test_mysql_text_pk_ordering_checks_charset_collation_and_padding() {
        let varchar = ColumnType::Varchar(Default::default());
        for (charset, collation, is_mariadb, accepted) in [
            ("utf8mb4", "utf8mb4_0900_bin", false, true),
            ("utf8mb4", "utf8mb4_nopad_bin", true, true),
            ("utf8mb4", "utf8mb4_0900_ai_ci", false, false),
            ("utf8mb4", "utf8mb4_bin", false, false),
            ("utf8mb4", "utf8mb4_0900_bin", true, false),
            ("latin1", "latin1_bin", false, false),
        ] {
            let ordering = MySqlTextOrdering {
                character_set_name: charset.into(),
                collation_name: collation.into(),
            };
            assert_eq!(
                MysqlExternalTableReader::unsupported_pk_ordering_reason(
                    &varchar,
                    Some(&ordering),
                    is_mariadb,
                )
                .is_none(),
                accepted,
                "{charset}/{collation}/mariadb={is_mariadb}",
            );
        }
        assert!(
            MysqlExternalTableReader::unsupported_pk_ordering_reason(&varchar, None, false,)
                .is_some()
        );
        assert!(
            MysqlExternalTableReader::unsupported_pk_ordering_reason(
                &ColumnType::Enum(Default::default()),
                None,
                false,
            )
            .is_some()
        );
        for column_type in [
            ColumnType::Int(Default::default()),
            ColumnType::Varbinary(Default::default()),
        ] {
            assert!(MysqlExternalTableReader::unsupported_pk_ordering_reason(
                &column_type, None, false,
            ).is_none());
        }
    }

    #[test]
    fn test_mysql_binlog_offset() {
        let off0_str = r#"{ "sourcePartition": { "server": "test" }, "sourceOffset": { "ts_sec": 1670876905, "file": "binlog.000001", "pos": 105622, "snapshot": true }, "isHeartbeat": false }"#;
        let off1_str = r#"{ "sourcePartition": { "server": "test" }, "sourceOffset": { "ts_sec": 1670876905, "file": "binlog.000007", "pos": 1062363217, "snapshot": true }, "isHeartbeat": false }"#;
        let off2_str = r#"{ "sourcePartition": { "server": "test" }, "sourceOffset": { "ts_sec": 1670876905, "file": "binlog.000007", "pos": 659687560, "snapshot": true }, "isHeartbeat": false }"#;
        let off3_str = r#"{ "sourcePartition": { "server": "test" }, "sourceOffset": { "ts_sec": 1670876905, "file": "binlog.000008", "pos": 7665875, "snapshot": true }, "isHeartbeat": false }"#;
        let off4_str = r#"{ "sourcePartition": { "server": "test" }, "sourceOffset": { "ts_sec": 1670876905, "file": "binlog.000008", "pos": 7665875, "snapshot": true }, "isHeartbeat": false }"#;

        let off0 = CdcOffset::Mysql(MysqlOffset::parse_debezium_offset(off0_str).unwrap());
        let off1 = CdcOffset::Mysql(MysqlOffset::parse_debezium_offset(off1_str).unwrap());
        let off2 = CdcOffset::Mysql(MysqlOffset::parse_debezium_offset(off2_str).unwrap());
        let off3 = CdcOffset::Mysql(MysqlOffset::parse_debezium_offset(off3_str).unwrap());
        let off4 = CdcOffset::Mysql(MysqlOffset::parse_debezium_offset(off4_str).unwrap());

        assert!(off0 <= off1);
        assert!(off1 > off2);
        assert!(off2 < off3);
        assert_eq!(off3, off4);
    }

    // manual test case
    #[ignore]
    #[tokio::test]
    async fn test_mysql_table_reader() {
        let columns = [
            ColumnDesc::named("v1", ColumnId::new(1), DataType::Int32),
            ColumnDesc::named("v2", ColumnId::new(2), DataType::Decimal),
            ColumnDesc::named("v3", ColumnId::new(3), DataType::Varchar),
            ColumnDesc::named("v4", ColumnId::new(4), DataType::Date),
        ];
        let rw_schema = Schema {
            fields: columns.iter().map(Field::from).collect(),
        };
        let props: HashMap<String, String> = convert_args!(hashmap!(
                "hostname" => "localhost",
                "port" => "8306",
                "username" => "root",
                "password" => "123456",
                "database.name" => "mytest",
                "table.name" => "t1"));

        let config =
            serde_json::from_value::<ExternalTableConfig>(serde_json::to_value(props).unwrap())
                .unwrap();
        let reader = MysqlExternalTableReader::new(config, rw_schema, vec![0])
            .await
            .unwrap();
        let offset = reader.current_cdc_offset().await.unwrap();
        println!("BinlogOffset: {:?}", offset);

        let off0_str = r#"{ "sourcePartition": { "server": "test" }, "sourceOffset": { "ts_sec": 1670876905, "file": "binlog.000001", "pos": 105622, "snapshot": true }, "isHeartbeat": false }"#;
        let parser = MysqlExternalTableReader::get_cdc_offset_parser();
        println!("parsed offset: {:?}", parser(off0_str).unwrap());
        let table_name = SchemaTableName {
            schema_name: "mytest".to_owned(),
            table_name: "t1".to_owned(),
        };

        let stream = reader.snapshot_read(table_name, None, vec!["v1".to_owned()], 1000);
        pin_mut!(stream);
        #[for_await]
        for row in stream {
            println!("OwnedRow: {:?}", row);
        }
    }
}
