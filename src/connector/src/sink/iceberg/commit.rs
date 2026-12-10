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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{DataFile, Operation, SerializedDataFile, TableMetadata, Type};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, FastAppendAction, Transaction};
use iceberg::{Catalog, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use itertools::Itertools;
use risingwave_common::array::arrow::arrow_schema_iceberg::{
    DataType as ArrowDataType, Field as ArrowField, Fields as ArrowFields,
};
use risingwave_common::array::arrow::{IcebergArrowConvert, IcebergCreateTableArrowConvert};
use risingwave_common::bail;
use risingwave_common::catalog::{Field, RISINGWAVE_ICEBERG_COMMIT_EPOCH, Schema as RwSchema};
use risingwave_common::error::IcebergError;
use risingwave_pb::connector_service::SinkMetadata;
use risingwave_pb::connector_service::sink_metadata::Metadata::Serialized;
use risingwave_pb::connector_service::sink_metadata::SerializedMetadata;
use risingwave_pb::stream_plan::PbSinkSchemaChange;
use serde::{Deserialize, Serialize};
use serde_json::from_value;
use thiserror_ext::AsReport;
use tokio::sync::mpsc::UnboundedSender;
use tracing::warn;

use super::commit_retry::{self, CommitError, CommitRetryLogContext};
use super::create_table::try_matches_arrow_schema;
use super::{GLOBAL_SINK_METRICS, IcebergConfig, SinkError, commit_branch, resolve_partition_type};
use crate::connector_common::{
    IcebergCatalogKind, IcebergCatalogRuntime, IcebergCommittedSnapshot,
    IcebergSinkCompactionUpdate,
};
use crate::sink::catalog::SinkId;
use crate::sink::{Result, SinglePhaseCommitCoordinator, SinkParam, TwoPhaseCommitCoordinator};

/// Check if the specified columns already exist in the iceberg table's current schema.
/// This is used to determine if schema change has already been applied.
pub fn check_schema_change_applied(
    table: &Table,
    schema_change: &PbSinkSchemaChange,
) -> Result<bool> {
    check_schema_change_applied_to_metadata(table.metadata(), schema_change)
}

fn check_schema_change_applied_to_metadata(
    metadata: &TableMetadata,
    schema_change: &PbSinkSchemaChange,
) -> Result<bool> {
    let current_schema = metadata.current_schema();
    let current_arrow_schema = schema_to_arrow_schema(current_schema.as_ref())
        .context("Failed to convert schema")
        .map_err(SinkError::Iceberg)?;

    let iceberg_arrow_convert = IcebergArrowConvert;

    let schema_matches = |expected: &[ArrowField]| {
        schema_contains_same_fields(current_arrow_schema.fields(), expected)
    };

    let original_arrow_fields: Vec<ArrowField> = schema_change
        .original_schema
        .iter()
        .map(|pb_field| {
            let field = Field::from(pb_field);
            iceberg_arrow_convert
                .to_arrow_field(&field.name, &field.data_type)
                .context("Failed to convert field to arrow")
                .map_err(SinkError::Iceberg)
        })
        .collect::<Result<_>>()?;

    // If current schema equals original_schema, then schema change is NOT applied.
    if schema_matches(&original_arrow_fields) {
        tracing::debug!(
            "Current iceberg schema matches original_schema ({} columns); schema change not applied",
            original_arrow_fields.len()
        );
        return Ok(false);
    }

    let expected_after_change = match schema_change.op.as_ref() {
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::AddColumns(add_columns_op)) => {
            let add_arrow_fields: Vec<ArrowField> = add_columns_op
                .fields
                .iter()
                .map(|pb_field| {
                    let field = Field::from(pb_field);
                    iceberg_arrow_convert
                        .to_arrow_field(&field.name, &field.data_type)
                        .context("Failed to convert field to arrow")
                        .map_err(SinkError::Iceberg)
                })
                .collect::<Result<_>>()?;

            let mut expected_after_change = original_arrow_fields;
            expected_after_change.extend(add_arrow_fields);
            expected_after_change
        }
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::DropColumns(drop_columns_op)) => {
            original_arrow_fields
                .into_iter()
                .filter(|field| {
                    !drop_columns_op
                        .column_names
                        .iter()
                        .any(|name| name == field.name())
                })
                .collect_vec()
        }
        _ => {
            return Err(SinkError::Iceberg(anyhow!(
                "Unsupported sink schema change op in iceberg sink: {:?}",
                schema_change.op
            )));
        }
    };

    // If current schema equals the changed schema, then schema change is applied.
    if schema_matches(&expected_after_change) {
        tracing::debug!(
            "Current iceberg schema matches changed schema ({} columns); schema change already applied",
            expected_after_change.len()
        );
        return Ok(true);
    }

    Err(SinkError::Iceberg(anyhow!(
        "Current iceberg schema does not match either original_schema ({} cols) or changed schema; cannot determine whether schema change is applied",
        schema_change.original_schema.len()
    )))
}

/// Commit schema changes (e.g., add columns) to the iceberg table.
/// This function uses Transaction API to atomically update the table schema
/// with optimistic locking to prevent concurrent conflicts.
async fn commit_schema_change_impl(
    table: &Table,
    catalog: &dyn Catalog,
    schema_change: &PbSinkSchemaChange,
) -> Result<Table> {
    let updated_table = build_schema_change_transaction(table, schema_change)?
        .commit(catalog)
        .await
        .context("Failed to commit table schema change")
        .map_err(SinkError::Iceberg)?;
    Ok(updated_table)
}

fn build_schema_change_transaction(
    table: &Table,
    schema_change: &PbSinkSchemaChange,
) -> Result<Transaction> {
    // Step 1: Build new fields to add
    let mut new_fields = Vec::new();
    let mut drop_column_names = Vec::new();
    match schema_change.op.as_ref() {
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::AddColumns(add_columns_op)) => {
            let add_columns = add_columns_op.fields.iter().map(Field::from).collect_vec();
            for field in &add_columns {
                let iceberg_type = schema_change_column_type(field)?;
                new_fields.push(AddColumn::optional(&field.name, iceberg_type));
                tracing::info!("Prepared field '{}' for schema change", field.name);
            }
        }
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::DropColumns(drop_columns_op)) => {
            drop_column_names = drop_columns_op.column_names.clone();
        }
        _ => {
            return Err(SinkError::Iceberg(anyhow!(
                "Unsupported sink schema change op in iceberg sink: {:?}",
                schema_change.op
            )));
        }
    }

    let txn = Transaction::new(table);
    let mut action = txn.update_schema();
    for field in new_fields {
        action = action.add_column(field);
    }
    for column_name in &drop_column_names {
        action = action.delete_column(column_name);
    }

    action
        .apply(txn)
        .context("Failed to apply schema update action")
        .map_err(SinkError::Iceberg)
}

fn schema_change_column_type(field: &Field) -> Result<Type> {
    let arrow_field = IcebergCreateTableArrowConvert::default()
        .to_arrow_field(&field.name, &field.data_type)
        .with_context(|| format!("Failed to convert field '{}' to arrow", field.name))
        .map_err(SinkError::Iceberg)?;
    iceberg::arrow::arrow_type_to_type(arrow_field.data_type()).map_err(|err| {
        SinkError::Iceberg(anyhow!(err).context("Failed to convert Arrow type to Iceberg type"))
    })
}

/// The writer and [`check_schema_change_applied`] map RisingWave types with
/// [`IcebergArrowConvert`], while a new column gets its Iceberg type from
/// [`IcebergCreateTableArrowConvert`]. Reject types on which the two disagree (e.g. `rw_int256`,
/// which would be created as `string`), because after the commit the writer could not accept the
/// table schema and recovery could not tell that the change is applied.
fn ensure_added_column_type_is_writable(field: &Field, iceberg_type: &Type) -> Result<()> {
    let expected = IcebergArrowConvert
        .to_arrow_field(&field.name, &field.data_type)
        .with_context(|| format!("Failed to convert field '{}' to arrow", field.name))
        .map_err(SinkError::Iceberg)?;
    let committed = iceberg::arrow::type_to_arrow_type(iceberg_type)
        .with_context(|| format!("Failed to convert Iceberg type of field '{}'", field.name))
        .map_err(SinkError::Iceberg)?;
    if !arrow_data_type_compatible(&committed, expected.data_type()) {
        return Err(SinkError::Config(anyhow!(
            "cannot add column `{}` of type {} to an Iceberg table: the type is not supported",
            field.name,
            field.data_type
        )));
    }
    Ok(())
}

/// Validate, without changing the external table, that a schema change can be committed to the
/// Iceberg table and that the result is usable by the writer and recognizable by recovery.
pub async fn validate_iceberg_schema_change(
    config: &IcebergConfig,
    table: &Table,
    change: &PbSinkSchemaChange,
) -> Result<()> {
    let native_rest_catalog = matches!(
        config.catalog_kind()?,
        IcebergCatalogKind::Rest(IcebergCatalogRuntime::NativeRust)
    );
    validate_schema_change_on_table(table, change, native_rest_catalog).await
}

async fn validate_schema_change_on_table(
    table: &Table,
    change: &PbSinkSchemaChange,
    native_rest_catalog: bool,
) -> Result<()> {
    if check_schema_change_applied(table, change)? {
        return Ok(());
    }
    use iceberg::metadata_columns::{
        RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_ROW_ID,
    };
    use risingwave_pb::stream_plan::sink_schema_change::Op;

    let metadata = table.metadata();
    let schema = metadata.current_schema();
    match &change.op {
        Some(Op::AddColumns(add)) => {
            let mut names = HashSet::new();
            for pb_field in &add.fields {
                let field = Field::from(pb_field);
                if !names.insert(&pb_field.name) {
                    return Err(SinkError::Config(anyhow!(
                        "cannot add duplicate column `{}` to an Iceberg table",
                        field.name
                    )));
                }
                if metadata.format_version() >= iceberg::spec::FormatVersion::V3
                    && [
                        RESERVED_COL_NAME_ROW_ID,
                        RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
                    ]
                    .contains(&field.name.as_str())
                {
                    return Err(SinkError::Config(anyhow!(
                        "cannot add Iceberg V3 column `{}`: name is reserved for row lineage metadata",
                        field.name
                    )));
                }
                ensure_added_column_type_is_writable(&field, &schema_change_column_type(&field)?)?;
            }
        }
        Some(Op::DropColumns(drop)) => {
            for name in &drop.column_names {
                if let Some(field) = schema.field_by_name(name)
                    && (metadata
                        .default_partition_spec()
                        .fields()
                        .iter()
                        .any(|f| f.source_id == field.id)
                        || metadata
                            .default_sort_order()
                            .fields
                            .iter()
                            .any(|f| f.source_id == field.id))
                {
                    return Err(SinkError::Config(anyhow!(
                        "cannot drop Iceberg partition or sort column `{name}`"
                    )));
                }
            }
        }
        _ => {}
    }

    // `ApplyTransactionAction::apply` only queues the action; the schema update is validated
    // when the transaction is committed. Commit it to a catalog that keeps the result in memory.
    let dry_run = DryRunCatalog::new(table.clone());
    build_schema_change_transaction(table, change)?
        .commit(&dry_run)
        .await
        .map_err(|err| {
            SinkError::Config(anyhow!(err).context("Iceberg table cannot apply the schema change"))
        })?;
    let new_metadata = dry_run.take_committed_metadata()?;

    if !check_schema_change_applied_to_metadata(&new_metadata, change)? {
        return Err(SinkError::Iceberg(anyhow!(
            "Iceberg schema change has no effect on the table schema"
        )));
    }

    // iceberg-rust always sends `AddSchema` + `SetCurrentSchema(-1)`. A REST server with Java
    // Iceberg semantics reuses an identical historical schema without marking it as last added,
    // so it rejects `SetCurrentSchema(-1)`. The JNI REST catalog rewrites such requests to select
    // the existing schema ID, but the native REST client cannot.
    let new_schema_id = new_metadata.current_schema_id();
    if native_rest_catalog && metadata.schema_by_id(new_schema_id).is_some() {
        return Err(SinkError::Config(anyhow!(
            "the Iceberg schema after this change equals the historical schema {new_schema_id}; \
             switching back to a historical schema is not supported by the native REST catalog \
             (`catalog.type = 'rest_rust'`, or `'rest'` with vended credentials)"
        )));
    }
    Ok(())
}

/// A catalog that serves a single table and keeps the metadata of a commit in memory instead of
/// persisting it, so a transaction can be validated by the same code path as a real commit.
#[derive(Debug)]
struct DryRunCatalog {
    table: Table,
    committed_metadata: std::sync::Mutex<Option<TableMetadata>>,
}

impl DryRunCatalog {
    fn new(table: Table) -> Self {
        Self {
            table,
            committed_metadata: Default::default(),
        }
    }

    fn take_committed_metadata(&self) -> Result<TableMetadata> {
        self.committed_metadata
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| SinkError::Iceberg(anyhow!("dry-run Iceberg commit produced no change")))
    }

    // `Catalog` methods must return `iceberg::Error`.
    #[expect(clippy::disallowed_types)]
    fn unsupported<T>() -> iceberg::Result<T> {
        Err(iceberg::Error::new(
            iceberg::ErrorKind::FeatureUnsupported,
            "dry-run catalog only supports loading and updating its table",
        ))
    }
}

#[async_trait]
impl Catalog for DryRunCatalog {
    async fn list_namespaces(
        &self,
        _parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        Self::unsupported()
    }

    async fn create_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        Self::unsupported()
    }

    async fn get_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        Self::unsupported()
    }

    async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        Self::unsupported()
    }

    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        Self::unsupported()
    }

    async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
        Self::unsupported()
    }

    async fn list_tables(&self, _namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        Self::unsupported()
    }

    async fn create_table(
        &self,
        _namespace: &NamespaceIdent,
        _creation: TableCreation,
    ) -> iceberg::Result<Table> {
        Self::unsupported()
    }

    async fn load_table(&self, _table: &TableIdent) -> iceberg::Result<Table> {
        Ok(self.table.clone())
    }

    async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
        Self::unsupported()
    }

    async fn purge_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
        Self::unsupported()
    }

    async fn table_exists(&self, _table: &TableIdent) -> iceberg::Result<bool> {
        Self::unsupported()
    }

    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
        Self::unsupported()
    }

    async fn register_table(
        &self,
        _table: &TableIdent,
        _metadata_location: String,
    ) -> iceberg::Result<Table> {
        Self::unsupported()
    }

    async fn update_table(&self, mut commit: TableCommit) -> iceberg::Result<Table> {
        for requirement in commit.take_requirements() {
            requirement.check(Some(self.table.metadata()))?;
        }
        let mut builder = self.table.metadata().clone().into_builder(None);
        for update in commit.take_updates() {
            builder = update.apply(builder)?;
        }
        *self.committed_metadata.lock().unwrap() = Some(builder.build()?.metadata);
        Ok(self.table.clone())
    }
}

/// Apply a durably recorded schema change, including retries after an uncertain commit.
pub async fn apply_iceberg_schema_change(
    catalog: &dyn Catalog,
    table: &Table,
    schema_change: &PbSinkSchemaChange,
) -> Result<Table> {
    let table = catalog
        .load_table(table.identifier())
        .await
        .context("reload Iceberg table before schema change")
        .map_err(SinkError::Iceberg)?;
    if check_schema_change_applied(&table, schema_change)? {
        return Ok(table);
    }
    commit_schema_change_impl(&table, catalog, schema_change).await
}

const SCHEMA_ID: &str = "schema_id";
const PARTITION_SPEC_ID: &str = "partition_spec_id";
const DATA_FILES: &str = "data_files";

#[derive(Default, Clone)]
pub struct IcebergCommitResult {
    pub schema_id: i32,
    pub partition_spec_id: i32,
    pub data_files: Vec<SerializedDataFile>,
}

impl IcebergCommitResult {
    pub fn try_from(value: &SinkMetadata) -> Result<Self> {
        let Some(Serialized(value)) = &value.metadata else {
            bail!("Can't create iceberg sink write result from empty data!");
        };

        Self::try_from_serialized_bytes(&value.metadata)
    }

    pub fn try_from_serialized_bytes(value: &[u8]) -> Result<Self> {
        let mut values = if let serde_json::Value::Object(value) =
            serde_json::from_slice::<serde_json::Value>(value)
                .context("Can't parse iceberg sink metadata")?
        {
            value
        } else {
            bail!("iceberg sink metadata should be an object");
        };

        let schema_id;
        if let Some(serde_json::Value::Number(value)) = values.remove(SCHEMA_ID) {
            schema_id = value
                .as_u64()
                .ok_or_else(|| anyhow!("schema_id should be a u64"))?;
        } else {
            bail!("iceberg sink metadata should have schema_id");
        }

        let partition_spec_id;
        if let Some(serde_json::Value::Number(value)) = values.remove(PARTITION_SPEC_ID) {
            partition_spec_id = value
                .as_u64()
                .ok_or_else(|| anyhow!("partition_spec_id should be a u64"))?;
        } else {
            bail!("iceberg sink metadata should have partition_spec_id");
        }

        let data_files: Vec<SerializedDataFile>;
        if let serde_json::Value::Array(values) = values
            .remove(DATA_FILES)
            .ok_or_else(|| anyhow!("iceberg sink metadata should have data_files object"))?
        {
            data_files = values
                .into_iter()
                .map(from_value::<SerializedDataFile>)
                .collect::<std::result::Result<_, _>>()
                .unwrap();
        } else {
            bail!("iceberg sink metadata should have data_files object");
        }

        Ok(Self {
            schema_id: schema_id as i32,
            partition_spec_id: partition_spec_id as i32,
            data_files,
        })
    }
}

impl<'a> TryFrom<&'a IcebergCommitResult> for SinkMetadata {
    type Error = SinkError;

    fn try_from(value: &'a IcebergCommitResult) -> std::result::Result<SinkMetadata, Self::Error> {
        let bytes = <Vec<u8>>::try_from(value)?;
        Ok(SinkMetadata {
            metadata: Some(Serialized(SerializedMetadata { metadata: bytes })),
        })
    }
}

impl<'a> TryFrom<&'a IcebergCommitResult> for Vec<u8> {
    type Error = SinkError;

    fn try_from(value: &'a IcebergCommitResult) -> std::result::Result<Vec<u8>, Self::Error> {
        let json_data_files = serde_json::Value::Array(
            value
                .data_files
                .iter()
                .map(serde_json::to_value)
                .collect::<std::result::Result<Vec<serde_json::Value>, _>>()
                .context("Can't serialize data files to json")?,
        );
        let json_value = serde_json::Value::Object(
            vec![
                (
                    SCHEMA_ID.to_owned(),
                    serde_json::Value::Number(value.schema_id.into()),
                ),
                (
                    PARTITION_SPEC_ID.to_owned(),
                    serde_json::Value::Number(value.partition_spec_id.into()),
                ),
                (DATA_FILES.to_owned(), json_data_files),
            ]
            .into_iter()
            .collect(),
        );
        Ok(serde_json::to_vec(&json_value).context("Can't serialize iceberg sink metadata")?)
    }
}

#[derive(Default, Clone, Serialize, Deserialize)]
pub struct IcebergPositionDeleteCommitResult {
    pub schema_id: i32,
    pub partition_spec_id: i32,
    pub delete_files: Vec<SerializedDataFile>,
    pub overwrite_files: Vec<SerializedDataFile>,
}

impl<'a> TryFrom<&'a SinkMetadata> for IcebergPositionDeleteCommitResult {
    type Error = SinkError;

    fn try_from(value: &'a SinkMetadata) -> Result<Self> {
        let Some(Serialized(value)) = &value.metadata else {
            bail!("Can't create iceberg dv merger commit result from empty data!");
        };
        let value = serde_json::from_slice(&value.metadata)
            .context("Can't deserialize iceberg dv merger commit result from metadata")?;
        Ok(value)
    }
}

impl<'a> TryFrom<&'a IcebergPositionDeleteCommitResult> for SinkMetadata {
    type Error = SinkError;

    fn try_from(value: &'a IcebergPositionDeleteCommitResult) -> Result<SinkMetadata> {
        let bytes = serde_json::to_vec(value)
            .context("Can't serialize iceberg dv merger commit result to metadata")?;
        Ok(SinkMetadata {
            metadata: Some(Serialized(SerializedMetadata { metadata: bytes })),
        })
    }
}

fn arrow_data_type_compatible(current: &ArrowDataType, expected: &ArrowDataType) -> bool {
    use ArrowDataType::*;

    match (current, expected) {
        // RW Decimal has no precision/scale. Sink creation already accepts any
        // table Decimal128 precision/scale, while expected schemas here are
        // generated from RW columns using the same canonical mapping. Ignoring
        // both values prevents false schema-state ambiguity and cannot mask an
        // auto schema change, which only supports add/drop columns.
        (Decimal128(_, _), Decimal128(_, _)) => true,
        (Binary, LargeBinary) | (LargeBinary, Binary) => true,
        (List(current_field), List(expected_field)) => {
            arrow_data_type_compatible(current_field.data_type(), expected_field.data_type())
        }
        (Map(current_field, current_sorted), Map(expected_field, expected_sorted)) => {
            current_sorted == expected_sorted
                && arrow_data_type_compatible(current_field.data_type(), expected_field.data_type())
        }
        (Struct(current_fields), Struct(expected_fields)) => {
            let expected_fields = expected_fields
                .iter()
                .map(|field| field.as_ref().clone())
                .collect_vec();
            schema_contains_same_fields(current_fields, &expected_fields)
        }
        _ => current == expected,
    }
}

fn schema_contains_same_fields(current: &ArrowFields, expected: &[ArrowField]) -> bool {
    if current.len() != expected.len() {
        return false;
    }

    let mut unmatched_current = current.iter().collect_vec();
    expected.iter().all(|expected_field| {
        let Some(pos) = unmatched_current.iter().position(|current_field| {
            current_field.name() == expected_field.name()
                && arrow_data_type_compatible(current_field.data_type(), expected_field.data_type())
        }) else {
            return false;
        };
        unmatched_current.swap_remove(pos);
        true
    })
}

pub struct IcebergSinkCommitter {
    pub(super) catalog: Arc<dyn Catalog>,
    pub(super) table: Table,
    pub last_commit_epoch: u64,
    pub(crate) sink_id: SinkId,
    pub(crate) config: IcebergConfig,
    pub(crate) param: SinkParam,
    pub(super) commit_retry_num: u32,
    pub(crate) iceberg_compact_stat_sender: Option<UnboundedSender<IcebergSinkCompactionUpdate>>,
}

impl IcebergSinkCommitter {
    fn latest_observed_snapshot(&self) -> Option<IcebergCommittedSnapshot> {
        let branch = commit_branch(self.config.r#type.as_str(), self.config.write_mode);
        IcebergCommittedSnapshot::from_branch_head(self.table.metadata(), &branch)
    }

    fn notify_iceberg_compaction_scheduler(&self, force_compaction: bool) {
        let Some(iceberg_compact_stat_sender) = &self.iceberg_compact_stat_sender else {
            return;
        };
        let branch = commit_branch(self.config.r#type.as_str(), self.config.write_mode);

        let Some(observed_snapshot) = self.latest_observed_snapshot() else {
            warn!(
                iceberg_component = "sink_committer",
                iceberg_operation = "notify_compaction",
                sink_id = %self.sink_id,
                sink_name = %self.param.sink_name,
                table = %self.table.identifier(),
                branch = %branch,
                force_compaction,
                "iceberg_sink_compaction_update_skipped",
            );
            return;
        };

        let observed_snapshot_id = observed_snapshot.snapshot_id;
        let observed_snapshot_timestamp_ms = observed_snapshot.timestamp_ms;
        let observed_snapshot_branch = observed_snapshot.branch.clone();

        if iceberg_compact_stat_sender
            .send(IcebergSinkCompactionUpdate {
                sink_id: self.sink_id,
                force_compaction,
                has_new_data: true,
                observed_snapshot,
            })
            .is_err()
        {
            warn!(
                iceberg_component = "sink_committer",
                iceberg_operation = "notify_compaction",
                sink_id = %self.sink_id,
                sink_name = %self.param.sink_name,
                table = %self.table.identifier(),
                force_compaction,
                observed_snapshot_id,
                observed_snapshot_timestamp_ms,
                observed_snapshot_branch = %observed_snapshot_branch,
                "iceberg_sink_compaction_update_send_failed",
            );
        }
    }
}

#[async_trait]
impl SinglePhaseCommitCoordinator for IcebergSinkCommitter {
    async fn check_schema_change(&mut self, schema_change: &PbSinkSchemaChange) -> Result<()> {
        self.check_schema_change_impl(schema_change).await
    }

    async fn init(&mut self) -> Result<()> {
        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "init",
            sink_id = %self.param.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            "iceberg_sink_committer_initialized",
        );

        Ok(())
    }

    async fn commit_data(&mut self, epoch: u64, metadata: Vec<SinkMetadata>) -> Result<()> {
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "direct_commit",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            epoch,
            metadata_count = metadata.len(),
            "iceberg_sink_commit_started",
        );

        if metadata.is_empty() {
            tracing::debug!(
                iceberg_component = "sink_committer",
                iceberg_operation = "direct_commit",
                sink_id = %self.sink_id,
                table = %self.table.identifier(),
                epoch,
                "iceberg_sink_commit_skipped_empty_metadata",
            );
            return Ok(());
        }

        // Commit data if present
        if let Some((write_results, snapshot_id)) = self.pre_commit_inner(epoch, metadata)? {
            self.commit_data_impl(epoch, write_results, snapshot_id)
                .await?;
        }

        Ok(())
    }

    async fn commit_schema_change(
        &mut self,
        epoch: u64,
        schema_change: PbSinkSchemaChange,
    ) -> Result<()> {
        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "schema_change",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            epoch,
            schema_change = ?schema_change,
            "iceberg_sink_schema_change_commit_started",
        );
        self.commit_schema_change_impl(schema_change).await?;
        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "schema_change",
            sink_id = %self.sink_id,
            table = %self.table.identifier(),
            epoch,
            "iceberg_sink_schema_change_commit_succeeded",
        );

        Ok(())
    }
}

#[async_trait]
impl TwoPhaseCommitCoordinator for IcebergSinkCommitter {
    async fn check_schema_change(&mut self, schema_change: &PbSinkSchemaChange) -> Result<()> {
        self.check_schema_change_impl(schema_change).await
    }

    async fn init(&mut self) -> Result<()> {
        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "init",
            sink_id = %self.param.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            "iceberg_sink_committer_initialized",
        );

        Ok(())
    }

    async fn pre_commit(
        &mut self,
        epoch: u64,
        metadata: Vec<SinkMetadata>,
        _schema_change: Option<PbSinkSchemaChange>,
    ) -> Result<Option<Vec<u8>>> {
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "pre_commit",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            epoch,
            metadata_count = metadata.len(),
            "iceberg_sink_pre_commit_started",
        );

        let (write_results, snapshot_id) = match self.pre_commit_inner(epoch, metadata)? {
            Some((write_results, snapshot_id)) => (write_results, snapshot_id),
            None => {
                tracing::debug!(
                    iceberg_component = "sink_committer",
                    iceberg_operation = "pre_commit",
                    sink_id = %self.sink_id,
                    table = %self.table.identifier(),
                    epoch,
                    "iceberg_sink_pre_commit_skipped_no_data",
                );
                return Ok(None);
            }
        };

        let mut write_results_bytes = Vec::new();
        for each_parallelism_write_result in write_results {
            let each_parallelism_write_result_bytes =
                <Vec<u8>>::try_from(&each_parallelism_write_result)?;
            write_results_bytes.push(each_parallelism_write_result_bytes);
        }

        let snapshot_id_bytes: Vec<u8> = snapshot_id.to_le_bytes().to_vec();
        write_results_bytes.push(snapshot_id_bytes);

        let pre_commit_metadata_bytes: Vec<u8> = serialize_metadata(write_results_bytes);
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "pre_commit",
            sink_id = %self.sink_id,
            table = %self.table.identifier(),
            epoch,
            snapshot_id,
            pre_commit_metadata_bytes = pre_commit_metadata_bytes.len(),
            "iceberg_sink_pre_commit_metadata_encoded",
        );
        Ok(Some(pre_commit_metadata_bytes))
    }

    async fn commit_data(&mut self, epoch: u64, commit_metadata: Vec<u8>) -> Result<()> {
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "commit",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            epoch,
            commit_metadata_bytes = commit_metadata.len(),
            "iceberg_sink_commit_started",
        );

        if commit_metadata.is_empty() {
            tracing::debug!(
                iceberg_component = "sink_committer",
                iceberg_operation = "commit",
                sink_id = %self.sink_id,
                table = %self.table.identifier(),
                epoch,
                "iceberg_sink_commit_skipped_empty_metadata",
            );
            return Ok(());
        }

        // Deserialize commit metadata
        let mut payload = deserialize_metadata(commit_metadata);
        if payload.is_empty() {
            return Err(SinkError::Iceberg(anyhow!(
                "Invalid commit metadata: empty payload"
            )));
        }

        // Last element is snapshot_id
        let snapshot_id_bytes = payload.pop().ok_or_else(|| {
            SinkError::Iceberg(anyhow!("Invalid commit metadata: missing snapshot_id"))
        })?;
        let snapshot_id = i64::from_le_bytes(
            snapshot_id_bytes
                .try_into()
                .map_err(|_| SinkError::Iceberg(anyhow!("Invalid snapshot id bytes")))?,
        );

        // Remaining elements are write_results
        let write_results = payload
            .into_iter()
            .map(|p| IcebergCommitResult::try_from_serialized_bytes(&p))
            .collect::<Result<Vec<_>>>()?;

        let snapshot_committed = self.is_snapshot_id_in_iceberg(snapshot_id).await?;

        if snapshot_committed {
            tracing::info!(
                iceberg_component = "sink_committer",
                iceberg_operation = "commit",
                sink_id = %self.sink_id,
                sink_name = %self.param.sink_name,
                table = %self.table.identifier(),
                epoch,
                snapshot_id,
                "iceberg_sink_commit_skipped_snapshot_already_committed",
            );
            return Ok(());
        }

        self.commit_data_impl(epoch, write_results, snapshot_id)
            .await
    }

    async fn commit_schema_change(
        &mut self,
        epoch: u64,
        schema_change: PbSinkSchemaChange,
    ) -> Result<()> {
        let schema_updated = check_schema_change_applied(&self.table, &schema_change)?;
        if schema_updated {
            tracing::info!(
                iceberg_component = "sink_committer",
                iceberg_operation = "schema_change",
                sink_id = %self.sink_id,
                table = %self.table.identifier(),
                epoch,
                "iceberg_sink_schema_change_skipped_already_applied",
            );
            return Ok(());
        }

        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "schema_change",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            epoch,
            schema_change = ?schema_change,
            "iceberg_sink_schema_change_commit_started",
        );
        self.commit_schema_change_impl(schema_change).await?;
        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "schema_change",
            sink_id = %self.sink_id,
            table = %self.table.identifier(),
            epoch,
            "iceberg_sink_schema_change_commit_succeeded",
        );

        Ok(())
    }

    async fn abort(&mut self, epoch: u64, _commit_metadata: Vec<u8>) {
        // TODO: Files that have been written but not committed should be deleted.
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "abort",
            sink_id = %self.sink_id,
            table = %self.table.identifier(),
            epoch,
            "iceberg_sink_commit_abort_unimplemented",
        );
    }
}

/// Methods Required to Achieve Exactly Once Semantics
impl IcebergSinkCommitter {
    fn pre_commit_inner(
        &mut self,
        epoch: u64,
        metadata: Vec<SinkMetadata>,
    ) -> Result<Option<(Vec<IcebergCommitResult>, i64)>> {
        let write_results: Vec<IcebergCommitResult> = metadata
            .iter()
            .map(IcebergCommitResult::try_from)
            .collect::<Result<Vec<IcebergCommitResult>>>()?;
        let data_file_count: usize = write_results.iter().map(|r| r.data_files.len()).sum();
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "pre_commit",
            sink_id = %self.sink_id,
            table = %self.table.identifier(),
            epoch,
            writer_result_count = write_results.len(),
            data_file_count,
            "iceberg_sink_pre_commit_metadata_decoded",
        );

        // Skip if no data to commit
        if write_results.is_empty() || write_results.iter().all(|r| r.data_files.is_empty()) {
            return Ok(None);
        }

        let expect_schema_id = write_results[0].schema_id;
        let expect_partition_spec_id = write_results[0].partition_spec_id;

        // guarantee that all write results has same schema_id and partition_spec_id
        if write_results
            .iter()
            .any(|r| r.schema_id != expect_schema_id)
            || write_results
                .iter()
                .any(|r| r.partition_spec_id != expect_partition_spec_id)
        {
            return Err(SinkError::Iceberg(anyhow!(
                "schema_id and partition_spec_id should be the same in all write results"
            )));
        }

        let snapshot_id = FastAppendAction::generate_snapshot_id(&self.table);
        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "pre_commit",
            sink_id = %self.sink_id,
            table = %self.table.identifier(),
            epoch,
            snapshot_id,
            schema_id = expect_schema_id,
            partition_spec_id = expect_partition_spec_id,
            data_file_count,
            "iceberg_sink_pre_commit_snapshot_assigned",
        );

        Ok(Some((write_results, snapshot_id)))
    }

    async fn commit_data_impl(
        &mut self,
        epoch: u64,
        write_results: Vec<IcebergCommitResult>,
        snapshot_id: i64,
    ) -> Result<()> {
        // Empty write results should be handled before calling this function.
        assert!(
            !write_results.is_empty() && !write_results.iter().all(|r| r.data_files.is_empty())
        );

        // Check snapshot limit before proceeding with commit
        self.wait_for_snapshot_limit().await?;

        let expect_schema_id = write_results[0].schema_id;
        let expect_partition_spec_id = write_results[0].partition_spec_id;
        let data_file_count: usize = write_results.iter().map(|r| r.data_files.len()).sum();
        let target_branch = commit_branch(self.config.r#type.as_str(), self.config.write_mode);
        tracing::info!(
            iceberg_component = "sink_committer",
            iceberg_operation = "commit",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            branch = %target_branch,
            epoch,
            snapshot_id,
            schema_id = expect_schema_id,
            partition_spec_id = expect_partition_spec_id,
            data_file_count,
            retry_num = self.commit_retry_num,
            "iceberg_sink_commit_applying",
        );

        // Load the latest table to avoid concurrent modification with the best effort.
        self.table = commit_retry::reload_table(
            self.catalog.as_ref(),
            self.table.identifier(),
            expect_schema_id,
            expect_partition_spec_id,
            None,
        )
        .await
        .map_err(SinkError::Iceberg)?;

        let Some(schema) = self.table.metadata().schema_by_id(expect_schema_id) else {
            return Err(SinkError::Iceberg(anyhow!(
                "Can't find schema by id {}",
                expect_schema_id
            )));
        };
        let partition_type = resolve_partition_type(&self.table, expect_partition_spec_id, schema)?;

        let data_files = write_results
            .into_iter()
            .flat_map(|r| {
                r.data_files.into_iter().map(|f| {
                    f.try_into(expect_partition_spec_id, &partition_type, schema)
                        .map_err(|err| SinkError::Iceberg(anyhow!(err)))
                })
            })
            .collect::<Result<Vec<DataFile>>>()?;

        // # TODO:
        // This retry behavior should be revert and do in iceberg-rust when it supports retry(Track in: https://github.com/apache/iceberg-rust/issues/964)
        // because retry logic involved reapply the commit metadata.
        // For now, we just retry the commit operation.
        let catalog = self.catalog.clone();
        let sink_id = self.sink_id;
        let table_ident = self.table.identifier().clone();
        let table_name = table_ident.to_string();
        let retry_log_context = CommitRetryLogContext::new(
            "sink_committer",
            "commit",
            table_name.clone(),
            target_branch.clone(),
        )
        .with_sink_id(sink_id)
        .with_epoch(epoch)
        .with_snapshot_id(snapshot_id);

        let table = commit_retry::run_with_retry(
            catalog.clone(),
            table_ident.clone(),
            expect_schema_id,
            expect_partition_spec_id,
            None,
            self.commit_retry_num as usize,
            retry_log_context,
            |table| {
                let table_name = table_name.clone();
                let target_branch = target_branch.clone();
                let data_files = data_files.clone();
                let catalog = catalog.clone();
                async move {
                    let txn = Transaction::new(&table);
                    let append_action = txn
                        .fast_append()
                        .set_snapshot_id(snapshot_id)
                        .set_target_branch(target_branch.clone())
                        .set_snapshot_properties(HashMap::from([(
                            RISINGWAVE_ICEBERG_COMMIT_EPOCH.to_owned(),
                            epoch.to_string(),
                        )]))
                        .add_data_files(data_files);

                    let tx = append_action.apply(txn).map_err(|err| {
                        let err: IcebergError = err.into();
                        tracing::error!(
                            iceberg_component = "sink_committer",
                            iceberg_operation = "commit",
                            sink_id = %sink_id,
                            table = %table_name,
                            epoch,
                            snapshot_id,
                            branch = %target_branch,
                            data_file_count,
                            error = %err.as_report(),
                            "iceberg_sink_commit_fast_append_apply_failed",
                        );
                        CommitError::Commit(anyhow!(err).context("apply iceberg fast_append"))
                    })?;

                    let table = tx.commit(catalog.as_ref()).await.map_err(|err| {
                        let err: IcebergError = err.into();
                        tracing::error!(
                            iceberg_component = "sink_committer",
                            iceberg_operation = "commit",
                            sink_id = %sink_id,
                            table = %table_name,
                            epoch,
                            snapshot_id,
                            branch = %target_branch,
                            data_file_count,
                            error = %err.as_report(),
                            "iceberg_sink_commit_transaction_failed",
                        );
                        CommitError::Commit(anyhow!(err).context("commit iceberg transaction"))
                    })?;
                    Ok(table)
                }
            },
        )
        .await
        .map_err(SinkError::Iceberg)?;
        self.table = table;

        let snapshot_num = self.table.metadata().snapshots().count();
        let catalog_name = self.config.common.catalog_name();
        let table_name = self.table.identifier().to_string();
        let metrics_labels = [&self.param.sink_name, &catalog_name, &table_name];
        GLOBAL_SINK_METRICS
            .iceberg_snapshot_num
            .with_guarded_label_values(&metrics_labels)
            .set(snapshot_num as i64);

        tracing::debug!(
            iceberg_component = "sink_committer",
            iceberg_operation = "commit",
            sink_id = %self.sink_id,
            sink_name = %self.param.sink_name,
            table = %self.table.identifier(),
            branch = %target_branch,
            epoch,
            snapshot_id,
            snapshot_num,
            data_file_count,
            "iceberg_sink_commit_succeeded",
        );

        self.notify_iceberg_compaction_scheduler(false);

        Ok(())
    }

    /// During pre-commit metadata, we record the `snapshot_id` corresponding to each batch of files.
    /// Therefore, the logic for checking whether all files in this batch are present in Iceberg
    /// has been changed to verifying if their corresponding `snapshot_id` exists in Iceberg.
    async fn is_snapshot_id_in_iceberg(&self, snapshot_id: i64) -> Result<bool> {
        let table = self
            .catalog
            .load_table(self.table.identifier())
            .await
            .map_err(|err| SinkError::Iceberg(anyhow!(err).context("reload iceberg table")))?;
        if table.metadata().snapshot_by_id(snapshot_id).is_some() {
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Inspect fresh metadata and prepare a schema transaction without committing it.
    async fn check_schema_change_impl(&self, schema_change: &PbSinkSchemaChange) -> Result<()> {
        let table = self
            .catalog
            .load_table(self.table.identifier())
            .await
            .context("Failed to load Iceberg table for schema change precheck")
            .map_err(SinkError::Iceberg)?;
        let original_schema = RwSchema::new(
            schema_change
                .original_schema
                .iter()
                .map(Field::from)
                .collect(),
        );
        let external_schema = schema_to_arrow_schema(table.metadata().current_schema())
            .context("Failed to convert Iceberg schema")
            .map_err(SinkError::Iceberg)?;
        try_matches_arrow_schema(&original_schema, &external_schema)?;
        let base_schema = table.metadata().current_schema();
        match schema_change.op.as_ref() {
            Some(risingwave_pb::stream_plan::sink_schema_change::Op::AddColumns(op)) => {
                let mut added_names = HashSet::new();
                for field in &op.fields {
                    if field.name.contains('.')
                        || base_schema.field_by_name(&field.name).is_some()
                        || !added_names.insert(&field.name)
                    {
                        bail!(
                            "Cannot add duplicate, existing, or ambiguous Iceberg column: {}",
                            field.name
                        );
                    }
                }
            }
            Some(risingwave_pb::stream_plan::sink_schema_change::Op::DropColumns(
                drop_columns_op,
            )) => {
                for name in &drop_columns_op.column_names {
                    let field = base_schema.field_by_name(name).ok_or_else(|| {
                        SinkError::Iceberg(anyhow!(
                            "Cannot delete missing Iceberg column: {}",
                            name
                        ))
                    })?;
                    if base_schema.identifier_field_ids().any(|id| id == field.id) {
                        bail!("Cannot delete Iceberg identifier field: {}", name);
                    }
                }
            }
            _ => bail!(
                "Unsupported sink schema change op in iceberg sink: {:?}",
                schema_change.op
            ),
        }
        validate_iceberg_schema_change(&self.config, &table, schema_change).await
    }

    async fn commit_schema_change_impl(&mut self, schema_change: PbSinkSchemaChange) -> Result<()> {
        self.table =
            commit_schema_change_impl(&self.table, self.catalog.as_ref(), &schema_change).await?;
        Ok(())
    }

    /// Check the number of snapshots on the given branch lineage since the last rewrite operation.
    /// Returns the number of snapshots since the last rewrite.
    fn count_snapshots_since_rewrite_in_metadata(metadata: &TableMetadata, branch: &str) -> usize {
        // Start from the latest snapshot of the commit branch.
        let mut snapshot_id = metadata
            .snapshot_for_ref(branch)
            .map(|snapshot| snapshot.snapshot_id());
        let mut count = 0;

        // Iterate through snapshots by parent lineage to find the last rewrite.
        while let Some(current_snapshot_id) = snapshot_id {
            let Some(snapshot) = metadata.snapshot_by_id(current_snapshot_id) else {
                break;
            };

            // Check if this snapshot represents a rewrite operation.
            if snapshot.summary().operation == Operation::Replace {
                // Found a rewrite operation, stop counting.
                break;
            }

            // Increment count for each snapshot that is not a rewrite.
            count += 1;
            snapshot_id = snapshot.parent_snapshot_id();
        }

        count
    }

    /// Returns the number of snapshots in the current commit branch since the last rewrite.
    fn count_snapshots_since_rewrite(&self) -> usize {
        let branch = commit_branch(self.config.r#type.as_str(), self.config.write_mode);
        Self::count_snapshots_since_rewrite_in_metadata(self.table.metadata(), branch.as_str())
    }

    /// Wait until snapshot count since last rewrite is below the limit
    async fn wait_for_snapshot_limit(&mut self) -> Result<()> {
        if let Some(max_snapshots) = self.config.max_snapshots_num_before_compaction {
            loop {
                let current_count = self.count_snapshots_since_rewrite();

                if current_count < max_snapshots {
                    tracing::info!(
                        "Snapshot count check passed: {} < {}",
                        current_count,
                        max_snapshots
                    );
                    break;
                }

                tracing::info!(
                    "Snapshot count {} exceeds limit {}, waiting...",
                    current_count,
                    max_snapshots
                );

                self.notify_iceberg_compaction_scheduler(true);

                // Wait for 30 seconds before checking again
                tokio::time::sleep(Duration::from_secs(30)).await;

                // Refresh table after the wait so the next check sees latest snapshots.
                let table_ident = self.table.identifier().clone();
                self.table = self.catalog.load_table(&table_ident).await.map_err(|err| {
                    SinkError::Iceberg(anyhow!(err).context("reload iceberg table"))
                })?;
            }
        }
        Ok(())
    }
}

fn serialize_metadata(metadata: Vec<Vec<u8>>) -> Vec<u8> {
    serde_json::to_vec(&metadata).unwrap()
}

fn deserialize_metadata(bytes: Vec<u8>) -> Vec<Vec<u8>> {
    serde_json::from_slice(&bytes).unwrap()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::Runtime;
    use iceberg::io::FileIO;
    use iceberg::spec::{
        FormatVersion, MAIN_BRANCH, NestedField, PrimitiveType, Schema, Snapshot,
        SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
        UnboundPartitionSpec,
    };
    use risingwave_common::array::arrow::arrow_schema_iceberg::{
        DataType as ArrowDataType, Field as ArrowField, FieldRef as ArrowFieldRef,
        Fields as ArrowFields, Schema as ArrowSchema,
    };
    use risingwave_common::types::DataType as RwDataType;
    use risingwave_pb::plan_common::Field as PbField;
    use risingwave_pb::stream_plan::sink_schema_change::Op as SinkSchemaChangeOp;
    use risingwave_pb::stream_plan::{SinkAddColumnsOp, SinkDropColumnsOp};

    use super::*;

    async fn precheck_table() -> (Arc<iceberg::MemoryCatalog>, Table) {
        use iceberg::memory::MemoryCatalogBuilder;
        use iceberg::{CatalogBuilder, NamespaceIdent, TableCreation};
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "precheck",
                HashMap::from([("warehouse".to_owned(), "memory://precheck".to_owned())]),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("db".to_owned());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "payload", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .with_identifier_field_ids([1])
            .build()
            .unwrap();
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("table".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
        (Arc::new(catalog), table)
    }

    fn precheck_change() -> PbSinkSchemaChange {
        use risingwave_common::types::DataType;
        use risingwave_pb::stream_plan::PbSinkAddColumnsOp;
        use risingwave_pb::stream_plan::sink_schema_change::Op;
        PbSinkSchemaChange {
            original_schema: vec![
                Field::new("id", DataType::Int64).to_prost(),
                Field::new("payload", DataType::Varchar).to_prost(),
            ],
            op: Some(Op::AddColumns(PbSinkAddColumnsOp {
                fields: vec![Field::new("extra", DataType::Int32).to_prost()],
            })),
        }
    }

    fn precheck_committer(
        catalog: Arc<iceberg::MemoryCatalog>,
        table: Table,
    ) -> IcebergSinkCommitter {
        let properties = [
            ("connector", "iceberg"),
            ("type", "append-only"),
            ("catalog.type", "mock"),
            ("database.name", "db"),
            ("table.name", "table"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "precheck".to_owned(),
            properties,
            columns: vec![],
            downstream_pk: None,
            sink_type: crate::sink::catalog::SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "db".to_owned(),
            sink_from_name: "table".to_owned(),
        };
        let config = IcebergConfig::from_btreemap(param.properties.clone()).unwrap();
        IcebergSinkCommitter {
            catalog,
            table,
            last_commit_epoch: 0,
            sink_id: param.sink_id,
            config,
            param,
            commit_retry_num: 0,
            iceberg_compact_stat_sender: None,
        }
    }

    #[tokio::test]
    async fn test_schema_precheck_is_read_only_and_reloads_external_schema() {
        let (catalog, table) = precheck_table().await;
        let change = precheck_change();
        let mut committer = precheck_committer(catalog.clone(), table.clone());
        SinglePhaseCommitCoordinator::check_schema_change(&mut committer, &change)
            .await
            .unwrap();
        let after = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(after.metadata_location(), table.metadata_location());
        assert_eq!(
            after.metadata().current_schema(),
            table.metadata().current_schema()
        );

        // Keep the original table handle cached while simulating an external schema edit.
        let txn = Transaction::new(&table);
        txn.update_schema()
            .delete_column("payload")
            .apply(txn)
            .unwrap()
            .commit(catalog.as_ref())
            .await
            .unwrap();
        let error = SinglePhaseCommitCoordinator::check_schema_change(&mut committer, &change)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("Schema length mismatch"));
        assert_eq!(
            table.metadata().current_schema().as_struct().fields().len(),
            2
        );

        catalog.drop_table(table.identifier()).await.unwrap();
        assert!(
            SinglePhaseCommitCoordinator::check_schema_change(&mut committer, &change)
                .await
                .is_err()
        );
        assert!(!catalog.table_exists(table.identifier()).await.unwrap());
    }

    #[tokio::test]
    async fn test_schema_precheck_preparation_can_be_applied() {
        let (catalog, table) = precheck_table().await;
        let change = precheck_change();
        let mut committer = precheck_committer(catalog.clone(), table.clone());
        TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change)
            .await
            .unwrap();
        let prepared = build_schema_change_transaction(&table, &change).unwrap();
        // Preparation is read-only; only application writes the proposed schema.
        let before = catalog.load_table(table.identifier()).await.unwrap();
        assert!(
            before
                .metadata()
                .current_schema()
                .field_by_name("extra")
                .is_none()
        );
        let applied = prepared.commit(catalog.as_ref()).await.unwrap();
        assert!(
            applied
                .metadata()
                .current_schema()
                .field_by_name("extra")
                .is_some()
        );
        // Precheck reloads metadata instead of validating against the cached original table.
        assert!(
            TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_schema_precheck_rejects_invalid_operations_without_writes() {
        use risingwave_common::types::DataType;
        use risingwave_pb::stream_plan::sink_schema_change::Op;
        use risingwave_pb::stream_plan::{PbSinkAddColumnsOp, PbSinkDropColumnsOp};
        let (catalog, table) = precheck_table().await;
        let mut change = precheck_change();
        let committer = precheck_committer(catalog.clone(), table.clone());
        for op in [
            Op::AddColumns(PbSinkAddColumnsOp {
                fields: vec![Field::new("id", DataType::Int64).to_prost()],
            }),
            Op::AddColumns(PbSinkAddColumnsOp {
                fields: vec![Field::new("a.b", DataType::Int32).to_prost()],
            }),
            Op::DropColumns(PbSinkDropColumnsOp {
                column_names: vec!["missing".to_owned()],
            }),
            Op::DropColumns(PbSinkDropColumnsOp {
                column_names: vec!["id".to_owned()],
            }),
        ] {
            change.op = Some(op);
            assert!(committer.check_schema_change_impl(&change).await.is_err());
        }
        change.op = Some(Op::DropColumns(PbSinkDropColumnsOp {
            column_names: vec!["payload".to_owned()],
        }));
        build_schema_change_transaction(&table, &change).unwrap();
        change.original_schema.swap(0, 1);
        assert!(committer.check_schema_change_impl(&change).await.is_err());
        // Recovery/application keeps its existing behavior; strict matching is precheck-only.
        build_schema_change_transaction(&table, &change).unwrap();
        assert_eq!(
            catalog
                .load_table(table.identifier())
                .await
                .unwrap()
                .metadata_location(),
            table.metadata_location()
        );
    }

    fn pb_field(name: &str, data_type: RwDataType) -> PbField {
        Field::with_name(data_type, name).to_prost()
    }

    fn build_test_table(metadata: TableMetadata) -> Table {
        Table::builder()
            .identifier(TableIdent::new(
                NamespaceIdent::new("db".to_owned()),
                "table".to_owned(),
            ))
            .file_io(FileIO::new_with_fs())
            .runtime(Runtime::try_current().unwrap())
            .metadata(metadata)
            .build()
            .unwrap()
    }

    fn table_metadata_builder(
        schema: Schema,
        format_version: FormatVersion,
    ) -> TableMetadataBuilder {
        TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "memory://schema-change".to_owned(),
            format_version,
            HashMap::new(),
        )
        .unwrap()
    }

    fn base_schema(schema_id: i32) -> Schema {
        Schema::builder()
            .with_schema_id(schema_id)
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "b", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap()
    }

    fn simple_schema_change_table(format_version: FormatVersion) -> Table {
        build_test_table(
            table_metadata_builder(base_schema(0), format_version)
                .build()
                .unwrap()
                .metadata,
        )
    }

    /// A table whose current schema `v1(a, b, c)` evolved from the historical schema
    /// `v0(a, b)`, so dropping `c` produces a schema equal to a historical one.
    fn historical_schema_change_table() -> Table {
        let schema_v1 = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "b", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(3, "c", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        build_test_table(
            table_metadata_builder(base_schema(0), FormatVersion::V2)
                .add_current_schema(schema_v1)
                .unwrap()
                .build()
                .unwrap()
                .metadata,
        )
    }

    fn original_schema_fields() -> Vec<PbField> {
        vec![
            pb_field("a", RwDataType::Int32),
            pb_field("b", RwDataType::Int64),
        ]
    }

    fn add_columns_change(fields: Vec<PbField>) -> PbSinkSchemaChange {
        PbSinkSchemaChange {
            original_schema: original_schema_fields(),
            op: Some(SinkSchemaChangeOp::AddColumns(SinkAddColumnsOp { fields })),
        }
    }

    fn drop_columns_change(
        original_schema: Vec<PbField>,
        column_names: &[&str],
    ) -> PbSinkSchemaChange {
        PbSinkSchemaChange {
            original_schema,
            op: Some(SinkSchemaChangeOp::DropColumns(SinkDropColumnsOp {
                column_names: column_names.iter().map(|name| (*name).to_owned()).collect(),
            })),
        }
    }

    async fn expect_validation_error(table: &Table, change: &PbSinkSchemaChange, needle: &str) {
        let err = validate_schema_change_on_table(table, change, false)
            .await
            .unwrap_err()
            .to_report_string();
        assert!(err.contains(needle), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn test_validate_schema_change_accepts_supported_add_columns() {
        let table = simple_schema_change_table(FormatVersion::V2);
        let change = add_columns_change(vec![
            pb_field("c", RwDataType::Int32),
            pb_field("d", RwDataType::Decimal),
            pb_field("e", RwDataType::Timestamptz),
            pb_field("f", RwDataType::Jsonb),
            pb_field("g", RwDataType::Bytea),
        ]);
        for native_rest_catalog in [false, true] {
            validate_schema_change_on_table(&table, &change, native_rest_catalog)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn test_validate_schema_change_rejects_variant_add_column() {
        // A VARIANT column converts to an Arrow struct whose Iceberg field ids live in the
        // enclosing field's metadata, which `arrow_type_to_type` does not see. Adding one would
        // fail on every commit attempt, so preflight has to reject it instead of persisting it.
        let table = simple_schema_change_table(FormatVersion::V3);
        let change = add_columns_change(vec![pb_field("v", RwDataType::Variant)]);
        expect_validation_error(
            &table,
            &change,
            "Failed to convert Arrow type to Iceberg type",
        )
        .await;
    }

    #[tokio::test]
    async fn test_validate_schema_change_accepts_already_applied_change() {
        let table = historical_schema_change_table();
        let change = add_columns_change(vec![pb_field("c", RwDataType::Int32)]);
        validate_schema_change_on_table(&table, &change, true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_validate_schema_change_rejects_ambiguous_column_name() {
        let table = simple_schema_change_table(FormatVersion::V2);
        let change = add_columns_change(vec![pb_field("a.b", RwDataType::Int32)]);
        expect_validation_error(&table, &change, "ambiguous name").await;
    }

    #[tokio::test]
    async fn test_validate_schema_change_rejects_conflicting_column_name() {
        // The original schema in the change does not mention `a`, so the change looks
        // unapplied, but `a` already exists in the Iceberg table.
        let table = simple_schema_change_table(FormatVersion::V2);
        let change = PbSinkSchemaChange {
            original_schema: original_schema_fields(),
            op: Some(SinkSchemaChangeOp::AddColumns(SinkAddColumnsOp {
                fields: vec![pb_field("a", RwDataType::Int32)],
            })),
        };
        expect_validation_error(&table, &change, "name already exists").await;
    }

    #[tokio::test]
    async fn test_validate_schema_change_rejects_duplicate_added_columns() {
        let table = simple_schema_change_table(FormatVersion::V2);
        let change = add_columns_change(vec![
            pb_field("d", RwDataType::Int32),
            pb_field("d", RwDataType::Int64),
        ]);
        expect_validation_error(&table, &change, "duplicate column `d`").await;
    }

    #[tokio::test]
    async fn test_validate_schema_change_rejects_unwritable_added_column_type() {
        // `IcebergCreateTableArrowConvert` creates `rw_int256` as an Iceberg `string`, which the
        // writer and the applied-check (both using `IcebergArrowConvert`) would not recognize.
        let table = simple_schema_change_table(FormatVersion::V2);
        let change = add_columns_change(vec![pb_field("n", RwDataType::Int256)]);
        expect_validation_error(&table, &change, "cannot add column `n`").await;
    }

    #[tokio::test]
    async fn test_validate_schema_change_rejects_missing_drop_column() {
        let table = simple_schema_change_table(FormatVersion::V2);
        // `zzz` is in neither the recorded original schema nor the Iceberg table, so the change
        // looks unapplied and the commit would keep failing on the missing column.
        let change = drop_columns_change(original_schema_fields(), &["zzz"]);
        expect_validation_error(&table, &change, "Cannot delete missing column: zzz").await;
    }

    #[tokio::test]
    async fn test_validate_schema_change_native_rest_rejects_switch_back_to_historical_schema() {
        let table = historical_schema_change_table();
        let mut original_schema = original_schema_fields();
        original_schema.push(pb_field("c", RwDataType::Int32));
        let change = drop_columns_change(original_schema, &["c"]);
        // The JNI catalog rewrites `AddSchema + SetCurrentSchema(-1)` to select the existing
        // schema ID, so switching back is allowed there.
        validate_schema_change_on_table(&table, &change, false)
            .await
            .unwrap();
        let err = validate_schema_change_on_table(&table, &change, true)
            .await
            .unwrap_err()
            .to_report_string();
        assert!(
            err.contains("historical schema 0"),
            "unexpected error: {err}"
        );
    }
    #[test]
    fn test_schema_contains_same_fields_allows_binary_large_binary() {
        let current_schema = ArrowSchema::new(vec![
            ArrowField::new("k", ArrowDataType::Int32, true),
            ArrowField::new("v", ArrowDataType::LargeBinary, true),
        ]);
        let expected_fields = vec![
            ArrowField::new("k", ArrowDataType::Int32, true),
            ArrowField::new("v", ArrowDataType::Binary, true),
        ];

        assert!(schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_allows_nested_binary_large_binary() {
        let current_schema = ArrowSchema::new(vec![
            ArrowField::new(
                "s",
                ArrowDataType::Struct(ArrowFields::from(vec![ArrowField::new(
                    "payload",
                    ArrowDataType::LargeBinary,
                    true,
                )])),
                true,
            ),
            ArrowField::new(
                "l",
                ArrowDataType::List(ArrowFieldRef::new(ArrowField::new_list_field(
                    ArrowDataType::LargeBinary,
                    true,
                ))),
                true,
            ),
            ArrowField::new_map(
                "m",
                "entries",
                ArrowFieldRef::new(ArrowField::new("key", ArrowDataType::Utf8, false)),
                ArrowFieldRef::new(ArrowField::new("value", ArrowDataType::LargeBinary, true)),
                false,
                true,
            ),
        ]);
        let expected_fields = vec![
            ArrowField::new(
                "s",
                ArrowDataType::Struct(ArrowFields::from(vec![ArrowField::new(
                    "payload",
                    ArrowDataType::Binary,
                    true,
                )])),
                true,
            ),
            ArrowField::new(
                "l",
                ArrowDataType::List(ArrowFieldRef::new(ArrowField::new_list_field(
                    ArrowDataType::Binary,
                    true,
                ))),
                true,
            ),
            ArrowField::new_map(
                "m",
                "entries",
                ArrowFieldRef::new(ArrowField::new("key", ArrowDataType::Utf8, false)),
                ArrowFieldRef::new(ArrowField::new("value", ArrowDataType::Binary, true)),
                false,
                true,
            ),
        ];

        assert!(schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_allows_decimal_precision_delta() {
        let current_schema = ArrowSchema::new(vec![ArrowField::new(
            "d",
            ArrowDataType::Decimal128(28, 10),
            true,
        )]);
        let expected_fields = vec![ArrowField::new(
            "d",
            ArrowDataType::Decimal128(38, 10),
            true,
        )];

        assert!(schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_allows_decimal_precision_and_scale_delta() {
        let current_schema = ArrowSchema::new(vec![ArrowField::new(
            "d",
            ArrowDataType::Decimal128(38, 2),
            true,
        )]);
        let expected_fields = vec![ArrowField::new(
            "d",
            ArrowDataType::Decimal128(38, 10),
            true,
        )];

        assert!(schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_rejects_length_mismatch() {
        let current_schema =
            ArrowSchema::new(vec![ArrowField::new("k", ArrowDataType::Int32, true)]);
        let expected_fields = vec![
            ArrowField::new("k", ArrowDataType::Int32, true),
            ArrowField::new("v", ArrowDataType::Utf8, true),
        ];

        assert!(!schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_rejects_type_mismatch() {
        let current_schema =
            ArrowSchema::new(vec![ArrowField::new("v", ArrowDataType::Utf8, true)]);
        let expected_fields = vec![ArrowField::new("v", ArrowDataType::Int32, true)];

        assert!(!schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_rejects_reused_duplicate_match() {
        let current_schema = ArrowSchema::new(vec![
            ArrowField::new("v", ArrowDataType::Int32, true),
            ArrowField::new("v", ArrowDataType::Utf8, true),
        ]);
        let expected_fields = vec![
            ArrowField::new("v", ArrowDataType::Int32, true),
            ArrowField::new("v", ArrowDataType::Int32, true),
        ];

        assert!(!schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_schema_contains_same_fields_rejects_nested_type_mismatch() {
        let current_schema = ArrowSchema::new(vec![ArrowField::new(
            "s",
            ArrowDataType::Struct(ArrowFields::from(vec![ArrowField::new(
                "payload",
                ArrowDataType::Utf8,
                true,
            )])),
            true,
        )]);
        let expected_fields = vec![ArrowField::new(
            "s",
            ArrowDataType::Struct(ArrowFields::from(vec![ArrowField::new(
                "payload",
                ArrowDataType::Int32,
                true,
            )])),
            true,
        )];

        assert!(!schema_contains_same_fields(
            current_schema.fields(),
            &expected_fields
        ));
    }

    #[test]
    fn test_count_snapshots_since_rewrite_in_metadata_ignores_other_branches() {
        let mut builder = TableMetadataBuilder::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::new(1, "id", Type::Primitive(PrimitiveType::Long), false).into(),
                ])
                .build()
                .unwrap(),
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "s3://warehouse/db/table".to_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap();

        for (snapshot_id, parent_snapshot_id, operation) in [
            (1, None, Operation::Append),
            (2, Some(1), Operation::Append),
            (3, Some(2), Operation::Replace),
            (4, Some(3), Operation::Append),
            // Simulate the COW publish snapshot on main. It should not affect
            // the ingestion branch backlog count.
            (5, None, Operation::Overwrite),
        ] {
            builder = builder
                .add_snapshot(snapshot(snapshot_id, parent_snapshot_id, operation))
                .unwrap();
        }

        let metadata = builder
            .set_ref(super::super::ICEBERG_COW_BRANCH, snapshot_ref(4))
            .unwrap()
            .set_ref(MAIN_BRANCH, snapshot_ref(5))
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let count = IcebergSinkCommitter::count_snapshots_since_rewrite_in_metadata(
            &metadata,
            super::super::ICEBERG_COW_BRANCH,
        );

        assert_eq!(count, 1);
    }

    fn snapshot(
        snapshot_id: i64,
        parent_snapshot_id: Option<i64>,
        operation: Operation,
    ) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent_snapshot_id)
            .with_sequence_number(snapshot_id)
            .with_timestamp_ms(snapshot_id)
            .with_manifest_list(format!("/snap-{snapshot_id}.avro"))
            .with_summary(Summary {
                operation,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build()
    }

    fn snapshot_ref(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None))
    }
}
