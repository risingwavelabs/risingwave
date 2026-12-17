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
use iceberg::Catalog;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{DataFile, NestedField, Operation, SerializedDataFile, TableMetadata, Type};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, FastAppendAction, Transaction};
use itertools::Itertools;
use risingwave_common::array::arrow::arrow_schema_iceberg::{
    DataType as ArrowDataType, Field as ArrowField, Fields as ArrowFields,
};
use risingwave_common::array::arrow::{IcebergArrowConvert, IcebergCreateTableArrowConvert};
use risingwave_common::bail;
use risingwave_common::catalog::{Field, RISINGWAVE_ICEBERG_COMMIT_EPOCH, Schema as RwSchema};
use risingwave_common::error::IcebergError;
use risingwave_common::util::iter_util::ZipEqFast;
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
use super::create_table::{
    field_is_compatible, try_matches_arrow_schema, validate_added_row_lineage_column_name,
    validate_order_key_columns,
};
use super::{GLOBAL_SINK_METRICS, IcebergConfig, SinkError, commit_branch, resolve_partition_type};
use crate::connector_common::{IcebergCommittedSnapshot, IcebergSinkCompactionUpdate};
use crate::sink::catalog::SinkId;
use crate::sink::{Result, SinglePhaseCommitCoordinator, SinkParam, TwoPhaseCommitCoordinator};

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

/// Dropping a container also removes every field nested inside it.
fn collect_field_ids(field: &NestedField, ids: &mut HashSet<i32>) {
    ids.insert(field.id);
    match field.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => {}
        Type::Struct(struct_type) => {
            for child in struct_type.fields() {
                collect_field_ids(child, ids);
            }
        }
        Type::List(list) => collect_field_ids(&list.element_field, ids),
        Type::Map(map) => {
            collect_field_ids(&map.key_field, ids);
            collect_field_ids(&map.value_field, ids);
        }
    }
}

/// Validate that the top-level columns named `names` can be deleted from the current schema of
/// `metadata`: none of their fields may be an identifier field or the source of a partition or
/// sort field, and the columns of `order_key` must remain.
fn validate_drop_columns(
    metadata: &TableMetadata,
    names: &[String],
    order_key: Option<&str>,
) -> Result<()> {
    let base_schema = metadata.current_schema();
    let mut removed_ids = HashSet::new();
    for name in names {
        let Some(field) = base_schema.field_by_name(name) else {
            bail!("Cannot delete missing Iceberg column: {}", name);
        };
        collect_field_ids(field, &mut removed_ids);
    }

    let check_source = |id: i32, kind: &str| -> Result<()> {
        if removed_ids.contains(&id) {
            let name = base_schema
                .name_by_field_id(id)
                .with_context(|| format!("Missing Iceberg field name for ID {id}"))?;
            bail!("Cannot delete Iceberg {kind}: {name}");
        }
        Ok(())
    };
    for id in base_schema.identifier_field_ids() {
        check_source(id, "identifier field")?;
    }
    for field in metadata.default_partition_spec().fields() {
        check_source(field.source_id, "partition source column")?;
    }
    for field in &metadata.default_sort_order().fields {
        check_source(field.source_id, "sort source column")?;
    }
    if let Some(order_key) = order_key {
        let remaining = base_schema
            .as_struct()
            .fields()
            .iter()
            .filter(|field| !removed_ids.contains(&field.id))
            .map(|field| field.name.as_str());
        validate_order_key_columns(order_key, remaining)
            .context("invalid order_key after dropping columns")
            .map_err(SinkError::Config)?;
    }
    Ok(())
}

/// Build the transaction that adds `add` as optional columns and deletes the columns named `drop`,
/// without validation. Only committing the transaction changes the external catalog.
fn schema_update_txn(table: &Table, add: &[Field], drop: &[String]) -> Result<Transaction> {
    let iceberg_create_table_arrow_convert = IcebergCreateTableArrowConvert::default();
    let txn = Transaction::new(table);
    let mut action = txn.update_schema();
    for field in add {
        validate_added_row_lineage_column_name(table.metadata().format_version(), &field.name)?;
        // Convert RisingWave Field to Arrow Field using IcebergCreateTableArrowConvert
        let arrow_field = iceberg_create_table_arrow_convert
            .to_arrow_field(&field.name, &field.data_type)
            .with_context(|| format!("Failed to convert field '{}' to arrow", field.name))
            .map_err(SinkError::Iceberg)?;

        // Convert Arrow DataType to Iceberg Type
        let iceberg_type =
            iceberg::arrow::arrow_type_to_type(arrow_field.data_type()).map_err(|err| {
                SinkError::Iceberg(
                    anyhow!(err).context("Failed to convert Arrow type to Iceberg type"),
                )
            })?;

        action = action.add_column(AddColumn::optional(&field.name, iceberg_type));
        tracing::info!("Prepared field '{}' for schema change", field.name);
    }
    for column_name in drop {
        action = action.delete_column(column_name);
    }
    action
        .apply(txn)
        .context("Failed to apply schema update action")
        .map_err(SinkError::Iceberg)
}

/// Validate `schema_change` against the current schema of `table`, which must match its
/// `original_schema`. Does not change the external catalog.
pub fn validate_schema_change(
    table: &Table,
    schema_change: &PbSinkSchemaChange,
    order_key: Option<&str>,
) -> Result<()> {
    let original_schema = RwSchema::new(
        schema_change
            .original_schema
            .iter()
            .map(Field::from)
            .collect(),
    );
    let metadata = table.metadata();
    let base_schema = metadata.current_schema();
    let external_schema = schema_to_arrow_schema(base_schema)
        .context("Failed to convert Iceberg schema")
        .map_err(SinkError::Iceberg)?;
    try_matches_arrow_schema(&original_schema, &external_schema)?;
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
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::DropColumns(op)) => {
            validate_drop_columns(metadata, &op.column_names, order_key)?;
        }
        _ => bail!(
            "Unsupported sink schema change op in iceberg sink: {:?}",
            schema_change.op
        ),
    }
    prepare_schema_change_on_table(table, schema_change)?;
    Ok(())
}

/// Check whether `schema_change` has been applied to the current schema of `table`: `false` if the
/// schema matches `original_schema`, `true` if it matches the changed schema, and an error
/// otherwise.
pub fn check_schema_change_applied(
    table: &Table,
    schema_change: &PbSinkSchemaChange,
) -> Result<bool> {
    let current_schema = table.metadata().current_schema();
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

/// Prepare the existing schema update without introducing validation-only constraints.
/// Only committing the returned transaction changes the external catalog.
pub fn prepare_schema_change_on_table(
    table: &Table,
    schema_change: &PbSinkSchemaChange,
) -> Result<Transaction> {
    match schema_change.op.as_ref() {
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::AddColumns(op)) => {
            let add_columns = op.fields.iter().map(Field::from).collect_vec();
            schema_update_txn(table, &add_columns, &[])
        }
        Some(risingwave_pb::stream_plan::sink_schema_change::Op::DropColumns(op)) => {
            schema_update_txn(table, &[], &op.column_names)
        }
        _ => Err(SinkError::Iceberg(anyhow!(
            "Unsupported sink schema change op in iceberg sink: {:?}",
            schema_change.op
        ))),
    }
}

/// Repair the schema of `table` after recovery lost one schema change of the sink whose columns are
/// `fields`, and return the updated table. Columns match by name and compatible type, in order:
/// - the Iceberg columns are `fields`: nothing changes;
/// - the Iceberg columns are a prefix of `fields`, so an ADD was lost: add the missing trailing
///   fields as optional columns;
/// - deleting some Iceberg columns yields `fields`, so a DROP was lost: delete them.
///
/// Any other difference is an error, and the table is not changed. Only valid for the only writer
/// of the table, since it may delete columns.
pub async fn reconcile_table_schema(
    catalog: &dyn Catalog,
    table: Table,
    fields: &[Field],
    order_key: Option<&str>,
) -> Result<Table> {
    let current = schema_to_arrow_schema(table.metadata().current_schema())
        .context("Failed to convert Iceberg schema")
        .map_err(SinkError::Iceberg)?;
    let current = current.fields();
    let check_type = |field: &Field, current_field: &ArrowField| -> Result<()> {
        if !field_is_compatible(&field.data_type, current_field)? {
            bail!(
                "Iceberg column {} has type {}, which does not match the type {} of the sink column",
                field.name,
                current_field.data_type(),
                field.data_type
            );
        }
        Ok(())
    };
    let mismatch = || {
        SinkError::Iceberg(anyhow!(
            "Iceberg columns [{}] do not match the sink columns [{}] before or after one schema change",
            current.iter().map(|field| field.name()).join(", "),
            fields.iter().map(|field| &field.name).join(", "),
        ))
    };

    let (add, drop) = if current.len() <= fields.len() {
        // A lost ADD appends the missing columns.
        for (field, current_field) in fields[..current.len()].iter().zip_eq_fast(current) {
            if field.name != *current_field.name() {
                return Err(mismatch());
            }
            check_type(field, current_field)?;
        }
        (fields[current.len()..].to_vec(), vec![])
    } else {
        // A lost DROP leaves the remaining columns in order.
        let mut remaining = fields.iter().peekable();
        let mut drop = vec![];
        for current_field in current {
            match remaining.peek() {
                Some(field) if field.name == *current_field.name() => {
                    check_type(field, current_field)?;
                    remaining.next();
                }
                _ => drop.push(current_field.name().clone()),
            }
        }
        if remaining.next().is_some() {
            return Err(mismatch());
        }
        (vec![], drop)
    };
    if add.is_empty() && drop.is_empty() {
        return Ok(table);
    }

    validate_drop_columns(table.metadata(), &drop, order_key)?;
    tracing::info!(
        table = %table.identifier(),
        add = ?add.iter().map(|field| &field.name).collect_vec(),
        ?drop,
        "repairing the Iceberg schema after a lost schema change of the sink"
    );
    schema_update_txn(&table, &add, &drop)?
        .commit(catalog)
        .await
        .context("Failed to reconcile Iceberg schema")
        .map_err(SinkError::Iceberg)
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
        schema_change: Option<PbSinkSchemaChange>,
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

        // Writers are waiting for this barrier. Validate even schema-only epochs, but
        // do not issue another catalog request before acknowledging the writers.
        if let Some(schema_change) = &schema_change {
            validate_schema_change(&self.table, schema_change, self.config.order_key.as_deref())?;
        }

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
            commit_retry::SchemaIdCheck::Current(expect_schema_id),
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
            commit_retry::SchemaIdCheck::Current(expect_schema_id),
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

    async fn refresh_table(&mut self) -> Result<()> {
        self.table = self
            .catalog
            .load_table(self.table.identifier())
            .await
            .context("Failed to reload Iceberg table")
            .map_err(SinkError::Iceberg)?;
        Ok(())
    }

    /// The snapshot ID recorded at pre-commit identifies the entire batch of files.
    async fn is_snapshot_id_in_iceberg(&mut self, snapshot_id: i64) -> Result<bool> {
        self.refresh_table().await?;
        Ok(self.table.metadata().snapshot_by_id(snapshot_id).is_some())
    }

    async fn check_schema_change_impl(&mut self, schema_change: &PbSinkSchemaChange) -> Result<()> {
        self.refresh_table().await?;
        validate_schema_change(&self.table, schema_change, self.config.order_key.as_deref())
    }

    async fn commit_schema_change_impl(&mut self, schema_change: PbSinkSchemaChange) -> Result<()> {
        tracing::info!(
            "Committing schema change to catalog for table {}",
            self.table.identifier()
        );
        let updated_table = prepare_schema_change_on_table(&self.table, &schema_change)?
            .commit(self.catalog.as_ref())
            .await
            .context("Failed to commit table schema change")
            .map_err(SinkError::Iceberg)?;
        self.table = updated_table;
        tracing::info!(
            ?schema_change,
            "Successfully committed schema change to iceberg table"
        );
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
                self.refresh_table().await?;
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

// Iceberg's MemoryCatalog requires a native Tokio runtime, which madsim does not provide.
#[cfg(all(test, not(madsim)))]
mod precheck_catalog_tests {
    use iceberg::spec::{PrimitiveType, Schema, SortOrder, UnboundPartitionSpec};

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

    #[tokio::test]
    async fn test_add_row_lineage_column_names_rejected_on_v3() {
        use iceberg::Runtime;
        use iceberg::spec::FormatVersion;
        use risingwave_common::types::DataType;
        use risingwave_pb::stream_plan::PbSinkAddColumnsOp;
        use risingwave_pb::stream_plan::sink_schema_change::Op;

        let (_, v2) = precheck_table().await;
        let v3 = Table::builder()
            .identifier(v2.identifier().clone())
            .file_io(v2.file_io().clone())
            .runtime(Runtime::try_current().unwrap())
            .metadata(
                v2.metadata()
                    .clone()
                    .into_builder(None)
                    .upgrade_format_version(FormatVersion::V3)
                    .unwrap()
                    .build()
                    .unwrap()
                    .metadata,
            )
            .build()
            .unwrap();
        for reserved in ["_row_id", "_last_updated_sequence_number"] {
            let mut change = precheck_change();
            change.op = Some(Op::AddColumns(PbSinkAddColumnsOp {
                fields: vec![Field::new(reserved, DataType::Int64).to_prost()],
            }));
            let err = prepare_schema_change_on_table(&v3, &change).err().unwrap();
            assert!(err.to_string().contains("reserved"), "{err}");
            prepare_schema_change_on_table(&v2, &change).unwrap();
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
    async fn test_reconcile_table_schema_follows_the_sink_columns() {
        use risingwave_common::types::DataType;

        let (catalog, table) = precheck_table().await;
        let columns = |table: &Table| {
            table
                .metadata()
                .current_schema()
                .as_struct()
                .fields()
                .iter()
                .map(|field| (field.name.clone(), field.id))
                .collect_vec()
        };
        let id = || Field::new("id", DataType::Int64);
        let payload = || Field::new("payload", DataType::Varchar);
        let extra = || Field::new("extra", DataType::Varchar);

        // A matching schema is left alone.
        let same =
            reconcile_table_schema(catalog.as_ref(), table.clone(), &[id(), payload()], None)
                .await
                .unwrap();
        assert_eq!(same.metadata(), table.metadata());

        // Differences other than one lost ADD or DROP are rejected without changing the table: a
        // retyped column, columns both missing and extra, and a different order.
        for fields in [
            vec![id(), Field::new("payload", DataType::Int32)],
            vec![id(), extra()],
            vec![payload(), id()],
            vec![id(), extra(), payload()],
        ] {
            reconcile_table_schema(catalog.as_ref(), table.clone(), &fields, None)
                .await
                .unwrap_err();
        }
        let loaded = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(loaded.metadata(), table.metadata());

        // A lost ADD: the missing trailing column is added.
        let fields = [id(), payload(), extra()];
        let table = reconcile_table_schema(catalog.as_ref(), table, &fields, None)
            .await
            .unwrap();
        assert_eq!(
            columns(&table),
            [
                ("id".to_owned(), 1),
                ("payload".to_owned(), 2),
                ("extra".to_owned(), 3)
            ]
        );
        let iceberg_schema = schema_to_arrow_schema(table.metadata().current_schema()).unwrap();
        try_matches_arrow_schema(&RwSchema::new(fields.to_vec()), &iceberg_schema).unwrap();

        // A lost DROP: the dropped column is deleted.
        let table = reconcile_table_schema(catalog.as_ref(), table, &[id(), extra()], None)
            .await
            .unwrap();
        assert_eq!(
            columns(&table),
            [("id".to_owned(), 1), ("extra".to_owned(), 3)]
        );
        let loaded = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(loaded.metadata(), table.metadata());

        // Identifier fields are never deleted.
        reconcile_table_schema(catalog.as_ref(), table, &[extra()], None)
            .await
            .unwrap_err();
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
        let edited = txn
            .update_schema()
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
        // A successful refresh records the external edit even if validation rejects it.
        assert_eq!(committer.table.metadata(), edited.metadata());

        catalog.drop_table(table.identifier()).await.unwrap();
        assert!(
            SinglePhaseCommitCoordinator::check_schema_change(&mut committer, &change)
                .await
                .is_err()
        );
        assert!(!catalog.table_exists(table.identifier()).await.unwrap());
        assert_eq!(committer.table.metadata(), edited.metadata());
        // Ordinary epochs do not run schema validation or load catalog metadata.
        assert!(
            TwoPhaseCommitCoordinator::pre_commit(&mut committer, 2, vec![], None)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_schema_precheck_refreshes_table_without_a_second_load_on_precommit() {
        use futures::FutureExt;

        let (catalog, table) = precheck_table().await;
        let mut committer = precheck_committer(catalog.clone(), table.clone());
        // Start with stale metadata so the test also requires the successful precheck to refresh it.
        let txn = Transaction::new(&table);
        let fresh = txn
            .update_schema()
            .delete_column("payload")
            .apply(txn)
            .unwrap()
            .commit(catalog.as_ref())
            .await
            .unwrap();
        committer.catalog = commit_retry::tests::stall_after_first_load(fresh);
        let mut change = precheck_change();
        change.original_schema.pop();
        TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change)
            .await
            .unwrap();

        // A second catalog load would stay pending and block the replacement barrier.
        let metadata =
            TwoPhaseCommitCoordinator::pre_commit(&mut committer, 1, vec![], Some(change))
                .now_or_never()
                .expect("schema-only pre-commit must complete without waiting for the catalog")
                .unwrap();
        assert!(metadata.is_none());
    }

    #[tokio::test]
    async fn test_schema_precheck_and_precommit_reject_drops_of_referenced_fields() {
        use iceberg::spec::{NullOrder, SortDirection, SortField, StructType, Transform};
        use iceberg::{NamespaceIdent, TableCreation};
        use risingwave_common::types::{DataType, StructType as RwStructType};
        use risingwave_pb::stream_plan::PbSinkDropColumnsOp;
        use risingwave_pb::stream_plan::sink_schema_change::Op;

        let (catalog, _) = precheck_table().await;
        let long = Type::Primitive(PrimitiveType::Long);
        let nested = |id, name| {
            NestedField::required(
                id,
                name,
                Type::Struct(StructType::new(vec![
                    NestedField::required(id + 1, "key", long.clone()).into(),
                ])),
            )
        };
        let schema = Schema::builder()
            .with_fields(vec![
                nested(1, "identity").into(),
                nested(3, "partitioned").into(),
                nested(5, "sorted").into(),
                NestedField::optional(7, "created_at", long.clone()).into(),
                NestedField::optional(8, "rw_key", long.clone()).into(),
                NestedField::optional(9, "payload", long).into(),
            ])
            .with_identifier_field_ids([2])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(4, "by_key", Transform::Identity)
            .unwrap()
            .build();
        let order = SortOrder {
            order_id: 1,
            fields: [6, 7]
                .into_iter()
                .map(|source_id| SortField {
                    source_id,
                    transform: Transform::Identity,
                    direction: SortDirection::Ascending,
                    null_order: NullOrder::First,
                })
                .collect(),
        };
        let table = catalog
            .create_table(
                &NamespaceIdent::new("db".to_owned()),
                TableCreation::builder()
                    .name("referenced".to_owned())
                    .schema(schema)
                    .partition_spec(spec)
                    .sort_order(order)
                    .build(),
            )
            .await
            .unwrap();
        let mut committer = precheck_committer(catalog, table);
        committer.config.order_key = Some("rw_key DESC".into());
        let nested_type = DataType::Struct(RwStructType::new([("key", DataType::Int64)]));
        let original_schema = vec![
            Field::new("identity", nested_type.clone()).to_prost(),
            Field::new("partitioned", nested_type.clone()).to_prost(),
            Field::new("sorted", nested_type).to_prost(),
            Field::new("created_at", DataType::Int64).to_prost(),
            Field::new("rw_key", DataType::Int64).to_prost(),
            Field::new("payload", DataType::Int64).to_prost(),
        ];
        let drop_columns = |names: &[&str]| PbSinkSchemaChange {
            original_schema: original_schema.clone(),
            op: Some(Op::DropColumns(PbSinkDropColumnsOp {
                column_names: names.iter().map(|name| name.to_string()).collect(),
            })),
        };
        TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &drop_columns(&["payload"]))
            .await
            .unwrap();
        for (column, reason) in [
            ("identity", "identifier field: identity.key"),
            ("partitioned", "partition source column: partitioned.key"),
            ("sorted", "sort source column: sorted.key"),
            ("created_at", "sort source column: created_at"),
            ("rw_key", "invalid order_key"),
        ] {
            let change = drop_columns(&["payload", column]);
            let error = TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(reason), "{column}: {error}");
            let error =
                TwoPhaseCommitCoordinator::pre_commit(&mut committer, 1, vec![], Some(change))
                    .await
                    .unwrap_err();
            assert!(error.to_string().contains(reason), "{column}: {error}");
        }
    }

    #[tokio::test]
    async fn test_schema_precheck_and_precommit_reject_partition_source_drops() {
        use iceberg::{NamespaceIdent, TableCreation};
        use risingwave_common::types::DataType;
        use risingwave_pb::stream_plan::PbSinkDropColumnsOp;
        use risingwave_pb::stream_plan::sink_schema_change::Op;

        for transform in ["year", "month", "day", "hour"] {
            let (catalog, _) = precheck_table().await;
            let schema = Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        "event_time",
                        Type::Primitive(PrimitiveType::Timestamp),
                    )
                    .into(),
                    NestedField::optional(3, "payload", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .with_identifier_field_ids([1])
                .build()
                .unwrap();
            let spec: UnboundPartitionSpec = serde_json::from_value(serde_json::json!({
                "fields": [{
                    "source-id": 2,
                    "field-id": 1000,
                    "name": "event_partition",
                    "transform": transform,
                }]
            }))
            .unwrap();
            let table = catalog
                .create_table(
                    &NamespaceIdent::new("db".to_owned()),
                    TableCreation::builder()
                        .name("partitioned".to_owned())
                        .schema(schema)
                        .partition_spec(spec)
                        .build(),
                )
                .await
                .unwrap();
            let mut change = PbSinkSchemaChange {
                original_schema: vec![
                    Field::new("id", DataType::Int64).to_prost(),
                    Field::new("event_time", DataType::Timestamp).to_prost(),
                    Field::new("payload", DataType::Varchar).to_prost(),
                ],
                op: Some(Op::DropColumns(PbSinkDropColumnsOp {
                    column_names: vec!["event_time".to_owned()],
                })),
            };
            let mut committer = precheck_committer(catalog.clone(), table.clone());
            for two_phase in [false, true] {
                let error = if two_phase {
                    TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change).await
                } else {
                    SinglePhaseCommitCoordinator::check_schema_change(&mut committer, &change).await
                }
                .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("partition source column: event_time")
                );
            }
            // A schema-only epoch must reject before the no-data early return.
            let error = TwoPhaseCommitCoordinator::pre_commit(
                &mut committer,
                1,
                vec![],
                Some(change.clone()),
            )
            .await
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("partition source column: event_time")
            );

            change.op = Some(Op::DropColumns(PbSinkDropColumnsOp {
                column_names: vec!["payload".to_owned()],
            }));
            TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change)
                .await
                .unwrap();
            assert!(
                TwoPhaseCommitCoordinator::pre_commit(&mut committer, 1, vec![], Some(change))
                    .await
                    .unwrap()
                    .is_none()
            );
            // Both validation boundaries leave the external schema and partition spec unchanged.
            let after = catalog.load_table(table.identifier()).await.unwrap();
            assert_eq!(after.metadata(), table.metadata());
            assert_eq!(after.metadata_location(), table.metadata_location());
        }
    }

    #[tokio::test]
    async fn test_schema_precheck_preparation_can_be_applied() {
        let (catalog, table) = precheck_table().await;
        let change = precheck_change();
        let mut committer = precheck_committer(catalog.clone(), table.clone());
        TwoPhaseCommitCoordinator::check_schema_change(&mut committer, &change)
            .await
            .unwrap();
        let prepared = prepare_schema_change_on_table(&table, &change).unwrap();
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

    /// The precheck and the idempotent replay of a schema change, which use different matchers,
    /// agree on the schema before and after the change.
    #[tokio::test]
    async fn test_schema_precheck_and_replay_agree_on_nested_types() {
        use iceberg::{NamespaceIdent, TableCreation};
        use risingwave_common::array::arrow::arrow_schema_iceberg::Schema as ArrowSchema;
        use risingwave_common::types::{DataType, MapType, StructType};
        use risingwave_pb::stream_plan::sink_schema_change::Op;
        use risingwave_pb::stream_plan::{PbSinkAddColumnsOp, PbSinkDropColumnsOp};

        let (catalog, _) = precheck_table().await;
        let fields = [
            Field::new("id", DataType::Int64),
            Field::new(
                "s",
                DataType::Struct(StructType::new([
                    ("a", DataType::Int32),
                    ("b", DataType::Varchar),
                ])),
            ),
            Field::new("l", DataType::Int32.list()),
            Field::new(
                "m",
                DataType::Map(MapType::from_kv(DataType::Varchar, DataType::Int32)),
            ),
            Field::new("d", DataType::Decimal),
            Field::new("b", DataType::Bytea),
        ];
        let convert = IcebergCreateTableArrowConvert::default();
        let arrow_schema = ArrowSchema::new(
            fields
                .iter()
                .map(|field| {
                    convert
                        .to_arrow_field(&field.name, &field.data_type)
                        .unwrap()
                })
                .collect_vec(),
        );
        let table = catalog
            .create_table(
                &NamespaceIdent::new("db".to_owned()),
                TableCreation::builder()
                    .name("nested".to_owned())
                    .schema(iceberg::arrow::arrow_schema_to_schema(&arrow_schema).unwrap())
                    .build(),
            )
            .await
            .unwrap();

        for op in [
            Op::AddColumns(PbSinkAddColumnsOp {
                fields: vec![Field::new("extra", DataType::Varchar).to_prost()],
            }),
            Op::DropColumns(PbSinkDropColumnsOp {
                column_names: vec!["m".to_owned()],
            }),
        ] {
            let change = PbSinkSchemaChange {
                original_schema: fields.iter().map(Field::to_prost).collect(),
                op: Some(op),
            };
            validate_schema_change(&table, &change, None).unwrap();
            assert!(!check_schema_change_applied(&table, &change).unwrap());
            let applied = prepare_schema_change_on_table(&table, &change)
                .unwrap()
                .commit(catalog.as_ref())
                .await
                .unwrap();
            assert!(check_schema_change_applied(&applied, &change).unwrap());
            // Restore the original table for the next change.
            catalog.drop_table(table.identifier()).await.unwrap();
            catalog
                .register_table(
                    table.identifier(),
                    table.metadata_location().unwrap().to_owned(),
                )
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn test_schema_precheck_rejects_invalid_operations_without_writes() {
        use risingwave_common::types::DataType;
        use risingwave_pb::stream_plan::sink_schema_change::Op;
        use risingwave_pb::stream_plan::{PbSinkAddColumnsOp, PbSinkDropColumnsOp};
        let (catalog, table) = precheck_table().await;
        let mut change = precheck_change();
        let mut committer = precheck_committer(catalog.clone(), table.clone());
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
            assert!(
                TwoPhaseCommitCoordinator::pre_commit(
                    &mut committer,
                    1,
                    vec![],
                    Some(change.clone()),
                )
                .await
                .is_err()
            );
        }
        change.op = Some(Op::DropColumns(PbSinkDropColumnsOp {
            column_names: vec!["payload".to_owned()],
        }));
        prepare_schema_change_on_table(&table, &change).unwrap();
        change.original_schema.swap(0, 1);
        assert!(committer.check_schema_change_impl(&change).await.is_err());
        // Recovery/application keeps its existing behavior; strict matching is validation-only.
        prepare_schema_change_on_table(&table, &change).unwrap();
        assert_eq!(
            catalog
                .load_table(table.identifier())
                .await
                .unwrap()
                .metadata_location(),
            table.metadata_location()
        );
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::spec::{
        FormatVersion, MAIN_BRANCH, PrimitiveType, Schema, Snapshot, SnapshotReference,
        SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, UnboundPartitionSpec,
    };
    use risingwave_common::array::arrow::arrow_schema_iceberg::{
        DataType as ArrowDataType, Field as ArrowField, FieldRef as ArrowFieldRef,
        Fields as ArrowFields, Schema as ArrowSchema,
    };

    use super::*;

    #[test]
    fn test_schema_precheck_collects_list_and_map_field_ids() {
        use iceberg::spec::{ListType, MapType};

        let string = Type::Primitive(PrimitiveType::String);
        let map = Type::Map(MapType::new(
            NestedField::map_key_element(3, string.clone()).into(),
            NestedField::map_value_element(4, string, false).into(),
        ));
        let list = Type::List(ListType::new(
            NestedField::list_element(2, map, false).into(),
        ));
        let mut ids = HashSet::new();
        collect_field_ids(&NestedField::optional(1, "payload", list), &mut ids);
        assert_eq!(ids, HashSet::from([1, 2, 3, 4]));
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
