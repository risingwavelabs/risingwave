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

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFileFormat, Datum, NestedField, PrimitiveType, SortOrder, TableMetadataBuilder, Type,
    UnboundPartitionSpec,
};
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::{NamespaceIdent, Runtime, TableIdent};
use parquet::file::properties::WriterProperties;
use risingwave_common::array::arrow::arrow_array_iceberg::{ArrayRef, RecordBatch};
use risingwave_common::row::Row;
use tempfile::TempDir;

use super::*;

fn old_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

/// `old_schema` after `ADD COLUMN score int`.
fn new_schema() -> Schema {
    Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "score", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap()
}

fn id() -> Reference {
    Reference::new("id")
}

fn name() -> Reference {
    Reference::new("name")
}

fn score() -> Reference {
    Reference::new("score")
}

#[test]
fn test_snapshot_compatible_conjuncts_keep_old_fields_only() {
    let predicate = id()
        .equal_to(Datum::long(42))
        .and(score().less_than(Datum::int(10)))
        .and(name().equal_to(Datum::string("a")).or(score().is_null()))
        .and(name().is_not_null().negate());
    let planning = snapshot_compatible_conjuncts(&predicate, &old_schema(), &new_schema());
    assert_eq!(
        planning,
        id().equal_to(Datum::long(42))
            .and(name().is_not_null().negate())
    );

    let only_new = score().is_null().or(score().greater_than(Datum::int(1)));
    assert_eq!(
        snapshot_compatible_conjuncts(&only_new, &old_schema(), &new_schema()),
        IcebergPredicate::AlwaysTrue
    );
}

#[test]
fn test_snapshot_compatible_conjuncts_reject_reused_names() {
    // `score` was dropped and added again, so the name refers to a different field.
    let snapshot_schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(3, "score", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap();
    let table_schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(4, "score", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap();
    let predicate = score()
        .equal_to(Datum::int(1))
        .and(id().less_than(Datum::long(5)));
    assert_eq!(
        snapshot_compatible_conjuncts(&predicate, &snapshot_schema, &table_schema),
        id().less_than(Datum::long(5))
    );
}

#[test]
fn test_null_rejecting_predicate_guards_optional_comparisons() {
    let schema = Arc::new(new_schema());
    let bind = |predicate: IcebergPredicate| predicate.bind(schema.clone(), true).unwrap();
    let cases = [
        (
            score().less_than(Datum::int(10)),
            score().less_than(Datum::int(10)).and(score().is_not_null()),
        ),
        (
            score().is_in([Datum::int(1), Datum::int(2)]).negate(),
            score()
                .is_not_in([Datum::int(1), Datum::int(2)])
                .and(score().is_not_null()),
        ),
        (
            score().greater_than_or_equal_to(Datum::int(3)).negate(),
            score().less_than(Datum::int(3)).and(score().is_not_null()),
        ),
        (score().is_null(), score().is_null()),
        (score().is_not_null().negate(), score().is_null()),
        // `id` is required, so it cannot be missing from a data file.
        (
            id().less_than(Datum::long(3)).or(score().is_null()),
            id().less_than(Datum::long(3)).or(score().is_null()),
        ),
    ];
    for (predicate, expected) in cases {
        assert_eq!(
            null_rejecting_predicate(&bind(predicate), schema.clone()).unwrap(),
            bind(expected)
        );
    }
}

fn table(temp: &TempDir) -> Result<Table> {
    let metadata = TableMetadataBuilder::new(
        old_schema(),
        UnboundPartitionSpec::builder().build(),
        SortOrder::unsorted_order(),
        format!("file://{}", temp.path().display()),
        FormatVersion::V2,
        HashMap::new(),
    )?
    .build()?
    .metadata;
    Ok(Table::builder()
        .identifier(TableIdent::new(
            NamespaceIdent::new("db".to_owned()),
            "t".to_owned(),
        ))
        .metadata(metadata)
        .file_io(FileIO::new_with_fs())
        .runtime(Runtime::try_current()?)
        .build()?)
}

/// Writes ids `0..10` with the schema before `score` was added, and returns a task that
/// reads the file with the schema after.
async fn write_old_file(table: &Table) -> Result<FileScanTask> {
    let schema = Arc::new(old_schema());
    let path = format!("{}/data/old.parquet", table.metadata().location());
    let mut writer = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone())
        .build(table.file_io().new_output(&path)?)
        .await?;
    let arrow_schema = Arc::new(schema_to_arrow_schema(&schema)?);
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
    let names: ArrayRef = Arc::new(
        risingwave_common::array::arrow::arrow_array_iceberg::StringArray::from_iter_values(
            (0..10).map(|i| format!("n{i}")),
        ),
    );
    writer
        .write(&RecordBatch::try_new(arrow_schema, vec![ids, names])?)
        .await?;
    let data = writer.close().await?.into_iter().next().unwrap().build()?;
    let schema = Arc::new(new_schema());
    Ok(FileScanTask::builder()
        .with_file_size_in_bytes(data.file_size_in_bytes())
        .with_start(0)
        .with_length(data.file_size_in_bytes())
        .with_record_count(Some(10))
        .with_data_file_path(path)
        .with_data_file_format(DataFileFormat::Parquet)
        .with_schema(schema.clone())
        .with_project_field_ids(schema.as_struct().fields().iter().map(|f| f.id).collect())
        .with_case_sensitive(true)
        .build())
}

async fn count_rows(table: &Table, task: &FileScanTask, predicate: IcebergPredicate) -> usize {
    let mut task = task.clone();
    task.predicate = Some(predicate.bind(task.schema.clone(), true).unwrap());
    let chunks = scan_task_to_chunk_with_deletes(
        table.clone(),
        task,
        IcebergScanOpts {
            chunk_size: 1024,
            need_seq_num: false,
            need_file_path_and_pos: false,
            handle_delete_files: false,
        },
        None,
    );
    tokio::pin!(chunks);
    let mut rows = 0;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.unwrap();
        for row in chunk.rows() {
            // The column added after the file was written reads as NULL.
            assert_eq!(row.datum_at(2), None);
        }
        rows += chunk.cardinality();
    }
    rows
}

// Iceberg tables require a native Tokio runtime, which madsim does not provide.
#[cfg(not(madsim))]
#[tokio::test]
async fn test_predicates_on_columns_missing_from_data_file() -> Result<()> {
    let temp = TempDir::new()?;
    let table = table(&temp)?;
    let task = write_old_file(&table).await?;
    let cases = [
        (score().less_than(Datum::int(10)), 0),
        (score().less_than_or_equal_to(Datum::int(10)), 0),
        (score().greater_than(Datum::int(10)), 0),
        (score().greater_than_or_equal_to(Datum::int(10)), 0),
        (score().equal_to(Datum::int(10)), 0),
        (score().not_equal_to(Datum::int(10)), 0),
        (score().is_in([Datum::int(1), Datum::int(2)]), 0),
        (score().is_not_in([Datum::int(1), Datum::int(2)]), 0),
        (score().less_than(Datum::int(10)).negate(), 0),
        (score().is_in([Datum::int(1), Datum::int(2)]).negate(), 0),
        (score().is_not_null(), 0),
        (score().is_null(), 10),
        (score().is_not_null().negate(), 10),
        (
            score()
                .less_than(Datum::int(10))
                .or(id().less_than(Datum::long(3))),
            3,
        ),
        (
            score()
                .is_null()
                .and(id().greater_than_or_equal_to(Datum::long(7))),
            3,
        ),
    ];
    for (predicate, expected) in cases {
        let display = predicate.to_string();
        assert_eq!(
            count_rows(&table, &task, predicate).await,
            expected,
            "{display}"
        );
    }
    Ok(())
}
