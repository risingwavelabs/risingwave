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

// Iceberg tables require a native Tokio runtime, which madsim does not provide.
#![cfg(not(madsim))]

use std::collections::BTreeMap;

use anyhow::Result;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::{Bind, Reference};
use iceberg::io::FileIO;
use iceberg::scan::FileScanTaskDeleteFile;
use iceberg::spec::{
    DataContentType, DataFileFormat, Datum, NestedField, PrimitiveType, SortOrder,
    TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::{NamespaceIdent, Runtime, TableIdent};
use itertools::Itertools;
use parquet::file::properties::WriterProperties;
use risingwave_common::array::arrow::arrow_array_iceberg::{Int64Array, RecordBatch};
use risingwave_common::row::Row;
use tempfile::TempDir;

use super::*;
use crate::sink::iceberg::{
    IcebergConfig, PositionDeleteFileNameGenerators, write_position_delete_file,
};

const ROWS: i64 = 1000;
const ROWS_PER_ROW_GROUP: usize = 100;
/// Does not divide the size of a row group, so every row group ends with a short batch.
const CHUNK_SIZE: usize = 64;

/// A table with a single data file, in which `id` is the position of the row.
struct TestTable {
    _temp: TempDir,
    table: Table,
    task: FileScanTask,
}

impl TestTable {
    async fn new(version: FormatVersion) -> Result<Self> {
        let temp = tempfile::tempdir()?;
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()?;
        let metadata = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            format!("file://{}", temp.path().display()),
            version,
            HashMap::new(),
        )?
        .build()?
        .metadata;
        let table = Table::builder()
            .identifier(TableIdent::new(
                NamespaceIdent::new("db".to_owned()),
                "t".to_owned(),
            ))
            .metadata(metadata)
            .file_io(FileIO::new_with_fs())
            .runtime(Runtime::try_current()?)
            .build()?;

        let schema = table.metadata().current_schema().clone();
        let path = format!("{}/data/data.parquet", table.metadata().location());
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
            .build();
        let mut writer = ParquetWriterBuilder::new(properties, schema.clone())
            .build(table.file_io().new_output(&path)?)
            .await?;
        writer
            .write(&RecordBatch::try_new(
                Arc::new(schema_to_arrow_schema(&schema)?),
                vec![Arc::new(Int64Array::from_iter_values(0..ROWS))],
            )?)
            .await?;
        let file = writer.close().await?.remove(0).build()?;
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(file.file_size_in_bytes())
            .with_start(0)
            .with_length(file.file_size_in_bytes())
            .with_record_count(Some(file.record_count()))
            .with_data_file_path(path)
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![1])
            .with_case_sensitive(true)
            .build();
        Ok(Self {
            _temp: temp,
            table,
            task,
        })
    }

    /// Writes a Parquet position delete file in V2 and a deletion vector in V3.
    async fn delete(&mut self, positions: impl IntoIterator<Item = i64>) -> Result<()> {
        let metadata = self.table.metadata();
        let config = IcebergConfig::from_btreemap(BTreeMap::from(
            [
                ("type", "upsert"),
                ("primary_key", "id"),
                ("warehouse.path", metadata.location()),
                ("catalog.type", "storage"),
                ("database.name", "db"),
                ("table.name", "t"),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned())),
        ))?;
        let file = write_position_delete_file(
            &self.table,
            &config,
            &DefaultLocationGenerator::new(metadata)?,
            &PositionDeleteFileNameGenerators::new("test"),
            metadata.format_version(),
            self.task.data_file_path.clone(),
            &positions.into_iter().map(|pos| pos as u64).collect(),
            None,
        )
        .await?;
        self.task.deletes.push(
            FileScanTaskDeleteFile::builder()
                .with_file_path(file.file_path().to_owned())
                .with_file_size_in_bytes(file.file_size_in_bytes())
                .with_file_type(DataContentType::PositionDeletes)
                .with_partition_spec_id(0)
                .with_file_format(file.file_format())
                .with_referenced_data_file(file.referenced_data_file())
                .with_content_offset(file.content_offset())
                .with_content_size_in_bytes(file.content_size_in_bytes())
                .with_record_count(Some(file.record_count()))
                .build(),
        );
        Ok(())
    }

    async fn scan(&self, task: FileScanTask, opts: IcebergScanOpts) -> Result<Vec<DataChunk>> {
        Ok(Box::pin(scan_task_to_chunk_with_deletes(
            self.table.clone(),
            task,
            opts,
            None,
        ))
        .try_collect()
        .await?)
    }

    /// Returns the `(id, path, position)` of the rows in the data file.
    async fn scan_data(&self, handle_delete_files: bool) -> Result<Vec<(i64, String, i64)>> {
        let opts = IcebergScanOpts::new(CHUNK_SIZE, true, true, handle_delete_files);
        let chunks = self.scan(self.task.clone(), opts).await?;
        Ok(chunks
            .iter()
            .flat_map(|chunk| chunk.rows())
            .map(|row| {
                let (id, _seq_num, path, pos) = row.iter().collect_tuple().unwrap();
                (
                    id.unwrap().into_int64(),
                    path.unwrap().into_utf8().to_owned(),
                    pos.unwrap().into_int64(),
                )
            })
            .collect())
    }

    /// Returns the ids that are left after the anti join that applies V2 position deletes.
    async fn scan_with_anti_join(&self) -> Result<Vec<i64>> {
        let mut deleted = HashSet::new();
        for delete_file in &self.task.deletes {
            let opts = IcebergScanOpts::new(CHUNK_SIZE, false, false, false);
            let task = delete_file.to_file_scan_task(&self.task);
            for chunk in self.scan(task, opts).await? {
                for row in chunk.rows() {
                    let (path, pos) = row.iter().collect_tuple().unwrap();
                    deleted.insert((
                        path.unwrap().into_utf8().to_owned(),
                        pos.unwrap().into_int64(),
                    ));
                }
            }
        }
        Ok(self
            .scan_data(false)
            .await?
            .into_iter()
            .filter(|(_, path, pos)| !deleted.contains(&(path.clone(), *pos)))
            .map(|(id, _, _)| id)
            .collect())
    }

    async fn check(&self, matches: impl Fn(i64) -> bool, deleted: &[i64]) -> Result<()> {
        let path = &self.task.data_file_path;
        let expected = |exclude: &[i64]| {
            (0..ROWS)
                .filter(|id| matches(*id) && !exclude.contains(id))
                .map(|id| (id, path.clone(), id))
                .collect_vec()
        };
        assert_eq!(self.scan_data(false).await?, expected(&[]));
        assert_eq!(self.scan_data(true).await?, expected(deleted));
        if self.table.metadata().format_version() < FormatVersion::V3 {
            let ids = expected(deleted).into_iter().map(|(id, _, _)| id);
            assert_eq!(self.scan_with_anti_join().await?, ids.collect_vec());
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_file_positions() -> Result<()> {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let mut table = TestTable::new(version).await?;
        table.check(|_| true, &[]).await?;

        // Rows in the first and in later row groups, and one row group completely.
        let deleted = [3, 64, 100, 163, 777, 999]
            .into_iter()
            .chain(200..300)
            .collect_vec();
        table.delete(deleted.iter().copied()).await?;
        table.check(|_| true, &deleted).await?;

        // Skips whole row groups and filters rows in two others.
        let predicate = Reference::new("id")
            .greater_than_or_equal_to(Datum::long(150))
            .and(Reference::new("id").less_than(Datum::long(780)));
        table.task.predicate = Some(predicate.bind(table.task.schema.clone(), true)?);
        table.check(|id| (150..780).contains(&id), &deleted).await?;
    }
    Ok(())
}
