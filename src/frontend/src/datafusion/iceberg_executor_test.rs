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

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use async_trait::async_trait;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::catalog::Session;
use datafusion::datasource::TableType;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::{Bind, Reference};
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFileFormat, Datum, FormatVersion, NestedField, PrimitiveType, Schema as IcebergSchema,
    SortOrder, TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::{NamespaceIdent, Runtime, TableIdent};
use itertools::Itertools;
use risingwave_connector::sink::iceberg::{
    IcebergConfig, PositionDeleteFileNameGenerators, write_position_delete_file,
};
use tempfile::TempDir;

use super::*;

const ROWS: i64 = 1000;
const ROWS_PER_ROW_GROUP: usize = 100;
/// Does not divide the size of a row group, so every row group ends with a short batch.
const BATCH_SIZE: usize = 64;

/// Like [`IcebergTableProvider`], but with a table that no catalog knows.
#[derive(Debug)]
struct TestTableProvider {
    provider: IcebergTableProvider,
    table: Table,
}

#[async_trait]
impl TableProvider for TestTableProvider {
    fn schema(&self) -> SchemaRef {
        self.provider.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(IcebergScan::with_table(
            &self.provider,
            self.table.clone(),
            projection,
            limit,
            state.config().target_partitions(),
        )))
    }
}

impl TestTableProvider {
    fn new(table: Table, task: IcebergFileScanTask, fields: Vec<Field>) -> Result<Self> {
        Ok(Self {
            provider: IcebergTableProvider {
                // Only used to load the table.
                iceberg_properties: Arc::new(serde_json::from_value(serde_json::json!({
                    "database.name": "db",
                    "table.name": "t",
                }))?),
                arrow_schema: Arc::new(Schema::new(fields)),
                task,
            },
            table,
        })
    }
}

fn v2_table(temp: &TempDir) -> Result<Table> {
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()?;
    let metadata = TableMetadataBuilder::new(
        schema,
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

fn whole_file_task(
    path: String,
    size: u64,
    schema: Arc<IcebergSchema>,
    record_count: u64,
) -> FileScanTask {
    let field_ids = schema.as_struct().fields().iter().map(|f| f.id).collect();
    FileScanTask::builder()
        .with_file_size_in_bytes(size)
        .with_start(0)
        .with_length(size)
        .with_record_count(Some(record_count))
        .with_data_file_path(path)
        .with_data_file_format(DataFileFormat::Parquet)
        .with_schema(schema)
        .with_project_field_ids(field_ids)
        .with_case_sensitive(true)
        .build()
}

/// Writes a data file in which `id` is the position of the row.
async fn write_data_file(table: &Table) -> Result<FileScanTask> {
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
    Ok(whole_file_task(
        path,
        file.file_size_in_bytes(),
        schema,
        file.record_count(),
    ))
}

async fn write_position_deletes(
    table: &Table,
    data_file: &str,
    positions: &[i64],
) -> Result<FileScanTask> {
    let metadata = table.metadata();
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
        table,
        &config,
        &DefaultLocationGenerator::new(metadata)?,
        &PositionDeleteFileNameGenerators::new("test"),
        metadata.format_version(),
        data_file.to_owned(),
        &positions.iter().map(|pos| *pos as u64).collect(),
        None,
    )
    .await?;
    let schema =
        iceberg::writer::base_writer::position_delete_file_writer::POSITION_DELETE_SCHEMA.clone();
    Ok(whole_file_task(
        file.file_path().to_owned(),
        file.file_size_in_bytes(),
        Arc::new(schema),
        file.record_count(),
    ))
}

async fn query_ids(ctx: &SessionContext, sql: &str) -> Result<Vec<i64>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().values())
        .copied()
        .collect())
}

#[tokio::test]
async fn test_v2_position_deletes() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let table = v2_table(&temp)?;
    let data = write_data_file(&table).await?;
    // Rows in the first and in later row groups, and one row group completely.
    let deleted = [3, 64, 100, 163, 777, 999]
        .into_iter()
        .chain(200..300)
        .collect_vec();
    let deletes = write_position_deletes(&table, &data.data_file_path, &deleted).await?;

    // Skips whole row groups and filters rows in two others.
    let mut filtered = data.clone();
    let predicate = Reference::new("id")
        .greater_than_or_equal_to(Datum::long(150))
        .and(Reference::new("id").less_than(Datum::long(780)));
    filtered.predicate = Some(predicate.bind(data.schema.clone(), true)?);

    let path_and_pos = [
        Field::new(ICEBERG_FILE_PATH_COLUMN_NAME, DataType::Utf8, false),
        Field::new(ICEBERG_FILE_POS_COLUMN_NAME, DataType::Int64, false),
    ];
    for (task, range) in [(data, 0..ROWS), (filtered, 150..780)] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(2)
                .with_batch_size(BATCH_SIZE),
        );
        let fields = std::iter::once(Field::new("id", DataType::Int64, false))
            .chain(path_and_pos.clone())
            .collect();
        ctx.register_table(
            "data",
            Arc::new(TestTableProvider::new(
                table.clone(),
                IcebergFileScanTask::Data(vec![task]),
                fields,
            )?),
        )?;
        ctx.register_table(
            "deletes",
            Arc::new(TestTableProvider::new(
                table.clone(),
                IcebergFileScanTask::PositionDelete(vec![deletes.clone()]),
                path_and_pos.to_vec(),
            )?),
        )?;

        assert_eq!(
            query_ids(&ctx, "select _iceberg_file_pos from data order by id").await?,
            range.clone().collect_vec()
        );
        // The join that the optimizer plans for the position deletes of a V2 table.
        assert_eq!(
            query_ids(
                &ctx,
                "select id from data left anti join deletes \
                 on data._iceberg_file_path = deletes._iceberg_file_path \
                 and data._iceberg_file_pos = deletes._iceberg_file_pos order by id"
            )
            .await?,
            range.filter(|id| !deleted.contains(id)).collect_vec()
        );
    }
    Ok(())
}
