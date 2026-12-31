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

use std::collections::{BTreeSet, HashMap};
use std::future::IntoFuture;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, bail};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, Stream, TryFutureExt};
use iceberg::io::{
    FileIOBuilder, FileMetadata, FileRead, S3_ACCESS_KEY_ID, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use itertools::Itertools;
use opendal::Operator;
use opendal::layers::{LoggingLayer, RetryLayer};
use opendal::services::{Azblob, Gcs, S3};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask, parquet_to_arrow_schema};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::schema::types::{SchemaDescriptor, Type};
use prometheus::core::GenericCounter;
use risingwave_common::array::StreamChunk;
use risingwave_common::array::arrow::IcebergArrowConvert;
use risingwave_common::array::arrow::arrow_schema_iceberg::Fields;
use risingwave_common::catalog::{ColumnDesc, ColumnId};
use risingwave_common::metrics::LabelGuardedMetric;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common::util::tokio_util::compat::FuturesAsyncReadCompatExt;
use url::Url;

use crate::error::ConnectorResult;
use crate::parser::ParquetParser;
use crate::parser::parquet_parser::{
    ParquetColumnMatch, ParquetMatchOutcome, match_parquet_columns,
};
use crate::source::{SourceColumnDesc, SourceColumnType, SourceContext};

pub struct ParquetFileReader {
    meta: FileMetadata,
    r: Box<dyn FileRead>,
}

impl ParquetFileReader {
    pub fn new(meta: FileMetadata, r: Box<dyn FileRead>) -> Self {
        Self { meta, r }
    }
}

impl AsyncFileReader for ParquetFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        Box::pin(
            self.r
                .read(range.start as _..range.end as _)
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err))),
        )
    }

    fn get_metadata(
        &mut self,
        _options: Option<&parquet::arrow::arrow_reader::ArrowReaderOptions>,
    ) -> BoxFuture<'_, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let reader = ParquetMetaDataReader::new();
            let size = self.meta.size;
            let meta = reader.load_and_finish(self, size).await?;

            Ok(Arc::new(meta))
        }
        .boxed()
    }
}

pub async fn create_parquet_stream_builder(
    s3_region: String,
    s3_access_key: String,
    s3_secret_key: String,
    location: String,
) -> Result<ParquetRecordBatchStreamBuilder<ParquetFileReader>, anyhow::Error> {
    let mut props = HashMap::new();
    props.insert(S3_REGION, s3_region.clone());
    props.insert(S3_ACCESS_KEY_ID, s3_access_key.clone());
    props.insert(S3_SECRET_ACCESS_KEY, s3_secret_key.clone());

    let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::s3()))
        .with_props(props)
        .build();
    let parquet_file = file_io.new_input(&location)?;

    let parquet_metadata = parquet_file.metadata().await?;
    let parquet_reader = parquet_file.reader().await?;
    let parquet_file_reader = ParquetFileReader::new(parquet_metadata, parquet_reader);

    ParquetRecordBatchStreamBuilder::new(parquet_file_reader)
        .await
        .map_err(Into::into)
}

pub fn new_s3_operator(
    s3_region: String,
    s3_access_key: String,
    s3_secret_key: String,
    bucket: String,
    s3_endpoint: String,
) -> ConnectorResult<Operator> {
    let mut builder = S3::default();
    builder = builder
        .region(&s3_region)
        .endpoint(&s3_endpoint)
        .access_key_id(&s3_access_key)
        .secret_access_key(&s3_secret_key)
        .bucket(&bucket)
        .disable_config_load();
    let op: Operator = Operator::new(builder)?
        .layer(LoggingLayer::default())
        .layer(RetryLayer::default());

    Ok(op)
}

pub fn new_gcs_operator(credential: String, bucket: String) -> ConnectorResult<Operator> {
    // Create gcs builder.
    let builder = Gcs::default().bucket(&bucket).credential(&credential);

    let operator: Operator = Operator::new(builder)?
        .layer(LoggingLayer::default())
        .layer(RetryLayer::default());
    Ok(operator)
}

pub fn new_azblob_operator(
    endpoint: String,
    account_name: String,
    account_key: String,
    container_name: String,
) -> ConnectorResult<Operator> {
    // Create azblob builder.
    let mut builder = Azblob::default();
    builder = builder
        .container(&container_name)
        .endpoint(&endpoint)
        .account_name(&account_name)
        .account_key(&account_key);

    let operator: Operator = Operator::new(builder)?
        .layer(LoggingLayer::default())
        .layer(RetryLayer::default());
    Ok(operator)
}

#[derive(Debug, Clone)]
pub enum FileScanBackend {
    S3,
    Gcs,
    Azblob,
}

pub fn extract_bucket_and_file_name(
    location: &str,
    file_scan_backend: &FileScanBackend,
) -> ConnectorResult<(String, String)> {
    let url = Url::parse(location)?;
    let bucket = url
        .host_str()
        .with_context(|| format!("Invalid url: {}, missing bucket", location))?
        .to_owned();
    let prefix = match file_scan_backend {
        FileScanBackend::S3 => format!("s3://{}/", bucket),
        FileScanBackend::Gcs => format!("gcs://{}/", bucket),
        FileScanBackend::Azblob => format!("azblob://{}/", bucket),
    };
    let file_name = location[prefix.len()..].to_string();
    Ok((bucket, file_name))
}

pub async fn list_data_directory(
    op: Operator,
    dir: String,
    file_scan_backend: &FileScanBackend,
) -> Result<Vec<String>, anyhow::Error> {
    let (bucket, file_name) = extract_bucket_and_file_name(&dir, file_scan_backend)?;
    let prefix = match file_scan_backend {
        FileScanBackend::S3 => format!("s3://{}/", bucket),
        FileScanBackend::Gcs => format!("gcs://{}/", bucket),
        FileScanBackend::Azblob => format!("azblob://{}/", bucket),
    };
    if dir.starts_with(&prefix) {
        op.list(&file_name).await.map_err(Into::into).map(|list| {
            list.into_iter()
                .map(|entry| prefix.clone() + entry.path())
                .collect()
        })
    } else {
        bail!("Invalid url: {}, should start with {}", dir, prefix)
    }
}

/// Decides which columns of a Parquet file to read for the declared `columns`.
///
/// Every declared column is matched against the file's top-level columns with
/// [`match_parquet_columns`]. Returns:
///
/// - `ProjectionMask`: selects the file columns that matched, so only these are read.
/// - `Vec<Option<usize>>`: for each declared column, its position in the record batches read with
///   the mask, or `None` if it did not match and the parser must fill it with NULL. The parser
///   relies on these positions because a batch only has the selected columns: a name that is
///   ambiguous or has the wrong type in the file could match another column there.
/// - `Vec<ParquetColumnMatch>`: for each declared column, the match outcome, so that the caller can
///   report which columns will be NULL-filled and why.
pub(crate) fn get_project_mask<'a>(
    columns: &'a [SourceColumnDesc],
    schema_descr: &SchemaDescriptor,
    file_columns: &'a Fields,
    case_insensitive: bool,
) -> ConnectorResult<(
    ProjectionMask,
    Vec<Option<usize>>,
    Vec<ParquetColumnMatch<'a>>,
)> {
    let column_matches = match_parquet_columns(columns, file_columns, case_insensitive);
    let arrow_indices = column_matches
        .iter()
        .map(|column_match| match column_match.outcome {
            ParquetMatchOutcome::Matched(index) => Some(index),
            _ => None,
        })
        .collect_vec();
    let projected_arrow_indices: BTreeSet<usize> =
        arrow_indices.iter().copied().flatten().collect();
    let batch_indices = arrow_indices
        .iter()
        .map(|arrow_index| arrow_index.map(|index| projected_arrow_indices.range(..index).count()))
        .collect();

    // Arrow leaves out some root columns when it converts the file schema, such as a struct without
    // fields, which shifts the positions of the columns after them. Reuse Arrow's own conversion to
    // find the root columns it keeps, so that `parquet_root_indices` lines up with the Arrow fields.
    let mut parquet_root_indices = Vec::with_capacity(file_columns.len());
    for (index, root) in schema_descr.root_schema().get_fields().iter().enumerate() {
        let root_schema = Type::group_type_builder(schema_descr.name())
            .with_fields(vec![root.clone()])
            .build()?;
        let root_descr = SchemaDescriptor::new(Arc::new(root_schema));
        if !parquet_to_arrow_schema(&root_descr, None)?
            .fields
            .is_empty()
        {
            parquet_root_indices.push(index);
        }
    }
    let projection_mask = ProjectionMask::roots(
        schema_descr,
        projected_arrow_indices
            .into_iter()
            .map(|index| parquet_root_indices[index]),
    );
    Ok((projection_mask, batch_indices, column_matches))
}

fn warn_null_filled_columns(
    column_matches: &[ParquetColumnMatch<'_>],
    file_name: &str,
    source_ctx: Option<&SourceContext>,
) {
    let null_filled_columns = column_matches
        .iter()
        .filter(|column_match| {
            column_match.column.column_type == SourceColumnType::Normal
                && column_match.column.additional_column.column_type.is_none()
        })
        .filter_map(|ParquetColumnMatch { column, outcome }| {
            let reason = match outcome {
                ParquetMatchOutcome::Matched(_) => return None,
                ParquetMatchOutcome::Missing => "missing from the file".to_owned(),
                ParquetMatchOutcome::TypeMismatch(file_column) => {
                    match file_column.extension_type_name() {
                        Some(extension) => format!(
                            "type in the file is {} with extension {}",
                            file_column.data_type(),
                            extension
                        ),
                        None => format!("type in the file is {}", file_column.data_type()),
                    }
                }
                ParquetMatchOutcome::Ambiguous => {
                    "matches more than one file column case-insensitively".to_owned()
                }
            };
            Some(format!("{} {}: {}", column.name, column.data_type, reason))
        })
        .collect_vec();
    if null_filled_columns.is_empty() {
        return;
    }
    let source_id = source_ctx.map(|ctx| ctx.source_id.to_string());
    let source_name = source_ctx.map(|ctx| ctx.source_name.as_str());
    let fragment_id = source_ctx.map(|ctx| ctx.fragment_id.to_string());
    tracing::warn!(
        file = file_name,
        source_id = source_id.as_deref(),
        source_name,
        fragment_id = fragment_id.as_deref(),
        columns = ?null_filled_columns,
        "parquet columns do not match the declared source schema; they will be NULL-filled",
    );
}

/// Reads a specified Parquet file and converts its content into a stream of chunks.
pub async fn read_parquet_file(
    op: Operator,
    file_name: String,
    parser_columns: Option<Vec<SourceColumnDesc>>,
    case_insensitive: bool,
    batch_size: usize,
    offset: usize,
    file_source_input_row_count_metrics: Option<
        LabelGuardedMetric<GenericCounter<prometheus::core::AtomicU64>>,
    >,
    null_filled_value_count_metrics: Option<
        LabelGuardedMetric<GenericCounter<prometheus::core::AtomicU64>>,
    >,
    source_ctx: Option<&SourceContext>,
) -> ConnectorResult<
    Pin<Box<dyn Stream<Item = Result<StreamChunk, crate::error::ConnectorError>> + Send>>,
> {
    let mut reader: tokio_util::compat::Compat<opendal::FuturesAsyncReader> = op
        .reader_with(&file_name)
        .into_future() // Unlike `rustc`, `try_stream` seems require manual `into_future`.
        .await?
        .into_futures_async_read(..)
        .await?
        .compat();
    let parquet_metadata = reader
        .get_metadata(None)
        .await
        .map_err(anyhow::Error::from)?;

    let file_metadata = parquet_metadata.file_metadata();
    {
        // Log parquet file-level metadata
        tracing::info!(
            "Reading parquet file: {}, from offset {}, num_row_groups={}, total_rows={}, kv_len={}",
            file_name,
            offset,
            parquet_metadata.row_groups().len(),
            file_metadata.num_rows(),
            file_metadata
                .key_value_metadata()
                .map(|m| m.len())
                .unwrap_or(0)
        );
        // Log each leaf column's path and types
        let schema_descr = file_metadata.schema_descr();
        for col in schema_descr.columns() {
            let path = col.path().string();
            let physical = col.physical_type();
            let logical = col.logical_type_ref();
            tracing::debug!(
                file = %file_name,
                column_path = path,
                physical_type = ?physical,
                logical_type = ?logical,
                type_length = ?col.type_length(),
                max_def_level = col.max_def_level(),
                max_rep_level = col.max_rep_level(),
                "Parquet file column schema: "
            );
        }
    }
    let converted_arrow_schema = parquet_to_arrow_schema(
        file_metadata.schema_descr(),
        file_metadata.key_value_metadata(),
    )?;
    let columns = match parser_columns {
        Some(columns) => columns,
        None => converted_arrow_schema
            .fields
            .iter()
            .enumerate()
            .map(|(index, field_ref)| {
                let data_type = IcebergArrowConvert
                    .type_from_field(field_ref)
                    .with_context(|| {
                        format!(
                            "cannot infer the RisingWave type of parquet column `{}` in file {}",
                            field_ref.name(),
                            file_name
                        )
                    })?;
                let column_desc = ColumnDesc::named(
                    field_ref.name().clone(),
                    ColumnId::new(index as i32),
                    data_type,
                );
                Ok(SourceColumnDesc::from(&column_desc))
            })
            .collect::<ConnectorResult<Vec<_>>>()?,
    };
    let (projection_mask, batch_indices, column_matches) = get_project_mask(
        &columns,
        file_metadata.schema_descr(),
        &converted_arrow_schema.fields,
        case_insensitive,
    )?;
    warn_null_filled_columns(&column_matches, &file_name, source_ctx);

    // For the Parquet format, we directly convert from a record batch to a stream chunk.
    // Therefore, the offset of the Parquet file represents the current position in terms of the number of rows read from the file.
    let record_batch_stream = ParquetRecordBatchStreamBuilder::new(reader)
        .await?
        .with_batch_size(batch_size)
        .with_projection(projection_mask)
        .with_offset(offset)
        .build()?;
    let columns = columns.into_iter().zip_eq_fast(batch_indices).collect();
    let parquet_parser = ParquetParser::new(columns, file_name, offset)?;
    let msg_stream: Pin<
        Box<dyn Stream<Item = Result<StreamChunk, crate::error::ConnectorError>> + Send>,
    > = parquet_parser.into_stream(
        record_batch_stream,
        file_source_input_row_count_metrics,
        null_filled_value_count_metrics,
    );
    Ok(msg_stream)
}

pub async fn get_parquet_fields(
    op: Operator,
    file_name: String,
) -> ConnectorResult<risingwave_common::array::arrow::arrow_schema_iceberg::Fields> {
    let mut reader: tokio_util::compat::Compat<opendal::FuturesAsyncReader> = op
        .reader_with(&file_name)
        .into_future() // Unlike `rustc`, `try_stream` seems require manual `into_future`.
        .await?
        .into_futures_async_read(..)
        .await?
        .compat();
    let parquet_metadata = reader.get_metadata(None).await?;

    let file_metadata = parquet_metadata.file_metadata();
    let converted_arrow_schema = parquet_to_arrow_schema(
        file_metadata.schema_descr(),
        file_metadata.key_value_metadata(),
    )?;
    let fields: risingwave_common::array::arrow::arrow_schema_iceberg::Fields =
        converted_arrow_schema.fields;
    Ok(fields)
}
