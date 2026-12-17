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

use std::time::Duration;

use anyhow::anyhow;
use iceberg::table::Table;
use iceberg::writer::PositionDeleteInput;
use risingwave_common::array::DataChunk;
use risingwave_common::catalog::Schema;
use risingwave_connector::sink::iceberg::{
    IcebergConfig, IcebergSinkWriterInner, PkIndexDataFileLocator, validate_table_schema,
};
use risingwave_connector::sink::{Result as SinkResult, SinkError, SinkWriterParam};
use risingwave_pb::connector_service::SinkMetadata;
use risingwave_pb::id::SinkId;
use risingwave_rpc_client::MetaClient;
use thiserror_ext::AsReport;

use super::load_table_at_least;
use super::writer::IcebergWriter;
use crate::executor::{StreamExecutorError, StreamExecutorResult};

/// Writes data files of the pk-index sink. The Iceberg table is not loaded at construction, but
/// in [`IcebergWriter::init`], after the executor has yielded its first barrier.
pub struct IcebergWriterImpl {
    config: IcebergConfig,
    sink_schema: Schema,
    writer_param: SinkWriterParam,
    meta_client: MetaClient,
    sink_id: SinkId,
    /// Built by [`IcebergWriter::init`].
    inner: Option<IcebergSinkWriterInner>,
}

impl IcebergWriterImpl {
    pub fn new(
        config: IcebergConfig,
        sink_schema: Schema,
        writer_param: SinkWriterParam,
        meta_client: MetaClient,
    ) -> Self {
        let sink_id = writer_param.sink_id;
        Self {
            config,
            sink_schema,
            writer_param,
            meta_client,
            sink_id,
            inner: None,
        }
    }

    fn inner(&mut self) -> StreamExecutorResult<&mut IcebergSinkWriterInner> {
        self.inner.as_mut().ok_or_else(|| {
            StreamExecutorError::sink_error(
                SinkError::Iceberg(anyhow!("pk-index writer used before init")),
                self.sink_id,
            )
        })
    }
}

/// Waits until meta has committed through `wait_epoch`, then loads the table and checks that
/// its schema matches the sink.
async fn load_table(
    config: &IcebergConfig,
    sink_schema: &Schema,
    meta_client: &MetaClient,
    sink_id: SinkId,
    wait_epoch: u64,
) -> SinkResult<Table> {
    const MAX_ATTEMPTS: usize = 5;
    const BACKOFF: Duration = Duration::from_millis(500);

    let expected_snapshot = meta_client
        .wait_iceberg_pk_index_sink_epoch(sink_id, wait_epoch)
        .await
        .map_err(|e| {
            SinkError::Iceberg(
                anyhow!(e).context("wait for pk-index sink commit epoch before loading table"),
            )
        })?;
    // Meta applies a schema change right after committing the snapshot of its epoch, so a
    // catalog that reflects the snapshot normally reflects the schema too. Still retry a few
    // times in case the catalog lags.
    let mut attempt = 1;
    loop {
        let table = load_table_at_least(config, expected_snapshot).await?;
        match validate_table_schema(&table, sink_schema) {
            Ok(()) => return Ok(table),
            Err(e) if attempt < MAX_ATTEMPTS => {
                tracing::warn!(
                    %sink_id,
                    attempt,
                    error = %e.as_report(),
                    "iceberg table schema does not match the pk-index sink yet, retrying"
                );
                attempt += 1;
                tokio::time::sleep(BACKOFF).await;
            }
            Err(e) => return Err(e),
        }
    }
}

#[async_trait::async_trait]
impl IcebergWriter for IcebergWriterImpl {
    async fn init(
        &mut self,
        wait_epoch: u64,
    ) -> StreamExecutorResult<Option<PkIndexDataFileLocator>> {
        let sink_id = self.sink_id;
        let table = load_table(
            &self.config,
            &self.sink_schema,
            &self.meta_client,
            sink_id,
            wait_epoch,
        )
        .await
        .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?;
        let data_file_locator = self
            .config
            .pk_index_stores_file_uuid()
            .then(|| PkIndexDataFileLocator::new(table.metadata()))
            .transpose()
            .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?;
        let inner =
            IcebergSinkWriterInner::build_append_only(&self.config, table, &self.writer_param)
                .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?;
        self.inner = Some(inner);
        Ok(data_file_locator)
    }

    async fn write_chunk(
        &mut self,
        chunk: DataChunk,
    ) -> StreamExecutorResult<Vec<PositionDeleteInput>> {
        let sink_id = self.sink_id;
        let positions = self
            .inner()?
            .write_batch_with_position(chunk.into())
            .await
            .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?;
        Ok(positions)
    }

    async fn flush(&mut self) -> StreamExecutorResult<Option<SinkMetadata>> {
        let sink_id = self.sink_id;
        let inner = self.inner()?;
        let Some(data_files) = inner
            .close()
            .await
            .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?
        else {
            return Ok(None);
        };
        if data_files.is_empty() {
            return Ok(None);
        }

        let metadata = inner
            .generate_commit_metadata(data_files)
            .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?;

        Ok(Some(metadata))
    }
}
