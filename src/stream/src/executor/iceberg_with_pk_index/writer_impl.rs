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

use anyhow::Context;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::writer::PositionDeleteInput;
use risingwave_common::array::DataChunk;
use risingwave_connector::sink::iceberg::{
    IcebergConfig, IcebergSinkWriterInner, PkIndexDataFileLocator, create_and_validate_table_impl,
    try_matches_arrow_schema,
};
use risingwave_connector::sink::{SinkParam, SinkWriterParam};
use risingwave_pb::connector_service::SinkMetadata;
use risingwave_pb::id::SinkId;
use risingwave_rpc_client::MetaClient;

use super::load_table_at_least_with_schema;
use super::writer::IcebergWriter;
use crate::executor::{Barrier, StreamExecutorError, StreamExecutorResult};

pub struct IcebergWriterImpl {
    inner: Option<IcebergSinkWriterInner>,
    init: Option<(IcebergConfig, SinkParam, SinkWriterParam, MetaClient)>,
    sink_id: SinkId,
}

impl IcebergWriterImpl {
    pub fn new(
        config: IcebergConfig,
        sink_param: SinkParam,
        writer_param: SinkWriterParam,
        meta_client: MetaClient,
    ) -> Self {
        Self {
            sink_id: writer_param.sink_id,
            init: Some((config, sink_param, writer_param, meta_client)),
            inner: None,
        }
    }
}

#[async_trait::async_trait]
impl IcebergWriter for IcebergWriterImpl {
    async fn init(
        &mut self,
        barrier: &Barrier,
    ) -> StreamExecutorResult<Option<PkIndexDataFileLocator>> {
        let (config, sink_param, writer_param, meta_client) =
            self.init.take().expect("writer initialized twice");
        let sink_id = self.sink_id;
        let table = if barrier.as_sink_schema_change(sink_id).is_some() {
            // Waiting before yielding the barrier would deadlock its own checkpoint.
            let committed = meta_client
                .wait_iceberg_pk_index_sink_epoch(sink_id, barrier.epoch.prev)
                .await
                .map_err(anyhow::Error::new)
                .context("wait for Iceberg schema change")?;
            load_table_at_least_with_schema(
                &config,
                committed.snapshot_id,
                Some(committed.schema_id),
            )
            .await
            .and_then(|table| {
                // Rows are converted to Arrow by position, so the column order must match too.
                let arrow_schema = schema_to_arrow_schema(table.metadata().current_schema())?;
                try_matches_arrow_schema(&sink_param.schema(), &arrow_schema)?;
                Ok(table)
            })
        } else {
            create_and_validate_table_impl(&config, &sink_param).await
        }
        .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?;
        let locator = if config.pk_index_stores_file_uuid() {
            Some(
                PkIndexDataFileLocator::new(table.metadata())
                    .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?,
            )
        } else {
            None
        };
        self.inner = Some(
            IcebergSinkWriterInner::build_append_only(&config, table, &writer_param)
                .map_err(|e| StreamExecutorError::sink_error(e, sink_id))?,
        );
        Ok(locator)
    }

    async fn write_chunk(
        &mut self,
        chunk: DataChunk,
    ) -> StreamExecutorResult<Vec<PositionDeleteInput>> {
        let positions = self
            .inner
            .as_mut()
            .expect("writer initialized before input")
            .write_batch_with_position(chunk.into())
            .await
            .map_err(|e| StreamExecutorError::sink_error(e, self.sink_id))?;
        Ok(positions)
    }

    async fn flush(&mut self) -> StreamExecutorResult<Option<SinkMetadata>> {
        let Some(data_files) = self
            .inner
            .as_mut()
            .expect("writer initialized before input")
            .close()
            .await
            .map_err(|e| StreamExecutorError::sink_error(e, self.sink_id))?
        else {
            return Ok(None);
        };
        if data_files.is_empty() {
            return Ok(None);
        }

        let metadata = self
            .inner
            .as_ref()
            .expect("writer initialized before input")
            .generate_commit_metadata(data_files)
            .map_err(|e| StreamExecutorError::sink_error(e, self.sink_id))?;

        Ok(Some(metadata))
    }
}
