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

use std::ops::Deref;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::Either;
use futures::prelude::stream::StreamExt;
use futures_async_stream::try_stream;
use futures_util::{TryStreamExt, pin_mut};
use prometheus::Histogram;
use risingwave_common::array::DataChunk;
use risingwave_common::bitmap::Bitmap;
use risingwave_common::catalog::{ColumnId, Field, Schema};
use risingwave_common::hash::VnodeCountCompat;
use risingwave_common::row::RowExt;
use risingwave_common::types::ScalarImpl;
use risingwave_hummock_sdk::{HummockReadEpoch, HummockVersionId};
use risingwave_pb::batch_plan::plan_node::NodeBody;
use risingwave_pb::common::{BatchQueryEpoch, batch_query_epoch};
use risingwave_pb::plan_common::StorageTableDesc;
use risingwave_storage::table::batch_table::BatchTable;
use risingwave_storage::table::collect_data_chunk;
use risingwave_storage::{StateStore, dispatch_state_store};

use super::{
    BoxedDataChunkStream, BoxedExecutor, BoxedExecutorBuilder, Executor, ExecutorBuilder, ScanRange,
};
use crate::build_scan_range_from_pb;
use crate::error::{BatchError, Result};
use crate::monitor::BatchMetrics;

pub struct LogRowSeqScanExecutor<S: StateStore> {
    chunk_size: usize,
    identity: String,
    // It is table schema + op column
    schema: Schema,

    /// Batch metrics.
    /// None: Local mode don't record metrics.
    metrics: Option<BatchMetrics>,

    table: BatchTable<S>,
    old_epoch: u64,
    new_epoch: u64,
    version_id: HummockVersionId,
    ordered: bool,
    scan_range: ScanRange,
    resume: Option<ResumeScan>,
}

struct ResumeScan {
    pk: Option<Bytes>,
    after_op: u32,
}

impl<S: StateStore> LogRowSeqScanExecutor<S> {
    fn new(
        table: BatchTable<S>,
        old_epoch: u64,
        new_epoch: u64,
        version_id: HummockVersionId,
        chunk_size: usize,
        identity: String,
        metrics: Option<BatchMetrics>,
        ordered: bool,
        scan_range: ScanRange,
        resume: Option<ResumeScan>,
    ) -> Self {
        let mut schema = table.schema().clone();
        schema.fields.push(Field::with_name(
            risingwave_common::types::DataType::Varchar,
            "op",
        ));
        if resume.is_some() {
            schema.fields.push(Field::with_name(
                risingwave_common::types::DataType::Bytea,
                "_rw_resume_position",
            ));
        }
        Self {
            chunk_size,
            identity,
            schema,
            metrics,
            table,
            old_epoch,
            new_epoch,
            version_id,
            ordered,
            scan_range,
            resume,
        }
    }
}

pub struct LogStoreRowSeqScanExecutorBuilder {}

impl BoxedExecutorBuilder for LogStoreRowSeqScanExecutorBuilder {
    async fn new_boxed_executor(
        source: &ExecutorBuilder<'_>,
        inputs: Vec<BoxedExecutor>,
    ) -> Result<BoxedExecutor> {
        ensure!(
            inputs.is_empty(),
            "LogStore row sequential scan should not have input executor!"
        );
        let log_store_seq_scan_node = try_match_expand!(
            source.plan_node().get_node_body().unwrap(),
            NodeBody::LogRowSeqScan
        )?;

        let table_desc: &StorageTableDesc = log_store_seq_scan_node.get_table_desc()?;
        let column_ids = log_store_seq_scan_node
            .column_ids
            .iter()
            .copied()
            .map(ColumnId::from)
            .collect();

        let vnodes = match &log_store_seq_scan_node.vnode_bitmap {
            Some(vnodes) => Some(Bitmap::from(vnodes).into()),
            // This is possible for dml. vnode_bitmap is not filled by scheduler.
            // Or it's single distribution, e.g., distinct agg. We scan in a single executor.
            None => Some(Bitmap::ones(table_desc.vnode_count()).into()),
        };

        let chunk_size = source.context().get_config().developer.chunk_size as u32;
        let metrics = source.context().batch_metrics();

        let Some(BatchQueryEpoch {
            epoch: Some(batch_query_epoch::Epoch::Committed(old_epoch)),
        }) = &log_store_seq_scan_node.old_epoch
        else {
            unreachable!("invalid old epoch: {:?}", log_store_seq_scan_node.old_epoch)
        };

        let Some(BatchQueryEpoch {
            epoch: Some(batch_query_epoch::Epoch::Committed(new_epoch)),
        }) = &log_store_seq_scan_node.new_epoch
        else {
            unreachable!("invalid new epoch: {:?}", log_store_seq_scan_node.new_epoch)
        };

        assert_eq!(old_epoch.hummock_version_id, new_epoch.hummock_version_id);
        let version_id = old_epoch.hummock_version_id;
        let old_epoch = old_epoch.epoch;
        let new_epoch = new_epoch.epoch;
        ensure!(
            !log_store_seq_scan_node.emit_resume_metadata || old_epoch == new_epoch,
            "subscription resume scans must read exactly one epoch"
        );
        ensure!(
            log_store_seq_scan_node.resume_after_op <= 1,
            "invalid subscription resume operation index"
        );

        let scan_range = log_store_seq_scan_node
            .scan_range
            .as_ref()
            .map(|scan_range| build_scan_range_from_pb(scan_range, table_desc))
            .unwrap_or_else(|| Ok(ScanRange::full()))?;

        dispatch_state_store!(source.context().state_store(), state_store, {
            let table = BatchTable::new_partial(state_store, column_ids, vnodes, table_desc);
            Ok(Box::new(LogRowSeqScanExecutor::new(
                table,
                old_epoch,
                new_epoch,
                version_id,
                chunk_size as usize,
                source.plan_node().get_identity().clone(),
                metrics,
                log_store_seq_scan_node.ordered,
                scan_range,
                log_store_seq_scan_node
                    .emit_resume_metadata
                    .then(|| ResumeScan {
                        pk: log_store_seq_scan_node.resume_pk.clone().map(Into::into),
                        after_op: log_store_seq_scan_node.resume_after_op,
                    }),
            )))
        })
    }
}
impl<S: StateStore> Executor for LogRowSeqScanExecutor<S> {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn identity(&self) -> &str {
        &self.identity
    }

    fn execute(self: Box<Self>) -> BoxedDataChunkStream {
        self.do_execute().boxed()
    }
}

impl<S: StateStore> LogRowSeqScanExecutor<S> {
    #[try_stream(ok = DataChunk, error = BatchError)]
    async fn do_execute(self: Box<Self>) {
        let Self {
            chunk_size,
            metrics,
            table,
            old_epoch,
            new_epoch,
            version_id,
            schema,
            ordered,
            scan_range,
            resume,
            ..
        } = *self;
        let table = std::sync::Arc::new(table);

        // Create collector.
        let histogram = metrics
            .as_ref()
            .map(|metrics| &metrics.executor_metrics().row_seq_scan_next_duration);
        // Range Scan
        // WARN: DO NOT use `select` to execute range scans concurrently
        //       it can consume too much memory if there're too many ranges.
        let stream = Self::execute_range(
            table.clone(),
            old_epoch,
            new_epoch,
            version_id,
            chunk_size,
            histogram,
            Arc::new(schema.clone()),
            ordered,
            scan_range,
            resume,
        );
        #[for_await]
        for chunk in stream {
            let chunk = chunk?;
            yield chunk;
        }
    }

    #[try_stream(ok = DataChunk, error = BatchError)]
    async fn execute_range(
        table: Arc<BatchTable<S>>,
        old_epoch: u64,
        new_epoch: u64,
        version_id: HummockVersionId,
        chunk_size: usize,
        histogram: Option<impl Deref<Target = Histogram>>,
        schema: Arc<Schema>,
        ordered: bool,
        scan_range: ScanRange,
        resume: Option<ResumeScan>,
    ) {
        let pk_prefix = scan_range.pk_prefix.clone();
        let range_bounds = scan_range.convert_to_range_bounds(&table);
        // Range Scan.
        let read_epoch = HummockReadEpoch::BatchQueryCommitted(new_epoch, version_id);
        let iter = if let Some(resume) = &resume {
            Either::Left(
                table
                    .batch_iter_keyed_log(old_epoch, read_epoch, resume.pk.as_ref())
                    .await?
                    .map_ok(|row| {
                        let (key, row) = row.into_parts();
                        (Some(key), row)
                    }),
            )
        } else {
            Either::Right(
                table
                    .batch_iter_log_with_pk_bounds(
                        old_epoch,
                        read_epoch,
                        ordered,
                        range_bounds,
                        pk_prefix,
                    )
                    .await?
                    .map_ok(|row| (None, row)),
            )
        };
        let iter = iter.flat_map(|r| {
            let resume = &resume;
            futures::stream::iter(std::iter::from_coroutine(
                #[coroutine]
                move || {
                    match r {
                        Ok((key, change_log_row)) => {
                            let skip = resume.as_ref().filter(|resume| {
                                resume
                                    .pk
                                    .as_deref()
                                    .zip(key.as_ref())
                                    .is_some_and(|(pk, key)| pk == key.key_part())
                            });
                            for (index, (op, row)) in
                                change_log_row.into_op_value_iter().enumerate()
                            {
                                if skip.is_some_and(|resume| index as u32 <= resume.after_op) {
                                    continue;
                                }
                                let op = Some(ScalarImpl::Utf8(op.to_varchar().into()));
                                let metadata = key.as_ref().map(|key| {
                                    let mut bytes = Vec::with_capacity(3 + key.key_part().len());
                                    bytes.extend(key.vnode_part().to_scalar().to_be_bytes());
                                    bytes.push(index as u8);
                                    bytes.extend(key.key_part());
                                    [Some(ScalarImpl::Bytea(bytes.into()))]
                                });
                                yield Ok(row.chain([op]).chain(metadata));
                            }
                        }
                        Err(e) => {
                            yield Err(e);
                        }
                    };
                },
            ))
        });

        pin_mut!(iter);
        loop {
            let timer = histogram.as_ref().map(|histogram| histogram.start_timer());

            let chunk = collect_data_chunk(&mut iter, &schema, Some(chunk_size))
                .await
                .map_err(BatchError::from)?;
            if let Some(timer) = timer {
                timer.observe_duration()
            }

            if let Some(chunk) = chunk {
                yield chunk
            } else {
                break;
            }
        }
    }
}
