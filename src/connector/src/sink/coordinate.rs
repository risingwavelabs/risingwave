// Copyright 2023 RisingWave Labs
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

use std::cmp::Ordering;
use std::future::pending;
use std::num::NonZeroU64;
use std::time::Instant;

use anyhow::anyhow;
use async_trait::async_trait;
use risingwave_common::bail;
use risingwave_common::bitmap::Bitmap;
use risingwave_pb::connector_service::SinkMetadata;
use risingwave_rpc_client::CoordinatorStreamHandle;
use tracing::{info, warn};

use super::{
    LogSinker, SinkCoordinationRpcClientEnum, SinkLogReader, SinkWriterMetrics, SinkWriterParam,
};
use crate::sink::decouple_checkpoint_log_sink::should_force_commit_on_checkpoint_barrier;
use crate::sink::writer::SinkWriter;
use crate::sink::{LogStoreReadItem, Result, SinkError, SinkParam, TruncateOffset};

pub struct CoordinatedLogSinker<W: SinkWriter<CommitMetadata = Option<SinkMetadata>>> {
    writer: W,
    sink_coordinate_client: SinkCoordinationRpcClientEnum,
    param: SinkParam,
    vnode_bitmap: Bitmap,
    commit_checkpoint_interval: NonZeroU64,
    sink_decouple: bool,
    sink_writer_metrics: SinkWriterMetrics,
}

impl<W: SinkWriter<CommitMetadata = Option<SinkMetadata>>> CoordinatedLogSinker<W> {
    pub async fn new(
        writer_param: &SinkWriterParam,
        param: SinkParam,
        writer: W,
        commit_checkpoint_interval: NonZeroU64,
    ) -> Result<Self> {
        Ok(Self {
            writer,
            sink_coordinate_client: writer_param
                .meta_client
                .as_ref()
                .ok_or_else(|| anyhow!("should have meta client"))?
                .clone()
                .sink_coordinate_client()
                .await,
            param,
            vnode_bitmap: writer_param.vnode_bitmap.clone(),
            commit_checkpoint_interval,
            sink_decouple: writer_param.sink_decouple,
            sink_writer_metrics: SinkWriterMetrics::new(writer_param),
        })
    }
}

#[async_trait]
impl<W: SinkWriter<CommitMetadata = Option<SinkMetadata>>> LogSinker for CoordinatedLogSinker<W> {
    async fn consume_log_and_sink(self, log_reader: impl SinkLogReader) -> Result<!> {
        let (coordinator_stream_handle, log_store_rewind_start_epoch) = self
            .sink_coordinate_client
            .clone()
            .new_stream_handle(&self.param, self.vnode_bitmap.clone())
            .await?;
        self.consume_with_coordinator(
            coordinator_stream_handle,
            log_store_rewind_start_epoch,
            log_reader,
        )
        .await
    }
}

impl<W: SinkWriter<CommitMetadata = Option<SinkMetadata>>> CoordinatedLogSinker<W> {
    async fn consume_with_coordinator(
        self,
        mut coordinator_stream_handle: CoordinatorStreamHandle,
        log_store_rewind_start_epoch: Option<u64>,
        mut log_reader: impl SinkLogReader,
    ) -> Result<!> {
        let mut sink_writer = self.writer;
        log_reader.start_from(log_store_rewind_start_epoch).await?;
        let mut first_item = log_reader.next_item().await?;
        if let (Some(log_store_rewind_start_epoch), (first_epoch, _)) =
            (log_store_rewind_start_epoch, &first_item)
        {
            if log_store_rewind_start_epoch >= *first_epoch {
                bail!(
                    "log_store_rewind_start_epoch {} not later than first_epoch {}",
                    log_store_rewind_start_epoch,
                    first_epoch
                );
            }
        } else {
            let &(initial_epoch, _) = &first_item;
            let aligned_initial_epoch = coordinator_stream_handle
                .align_initial_epoch(initial_epoch)
                .await?;
            if initial_epoch != aligned_initial_epoch {
                warn!(
                    initial_epoch,
                    aligned_initial_epoch,
                    sink_id = %self.param.sink_id,
                    "initial epoch not matched aligned initial epoch"
                );
                let mut peeked_first = Some(first_item);
                first_item = loop {
                    let (epoch, item) = if let Some(peeked_first) = peeked_first.take() {
                        peeked_first
                    } else {
                        log_reader.next_item().await?
                    };
                    match epoch.cmp(&aligned_initial_epoch) {
                        Ordering::Less => {
                            continue;
                        }
                        Ordering::Equal => {
                            break (epoch, item);
                        }
                        Ordering::Greater => {
                            return Err(anyhow!(
                                "initial epoch {} greater than aligned initial epoch {}",
                                initial_epoch,
                                aligned_initial_epoch
                            )
                            .into());
                        }
                    }
                };
            }
        }

        let mut first_item = Some(first_item);

        #[derive(Debug)]
        enum LogConsumerState {
            /// Mark that the log consumer is not initialized yet
            Uninitialized,

            /// Mark that a new epoch has begun.
            EpochBegun { curr_epoch: u64 },

            /// Mark that the consumer has just received a barrier
            BarrierReceived { prev_epoch: u64 },
        }

        let mut state = LogConsumerState::Uninitialized;

        let mut current_checkpoint: u64 = 0;
        let commit_checkpoint_interval = self.commit_checkpoint_interval;
        let sink_writer_metrics = self.sink_writer_metrics;
        // Epochs up to the rewind start epoch are not read again, and are truncated together with
        // the first epoch after it.
        let mut truncated_epoch = log_store_rewind_start_epoch.unwrap_or(0);

        loop {
            let (epoch, item) = if let Some(item) = first_item.take() {
                item
            } else {
                log_reader.next_item().await?
            };

            // begin_epoch when not previously began
            state = match state {
                LogConsumerState::Uninitialized => {
                    sink_writer.begin_epoch(epoch).await?;
                    LogConsumerState::EpochBegun { curr_epoch: epoch }
                }
                LogConsumerState::EpochBegun { curr_epoch } => {
                    assert!(
                        epoch >= curr_epoch,
                        "new epoch {} should not be below the current epoch {}",
                        epoch,
                        curr_epoch
                    );
                    LogConsumerState::EpochBegun { curr_epoch: epoch }
                }
                LogConsumerState::BarrierReceived { prev_epoch, .. } => {
                    assert!(
                        epoch > prev_epoch,
                        "new epoch {} should be greater than prev epoch {}",
                        epoch,
                        prev_epoch
                    );

                    sink_writer.begin_epoch(epoch).await?;
                    LogConsumerState::EpochBegun { curr_epoch: epoch }
                }
            };
            match item {
                LogStoreReadItem::StreamChunk { chunk, .. } => {
                    if let Err(e) = sink_writer.write_batch(chunk).await {
                        sink_writer.abort().await?;
                        return Err(e);
                    }
                }
                LogStoreReadItem::Barrier {
                    is_checkpoint,
                    new_vnode_bitmap,
                    is_stop,
                    schema_change,
                } => {
                    let prev_epoch = match state {
                        LogConsumerState::EpochBegun { curr_epoch } => curr_epoch,
                        _ => unreachable!("epoch must have begun before handling barrier"),
                    };
                    if is_checkpoint {
                        current_checkpoint += 1;
                        if current_checkpoint >= commit_checkpoint_interval.get()
                            || should_force_commit_on_checkpoint_barrier(
                                new_vnode_bitmap.is_some(),
                                is_stop,
                                schema_change.is_some(),
                            )
                        {
                            let start_time = Instant::now();
                            let metadata = sink_writer.barrier(true).await?;
                            let metadata = metadata.ok_or_else(|| {
                                SinkError::Coordinator(anyhow!(
                                    "should get metadata on checkpoint barrier"
                                ))
                            })?;
                            if schema_change.is_some() {
                                tracing::info!(
                                    sink_id = %self.param.sink_id,
                                    ?schema_change,
                                    "schema change received for coordinated log sinker"
                                );
                                assert!(
                                    is_stop,
                                    "schema change should stop current sink for sink {}",
                                    self.param.sink_id
                                );
                            }
                            let committed_epoch = coordinator_stream_handle
                                .commit(epoch, metadata, schema_change)
                                .await?;
                            sink_writer_metrics
                                .sink_commit_duration
                                .observe(start_time.elapsed().as_secs_f64());

                            current_checkpoint = 0;
                            if let Some(new_vnode_bitmap) = new_vnode_bitmap {
                                let epoch = coordinator_stream_handle
                                    .update_vnode_bitmap(&new_vnode_bitmap)
                                    .await?;
                                if epoch != prev_epoch {
                                    bail!(
                                        "newly start epoch {} after update vnode bitmap not matched with prev_epoch {}",
                                        epoch,
                                        prev_epoch
                                    );
                                }
                            }
                            if is_stop {
                                coordinator_stream_handle.stop().await?;
                                info!(
                                    sink_id = %self.param.sink_id,
                                    "coordinated log sinker stops"
                                );
                                log_reader.truncate(TruncateOffset::Barrier { epoch })?;
                                return pending().await;
                            }
                            // Batch queries on append-only Iceberg engine tables read the rows that
                            // are not in Iceberg yet from the log store, so keep them until they are
                            // committed. Without decoupling, the barrier waits for the truncation
                            // and the external commit waits for the barrier, so do not wait here.
                            let truncate_epoch = match committed_epoch {
                                Some(committed_epoch) if self.sink_decouple => committed_epoch,
                                _ => epoch,
                            };
                            if truncate_epoch > truncated_epoch {
                                log_reader.truncate(TruncateOffset::Barrier {
                                    epoch: truncate_epoch,
                                })?;
                                truncated_epoch = truncate_epoch;
                            }
                        } else {
                            let metadata = sink_writer.barrier(false).await?;
                            if let Some(metadata) = metadata {
                                warn!(?metadata, "get metadata on non-checkpoint barrier");
                            }
                        }
                    } else {
                        let metadata = sink_writer.barrier(false).await?;
                        if let Some(metadata) = metadata {
                            warn!(?metadata, "get metadata on non-checkpoint barrier");
                        }
                    }
                    state = LogConsumerState::BarrierReceived { prev_epoch }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use risingwave_common::array::StreamChunk;
    use risingwave_pb::connector_service::coordinate_response::{
        CommitResponse, StartCoordinationResponse,
    };
    use risingwave_pb::connector_service::{
        CoordinateRequest, CoordinateResponse, coordinate_request, coordinate_response,
    };
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    use super::*;
    use crate::sink::log_store::LogStoreResult;
    use crate::sink::mock_coordination_client::MockMetaClient;
    use crate::sink::{SinglePhaseCommitCoordinator, SinkCommitCoordinator, SinkMetaClient};

    struct EmptyWriter;

    #[async_trait]
    impl SinkWriter for EmptyWriter {
        type CommitMetadata = Option<SinkMetadata>;

        async fn begin_epoch(&mut self, _epoch: u64) -> Result<()> {
            Ok(())
        }

        async fn write_batch(&mut self, _chunk: StreamChunk) -> Result<()> {
            Ok(())
        }

        async fn barrier(&mut self, is_checkpoint: bool) -> Result<Option<SinkMetadata>> {
            Ok(is_checkpoint.then(SinkMetadata::default))
        }
    }

    /// Only needed to build a `CoordinatedLogSinker`. The tests script the coordinator responses.
    struct UnusedCoordinator;

    #[async_trait]
    impl SinglePhaseCommitCoordinator for UnusedCoordinator {
        async fn init(&mut self) -> Result<()> {
            unreachable!()
        }

        async fn commit_data(&mut self, _epoch: u64, _metadata: Vec<SinkMetadata>) -> Result<()> {
            unreachable!()
        }
    }

    /// Returns checkpoint barriers of the given epochs, and fails after the last one.
    struct BarrierReader<'a> {
        epochs: VecDeque<u64>,
        stop_at: Option<u64>,
        truncated: &'a mut Vec<u64>,
    }

    impl SinkLogReader for BarrierReader<'_> {
        async fn start_from(&mut self, _start_offset: Option<u64>) -> LogStoreResult<()> {
            Ok(())
        }

        async fn next_item(&mut self) -> LogStoreResult<(u64, LogStoreReadItem)> {
            let epoch = self.epochs.pop_front().ok_or_else(|| anyhow!("no item"))?;
            let item = LogStoreReadItem::Barrier {
                is_checkpoint: true,
                new_vnode_bitmap: None,
                is_stop: self.stop_at == Some(epoch),
                schema_change: None,
            };
            Ok((epoch, item))
        }

        fn truncate(&mut self, offset: TruncateOffset) -> LogStoreResult<()> {
            let TruncateOffset::Barrier { epoch } = offset else {
                unreachable!()
            };
            // Same check as in `KvLogStoreReader`.
            assert!(self.truncated.last().is_none_or(|last| *last < epoch));
            self.truncated.push(epoch);
            Ok(())
        }
    }

    /// Runs the sinker on `(epoch, committed_epoch in the acknowledgement)` and returns the epochs at
    /// which it truncated the log store.
    async fn run(
        sink_decouple: bool,
        rewind_start_epoch: Option<u64>,
        stop_at: Option<u64>,
        acks: &[(u64, Option<u64>)],
    ) -> Vec<u64> {
        let meta_client = SinkMetaClient::MockMetaClient(MockMetaClient::new(
            SinkCommitCoordinator::SinglePhase(Box::new(UnusedCoordinator)),
        ));
        let writer_param = SinkWriterParam {
            meta_client: Some(meta_client),
            sink_decouple,
            ..SinkWriterParam::for_test()
        };
        let param = SinkParam {
            sink_id: writer_param.sink_id,
            sink_name: "test".to_owned(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: crate::sink::catalog::SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".to_owned(),
            sink_from_name: "test".to_owned(),
        };
        let sinker = CoordinatedLogSinker::new(
            &writer_param,
            param.clone(),
            EmptyWriter,
            NonZeroU64::new(1).unwrap(),
        )
        .await
        .unwrap();

        let mut committed_epochs: VecDeque<_> = acks.iter().map(|(_, epoch)| *epoch).collect();
        let (handle, rewind_start_epoch) = CoordinatorStreamHandle::new_with_init_stream(
            param.to_proto(),
            writer_param.vnode_bitmap.clone(),
            |mut request_rx: mpsc::Receiver<CoordinateRequest>| async move {
                let (response_tx, response_rx) = mpsc::unbounded_channel();
                tokio::spawn(async move {
                    while let Some(request) = request_rx.recv().await {
                        let response = match request.msg.unwrap() {
                            coordinate_request::Msg::StartRequest(_) => {
                                coordinate_response::Msg::StartResponse(StartCoordinationResponse {
                                    log_store_rewind_start_epoch: rewind_start_epoch,
                                })
                            }
                            coordinate_request::Msg::AlignInitialEpochRequest(epoch) => {
                                coordinate_response::Msg::AlignInitialEpochResponse(epoch)
                            }
                            coordinate_request::Msg::CommitRequest(request) => {
                                coordinate_response::Msg::CommitResponse(CommitResponse {
                                    epoch: request.epoch,
                                    committed_epoch: committed_epochs.pop_front().unwrap(),
                                })
                            }
                            coordinate_request::Msg::Stop(_) => {
                                coordinate_response::Msg::Stopped(true)
                            }
                            coordinate_request::Msg::UpdateVnodeRequest(_) => unreachable!(),
                        };
                        let _ = response_tx.send(Ok(CoordinateResponse {
                            msg: Some(response),
                        }));
                    }
                });
                Ok(tonic::Response::new(UnboundedReceiverStream::new(
                    response_rx,
                )))
            },
        )
        .await
        .unwrap();

        let mut truncated = vec![];
        let reader = BarrierReader {
            epochs: acks.iter().map(|(epoch, _)| *epoch).collect(),
            stop_at,
            truncated: &mut truncated,
        };
        let consume = sinker.consume_with_coordinator(handle, rewind_start_epoch, reader);
        // A stopped sinker never returns.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(200), consume).await;
        truncated
    }

    #[tokio::test]
    async fn test_truncate_only_committed_epochs() {
        // The commit of epoch 2 is slow: nothing after epoch 1 is truncated until it finishes.
        let acks = [
            (1, Some(0)),
            (2, Some(1)),
            (3, Some(1)),
            (4, Some(1)),
            (5, Some(4)),
        ];
        assert_eq!(run(true, None, None, &acks).await, [1, 4]);
    }

    #[tokio::test]
    async fn test_truncate_after_recovery() {
        // Epoch 2 was acknowledged before the recovery, but only epoch 1 was committed. Epoch 2 is
        // truncated together with epoch 3, once both are committed.
        let acks = [(3, Some(1)), (4, Some(2)), (5, Some(3))];
        assert_eq!(run(true, Some(2), None, &acks).await, [3]);
        // The commit of epoch 2 finished before the writer started again.
        let acks = [(3, Some(2)), (4, Some(3))];
        assert_eq!(run(true, Some(2), None, &acks).await, [3]);
    }

    #[tokio::test]
    async fn test_truncate_acknowledged_epochs() {
        let acks = [(1, Some(0)), (2, Some(0))];
        // Without decoupling, the barrier waits for the truncation.
        assert_eq!(run(false, None, None, &acks).await, [1, 2]);
        // A stop barrier can wait for the truncation as well.
        assert_eq!(run(true, None, Some(2), &acks).await, [2]);
        // A meta node of an older version does not send the committed epoch.
        assert_eq!(run(true, None, None, &[(1, None), (2, None)]).await, [1, 2]);
    }
}
