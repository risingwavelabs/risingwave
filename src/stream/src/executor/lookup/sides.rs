// Copyright 2022 RisingWave Labs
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

use std::collections::VecDeque;
use std::ops::Bound;
use std::pin::Pin;

use anyhow::Context;
use either::Either;
use futures::future::select;
use futures::{Stream, StreamExt, future};
use futures_async_stream::try_stream;
use risingwave_common::array::StreamChunk;
use risingwave_common::bail;
use risingwave_common::catalog::ColumnDesc;
use risingwave_common::row::OwnedRow;
use risingwave_common::types::DataType;
use risingwave_common::util::sort_util::ColumnOrder;
use risingwave_pb::stream_plan::lookup_node::ReceiveFirst;
use risingwave_storage::StateStore;
use risingwave_storage::row_serde::value_serde::ValueRowSerde;
use risingwave_storage::store::PrefetchOptions;

use crate::common::table::state_table::{ReplicatedStateTable, RowStream};
use crate::executor::error::StreamExecutorError;
use crate::executor::{Barrier, BoxedMessageStream, Message, MessageStream, StreamExecutorResult};

/// Join side of Arrange Executor's stream
pub(crate) struct ArrangeJoinSide<S: StateStore, SD: ValueRowSerde> {
    /// The primary key indices of this side, used for state store
    pub pk_indices: Vec<usize>,

    /// The datatype of columns in arrangement
    pub col_types: Vec<DataType>,

    /// The column descriptors of columns in arrangement
    pub col_descs: Vec<ColumnDesc>,

    /// Order rules of the arrangement (only join key is needed, pk should not be included, used
    /// for lookup)
    pub order_rules: Vec<ColumnOrder>,

    /// The columns of the join key, in the order of `order_rules`.
    pub key_indices: Vec<usize>,

    /// Whether to join with the arrangement of the current epoch
    pub use_current_epoch: bool,

    pub state_table: ReplicatedStateTable<S, SD>,
}

impl<S: StateStore, SD: ValueRowSerde> ArrangeJoinSide<S, SD> {
    /// The rows of the arrangement for a join key.
    pub async fn rows(&self, key: &OwnedRow) -> StreamExecutorResult<impl RowStream<'_>> {
        self.state_table
            .iter_with_prefix(
                key,
                &(Bound::<OwnedRow>::Unbounded, Bound::<OwnedRow>::Unbounded),
                PrefetchOptions::default(),
            )
            .await
    }
}

pub type BarrierAlignedMessage = Either<Message, Message>;

#[try_stream(ok = Message, error = StreamExecutorError)]
pub async fn poll_until_barrier(stream: impl MessageStream, expected_barrier: Barrier) {
    #[for_await]
    for item in stream {
        match item? {
            Message::Watermark(_) => {
                // TODO: https://github.com/risingwavelabs/risingwave/issues/6042
            }
            c @ Message::Chunk(_) => yield c,
            Message::Barrier(b) => {
                if b.epoch != expected_barrier.epoch {
                    return Err(StreamExecutorError::align_barrier(expected_barrier, b));
                } else {
                    yield Message::Barrier(b);
                    break;
                }
            }
        }
    }
}

/// A biased barrier aligner which prefers message from the right side. Barrier message will be
/// available for both left and right side, instead of being combined.
#[try_stream(ok = BarrierAlignedMessage, error = StreamExecutorError)]
pub async fn align_barrier(mut left: BoxedMessageStream, mut right: BoxedMessageStream) {
    enum SideStatus {
        LeftBarrier,
        RightBarrier,
    }

    'outer: loop {
        let (side_status, side_barrier) = 'inner: loop {
            // Prefer right
            let select_result = match select(right.next(), left.next()).await {
                future::Either::Left(x) => future::Either::Right(x),
                future::Either::Right(x) => future::Either::Left(x),
            };
            match select_result {
                future::Either::Left((None, _)) => {
                    // left stream end, passthrough right chunks
                    while let Some(msg) = right.next().await {
                        match msg? {
                            w @ Message::Watermark(_) => yield Either::Left(w),
                            c @ Message::Chunk(_) => yield Either::Left(c),
                            Message::Barrier(_) => {
                                bail!("right barrier received while left stream end");
                            }
                        }
                    }
                    break 'outer;
                }
                future::Either::Right((None, _)) => {
                    // right stream end, passthrough left chunks
                    while let Some(msg) = left.next().await {
                        match msg? {
                            w @ Message::Watermark(_) => yield Either::Right(w),
                            c @ Message::Chunk(_) => yield Either::Right(c),
                            Message::Barrier(_) => {
                                bail!("left barrier received while right stream end");
                            }
                        }
                    }
                    break 'outer;
                }
                future::Either::Left((Some(msg), _)) => match msg? {
                    w @ Message::Watermark(_) => yield Either::Left(w),
                    c @ Message::Chunk(_) => yield Either::Left(c),
                    Message::Barrier(b) => {
                        yield Either::Left(Message::Barrier(b.clone()));
                        break 'inner (SideStatus::LeftBarrier, b);
                    }
                },
                future::Either::Right((Some(msg), _)) => match msg? {
                    w @ Message::Watermark(_) => yield Either::Right(w),
                    c @ Message::Chunk(_) => yield Either::Right(c),
                    Message::Barrier(b) => {
                        yield Either::Right(Message::Barrier(b.clone()));
                        break 'inner (SideStatus::RightBarrier, b);
                    }
                },
            }
        };

        match side_status {
            SideStatus::LeftBarrier => {
                #[for_await]
                for item in poll_until_barrier(right.by_ref(), side_barrier) {
                    yield Either::Right(item?);
                }
            }
            SideStatus::RightBarrier => {
                #[for_await]
                for item in poll_until_barrier(left.by_ref(), side_barrier) {
                    yield Either::Left(item?);
                }
            }
        }
    }
}

/// What a lookup has received of an epoch, and not processed yet.
#[derive(Default)]
pub struct EpochInput {
    pub stream_chunks: VecDeque<StreamChunk>,
    pub arrangement_chunks: Vec<StreamChunk>,
    stream_barrier: Option<Barrier>,
    arrangement_barrier: Option<Barrier>,
}

impl EpochInput {
    /// Receives the next message. Cancellation safe.
    pub async fn receive(
        &mut self,
        mut input: Pin<&mut impl Stream<Item = StreamExecutorResult<BarrierAlignedMessage>>>,
    ) -> StreamExecutorResult<()> {
        match input
            .next()
            .await
            .context("unexpected close of barrier aligner")??
        {
            Either::Left(Message::Chunk(chunk)) => self.stream_chunks.push_back(chunk),
            Either::Right(Message::Chunk(chunk)) => self.arrangement_chunks.push(chunk),
            Either::Left(Message::Barrier(barrier)) => self.stream_barrier = Some(barrier),
            Either::Right(Message::Barrier(barrier)) => self.arrangement_barrier = Some(barrier),
            Either::Left(Message::Watermark(_)) | Either::Right(Message::Watermark(_)) => {
                // TODO: https://github.com/risingwavelabs/risingwave/issues/6042
            }
        }
        Ok(())
    }

    /// Whether the inputs in `receive_first` have finished the epoch. No row is joined before.
    ///
    /// The output of a lookup can be blocked until other lookups with the same inputs have finished
    /// the epoch, so a lookup that stopped receiving meanwhile would make them wait forever.
    pub fn has_received(&self, receive_first: ReceiveFirst) -> bool {
        match receive_first {
            ReceiveFirst::None => true,
            ReceiveFirst::Both | ReceiveFirst::Unspecified => self.is_finished(),
        }
    }

    pub fn is_finished(&self) -> bool {
        self.stream_barrier.is_some() && self.arrangement_barrier.is_some()
    }

    /// The barrier that ends the epoch.
    pub fn into_barrier(self) -> Barrier {
        self.stream_barrier.expect("should have finished the epoch")
    }
}

impl<S: StateStore, SD: ValueRowSerde> std::fmt::Debug for ArrangeJoinSide<S, SD> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrangeJoinSide")
            .field("pk_indices", &self.pk_indices)
            .field("col_types", &self.col_types)
            .field("col_descs", &self.col_descs)
            .field("order_rules", &self.order_rules)
            .field("use_current_epoch", &self.use_current_epoch)
            .finish()
    }
}
