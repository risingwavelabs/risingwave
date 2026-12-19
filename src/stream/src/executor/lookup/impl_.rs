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

use std::mem::take;

use itertools::Itertools;
use risingwave_common::catalog::ColumnDesc;
use risingwave_common::util::iter_util::ZipEqDebug;
use risingwave_common::util::sort_util::ColumnOrder;
use risingwave_pb::stream_plan::lookup_node::ReceiveFirst;
use risingwave_storage::row_serde::value_serde::ValueRowSerde;

use crate::common::metrics::MetricsInfo;
use crate::common::table::state_table::ReplicatedStateTable;
use crate::executor::join::builder::JoinStreamChunkBuilder;
use crate::executor::lookup::LookupExecutor;
use crate::executor::lookup::cache::LookupCache;
use crate::executor::lookup::join::StreamJoinSide;
use crate::executor::lookup::sides::{ArrangeJoinSide, EpochInput, align_barrier};
use crate::executor::prelude::*;

/// Parameters for [`LookupExecutor`].
pub struct LookupExecutorParams<S: StateStore, SD: ValueRowSerde> {
    pub ctx: ActorContextRef,
    pub info: ExecutorInfo,

    /// The side for arrangement. Currently, it should be a
    /// `MaterializeExecutor`.
    pub arrangement: Executor,

    /// The side for stream. It can be any stream, but it will generally be a
    /// `MaterializeExecutor`.
    pub stream: Executor,

    /// Should be the same as [`ColumnDesc`] in the arrangement.
    ///
    /// From the perspective of arrangements, `arrangement_col_descs` include all columns of the
    /// `MaterializeExecutor`. For example, if we already have a table with 3 columns: `a, b,
    /// _row_id`, and we create an arrangement with join key `a` on it. `arrangement_col_descs`
    /// should contain all 3 columns.
    pub arrangement_col_descs: Vec<ColumnDesc>,

    /// Should only contain [`ColumnOrder`] for arrange in the arrangement.
    ///
    /// Still using the above `a, b, _row_id` example. If we create an arrangement with join key
    /// `a`, there will be 3 elements in `arrangement_col_descs`, and only 1 element in
    /// `arrangement_order_rules`.
    ///
    /// * The only element is the order rule for `a`, which is the join key. Join keys should
    ///   always come first.
    ///
    /// For the MV pk, they will only be contained in `arrangement_col_descs`, without being part
    /// of this `arrangement_order_rules`.
    pub arrangement_order_rules: Vec<ColumnOrder>,

    /// By default, the output of [`LookupExecutor`] is `stream columns + arrangement columns`.
    /// The executor will do a reorder of columns before producing output, so that data can be
    /// consistent among A lookup B and B lookup A.
    pub column_mapping: Vec<usize>,

    /// Whether to use the current epoch of the arrangement to lookup.
    ///
    /// If it is set to true, the stream rows of an epoch join the arrangement with the changes of the
    /// same epoch, so they have to wait for all of these changes. Otherwise, they join the arrangement
    /// of the previous epoch. This is more efficient, so the optimizer should choose an optimal order
    /// for lookup executors.
    pub use_current_epoch: bool,

    /// The inputs to receive up to the barrier before any row of the epoch is looked up. Can not be
    /// `None` with `use_current_epoch`.
    pub receive_first: ReceiveFirst,

    /// The join keys on the stream side.
    pub stream_join_key_indices: Vec<usize>,

    /// The join keys on the arrangement side.
    pub arrange_join_key_indices: Vec<usize>,

    /// Whether each pair of join keys matches nulls. A stream row with a null in a join key that
    /// does not match nulls joins with nothing. If empty, nulls always match.
    pub null_safe: Vec<bool>,

    pub state_table: ReplicatedStateTable<S, SD>,

    pub watermark_epoch: AtomicU64Ref,

    pub chunk_size: usize,
}

impl<S: StateStore, SD: ValueRowSerde> LookupExecutor<S, SD> {
    pub fn new(params: LookupExecutorParams<S, SD>) -> Self {
        let LookupExecutorParams {
            ctx,
            info,
            arrangement,
            stream,
            arrangement_col_descs,
            arrangement_order_rules,
            use_current_epoch,
            receive_first,
            stream_join_key_indices,
            arrange_join_key_indices,
            null_safe,
            column_mapping,
            state_table: storage_table,
            watermark_epoch,
            chunk_size,
        } = params;

        let output_column_length = stream.schema().len() + arrangement.schema().len();

        // internal output schema: | stream | arrange |
        // will be rewritten using `column_mapping`.

        let schema_fields = stream
            .schema()
            .fields
            .iter()
            .chain(arrangement.schema().fields.iter())
            .cloned()
            .collect_vec();

        assert_eq!(schema_fields.len(), output_column_length);

        let schema = Schema::new(schema_fields);

        let arrangement_data_types = arrangement.schema().data_types();

        let arrangement_pk_indices = arrangement.stream_key().to_vec();

        // check whether join keys are of the same length.
        assert_eq!(
            stream_join_key_indices.len(),
            arrange_join_key_indices.len()
        );
        // The rows for a join key have to be next to each other in the arrangement.
        let arrangement_key_indices = arrangement_order_rules[..arrange_join_key_indices.len()]
            .iter()
            .map(|order| order.column_index)
            .collect_vec();
        let key_indices_mapping = arrangement_key_indices
            .iter()
            .map(|column| {
                let position = arrange_join_key_indices
                    .iter()
                    .position(|idx| idx == column)?;
                Some(stream_join_key_indices[position])
            })
            .collect::<Option<Vec<_>>>()
            .unwrap_or_else(|| {
                panic!(
                    "invalid join key: arrange_join_key_indices = {:?}, order_rules: {:?}",
                    arrange_join_key_indices, arrangement_order_rules
                )
            });
        assert!(null_safe.is_empty() || null_safe.len() == stream_join_key_indices.len());
        assert!(!use_current_epoch || receive_first != ReceiveFirst::None);

        // The stream join keys that never match a null.
        let null_unsafe_key_indices = if null_safe.is_empty() {
            vec![]
        } else {
            stream_join_key_indices
                .iter()
                .zip_eq_debug(&null_safe)
                .filter(|(_, null_safe)| !**null_safe)
                .map(|(idx, _)| *idx)
                .collect_vec()
        };

        // check the inferred schema is really the same as the output schema of the lookup executor.
        let output_data_types = info.schema.data_types();
        assert_eq!(
            output_data_types,
            column_mapping
                .iter()
                .map(|x| schema.fields[*x].data_type())
                .collect_vec(),
            "mismatched output schema"
        );
        let (stream_to_output, arrange_to_output) = JoinStreamChunkBuilder::get_i2o_mapping(
            &column_mapping,
            stream.schema().len(),
            arrangement.schema().len(),
        );

        let metrics_info = MetricsInfo::new(
            ctx.streaming_metrics.clone(),
            storage_table.table_id(),
            ctx.id,
            "Lookup",
        );

        Self {
            ctx,
            stream_executor: Some(stream),
            arrangement_executor: Some(arrangement),
            stream: StreamJoinSide {
                key_indices_mapping,
                null_unsafe_key_indices,
                output_data_types,
                stream_to_output,
                arrange_to_output,
                lookup_cache: LookupCache::new(watermark_epoch, metrics_info),
                chunk_size,
            },
            arrangement: ArrangeJoinSide {
                pk_indices: arrangement_pk_indices,
                col_types: arrangement_data_types,
                col_descs: arrangement_col_descs,
                order_rules: arrangement_order_rules,
                key_indices: arrangement_key_indices,
                use_current_epoch,
                state_table: storage_table,
            },
            receive_first,
        }
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    pub async fn execute_inner(mut self: Box<Self>) {
        let mut stream_input = self.stream_executor.take().unwrap().execute();
        let mut arrangement_input = self.arrangement_executor.take().unwrap().execute();

        let first_barrier = expect_first_barrier(&mut stream_input).await?;
        let arrangement_first_barrier = expect_first_barrier(&mut arrangement_input).await?;
        if first_barrier.epoch != arrangement_first_barrier.epoch {
            return Err(StreamExecutorError::align_barrier(
                first_barrier.clone(),
                arrangement_first_barrier,
            ));
        }

        let input = align_barrier(stream_input, arrangement_input);
        pin_mut!(input);

        let metrics = self.ctx.streaming_metrics.new_lookup_executor_metrics(
            self.arrangement.state_table.table_id(),
            self.ctx.id,
            self.ctx.fragment_id,
        );

        // Yield the barrier before init_epoch: init_epoch calls wait_for_epoch(epoch.prev)
        // which blocks until the previous epoch is committed, and that requires all actors
        // to have already forwarded this barrier downstream.
        yield Message::Barrier(first_barrier.clone());
        self.arrangement
            .state_table
            .init_epoch(first_barrier.epoch)
            .await?;

        loop {
            let mut epoch = EpochInput::default();
            while !epoch.has_received(self.receive_first) {
                epoch.receive(input.as_mut()).await?;
            }
            if self.arrangement.use_current_epoch {
                self.apply_to_arrangement(take(&mut epoch.arrangement_chunks));
            }

            #[for_await]
            for chunk in
                self.stream
                    .join_epoch(&self.arrangement, &mut epoch, input.as_mut(), &metrics)
            {
                yield Message::Chunk(chunk?);
            }

            let arrangement_chunks = take(&mut epoch.arrangement_chunks);
            let barrier = epoch.into_barrier();
            barrier.assume_no_update_vnode_bitmap(self.ctx.id)?;
            self.arrangement
                .state_table
                .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                .await?;
            if !self.arrangement.use_current_epoch {
                self.apply_to_arrangement(arrangement_chunks);
            }
            yield Message::Barrier(barrier);
        }
    }

    // TODO: apply chunk as soon as we receive them, instead of batching.
    fn apply_to_arrangement(&mut self, chunks: Vec<StreamChunk>) {
        self.stream.lookup_cache.evict();
        for chunk in chunks {
            self.arrangement.state_table.write_chunk(chunk.clone());
            self.stream
                .lookup_cache
                .apply_batch(chunk, &self.arrangement.key_indices);
        }
    }
}
