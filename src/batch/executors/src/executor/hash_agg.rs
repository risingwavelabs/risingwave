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

use std::marker::PhantomData;
use std::sync::Arc;

use futures_async_stream::try_stream;
use itertools::Itertools;
use prometheus::core::Atomic;
use risingwave_common::array::{DataChunk, StreamChunk};
use risingwave_common::bitmap::{BitmapBuilder, FilterByBitmap};
use risingwave_common::catalog::{Field, Schema};
use risingwave_common::hash::{HashKey, HashKeyDispatcher, PrecomputedBuildHasher};
use risingwave_common::memory::{MemoryContext, MonitoredGlobalAlloc};
use risingwave_common::metrics::TrAdderAtomic;
use risingwave_common::row::{OwnedRow, Row, RowExt};
use risingwave_common::types::{DataType, ToOwnedDatum};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_expr::aggregate::{AggCall, AggregateState};
use risingwave_pb::batch_plan::HashAggNode;
use risingwave_pb::batch_plan::plan_node::NodeBody;

use crate::error::{BatchError, Result};
use crate::executor::aggregation::{Aggregate, agg_inputs, build as build_agg};
use crate::executor::{
    BoxedDataChunkStream, BoxedExecutor, BoxedExecutorBuilder, Executor, ExecutorBuilder,
};
use crate::monitor::BatchSpillMetrics;
use crate::spill::partition::{
    CHUNK_BYTES, PartitionWriter, key_hash, partition_of, read_coalesced,
};
use crate::spill::spill_file::{BoundedChunkBuilder, SpillDir, SpillFile};
use crate::spill::spill_op::SpillBackend;
use crate::spill::spill_op::SpillBackend::Disk;
use crate::spill::{MIN_WORKING_SET_BYTES, Reservation, admission_limit, hash_table_bytes};
use crate::task::{ShutdownToken, TaskId};

type AggHashMap<K, A> = hashbrown::HashMap<K, Vec<AggregateState>, PrecomputedBuildHasher, A>;

/// A dispatcher to help create specialized hash agg executor.
impl HashKeyDispatcher for HashAggExecutorBuilder {
    type Output = BoxedExecutor;

    fn dispatch_impl<K: HashKey>(self) -> Self::Output {
        Box::new(HashAggExecutor::<K>::new(
            Arc::new(self.aggs),
            self.group_key_columns,
            self.group_key_types,
            self.schema,
            self.child,
            self.identity,
            self.chunk_size,
            self.mem_context,
            self.spill_backend,
            self.spill_metrics,
            self.shutdown_rx,
        ))
    }

    fn data_types(&self) -> &[DataType] {
        &self.group_key_types
    }
}

pub struct HashAggExecutorBuilder {
    aggs: Vec<Aggregate>,
    group_key_columns: Vec<usize>,
    group_key_types: Vec<DataType>,
    child: BoxedExecutor,
    schema: Schema,
    #[expect(dead_code)]
    task_id: TaskId,
    identity: String,
    chunk_size: usize,
    mem_context: MemoryContext,
    spill_backend: Option<SpillBackend>,
    spill_metrics: Arc<BatchSpillMetrics>,
    shutdown_rx: ShutdownToken,
}

impl HashAggExecutorBuilder {
    fn deserialize(
        hash_agg_node: &HashAggNode,
        child: BoxedExecutor,
        task_id: TaskId,
        identity: String,
        chunk_size: usize,
        mem_context: MemoryContext,
        spill_backend: Option<SpillBackend>,
        spill_metrics: Arc<BatchSpillMetrics>,
        shutdown_rx: ShutdownToken,
    ) -> Result<BoxedExecutor> {
        let aggs: Vec<_> = hash_agg_node
            .get_agg_calls()
            .iter()
            .map(|agg| AggCall::from_protobuf(agg).and_then(|agg| build_agg(&agg)))
            .try_collect()?;

        let group_key_columns = hash_agg_node
            .get_group_key()
            .iter()
            .map(|x| *x as usize)
            .collect_vec();

        let child_schema = child.schema();

        let group_key_types = group_key_columns
            .iter()
            .map(|i| child_schema.fields[*i].data_type.clone())
            .collect_vec();

        let fields = group_key_types
            .iter()
            .cloned()
            .chain(aggs.iter().map(|e| e.function.return_type()))
            .map(Field::unnamed)
            .collect::<Vec<Field>>();

        let builder = HashAggExecutorBuilder {
            aggs,
            group_key_columns,
            group_key_types,
            child,
            schema: Schema { fields },
            task_id,
            identity,
            chunk_size,
            mem_context,
            spill_backend,
            spill_metrics,
            shutdown_rx,
        };

        Ok(builder.dispatch())
    }
}

impl BoxedExecutorBuilder for HashAggExecutorBuilder {
    async fn new_boxed_executor(
        source: &ExecutorBuilder<'_>,
        inputs: Vec<BoxedExecutor>,
    ) -> Result<BoxedExecutor> {
        let [child]: [_; 1] = inputs.try_into().unwrap();

        let hash_agg_node = try_match_expand!(
            source.plan_node().get_node_body().unwrap(),
            NodeBody::HashAgg
        )?;

        let identity = source.plan_node().get_identity();

        let spill_metrics = source.context().spill_metrics();

        Self::deserialize(
            hash_agg_node,
            child,
            source.task_id.clone(),
            identity.clone(),
            source.context().get_config().developer.chunk_size,
            source.context().create_executor_mem_context(identity),
            if source.context().get_config().enable_spill {
                Some(Disk)
            } else {
                None
            },
            spill_metrics,
            source.shutdown_rx().clone(),
        )
    }
}

/// `HashAggExecutor` implements the hash aggregate algorithm.
pub struct HashAggExecutor<K> {
    /// Aggregate functions.
    aggs: Arc<Vec<Aggregate>>,
    /// Column indexes that specify a group
    group_key_columns: Vec<usize>,
    /// Data types of group key columns
    group_key_types: Vec<DataType>,
    /// Output schema
    schema: Schema,
    child: BoxedExecutor,
    identity: String,
    chunk_size: usize,
    mem_context: MemoryContext,
    spill_backend: Option<SpillBackend>,
    spill_metrics: Arc<BatchSpillMetrics>,
    shutdown_rx: ShutdownToken,
    _phantom: PhantomData<K>,
}

impl<K> HashAggExecutor<K> {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        aggs: Arc<Vec<Aggregate>>,
        group_key_columns: Vec<usize>,
        group_key_types: Vec<DataType>,
        schema: Schema,
        child: BoxedExecutor,
        identity: String,
        chunk_size: usize,
        mem_context: MemoryContext,
        spill_backend: Option<SpillBackend>,
        spill_metrics: Arc<BatchSpillMetrics>,
        shutdown_rx: ShutdownToken,
    ) -> Self {
        HashAggExecutor {
            aggs,
            group_key_columns,
            group_key_types,
            schema,
            child,
            identity,
            chunk_size,
            mem_context,
            spill_backend,
            spill_metrics,
            shutdown_rx,
            _phantom: PhantomData,
        }
    }
}

impl<K: HashKey + Send + Sync> Executor for HashAggExecutor<K> {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn identity(&self) -> &str {
        &self.identity
    }

    fn execute(self: Box<Self>) -> BoxedDataChunkStream {
        self.do_execute()
    }
}

/// The inputs of a spilled partition: input rows, and states that a pass wrote out with their group
/// keys.
const ROWS: usize = 0;
const STATES: usize = 1;

const GROUP_TOO_LARGE: &str = "one group of the aggregation needs more on its own";

/// What the passes of an aggregation share.
struct Aggregation<'a> {
    aggs: &'a [Aggregate],
    group_key_columns: &'a [usize],
    group_key_types: &'a [DataType],
    input_data_types: Vec<DataType>,
    /// The group key and the states that passes write out: the key columns, then a state per
    /// aggregate.
    state_key_columns: Vec<usize>,
    state_data_types: Vec<DataType>,
    chunk_size: usize,
    mem_context: MemoryContext,
    spill_backend: Option<SpillBackend>,
    spill_metrics: Arc<BatchSpillMetrics>,
    identity: &'a str,
}

impl Aggregation<'_> {
    fn out_of_memory(&self, reason: Option<&'static str>) -> BatchError {
        BatchError::OutOfMemory {
            limit: self.mem_context.mem_limit(),
            reason,
        }
    }

    /// A writer of the rows and states that a pass does not admit. The spill directory is created on
    /// the first spill.
    fn writer(&self, dir: &mut Option<SpillDir>) -> Result<PartitionWriter> {
        let Some(spill_backend) = &self.spill_backend else {
            return Err(self.out_of_memory(None));
        };
        if dir.is_none() {
            info!(
                identity = self.identity,
                "batch hash agg executor starts to spill"
            );
            *dir = Some(SpillDir::create(
                spill_backend.clone(),
                self.spill_metrics.clone(),
            )?);
        }
        PartitionWriter::new(
            dir.as_ref().unwrap(),
            [self.input_data_types.clone(), self.state_data_types.clone()],
            self.chunk_size,
            &self.mem_context,
        )
    }
}

impl<K: HashKey + Send + Sync> HashAggExecutor<K> {
    /// Aggregates the input in passes, see [`Pass`]. Each spilled partition is the input of a later
    /// pass.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn do_execute(self: Box<Self>) {
        let Self {
            aggs,
            group_key_columns,
            group_key_types,
            child,
            identity,
            chunk_size,
            mem_context,
            spill_backend,
            spill_metrics,
            shutdown_rx,
            ..
        } = *self;
        let agg = Aggregation {
            aggs: &aggs,
            group_key_columns: &group_key_columns,
            group_key_types: &group_key_types,
            input_data_types: child.schema().data_types(),
            state_key_columns: (0..group_key_types.len()).collect(),
            state_data_types: (group_key_types.iter().cloned())
                .chain(aggs.iter().map(|agg| agg.function.return_type()))
                .collect(),
            chunk_size,
            // A private context releases the remaining charges on completion, errors and
            // cancellation.
            mem_context: MemoryContext::new(Some(mem_context), TrAdderAtomic::new(0)),
            spill_backend,
            spill_metrics,
            identity: &identity,
        };
        let mut spill_dir = None;
        // Spilled partitions left to aggregate, with the spills that produced each.
        let mut partitions: Vec<([SpillFile; 2], u32)> = vec![];
        let mut states_input: Option<BoxedDataChunkStream> = None;
        let mut input = child.execute();
        let mut level = 0;
        loop {
            let mut pass = Pass::<K>::new(&agg, level);
            if let Some(states) = states_input.take() {
                #[for_await]
                for chunk in states {
                    pass.restore(&agg, chunk?, &mut spill_dir).await?;
                }
            }
            #[for_await]
            for chunk in &mut input {
                pass.update(&agg, StreamChunk::from(chunk?), &mut spill_dir)
                    .await?;
            }

            // Don't use `into_iter` here, it may cause memory leak.
            let mut result = pass.groups.iter_mut();
            loop {
                let mut group_builders: Vec<_> = group_key_types
                    .iter()
                    .map(|datatype| datatype.create_array_builder(chunk_size))
                    .collect();

                let mut agg_builders: Vec<_> = aggs
                    .iter()
                    .map(|agg| agg.function.return_type().create_array_builder(chunk_size))
                    .collect();

                let mut has_next = false;
                let mut array_len = 0;
                for (key, states) in result.by_ref().take(chunk_size) {
                    shutdown_rx.check()?;
                    has_next = true;
                    array_len += 1;
                    key.deserialize_to_builders(&mut group_builders[..], &group_key_types)?;
                    for ((agg, state), builder) in (aggs.iter())
                        .zip_eq_fast(states)
                        .zip_eq_fast(&mut agg_builders)
                    {
                        let result = agg.function.get_result(state).await?;
                        builder.append(result);
                    }
                }
                if !has_next {
                    break; // exit loop
                }

                let columns = group_builders
                    .into_iter()
                    .chain(agg_builders)
                    .map(|b| b.finish().into())
                    .collect::<Vec<_>>();

                let output = DataChunk::new(columns, array_len);
                yield output;
            }

            if let Some(writer) = pass.writer.take() {
                for files in writer.finish().await? {
                    if files.iter().any(|file| file.rows() > 0) {
                        partitions.push((files, level + 1));
                    }
                }
            }
            drop(pass);
            let Some(([rows, states], partition_level)) = partitions.pop() else {
                break;
            };
            states_input = (states.rows() > 0).then(|| {
                read_coalesced(
                    states,
                    agg.state_data_types.clone(),
                    chunk_size,
                    agg.mem_context.clone(),
                )
            });
            input = read_coalesced(
                rows,
                agg.input_data_types.clone(),
                chunk_size,
                agg.mem_context.clone(),
            );
            level = partition_level;
        }
    }
}

/// One pass of an aggregation over its input: the input of the executor, or a spilled partition.
///
/// A pass admits groups while they fit in memory: the first pass in the free memory, and a pass over
/// a partition also within [`MIN_WORKING_SET_BYTES`]. Then it admits no more: rows of its groups
/// keep updating them, and rows of other groups are written to partitions by their group key.
///
/// The chunk that takes the pass over the limit may grow its states. When they keep growing, as
/// those of `string_agg` do, the pass writes out the states of all groups but the largest. The
/// largest stays if the pass is then within the limit; otherwise it is written out too, for a later
/// pass to resume, if it fits within the minimum working set on its own with a hash table of one
/// group, and the pass fails if it does not. A pass over a partition fails if it cannot admit its
/// first group, so every one completes a group. States that cannot be encoded cannot be written
/// out, so when the aggregation can spill, a pass that holds them may hold the larger of what the
/// limit allows and the minimum working set, hash table included, and fails once its states keep
/// growing beyond that.
struct Pass<K> {
    level: u32,
    groups: AggHashMap<K, MonitoredGlobalAlloc>,
    /// The heap of the group keys, and the states.
    held: Reservation,
    /// Set once the pass admits no more groups.
    writer: Option<PartitionWriter>,
}

/// The rows of a chunk that a pass does not admit, and the partition of each.
struct Rejected {
    rows: BitmapBuilder,
    partitions: Vec<u8>,
}

impl Rejected {
    fn add(rejected: &mut Option<Self>, capacity: usize, row_id: usize, partition: u8) {
        let rejected = rejected.get_or_insert_with(|| Self {
            rows: BitmapBuilder::zeroed(capacity),
            partitions: vec![0; capacity],
        });
        rejected.rows.set(row_id, true);
        rejected.partitions[row_id] = partition;
    }
}

impl<K: HashKey + Send + Sync> Pass<K> {
    fn new(agg: &Aggregation<'_>, level: u32) -> Self {
        Self {
            level,
            groups: AggHashMap::with_hasher_in(
                PrecomputedBuildHasher,
                agg.mem_context.global_allocator(),
            ),
            held: Reservation::new(agg.mem_context.clone()),
            writer: None,
        }
    }

    /// What the pass may take for new groups regardless of the limit: the minimum working set over a
    /// partition.
    fn floor(&self) -> u64 {
        if self.level > 0 {
            MIN_WORKING_SET_BYTES
        } else {
            0
        }
    }

    /// Whether the pass holds more than the limit allows, and more than its floor, or than the
    /// minimum working set if it can spill but cannot write out its states.
    fn over_limit(&self, agg: &Aggregation<'_>) -> bool {
        let floor = if self.encodable() || agg.spill_backend.is_none() {
            self.floor()
        } else {
            MIN_WORKING_SET_BYTES
        };
        !agg.mem_context.check_memory_usage() && self.holds() as u64 > floor
    }

    /// Whether the states can be written out: an encodable state is a datum of its aggregate's
    /// return type.
    fn encodable(&self) -> bool {
        self.groups.values().next().is_none_or(|states| {
            states
                .iter()
                .all(|state| matches!(state, AggregateState::Datum(_)))
        })
    }

    /// Whether a group of `size` bytes fits within the minimum working set on its own, with a hash
    /// table of one group.
    fn fits_alone(size: usize) -> bool {
        (size + hash_table_bytes::<(K, Vec<AggregateState>)>(1)) as u64 <= MIN_WORKING_SET_BYTES
    }

    /// What the groups take: their keys and states, and the buckets of the hash table.
    fn holds(&self) -> usize {
        self.held.bytes() + hash_table_bytes::<(K, Vec<AggregateState>)>(self.groups.capacity())
    }

    /// What the hash table allocates to take one more group: nothing while it has room, or else a
    /// new table, held along with the old one while the groups move.
    fn new_table_bytes(&self) -> usize {
        if self.groups.len() < self.groups.capacity() {
            0
        } else {
            hash_table_bytes::<(K, Vec<AggregateState>)>(self.groups.len() + 1)
        }
    }

    /// Resumes the groups whose states `chunk` holds while they fit, and writes out the others.
    async fn restore(
        &mut self,
        agg: &Aggregation<'_>,
        chunk: DataChunk,
        dir: &mut Option<SpillDir>,
    ) -> Result<()> {
        let limit = admission_limit(&agg.mem_context, self.holds(), self.floor());
        let mut growth = 0;
        let mut rejected = None;
        // Chunks read back have no hidden rows.
        for (row_id, key) in K::build_many(&agg.state_key_columns, &chunk)
            .into_iter()
            .enumerate()
        {
            if self.writer.is_none() {
                let row = chunk.row_at_unchecked_vis(row_id);
                let mut states = Vec::with_capacity(agg.aggs.len());
                for (i, aggregate) in agg.aggs.iter().enumerate() {
                    let state = row.datum_at(agg.state_key_columns.len() + i);
                    states.push(aggregate.function.decode_state(state.to_owned_datum())?);
                }
                let size = group_heap_size(&key, &states);
                if (self.holds() + growth + size + self.new_table_bytes()) as u64 <= limit {
                    growth += size;
                    // A pass writes out each group's states at most once.
                    self.groups.try_insert(key, states).unwrap();
                    continue;
                }
                if self.level > 0 && self.groups.is_empty() {
                    return Err(agg.out_of_memory(Some(GROUP_TOO_LARGE)));
                }
                self.writer = Some(agg.writer(dir)?);
            }
            let partition = partition_of(key_hash(self.level, &key));
            Rejected::add(&mut rejected, chunk.capacity(), row_id, partition);
        }
        self.held.grow(growth);
        self.write_rejected(STATES, &chunk, rejected).await
    }

    /// Updates the groups with the rows of `chunk`, admitting new groups while they fit, and writes
    /// out the rows of the others.
    async fn update(
        &mut self,
        agg: &Aggregation<'_>,
        chunk: StreamChunk,
        dir: &mut Option<SpillDir>,
    ) -> Result<()> {
        let over = self.over_limit(agg);
        let limit = admission_limit(&agg.mem_context, self.holds(), self.floor());
        let inputs = agg_inputs(agg.aggs, &chunk).await?;
        let mut growth = 0;
        let mut rejected = None;
        for (row_id, key) in K::build_many(agg.group_key_columns, &chunk)
            .into_iter()
            .enumerate()
            .filter_by_bitmap(chunk.visibility())
        {
            let states = match self.groups.get_mut(&key) {
                Some(states) => states,
                None => {
                    let mut admitted = None;
                    if self.writer.is_none() {
                        let mut states = Vec::with_capacity(agg.aggs.len());
                        for aggregate in agg.aggs {
                            states.push(aggregate.function.create_state()?);
                        }
                        let size = group_heap_size(&key, &states);
                        let held = (self.holds() as i64 + growth) as usize + self.new_table_bytes();
                        if (held + size) as u64 <= limit {
                            growth += size as i64;
                            admitted = Some(states);
                        } else if self.level > 0 && self.groups.is_empty() {
                            return Err(agg.out_of_memory(Some(GROUP_TOO_LARGE)));
                        } else {
                            self.writer = Some(agg.writer(dir)?);
                        }
                    }
                    let Some(states) = admitted else {
                        let partition = partition_of(key_hash(self.level, &key));
                        Rejected::add(&mut rejected, chunk.capacity(), row_id, partition);
                        continue;
                    };
                    self.groups.try_insert(key, states).unwrap()
                }
            };
            for ((function, input), state) in inputs.iter().zip_eq_fast(states) {
                let before = state.estimated_size() as i64;
                function
                    .update_range(state, input, row_id..row_id + 1)
                    .await?;
                growth += state.estimated_size() as i64 - before;
            }
        }
        self.held.set((self.held.bytes() as i64 + growth) as usize);
        self.write_rejected(ROWS, chunk.data_chunk(), rejected)
            .await?;

        if self.over_limit(agg) {
            if self.writer.is_none() {
                self.writer = Some(agg.writer(dir)?);
            }
            if over && growth > 0 {
                self.make_room(agg).await?;
            }
        }
        Ok(())
    }

    async fn write_rejected(
        &mut self,
        input: usize,
        chunk: &DataChunk,
        rejected: Option<Rejected>,
    ) -> Result<()> {
        if let Some(Rejected { rows, partitions }) = rejected {
            let writer = self.writer.as_mut().unwrap();
            writer
                .write(input, chunk.with_visibility(rows.finish()), partitions)
                .await?;
        }
        Ok(())
    }

    /// Makes room when the states grow while the pass is over the memory limit, see [`Pass`].
    async fn make_room(&mut self, agg: &Aggregation<'_>) -> Result<()> {
        if !self.encodable() {
            return Err(agg.out_of_memory(Some(
                "the growing states of aggregates that cannot spill, such as DISTINCT, ORDER BY or \
                 array_agg, need more",
            )));
        }
        let largest = (self.groups.iter())
            .max_by_key(|(key, states)| group_heap_size(*key, states))
            .map(|(key, _)| key.clone())
            .unwrap();
        let (key, states) = self.groups.remove_entry(&largest).unwrap();
        let size = group_heap_size(&key, &states);
        self.write_out(agg).await?;
        self.groups.insert(key, states);
        self.held.set(size);
        if self.over_limit(agg) {
            if !Self::fits_alone(size) {
                return Err(agg.out_of_memory(Some(GROUP_TOO_LARGE)));
            }
            // A later pass gives it the minimum working set.
            self.write_out(agg).await?;
        }
        Ok(())
    }

    /// Writes the states of all groups to the partitions of their groups, and drops the groups.
    async fn write_out(&mut self, agg: &Aggregation<'_>) -> Result<()> {
        let writer = self.writer.as_mut().unwrap();
        let mut builder =
            BoundedChunkBuilder::new(agg.state_data_types.clone(), agg.chunk_size, CHUNK_BYTES);
        let mut partitions = vec![];
        for (key, states) in &self.groups {
            let encoded: Vec<_> = (agg.aggs.iter())
                .zip_eq_fast(states)
                .map(|(aggregate, state)| aggregate.function.encode_state(state))
                .try_collect()?;
            partitions.push(partition_of(key_hash(self.level, key)));
            let row = key
                .deserialize(agg.group_key_types)?
                .chain(OwnedRow::new(encoded));
            if let Some(chunk) = builder.append_row(row) {
                writer
                    .write(STATES, chunk, std::mem::take(&mut partitions))
                    .await?;
            }
        }
        if let Some(chunk) = builder.consume_all() {
            writer.write(STATES, chunk, partitions).await?;
        }
        self.groups =
            AggHashMap::with_hasher_in(PrecomputedBuildHasher, agg.mem_context.global_allocator());
        self.held.set(0);
        Ok(())
    }
}

/// The bytes charged for a group: the heap of its key and the size of its states, which are kept in
/// a `Vec` with no spare capacity.
fn group_heap_size<K: HashKey>(key: &K, states: &[AggregateState]) -> usize {
    key.estimated_heap_size()
        + states
            .iter()
            .map(|state| state.estimated_size())
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use std::alloc::{AllocError, Allocator, Global, Layout};
    use std::ptr::NonNull;
    use std::sync::atomic::{AtomicBool, Ordering};

    use allocator_api2::alloc::{AllocError as AllocErrorApi2, Allocator as AllocatorApi2};
    use futures::StreamExt;
    use futures_async_stream::for_await;
    use risingwave_common::array::{Array, I32Array, I64Array, Utf8Array};
    use risingwave_common::hash::{Key32, SerializedKey};
    use risingwave_common::metrics::LabelGuardedIntGauge;
    use risingwave_common::row::Row;
    use risingwave_common::test_prelude::DataChunkTestExt;
    use risingwave_common::util::sort_util::{ColumnOrder, OrderType};
    use risingwave_pb::data::PbDataType;
    use risingwave_pb::data::data_type::TypeName;
    use risingwave_pb::expr::agg_call::PbKind as PbAggKind;
    use risingwave_pb::expr::{AggCall, InputRef};

    use super::*;
    use crate::executor::SortExecutor;
    use crate::executor::test_utils::{MockExecutor, PeakCounter, diff_executor_output};

    const CHUNK_SIZE: usize = 1024;

    #[tokio::test]
    async fn execute_int32_grouped() {
        let parent_mem = MemoryContext::root(LabelGuardedIntGauge::test_int_gauge::<4>(), u64::MAX);
        {
            let src_exec = Box::new(MockExecutor::with_chunk(
                DataChunk::from_pretty(
                    "i i i
                 0 1 1
                 1 1 1
                 0 0 1
                 1 1 2
                 1 0 1
                 0 0 2
                 1 1 3
                 0 1 2",
                ),
                Schema::new(vec![
                    Field::unnamed(DataType::Int32),
                    Field::unnamed(DataType::Int32),
                    Field::unnamed(DataType::Int64),
                ]),
            ));

            let agg_call = AggCall {
                kind: PbAggKind::Sum as i32,
                args: vec![InputRef {
                    index: 2,
                    r#type: Some(PbDataType {
                        type_name: TypeName::Int32 as i32,
                        ..Default::default()
                    }),
                }],
                return_type: Some(PbDataType {
                    type_name: TypeName::Int64 as i32,
                    ..Default::default()
                }),
                distinct: false,
                order_by: vec![],
                filter: None,
                direct_args: vec![],
                udf: None,
                scalar: None,
            };

            let agg_prost = HashAggNode {
                group_key: vec![0, 1],
                agg_calls: vec![agg_call],
            };

            let mem_context = MemoryContext::new(
                Some(parent_mem.clone()),
                LabelGuardedIntGauge::test_int_gauge::<4>(),
            );
            let actual_exec = HashAggExecutorBuilder::deserialize(
                &agg_prost,
                src_exec,
                TaskId::default(),
                "HashAggExecutor".to_owned(),
                CHUNK_SIZE,
                mem_context.clone(),
                None,
                BatchSpillMetrics::for_test(),
                ShutdownToken::empty(),
            )
            .unwrap();

            // TODO: currently the order is fixed unless the hasher is changed
            let expect_exec = Box::new(MockExecutor::with_chunk(
                DataChunk::from_pretty(
                    "i i I
                 1 0 1
                 0 0 3
                 0 1 3
                 1 1 6",
                ),
                Schema::new(vec![
                    Field::unnamed(DataType::Int32),
                    Field::unnamed(DataType::Int32),
                    Field::unnamed(DataType::Int64),
                ]),
            ));
            diff_executor_output(actual_exec, expect_exec).await;

            // Finishing a partition promptly clears its memory usage accounting.
            assert_eq!(mem_context.get_bytes_used(), 0);
        }

        // Ensure that agg memory counter has been dropped.
        assert_eq!(0, parent_mem.get_bytes_used());
    }

    #[tokio::test]
    async fn execute_count_star() {
        let src_exec = MockExecutor::with_chunk(
            DataChunk::from_pretty(
                "i
                 0
                 1
                 0
                 1
                 1
                 0
                 1
                 0",
            ),
            Schema::new(vec![Field::unnamed(DataType::Int32)]),
        );

        let agg_call = AggCall {
            kind: PbAggKind::Count as i32,
            args: vec![],
            return_type: Some(PbDataType {
                type_name: TypeName::Int64 as i32,
                ..Default::default()
            }),
            distinct: false,
            order_by: vec![],
            filter: None,
            direct_args: vec![],
            udf: None,
            scalar: None,
        };

        let agg_prost = HashAggNode {
            group_key: vec![],
            agg_calls: vec![agg_call],
        };

        let actual_exec = HashAggExecutorBuilder::deserialize(
            &agg_prost,
            Box::new(src_exec),
            TaskId::default(),
            "HashAggExecutor".to_owned(),
            CHUNK_SIZE,
            MemoryContext::none(),
            None,
            BatchSpillMetrics::for_test(),
            ShutdownToken::empty(),
        )
        .unwrap();

        let expect_exec = MockExecutor::with_chunk(
            DataChunk::from_pretty(
                "I
                 8",
            ),
            Schema::new(vec![Field::unnamed(DataType::Int64)]),
        );
        diff_executor_output(actual_exec, Box::new(expect_exec)).await;
    }

    /// A test to verify that `HashMap` may leak memory counter when using `into_iter`.
    #[test]
    #[should_panic] // TODO(MrCroxx): This bug is fixed and the test should panic. Remove the test and fix the related code later.
    fn test_hashmap_into_iter_bug() {
        let dropped: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));

        {
            struct MyAllocInner {
                drop_flag: Arc<AtomicBool>,
            }

            #[derive(Clone)]
            struct MyAlloc {
                #[expect(dead_code)]
                inner: Arc<MyAllocInner>,
            }

            impl Drop for MyAllocInner {
                fn drop(&mut self) {
                    println!("MyAlloc freed.");
                    self.drop_flag.store(true, Ordering::SeqCst);
                }
            }

            unsafe impl Allocator for MyAlloc {
                fn allocate(
                    &self,
                    layout: Layout,
                ) -> std::result::Result<NonNull<[u8]>, AllocError> {
                    let g = Global;
                    g.allocate(layout)
                }

                unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
                    unsafe {
                        let g = Global;
                        g.deallocate(ptr, layout)
                    }
                }
            }

            unsafe impl AllocatorApi2 for MyAlloc {
                fn allocate(
                    &self,
                    layout: Layout,
                ) -> std::result::Result<NonNull<[u8]>, AllocErrorApi2> {
                    let g = Global;
                    g.allocate(layout).map_err(|_| AllocErrorApi2)
                }

                unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
                    unsafe {
                        let g = Global;
                        g.deallocate(ptr, layout)
                    }
                }
            }

            let mut map = hashbrown::HashMap::with_capacity_in(
                10,
                MyAlloc {
                    inner: Arc::new(MyAllocInner {
                        drop_flag: dropped.clone(),
                    }),
                },
            );
            for i in 0..10 {
                map.entry(i).or_insert_with(|| "i".to_owned());
            }

            for (k, v) in map {
                println!("{}, {}", k, v);
            }
        }

        assert!(!dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_shutdown() {
        let src_exec = MockExecutor::with_chunk(
            DataChunk::from_pretty(
                "i i i
                 0 1 1",
            ),
            Schema::new(vec![Field::unnamed(DataType::Int32); 3]),
        );

        let agg_call = AggCall {
            kind: PbAggKind::Sum as i32,
            args: vec![InputRef {
                index: 2,
                r#type: Some(PbDataType {
                    type_name: TypeName::Int32 as i32,
                    ..Default::default()
                }),
            }],
            return_type: Some(PbDataType {
                type_name: TypeName::Int64 as i32,
                ..Default::default()
            }),
            distinct: false,
            order_by: vec![],
            filter: None,
            direct_args: vec![],
            udf: None,
            scalar: None,
        };

        let agg_prost = HashAggNode {
            group_key: vec![0, 1],
            agg_calls: vec![agg_call],
        };

        let (shutdown_tx, shutdown_rx) = ShutdownToken::new();
        let actual_exec = HashAggExecutorBuilder::deserialize(
            &agg_prost,
            Box::new(src_exec),
            TaskId::default(),
            "HashAggExecutor".to_owned(),
            CHUNK_SIZE,
            MemoryContext::none(),
            None,
            BatchSpillMetrics::for_test(),
            shutdown_rx,
        )
        .unwrap();

        shutdown_tx.cancel();

        #[for_await]
        for data in actual_exec.execute() {
            assert!(data.is_err());
            break;
        }
    }

    fn create_order_by_executor(child: BoxedExecutor) -> BoxedExecutor {
        let column_orders = child
            .schema()
            .fields
            .iter()
            .enumerate()
            .map(|(i, _)| ColumnOrder {
                column_index: i,
                order_type: OrderType::ascending(),
            })
            .collect_vec();

        Box::new(SortExecutor::new(
            child,
            Arc::new(column_orders),
            "SortExecutor".into(),
            CHUNK_SIZE,
            MemoryContext::none(),
            None,
            BatchSpillMetrics::for_test(),
        ))
    }

    #[tokio::test]
    async fn test_spill_hash_agg() {
        let mut src_exec = MockExecutor::new(Schema::new(vec![
            Field::unnamed(DataType::Int32),
            Field::unnamed(DataType::Int32),
            Field::unnamed(DataType::Int32),
        ]));
        // With no memory budget, the first pass admits no group and writes out every row, and the
        // pass over each partition aggregates its rows in the minimum working set.
        src_exec.add(DataChunk::from_pretty(
            "i i i
             0 1 1
             1 1 1
             0 0 1
             1 1 2",
        ));
        src_exec.add(DataChunk::from_pretty(
            "i i i
             1 0 1
             0 0 2
             1 1 3
             0 1 2",
        ));
        let src_exec = Box::new(src_exec);

        let agg_call = AggCall {
            kind: PbAggKind::Sum as i32,
            args: vec![InputRef {
                index: 2,
                r#type: Some(PbDataType {
                    type_name: TypeName::Int32 as i32,
                    ..Default::default()
                }),
            }],
            return_type: Some(PbDataType {
                type_name: TypeName::Int64 as i32,
                ..Default::default()
            }),
            distinct: false,
            order_by: vec![],
            filter: None,
            direct_args: vec![],
            udf: None,
            scalar: None,
        };

        let agg_prost = HashAggNode {
            group_key: vec![0, 1],
            agg_calls: vec![agg_call],
        };

        let mem_context =
            MemoryContext::new_with_mem_limit(None, LabelGuardedIntGauge::test_int_gauge::<4>(), 0);
        let actual_exec = HashAggExecutorBuilder::deserialize(
            &agg_prost,
            src_exec,
            TaskId::default(),
            "HashAggExecutor".to_owned(),
            CHUNK_SIZE,
            mem_context.clone(),
            Some(SpillBackend::Memory),
            BatchSpillMetrics::for_test(),
            ShutdownToken::empty(),
        )
        .unwrap();

        let actual_exec = create_order_by_executor(actual_exec);

        let expect_exec = Box::new(MockExecutor::with_chunk(
            DataChunk::from_pretty(
                "i i I
                 1 0 1
                 0 0 3
                 0 1 3
                 1 1 6",
            ),
            Schema::new(vec![
                Field::unnamed(DataType::Int32),
                Field::unnamed(DataType::Int32),
                Field::unnamed(DataType::Int64),
            ]),
        ));

        let expect_exec = create_order_by_executor(expect_exec);
        diff_executor_output(actual_exec, expect_exec).await;
    }

    /// Output rows of `calls` over `input` grouped by its first column with keys `K`, sorted.
    /// Without `mem_context` the aggregation cannot spill.
    async fn spill_test_agg<K: HashKey + Send + Sync>(
        calls: &[&str],
        input: &[DataChunk],
        mem_context: Option<MemoryContext>,
    ) -> Result<Vec<String>> {
        let aggs = calls.iter().map(|call| pass_test_agg(call)).collect_vec();
        let group_key_type = input[0].column_at(0).data_type();
        let fields = std::iter::once(Field::unnamed(group_key_type.clone()))
            .chain(
                aggs.iter()
                    .map(|agg| Field::unnamed(agg.function.return_type())),
            )
            .collect();
        let mut child = MockExecutor::new(Schema::new(
            input[0]
                .columns()
                .iter()
                .map(|column| Field::unnamed(column.data_type()))
                .collect(),
        ));
        for chunk in input {
            child.add(chunk.clone());
        }
        let executor = Box::new(HashAggExecutor::<K>::new(
            Arc::new(aggs),
            vec![0],
            vec![group_key_type],
            Schema { fields },
            Box::new(child),
            "HashAggExecutor".to_owned(),
            CHUNK_SIZE,
            mem_context.clone().unwrap_or_else(MemoryContext::none),
            mem_context.is_some().then_some(SpillBackend::Memory),
            BatchSpillMetrics::for_test(),
            ShutdownToken::empty(),
        ));
        let mut rows = vec![];
        let mut stream = executor.execute();
        while let Some(chunk) = stream.next().await {
            rows.extend(chunk?.rows().map(|row| format!("{:?}", row.to_owned_row())));
        }
        rows.sort();
        Ok(rows)
    }

    /// Checks that aggregating `input` under `mem_context` gives the same groups as in memory. With
    /// no memory, the first pass writes out every row, and later passes admit groups while they hold
    /// no more than the minimum working set.
    async fn check_spilled_agg<K: HashKey + Send + Sync>(
        calls: &[&str],
        input: &[DataChunk],
        mem_context: MemoryContext,
    ) {
        let expected = spill_test_agg::<K>(calls, input, None).await.unwrap();
        let actual = spill_test_agg::<K>(calls, input, Some(mem_context))
            .await
            .unwrap();
        assert!(actual == expected, "{calls:?}");
    }

    /// Aggregates whose states cannot be encoded spill too, as long as the groups that a pass
    /// admitted stop growing once it admits no more. Here each input chunk holds whole groups, and
    /// the first pass admits those of the first chunks. Those of `array_agg` over an int8 are then
    /// over the limit, and hold more than the minimum working set.
    #[tokio::test]
    async fn test_spill_hash_agg_any_aggregate() {
        let input = (0..100)
            .map(|chunk| {
                let rows = 0..256i64;
                let row = |r: i64| chunk * 256 + r;
                DataChunk::new(
                    vec![
                        I32Array::from_iter(rows.clone().map(|r| {
                            (chunk != 3 || r < 224).then_some((chunk * 8 + r / 32) as i32)
                        }))
                        .into_ref(),
                        I32Array::from_iter(
                            rows.clone()
                                .map(|r| (row(r) % 5 != 0).then_some((row(r) % 17) as i32)),
                        )
                        .into_ref(),
                        I64Array::from_iter(rows.map(|r| Some(row(r)))).into_ref(),
                    ],
                    256,
                )
            })
            .collect_vec();
        for (call, limit_kb) in [
            ("(count:int8 $1:int4)", 16),
            ("(sum:int8 $1:int4)", 16),
            ("(count:int8 $1:int4 distinct)", 16),
            ("(sum:int8 $1:int4 distinct)", 16),
            ("(array_agg:int4[] $1:int4 orderby $2:asc)", 16),
            ("(array_agg:int8[] $2:int8 orderby $2:desc)", 1280),
            ("(first_value:int8 $2:int8 orderby $2:asc)", 16),
            ("(max:int4 $1:int4)", 16),
        ] {
            let ctx = MemoryContext::root(TrAdderAtomic::new(0), limit_kb << 10);
            check_spilled_agg::<Key32>(&[call], &input, ctx).await;
        }
    }

    /// Input of `chunks` chunks: a group key of `groups` values interleaved row by row, a string of
    /// `width` bytes, and a comma.
    fn growing_states_input(chunks: i32, groups: i32, width: usize) -> Vec<DataChunk> {
        let value = "v".repeat(width);
        (0..chunks)
            .map(|chunk| {
                let rows = (0..1024).map(|row| chunk * 1024 + row);
                DataChunk::new(
                    vec![
                        I32Array::from_iter(rows.map(|row| Some(row % groups))).into_ref(),
                        Utf8Array::from_iter((0..1024).map(|_| Some(value.as_str()))).into_ref(),
                        Utf8Array::from_iter((0..1024).map(|_| Some(","))).into_ref(),
                    ],
                    1024,
                )
            })
            .collect_vec()
    }

    /// States that keep growing after a pass stops admitting groups are written out with their
    /// groups when they can be encoded, so the aggregation stays within the memory limit.
    #[tokio::test]
    async fn test_spill_hash_agg_growing_states() {
        let input = growing_states_input(400, 1000, 100);
        let calls = [
            "(string_agg:varchar $1:varchar $2:varchar)",
            "(count:int8 $1:varchar)",
        ];
        // The states end up about 40 MB.
        let limit = 8 << 20;
        let counter = PeakCounter::default();
        let ctx = MemoryContext::root(counter.clone(), limit);
        check_spilled_agg::<Key32>(&calls, &input, ctx).await;
        // The limit, what one input chunk adds to the states, and the rows a partition writer holds
        // and a chunk it writes.
        let bound = limit as i64 + input[0].estimated_heap_size() as i64 + 2 * CHUNK_BYTES as i64;
        let peak = counter.peak();
        assert!(peak <= bound, "peak {peak} bytes, bound {bound}");
    }

    /// States that cannot be encoded, and so cannot be written out, keep growing in the minimum
    /// working set, in the first pass too. Two `array_agg` groups grow to about 160 KB each, beyond
    /// the 64 `KiB` limit.
    #[tokio::test]
    async fn test_spill_hash_agg_unencodable_growing_states() {
        let input = growing_states_input(10, 2, 8);
        let calls = ["(array_agg:varchar[] $1:varchar)"];
        let ctx = MemoryContext::root(TrAdderAtomic::new(0), 64 << 10);
        check_spilled_agg::<Key32>(&calls, &input, ctx).await;
    }

    /// The heap of group keys is charged: 1000 groups whose keys are 1000 bytes long hold about 1 MB.
    #[tokio::test]
    async fn test_hash_agg_charges_group_keys() {
        let keys = (0..1000).map(|i| format!("{i:01000}")).collect_vec();
        let input = [DataChunk::new(
            vec![Utf8Array::from_iter(keys.iter().map(|key| Some(key.as_str()))).into_ref()],
            1000,
        )];
        let counter = PeakCounter::default();
        let groups = spill_test_agg::<SerializedKey>(
            &["(count:int8)"],
            &input,
            Some(MemoryContext::root(counter.clone(), 64 << 20)),
        )
        .await
        .unwrap();
        assert_eq!(groups.len(), 1000);
        assert!(counter.peak() >= 1_000_000, "peak {} bytes", counter.peak());
    }

    fn pass_test_agg(call: &str) -> Aggregate {
        build_agg(&risingwave_expr::aggregate::AggCall::from_pretty(call)).unwrap()
    }

    const PASS_TEST_KEY_TYPES: &[DataType] = &[DataType::Int32];

    /// An aggregation of `aggs` over strings, grouped by an int4 key, with no memory free.
    fn pass_test_aggregation(aggs: &[Aggregate]) -> Aggregation<'_> {
        Aggregation {
            aggs,
            group_key_columns: &[0],
            group_key_types: PASS_TEST_KEY_TYPES,
            input_data_types: vec![DataType::Int32, DataType::Varchar, DataType::Varchar],
            state_key_columns: vec![0],
            state_data_types: (PASS_TEST_KEY_TYPES.iter().cloned())
                .chain(aggs.iter().map(|agg| agg.function.return_type()))
                .collect(),
            chunk_size: CHUNK_SIZE,
            mem_context: MemoryContext::for_spill_test(),
            spill_backend: Some(SpillBackend::Memory),
            spill_metrics: BatchSpillMetrics::for_test(),
            identity: "HashAggExecutor",
        }
    }

    /// While its states do not grow, a pass makes use of the limit without exceeding it: a new
    /// group counts what the hash table grows by, and what the chunk took before it.
    #[tokio::test]
    async fn test_spill_pass_admits_within_limit() {
        let aggs = (0..4).map(|_| pass_test_agg("(count:int8)")).collect_vec();
        let input = growing_states_input(1, 1024, 1);
        for limit in (8..64).map(|kb| kb << 10) {
            let agg = Aggregation {
                mem_context: MemoryContext::root(TrAdderAtomic::new(0), limit),
                ..pass_test_aggregation(&aggs)
            };
            let mut pass = Pass::<Key32>::new(&agg, 0);
            let chunk = input[0].clone().into();
            pass.update(&agg, chunk, &mut None).await.unwrap();
            let held = pass.holds() as u64;
            assert!(
                (limit / 4..=limit).contains(&held),
                "{held} bytes held, limit {limit}"
            );
        }
    }

    /// A pass that cannot write out its states is over the limit once everything it holds exceeds
    /// the minimum working set, hash table included, even when its keys and states do not.
    #[test]
    fn test_spill_pass_unencodable_counts_table() {
        let aggs = [pass_test_agg("(array_agg:varchar[] $1:varchar)")];
        let agg = pass_test_aggregation(&aggs);
        let mut pass = Pass::<Key32>::new(&agg, 1);
        let keys = DataChunk::new(
            vec![I32Array::from_iter((0..100_000).map(Some)).into_ref()],
            100_000,
        );
        for key in <Key32>::build_many(&[0], &keys) {
            if pass.holds() as u64 > MIN_WORKING_SET_BYTES {
                break;
            }
            let states = vec![aggs[0].function.create_state().unwrap()];
            pass.held.grow(group_heap_size(&key, &states));
            pass.groups.insert(key, states);
        }
        assert!((pass.held.bytes() as u64) < MIN_WORKING_SET_BYTES);
        assert!(pass.over_limit(&agg));
    }

    /// A pass over a partition takes back the first group whose states it restores when the group
    /// fits within the minimum working set on its own, with a hash table of one group, as those that
    /// earlier passes write out do, even when no memory is free; and fails on a larger one.
    #[tokio::test]
    async fn test_spill_pass_restores_first_group() {
        let aggs = [pass_test_agg("(string_agg:varchar $1:varchar $2:varchar)")];
        let agg = pass_test_aggregation(&aggs);
        let empty = aggs[0].function.decode_state(Some("".into())).unwrap();
        let fitting = MIN_WORKING_SET_BYTES as usize
            - hash_table_bytes::<(Key32, Vec<AggregateState>)>(1)
            - empty.estimated_size();
        for (len, fits) in [(fitting, true), (fitting + 1, false)] {
            let value = "v".repeat(len);
            let states = DataChunk::new(
                vec![
                    I32Array::from_iter([Some(0)]).into_ref(),
                    Utf8Array::from_iter([Some(value.as_str())]).into_ref(),
                ],
                1,
            );
            let mut pass = Pass::<Key32>::new(&agg, 1);
            let result = pass.restore(&agg, states, &mut None).await;
            if fits {
                result.unwrap();
                assert_eq!(pass.groups.len(), 1);
                assert_eq!(pass.groups.values().next().unwrap().capacity(), 1);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(BatchError::OutOfMemory {
                            reason: Some(_),
                            ..
                        })
                    ),
                    "{result:?}"
                );
            }
        }
    }

    /// The chunk that takes an aggregation over the memory limit may grow its states, even after
    /// the pass stopped admitting groups while under the limit, here as the key of group `b` alone
    /// is larger than the 512 `KiB` limit. Group `a` grows to 2 MB in one chunk.
    #[tokio::test]
    async fn test_spill_hash_agg_crossing_chunk() {
        let b = "b".repeat(700 << 10);
        let value = "v".repeat(2048);
        let chunk = |keys: Vec<&str>, value: &str| {
            let rows = keys.len();
            DataChunk::new(
                vec![
                    Utf8Array::from_iter(keys.into_iter().map(Some)).into_ref(),
                    Utf8Array::from_iter((0..rows).map(|_| Some(value))).into_ref(),
                    Utf8Array::from_iter((0..rows).map(|_| Some(","))).into_ref(),
                ],
                rows,
            )
        };
        let input = [
            chunk(vec!["a", b.as_str()], "v"),
            chunk(vec!["a"; 1000], value.as_str()),
        ];
        let calls = ["(string_agg:varchar $1:varchar $2:varchar)"];
        let ctx = MemoryContext::root(TrAdderAtomic::new(0), 512 << 10);
        check_spilled_agg::<SerializedKey>(&calls, &input, ctx).await;
    }

    /// Growing states fail with `OutOfMemory` rather than exceed the memory limit when they cannot
    /// be encoded, or when one group exceeds the limit on its own, even beside other groups.
    #[tokio::test]
    async fn test_spill_hash_agg_growing_states_out_of_memory() {
        let string_agg = ["(string_agg:varchar $1:varchar $2:varchar)"];
        // Group 0 exceeds the limit in the second chunk and grows in the last, beside group 1.
        let beside_small_group = [(2, 100), (1, 1000), (1, 100)]
            .into_iter()
            .flat_map(|(groups, width)| growing_states_input(1, groups, width))
            .collect_vec();
        for (calls, input) in [
            (
                ["(array_agg:varchar[] $1:varchar)"],
                growing_states_input(100, 4, 100),
            ),
            (string_agg, growing_states_input(100, 1, 100)),
            (string_agg, beside_small_group),
        ] {
            let result = spill_test_agg::<Key32>(
                &calls,
                &input,
                Some(MemoryContext::root(TrAdderAtomic::new(0), 1 << 20)),
            )
            .await;
            assert!(
                matches!(
                    result,
                    Err(BatchError::OutOfMemory {
                        reason: Some(_),
                        ..
                    })
                ),
                "{calls:?}: {result:?}"
            );
        }
    }

    /// Groups that a pass over a partition cannot hold go to partitions of the next level: each
    /// partition of the first level here has about 10,000 groups, whose hash table alone takes more
    /// than the minimum working set while it grows.
    #[tokio::test]
    async fn test_spill_hash_agg_levels() {
        let input = (0..196)
            .map(|chunk| {
                let rows = (0..1024).map(|row| chunk * 1024 + row);
                let payloads = rows.clone().map(|row| (row % 97).to_string()).collect_vec();
                DataChunk::new(
                    vec![
                        I32Array::from_iter(rows.map(Some)).into_ref(),
                        Utf8Array::from_iter(payloads.iter().map(|p| Some(p.as_str()))).into_ref(),
                    ],
                    1024,
                )
            })
            .collect_vec();
        let calls = ["(count:int8 $1:varchar)", "(max:varchar $1:varchar)"];
        check_spilled_agg::<Key32>(&calls, &input, MemoryContext::for_spill_test()).await;
    }

    /// A pass that is over the limit when a chunk starts, as other queries took the memory, stops
    /// admitting groups before it writes out the states that the chunk grows.
    #[tokio::test]
    async fn test_spill_pass_over_limit_from_others() {
        let aggs = [pass_test_agg("(string_agg:varchar $1:varchar $2:varchar)")];
        let root = MemoryContext::root(TrAdderAtomic::new(0), 1 << 20);
        let others = MemoryContext::new(Some(root.clone()), TrAdderAtomic::new(0));
        let agg = Aggregation {
            mem_context: MemoryContext::new(Some(root), TrAdderAtomic::new(0)),
            ..pass_test_aggregation(&aggs)
        };
        let mut pass = Pass::<Key32>::new(&agg, 0);
        let mut dir = None;
        let chunk = DataChunk::from_pretty("i T T\n 0 v ,");
        pass.update(&agg, chunk.into(), &mut dir).await.unwrap();
        assert_eq!(pass.groups.values().next().unwrap().capacity(), 1);
        others.add_unchecked(1 << 20);
        let chunk = DataChunk::from_pretty("i T T\n 0 w ,");
        pass.update(&agg, chunk.into(), &mut dir).await.unwrap();
        assert!(pass.writer.is_some());
    }
}
