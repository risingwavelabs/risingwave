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

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::iter::empty;
use std::marker::PhantomData;
use std::sync::Arc;

use futures::StreamExt;
use futures_async_stream::try_stream;
use itertools::{Either, Itertools};
use prometheus::core::Atomic;
use risingwave_common::array::{Array, BoolArray, DataChunk, RowRef};
use risingwave_common::bitmap::{Bitmap, FilterByBitmap};
use risingwave_common::catalog::Schema;
use risingwave_common::hash::{HashKey, HashKeyDispatcher, PrecomputedBuildHasher};
use risingwave_common::memory::{MemoryContext, MonitoredGlobalAlloc};
use risingwave_common::metrics::TrAdderAtomic;
use risingwave_common::row::Row;
use risingwave_common::types::{DataType, DefaultOrd};
use risingwave_common::util::chunk_coalesce::DataChunkBuilder;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_expr::expr::{BoxedExpression, build_from_prost};
use risingwave_pb::batch_plan::plan_node::NodeBody;

use super::{AsOfDesc, AsOfInequalityType, ChunkedData, JoinType, RowId};
use crate::error::{BatchError, Result};
use crate::executor::{
    BoxedDataChunkStream, BoxedExecutor, BoxedExecutorBuilder, Executor, ExecutorBuilder,
    WrapStreamExecutor,
};
use crate::monitor::BatchSpillMetrics;
use crate::spill::partition::{PARTITION_NUM, PartitionWriter, read_coalesced};
use crate::spill::spill_file::{SpillDir, SpillFile, SpillFileWriter};
use crate::spill::spill_op::SpillBackend;
use crate::spill::spill_op::SpillBackend::Disk;
use crate::spill::{Admission, MIN_WORKING_SET_BYTES, Reservation, hash_table_bytes};
use crate::task::ShutdownToken;

/// Hash Join Executor
///
/// High-level idea:
/// 1. Iterate over the build side (i.e. right table) and build a hash map.
/// 2. Iterate over the probe side (i.e. left table) and compute the hash value of each row.
///    Then find the matched build side row for each probe side row in the hash map.
/// 3. Concatenate the matched pair of probe side row and build side row into a single row and push
///    it into the data chunk builder.
/// 4. Yield chunks from the builder.
pub struct HashJoinExecutor<K> {
    /// Join type e.g. inner, left outer, ...
    join_type: JoinType,
    /// Output schema without applying `output_indices`
    #[expect(dead_code)]
    original_schema: Schema,
    /// Output schema after applying `output_indices`
    schema: Schema,
    /// `output_indices` are the indices of the columns that we needed.
    output_indices: Vec<usize>,
    /// Left child executor
    probe_side_source: BoxedExecutor,
    /// Right child executor
    build_side_source: BoxedExecutor,
    /// Column indices of left keys in equi join
    probe_key_idxs: Vec<usize>,
    /// Column indices of right keys in equi join
    build_key_idxs: Vec<usize>,
    /// Non-equi join condition (optional)
    cond: Option<Arc<BoxedExpression>>,
    /// Whether or not to enable 'IS NOT DISTINCT FROM' semantics for a specific probe/build key
    /// column
    null_matched: Vec<bool>,
    identity: String,
    chunk_size: usize,
    /// Whether the join is an as-of join
    asof_desc: Option<AsOfDesc>,

    spill_backend: Option<SpillBackend>,
    spill_metrics: Arc<BatchSpillMetrics>,

    shutdown_rx: ShutdownToken,

    mem_ctx: MemoryContext,
    _phantom: PhantomData<K>,
}

impl<K: HashKey> Executor for HashJoinExecutor<K> {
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

/// In `JoinHashMap`, we only save the row id of the first build row that has the hash key.
/// In fact, in the build side there may be multiple rows with the same hash key. To handle this
/// case, we use `ChunkedData` to link them together. For example:
///
/// | id | key | row |
/// | --- | --- | --- |
/// | 0 | 1 | (1, 2, 3) |
/// | 1 | 4 | (4, 5, 6) |
/// | 2 | 1 | (1, 3, 7) |
/// | 3 | 1 | (1, 3, 2) |
/// | 4 | 3 | (3, 2, 1) |
///
/// The corresponding join hash map is:
///
/// | key | value |
/// | --- | --- |
/// | 1 | 0 |
/// | 4 | 1 |
/// | 3 | 4 |
///
/// And we save build rows with the same key like this:
///
/// | id | value |
/// | --- | --- |
/// | 0 | 2 |
/// | 1 | None |
/// | 2 | 3 |
/// | 3 | None |
/// | 4 | None |
///
/// This can be seen as an implicit linked list. For convenience, we use `RowIdIter` to iterate all
/// build side row ids with the given key.
pub type JoinHashMap<K> =
    hashbrown::HashMap<K, RowId, PrecomputedBuildHasher, MonitoredGlobalAlloc>;

struct RowIdIter<'a> {
    current_row_id: Option<RowId>,
    next_row_id: &'a ChunkedData<Option<RowId>>,
}

impl ChunkedData<Option<RowId>> {
    fn row_id_iter(&self, begin: Option<RowId>) -> RowIdIter<'_> {
        RowIdIter {
            current_row_id: begin,
            next_row_id: self,
        }
    }
}

impl Iterator for RowIdIter<'_> {
    type Item = RowId;

    fn next(&mut self) -> Option<Self::Item> {
        self.current_row_id.inspect(|row_id| {
            self.current_row_id = self.next_row_id[*row_id];
        })
    }
}

pub struct EquiJoinParams<K> {
    probe_side: BoxedExecutor,
    probe_data_types: Vec<DataType>,
    probe_key_idxs: Vec<usize>,
    build_side: Vec<DataChunk, MonitoredGlobalAlloc>,
    build_data_types: Vec<DataType>,
    full_data_types: Vec<DataType>,
    hash_map: JoinHashMap<K>,
    next_build_row_with_same_key: ChunkedData<Option<RowId>>,
    chunk_size: usize,
    shutdown_rx: ShutdownToken,
    asof_desc: Option<AsOfDesc>,
}

impl<K> EquiJoinParams<K> {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new(
        probe_side: BoxedExecutor,
        probe_data_types: Vec<DataType>,
        probe_key_idxs: Vec<usize>,
        build_side: Vec<DataChunk, MonitoredGlobalAlloc>,
        build_data_types: Vec<DataType>,
        full_data_types: Vec<DataType>,
        hash_map: JoinHashMap<K>,
        next_build_row_with_same_key: ChunkedData<Option<RowId>>,
        chunk_size: usize,
        shutdown_rx: ShutdownToken,
        asof_desc: Option<AsOfDesc>,
    ) -> Self {
        Self {
            probe_side,
            probe_data_types,
            probe_key_idxs,
            build_side,
            build_data_types,
            full_data_types,
            hash_map,
            next_build_row_with_same_key,
            chunk_size,
            shutdown_rx,
            asof_desc,
        }
    }

    pub(crate) fn is_asof_join(&self) -> bool {
        self.asof_desc.is_some()
    }
}

/// What a join type outputs for probe or build rows, besides matched pairs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RowOutput {
    /// Nothing.
    Omit,
    /// Each matched row, once (semi join).
    Matched,
    /// Each unmatched row (anti join).
    Unmatched,
    /// Each unmatched row, padded with NULLs for the other side (outer join).
    UnmatchedWithNulls,
}

impl RowOutput {
    fn emits(self, matched: bool) -> bool {
        match self {
            RowOutput::Omit => false,
            RowOutput::Matched => matched,
            RowOutput::Unmatched | RowOutput::UnmatchedWithNulls => !matched,
        }
    }
}

/// What a join type outputs. See [`HashJoinExecutor::do_probe`].
#[derive(Clone, Copy)]
struct JoinOutput {
    /// Whether to output each matched pair of a probe row and a build row.
    pairs: bool,
    probe_rows: RowOutput,
    build_rows: RowOutput,
}

impl JoinOutput {
    fn new(join_type: JoinType) -> Self {
        use RowOutput::*;
        let (pairs, probe_rows, build_rows) = match join_type {
            JoinType::Inner | JoinType::AsOfInner => (true, Omit, Omit),
            JoinType::LeftOuter | JoinType::AsOfLeftOuter => (true, UnmatchedWithNulls, Omit),
            JoinType::LeftSemi => (false, Matched, Omit),
            JoinType::LeftAnti => (false, Unmatched, Omit),
            JoinType::RightOuter => (true, Omit, UnmatchedWithNulls),
            JoinType::RightSemi => (false, Omit, Matched),
            JoinType::RightAnti => (false, Omit, Unmatched),
            JoinType::FullOuter => (true, UnmatchedWithNulls, UnmatchedWithNulls),
        };
        Self {
            pairs,
            probe_rows,
            build_rows,
        }
    }

    /// Whether all candidates of a probe row are needed. If not, only whether the probe row
    /// matched matters, and its remaining candidates are skipped once it has.
    fn needs_every_candidate(self) -> bool {
        self.pairs || self.build_rows != RowOutput::Omit
    }

    /// Data types of the rows output for probe or build rows.
    fn row_data_types(
        self,
        probe_data_types: &[DataType],
        build_data_types: &[DataType],
        full_data_types: &[DataType],
    ) -> Vec<DataType> {
        use RowOutput::*;
        match (self.probe_rows, self.build_rows) {
            (Matched | Unmatched, _) => probe_data_types.to_vec(),
            (_, Matched | Unmatched) => build_data_types.to_vec(),
            _ => full_data_types.to_vec(),
        }
    }
}

/// Whether each probe row of the current probe chunk and each build row has matched. Each side
/// is only tracked if the join outputs rows of that side.
struct MatchState {
    probe: Option<Vec<bool>>,
    build: Option<ChunkedData<bool>>,
}

impl MatchState {
    fn mark(&mut self, probe_row_id: usize, build_row_id: RowId) {
        self.mark_probe(probe_row_id);
        if let Some(build) = &mut self.build {
            build[build_row_id] = true;
        }
    }

    fn mark_probe(&mut self, probe_row_id: usize) {
        if let Some(probe) = &mut self.probe {
            probe[probe_row_id] = true;
        }
    }

    fn probe_matched(&self, probe_row_id: usize) -> bool {
        self.probe.as_ref().is_some_and(|probe| probe[probe_row_id])
    }
}

/// The probe and build row ids of the candidate pairs buffered for evaluating the non-equi
/// condition, in the order of the buffered rows. Only the ids of the sides whose match state is
/// tracked are kept.
#[derive(Default)]
struct PairRowIds {
    probe: Vec<usize>,
    build: Vec<RowId>,
}

impl PairRowIds {
    fn push(&mut self, matched: &MatchState, probe_row_id: usize, build_row_id: RowId) {
        if matched.probe.is_some() {
            self.probe.push(probe_row_id);
        }
        if matched.build.is_some() {
            self.build.push(build_row_id);
        }
    }

    /// Evaluates `cond` on `pairs`, the buffered candidate pairs, and marks the rows of each pair
    /// that satisfies it as matched. Returns the matched pairs if the join outputs them.
    async fn evaluate(
        &mut self,
        mut pairs: DataChunk,
        cond: &BoxedExpression,
        matched: &mut MatchState,
        output_pairs: bool,
    ) -> Result<Option<DataChunk>> {
        let satisfied: Bitmap = cond.eval(&pairs).await?.as_bool().iter().collect();
        for pair in satisfied.iter_ones() {
            if let Some(probe) = &mut matched.probe {
                probe[self.probe[pair]] = true;
            }
            if let Some(build) = &mut matched.build {
                build[self.build[pair]] = true;
            }
        }
        self.probe.clear();
        self.build.clear();
        Ok(output_pairs.then(|| {
            pairs.set_visibility(satisfied);
            pairs
        }))
    }
}

/// Reads the build rows of a hash join within the memory limit, and builds their hash table.
struct TableBuilder<'a, K: HashKey> {
    /// Memory taken regardless of the limit: [`MIN_WORKING_SET_BYTES`] for a partition or a block
    /// once the join spills, and none before.
    min_working_set: u64,
    key_idxs: &'a [usize],
    null_matched: &'a [bool],
    /// Whether the join keeps a match flag for each build row, to output build rows by it.
    build_flags: bool,
    mem_ctx: &'a MemoryContext,
    shutdown_rx: &'a ShutdownToken,
    _phantom: PhantomData<K>,
}

/// The build rows that [`TableBuilder::read_rows`] read, with the memory charged for them.
struct BuildRows {
    /// The rows to build a hash table of.
    chunks: Vec<DataChunk, MonitoredGlobalAlloc>,
    /// The chunk that did not fit and ended the reading, if the input did not end.
    rejected: Option<DataChunk>,
    /// Charged for `chunks` and `rejected`.
    rows: Reservation,
    /// Reserved for the hash table of `chunks`: until it is built, all of it; then what its
    /// allocator does not see, `rows_table_bytes`.
    table: Reservation,
    /// The rows of `chunks` whose keys enter the table.
    in_table_rows: usize,
    /// [`TableBuilder::rows_table_bytes`] of `chunks`.
    rows_table_bytes: usize,
}

impl<K: HashKey> TableBuilder<'_, K> {
    /// Reads rows from `first` and then `build_stream` while they fit in memory with their hash
    /// table, or stay within `min_working_set`, until the stream ends. The chunk that does not fit
    /// is read too and ends the reading, apart from the rows.
    async fn read_rows(
        &self,
        build_stream: &mut BoxedDataChunkStream,
        mut first: Option<DataChunk>,
    ) -> Result<BuildRows> {
        let mut rows = BuildRows {
            chunks: Vec::new_in(self.mem_ctx.global_allocator()),
            rejected: None,
            rows: Reservation::new(self.mem_ctx.clone()),
            table: Reservation::new(self.mem_ctx.clone()),
            in_table_rows: 0,
            rows_table_bytes: 0,
        };
        loop {
            let chunk = match first.take() {
                Some(chunk) => chunk,
                // Unmatched build rows are emitted by walking all physical rows, so drop invisible
                // rows here to keep them out of right outer/anti and full outer join results.
                None => match build_stream.next().await {
                    Some(chunk) => chunk?.compact_vis(),
                    None => break,
                },
            };
            if chunk.cardinality() == 0 {
                continue;
            }
            let chunk_size = chunk.estimated_heap_size();
            let (held, table) = (rows.rows.bytes() + rows.table.bytes(), rows.table.bytes());
            let admission = Admission::new(self.mem_ctx, held, self.min_working_set);
            rows.rows.grow(chunk_size);
            if let Some(chunk) = self.take(&mut rows, chunk, |table_size| {
                admission.admits(held, chunk_size + table_size - table)
            }) {
                rows.rejected = Some(chunk);
                break;
            }
        }
        Ok(rows)
    }

    /// Takes `chunk`, which `rows` already charge, into the rows of the table if `fits` accepts
    /// what the table then takes, and otherwise hands it back.
    fn take(
        &self,
        rows: &mut BuildRows,
        chunk: DataChunk,
        fits: impl FnOnce(usize) -> bool,
    ) -> Option<DataChunk> {
        let in_table = matchable_rows(&chunk, self.key_idxs, self.null_matched);
        let in_table_rows = rows.in_table_rows + in_table.count_ones();
        let rows_table_bytes = rows.rows_table_bytes + self.rows_table_bytes(&chunk, &in_table);
        let table_size = hash_table_bytes::<(K, RowId)>(in_table_rows) + rows_table_bytes;
        if !fits(table_size) {
            return Some(chunk);
        }
        rows.chunks.push(chunk);
        rows.in_table_rows = in_table_rows;
        rows.rows_table_bytes = rows_table_bytes;
        rows.table.set(table_size);
        None
    }

    /// Builds the hash table of `rows.chunks`. Its allocator charges the buckets.
    fn build(&self, rows: &mut BuildRows) -> Result<(JoinHashMap<K>, ChunkedData<Option<RowId>>)> {
        rows.table.set(rows.rows_table_bytes);
        let mut hash_map = JoinHashMap::with_capacity_and_hasher_in(
            rows.in_table_rows,
            PrecomputedBuildHasher,
            self.mem_ctx.global_allocator(),
        );
        let mut next_build_row_with_same_key =
            ChunkedData::with_chunk_sizes(rows.chunks.iter().map(|chunk| chunk.capacity()))?;
        for (chunk_id, chunk) in rows.chunks.iter().enumerate() {
            self.shutdown_rx.check()?;
            let in_table = matchable_rows(chunk, self.key_idxs, self.null_matched);
            for (row_id, key) in K::build_many(self.key_idxs, chunk)
                .into_iter()
                .enumerate()
                .filter_by_bitmap(&in_table)
            {
                self.shutdown_rx.check()?;
                let row_id = RowId::new(chunk_id, row_id);
                next_build_row_with_same_key[row_id] = hash_map.insert(key, row_id);
            }
        }
        Ok((hash_map, next_build_row_with_same_key))
    }

    /// The bytes each row takes besides its key: its link in the same-key chain, and its match
    /// flag, which the probe allocates, if the join keeps them.
    fn row_bytes(&self) -> usize {
        size_of::<Option<RowId>>() + usize::from(self.build_flags)
    }

    /// The bytes that the hash table takes besides its buckets for the rows of `chunk`:
    /// [`Self::row_bytes`] for each, and the heap of the keys of the rows `in_table`. Keys that
    /// need no dropping own no heap, so only the others are built here, to size it.
    fn rows_table_bytes(&self, chunk: &DataChunk, in_table: &Bitmap) -> usize {
        let keys_heap: usize = if std::mem::needs_drop::<K>() {
            K::build_many(self.key_idxs, chunk)
                .iter()
                .enumerate()
                .filter_by_bitmap(in_table)
                .map(|(_, key)| key.estimated_heap_size())
                .sum()
        } else {
            0
        };
        chunk.capacity() * self.row_bytes() + keys_heap
    }
}

/// The visible rows of `chunk` whose keys can match: those without a NULL in a key column that does
/// not match NULLs.
fn matchable_rows(chunk: &DataChunk, key_idxs: &[usize], null_matched: &[bool]) -> Bitmap {
    let mut matchable = chunk.visibility().clone();
    for (key_idx, null_matched) in key_idxs.iter().zip_eq_fast(null_matched) {
        if !null_matched {
            matchable = &matchable & chunk.column_at(*key_idx).null_bitmap();
        }
    }
    matchable
}

impl<K: HashKey> HashJoinExecutor<K> {
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn do_execute(self: Box<Self>) {
        // This invocation owns its accounting. Its private context releases remaining charges
        // on completion, errors, or cancellation, even if the shared parent stays alive.
        let mem_ctx = MemoryContext::new(Some(self.mem_ctx.clone()), TrAdderAtomic::new(0));

        let probe_schema = self.probe_side_source.schema().clone();
        let build_schema = self.build_side_source.schema().clone();
        let probe_data_types = self.probe_side_source.schema().data_types();
        let build_data_types = self.build_side_source.schema().data_types();
        let full_data_types = [probe_data_types.clone(), build_data_types.clone()].concat();

        let builder = TableBuilder::<K> {
            min_working_set: 0,
            key_idxs: &self.build_key_idxs,
            null_matched: &self.null_matched,
            build_flags: JoinOutput::new(self.join_type).build_rows != RowOutput::Omit,
            mem_ctx: &mem_ctx,
            shutdown_rx: &self.shutdown_rx,
            _phantom: PhantomData,
        };
        let mut build_side_stream = self.build_side_source.execute();
        let mut build = builder.read_rows(&mut build_side_stream, None).await?;
        if build.rejected.is_none() {
            let (hash_map, next_build_row_with_same_key) = builder.build(&mut build)?;
            let BuildRows {
                chunks,
                rows: _rows,
                table: _table,
                ..
            } = build;
            let params = EquiJoinParams::new(
                self.probe_side_source,
                probe_data_types,
                self.probe_key_idxs,
                chunks,
                build_data_types,
                full_data_types,
                hash_map,
                next_build_row_with_same_key,
                self.chunk_size,
                self.shutdown_rx.clone(),
                self.asof_desc,
            );
            #[for_await]
            for chunk in Self::probe_and_project(
                params,
                self.join_type,
                self.cond.as_deref(),
                &self.output_indices,
                self.schema.data_types(),
                None,
            ) {
                yield chunk?
            }
            return Ok(());
        }
        let Some(spill_backend) = self.spill_backend.clone() else {
            return Err(BatchError::OutOfMemory {
                limit: self.mem_ctx.mem_limit(),
                reason: None,
            });
        };

        // A Grace hash join: both sides are partitioned by the join key, so rows that can match
        // meet in the same partition, and the partitions are joined one at a time.
        info!(
            identity = self.identity,
            "batch hash join executor starts to spill"
        );
        let join = SpilledJoin::<K> {
            join_type: self.join_type,
            output: JoinOutput::new(self.join_type),
            output_indices: self.output_indices.clone(),
            output_data_types: self.schema.data_types(),
            probe_schema,
            build_schema,
            full_data_types,
            probe_key_idxs: self.probe_key_idxs.clone(),
            build_key_idxs: self.build_key_idxs.clone(),
            null_matched: self.null_matched.clone(),
            cond: self.cond.clone(),
            asof_desc: self.asof_desc.clone(),
            chunk_size: self.chunk_size,
            shutdown_rx: self.shutdown_rx.clone(),
            mem_ctx: mem_ctx.clone(),
            dir: SpillDir::create(spill_backend, self.spill_metrics.clone())?,
            _phantom: PhantomData,
        };
        let mut partitions = vec![];
        #[for_await]
        for chunk in join.write_partitions(
            build,
            build_side_stream,
            self.probe_side_source.execute(),
            None,
            None,
            &mut partitions,
        ) {
            yield chunk?;
        }
        while let Some(partition) = partitions.pop() {
            #[for_await]
            for chunk in join.join_partition(partition, &mut partitions) {
                yield chunk?;
            }
        }
    }

    /// Probes the hash table, projects the output to `output_indices`, and yields chunks of
    /// `params.chunk_size` rows. See [`Self::do_probe`] for `probe_matched`.
    ///
    /// AS OF joins apply their condition through `asof_desc`, so `cond` is ignored for them.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    pub(super) async fn probe_and_project<'a>(
        params: EquiJoinParams<K>,
        join_type: JoinType,
        cond: Option<&'a BoxedExpression>,
        output_indices: &'a [usize],
        output_data_types: Vec<DataType>,
        probe_matched: Option<&'a mut ProbeMatched>,
    ) {
        let cond = cond.filter(|_| !params.is_asof_join());
        let chunk_size = params.chunk_size;
        let stream = Self::do_probe(params, join_type, cond, probe_matched);
        if cond.is_some() {
            // Evaluating the condition hides rows and leaves partial chunks behind, so realign
            // the output chunks.
            let mut output_chunk_builder = DataChunkBuilder::new(output_data_types, chunk_size);
            #[for_await]
            for chunk in stream {
                for output_chunk in
                    output_chunk_builder.append_chunk(chunk?.project(output_indices))
                {
                    yield output_chunk
                }
            }
            if let Some(output_chunk) = output_chunk_builder.consume_all() {
                yield output_chunk
            }
        } else {
            #[for_await]
            for chunk in stream {
                yield chunk?.project(output_indices)
            }
        }
    }

    /// Probes the hash table with each probe row and produces the join output.
    ///
    /// The candidates of a probe row are the build rows with the same key, or for an AS OF join,
    /// the closest of them. A candidate pair matches if it satisfies the non-equi condition
    /// `cond`, or always if there is none. A probe or build row is matched if it is part of a
    /// matched pair. [`JoinOutput`] gives what each join type outputs:
    ///
    /// | join type         | matched pairs | probe rows            | build rows            |
    /// |-------------------|---------------|-----------------------|-----------------------|
    /// | inner             | yes           |                       |                       |
    /// | left outer        | yes           | unmatched, with NULLs |                       |
    /// | left semi / anti  |               | matched / unmatched   |                       |
    /// | right outer       | yes           |                       | unmatched, with NULLs |
    /// | right semi / anti |               |                       | matched / unmatched   |
    /// | full outer        | yes           | unmatched, with NULLs | unmatched, with NULLs |
    ///
    /// With a condition, candidate pairs are buffered and the condition is evaluated on a whole
    /// chunk of them at a time. Probe rows are output per probe chunk: if the join outputs them,
    /// all candidates of a probe chunk are evaluated before moving on to the next one, so that
    /// they have their final match state. Build rows are output after the last probe chunk.
    ///
    /// With `probe_matched`, the probe input is one of several passes over the same probe rows, each
    /// against a different part of the build side. Probe rows then are not output: their match
    /// state is read from and written to `probe_matched` in the order of the probe input, and the
    /// caller outputs them after the last pass.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn do_probe<'a>(
        EquiJoinParams {
            probe_side,
            probe_data_types,
            probe_key_idxs,
            build_side,
            build_data_types,
            full_data_types,
            hash_map,
            next_build_row_with_same_key,
            chunk_size,
            shutdown_rx,
            asof_desc,
        }: EquiJoinParams<K>,
        join_type: JoinType,
        cond: Option<&'a BoxedExpression>,
        mut probe_matched: Option<&'a mut ProbeMatched>,
    ) {
        let output = JoinOutput::new(join_type);
        let mut pair_builder = DataChunkBuilder::new(full_data_types.clone(), chunk_size);
        let mut pair_row_ids = PairRowIds::default();
        let mut row_builder = DataChunkBuilder::new(
            output.row_data_types(&probe_data_types, &build_data_types, &full_data_types),
            chunk_size,
        );
        // One row of NULLs for each side, to pad the unmatched rows of the other side.
        let null_probe_row = Self::null_row(&probe_data_types);
        let null_build_row = Self::null_row(&build_data_types);
        let mut matched = MatchState {
            probe: (output.probe_rows != RowOutput::Omit).then(Vec::new),
            build: (output.build_rows != RowOutput::Omit)
                .then(|| ChunkedData::with_chunk_sizes(build_side.iter().map(|c| c.capacity())))
                .transpose()?,
        };

        #[for_await]
        for probe_chunk in probe_side.execute() {
            shutdown_rx.check()?;
            let probe_chunk = probe_chunk?;
            let probe_keys = K::build_many(&probe_key_idxs, &probe_chunk);
            if let Some(chunk_matched) = &mut matched.probe {
                chunk_matched.clear();
                match &mut probe_matched {
                    Some(probe_matched) => {
                        probe_matched
                            .load(probe_chunk.capacity(), chunk_matched)
                            .await?
                    }
                    None => chunk_matched.resize(probe_chunk.capacity(), false),
                }
            }

            for (probe_row_id, probe_key) in probe_keys
                .iter()
                .enumerate()
                .filter_by_bitmap(probe_chunk.visibility())
            {
                let first_same_key_row = hash_map.get(probe_key).copied();
                if cond.is_none() && !output.pairs {
                    // Semi and anti joins without a condition: every candidate matches, and only
                    // which rows matched is needed.
                    if first_same_key_row.is_some() {
                        matched.mark_probe(probe_row_id);
                    }
                    if let Some(build_matched) = &mut matched.build {
                        for build_row_id in
                            next_build_row_with_same_key.row_id_iter(first_same_key_row)
                        {
                            shutdown_rx.check()?;
                            build_matched[build_row_id] = true;
                        }
                    }
                    continue;
                }
                let same_key_rows = next_build_row_with_same_key.row_id_iter(first_same_key_row);
                let candidates = match &asof_desc {
                    Some(asof_desc) => Either::Right(
                        Self::find_asof_matched_rows(
                            probe_chunk.row_at_unchecked_vis(probe_row_id),
                            &build_side,
                            same_key_rows,
                            asof_desc,
                        )
                        .into_iter(),
                    ),
                    None => Either::Left(same_key_rows),
                };
                for build_row_id in candidates {
                    shutdown_rx.check()?;
                    if !output.needs_every_candidate() && matched.probe_matched(probe_row_id) {
                        break;
                    }
                    if let Some(cond) = cond {
                        pair_row_ids.push(&matched, probe_row_id, build_row_id);
                        if let Some(pairs) = Self::append_one_row(
                            &mut pair_builder,
                            &probe_chunk,
                            probe_row_id,
                            &build_side[build_row_id.chunk_id()],
                            build_row_id.row_id(),
                        ) && let Some(chunk) = pair_row_ids
                            .evaluate(pairs, cond, &mut matched, output.pairs)
                            .await?
                        {
                            yield chunk
                        }
                    } else {
                        matched.mark(probe_row_id, build_row_id);
                        if output.pairs
                            && let Some(chunk) = Self::append_one_row(
                                &mut pair_builder,
                                &probe_chunk,
                                probe_row_id,
                                &build_side[build_row_id.chunk_id()],
                                build_row_id.row_id(),
                            )
                        {
                            yield chunk
                        }
                    }
                }
            }

            // Evaluate the remaining candidates of this probe chunk, so that its probe rows have
            // their final match state before they are output.
            if let Some(cond) = cond
                && output.probe_rows != RowOutput::Omit
                && let Some(pairs) = pair_builder.consume_all()
                && let Some(chunk) = pair_row_ids
                    .evaluate(pairs, cond, &mut matched, output.pairs)
                    .await?
            {
                yield chunk
            }
            if let Some(probe_matched) = &mut probe_matched
                && let Some(chunk_matched) = &matched.probe
            {
                probe_matched.store(chunk_matched).await?;
            } else if let Some(chunk_matched) = &matched.probe {
                for probe_row_id in probe_chunk.visibility().iter_ones() {
                    if output.probe_rows.emits(chunk_matched[probe_row_id])
                        && let Some(chunk) = Self::append_probe_row_output(
                            &mut row_builder,
                            output.probe_rows,
                            &probe_chunk,
                            probe_row_id,
                            &null_build_row,
                        )
                    {
                        yield chunk
                    }
                }
            }
        }

        if let Some(pairs) = pair_builder.consume_all() {
            if let Some(cond) = cond {
                if let Some(chunk) = pair_row_ids
                    .evaluate(pairs, cond, &mut matched, output.pairs)
                    .await?
                {
                    yield chunk
                }
            } else {
                yield pairs
            }
        }
        if let Some(build_matched) = &matched.build {
            for build_row_id in build_matched.all_row_ids() {
                if output.build_rows.emits(build_matched[build_row_id])
                    && let Some(chunk) = Self::append_build_row_output(
                        &mut row_builder,
                        output.build_rows,
                        &build_side[build_row_id.chunk_id()],
                        build_row_id.row_id(),
                        &null_probe_row,
                    )
                {
                    yield chunk
                }
            }
        }
        if let Some(chunk) = row_builder.consume_all() {
            yield chunk
        }
    }

    fn null_row(data_types: &[DataType]) -> DataChunk {
        let columns = data_types
            .iter()
            .map(|data_type| {
                let mut builder = data_type.create_array_builder(1);
                builder.append_null();
                builder.finish().into()
            })
            .collect();
        DataChunk::new(columns, 1)
    }

    fn append_probe_row_output(
        chunk_builder: &mut DataChunkBuilder,
        output: RowOutput,
        probe_chunk: &DataChunk,
        probe_row_id: usize,
        null_build_row: &DataChunk,
    ) -> Option<DataChunk> {
        if output == RowOutput::UnmatchedWithNulls {
            Self::append_one_row(chunk_builder, probe_chunk, probe_row_id, null_build_row, 0)
        } else {
            Self::append_one_probe_row(chunk_builder, probe_chunk, probe_row_id)
        }
    }

    fn append_build_row_output(
        chunk_builder: &mut DataChunkBuilder,
        output: RowOutput,
        build_chunk: &DataChunk,
        build_row_id: usize,
        null_probe_row: &DataChunk,
    ) -> Option<DataChunk> {
        if output == RowOutput::UnmatchedWithNulls {
            Self::append_one_row(chunk_builder, null_probe_row, 0, build_chunk, build_row_id)
        } else {
            Self::append_one_build_row(chunk_builder, build_chunk, build_row_id)
        }
    }

    fn append_one_row(
        chunk_builder: &mut DataChunkBuilder,
        probe_chunk: &DataChunk,
        probe_row_id: usize,
        build_chunk: &DataChunk,
        build_row_id: usize,
    ) -> Option<DataChunk> {
        chunk_builder.append_one_row_from_array_elements(
            probe_chunk.columns().iter().map(|c| c.as_ref()),
            probe_row_id,
            build_chunk.columns().iter().map(|c| c.as_ref()),
            build_row_id,
        )
    }

    fn append_one_probe_row(
        chunk_builder: &mut DataChunkBuilder,
        probe_chunk: &DataChunk,
        probe_row_id: usize,
    ) -> Option<DataChunk> {
        chunk_builder.append_one_row_from_array_elements(
            probe_chunk.columns().iter().map(|c| c.as_ref()),
            probe_row_id,
            empty(),
            0,
        )
    }

    fn append_one_build_row(
        chunk_builder: &mut DataChunkBuilder,
        build_chunk: &DataChunk,
        build_row_id: usize,
    ) -> Option<DataChunk> {
        chunk_builder.append_one_row_from_array_elements(
            empty(),
            0,
            build_chunk.columns().iter().map(|c| c.as_ref()),
            build_row_id,
        )
    }

    fn find_asof_matched_rows(
        probe_row_ref: RowRef<'_>,
        build_side: &[DataChunk],
        build_side_row_iter: RowIdIter<'_>,
        asof_join_condition: &AsOfDesc,
    ) -> Option<RowId> {
        let probe_inequality_value = probe_row_ref.datum_at(asof_join_condition.left_idx);
        if let Some(probe_inequality_scalar) = probe_inequality_value {
            let mut result_row_id: Option<RowId> = None;
            let mut build_row_ref;

            for build_row_id in build_side_row_iter {
                build_row_ref =
                    build_side[build_row_id.chunk_id()].row_at_unchecked_vis(build_row_id.row_id());
                let build_inequality_value = build_row_ref.datum_at(asof_join_condition.right_idx);
                if let Some(build_inequality_scalar) = build_inequality_value {
                    let mut pick_result = |compare: fn(Ordering) -> bool| {
                        if let Some(result_row_id_inner) = result_row_id {
                            let result_row_ref = build_side[result_row_id_inner.chunk_id()]
                                .row_at_unchecked_vis(result_row_id_inner.row_id());
                            let result_inequality_scalar = result_row_ref
                                .datum_at(asof_join_condition.right_idx)
                                .unwrap();
                            if compare(
                                probe_inequality_scalar.default_cmp(&build_inequality_scalar),
                            ) && compare(
                                build_inequality_scalar.default_cmp(&result_inequality_scalar),
                            ) {
                                result_row_id = Some(build_row_id);
                            }
                        } else if compare(
                            probe_inequality_scalar.default_cmp(&build_inequality_scalar),
                        ) {
                            result_row_id = Some(build_row_id);
                        }
                    };
                    match asof_join_condition.inequality_type {
                        AsOfInequalityType::Lt => {
                            pick_result(Ordering::is_lt);
                        }
                        AsOfInequalityType::Le => {
                            pick_result(Ordering::is_le);
                        }
                        AsOfInequalityType::Gt => {
                            pick_result(Ordering::is_gt);
                        }
                        AsOfInequalityType::Ge => {
                            pick_result(Ordering::is_ge);
                        }
                    }
                }
            }
            result_row_id
        } else {
            None
        }
    }
}

/// Levels in a row that may fail to shrink a partition by a tenth before it is joined in blocks.
const MAX_LEVELS_WITHOUT_PROGRESS: u32 = 3;

const BUILD: usize = 0;
const PROBE: usize = 1;

/// The build keys written to one partition: whether they differ, and the key of most rows if one
/// holds more than half of them, by a majority vote.
struct PartitionKeys<K> {
    candidate: Option<K>,
    votes: usize,
    several: bool,
    /// The heap of `candidate`.
    charge: Reservation,
}

impl<K: HashKey> PartitionKeys<K> {
    fn new_per_partition(mem_ctx: &MemoryContext) -> Vec<Self> {
        (0..PARTITION_NUM)
            .map(|_| Self {
                candidate: None,
                votes: 0,
                several: false,
                charge: Reservation::new(mem_ctx.clone()),
            })
            .collect()
    }

    fn observe(&mut self, key: &K) {
        match &self.candidate {
            Some(candidate) if candidate == key => self.votes += 1,
            Some(_) if self.votes > 0 => {
                self.votes -= 1;
                self.several = true;
            }
            candidate => {
                self.several |= candidate.is_some();
                self.charge.set(key.estimated_heap_size());
                self.candidate = Some(key.clone());
                self.votes = 1;
            }
        }
    }
}

/// A spilled partition: its build and probe files.
struct JoinPartition<K> {
    files: [SpillFile; 2],
    /// Spills that produced the partition.
    level: u32,
    /// All build rows have the same key, so partitioning cannot split them.
    single_key: bool,
    levels_without_progress: u32,
    /// For an AS OF join over several build keys, the keys of the partition, whose candidate is the
    /// key of most rows if one holds more than half of them.
    majority: Option<PartitionKeys<K>>,
}

/// The match state of the probe rows of a partition joined in blocks: whether each has matched a
/// build row of an earlier block. Each block reads it along with the probe rows and writes it
/// anew, so that it takes a chunk of memory rather than a bit for every probe row.
pub(super) struct ProbeMatched {
    previous: MatchedReader,
    next: SpillFileWriter,
}

impl ProbeMatched {
    /// Appends the match state of the next `rows` probe rows to `matched`.
    async fn load(&mut self, rows: usize, matched: &mut Vec<bool>) -> Result<()> {
        self.previous.read(rows, matched).await
    }

    async fn store(&mut self, matched: &[bool]) -> Result<()> {
        let flags = BoolArray::from_iter(matched.iter().map(|matched| Some(*matched)));
        self.next
            .write_chunk(&DataChunk::new(vec![flags.into_ref()], matched.len()))
            .await
    }
}

/// Reads a match state that [`ProbeMatched::store`] wrote, in the order of the probe rows. Without
/// a file, no probe row has matched.
struct MatchedReader(Option<(BoxedDataChunkStream, VecDeque<bool>)>);

impl MatchedReader {
    fn new(file: Option<&SpillFile>, mem_ctx: &MemoryContext) -> Self {
        Self(file.map(|file| (file.read(mem_ctx), VecDeque::new())))
    }

    /// Appends the match state of the next `rows` probe rows to `matched`.
    async fn read(&mut self, rows: usize, matched: &mut Vec<bool>) -> Result<()> {
        let Some((stream, pending)) = &mut self.0 else {
            matched.resize(matched.len() + rows, false);
            return Ok(());
        };
        while pending.len() < rows {
            let chunk = stream.next().await.expect("one flag per probe row")?;
            pending.extend(
                chunk
                    .column_at(0)
                    .as_bool()
                    .iter()
                    .map(|flag| flag == Some(true)),
            );
        }
        matched.extend(pending.drain(..rows));
        Ok(())
    }
}

/// What a spilling [`HashJoinExecutor`] needs to join its partitions.
///
/// Rows with a NULL in a key column that does not match NULLs can match nothing, so they are output
/// (if the join outputs unmatched rows of their side) or dropped before partitioning. The rest are
/// partitioned by the join key, and the partitions are joined one at a time. A partition whose
/// build side fits in memory with its hash table is joined in memory, and one that does not is
/// partitioned again. When that cannot split it, because its build rows have a single key or
/// several levels did not shrink it, it is joined in blocks: each block of build rows that fits in
/// memory with its hash table, or a single chunk that does not, is joined with all its probe rows.
/// An AS OF join is not joined in blocks: it splits off a key instead, and fails if a single key
/// does not fit.
struct SpilledJoin<K> {
    join_type: JoinType,
    output: JoinOutput,
    output_indices: Vec<usize>,
    output_data_types: Vec<DataType>,
    probe_schema: Schema,
    build_schema: Schema,
    full_data_types: Vec<DataType>,
    probe_key_idxs: Vec<usize>,
    build_key_idxs: Vec<usize>,
    null_matched: Vec<bool>,
    cond: Option<Arc<BoxedExpression>>,
    asof_desc: Option<AsOfDesc>,
    chunk_size: usize,
    shutdown_rx: ShutdownToken,
    mem_ctx: MemoryContext,
    dir: SpillDir,
    _phantom: PhantomData<K>,
}

impl<K: HashKey> SpilledJoin<K> {
    fn table_builder(&self) -> TableBuilder<'_, K> {
        TableBuilder {
            min_working_set: MIN_WORKING_SET_BYTES,
            key_idxs: &self.build_key_idxs,
            null_matched: &self.null_matched,
            build_flags: self.output.build_rows != RowOutput::Omit,
            mem_ctx: &self.mem_ctx,
            shutdown_rx: &self.shutdown_rx,
            _phantom: PhantomData,
        }
    }

    /// A writer that partitions the rows of a partition at `level`.
    fn partition_writer(&self, level: u32) -> Result<PartitionWriter<2>> {
        PartitionWriter::new(
            &self.dir,
            level,
            [
                self.build_schema.data_types(),
                self.probe_schema.data_types(),
            ],
            self.chunk_size,
            &self.mem_ctx,
        )
    }

    /// The partition of each key: by hash, or when `peeled` is split off, 0 for it and 1 for the
    /// other keys.
    fn partitions_of(writer: &PartitionWriter<2>, keys: &[K], peeled: Option<&K>) -> Vec<u8> {
        match peeled {
            Some(peeled) => keys.iter().map(|key| u8::from(key != peeled)).collect(),
            None => writer.partitions_of(keys),
        }
    }

    /// Writes the build rows that `build` holds, the rest of `build_stream` and `probe_stream` to
    /// partitions at the level after `parent`, splitting off `peeled` if given, into `partitions`.
    /// Yields the output for the rows that can match nothing.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn write_partitions<'a>(
        &'a self,
        build: BuildRows,
        build_stream: BoxedDataChunkStream,
        probe_stream: BoxedDataChunkStream,
        parent: Option<&'a JoinPartition<K>>,
        peeled: Option<K>,
        partitions: &'a mut Vec<JoinPartition<K>>,
    ) {
        let mut writer = self.partition_writer(parent.map_or(0, |parent| parent.level))?;
        let mut keys = PartitionKeys::new_per_partition(&self.mem_ctx);
        let BuildRows {
            chunks,
            rejected,
            mut rows,
            table,
            ..
        } = build;
        drop(table);
        for chunk in chunks.into_iter().chain(rejected) {
            self.shutdown_rx.check()?;
            // From here only the partition writer charges these rows, so this loop drops them
            // before it yields.
            rows.shrink(chunk.estimated_heap_size());
            let output = self
                .write_build(&mut writer, &mut keys, &chunk, peeled.as_ref())
                .await?;
            drop(chunk);
            for output in output {
                yield output;
            }
        }
        #[for_await]
        for chunk in build_stream {
            let chunk = chunk?.compact_vis();
            for output in self
                .write_build(&mut writer, &mut keys, &chunk, peeled.as_ref())
                .await?
            {
                yield output;
            }
        }
        #[for_await]
        for chunk in probe_stream {
            let chunk = chunk?;
            for output in self
                .write_probe(&mut writer, &chunk, peeled.as_ref())
                .await?
            {
                yield output;
            }
        }
        partitions.extend(self.finish_partitions(writer, keys, parent).await?);
    }

    /// Writes the build rows of `chunk` that can match, and returns the output for the rest.
    async fn write_build(
        &self,
        writer: &mut PartitionWriter<2>,
        keys: &mut [PartitionKeys<K>],
        chunk: &DataChunk,
        peeled: Option<&K>,
    ) -> Result<Vec<DataChunk>> {
        let (matchable, unmatchable) = self.split_unmatchable(chunk, &self.build_key_idxs);
        let output = match unmatchable {
            Some(rows) if self.output.build_rows.emits(false) => {
                self.unmatched_output(chunk, &rows, BUILD)
            }
            _ => vec![],
        };
        let chunk = chunk.with_visibility(matchable);
        let build_keys = K::build_many(&self.build_key_idxs, &chunk);
        let partitions = Self::partitions_of(writer, &build_keys, peeled);
        for (row_id, key) in build_keys
            .iter()
            .enumerate()
            .filter_by_bitmap(chunk.visibility())
        {
            keys[usize::from(partitions[row_id])].observe(key);
        }
        writer.write(BUILD, &chunk, partitions).await?;
        Ok(output)
    }

    /// Writes the probe rows of `chunk` that can match, and returns the output for the rest.
    async fn write_probe(
        &self,
        writer: &mut PartitionWriter<2>,
        chunk: &DataChunk,
        peeled: Option<&K>,
    ) -> Result<Vec<DataChunk>> {
        let (matchable, unmatchable) = self.split_unmatchable(chunk, &self.probe_key_idxs);
        let output = match unmatchable {
            Some(rows) if self.output.probe_rows.emits(false) => {
                self.unmatched_output(chunk, &rows, PROBE)
            }
            _ => vec![],
        };
        let chunk = chunk.with_visibility(matchable);
        let partitions =
            Self::partitions_of(writer, &K::build_many(&self.probe_key_idxs, &chunk), peeled);
        writer.write(PROBE, &chunk, partitions).await?;
        Ok(output)
    }

    /// Splits the visible rows of `chunk` into those that can match, and those with a NULL in a key
    /// column that does not match NULLs, if any.
    fn split_unmatchable(&self, chunk: &DataChunk, key_idxs: &[usize]) -> (Bitmap, Option<Bitmap>) {
        let matchable = matchable_rows(chunk, key_idxs, &self.null_matched);
        let unmatchable = chunk.visibility() & &!&matchable;
        let unmatchable = unmatchable.any().then_some(unmatchable);
        (matchable, unmatchable)
    }

    /// The output for `rows` of `chunk` from `side` that match nothing.
    fn unmatched_output(&self, chunk: &DataChunk, rows: &Bitmap, side: usize) -> Vec<DataChunk> {
        let probe_data_types = self.probe_schema.data_types();
        let build_data_types = self.build_schema.data_types();
        let mut builder = DataChunkBuilder::new(
            self.output
                .row_data_types(&probe_data_types, &build_data_types, &self.full_data_types),
            self.chunk_size,
        );
        let mut output = vec![];
        if side == BUILD {
            let null_probe_row = HashJoinExecutor::<K>::null_row(&probe_data_types);
            for row_id in rows.iter_ones() {
                output.extend(HashJoinExecutor::<K>::append_build_row_output(
                    &mut builder,
                    self.output.build_rows,
                    chunk,
                    row_id,
                    &null_probe_row,
                ));
            }
        } else {
            let null_build_row = HashJoinExecutor::<K>::null_row(&build_data_types);
            for row_id in rows.iter_ones() {
                output.extend(HashJoinExecutor::<K>::append_probe_row_output(
                    &mut builder,
                    self.output.probe_rows,
                    chunk,
                    row_id,
                    &null_build_row,
                ));
            }
        }
        output.extend(builder.consume_all());
        output
            .into_iter()
            .map(|chunk| chunk.project(&self.output_indices))
            .collect()
    }

    /// The partitions written by `writer`, without those that cannot produce any output. `parent` is
    /// the partition that was split, if any.
    async fn finish_partitions(
        &self,
        writer: PartitionWriter<2>,
        keys: Vec<PartitionKeys<K>>,
        parent: Option<&JoinPartition<K>>,
    ) -> Result<Vec<JoinPartition<K>>> {
        let mut partitions = vec![];
        for (files, keys) in writer.finish().await?.into_iter().zip_eq_fast(keys) {
            let (build_rows, probe_rows) = (files[BUILD].rows(), files[PROBE].rows());
            let can_output = match (build_rows > 0, probe_rows > 0) {
                (true, true) => true,
                (false, true) => self.output.probe_rows.emits(false),
                (true, false) => self.output.build_rows.emits(false),
                (false, false) => false,
            };
            if !can_output {
                continue;
            }
            let levels_without_progress = match parent {
                Some(parent) if files[BUILD].bytes() * 10 >= parent.files[BUILD].bytes() * 9 => {
                    parent.levels_without_progress + 1
                }
                _ => 0,
            };
            partitions.push(JoinPartition {
                files,
                level: parent.map_or(1, |parent| parent.level + 1),
                single_key: keys.candidate.is_some() && !keys.several,
                levels_without_progress,
                majority: (self.asof_desc.is_some() && keys.several).then_some(keys),
            });
        }
        Ok(partitions)
    }

    fn read(&self, file: &SpillFile, schema: &Schema) -> BoxedDataChunkStream {
        read_coalesced(
            file.clone(),
            schema.data_types(),
            self.chunk_size,
            self.mem_ctx.clone(),
        )
    }

    fn probe_input(&self, file: &SpillFile) -> BoxedExecutor {
        Box::new(WrapStreamExecutor::new(
            self.probe_schema.clone(),
            self.read(file, &self.probe_schema),
        ))
    }

    /// Joins `partition` in memory if its build side fits, or else partitions it again into
    /// `partitions`, or joins it in blocks.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn join_partition<'a>(
        &'a self,
        partition: JoinPartition<K>,
        partitions: &'a mut Vec<JoinPartition<K>>,
    ) {
        let [build_file, probe_file] = &partition.files;
        let builder = self.table_builder();
        let mut build_stream = self.read(build_file, &self.build_schema);
        let mut build = builder.read_rows(&mut build_stream, None).await?;
        if build.rejected.is_none() {
            let (hash_map, next_build_row_with_same_key) = builder.build(&mut build)?;
            let BuildRows {
                chunks,
                rows: _rows,
                table: _table,
                ..
            } = build;
            let params = EquiJoinParams::new(
                self.probe_input(probe_file),
                self.probe_schema.data_types(),
                self.probe_key_idxs.clone(),
                chunks,
                self.build_schema.data_types(),
                self.full_data_types.clone(),
                hash_map,
                next_build_row_with_same_key,
                self.chunk_size,
                self.shutdown_rx.clone(),
                self.asof_desc.clone(),
            );
            #[for_await]
            for chunk in HashJoinExecutor::<K>::probe_and_project(
                params,
                self.join_type,
                self.cond.as_deref(),
                &self.output_indices,
                self.output_data_types.clone(),
                None,
            ) {
                yield chunk?;
            }
            return Ok(());
        }

        let no_progress = partition.levels_without_progress >= MAX_LEVELS_WITHOUT_PROGRESS;
        // An AS OF join cannot be joined in blocks. When partitioning by hash does not shrink a
        // partition, a key is split off, the key of most of its rows if one holds more than half of
        // them, so that every level separates at least one key.
        let mut peeled = None;
        if self.asof_desc.is_some() {
            if partition.single_key {
                Err(BatchError::OutOfMemory {
                    limit: self.mem_ctx.mem_limit(),
                    reason: Some("the rows of one AS OF join key need more on their own"),
                })?;
            }
            if no_progress {
                peeled = partition
                    .majority
                    .as_ref()
                    .and_then(|keys| keys.candidate.clone());
            }
        } else if partition.single_key || no_progress {
            drop(build_stream);
            drop(build);
            #[for_await]
            for chunk in self.join_in_blocks(&partition) {
                yield chunk?;
            }
            return Ok(());
        }

        let probe_stream = self.read(probe_file, &self.probe_schema);
        #[for_await]
        for chunk in self.write_partitions(
            build,
            build_stream,
            probe_stream,
            Some(&partition),
            peeled,
            partitions,
        ) {
            yield chunk?;
        }
    }

    /// Joins a partition whose build side does not fit in memory in blocks: each block of build rows
    /// that fits with its hash table is joined with all probe rows. Probe rows are output after the
    /// last block, by their match state across all blocks.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn join_in_blocks<'a>(&'a self, partition: &'a JoinPartition<K>) {
        let [build_file, probe_file] = &partition.files;
        let keeps_probe_matched = self.output.probe_rows != RowOutput::Omit;
        // The match state of the probe rows after the blocks joined so far.
        let mut matched_file = None;
        let builder = self.table_builder();
        let mut build_stream = self.read(build_file, &self.build_schema);
        // The chunk that did not fit in the last block, which starts the next.
        let mut next = None;
        loop {
            let mut block = builder.read_rows(&mut build_stream, next).await?;
            if block.chunks.is_empty() {
                // A block with no rows takes the chunk that did not fit, so that it makes progress.
                let Some(chunk) = block.rejected.take() else {
                    break;
                };
                builder.take(&mut block, chunk, |_| true);
            }
            let (hash_map, next_build_row_with_same_key) = builder.build(&mut block)?;
            let BuildRows {
                chunks,
                rejected,
                rows: _rows,
                table: _table,
                ..
            } = block;
            let params = EquiJoinParams::new(
                self.probe_input(probe_file),
                self.probe_schema.data_types(),
                self.probe_key_idxs.clone(),
                chunks,
                self.build_schema.data_types(),
                self.full_data_types.clone(),
                hash_map,
                next_build_row_with_same_key,
                self.chunk_size,
                self.shutdown_rx.clone(),
                None,
            );
            let mut probe_matched = if keeps_probe_matched {
                Some(ProbeMatched {
                    previous: MatchedReader::new(matched_file.as_ref(), &self.mem_ctx),
                    next: self.dir.create_file(&self.mem_ctx)?,
                })
            } else {
                None
            };
            #[for_await]
            for chunk in HashJoinExecutor::<K>::probe_and_project(
                params,
                self.join_type,
                self.cond.as_deref(),
                &self.output_indices,
                self.output_data_types.clone(),
                probe_matched.as_mut(),
            ) {
                yield chunk?;
            }
            if let Some(probe_matched) = probe_matched {
                matched_file = Some(probe_matched.next.finish().await?);
            }
            next = rejected;
        }

        if keeps_probe_matched {
            let mut probe_matched = MatchedReader::new(matched_file.as_ref(), &self.mem_ctx);
            let mut builder = DataChunkBuilder::new(
                self.output.row_data_types(
                    &self.probe_schema.data_types(),
                    &self.build_schema.data_types(),
                    &self.full_data_types,
                ),
                self.chunk_size,
            );
            let null_build_row = HashJoinExecutor::<K>::null_row(&self.build_schema.data_types());
            let mut chunk_matched = vec![];
            #[for_await]
            for chunk in self.read(probe_file, &self.probe_schema) {
                let chunk = chunk?;
                chunk_matched.clear();
                probe_matched
                    .read(chunk.capacity(), &mut chunk_matched)
                    .await?;
                for (probe_row_id, matched) in chunk_matched.iter().enumerate() {
                    if self.output.probe_rows.emits(*matched)
                        && let Some(output) = HashJoinExecutor::<K>::append_probe_row_output(
                            &mut builder,
                            self.output.probe_rows,
                            &chunk,
                            probe_row_id,
                            &null_build_row,
                        )
                    {
                        yield output.project(&self.output_indices);
                    }
                }
            }
            if let Some(output) = builder.consume_all() {
                yield output.project(&self.output_indices);
            }
        }
    }
}

impl BoxedExecutorBuilder for HashJoinExecutor<()> {
    async fn new_boxed_executor(
        context: &ExecutorBuilder<'_>,
        inputs: Vec<BoxedExecutor>,
    ) -> Result<BoxedExecutor> {
        let [left_child, right_child]: [_; 2] = inputs.try_into().unwrap();

        let hash_join_node = try_match_expand!(
            context.plan_node().get_node_body().unwrap(),
            NodeBody::HashJoin
        )?;

        let join_type = JoinType::from_prost(hash_join_node.get_join_type()?);

        let cond = match hash_join_node.get_condition() {
            Ok(cond_prost) => Some(build_from_prost(cond_prost)?),
            Err(_) => None,
        };

        let left_key_idxs = hash_join_node
            .get_left_key()
            .iter()
            .map(|&idx| idx as usize)
            .collect_vec();
        let right_key_idxs = hash_join_node
            .get_right_key()
            .iter()
            .map(|&idx| idx as usize)
            .collect_vec();

        ensure!(left_key_idxs.len() == right_key_idxs.len());

        let right_data_types = right_child.schema().data_types();
        let right_key_types = right_key_idxs
            .iter()
            .map(|&idx| right_data_types[idx].clone())
            .collect_vec();

        let output_indices: Vec<usize> = hash_join_node
            .get_output_indices()
            .iter()
            .map(|&x| x as usize)
            .collect();

        let identity = context.plan_node().get_identity().clone();

        let asof_desc = hash_join_node
            .asof_desc
            .map(|desc| AsOfDesc::from_protobuf(&desc))
            .transpose()?;

        Ok(HashJoinExecutorArgs {
            join_type,
            output_indices,
            probe_side_source: left_child,
            build_side_source: right_child,
            probe_key_idxs: left_key_idxs,
            build_key_idxs: right_key_idxs,
            null_matched: hash_join_node.get_null_safe().clone(),
            cond,
            identity: identity.clone(),
            right_key_types,
            chunk_size: context.context().get_config().developer.chunk_size,
            asof_desc,
            spill_backend: if context.context().get_config().enable_spill {
                Some(Disk)
            } else {
                None
            },
            spill_metrics: context.context().spill_metrics(),
            shutdown_rx: context.shutdown_rx().clone(),
            mem_ctx: context.context().create_executor_mem_context(&identity),
        }
        .dispatch())
    }
}

struct HashJoinExecutorArgs {
    join_type: JoinType,
    output_indices: Vec<usize>,
    probe_side_source: BoxedExecutor,
    build_side_source: BoxedExecutor,
    probe_key_idxs: Vec<usize>,
    build_key_idxs: Vec<usize>,
    null_matched: Vec<bool>,
    cond: Option<BoxedExpression>,
    identity: String,
    right_key_types: Vec<DataType>,
    chunk_size: usize,
    asof_desc: Option<AsOfDesc>,
    spill_backend: Option<SpillBackend>,
    spill_metrics: Arc<BatchSpillMetrics>,
    shutdown_rx: ShutdownToken,
    mem_ctx: MemoryContext,
}

impl HashKeyDispatcher for HashJoinExecutorArgs {
    type Output = BoxedExecutor;

    fn dispatch_impl<K: HashKey>(self) -> Self::Output {
        Box::new(HashJoinExecutor::<K>::new(
            self.join_type,
            self.output_indices,
            self.probe_side_source,
            self.build_side_source,
            self.probe_key_idxs,
            self.build_key_idxs,
            self.null_matched,
            self.cond.map(Arc::new),
            self.identity,
            self.chunk_size,
            self.asof_desc,
            self.spill_backend,
            self.spill_metrics,
            self.shutdown_rx,
            self.mem_ctx,
        ))
    }

    fn data_types(&self) -> &[DataType] {
        &self.right_key_types
    }
}

impl<K> HashJoinExecutor<K> {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        join_type: JoinType,
        output_indices: Vec<usize>,
        probe_side_source: BoxedExecutor,
        build_side_source: BoxedExecutor,
        probe_key_idxs: Vec<usize>,
        build_key_idxs: Vec<usize>,
        null_matched: Vec<bool>,
        cond: Option<Arc<BoxedExpression>>,
        identity: String,
        chunk_size: usize,
        asof_desc: Option<AsOfDesc>,
        spill_backend: Option<SpillBackend>,
        spill_metrics: Arc<BatchSpillMetrics>,
        shutdown_rx: ShutdownToken,
        mem_ctx: MemoryContext,
    ) -> Self {
        Self::new_inner(
            join_type,
            output_indices,
            probe_side_source,
            build_side_source,
            probe_key_idxs,
            build_key_idxs,
            null_matched,
            cond,
            identity,
            chunk_size,
            asof_desc,
            spill_backend,
            spill_metrics,
            shutdown_rx,
            mem_ctx,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn new_inner(
        join_type: JoinType,
        output_indices: Vec<usize>,
        probe_side_source: BoxedExecutor,
        build_side_source: BoxedExecutor,
        probe_key_idxs: Vec<usize>,
        build_key_idxs: Vec<usize>,
        null_matched: Vec<bool>,
        cond: Option<Arc<BoxedExpression>>,
        identity: String,
        chunk_size: usize,
        asof_desc: Option<AsOfDesc>,
        spill_backend: Option<SpillBackend>,
        spill_metrics: Arc<BatchSpillMetrics>,
        shutdown_rx: ShutdownToken,
        mem_ctx: MemoryContext,
    ) -> Self {
        assert_eq!(probe_key_idxs.len(), build_key_idxs.len());
        assert_eq!(probe_key_idxs.len(), null_matched.len());
        let original_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => probe_side_source.schema().clone(),
            JoinType::RightSemi | JoinType::RightAnti => build_side_source.schema().clone(),
            _ => Schema::from_iter(
                probe_side_source
                    .schema()
                    .fields()
                    .iter()
                    .chain(build_side_source.schema().fields().iter())
                    .cloned(),
            ),
        };
        let schema = Schema::from_iter(
            output_indices
                .iter()
                .map(|&idx| original_schema[idx].clone()),
        );
        Self {
            join_type,
            original_schema,
            schema,
            output_indices,
            probe_side_source,
            build_side_source,
            probe_key_idxs,
            build_key_idxs,
            null_matched,
            cond,
            identity,
            chunk_size,
            asof_desc,
            shutdown_rx,
            spill_backend,
            spill_metrics,
            mem_ctx,
            _phantom: PhantomData,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;
    use std::sync::Arc;

    use futures::StreamExt;
    use futures_async_stream::for_await;
    use itertools::Itertools;
    use risingwave_common::array::{Array, ArrayBuilderImpl, DataChunk, I32Array, I64Array};
    use risingwave_common::catalog::{Field, Schema};
    use risingwave_common::hash::{
        HashKey, Key32, PrecomputedBuildHasher, SerializedKey, StackNullBitmap,
    };
    use risingwave_common::memory::MemoryContext;
    use risingwave_common::metrics::LabelGuardedIntGauge;
    use risingwave_common::row::Row;
    use risingwave_common::test_prelude::DataChunkTestExt;
    use risingwave_common::types::DataType;
    use risingwave_common::util::iter_util::ZipEqDebug;
    use risingwave_common::util::memcmp_encoding::encode_chunk;
    use risingwave_common::util::sort_util::{ColumnOrder, OrderType};
    use risingwave_common_estimate_size::EstimateSize;
    use risingwave_expr::expr::{BoxedExpression, build_from_pretty};

    use super::{
        AsOfDesc, AsOfInequalityType, ChunkedData, HashJoinExecutor, JoinHashMap, JoinType,
        PartitionKeys, RowId, TableBuilder,
    };
    use crate::error::Result;
    use crate::executor::test_utils::{MockExecutor, PeakCounter};
    use crate::executor::{BoxedExecutor, Executor};
    use crate::monitor::BatchSpillMetrics;
    use crate::spill::partition::{CHUNK_BYTES, PartitionWriter};
    use crate::spill::spill_file::{READ_BUFFER_SIZE, SpillDir};
    use crate::spill::spill_op::SpillBackend;
    use crate::spill::{MIN_WORKING_SET_BYTES, hash_table_bytes};
    use crate::task::ShutdownToken;

    const CHUNK_SIZE: usize = 1024;

    struct DataChunkMerger {
        array_builders: Vec<ArrayBuilderImpl>,
        array_len: usize,
    }

    impl DataChunkMerger {
        fn new(data_types: Vec<DataType>) -> Result<Self> {
            let array_builders = data_types
                .iter()
                .map(|data_type| data_type.create_array_builder(CHUNK_SIZE))
                .collect();

            Ok(Self {
                array_builders,
                array_len: 0,
            })
        }

        fn append(&mut self, data_chunk: &DataChunk) -> Result<()> {
            ensure!(self.array_builders.len() == data_chunk.dimension());
            for idx in 0..self.array_builders.len() {
                self.array_builders[idx].append_array(data_chunk.column_at(idx));
            }
            self.array_len += data_chunk.capacity();

            Ok(())
        }

        fn finish(self) -> Result<DataChunk> {
            let columns = self
                .array_builders
                .into_iter()
                .map(|b| b.finish().into())
                .collect();

            Ok(DataChunk::new(columns, self.array_len))
        }
    }

    /// Sort each row in the data chunk and compare with the rows in the data chunk.
    fn compare_data_chunk_with_rowsort(left: &DataChunk, right: &DataChunk) -> bool {
        assert!(left.is_vis_compacted());
        assert!(right.is_vis_compacted());

        if left.cardinality() != right.cardinality() {
            return false;
        }

        // Sort and compare
        let column_orders = (0..left.columns().len())
            .map(|i| ColumnOrder::new(i, OrderType::ascending()))
            .collect_vec();
        let left_encoded_chunk = encode_chunk(left, &column_orders).unwrap();
        let mut sorted_left = left_encoded_chunk
            .into_iter()
            .enumerate()
            .map(|(row_id, row)| (left.row_at_unchecked_vis(row_id), row))
            .collect_vec();
        sorted_left.sort_unstable_by(|(_, a), (_, b)| a.cmp(b));

        let right_encoded_chunk = encode_chunk(right, &column_orders).unwrap();
        let mut sorted_right = right_encoded_chunk
            .into_iter()
            .enumerate()
            .map(|(row_id, row)| (right.row_at_unchecked_vis(row_id), row))
            .collect_vec();
        sorted_right.sort_unstable_by(|(_, a), (_, b)| a.cmp(b));

        sorted_left
            .into_iter()
            .map(|(row, _)| row)
            .zip_eq_debug(sorted_right.into_iter().map(|(row, _)| row))
            .all(|(row1, row2)| row1 == row2)
    }

    struct TestFixture {
        left_types: Vec<DataType>,
        right_types: Vec<DataType>,
        join_type: JoinType,
    }

    /// Sql for creating test data:
    /// ```sql
    /// drop table t1 if exists;
    /// create table t1(v1 int, v2 float);
    /// insert into t1 values
    /// (1, 6.1::FLOAT), (2, null), (null, 8.4::FLOAT), (3, 3.9::FLOAT), (null, null),
    /// (4, 6.6::FLOAT), (3, null), (null, 0.7::FLOAT), (5, null), (null, 5.5::FLOAT);
    ///
    /// drop table t2 if exists;
    /// create table t2(v1 int, v2 real);
    /// insert into t2 values
    /// (8, 6.1::REAL), (2, null), (null, 8.9::REAL), (3, null), (null, 3.5::REAL),
    /// (6, null), (4, 7.5::REAL), (6, null), (null, 8::REAL), (7, null),
    /// (null, 9.1::REAL), (9, null), (3, 3.7::REAL), (9, null), (null, 9.6::REAL),
    /// (100, null), (null, 8.18::REAL), (200, null);
    /// ```
    impl TestFixture {
        fn with_join_type(join_type: JoinType) -> Self {
            Self {
                left_types: vec![DataType::Int32, DataType::Float32],
                right_types: vec![DataType::Int32, DataType::Float64],
                join_type,
            }
        }

        fn create_left_executor(&self) -> BoxedExecutor {
            let schema = Schema {
                fields: vec![
                    Field::unnamed(DataType::Int32),
                    Field::unnamed(DataType::Float32),
                ],
            };
            let mut executor = MockExecutor::new(schema);

            executor.add(DataChunk::from_pretty(
                "i f
                 1 6.1
                 2 .
                 . 8.4
                 3 3.9
                 . .  ",
            ));

            executor.add(DataChunk::from_pretty(
                "i f
                 4 6.6
                 3 .
                 . 0.7
                 5 .
                 . 5.5",
            ));

            Box::new(executor)
        }

        fn create_right_executor(&self) -> BoxedExecutor {
            let schema = Schema {
                fields: vec![
                    Field::unnamed(DataType::Int32),
                    Field::unnamed(DataType::Float64),
                ],
            };
            let mut executor = MockExecutor::new(schema);

            executor.add(DataChunk::from_pretty(
                "i F
                 8 6.1
                 2 .
                 . 8.9
                 3 .
                 . 3.5
                 6 .  ",
            ));

            executor.add(DataChunk::from_pretty(
                "i F
                 4 7.5
                 6 .
                 . 8
                 7 .
                 . 9.1
                 9 .  ",
            ));

            executor.add(DataChunk::from_pretty(
                "  i F
                   3 3.7
                   9 .
                   . 9.6
                 100 .
                   . 8.18
                 200 .   ",
            ));

            Box::new(executor)
        }

        fn output_data_types(&self) -> Vec<DataType> {
            let join_type = self.join_type;
            if join_type.keep_all() {
                [self.left_types.clone(), self.right_types.clone()].concat()
            } else if join_type.keep_left() {
                self.left_types.clone()
            } else if join_type.keep_right() {
                self.right_types.clone()
            } else {
                unreachable!()
            }
        }

        fn create_cond() -> BoxedExpression {
            build_from_pretty("(less_than:boolean $1:float4 $3:float8)")
        }

        fn create_join_executor_with_chunk_size_and_executors(
            &self,
            has_non_equi_cond: bool,
            null_safe: bool,
            chunk_size: usize,
            left_child: BoxedExecutor,
            right_child: BoxedExecutor,
            shutdown_rx: ShutdownToken,
            parent_mem_ctx: Option<MemoryContext>,
            test_spill: bool,
        ) -> BoxedExecutor {
            let join_type = self.join_type;

            let output_indices = (0..match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => left_child.schema().fields().len(),
                JoinType::RightSemi | JoinType::RightAnti => right_child.schema().fields().len(),
                _ => left_child.schema().fields().len() + right_child.schema().fields().len(),
            })
                .collect();

            let cond = if has_non_equi_cond {
                Some(Self::create_cond().into())
            } else {
                None
            };

            let mem_ctx = if test_spill {
                MemoryContext::new_with_mem_limit(
                    parent_mem_ctx,
                    LabelGuardedIntGauge::test_int_gauge::<4>(),
                    0,
                )
            } else {
                MemoryContext::new(parent_mem_ctx, LabelGuardedIntGauge::test_int_gauge::<4>())
            };
            Box::new(HashJoinExecutor::<Key32>::new(
                join_type,
                output_indices,
                left_child,
                right_child,
                vec![0],
                vec![0],
                vec![null_safe],
                cond,
                "HashJoinExecutor".to_owned(),
                chunk_size,
                None,
                if test_spill {
                    Some(SpillBackend::Memory)
                } else {
                    None
                },
                BatchSpillMetrics::for_test(),
                shutdown_rx,
                mem_ctx,
            ))
        }

        async fn do_test(&self, expected: DataChunk, has_non_equi_cond: bool, null_safe: bool) {
            let left_executor = self.create_left_executor();
            let right_executor = self.create_right_executor();
            self.do_test_with_chunk_size_and_executors(
                expected.clone(),
                has_non_equi_cond,
                null_safe,
                self::CHUNK_SIZE,
                left_executor,
                right_executor,
                false,
            )
            .await;

            // Test spill
            let left_executor = self.create_left_executor();
            let right_executor = self.create_right_executor();
            self.do_test_with_chunk_size_and_executors(
                expected,
                has_non_equi_cond,
                null_safe,
                self::CHUNK_SIZE,
                left_executor,
                right_executor,
                true,
            )
            .await;
        }

        async fn do_test_with_chunk_size_and_executors(
            &self,
            expected: DataChunk,
            has_non_equi_cond: bool,
            null_safe: bool,
            chunk_size: usize,
            left_executor: BoxedExecutor,
            right_executor: BoxedExecutor,
            test_spill: bool,
        ) {
            let parent_mem_context =
                MemoryContext::root(LabelGuardedIntGauge::test_int_gauge::<4>(), u64::MAX);

            {
                let join_executor = self.create_join_executor_with_chunk_size_and_executors(
                    has_non_equi_cond,
                    null_safe,
                    chunk_size,
                    left_executor,
                    right_executor,
                    ShutdownToken::empty(),
                    Some(parent_mem_context.clone()),
                    test_spill,
                );

                let mut data_chunk_merger = DataChunkMerger::new(self.output_data_types()).unwrap();

                let fields = &join_executor.schema().fields;

                if self.join_type.keep_all() {
                    assert_eq!(fields[1].data_type, DataType::Float32);
                    assert_eq!(fields[3].data_type, DataType::Float64);
                } else if self.join_type.keep_left() {
                    assert_eq!(fields[1].data_type, DataType::Float32);
                } else if self.join_type.keep_right() {
                    assert_eq!(fields[1].data_type, DataType::Float64)
                } else {
                    unreachable!()
                }

                let mut stream = join_executor.execute();

                while let Some(data_chunk) = stream.next().await {
                    let data_chunk = data_chunk.unwrap();
                    let data_chunk = data_chunk.compact_vis();
                    data_chunk_merger.append(&data_chunk).unwrap();
                }

                let result_chunk = data_chunk_merger.finish().unwrap();
                println!("expected: {:?}", expected);
                println!("result: {:?}", result_chunk);

                // TODO: Replace this with unsorted comparison
                // assert_eq!(expected, result_chunk);
                assert!(compare_data_chunk_with_rowsort(&expected, &result_chunk));
            }

            assert_eq!(0, parent_mem_context.get_bytes_used());
        }

        async fn do_test_shutdown(&self, has_non_equi_cond: bool) {
            // Test `ShutdownMsg::Cancel`
            let left_executor = self.create_left_executor();
            let right_executor = self.create_right_executor();
            let (shutdown_tx, shutdown_rx) = ShutdownToken::new();
            let join_executor = self.create_join_executor_with_chunk_size_and_executors(
                has_non_equi_cond,
                false,
                self::CHUNK_SIZE,
                left_executor,
                right_executor,
                shutdown_rx,
                None,
                false,
            );
            shutdown_tx.cancel();
            #[for_await]
            for chunk in join_executor.execute() {
                assert!(chunk.is_err());
                break;
            }

            // Test `ShutdownMsg::Abort`
            let left_executor = self.create_left_executor();
            let right_executor = self.create_right_executor();
            let (shutdown_tx, shutdown_rx) = ShutdownToken::new();
            let join_executor = self.create_join_executor_with_chunk_size_and_executors(
                has_non_equi_cond,
                false,
                self::CHUNK_SIZE,
                left_executor,
                right_executor,
                shutdown_rx,
                None,
                false,
            );
            shutdown_tx.abort("test");
            #[for_await]
            for chunk in join_executor.execute() {
                assert!(chunk.is_err());
                break;
            }
        }
    }

    /// Sql:
    /// ```sql
    /// select * from t1 join t2 on t1.v1 = t2.v1;
    /// ```
    #[tokio::test]
    async fn test_inner_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::Inner);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             2   .   2   .
             3   3.9 3   3.7
             3   3.9 3   .
             4   6.6 4   7.5
             3   .   3   3.7
             3   .   3   .",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    /// Sql:
    /// ```sql
    /// select * from t1 join t2 on t1.v1 is not distinct from t2.v1;
    /// ```
    #[tokio::test]
    async fn test_null_safe_inner_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::Inner);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             2    .  2     .
             .  8.4  .  8.18
             .  8.4  .  9.6
             .  8.4  .  9.1
             .  8.4  .  8
             .  8.4  .  3.5
             .  8.4  .  8.9
             3  3.9  3  3.7
             3  3.9  3     .
             .    .  .  8.18
             .    .  .  9.6
             .    .  .  9.1
             .    .  .  8
             .    .  .  3.5
             .    .  .  8.9
             4  6.6  4  7.5
             3    .  3  3.7
             3    .  3     .
             .  0.7  .  8.18
             .  0.7  .  9.6
             .  0.7  .  9.1
             .  0.7  .  8
             .  0.7  .  3.5
             .  0.7  .  8.9
             .  5.5  .  8.18
             .  5.5  .  9.6
             .  5.5  .  9.1
             .  5.5  .  8
             .  5.5  .  3.5
             .  5.5  .  8.9",
        );

        test_fixture.do_test(expected_chunk, false, true).await;
    }

    /// Sql:
    /// ```sql
    /// select * from t1 join t2 on t1.v1 = t2.v1 and t1.v2 < t2.v2;
    /// ```
    #[tokio::test]
    async fn test_inner_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::Inner);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             4   6.6 4   7.5",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    /// Sql:
    /// ```sql
    /// select t1.v2 as t1_v2, t2.v2 as t2_v2 from t1 left outer join t2 on t1.v1 = t2.v1;
    /// ```
    #[tokio::test]
    async fn test_left_outer_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::LeftOuter);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             1   6.1 .   .
             2   .   2   .
             .   8.4 .   .
             3   3.9 3   3.7
             3   3.9 3   .
             .   .   .   .
             4   6.6 4   7.5
             3   .   3   3.7
             3   .   3   .
             .   0.7 .   .
             5   .   .   .
             .   5.5 .   .",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    /// Sql:
    /// ```sql
    /// select * from t1 left outer join t2 on t1.v1 = t2.v1 and t1.v2 < t2.v2;
    /// ```
    #[tokio::test]
    async fn test_left_outer_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::LeftOuter);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             2   .   .   .
             3   3.9 .   .
             4   6.6 4   7.5
             3   .   .   .
             1   6.1 .   .
             .   8.4 .   .
             .   .   .   .
             .   0.7 .   .
             5   .   .   .
             .   5.5 .   .",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    /// Sql:
    /// ```sql
    /// select * from t1 right outer join t2 on t1.v1 = t2.v1;
    /// ```
    #[tokio::test]
    async fn test_right_outer_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::RightOuter);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             2   .   2   .
             3   3.9 3   3.7
             3   3.9 3   .
             4   6.6 4   7.5
             3   .   3   3.7
             3   .   3   .
             .   .   8   6.1
             .   .   .   8.9
             .   .   .   3.5
             .   .   6   .
             .   .   6   .
             .   .   .   8
             .   .   7   .
             .   .   .   9.1
             .   .   9   .
             .   .   9   .
             .   .   .   9.6
             .   .   100 .
             .   .   .   8.18
             .   .   200 .",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    /// Sql:
    /// ```sql
    /// select * from t1 left outer join t2 on t1.v1 = t2.v1 and t1.v2 < t2.v2;
    /// ```
    #[tokio::test]
    async fn test_right_outer_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::RightOuter);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             4   6.6 4   7.5
             .   .   8   6.1
             .   .   2   .
             .   .   .   8.9
             .   .   3   .
             .   .   .   3.5
             .   .   6   .
             .   .   6   .
             .   .   .   8
             .   .   7   .
             .   .   .   9.1
             .   .   9   .
             .   .   3   3.7
             .   .   9   .
             .   .   .   9.6
             .   .   100 .
             .   .   .   8.18
             .   .   200 .",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    /// ```sql
    /// select * from t1 full outer join t2 on t1.v1 = t2.v1;
    /// ```
    #[tokio::test]
    async fn test_full_outer_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::FullOuter);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             1   6.1 .   .
             2   .   2   .
             .   8.4 .   .
             3   3.9 3   3.7
             3   3.9 3   .
             .   .   .   .
             4   6.6 4   7.5
             3   .   3   3.7
             3   .   3   .
             .   0.7 .   .
             5   .   .   .
             .   5.5 .   .
             .   .   8   6.1
             .   .   .   8.9
             .   .   .   3.5
             .   .   6   .
             .   .   6   .
             .   .   .   8
             .   .   7   .
             .   .   .   9.1
             .   .   9   .
             .   .   9   .
             .   .   .   9.6
             .   .   100 .
             .   .   .   8.18
             .   .   200 .",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    /// ```sql
    /// select * from t1 full outer join t2 on t1.v1 = t2.v1 and t1.v2 < t2.v2;
    /// ```
    #[tokio::test]
    async fn test_full_outer_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::FullOuter);

        let expected_chunk = DataChunk::from_pretty(
            "i   f   i   F
             2   .   .   .
             3   3.9 .   .
             4   6.6 4   7.5
             3   .   .   .
             1   6.1 .   .
             .   8.4 .   .
             .   .   .   .
             .   0.7 .   .
             5   .   .   .
             .   5.5 .   .
             .   .   8   6.1
             .   .   2   .
             .   .   .   8.9
             .   .   3   .
             .   .   .   3.5
             .   .   6   .
             .   .   6   .
             .   .   .   8
             .   .   7   .
             .   .   .   9.1
             .   .   9   .
             .   .   3   3.7
             .   .   9   .
             .   .   .   9.6
             .   .   100 .
             .   .   .   8.18
             .   .   200 .",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    #[tokio::test]
    async fn test_left_anti_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::LeftAnti);

        let expected_chunk = DataChunk::from_pretty(
            "i   f
             1   6.1
             .   8.4
             .   .
             .   0.7
             5   .
             .   5.5",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    #[tokio::test]
    async fn test_left_anti_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::LeftAnti);

        let expected_chunk = DataChunk::from_pretty(
            "i   f
             2   .
             3   3.9
             3   .
             1   6.1
             .   8.4
             .   .
             .   0.7
             5   .
             .   5.5",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    #[tokio::test]
    async fn test_left_semi_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::LeftSemi);

        let expected_chunk = DataChunk::from_pretty(
            "i   f
             2   .
             3   3.9
             4   6.6
             3   .",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    #[tokio::test]
    async fn test_left_semi_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::LeftSemi);

        let expected_chunk = DataChunk::from_pretty(
            "i   f
             4   6.6",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    /// Tests handling of edge case:
    /// Match is found for a `probe_row`,
    /// but there are still candidate rows in the iterator for that `probe_row`.
    /// These should not be buffered or we will have duplicate rows in output.
    #[tokio::test]
    async fn test_left_semi_join_with_non_equi_condition_duplicates() {
        let schema = Schema {
            fields: vec![
                Field::unnamed(DataType::Int32),
                Field::unnamed(DataType::Float32),
            ],
        };

        // Build side
        let mut left_executor = MockExecutor::new(schema);
        left_executor.add(DataChunk::from_pretty(
            "i f
                 1 1.0
                 1 1.0
                 1 1.0
                 1 1.0
                 2 1.0",
        ));

        // Probe side
        let schema = Schema {
            fields: vec![
                Field::unnamed(DataType::Int32),
                Field::unnamed(DataType::Float64),
            ],
        };
        let mut right_executor = MockExecutor::new(schema);
        right_executor.add(DataChunk::from_pretty(
            "i F
                 1 2.0
                 1 2.0
                 1 2.0
                 1 2.0
                 2 2.0",
        ));

        let test_fixture = TestFixture::with_join_type(JoinType::LeftSemi);
        let expected_chunk = DataChunk::from_pretty(
            "i f
            1 1.0
            1 1.0
            1 1.0
            1 1.0
            2 1.0",
        );

        test_fixture
            .do_test_with_chunk_size_and_executors(
                expected_chunk,
                true,
                false,
                3,
                Box::new(left_executor),
                Box::new(right_executor),
                false,
            )
            .await;
    }

    #[tokio::test]
    async fn test_right_anti_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::RightAnti);

        let expected_chunk = DataChunk::from_pretty(
            "i   F
             8   6.1
             .   8.9
             .   3.5
             6   .
             6   .
             .   8.0
             7   .
             .   9.1
             9   .
             9   .
             .   9.6
             100 .
             .   8.18
             200 .",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    #[tokio::test]
    async fn test_right_anti_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::RightAnti);

        let expected_chunk = DataChunk::from_pretty(
            "i   F
             8   6.1
             2   .
             .   8.9
             3   .
             .   3.5
             6   .
             6   .
             .   8
             7   .
             .   9.1
             9   .
             3   3.7
             9   .
             .   9.6
             100 .
             .   8.18
             200 .",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    #[tokio::test]
    async fn test_right_semi_join() {
        let test_fixture = TestFixture::with_join_type(JoinType::RightSemi);

        let expected_chunk = DataChunk::from_pretty(
            "i   F
             2   .
             3   .
             4   7.5
             3   3.7",
        );

        test_fixture.do_test(expected_chunk, false, false).await;
    }

    #[tokio::test]
    async fn test_right_semi_join_with_non_equi_condition() {
        let test_fixture = TestFixture::with_join_type(JoinType::RightSemi);

        let expected_chunk = DataChunk::from_pretty(
            "i   F
             4   7.5",
        );

        test_fixture.do_test(expected_chunk, true, false).await;
    }

    /// Build rows hidden by visibility must not be emitted as unmatched build rows.
    #[tokio::test]
    async fn test_invisible_build_rows_are_not_emitted() {
        let cases = [
            (
                JoinType::RightOuter,
                "i f   i F
                 1 1.0 1 2.0
                 . .   3 4.0",
            ),
            (
                JoinType::FullOuter,
                "i f   i F
                 1 1.0 1 2.0
                 . .   3 4.0",
            ),
            (
                JoinType::RightAnti,
                "i F
                 3 4.0",
            ),
        ];
        for (join_type, expected) in cases {
            for has_non_equi_cond in [false, true] {
                for test_spill in [false, true] {
                    let mut left = MockExecutor::new(Schema::new(vec![
                        Field::unnamed(DataType::Int32),
                        Field::unnamed(DataType::Float32),
                    ]));
                    left.add(DataChunk::from_pretty(
                        "i f
                         1 1.0",
                    ));
                    let mut right = MockExecutor::new(Schema::new(vec![
                        Field::unnamed(DataType::Int32),
                        Field::unnamed(DataType::Float64),
                    ]));
                    right.add(DataChunk::from_pretty(
                        "i F
                         1 2.0
                         2 3.0 D
                         3 4.0",
                    ));
                    TestFixture::with_join_type(join_type)
                        .do_test_with_chunk_size_and_executors(
                            DataChunk::from_pretty(expected),
                            has_non_equi_cond,
                            false,
                            CHUNK_SIZE,
                            Box::new(left),
                            Box::new(right),
                            test_spill,
                        )
                        .await;
                }
            }
        }
    }

    #[test]
    fn test_find_asof_matched_rows_prefers_closest_le_match() {
        // Le: left <= right, so probe <= build.
        // probe=5, builds=[10, 20]. Both satisfy 5<=10 and 5<=20.
        // Closest (minimum build) = 10 at row 0.
        let probe_chunk = DataChunk::from_pretty(
            "i
             5",
        );
        let build_chunk = DataChunk::from_pretty(
            "i
             10
             20",
        );
        let build_side = vec![build_chunk];

        let mut next_row_id = ChunkedData::with_chunk_sizes([2]).unwrap();
        next_row_id[RowId::new(0, 0)] = Some(RowId::new(0, 1));
        next_row_id[RowId::new(0, 1)] = None;

        let asof_desc = AsOfDesc {
            left_idx: 0,
            right_idx: 0,
            inequality_type: AsOfInequalityType::Le,
        };

        let matched = HashJoinExecutor::<Key32>::find_asof_matched_rows(
            probe_chunk.row_at_unchecked_vis(0),
            &build_side,
            next_row_id.row_id_iter(Some(RowId::new(0, 0))),
            &asof_desc,
        );

        assert_eq!(matched, Some(RowId::new(0, 0)));
    }

    #[test]
    fn test_find_asof_matched_rows_prefers_closest_ge_match() {
        // Ge: left >= right, so probe >= build.
        // probe=12, builds=[5, 10]. Both satisfy 12>=5 and 12>=10.
        // Closest (maximum build) = 10 at row 1.
        let probe_chunk = DataChunk::from_pretty(
            "i
             12",
        );
        let build_chunk = DataChunk::from_pretty(
            "i
             5
             10",
        );
        let build_side = vec![build_chunk];

        let mut next_row_id = ChunkedData::with_chunk_sizes([2]).unwrap();
        next_row_id[RowId::new(0, 0)] = Some(RowId::new(0, 1));
        next_row_id[RowId::new(0, 1)] = None;

        let asof_desc = AsOfDesc {
            left_idx: 0,
            right_idx: 0,
            inequality_type: AsOfInequalityType::Ge,
        };

        let matched = HashJoinExecutor::<Key32>::find_asof_matched_rows(
            probe_chunk.row_at_unchecked_vis(0),
            &build_side,
            next_row_id.row_id_iter(Some(RowId::new(0, 0))),
            &asof_desc,
        );

        assert_eq!(matched, Some(RowId::new(0, 1)));
    }

    #[tokio::test]
    async fn test_batch_hash_join_asof_ge_returns_closest_match() {
        let left_schema = Schema {
            fields: vec![
                Field::unnamed(DataType::Int32),
                Field::unnamed(DataType::Int32),
            ],
        };
        let right_schema = Schema {
            fields: vec![
                Field::unnamed(DataType::Int32),
                Field::unnamed(DataType::Int32),
            ],
        };

        let mut left_executor = MockExecutor::new(left_schema);
        left_executor.add(DataChunk::from_pretty(
            "i i
             3 12",
        ));

        let mut right_executor = MockExecutor::new(right_schema);
        right_executor.add(DataChunk::from_pretty(
            "i i
             3 5
             3 10",
        ));

        let join_executor = Box::new(HashJoinExecutor::<Key32>::new(
            JoinType::Inner,
            vec![0, 1, 2, 3],
            Box::new(left_executor),
            Box::new(right_executor),
            vec![0],
            vec![0],
            vec![false],
            None,
            "HashJoinExecutor".to_owned(),
            CHUNK_SIZE,
            Some(AsOfDesc {
                left_idx: 1,
                right_idx: 1,
                inequality_type: AsOfInequalityType::Ge,
            }),
            None,
            BatchSpillMetrics::for_test(),
            ShutdownToken::empty(),
            MemoryContext::new(None, LabelGuardedIntGauge::test_int_gauge::<4>()),
        ));

        let mut stream = join_executor.execute();
        let chunk = stream.next().await.unwrap().unwrap().compact_vis();
        let expected = DataChunk::from_pretty(
            "i i i i
             3 12 3 10",
        );

        assert!(compare_data_chunk_with_rowsort(&expected, &chunk));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_shutdown() {
        let test_fixture = TestFixture::with_join_type(JoinType::Inner);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::FullOuter);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::LeftAnti);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::LeftOuter);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::LeftSemi);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::RightAnti);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::RightOuter);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;

        let test_fixture = TestFixture::with_join_type(JoinType::RightSemi);
        test_fixture.do_test_shutdown(false).await;
        test_fixture.do_test_shutdown(true).await;
    }

    /// Chunks of `(key: int4, value: int8)` rows from `rows`.
    fn spill_test_chunks(rows: impl IntoIterator<Item = (Option<i32>, i64)>) -> Vec<DataChunk> {
        let rows = rows.into_iter().collect_vec();
        rows.chunks(CHUNK_SIZE)
            .map(|rows| {
                DataChunk::new(
                    vec![
                        I32Array::from_iter(rows.iter().map(|(key, _)| *key)).into_ref(),
                        I64Array::from_iter(rows.iter().map(|(_, value)| Some(*value))).into_ref(),
                    ],
                    rows.len(),
                )
            })
            .collect()
    }

    /// Output rows of the join of `probe` and `build`, sorted. Without `mem_context` the join
    /// cannot spill; with `MemoryContext::for_spill_test()` it spills, and every partition larger
    /// than the minimum working set is split again.
    async fn spill_test_join(
        join_type: JoinType,
        probe: &[DataChunk],
        build: &[DataChunk],
        null_safe: bool,
        cond: Option<&str>,
        asof: Option<AsOfDesc>,
        mem_context: Option<MemoryContext>,
    ) -> Vec<String> {
        let schema = Schema::new(vec![
            Field::unnamed(DataType::Int32),
            Field::unnamed(DataType::Int64),
        ]);
        let mock = |chunks: &[DataChunk]| {
            let mut executor = MockExecutor::new(schema.clone());
            for chunk in chunks {
                executor.add(chunk.clone());
            }
            Box::new(executor)
        };
        let output_len = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi | JoinType::RightAnti => {
                2
            }
            _ => 4,
        };
        // The key type that production picks for an int4 key.
        let join = Box::new(HashJoinExecutor::<Key32<StackNullBitmap>>::new(
            join_type,
            (0..output_len).collect(),
            mock(probe),
            mock(build),
            vec![0],
            vec![0],
            vec![null_safe],
            cond.map(|cond| Arc::new(build_from_pretty(cond))),
            "HashJoinExecutor".to_owned(),
            CHUNK_SIZE,
            asof,
            mem_context.is_some().then_some(SpillBackend::Memory),
            BatchSpillMetrics::for_test(),
            ShutdownToken::empty(),
            mem_context.unwrap_or_else(MemoryContext::none),
        ));
        let mut rows = vec![];
        let mut stream = join.execute();
        while let Some(chunk) = stream.next().await {
            rows.extend(
                chunk
                    .unwrap()
                    .rows()
                    .map(|row| format!("{:?}", row.to_owned_row())),
            );
        }
        rows.sort();
        rows
    }

    async fn check_spilled_join(
        probe: &[DataChunk],
        build: &[DataChunk],
        null_safe: bool,
        cond: Option<&str>,
    ) {
        for join_type in [
            JoinType::Inner,
            JoinType::LeftOuter,
            JoinType::RightOuter,
            JoinType::FullOuter,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ] {
            let expected =
                spill_test_join(join_type, probe, build, null_safe, cond, None, None).await;
            let actual = spill_test_join(
                join_type,
                probe,
                build,
                null_safe,
                cond,
                None,
                Some(MemoryContext::for_spill_test()),
            )
            .await;
            assert!(
                actual == expected,
                "{join_type:?} with cond {cond:?}: {} rows spilled, {} in memory",
                actual.len(),
                expected.len()
            );
        }
    }

    /// Checks that an AS OF join of `probe` and `build` by `inequality_type` on their values gives
    /// the same rows when it spills as in memory, inner and left outer.
    async fn check_spilled_asof_join(
        probe: &[DataChunk],
        build: &[DataChunk],
        null_safe: bool,
        inequality_type: AsOfInequalityType,
    ) {
        for join_type in [JoinType::Inner, JoinType::LeftOuter] {
            let asof = AsOfDesc {
                left_idx: 1,
                right_idx: 1,
                inequality_type: inequality_type.clone(),
            };
            let expected = spill_test_join(
                join_type,
                probe,
                build,
                null_safe,
                None,
                Some(asof.clone()),
                None,
            )
            .await;
            let actual = spill_test_join(
                join_type,
                probe,
                build,
                null_safe,
                None,
                Some(asof),
                Some(MemoryContext::for_spill_test()),
            )
            .await;
            assert!(actual == expected, "{join_type:?} {inequality_type:?}");
        }
    }

    /// One key holds more build rows than the minimum working set, so partitioning cannot split
    /// them and the partition is joined in blocks.
    #[tokio::test]
    async fn test_spill_skewed_key() {
        let build = spill_test_chunks(
            (0..(1i64 << 17))
                .map(|i| (Some(1), i))
                .chain((0..3000).map(|i| (Some(i as i32 + 2), i))),
        );
        let probe = spill_test_chunks(
            [
                (Some(1), 5),
                (Some(1), 200_000),
                (Some(2), 1),
                (None, 1),
                (Some(-1), 1),
            ]
            .into_iter()
            .chain((0..500).map(|i| (Some(i + 2), i64::from(i)))),
        );
        check_spilled_join(&probe, &build, false, None).await;
        check_spilled_join(
            &probe,
            &build,
            false,
            Some("(less_than:boolean $1:int8 $3:int8)"),
        )
        .await;
    }

    /// Rows with NULL keys do not match unless the key is null-safe.
    #[tokio::test]
    async fn test_spill_null_keys() {
        let side = |seed: i64| {
            spill_test_chunks((0..60_000).map(move |i| {
                let key = ((i * 7 + seed) % 10 >= 7).then_some(((i * 13 + seed) % 5000) as i32);
                (key, i)
            }))
        };
        let (probe, build) = (side(1), side(2));
        check_spilled_join(&probe, &build, false, None).await;
        check_spilled_join(
            &probe,
            &build,
            false,
            Some("(less_than:boolean $1:int8 $3:int8)"),
        )
        .await;
        // NULL keys join each other here, so keep few of them.
        let side = |seed: i64| {
            spill_test_chunks((0..20_000).map(move |i| {
                let key = (i % 500 != 0).then_some(((i * 13 + seed) % 3000) as i32);
                (key, i)
            }))
        };
        check_spilled_join(&side(1), &side(2), true, None).await;
    }

    /// A partition joined in blocks stays within the memory limit, its hash tables included.
    #[tokio::test]
    async fn test_spill_blocks_fit_in_memory() {
        let limit = 8 << 20;
        let build = spill_test_chunks((0..400_000).map(|i| (Some(1), i)));
        let probe = spill_test_chunks([(Some(1), 0)]);
        let counter = PeakCounter::default();
        let rows = spill_test_join(
            JoinType::Inner,
            &probe,
            &build,
            false,
            None,
            None,
            Some(MemoryContext::root(counter.clone(), limit)),
        )
        .await;
        assert_eq!(rows.len(), 400_000);
        // The limit, one input chunk, the rows a partition writer holds and a chunk it writes, and
        // a read buffer for each side.
        let bound = limit as i64
            + build[0].estimated_heap_size() as i64
            + 2 * CHUNK_BYTES as i64
            + 2 * READ_BUFFER_SIZE as i64;
        let peak = counter.peak();
        assert!(peak <= bound, "peak {peak} bytes, bound {bound}");
    }

    /// Before it spills, a join holds no more than the free memory: with another query holding the
    /// whole limit, it spills rather than keep a minimum working set of build rows in memory.
    #[tokio::test]
    async fn test_spill_first_build_without_free_memory() {
        let limit = 4 << 20;
        let counter = PeakCounter::default();
        let parent = MemoryContext::root(counter.clone(), limit);
        let other = MemoryContext::new(Some(parent.clone()), PeakCounter::default());
        other.add_unchecked(limit as i64);
        let build = spill_test_chunks((0..20_000).map(|i| (Some(i % 100), i64::from(i))));
        let probe = spill_test_chunks((0..100).map(|i| (Some(i), 0)));
        let rows = spill_test_join(
            JoinType::Inner,
            &probe,
            &build,
            false,
            None,
            None,
            Some(parent),
        )
        .await;
        assert_eq!(rows.len(), 20_000);
        let held = counter.peak() - limit as i64;
        assert!(held < MIN_WORKING_SET_BYTES as i64, "held {held} bytes");
    }

    /// Building a table allocates no more than it is charged in advance, and from 15 rows on, where
    /// hashbrown sizes its buckets by the load factor alone, at most a group of control bytes less.
    #[test]
    fn test_buckets_bytes() {
        for rows in [1, 14, 15, 1000, 1 << 20] {
            let mem_ctx = MemoryContext::root(PeakCounter::default(), u64::MAX);
            let table = JoinHashMap::<Key32>::with_capacity_and_hasher_in(
                rows,
                PrecomputedBuildHasher,
                mem_ctx.global_allocator(),
            );
            let (allocated, charged) = (
                mem_ctx.get_bytes_used(),
                hash_table_bytes::<(Key32, RowId)>(rows) as i64,
            );
            assert!(
                allocated <= charged && (rows < 15 || charged - allocated <= 16),
                "{rows} rows: allocated {allocated} bytes, charged {charged}"
            );
            drop(table);
        }
    }

    #[tokio::test]
    async fn test_spill_asof_join() {
        let side = |seed: i64, n: i64| {
            spill_test_chunks((0..n).map(move |i| {
                let key = ((i * 7 + seed) % 11 != 0).then_some(((i * 13 + seed) % 2000) as i32);
                (key, (i * 31 + seed) % 1000)
            }))
        };
        let (probe, build) = (side(1, 20_000), side(2, 60_000));
        for inequality_type in [
            AsOfInequalityType::Le,
            AsOfInequalityType::Lt,
            AsOfInequalityType::Ge,
            AsOfInequalityType::Gt,
        ] {
            check_spilled_asof_join(&probe, &build, false, inequality_type).await;
        }
    }

    /// NULL and -16, whose values hash alike, are different keys of a null-safe AS OF join, and a
    /// spilled join matches each only with itself.
    #[tokio::test]
    async fn test_spill_asof_null_and_minus_16() {
        let build = spill_test_chunks((0..9000).map(|i| ((i % 2 == 0).then_some(-16), i)));
        let probe = spill_test_chunks((0..1000).map(|i| ((i % 2 == 0).then_some(-16), i * 97)));
        check_spilled_asof_join(&probe, &build, true, AsOfInequalityType::Ge).await;
    }

    /// When partitioning by hash does not split the build rows of an AS OF join, which it cannot
    /// join in blocks, one key is split off at a time. The two keys here share a partition at the
    /// first four levels; the rows of either fit in the minimum working set with their hash table,
    /// and the rows of both do not.
    #[tokio::test]
    async fn test_spill_asof_keys_split_off() {
        let dir = SpillDir::create(SpillBackend::Memory, BatchSpillMetrics::for_test()).unwrap();
        let writers = (0..4)
            .map(|level| {
                PartitionWriter::<1>::new(
                    &dir,
                    level,
                    [vec![DataType::Int32, DataType::Int64]],
                    CHUNK_SIZE,
                    &MemoryContext::none(),
                )
                .unwrap()
            })
            .collect_vec();
        let partitions = |chunk: &DataChunk| {
            let keys = <Key32<StackNullBitmap>>::build_many(&[0], chunk);
            writers
                .iter()
                .map(|writer| writer.partitions_of(&keys))
                .collect_vec()
        };
        let of_zero = partitions(&spill_test_chunks([(Some(0), 0)])[0]);
        let other = (1..)
            .step_by(CHUNK_SIZE)
            .find_map(|start| {
                let chunk =
                    &spill_test_chunks((start..start + CHUNK_SIZE as i32).map(|k| (Some(k), 0)))[0];
                let of_chunk = partitions(chunk);
                (0..CHUNK_SIZE)
                    .find(|&row| (0..4).all(|level| of_chunk[level][row] == of_zero[level][0]))
                    .map(|row| start + row as i32)
            })
            .unwrap();
        let rows = |key: i32| (0..7200).map(move |i| (Some(key), i * 2));
        let build = spill_test_chunks(rows(0).chain(rows(other)));
        let probe =
            spill_test_chunks((0..200).map(|i| (Some(if i % 2 == 0 { 0 } else { other }), i * 59)));
        check_spilled_asof_join(&probe, &build, false, AsOfInequalityType::Ge).await;
    }

    /// A hash table is charged before it is built for what it allocates: buckets for the rows whose
    /// keys can match, a link and a match flag for every row, and the heap of the keys in it. Here 90%
    /// of the keys have a NULL that the join does not match, so the rows fit under a limit that
    /// buckets for all of them would exceed.
    #[tokio::test]
    async fn test_table_charged_before_build() {
        let chunks = (0..100)
            .map(|chunk| {
                let rows = (0..1024).map(|row| chunk * 1024 + row);
                DataChunk::new(
                    vec![
                        I32Array::from_iter(rows.clone().map(|row| (row % 10 == 0).then_some(row)))
                            .into_ref(),
                        I32Array::from_iter(rows.map(Some)).into_ref(),
                    ],
                    1024,
                )
            })
            .collect_vec();
        let mem_ctx = MemoryContext::root(PeakCounter::default(), 4 << 20);
        let builder = TableBuilder::<SerializedKey> {
            min_working_set: 0,
            key_idxs: &[0, 1],
            null_matched: &[false, true],
            build_flags: true,
            mem_ctx: &mem_ctx,
            shutdown_rx: &ShutdownToken::empty(),
            _phantom: PhantomData,
        };
        let mut stream = futures::stream::iter(chunks.into_iter().map(Ok)).boxed();
        let mut rows = builder.read_rows(&mut stream, None).await.unwrap();
        assert!(rows.rejected.is_none());
        assert_eq!(rows.in_table_rows, 10_240);
        let charged = mem_ctx.get_bytes_used();
        let (hash_map, _) = builder.build(&mut rows).unwrap();
        let keys_heap: usize = hash_map.keys().map(|key| key.estimated_heap_size()).sum();
        assert_eq!(hash_map.len(), 10_240);
        assert_eq!(
            rows.table.bytes(),
            102_400 * builder.row_bytes() + keys_heap
        );
        assert!(mem_ctx.get_bytes_used() <= charged);
    }

    /// The build keys written to a partition give the key of most rows when one holds more than
    /// half of them, wherever its rows are, and whether there are several keys.
    #[test]
    fn test_partition_keys_majority() {
        for (values, majority, several) in [
            (vec![1, 2, 3, 4, 4, 4, 4], 4, true),
            (vec![4, 4, 4, 4, 1, 2, 3], 4, true),
            (vec![5, 5], 5, false),
        ] {
            let chunk = DataChunk::new(
                vec![I32Array::from_iter(values.iter().copied().map(Some)).into_ref()],
                values.len(),
            );
            let keys = <Key32>::build_many(&[0], &chunk);
            let mut partition =
                PartitionKeys::<Key32>::new_per_partition(&MemoryContext::none()).swap_remove(0);
            for key in &keys {
                partition.observe(key);
            }
            let position = values.iter().position(|value| *value == majority).unwrap();
            assert!(
                partition.candidate.as_ref() == Some(&keys[position]),
                "{values:?}"
            );
            assert_eq!(partition.several, several, "{values:?}");
        }
    }
}
