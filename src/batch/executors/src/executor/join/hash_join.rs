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
use std::iter::empty;
use std::marker::PhantomData;
use std::sync::Arc;

use futures::StreamExt;
use futures::stream::{self, BoxStream};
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
use crate::spill::partition::{
    PARTITION_NUM, PartitionWriter, key_hash, partition_of, read_coalesced,
};
use crate::spill::spill_file::{SpillDir, SpillFile, SpillFileWriter};
use crate::spill::spill_op::SpillBackend;
use crate::spill::spill_op::SpillBackend::Disk;
use crate::spill::{MIN_WORKING_SET_BYTES, Reservation, admission_limit, hash_table_bytes};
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
    join: PartitionedJoin<K>,
    /// Output schema without applying `output_indices`
    #[expect(dead_code)]
    original_schema: Schema,
    /// Output schema after applying `output_indices`
    schema: Schema,
    /// Left child executor
    probe_side_source: BoxedExecutor,
    /// Right child executor
    build_side_source: BoxedExecutor,
}

impl<K: HashKey> Executor for HashJoinExecutor<K> {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn identity(&self) -> &str {
        &self.join.identity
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

    /// What to output for the rows of `side`, [`BUILD`] or [`PROBE`].
    fn rows(self, side: usize) -> RowOutput {
        [self.build_rows, self.probe_rows][side]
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

/// The build rows read into memory for a hash table, with the memory charged for them.
struct BuildRows {
    /// The rows to build a hash table of.
    chunks: Vec<DataChunk, MonitoredGlobalAlloc>,
    /// The chunk that did not fit and ended the reading, if the input did not end.
    rejected: Option<DataChunk>,
    /// Charged for `chunks` and `rejected`.
    rows: Reservation,
    /// Reserved for the hash table of `chunks`: until it is built, all of it; then what its
    /// allocator does not see.
    table: Reservation,
    /// The rows of `chunks` whose keys enter the table.
    in_table_rows: usize,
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
        let Self {
            join,
            probe_side_source,
            build_side_source,
            ..
        } = *self;
        let mut partitions = vec![];
        #[for_await]
        for chunk in join
            .join(
                build_side_source.execute(),
                probe_side_source,
                None,
                &mut partitions,
            )
            .await?
        {
            yield chunk?;
        }
        while let Some(partition) = partitions.pop() {
            let (build, probe) = (join.read(&partition, BUILD), join.probe_input(&partition));
            #[for_await]
            for chunk in join
                .join(build, probe, Some(&partition), &mut partitions)
                .await?
            {
                yield chunk?;
            }
        }
    }

    /// Probes the hash table, projects the output to `output_indices`, and yields chunks of
    /// `params.chunk_size` rows. See [`Self::do_probe`] for `block_matched`.
    ///
    /// AS OF joins apply their condition through `asof_desc`, so `cond` is ignored for them.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    pub(super) async fn probe_and_project<'a>(
        params: EquiJoinParams<K>,
        join_type: JoinType,
        cond: Option<&'a BoxedExpression>,
        output_indices: &'a [usize],
        output_data_types: Vec<DataType>,
        block_matched: Option<&'a mut ProbeMatched>,
    ) {
        let cond = cond.filter(|_| !params.is_asof_join());
        let chunk_size = params.chunk_size;
        let stream = Self::do_probe(params, join_type, cond, block_matched);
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
    /// With `block_matched`, the probe input is one of several passes over the same probe rows, each
    /// against a different part of the build side. Probe rows then are not output: their match
    /// state is read from and written to `block_matched` in the order of the probe input, and the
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
        mut block_matched: Option<&'a mut ProbeMatched>,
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
            if let Some(probe_matched) = &mut matched.probe {
                *probe_matched = match &mut block_matched {
                    Some(block_matched) => block_matched.load(probe_chunk.capacity()).await?,
                    None => vec![false; probe_chunk.capacity()],
                };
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
            if let Some(probe_matched) = &matched.probe {
                if let Some(block_matched) = &mut block_matched {
                    block_matched.store(probe_matched).await?;
                    continue;
                }
                for probe_row_id in probe_chunk.visibility().iter_ones() {
                    if output.probe_rows.emits(probe_matched[probe_row_id])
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

/// The sides of a join, as indexes of what is kept for each.
const BUILD: usize = 0;
const PROBE: usize = 1;

/// A partition at this level is not split again even if its build rows have several keys, so that the
/// join ends whatever they are. Two keys share a partition up to here with a probability of 1 in 20^8.
const MAX_LEVEL: u32 = 8;

/// A spilled partition: its build and probe files.
struct JoinPartition {
    dir: SpillDir,
    files: [SpillFile; 2],
    /// Spills that produced the partition.
    level: u32,
    /// Whether to partition it again if it does not fit in memory: its build rows have several keys,
    /// and it is below [`MAX_LEVEL`].
    splittable: bool,
}

/// The key hashes of the build rows written to one partition: the first, and whether others differ.
#[derive(Clone, Copy, Default)]
struct KeyHashes {
    first: Option<u64>,
    several: bool,
}

/// The match state of the probe rows of a partition joined in blocks: whether each has matched a
/// build row of an earlier block. Each block reads it along with the probe rows, in a chunk of flags
/// per probe chunk, and writes it anew, so that it takes a chunk of memory rather than a flag for
/// every probe row.
pub(super) struct ProbeMatched {
    /// Written by the last block. In the first, no probe row has matched.
    previous: Option<BoxedDataChunkStream>,
    next: SpillFileWriter,
}

impl ProbeMatched {
    /// The match state of the next probe chunk, of `rows` rows.
    async fn load(&mut self, rows: usize) -> Result<Vec<bool>> {
        let Some(previous) = &mut self.previous else {
            return Ok(vec![false; rows]);
        };
        let flags = previous.next().await.expect("one per probe chunk")?;
        assert_eq!(flags.capacity(), rows);
        Ok(Self::flags(&flags).collect())
    }

    async fn store(&mut self, matched: &[bool]) -> Result<()> {
        let flags = BoolArray::from_iter(matched.iter().map(|matched| Some(*matched)));
        self.next
            .write_chunk(&DataChunk::new(vec![flags.into_ref()], matched.len()))
            .await
    }

    fn flags(chunk: &DataChunk) -> impl Iterator<Item = bool> + '_ {
        let flags = chunk.column_at(0).as_bool();
        flags.iter().map(|flag| flag == Some(true))
    }
}

/// A hash join of the inputs of a [`HashJoinExecutor`], and of the partitions it splits them into.
///
/// Inputs whose build side fits in memory with its hash table are joined there. Others are
/// partitioned by the join key into spill files, so that rows that can match meet in the same
/// partition, and the partitions are joined the same way, one at a time (a Grace hash join). Rows
/// with a NULL in a key column that does not match NULLs can match nothing, so they are output (if
/// the join outputs unmatched rows of their side) or dropped instead.
///
/// A partition that does not fit and is not to be split, see [`JoinPartition::splittable`], is joined
/// in blocks: each block of build rows that fits in memory with its hash table is joined with all its
/// probe rows. An AS OF join cannot be joined in blocks, and fails.
struct PartitionedJoin<K> {
    identity: String,
    /// Join type e.g. inner, left outer, ...
    join_type: JoinType,
    output: JoinOutput,
    /// `output_indices` are the indices of the columns that we needed.
    output_indices: Vec<usize>,
    output_data_types: Vec<DataType>,
    /// Of the probe and build columns.
    full_data_types: Vec<DataType>,
    /// The input schema of each side.
    schemas: [Schema; 2],
    /// Column indices of the keys of each side in equi join
    key_idxs: [Vec<usize>; 2],
    /// Whether or not to enable 'IS NOT DISTINCT FROM' semantics for a specific probe/build key
    /// column
    null_matched: Vec<bool>,
    /// Non-equi join condition (optional)
    cond: Option<Arc<BoxedExpression>>,
    /// Whether the join is an as-of join
    asof_desc: Option<AsOfDesc>,
    chunk_size: usize,
    spill_backend: Option<SpillBackend>,
    spill_metrics: Arc<BatchSpillMetrics>,
    shutdown_rx: ShutdownToken,
    mem_ctx: MemoryContext,
    _phantom: PhantomData<K>,
}

impl<K: HashKey> PartitionedJoin<K> {
    /// Joins `probe` with the rows of `build_stream`: the inputs of the executor, or those of
    /// `partition`. The partitions they are split into, if any, are added to `partitions`.
    async fn join<'a>(
        &'a self,
        mut build_stream: BoxedDataChunkStream,
        probe: BoxedExecutor,
        partition: Option<&'a JoinPartition>,
        partitions: &'a mut Vec<JoinPartition>,
    ) -> Result<BoxStream<'a, Result<DataChunk>>> {
        let build = self
            .read_rows(&mut build_stream, None, partition.is_some())
            .await?;
        if build.rejected.is_none() {
            return Ok(self.join_in_memory(build, probe, None));
        }
        Ok(match partition {
            Some(partition) if !partition.splittable => self.join_in_blocks(partition),
            _ => self.split(build, build_stream, probe.execute(), partition, partitions),
        })
    }

    /// Reads rows from `first` and then `build_stream` while they fit in memory with their hash
    /// table, until the stream ends. The chunk that does not fit is read too and ends the reading,
    /// apart from the rows. Once the join has `spilled`, the first chunk is taken regardless, and
    /// others within the minimum working set.
    async fn read_rows(
        &self,
        build_stream: &mut BoxedDataChunkStream,
        mut first: Option<DataChunk>,
        spilled: bool,
    ) -> Result<BuildRows> {
        let mut rows = BuildRows {
            chunks: Vec::new_in(self.mem_ctx.global_allocator()),
            rejected: None,
            rows: Reservation::new(self.mem_ctx.clone()),
            table: Reservation::new(self.mem_ctx.clone()),
            in_table_rows: 0,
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
            let floor = match (spilled, rows.chunks.is_empty()) {
                (false, _) => 0,
                (true, true) => u64::MAX,
                (true, false) => MIN_WORKING_SET_BYTES,
            };
            let held = rows.rows.bytes() + rows.table.bytes();
            let limit = admission_limit(&self.mem_ctx, held, floor);
            rows.rows.grow(chunk.estimated_heap_size());

            let in_table = matchable_rows(&chunk, &self.key_idxs[BUILD], &self.null_matched);
            let in_table_rows = rows.in_table_rows + in_table.count_ones();
            let table_growth = hash_table_bytes::<(K, RowId)>(in_table_rows)
                - hash_table_bytes::<(K, RowId)>(rows.in_table_rows)
                + self.rows_table_bytes(&chunk, &in_table);
            if (rows.rows.bytes() + rows.table.bytes() + table_growth) as u64 > limit {
                rows.rejected = Some(chunk);
                break;
            }
            rows.chunks.push(chunk);
            rows.in_table_rows = in_table_rows;
            rows.table.grow(table_growth);
        }
        Ok(rows)
    }

    /// The bytes that the hash table takes besides its buckets for the rows of `chunk`: a link in
    /// the same-key chain for each, a match flag if the join outputs build rows by it, and the heap
    /// of the keys of the rows `in_table`. Keys that need no dropping own no heap, so only the
    /// others are built here, to size it.
    fn rows_table_bytes(&self, chunk: &DataChunk, in_table: &Bitmap) -> usize {
        let match_flag = usize::from(self.output.build_rows != RowOutput::Omit);
        let mut bytes = chunk.capacity() * (size_of::<Option<RowId>>() + match_flag);
        if std::mem::needs_drop::<K>() {
            bytes += K::build_many(&self.key_idxs[BUILD], chunk)
                .iter()
                .enumerate()
                .filter_by_bitmap(in_table)
                .map(|(_, key)| key.estimated_heap_size())
                .sum::<usize>();
        }
        bytes
    }

    /// Builds the hash table of `rows.chunks`. Its allocator charges the buckets.
    fn build_table(
        &self,
        rows: &mut BuildRows,
    ) -> Result<(JoinHashMap<K>, ChunkedData<Option<RowId>>)> {
        (rows.table).shrink(hash_table_bytes::<(K, RowId)>(rows.in_table_rows));
        let mut hash_map = JoinHashMap::with_capacity_and_hasher_in(
            rows.in_table_rows,
            PrecomputedBuildHasher,
            self.mem_ctx.global_allocator(),
        );
        let mut next_build_row_with_same_key =
            ChunkedData::with_chunk_sizes(rows.chunks.iter().map(|chunk| chunk.capacity()))?;
        for (chunk_id, chunk) in rows.chunks.iter().enumerate() {
            self.shutdown_rx.check()?;
            let in_table = matchable_rows(chunk, &self.key_idxs[BUILD], &self.null_matched);
            for (row_id, key) in K::build_many(&self.key_idxs[BUILD], chunk)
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

    /// Joins `probe` with the rows of `build` through their hash table. See
    /// [`HashJoinExecutor::do_probe`] for `block_matched`.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn join_in_memory<'a>(
        &'a self,
        mut build: BuildRows,
        probe: BoxedExecutor,
        block_matched: Option<&'a mut ProbeMatched>,
    ) {
        let (hash_map, next_build_row_with_same_key) = self.build_table(&mut build)?;
        let BuildRows {
            chunks,
            rows: _rows,
            table: _table,
            ..
        } = build;
        let params = EquiJoinParams::new(
            probe,
            self.schemas[PROBE].data_types(),
            self.key_idxs[PROBE].clone(),
            chunks,
            self.schemas[BUILD].data_types(),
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
            block_matched,
        ) {
            yield chunk?;
        }
    }

    /// Splits the build rows that `build` holds, the rest of `build_stream` and `probe_stream`, the
    /// rows of `parent` if any, into `partitions` by the hash of their keys. Yields the output for the
    /// rows that can match nothing.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn split<'a>(
        &'a self,
        build: BuildRows,
        build_stream: BoxedDataChunkStream,
        probe_stream: BoxedDataChunkStream,
        parent: Option<&'a JoinPartition>,
        partitions: &'a mut Vec<JoinPartition>,
    ) {
        let dir = match (parent, &self.spill_backend) {
            (Some(parent), _) => parent.dir.clone(),
            (None, Some(spill_backend)) => {
                info!(
                    identity = self.identity,
                    "batch hash join executor starts to spill"
                );
                SpillDir::create(spill_backend.clone(), self.spill_metrics.clone())?
            }
            (None, None) => {
                return Err(BatchError::OutOfMemory {
                    limit: self.mem_ctx.mem_limit(),
                    reason: None,
                });
            }
        };
        let level = parent.map_or(0, |parent| parent.level);
        let data_types = [BUILD, PROBE].map(|side| self.schemas[side].data_types());
        let mut writer = PartitionWriter::new(&dir, data_types, self.chunk_size, &self.mem_ctx)?;
        let mut build_hashes = [KeyHashes::default(); PARTITION_NUM];
        let BuildRows {
            chunks,
            rejected,
            mut rows,
            table,
            ..
        } = build;
        drop(table);
        let held = chunks.into_iter().chain(rejected).map(move |chunk| {
            // From here only the partition writer charges these rows.
            rows.shrink(chunk.estimated_heap_size());
            Ok(chunk)
        });
        let build_stream = stream::iter(held).chain(build_stream);
        #[for_await]
        for (side, chunk) in (build_stream.map(|chunk| (BUILD, chunk)))
            .chain(probe_stream.map(|chunk| (PROBE, chunk)))
        {
            if let Some(output) = self
                .write_rows(&mut writer, &mut build_hashes, level, chunk?, side)
                .await?
            {
                yield output;
            }
        }

        for (files, hashes) in writer.finish().await?.into_iter().zip_eq_fast(build_hashes) {
            // The rows of a side alone only give the output for unmatched rows.
            let has_output = |side: usize| {
                files[side].rows() > 0
                    && (files[1 - side].rows() > 0 || self.output.rows(side).emits(false))
            };
            if has_output(BUILD) || has_output(PROBE) {
                partitions.push(JoinPartition {
                    dir: dir.clone(),
                    files,
                    level: level + 1,
                    splittable: hashes.several && level + 1 < MAX_LEVEL,
                });
            }
        }
    }

    /// Writes the rows of `chunk` from `side` that can match to their partitions, and returns the
    /// output for the others.
    async fn write_rows(
        &self,
        writer: &mut PartitionWriter,
        build_hashes: &mut [KeyHashes],
        level: u32,
        chunk: DataChunk,
        side: usize,
    ) -> Result<Option<DataChunk>> {
        self.shutdown_rx.check()?;
        let matchable = matchable_rows(&chunk, &self.key_idxs[side], &self.null_matched);
        let output = (self.output.rows(side).emits(false))
            .then(|| self.rows_output(&chunk, chunk.visibility() & &!&matchable, side))
            .flatten();
        let chunk = chunk.with_visibility(matchable).compact_vis();
        let partitions = K::build_many(&self.key_idxs[side], &chunk)
            .iter()
            .map(|key| {
                let hash = key_hash(level, key);
                let partition = partition_of(hash);
                if side == BUILD {
                    let hashes = &mut build_hashes[usize::from(partition)];
                    hashes.several |= *hashes.first.get_or_insert(hash) != hash;
                }
                partition
            })
            .collect();
        writer.write(side, chunk, partitions).await?;
        Ok(output)
    }

    /// The output for `rows` of `chunk` from `side`, if there are any, as [`RowOutput`] says.
    fn rows_output(&self, chunk: &DataChunk, rows: Bitmap, side: usize) -> Option<DataChunk> {
        if !rows.any() {
            return None;
        }
        let rows = chunk.with_visibility(rows).compact_vis();
        let mut columns = rows.columns().to_vec();
        if self.output.rows(side) == RowOutput::UnmatchedWithNulls {
            let nulls = self.schemas[1 - side].fields().iter().map(|field| {
                let mut builder = field.data_type.create_array_builder(rows.capacity());
                builder.append_n_null(rows.capacity());
                builder.finish().into()
            });
            // The probe columns come first.
            let position = if side == PROBE { columns.len() } else { 0 };
            columns.splice(position..position, nulls);
        }
        Some(DataChunk::new(columns, rows.capacity()).project(&self.output_indices))
    }

    fn read(&self, partition: &JoinPartition, side: usize) -> BoxedDataChunkStream {
        read_coalesced(
            partition.files[side].clone(),
            self.schemas[side].data_types(),
            self.chunk_size,
            self.mem_ctx.clone(),
        )
    }

    fn probe_input(&self, partition: &JoinPartition) -> BoxedExecutor {
        Box::new(WrapStreamExecutor::new(
            self.schemas[PROBE].clone(),
            self.read(partition, PROBE),
        ))
    }

    /// Joins a partition whose build side does not fit in memory in blocks: each block of build rows
    /// that fits with its hash table is joined with all probe rows. Probe rows are output after the
    /// last block, by their match state across all blocks.
    #[try_stream(boxed, ok = DataChunk, error = BatchError)]
    async fn join_in_blocks<'a>(&'a self, partition: &'a JoinPartition) {
        if self.asof_desc.is_some() {
            return Err(BatchError::OutOfMemory {
                limit: self.mem_ctx.mem_limit(),
                reason: Some("the rows of one AS OF join key need more on their own"),
            });
        }
        // The match state of the probe rows after the blocks joined so far, if the join outputs them.
        let mut matched_file: Option<SpillFile> = None;
        let mut build_stream = self.read(partition, BUILD);
        // The chunk that did not fit in the last block, which starts the next.
        let mut next = None;
        loop {
            let mut block = self.read_rows(&mut build_stream, next, true).await?;
            if block.chunks.is_empty() {
                break;
            }
            next = block.rejected.take();
            let mut block_matched = None;
            if self.output.probe_rows != RowOutput::Omit {
                block_matched = Some(ProbeMatched {
                    previous: matched_file.as_ref().map(|file| file.read(&self.mem_ctx)),
                    next: partition.dir.create_file(&self.mem_ctx)?,
                });
            }
            #[for_await]
            for chunk in
                self.join_in_memory(block, self.probe_input(partition), block_matched.as_mut())
            {
                yield chunk?;
            }
            if let Some(block_matched) = block_matched {
                matched_file = Some(block_matched.next.finish().await?);
            }
        }

        if let Some(matched_file) = matched_file {
            #[for_await]
            for (chunk, flags) in self
                .read(partition, PROBE)
                .zip(matched_file.read(&self.mem_ctx))
            {
                let rows = ProbeMatched::flags(&flags?)
                    .map(|matched| self.output.probe_rows.emits(matched))
                    .collect();
                if let Some(output) = self.rows_output(&chunk?, rows, PROBE) {
                    yield output;
                }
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
        let schemas = [&build_side_source, &probe_side_source].map(|input| input.schema().clone());
        let join = PartitionedJoin {
            identity,
            join_type,
            output: JoinOutput::new(join_type),
            output_indices,
            output_data_types: schema.data_types(),
            full_data_types: [schemas[PROBE].data_types(), schemas[BUILD].data_types()].concat(),
            schemas,
            key_idxs: [build_key_idxs, probe_key_idxs],
            null_matched,
            cond,
            asof_desc,
            chunk_size,
            spill_backend,
            spill_metrics,
            shutdown_rx,
            // The join owns its accounting. Its private context releases remaining charges on
            // completion, errors, or cancellation, even if the shared parent stays alive.
            mem_ctx: MemoryContext::new(Some(mem_ctx), TrAdderAtomic::new(0)),
            _phantom: PhantomData,
        };
        Self {
            join,
            original_schema,
            schema,
            probe_side_source,
            build_side_source,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::StreamExt;
    use futures_async_stream::for_await;
    use itertools::Itertools;
    use prometheus::IntCounter;
    use risingwave_common::array::{
        Array, ArrayBuilderImpl, DataChunk, I32Array, I64Array, Utf8Array,
    };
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
        AsOfDesc, AsOfInequalityType, ChunkedData, HashJoinExecutor, JoinHashMap, JoinType, RowId,
    };
    use crate::error::{BatchError, Result};
    use crate::executor::test_utils::{MockExecutor, PeakCounter};
    use crate::executor::{BoxedExecutor, Executor};
    use crate::monitor::BatchSpillMetrics;
    use crate::spill::hash_table_bytes;
    use crate::spill::partition::{CHUNK_BYTES, PARTITION_NUM};
    use crate::spill::spill_op::SpillBackend;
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

    /// The probe value is less than the build value.
    const LESS_THAN: &str = "(less_than:boolean $1:int8 $4:int8)";

    /// Rows of a key and a value.
    fn spill_probe_chunks(rows: impl IntoIterator<Item = (Option<i32>, i64)>) -> Vec<DataChunk> {
        let rows = rows.into_iter().collect_vec();
        rows.chunks(CHUNK_SIZE)
            .map(|rows| {
                let keys = I32Array::from_iter(rows.iter().map(|(key, _)| *key));
                let values = I64Array::from_iter(rows.iter().map(|(_, value)| Some(*value)));
                DataChunk::new(vec![keys.into_ref(), values.into_ref()], rows.len())
            })
            .collect()
    }

    /// Rows of a text of `width(key)` bytes, a key and a value.
    fn spill_build_chunks(
        width: impl Fn(Option<i32>) -> usize,
        rows: impl IntoIterator<Item = (Option<i32>, i64)>,
    ) -> Vec<DataChunk> {
        spill_probe_chunks(rows)
            .into_iter()
            .map(|chunk| {
                let keys = chunk.column_at(0).as_int32().iter();
                let texts = keys.map(|key| "x".repeat(width(key))).collect_vec();
                let texts = Utf8Array::from_iter(texts.iter().map(String::as_str));
                let mut columns = vec![texts.into_ref()];
                columns.extend_from_slice(chunk.columns());
                DataChunk::new(columns, chunk.capacity())
            })
            .collect()
    }

    /// The join of `probe` and `build` by their keys, `null_safe` or not, or with `asof` their AS OF
    /// join by it on their values, in chunks of 64 rows. Without `mem_context` it cannot spill.
    fn spill_test_join<K: HashKey>(
        join_type: JoinType,
        probe: &[DataChunk],
        build: &[DataChunk],
        null_safe: bool,
        cond: Option<&str>,
        asof: Option<AsOfInequalityType>,
        mem_context: Option<MemoryContext>,
    ) -> HashJoinExecutor<K> {
        let mock = |chunks: &[DataChunk]| {
            let data_types = chunks[0].data_types();
            let fields = data_types.into_iter().map(Field::unnamed).collect();
            let mut executor = MockExecutor::new(Schema::new(fields));
            for chunk in chunks {
                executor.add(chunk.clone());
            }
            Box::new(executor)
        };
        // All columns but the text.
        let output_indices = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => vec![0, 1],
            JoinType::RightSemi | JoinType::RightAnti => vec![1, 2],
            _ => vec![0, 1, 3, 4],
        };
        HashJoinExecutor::new(
            join_type,
            output_indices,
            mock(probe),
            mock(build),
            vec![0],
            vec![1],
            vec![null_safe],
            cond.map(|cond| Arc::new(build_from_pretty(cond))),
            "HashJoinExecutor".to_owned(),
            64,
            asof.map(|inequality_type| AsOfDesc {
                left_idx: 1,
                right_idx: 2,
                inequality_type,
            }),
            mem_context.is_some().then_some(SpillBackend::Memory),
            Arc::new(BatchSpillMetrics {
                batch_spill_read_bytes: IntCounter::new("read", "read").unwrap(),
                batch_spill_write_bytes: IntCounter::new("written", "written").unwrap(),
            }),
            ShutdownToken::empty(),
            mem_context.unwrap_or_else(MemoryContext::none),
        )
    }

    /// Output rows of `join`, sorted. It has the key type that production picks for an int4 key.
    async fn run_spill_test(join: HashJoinExecutor<Key32<StackNullBitmap>>) -> Result<Vec<String>> {
        let mut rows = vec![];
        let mut stream = Box::new(join).execute();
        while let Some(chunk) = stream.next().await {
            rows.extend(chunk?.rows().map(|row| format!("{:?}", row.to_owned_row())));
        }
        rows.sort();
        Ok(rows)
    }

    /// Checks that a join gives the same rows as in memory when it spills and splits every partition
    /// larger than the minimum working set again: for all join types, or with `asof` for both AS OF
    /// joins.
    async fn check_spilled_join(
        probe: &[DataChunk],
        build: &[DataChunk],
        null_safe: bool,
        cond: Option<&str>,
        asof: Option<AsOfInequalityType>,
    ) {
        let join_types = [
            JoinType::Inner,
            JoinType::LeftOuter,
            JoinType::RightOuter,
            JoinType::FullOuter,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ];
        for join_type in join_types.into_iter().take(asof.as_ref().map_or(8, |_| 2)) {
            let run = |mem_context| {
                let asof = asof.clone();
                let join =
                    spill_test_join(join_type, probe, build, null_safe, cond, asof, mem_context);
                run_spill_test(join)
            };
            let expected = run(None).await.unwrap();
            let actual = run(Some(MemoryContext::for_spill_test())).await.unwrap();
            assert!(
                actual == expected,
                "{join_type:?} with {cond:?} {asof:?}: {} rows spilled, {} in memory",
                actual.len(),
                expected.len()
            );
        }
    }

    /// Each build row of key 1 takes more than the minimum working set. Its partition is split until
    /// it has no other key, and is then joined in blocks of one row, each with several chunks of probe
    /// rows. The second block has the largest value, so some probe rows match there only. An AS OF
    /// join cannot be joined in blocks.
    #[tokio::test]
    async fn test_spill_skewed_key() {
        let width = |key: Option<i32>| if key == Some(1) { 1 << 20 } else { 0 };
        let skewed = [5, 15, 10].map(|value| (Some(1), value));
        let others = |n: i64| (0..n).map(|i| (Some(i as i32 + 2), i));
        let build = spill_build_chunks(width, skewed.into_iter().chain(others(3000)));
        let probe = spill_probe_chunks(
            (0..150)
                .map(|i| (Some(1), i % 20))
                .chain([(None, 1), (Some(-1), 1)])
                .chain(others(500)),
        );
        check_spilled_join(&probe, &build, false, None, None).await;
        check_spilled_join(&probe, &build, false, Some(LESS_THAN), None).await;

        let join = spill_test_join(
            JoinType::Inner,
            &probe,
            &build,
            false,
            None,
            Some(AsOfInequalityType::Ge),
            Some(MemoryContext::for_spill_test()),
        );
        let result = run_spill_test(join).await;
        assert!(matches!(result, Err(BatchError::OutOfMemory { .. })));
    }

    /// Rows with NULL keys do not match unless the key is null-safe.
    #[tokio::test]
    async fn test_spill_null_keys() {
        let side = |seed: i64| {
            (0..2000).map(move |i| {
                let key = ((i * 7 + seed) % 20 != 0).then_some(((i * 13 + seed) % 300) as i32);
                (key, i)
            })
        };
        let (probe, build) = (
            spill_probe_chunks(side(1)),
            spill_build_chunks(|_| 0, side(2)),
        );
        for (null_safe, cond) in [(false, None), (false, Some(LESS_THAN)), (true, None)] {
            check_spilled_join(&probe, &build, null_safe, cond, None).await;
        }
    }

    /// A partition joined in blocks stays within the memory limit, its hash tables included. As its
    /// build rows have a single key, it is not split again, and they are written once.
    #[tokio::test]
    async fn test_spill_blocks_fit_in_memory() {
        let limit = 8 << 20;
        let build = spill_build_chunks(|_| 0, (0..400_000).map(|i| (Some(1), i)));
        let probe = spill_probe_chunks([(Some(1), 0)]);
        let counter = PeakCounter::default();
        let ctx = MemoryContext::root(counter.clone(), limit);
        let join = spill_test_join(
            JoinType::Inner,
            &probe,
            &build,
            false,
            None,
            None,
            Some(ctx),
        );
        let metrics = join.join.spill_metrics.clone();
        assert_eq!(run_spill_test(join).await.unwrap().len(), 400_000);
        let written = metrics.batch_spill_write_bytes.get() as usize;
        let rows: usize = build.iter().map(DataChunk::estimated_heap_size).sum();
        assert!(written < 2 * rows, "{written} bytes written for {rows}");
        // The limit, one input chunk, and the rows a partition writer holds and a chunk it writes.
        let bound = limit as i64 + build[0].estimated_heap_size() as i64 + 2 * CHUNK_BYTES as i64;
        let peak = counter.peak();
        assert!(peak <= bound, "peak {peak} bytes, bound {bound}");
    }

    /// Before it spills, a join holds no more than the free memory: with another query holding the
    /// whole limit, it spills rather than keep a minimum working set of build rows in memory.
    #[tokio::test]
    async fn test_spill_first_build_without_free_memory() {
        let limit = 4 << 20;
        let counter = PeakCounter::default();
        let ctx = MemoryContext::root(counter.clone(), limit);
        let other = MemoryContext::new(Some(ctx.clone()), PeakCounter::default());
        other.add_unchecked(limit as i64);
        let rows = (0..20_000).map(|i| (Some(i % 100), i64::from(i)));
        let build = spill_build_chunks(|_| 0, rows);
        let probe = spill_probe_chunks((0..100).map(|i| (Some(i), 0)));
        let join = spill_test_join(
            JoinType::Inner,
            &probe,
            &build,
            false,
            None,
            None,
            Some(ctx),
        );
        assert_eq!(run_spill_test(join).await.unwrap().len(), 20_000);
        // The rows a partition writer holds and a chunk it writes.
        let held = counter.peak() - limit as i64;
        assert!(held <= 2 * CHUNK_BYTES as i64, "held {held} bytes");
    }

    /// Building a table allocates no more than it is charged in advance, and from 15 rows on, where
    /// hashbrown sizes its buckets by the load factor alone, at most a group of control bytes less.
    #[test]
    fn test_hash_table_bytes() {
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
            (0..n).map(move |i| {
                let key = ((i * 7 + seed) % 11 != 0).then_some(((i * 13 + seed) % 500) as i32);
                (key, (i * 31 + seed) % 1000)
            })
        };
        let probe = spill_probe_chunks(side(1, 5000));
        let build = spill_build_chunks(|_| 0, side(2, 15_000));
        for inequality_type in [
            AsOfInequalityType::Le,
            AsOfInequalityType::Lt,
            AsOfInequalityType::Ge,
            AsOfInequalityType::Gt,
        ] {
            check_spilled_join(&probe, &build, false, None, Some(inequality_type)).await;
        }
    }

    /// The build rows of an AS OF join are split until each partition fits in the minimum working set.
    /// The row of one key fits in it here and those of two do not, and there are more keys than
    /// partitions, so some keys share a partition and have to be separated at a later level.
    #[tokio::test]
    async fn test_spill_asof_keys_separated() {
        let keys = || 0..PARTITION_NUM as i32 + 1;
        let build = spill_build_chunks(|_| 600 << 10, keys().map(|key| (Some(key), 0)));
        let probe = spill_probe_chunks(keys().map(|key| (Some(key), 1)));
        check_spilled_join(&probe, &build, false, None, Some(AsOfInequalityType::Ge)).await;
    }

    /// A hash table is charged before it is built for what it allocates: buckets for the rows whose
    /// keys can match, a link and a match flag for every row, and the heap of the keys in it. Here 90%
    /// of the keys have a NULL that the join does not match, so the rows fit under a limit that
    /// buckets for all of them would exceed.
    #[tokio::test]
    async fn test_table_charged_before_build() {
        let rows = (0..102_400).map(|i| ((i % 10 == 0).then_some(i), i64::from(i)));
        let build = spill_build_chunks(|_| 0, rows);
        let mem_ctx = MemoryContext::root(PeakCounter::default(), 4 << 20);
        let join = spill_test_join::<SerializedKey>(
            JoinType::RightOuter,
            &spill_probe_chunks([(Some(0), 0)]),
            &build,
            false,
            None,
            None,
            Some(mem_ctx.clone()),
        );
        let mut build = join.build_side_source.execute();
        let join = join.join;
        let mut rows = join.read_rows(&mut build, None, false).await.unwrap();
        assert!(rows.rejected.is_none());
        assert_eq!(rows.in_table_rows, 10_240);
        let charged = mem_ctx.get_bytes_used();
        let (hash_map, _) = join.build_table(&mut rows).unwrap();
        let keys_heap: usize = hash_map.keys().map(|key| key.estimated_heap_size()).sum();
        assert!(keys_heap > 0);
        assert_eq!(hash_map.len(), 10_240);
        let row_bytes = size_of::<Option<RowId>>() + size_of::<bool>();
        assert_eq!(rows.table.bytes(), 102_400 * row_bytes + keys_heap);
        assert!(mem_ctx.get_bytes_used() <= charged);
    }
}
