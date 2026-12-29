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

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use itertools::Itertools;
use risingwave_common::array::Op;
use risingwave_common::types::ToOwnedDatum;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_expr::aggregate::{
    AggCall, AggregateState, BoxedAggregateFunction, build_append_only,
};

use super::agg_call_filter_res;
use crate::executor::prelude::*;

type Groups = HashMap<OwnedRow, Vec<AggregateState>>;

/// Local combiner for append-only grouped aggregates. Only the downstream
/// aggregate owns persistent state. It combines any number of partial rows
/// for the same key, so a full buffer can be flushed before the next barrier.
pub struct StatelessHashAggExecutor {
    input: Executor,
    schema: Schema,
    aggs: Vec<BoxedAggregateFunction>,
    agg_calls: Vec<AggCall>,
    group_key_indices: Vec<usize>,
    chunk_size: usize,
}

impl Execute for StatelessHashAggExecutor {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

impl StatelessHashAggExecutor {
    pub fn new(
        input: Executor,
        schema: Schema,
        agg_calls: Vec<AggCall>,
        group_key_indices: Vec<usize>,
        chunk_size: usize,
    ) -> StreamResult<Self> {
        let aggs = agg_calls.iter().map(build_append_only).try_collect()?;
        Ok(Self {
            input,
            schema,
            aggs,
            agg_calls,
            group_key_indices,
            chunk_size,
        })
    }

    async fn flush(
        groups: &mut Groups,
        aggs: &[BoxedAggregateFunction],
        schema: &Schema,
    ) -> StreamExecutorResult<StreamChunk> {
        let mut rows = Vec::with_capacity(groups.len());
        for (key, states) in groups.drain() {
            let mut row = key.into_inner().into_vec();
            for (agg, state) in aggs.iter().zip_eq_fast(&states) {
                row.push(agg.get_result(state).await?);
            }
            rows.push((Op::Insert, OwnedRow::new(row)));
        }
        Ok(StreamChunk::from_rows(&rows, &schema.data_types()))
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(self) {
        let Self {
            input,
            schema,
            aggs,
            agg_calls,
            group_key_indices,
            chunk_size,
        } = self;
        let input = input.execute();
        let mut groups = Groups::new();
        let mut watermarks = vec![None; group_key_indices.len()];

        #[for_await]
        for msg in input {
            match msg? {
                Message::Watermark(watermark) => {
                    if let Some(watermark) = watermark.transform_with_indices(&group_key_indices) {
                        let idx = watermark.col_idx;
                        watermarks[idx] = Some(watermark);
                    }
                }
                Message::Chunk(chunk) => {
                    // Pack visible rows into contiguous ranges. Avoid a full-sized
                    // bitmap per group and evaluate each filter once per chunk.
                    let mut by_key: HashMap<OwnedRow, Vec<usize>> = HashMap::new();
                    for (op, row) in chunk.rows() {
                        debug_assert_eq!(op, Op::Insert);
                        let key = OwnedRow::new(
                            group_key_indices
                                .iter()
                                .map(|&idx| row.datum_at(idx).to_owned_datum())
                                .collect(),
                        );
                        by_key.entry(key).or_default().push(row.index());
                    }
                    if by_key.is_empty() {
                        continue;
                    }
                    let mut indices = Vec::with_capacity(chunk.cardinality());
                    let mut ranges = Vec::with_capacity(by_key.len());
                    for (key, rows) in by_key {
                        let start = indices.len();
                        indices.extend(rows);
                        ranges.push((key, start..indices.len()));
                    }
                    let packed = if ranges.len() == 1 && indices.len() == chunk.capacity() {
                        chunk
                    } else {
                        StreamChunk::from_parts(
                            vec![Op::Insert; indices.len()],
                            chunk.data_chunk().reorder_rows(&indices),
                        )
                    };
                    let mut inputs = Vec::with_capacity(agg_calls.len());
                    for call in &agg_calls {
                        let vis = agg_call_filter_res(call, &packed).await?;
                        inputs.push(packed.project_with_vis(call.args.val_indices(), vis));
                    }
                    for (key, range) in ranges {
                        let states = match groups.entry(key) {
                            Entry::Occupied(entry) => entry.into_mut(),
                            Entry::Vacant(entry) => entry
                                .insert(aggs.iter().map(|agg| agg.create_state()).try_collect()?),
                        };
                        for ((agg, state), input) in
                            aggs.iter().zip_eq_fast(states).zip_eq_fast(&inputs)
                        {
                            agg.update_range(state, input, range.clone()).await?;
                        }
                        if groups.len() >= chunk_size {
                            yield Message::Chunk(Self::flush(&mut groups, &aggs, &schema).await?);
                        }
                    }
                }
                Message::Barrier(barrier) => {
                    if !groups.is_empty() {
                        yield Message::Chunk(Self::flush(&mut groups, &aggs, &schema).await?);
                    }
                    // Partial rows must reach the downstream state table before it
                    // can advance its watermark and evict completed groups.
                    for watermark in watermarks.iter_mut().filter_map(Option::take) {
                        yield Message::Watermark(watermark);
                    }
                    yield Message::Barrier(barrier);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use assert_matches::assert_matches;
    use risingwave_common::array::stream_chunk::StreamChunkTestExt;
    use risingwave_common::catalog::Field;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_expr::expr::build_from_pretty;

    use super::*;
    use crate::executor::test_utils::MockSource;
    use crate::executor::test_utils::agg_executor::generate_agg_schema;

    fn input_schema() -> Schema {
        Schema::new(vec![Field::unnamed(DataType::Int64); 2])
    }

    fn run(source: Executor, chunk_size: usize) -> BoxedMessageStream {
        let calls = vec![
            AggCall::from_pretty("(count:int8)"),
            AggCall::from_pretty("(sum:int8 $0:int8)"),
        ];
        let schema = generate_agg_schema(&source, &calls, Some(&[1]));
        StatelessHashAggExecutor::new(source, schema, calls, vec![1], chunk_size)
            .unwrap()
            .boxed()
            .execute()
    }

    #[tokio::test]
    async fn test_empty_epoch() {
        let (mut tx, source) = MockSource::channel();
        let mut exec = run(source.into_executor(input_schema(), vec![0]), 16);
        tx.push_barrier(test_epoch(1), false);
        tx.push_barrier(test_epoch(2), false);
        for _ in 0..2 {
            assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        }
    }

    #[tokio::test]
    async fn test_grouped_partial_per_epoch() {
        let (mut tx, source) = MockSource::channel();
        let mut exec = run(source.into_executor(input_schema(), vec![0]), 16);
        tx.push_barrier(test_epoch(1), false);
        tx.push_chunk(StreamChunk::from_pretty(
            " I I
            + 10 1
            + 20 2
            + 30 1
            + 99 2 D",
        ));
        tx.push_chunk(StreamChunk::from_pretty("I I\n+ 4 2"));
        tx.push_barrier(test_epoch(2), false);
        tx.push_chunk(StreamChunk::from_pretty("I I\n+ 5 1\n+ 7 3"));
        tx.push_barrier(test_epoch(3), false);

        assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        for expected in ["I I I\n+ 1 2 40\n+ 2 2 24", "I I I\n+ 1 1 5\n+ 3 1 7"] {
            let chunk = exec.next().await.unwrap().unwrap().into_chunk().unwrap();
            assert_eq!(chunk.sort_rows(), StreamChunk::from_pretty(expected));
            assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        }
    }

    #[tokio::test]
    async fn test_watermark_follows_all_partials() {
        let (mut tx, source) = MockSource::channel();
        let mut exec = run(source.into_executor(input_schema(), vec![0]), 2);
        tx.push_barrier(test_epoch(1), false);
        tx.push_chunk(StreamChunk::from_pretty("I I\n+ 10 1\n+ 20 2\n+ 30 3"));
        tx.push_int64_watermark(0, 11);
        tx.push_int64_watermark(1, 4);
        tx.push_int64_watermark(1, 5);
        tx.push_barrier(test_epoch(2), false);

        assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        let first = exec.next().await.unwrap().unwrap().into_chunk().unwrap();
        let last = exec.next().await.unwrap().unwrap().into_chunk().unwrap();
        assert_eq!((first.cardinality(), last.cardinality()), (2, 1));
        assert_eq!(
            StreamChunk::concat(vec![first, last]).sort_rows(),
            StreamChunk::from_pretty("I I I\n+ 1 1 10\n+ 2 1 20\n+ 3 1 30")
        );
        let Message::Watermark(watermark) = exec.next().await.unwrap().unwrap() else {
            panic!("expected a watermark after the last partial");
        };
        assert_eq!(watermark.col_idx, 0);
        assert_eq!(watermark.val, ScalarImpl::Int64(5));
        assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
    }

    // Input is (a, value, b). Emit (b, a) to catch accidental use of input
    // column positions in the output and exercise a nullable composite key.
    async fn partials(data: &str) -> StreamChunk {
        let (mut tx, source) = MockSource::channel();
        let schema = Schema::new(vec![Field::unnamed(DataType::Int64); 3]);
        let source = source.into_executor(schema, vec![]);
        let keys = vec![2, 0];
        let calls = vec![
            AggCall::from_pretty("(count:int8)"),
            AggCall::from_pretty("(sum:int8 $1:int8)"),
            AggCall::from_pretty("(min:int8 $1:int8)"),
            AggCall::from_pretty("(max:int8 $1:int8)"),
        ];
        let output = generate_agg_schema(&source, &calls, Some(&keys));
        let mut exec = StatelessHashAggExecutor::new(source, output, calls, keys, 16)
            .unwrap()
            .boxed()
            .execute();

        tx.push_barrier(test_epoch(1), false);
        tx.push_chunk(StreamChunk::from_pretty(data));
        tx.push_barrier(test_epoch(2), false);
        tx.push_int64_watermark(1, 0);
        tx.push_barrier(test_epoch(3), false);
        tx.push_chunk(StreamChunk::from_pretty("I I I\n+ . 50 7"));
        tx.push_barrier(test_epoch(4), false);

        assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        let result = exec.next().await.unwrap().unwrap().into_chunk().unwrap();
        // An empty epoch with a non-key watermark produces no rows or watermark.
        for _ in 0..2 {
            assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        }
        let next = exec.next().await.unwrap().unwrap().into_chunk().unwrap();
        assert_eq!(
            next,
            StreamChunk::from_pretty("I I I I I I\n+ 7 . 1 50 50 50")
        );
        assert_matches!(exec.next().await.unwrap().unwrap(), Message::Barrier(_));
        result
    }

    #[tokio::test]
    async fn test_nullable_composite_key_across_shards_and_epochs() {
        let left = partials("I I I\n+ . 10 7\n+ 1 20 7\n+ . 30 7").await;
        let right = partials("I I I\n+ . 5 7\n+ . 40 8").await;
        let combined = StreamChunk::concat(vec![left, right]);
        assert_eq!(
            combined.clone().sort_rows(),
            StreamChunk::from_pretty(
                " I I I I I I
                + 7 . 2 40 10 30
                + 7 1 1 20 20 20
                + 7 . 1 5 5 5
                + 8 . 1 40 40 40",
            )
            .sort_rows()
        );
        let mut hot = (0, 0, i64::MAX, i64::MIN);
        for (_, row) in combined.rows() {
            if row.datum_at(0).unwrap().into_int64() == 7 && row.datum_at(1).is_none() {
                hot.0 += row.datum_at(2).unwrap().into_int64();
                hot.1 += row.datum_at(3).unwrap().into_int64();
                hot.2 = hot.2.min(row.datum_at(4).unwrap().into_int64());
                hot.3 = hot.3.max(row.datum_at(5).unwrap().into_int64());
            }
        }
        assert_eq!(hot, (3, 45, 5, 30));
    }

    // Q15's daily total and rank-1 bid counts, with the day and price predicate
    // precomputed. Measure rows entering the shuffle, not bytes or wall time.
    #[tokio::test]
    async fn test_nexmark_q15_skewed_shuffle_work() {
        const WORKERS: usize = 4;
        const BIDS: usize = 8192;
        const BATCH: usize = 256;
        const DAYS: usize = 32;
        let mut baseline = BTreeMap::<i64, (i64, i64)>::new();
        let mut combined = BTreeMap::<i64, (i64, i64)>::new();
        let mut partial_rows = 0;
        let mut hot_partials = 0;

        for worker in 0..WORKERS {
            let (mut tx, source) = MockSource::channel();
            let types = [DataType::Int64, DataType::Boolean];
            let schema = Schema::new(types.iter().cloned().map(Field::unnamed).collect());
            let source = source.into_executor(schema, vec![]);
            let calls = vec![
                AggCall::from_pretty("(count:int8)"),
                AggCall::from_pretty("(count:int8)").with_filter(build_from_pretty("$1:boolean")),
            ];
            let output = generate_agg_schema(&source, &calls, Some(&[0]));
            let mut exec = StatelessHashAggExecutor::new(source, output, calls, vec![0], BATCH)
                .unwrap()
                .boxed()
                .execute();
            tx.push_barrier(test_epoch(1), false);
            for start in (0..BIDS).step_by(BATCH) {
                let mut rows = Vec::with_capacity(BATCH);
                for local_id in start..start + BATCH {
                    let id = local_id * WORKERS + worker;
                    let day = if local_id.is_multiple_of(10) {
                        (1 + (local_id / 10) % (DAYS - 1)) as i64
                    } else {
                        0
                    };
                    let price = (id * 7919) % 100_000;
                    let rank1 = price < 10_000;
                    let counts = baseline.entry(day).or_default();
                    counts.0 += 1;
                    counts.1 += i64::from(rank1);
                    rows.push((
                        Op::Insert,
                        OwnedRow::new(vec![Some(day.into()), Some(rank1.into())]),
                    ));
                }
                tx.push_chunk(StreamChunk::from_rows(&rows, &types));
            }
            tx.push_barrier(test_epoch(2), false);
            assert!(matches!(
                exec.next().await.unwrap().unwrap(),
                Message::Barrier(_)
            ));
            loop {
                match exec.next().await.unwrap().unwrap() {
                    Message::Chunk(chunk) => {
                        for (op, row) in chunk.rows() {
                            assert_eq!(op, Op::Insert);
                            let day = row.datum_at(0).unwrap().into_int64();
                            let counts = combined.entry(day).or_default();
                            counts.0 += row.datum_at(1).unwrap().into_int64();
                            counts.1 += row.datum_at(2).unwrap().into_int64();
                            partial_rows += 1;
                            hot_partials += usize::from(day == 0);
                        }
                    }
                    Message::Barrier(_) => break,
                    Message::Watermark(_) => panic!("unexpected watermark"),
                }
            }
        }
        assert_eq!(combined, baseline);
        assert_eq!(partial_rows, WORKERS * DAYS);
        assert_eq!(hot_partials, WORKERS);
        println!(
            "Nexmark Q15-style work: workers={WORKERS} days={DAYS} direct_rows={} partial_rows={partial_rows} hot_direct={} hot_partial={hot_partials}",
            WORKERS * BIDS,
            baseline[&0].0
        );
    }
}
