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

use std::pin::Pin;

use futures::TryStreamExt;
use futures::future::try_join_all;
use futures::stream::FuturesOrdered;
use hashbrown::HashSet;
use itertools::Itertools;
use risingwave_common::row::RowExt;
use risingwave_common::util::iter_util::ZipEqDebug;
use risingwave_common_estimate_size::collections::EstimatedVec;
use risingwave_storage::row_serde::value_serde::ValueRowSerde;
use tokio::sync::Semaphore;

use crate::executor::join::builder::JoinStreamChunkBuilder;
use crate::executor::lookup::cache::LookupCache;
use crate::executor::lookup::sides::{ArrangeJoinSide, BarrierAlignedMessage, EpochInput};
use crate::executor::monitor::LookupExecutorMetrics;
use crate::executor::prelude::*;

/// The number of stream chunks for which the arrangement is loaded at the same time.
const CONCURRENT_CHUNKS: usize = 8;

/// The number of join keys whose rows are loaded at the same time. Each one opens the files of the
/// arrangement that may contain the key.
const CONCURRENT_KEYS: usize = 64;

/// A join key with more rows in the arrangement is not loaded in advance, which bounds the memory.
const MAX_LOADED_ROWS_PER_KEY: usize = 128;

/// The join side of the stream, which joins its rows with the ones of the arrangement.
pub(super) struct StreamJoinSide {
    /// When we receive a row from the stream side, we will first convert it to join key, and then
    /// map it to arrange side. For example, if we receive `[a, b, c]` from the stream side, where:
    /// `stream_join_key = [1, 2]`, `arrange_join_key = [3, 2]` with order rules [2 ascending, 3
    /// ascending].
    ///
    /// * We will first extract join key `[b, c]`,
    /// * then map it to the order of arrangement join key `[c, b]`.
    ///
    /// This vector records such mapping.
    pub key_indices_mapping: Vec<usize>,

    /// The join key columns that never match a null. A row with a null in any of them joins with
    /// nothing.
    pub null_unsafe_key_indices: Vec<usize>,

    pub output_data_types: Vec<DataType>,

    /// The columns of the stream in the output, as pairs of the index in the stream and the index in
    /// the output.
    pub stream_to_output: Vec<(usize, usize)>,

    /// Same as `stream_to_output`, for the arrangement.
    pub arrange_to_output: Vec<(usize, usize)>,

    /// The cache for arrangement side.
    pub lookup_cache: LookupCache,

    /// The maximum size of the chunk produced by executor at a time.
    pub chunk_size: usize,
}

struct LoadedChunk {
    chunk: StreamChunk,
    /// The join key of each row, or `None` if the row joins with nothing.
    keys: Vec<Option<OwnedRow>>,
    /// The rows of the arrangement for the keys that were not cached, or `None` if there are too many.
    arrangement_rows: Vec<(OwnedRow, Option<EstimatedVec<OwnedRow>>)>,
}

impl StreamJoinSide {
    /// Joins the stream rows of the epoch while receiving the rest of it. The arrangement must not
    /// change meanwhile.
    #[try_stream(ok = StreamChunk, error = StreamExecutorError)]
    pub async fn join_epoch<'a, S: StateStore, SD: ValueRowSerde>(
        &'a mut self,
        arrangement: &'a ArrangeJoinSide<S, SD>,
        epoch: &'a mut EpochInput,
        mut input: Pin<&'a mut impl Stream<Item = StreamExecutorResult<BarrierAlignedMessage>>>,
        metrics: &'a LookupExecutorMetrics,
    ) {
        let load_permits = Semaphore::new(CONCURRENT_KEYS);
        let mut loading_chunks = FuturesOrdered::new();
        let mut loading_keys = HashSet::new();
        loop {
            while loading_chunks.len() < CONCURRENT_CHUNKS
                && let Some(chunk) = epoch.stream_chunks.pop_front()
            {
                loading_chunks.push_back(self.load(
                    arrangement,
                    chunk,
                    &mut loading_keys,
                    &load_permits,
                ));
            }
            let can_receive = !epoch.is_finished() && loading_chunks.len() < CONCURRENT_CHUNKS;
            if loading_chunks.is_empty() && !can_receive {
                break;
            }

            let Some(LoadedChunk {
                chunk,
                keys,
                arrangement_rows,
            }) = next_loaded_or_receive(&mut loading_chunks, epoch, input.as_mut(), can_receive)
                .await?
            else {
                continue;
            };
            self.lookup_cache.evict();
            for (key, rows) in arrangement_rows {
                loading_keys.remove(&key);
                metrics.lookup_cache_miss_count.inc();
                if let Some(rows) = rows {
                    self.lookup_cache.batch_update(key, rows);
                }
            }
            metrics
                .lookup_cached_entry_count
                .set(self.lookup_cache.len() as i64);
            #[for_await]
            for chunk in self.join_chunk(arrangement, chunk, keys, metrics) {
                yield chunk?;
            }
        }
    }

    /// Loads the rows of the arrangement for the join keys of the chunk, except for the keys that are
    /// in the cache, or will be when this chunk is joined, because an earlier chunk loads them.
    ///
    /// The rows are often not in the block cache. Waiting for the object store for one key after
    /// another would take most of the time then.
    fn load<'a, S: StateStore, SD: ValueRowSerde>(
        &self,
        arrangement: &'a ArrangeJoinSide<S, SD>,
        chunk: StreamChunk,
        loading_keys: &mut HashSet<OwnedRow>,
        load_permits: &'a Semaphore,
    ) -> impl Future<Output = StreamExecutorResult<LoadedChunk>> + use<'a, S, SD> {
        let chunk = chunk.compact_vis();
        let keys = chunk
            .rows()
            .map(|(_, row)| self.arrangement_key(&row))
            .collect_vec();
        let missing_keys = keys
            .iter()
            .flatten()
            .filter(|key| !self.lookup_cache.contains(key) && loading_keys.insert((*key).clone()))
            .cloned()
            .collect_vec();
        async move {
            let load_key = |key: OwnedRow| async move {
                let _permit = load_permits.acquire().await.expect("never closed");
                let mut loaded_rows = EstimatedVec::new();
                {
                    let rows = arrangement.rows(&key).await?;
                    pin_mut!(rows);
                    while let Some(row) = rows.try_next().await? {
                        loaded_rows.push(row);
                        if loaded_rows.inner().len() > MAX_LOADED_ROWS_PER_KEY {
                            break;
                        }
                    }
                }
                let is_complete = loaded_rows.inner().len() <= MAX_LOADED_ROWS_PER_KEY;
                StreamExecutorResult::Ok((key, is_complete.then_some(loaded_rows)))
            };
            Ok(LoadedChunk {
                chunk,
                keys,
                arrangement_rows: try_join_all(missing_keys.into_iter().map(load_key)).await?,
            })
        }
    }

    /// The join key of a stream row in the order of the arrangement, or `None` if the row joins with
    /// nothing. A null never equals anything.
    fn arrangement_key(&self, stream_row: &RowRef<'_>) -> Option<OwnedRow> {
        self.null_unsafe_key_indices
            .iter()
            .all(|&idx| stream_row.datum_at(idx).is_some())
            .then(|| {
                stream_row
                    .project(&self.key_indices_mapping)
                    .into_owned_row()
            })
    }

    #[try_stream(ok = StreamChunk, error = StreamExecutorError)]
    async fn join_chunk<'a, S: StateStore, SD: ValueRowSerde>(
        &'a mut self,
        arrangement: &'a ArrangeJoinSide<S, SD>,
        chunk: StreamChunk,
        keys: Vec<Option<OwnedRow>>,
        metrics: &'a LookupExecutorMetrics,
    ) {
        let mut builder = JoinStreamChunkBuilder::new(
            self.chunk_size,
            self.output_data_types.clone(),
            self.stream_to_output.clone(),
            self.arrange_to_output.clone(),
        );

        for ((op, row), key) in chunk.rows().zip_eq_debug(keys) {
            let Some(key) = key else {
                continue;
            };
            // A `U-`/`U+` pair can match many arrangement rows, which would be
            // emitted as `U-` x N followed by `U+` x N. Downstream expects every
            // `U-` to be directly followed by its `U+`, so emit plain `-`/`+`
            // instead, as the hash join does.
            let op = op.normalize_update();
            for matched_row in self.matched_rows(arrangement, key, metrics).await? {
                tracing::debug!(target: "events::stream::lookup::put", "{:?} {:?}", row, matched_row);

                if let Some(chunk) = builder.append_row(op, row, &matched_row) {
                    yield chunk;
                }
            }
            // TODO: support outer join (return null if no rows are matched)
        }

        if let Some(chunk) = builder.take() {
            yield chunk;
        }
    }

    /// All rows of the arrangement for a join key.
    async fn matched_rows<S: StateStore, SD: ValueRowSerde>(
        &mut self,
        arrangement: &ArrangeJoinSide<S, SD>,
        key: OwnedRow,
        metrics: &LookupExecutorMetrics,
    ) -> StreamExecutorResult<Vec<OwnedRow>> {
        metrics.lookup_total_query_cache_count.inc();
        if let Some(result) = self.lookup_cache.lookup(&key) {
            return Ok(result.iter().cloned().collect_vec());
        }

        // The key has too many rows to be loaded in advance, or has been evicted since then.
        let mut all_rows = EstimatedVec::new();
        {
            let rows = arrangement.rows(&key).await?;
            pin_mut!(rows);
            while let Some(row) = rows.try_next().await? {
                all_rows.push(row);
            }
        }
        tracing::debug!(target: "events::stream::lookup::result", "{:?} => {:?}", key, all_rows.inner());

        self.lookup_cache.batch_update(key, all_rows.clone());
        Ok(all_rows.into_inner())
    }
}

/// Returns the next loaded chunk, or `None` if a message of the inputs was received before.
async fn next_loaded_or_receive(
    loading_chunks: &mut FuturesOrdered<impl Future<Output = StreamExecutorResult<LoadedChunk>>>,
    epoch: &mut EpochInput,
    input: Pin<&mut impl Stream<Item = StreamExecutorResult<BarrierAlignedMessage>>>,
    can_receive: bool,
) -> StreamExecutorResult<Option<LoadedChunk>> {
    tokio::select! {
        biased;

        Some(loaded) = loading_chunks.next() => Ok(Some(loaded?)),
        received = epoch.receive(input), if can_receive => {
            received?;
            Ok(None)
        }
        else => unreachable!("should load a chunk or receive a message"),
    }
}
