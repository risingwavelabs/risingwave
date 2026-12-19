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

//! Hash partitioning of spilled inputs, shared by hash join and hash aggregation.
//!
//! Rows go to partitions by the bytes their keys are compared by, so rows with equal keys share a
//! partition and each partition can be processed on its own, while unequal keys are spread apart.
//! Every spill level hashes with its own fixed seed: rows that shared a partition at one level are
//! spread again at the next, and the same input always splits the same way.

use std::hash::{BuildHasher, Hasher};

use futures_async_stream::try_stream;
use risingwave_common::array::DataChunk;
use risingwave_common::hash::HashKey;
use risingwave_common::memory::MemoryContext;
use risingwave_common::types::DataType;
use risingwave_common_estimate_size::EstimateSize;
use twox_hash::XxHash64;

use super::Reservation;
use super::spill_file::{BoundedChunkBuilder, SpillDir, SpillFile, SpillFileWriter};
use crate::error::{BatchError, Result};

/// Number of partitions of each input per spill.
pub const PARTITION_NUM: usize = 20;

/// Bytes of rows that a [`PartitionWriter`] holds for all its inputs before it writes them out, and
/// the most that a chunk written to or read back from a partition holds before its last row.
pub const CHUNK_BYTES: usize = 256 << 10;

const SEED: u64 = 0x2d35_8dcc_aa6c_78a5;

#[derive(Clone, Copy)]
struct LevelHasher(u64);

impl LevelHasher {
    fn new(level: u32) -> Self {
        Self(SEED ^ u64::from(level).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    }

    fn partition_of<K: HashKey>(&self, key: &K) -> u8 {
        let mut state = self.build_hasher();
        key.hash_contents(&mut state);
        (state.finish() % PARTITION_NUM as u64) as u8
    }
}

impl BuildHasher for LevelHasher {
    type Hasher = XxHash64;

    fn build_hasher(&self) -> Self::Hasher {
        XxHash64::with_seed(self.0)
    }
}

/// Writes `N` inputs into [`PARTITION_NUM`] partitions. Equal keys of different inputs go to the
/// same partition.
///
/// The rows of all inputs are held until they take [`CHUNK_BYTES`], so that partitions are written
/// in chunks of many rows even when the input chunks are small, for example after a hash shuffle.
/// The files keep no buffer between these writes, so the writer holds about [`CHUNK_BYTES`],
/// besides a chunk being written, however many inputs and partitions it has.
pub struct PartitionWriter<const N: usize> {
    hasher: LevelHasher,
    chunk_size: usize,
    inputs: [PartitionInput; N],
    pending_bytes: usize,
    charge: Reservation,
}

struct PartitionInput {
    data_types: Vec<DataType>,
    files: Vec<SpillFileWriter>,
    /// Chunks to write, with the partition of each row.
    pending: Vec<(DataChunk, Vec<u8>)>,
    pending_bytes: usize,
}

impl<const N: usize> PartitionWriter<N> {
    /// `level` counts the spills that produced the rows being partitioned.
    pub fn new(
        dir: &SpillDir,
        level: u32,
        data_types: [Vec<DataType>; N],
        chunk_size: usize,
        mem_ctx: &MemoryContext,
    ) -> Result<Self> {
        let mut inputs = Vec::with_capacity(N);
        for data_types in data_types {
            let files = (0..PARTITION_NUM)
                .map(|_| dir.create_file(mem_ctx))
                .collect::<Result<_>>()?;
            inputs.push(PartitionInput {
                data_types,
                files,
                pending: vec![],
                pending_bytes: 0,
            });
        }
        Ok(Self {
            hasher: LevelHasher::new(level),
            chunk_size,
            inputs: inputs.try_into().unwrap_or_else(|_| unreachable!()),
            pending_bytes: 0,
            charge: Reservation::new(mem_ctx.clone()),
        })
    }

    /// The partition of each key at this writer's level.
    pub fn partitions_of<K: HashKey>(&self, keys: &[K]) -> Vec<u8> {
        keys.iter()
            .map(|key| self.hasher.partition_of(key))
            .collect()
    }

    /// The partition of `key` at this writer's level.
    pub fn partition_of<K: HashKey>(&self, key: &K) -> u8 {
        self.hasher.partition_of(key)
    }

    /// Writes the visible rows of `chunk` from `input`, each to the partition that `partitions`
    /// gives by position.
    pub async fn write(
        &mut self,
        input: usize,
        chunk: &DataChunk,
        partitions: Vec<u8>,
    ) -> Result<()> {
        if chunk.cardinality() == 0 {
            return Ok(());
        }
        let bytes = chunk.estimated_heap_size() + partitions.capacity();
        let pending = &mut self.inputs[input];
        pending.pending_bytes += bytes;
        pending.pending.push((chunk.clone(), partitions));
        self.pending_bytes += bytes;
        self.charge.set(self.pending_bytes);
        if self.pending_bytes >= CHUNK_BYTES {
            for input in 0..N {
                self.flush(input).await?;
            }
        }
        Ok(())
    }

    async fn flush(&mut self, input: usize) -> Result<()> {
        let chunk_size = self.chunk_size;
        let input = &mut self.inputs[input];
        let chunks = std::mem::take(&mut input.pending);
        for (partition, file) in input.files.iter_mut().enumerate() {
            let mut builder =
                BoundedChunkBuilder::new(input.data_types.clone(), chunk_size, CHUNK_BYTES);
            for (chunk, partitions) in &chunks {
                for row_id in chunk.visibility().iter_ones() {
                    if usize::from(partitions[row_id]) != partition {
                        continue;
                    }
                    if let Some(chunk) = builder.append_row(chunk.row_at_unchecked_vis(row_id)) {
                        file.write_chunk(&chunk).await?;
                    }
                }
            }
            if let Some(chunk) = builder.consume_all() {
                file.write_chunk(&chunk).await?;
            }
            file.release_buffer().await?;
        }
        self.pending_bytes -= input.pending_bytes;
        input.pending_bytes = 0;
        self.charge.set(self.pending_bytes);
        Ok(())
    }

    /// Finishes the files, returning the file of each input for every partition.
    pub async fn finish(mut self) -> Result<Vec<[SpillFile; N]>> {
        for input in 0..N {
            self.flush(input).await?;
        }
        let mut partitions: Vec<Vec<SpillFile>> =
            (0..PARTITION_NUM).map(|_| Vec::with_capacity(N)).collect();
        for input in self.inputs {
            for (partition, file) in input.files.into_iter().enumerate() {
                partitions[partition].push(file.finish().await?);
            }
        }
        Ok(partitions
            .into_iter()
            .map(|files| files.try_into().unwrap_or_else(|_| unreachable!()))
            .collect())
    }
}

/// Reads `file` back in chunks of at most `chunk_size` rows that end once they hold
/// [`CHUNK_BYTES`], gathering the rows of smaller chunks read back. A chunk read back that already
/// reaches either bound is passed on as it is, after the rows gathered before it.
#[try_stream(boxed, ok = DataChunk, error = BatchError)]
pub async fn read_coalesced(
    file: SpillFile,
    data_types: Vec<DataType>,
    chunk_size: usize,
    mem_ctx: MemoryContext,
) {
    let mut builder = BoundedChunkBuilder::new(data_types, chunk_size, CHUNK_BYTES);
    // The chunk read back is held while the stream is paused before all its rows are passed on.
    let mut held = Reservation::new(mem_ctx.clone());
    #[for_await]
    for chunk in file.read(&mem_ctx) {
        let chunk = chunk?;
        let size = chunk.estimated_heap_size();
        held.set(size);
        if chunk.cardinality() >= chunk_size || size >= CHUNK_BYTES {
            if let Some(rows) = builder.consume_all() {
                yield rows;
            }
            held.set(0);
            yield chunk;
            continue;
        }
        for row in chunk.rows() {
            if let Some(chunk) = builder.append_row(row) {
                yield chunk;
            }
        }
    }
    drop(held);
    if let Some(chunk) = builder.consume_all() {
        yield chunk;
    }
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use risingwave_common::array::{Array, ListArray, ListValue, Utf8Array};
    use risingwave_common::hash::SerializedKey;

    use super::*;
    use crate::monitor::BatchSpillMetrics;
    use crate::spill::spill_op::SpillBackend;

    /// Unequal keys whose values hash alike, such as NULL and -16 inside an `int[]`, or nested
    /// lists that differ only in where they split, go to different partitions at some level.
    #[test]
    fn test_unequal_keys_split() {
        let int_list = |items: &[Option<i32>]| items.iter().copied().collect::<ListValue>();
        let nested = |parts: &[&[i32]]| {
            let parts = parts
                .iter()
                .map(|part| part.iter().copied().collect::<ListValue>());
            ListValue::new(ListArray::from_iter(parts).into())
        };
        let pairs = [
            (int_list(&[None]), int_list(&[Some(-16)])),
            (nested(&[&[1, 2], &[3]]), nested(&[&[1], &[2, 3]])),
        ];
        for (a, b) in pairs {
            let chunk = DataChunk::new(vec![ListArray::from_iter([a, b]).into_ref()], 2);
            let keys = <SerializedKey>::build_many(&[0], &chunk);
            assert!((0..4).any(|level| {
                let hasher = LevelHasher::new(level);
                hasher.partition_of(&keys[0]) != hasher.partition_of(&keys[1])
            }));
        }
    }

    /// Writes `rows` chunks of one row with `width` bytes of text, and reads them back.
    async fn read_back(rows: usize, width: usize, chunk_size: usize) -> Vec<DataChunk> {
        let dir = SpillDir::create(SpillBackend::Memory, BatchSpillMetrics::for_test()).unwrap();
        let ctx = MemoryContext::none();
        let mut writer = dir.create_file(&ctx).unwrap();
        let value = "x".repeat(width);
        for _ in 0..rows {
            let column = Utf8Array::from_iter([Some(value.as_str())]).into_ref();
            writer
                .write_chunk(&DataChunk::new(vec![column], 1))
                .await
                .unwrap();
        }
        let file = writer.finish().await.unwrap();
        read_coalesced(file, vec![DataType::Varchar], chunk_size, ctx)
            .try_collect()
            .await
            .unwrap()
    }

    /// Small chunks are coalesced up to `chunk_size` rows, unless the rows are so wide that the
    /// chunk would hold more than [`CHUNK_BYTES`]; a partition writer writes wide rows in chunks
    /// within the same bound.
    #[tokio::test]
    async fn test_read_coalesced() {
        let rows = |chunks: &[DataChunk]| {
            chunks
                .iter()
                .map(DataChunk::cardinality)
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(&read_back(10, 1, 4).await), [4, 4, 2]);

        let wide = read_back(1024, 16 << 10, 1024).await;
        assert_eq!(rows(&wide).iter().sum::<usize>(), 1024);
        for chunk in wide {
            assert!(chunk.estimated_heap_size() <= CHUNK_BYTES + (17 << 10));
        }

        let dir = SpillDir::create(SpillBackend::Memory, BatchSpillMetrics::for_test()).unwrap();
        let ctx = MemoryContext::none();
        let mut writer =
            PartitionWriter::<1>::new(&dir, 0, [vec![DataType::Varchar]], 1024, &ctx).unwrap();
        let value = "x".repeat(16 << 10);
        let column = Utf8Array::from_iter((0..1024).map(|_| Some(value.as_str()))).into_ref();
        writer
            .write(0, &DataChunk::new(vec![column], 1024), vec![0; 1024])
            .await
            .unwrap();
        let [file] = writer.finish().await.unwrap().swap_remove(0);
        let written: Vec<DataChunk> = file.read(&ctx).try_collect().await.unwrap();
        assert_eq!(rows(&written).iter().sum::<usize>(), 1024);
        for chunk in written {
            assert!(chunk.estimated_heap_size() <= CHUNK_BYTES + (17 << 10));
        }
    }
}
