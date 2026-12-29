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

pub mod partition;
pub mod spill_file;
pub mod spill_op;

use risingwave_common::memory::MemoryContext;

/// Spilled work, a run of a sort, a partition or a block of a hash join, or a pass of a hash
/// aggregation over a partition, takes up to this much memory regardless of the budget, so that
/// spilling makes progress even when other queries hold the whole budget. A partition or a block of a
/// hash join takes at least one chunk, however large.
pub const MIN_WORKING_SET_BYTES: u64 = 1 << 20;

/// Memory charged to a context for something held, released on drop.
pub struct Reservation {
    ctx: MemoryContext,
    bytes: usize,
}

impl Reservation {
    pub fn new(ctx: MemoryContext) -> Self {
        Self { ctx, bytes: 0 }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn set(&mut self, bytes: usize) {
        self.ctx.add_unchecked(bytes as i64 - self.bytes as i64);
        self.bytes = bytes;
    }

    pub fn grow(&mut self, bytes: usize) {
        self.set(self.bytes + bytes);
    }

    pub fn shrink(&mut self, bytes: usize) {
        self.set(self.bytes - bytes);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// The most that something holding `held` bytes may hold after it takes a chunk: these and the free
/// memory of `ctx`, or `floor` if that is more.
pub fn admission_limit(ctx: &MemoryContext, held: usize, floor: u64) -> u64 {
    floor.max((held as u64).saturating_add(ctx.free_bytes()))
}

/// The bytes of a hashbrown table that holds `items` items of type `T`. As hashbrown sizes it, the
/// buckets for a load factor of 7/8 are rounded up to a power of two, at least 16 here, each with a
/// slot and a control byte, plus a group of control bytes.
pub fn hash_table_bytes<T>(items: usize) -> usize {
    if items == 0 {
        return 0;
    }
    let buckets = (items * 8 / 7).next_power_of_two().max(16);
    buckets * (size_of::<T>() + 1) + 16
}
