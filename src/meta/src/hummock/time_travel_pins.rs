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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockEpoch;

/// The snapshots of tables that new streaming jobs are going to read.
///
/// The catalog records the snapshots of a job, which keeps them. But it can do so only after a snapshot
/// has been committed, which may be older than the time travel retention by then. So a snapshot is pinned
/// here when it is chosen, and the command that records it owns the pin.
///
/// A pin keeps its snapshot and all later versions, and they are also saved if time travel is disabled. A
/// job with a delta join reads such versions, so it has a pin until it is created.
#[derive(Debug, Default)]
pub struct TimeTravelPins {
    pins: Mutex<Vec<Weak<TimeTravelPin>>>,
}

/// Keeps a snapshot until it is dropped.
#[derive(Debug)]
pub struct TimeTravelPin {
    table_ids: HashSet<TableId>,
    epoch: HummockEpoch,
}

impl TimeTravelPin {
    pub fn table_ids(&self) -> &HashSet<TableId> {
        &self.table_ids
    }

    pub fn epoch(&self) -> HummockEpoch {
        self.epoch
    }
}

impl TimeTravelPins {
    pub fn pin(&self, table_ids: HashSet<TableId>, epoch: HummockEpoch) -> Arc<TimeTravelPin> {
        let pin = Arc::new(TimeTravelPin { table_ids, epoch });
        self.pins.lock().push(Arc::downgrade(&pin));
        pin
    }

    /// The tables of `snapshots` whose snapshot is pinned.
    pub fn pinned_table_ids(&self, snapshots: &HashMap<TableId, HummockEpoch>) -> HashSet<TableId> {
        let mut table_ids = HashSet::new();
        for pin in self.pins.lock().iter().filter_map(Weak::upgrade) {
            table_ids.extend(
                pin.table_ids
                    .iter()
                    .filter(|&table_id| snapshots.get(table_id) == Some(&pin.epoch)),
            );
        }
        table_ids
    }

    pub fn min_epoch(&self) -> Option<HummockEpoch> {
        let mut pins = self.pins.lock();
        pins.retain(|pin| pin.strong_count() > 0);
        pins.iter()
            .filter_map(Weak::upgrade)
            .map(|pin| pin.epoch)
            .min()
    }
}
