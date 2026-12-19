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

//! How a job that has consumed its snapshot replays its upstream.
//!
//! The job gets the barriers that its upstream has got since the snapshot. At each checkpoint barrier, the
//! scans of the job output all changes of the upstream since the previous one.
//!
//! The lookups of a delta join read the upstream tables before and after these changes. Opening these
//! versions takes longer than consuming the changes of a single upstream checkpoint, so a job with a delta
//! join takes fewer checkpoints than its upstream:
//!
//! ```text
//! upstream:               100 101 102 ... 129 130 131 ... 159 160 161
//! job with a delta join:  100             129             159     161
//! ```

use std::cmp::min;
use std::collections::{HashMap, HashSet, VecDeque};
use std::mem::take;
use std::sync::Arc;

use itertools::Itertools;
use risingwave_common::catalog::TableId;
use risingwave_common::util::stream_graph_visitor::has_lookup;
use risingwave_pb::id::FragmentId;

use crate::barrier::checkpoint::independent_job::snapshot_backfill_max_pending_barrier_num;
use crate::barrier::{BarrierInfo, BarrierKind};
use crate::controller::fragment::InflightFragmentInfo;
use crate::hummock::time_travel_pins::TimeTravelPin;
use crate::manager::MetaSrvEnv;

/// The upstream time between two checkpoints of a job with a delta join. It bounds the changes that the job
/// keeps in memory.
const DELTA_JOIN_CHECKPOINT_INTERVAL_MILLIS: u64 = 30_000;

/// The number of barriers that a job with a delta join may be behind its upstream when it connects to it. The
/// upstream can not commit while the job consumes the rest, which takes a delta join longer than other jobs.
const MAX_DELTA_JOIN_LAG: usize = 10;

#[derive(Debug)]
pub(super) struct ReplayControl {
    max_pending_barrier_num: usize,
    max_lagged_barrier_num: usize,
    /// Keeps the versions that a delta join reads. `None` if the job has none.
    delta_join_pin: Option<Arc<TimeTravelPin>>,
}

impl ReplayControl {
    pub(super) fn new(
        env: &MetaSrvEnv,
        fragment_infos: &HashMap<FragmentId, InflightFragmentInfo>,
        upstream_table_ids: &HashSet<TableId>,
        snapshot_epoch: u64,
    ) -> Self {
        let has_delta_join = fragment_infos
            .values()
            .any(|fragment| has_lookup(&fragment.nodes));
        let max_lagged_barrier_num = env.opts.snapshot_backfill_finish_max_lagged_barriers;
        Self {
            max_pending_barrier_num: snapshot_backfill_max_pending_barrier_num(
                env.opts.in_flight_barrier_nums,
                env.opts.snapshot_backfill_barrier_amplification_factor,
            ),
            max_lagged_barrier_num: if has_delta_join {
                min(max_lagged_barrier_num, MAX_DELTA_JOIN_LAG)
            } else {
                max_lagged_barrier_num
            },
            delta_join_pin: has_delta_join.then(|| {
                env.time_travel_pins
                    .pin(upstream_table_ids.clone(), snapshot_epoch)
            }),
        }
    }

    pub(super) fn barrier_num_to_inject(&self, pending_barrier_num: usize) -> usize {
        self.max_pending_barrier_num
            .saturating_sub(pending_barrier_num)
    }

    /// Whether the rest is little enough to connect the job to the live upstream.
    pub(super) fn is_close_to_upstream(&self, pending_barrier_num: usize) -> bool {
        pending_barrier_num <= self.max_lagged_barrier_num
    }

    /// The next barriers to inject.
    pub(super) fn next_barriers(
        &self,
        upstream_barriers: &mut VecDeque<BarrierInfo>,
        pending_barrier_num: usize,
    ) -> Vec<BarrierInfo> {
        let has_delta_join = self.delta_join_pin.is_some();
        // The longer the job takes for these, the more changes there are for its next checkpoint.
        if has_delta_join && !self.is_close_to_upstream(pending_barrier_num) {
            return vec![];
        }
        let num = min(
            upstream_barriers.len(),
            self.barrier_num_to_inject(pending_barrier_num),
        );
        let mut barriers = upstream_barriers.drain(..num).collect_vec();
        if has_delta_join {
            skip_checkpoints(&mut barriers);
        }
        barriers
    }

    #[cfg(test)]
    pub(super) fn for_test() -> Self {
        Self {
            max_pending_barrier_num: 10,
            max_lagged_barrier_num: 10,
            delta_join_pin: None,
        }
    }
}

/// Turns checkpoint barriers into normal ones, except for the first one after each interval and the last
/// one.
fn skip_checkpoints(barriers: &mut [BarrierInfo]) {
    let Some(last_checkpoint) = barriers
        .iter()
        .rposition(|barrier| barrier.kind.is_checkpoint())
    else {
        return;
    };
    let mut interval_start = barriers[0].prev_epoch.value().physical_time();
    let mut skipped_epochs = vec![];
    for (idx, barrier) in barriers.iter_mut().enumerate() {
        if let BarrierKind::Checkpoint(epochs) = &mut barrier.kind {
            skipped_epochs.append(epochs);
            let now = barrier.curr_epoch.value().physical_time();
            if now - interval_start >= DELTA_JOIN_CHECKPOINT_INTERVAL_MILLIS
                || idx == last_checkpoint
            {
                *epochs = take(&mut skipped_epochs);
                interval_start = now;
            } else {
                barrier.kind = BarrierKind::Barrier;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::util::epoch::Epoch;

    use super::*;
    use crate::barrier::TracedEpoch;
    use crate::hummock::time_travel_pins::TimeTravelPins;

    /// The barrier between two epochs, given in seconds. A checkpoint also has the epochs that it ends.
    fn barrier(prev: u64, curr: u64, checkpoint: Option<&[u64]>) -> BarrierInfo {
        let epoch = |seconds| Epoch::from_physical_time(seconds * 1000);
        BarrierInfo {
            prev_epoch: TracedEpoch::new(epoch(prev)),
            curr_epoch: TracedEpoch::new(epoch(curr)),
            kind: match checkpoint {
                Some(epochs) => BarrierKind::Checkpoint(
                    epochs.iter().map(|seconds| epoch(*seconds).0).collect(),
                ),
                None => BarrierKind::Barrier,
            },
        }
    }

    fn assert_barriers(barriers: &[BarrierInfo], expected: &[BarrierInfo]) {
        // The epochs have tracing spans, which can not be compared.
        let key = |barrier: &BarrierInfo| {
            let epochs = match &barrier.kind {
                BarrierKind::Checkpoint(epochs) => Some(epochs.clone()),
                _ => None,
            };
            (barrier.prev_epoch(), barrier.curr_epoch(), epochs)
        };
        assert_eq!(
            barriers.iter().map(key).collect_vec(),
            expected.iter().map(key).collect_vec()
        );
    }

    #[test]
    fn test_next_barriers() {
        let replay = ReplayControl::for_test();
        let barriers = [100, 101, 102].map(|n| barrier(n, n + 1, Some(&[n])));
        let mut upstream_barriers = VecDeque::from(barriers.clone());
        assert!(replay.next_barriers(&mut upstream_barriers, 10).is_empty());
        assert_barriers(
            &replay.next_barriers(&mut upstream_barriers, 8),
            &barriers[..2],
        );
        assert_barriers(
            &replay.next_barriers(&mut upstream_barriers, 0),
            &barriers[2..],
        );
        assert!(upstream_barriers.is_empty());
    }

    #[test]
    fn test_next_barriers_of_delta_join() {
        let replay = ReplayControl {
            max_pending_barrier_num: 1000,
            max_lagged_barrier_num: 2,
            delta_join_pin: Some(TimeTravelPins::default().pin(HashSet::new(), 0)),
        };
        let mut upstream_barriers = VecDeque::from([
            // The end of the snapshot, which the job consumes in made-up epochs
            barrier(1, 100, Some(&[1])),
            barrier(100, 110, Some(&[100])),
            barrier(110, 115, None),
            barrier(115, 129, Some(&[110, 115])),
            barrier(129, 130, Some(&[129])),
            barrier(130, 131, Some(&[130])),
            // A checkpoint that covers more than an interval
            barrier(131, 231, Some(&[131])),
            barrier(231, 232, Some(&[231])),
            barrier(232, 233, Some(&[232])),
            barrier(233, 234, None),
        ]);
        assert!(replay.next_barriers(&mut upstream_barriers, 3).is_empty());
        assert_barriers(
            &replay.next_barriers(&mut upstream_barriers, 2),
            &[
                barrier(1, 100, Some(&[1])),
                barrier(100, 110, None),
                barrier(110, 115, None),
                barrier(115, 129, None),
                barrier(129, 130, Some(&[100, 110, 115, 129])),
                barrier(130, 131, None),
                barrier(131, 231, Some(&[130, 131])),
                barrier(231, 232, None),
                // The last one stays a checkpoint.
                barrier(232, 233, Some(&[231, 232])),
                barrier(233, 234, None),
            ],
        );
        assert!(upstream_barriers.is_empty());

        // The last barrier that is composed in a recovery may have no epochs.
        upstream_barriers.push_back(barrier(234, 235, Some(&[])));
        assert_barriers(
            &replay.next_barriers(&mut upstream_barriers, 0),
            &[barrier(234, 235, Some(&[]))],
        );
    }
}
