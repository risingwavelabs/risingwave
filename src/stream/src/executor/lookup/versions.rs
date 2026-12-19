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

use std::cmp::max;

use crate::executor::{Barrier, Mutation};

/// The versions of the upstream tables before and after the changes that a job consumes in an epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UpstreamVersions {
    /// A job that is being created consumes what its upstream has committed. The upstream may have
    /// committed later changes too.
    Committed {
        /// The checkpoint up to which the job has consumed the upstream, or the snapshot that it starts
        /// from.
        prev_epoch: u64,
        /// The job gets changes only if its epoch ends with a checkpoint. Then they go up to here.
        curr_epoch: u64,
    },
    /// The job is connected to its upstream, which makes the changes in the same epoch.
    Live,
}

impl UpstreamVersions {
    pub fn new(first_barrier: &Barrier) -> Self {
        match first_barrier.snapshot_backfill_epoch() {
            Some(snapshot_epoch) => Self::Committed {
                prev_epoch: snapshot_epoch,
                curr_epoch: snapshot_epoch,
            }
            .after(first_barrier),
            None => Self::Live,
        }
    }

    /// The versions for the epoch that `barrier` starts.
    pub fn after(self, barrier: &Barrier) -> Self {
        let Self::Committed { prev_epoch, .. } = self else {
            return Self::Live;
        };
        // The barrier connects the scans of the job to the live upstream.
        if let Some(Mutation::Update(update)) = barrier.mutation.as_deref()
            && !update.merges.is_empty()
        {
            return Self::Live;
        }
        // While the job consumes the snapshot, its epochs are made up, and smaller than the snapshot epoch.
        let prev_epoch = if barrier.kind.is_barrier() {
            prev_epoch
        } else {
            max(prev_epoch, barrier.epoch.prev)
        };
        Self::Committed {
            prev_epoch,
            curr_epoch: max(prev_epoch, barrier.epoch.curr),
        }
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::util::epoch::test_epoch;

    use super::*;
    use crate::executor::{AddMutation, BarrierKind, UpdateMutation};

    #[test]
    fn test_upstream_versions() {
        let barrier = |prev_epoch, curr_epoch, kind| Barrier {
            kind,
            ..Barrier::with_prev_epoch_for_test(curr_epoch, prev_epoch)
        };
        let upstream_barrier = |n, kind| barrier(test_epoch(n), test_epoch(n + 1), kind);
        let first_barrier = |barrier: Barrier| {
            barrier.with_mutation(Mutation::Add(AddMutation {
                snapshot_backfill_epoch: Some(test_epoch(10)),
                ..Default::default()
            }))
        };
        let committed = |prev_epoch, curr_epoch| UpstreamVersions::Committed {
            prev_epoch: test_epoch(prev_epoch),
            curr_epoch: test_epoch(curr_epoch),
        };
        let connect = || {
            upstream_barrier(13, BarrierKind::Checkpoint).with_mutation(Mutation::Update(
                UpdateMutation {
                    merges: [((1.into(), 1.into()), Default::default())].into(),
                    ..Default::default()
                },
            ))
        };

        // A new job
        let mut versions =
            UpstreamVersions::new(&first_barrier(barrier(1, 2, BarrierKind::Initial)));
        assert_eq!(versions, committed(10, 10));
        for (barrier, expected) in [
            (barrier(2, 3, BarrierKind::Checkpoint), committed(10, 10)),
            (
                barrier(3, test_epoch(10), BarrierKind::Checkpoint),
                committed(10, 10),
            ),
            (
                upstream_barrier(10, BarrierKind::Checkpoint),
                committed(10, 11),
            ),
            // The job gets the changes of the epochs 12 and 13 together.
            (
                upstream_barrier(11, BarrierKind::Checkpoint),
                committed(11, 12),
            ),
            (
                upstream_barrier(12, BarrierKind::Barrier),
                committed(11, 13),
            ),
            (connect(), UpstreamVersions::Live),
            (
                upstream_barrier(14, BarrierKind::Checkpoint),
                UpstreamVersions::Live,
            ),
        ] {
            versions = versions.after(&barrier);
            assert_eq!(versions, expected);
        }

        // A job that has consumed its upstream up to epoch 12 before a recovery
        let recovered =
            UpstreamVersions::new(&first_barrier(upstream_barrier(12, BarrierKind::Initial)));
        assert_eq!(recovered, committed(12, 13));
        // A job that is connected to its upstream
        assert_eq!(
            UpstreamVersions::new(&upstream_barrier(12, BarrierKind::Initial)),
            UpstreamVersions::Live
        );
    }
}
