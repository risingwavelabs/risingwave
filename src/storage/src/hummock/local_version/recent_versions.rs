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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};

use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockEpoch;

use crate::hummock::local_version::pinned_version::PinnedVersion;
use crate::monitor::HummockStateStoreMetrics;

/// How long a version is kept for long-running queries after the last read from it.
const LONG_QUERY_VERSION_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct RecentVersion {
    version: PinnedVersion,
    /// Whether versions between this one and the next one have been released.
    followed_by_gap: bool,
    /// Whether the version has been read since `last_read` was updated.
    is_read: Arc<AtomicBool>,
    /// The time of the last read, as of the arrival of the latest version.
    last_read: Option<Instant>,
}

pub struct RecentVersions {
    latest_version: PinnedVersion,
    is_latest_committed: bool,
    /// Earlier version at the front.
    ///
    /// Besides the last `max_version_num` versions, it has the earlier ones that long-running queries still read.
    /// A query with a lookup join resolves its version again for every lookup, and would depend on time travel
    /// without them.
    recent_versions: Vec<RecentVersion>,
    max_version_num: usize,
    /// How long a version can be pinned. After that, its objects may be deleted even if it is still in use.
    max_pinning_duration: Duration,
    metric: Arc<HummockStateStoreMetrics>,
}

impl RecentVersions {
    pub fn new(
        version: PinnedVersion,
        max_version_num: usize,
        max_pinning_duration: Duration,
        metric: Arc<HummockStateStoreMetrics>,
    ) -> Self {
        assert!(max_version_num > 0);
        Self {
            latest_version: version,
            is_latest_committed: true, // The first version is always treated as committed epochs
            recent_versions: Vec::new(),
            max_version_num,
            max_pinning_duration,
            metric,
        }
    }

    fn has_table_committed(&self, new_version: &PinnedVersion) -> bool {
        let mut has_table_committed = false;
        for (table_id, info) in new_version.state_table_info.info() {
            if let Some(prev_info) = self.latest_version.state_table_info.info().get(table_id) {
                match info.committed_epoch.cmp(&prev_info.committed_epoch) {
                    Ordering::Less => {
                        unreachable!(
                            "table {} has regress committed epoch {}, prev committed epoch {}",
                            table_id, info.committed_epoch, prev_info.committed_epoch
                        );
                    }
                    Ordering::Equal => {}
                    Ordering::Greater => {
                        has_table_committed = true;
                    }
                }
            } else {
                has_table_committed = true;
            }
        }
        has_table_committed
    }

    #[must_use]
    pub fn with_new_version(&self, version: PinnedVersion) -> Self {
        assert!(version.id > self.latest_version.id);
        let is_committed = self.has_table_committed(&version);
        let mut recent_versions = Vec::with_capacity(self.recent_versions.len() + 1);
        recent_versions.extend(self.recent_versions.iter().cloned());
        if self.is_latest_committed {
            recent_versions.push(RecentVersion {
                version: self.latest_version.clone(),
                followed_by_gap: false,
                is_read: Default::default(),
                last_read: None,
            });
        }
        Self {
            latest_version: version,
            is_latest_committed: is_committed,
            recent_versions: self.release_unused_versions(recent_versions),
            max_version_num: self.max_version_num,
            max_pinning_duration: self.max_pinning_duration,
            metric: self.metric.clone(),
        }
    }

    /// Releases the versions before the last `max_version_num` ones, except those that long-running queries still read.
    fn release_unused_versions(&self, recent_versions: Vec<RecentVersion>) -> Vec<RecentVersion> {
        let now = Instant::now();
        let old_version_num = recent_versions.len().saturating_sub(self.max_version_num);
        let mut is_prev_in_use = false;
        let mut retained: Vec<RecentVersion> = Vec::with_capacity(recent_versions.len());
        for (index, mut recent) in recent_versions.into_iter().enumerate() {
            if recent.is_read.swap(false, AtomicOrdering::Relaxed) {
                recent.last_read = Some(now);
            }
            // A version whose pin has expired is released, so that its readers fall back to time travel.
            let is_in_use = recent
                .last_read
                .is_some_and(|last_read| now - last_read < LONG_QUERY_VERSION_IDLE_TIMEOUT)
                && recent.version.pinned_at().elapsed() < self.max_pinning_duration;
            // The version after one in use is also kept. It tells up to which epoch the one in use is safe to read.
            if index >= old_version_num || is_in_use || is_prev_in_use {
                retained.push(recent);
            } else if let Some(prev) = retained.last_mut() {
                prev.followed_by_gap = true;
            }
            is_prev_in_use = is_in_use;
        }
        retained
    }

    pub fn latest_version(&self) -> &PinnedVersion {
        &self.latest_version
    }

    /// Return the latest version that is safe to read `epoch` on `table_id`.
    ///
    /// `safe to read` means that the `committed_epoch` of the `table_id` in the version won't be greater than the given `epoch`
    pub fn get_safe_version(
        &self,
        table_id: TableId,
        epoch: HummockEpoch,
    ) -> Option<PinnedVersion> {
        let result = if let Some(info) = self.latest_version.state_table_info.info().get(&table_id)
        {
            if info.committed_epoch <= epoch {
                Some(self.latest_version.clone())
            } else {
                self.get_safe_version_from_recent(table_id, epoch)
            }
        } else {
            None
        };
        if result.is_some() {
            self.metric.safe_version_hit.inc();
        } else {
            self.metric.safe_version_miss.inc();
        }
        result
    }

    fn get_safe_version_from_recent(
        &self,
        table_id: TableId,
        epoch: HummockEpoch,
    ) -> Option<PinnedVersion> {
        if cfg!(debug_assertions) {
            assert!(
                epoch
                    < self
                        .latest_version
                        .state_table_info
                        .info()
                        .get(&table_id)
                        .expect("should exist")
                        .committed_epoch
            );
        }
        let result = self.recent_versions.binary_search_by(|recent| {
            let committed_epoch = recent.version.table_committed_epoch(table_id);
            if let Some(committed_epoch) = committed_epoch {
                committed_epoch.cmp(&epoch)
            } else {
                // We have ensured that the table_id exists in the latest version, so if the table_id does not exist in a
                // previous version, the table must have not created yet, and therefore has  less ordering.
                Ordering::Less
            }
        });
        let index = match result {
            Ok(index) => index,
            // `index` is index of the first version that has `committed_epoch` greater than `epoch`
            // or `index` equals `recent_version.len()` when `epoch` is greater than all `committed_epoch`.
            // It is 0 when the earliest version has a higher committed epoch.
            // A version before a gap is not safe, because a released version may be the right one for `epoch`.
            Err(index) => index
                .checked_sub(1)
                .filter(|index| !self.recent_versions[*index].followed_by_gap)?,
        };
        let recent = &self.recent_versions[index];
        // if the table does not exist in the version, return `None` to try get a time travel version
        if !recent
            .version
            .state_table_info
            .info()
            .contains_key(&table_id)
        {
            return None;
        }
        // Only write when needed, so that concurrent reads do not contend.
        if !recent.is_read.load(AtomicOrdering::Relaxed) {
            recent.is_read.store(true, AtomicOrdering::Relaxed);
        }
        Some(recent.version.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use risingwave_common::catalog::TableId;
    use risingwave_hummock_sdk::version::HummockVersion;
    use risingwave_pb::hummock::{PbHummockVersion, StateTableInfo};
    use tokio::sync::mpsc::unbounded_channel;

    use crate::hummock::local_version::pinned_version::PinnedVersion;
    use crate::hummock::local_version::recent_versions::{
        LONG_QUERY_VERSION_IDLE_TIMEOUT, RecentVersions,
    };
    use crate::monitor::HummockStateStoreMetrics;

    const TEST_TABLE_ID1: TableId = TableId::new(233);
    const TEST_TABLE_ID2: TableId = TableId::new(234);

    fn gen_pin_version(
        version_id: u64,
        table_committed_epoch: impl IntoIterator<Item = (TableId, u64)>,
    ) -> PinnedVersion {
        PinnedVersion::new(
            HummockVersion::from_rpc_protobuf(&PbHummockVersion {
                id: version_id.into(),
                state_table_info: HashMap::from_iter(table_committed_epoch.into_iter().map(
                    |(table_id, committed_epoch)| {
                        (
                            table_id,
                            StateTableInfo {
                                committed_epoch,
                                compaction_group_id: 0.into(),
                            },
                        )
                    },
                )),
                ..Default::default()
            }),
            unbounded_channel().0,
        )
    }

    fn assert_query_equal(
        recent_version: &RecentVersions,
        expected: &[(TableId, u64, Option<&PinnedVersion>)],
    ) {
        for (table_id, epoch, expected_version) in expected
            .iter()
            .cloned()
            .chain([(TEST_TABLE_ID1, 0, None), (TEST_TABLE_ID2, 0, None)])
        {
            let version = recent_version.get_safe_version(table_id, epoch);
            assert_eq!(
                version.as_ref().map(|version| version.id()),
                expected_version.map(|version| version.id())
            );
        }
    }

    #[test]
    fn test_basic() {
        let epoch1 = 233;
        let epoch0 = epoch1 - 1;
        let epoch2 = epoch1 + 1;
        let epoch3 = epoch2 + 1;
        let epoch4 = epoch3 + 1;
        let version1 = gen_pin_version(1, [(TEST_TABLE_ID1, epoch1)]);
        // with at most 2 historical versions
        let recent_versions = RecentVersions::new(
            version1.clone(),
            2,
            Duration::MAX,
            HummockStateStoreMetrics::unused().into(),
        );
        assert!(recent_versions.recent_versions.is_empty());
        assert!(recent_versions.is_latest_committed);
        assert_query_equal(
            &recent_versions,
            &[
                (TEST_TABLE_ID1, epoch0, None),
                (TEST_TABLE_ID1, epoch1, Some(&version1)),
                (TEST_TABLE_ID1, epoch2, Some(&version1)),
            ],
        );

        let recent_versions =
            recent_versions.with_new_version(gen_pin_version(2, [(TEST_TABLE_ID1, epoch1)]));
        assert_eq!(recent_versions.recent_versions.len(), 1);
        assert!(!recent_versions.is_latest_committed);

        let version3 = gen_pin_version(3, [(TEST_TABLE_ID1, epoch2)]);
        let recent_versions = recent_versions.with_new_version(version3.clone());
        assert_eq!(recent_versions.recent_versions.len(), 1);
        assert!(recent_versions.is_latest_committed);
        assert_query_equal(
            &recent_versions,
            &[
                (TEST_TABLE_ID1, epoch0, None),
                (TEST_TABLE_ID1, epoch1, Some(&version1)),
                (TEST_TABLE_ID1, epoch2, Some(&version3)),
                (TEST_TABLE_ID1, epoch3, Some(&version3)),
            ],
        );

        let version4 = gen_pin_version(4, [(TEST_TABLE_ID2, epoch1), (TEST_TABLE_ID1, epoch2)]);
        let recent_versions = recent_versions.with_new_version(version4.clone());
        assert_eq!(recent_versions.recent_versions.len(), 2);
        assert!(recent_versions.is_latest_committed);
        assert_query_equal(
            &recent_versions,
            &[
                (TEST_TABLE_ID1, epoch0, None),
                (TEST_TABLE_ID1, epoch1, Some(&version1)),
                (TEST_TABLE_ID1, epoch2, Some(&version4)),
                (TEST_TABLE_ID1, epoch3, Some(&version4)),
                (TEST_TABLE_ID2, epoch0, None),
                (TEST_TABLE_ID2, epoch1, Some(&version4)),
                (TEST_TABLE_ID2, epoch2, Some(&version4)),
            ],
        );

        let version5 = gen_pin_version(5, [(TEST_TABLE_ID2, epoch1), (TEST_TABLE_ID1, epoch3)]);
        let recent_versions = recent_versions.with_new_version(version5.clone());
        // Version 1 is kept because of the reads above.
        assert_eq!(recent_versions.recent_versions.len(), 3);
        assert!(recent_versions.is_latest_committed);
        assert_query_equal(
            &recent_versions,
            &[
                (TEST_TABLE_ID1, epoch0, None),
                (TEST_TABLE_ID1, epoch1, Some(&version1)),
                (TEST_TABLE_ID1, epoch2, Some(&version4)),
                (TEST_TABLE_ID1, epoch3, Some(&version5)),
                (TEST_TABLE_ID1, epoch4, Some(&version5)),
                (TEST_TABLE_ID2, epoch0, None),
                (TEST_TABLE_ID2, epoch1, Some(&version5)),
                (TEST_TABLE_ID2, epoch2, Some(&version5)),
            ],
        );
    }

    #[test]
    fn test_long_running_query() {
        // Between the commits of version 1 and 2, as in a query that also reads a table of another database.
        let query_epoch = 105;
        let new_version = |id: u64| gen_pin_version(id, [(TEST_TABLE_ID1, 90 + 10 * id)]);
        let version1 = new_version(1);
        let mut recent_versions = RecentVersions::new(
            version1.clone(),
            4,
            Duration::MAX,
            HummockStateStoreMetrics::unused().into(),
        );

        // The query reads right after the next commit, and again after many more commits.
        for id in 2..=11 {
            recent_versions = recent_versions.with_new_version(new_version(id));
            if id == 2 || id == 11 {
                assert_query_equal(
                    &recent_versions,
                    &[(TEST_TABLE_ID1, query_epoch, Some(&version1))],
                );
            }
        }
        // The versions that no query has read are not kept, and the last kept one is not used for their epochs.
        assert_eq!(recent_versions.recent_versions.len(), 6);
        assert_query_equal(
            &recent_versions,
            &[
                (TEST_TABLE_ID1, 115, None),
                (TEST_TABLE_ID1, 120, None),
                (TEST_TABLE_ID1, 125, None),
            ],
        );

        // The version is released once the query has been idle for long enough.
        let mut recent_versions = recent_versions.with_new_version(new_version(12));
        for recent in &mut recent_versions.recent_versions {
            if let Some(last_read) = &mut recent.last_read {
                *last_read -= LONG_QUERY_VERSION_IDLE_TIMEOUT;
            }
        }
        let recent_versions = recent_versions.with_new_version(new_version(13));
        assert_eq!(recent_versions.recent_versions.len(), 4);
        assert_query_equal(&recent_versions, &[(TEST_TABLE_ID1, query_epoch, None)]);
    }

    #[test]
    fn test_long_running_query_with_expired_pin() {
        let version1 = gen_pin_version(1, [(TEST_TABLE_ID1, 10)]);
        let recent_versions = RecentVersions::new(
            version1.clone(),
            1,
            Duration::ZERO,
            HummockStateStoreMetrics::unused().into(),
        )
        .with_new_version(gen_pin_version(2, [(TEST_TABLE_ID1, 20)]));
        assert_query_equal(&recent_versions, &[(TEST_TABLE_ID1, 10, Some(&version1))]);

        // The version was just read, but its objects may be deleted once its pin has expired.
        let recent_versions =
            recent_versions.with_new_version(gen_pin_version(3, [(TEST_TABLE_ID1, 30)]));
        assert_query_equal(&recent_versions, &[(TEST_TABLE_ID1, 10, None)]);
    }
}
