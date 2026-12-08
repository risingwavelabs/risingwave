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

use anyhow::anyhow;
use chrono::NaiveDateTime;
use itertools::Itertools;
use risingwave_common::catalog::{DatabaseId, TableId};
use risingwave_common::id::{ActorId, JobId, SourceId};
use risingwave_common::util::stream_graph_visitor::visit_stream_node_body;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use thiserror_ext::AsReport;

use crate::MetaResult;
use crate::barrier::load_progress::{LoadProgress, LoadReport};
use crate::controller::fragment::InflightFragmentInfo;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RefreshCycle {
    pub staging_table_id: TableId,
    pub trigger_time: NaiveDateTime,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LoadOwner {
    Refresh(RefreshCycle),
    Bounded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LoadSpec {
    pub database_id: DatabaseId,
    pub job_id: JobId,
    pub source_id: SourceId,
    pub owner: LoadOwner,
}

impl LoadSpec {
    pub fn bounded(database_id: DatabaseId, job_id: JobId, source_id: SourceId) -> Self {
        Self {
            database_id,
            job_id,
            source_id,
            owner: LoadOwner::Bounded,
        }
    }

    pub fn refresh(
        database_id: DatabaseId,
        table_id: TableId,
        source_id: SourceId,
        staging_table_id: TableId,
        trigger_time: NaiveDateTime,
    ) -> Self {
        Self {
            database_id,
            job_id: table_id.as_job_id(),
            source_id,
            owner: LoadOwner::Refresh(RefreshCycle {
                staging_table_id,
                trigger_time,
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Lister,
    Reader,
    Merger,
}

#[derive(Debug)]
struct RoleActors {
    expected: HashSet<ActorId>,
    finished: HashSet<ActorId>,
}

impl RoleActors {
    fn new(expected: HashSet<ActorId>) -> Self {
        Self {
            expected,
            finished: HashSet::new(),
        }
    }

    fn is_done(&self) -> bool {
        self.finished == self.expected
    }
}

#[derive(Debug)]
pub(super) struct LoadActors {
    listers: RoleActors,
    readers: RoleActors,
    mergers: Option<RoleActors>,
}

impl LoadActors {
    pub fn from_fragments<'a>(
        spec: &LoadSpec,
        fragments: impl IntoIterator<Item = &'a InflightFragmentInfo>,
    ) -> MetaResult<Self> {
        let source_id = spec.source_id;
        let table_id = spec.job_id.as_mv_table_id();

        let mut listers = HashSet::new();
        let mut readers = HashSet::new();
        let mut mergers = HashSet::new();

        for fragment in fragments {
            let actors = fragment.actors.keys().copied();

            visit_stream_node_body(&fragment.nodes, |body| match body {
                NodeBody::Source(node)
                    if node
                        .source_inner
                        .as_ref()
                        .is_some_and(|source| source.source_id == source_id) =>
                {
                    listers.extend(actors.clone())
                }
                NodeBody::StreamFsFetch(node)
                    if node
                        .node_inner
                        .as_ref()
                        .is_some_and(|fetch| fetch.source_id == source_id) =>
                {
                    readers.extend(actors.clone())
                }
                NodeBody::Materialize(node) if node.table_id == table_id => {
                    mergers.extend(actors.clone())
                }
                _ => {}
            });
        }

        if listers.is_empty() {
            return Err(anyhow!("load of source {source_id} has no lister actors").into());
        }

        if readers.is_empty() {
            return Err(anyhow!("load of source {source_id} has no reader actors").into());
        }

        let listers = RoleActors::new(listers);
        let readers = RoleActors::new(readers);
        let mergers = match spec.owner {
            LoadOwner::Refresh(_) => {
                if mergers.is_empty() {
                    return Err(anyhow!(
                        "refresh of job {} has no materialize actors",
                        spec.job_id
                    )
                    .into());
                }

                Some(RoleActors::new(mergers))
            }
            LoadOwner::Bounded => None,
        };

        Ok(Self {
            listers,
            readers,
            mergers,
        })
    }

    fn get_mut(&mut self, role: Role) -> Option<&mut RoleActors> {
        match role {
            Role::Lister => Some(&mut self.listers),
            Role::Reader => Some(&mut self.readers),
            Role::Merger => self.mergers.as_mut(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LoadStep {
    ListFinish,
    ReadFinish,
    Complete,
    Fail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LoadUpdate {
    pub spec: LoadSpec,
    pub step: LoadStep,
}

#[derive(Debug)]
pub(super) struct LoadTracker {
    spec: LoadSpec,
    actors: LoadActors,
    reached: Option<LoadStep>,
    pending: bool,
}

impl LoadTracker {
    pub fn new(spec: LoadSpec, actors: LoadActors) -> Self {
        Self {
            spec,
            actors,
            reached: None,
            pending: false,
        }
    }

    /// Based on actor reports on the progress of the load, update the reported counts in the tracker and transition its state accordingly
    pub fn apply_reports<'a>(&mut self, reports: impl IntoIterator<Item = &'a LoadReport>) {
        if self.is_terminal() {
            return;
        }

        for report in reports {
            if let Err(err) = self.record(report) {
                tracing::warn!(spec = ?self.spec, error = %err.as_report(), "load failed");

                self.reach(LoadStep::Fail);

                return;
            }
        }

        let next = match self.reached {
            None if self.actors.listers.is_done() => LoadStep::ListFinish,
            Some(LoadStep::ListFinish) if self.actors.readers.is_done() => {
                match self.actors.mergers {
                    Some(_) => LoadStep::ReadFinish,
                    None => LoadStep::Complete,
                }
            }
            Some(LoadStep::ReadFinish)
                if self
                    .actors
                    .mergers
                    .as_ref()
                    .is_some_and(RoleActors::is_done) =>
            {
                LoadStep::Complete
            }
            _ => return,
        };

        debug_assert!(
            !self.pending,
            "load {:?} reached {next:?} while {:?} is pending",
            self.spec, self.reached
        );

        self.reach(next);
    }

    fn reach(&mut self, step: LoadStep) {
        self.reached = Some(step);
        self.pending = true;
    }

    fn record(&mut self, report: &LoadReport) -> anyhow::Result<()> {
        let actor_id = report.actor_id;

        let role = match report.progress {
            LoadProgress::Failed => return Err(anyhow!("actor {actor_id} failed")),
            LoadProgress::ListFinished => Role::Lister,
            LoadProgress::ReaderDone => Role::Reader,
            LoadProgress::MergeDone => Role::Merger,
        };

        let actors = self
            .actors
            .get_mut(role)
            .filter(|actors| actors.expected.contains(&actor_id))
            .ok_or_else(|| {
                anyhow!(
                    "actor {actor_id} reported {:?} but is not a {role:?}",
                    report.progress
                )
            })?;

        actors.finished.insert(actor_id);

        Ok(())
    }

    pub fn take_update(&mut self) -> Option<LoadUpdate> {
        if !std::mem::take(&mut self.pending) {
            return None;
        }

        let spec = self.spec;

        self.reached.map(|step| LoadUpdate { spec, step })
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self.reached, Some(LoadStep::Complete | LoadStep::Fail))
    }
}

#[derive(Debug)]
enum LoadSlot {
    Pending(LoadSpec),
    Running(LoadTracker),
}

impl LoadSlot {
    fn spec(&self) -> &LoadSpec {
        match self {
            LoadSlot::Pending(spec) => spec,
            LoadSlot::Running(tracker) => &tracker.spec,
        }
    }

    fn take_update(&mut self) -> Option<LoadUpdate> {
        match self {
            LoadSlot::Pending(_) => None,
            LoadSlot::Running(tracker) => tracker.take_update(),
        }
    }

    fn is_finished(&self) -> bool {
        match self {
            LoadSlot::Pending(_) => false,
            LoadSlot::Running(tracker) => tracker.is_terminal(),
        }
    }
}

// maps the source id of a refresh table / bounded ingestion job to its tracker
#[derive(Debug, Default)]
pub(super) struct Loads {
    slots: HashMap<SourceId, LoadSlot>,
}

impl Loads {
    pub fn track(&mut self, tracker: LoadTracker) {
        let source_id = tracker.spec.source_id;

        let stale = self.slots.insert(source_id, LoadSlot::Running(tracker));

        debug_assert!(stale.is_none(), "replace a stale load {stale:?}");
    }

    pub fn register_pending(&mut self, spec: LoadSpec) {
        self.slots
            .entry(spec.source_id)
            .or_insert(LoadSlot::Pending(spec));
    }

    pub fn pending(&self) -> impl Iterator<Item = LoadSpec> + '_ {
        self.slots.values().filter_map(|slot| match slot {
            LoadSlot::Pending(spec) => Some(*spec),
            LoadSlot::Running(_) => None,
        })
    }

    pub fn start<'a>(
        &mut self,
        spec: LoadSpec,
        fragments: impl IntoIterator<Item = &'a InflightFragmentInfo>,
    ) -> Option<SourceId> {
        let source_id = spec.source_id;

        match LoadActors::from_fragments(&spec, fragments) {
            Ok(actors) => {
                let tracker = LoadTracker::new(spec, actors);

                self.slots.insert(source_id, LoadSlot::Running(tracker));

                Some(source_id)
            }
            Err(err) => {
                debug_assert!(false, "cannot start load {spec:?}: {err}");
                tracing::error!(?spec, error = %err.as_report(), "cannot start load");

                self.slots.remove(&source_id);

                None
            }
        }
    }

    /// Update the role progress of each trackers based on reports from compute actors
    pub fn apply_reports(&mut self, reports: impl IntoIterator<Item = LoadReport>) {
        for (source_id, reports) in reports
            .into_iter()
            .into_group_map_by(|report| report.source_id)
        {
            match self.slots.get_mut(&source_id) {
                Some(LoadSlot::Running(tracker)) => tracker.apply_reports(&reports),
                _ => {
                    tracing::warn!(%source_id, ?reports, "ignore load reports without a running load")
                }
            }
        }
    }

    pub fn take_updates(&mut self) -> Vec<LoadUpdate> {
        let actions = self
            .slots
            .values_mut()
            .filter_map(LoadSlot::take_update)
            .collect_vec();

        self.slots.retain(|_, slot| !slot.is_finished());

        actions
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&LoadSpec) -> bool) {
        self.slots.retain(|_, slot| keep(slot.spec()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: u32 = 10;

    #[test]
    fn steps_through_each_phase_once() {
        let mut t = tracker();

        t.apply_reports(&[report(1, LoadProgress::ListFinished)]);
        assert_eq!(step(&mut t), Some(LoadStep::ListFinish));
        assert_eq!(step(&mut t), None);

        t.apply_reports(&[report(2, LoadProgress::ReaderDone)]);
        assert_eq!(step(&mut t), None);

        t.apply_reports(&[report(3, LoadProgress::ReaderDone)]);
        assert_eq!(step(&mut t), Some(LoadStep::ReadFinish));

        t.apply_reports(&[report(4, LoadProgress::MergeDone)]);
        assert_eq!(step(&mut t), Some(LoadStep::Complete));
        assert!(t.is_terminal());
    }

    #[test]
    fn ignores_a_duplicate_report() {
        let mut t = tracker();
        t.apply_reports(&[report(1, LoadProgress::ListFinished)]);
        step(&mut t);

        t.apply_reports(&[report(1, LoadProgress::ListFinished)]);
        assert_eq!(step(&mut t), None);
        assert!(!t.is_terminal());
    }

    #[test]
    fn fails_on_an_unknown_or_wrong_role_actor() {
        for bad in [
            report(99, LoadProgress::ListFinished),
            report(2, LoadProgress::ListFinished),
        ] {
            let mut t = tracker();
            t.apply_reports(&[bad]);
            assert_eq!(step(&mut t), Some(LoadStep::Fail));
            assert!(t.is_terminal());
        }
    }

    #[test]
    fn fails_on_a_failed_report() {
        let mut t = tracker();
        t.apply_reports(&[report(2, LoadProgress::Failed)]);
        assert_eq!(step(&mut t), Some(LoadStep::Fail));
    }

    fn tracker() -> LoadTracker {
        LoadTracker::new(
            LoadSpec::refresh(
                1.into(),
                2.into(),
                SOURCE.into(),
                3.into(),
                NaiveDateTime::default(),
            ),
            LoadActors {
                listers: role(&[1]),
                readers: role(&[2, 3]),
                mergers: Some(role(&[4])),
            },
        )
    }

    fn role(ids: &[u32]) -> RoleActors {
        RoleActors::new(ids.iter().map(|&id| id.into()).collect())
    }

    fn report(actor: u32, progress: LoadProgress) -> LoadReport {
        LoadReport {
            actor_id: actor.into(),
            source_id: SOURCE.into(),
            progress,
        }
    }

    fn step(tracker: &mut LoadTracker) -> Option<LoadStep> {
        tracker.take_update().map(|update| update.step)
    }
}
