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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LoadSpec {
    pub database_id: DatabaseId,
    pub job_id: JobId,
    pub source_id: SourceId,
    pub owner: LoadOwner,
}

impl LoadSpec {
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
struct RoleProgress {
    expected: HashSet<ActorId>,
    finished: HashSet<ActorId>,
}

impl RoleProgress {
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
pub(crate) struct LoadActors {
    listers: RoleProgress,
    readers: RoleProgress,
    mergers: Option<RoleProgress>,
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

        Self::new(spec, listers, readers, mergers)
    }

    fn new(
        spec: &LoadSpec,
        listers: HashSet<ActorId>,
        readers: HashSet<ActorId>,
        mergers: HashSet<ActorId>,
    ) -> MetaResult<Self> {
        let source_id = spec.source_id;

        if listers.is_empty() {
            return Err(anyhow!("load of source {source_id} has no lister actors").into());
        }

        if readers.is_empty() {
            return Err(anyhow!("load of source {source_id} has no reader actors").into());
        }

        let mergers = match spec.owner {
            LoadOwner::Refresh(_) => {
                if mergers.is_empty() {
                    return Err(anyhow!(
                        "refresh of job {} has no materialize actors",
                        spec.job_id
                    )
                    .into());
                }

                Some(RoleProgress::new(mergers))
            }
        };

        Ok(Self {
            listers: RoleProgress::new(listers),
            readers: RoleProgress::new(readers),
            mergers,
        })
    }

    fn get(&self, role: Role) -> Option<&RoleProgress> {
        match role {
            Role::Lister => Some(&self.listers),
            Role::Reader => Some(&self.readers),
            Role::Merger => self.mergers.as_ref(),
        }
    }

    fn get_mut(&mut self, role: Role) -> Option<&mut RoleProgress> {
        match role {
            Role::Lister => Some(&mut self.listers),
            Role::Reader => Some(&mut self.readers),
            Role::Merger => self.mergers.as_mut(),
        }
    }
}

// lifecycles
// refresh table: Listing -> Reading -> Merging -> Completed | Failed
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Listing,
    Reading,
    Merging,
    Completed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LoadStep {
    ListFinish,
    ReadFinish,
    Complete,
    Fail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LoadAction {
    pub spec: LoadSpec,
    pub step: LoadStep,
}

#[derive(Debug)]
pub(crate) struct LoadTracker {
    spec: LoadSpec,
    actors: LoadActors,
    phase: Phase,
    step: Option<LoadStep>,
}

impl LoadTracker {
    pub fn new(spec: LoadSpec, actors: LoadActors) -> Self {
        Self {
            spec,
            actors,
            phase: Phase::Listing,
            step: None,
        }
    }

    pub fn apply_barrier<'a>(&mut self, reports: impl IntoIterator<Item = &'a LoadReport>) {
        if self.is_terminal() {
            return;
        }

        let mut counted = vec![];
        let mut failure = None;

        for report in reports {
            match self.classify(report) {
                Ok(Some(role)) => counted.push((role, report.actor_id)),
                Ok(None) => {}
                Err(err) => {
                    failure.get_or_insert(err);
                }
            }
        }

        if let Some(err) = failure {
            tracing::warn!(spec = ?self.spec, error = %err.as_report(), "load failed");

            self.phase = Phase::Failed;
            self.set_step(LoadStep::Fail);

            return;
        }

        for (role, actor_id) in counted {
            if let Some(progress) = self.actors.get_mut(role) {
                progress.finished.insert(actor_id);
            }
        }

        match self.phase {
            Phase::Listing if self.actors.listers.is_done() => {
                self.phase = Phase::Reading;
                self.set_step(LoadStep::ListFinish);
            }
            Phase::Reading if self.actors.readers.is_done() => {
                if self.actors.mergers.is_some() {
                    self.phase = Phase::Merging;
                    self.set_step(LoadStep::ReadFinish);
                } else {
                    self.phase = Phase::Completed;
                    self.set_step(LoadStep::Complete);
                }
            }
            Phase::Merging
                if self
                    .actors
                    .get(Role::Merger)
                    .is_some_and(|mergers| mergers.is_done()) =>
            {
                self.phase = Phase::Completed;
                self.set_step(LoadStep::Complete);
            }
            _ => {}
        }
    }

    // identifies which role of actors (listers, readers, mergers) does this report come from
    fn classify(&self, report: &LoadReport) -> anyhow::Result<Option<Role>> {
        let actor_id = report.actor_id;

        let expected_role = match report.progress {
            LoadProgress::Failed => return Err(anyhow!("actor {actor_id} failed")),
            LoadProgress::ListFinished => Role::Lister,
            LoadProgress::ReaderDone => Role::Reader,
            LoadProgress::MergeDone => Role::Merger,
        };

        let Some(progress) = self
            .actors
            .get(expected_role)
            .filter(|progress| progress.expected.contains(&actor_id))
        else {
            return Err(anyhow!(
                "actor {actor_id} reported {:?} but is not a {expected_role:?}",
                report.progress
            ));
        };

        if progress.finished.contains(&actor_id) {
            return Ok(None);
        }

        Ok(Some(expected_role))
    }

    fn set_step(&mut self, step: LoadStep) {
        debug_assert!(
            self.step.is_none() || step == LoadStep::Fail,
            "load {:?} queued {step:?} while {:?} is pending",
            self.spec,
            self.step
        );

        self.step = Some(step);
    }

    pub fn take_action(&mut self) -> Option<LoadAction> {
        let spec = self.spec;

        self.step.take().map(|step| LoadAction { spec, step })
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self.phase, Phase::Completed | Phase::Failed)
    }
}

// maps a the source id of a refresh table / bounded ingestion job to it's tracker
#[derive(Debug, Default)]
pub(crate) struct Loads {
    trackers: HashMap<SourceId, LoadTracker>,
}

impl Loads {
    pub fn start(&mut self, tracker: LoadTracker) -> MetaResult<()> {
        let source_id = tracker.spec.source_id;

        if self.trackers.contains_key(&source_id) {
            return Err(anyhow!("a load of source {source_id} is already running").into());
        }

        self.trackers.insert(source_id, tracker);

        Ok(())
    }

    /// Update the role progress of each trackers based on reports from compute actors
    pub fn apply_reports(&mut self, reports: impl IntoIterator<Item = LoadReport>) {
        for (source_id, reports) in reports
            .into_iter()
            .into_group_map_by(|report| report.source_id)
        {
            match self.trackers.get_mut(&source_id) {
                Some(tracker) => tracker.apply_barrier(&reports),
                None => {
                    tracing::warn!(%source_id, ?reports, "ignore load reports without a running load")
                }
            }
        }
    }

    pub fn take_actions(&mut self) -> Vec<LoadAction> {
        let actions = self
            .trackers
            .values_mut()
            .filter_map(|tracker| tracker.take_action())
            .collect_vec();

        self.trackers.retain(|_, tracker| !tracker.is_terminal());

        actions
    }

    pub fn retain(&mut self, keep: impl Fn(JobId) -> bool) {
        self.trackers.retain(|_, tracker| keep(tracker.spec.job_id));
    }
}
