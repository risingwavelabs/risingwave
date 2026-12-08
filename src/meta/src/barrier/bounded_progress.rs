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

use risingwave_common::bail;
use risingwave_common::id::{DatabaseId, JobId, SourceId};
use risingwave_common::util::stream_graph_visitor::visit_stream_node_body;
use risingwave_connector::source::ingest_mode::IngestMode;
use risingwave_meta_model::bounded_job::BoundedJobStatus;
use risingwave_meta_model::{bounded_job, object};
use risingwave_pb::stream_plan::StreamNode;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use sea_orm::prelude::Expr;
use sea_orm::{
    ActiveValue, ColumnTrait, ConnectionTrait, EntityTrait, JoinType, QueryFilter, QuerySelect,
    RelationTrait,
};
use thiserror_ext::AsReport;

use crate::MetaResult;
use crate::barrier::load_tracker::{LoadSpec, LoadStep, LoadUpdate};
use crate::barrier::{BarrierScheduler, Command};

pub(crate) async fn load_active_bounded_jobs(
    conn: &impl ConnectionTrait,
    database_id: Option<DatabaseId>,
) -> MetaResult<HashMap<JobId, SourceId>> {
    let mut query = bounded_job::Entity::find()
        .select_only()
        .column(bounded_job::Column::JobId)
        .column(bounded_job::Column::SourceId)
        .filter(bounded_job::Column::Status.eq(BoundedJobStatus::Loading));

    if let Some(database_id) = database_id {
        query = query
            .join(JoinType::InnerJoin, bounded_job::Relation::Job.def())
            .filter(object::Column::DatabaseId.eq(database_id));
    }

    Ok(query
        .into_tuple::<(JobId, SourceId)>()
        .all(conn)
        .await?
        .into_iter()
        .collect())
}

/// Returns the bounded source that a job loads, found from the source nodes of its
/// fragments, or `None` if the job reads no bounded source.
pub(crate) fn bounded_load_source<'a>(
    nodes: impl IntoIterator<Item = &'a StreamNode>,
) -> MetaResult<Option<SourceId>> {
    let mut readers = vec![];

    for nodes in nodes {
        visit_stream_node_body(nodes, |body| {
            if let NodeBody::Source(node) = body
                && let Some(source) = &node.source_inner
            {
                readers.push((
                    source.source_id,
                    IngestMode::from_proto(source.ingest_mode.as_ref()),
                ));
            }
        });
    }

    let mut sources = vec![];

    for (source_id, ingest_mode) in readers {
        if ingest_mode?.is_bounded() {
            sources.push(source_id);
        }
    }

    match sources.as_slice() {
        [] => Ok(None),
        [source_id] => Ok(Some(*source_id)),
        _ => bail!("a job can load at most one bounded source, found {sources:?}"),
    }
}

pub(crate) async fn insert_bounded_job(
    conn: &impl ConnectionTrait,
    job_id: JobId,
    source_id: SourceId,
) -> MetaResult<()> {
    bounded_job::Entity::insert(bounded_job::ActiveModel {
        job_id: ActiveValue::Set(job_id),
        source_id: ActiveValue::Set(source_id),
        status: ActiveValue::Set(BoundedJobStatus::Loading),
        completed_at: ActiveValue::Set(None),
    })
    .exec(conn)
    .await?;

    Ok(())
}

pub(crate) async fn apply_bounded_load_update(
    conn: &impl ConnectionTrait,
    barrier_scheduler: &BarrierScheduler,
    update: LoadUpdate,
) -> MetaResult<()> {
    let LoadUpdate {
        spec:
            LoadSpec {
                database_id,
                job_id,
                source_id,
                ..
            },
        step,
    } = update;

    match step {
        LoadStep::ListFinish => {
            if let Err(error) = barrier_scheduler
                .run_command_no_wait(database_id, Command::ListFinish { source_id })
            {
                tracing::warn!(%database_id, %source_id, error = %error.as_report(), "skip bounded list finish during recovery");
            }
        }
        LoadStep::Complete => mark_bounded_job_complete(conn, job_id, source_id).await?,
        LoadStep::Fail => {
            tracing::warn!(%job_id, %source_id, "bounded load failed, see compute logs for the error");
            mark_bounded_job_failed(conn, job_id, source_id).await?;
        }
        LoadStep::ReadFinish => unreachable!("bounded loads have no merge stage"),
    }

    Ok(())
}

async fn mark_bounded_job_complete(
    conn: &impl ConnectionTrait,
    job_id: JobId,
    source_id: SourceId,
) -> MetaResult<()> {
    bounded_job::Entity::update_many()
        .col_expr(
            bounded_job::Column::Status,
            Expr::value(BoundedJobStatus::Completed),
        )
        .col_expr(
            bounded_job::Column::CompletedAt,
            Expr::value(chrono::Utc::now().timestamp_millis()),
        )
        .filter(bounded_job::Column::JobId.eq(job_id))
        .filter(bounded_job::Column::SourceId.eq(source_id))
        .filter(bounded_job::Column::Status.eq(BoundedJobStatus::Loading))
        .exec(conn)
        .await?;

    Ok(())
}

async fn mark_bounded_job_failed(
    conn: &impl ConnectionTrait,
    job_id: JobId,
    source_id: SourceId,
) -> MetaResult<()> {
    bounded_job::Entity::update_many()
        .col_expr(
            bounded_job::Column::Status,
            Expr::value(BoundedJobStatus::Failed),
        )
        .filter(bounded_job::Column::JobId.eq(job_id))
        .filter(bounded_job::Column::SourceId.eq(source_id))
        .filter(bounded_job::Column::Status.eq(BoundedJobStatus::Loading))
        .exec(conn)
        .await?;

    Ok(())
}

pub(crate) async fn ensure_not_loading_bounded(
    conn: &impl ConnectionTrait,
    job_ids: impl IntoIterator<Item = JobId>,
) -> MetaResult<()> {
    let loading = bounded_job::Entity::find()
        .filter(bounded_job::Column::JobId.is_in(job_ids))
        .filter(bounded_job::Column::Status.eq(BoundedJobStatus::Loading))
        .one(conn)
        .await?;

    if let Some(job) = loading {
        bail!(
            "Cannot change job {} while bounded ingestion is loading",
            job.job_id
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use risingwave_connector::source::iceberg::IcebergBoundedScan;
    use risingwave_connector::source::ingest_mode::BoundedInput;
    use risingwave_pb::plan_common::PbSourceIngestMode;
    use risingwave_pb::stream_plan::{SourceNode, StreamFsFetch, StreamFsFetchNode, StreamSource};

    use super::*;

    const SOURCE_ID: SourceId = SourceId::new(10);

    #[test]
    fn test_bounded_load_source() {
        let two_phase = [
            source_node(SOURCE_ID, Some(bounded_mode())),
            fetch_node(SOURCE_ID),
        ];
        assert_eq!(bounded_load_source(&two_phase).unwrap(), Some(SOURCE_ID));

        let streaming = source_node(SOURCE_ID, None);
        assert_eq!(bounded_load_source([&streaming]).unwrap(), None);
    }

    #[test]
    fn test_two_bounded_sources_are_rejected() {
        let other = SourceId::new(11);
        let nodes = [
            source_node(SOURCE_ID, Some(bounded_mode())),
            fetch_node(SOURCE_ID),
            source_node(other, Some(bounded_mode())),
            fetch_node(other),
        ];
        assert!(bounded_load_source(&nodes).is_err());
    }

    fn bounded_mode() -> PbSourceIngestMode {
        IngestMode::Bounded(BoundedInput::Iceberg(IcebergBoundedScan::Snapshot {
            snapshot_id: 1,
        }))
        .to_proto()
    }

    fn source_node(source_id: SourceId, ingest_mode: Option<PbSourceIngestMode>) -> StreamNode {
        StreamNode {
            node_body: Some(NodeBody::Source(Box::new(SourceNode {
                source_inner: Some(StreamSource {
                    source_id,
                    ingest_mode,
                    ..Default::default()
                }),
            }))),
            ..Default::default()
        }
    }

    fn fetch_node(source_id: SourceId) -> StreamNode {
        StreamNode {
            node_body: Some(NodeBody::StreamFsFetch(Box::new(StreamFsFetchNode {
                node_inner: Some(StreamFsFetch {
                    source_id,
                    ingest_mode: Some(bounded_mode()),
                    ..Default::default()
                }),
            }))),
            ..Default::default()
        }
    }
}
