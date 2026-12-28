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
use std::sync::Arc;

use arc_swap::ArcSwap;
use risingwave_common::catalog::{FragmentTypeFlag, TableId};
use risingwave_common::id::{FragmentId, SinkId};
use risingwave_hummock_sdk::CompactionGroupId;
use risingwave_meta_model::fragment::DistributionType;
use risingwave_meta_model::{
    DispatcherType, I32Array, JobStatus, StreamNode, TableIdArray, fragment, fragment_relation,
};
use risingwave_pb::catalog::PbSink;
use risingwave_pb::stream_plan::PbStreamNode;
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, Set};

use super::sink_cleanup::{insert_sink, test_manager};
use crate::barrier::BarrierManagerStatus;
use crate::barrier::context::GlobalBarrierWorkerContextImpl;
use crate::barrier::schedule::ScheduledBarriers;
use crate::hummock::test_utils::register_table_ids_to_compaction_group;
use crate::model::DownstreamFragmentRelation;
use crate::stream::{GlobalStreamManager, PkIndexSinkFragmentRewrite, PkIndexSinkSchemaChange};

/// Insert a sink with a schema change whose switch epoch is `switch_epoch`. Its fragments are
/// `scan` and `scan + 1`.
async fn insert_sink_with_pending_change(
    manager: &GlobalStreamManager,
    scan: u32,
    state_table_id: TableId,
    switch_epoch: u64,
) -> SinkId {
    let sink_id = insert_sink(manager, JobStatus::Created).await;
    let (scan, writer) = (FragmentId::new(scan), FragmentId::new(scan + 1));
    let catalog = manager
        .metadata_manager
        .catalog_controller
        .get_inner_write_guard()
        .await;
    for (fragment_id, fragment_type, state_table_ids) in [
        (scan, FragmentTypeFlag::SnapshotBackfillStreamScan, vec![]),
        (
            writer,
            FragmentTypeFlag::IcebergWithPkIndexWriter,
            vec![state_table_id],
        ),
    ] {
        fragment::ActiveModel {
            fragment_id: Set(fragment_id),
            job_id: Set(sink_id.as_job_id()),
            fragment_type_mask: Set(fragment_type as i32),
            distribution_type: Set(DistributionType::Hash),
            stream_node: Set(StreamNode::from(&PbStreamNode::default())),
            state_table_ids: Set(TableIdArray(state_table_ids)),
            upstream_fragment_id: Set(I32Array::default()),
            vnode_count: Set(1),
            parallelism: Set(None),
        }
        .insert(&catalog.db)
        .await
        .unwrap();
    }
    fragment_relation::ActiveModel {
        source_fragment_id: Set(scan),
        target_fragment_id: Set(writer),
        dispatcher_type: Set(DispatcherType::Hash),
        dist_key_indices: Set(I32Array::default()),
        output_indices: Set(I32Array::default()),
        output_type_mapping: Set(None),
    }
    .insert(&catalog.db)
    .await
    .unwrap();
    PkIndexSinkSchemaChange {
        sink_id,
        rewrite: PkIndexSinkFragmentRewrite {
            fragment_nodes: HashMap::new(),
            scan_downstream: (
                scan,
                DownstreamFragmentRelation {
                    downstream_fragment_id: writer,
                    dispatcher_type: DispatcherType::Hash,
                    dist_key_indices: vec![],
                    output_mapping: Default::default(),
                },
            ),
            sink: PbSink {
                downstream_pk: vec![3],
                ..Default::default()
            },
        },
        schema_change: Default::default(),
    }
    .to_pending(switch_epoch)
    .into_active_model()
    .insert(&catalog.db)
    .await
    .unwrap();
    sink_id
}

fn worker_context(
    manager: &GlobalStreamManager,
    scheduled_barriers: ScheduledBarriers,
) -> GlobalBarrierWorkerContextImpl {
    GlobalBarrierWorkerContextImpl::new(
        scheduled_barriers,
        Arc::new(ArcSwap::new(Arc::new(BarrierManagerStatus::Starting))),
        manager.metadata_manager.clone(),
        manager.hummock_manager.clone(),
        Default::default(),
        manager.source_manager.clone(),
        manager.scale_controller.clone(),
        manager.env.clone(),
        manager.refresh_manager.clone(),
        manager.sink_manager.clone(),
        manager.iceberg_pk_index_sink_manager.clone(),
    )
}

/// Meta can crash after a sink commits the switch epoch to Hummock and before the plan is replaced
/// in the catalog.
#[tokio::test]
async fn recovery_finishes_schema_changes_whose_switch_epoch_is_committed() {
    let (manager, scheduled_barriers, _stops) = test_manager().await;
    let catalog = &manager.metadata_manager.catalog_controller;
    let table_ids = [TableId::new(101), TableId::new(102)];
    register_table_ids_to_compaction_group(
        &manager.hummock_manager,
        &table_ids,
        CompactionGroupId::new(2),
    )
    .await;
    let committed_epoch = manager
        .hummock_manager
        .get_current_version()
        .await
        .table_committed_epoch(table_ids[0])
        .unwrap();
    let committed =
        insert_sink_with_pending_change(&manager, 1, table_ids[0], committed_epoch).await;
    let uncommitted =
        insert_sink_with_pending_change(&manager, 11, table_ids[1], committed_epoch + 1).await;
    // A sink that is dropped after the pending changes are listed has no fragments any more.
    let dropped = insert_sink_with_pending_change(&manager, 21, table_ids[1], 0).await;
    fragment::Entity::delete_many()
        .filter(fragment::Column::JobId.eq(dropped.as_job_id()))
        .exec(&catalog.get_inner_write_guard().await.db)
        .await
        .unwrap();

    worker_context(&manager, scheduled_barriers)
        .finish_committed_sink_schema_changes(None)
        .await
        .unwrap();

    let downstream_pk = |sink_id| async move {
        let sink = catalog.get_sink_by_id(sink_id).await.unwrap().unwrap();
        sink.downstream_pk
    };
    assert_eq!(downstream_pk(committed).await, [3]);
    assert!(downstream_pk(uncommitted).await.is_empty());
    let pending: Vec<_> = catalog
        .list_pending_sink_schema_changes(None)
        .await
        .unwrap()
        .into_iter()
        .map(|pending| pending.sink_id)
        .collect();
    assert_eq!(pending, [uncommitted, dropped]);
}
