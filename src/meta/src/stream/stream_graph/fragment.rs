// Copyright 2023 RisingWave Labs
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

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::sync::LazyLock;

use anyhow::{Context, anyhow};
use enum_as_inner::EnumAsInner;
use itertools::Itertools;
use risingwave_common::bail;
use risingwave_common::catalog::{
    CDC_SOURCE_COLUMN_NUM, ColumnCatalog, ColumnId, Field, FragmentTypeFlag, FragmentTypeMask,
    TableDesc, TableId, generate_internal_table_name_with_type,
};
use risingwave_common::hash::VnodeCount;
use risingwave_common::id::JobId;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common::util::stream_graph_visitor::{
    self, visit_stream_node_cont, visit_stream_node_cont_mut, visit_stream_node_mut,
    visit_stream_node_stream_scan,
};
use risingwave_connector::sink::catalog::SinkType;
use risingwave_meta_model::streaming_job::BackfillOrders;
use risingwave_pb::catalog::{PbSink, PbTable, Table};
use risingwave_pb::expr::{ExprNode as PbExprNode, expr_node};
use risingwave_pb::id::{RelationId, StreamNodeLocalOperatorId};
use risingwave_pb::plan_common::{PbColumnCatalog, PbColumnDesc};
use risingwave_pb::stream_plan::dispatch_output_mapping::TypePair;
use risingwave_pb::stream_plan::stream_fragment_graph::{
    Parallelism, StreamFragment, StreamFragmentEdge as StreamFragmentEdgeProto,
};
use risingwave_pb::stream_plan::stream_node::{NodeBody, PbNodeBody};
use risingwave_pb::stream_plan::{
    BackfillOrder, DispatchOutputMapping, DispatchStrategy, DispatcherType, PbSinkDesc,
    PbStreamNode, PbStreamScanType, StreamFragmentGraph as StreamFragmentGraphProto, StreamNode,
    StreamScanNode, StreamScanType,
};

use crate::barrier::SnapshotBackfillInfo;
use crate::controller::id::IdGeneratorManager;
use crate::manager::{MetaSrvEnv, StreamingJob, StreamingJobType};
use crate::model::{Fragment, FragmentDownstreamRelation, FragmentId, StreamJobFragments};
use crate::stream::stream_graph::id::{GlobalFragmentId, GlobalFragmentIdGen, GlobalTableIdGen};
use crate::stream::stream_graph::schedule::Distribution;
use crate::{MetaError, MetaResult};

/// The fragment in the building phase, including the [`StreamFragment`] from the frontend and
/// several additional helper fields.
#[derive(Debug, Clone)]
pub(super) struct BuildingFragment {
    /// The fragment structure from the frontend, with the global fragment ID.
    inner: StreamFragment,

    /// The ID of the job if it contains the streaming job node.
    job_id: Option<JobId>,

    /// The required column IDs of each upstream table.
    /// Will be converted to indices when building the edge connected to the upstream.
    ///
    /// For shared CDC table on source, its `vec![]`, since the upstream source's output schema is fixed.
    upstream_job_columns: HashMap<JobId, Vec<PbColumnDesc>>,
}

impl BuildingFragment {
    /// Create a new [`BuildingFragment`] from a [`StreamFragment`]. The global fragment ID and
    /// global table IDs will be correctly filled with the given `id` and `table_id_gen`.
    fn new(
        id: GlobalFragmentId,
        fragment: StreamFragment,
        job: &StreamingJob,
        table_id_gen: GlobalTableIdGen,
    ) -> Self {
        let mut fragment = StreamFragment {
            fragment_id: id.as_global_id(),
            ..fragment
        };

        // Fill the information of the internal tables in the fragment.
        Self::fill_internal_tables(&mut fragment, job, table_id_gen);

        let job_id = Self::fill_job(&mut fragment, job).then(|| job.id());
        let upstream_job_columns =
            Self::extract_upstream_columns_except_cross_db_backfill(&fragment);

        Self {
            inner: fragment,
            job_id,
            upstream_job_columns,
        }
    }

    /// Extract the internal tables from the fragment.
    fn extract_internal_tables(&self) -> Vec<Table> {
        let mut fragment = self.inner.clone();
        let mut tables = Vec::new();
        stream_graph_visitor::visit_internal_tables(&mut fragment, |table, _| {
            tables.push(table.clone());
        });
        tables
    }

    /// Fill the information with the internal tables in the fragment.
    fn fill_internal_tables(
        fragment: &mut StreamFragment,
        job: &StreamingJob,
        table_id_gen: GlobalTableIdGen,
    ) {
        let fragment_id = fragment.fragment_id;
        stream_graph_visitor::visit_iceberg_completion_tables(fragment, |table| {
            table.table_id = table_id_gen
                .to_global_id(table.table_id.as_raw_id())
                .as_global_id();
        });
        stream_graph_visitor::visit_internal_tables(fragment, |table, table_type_name| {
            table.id = table_id_gen
                .to_global_id(table.id.as_raw_id())
                .as_global_id();
            table.schema_id = job.schema_id();
            table.database_id = job.database_id();
            table.name = generate_internal_table_name_with_type(
                &job.name(),
                fragment_id,
                table.id,
                table_type_name,
            );
            table.fragment_id = fragment_id;
            table.owner = job.owner();
            table.job_id = Some(job.id());
        });
    }

    /// Fill the information with the job in the fragment.
    fn fill_job(fragment: &mut StreamFragment, job: &StreamingJob) -> bool {
        let job_id = job.id();
        let fragment_id = fragment.fragment_id;
        let mut has_job = false;

        stream_graph_visitor::visit_fragment_mut(fragment, |node_body| match node_body {
            NodeBody::Materialize(materialize_node) => {
                materialize_node.table_id = job_id.as_mv_table_id();

                // Fill the table field of `MaterializeNode` from the job.
                let table = materialize_node.table.insert(job.table().unwrap().clone());
                table.fragment_id = fragment_id; // this will later be synced back to `job.table` with `set_info_from_graph`
                // In production, do not include full definition in the table in plan node.
                if cfg!(not(debug_assertions)) {
                    table.definition = job.name();
                }

                has_job = true;
            }
            NodeBody::Sink(sink_node) => {
                sink_node.sink_desc.as_mut().unwrap().id = job_id.as_sink_id();

                has_job = true;
            }
            NodeBody::IcebergWithPkIndexWriter(writer_node) => {
                writer_node.sink_desc.as_mut().unwrap().id = job_id.as_sink_id();

                has_job = true;
            }
            NodeBody::IcebergWithPkIndexPositionDeleteMerger(merger_node) => {
                merger_node.sink_desc.as_mut().unwrap().id = job_id.as_sink_id();

                has_job = true;
            }
            NodeBody::CompactionResolver(resolver_node) => {
                resolver_node.sink_id = job_id.as_sink_id();
            }
            NodeBody::Dml(dml_node) => {
                dml_node.table_id = job_id.as_mv_table_id();
                dml_node.table_version_id = job.table_version_id().unwrap();
            }
            NodeBody::StreamFsFetch(fs_fetch_node) => {
                if let StreamingJob::Table(table_source, _, _) = job
                    && let Some(node_inner) = fs_fetch_node.node_inner.as_mut()
                    && let Some(source) = table_source
                {
                    node_inner.source_id = source.id;
                    if let Some(id) = source.optional_associated_table_id {
                        node_inner.associated_table_id = Some(id.into());
                    }
                }
            }
            NodeBody::Source(source_node) => {
                match job {
                    // Note: For table without connector, it has a dummy Source node.
                    // Note: For table with connector, it's source node has a source id different with the table id (job id), assigned in create_job_catalog.
                    StreamingJob::Table(source, _table, _table_job_type) => {
                        if let Some(source_inner) = source_node.source_inner.as_mut()
                            && let Some(source) = source
                        {
                            debug_assert_ne!(source.id, job_id.as_raw_id());
                            source_inner.source_id = source.id;
                            if let Some(id) = source.optional_associated_table_id {
                                source_inner.associated_table_id = Some(id.into());
                            }
                        }
                    }
                    StreamingJob::Source(source) => {
                        has_job = true;
                        if let Some(source_inner) = source_node.source_inner.as_mut() {
                            debug_assert_eq!(source.id, job_id.as_raw_id());
                            source_inner.source_id = source.id;
                            if let Some(id) = source.optional_associated_table_id {
                                source_inner.associated_table_id = Some(id.into());
                            }
                        }
                    }
                    // For other job types, no need to fill the source id, since it refers to an existing source.
                    _ => {}
                }
            }
            NodeBody::StreamCdcScan(node) => {
                if let Some(table_desc) = node.cdc_table_desc.as_mut() {
                    table_desc.table_id = job_id.as_mv_table_id();
                }
            }
            NodeBody::VectorIndexWrite(node) => {
                let table = node.table.as_mut().unwrap();
                table.id = job_id.as_mv_table_id();
                table.database_id = job.database_id();
                table.schema_id = job.schema_id();
                table.fragment_id = fragment_id;
                #[cfg(not(debug_assertions))]
                {
                    table.definition = job.name();
                }

                has_job = true;
            }
            _ => {}
        });

        has_job
    }

    /// Extract the required columns of each upstream table except for cross-db backfill.
    fn extract_upstream_columns_except_cross_db_backfill(
        fragment: &StreamFragment,
    ) -> HashMap<JobId, Vec<PbColumnDesc>> {
        let mut table_columns = HashMap::new();

        stream_graph_visitor::visit_fragment(fragment, |node_body| {
            let (table_id, column_ids) = match node_body {
                NodeBody::StreamScan(stream_scan) => {
                    if stream_scan.get_stream_scan_type().unwrap()
                        == StreamScanType::CrossDbSnapshotBackfill
                    {
                        return;
                    }
                    (
                        stream_scan.table_id.as_job_id(),
                        stream_scan.upstream_columns(),
                    )
                }
                NodeBody::CdcFilter(cdc_filter) => (
                    cdc_filter.upstream_source_id.as_share_source_job_id(),
                    vec![],
                ),
                NodeBody::SourceBackfill(backfill) => (
                    backfill.upstream_source_id.as_share_source_job_id(),
                    // FIXME: only pass required columns instead of all columns here
                    backfill.column_descs(),
                ),
                _ => return,
            };
            table_columns
                .try_insert(table_id, column_ids)
                .expect("currently there should be no two same upstream tables in a fragment");
        });

        table_columns
    }

    pub fn has_shuffled_backfill(&self) -> bool {
        let stream_node = match self.inner.node.as_ref() {
            Some(node) => node,
            _ => return false,
        };
        let mut has_shuffled_backfill = false;
        let has_shuffled_backfill_mut_ref = &mut has_shuffled_backfill;
        visit_stream_node_cont(stream_node, |node| {
            let is_shuffled_backfill = if let Some(node) = &node.node_body
                && let Some(node) = node.as_stream_scan()
            {
                node.stream_scan_type == StreamScanType::ArrangementBackfill as i32
                    || node.stream_scan_type == StreamScanType::SnapshotBackfill as i32
            } else {
                false
            };
            if is_shuffled_backfill {
                *has_shuffled_backfill_mut_ref = true;
                false
            } else {
                true
            }
        });
        has_shuffled_backfill
    }
}

impl Deref for BuildingFragment {
    type Target = StreamFragment;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for BuildingFragment {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// The ID of an edge in the fragment graph. For different types of edges, the ID will be in
/// different variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumAsInner)]
pub(super) enum EdgeId {
    /// The edge between two building (internal) fragments.
    Internal {
        /// The ID generated by the frontend, generally the operator ID of `Exchange`.
        /// See [`StreamFragmentEdgeProto`].
        link_id: u64,
    },

    /// The edge between an upstream external fragment and downstream building fragment. Used for
    /// MV on MV.
    UpstreamExternal {
        /// The ID of the upstream table or materialized view.
        upstream_job_id: JobId,
        /// The ID of the downstream fragment.
        downstream_fragment_id: GlobalFragmentId,
    },

    /// The edge between an upstream building fragment and downstream external fragment. Used for
    /// schema change (replace table plan).
    DownstreamExternal(DownstreamExternalEdgeId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct DownstreamExternalEdgeId {
    /// The ID of the original upstream fragment (`Materialize`).
    pub(super) original_upstream_fragment_id: GlobalFragmentId,
    /// The ID of the downstream fragment.
    pub(super) downstream_fragment_id: GlobalFragmentId,
}

/// The edge in the fragment graph.
///
/// The edge can be either internal or external. This is distinguished by the [`EdgeId`].
#[derive(Debug, Clone)]
pub(super) struct StreamFragmentEdge {
    /// The ID of the edge.
    pub id: EdgeId,

    /// The strategy used for dispatching the data.
    pub dispatch_strategy: DispatchStrategy,
}

impl StreamFragmentEdge {
    fn from_protobuf(edge: &StreamFragmentEdgeProto) -> Self {
        Self {
            // By creating an edge from the protobuf, we know that the edge is from the frontend and
            // is internal.
            id: EdgeId::Internal {
                link_id: edge.link_id,
            },
            dispatch_strategy: edge.get_dispatch_strategy().unwrap().clone(),
        }
    }
}

fn clone_fragment(fragment: &Fragment, id_generator_manager: &IdGeneratorManager) -> Fragment {
    let fragment_id = GlobalFragmentIdGen::new(id_generator_manager, 1)
        .to_global_id(0)
        .as_global_id();
    Fragment {
        fragment_id,
        fragment_type_mask: fragment.fragment_type_mask,
        distribution_type: fragment.distribution_type,
        state_table_ids: fragment.state_table_ids.clone(),
        maybe_vnode_count: fragment.maybe_vnode_count,
        nodes: fragment.nodes.clone(),
    }
}

pub fn check_sink_fragments_support_refresh_schema(
    fragments: &BTreeMap<FragmentId, Fragment>,
) -> MetaResult<()> {
    if fragments.len() != 1 {
        return Err(anyhow!(
            "sink with auto schema change should have only 1 fragment, but got {:?}",
            fragments.len()
        )
        .into());
    }
    let (_, fragment) = fragments.first_key_value().expect("non-empty");
    let sink_node = &fragment.nodes;
    let PbNodeBody::Sink(_) = sink_node.node_body.as_ref().unwrap() else {
        return Err(anyhow!("expect PbNodeBody::Sink but got: {:?}", sink_node.node_body).into());
    };
    let [stream_input_node] = sink_node.input.as_slice() else {
        panic!("Sink has more than 1 input: {:?}", sink_node.input);
    };
    check_scan_under_optional_project(stream_input_node, PbStreamScanType::ArrangementBackfill)
}

/// Check that `input` is a `StreamScan` of `expected_scan_type` over a `Merge`, optionally under a
/// `Project`, as auto schema change of sinks requires.
fn check_scan_under_optional_project(
    input: &StreamNode,
    expected_scan_type: PbStreamScanType,
) -> MetaResult<()> {
    let stream_scan_node = match input.node_body.as_ref().unwrap() {
        PbNodeBody::StreamScan(_) => input,
        PbNodeBody::Project(_) => {
            let [stream_scan_node] = input.input.as_slice() else {
                bail!(
                    "Project node must have exactly 1 input for auto schema change, but got {:?}",
                    input.input.len()
                );
            };
            stream_scan_node
        }
        _ => bail!(
            "expect PbNodeBody::StreamScan or PbNodeBody::Project but got: {:?}",
            input.node_body
        ),
    };
    let PbNodeBody::StreamScan(scan) = stream_scan_node.node_body.as_ref().unwrap() else {
        bail!(
            "expect PbNodeBody::StreamScan but got: {:?}",
            stream_scan_node.node_body
        );
    };
    let stream_scan_type = PbStreamScanType::try_from(scan.stream_scan_type).unwrap();
    if stream_scan_type != expected_scan_type {
        bail!(
            "unsupported stream_scan_type for auto refresh schema: {:?}",
            stream_scan_type
        );
    }
    let [merge_node, _batch_plan_node] = stream_scan_node.input.as_slice() else {
        panic!(
            "the number of StreamScan inputs is not 2: {:?}",
            stream_scan_node.input
        );
    };
    let NodeBody::Merge(_) = merge_node.node_body.as_ref().unwrap() else {
        bail!(
            "expect PbNodeBody::Merge but got: {:?}",
            merge_node.node_body
        );
    };
    Ok(())
}

/// Output mapping info after rewriting a `StreamScan` node.
struct ScanRewriteResult {
    old_output_index_to_new_output_index: HashMap<u32, u32>,
    new_output_index_by_column_id: HashMap<ColumnId, u32>,
    output_fields: Vec<risingwave_pb::plan_common::Field>,
}

/// Append new columns to a sink/log-store column list with updated names/ids.
fn extend_sink_columns(
    sink_columns: &mut Vec<PbColumnCatalog>,
    new_columns: &[ColumnCatalog],
    get_column_name: impl Fn(&String) -> String,
) {
    let next_column_id = sink_columns
        .iter()
        .map(|col| col.column_desc.as_ref().unwrap().column_id + 1)
        .max()
        .unwrap_or(1);
    sink_columns.extend(new_columns.iter().enumerate().map(|(i, col)| {
        let mut col = col.to_protobuf();
        let column_desc = col.column_desc.as_mut().unwrap();
        column_desc.column_id = next_column_id + (i as i32);
        column_desc.name = get_column_name(&column_desc.name);
        col
    }));
}

/// Build sink column list after removing and appending columns.
fn build_new_sink_columns(
    sink: &PbSink,
    removed_column_names: &HashSet<String>,
    newly_added_columns: &[ColumnCatalog],
) -> Vec<PbColumnCatalog> {
    let mut columns: Vec<PbColumnCatalog> = sink
        .columns
        .iter()
        .filter(|col| {
            let column_name = &col.column_desc.as_ref().unwrap().name;
            !removed_column_names.contains(column_name)
        })
        .cloned()
        .collect();
    extend_sink_columns(&mut columns, newly_added_columns, |name| name.clone());
    columns
}

/// Rewrite log store table columns for schema change.
fn rewrite_log_store_table(
    log_store_table: &mut PbTable,
    removed_log_store_column_names: &HashSet<String>,
    newly_added_columns: &[ColumnCatalog],
    upstream_table_name: &str,
) {
    log_store_table.columns.retain(|col| {
        !removed_log_store_column_names.contains(&col.column_desc.as_ref().unwrap().name)
    });
    extend_sink_columns(&mut log_store_table.columns, newly_added_columns, |name| {
        format!("{}_{}", upstream_table_name, name)
    });
    log_store_table.value_indices = (0..log_store_table.columns.len() as i32).collect();
}

/// Rewrite `StreamScan` + Merge to match the new upstream schema.
///
/// With `strip_added_column_defaults`, the scan's table desc omits the default values of the
/// added columns. Rows stored before the columns were added then read them as NULL instead of the
/// defaults. Sinks that replay the upstream change log across the schema change need this to
/// produce the same output as when they processed those rows before the change. A sink finishes
/// a schema change before the next one starts, so it never replays rows stored before the columns
/// added by an earlier change.
fn rewrite_stream_scan_and_merge(
    stream_scan_node: &mut StreamNode,
    expected_scan_type: PbStreamScanType,
    removed_column_ids: &HashSet<ColumnId>,
    newly_added_columns: &[ColumnCatalog],
    strip_added_column_defaults: bool,
    upstream_table: &PbTable,
    upstream_table_fragment_id: FragmentId,
) -> MetaResult<ScanRewriteResult> {
    let PbNodeBody::StreamScan(scan) = stream_scan_node.node_body.as_mut().unwrap() else {
        return Err(anyhow!(
            "expect PbNodeBody::StreamScan but got: {:?}",
            stream_scan_node.node_body
        )
        .into());
    };
    let [merge_node, _batch_plan_node] = stream_scan_node.input.as_mut_slice() else {
        panic!(
            "the number of StreamScan inputs is not 2: {:?}",
            stream_scan_node.input
        );
    };
    let NodeBody::Merge(merge) = merge_node.node_body.as_mut().unwrap() else {
        return Err(anyhow!(
            "expect PbNodeBody::Merge but got: {:?}",
            merge_node.node_body
        )
        .into());
    };

    let stream_scan_type = PbStreamScanType::try_from(scan.stream_scan_type).unwrap();
    if stream_scan_type != expected_scan_type {
        return Err(anyhow!(
            "unsupported stream_scan_type for auto refresh schema: {:?}",
            stream_scan_type
        )
        .into());
    }

    let added_column_ids: HashSet<i32> = newly_added_columns
        .iter()
        .map(|col| col.column_id().get_id())
        .collect();
    let upstream_columns_by_id: HashMap<i32, PbColumnDesc> = upstream_table
        .columns
        .iter()
        .map(|col| {
            let desc = col.column_desc.as_ref().unwrap().clone();
            (desc.column_id, desc)
        })
        .collect();

    let old_upstream_column_ids = scan.upstream_column_ids.clone();
    let old_output_indices = scan.output_indices.clone();
    let mut old_upstream_index_to_new_upstream_index = HashMap::new();
    let mut new_upstream_column_ids = Vec::new();
    for (old_idx, &column_id) in old_upstream_column_ids.iter().enumerate() {
        if !removed_column_ids.contains(&ColumnId::new(column_id as _)) {
            let new_idx = new_upstream_column_ids.len() as u32;
            old_upstream_index_to_new_upstream_index.insert(old_idx as u32, new_idx);
            new_upstream_column_ids.push(column_id);
        }
    }
    let mut new_output_indices = Vec::new();
    for old_output_index in &old_output_indices {
        if let Some(new_index) = old_upstream_index_to_new_upstream_index.get(old_output_index) {
            new_output_indices.push(*new_index);
        }
    }
    for col in newly_added_columns {
        let new_index = new_upstream_column_ids.len() as u32;
        new_upstream_column_ids.push(col.column_id().get_id());
        new_output_indices.push(new_index);
    }

    let new_output_column_ids: Vec<i32> = new_output_indices
        .iter()
        .map(|&idx| new_upstream_column_ids[idx as usize])
        .collect();
    let mut new_output_index_by_column_id = HashMap::new();
    for (pos, &column_id) in new_output_column_ids.iter().enumerate() {
        new_output_index_by_column_id.insert(ColumnId::new(column_id as _), pos as u32);
    }
    let mut old_output_index_to_new_output_index = HashMap::new();
    for (old_pos, old_output_index) in old_output_indices.iter().enumerate() {
        let column_id = old_upstream_column_ids[*old_output_index as usize];
        if let Some(new_pos) = new_output_index_by_column_id.get(&ColumnId::new(column_id as _)) {
            old_output_index_to_new_output_index.insert(old_pos as u32, *new_pos);
        }
    }

    scan.upstream_column_ids = new_upstream_column_ids;
    scan.output_indices = new_output_indices;
    if expected_scan_type == PbStreamScanType::SnapshotBackfill {
        // Snapshot backfill reads the upstream table through `table_desc`, which must describe
        // the whole new table, as the frontend plans it.
        let mut table_desc = TableDesc::from_pb_table(upstream_table)
            .try_to_protobuf()
            .context("failed to build the table desc of the upstream table")?;
        if strip_added_column_defaults {
            for desc in &mut table_desc.columns {
                if added_column_ids.contains(&desc.column_id) {
                    desc.generated_or_default_column = None;
                }
            }
        }
        scan.table_desc = Some(table_desc);
    } else {
        scan.arrangement_table = Some(upstream_table.clone());
        let table_desc = scan.table_desc.as_mut().unwrap();
        table_desc.columns = scan
            .upstream_column_ids
            .iter()
            .map(|column_id| {
                let mut desc = upstream_columns_by_id
                    .get(column_id)
                    .unwrap_or_else(|| panic!("upstream column id not found: {}", column_id))
                    .clone();
                if strip_added_column_defaults && added_column_ids.contains(column_id) {
                    desc.generated_or_default_column = None;
                }
                desc
            })
            .collect();
    }
    stream_scan_node.stream_key = remap_indices(
        &stream_scan_node.stream_key,
        &old_output_index_to_new_output_index,
    )?;

    stream_scan_node.fields = new_output_column_ids
        .iter()
        .map(|column_id| {
            let col_desc = upstream_columns_by_id
                .get(column_id)
                .unwrap_or_else(|| panic!("upstream column id not found: {}", column_id));
            Field::new(
                format!("{}.{}", upstream_table.name, col_desc.name),
                col_desc.column_type.as_ref().unwrap().into(),
            )
            .to_prost()
        })
        .collect();
    // following logic in <StreamTableScan as Explain>::distill
    stream_scan_node.identity = {
        let columns = stream_scan_node
            .fields
            .iter()
            .map(|col| &col.name)
            .join(", ");
        format!("StreamTableScan {{ table: t, columns: [{columns}] }}")
    };

    // update merge node
    merge_node.fields = scan
        .upstream_column_ids
        .iter()
        .map(|&column_id| {
            let col_desc = upstream_columns_by_id
                .get(&column_id)
                .unwrap_or_else(|| panic!("upstream column id not found: {}", column_id));
            Field::new(
                col_desc.name.clone(),
                col_desc.column_type.as_ref().unwrap().into(),
            )
            .to_prost()
        })
        .collect();
    merge.upstream_fragment_id = upstream_table_fragment_id;

    Ok(ScanRewriteResult {
        old_output_index_to_new_output_index,
        new_output_index_by_column_id,
        output_fields: stream_scan_node.fields.clone(),
    })
}

/// Rewrite Project node input refs and extend with newly added columns.
fn rewrite_project_node(
    project_node: &mut StreamNode,
    scan_rewrite: &ScanRewriteResult,
    newly_added_columns: &[ColumnCatalog],
    removed_column_ids: &HashSet<ColumnId>,
    upstream_table_name: &str,
) -> MetaResult<()> {
    let PbNodeBody::Project(project_node_body) = project_node.node_body.as_mut().unwrap() else {
        return Err(anyhow!(
            "expect PbNodeBody::Project but got: {:?}",
            project_node.node_body
        )
        .into());
    };
    let has_non_input_ref = project_node_body
        .select_list
        .iter()
        .any(|expr| !matches!(expr.rex_node, Some(expr_node::RexNode::InputRef(_))));
    if has_non_input_ref && !removed_column_ids.is_empty() {
        return Err(anyhow!(
            "auto schema change with drop column only supports Project with InputRef"
        )
        .into());
    }

    let mut new_select_list = Vec::with_capacity(project_node_body.select_list.len());
    let mut new_project_fields = Vec::with_capacity(project_node.fields.len());
    for (index, expr) in project_node_body.select_list.iter().enumerate() {
        let mut new_expr = expr.clone();
        if let Some(expr_node::RexNode::InputRef(old_index)) = new_expr.rex_node {
            let Some(&new_index) = scan_rewrite
                .old_output_index_to_new_output_index
                .get(&old_index)
            else {
                continue;
            };
            new_expr.rex_node = Some(expr_node::RexNode::InputRef(new_index));
        } else if !removed_column_ids.is_empty() {
            return Err(anyhow!(
                "auto schema change with drop column only supports Project with InputRef"
            )
            .into());
        }
        new_select_list.push(new_expr);
        new_project_fields.push(project_node.fields[index].clone());
    }

    for col in newly_added_columns {
        let Some(&new_index) = scan_rewrite
            .new_output_index_by_column_id
            .get(&col.column_id())
        else {
            return Err(anyhow!("new column id not found in scan output").into());
        };
        new_select_list.push(PbExprNode {
            function_type: expr_node::Type::Unspecified as i32,
            return_type: Some(col.data_type().to_protobuf()),
            rex_node: Some(expr_node::RexNode::InputRef(new_index)),
        });
        new_project_fields.push(
            Field::new(
                format!("{}.{}", upstream_table_name, col.column_desc.name),
                col.data_type().clone(),
            )
            .to_prost(),
        );
    }

    project_node_body.select_list = new_select_list;
    project_node.fields = new_project_fields;
    Ok(())
}

pub fn rewrite_refresh_schema_sink_fragment(
    original_sink_fragment: &Fragment,
    sink: &PbSink,
    newly_added_columns: &[ColumnCatalog],
    removed_columns: &[ColumnCatalog],
    upstream_table: &PbTable,
    upstream_table_fragment_id: FragmentId,
    id_generator_manager: &IdGeneratorManager,
) -> MetaResult<(Fragment, Vec<PbColumnCatalog>, Option<PbTable>)> {
    let removed_column_ids: HashSet<_> =
        removed_columns.iter().map(|col| col.column_id()).collect();
    let removed_log_store_column_names: HashSet<_> = removed_columns
        .iter()
        .map(|col| format!("{}_{}", upstream_table.name, col.column_desc.name))
        .collect();
    let removed_sink_column_names: HashSet<_> = removed_columns
        .iter()
        .map(|col| col.column_desc.name.clone())
        .collect();
    let new_sink_columns =
        build_new_sink_columns(sink, &removed_sink_column_names, newly_added_columns);

    let mut new_sink_fragment = clone_fragment(original_sink_fragment, id_generator_manager);
    let sink_node = &mut new_sink_fragment.nodes;
    let PbNodeBody::Sink(sink_node_body) = sink_node.node_body.as_mut().unwrap() else {
        return Err(anyhow!("expect PbNodeBody::Sink but got: {:?}", sink_node.node_body).into());
    };
    let [stream_input_node] = sink_node.input.as_mut_slice() else {
        panic!("Sink has more than 1 input: {:?}", sink_node.input);
    };
    let stream_input_body = stream_input_node.node_body.as_ref().unwrap();
    let stream_input_is_project = matches!(stream_input_body, PbNodeBody::Project(_));
    let stream_input_is_scan = matches!(stream_input_body, PbNodeBody::StreamScan(_));
    if !stream_input_is_project && !stream_input_is_scan {
        return Err(anyhow!(
            "expect PbNodeBody::StreamScan or PbNodeBody::Project but got: {:?}",
            stream_input_body
        )
        .into());
    }

    // update sink_node
    // following logic in <StreamSink as Explain>::distill
    sink_node.identity = {
        let sink_type = SinkType::from_proto(sink.sink_type());
        let sink_type_str = sink_type.type_str();
        let column_names = new_sink_columns
            .iter()
            .map(|col| {
                ColumnCatalog::from(col.clone())
                    .name_with_hidden()
                    .to_string()
            })
            .join(", ");
        let downstream_pk = if !sink_type.is_append_only() {
            let downstream_pk = sink
                .downstream_pk
                .iter()
                .map(|i| &sink.columns[*i as usize].column_desc.as_ref().unwrap().name)
                .collect_vec();
            format!(", downstream_pk: {downstream_pk:?}")
        } else {
            "".to_owned()
        };
        format!("StreamSink {{ type: {sink_type_str}, columns: [{column_names}]{downstream_pk} }}")
    };
    let new_log_store_table = if let Some(log_store_table) = &mut sink_node_body.table {
        rewrite_log_store_table(
            log_store_table,
            &removed_log_store_column_names,
            newly_added_columns,
            &upstream_table.name,
        );
        Some(log_store_table.clone())
    } else {
        None
    };
    sink_node_body.sink_desc.as_mut().unwrap().column_catalogs = new_sink_columns.clone();

    let stream_scan_node = if stream_input_is_project {
        let [stream_scan_node] = stream_input_node.input.as_mut_slice() else {
            return Err(anyhow!(
                "Project node must have exactly 1 input for auto schema change, but got {:?}",
                stream_input_node.input.len()
            )
            .into());
        };
        stream_scan_node
    } else {
        stream_input_node
    };
    let scan_rewrite = rewrite_stream_scan_and_merge(
        stream_scan_node,
        PbStreamScanType::ArrangementBackfill,
        &removed_column_ids,
        newly_added_columns,
        false,
        upstream_table,
        upstream_table_fragment_id,
    )?;

    if stream_input_is_project {
        let [project_node] = sink_node.input.as_mut_slice() else {
            panic!("Sink has more than 1 input: {:?}", sink_node.input);
        };
        rewrite_project_node(
            project_node,
            &scan_rewrite,
            newly_added_columns,
            &removed_column_ids,
            &upstream_table.name,
        )?;
        sink_node.fields = project_node.fields.clone();
    } else {
        sink_node.fields = scan_rewrite.output_fields;
    }
    Ok((new_sink_fragment, new_sink_columns, new_log_store_table))
}

/// Map each index through `mapping`. Fails if an index has no mapping, i.e. refers to a removed
/// column.
fn remap_indices(indices: &[u32], mapping: &HashMap<u32, u32>) -> MetaResult<Vec<u32>> {
    indices
        .iter()
        .map(|index| {
            mapping.get(index).copied().ok_or_else(|| {
                anyhow!("column at index {} is removed but still referenced", index).into()
            })
        })
        .collect()
}

/// The rewritten plan of an Iceberg pk-index sink following its upstream table's schema.
#[derive(Debug, Clone)]
pub struct PkIndexSinkFragmentRewrite {
    /// New stream nodes of the rewritten fragments. The fragment ids, distributions and internal
    /// tables are unchanged.
    pub fragment_nodes: HashMap<FragmentId, PbStreamNode>,
    /// The new scan -> writer relation.
    pub scan_downstream: (FragmentId, crate::model::DownstreamFragmentRelation),
    /// The new sink catalog.
    pub sink: PbSink,
}

/// The fragments of an Iceberg pk-index sink job:
/// `scan [-> project] => writer <= resolver`, `writer => merger`.
struct PkIndexSinkFragments<'a> {
    scan: &'a Fragment,
    writer: &'a Fragment,
    merger: &'a Fragment,
}

/// Find the first node under `root`, in pre-order, for which `f` returns `Some`.
fn find_node<'a, T>(
    root: &'a PbStreamNode,
    f: impl Fn(&'a PbStreamNode) -> Option<T>,
) -> Option<T> {
    let mut found = None;
    visit_stream_node_cont(root, |node| {
        found = f(node);
        found.is_none()
    });
    found
}

fn find_node_mut(
    root: &mut PbStreamNode,
    pred: impl Fn(&PbNodeBody) -> bool + Copy,
) -> Option<&mut PbStreamNode> {
    if root.node_body.as_ref().is_some_and(pred) {
        return Some(root);
    }
    root.input
        .iter_mut()
        .find_map(|input| find_node_mut(input, pred))
}

/// Find the fragments of an Iceberg pk-index sink job, and check that they have the shape that
/// [`rewrite_pk_index_sink_fragments`] supports: a snapshot-backfill scan of the followed table,
/// optionally under a `Project` of input refs, feeding the writer.
fn pk_index_sink_fragments<'a>(
    fragments: &'a BTreeMap<FragmentId, Fragment>,
    downstreams: &FragmentDownstreamRelation,
) -> MetaResult<PkIndexSinkFragments<'a>> {
    let (writer, writer_node, writer_body) = fragments
        .values()
        .find_map(|fragment| {
            find_node(&fragment.nodes, |node| match &node.node_body {
                Some(PbNodeBody::IcebergWithPkIndexWriter(body)) => Some((fragment, node, body)),
                _ => None,
            })
        })
        .ok_or_else(|| anyhow!("Iceberg pk-index sink has no writer fragment"))?;
    if writer_body
        .sink_desc
        .as_ref()
        .is_some_and(|desc| desc.extra_partition_col_idx.is_some())
    {
        bail!("auto schema change does not support a sink with a computed partition column");
    }
    let Some(PbNodeBody::Merge(normal_merge)) = writer_node
        .input
        .first()
        .and_then(|input| input.node_body.as_ref())
    else {
        bail!("Iceberg pk-index writer's normal input must be a Merge node");
    };
    let scan = fragments
        .get(&normal_merge.upstream_fragment_id)
        .ok_or_else(|| anyhow!("Iceberg pk-index sink has no scan fragment"))?;
    if let Some(PbNodeBody::Project(project)) = &scan.nodes.node_body
        && project
            .select_list
            .iter()
            .any(|expr| !matches!(expr.rex_node, Some(expr_node::RexNode::InputRef(_))))
    {
        bail!("auto schema change only supports a Project of input refs");
    }
    check_scan_under_optional_project(&scan.nodes, PbStreamScanType::SnapshotBackfill)?;
    let [merger_relation] = downstreams
        .get(&writer.fragment_id)
        .map(Vec::as_slice)
        .unwrap_or_default()
    else {
        bail!("Iceberg pk-index writer must have exactly one downstream fragment");
    };
    let merger = fragments
        .get(&merger_relation.downstream_fragment_id)
        .ok_or_else(|| anyhow!("Iceberg pk-index sink has no merger fragment"))?;
    Ok(PkIndexSinkFragments {
        scan,
        writer,
        merger,
    })
}

/// Check that an Iceberg pk-index sink job supports auto schema change, see
/// [`pk_index_sink_fragments`].
pub fn check_pk_index_sink_fragments_support_refresh_schema(
    fragments: &BTreeMap<FragmentId, Fragment>,
    downstreams: &FragmentDownstreamRelation,
) -> MetaResult<()> {
    pk_index_sink_fragments(fragments, downstreams)?;
    Ok(())
}

/// Copy the rate limit of the `StreamScan` in `from` to the `StreamScan` in `to`. The rate limit
/// can change at runtime, after `to` was derived from `from`.
pub fn copy_stream_scan_rate_limit(from: &StreamNode, to: &mut StreamNode) {
    let mut rate_limit = None;
    visit_stream_node_stream_scan(from, |scan| rate_limit = Some(scan.rate_limit));
    if let Some(rate_limit) = rate_limit {
        visit_stream_node_mut(to, |body| {
            if let PbNodeBody::StreamScan(scan) = body {
                scan.rate_limit = rate_limit;
            }
        });
    }
}

/// Copy the connector properties of the Iceberg pk-index writer or merger in `from` to the one in
/// `to`. `ALTER SINK ... SET` and `ALTER TABLE ... CONNECTOR WITH` change them without the
/// reschedule lock, so they can change after `to` was derived from `from`.
pub fn copy_pk_index_sink_properties(from: &StreamNode, to: &mut StreamNode) {
    fn sink_desc_mut(body: &mut PbNodeBody) -> Option<&mut PbSinkDesc> {
        match body {
            PbNodeBody::IcebergWithPkIndexWriter(node) => node.sink_desc.as_mut(),
            PbNodeBody::IcebergWithPkIndexPositionDeleteMerger(node) => node.sink_desc.as_mut(),
            _ => None,
        }
    }

    let mut properties = None;
    let mut from = from.clone();
    visit_stream_node_mut(&mut from, |body| {
        if let Some(sink_desc) = sink_desc_mut(body) {
            properties = Some(std::mem::take(&mut sink_desc.properties));
        }
    });
    if let Some(properties) = properties {
        visit_stream_node_mut(to, |body| {
            if let Some(sink_desc) = sink_desc_mut(body) {
                sink_desc.properties = properties.clone();
            }
        });
    }
}

/// Rewrite the plan of an Iceberg pk-index sink following `upstream_table` after columns are
/// added to or removed from the table. The sink keeps its fragments, distributions and internal
/// tables. Only the scan, the writer and the merger change:
/// - the scan reads the new columns of the table, without the defaults of added columns;
/// - the scan -> writer relation forwards the new columns, hashed by the same pk columns;
/// - the writer and the merger write the new sink columns.
pub fn rewrite_pk_index_sink_fragments(
    fragments: &BTreeMap<FragmentId, Fragment>,
    downstreams: &FragmentDownstreamRelation,
    sink: &PbSink,
    newly_added_columns: &[ColumnCatalog],
    removed_columns: &[ColumnCatalog],
    upstream_table: &PbTable,
    upstream_table_fragment_id: FragmentId,
) -> MetaResult<PkIndexSinkFragmentRewrite> {
    let PkIndexSinkFragments {
        scan,
        writer,
        merger,
    } = pk_index_sink_fragments(fragments, downstreams)?;

    // Sink columns correspond one by one to the writer's input columns. Retained columns keep
    // their order and added columns are appended, both in the sink and in the scan output.
    let removed_column_ids: HashSet<_> =
        removed_columns.iter().map(|col| col.column_id()).collect();
    let removed_sink_column_names: HashSet<_> = removed_columns
        .iter()
        .map(|col| col.column_desc.name.clone())
        .collect();
    let new_sink_columns =
        build_new_sink_columns(sink, &removed_sink_column_names, newly_added_columns);
    let mut old_to_new_sink_index = HashMap::new();
    for (old_index, column) in sink.columns.iter().enumerate() {
        let name = &column.column_desc.as_ref().unwrap().name;
        if !removed_sink_column_names.contains(name) {
            let new_index = old_to_new_sink_index.len() as u32;
            old_to_new_sink_index.insert(old_index as u32, new_index);
        }
    }
    let remap_sink_indices = |indices: &[i32]| -> MetaResult<Vec<i32>> {
        let indices = indices.iter().map(|&i| i as u32).collect_vec();
        Ok(remap_indices(&indices, &old_to_new_sink_index)
            .context("cannot drop a primary key or distribution key column of the sink")?
            .into_iter()
            .map(|i| i as i32)
            .collect())
    };

    let mut new_sink = sink.clone();
    new_sink.columns = new_sink_columns.clone();
    new_sink.downstream_pk = remap_sink_indices(&sink.downstream_pk)?;
    new_sink.distribution_key = remap_sink_indices(&sink.distribution_key)?;
    for order in &mut new_sink.plan_pk {
        order.column_index = *old_to_new_sink_index
            .get(&order.column_index)
            .ok_or_else(|| anyhow!("cannot drop a stream key column of the sink"))?;
    }

    // Scan fragment.
    let mut scan_root = scan.nodes.clone();
    let scan_is_project = matches!(scan_root.node_body, Some(PbNodeBody::Project(_)));
    {
        let stream_scan_node = if scan_is_project {
            &mut scan_root.input[0]
        } else {
            &mut scan_root
        };
        let scan_rewrite = rewrite_stream_scan_and_merge(
            stream_scan_node,
            PbStreamScanType::SnapshotBackfill,
            &removed_column_ids,
            newly_added_columns,
            true,
            upstream_table,
            upstream_table_fragment_id,
        )?;
        if scan_is_project {
            let old_project_stream_key = scan_root.stream_key.clone();
            let old_width = scan_root.fields.len();
            rewrite_project_node(
                &mut scan_root,
                &scan_rewrite,
                newly_added_columns,
                &removed_column_ids,
                &upstream_table.name,
            )?;
            // Project outputs map like sink columns: retained ones in order, then added ones.
            let project_mapping: HashMap<u32, u32> = old_to_new_sink_index
                .iter()
                .filter(|(old, _)| (**old as usize) < old_width)
                .map(|(old, new)| (*old, *new))
                .collect();
            scan_root.stream_key = remap_indices(&old_project_stream_key, &project_mapping)?;
        }
    }
    if scan_root.fields.len() != new_sink_columns.len() {
        bail!(
            "scan of Iceberg pk-index sink {} outputs {} columns after the schema change, but the sink has {}",
            sink.id,
            scan_root.fields.len(),
            new_sink_columns.len()
        );
    }
    let new_input_fields = scan_root.fields.clone();

    // Scan -> writer relation.
    let scan_relation = downstreams
        .get(&scan.fragment_id)
        .and_then(|relations| {
            relations
                .iter()
                .find(|relation| relation.downstream_fragment_id == writer.fragment_id)
        })
        .ok_or_else(|| anyhow!("Iceberg pk-index scan fragment has no edge to the writer"))?;
    let mut new_scan_relation = scan_relation.clone();
    new_scan_relation.dist_key_indices =
        remap_indices(&scan_relation.dist_key_indices, &old_to_new_sink_index)
            .context("cannot drop a distribution key column of the sink")?;
    new_scan_relation.output_mapping = DispatchOutputMapping::identical(new_sink_columns.len());

    // Sink desc of the writer and the merger.
    let update_sink_desc = |desc: &mut risingwave_pb::stream_plan::PbSinkDesc| {
        desc.column_catalogs = new_sink_columns.clone();
        desc.downstream_pk = new_sink.downstream_pk.iter().map(|&i| i as u32).collect();
        desc.distribution_key = new_sink
            .distribution_key
            .iter()
            .map(|&i| i as u32)
            .collect();
        desc.plan_pk = new_sink.plan_pk.clone();
    };

    let mut writer_root = writer.nodes.clone();
    {
        let writer_node = find_node_mut(&mut writer_root, |body| {
            matches!(body, PbNodeBody::IcebergWithPkIndexWriter(_))
        })
        .unwrap();
        writer_node.stream_key = remap_indices(&writer_node.stream_key, &old_to_new_sink_index)?;
        let Some(PbNodeBody::IcebergWithPkIndexWriter(writer_body)) = &mut writer_node.node_body
        else {
            unreachable!()
        };
        update_sink_desc(writer_body.sink_desc.as_mut().unwrap());
        let normal_input = &mut writer_node.input[0];
        normal_input.fields = new_input_fields;
        normal_input.stream_key = remap_indices(&normal_input.stream_key, &old_to_new_sink_index)?;
    }

    let mut merger_root = merger.nodes.clone();
    {
        let merger_node = find_node_mut(&mut merger_root, |body| {
            matches!(body, PbNodeBody::IcebergWithPkIndexPositionDeleteMerger(_))
        })
        .ok_or_else(|| anyhow!("Iceberg pk-index merger fragment has no merger node"))?;
        let Some(PbNodeBody::IcebergWithPkIndexPositionDeleteMerger(merger_body)) =
            &mut merger_node.node_body
        else {
            unreachable!()
        };
        update_sink_desc(merger_body.sink_desc.as_mut().unwrap());
    }

    Ok(PkIndexSinkFragmentRewrite {
        fragment_nodes: HashMap::from([
            (scan.fragment_id, scan_root),
            (writer.fragment_id, writer_root),
            (merger.fragment_id, merger_root),
        ]),
        scan_downstream: (scan.fragment_id, new_scan_relation),
        sink: new_sink,
    })
}

/// Adjacency list (G) of backfill orders.
/// `G[10] -> [1, 2, 11]`
/// means for the backfill node in `fragment 10`
/// should be backfilled before the backfill nodes in `fragment 1, 2 and 11`.
#[derive(Clone, Debug, Default)]
pub struct FragmentBackfillOrder<const EXTENDED: bool> {
    inner: HashMap<FragmentId, Vec<FragmentId>>,
}

impl<const EXTENDED: bool> Deref for FragmentBackfillOrder<EXTENDED> {
    type Target = HashMap<FragmentId, Vec<FragmentId>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl UserDefinedFragmentBackfillOrder {
    pub fn new(inner: HashMap<FragmentId, Vec<FragmentId>>) -> Self {
        Self { inner }
    }

    pub fn merge(orders: impl Iterator<Item = Self>) -> Self {
        Self {
            inner: orders.flat_map(|order| order.inner).collect(),
        }
    }

    pub fn to_meta_model(&self) -> BackfillOrders {
        self.inner.clone().into()
    }
}

pub type UserDefinedFragmentBackfillOrder = FragmentBackfillOrder<false>;
pub type ExtendedFragmentBackfillOrder = FragmentBackfillOrder<true>;

/// In-memory representation of a **Fragment** Graph, built from the [`StreamFragmentGraphProto`]
/// from the frontend.
///
/// This only includes nodes and edges of the current job itself. It will be converted to [`CompleteStreamFragmentGraph`] later,
/// that contains the additional information of pre-existing
/// fragments, which are connected to the graph's top-most or bottom-most fragments.
#[derive(Default, Debug)]
pub struct StreamFragmentGraph {
    /// stores all the fragments in the graph.
    pub(super) fragments: HashMap<GlobalFragmentId, BuildingFragment>,

    /// stores edges between fragments: upstream => downstream.
    pub(super) downstreams:
        HashMap<GlobalFragmentId, HashMap<GlobalFragmentId, StreamFragmentEdge>>,

    /// stores edges between fragments: downstream -> upstream.
    pub(super) upstreams: HashMap<GlobalFragmentId, HashMap<GlobalFragmentId, StreamFragmentEdge>>,

    /// Dependent relations of this job.
    dependent_table_ids: HashSet<TableId>,

    /// The default parallelism of the job, specified by the `STREAMING_PARALLELISM` session
    /// variable. If not specified, all active worker slots will be used.
    specified_parallelism: Option<NonZeroUsize>,
    /// The parallelism to use during backfill, specified by the `STREAMING_PARALLELISM_FOR_BACKFILL`
    /// session variable. If not specified, falls back to `specified_parallelism`.
    specified_backfill_parallelism: Option<NonZeroUsize>,

    /// Specified max parallelism, i.e., expected vnode count for the graph.
    ///
    /// The scheduler on the meta service will use this as a hint to decide the vnode count
    /// for each fragment.
    ///
    /// Note that the actual vnode count may be different from this value.
    /// For example, a no-shuffle exchange between current fragment graph and an existing
    /// upstream fragment graph requires two fragments to be in the same distribution,
    /// thus the same vnode count.
    max_parallelism: usize,

    /// The backfill ordering strategy of the graph.
    backfill_order: BackfillOrder,
}

impl StreamFragmentGraph {
    /// Create a new [`StreamFragmentGraph`] from the given [`StreamFragmentGraphProto`], with all
    /// global IDs correctly filled.
    pub fn new(
        env: &MetaSrvEnv,
        proto: StreamFragmentGraphProto,
        job: &StreamingJob,
    ) -> MetaResult<Self> {
        let fragment_id_gen =
            GlobalFragmentIdGen::new(env.id_gen_manager(), proto.fragments.len() as u64);
        // Note: in SQL backend, the ids generated here are fake and will be overwritten again
        // with `refill_internal_table_ids` later.
        // TODO: refactor the code to remove this step.
        let table_id_gen = GlobalTableIdGen::new(env.id_gen_manager(), proto.table_ids_cnt as u64);

        // Create nodes.
        let fragments: HashMap<_, _> = proto
            .fragments
            .into_iter()
            .map(|(id, fragment)| {
                let id = fragment_id_gen.to_global_id(id.as_raw_id());
                let fragment = BuildingFragment::new(id, fragment, job, table_id_gen);
                (id, fragment)
            })
            .collect();

        assert_eq!(
            fragments
                .values()
                .map(|f| f.extract_internal_tables().len() as u32)
                .sum::<u32>(),
            proto.table_ids_cnt
        );
        Self::check_iceberg_completion_tables(&fragments)?;

        // Create edges.
        let mut downstreams = HashMap::new();
        let mut upstreams = HashMap::new();

        for edge in proto.edges {
            let upstream_id = fragment_id_gen.to_global_id(edge.upstream_id.as_raw_id());
            let downstream_id = fragment_id_gen.to_global_id(edge.downstream_id.as_raw_id());
            let edge = StreamFragmentEdge::from_protobuf(&edge);

            upstreams
                .entry(downstream_id)
                .or_insert_with(HashMap::new)
                .try_insert(upstream_id, edge.clone())
                .unwrap();
            downstreams
                .entry(upstream_id)
                .or_insert_with(HashMap::new)
                .try_insert(downstream_id, edge)
                .unwrap();
        }

        // Note: Here we directly use the field `dependent_table_ids` in the proto (resolved in
        // frontend), instead of visiting the graph ourselves.
        let dependent_table_ids = proto.dependent_table_ids.iter().copied().collect();

        let specified_parallelism = if let Some(Parallelism { parallelism }) = proto.parallelism {
            Some(NonZeroUsize::new(parallelism as usize).context("parallelism should not be 0")?)
        } else {
            None
        };
        let specified_backfill_parallelism =
            if let Some(Parallelism { parallelism }) = proto.backfill_parallelism {
                Some(
                    NonZeroUsize::new(parallelism as usize)
                        .context("backfill parallelism should not be 0")?,
                )
            } else {
                None
            };

        let max_parallelism = proto.max_parallelism as usize;
        let backfill_order = proto.backfill_order.unwrap_or(BackfillOrder {
            order: Default::default(),
        });

        Ok(Self {
            fragments,
            downstreams,
            upstreams,
            dependent_table_ids,
            specified_parallelism,
            specified_backfill_parallelism,
            max_parallelism,
            backfill_order,
        })
    }

    /// Internal table ID remapping looks up completion table references by ID, so reject
    /// references that do not point to a Fetch state table of this graph before any remapping.
    fn check_iceberg_completion_tables(
        fragments: &HashMap<GlobalFragmentId, BuildingFragment>,
    ) -> MetaResult<()> {
        let mut fetch_table_ids = HashSet::new();
        let mut references = Vec::new();
        for fragment in fragments.values() {
            stream_graph_visitor::visit_fragment(&fragment.inner, |body| match body {
                NodeBody::StreamFsFetch(node) => {
                    if let Some(table) = node
                        .node_inner
                        .as_ref()
                        .and_then(|fetch| fetch.state_table.as_ref())
                    {
                        fetch_table_ids.insert(table.id);
                    }
                }
                NodeBody::Source(node) => {
                    if let Some(desc) = node
                        .source_inner
                        .as_ref()
                        .and_then(|source| source.iceberg_fetch_state_table.as_ref())
                    {
                        references.push(desc.table_id);
                    }
                }
                _ => {}
            });
        }
        if let Some(id) = references
            .into_iter()
            .find(|id| !fetch_table_ids.contains(id))
        {
            bail!(
                "Iceberg completion table {id} must reference a Fetch state table in this ingestion graph"
            );
        }
        Ok(())
    }

    /// Retrieve the **incomplete** internal tables map of the whole graph.
    ///
    /// Note that some fields in the table catalogs are not filled during the current phase, e.g.,
    /// `fragment_id`, `vnode_count`. They will be all filled after a `TableFragments` is built.
    /// Be careful when using the returned values.
    pub fn incomplete_internal_tables(&self) -> BTreeMap<TableId, Table> {
        let mut tables = BTreeMap::new();
        for fragment in self.fragments.values() {
            for table in fragment.extract_internal_tables() {
                let table_id = table.id;
                tables
                    .try_insert(table_id, table)
                    .unwrap_or_else(|_| panic!("duplicated table id `{}`", table_id));
            }
        }
        tables
    }

    /// Refill the internal tables' `table_id`s according to the given map, typically obtained from
    /// `create_internal_table_catalog`.
    pub fn refill_internal_table_ids(&mut self, table_id_map: HashMap<TableId, TableId>) {
        for fragment in self.fragments.values_mut() {
            stream_graph_visitor::visit_iceberg_completion_tables(&mut fragment.inner, |table| {
                table.table_id = table_id_map[&table.table_id];
            });
            stream_graph_visitor::visit_internal_tables(
                &mut fragment.inner,
                |table, _table_type_name| {
                    let target = table_id_map.get(&table.id).cloned().unwrap();
                    table.id = target;
                },
            );
        }
    }

    /// Use a trivial algorithm to match the internal tables of the new graph for
    /// `ALTER TABLE` or `ALTER SOURCE`.
    pub fn fit_internal_tables_trivial(
        &mut self,
        mut old_internal_tables: Vec<Table>,
    ) -> MetaResult<()> {
        let mut new_internal_table_ids = Vec::new();
        for fragment in self.fragments.values() {
            for table in &fragment.extract_internal_tables() {
                new_internal_table_ids.push(table.id);
            }
        }

        if new_internal_table_ids.len() != old_internal_tables.len() {
            bail!(
                "Different number of internal tables. New: {}, Old: {}",
                new_internal_table_ids.len(),
                old_internal_tables.len()
            );
        }
        old_internal_tables.sort_by_key(|t| t.id);
        new_internal_table_ids.sort();

        let internal_table_id_map = new_internal_table_ids
            .into_iter()
            .zip_eq_fast(old_internal_tables.into_iter())
            .collect::<HashMap<_, _>>();

        // TODO(alter-mv): unify this with `fit_internal_table_ids_with_mapping` after we
        // confirm the behavior is the same.
        for fragment in self.fragments.values_mut() {
            stream_graph_visitor::visit_iceberg_completion_tables(&mut fragment.inner, |table| {
                table.table_id = internal_table_id_map[&table.table_id].id;
            });
            stream_graph_visitor::visit_internal_tables(
                &mut fragment.inner,
                |table, _table_type_name| {
                    // XXX: this replaces the entire table, instead of just the id!
                    let target = internal_table_id_map.get(&table.id).cloned().unwrap();
                    *table = target;
                },
            );
        }

        Ok(())
    }

    /// Match the internal tables of the new graph for `ALTER TABLE .. DROP CONNECTOR`: each new
    /// internal table takes over the old one of the same kind. Returns the old ones left unmatched,
    /// which belong to the dropped connector.
    pub fn fit_internal_tables_for_drop_connector(
        &mut self,
        old_fragments: &StreamJobFragments,
        old_internal_tables: Vec<Table>,
    ) -> MetaResult<Vec<TableId>> {
        let mut old_kinds = Vec::new();
        for fragment in old_fragments.fragments.values() {
            stream_graph_visitor::visit_stream_node_internal_tables(
                &mut fragment.nodes.clone(),
                |table, kind| old_kinds.push((kind.to_owned(), table.id)),
            );
        }
        let mut new_kinds = Vec::new();
        for (_, fragment) in self.fragments.iter().sorted_by_key(|(id, _)| **id) {
            stream_graph_visitor::visit_internal_tables(
                &mut fragment.inner.clone(),
                |table, kind| new_kinds.push((kind.to_owned(), table.id)),
            );
        }
        let (matches, unmatched) = match_internal_tables_by_kind(new_kinds, old_kinds)?;

        let mut old_internal_tables: HashMap<_, _> =
            old_internal_tables.into_iter().map(|t| (t.id, t)).collect();
        for fragment in self.fragments.values_mut() {
            stream_graph_visitor::visit_iceberg_completion_tables(&mut fragment.inner, |table| {
                table.table_id = matches[&table.table_id];
            });
            stream_graph_visitor::visit_internal_tables(
                &mut fragment.inner,
                |table, _table_type_name| {
                    // Like `fit_internal_tables_trivial`, this replaces the entire table.
                    *table = old_internal_tables
                        .remove(&matches[&table.id])
                        .expect("internal table of the original job should have a catalog");
                },
            );
        }

        Ok(unmatched)
    }

    /// Fit the internal tables' `table_id`s according to the given mapping.
    pub fn fit_internal_table_ids_with_mapping(&mut self, mut matches: HashMap<TableId, Table>) {
        for fragment in self.fragments.values_mut() {
            stream_graph_visitor::visit_iceberg_completion_tables(&mut fragment.inner, |table| {
                table.table_id = matches[&table.table_id].id;
            });
        }
        for fragment in self.fragments.values_mut() {
            stream_graph_visitor::visit_internal_tables(
                &mut fragment.inner,
                |table, _table_type_name| {
                    let target = matches.remove(&table.id).unwrap_or_else(|| {
                        panic!("no matching table for table {}({})", table.id, table.name)
                    });
                    table.id = target.id;
                    table.maybe_vnode_count = target.maybe_vnode_count;
                },
            );
        }
    }

    pub fn fit_snapshot_backfill_epochs(
        &mut self,
        mut snapshot_backfill_epochs: HashMap<StreamNodeLocalOperatorId, u64>,
    ) {
        for fragment in self.fragments.values_mut() {
            visit_stream_node_cont_mut(fragment.node.as_mut().unwrap(), |node| {
                if let PbNodeBody::StreamScan(scan) = node.node_body.as_mut().unwrap()
                    && let StreamScanType::SnapshotBackfill
                    | StreamScanType::CrossDbSnapshotBackfill = scan.stream_scan_type()
                {
                    let Some(epoch) = snapshot_backfill_epochs.remove(&node.operator_id) else {
                        panic!("no snapshot epoch found for node {:?}", node)
                    };
                    scan.snapshot_backfill_epoch = Some(epoch);
                }
                true
            })
        }
    }

    /// Returns the fragment id where the streaming job node located.
    pub fn table_fragment_id(&self) -> FragmentId {
        Itertools::exactly_one(
            self.fragments
                .values()
                .filter(|b| b.job_id.is_some())
                .map(|b| b.fragment_id),
        )
        .expect(
            "require exactly 1 materialize/sink/cdc source node when creating the streaming job",
        )
    }

    /// Returns the fragment id where the table dml is received.
    pub fn dml_fragment_id(&self) -> Option<FragmentId> {
        self.fragments
            .values()
            .filter(|b| {
                FragmentTypeMask::from(b.fragment_type_mask).contains(FragmentTypeFlag::Dml)
            })
            .map(|b| b.fragment_id)
            .at_most_one()
            .expect("require at most 1 dml node when creating the streaming job")
    }

    /// Get the dependent streaming job ids of this job.
    pub fn dependent_table_ids(&self) -> &HashSet<TableId> {
        &self.dependent_table_ids
    }

    /// Get the parallelism of the job, if specified by the user.
    pub fn specified_parallelism(&self) -> Option<NonZeroUsize> {
        self.specified_parallelism
    }

    /// Get the backfill parallelism of the job, if specified by the user.
    pub fn specified_backfill_parallelism(&self) -> Option<NonZeroUsize> {
        self.specified_backfill_parallelism
    }

    /// Get the expected vnode count of the graph. See documentation of the field for more details.
    pub fn max_parallelism(&self) -> usize {
        self.max_parallelism
    }

    /// Get downstreams of a fragment.
    fn get_downstreams(
        &self,
        fragment_id: GlobalFragmentId,
    ) -> &HashMap<GlobalFragmentId, StreamFragmentEdge> {
        self.downstreams.get(&fragment_id).unwrap_or(&EMPTY_HASHMAP)
    }

    /// Get upstreams of a fragment.
    fn get_upstreams(
        &self,
        fragment_id: GlobalFragmentId,
    ) -> &HashMap<GlobalFragmentId, StreamFragmentEdge> {
        self.upstreams.get(&fragment_id).unwrap_or(&EMPTY_HASHMAP)
    }

    pub fn collect_snapshot_backfill_info(
        &self,
    ) -> MetaResult<(Option<SnapshotBackfillInfo>, SnapshotBackfillInfo)> {
        Self::collect_snapshot_backfill_info_impl(self.fragments.values().map(|fragment| {
            (
                fragment.node.as_ref().unwrap(),
                fragment.fragment_type_mask.into(),
            )
        }))
    }

    /// Returns `Ok((Some(``snapshot_backfill_info``), ``cross_db_snapshot_backfill_info``))`
    pub fn collect_snapshot_backfill_info_impl(
        fragments: impl IntoIterator<Item = (&PbStreamNode, FragmentTypeMask)>,
    ) -> MetaResult<(Option<SnapshotBackfillInfo>, SnapshotBackfillInfo)> {
        let mut prev_stream_scan: Option<(Option<SnapshotBackfillInfo>, StreamScanNode)> = None;
        let mut cross_db_info = SnapshotBackfillInfo {
            upstream_mv_table_id_to_backfill_epoch: Default::default(),
        };
        let mut result = Ok(());
        for (node, fragment_type_mask) in fragments {
            visit_stream_node_cont(node, |node| {
                if let Some(NodeBody::StreamScan(stream_scan)) = node.node_body.as_ref() {
                    let stream_scan_type = StreamScanType::try_from(stream_scan.stream_scan_type)
                        .expect("invalid stream_scan_type");
                    let is_snapshot_backfill = match stream_scan_type {
                        StreamScanType::SnapshotBackfill => {
                            assert!(
                                fragment_type_mask
                                    .contains(FragmentTypeFlag::SnapshotBackfillStreamScan)
                            );
                            true
                        }
                        StreamScanType::CrossDbSnapshotBackfill => {
                            assert!(
                                fragment_type_mask
                                    .contains(FragmentTypeFlag::CrossDbSnapshotBackfillStreamScan)
                            );
                            cross_db_info
                                .upstream_mv_table_id_to_backfill_epoch
                                .insert(stream_scan.table_id, stream_scan.snapshot_backfill_epoch);

                            return true;
                        }
                        _ => false,
                    };

                    match &mut prev_stream_scan {
                        Some((prev_snapshot_backfill_info, prev_stream_scan)) => {
                            match (prev_snapshot_backfill_info, is_snapshot_backfill) {
                                (Some(prev_snapshot_backfill_info), true) => {
                                    prev_snapshot_backfill_info
                                        .upstream_mv_table_id_to_backfill_epoch
                                        .insert(
                                            stream_scan.table_id,
                                            stream_scan.snapshot_backfill_epoch,
                                        );
                                    true
                                }
                                (None, false) => true,
                                (_, _) => {
                                    result = Err(anyhow!("must be either all snapshot_backfill or no snapshot_backfill. Curr: {stream_scan:?} Prev: {prev_stream_scan:?}").into());
                                    false
                                }
                            }
                        }
                        None => {
                            prev_stream_scan = Some((
                                if is_snapshot_backfill {
                                    Some(SnapshotBackfillInfo {
                                        upstream_mv_table_id_to_backfill_epoch: HashMap::from_iter(
                                            [(
                                                stream_scan.table_id,
                                                stream_scan.snapshot_backfill_epoch,
                                            )],
                                        ),
                                    })
                                } else {
                                    None
                                },
                                *stream_scan.clone(),
                            ));
                            true
                        }
                    }
                } else {
                    true
                }
            })
        }
        result.map(|_| {
            (
                prev_stream_scan
                    .map(|(snapshot_backfill_info, _)| snapshot_backfill_info)
                    .unwrap_or(None),
                cross_db_info,
            )
        })
    }

    /// Collect the mapping from table / `source_id` -> `fragment_id`
    pub fn collect_backfill_mapping(
        fragments: impl Iterator<Item = (FragmentId, FragmentTypeMask, &PbStreamNode)>,
    ) -> HashMap<RelationId, Vec<FragmentId>> {
        let mut mapping = HashMap::new();
        for (fragment_id, fragment_type_mask, node) in fragments {
            let has_some_scan = fragment_type_mask
                .contains_any([FragmentTypeFlag::StreamScan, FragmentTypeFlag::SourceScan]);
            if has_some_scan {
                visit_stream_node_cont(node, |node| {
                    match node.node_body.as_ref() {
                        Some(NodeBody::StreamScan(stream_scan)) => {
                            let table_id = stream_scan.table_id;
                            let fragments: &mut Vec<_> =
                                mapping.entry(table_id.as_relation_id()).or_default();
                            fragments.push(fragment_id);
                            // each fragment should have only 1 scan node.
                            false
                        }
                        Some(NodeBody::SourceBackfill(source_backfill)) => {
                            let source_id = source_backfill.upstream_source_id;
                            let fragments: &mut Vec<_> =
                                mapping.entry(source_id.as_relation_id()).or_default();
                            fragments.push(fragment_id);
                            // each fragment should have only 1 scan node.
                            false
                        }
                        _ => true,
                    }
                })
            }
        }
        mapping
    }

    /// Initially the mapping that comes from frontend is between `table_ids`.
    /// We should remap it to fragment level, since we track progress by actor, and we can get
    /// a fragment <-> actor mapping
    pub fn create_fragment_backfill_ordering(&self) -> UserDefinedFragmentBackfillOrder {
        let mapping =
            Self::collect_backfill_mapping(self.fragments.iter().map(|(fragment_id, fragment)| {
                (
                    fragment_id.as_global_id(),
                    fragment.fragment_type_mask.into(),
                    fragment.node.as_ref().expect("should exist node"),
                )
            }));
        let mut fragment_ordering: HashMap<FragmentId, Vec<FragmentId>> = HashMap::new();

        // 1. Add backfill dependencies
        for (rel_id, downstream_rel_ids) in &self.backfill_order.order {
            let fragment_ids = mapping.get(rel_id).unwrap();
            for fragment_id in fragment_ids {
                let downstream_fragment_ids = downstream_rel_ids
                    .data
                    .iter()
                    .flat_map(|&downstream_rel_id| mapping.get(&downstream_rel_id).unwrap().iter())
                    .copied()
                    .collect();
                fragment_ordering.insert(*fragment_id, downstream_fragment_ids);
            }
        }

        UserDefinedFragmentBackfillOrder {
            inner: fragment_ordering,
        }
    }

    pub fn extend_fragment_backfill_ordering_with_locality_backfill<
        'a,
        FI: Iterator<Item = (FragmentId, FragmentTypeMask, &'a PbStreamNode)> + 'a,
    >(
        fragment_ordering: UserDefinedFragmentBackfillOrder,
        fragment_downstreams: &FragmentDownstreamRelation,
        get_fragments: impl Fn() -> FI,
    ) -> ExtendedFragmentBackfillOrder {
        let mut fragment_ordering = fragment_ordering.inner;
        let mapping = Self::collect_backfill_mapping(get_fragments());
        // If no backfill order is specified, we still need to ensure that all backfill fragments
        // run before LocalityProvider fragments.
        if fragment_ordering.is_empty() {
            for value in mapping.values() {
                for &fragment_id in value {
                    fragment_ordering.entry(fragment_id).or_default();
                }
            }
        }

        // 2. Add dependencies: all backfill fragments should run before LocalityProvider fragments
        let locality_provider_dependencies = Self::find_locality_provider_dependencies(
            get_fragments().map(|(fragment_id, _, node)| (fragment_id, node)),
            fragment_downstreams,
        );

        let backfill_fragments: HashSet<FragmentId> = mapping.values().flatten().copied().collect();

        // Calculate LocalityProvider root fragments (zero indegree)
        // Root fragments are those that appear as keys but never appear as downstream dependencies
        let all_locality_provider_fragments: HashSet<FragmentId> =
            locality_provider_dependencies.keys().copied().collect();
        let downstream_locality_provider_fragments: HashSet<FragmentId> =
            locality_provider_dependencies
                .values()
                .flatten()
                .copied()
                .collect();
        let locality_provider_root_fragments: Vec<FragmentId> = all_locality_provider_fragments
            .difference(&downstream_locality_provider_fragments)
            .copied()
            .collect();

        // For each backfill fragment, add only the root LocalityProvider fragments as dependents
        // This ensures backfill completes before any LocalityProvider starts, while minimizing dependencies
        for &backfill_fragment_id in &backfill_fragments {
            fragment_ordering
                .entry(backfill_fragment_id)
                .or_default()
                .extend(locality_provider_root_fragments.iter().copied());
        }

        // 3. Add LocalityProvider internal dependencies
        for (fragment_id, downstream_fragments) in locality_provider_dependencies {
            fragment_ordering
                .entry(fragment_id)
                .or_default()
                .extend(downstream_fragments);
        }

        // Deduplicate downstream entries per fragment; overlaps are common when the same fragment
        // is reached via multiple paths (e.g., with StreamShare) and would otherwise appear
        // multiple times.
        for downstream in fragment_ordering.values_mut() {
            let mut seen = HashSet::new();
            downstream.retain(|id| seen.insert(*id));
        }

        ExtendedFragmentBackfillOrder {
            inner: fragment_ordering,
        }
    }

    pub fn find_locality_provider_fragment_state_table_mapping(
        &self,
    ) -> HashMap<FragmentId, Vec<TableId>> {
        let mut mapping: HashMap<FragmentId, Vec<TableId>> = HashMap::new();

        for (fragment_id, fragment) in &self.fragments {
            let fragment_id = fragment_id.as_global_id();

            // Check if this fragment contains a LocalityProvider node
            if let Some(node) = fragment.node.as_ref() {
                let mut state_table_ids = Vec::new();

                visit_stream_node_cont(node, |stream_node| {
                    if let Some(NodeBody::LocalityProvider(locality_provider)) =
                        stream_node.node_body.as_ref()
                    {
                        // Collect state table ID (except the progress table)
                        let state_table_id = locality_provider
                            .state_table
                            .as_ref()
                            .expect("must have state table")
                            .id;
                        state_table_ids.push(state_table_id);
                        false // Stop visiting once we find a LocalityProvider
                    } else {
                        true // Continue visiting
                    }
                });

                if !state_table_ids.is_empty() {
                    mapping.insert(fragment_id, state_table_ids);
                }
            }
        }

        mapping
    }

    /// Find dependency relationships among fragments containing `LocalityProvider` nodes.
    /// Returns a mapping where each fragment ID maps to a list of fragment IDs that should be processed after it.
    /// Following the same semantics as `FragmentBackfillOrder`:
    /// `G[10] -> [1, 2, 11]` means `LocalityProvider` in fragment 10 should be processed
    /// before `LocalityProviders` in fragments 1, 2, and 11.
    ///
    /// This method assumes each fragment contains at most one `LocalityProvider` node.
    pub fn find_locality_provider_dependencies<'a>(
        fragments_nodes: impl Iterator<Item = (FragmentId, &'a PbStreamNode)>,
        fragment_downstreams: &FragmentDownstreamRelation,
    ) -> HashMap<FragmentId, Vec<FragmentId>> {
        let mut locality_provider_fragments = HashSet::new();
        let mut dependencies: HashMap<FragmentId, Vec<FragmentId>> = HashMap::new();

        // First, identify all fragments that contain LocalityProvider nodes
        for (fragment_id, node) in fragments_nodes {
            let has_locality_provider = Self::fragment_has_locality_provider(node);

            if has_locality_provider {
                locality_provider_fragments.insert(fragment_id);
                dependencies.entry(fragment_id).or_default();
            }
        }

        // Build dependency relationships between LocalityProvider fragments
        // For each LocalityProvider fragment, find all downstream LocalityProvider fragments
        // The upstream fragment should be processed before the downstream fragments
        for &provider_fragment_id in &locality_provider_fragments {
            // Find all fragments downstream from this LocalityProvider fragment
            let mut visited = HashSet::new();
            let mut downstream_locality_providers = Vec::new();

            Self::collect_downstream_locality_providers(
                provider_fragment_id,
                &locality_provider_fragments,
                fragment_downstreams,
                &mut visited,
                &mut downstream_locality_providers,
            );

            // This fragment should be processed before all its downstream LocalityProvider fragments
            dependencies
                .entry(provider_fragment_id)
                .or_default()
                .extend(downstream_locality_providers);
        }

        dependencies
    }

    fn fragment_has_locality_provider(node: &PbStreamNode) -> bool {
        let mut has_locality_provider = false;

        {
            visit_stream_node_cont(node, |stream_node| {
                if let Some(NodeBody::LocalityProvider(_)) = stream_node.node_body.as_ref() {
                    has_locality_provider = true;
                    false // Stop visiting once we find a LocalityProvider
                } else {
                    true // Continue visiting
                }
            });
        }

        has_locality_provider
    }

    /// Recursively collect downstream `LocalityProvider` fragments
    fn collect_downstream_locality_providers(
        current_fragment_id: FragmentId,
        locality_provider_fragments: &HashSet<FragmentId>,
        fragment_downstreams: &FragmentDownstreamRelation,
        visited: &mut HashSet<FragmentId>,
        downstream_providers: &mut Vec<FragmentId>,
    ) {
        if visited.contains(&current_fragment_id) {
            return;
        }
        visited.insert(current_fragment_id);

        // Check all downstream fragments
        for downstream_fragment_id in fragment_downstreams
            .get(&current_fragment_id)
            .into_iter()
            .flat_map(|downstreams| {
                downstreams
                    .iter()
                    .map(|downstream| downstream.downstream_fragment_id)
            })
        {
            // If the downstream fragment is a LocalityProvider, add it to results
            if locality_provider_fragments.contains(&downstream_fragment_id) {
                downstream_providers.push(downstream_fragment_id);
            }

            // Recursively check further downstream
            Self::collect_downstream_locality_providers(
                downstream_fragment_id,
                locality_provider_fragments,
                fragment_downstreams,
                visited,
                downstream_providers,
            );
        }
    }
}

/// Fill snapshot epoch for `StreamScanNode` of `SnapshotBackfill`.
/// Return `true` when has change applied.
pub fn fill_snapshot_backfill_epoch(
    node: &mut StreamNode,
    snapshot_backfill_info: Option<&SnapshotBackfillInfo>,
    cross_db_snapshot_backfill_info: &SnapshotBackfillInfo,
) -> MetaResult<bool> {
    let mut result = Ok(());
    let mut applied = false;
    visit_stream_node_cont_mut(node, |node| {
        if let Some(NodeBody::StreamScan(stream_scan)) = node.node_body.as_mut()
            && (stream_scan.stream_scan_type == StreamScanType::SnapshotBackfill as i32
                || stream_scan.stream_scan_type == StreamScanType::CrossDbSnapshotBackfill as i32)
        {
            result = try {
                let table_id = stream_scan.table_id;
                let snapshot_epoch = cross_db_snapshot_backfill_info
                    .upstream_mv_table_id_to_backfill_epoch
                    .get(&table_id)
                    .or_else(|| {
                        snapshot_backfill_info.and_then(|snapshot_backfill_info| {
                            snapshot_backfill_info
                                .upstream_mv_table_id_to_backfill_epoch
                                .get(&table_id)
                        })
                    })
                    .ok_or_else(|| anyhow!("upstream table id not covered: {}", table_id))?
                    .ok_or_else(|| anyhow!("upstream table id not set: {}", table_id))?;
                if let Some(prev_snapshot_epoch) =
                    stream_scan.snapshot_backfill_epoch.replace(snapshot_epoch)
                {
                    Err(anyhow!(
                        "snapshot backfill epoch set again: {} {} {}",
                        table_id,
                        prev_snapshot_epoch,
                        snapshot_epoch
                    ))?;
                }
                applied = true;
            };
            result.is_ok()
        } else {
            true
        }
    });
    result.map_err(MetaError::from).map(|_| applied)
}

static EMPTY_HASHMAP: LazyLock<HashMap<GlobalFragmentId, StreamFragmentEdge>> =
    LazyLock::new(HashMap::new);

/// A fragment that is either being built or already exists. Used for generalize the logic of
/// [`crate::stream::ActorGraphBuilder`].
#[derive(Debug, Clone, EnumAsInner)]
pub(super) enum EitherFragment {
    /// An internal fragment that is being built for the current streaming job.
    Building(BuildingFragment),

    /// An existing fragment that is external but connected to the fragments being built.
    Existing,
}

/// A wrapper of [`StreamFragmentGraph`] that contains the additional information of pre-existing
/// fragments, which are connected to the graph's top-most or bottom-most fragments.
///
/// For example,
/// - if we're going to build a mview on an existing mview, the upstream fragment containing the
///   `Materialize` node will be included in this structure.
/// - if we're going to replace the plan of a table with downstream mviews, the downstream fragments
///   containing the `StreamScan` nodes will be included in this structure.
#[derive(Debug)]
pub struct CompleteStreamFragmentGraph {
    /// The fragment graph of the streaming job being built.
    building_graph: StreamFragmentGraph,

    /// The required information of existing fragments.
    existing_fragments: HashMap<GlobalFragmentId, Fragment>,

    /// Extra edges between existing fragments and the building fragments.
    extra_downstreams: HashMap<GlobalFragmentId, HashMap<GlobalFragmentId, StreamFragmentEdge>>,

    /// Extra edges between existing fragments and the building fragments.
    extra_upstreams: HashMap<GlobalFragmentId, HashMap<GlobalFragmentId, StreamFragmentEdge>>,
}

pub struct FragmentGraphUpstreamContext {
    /// Root fragment is the root of upstream stream graph, which can be a
    /// mview fragment or source fragment for cdc source job
    pub upstream_root_fragments: HashMap<JobId, Fragment>,
}

pub struct FragmentGraphDownstreamContext {
    pub original_root_fragment_id: FragmentId,
    pub downstream_fragments: Vec<(DispatcherType, Fragment)>,
}

impl CompleteStreamFragmentGraph {
    /// Create a new [`CompleteStreamFragmentGraph`] with empty existing fragments, i.e., there's no
    /// upstream mviews.
    #[cfg(test)]
    pub fn for_test(graph: StreamFragmentGraph) -> Self {
        Self {
            building_graph: graph,
            existing_fragments: Default::default(),
            extra_downstreams: Default::default(),
            extra_upstreams: Default::default(),
        }
    }

    /// Create a new [`CompleteStreamFragmentGraph`] for newly created job (which has no downstreams).
    /// e.g., MV on MV and CDC/Source Table with the upstream existing
    /// `Materialize` or `Source` fragments.
    pub fn with_upstreams(
        graph: StreamFragmentGraph,
        upstream_context: FragmentGraphUpstreamContext,
        job_type: StreamingJobType,
    ) -> MetaResult<Self> {
        Self::build_helper(graph, Some(upstream_context), None, job_type)
    }

    /// Create a new [`CompleteStreamFragmentGraph`] for replacing an existing table/source,
    /// with the downstream existing `StreamScan`/`StreamSourceScan` fragments.
    pub fn with_downstreams(
        graph: StreamFragmentGraph,
        downstream_context: FragmentGraphDownstreamContext,
        job_type: StreamingJobType,
    ) -> MetaResult<Self> {
        Self::build_helper(graph, None, Some(downstream_context), job_type)
    }

    /// For replacing an existing table based on shared cdc source, which has both upstreams and downstreams.
    pub fn with_upstreams_and_downstreams(
        graph: StreamFragmentGraph,
        upstream_context: FragmentGraphUpstreamContext,
        downstream_context: FragmentGraphDownstreamContext,
        job_type: StreamingJobType,
    ) -> MetaResult<Self> {
        Self::build_helper(
            graph,
            Some(upstream_context),
            Some(downstream_context),
            job_type,
        )
    }

    /// The core logic of building a [`CompleteStreamFragmentGraph`], i.e., adding extra upstream/downstream fragments.
    fn build_helper(
        mut graph: StreamFragmentGraph,
        upstream_ctx: Option<FragmentGraphUpstreamContext>,
        downstream_ctx: Option<FragmentGraphDownstreamContext>,
        job_type: StreamingJobType,
    ) -> MetaResult<Self> {
        let mut extra_downstreams = HashMap::new();
        let mut extra_upstreams = HashMap::new();
        let mut existing_fragments = HashMap::new();

        if let Some(FragmentGraphUpstreamContext {
            upstream_root_fragments,
        }) = upstream_ctx
        {
            for (&id, fragment) in &mut graph.fragments {
                let uses_shuffled_backfill = fragment.has_shuffled_backfill();

                for (&upstream_job_id, required_columns) in &fragment.upstream_job_columns {
                    let upstream_fragment = upstream_root_fragments
                        .get(&upstream_job_id)
                        .context("upstream fragment not found")?;
                    let upstream_root_fragment_id =
                        GlobalFragmentId::new(upstream_fragment.fragment_id);

                    let edge = if fragment.fragment_type_mask & FragmentTypeFlag::CdcFilter as u32
                        != 0
                    {
                        tracing::debug!(
                            ?upstream_root_fragment_id,
                            ?required_columns,
                            identity = ?fragment.inner.get_node().unwrap().get_identity(),
                            current_frag_id=?id,
                            "CdcFilter with upstream source fragment"
                        );

                        StreamFragmentEdge {
                            id: EdgeId::UpstreamExternal {
                                upstream_job_id,
                                downstream_fragment_id: id,
                            },
                            // A `CdcFilter` always consumes the complete raw CDC source schema,
                            // regardless of whether the downstream job is a table or an MV.
                            dispatch_strategy: DispatchStrategy {
                                r#type: DispatcherType::NoShuffle as _,
                                dist_key_indices: vec![], // not used for `NoShuffle`
                                output_mapping: DispatchOutputMapping::identical(
                                    CDC_SOURCE_COLUMN_NUM as _,
                                )
                                .into(),
                            },
                        }
                    } else {
                        match job_type {
                            // handle MV on MV/Source
                            StreamingJobType::MaterializedView
                            | StreamingJobType::Sink
                            | StreamingJobType::Index => {
                                // Build the extra edges between the upstream `Materialize` and
                                // the downstream `StreamScan` of the new job.
                                if upstream_fragment
                                    .fragment_type_mask
                                    .contains(FragmentTypeFlag::Mview)
                                {
                                    // Resolve the required output columns from the upstream materialized view.
                                    let (dist_key_indices, output_mapping) = {
                                        let mview_node = upstream_fragment
                                            .nodes
                                            .get_node_body()
                                            .unwrap()
                                            .as_materialize()
                                            .unwrap();
                                        let all_columns = mview_node.column_descs();
                                        let dist_key_indices = mview_node.dist_key_indices();
                                        let output_mapping = gen_output_mapping(
                                        required_columns,
                                        &all_columns,
                                    )
                                    .context(
                                        "BUG: column not found in the upstream materialized view",
                                    )?;
                                        (dist_key_indices, output_mapping)
                                    };
                                    let dispatch_strategy = mv_on_mv_dispatch_strategy(
                                        uses_shuffled_backfill,
                                        dist_key_indices,
                                        output_mapping,
                                    );

                                    StreamFragmentEdge {
                                        id: EdgeId::UpstreamExternal {
                                            upstream_job_id,
                                            downstream_fragment_id: id,
                                        },
                                        dispatch_strategy,
                                    }
                                }
                                // Build the extra edges between the upstream `Source` and
                                // the downstream `SourceBackfill` of the new job.
                                else if upstream_fragment
                                    .fragment_type_mask
                                    .contains(FragmentTypeFlag::Source)
                                {
                                    let output_mapping = {
                                        let source_node = upstream_fragment
                                            .nodes
                                            .get_node_body()
                                            .unwrap()
                                            .as_source()
                                            .unwrap();

                                        let all_columns = source_node.column_descs().unwrap();
                                        gen_output_mapping(required_columns, &all_columns).context(
                                            "BUG: column not found in the upstream source node",
                                        )?
                                    };

                                    StreamFragmentEdge {
                                        id: EdgeId::UpstreamExternal {
                                            upstream_job_id,
                                            downstream_fragment_id: id,
                                        },
                                        // We always use `NoShuffle` for the exchange between the upstream
                                        // `Source` and the downstream `StreamScan` of the new MV.
                                        dispatch_strategy: DispatchStrategy {
                                            r#type: DispatcherType::NoShuffle as _,
                                            dist_key_indices: vec![], // not used for `NoShuffle`
                                            output_mapping: Some(output_mapping),
                                        },
                                    }
                                } else {
                                    bail!(
                                        "the upstream fragment should be a MView or Source, got fragment type: {:b}",
                                        upstream_fragment.fragment_type_mask
                                    )
                                }
                            }
                            StreamingJobType::Source | StreamingJobType::Table(_) => {
                                bail!(
                                    "the streaming job shouldn't have an upstream fragment, job_type: {:?}",
                                    job_type
                                )
                            }
                        }
                    };

                    // put the edge into the extra edges
                    extra_downstreams
                        .entry(upstream_root_fragment_id)
                        .or_insert_with(HashMap::new)
                        .try_insert(id, edge.clone())
                        .unwrap();
                    extra_upstreams
                        .entry(id)
                        .or_insert_with(HashMap::new)
                        .try_insert(upstream_root_fragment_id, edge)
                        .unwrap();
                }
            }

            existing_fragments.extend(
                upstream_root_fragments
                    .into_values()
                    .map(|f| (GlobalFragmentId::new(f.fragment_id), f)),
            );
        }

        if let Some(FragmentGraphDownstreamContext {
            original_root_fragment_id,
            downstream_fragments,
        }) = downstream_ctx
        {
            let original_table_fragment_id = GlobalFragmentId::new(original_root_fragment_id);
            let table_fragment_id = GlobalFragmentId::new(graph.table_fragment_id());

            // Build the extra edges between the `Materialize` and the downstream `StreamScan` of the
            // existing materialized views.
            for (dispatcher_type, fragment) in &downstream_fragments {
                let id = GlobalFragmentId::new(fragment.fragment_id);

                // Similar to `extract_upstream_columns_except_cross_db_backfill`.
                let output_columns = {
                    let mut res = None;

                    stream_graph_visitor::visit_stream_node_body(&fragment.nodes, |node_body| {
                        let columns = match node_body {
                            NodeBody::StreamScan(stream_scan) => stream_scan.upstream_columns(),
                            NodeBody::SourceBackfill(source_backfill) => {
                                // FIXME: only pass required columns instead of all columns here
                                source_backfill.column_descs()
                            }
                            _ => return,
                        };
                        res = Some(columns);
                    });

                    res.context("failed to locate downstream scan")?
                };

                let table_fragment = graph.fragments.get(&table_fragment_id).unwrap();
                let nodes = table_fragment.node.as_ref().unwrap();

                let (dist_key_indices, output_mapping) = match job_type {
                    StreamingJobType::Table(_) | StreamingJobType::MaterializedView => {
                        let mview_node = nodes.get_node_body().unwrap().as_materialize().unwrap();
                        let all_columns = mview_node.column_descs();
                        let dist_key_indices = mview_node.dist_key_indices();
                        let output_mapping = gen_output_mapping(&output_columns, &all_columns)
                            .ok_or_else(|| {
                                MetaError::invalid_parameter(
                                    "unable to drop the column due to \
                                     being referenced by downstream materialized views or sinks",
                                )
                            })?;
                        (dist_key_indices, output_mapping)
                    }

                    StreamingJobType::Source => {
                        let source_node = nodes.get_node_body().unwrap().as_source().unwrap();
                        let all_columns = source_node.column_descs().unwrap();
                        let output_mapping = gen_output_mapping(&output_columns, &all_columns)
                            .ok_or_else(|| {
                                MetaError::invalid_parameter(
                                    "unable to drop the column due to \
                                     being referenced by downstream materialized views or sinks",
                                )
                            })?;
                        assert_eq!(*dispatcher_type, DispatcherType::NoShuffle);
                        (
                            vec![], // not used for `NoShuffle`
                            output_mapping,
                        )
                    }

                    _ => bail!("unsupported job type for replacement: {job_type:?}"),
                };

                let edge = StreamFragmentEdge {
                    id: EdgeId::DownstreamExternal(DownstreamExternalEdgeId {
                        original_upstream_fragment_id: original_table_fragment_id,
                        downstream_fragment_id: id,
                    }),
                    dispatch_strategy: DispatchStrategy {
                        r#type: *dispatcher_type as i32,
                        output_mapping: Some(output_mapping),
                        dist_key_indices,
                    },
                };

                extra_downstreams
                    .entry(table_fragment_id)
                    .or_insert_with(HashMap::new)
                    .try_insert(id, edge.clone())
                    .unwrap();
                extra_upstreams
                    .entry(id)
                    .or_insert_with(HashMap::new)
                    .try_insert(table_fragment_id, edge)
                    .unwrap();
            }

            existing_fragments.extend(
                downstream_fragments
                    .into_iter()
                    .map(|(_, f)| (GlobalFragmentId::new(f.fragment_id), f)),
            );
        }

        Ok(Self {
            building_graph: graph,
            existing_fragments,
            extra_downstreams,
            extra_upstreams,
        })
    }
}

/// Generate the `output_mapping` for [`DispatchStrategy`] from given columns.
fn gen_output_mapping(
    required_columns: &[PbColumnDesc],
    upstream_columns: &[PbColumnDesc],
) -> Option<DispatchOutputMapping> {
    let len = required_columns.len();
    let mut indices = vec![0; len];
    let mut types = None;

    for (i, r) in required_columns.iter().enumerate() {
        let (ui, u) = upstream_columns
            .iter()
            .find_position(|&u| u.column_id == r.column_id)?;
        indices[i] = ui as u32;

        // Only if we encounter type change (`ALTER TABLE ALTER COLUMN TYPE`) will we generate a
        // non-empty `types`.
        if u.column_type != r.column_type {
            types.get_or_insert_with(|| vec![TypePair::default(); len])[i] = TypePair {
                upstream: u.column_type.clone(),
                downstream: r.column_type.clone(),
            };
        }
    }

    // If there's no type change, indicate it by empty `types`.
    let types = types.unwrap_or(Vec::new());

    Some(DispatchOutputMapping { indices, types })
}

fn mv_on_mv_dispatch_strategy(
    uses_shuffled_backfill: bool,
    dist_key_indices: Vec<u32>,
    output_mapping: DispatchOutputMapping,
) -> DispatchStrategy {
    if uses_shuffled_backfill {
        if !dist_key_indices.is_empty() {
            DispatchStrategy {
                r#type: DispatcherType::Hash as _,
                dist_key_indices,
                output_mapping: Some(output_mapping),
            }
        } else {
            DispatchStrategy {
                r#type: DispatcherType::Simple as _,
                dist_key_indices: vec![], // empty for Simple
                output_mapping: Some(output_mapping),
            }
        }
    } else {
        DispatchStrategy {
            r#type: DispatcherType::NoShuffle as _,
            dist_key_indices: vec![], // not used for `NoShuffle`
            output_mapping: Some(output_mapping),
        }
    }
}

impl CompleteStreamFragmentGraph {
    /// Returns **all** fragment IDs in the complete graph, including the ones that are not in the
    /// building graph.
    pub(super) fn all_fragment_ids(&self) -> impl Iterator<Item = GlobalFragmentId> + '_ {
        self.building_graph
            .fragments
            .keys()
            .chain(self.existing_fragments.keys())
            .copied()
    }

    /// Returns an iterator of **all** edges in the complete graph, including the external edges.
    pub(super) fn all_edges(
        &self,
    ) -> impl Iterator<Item = (GlobalFragmentId, GlobalFragmentId, &StreamFragmentEdge)> + '_ {
        self.building_graph
            .downstreams
            .iter()
            .chain(self.extra_downstreams.iter())
            .flat_map(|(&from, tos)| tos.iter().map(move |(&to, edge)| (from, to, edge)))
    }

    /// Returns the distribution of the existing fragments.
    pub(super) fn existing_distribution(&self) -> HashMap<GlobalFragmentId, Distribution> {
        self.existing_fragments
            .iter()
            .map(|(&id, f)| (id, Distribution::from_fragment(f)))
            .collect()
    }

    /// Generate topological order of **all** fragments in this graph, including the ones that are
    /// not in the building graph. Returns error if the graph is not a DAG and topological sort can
    /// not be done.
    ///
    /// For MV on MV, the first fragment popped out from the heap will be the top-most node, or the
    /// `Sink` / `Materialize` in stream graph.
    pub(super) fn topo_order(&self) -> MetaResult<Vec<GlobalFragmentId>> {
        let mut topo = Vec::new();
        let mut downstream_cnts = HashMap::new();

        // Iterate all fragments.
        for fragment_id in self.all_fragment_ids() {
            // Count how many downstreams we have for a given fragment.
            let downstream_cnt = self.get_downstreams(fragment_id).count();
            if downstream_cnt == 0 {
                topo.push(fragment_id);
            } else {
                downstream_cnts.insert(fragment_id, downstream_cnt);
            }
        }

        let mut i = 0;
        while let Some(&fragment_id) = topo.get(i) {
            i += 1;
            // Find if we can process more fragments.
            for (upstream_job_id, _) in self.get_upstreams(fragment_id) {
                let downstream_cnt = downstream_cnts.get_mut(&upstream_job_id).unwrap();
                *downstream_cnt -= 1;
                if *downstream_cnt == 0 {
                    downstream_cnts.remove(&upstream_job_id);
                    topo.push(upstream_job_id);
                }
            }
        }

        if !downstream_cnts.is_empty() {
            // There are fragments that are not processed yet.
            bail!("graph is not a DAG");
        }

        Ok(topo)
    }

    /// Seal a [`BuildingFragment`] from the graph into a [`Fragment`], which will be further used
    /// to build actors on the compute nodes and persist into meta store.
    pub(super) fn seal_fragment(
        &self,
        id: GlobalFragmentId,
        distribution: Distribution,
        stream_node: StreamNode,
    ) -> Fragment {
        let building_fragment = self.get_fragment(id).into_building().unwrap();
        let internal_tables = building_fragment.extract_internal_tables();
        let BuildingFragment {
            inner,
            job_id,
            upstream_job_columns: _,
        } = building_fragment;

        let distribution_type = distribution.to_distribution_type();
        let vnode_count = distribution.vnode_count();

        let materialized_fragment_id =
            if FragmentTypeMask::from(inner.fragment_type_mask).contains(FragmentTypeFlag::Mview) {
                job_id.map(JobId::as_mv_table_id)
            } else {
                None
            };

        let vector_index_fragment_id =
            if inner.fragment_type_mask & FragmentTypeFlag::VectorIndexWrite as u32 != 0 {
                job_id.map(JobId::as_mv_table_id)
            } else {
                None
            };

        let state_table_ids = internal_tables
            .iter()
            .map(|t| t.id)
            .chain(materialized_fragment_id)
            .chain(vector_index_fragment_id)
            .collect();

        Fragment {
            fragment_id: inner.fragment_id,
            fragment_type_mask: inner.fragment_type_mask.into(),
            distribution_type,
            state_table_ids,
            maybe_vnode_count: VnodeCount::set(vnode_count).to_protobuf(),
            nodes: stream_node,
        }
    }

    /// Get a fragment from the complete graph, which can be either a building fragment or an
    /// existing fragment.
    pub(super) fn get_fragment(&self, fragment_id: GlobalFragmentId) -> EitherFragment {
        if self.existing_fragments.contains_key(&fragment_id) {
            EitherFragment::Existing
        } else {
            EitherFragment::Building(
                self.building_graph
                    .fragments
                    .get(&fragment_id)
                    .unwrap()
                    .clone(),
            )
        }
    }

    /// Get **all** downstreams of a fragment, including the ones that are not in the building
    /// graph.
    pub(super) fn get_downstreams(
        &self,
        fragment_id: GlobalFragmentId,
    ) -> impl Iterator<Item = (GlobalFragmentId, &StreamFragmentEdge)> {
        self.building_graph
            .get_downstreams(fragment_id)
            .iter()
            .chain(
                self.extra_downstreams
                    .get(&fragment_id)
                    .into_iter()
                    .flatten(),
            )
            .map(|(&id, edge)| (id, edge))
    }

    /// Get **all** upstreams of a fragment, including the ones that are not in the building
    /// graph.
    pub(super) fn get_upstreams(
        &self,
        fragment_id: GlobalFragmentId,
    ) -> impl Iterator<Item = (GlobalFragmentId, &StreamFragmentEdge)> {
        self.building_graph
            .get_upstreams(fragment_id)
            .iter()
            .chain(self.extra_upstreams.get(&fragment_id).into_iter().flatten())
            .map(|(&id, edge)| (id, edge))
    }

    /// Returns all building fragments in the graph.
    pub(super) fn building_fragments(&self) -> &HashMap<GlobalFragmentId, BuildingFragment> {
        &self.building_graph.fragments
    }

    /// Returns all building fragments in the graph, mutable.
    pub(super) fn building_fragments_mut(
        &mut self,
    ) -> &mut HashMap<GlobalFragmentId, BuildingFragment> {
        &mut self.building_graph.fragments
    }

    /// Get the expected vnode count of the building graph. See documentation of the field for more details.
    pub(super) fn max_parallelism(&self) -> usize {
        self.building_graph.max_parallelism()
    }
}

/// Pairs new and old internal tables of the same kind in visit order. Returns the pairs from new to
/// old, and the old tables left unmatched.
fn match_internal_tables_by_kind(
    new_tables: Vec<(String, TableId)>,
    old_tables: Vec<(String, TableId)>,
) -> MetaResult<(HashMap<TableId, TableId>, Vec<TableId>)> {
    let mut old_by_kind: HashMap<String, VecDeque<TableId>> = HashMap::new();
    for (kind, table_id) in old_tables {
        old_by_kind.entry(kind).or_default().push_back(table_id);
    }

    let mut matches = HashMap::new();
    for (kind, table_id) in new_tables {
        let Some(old_table_id) = old_by_kind.get_mut(&kind).and_then(VecDeque::pop_front) else {
            bail!("no internal table of {kind} in the original job to take over");
        };
        matches.insert(table_id, old_table_id);
    }

    let unmatched = old_by_kind.into_values().flatten().sorted().collect();
    Ok((matches, unmatched))
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::{ColumnDesc, ColumnId};
    use risingwave_common::types::DataType;
    use risingwave_pb::catalog::SinkType as PbSinkType;
    use risingwave_pb::meta::table_fragments::fragment::PbFragmentDistributionType;
    use risingwave_pb::plan_common::StorageTableDesc;
    use risingwave_pb::stream_plan::{
        BatchPlanNode, MergeNode, ProjectNode, SinkDesc, SinkLogStoreType, SinkNode, StreamNode,
        StreamScanNode, StreamScanType,
    };

    use super::*;

    fn make_column(name: &str, id: i32, data_type: DataType) -> ColumnCatalog {
        ColumnCatalog::visible(ColumnDesc::named(name, ColumnId::new(id), data_type))
    }

    fn make_field(table_name: &str, column: &ColumnCatalog) -> risingwave_pb::plan_common::Field {
        Field::new(
            format!("{}.{}", table_name, column.column_desc.name),
            column.data_type().clone(),
        )
        .to_prost()
    }

    fn make_input_ref(index: u32, data_type: &DataType) -> PbExprNode {
        PbExprNode {
            function_type: expr_node::Type::Unspecified as i32,
            return_type: Some(data_type.to_protobuf()),
            rex_node: Some(expr_node::RexNode::InputRef(index)),
        }
    }

    fn make_stream_scan_node(
        table_name: &str,
        table_id: u32,
        columns: &[ColumnCatalog],
    ) -> StreamNode {
        let merge_node = StreamNode {
            node_body: Some(NodeBody::Merge(Box::new(MergeNode {
                upstream_fragment_id: 0.into(),
                ..Default::default()
            }))),
            fields: columns
                .iter()
                .map(|col| make_field(table_name, col))
                .collect(),
            ..Default::default()
        };
        let batch_plan_node = StreamNode {
            node_body: Some(NodeBody::BatchPlan(Box::new(BatchPlanNode {
                ..Default::default()
            }))),
            ..Default::default()
        };
        let stream_scan_node = StreamScanNode {
            table_id: table_id.into(),
            upstream_column_ids: columns.iter().map(|c| c.column_id().get_id()).collect(),
            output_indices: (0..columns.len()).map(|i| i as u32).collect(),
            stream_scan_type: StreamScanType::ArrangementBackfill as i32,
            table_desc: Some(StorageTableDesc {
                table_id: table_id.into(),
                columns: columns
                    .iter()
                    .map(|col| col.column_desc.to_protobuf())
                    .collect(),
                value_indices: (0..columns.len()).map(|i| i as u32).collect(),
                versioned: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        StreamNode {
            node_body: Some(NodeBody::StreamScan(Box::new(stream_scan_node))),
            fields: columns
                .iter()
                .map(|col| make_field(table_name, col))
                .collect(),
            input: vec![merge_node, batch_plan_node],
            ..Default::default()
        }
    }

    fn make_project_node(
        table_name: &str,
        columns: &[ColumnCatalog],
        input: StreamNode,
    ) -> StreamNode {
        let select_list = columns
            .iter()
            .enumerate()
            .map(|(i, col)| make_input_ref(i as u32, col.data_type()))
            .collect();
        StreamNode {
            node_body: Some(NodeBody::Project(Box::new(ProjectNode {
                select_list,
                ..Default::default()
            }))),
            fields: columns
                .iter()
                .map(|col| make_field(table_name, col))
                .collect(),
            input: vec![input],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_rewrite_refresh_schema_sink_fragment_with_project() {
        let env = MetaSrvEnv::for_test().await;
        let id_gen_manager = env.id_gen_manager().as_ref();

        let table_name = "t";
        let columns = vec![
            make_column("a", 1, DataType::Int64),
            make_column("b", 2, DataType::Int64),
        ];
        let new_column = make_column("c", 3, DataType::Varchar);

        let mut upstream_columns = columns.clone();
        upstream_columns.push(new_column.clone());
        let upstream_table = PbTable {
            name: table_name.to_owned(),
            columns: upstream_columns
                .iter()
                .map(|col| col.to_protobuf())
                .collect(),
            ..Default::default()
        };

        let sink = PbSink {
            columns: columns.iter().map(|col| col.to_protobuf()).collect(),
            sink_type: PbSinkType::AppendOnly as i32,
            ..Default::default()
        };

        let sink_desc = SinkDesc {
            sink_type: PbSinkType::AppendOnly as i32,
            column_catalogs: sink.columns.clone(),
            ..Default::default()
        };

        let stream_scan_node = make_stream_scan_node(table_name, 1, &columns);
        let project_node = make_project_node(table_name, &columns, stream_scan_node);

        let log_store_table = PbTable {
            columns: columns
                .iter()
                .cloned()
                .map(|mut col| {
                    col.column_desc.name = format!("{}_{}", table_name, col.column_desc.name);
                    col.to_protobuf()
                })
                .collect(),
            value_indices: (0..columns.len()).map(|i| i as i32).collect(),
            ..Default::default()
        };

        let original_fragment = Fragment {
            fragment_id: 1.into(),
            fragment_type_mask: FragmentTypeMask::default(),
            distribution_type: PbFragmentDistributionType::Single,
            state_table_ids: vec![],
            maybe_vnode_count: None,
            nodes: StreamNode {
                node_body: Some(NodeBody::Sink(Box::new(SinkNode {
                    sink_desc: Some(sink_desc),
                    table: Some(log_store_table),
                    ..Default::default()
                }))),
                fields: columns
                    .iter()
                    .map(|col| make_field(table_name, col))
                    .collect(),
                input: vec![project_node],
                ..Default::default()
            },
        };

        let (new_fragment, _, _) = rewrite_refresh_schema_sink_fragment(
            &original_fragment,
            &sink,
            std::slice::from_ref(&new_column),
            &[],
            &upstream_table,
            7.into(),
            id_gen_manager,
        )
        .unwrap();

        let sink_node = &new_fragment.nodes;
        let [project_node] = sink_node.input.as_slice() else {
            panic!("Sink has more than 1 input: {:?}", sink_node.input);
        };
        let PbNodeBody::Project(project_body) = project_node.node_body.as_ref().unwrap() else {
            panic!(
                "expect PbNodeBody::Project but got: {:?}",
                project_node.node_body
            );
        };
        assert_eq!(project_body.select_list.len(), columns.len() + 1);
        let last_expr = project_body.select_list.last().unwrap();
        assert!(
            matches!(last_expr.rex_node, Some(expr_node::RexNode::InputRef(idx)) if idx == columns.len() as u32)
        );
        assert_eq!(project_node.fields.len(), columns.len() + 1);

        let [stream_scan_node] = project_node.input.as_slice() else {
            panic!("Project has more than 1 input: {:?}", project_node.input);
        };
        let PbNodeBody::StreamScan(scan) = stream_scan_node.node_body.as_ref().unwrap() else {
            panic!(
                "expect PbNodeBody::StreamScan but got: {:?}",
                stream_scan_node.node_body
            );
        };
        assert_eq!(
            scan.upstream_column_ids.last().copied(),
            Some(new_column.column_id().get_id())
        );
        assert_eq!(
            scan.output_indices.last().copied(),
            Some(columns.len() as u32)
        );
        assert_eq!(
            stream_scan_node.fields.last().unwrap().name,
            format!("{}.{}", table_name, new_column.column_desc.name)
        );
    }

    #[tokio::test]
    async fn test_rewrite_refresh_schema_sink_fragment_drop_column_with_project() {
        let env = MetaSrvEnv::for_test().await;
        let id_gen_manager = env.id_gen_manager().as_ref();

        let table_name = "t";
        let columns = vec![
            make_column("a", 1, DataType::Int64),
            make_column("b", 2, DataType::Int64),
            make_column("tmp", 3, DataType::Varchar),
        ];
        let removed_column = columns.last().unwrap().clone();
        let upstream_columns = columns[..2].to_vec();

        let upstream_table = PbTable {
            name: table_name.to_owned(),
            columns: upstream_columns
                .iter()
                .map(|col| col.to_protobuf())
                .collect(),
            ..Default::default()
        };

        let sink = PbSink {
            columns: columns.iter().map(|col| col.to_protobuf()).collect(),
            sink_type: PbSinkType::AppendOnly as i32,
            ..Default::default()
        };

        let sink_desc = SinkDesc {
            sink_type: PbSinkType::AppendOnly as i32,
            column_catalogs: sink.columns.clone(),
            ..Default::default()
        };

        let stream_scan_node = make_stream_scan_node(table_name, 1, &columns);
        let project_node = make_project_node(table_name, &columns, stream_scan_node);

        let log_store_table = PbTable {
            columns: columns
                .iter()
                .cloned()
                .map(|mut col| {
                    col.column_desc.name = format!("{}_{}", table_name, col.column_desc.name);
                    col.to_protobuf()
                })
                .collect(),
            value_indices: (0..columns.len()).map(|i| i as i32).collect(),
            ..Default::default()
        };

        let original_fragment = Fragment {
            fragment_id: 1.into(),
            fragment_type_mask: FragmentTypeMask::default(),
            distribution_type: PbFragmentDistributionType::Single,
            state_table_ids: vec![],
            maybe_vnode_count: None,
            nodes: StreamNode {
                node_body: Some(NodeBody::Sink(Box::new(SinkNode {
                    sink_desc: Some(sink_desc),
                    table: Some(log_store_table),
                    log_store_type: SinkLogStoreType::KvLogStore as i32,
                    ..Default::default()
                }))),
                fields: columns
                    .iter()
                    .map(|col| make_field(table_name, col))
                    .collect(),
                input: vec![project_node],
                ..Default::default()
            },
        };

        let (new_fragment, new_schema, new_log_store_table) = rewrite_refresh_schema_sink_fragment(
            &original_fragment,
            &sink,
            &[],
            std::slice::from_ref(&removed_column),
            &upstream_table,
            7.into(),
            id_gen_manager,
        )
        .unwrap();

        assert_eq!(new_schema.len(), 2);
        assert!(
            new_schema.iter().all(|col| {
                col.column_desc.as_ref().map(|desc| desc.name.as_str()) != Some("tmp")
            })
        );

        let sink_node = &new_fragment.nodes;
        let [project_node] = sink_node.input.as_slice() else {
            panic!("Sink has more than 1 input: {:?}", sink_node.input);
        };
        let PbNodeBody::Project(project_body) = project_node.node_body.as_ref().unwrap() else {
            panic!(
                "expect PbNodeBody::Project but got: {:?}",
                project_node.node_body
            );
        };
        assert_eq!(project_body.select_list.len(), 2);
        assert!(project_node.fields.iter().all(|f| !f.name.contains("tmp")));

        let [stream_scan_node] = project_node.input.as_slice() else {
            panic!("Project has more than 1 input: {:?}", project_node.input);
        };
        let PbNodeBody::StreamScan(scan) = stream_scan_node.node_body.as_ref().unwrap() else {
            panic!(
                "expect PbNodeBody::StreamScan but got: {:?}",
                stream_scan_node.node_body
            );
        };
        assert!(
            !scan
                .upstream_column_ids
                .iter()
                .any(|&id| id == removed_column.column_id().get_id())
        );
        assert!(
            stream_scan_node
                .fields
                .iter()
                .all(|f| !f.name.contains("tmp"))
        );

        let new_log_store_table = new_log_store_table.expect("log store table should be updated");
        assert!(
            new_log_store_table.columns.iter().all(|col| !col
                .column_desc
                .as_ref()
                .unwrap()
                .name
                .contains("tmp"))
        );
        assert_eq!(
            new_log_store_table.value_indices,
            (0..new_log_store_table.columns.len() as i32).collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_match_internal_tables_by_kind() {
        let table = |kind: &str, id: u32| (kind.to_owned(), TableId::new(id));

        let (matches, unmatched) = match_internal_tables_by_kind(
            vec![table("WatermarkFilter", 100)],
            vec![table("Source", 1), table("WatermarkFilter", 2)],
        )
        .unwrap();
        assert_eq!(
            matches,
            HashMap::from([(TableId::new(100), TableId::new(2))])
        );
        assert_eq!(unmatched, vec![TableId::new(1)]);

        // No old table of the same kind to take over.
        match_internal_tables_by_kind(
            vec![table("WatermarkFilter", 100)],
            vec![table("Source", 1)],
        )
        .unwrap_err();
    }

    /// Build an Iceberg pk-index sink job over `t(columns)`: scan (1) => writer (2) <= resolver
    /// (4), writer (2) => merger (3). The sink has the same columns, keyed by `pk`.
    fn make_pk_index_sink_job(
        columns: &[ColumnCatalog],
        pk: usize,
    ) -> (
        PbSink,
        BTreeMap<FragmentId, Fragment>,
        FragmentDownstreamRelation,
    ) {
        use risingwave_pb::common::ColumnOrder as PbColumnOrder;
        use risingwave_pb::stream_plan::{
            IcebergWithPkIndexPositionDeleteMergerNode, IcebergWithPkIndexWriterNode,
        };

        let sink = PbSink {
            columns: columns.iter().map(|col| col.to_protobuf()).collect(),
            downstream_pk: vec![pk as i32],
            distribution_key: vec![pk as i32],
            plan_pk: vec![PbColumnOrder {
                column_index: pk as u32,
                ..Default::default()
            }],
            ..Default::default()
        };
        let sink_desc = SinkDesc {
            column_catalogs: sink.columns.clone(),
            downstream_pk: vec![pk as u32],
            distribution_key: vec![pk as u32],
            plan_pk: sink.plan_pk.clone(),
            ..Default::default()
        };
        let mut scan = make_stream_scan_node("t", 1, columns);
        let PbNodeBody::StreamScan(scan_body) = scan.node_body.as_mut().unwrap() else {
            unreachable!()
        };
        scan_body.stream_scan_type = StreamScanType::SnapshotBackfill as i32;
        scan.stream_key = vec![pk as u32];
        let fields = scan.fields.clone();
        let merge = |upstream: u32, fields, stream_key| StreamNode {
            node_body: Some(NodeBody::Merge(Box::new(MergeNode {
                upstream_fragment_id: upstream.into(),
                ..Default::default()
            }))),
            fields,
            stream_key,
            ..Default::default()
        };
        let writer = StreamNode {
            node_body: Some(NodeBody::IcebergWithPkIndexWriter(Box::new(
                IcebergWithPkIndexWriterNode {
                    sink_desc: Some(sink_desc.clone()),
                    pk_index_table: None,
                },
            ))),
            input: vec![merge(1, fields, vec![pk as u32]), merge(4, vec![], vec![])],
            stream_key: vec![pk as u32],
            ..Default::default()
        };
        let merger = StreamNode {
            node_body: Some(NodeBody::IcebergWithPkIndexPositionDeleteMerger(Box::new(
                IcebergWithPkIndexPositionDeleteMergerNode {
                    sink_desc: Some(sink_desc),
                },
            ))),
            input: vec![merge(2, vec![], vec![])],
            ..Default::default()
        };
        let resolver = StreamNode {
            node_body: Some(NodeBody::CompactionResolver(Box::default())),
            ..Default::default()
        };
        let fragments = [(1, scan), (2, writer), (3, merger), (4, resolver)]
            .into_iter()
            .map(|(id, nodes)| {
                (
                    FragmentId::from(id),
                    Fragment {
                        fragment_id: id.into(),
                        fragment_type_mask: FragmentTypeMask::default(),
                        distribution_type: PbFragmentDistributionType::Hash,
                        state_table_ids: vec![],
                        maybe_vnode_count: None,
                        nodes,
                    },
                )
            })
            .collect();
        let relation =
            |downstream: u32, dist_key_indices, width| crate::model::DownstreamFragmentRelation {
                downstream_fragment_id: downstream.into(),
                dispatcher_type: risingwave_meta_model::DispatcherType::Hash,
                dist_key_indices,
                output_mapping: DispatchOutputMapping::identical(width),
            };
        let downstreams = FragmentDownstreamRelation::from([
            (1.into(), vec![relation(2, vec![pk as u32], columns.len())]),
            (2.into(), vec![relation(3, vec![0], 2)]),
            (4.into(), vec![relation(2, vec![0], 3)]),
        ]);
        (sink, fragments, downstreams)
    }

    /// The upstream table `t(columns)` after the schema change, keyed by `pk`.
    fn make_pk_index_upstream_table(columns: &[ColumnCatalog], pk: usize) -> PbTable {
        PbTable {
            id: 1.into(),
            name: "t".to_owned(),
            columns: columns.iter().map(|col| col.to_protobuf()).collect(),
            pk: vec![risingwave_pb::common::ColumnOrder {
                column_index: pk as u32,
                order_type: Some(
                    risingwave_common::util::sort_util::OrderType::ascending().to_protobuf(),
                ),
            }],
            stream_key: vec![pk as i32],
            distribution_key: vec![pk as i32],
            value_indices: (0..columns.len() as i32).collect(),
            version: Some(Default::default()),
            maybe_vnode_count: Some(256),
            ..Default::default()
        }
    }

    fn pk_index_sink_desc(rewrite: &PkIndexSinkFragmentRewrite, fragment_id: u32) -> SinkDesc {
        find_node(
            &rewrite.fragment_nodes[&FragmentId::from(fragment_id)],
            |node| match node.node_body.as_ref()? {
                PbNodeBody::IcebergWithPkIndexWriter(writer) => writer.sink_desc.clone(),
                PbNodeBody::IcebergWithPkIndexPositionDeleteMerger(merger) => {
                    merger.sink_desc.clone()
                }
                _ => None,
            },
        )
        .unwrap()
    }

    #[test]
    fn test_rewrite_pk_index_sink_fragments_add_column() {
        use risingwave_pb::plan_common::DefaultColumnDesc;
        use risingwave_pb::plan_common::column_desc::GeneratedOrDefaultColumn;

        let columns = vec![
            make_column("a", 1, DataType::Int64),
            make_column("b", 2, DataType::Int64),
        ];
        let mut new_column = make_column("c", 3, DataType::Int32);
        new_column.column_desc.generated_or_default_column = Some(
            GeneratedOrDefaultColumn::DefaultColumn(DefaultColumnDesc::default()),
        );
        let mut table_columns = columns.clone();
        table_columns.push(new_column.clone());
        let table = make_pk_index_upstream_table(&table_columns, 0);
        let (sink, fragments, downstreams) = make_pk_index_sink_job(&columns, 0);

        let rewrite = rewrite_pk_index_sink_fragments(
            &fragments,
            &downstreams,
            &sink,
            std::slice::from_ref(&new_column),
            &[],
            &table,
            7.into(),
        )
        .unwrap();

        let scan = &rewrite.fragment_nodes[&FragmentId::from(1u32)];
        let PbNodeBody::StreamScan(scan_body) = scan.node_body.as_ref().unwrap() else {
            unreachable!()
        };
        assert_eq!(scan_body.upstream_column_ids, vec![1, 2, 3]);
        assert_eq!(scan_body.output_indices, vec![0, 1, 2]);
        // The table desc describes the whole new table. Rows stored before the column was added
        // read NULL instead of the default.
        let table_desc = scan_body.table_desc.as_ref().unwrap();
        assert_eq!(table_desc.columns.len(), 3);
        assert_eq!(table_desc.value_indices, vec![0, 1, 2]);
        assert_eq!(table_desc.pk[0].column_index, 0);
        assert!(table_desc.columns[2].generated_or_default_column.is_none());
        assert!(scan_body.arrangement_table.is_none());
        assert_eq!(scan.fields.len(), 3);
        let Some(PbNodeBody::Merge(merge)) = scan.input[0].node_body.as_ref() else {
            unreachable!()
        };
        assert_eq!(merge.upstream_fragment_id, FragmentId::from(7u32));

        let (scan_fragment_id, relation) = &rewrite.scan_downstream;
        assert_eq!(*scan_fragment_id, FragmentId::from(1u32));
        assert_eq!(relation.downstream_fragment_id, FragmentId::from(2u32));
        assert_eq!(relation.dist_key_indices, vec![0]);
        assert_eq!(relation.output_mapping.indices, vec![0, 1, 2]);

        for fragment_id in [2, 3] {
            let desc = pk_index_sink_desc(&rewrite, fragment_id);
            assert_eq!(desc.column_catalogs.len(), 3);
            assert_eq!(desc.downstream_pk, vec![0]);
        }
        let writer = &rewrite.fragment_nodes[&FragmentId::from(2u32)];
        assert_eq!(writer.input[0].fields.len(), 3);
        assert_eq!(rewrite.sink.columns.len(), 3);
        assert_eq!(rewrite.sink.downstream_pk, vec![0]);
        assert!(!rewrite.fragment_nodes.contains_key(&FragmentId::from(4u32)));
    }

    #[test]
    fn test_rewrite_pk_index_sink_fragments_strips_only_newly_added_column_defaults() {
        use risingwave_pb::plan_common::DefaultColumnDesc;
        use risingwave_pb::plan_common::column_desc::GeneratedOrDefaultColumn;

        let with_default = |mut column: ColumnCatalog| {
            column.column_desc.generated_or_default_column = Some(
                GeneratedOrDefaultColumn::DefaultColumn(DefaultColumnDesc::default()),
            );
            column
        };
        let columns = vec![
            make_column("a", 1, DataType::Int64),
            make_column("b", 2, DataType::Int64),
        ];
        let c = with_default(make_column("c", 3, DataType::Int32));
        let d = with_default(make_column("d", 4, DataType::Int32));
        let (sink, mut fragments, mut downstreams) = make_pk_index_sink_job(&columns, 0);

        // ADD c, then ADD d on top of the first rewrite.
        let mut table_columns = columns;
        table_columns.push(c.clone());
        let table = make_pk_index_upstream_table(&table_columns, 0);
        let first = rewrite_pk_index_sink_fragments(
            &fragments,
            &downstreams,
            &sink,
            std::slice::from_ref(&c),
            &[],
            &table,
            7.into(),
        )
        .unwrap();
        for (fragment_id, nodes) in &first.fragment_nodes {
            fragments.get_mut(fragment_id).unwrap().nodes = nodes.clone();
        }
        let (scan_fragment_id, relation) = first.scan_downstream.clone();
        downstreams.insert(scan_fragment_id, vec![relation]);

        table_columns.push(d.clone());
        let table = make_pk_index_upstream_table(&table_columns, 0);
        let second = rewrite_pk_index_sink_fragments(
            &fragments,
            &downstreams,
            &first.sink,
            std::slice::from_ref(&d),
            &[],
            &table,
            8.into(),
        )
        .unwrap();

        let scan = &second.fragment_nodes[&FragmentId::from(1u32)];
        let PbNodeBody::StreamScan(scan_body) = scan.node_body.as_ref().unwrap() else {
            unreachable!()
        };
        let table_desc = scan_body.table_desc.as_ref().unwrap();
        assert_eq!(scan_body.upstream_column_ids, vec![1, 2, 3, 4]);
        // The sink has finished adding c, so it never replays rows stored before c was added.
        assert!(table_desc.columns[2].generated_or_default_column.is_some());
        // Rows stored before d was added read it as NULL.
        assert!(table_desc.columns[3].generated_or_default_column.is_none());
    }

    #[test]
    fn test_rewrite_pk_index_sink_fragments_drop_column_before_pk() {
        let columns = vec![
            make_column("a", 1, DataType::Int64),
            make_column("b", 2, DataType::Int64),
            make_column("k", 3, DataType::Int64),
        ];
        let table = make_pk_index_upstream_table(&columns[1..], 1);
        let (sink, fragments, downstreams) = make_pk_index_sink_job(&columns, 2);

        let rewrite = rewrite_pk_index_sink_fragments(
            &fragments,
            &downstreams,
            &sink,
            &[],
            std::slice::from_ref(&columns[0]),
            &table,
            7.into(),
        )
        .unwrap();

        let scan = &rewrite.fragment_nodes[&FragmentId::from(1u32)];
        let PbNodeBody::StreamScan(scan_body) = scan.node_body.as_ref().unwrap() else {
            unreachable!()
        };
        assert_eq!(scan_body.upstream_column_ids, vec![2, 3]);
        assert_eq!(scan.stream_key, vec![1]);
        assert_eq!(rewrite.scan_downstream.1.dist_key_indices, vec![1]);
        assert_eq!(rewrite.scan_downstream.1.output_mapping.indices, vec![0, 1]);
        assert_eq!(rewrite.sink.downstream_pk, vec![1]);
        assert_eq!(rewrite.sink.distribution_key, vec![1]);
        assert_eq!(rewrite.sink.plan_pk[0].column_index, 1);
        let writer = &rewrite.fragment_nodes[&FragmentId::from(2u32)];
        assert_eq!(writer.stream_key, vec![1]);
        assert_eq!(writer.input[0].stream_key, vec![1]);
        let desc = pk_index_sink_desc(&rewrite, 3);
        assert_eq!(desc.downstream_pk, vec![1]);
        assert_eq!(
            desc.column_catalogs
                .iter()
                .map(|col| col.column_desc.as_ref().unwrap().name.as_str())
                .collect_vec(),
            vec!["b", "k"]
        );
    }

    #[test]
    fn test_rewrite_pk_index_sink_fragments_rejects_dropping_pk() {
        let columns = vec![
            make_column("a", 1, DataType::Int64),
            make_column("k", 2, DataType::Int64),
        ];
        let table = make_pk_index_upstream_table(&columns[..1], 0);
        let (sink, fragments, downstreams) = make_pk_index_sink_job(&columns, 1);
        rewrite_pk_index_sink_fragments(
            &fragments,
            &downstreams,
            &sink,
            &[],
            std::slice::from_ref(&columns[1]),
            &table,
            7.into(),
        )
        .unwrap_err();
    }

    #[test]
    fn test_check_pk_index_sink_fragments_rejects_arrangement_backfill() {
        let columns = vec![make_column("a", 1, DataType::Int64)];
        let (_, mut fragments, downstreams) = make_pk_index_sink_job(&columns, 0);
        check_pk_index_sink_fragments_support_refresh_schema(&fragments, &downstreams).unwrap();
        let scan = &mut fragments.get_mut(&FragmentId::from(1u32)).unwrap().nodes;
        let PbNodeBody::StreamScan(scan_body) = scan.node_body.as_mut().unwrap() else {
            unreachable!()
        };
        scan_body.stream_scan_type = StreamScanType::ArrangementBackfill as i32;
        check_pk_index_sink_fragments_support_refresh_schema(&fragments, &downstreams).unwrap_err();
    }
}
