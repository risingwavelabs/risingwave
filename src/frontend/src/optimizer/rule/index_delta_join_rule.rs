// Copyright 2022 RisingWave Labs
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

use itertools::Itertools;
use risingwave_common::types::DataType;
use risingwave_pb::plan_common::JoinType;

use crate::TableCatalog;
use crate::optimizer::plan_node::stream::StreamPlanNodeMetadata;
use crate::optimizer::plan_node::{Stream, StreamPlanRef as PlanRef, *};
use crate::optimizer::rule::{BoxedRule, Rule};

/// Use index scan and delta joins for supported queries.
pub struct IndexDeltaJoinRule {}

impl Rule<Stream> for IndexDeltaJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let join = plan.as_stream_hash_join()?;
        if join.eq_join_predicate().has_non_eq() || join.join_type() != JoinType::Inner {
            return Some(plan);
        }

        /// FIXME: Exchanges still may exist after table scan, because table scan's distribution
        /// follows upstream materialize node(e.g. subset of pk), whereas join distributes by join
        /// key.
        fn match_through_exchange(plan: PlanRef) -> Option<PlanRef> {
            if let Some(exchange) = plan.as_stream_exchange() {
                match_through_exchange(exchange.input())
            } else if plan.as_stream_table_scan().is_some() {
                Some(plan)
            } else {
                None
            }
        }

        let input_left_dyn = match_through_exchange(join.inputs()[0].clone())?;
        let input_left = input_left_dyn.as_stream_table_scan()?;
        let input_right_dyn = match_through_exchange(join.inputs()[1].clone())?;
        let input_right = input_right_dyn.as_stream_table_scan()?;
        let left_indices = join.eq_join_predicate().left_eq_indexes();
        let right_indices = join.eq_join_predicate().right_eq_indexes();
        // The lookups have to read a table as of the changes they join it with, also while the job is
        // behind its upstream. Only snapshot backfill tracks the upstream epoch of the changes.
        let backfill_type = input_left.backfill_type();
        if backfill_type != BackfillType::SnapshotBackfill {
            plan.ctx().session_ctx().notice_to_user(format!(
                "Delta join requires SnapshotBackfill, but got {:?}. Fall back to regular join.",
                backfill_type
            ));
            return None;
        }

        let Some(left) = to_arrangement(input_left, &left_indices) else {
            return Some(plan);
        };
        let Some(right) = to_arrangement(input_right, &right_indices) else {
            return Some(plan);
        };
        if !plan.watermark_columns().is_empty() {
            // The operators on top rely on the watermarks to emit their results or to clean their state.
            plan.ctx().session_ctx().notice_to_user(
                "Delta join does not support watermarks. Fall back to regular join.",
            );
            return Some(plan);
        }
        // The join key is the distribution key of both tables, so the scans need no exchange.
        Some(join.to_delta_join(left, right).into())
    }
}

/// Returns a scan of the same rows from a table that can be looked up by the join key, which is the
/// table of the scan itself or one of its indexes.
pub(super) fn to_arrangement(
    scan: &StreamTableScan,
    join_key: &[usize],
) -> Option<StreamTableScan> {
    let core = scan.core();
    if core.cross_database() {
        // A cross-database scan is always a cross-database snapshot backfill, which follows the
        // epochs of another database, while the lookups read the arrangements in the epochs of this
        // database.
        return None;
    }
    if can_look_up(
        &core.table_catalog,
        &core.output_col_idx,
        core.table_scan_stream_key()?,
        join_key,
    ) {
        return Some(scan.clone());
    }
    let index = core.table_indexes.iter().find(|index| {
        // Only full covering index can be used in delta join. `full_covering` only compares the number
        // of columns, which an expression index may match without having all columns, so also check the
        // columns that the scan reads.
        if !index.full_covering() || !core.is_covered_by(index.primary_to_secondary_mapping()) {
            return false;
        }
        let output_col_idx = core
            .output_col_idx
            .iter()
            .map(|column| index.primary_to_secondary_mapping()[column])
            .collect_vec();
        let index_table = &index.index_table;
        can_look_up(
            index_table,
            &output_col_idx,
            &index_table.stream_key(),
            join_key,
        )
    })?;
    Some(scan.to_index_scan(
        index.index_table.clone(),
        index.primary_to_secondary_mapping(),
        index.function_mapping(),
        scan.backfill_type(),
    ))
}

/// Whether a lookup can find the rows of the table for a join key. `join_key` has positions in
/// `output_col_idx`, everything else has columns of the table.
fn can_look_up(
    table: &TableCatalog,
    output_col_idx: &[usize],
    stream_key: &[usize],
    join_key: &[usize],
) -> bool {
    let join_key = join_key
        .iter()
        .map(|&idx| output_col_idx[idx])
        .collect_vec();
    let primary_key = table
        .pk
        .iter()
        .map(|order| order.column_index)
        .collect_vec();
    // The rows for a join key are in the vnode of the join key. The order of the columns matters,
    // because the hash function is not commutative.
    table.distribution_key == join_key
        // They are next to each other in the table.
        && primary_key.starts_with(&join_key)
        // The lookup takes each of these columns from one column of the other table.
        && join_key.iter().all_unique()
        // A row with a null row id can be in any vnode, see `VirtualNode::compute_chunk`.
        && !matches!(join_key[..], [column] if table.columns[column].data_type() == &DataType::Serial)
        // The lookup keeps the rows of the current epoch by their primary key.
        && primary_key.iter().all(|column| output_col_idx.contains(column))
        // Rows that expire are missing in the table, although the stream has not deleted them.
        && table.retention_seconds.is_none()
        && table.clean_watermark_indices.is_empty()
        // While the job catches up, the changes of the table are replayed in the order of its primary
        // key. If two rows with different primary keys could have the same stream key, the old one
        // would be deleted after the new one is inserted.
        && primary_key.iter().all(|column| stream_key.contains(column))
}

impl IndexDeltaJoinRule {
    pub fn create() -> BoxedRule<Stream> {
        Box::new(Self {})
    }
}
