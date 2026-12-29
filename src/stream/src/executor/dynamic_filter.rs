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

use std::collections::HashMap;
use std::ops::Bound::{self, *};

use futures::stream;
use risingwave_common::array::{Array, ArrayImpl, Op};
use risingwave_common::bitmap::{Bitmap, BitmapBuilder};
use risingwave_common::hash::{VirtualNode, VnodeBitmapExt};
use risingwave_common::row::RowExt;
use risingwave_common::types::{DefaultOrd, ToDatumRef, ToOwnedDatum};
use risingwave_common::util::iter_util::ZipEqDebug;
use risingwave_expr::expr::{
    InputRefExpression, LiteralExpression, NonStrictExpression, build_func_non_strict,
};
use risingwave_pb::expr::expr_node::Type as PbExprNodeType;
use risingwave_pb::expr::expr_node::Type::{
    GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual,
};
use risingwave_storage::store::PrefetchOptions;

use super::barrier_align::*;
use crate::common::table::state_table::StateTable;
use crate::consistency::consistency_panic;
use crate::executor::prelude::*;
use crate::task::ActorEvalErrorReport;

pub struct DynamicFilterExecutor<S: StateStore> {
    ctx: ActorContextRef,

    eval_error_report: ActorEvalErrorReport,

    schema: Schema,
    source_l: Option<Executor>,
    source_r: Option<Executor>,
    key_l: usize,
    comparator: PbExprNodeType,
    left_table: StateTable<S>,
    right_table: StateTable<S>,
    metrics: Arc<StreamingMetrics>,
    /// The maximum size of the chunk produced by executor at a time.
    chunk_size: usize,
    cleaned_by_watermark: bool,
    /// Maximum expiration retractions per actor per epoch. Zero preserves the original scan.
    temporal_filter_scan_limit: usize,
}

impl<S: StateStore> DynamicFilterExecutor<S> {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        ctx: ActorContextRef,
        eval_error_report: ActorEvalErrorReport,
        schema: Schema,
        source_l: Executor,
        source_r: Executor,
        key_l: usize,
        comparator: PbExprNodeType,
        state_table_l: StateTable<S>,
        state_table_r: StateTable<S>,
        metrics: Arc<StreamingMetrics>,
        chunk_size: usize,
        cleaned_by_watermark: bool,
    ) -> Self {
        Self {
            ctx,
            eval_error_report,
            schema,
            source_l: Some(source_l),
            source_r: Some(source_r),
            key_l,
            comparator,
            left_table: state_table_l,
            right_table: state_table_r,
            metrics,
            chunk_size,
            cleaned_by_watermark,
            temporal_filter_scan_limit: 0,
        }
    }

    /// Only new plans with a monotone, inclusive lower bound derived from NOW()
    /// may retain expired rows across barriers.
    pub(crate) fn with_temporal_filter_scan_limit(mut self, limit: u32) -> Self {
        if self.cleaned_by_watermark && self.comparator == GreaterThanOrEqual {
            self.temporal_filter_scan_limit = limit as usize;
        }
        self
    }

    async fn apply_batch(
        &mut self,
        chunk: &StreamChunk,
        filter_condition: Option<NonStrictExpression>,
        below_watermark_condition: Option<NonStrictExpression>,
        pending: bool,
    ) -> Result<(Vec<Op>, Bitmap), StreamExecutorError> {
        let mut new_ops = Vec::with_capacity(chunk.capacity());
        let mut new_visibility = BitmapBuilder::with_capacity(chunk.capacity());
        let mut last_res = false;

        let filter_results = if let Some(cond) = filter_condition {
            Some(cond.eval_infallible(chunk).await)
        } else {
            None
        };

        let below_watermark = if let Some(cond) = below_watermark_condition {
            Some(cond.eval_infallible(chunk).await)
        } else {
            None
        };

        for (idx, (op, row)) in chunk.rows().enumerate() {
            let left_val = row.datum_at(self.key_l).to_owned_datum();

            let mut satisfied_dyn_filter_cond = if let Some(array) = &filter_results {
                if let ArrayImpl::Bool(results) = &**array {
                    results.value_at(idx).unwrap_or(false)
                } else {
                    panic!("dynamic filter condition eval must return bool array")
                }
            } else {
                // A NULL right value implies a false evaluation for all rows
                false
            };
            let below_watermark = if let Some(array) = &below_watermark {
                if let ArrayImpl::Bool(results) = &**array {
                    results.value_at(idx).unwrap_or(false)
                } else {
                    panic!("below watermark check condition eval must return bool array")
                }
            } else {
                // there was no state cleaning watermark before
                false
            };

            // Once the first clock value is known, the bounded path stores exactly
            // the rows still visible downstream. An old row below the new cutoff
            // can be waiting for its retraction. Check its full key before applying
            // a concurrent delete or the old half of an update.
            let track_visible = self.temporal_filter_scan_limit != 0 && filter_results.is_some();
            if pending
                && !satisfied_dyn_filter_cond
                && left_val.is_some()
                && matches!(op, Op::Delete | Op::UpdateDelete)
            {
                satisfied_dyn_filter_cond = self
                    .left_table
                    .exists(row.project(self.left_table.pk_indices()))
                    .await?;
            }

            match op {
                Op::Insert | Op::Delete => {
                    new_ops.push(op);
                    if satisfied_dyn_filter_cond {
                        new_visibility.append(true);
                    } else {
                        new_visibility.append(false);
                    }
                }
                Op::UpdateDelete => {
                    last_res = satisfied_dyn_filter_cond;
                }
                Op::UpdateInsert => match (last_res, satisfied_dyn_filter_cond) {
                    (true, false) => {
                        new_ops.push(Op::Delete);
                        new_ops.push(Op::UpdateInsert);
                        new_visibility.append(true);
                        new_visibility.append(false);
                    }
                    (false, true) => {
                        new_ops.push(Op::UpdateDelete);
                        new_ops.push(Op::Insert);
                        new_visibility.append(false);
                        new_visibility.append(true);
                    }
                    (true, true) => {
                        new_ops.push(Op::UpdateDelete);
                        new_ops.push(Op::UpdateInsert);
                        new_visibility.append(true);
                        new_visibility.append(true);
                    }
                    (false, false) => {
                        new_ops.push(Op::UpdateDelete);
                        new_ops.push(Op::UpdateInsert);
                        new_visibility.append(false);
                        new_visibility.append(false);
                    }
                },
            }

            // No need to maintain the records in the left table after the records become
            // below state cleaning watermark.
            // Here's why:
            // 1. For >= and >, watermark on rhs means that any future changes that satisfy the
            //    filter condition should >= state clean watermark, and those below the watermark
            //    will never satisfy the filter condition.
            // 2. For < and <=, watermark on rhs means that any future changes that are below
            //    the watermark will always satisfy the filter condition, so those changes should
            //    always be directly sent to downstream without any state table maintenance.
            if (track_visible && !satisfied_dyn_filter_cond) || below_watermark {
                continue;
            }

            // Store the rows without a null left key
            // null key in left side of predicate should never be stored
            // (it will never satisfy the filter condition)
            if left_val.is_some() {
                // Note that when updating `key_l` column, in most cases the timestamp column, if the
                // timestamp is updated from a value below watermark to a value above watermark, it's
                // possible that, due to state cleaning strategy, the old row may still exist in the
                // state table. We have to be careful about the state table insertion. Now it works
                // because the `key_l` column is in the state table pk as inferred by the frontend.
                match op {
                    Op::Insert | Op::UpdateInsert => {
                        self.left_table.insert(row);
                    }
                    Op::Delete | Op::UpdateDelete => {
                        self.left_table.delete(row);
                    }
                }
            }
        }

        let new_visibility = new_visibility.finish();
        self.left_table.try_flush().await?;
        Ok((new_ops, new_visibility))
    }

    /// Returns the required range, whether the latest value is in lower bound (rather than upper)
    /// and whether to insert or delete the range.
    fn get_range(
        &self,
        curr: &Datum,
        prev: Datum,
    ) -> ((Bound<ScalarImpl>, Bound<ScalarImpl>), bool, bool) {
        debug_assert_ne!(curr, &prev);
        let curr_is_some = curr.is_some();
        match (curr.clone(), prev) {
            (Some(c), None) | (None, Some(c)) => {
                let range = match self.comparator {
                    GreaterThan => (Excluded(c), Unbounded),
                    GreaterThanOrEqual => (Included(c), Unbounded),
                    LessThan => (Unbounded, Excluded(c)),
                    LessThanOrEqual => (Unbounded, Included(c)),
                    _ => unreachable!(),
                };
                let is_insert = curr_is_some;
                // The new bound is always towards the last known value
                let is_lower = matches!(self.comparator, GreaterThan | GreaterThanOrEqual);
                (range, is_lower, is_insert)
            }
            (Some(c), Some(p)) => {
                if c.default_cmp(&p).is_lt() {
                    let range = match self.comparator {
                        GreaterThan | LessThanOrEqual => (Excluded(c), Included(p)),
                        GreaterThanOrEqual | LessThan => (Included(c), Excluded(p)),
                        _ => unreachable!(),
                    };
                    let is_insert = matches!(self.comparator, GreaterThan | GreaterThanOrEqual);
                    (range, true, is_insert)
                } else {
                    // c > p
                    let range = match self.comparator {
                        GreaterThan | LessThanOrEqual => (Excluded(p), Included(c)),
                        GreaterThanOrEqual | LessThan => (Included(p), Excluded(c)),
                        _ => unreachable!(),
                    };
                    let is_insert = matches!(self.comparator, LessThan | LessThanOrEqual);
                    (range, false, is_insert)
                }
            }
            (None, None) => unreachable!(), // prev != curr
        }
    }

    async fn scan_range<'a>(
        table: &'a StateTable<S>,
        range: (Bound<ScalarImpl>, Bound<ScalarImpl>),
        resume_after: &HashMap<VirtualNode, OwnedRow>,
    ) -> StreamExecutorResult<impl Stream<Item = (VirtualNode, StreamExecutorResult<OwnedRow>)> + 'a>
    {
        let start = range.0.map(|s| OwnedRow::new(vec![Some(s)]));
        let end = range.1.map(|s| [Some(s)]);
        let streams = futures::future::try_join_all(table.vnodes().iter_vnodes().map(|vnode| {
            let lower = resume_after
                .get(&vnode)
                .cloned()
                .map_or_else(|| start.clone(), Excluded);
            let bounds = (lower, end.clone());
            async move {
                let rows = table
                    .iter_with_vnode(
                        vnode,
                        &bounds,
                        PrefetchOptions::prefetch_for_small_range_scan(),
                    )
                    .await?;
                Ok::<_, StreamExecutorError>(rows.map(move |row| (vnode, row)))
            }
        }))
        .await?;
        Ok(stream::select_all(streams.into_iter().map(Box::pin)))
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(mut self) {
        let input_l = self.source_l.take().unwrap();
        let input_r = self.source_r.take().unwrap();

        // Derive the dynamic expression
        let l_data_type = input_l.schema().data_types()[self.key_l].clone();
        let r_data_type = input_r.schema().data_types()[0].clone();
        // The types are aligned by frontend.
        assert_eq!(l_data_type, r_data_type);

        let build_cond = {
            let l_data_type = l_data_type.clone();
            let r_data_type = r_data_type.clone();
            let eval_error_report = self.eval_error_report.clone();
            move |cmp: PbExprNodeType, literal: Datum| {
                literal.map(|scalar| {
                    build_func_non_strict(
                        cmp,
                        DataType::Boolean,
                        vec![
                            InputRefExpression::new(l_data_type.clone(), self.key_l).into(),
                            LiteralExpression::new(r_data_type.clone(), Some(scalar)).into(),
                        ],
                        eval_error_report.clone(),
                    )
                })
            }
        };

        let aligned_stream = barrier_align(
            input_l.execute(),
            input_r.execute(),
            self.ctx.id,
            self.ctx.fragment_id,
            self.metrics.clone(),
            "Dynamic Filter",
        );

        pin_mut!(aligned_stream);

        let barrier = expect_first_barrier_from_aligned_stream(&mut aligned_stream).await?;
        let first_epoch = barrier.epoch;
        // The first barrier message should be propagated.
        yield Message::Barrier(barrier);
        self.right_table.init_epoch(first_epoch).await?;
        self.left_table.init_epoch(first_epoch).await?;

        let recovered_rhs = self.right_table.get_from_one_row_table().await?;
        let recovered_rhs_value = recovered_rhs.as_ref().map(|r| r[0].clone());
        // At the beginning of an epoch, the `committed_rhs_value` == `staging_rhs_value`
        let mut committed_rhs_value: Option<Datum> = recovered_rhs_value.clone();
        let mut staging_rhs_value: Option<Datum> = recovered_rhs_value;
        // This is only required to be some if the row arrived during this epoch.
        let mut committed_rhs_row = recovered_rhs.clone();
        let mut staging_rhs_row = recovered_rhs;

        let mut stream_chunk_builder =
            StreamChunkBuilder::new(self.chunk_size, self.schema.data_types());

        // Recovery may bring back unfinished work even if
        // DATE_TRUNC leaves the RHS unchanged for many subsequent epochs.
        let bounded = self.temporal_filter_scan_limit != 0;
        let mut pending = bounded && matches!(committed_rhs_value, Some(Some(_)));
        // A seek hint per vnode avoids walking our own tombstones on every barrier.
        // It is safe to forget on recovery: committed deletes are authoritative, at
        // the cost of scanning the already deleted prefix once after a restart.
        let mut resume_after = HashMap::new();
        let mut staging_state_watermark = None;
        let mut watermark_to_propagate = None;
        let can_propagate_watermark = matches!(self.comparator, GreaterThan | GreaterThanOrEqual);

        #[for_await]
        for msg in aligned_stream {
            match msg? {
                AlignedMessage::Left(chunk) => {
                    // Reuse the logic from `FilterExecutor`
                    let chunk = chunk.compact_vis(); // Is this unnecessary work?

                    // The condition is `None` if it is always false by virtue of a NULL right
                    // input, so we save evaluating it on the datachunk.
                    let filter_condition =
                        build_cond(self.comparator, committed_rhs_value.clone().flatten())
                            .transpose()?;

                    // The condition is `None` if there's no committed state cleaning watermark before.
                    // Note that we should not use `state_cleaning_watermark` variable here, because
                    // it represents outstanding watermark to be applied. Here we need the watermark
                    // that has been applied to the state table, just like why we use `prev_epoch_value`
                    // instead of `current_epoch_value` for `filter_condition`.
                    let below_watermark_condition = if bounded {
                        // Different vnodes may be at different stages of expiration.
                        // A single restored watermark cannot determine row visibility.
                        None
                    } else {
                        build_cond(LessThan, self.left_table.get_committed_watermark().cloned())
                            .transpose()?
                    };

                    let (new_ops, new_visibility) = self
                        .apply_batch(&chunk, filter_condition, below_watermark_condition, pending)
                        .await?;

                    let columns = chunk.into_parts().0.into_parts().0;

                    if new_visibility.count_ones() > 0 {
                        let new_chunk =
                            StreamChunk::with_visibility(new_ops, columns, new_visibility);
                        yield Message::Chunk(new_chunk)
                    }
                }
                AlignedMessage::Right(chunk) => {
                    // Record the latest update to the right value
                    let chunk = chunk.compact_vis(); // Is this unnecessary work?
                    let (data_chunk, ops) = chunk.into_parts();

                    for (row, op) in data_chunk.rows().zip_eq_debug(ops.iter()) {
                        match *op {
                            Op::UpdateInsert | Op::Insert => {
                                staging_rhs_value = Some(row.datum_at(0).to_owned_datum());
                                staging_rhs_row = Some(row.into_owned_row());
                            }
                            Op::UpdateDelete | Op::Delete => {
                                // To be consistent, there must be an existing `current_epoch_value`
                                // equivalent to row indicated for
                                // deletion.
                                if Some(row.datum_at(0))
                                    != staging_rhs_value.as_ref().map(ToDatumRef::to_datum_ref)
                                {
                                    consistency_panic!(
                                        current = ?staging_rhs_value,
                                        to_delete = ?row,
                                        "inconsistent delete",
                                    );
                                }
                                staging_rhs_value = None;
                                staging_rhs_row = None;
                            }
                        }
                    }
                }
                AlignedMessage::WatermarkLeft(_) => {
                    // Do nothing.
                }
                AlignedMessage::WatermarkRight(watermark) => {
                    if self.cleaned_by_watermark {
                        staging_state_watermark = Some(watermark.val.clone());
                    }
                    if can_propagate_watermark {
                        watermark_to_propagate = Some(watermark);
                    }
                }
                AlignedMessage::Barrier(barrier) => {
                    let update_vnode_bitmap = barrier.as_update_vnode_bitmap(self.ctx.id);
                    let curr: Datum = staging_rhs_value.clone().flatten();
                    let prev: Datum = committed_rhs_value.flatten();
                    if prev != curr || pending {
                        // The remaining left rows are the durable queue. In particular
                        // no timestamp-only cursor can split a group of equal keys.
                        // A new owner may already have emitted a higher watermark.
                        // Drain before handing off vnodes, including a retiring actor.
                        let handoff = update_vnode_bitmap.is_some() || barrier.is_stop(self.ctx.id);
                        let (range, is_insert, expiring) = match (&prev, &curr) {
                            (Some(_), Some(cutoff)) if bounded => {
                                ((Unbounded, Excluded(cutoff.clone())), false, !handoff)
                            }
                            // A NULL predicate hides every visible row, including the
                            // pending suffix below the previous cutoff.
                            (Some(_), None) if pending => ((Unbounded, Unbounded), false, false),
                            _ => {
                                let (range, _, is_insert) = self.get_range(&curr, prev);
                                (range, is_insert, false)
                            }
                        };
                        pending = false;
                        let mut expired = Vec::new();
                        let mut last_by_vnode = HashMap::new();
                        #[for_await]
                        for (vnode, res) in
                            Self::scan_range(&self.left_table, range, &resume_after).await?
                        {
                            let row = res?;
                            // One row of lookahead avoids deferring the watermark
                            // when the range size is an exact multiple of the limit.
                            if expiring && expired.len() == self.temporal_filter_scan_limit {
                                pending = true;
                                break;
                            }
                            if let Some(chunk) = stream_chunk_builder.append_row(
                                // All rows have a single identity at this point
                                if is_insert { Op::Insert } else { Op::Delete },
                                row.as_ref(),
                            ) {
                                yield Message::Chunk(chunk);
                            }
                            if expiring {
                                last_by_vnode.insert(vnode, expired.len());
                                expired.push(row);
                            }
                        }

                        if let Some(chunk) = stream_chunk_builder.take() {
                            yield Message::Chunk(chunk);
                        }

                        if pending {
                            // Per-vnode order is preserved by select_all. Only advance past
                            // emitted keys, never the lookahead or an unvisited vnode.
                            for (vnode, idx) in last_by_vnode {
                                let pk = (&expired[idx])
                                    .project(self.left_table.pk_indices())
                                    .into_owned_row();
                                resume_after.insert(vnode, pk);
                            }
                            // Only a partial range needs individual tombstones.
                            // The table and RHS are sealed with the same barrier.
                            for row in expired {
                                self.left_table.delete(row);
                            }
                            staging_state_watermark = None;
                            watermark_to_propagate = None;
                        } else {
                            resume_after.clear();
                            if bounded && let Some(cutoff) = &curr {
                                // NOW() is monotone. Once drained, the inclusive lower
                                // bound is safe for both cleanup and downstream, even
                                // if the triggering watermark predated a restart.
                                staging_state_watermark = Some(cutoff.clone());
                                watermark_to_propagate = Some(Watermark::new(
                                    self.key_l,
                                    r_data_type.clone(),
                                    cutoff.clone(),
                                ));
                            }
                        }
                    }

                    if let Some(watermark) = staging_state_watermark.take() {
                        self.left_table.update_watermark(watermark);
                    };

                    if let Some(watermark) = watermark_to_propagate.take() {
                        yield Message::Watermark(watermark.with_idx(self.key_l));
                    };

                    // Update the committed value on RHS if it has changed.
                    if committed_rhs_row != staging_rhs_row {
                        // Only write the RHS value if this actor is in charge of vnode 0 on LHS
                        // Otherwise, we only actively replicate the changes.
                        if self.left_table.vnodes().is_set(0) {
                            // If both `None`, then this branch is inactive.
                            // Hence, at least one is `Some`, hence at least one update.
                            if let Some(old_row) = committed_rhs_row.take() {
                                self.right_table.delete(old_row);
                            }
                            if let Some(row) = &staging_rhs_row {
                                self.right_table.insert(row);
                            }
                        }
                    }

                    let left_post_commit = self.left_table.commit(barrier.epoch).await?;
                    self.right_table
                        .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                        .await?;

                    // Update the last committed RHS row and value.
                    committed_rhs_row.clone_from(&staging_rhs_row);
                    committed_rhs_value = Some(curr);

                    yield Message::Barrier(barrier);

                    // Update the vnode bitmap for the left state table if asked.
                    left_post_commit
                        .post_yield_barrier(update_vnode_bitmap)
                        .await?;
                }
            }
        }
    }
}

impl<S: StateStore> Execute for DynamicFilterExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::array::*;
    use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, TableId};
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_hummock_sdk::HummockReadEpoch;
    use risingwave_storage::memory::MemoryStateStore;
    use risingwave_storage::table::batch_table::BatchTable;

    use super::*;
    use crate::common::table::test_utils::gen_pbtable;
    use crate::executor::test_utils::{MessageSender, MockSource, StreamExecutorTestExt};

    async fn create_in_memory_state_table(
        mem_state: MemoryStateStore,
    ) -> (StateTable<MemoryStateStore>, StateTable<MemoryStateStore>) {
        let column_descs = vec![ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64)];
        let order_types = vec![OrderType::ascending()];
        let pk_indices = vec![0];
        // TODO: use consistent operations for dynamic filter <https://github.com/risingwavelabs/risingwave/issues/3893>
        let state_table_l = StateTable::from_table_catalog(
            &gen_pbtable(
                TableId::new(0),
                column_descs.clone(),
                order_types.clone(),
                pk_indices.clone(),
                0,
            ),
            mem_state.clone(),
            None,
        )
        .await;
        let state_table_r = StateTable::from_table_catalog(
            &gen_pbtable(TableId::new(1), column_descs, vec![], vec![], 0),
            mem_state,
            None,
        )
        .await;
        (state_table_l, state_table_r)
    }

    async fn create_executor(
        comparator: PbExprNodeType,
        store: MemoryStateStore,
        cleaned_by_watermark: bool,
    ) -> (MessageSender, MessageSender, BoxedMessageStream) {
        let (mem_state_l, mem_state_r) = create_in_memory_state_table(store).await;
        let schema = Schema {
            fields: vec![Field::unnamed(DataType::Int64)],
        };
        let (tx_l, source_l) = MockSource::channel();
        let source_l = source_l.into_executor(schema.clone(), vec![0]);
        let (tx_r, source_r) = MockSource::channel();
        let source_r = source_r.into_executor(schema, vec![]);

        let ctx = ActorContext::for_test(123);
        let eval_error_report = ActorEvalErrorReport {
            actor_context: ctx.clone(),
            identity: "DynamicFilterExecutor".into(),
        };
        let executor = DynamicFilterExecutor::<MemoryStateStore>::new(
            ctx,
            eval_error_report,
            source_l.schema().clone(),
            source_l,
            source_r,
            0,
            comparator,
            mem_state_l,
            mem_state_r,
            Arc::new(StreamingMetrics::unused()),
            1024,
            cleaned_by_watermark,
        );
        (tx_l, tx_r, executor.boxed().execute())
    }

    struct TemporalFilter {
        left: MessageSender,
        right: MessageSender,
        output: BoxedMessageStream,
        watermark: Option<i64>,
    }

    impl TemporalFilter {
        async fn new(store: MemoryStateStore) -> Self {
            Self::with_limit(store, 3, 2).await
        }

        async fn left_table(store: MemoryStateStore) -> StateTable<MemoryStateStore> {
            use crate::common::table::test_utils::gen_pbtable_with_dist_key;

            // Storage is ordered by (created_at, id), but only id identifies a stream row.
            let mut catalog = gen_pbtable_with_dist_key(
                TableId::new(10),
                vec![
                    ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                    ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                ],
                vec![OrderType::ascending(); 2],
                vec![0, 1],
                0,
                vec![1],
            );
            catalog.maybe_vnode_count = Some(4);
            catalog.clean_watermark_indices = vec![0];
            let left_table =
                StateTable::from_table_catalog(&catalog, store, Some(Arc::new(Bitmap::ones(4))))
                    .await;
            let vnode = |id| {
                left_table
                    .compute_vnode_by_pk([Some(ScalarImpl::Int64(10)), Some(ScalarImpl::Int64(id))])
            };
            assert!((2..=8).any(|id| vnode(id) != vnode(1)));
            left_table
        }

        async fn with_limit(store: MemoryStateStore, limit: u32, chunk_size: usize) -> Self {
            let left_table = Self::left_table(store.clone()).await;
            let right_table = StateTable::from_table_catalog(
                &gen_pbtable(
                    TableId::new(11),
                    vec![ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64)],
                    vec![],
                    vec![],
                    0,
                ),
                store,
                None,
            )
            .await;
            let (left, source_l) = MockSource::channel();
            let (right, source_r) = MockSource::channel();
            let schema = Schema {
                fields: vec![
                    Field::unnamed(DataType::Int64),
                    Field::unnamed(DataType::Int64),
                ],
            };
            let rhs = Schema {
                fields: vec![Field::unnamed(DataType::Int64)],
            };
            let ctx = ActorContext::for_test(124);
            let output = DynamicFilterExecutor::new(
                ctx.clone(),
                ActorEvalErrorReport {
                    actor_context: ctx,
                    identity: "DynamicFilterExecutor".into(),
                },
                schema.clone(),
                source_l.into_executor(schema, vec![1]),
                source_r.into_executor(rhs, vec![]),
                0,
                GreaterThanOrEqual,
                left_table,
                right_table,
                Arc::new(StreamingMetrics::unused()),
                chunk_size,
                true,
            )
            .with_temporal_filter_scan_limit(limit)
            .boxed()
            .execute();
            Self {
                left,
                right,
                output,
                watermark: None,
            }
        }

        async fn epoch(&mut self, n: u64) -> StreamExecutorResult<Vec<(Op, i64, i64)>> {
            self.barrier(Barrier::new_test_barrier(test_epoch(n))).await
        }

        async fn barrier(&mut self, barrier: Barrier) -> StreamExecutorResult<Vec<(Op, i64, i64)>> {
            let expected_epoch = barrier.epoch.curr;
            self.left.send_barrier(barrier.clone());
            self.right.send_barrier(barrier);
            let mut changes = vec![];
            loop {
                let msg =
                    tokio::time::timeout(std::time::Duration::from_secs(10), self.output.next())
                        .await
                        .expect("timed out waiting for the barrier")
                        .expect("dynamic filter terminated")?;
                match msg {
                    Message::Barrier(b) => {
                        assert_eq!(b.epoch.curr, expected_epoch);
                        return Ok(changes);
                    }
                    Message::Chunk(chunk) => {
                        for (op, row) in chunk.rows() {
                            let ts = row.datum_at(0).unwrap().into_int64();
                            let id = row.datum_at(1).unwrap().into_int64();
                            assert!(self.watermark.is_none_or(|w| ts >= w));
                            changes.push((op, ts, id));
                        }
                    }
                    Message::Watermark(w) => {
                        assert_eq!(w.col_idx, 0);
                        let ts = w.val.into_int64();
                        assert!(self.watermark.is_none_or(|prev| prev <= ts));
                        self.watermark = Some(ts);
                    }
                }
            }
        }

        async fn start_expiration(&mut self) -> StreamExecutorResult<Vec<i64>> {
            assert!(self.epoch(1).await?.is_empty());
            self.right.push_chunk(StreamChunk::from_pretty("I\n+ 0"));
            self.right.push_int64_watermark(0, 0);
            assert!(self.epoch(2).await?.is_empty());
            self.left.push_chunk(StreamChunk::from_pretty(
                "I I\n+ 10 1\n+ 10 2\n+ 10 3\n+ 10 4\n+ 10 5\n+ 10 6\n+ 10 7\n+ 10 8\n+ 20 9",
            ));
            assert_eq!(self.epoch(3).await?.len(), 9);
            self.right
                .push_chunk(StreamChunk::from_pretty("I\n- 0\n+ 20"));
            self.right.push_int64_watermark(0, 20);
            let first = self.epoch(4).await?;
            assert!((1..=3).contains(&first.len()));
            assert!(self.watermark.is_none_or(|w| w <= 10));
            Ok(first
                .into_iter()
                .map(|(op, ts, id)| {
                    assert_eq!((op, ts), (Op::Delete, 10));
                    id
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn test_dynamic_filter_temporal_seek_per_vnode() -> StreamExecutorResult<()> {
        let mut table = TemporalFilter::left_table(MemoryStateStore::new()).await;
        table
            .init_epoch(Barrier::new_test_barrier(test_epoch(1)).epoch)
            .await?;
        let key = |id| {
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(10)),
                Some(ScalarImpl::Int64(id)),
            ])
        };
        // Leave the prefix live so restarting from the beginning is observable.
        // Pick a vnode with keys on both sides of the cursor at the same timestamp.
        let vnode = table.compute_vnode_by_pk(key(1));
        let same = (1..=64)
            .filter(|&id| table.compute_vnode_by_pk(key(id)) == vnode)
            .collect::<Vec<_>>();
        assert!(same.len() >= 3);
        let cursor = same[1];
        let mut expected = vec![];
        for id in 1..=64 {
            if id > cursor || table.compute_vnode_by_pk(key(id)) != vnode {
                expected.push(id);
            }
            table.insert(key(id));
        }
        table.insert([Some(ScalarImpl::Int64(20)), Some(ScalarImpl::Int64(65))]);
        let resume_after = HashMap::from([(vnode, key(cursor))]);
        let range = (Unbounded, Excluded(ScalarImpl::Int64(20)));
        let mut actual = vec![];
        #[for_await]
        for (_, row) in DynamicFilterExecutor::scan_range(&table, range, &resume_after).await? {
            actual.push(row?.datum_at(1).unwrap().into_int64());
        }
        actual.sort_unstable();
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_temporal_resume_hot_timestamp() -> StreamExecutorResult<()> {
        let store = MemoryStateStore::new();
        let mut filter = TemporalFilter::new(store.clone()).await;
        let mut deleted = filter.start_expiration().await?;
        drop(filter);

        // Restore the checkpoint and drain without another RHS update or watermark.
        let mut filter = TemporalFilter::new(store).await;
        assert!(filter.epoch(4).await?.is_empty());
        let mut n = 5;
        while deleted.len() < 8 {
            let changes = filter.epoch(n).await?;
            assert!((1..=3).contains(&changes.len()));
            for (op, ts, id) in changes {
                assert_eq!((op, ts), (Op::Delete, 10));
                deleted.push(id);
            }
            if deleted.len() < 8 {
                assert!(filter.watermark.is_none_or(|w| w <= 10));
            }
            n += 1;
        }
        deleted.sort_unstable();
        assert_eq!(deleted, (1..=8).collect::<Vec<_>>());
        assert!(filter.epoch(n).await?.is_empty());
        assert_eq!(filter.watermark, Some(20));
        // The row exactly at the inclusive cutoff must still be visible.
        filter
            .left
            .push_chunk(StreamChunk::from_pretty("I I\n- 20 9"));
        assert_eq!(filter.epoch(n + 1).await?, vec![(Op::Delete, 20, 9)]);
        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_temporal_handoff() -> StreamExecutorResult<()> {
        use crate::executor::UpdateMutation;

        let mut filter = TemporalFilter::new(MemoryStateStore::new()).await;
        let mut deleted = filter.start_expiration().await?;
        let bitmap = Bitmap::from_iter([true, true, false, false]);
        let mut update = UpdateMutation::default();
        update.vnode_bitmaps.insert(124.into(), Arc::new(bitmap));
        let handoff =
            Barrier::new_test_barrier(test_epoch(5)).with_mutation(Mutation::Update(update));
        for (op, ts, id) in filter.barrier(handoff).await? {
            assert_eq!((op, ts), (Op::Delete, 10));
            deleted.push(id);
        }
        deleted.sort_unstable();
        assert_eq!(deleted, (1..=8).collect::<Vec<_>>());
        assert_eq!(filter.watermark, Some(20));
        assert!(filter.epoch(6).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_temporal_exact_retractions() -> StreamExecutorResult<()> {
        use std::collections::BTreeSet;
        use std::fmt::Write;

        let mut filter = TemporalFilter::with_limit(MemoryStateStore::new(), 1024, 1024).await;
        assert!(filter.epoch(1).await?.is_empty());
        filter.right.push_chunk(StreamChunk::from_pretty("I\n+ 0"));
        filter.right.push_int64_watermark(0, 0);
        assert!(filter.epoch(2).await?.is_empty());
        let mut data = String::from("I I\n");
        for id in 1..=5000 {
            writeln!(&mut data, "+ {id} {id}").unwrap();
        }
        filter.left.push_chunk(StreamChunk::from_pretty(&data));
        let mut visible = BTreeSet::new();
        for (op, ts, id) in filter.epoch(3).await? {
            assert_eq!((op, ts), (Op::Insert, id));
            assert!(visible.insert(id));
        }
        assert_eq!(visible, (1..=5000).collect());
        filter
            .right
            .push_chunk(StreamChunk::from_pretty("I\n- 0\n+ 5001"));
        filter.right.push_int64_watermark(0, 5001);
        let mut deletes = vec![0_u8; 5000];
        for n in 4..=10 {
            if n == 5 {
                // A change of stream key is a delete followed by an insert.
                filter.left.push_chunk(StreamChunk::from_pretty(
                    "I I\n- 5000 5000\n- 4999 4999\n+ 9999 9999",
                ));
            }
            let changes = filter.epoch(n).await?;
            if n == 4 {
                assert_eq!(changes.len(), 1024);
            }
            if n == 10 {
                assert!(changes.is_empty());
            }
            for (op, ts, id) in changes {
                assert_eq!(ts, id);
                match op {
                    Op::Delete => {
                        assert!((1..=5000).contains(&id));
                        let count = &mut deletes[id as usize - 1];
                        *count += 1;
                        assert_eq!(*count, 1, "duplicate retraction for {id}");
                        assert!(visible.remove(&id));
                    }
                    Op::Insert => {
                        assert_eq!(id, 9999);
                        assert!(visible.insert(id));
                    }
                    _ => panic!("unexpected change {op:?}"),
                }
            }
        }
        for (index, count) in deletes.into_iter().enumerate() {
            assert_eq!(count, 1, "missing retraction for {}", index + 1);
        }
        assert_eq!(visible, BTreeSet::from([9999]));
        assert_eq!(filter.watermark, Some(5001));
        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_temporal_pending_changes() -> StreamExecutorResult<()> {
        use std::collections::BTreeMap;

        let mut filter = TemporalFilter::new(MemoryStateStore::new()).await;
        let expired = filter.start_expiration().await?;
        let mut visible: BTreeMap<i64, i64> = (1..=8).map(|id| (id, 10)).collect();
        for id in &expired {
            assert_eq!(visible.remove(id), Some(10));
        }
        // Pick by observed progress, independent of the order in which vnodes were scanned.
        let already_deleted = expired[0];
        let mut pending = visible.keys().copied();
        let moved = pending.next().unwrap();
        let removed = pending.next().unwrap();
        visible.insert(9, 20);
        filter.left.push_chunk(StreamChunk::from_pretty(&format!(
            "I I
             U- 10 {moved}
             U+ 40 {moved}
             - 10 {removed}
             U- 10 {already_deleted}
             U+ 50 {already_deleted}
             + 5 99"
        )));
        filter
            .right
            .push_chunk(StreamChunk::from_pretty("I\n- 20\n+ 30"));
        filter.right.push_int64_watermark(0, 30);

        for n in 5..=12 {
            let changes = filter.epoch(n).await?;
            // Four input changes can accompany the three scan retractions.
            assert!(changes.len() <= if n == 5 { 7 } else { 3 });
            for (op, ts, id) in changes {
                assert_ne!(id, 99, "late insert became visible");
                match op {
                    Op::Delete | Op::UpdateDelete => assert_eq!(visible.remove(&id), Some(ts)),
                    Op::Insert | Op::UpdateInsert => assert_eq!(visible.insert(id, ts), None),
                }
            }
            if let Some(w) = filter.watermark {
                assert!(visible.values().all(|&ts| w <= ts));
            }
        }
        assert_eq!(
            visible,
            BTreeMap::from([(moved, 40), (already_deleted, 50)])
        );
        assert_eq!(filter.watermark, Some(30));
        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_rhs_recovery_gt() -> StreamExecutorResult<()> {
        let chunk_l1 = StreamChunk::from_pretty(
            "  I
             + 1
             + 2
             + 3",
        );
        let chunk_l2 = StreamChunk::from_pretty(
            "  I
             + 4
             - 3",
        );
        let chunk_r0 = StreamChunk::from_pretty(
            "  I
             + 1",
        );
        let chunk_r1 = StreamChunk::from_pretty(
            "  I
             - 1
             + 2",
        );
        let chunk_r2 = StreamChunk::from_pretty(
            "  I
             + 1",
        );
        let chunk_r3 = StreamChunk::from_pretty(
            "  I
             + 4",
        );
        let mem_store = MemoryStateStore::new();
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::GreaterThan, mem_store.clone(), false).await;

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(1), false);
        tx_r.push_barrier(test_epoch(1), false);
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 0th right chunk
        tx_r.push_chunk(chunk_r0);

        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // Drop executor corresponding to node failure
        drop(tx_l);
        drop(tx_r);
        drop(dynamic_filter);

        // Recover executor from state store
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::GreaterThan, mem_store.clone(), false).await;

        // push the recovery barrier for left and right
        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        // Get recovery barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 1st right chunk
        tx_r.push_chunk(chunk_r1);
        // push the 1st left chunk
        tx_l.push_chunk(chunk_l1);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 2
                + 3"
            )
        );

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                - 2"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // Drop executor corresponding to node failure
        drop(tx_l);
        drop(tx_r);
        drop(dynamic_filter);

        // Recover executor from state store
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::GreaterThan, mem_store.clone(), false).await;

        // push recovery barrier
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 2nd left chunk
        tx_l.push_chunk(chunk_l2);
        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 4
                - 3"
            )
        );

        // push the 2nd right chunk
        tx_r.push_chunk(chunk_r2);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(4), false);
        tx_r.push_barrier(test_epoch(4), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 2"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 3rd right chunk
        tx_r.push_chunk(chunk_r3);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(5), false);
        tx_r.push_barrier(test_epoch(5), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                - 2
                - 4"
            )
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_greater_than() -> StreamExecutorResult<()> {
        let chunk_l1 = StreamChunk::from_pretty(
            "  I
             + 1
             + 2
             + 3",
        );
        let chunk_l2 = StreamChunk::from_pretty(
            "  I
             + 4
             - 3",
        );
        let chunk_r1 = StreamChunk::from_pretty(
            "  I
             + 2",
        );
        let chunk_r2 = StreamChunk::from_pretty(
            "  I
             + 1",
        );
        let chunk_r3 = StreamChunk::from_pretty(
            "  I
             + 4",
        );
        let mem_store = MemoryStateStore::new();
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::GreaterThan, mem_store, false).await;

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(1), false);
        tx_r.push_barrier(test_epoch(1), false);
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 1st left chunk
        tx_l.push_chunk(chunk_l1);

        // push the 1st right chunk
        tx_r.push_chunk(chunk_r1);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 3"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 2nd left chunk
        tx_l.push_chunk(chunk_l2);
        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 4
                - 3"
            )
        );

        // push the 2nd right chunk
        tx_r.push_chunk(chunk_r2);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 2"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 3rd right chunk
        tx_r.push_chunk(chunk_r3);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(4), false);
        tx_r.push_barrier(test_epoch(4), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                - 2
                - 4"
            )
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_greater_than_or_equal() -> StreamExecutorResult<()> {
        let chunk_l1 = StreamChunk::from_pretty(
            "  I
             + 1
             + 2
             + 3",
        );
        let chunk_l2 = StreamChunk::from_pretty(
            "  I
             + 4
             - 3",
        );
        let chunk_r1 = StreamChunk::from_pretty(
            "  I
             + 3",
        );
        let chunk_r2 = StreamChunk::from_pretty(
            "  I
             + 2",
        );
        let chunk_r3 = StreamChunk::from_pretty(
            "  I
             + 5",
        );
        let mem_store = MemoryStateStore::new();
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::GreaterThanOrEqual, mem_store, false).await;

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(1), false);
        tx_r.push_barrier(test_epoch(1), false);
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 1st left chunk
        tx_l.push_chunk(chunk_l1);

        // push the 1st right chunk
        tx_r.push_chunk(chunk_r1);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 3"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 2nd left chunk
        tx_l.push_chunk(chunk_l2);
        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 4
                - 3"
            )
        );

        // push the 2nd right chunk
        tx_r.push_chunk(chunk_r2);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 2"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 3rd right chunk
        tx_r.push_chunk(chunk_r3);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(4), false);
        tx_r.push_barrier(test_epoch(4), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                - 2
                - 4"
            )
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_less_than() -> StreamExecutorResult<()> {
        let chunk_l1 = StreamChunk::from_pretty(
            "  I
             + 2
             + 3
             + 4",
        );
        let chunk_l2 = StreamChunk::from_pretty(
            "  I
             + 1
             - 2",
        );
        let chunk_r1 = StreamChunk::from_pretty(
            "  I
             + 3",
        );
        let chunk_r2 = StreamChunk::from_pretty(
            "  I
             + 4",
        );
        let chunk_r3 = StreamChunk::from_pretty(
            "  I
             + 1",
        );
        let mem_store = MemoryStateStore::new();
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::LessThan, mem_store, false).await;

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(1), false);
        tx_r.push_barrier(test_epoch(1), false);
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 1st left chunk
        tx_l.push_chunk(chunk_l1);

        // push the 1st right chunk
        tx_r.push_chunk(chunk_r1);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 2"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 2nd left chunk
        tx_l.push_chunk(chunk_l2);
        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 1
                - 2"
            )
        );

        // push the 2nd right chunk
        tx_r.push_chunk(chunk_r2);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 3"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 3rd right chunk
        tx_r.push_chunk(chunk_r3);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(4), false);
        tx_r.push_barrier(test_epoch(4), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                - 1
                - 3"
            )
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_filter_less_than_or_equal() -> StreamExecutorResult<()> {
        let chunk_l1 = StreamChunk::from_pretty(
            "  I
             + 2
             + 3
             + 4",
        );
        let chunk_l2 = StreamChunk::from_pretty(
            "  I
             + 1
             - 2",
        );
        let chunk_r1 = StreamChunk::from_pretty(
            "  I
             + 2",
        );
        let chunk_r2 = StreamChunk::from_pretty(
            "  I
             + 3",
        );
        let chunk_r3 = StreamChunk::from_pretty(
            "  I
             + 0",
        );
        let mem_store = MemoryStateStore::new();
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::LessThanOrEqual, mem_store, false).await;

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(1), false);
        tx_r.push_barrier(test_epoch(1), false);
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 1st left chunk
        tx_l.push_chunk(chunk_l1);

        // push the 1st right chunk
        tx_r.push_chunk(chunk_r1);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 2"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 2nd left chunk
        tx_l.push_chunk(chunk_l2);
        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 1
                - 2"
            )
        );

        // push the 2nd right chunk
        tx_r.push_chunk(chunk_r2);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 3"
            )
        );

        // Get the barrier
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 3rd right chunk
        tx_r.push_chunk(chunk_r3);

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(4), false);
        tx_r.push_barrier(test_epoch(4), false);

        let chunk = dynamic_filter.next_unwrap_ready_chunk()?.compact_vis();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                - 1
                - 3"
            )
        );

        Ok(())
    }

    async fn in_table(table: &BatchTable<MemoryStateStore>, x: i64) -> bool {
        let row = table
            .get_row(
                &OwnedRow::new(vec![Some(x.into())]),
                HummockReadEpoch::Committed(u64::MAX),
            )
            .await
            .unwrap();
        row.is_some()
    }

    #[tokio::test]
    async fn test_dynamic_filter_state_cleaning() -> StreamExecutorResult<()> {
        let chunk_l1 = StreamChunk::from_pretty(
            "  I
             + 1
             + 2
             + 3
             + 4
             + 5",
        );
        let chunk_l2 = StreamChunk::from_pretty(
            "  I
             + 1
             - 2
             - 3",
        );
        let chunk_r1 = StreamChunk::from_pretty(
            "  I
             + 2",
        );
        let watermark_r1 = 2;
        let chunk_r2 = StreamChunk::from_pretty(
            "  I
             + 5",
        );
        let watermark_r2 = 5;

        let mem_store = MemoryStateStore::new();
        let (mut tx_l, mut tx_r, mut dynamic_filter) =
            create_executor(PbExprNodeType::LessThanOrEqual, mem_store.clone(), true).await;
        let column_descs = ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64);
        let table = BatchTable::for_test(
            mem_store.clone(),
            TableId::new(0),
            vec![column_descs],
            vec![OrderType::ascending()],
            vec![0],
            vec![0],
        );

        // push the init barrier for left and right
        tx_l.push_barrier(test_epoch(1), false);
        tx_r.push_barrier(test_epoch(1), false);
        dynamic_filter.next_unwrap_ready_barrier()?;

        // push the 1st set of messages
        tx_l.push_chunk(chunk_l1);
        tx_r.push_chunk(chunk_r1);
        tx_r.push_int64_watermark(0, watermark_r1);
        tx_l.push_barrier(test_epoch(2), false);
        tx_r.push_barrier(test_epoch(2), false);

        let chunk = dynamic_filter.expect_chunk().await;
        assert_eq!(
            chunk.compact_vis(),
            StreamChunk::from_pretty(
                " I
                + 1
                + 2"
            )
        );

        dynamic_filter.expect_barrier().await;

        assert!(!in_table(&table, 1).await); // `1` should be cleaned because it's less than watermark
        assert!(in_table(&table, 2).await);
        assert!(in_table(&table, 3).await);
        assert!(in_table(&table, 4).await);

        // push the 2nd set of messages
        tx_l.push_chunk(chunk_l2);
        tx_r.push_chunk(chunk_r2);
        tx_r.push_int64_watermark(0, watermark_r2);
        tx_l.push_barrier(test_epoch(3), false);
        tx_r.push_barrier(test_epoch(3), false);

        let chunk = dynamic_filter.expect_chunk().await;
        assert_eq!(
            chunk.compact_vis(),
            StreamChunk::from_pretty(
                // the two rows are directly sent to the output cuz they satisfy the condition of previously committed rhs
                " I
                + 1
                - 2"
            )
        );
        let chunk = dynamic_filter.expect_chunk().await;
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I
                + 4
                + 5"
            )
        );

        dynamic_filter.expect_barrier().await;

        assert!(!in_table(&table, 2).await);
        assert!(!in_table(&table, 3).await);
        assert!(!in_table(&table, 4).await);
        assert!(in_table(&table, 5).await);

        Ok(())
    }
}
