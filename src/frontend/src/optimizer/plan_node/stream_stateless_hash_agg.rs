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

use risingwave_pb::stream_plan::stream_node::PbNodeBody;

use super::generic::{self, GenericPlanNode, PlanAggCall};
use super::stream::prelude::*;
use super::utils::impl_distill_by_unit;
use super::{
    ExprRewritable, PlanBase, PlanTreeNodeUnary, StreamPlanRef as PlanRef, StreamPlanRef,
    TryToStreamPb,
};
use crate::expr::{ExprRewriter, ExprVisitor};
use crate::optimizer::plan_node::expr_visitable::ExprVisitable;
use crate::optimizer::property::{
    FunctionalDependencySet, MonotonicityMap, RequiredDist, WatermarkColumns,
};
use crate::scheduler::SchedulerResult;
use crate::stream_fragmenter::BuildFragmentGraphState;
use crate::utils::{ColIndexMappingRewriteExt, IndexSet};

/// Partial results for append-only grouped aggregates. Only the global aggregate
/// persists state. The same group may appear in subsequent partial batches.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamStatelessHashAgg {
    pub base: PlanBase<Stream>,
    core: generic::Agg<PlanRef>,
}

impl StreamStatelessHashAgg {
    pub fn new(core: generic::Agg<StreamPlanRef>) -> Result<Self> {
        let input = core.input.clone();
        reject_upsert_input!(input);
        let input_dist = input.distribution();
        debug_assert!(input_dist.satisfies(&RequiredDist::AnyShard));
        debug_assert!(!core.group_key.is_empty());
        debug_assert!(input.append_only());

        let mut watermark_columns = WatermarkColumns::new();
        for (idx, input_idx) in core.group_key.indices().enumerate() {
            if let Some(wtmk_group) = input.watermark_columns().get_group(input_idx) {
                watermark_columns.insert(idx, wtmk_group);
            }
        }

        // A local partial row is not unique by its group key. In particular,
        // the same key may be emitted twice across early flushes in one epoch.
        let dist = core
            .i2o_col_mapping()
            .rewrite_provided_distribution(input_dist);
        let base = PlanBase::new_stream(
            input.ctx(),
            core.schema(),
            Some(vec![]),
            FunctionalDependencySet::new(core.output_len()),
            dist,
            StreamKind::AppendOnly,
            input.emit_on_window_close(),
            watermark_columns,
            MonotonicityMap::new(),
        );
        Ok(Self { base, core })
    }

    pub fn agg_calls(&self) -> &[PlanAggCall] {
        &self.core.agg_calls
    }

    pub fn group_key(&self) -> &IndexSet {
        &self.core.group_key
    }
}
impl_distill_by_unit!(StreamStatelessHashAgg, core, "StreamStatelessHashAgg");

impl PlanTreeNodeUnary<Stream> for StreamStatelessHashAgg {
    fn input(&self) -> PlanRef {
        self.core.input.clone()
    }

    fn clone_with_input(&self, input: PlanRef) -> Self {
        let mut core = self.core.clone();
        core.input = input;
        Self::new(core).unwrap()
    }
}
impl_plan_tree_node_for_unary! { Stream, StreamStatelessHashAgg }

impl TryToStreamPb for StreamStatelessHashAgg {
    fn try_to_stream_prost_body(
        &self,
        _state: &mut BuildFragmentGraphState,
    ) -> SchedulerResult<PbNodeBody> {
        use risingwave_pb::stream_plan::StatelessHashAggNode;
        let agg_calls = self
            .agg_calls()
            .iter()
            .map(|call| call.to_protobuf_checked_pure(self.input().stream_kind().is_retract()))
            .collect::<crate::error::Result<Vec<_>>>()?;
        Ok(PbNodeBody::StatelessHashAgg(Box::new(
            StatelessHashAggNode {
                group_key: self.group_key().to_vec_as_u32(),
                agg_calls,
            },
        )))
    }
}

impl ExprRewritable<Stream> for StreamStatelessHashAgg {
    fn has_rewritable_expr(&self) -> bool {
        true
    }

    fn rewrite_exprs(&self, r: &mut dyn ExprRewriter) -> PlanRef {
        let mut core = self.core.clone();
        core.rewrite_exprs(r);
        Self::new(core).unwrap().into()
    }
}

impl ExprVisitable for StreamStatelessHashAgg {
    fn visit_exprs(&self, v: &mut dyn ExprVisitor) {
        self.core.visit_exprs(v);
    }
}
