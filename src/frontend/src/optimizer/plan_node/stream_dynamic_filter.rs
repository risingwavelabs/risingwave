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

use pretty_xmlish::{Pretty, XmlNode};
pub use risingwave_pb::expr::expr_node::Type as ExprType;
use risingwave_pb::stream_plan::DynamicFilterNode;
use risingwave_pb::stream_plan::stream_node::NodeBody;

use super::generic::{DynamicFilter, GenericPlanNode};
use super::stream::prelude::*;
use super::utils::{
    Distill, childless_record, column_names_pretty, plan_node_name, watermark_pretty,
};
use super::{ExprRewritable, generic};
use crate::expr::Expr;
use crate::optimizer::plan_node::expr_visitable::ExprVisitable;
use crate::optimizer::plan_node::{
    PlanBase, PlanTreeNodeBinary, PlanTreeNodeUnary, StreamNode, StreamPlanRef as PlanRef,
};
use crate::optimizer::property::{
    MonotonicityDerivation, MonotonicityMap, StreamKind, WatermarkColumns, analyze_monotonicity,
};
use crate::stream_fragmenter::BuildFragmentGraphState;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamDynamicFilter {
    pub base: PlanBase<Stream>,
    core: generic::DynamicFilter<PlanRef>,
    cleaned_by_watermark: bool,
}

impl StreamDynamicFilter {
    pub fn new(core: DynamicFilter<PlanRef>) -> Result<Self> {
        let right_non_decreasing = core.right().columns_monotonicity()[0].is_non_decreasing();
        let condition_always_relax = right_non_decreasing
            && matches!(
                core.comparator(),
                ExprType::LessThan | ExprType::LessThanOrEqual
            );

        // TODO(kind): theoretically, the impl can handle upsert stream.
        let left_kind = reject_upsert_input!(core.left());
        let out_kind = match left_kind {
            StreamKind::AppendOnly if condition_always_relax => StreamKind::AppendOnly,
            StreamKind::AppendOnly | StreamKind::Retract => StreamKind::Retract,
            StreamKind::Upsert => unreachable!(),
        };

        let base = PlanBase::new_stream_with_core(
            &core,
            core.left().distribution().clone(),
            out_kind,
            false, // TODO(rc): decide EOWC property
            Self::derive_watermark_columns(&core),
            MonotonicityMap::new(), // TODO: derive monotonicity
        );
        let cleaned_by_watermark = Self::cleaned_by_watermark(&core);

        Ok(Self {
            base,
            core,
            cleaned_by_watermark,
        })
    }

    // A watermarked scalar subquery need not be a clock. Trace the projected
    // column through expressions such as date_trunc('hour', now()).
    fn follows_now(plan: &PlanRef, column: usize) -> bool {
        if let Some(exchange) = plan.as_stream_exchange() {
            return Self::follows_now(&exchange.input(), column);
        }
        if let Some(project) = plan.as_stream_project() {
            return match analyze_monotonicity(&project.exprs()[column]) {
                MonotonicityDerivation::FollowingInput(i) => Self::follows_now(&project.input(), i),
                _ => false,
            };
        }
        // StreamNow is append-only for generate_series and retractable for NOW().
        plan.as_stream_now().is_some() && !plan.append_only()
    }

    fn derive_watermark_columns(core: &DynamicFilter<PlanRef>) -> WatermarkColumns {
        let mut res = WatermarkColumns::new();
        let rhs_watermark_columns = core.right().watermark_columns();
        if rhs_watermark_columns.contains(0) {
            match core.comparator() {
                // We can derive output watermark only if the output is supposed to be always >= rhs.
                // While we have to keep in mind that, the propagation of watermark messages from
                // the right input must be delayed until `Update`/`Delete`s are sent to downstream,
                // otherwise, we will have watermark messages sent before the `Delete` of old rows.
                ExprType::GreaterThan | ExprType::GreaterThanOrEqual => {
                    // The watermark is generated for the left column according to the right side, but
                    // not directly derived from the right side. So, let's assign a new group for it.
                    res.insert(core.left_index(), core.ctx().next_watermark_group_id());
                }
                _ => {}
            }
        }
        res
    }

    fn cleaned_by_watermark(core: &DynamicFilter<PlanRef>) -> bool {
        let rhs_watermark_columns = core.right().watermark_columns();
        if rhs_watermark_columns.contains(0) {
            match core.comparator() {
                ExprType::GreaterThan | ExprType::GreaterThanOrEqual => {
                    // For >= and >, watermark on rhs means there's no change that rows older than the watermark will
                    // ever be `Insert`ed again. So, we can clean up the state table. In this case, future lhs inputs
                    // that are less than the watermark can be safely ignored, and hence watermark can be propagated to
                    // downstream. See `derive_watermark_columns`.
                    true
                }
                ExprType::LessThan | ExprType::LessThanOrEqual => {
                    // For <= and <, watermark on rhs means all rows older than the watermark should already be emitted,
                    // and future lhs inputs should be directly passed to downstream without any state table operation.
                    // So, the state table can be cleaned up.
                    true
                }
                _ => unreachable!(),
            }
        } else {
            false
        }
    }
}

impl Distill for StreamDynamicFilter {
    fn distill<'a>(&self) -> XmlNode<'a> {
        let verbose = self.base.ctx().is_explain_verbose();
        let pred = self.core.pretty_field();
        let mut vec = Vec::with_capacity(if verbose { 3 } else { 2 });
        vec.push(("predicate", pred));
        if let Some(ow) = watermark_pretty(self.base.watermark_columns(), self.schema()) {
            vec.push(("output_watermarks", ow));
        }
        vec.push(("output", column_names_pretty(self.schema())));
        if self.cleaned_by_watermark {
            vec.push((
                "cleaned_by_watermark",
                Pretty::display(&self.cleaned_by_watermark),
            ));
        }
        childless_record(
            plan_node_name!(
                "StreamDynamicFilter",
                { "append_only", self.append_only() },
            ),
            vec,
        )
    }
}

impl PlanTreeNodeBinary<Stream> for StreamDynamicFilter {
    fn left(&self) -> PlanRef {
        self.core.left().clone()
    }

    fn right(&self) -> PlanRef {
        self.core.right().clone()
    }

    fn clone_with_left_right(&self, left: PlanRef, right: PlanRef) -> Self {
        Self::new(self.core.clone_with_left_right(left, right)).unwrap()
    }
}

impl_plan_tree_node_for_binary! { Stream, StreamDynamicFilter }

impl StreamNode for StreamDynamicFilter {
    fn to_stream_prost_body(&self, state: &mut BuildFragmentGraphState) -> NodeBody {
        use generic::dynamic_filter::*;
        let cleaned_by_watermark = self.cleaned_by_watermark;
        let condition = self
            .core
            .predicate()
            .as_expr_unless_true()
            // No need to call `to_expr_proto_checked_pure` since the condition of dynamic filter is
            // always `InputRef <comparator> InputRef`.
            .map(|x| x.to_expr_proto());
        let left_index = self.core.left_index();
        let left_table = infer_left_internal_table_catalog(&self.base, left_index)
            .with_id(state.gen_table_id_wrapped());
        let right = self.right();
        let limit = self
            .base
            .ctx()
            .session_ctx()
            .config()
            .streaming_temporal_filter_scan_rows_per_epoch();
        // With a strict lower bound, rows equal to the initial cutoff survive
        // watermark cleanup even though they were never emitted.
        let temporal_filter_scan_rows_per_epoch = if limit > 0
            && cleaned_by_watermark
            && self.core.comparator() == ExprType::GreaterThanOrEqual
            && right.columns_monotonicity()[0].is_non_decreasing()
            && Self::follows_now(&right, 0)
        {
            limit
        } else {
            0
        };
        let right_table = infer_right_internal_table_catalog(right.plan_base())
            .with_id(state.gen_table_id_wrapped());
        #[expect(deprecated)]
        NodeBody::DynamicFilter(Box::new(DynamicFilterNode {
            left_key: left_index as u32,
            condition,
            left_table: Some(left_table.to_internal_table_prost()),
            right_table: Some(right_table.to_internal_table_prost()),
            condition_always_relax: false, // deprecated
            cleaned_by_watermark,
            temporal_filter_scan_rows_per_epoch,
        }))
    }
}

impl ExprRewritable<Stream> for StreamDynamicFilter {}

impl ExprVisitable for StreamDynamicFilter {}

#[cfg(test)]
mod tests {
    use risingwave_common::types::{DataType, Interval, Timestamptz};

    use super::*;
    use crate::OptimizerContext;
    use crate::expr::{ExprImpl, FunctionCall, InputRef};
    use crate::optimizer::plan_node::{StreamExchange, StreamNow, StreamProject};
    use crate::optimizer::property::Distribution;

    #[tokio::test]
    async fn test_temporal_filter_scan_limit() {
        let ctx = OptimizerContext::mock();
        let now: PlanRef = StreamNow::new(generic::Now::update_current(ctx.clone())).into();
        let hourly = |zone: &str| -> PlanRef {
            let cutoff = FunctionCall::new(
                ExprType::DateTrunc,
                vec![
                    ExprImpl::literal_varchar("hour".into()),
                    InputRef::new(0, DataType::Timestamptz).into(),
                    ExprImpl::literal_varchar(zone.into()),
                ],
            )
            .unwrap();
            StreamProject::new(generic::Project::new(vec![cutoff.into()], now.clone())).into()
        };
        let limit = |op, input| {
            let right = StreamExchange::new(input, Distribution::Broadcast).into();
            let core = DynamicFilter::new(op, 0, now.clone(), right);
            let filter = StreamDynamicFilter::new(core).unwrap();
            let NodeBody::DynamicFilter(node) =
                filter.to_stream_prost_body(&mut BuildFragmentGraphState::default())
            else {
                unreachable!()
            };
            node.temporal_filter_scan_rows_per_epoch
        };

        let ge = ExprType::GreaterThanOrEqual;
        assert_eq!(limit(ge, hourly("UTC")), 0);
        ctx.session_ctx()
            .set_config("streaming_temporal_filter_scan_rows_per_epoch", "64".into())
            .unwrap();
        assert_eq!(limit(ge, now.clone()), 64);
        assert_eq!(limit(ge, hourly("UTC")), 64);
        assert_eq!(limit(ge, hourly("America/New_York")), 0);
        assert_eq!(limit(ExprType::GreaterThan, now.clone()), 0);
        assert_eq!(limit(ExprType::LessThan, now.clone()), 0);

        let series = StreamNow::new(generic::Now::generate_series(
            ctx,
            Timestamptz::from_secs(0).unwrap(),
            Interval::from_month_day_usec(0, 0, 1_000_000),
        ));
        assert_eq!(limit(ge, series.into()), 0);
    }
}
