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

use pretty_xmlish::XmlNode;
use risingwave_pb::batch_plan::ProjectNode;
use risingwave_pb::batch_plan::plan_node::NodeBody;
use risingwave_pb::expr::ExprNode;

use super::batch::prelude::*;
use super::utils::{Distill, childless_record};
use super::{
    BatchExchange, BatchPlanRef as PlanRef, ExprRewritable, LocalModeLocation, LocalPlan, PlanBase,
    PlanTreeNodeUnary, ToBatchPb, ToDistributedBatch, generic,
};
use crate::error::Result;
use crate::expr::{Expr, ExprImpl, ExprRewriter, ExprVisitor};
use crate::optimizer::plan_node::ToLocalBatch;
use crate::optimizer::plan_node::expr_visitable::ExprVisitable;
use crate::optimizer::property::Distribution;
use crate::utils::ColIndexMappingRewriteExt;

/// `BatchProject` implements [`super::LogicalProject`] to evaluate specified expressions on input
/// rows
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BatchProject {
    pub base: PlanBase<Batch>,
    core: generic::Project<PlanRef>,
}

impl BatchProject {
    pub fn new(core: generic::Project<PlanRef>) -> Self {
        let distribution = core
            .i2o_col_mapping()
            .rewrite_provided_distribution(core.input.distribution());
        let orders = core
            .input
            .orders()
            .into_iter()
            .map(|order| core.i2o_col_mapping().rewrite_provided_order(&order))
            .collect();
        let base = PlanBase::new_batch_with_core_and_orders(&core, distribution, orders);
        BatchProject { base, core }
    }

    pub fn core(&self) -> &generic::Project<PlanRef> {
        &self.core
    }

    pub fn exprs(&self) -> &Vec<ExprImpl> {
        &self.core.exprs
    }
}

impl Distill for BatchProject {
    fn distill<'a>(&self) -> XmlNode<'a> {
        childless_record("BatchProject", self.core.fields_pretty(self.schema()))
    }
}

impl PlanTreeNodeUnary<Batch> for BatchProject {
    fn input(&self) -> PlanRef {
        self.core.input.clone()
    }

    fn clone_with_input(&self, input: PlanRef) -> Self {
        let mut core = self.core.clone();
        core.input = input;
        Self::new(core)
    }
}

impl_plan_tree_node_for_unary! { Batch, BatchProject }

impl ToDistributedBatch for BatchProject {
    fn to_distributed(&self) -> Result<PlanRef> {
        let new_input = self.input().to_distributed()?;
        Ok(self.clone_with_input(new_input).into())
    }
}

impl ToBatchPb for BatchProject {
    fn to_batch_prost_body(&self) -> NodeBody {
        let select_list = self
            .core
            .exprs
            .iter()
            .map(|expr| expr.to_expr_proto())
            .collect::<Vec<ExprNode>>();
        NodeBody::Project(ProjectNode { select_list })
    }
}

impl ToLocalBatch for BatchProject {
    fn to_local(&self) -> Result<LocalPlan> {
        let mut input = self.input().to_local()?;
        if self.requires_frontend_context() {
            if input.location == LocalModeLocation::Compute
                || input.plan.distribution() != &Distribution::Single
            {
                let order = input.plan.order().clone();
                input.plan = BatchExchange::new(input.plan, order, Distribution::Single).into();
            }
            input.location = LocalModeLocation::Frontend;
        }
        Ok(LocalPlan {
            plan: self.clone_with_input(input.plan).into(),
            location: input.location,
        })
    }
}

impl ExprRewritable<Batch> for BatchProject {
    fn has_rewritable_expr(&self) -> bool {
        true
    }

    fn rewrite_exprs(&self, r: &mut dyn ExprRewriter) -> PlanRef {
        let mut core = self.core.clone();
        core.rewrite_exprs(r);
        Self::new(core).into()
    }
}

impl ExprVisitable for BatchProject {
    fn visit_exprs(&self, v: &mut dyn ExprVisitor) {
        self.core.visit_exprs(v);
    }
}
