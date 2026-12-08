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

use super::batch::prelude::*;
use super::expr_visitable::ExprVisitable;
use super::{BatchExchange, BatchPlanNodeType, BatchPlanRef};
use crate::error::{ErrorCode, Result};
use crate::optimizer::property::{Distribution, Order};

/// Execution location of the converted plan's root fragment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalModeLocation {
    /// Exchange-free subtree that can execute on either frontend or compute.
    Either,
    /// Exchange-free subtree that must execute on compute.
    Compute,
    /// Single frontend fragment; exchanges consume exchange-free compute subtrees.
    Frontend,
}

/// A local conversion result. Each operator chooses its location in `to_local` and
/// propagates its inputs' locations without revisiting their subtrees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalPlan {
    pub plan: BatchPlanRef,
    pub location: LocalModeLocation,
}

impl LocalPlan {
    /// Extract an exchange-free input for a compute-only consumer.
    pub(crate) fn expect_compute(self) -> Result<BatchPlanRef> {
        match self.location {
            LocalModeLocation::Either | LocalModeLocation::Compute => Ok(self.plan),
            LocalModeLocation::Frontend => Err(frontend_in_compute_error()),
        }
    }
}

/// Satisfy a frontend consumer's Single input requirement. Single distribution alone
/// does not imply frontend execution: a singleton scan or DML still needs a gather.
pub(crate) fn enforce_frontend_single(input: LocalPlan, order: &Order) -> Result<LocalPlan> {
    let LocalPlan { plan, location } = input;
    let plan = order.enforce_if_not_satisfies(plan)?;
    if plan.distribution() != &Distribution::Single || location == LocalModeLocation::Compute {
        Ok(LocalPlan {
            plan: BatchExchange::new(plan, order.clone(), Distribution::Single).into(),
            location: LocalModeLocation::Frontend,
        })
    } else {
        Ok(LocalPlan { plan, location })
    }
}

/// Whether this operator itself requires frontend execution in a converted local plan.
pub(crate) fn is_frontend_only(plan: &BatchPlanRef) -> bool {
    plan.requires_frontend_context()
        || matches!(
            plan.node_type(),
            BatchPlanNodeType::BatchSysSeqScan
                | BatchPlanNodeType::BatchLookupJoin
                | BatchPlanNodeType::BatchGetChannelDeltaStats
        )
}

pub(super) fn frontend_in_compute_error() -> crate::error::RwError {
    ErrorCode::NotSupported(
        "frontend-only operators cannot execute inside a compute-only operator".into(),
        "Use frontend-context functions in the result of a SELECT query.".into(),
    )
    .into()
}
