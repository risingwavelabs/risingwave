// Copyright 2025 RisingWave Labs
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

use crate::error::{ErrorCode, Result};
use crate::optimizer::plan_node::StreamPlanRef as PlanRef;

/// Columns declared with `INCLUDE ... EVENT` describe the event rather than the row, so the
/// `Delete` emitted by the table does not mirror the previous `Insert` by value. They may only
/// flow through `Project` / `Exchange` into a `ChangeLog` or the sink at the root; any other
/// operator (filter, agg, join, materialize, index, ...) would observe inconsistent changes.
pub struct EventColumnValidator;

impl EventColumnValidator {
    /// `tainted` is whether the root above `plan` is not an event consumer (i.e. not a sink).
    pub fn validate(plan: PlanRef, tainted: bool) -> Result<()> {
        if let Some(scan) = plan.as_stream_table_scan() {
            if tainted
                && let Some(col) = scan.core().column_descs().iter().find(|c| c.event_metadata)
            {
                return Err(ErrorCode::BindError(format!(
                    "column \"{}\" is event metadata (INCLUDE ... EVENT) and can only be used in CHANGELOG queries or sinks",
                    col.name
                ))
                .into());
            }
            return Ok(());
        }
        let tainted = if plan.as_stream_change_log().is_some() {
            false
        } else if plan.as_stream_project().is_some() || plan.as_stream_exchange().is_some() {
            tainted
        } else {
            true
        };
        for input in plan.inputs() {
            Self::validate(input, tainted)?;
        }
        Ok(())
    }
}
