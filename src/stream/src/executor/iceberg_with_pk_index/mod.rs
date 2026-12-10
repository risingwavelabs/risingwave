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

//! pk-index sink
//!
//! This module implements three core executors for the Iceberg pk-index sink that uses
//! Deletion Vectors (DVs) instead of Equality Delete files:
//!
//! 1. **Writer Executor** (Stateful): Maintains a PK index mapping primary keys to
//!    (`file_path`, `position`). Writes data files for inserts and emits
//!    (`file_path`, `position`) messages for deletes.
//!
//! 2. **Position-delete merger executor** (Stateless): Consumes the Writer's (`file_path`, `position`)
//!    messages, merges delete positions with historical deletes, and reports the resulting delete
//!    files to meta.

mod compaction_resolver;
mod position_delete_handler_impl;
mod position_delete_merger;
mod position_delete_staging;
mod writer;
mod writer_impl;

use std::time::Duration;

pub use compaction_resolver::CompactionResolverExecutor;
use iceberg::table::Table;
pub use position_delete_handler_impl::PositionDeleteHandlerImpl;
pub use position_delete_merger::PositionDeleteMergerExecutor;
use risingwave_connector::sink::iceberg::IcebergConfig;
use risingwave_connector::sink::{Result as SinkResult, SinkError};
pub use writer::WriterExecutor;
pub use writer_impl::IcebergWriterImpl;

/// Load the table, retrying until its snapshot set contains `expected`
pub async fn load_table_at_least(
    config: &IcebergConfig,
    expected: Option<i64>,
) -> SinkResult<Table> {
    load_table_at_least_with_schema(config, expected, None).await
}

/// Like [`load_table_at_least`], and additionally retries until the current schema id is
/// `expected_schema_id`.
///
/// A schema-only commit does not create a snapshot, so the snapshot check alone cannot tell a
/// lagging catalog from one that reflects the schema change. Comparing column names and types is
/// not enough either: dropping and re-adding a column of the same type restores the old names and
/// types under a new schema id, and the coordinator rejects files written with the old one.
async fn load_table_at_least_with_schema(
    config: &IcebergConfig,
    expected: Option<i64>,
    expected_schema_id: Option<i32>,
) -> SinkResult<Table> {
    const MAX_ATTEMPTS: usize = 10;
    const BACKOFF: Duration = Duration::from_millis(500);
    let mut last = None;
    for _ in 0..MAX_ATTEMPTS {
        let table = config.load_table().await?;
        let metadata = table.metadata();
        if expected.is_none_or(|id| metadata.snapshot_by_id(id).is_some())
            && expected_schema_id.is_none_or(|id| metadata.current_schema_id() == id)
        {
            return Ok(table);
        }
        last = Some((metadata.current_snapshot_id(), metadata.current_schema_id()));
        tokio::time::sleep(BACKOFF).await;
    }
    Err(SinkError::Iceberg(anyhow::anyhow!(
        "iceberg catalog did not reflect the committed pk-index snapshot {:?} and schema id {:?} after {} attempts (last current_snapshot_id and schema_id: {:?})",
        expected,
        expected_schema_id,
        MAX_ATTEMPTS,
        last,
    )))
}
