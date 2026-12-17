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

use anyhow::{Context, anyhow};
use futures_async_stream::try_stream;
use risingwave_common::array::StreamChunk;
use risingwave_common::id::TableId;
use risingwave_common::row;
use risingwave_common::row::{OwnedRow, Row};
use risingwave_common::types::{Datum, JsonbVal, ScalarImpl};
use risingwave_common::util::epoch::EpochPair;
use risingwave_connector::source::cdc::external::CdcOffset;
use risingwave_storage::StateStore;

use crate::common::table::state_table::StateTable;
use crate::executor::{StreamExecutorError, StreamExecutorResult};

#[derive(Debug, Default)]
pub struct CdcStateRecord {
    pub current_pk_pos: Option<OwnedRow>,
    pub is_finished: bool,
    /// The last cdc offset that has been consumed by the cdc backfill executor
    pub last_cdc_offset: Option<CdcOffset>,
    pub row_count: i64,
}

/// state schema: | `split_id` | `pk...` | `backfill_finished` | `row_count` | `cdc_offset` |
pub struct CdcBackfillState<S: StateStore> {
    /// Id of the backfilling table, will be the key of the state
    split_id: String,
    state_table: StateTable<S>,

    cached_state: Vec<Datum>,
    // The serial state table is a singleton keyed by varchar. The progress row
    // uses the decimal table ID, leaving a separate namespace for overflow.
    spill_count: u64,
}

impl<S: StateStore> CdcBackfillState<S> {
    pub fn new(table_id: TableId, state_table: StateTable<S>, state_len: usize) -> Self {
        Self {
            split_id: table_id.to_string(),
            state_table,
            cached_state: vec![None; state_len],
            spill_count: 0,
        }
    }

    pub async fn init_epoch(&mut self, epoch: EpochPair) -> StreamExecutorResult<()> {
        self.state_table.init_epoch(epoch).await
    }

    /// Restore the backfill state from storage
    pub async fn restore_state(&mut self) -> StreamExecutorResult<CdcStateRecord> {
        let key = Some(self.split_id.clone());
        match self
            .state_table
            .get_row(row::once(key.map(ScalarImpl::from)))
            .await?
        {
            Some(row) => {
                tracing::info!("restored cdc backfill state: {:?}", row);
                self.cached_state = row.into_inner().into_vec();
                let state = self.cached_state.as_slice();
                let state_len = state.len();
                // schema: | `split_id` | `pk...` | `backfill_finished` | `row_count` | `cdc_offset` |
                let row_count = match state[state_len - 2] {
                    Some(ScalarImpl::Int64(val)) => val,
                    _ => return Err(anyhow!("invalid backfill state: row_count").into()),
                };
                let is_finished = match state[state_len - 3] {
                    Some(ScalarImpl::Bool(val)) => val,
                    _ => return Err(anyhow!("invalid backfill state: backfill_finished").into()),
                };
                let mut cdc_offset = match state[state_len - 1] {
                    Some(ScalarImpl::Jsonb(ref jsonb)) => {
                        serde_json::from_value(jsonb.clone().take()).unwrap()
                    }
                    None if is_finished => None,
                    None => {
                        return Err(anyhow!(
                            "invalid backfill state: unfinished row has null cdc_offset"
                        )
                        .into());
                    }
                    _ => return Err(anyhow!("invalid backfill state: cdc_offset").into()),
                };

                if let Some(CdcOffset::Postgres(pg)) = &mut cdc_offset {
                    self.spill_count = pg.spill_count.take().unwrap_or_default();
                }
                let current_pk_pos = state[1..state_len - 3].to_vec();
                let current_pk_pos = if current_pk_pos.iter().all(Option::is_none) {
                    None
                } else {
                    Some(OwnedRow::new(current_pk_pos))
                };
                Ok(CdcStateRecord {
                    current_pk_pos,
                    is_finished,
                    last_cdc_offset: cdc_offset,
                    row_count,
                })
            }
            None => Ok(CdcStateRecord::default()),
        }
    }

    pub(super) fn has_spill(&self) -> bool {
        self.spill_count != 0
    }

    fn spill_key(&self, index: u64) -> ScalarImpl {
        format!("{}/pg/{index}", self.split_id).into()
    }

    /// The chunk and its count are committed atomically with the scan cursor.
    /// Use the stream exchange format to preserve deletes, NULLs and CDC offsets.
    pub(super) async fn spill(&mut self, chunk: StreamChunk) -> StreamExecutorResult<()> {
        let mut row = vec![None; self.cached_state.len()];
        row[0] = Some(self.spill_key(self.spill_count));
        let json = serde_json::to_value(chunk.to_protobuf()).context("encode CDC spill chunk")?;
        *row.last_mut().unwrap() = Some(ScalarImpl::Jsonb(JsonbVal::from(json)));
        self.state_table.insert(row.as_slice());
        self.spill_count += 1;
        self.state_table.try_flush().await
    }

    /// Visit older changes before the in-memory tail. Keep the surviving
    /// chunks densely numbered, rewriting only changed or moved rows.
    #[try_stream(ok = StreamChunk, error = StreamExecutorError)]
    pub(super) async fn partition_spill<'a>(
        &'a mut self,
        mut partition: impl FnMut(
            StreamChunk,
        )
            -> StreamExecutorResult<(Option<StreamChunk>, Option<StreamChunk>)>
        + 'a,
    ) {
        let mut kept = 0;
        for index in 0..self.spill_count {
            let row = self
                .state_table
                .get_row(row::once(Some(self.spill_key(index))))
                .await?
                .with_context(|| format!("missing CDC spill chunk {index}"))?;
            let Some(ScalarImpl::Jsonb(json)) = &row[self.cached_state.len() - 1] else {
                return Err(anyhow!("invalid CDC spill chunk {index}").into());
            };
            let pb =
                serde_json::from_value(json.clone().take()).context("decode CDC spill chunk")?;
            let chunk = StreamChunk::from_protobuf(&pb)?;
            let rows = chunk.cardinality();
            let (emitted, retained) = partition(chunk)?;
            if let Some(chunk) = emitted {
                yield chunk;
            }
            if let Some(retained) = retained {
                if kept == index && retained.cardinality() == rows {
                    kept += 1;
                    continue;
                }
                let mut replacement = row.clone().into_inner().into_vec();
                replacement[0] = Some(self.spill_key(kept));
                if retained.cardinality() != rows {
                    let json = serde_json::to_value(retained.to_protobuf())
                        .context("encode CDC spill chunk")?;
                    *replacement.last_mut().unwrap() =
                        Some(ScalarImpl::Jsonb(JsonbVal::from(json)));
                }
                if kept == index {
                    self.state_table.update(row, replacement.as_slice());
                } else {
                    self.state_table.delete(row);
                    self.state_table.insert(replacement.as_slice());
                }
                kept += 1;
            } else {
                self.state_table.delete(row);
            }
            self.state_table.try_flush().await?;
        }
        self.spill_count = kept;
    }

    /// Modify the state of the corresponding split (currently only supports single split)
    pub async fn mutate_state(
        &mut self,
        current_pk_pos: Option<OwnedRow>,
        mut last_cdc_offset: Option<CdcOffset>,
        row_count: u64,
        is_finished: bool,
    ) -> StreamExecutorResult<()> {
        // Without a cursor, recovery starts a fresh scan. It must still wait for
        // any PostgreSQL writes already checkpointed by the CDC source.
        let pending_writes = matches!(&last_cdc_offset, Some(CdcOffset::Postgres(pg)) if !pg.pending_xids.is_empty());
        if self.has_spill() {
            let Some(CdcOffset::Postgres(pg)) = &mut last_cdc_offset else {
                return Err(anyhow!("CDC spill requires a PostgreSQL offset").into());
            };
            pg.spill_count = Some(self.spill_count);
        } else if !is_finished
            && current_pk_pos.is_none()
            && !pending_writes
            && self.cached_state[0].is_none()
        {
            return Ok(());
        }

        // schema: | `split_id` | `pk...` | `backfill_finished` | `row_count` | `cdc_offset` |
        let state = self.cached_state.as_mut_slice();
        let split_id = Some(ScalarImpl::from(self.split_id.clone()));
        let state_len = state.len();
        state[0].clone_from(&split_id);
        if let Some(current_pk_pos) = &current_pk_pos {
            state[1..=current_pk_pos.len()].clone_from_slice(current_pk_pos.as_inner());
        }
        state[state_len - 3] = Some(is_finished.into());
        state[state_len - 2] = Some((row_count as i64).into());
        state[state_len - 1] = last_cdc_offset.clone().map(|cdc_offset| {
            let json = serde_json::to_value(cdc_offset).unwrap();
            ScalarImpl::Jsonb(JsonbVal::from(json))
        });

        match self.state_table.get_row(row::once(split_id)).await? {
            Some(prev_row) => {
                self.state_table
                    .update(prev_row, self.cached_state.as_slice());
            }
            None => {
                self.state_table.insert(self.cached_state.as_slice());
            }
        }
        Ok(())
    }

    /// Modify the backfill state and persist it at `new_epoch`.
    pub async fn mutate_and_commit_state(
        &mut self,
        current_pk_pos: Option<OwnedRow>,
        last_cdc_offset: Option<CdcOffset>,
        row_count: u64,
        is_finished: bool,
        new_epoch: EpochPair,
    ) -> StreamExecutorResult<()> {
        self.mutate_state(current_pk_pos, last_cdc_offset, row_count, is_finished)
            .await?;
        self.commit_state(new_epoch).await
    }

    /// Persist the state to storage
    pub async fn commit_state(&mut self, new_epoch: EpochPair) -> StreamExecutorResult<()> {
        self.state_table
            .commit_assert_no_update_vnode_bitmap(new_epoch)
            .await
    }
}
