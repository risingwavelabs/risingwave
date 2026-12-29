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

use prost::Message;
use risingwave_pb::id::FragmentId;
use risingwave_pb::stream_plan::StreamNode;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use sea_orm::FromQueryResult;
use sea_orm_migration::prelude::*;
use thiserror_ext::AsReport;

// Keep in sync with `FragmentTypeFlag::SyncLogStore`.
const SYNC_LOG_STORE_FLAG: i32 = 1 << 19;
const BATCH_SIZE: u64 = 128;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let connection = manager.get_connection();
        let backend = connection.get_database_backend();
        // Plans can be large. Read a bounded batch at a time, including fragments
        // without any flags, and only write the mask for matching fragments.
        let mut last_id = None;
        loop {
            let mut query = Query::select()
                .columns([Fragment::FragmentId, Fragment::StreamNode])
                .from(Fragment::Table)
                .and_where(
                    Expr::col(Fragment::FragmentTypeMask)
                        .bit_and(SYNC_LOG_STORE_FLAG)
                        .eq(0),
                )
                .order_by(Fragment::FragmentId, Order::Asc)
                .limit(BATCH_SIZE)
                .to_owned();
            if let Some(id) = last_id {
                query.and_where(Expr::col(Fragment::FragmentId).gt(id));
            }
            let rows = connection.query_all(backend.build(&query)).await?;
            if rows.is_empty() {
                break;
            }
            let mut ids = Vec::new();
            for row in rows {
                let fragment = FragmentRow::from_query_result(&row, "")?;
                last_id = Some(fragment.fragment_id);
                let node = StreamNode::decode(fragment.stream_node.as_slice()).map_err(|err| {
                    DbErr::Custom(format!(
                        "failed to decode stream node for fragment {}: {}",
                        fragment.fragment_id,
                        err.as_report()
                    ))
                })?;
                if contains_sync_log_store(&node) {
                    ids.push(fragment.fragment_id);
                }
            }
            if !ids.is_empty() {
                manager
                    .exec_stmt(
                        Query::update()
                            .table(Fragment::Table)
                            .value(
                                Fragment::FragmentTypeMask,
                                Expr::col(Fragment::FragmentTypeMask).bit_or(SYNC_LOG_STORE_FLAG),
                            )
                            .and_where(Expr::col(Fragment::FragmentId).is_in(ids))
                            .to_owned(),
                    )
                    .await?;
            }
        }
        Ok(())
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Err(DbErr::Custom(
            "cannot rollback sync log store fragment flag migration".to_owned(),
        ))
    }
}

fn contains_sync_log_store(node: &StreamNode) -> bool {
    matches!(node.node_body, Some(NodeBody::SyncLogStore(_)))
        || node.input.iter().any(contains_sync_log_store)
}

#[derive(FromQueryResult)]
struct FragmentRow {
    fragment_id: FragmentId,
    stream_node: Vec<u8>,
}

#[derive(DeriveIden)]
enum Fragment {
    Table,
    FragmentId,
    FragmentTypeMask,
    StreamNode,
}

#[cfg(test)]
mod tests {
    use sea_orm::{Database, DatabaseBackend, Statement};

    use super::*;

    #[tokio::test]
    async fn test_backfill_sync_log_store_fragment_flag() -> Result<(), DbErr> {
        let db = Database::connect("sqlite::memory:").await?;
        db.execute_unprepared(
            "CREATE TABLE fragment (fragment_id INTEGER PRIMARY KEY, fragment_type_mask INTEGER NOT NULL, stream_node BLOB NOT NULL)"
        ).await?;
        let store = StreamNode {
            node_body: Some(NodeBody::SyncLogStore(Box::default())),
            ..Default::default()
        };
        let nested = StreamNode {
            input: vec![store.clone()],
            ..Default::default()
        };
        // Put the nested store in the next batch. Updating the first store
        // removes it from the query, so offset-based pagination would skip a row.
        let unrelated = StreamNode::default();
        for id in 0..=BATCH_SIZE {
            let (mask, node) = match id {
                0 => (0, &store),
                BATCH_SIZE => (4, &nested),
                _ => (8, &unrelated),
            };
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "INSERT INTO fragment VALUES (?, ?, ?)",
                [id.into(), mask.into(), node.encode_to_vec().into()],
            ))
            .await?;
        }
        let manager = SchemaManager::new(&db);
        Migration.up(&manager).await?;
        Migration.up(&manager).await?;
        let rows = db
            .query_all(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT fragment_type_mask FROM fragment ORDER BY fragment_id",
            ))
            .await?;
        let masks = rows
            .iter()
            .map(|row| row.try_get_by_index::<i32>(0))
            .collect::<Result<Vec<_>, _>>()?;
        let mut expected = vec![8; BATCH_SIZE as usize + 1];
        expected[0] = SYNC_LOG_STORE_FLAG;
        expected[BATCH_SIZE as usize] = 4 | SYNC_LOG_STORE_FLAG;
        assert_eq!(masks, expected);
        Ok(())
    }
}
