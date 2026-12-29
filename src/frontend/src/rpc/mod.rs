// Copyright 2024 RisingWave Labs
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

mod monitor_service;

use std::mem::DropGuard;
use std::sync::Arc;
use std::time::Duration;

use itertools::Itertools;
pub use monitor_service::MonitorServiceImpl;
use pgwire::pg_server::{Session, SessionManager};
use risingwave_pb::ddl_service::{ReplaceJobPlan, TableSchemaChange, replace_job_plan};
use risingwave_pb::frontend_service::frontend_service_server::FrontendService;
use risingwave_pb::frontend_service::{
    AllCursors, CancelRunningSqlRequest, CancelRunningSqlResponse, GetAllCursorsRequest,
    GetAllCursorsResponse, GetAllSubCursorsRequest, GetAllSubCursorsResponse,
    GetRunningSqlsRequest, GetRunningSqlsResponse, GetTableReplacePlanRequest,
    GetTableReplacePlanResponse, RunningSql, SubscriptionCursor,
};
use risingwave_sqlparser::ast::ObjectName;
use tonic::{Request as RpcRequest, Response as RpcResponse, Status};

use crate::TableCatalog;
use crate::error::RwError;
use crate::handler::create_source::SqlColumnStrategy;
use crate::handler::kill_process::handle_kill_local;
use crate::handler::{get_new_table_definition_for_cdc_table, get_replace_table_plan};
use crate::session::{SESSION_MANAGER, SessionImpl, SessionManagerImpl, SessionMapRef};

const CDC_TABLE_VERSION_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Default)]
pub struct FrontendServiceImpl {
    session_map: SessionMapRef,
}

impl FrontendServiceImpl {
    pub fn new(session_map: SessionMapRef) -> Self {
        Self { session_map }
    }
}

#[async_trait::async_trait]
impl FrontendService for FrontendServiceImpl {
    async fn get_table_replace_plan(
        &self,
        request: RpcRequest<GetTableReplacePlanRequest>,
    ) -> Result<RpcResponse<GetTableReplacePlanResponse>, Status> {
        let session_mgr = SESSION_MANAGER
            .get()
            .expect("session manager has been initialized");
        let replace_plan = Box::pin(get_new_table_plan(session_mgr, request.into_inner())).await?;

        Ok(RpcResponse::new(GetTableReplacePlanResponse {
            replace_plan: Some(replace_plan),
        }))
    }

    async fn get_all_cursors(
        &self,
        _request: RpcRequest<GetAllCursorsRequest>,
    ) -> Result<RpcResponse<GetAllCursorsResponse>, Status> {
        let sessions = self.session_map.read().values().cloned().collect_vec();
        let mut all_cursors = vec![];
        for s in sessions {
            let mut cursor_names = vec![];
            s.get_cursor_manager()
                .iter_query_cursors(|cursor_name: &String, _| {
                    cursor_names.push(cursor_name.clone());
                })
                .await;
            all_cursors.push(AllCursors {
                session_id: s.id().0,
                user_name: s.user_name(),
                peer_addr: format!("{}", s.peer_addr()),
                database: s.database(),
                cursor_names,
            });
        }
        Ok(RpcResponse::new(GetAllCursorsResponse { all_cursors }))
    }

    async fn get_all_sub_cursors(
        &self,
        _request: RpcRequest<GetAllSubCursorsRequest>,
    ) -> Result<RpcResponse<GetAllSubCursorsResponse>, Status> {
        let sessions = self.session_map.read().values().cloned().collect_vec();
        let mut subscription_cursors = vec![];
        for s in sessions {
            let mut sub_cursor_names = vec![];
            let mut cursor_names = vec![];
            let mut states = vec![];
            let mut idle_durations = vec![];
            s.get_cursor_manager()
                .iter_subscription_cursors(|cursor_name, sub_cursor| {
                    cursor_names.push(cursor_name.clone());
                    sub_cursor_names.push(sub_cursor.subscription_name().to_owned());
                    states.push(sub_cursor.state_info_string());
                    idle_durations.push(sub_cursor.idle_duration().as_secs());
                })
                .await;
            subscription_cursors.push(SubscriptionCursor {
                session_id: s.id().0,
                user_name: s.user_name(),
                peer_addr: format!("{}", s.peer_addr()),
                database: s.database(),
                states,
                idle_durations,
                cursor_names,
                subscription_names: sub_cursor_names,
            });
        }
        Ok(RpcResponse::new(GetAllSubCursorsResponse {
            subscription_cursors,
        }))
    }

    async fn get_running_sqls(
        &self,
        _request: RpcRequest<GetRunningSqlsRequest>,
    ) -> Result<RpcResponse<GetRunningSqlsResponse>, Status> {
        let running_sqls = self
            .session_map
            .read()
            .values()
            .map(|s| RunningSql {
                process_id: s.id().0,
                user_name: s.user_name(),
                peer_addr: format!("{}", s.peer_addr()),
                database: s.database(),
                elapsed_millis: s.elapse_since_running_sql().and_then(|e| e.try_into().ok()),
                sql: s.running_sql().map(|sql| format!("{}", sql)),
            })
            .collect();
        Ok(RpcResponse::new(GetRunningSqlsResponse { running_sqls }))
    }

    async fn cancel_running_sql(
        &self,
        request: RpcRequest<CancelRunningSqlRequest>,
    ) -> Result<RpcResponse<CancelRunningSqlResponse>, Status> {
        let process_id = request.into_inner().process_id;
        handle_kill_local(self.session_map.clone(), process_id).await?;
        Ok(RpcResponse::new(CancelRunningSqlResponse {}))
    }
}

/// Rebuild the table's streaming plan, possibly with cdc column changes.
async fn get_new_table_plan(
    session_mgr: &SessionManagerImpl,
    req: GetTableReplacePlanRequest,
) -> Result<ReplaceJobPlan, Status> {
    // Plan from the same snapshot we checked. A newer schema needs fresh validation by Meta.
    let table_catalog = if let Some(expected) = req.expected_table_version {
        let table = tokio::time::timeout(
            CDC_TABLE_VERSION_WAIT_TIMEOUT,
            session_mgr.env().wait_table_version(
                req.table_id,
                expected,
                req.table_visible_by_catalog_version,
            ),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!(
                "timed out waiting for table {} to reach schema version {expected}",
                req.table_id
            ))
        })??;
        if table.version_id() != Some(expected) {
            return Err(Status::failed_precondition(format!(
                "table {} advanced past validated schema version {expected}, revalidation required",
                req.table_id
            )));
        }
        table
    } else {
        session_mgr
            .env()
            .catalog_reader()
            .read_guard()
            .get_any_table_by_id(req.table_id)
            .map_err(RwError::from)?
            .clone()
    };

    let session = session_mgr.create_dummy_session(req.database_id)?;
    let _guard = DropGuard::new((), |_| session_mgr.end_session(&session));
    build_table_replace_plan(&session, table_catalog, req.cdc_table_change)
        .await
        .map_err(Into::into)
}

async fn build_table_replace_plan(
    session: &Arc<SessionImpl>,
    table_catalog: Arc<TableCatalog>,
    cdc_table_change: Option<TableSchemaChange>,
) -> Result<ReplaceJobPlan, RwError> {
    tracing::info!("get_new_table_plan for table {}", table_catalog.id);

    let original_owner = table_catalog.owner;

    let schema_name = {
        let reader = session.env().catalog_reader().read_guard();
        let schema = reader.get_schema_by_id(table_catalog.database_id, table_catalog.schema_id)?;
        schema.name.clone()
    };
    let table_name = ObjectName::from(vec![
        schema_name.as_str().into(),
        table_catalog.name.as_str().into(),
    ]);

    let definition = if let Some(cdc_table_change) = cdc_table_change {
        let new_version_columns = cdc_table_change
            .columns
            .into_iter()
            .map(|c| c.into())
            .collect_vec();
        get_new_table_definition_for_cdc_table(table_catalog.clone(), &new_version_columns).await?
    } else {
        table_catalog.create_sql_ast_purified()?
    };

    let (mut source, mut table, graph, job_type) = Box::pin(get_replace_table_plan(
        session,
        table_name,
        definition,
        &table_catalog,
        SqlColumnStrategy::FollowUnchecked,
    ))
    .await?;

    // The dummy session may be created with a fixed super user, which can cause the generated
    // plan to carry an incorrect table owner. Restore it to the original owner.
    table.owner = original_owner;
    if let Some(source) = &mut source {
        source.owner = original_owner;
    }

    Ok(ReplaceJobPlan {
        replace_job: Some(replace_job_plan::ReplaceJob::ReplaceTable(
            replace_job_plan::ReplaceTable {
                table: Some(table.to_prost()),
                source: source.map(|s| s.to_prost()),
                job_type: job_type as _,
            },
        )),
        fragment_graph: Some(graph),
    })
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use risingwave_common::catalog::{ColumnCatalog, ColumnDesc, ColumnId};
    use risingwave_common::types::DataType;
    use risingwave_pb::ddl_service::replace_job_plan::{ReplaceJob, ReplaceTable};
    use tokio::sync::watch;

    use super::*;

    fn replacement(job: Option<ReplaceJob>) -> ReplaceTable {
        let Some(ReplaceJob::ReplaceTable(table)) = job else {
            panic!("expected a table replacement");
        };
        table
    }

    fn request(
        table: &TableCatalog,
        expected_table_version: Option<u64>,
        names: &[&str],
    ) -> GetTableReplacePlanRequest {
        GetTableReplacePlanRequest {
            database_id: table.database_id,
            table_id: table.id,
            expected_table_version,
            table_visible_by_catalog_version: None,
            cdc_table_change: Some(TableSchemaChange {
                columns: names
                    .iter()
                    .map(|&name| {
                        ColumnCatalog::visible(ColumnDesc::named(
                            name,
                            ColumnId::placeholder(),
                            DataType::Int32,
                        ))
                        .to_protobuf()
                    })
                    .collect(),
                ..Default::default()
            }),
        }
    }

    #[tokio::test]
    async fn replacement_planning_only_waits_for_the_target_table() {
        let (tx, rx) = watch::channel(99);
        let frontend = SessionManagerImpl::mock(rx);
        let database_id = 0.into();
        let session = frontend.create_dummy_session(database_id).unwrap();
        for name in ["a", "b"] {
            session
                .clone()
                .run_statement(
                    format!("create table {name} (id int primary key)").into(),
                    vec![],
                )
                .await
                .unwrap();
        }
        let a = session
            .get_table_by_name("a", database_id, 1.into())
            .unwrap();
        let b = session
            .get_table_by_name("b", database_id, 1.into())
            .unwrap();
        frontend.end_session(&session);

        // A's replacement has not reached this frontend. B is already current.
        let mut waiting = Box::pin(get_new_table_plan(
            &frontend,
            request(&a, Some(a.version_id().unwrap() + 1), &["id", "c1", "c2"]),
        ));
        assert!(waiting.as_mut().now_or_never().is_none());
        // B is present, so unrelated pending catalog updates must not delay it.
        let mut req = request(&b, b.version_id(), &["id", "c1"]);
        req.table_visible_by_catalog_version = Some(101);
        let plan = Box::pin(get_new_table_plan(&frontend, req)).await.unwrap();
        assert_eq!(replacement(plan.replace_job).table.unwrap().id, b.id);

        // Advancing the catalog alone cannot satisfy A's table version requirement.
        tx.send(100).unwrap();
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(tx);
        assert!(waiting.now_or_never().unwrap().is_err());
    }

    #[tokio::test]
    async fn replacement_planning_on_lagging_frontend_uses_preceding_table_version() {
        let (tx, rx) = watch::channel(1);
        let first = SessionManagerImpl::mock(watch::channel(1).1);
        let second = SessionManagerImpl::mock(rx);
        let database_id = 0.into();
        for frontend in [&first, &second] {
            let session = frontend.create_dummy_session(database_id).unwrap();
            session
                .clone()
                .run_statement("create table t (id int primary key)".into(), vec![])
                .await
                .unwrap();
            frontend.end_session(&session);
        }

        let session = second.create_dummy_session(database_id).unwrap();
        let table = session
            .get_table_by_name("t", database_id, 1.into())
            .unwrap();

        // Meta sends the next ADD to a different frontend before it observes the first ADD.
        let plan = Box::pin(get_new_table_plan(
            &first,
            request(&table, table.version_id(), &["id", "c1"]),
        ))
        .await
        .unwrap();
        let change = replacement(plan.replace_job);
        let first_table = change.table.unwrap();
        let first_version = first_table.version.as_ref().unwrap().version;

        // With no required version, the old behavior produces the same table version twice.
        let columns = &["id", "c1", "c2"];
        let stale = Box::pin(get_new_table_plan(&second, request(&table, None, columns)))
            .await
            .unwrap();
        let stale_table = replacement(stale.replace_job).table.unwrap();
        assert_eq!(stale_table.version.unwrap().version, first_version);

        let mut next = Box::pin(get_new_table_plan(
            &second,
            request(&table, Some(first_version), columns),
        ));
        assert!(next.as_mut().now_or_never().is_none());
        tx.send(2).unwrap();
        assert!(next.as_mut().now_or_never().is_none());

        // Apply the first plan to the lagging catalog before publishing its notification.
        {
            let _txn = session.txn_begin_implicit();
            session
                .catalog_writer()
                .unwrap()
                .replace_table(
                    change.source,
                    first_table,
                    plan.fragment_graph.unwrap(),
                    change.job_type.try_into().unwrap(),
                )
                .await
                .unwrap();
        }
        second.end_session(&session);
        tx.send(3).unwrap();
        let second_table = replacement(next.await.unwrap().replace_job).table.unwrap();
        assert_eq!(second_table.version.unwrap().version, first_version + 1);
        assert_eq!(
            second_table
                .columns
                .iter()
                .filter(|col| !col.is_hidden)
                .map(|col| col.column_desc.as_ref().unwrap().name.as_str())
                .collect_vec(),
            *columns
        );
    }

    #[tokio::test]
    async fn replacement_planning_waits_for_an_unobserved_create() {
        let (tx, rx) = watch::channel(1);
        let frontend = SessionManagerImpl::mock(rx);
        let first = SessionManagerImpl::mock(watch::channel(3).1);
        let database_id = 0.into();
        let sql = "create table t (id int primary key)";
        let session = first.create_dummy_session(database_id).unwrap();
        session
            .clone()
            .run_statement(sql.into(), vec![])
            .await
            .unwrap();
        let table = session
            .get_table_by_name("t", database_id, 1.into())
            .unwrap();
        first.end_session(&session);

        let mut req = request(&table, table.version_id(), &["id", "c1"]);
        req.table_visible_by_catalog_version = Some(3);
        let mut waiting = Box::pin(get_new_table_plan(&frontend, req));
        assert!(waiting.as_mut().now_or_never().is_none());
        tx.send(2).unwrap();
        assert!(waiting.as_mut().now_or_never().is_none());

        let session = frontend.create_dummy_session(database_id).unwrap();
        session
            .clone()
            .run_statement(sql.into(), vec![])
            .await
            .unwrap();
        frontend.end_session(&session);
        tx.send(3).unwrap();
        let plan = waiting.await.unwrap();
        assert_eq!(replacement(plan.replace_job).table.unwrap().id, table.id);
    }

    #[tokio::test]
    async fn replacement_planning_stops_waiting_when_the_table_is_dropped() {
        let (tx, rx) = watch::channel(1);
        let frontend = SessionManagerImpl::mock(rx);
        let database_id = 0.into();
        let session = frontend.create_dummy_session(database_id).unwrap();
        session
            .clone()
            .run_statement("create table t (id int primary key)".into(), vec![])
            .await
            .unwrap();
        let table = session
            .get_table_by_name("t", database_id, 1.into())
            .unwrap();
        let mut waiting = Box::pin(get_new_table_plan(
            &frontend,
            request(&table, Some(table.version_id().unwrap() + 1), &["id", "c1"]),
        ));
        assert!(waiting.as_mut().now_or_never().is_none());

        session
            .clone()
            .run_statement("drop table t".into(), vec![])
            .await
            .unwrap();
        frontend.end_session(&session);
        tx.send(2).unwrap();
        let err = waiting
            .now_or_never()
            .expect("the drop notification should end the wait immediately")
            .unwrap_err();
        assert!(err.message().contains("table id not found"));

        // The DROP can also arrive before the first poll, after Meta's lookup.
        let mut req = request(&table, table.version_id(), &["id", "c1"]);
        req.table_visible_by_catalog_version = Some(1);
        let err = Box::pin(get_new_table_plan(&frontend, req))
            .now_or_never()
            .expect("an already observed DROP must not wait for another notification")
            .unwrap_err();
        assert!(err.message().contains("table id not found"));
    }

    #[tokio::test]
    async fn replacement_planning_rejects_a_schema_newer_than_meta_validated() {
        let (_tx, rx) = watch::channel(1);
        let frontend = SessionManagerImpl::mock(rx);
        let database_id = 0.into();
        let session = frontend.create_dummy_session(database_id).unwrap();
        session
            .clone()
            .run_statement(
                "create table t (id int primary key, a int, b int)".into(),
                vec![],
            )
            .await
            .unwrap();
        let table = session
            .get_table_by_name("t", database_id, 1.into())
            .unwrap();

        // Meta validated DROP a. A concurrent DROP b makes the same event a mixed
        // add/drop that would silently restore b if planned against the newer table.
        let req = request(&table, table.version_id(), &["id", "b"]);
        session
            .clone()
            .run_statement("alter table t drop column b".into(), vec![])
            .await
            .unwrap();
        frontend.end_session(&session);

        let err = Box::pin(get_new_table_plan(&frontend, req))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn replacement_planning_preserves_a_revalidated_watermark() {
        let (_tx, rx) = watch::channel(1);
        let frontend = SessionManagerImpl::mock(rx);
        let db = 0.into();
        let session = frontend.create_dummy_session(db).unwrap();
        session.clone().run_statement(
            "create table t (id int primary key, ts int, watermark for ts as ts - 1000 with ttl)".into(),
            vec![],
        ).await.unwrap();
        let table = session.get_table_by_name("t", db, 1.into()).unwrap();
        let mut req = request(&table, table.version_id(), &["id", "ts", "c1"]);
        session
            .clone()
            .run_statement(
                "alter table t alter watermark for ts as ts - 10 with ttl".into(),
                vec![],
            )
            .await
            .unwrap();
        let current = session.get_table_by_name("t", db, 1.into()).unwrap();
        frontend.end_session(&session);

        let err = Box::pin(get_new_table_plan(&frontend, req.clone()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        req.expected_table_version = current.version_id();
        let plan = Box::pin(get_new_table_plan(&frontend, req)).await.unwrap();
        let planned = replacement(plan.replace_job).table.unwrap();
        assert_eq!(
            planned.version.unwrap().version,
            current.version_id().unwrap() + 1
        );
        assert!(
            planned
                .definition
                .contains("WATERMARK FOR ts AS ts - 10 WITH TTL")
        );
        assert!(planned.definition.contains("c1 INT"));
    }

    #[cfg(not(madsim))]
    #[tokio::test(start_paused = true)]
    async fn replacement_planning_times_out_if_observer_stalls() {
        let (_tx, rx) = watch::channel(1);
        let frontend = SessionManagerImpl::mock(rx);
        let request = GetTableReplacePlanRequest {
            expected_table_version: Some(0),
            ..Default::default()
        };
        let err = tokio::time::timeout(
            CDC_TABLE_VERSION_WAIT_TIMEOUT + Duration::from_secs(1),
            get_new_table_plan(&frontend, request),
        )
        .await
        .expect("catalog wait must time out")
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }
}
