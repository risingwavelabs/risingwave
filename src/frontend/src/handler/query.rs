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

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use itertools::Itertools;
use pgwire::pg_field_descriptor::PgFieldDescriptor;
use pgwire::pg_response::{PgResponse, StatementType};
use pgwire::types::Format;
use risingwave_batch::worker_manager::worker_node_manager::WorkerNodeSelector;
use risingwave_common::bail_not_implemented;
use risingwave_common::catalog::{FunctionId, Schema, SecretId};
use risingwave_common::id::ObjectId;
use risingwave_common::session_config::QueryMode;
use risingwave_common::types::{DataType, Datum};
use risingwave_sqlparser::ast::{ObjectName, SetExpr, Statement};

use super::extended_handle::{PortalResult, PrepareStatement, PreparedResult};
use super::{PgResponseStream, RwPgResponse, create_mv, declare_cursor};
use crate::binder::{Binder, BoundCreateView, BoundStatement};
use crate::catalog::TableCatalog;
use crate::catalog::root_catalog::SchemaPath;
#[cfg(feature = "datafusion")]
use crate::datafusion::DfBatchQueryPlanResult;
use crate::error::{ErrorCode, Result, RwError};
use crate::handler::HandlerArgs;
use crate::handler::flush::do_flush;
use crate::handler::util::{DataChunkToRowSetAdapter, to_pg_field};
use crate::optimizer::plan_node::{BatchPlanRef, Explain};
use crate::optimizer::{
    BatchPlanRoot, ExecutionModeDecider, OptimizerContext, OptimizerContextRef, SysTableVisitor,
};
use crate::planner::Planner;
use crate::scheduler::plan_fragmenter::Query;
use crate::scheduler::{
    BatchPlanFragmenter, DistributedQueryStream, ExecutionContext, ExecutionContextRef,
    LocalQueryExecution, LocalQueryStream, ReadSnapshot, SchedulerError,
};
use crate::session::SessionImpl;

/// Choice between running RisingWave's own batch executor (Rw) or a `DataFusion` (DF) logical plan.
pub enum BatchPlanChoice {
    Rw(RwBatchQueryPlanResult),
    #[cfg(feature = "datafusion")]
    Df(DfBatchQueryPlanResult),
}

impl BatchPlanChoice {
    pub fn unwrap_rw(self) -> Result<RwBatchQueryPlanResult> {
        match self {
            BatchPlanChoice::Rw(result) => Ok(result),
            #[cfg(feature = "datafusion")]
            BatchPlanChoice::Df { .. } => {
                risingwave_common::bail!(
                    "Expected RisingWave plan in BatchPlanChoice, but got DataFusion plan"
                )
            }
        }
    }
}

pub async fn handle_query(
    handler_args: HandlerArgs,
    stmt: Statement,
    formats: Vec<Format>,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    wait_for_dml_target_mapping(&session, &stmt).await?;
    let context = OptimizerContext::from_handler_args(handler_args)?;

    #[cfg(feature = "datafusion")]
    {
        // We construct a future manually here to make sure this async function is `Send`.
        // `BatchPlanChoice` is non-Send, and rust cannot prove it has dropped before await point.
        // See more details in https://github.com/rust-lang/rust/issues/128095
        use futures::FutureExt;

        use crate::datafusion::execute_datafusion_plan;

        let future = match gen_batch_plan_by_statement(&session, context.into(), stmt)? {
            BatchPlanChoice::Rw(plan_result) => {
                let plan_fragmenter_result = risingwave_expr::expr_context::TIME_ZONE::sync_scope(
                    session.config().timezone(),
                    || gen_batch_plan_fragmenter(&session, plan_result),
                )?;
                execute_risingwave_plan(session, plan_fragmenter_result, formats).left_future()
            }
            BatchPlanChoice::Df(plan_result) => {
                execute_datafusion_plan(session, plan_result, formats).right_future()
            }
        };
        future.await
    }

    #[cfg(not(feature = "datafusion"))]
    {
        let future = match gen_batch_plan_by_statement(&session, context.into(), stmt)? {
            BatchPlanChoice::Rw(plan_result) => {
                let plan_fragmenter_result = risingwave_expr::expr_context::TIME_ZONE::sync_scope(
                    session.config().timezone(),
                    || gen_batch_plan_fragmenter(&session, plan_result),
                )?;
                execute_risingwave_plan(session, plan_fragmenter_result, formats)
            }
        };
        future.await
    }
}

/// Upper bound for waiting on a table whose DML fragment is being replaced.
const DML_TARGET_MAPPING_WAIT: Duration = Duration::from_secs(10);

/// `ALTER TABLE` removes the streaming mapping of the old DML fragment when its replacement
/// barrier is injected, but publishes the new table catalog only after that barrier commits
/// (and, for Iceberg tables, after the Iceberg schema commit). A DML statement bound in between
/// cannot be scheduled. Wait for the new catalog so the statement binds to the new schema.
pub(super) async fn wait_for_dml_target_mapping(
    session: &SessionImpl,
    stmt: &Statement,
) -> Result<()> {
    let (Statement::Insert { table_name, .. }
    | Statement::Update { table_name, .. }
    | Statement::Delete { table_name, .. }) = stmt
    else {
        return Ok(());
    };
    wait_for_dml_mapping(session, || find_dml_target_by_name(session, table_name)).await
}

/// Waits until the DML fragment of the table returned by `get_table` has a streaming mapping,
/// the wait times out, or the user cancels the statement.
async fn wait_for_dml_mapping(
    session: &SessionImpl,
    get_table: impl Fn() -> Option<Arc<TableCatalog>>,
) -> Result<()> {
    if !dml_mapping_missing(session, get_table().as_deref()) {
        return Ok(());
    }
    // The query execution registers its own cancel handle later. Register one now so that a
    // cancel request received during the wait aborts the statement before any DML runs.
    let mut shutdown_rx = session.reset_cancel_query_flag();
    let deadline =
        tokio::time::Instant::now() + DML_TARGET_MAPPING_WAIT.min(session.statement_timeout());
    let result = loop {
        tokio::select! {
            _ = shutdown_rx.cancelled() => {
                break Err(SchedulerError::QueryCancelled("Cancelled by user".to_owned()).into());
            }
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        if !dml_mapping_missing(session, get_table().as_deref())
            || tokio::time::Instant::now() >= deadline
        {
            break Ok(());
        }
    };
    session.clear_cancel_query_flag();
    result
}

fn find_dml_target_by_name(
    session: &SessionImpl,
    table_name: &ObjectName,
) -> Option<Arc<TableCatalog>> {
    let db_name = session.database();
    let (schema_name, table_name) =
        Binder::resolve_schema_qualified_name(&db_name, table_name).ok()?;
    let search_path = session.config().search_path();
    let user_name = session.user_name();
    let schema_path = SchemaPath::new(schema_name.as_deref(), &search_path, &user_name);
    let reader = session.env().catalog_reader().read_guard();
    let (table, _) = reader
        .get_created_table_by_name(&db_name, schema_path, &table_name)
        .ok()?;
    Some(table.clone())
}

fn dml_mapping_missing(session: &SessionImpl, table: Option<&TableCatalog>) -> bool {
    let Some(table) = table else {
        return false;
    };
    let fragment_id = table.dml_fragment_id.unwrap_or(table.fragment_id);
    session
        .env()
        .worker_node_manager_ref()
        .get_streaming_fragment_mapping(&fragment_id)
        .is_err()
}

/// A prepared DML statement is bound to the table version at parse time. If the table was
/// altered since then, executing it would write with a stale schema, so wait for an in-progress
/// replacement and reject the statement when the version no longer matches.
async fn check_prepared_dml_target(session: &SessionImpl, bound: &BoundStatement) -> Result<()> {
    let (table_id, table_name, bound_version_id) = match bound {
        BoundStatement::Insert(insert) => {
            (insert.table_id, &insert.table_name, insert.table_version_id)
        }
        BoundStatement::Update(update) => {
            (update.table_id, &update.table_name, update.table_version_id)
        }
        BoundStatement::Delete(delete) => {
            (delete.table_id, &delete.table_name, delete.table_version_id)
        }
        _ => return Ok(()),
    };
    let get_table = || {
        let reader = session.env().catalog_reader().read_guard();
        reader.get_any_table_by_id(table_id).ok().cloned()
    };
    wait_for_dml_mapping(session, get_table).await?;
    if let Some(table) = get_table()
        && table.version_id() != Some(bound_version_id)
    {
        return Err(ErrorCode::CatalogError(
            format!(
                "schema of table \"{table_name}\" has changed since the statement was prepared, please prepare the statement again"
            )
            .into(),
        )
        .into());
    }
    Ok(())
}
fn handle_parse_inner(binder: Binder, statement: Statement) -> Result<PrepareStatement> {
    let bound_result = gen_bound(binder, statement.clone())?;

    Ok(PrepareStatement::Prepared(PreparedResult {
        statement,
        bound_result,
    }))
}

pub fn handle_parse_for_batch(
    handler_args: HandlerArgs,
    statement: Statement,
    specified_param_types: Vec<Option<DataType>>,
) -> Result<PrepareStatement> {
    let binder = Binder::new_for_batch(&handler_args.session)
        .with_specified_params_types(specified_param_types);
    handle_parse_inner(binder, statement)
}

pub fn handle_parse_for_stream(
    handler_args: HandlerArgs,
    statement: Statement,
    specified_param_types: Vec<Option<DataType>>,
) -> Result<PrepareStatement> {
    let binder = Binder::new_for_stream(&handler_args.session)
        .with_specified_params_types(specified_param_types);
    handle_parse_inner(binder, statement)
}

/// Execute a "Portal", which is a prepared statement with bound parameters.
pub async fn handle_execute(
    handler_args: HandlerArgs,
    portal: PortalResult,
) -> Result<RwPgResponse> {
    let PortalResult {
        bound_result,
        result_formats,
        statement,
    } = portal;
    match statement {
        Statement::Query(_)
        | Statement::Insert { .. }
        | Statement::Delete { .. }
        | Statement::Update { .. } => {
            // Execute a batch query
            let session = handler_args.session.clone();
            check_prepared_dml_target(&session, &bound_result.bound).await?;
            let plan_fragmenter_result = {
                let context = OptimizerContext::from_handler_args(handler_args)?;
                let plan_result =
                    gen_batch_query_plan(&session, context.into(), bound_result)?.unwrap_rw()?;
                // Time zone is used by Hummock time travel query.
                risingwave_expr::expr_context::TIME_ZONE::sync_scope(
                    session.config().timezone(),
                    || gen_batch_plan_fragmenter(&session, plan_result),
                )?
            };
            execute_risingwave_plan(session, plan_fragmenter_result, result_formats).await
        }
        Statement::CreateView { materialized, .. } if materialized => {
            // Execute a CREATE MATERIALIZED VIEW
            let BoundResult {
                bound,
                dependent_relations,
                dependent_udfs,
                dependent_secrets,
                ..
            } = bound_result;
            let create_mv = if let BoundStatement::CreateView(create_mv) = bound {
                create_mv
            } else {
                unreachable!("expect a BoundStatement::CreateView")
            };
            let BoundCreateView {
                or_replace,
                materialized: _,
                if_not_exists,
                name,
                columns,
                query,
                emit_mode,
                with_options,
            } = *create_mv;
            if or_replace {
                bail_not_implemented!("CREATE OR REPLACE VIEW");
            }

            // Hack: replace the `with_options` with the bounded ones.
            let handler_args = HandlerArgs {
                session: handler_args.session.clone(),
                sql: handler_args.sql.clone(),
                normalized_sql: handler_args.normalized_sql.clone(),
                with_options: crate::WithOptions::try_from(with_options.as_slice())?,
            };

            create_mv::handle_create_mv_bound(
                handler_args,
                if_not_exists,
                name,
                *query,
                dependent_relations,
                dependent_udfs,
                dependent_secrets,
                columns,
                emit_mode,
            )
            .await
        }
        Statement::DeclareCursor { stmt } => match stmt.declare_cursor {
            risingwave_sqlparser::ast::DeclareCursor::Query(_) => {
                let session = handler_args.session.clone();
                let plan_fragmenter_result = {
                    let context = OptimizerContext::from_handler_args(handler_args.clone())?;
                    let plan_result = gen_batch_query_plan(&session, context.into(), bound_result)?
                        .unwrap_rw()?;
                    gen_batch_plan_fragmenter(&session, plan_result)?
                };
                declare_cursor::handle_bound_declare_query_cursor(
                    handler_args,
                    stmt.cursor_name,
                    plan_fragmenter_result,
                )
                .await
            }
            risingwave_sqlparser::ast::DeclareCursor::Subscription(sub_name, rw_timestamp) => {
                declare_cursor::handle_declare_subscription_cursor(
                    handler_args,
                    sub_name,
                    stmt.cursor_name,
                    rw_timestamp,
                )
                .await
            }
        },
        _ => unreachable!(),
    }
}

pub fn gen_batch_plan_by_statement(
    session: &SessionImpl,
    context: OptimizerContextRef,
    stmt: Statement,
) -> Result<BatchPlanChoice> {
    let binder = Binder::new_for_batch(session);
    let bound_result = gen_bound(binder, stmt)?;
    gen_batch_query_plan(session, context, bound_result)
}

#[derive(Clone)]
pub struct BoundResult {
    pub(crate) stmt_type: StatementType,
    pub(crate) must_dist: bool,
    pub(crate) bound: BoundStatement,
    pub(crate) param_types: Vec<DataType>,
    pub(crate) parsed_params: Option<Vec<Datum>>,
    pub(crate) dependent_relations: HashSet<ObjectId>,
    /// TODO(rc): merge with `dependent_relations`
    pub(crate) dependent_udfs: HashSet<FunctionId>,
    pub(crate) dependent_secrets: HashSet<SecretId>,
}

fn gen_bound(mut binder: Binder, stmt: Statement) -> Result<BoundResult> {
    let stmt_type = StatementType::infer_from_statement(&stmt)
        .map_err(|err| RwError::from(ErrorCode::InvalidInputSyntax(err)))?;
    let must_dist = must_run_in_distributed_mode(&stmt)?;

    let bound = binder.bind(stmt)?;

    Ok(BoundResult {
        stmt_type,
        must_dist,
        bound,
        param_types: binder.export_param_types()?,
        parsed_params: None,
        dependent_relations: binder.included_relations().clone(),
        dependent_udfs: binder.included_udfs().clone(),
        dependent_secrets: binder.included_secrets().clone(),
    })
}

pub struct RwBatchQueryPlanResult {
    pub(crate) plan: BatchPlanRef,
    pub(crate) query_mode: QueryMode,
    pub(crate) schema: Schema,
    pub(crate) stmt_type: StatementType,
}

fn gen_batch_query_plan(
    session: &SessionImpl,
    context: OptimizerContextRef,
    bind_result: BoundResult,
) -> Result<BatchPlanChoice> {
    let BoundResult {
        stmt_type,
        must_dist,
        bound,
        ..
    } = bind_result;

    let mut planner = if matches!(bound, BoundStatement::Query(_)) {
        Planner::new_for_batch_dql(context)
    } else {
        Planner::new_for_batch(context)
    };

    let logical = planner.plan(bound)?;
    let schema = logical.schema();
    let optimized_logical = logical.gen_optimized_logical_plan_for_batch()?;

    #[cfg(feature = "datafusion")]
    {
        if session.config().enable_datafusion_engine() {
            use thiserror_ext::AsReport;

            use crate::datafusion::{GenDataFusionPlanError, try_gen_datafusion_plan};

            match try_gen_datafusion_plan(&optimized_logical) {
                Ok(plan) => {
                    return Ok(BatchPlanChoice::Df(DfBatchQueryPlanResult {
                        plan,
                        schema,
                        stmt_type,
                    }));
                }
                Err(GenDataFusionPlanError::MissingIcebergScan) => {}
                Err(err) => {
                    tracing::warn!(
                        "Failed to generate DataFusion plan, fallback to RisingWave plan: {}",
                        err.as_report()
                    );
                }
            }
        }
    }

    let batch_plan = optimized_logical.gen_batch_plan()?;

    let must_local = must_run_in_local_mode(&batch_plan);

    let query_mode = match (must_dist, must_local) {
        (true, true) => {
            return Err(ErrorCode::InternalError(
                "the query is forced to both local and distributed mode by optimizer".to_owned(),
            )
            .into());
        }
        (true, false) => QueryMode::Distributed,
        (false, true) => QueryMode::Local,
        (false, false) => match session.config().query_mode() {
            QueryMode::Auto => determine_query_mode(&batch_plan),
            QueryMode::Local => QueryMode::Local,
            QueryMode::Distributed => QueryMode::Distributed,
        },
    };

    let physical = match query_mode {
        QueryMode::Auto => unreachable!(),
        QueryMode::Local => batch_plan.gen_batch_local_plan()?,
        QueryMode::Distributed => batch_plan.gen_batch_distributed_plan()?,
    };

    let result = RwBatchQueryPlanResult {
        plan: physical,
        query_mode,
        schema,
        stmt_type,
    };
    Ok(BatchPlanChoice::Rw(result))
}

fn must_run_in_distributed_mode(stmt: &Statement) -> Result<bool> {
    fn is_insert_using_select(stmt: &Statement) -> bool {
        fn has_select_query(set_expr: &SetExpr) -> bool {
            match set_expr {
                SetExpr::Select(_) => true,
                SetExpr::Query(query) => has_select_query(&query.body),
                SetExpr::SetOperation { left, right, .. } => {
                    has_select_query(left) || has_select_query(right)
                }
                SetExpr::Values(_) => false,
            }
        }

        matches!(
            stmt,
            Statement::Insert {source, ..} if has_select_query(&source.body)
        )
    }

    let stmt_type = StatementType::infer_from_statement(stmt)
        .map_err(|err| RwError::from(ErrorCode::InvalidInputSyntax(err)))?;

    Ok(matches!(
        stmt_type,
        StatementType::UPDATE
            | StatementType::DELETE
            | StatementType::UPDATE_RETURNING
            | StatementType::DELETE_RETURNING
    ) | is_insert_using_select(stmt))
}

fn must_run_in_local_mode(batch_plan: &BatchPlanRoot) -> bool {
    SysTableVisitor::has_sys_table(batch_plan)
}

fn determine_query_mode(batch_plan: &BatchPlanRoot) -> QueryMode {
    if ExecutionModeDecider::run_in_local_mode(batch_plan) {
        QueryMode::Local
    } else {
        QueryMode::Distributed
    }
}

pub struct BatchPlanFragmenterResult {
    pub(crate) plan_fragmenter: BatchPlanFragmenter,
    pub(crate) query_mode: QueryMode,
    pub(crate) schema: Schema,
    pub(crate) stmt_type: StatementType,
    /// Per-query override, used to keep subscription snapshots pinned through execution.
    pub(crate) snapshot_override: Option<ReadSnapshot>,
}

pub fn gen_batch_plan_fragmenter(
    session: &SessionImpl,
    plan_result: RwBatchQueryPlanResult,
) -> Result<BatchPlanFragmenterResult> {
    gen_batch_plan_fragmenter_with_snapshot(session, plan_result, None)
}

pub fn gen_batch_plan_fragmenter_with_snapshot(
    session: &SessionImpl,
    plan_result: RwBatchQueryPlanResult,
    snapshot_override: Option<ReadSnapshot>,
) -> Result<BatchPlanFragmenterResult> {
    let RwBatchQueryPlanResult {
        plan,
        query_mode,
        schema,
        stmt_type,
        ..
    } = plan_result;

    tracing::trace!(
        "Generated query plan: {:?}, query_mode:{:?}",
        plan.explain_to_string(),
        query_mode
    );
    let worker_node_manager_reader =
        WorkerNodeSelector::new(session.env().worker_node_manager_ref());
    let plan_fragmenter = BatchPlanFragmenter::new(
        worker_node_manager_reader,
        session.env().catalog_reader().clone(),
        session.config().batch_parallelism().0,
        plan,
    )?;

    Ok(BatchPlanFragmenterResult {
        plan_fragmenter,
        query_mode,
        schema,
        stmt_type,
        snapshot_override,
    })
}

pub async fn create_stream(
    session: Arc<SessionImpl>,
    plan_fragmenter_result: BatchPlanFragmenterResult,
    formats: Vec<Format>,
) -> Result<(PgResponseStream, Vec<PgFieldDescriptor>)> {
    let BatchPlanFragmenterResult {
        plan_fragmenter,
        query_mode,
        schema,
        stmt_type,
        snapshot_override,
    } = plan_fragmenter_result;

    let mut can_timeout_cancel = true;
    // Acquire the write guard for DML statements.
    match stmt_type {
        StatementType::INSERT
        | StatementType::INSERT_RETURNING
        | StatementType::DELETE
        | StatementType::DELETE_RETURNING
        | StatementType::UPDATE
        | StatementType::UPDATE_RETURNING => {
            session.txn_write_guard()?;
            can_timeout_cancel = false;
        }
        _ => {}
    }

    let query = plan_fragmenter.generate_complete_query().await?;
    tracing::trace!("Generated query after plan fragmenter: {:?}", &query);

    let pg_descs = schema
        .fields()
        .iter()
        .map(to_pg_field)
        .collect::<Vec<PgFieldDescriptor>>();
    let column_types = schema.fields().iter().map(|f| f.data_type()).collect_vec();

    let row_stream = match query_mode {
        QueryMode::Auto => unreachable!(),
        QueryMode::Local => PgResponseStream::LocalQuery(DataChunkToRowSetAdapter::new(
            local_execute(
                session.clone(),
                query,
                can_timeout_cancel,
                snapshot_override,
            )
            .await?,
            column_types,
            formats,
            session.clone(),
        )),
        // Local mode do not support cancel tasks.
        QueryMode::Distributed => {
            PgResponseStream::DistributedQuery(DataChunkToRowSetAdapter::new(
                distribute_execute(
                    session.clone(),
                    query,
                    can_timeout_cancel,
                    snapshot_override,
                )
                .await?,
                column_types,
                formats,
                session.clone(),
            ))
        }
    };

    Ok((row_stream, pg_descs))
}

async fn execute_risingwave_plan(
    session: Arc<SessionImpl>,
    plan_fragmenter_result: BatchPlanFragmenterResult,
    formats: Vec<Format>,
) -> Result<RwPgResponse> {
    // Used in counting row count.
    let first_field_format = formats.first().copied().unwrap_or(Format::Text);
    let query_mode = plan_fragmenter_result.query_mode;
    let stmt_type = plan_fragmenter_result.stmt_type;

    let query_start_time = Instant::now();
    let (row_stream, pg_descs) =
        create_stream(session.clone(), plan_fragmenter_result, formats).await?;

    // We need to do some post work after the query is finished and before the `Complete` response
    // it sent. This is achieved by the `callback` in `PgResponse`.
    let callback = async move {
        // Implicitly flush the writes.
        if session.config().implicit_flush() && stmt_type.is_dml() {
            do_flush(&session).await?;
        }

        // update some metrics
        match query_mode {
            QueryMode::Auto => unreachable!(),
            QueryMode::Local => {
                session
                    .env()
                    .frontend_metrics
                    .latency_local_execution
                    .observe(query_start_time.elapsed().as_secs_f64());

                session
                    .env()
                    .frontend_metrics
                    .query_counter_local_execution
                    .inc();
            }
            QueryMode::Distributed => {
                session
                    .env()
                    .query_manager()
                    .query_metrics
                    .query_latency
                    .observe(query_start_time.elapsed().as_secs_f64());

                session
                    .env()
                    .query_manager()
                    .query_metrics
                    .completed_query_counter
                    .inc();
            }
        }

        Ok(())
    };

    Ok(PgResponse::builder(stmt_type)
        .row_cnt_format_opt(Some(first_field_format))
        .values(row_stream, pg_descs)
        .callback(callback)
        .into())
}

pub async fn distribute_execute(
    session: Arc<SessionImpl>,
    query: Query,
    can_timeout_cancel: bool,
    snapshot_override: Option<ReadSnapshot>,
) -> Result<DistributedQueryStream> {
    let timeout = if cfg!(madsim) {
        None
    } else if can_timeout_cancel {
        Some(session.statement_timeout())
    } else {
        None
    };
    let execution_context: ExecutionContextRef =
        ExecutionContext::new(session.clone(), timeout).into();
    let query_manager = session.env().query_manager().clone();

    query_manager
        .schedule(execution_context, query, snapshot_override)
        .await
        .map_err(|err| err.into())
}

pub async fn local_execute(
    session: Arc<SessionImpl>,
    mut query: Query,
    can_timeout_cancel: bool,
    snapshot_override: Option<ReadSnapshot>,
) -> Result<LocalQueryStream> {
    let timeout = if cfg!(madsim) {
        None
    } else if can_timeout_cancel {
        Some(session.statement_timeout())
    } else {
        None
    };
    let front_env = session.env();

    let snapshot = snapshot_override.unwrap_or_else(|| session.pinned_snapshot());

    snapshot.fill_batch_query_epoch(&mut query)?;

    let execution = LocalQueryExecution::new(query, front_env.clone(), session, timeout);

    Ok(execution.stream_rows())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use risingwave_sqlparser::parser::Parser;

    use super::*;
    use crate::handler::extended_handle::handle_parse;
    use crate::test_utils::LocalFrontend;

    fn parse(sql: &str) -> Statement {
        Parser::parse_sql(sql).unwrap().remove(0)
    }

    #[tokio::test]
    async fn test_dml_mapping_wait_observes_cancel() {
        let frontend = LocalFrontend::new(Default::default()).await;
        frontend.run_sql("create table t (v int);").await.unwrap();
        let session = frontend.session_ref();
        let stmt = parse("insert into t values (1);");
        // The mock environment has no streaming fragment mappings, so the wait cannot finish
        // until it times out or is cancelled.
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(wait_for_dml_target_mapping(&session, &stmt), async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                session.cancel_current_query();
            })
        })
        .await
        .expect("the wait should stop on cancel");
        let err = result.unwrap_err().to_string();
        assert!(err.contains("cancelled"), "{err}");
    }

    #[tokio::test]
    async fn test_prepared_dml_rejected_after_table_altered() {
        let frontend = LocalFrontend::new(Default::default()).await;
        frontend.run_sql("create table t (v int);").await.unwrap();
        let session = frontend.session_ref();
        session
            .set_config("statement_timeout", "100".to_owned())
            .unwrap();

        let PrepareStatement::Prepared(prepared) = handle_parse(
            session.clone(),
            parse("insert into t values ($1);"),
            vec![Some(DataType::Int32)],
        )
        .await
        .unwrap() else {
            panic!("expect a prepared statement");
        };
        check_prepared_dml_target(&session, &prepared.bound_result.bound)
            .await
            .unwrap();

        frontend
            .run_sql("alter table t add column w int;")
            .await
            .unwrap();
        let err = check_prepared_dml_target(&session, &prepared.bound_result.bound)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("has changed since the statement was prepared"),
            "{err}"
        );
    }
}
