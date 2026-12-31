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

use std::sync::Arc;

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::Field;
use risingwave_common::session_config::QueryMode;
use risingwave_common::util::epoch::Epoch;
use risingwave_sqlparser::ast::{
    DeclareCursorStatement, Ident, ObjectName, Query, Since, Statement,
};

use super::RwPgResponse;
use super::query::{
    BatchPlanChoice, BatchPlanFragmenterResult, gen_batch_plan_by_statement,
    gen_batch_plan_fragmenter,
};
use super::util::convert_unix_millis_to_logstore_u64;
use crate::error::{ErrorCode, Result};
use crate::handler::HandlerArgs;
use crate::handler::query::{distribute_execute, local_execute};
use crate::session::SessionImpl;
use crate::session::cursor_manager::CursorDataChunkStream;
use crate::{Binder, OptimizerContext};

pub async fn handle_declare_cursor(
    handler_args: HandlerArgs,
    stmt: DeclareCursorStatement,
) -> Result<RwPgResponse> {
    match stmt.declare_cursor {
        risingwave_sqlparser::ast::DeclareCursor::Query(query) => {
            handle_declare_query_cursor(handler_args, stmt.cursor_name, query).await
        }
        risingwave_sqlparser::ast::DeclareCursor::Subscription(sub_name, rw_timestamp) => {
            handle_declare_subscription_cursor(
                handler_args,
                sub_name,
                stmt.cursor_name,
                rw_timestamp,
            )
            .await
        }
    }
}
pub async fn handle_declare_subscription_cursor(
    handler_args: HandlerArgs,
    sub_name: ObjectName,
    cursor_name: Ident,
    rw_timestamp: Since,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let subscription = {
        let db_name = &session.database();
        let (sub_schema_name, sub_name) =
            Binder::resolve_schema_qualified_name(db_name, &sub_name)?;
        session.get_subscription_by_name(sub_schema_name, &sub_name)?
    };
    let retention_seconds = match (
        subscription.cross_db_downstream_job_id,
        subscription.retention_seconds,
    ) {
        (Some(_), _) => {
            return Err(ErrorCode::InvalidInputSyntax(
                "internal cross-database subscriptions cannot be used by cursors".to_owned(),
            )
            .into());
        }
        (None, Some(retention_seconds)) => retention_seconds,
        (None, None) => {
            return Err(ErrorCode::InternalError(
                "user subscription has no retention time".to_owned(),
            )
            .into());
        }
    };
    // Start the first query of cursor, which includes querying the table and querying the subscription's logstore
    let start_rw_timestamp = match rw_timestamp {
        risingwave_sqlparser::ast::Since::TimestampMsNum(start_rw_timestamp) => {
            check_cursor_unix_millis(start_rw_timestamp, retention_seconds)?;
            Some(convert_unix_millis_to_logstore_u64(start_rw_timestamp))
        }
        risingwave_sqlparser::ast::Since::ProcessTime => Some(Epoch::now().0),
        risingwave_sqlparser::ast::Since::Begin => {
            let min_unix_millis = Epoch::now().as_unix_millis() - retention_seconds * 1000;
            let subscription_build_millis = subscription.created_at_epoch.unwrap().as_unix_millis();
            let min_unix_millis = std::cmp::max(min_unix_millis, subscription_build_millis);
            Some(convert_unix_millis_to_logstore_u64(min_unix_millis))
        }
        risingwave_sqlparser::ast::Since::Full => None,
    };
    let subscription_schema_id = subscription.schema_id;
    let subscription_name = subscription.name.clone();
    // Create cursor based on the response
    if let Err(e) = session
        .get_cursor_manager()
        .add_subscription_cursor(
            cursor_name.real_value(),
            start_rw_timestamp,
            subscription.dependent_table_id,
            retention_seconds,
            subscription_schema_id,
            subscription_name,
            &handler_args,
        )
        .await
    {
        session
            .env()
            .cursor_metrics
            .subscription_cursor_error_count
            .inc();
        return Err(e);
    }

    Ok(PgResponse::empty_result(StatementType::DECLARE_CURSOR))
}

fn check_cursor_unix_millis(unix_millis: u64, retention_seconds: u64) -> Result<()> {
    let now = Epoch::now().as_unix_millis();
    let min_unix_millis = now - retention_seconds * 1000;
    if unix_millis > now {
        return Err(ErrorCode::CatalogError(
            "rw_timestamp is too large, need to be less than the current unix_millis"
                .to_owned()
                .into(),
        )
        .into());
    }
    if unix_millis < min_unix_millis {
        return Err(ErrorCode::CatalogError("rw_timestamp is too small, need to be large than the current unix_millis - subscription's retention time".to_owned().into()).into());
    }
    Ok(())
}

async fn handle_declare_query_cursor(
    handler_args: HandlerArgs,
    cursor_name: Ident,
    query: Box<Query>,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let context = OptimizerContext::from_handler_args(handler_args)?;
    let declare = declare_query_cursor(
        session.clone(),
        cursor_name,
        gen_batch_plan_by_statement(&session, context.into(), Statement::Query(query))?,
    )?;
    declare.await
}

// Consume the non-Send batch plan before returning the future, as for ordinary batch queries.
pub(super) fn declare_query_cursor(
    session: Arc<SessionImpl>,
    cursor_name: Ident,
    plan: BatchPlanChoice,
) -> Result<impl Future<Output = Result<RwPgResponse>> + Send> {
    #[cfg(feature = "datafusion")]
    use futures::FutureExt;

    let stream = match plan {
        BatchPlanChoice::Rw(plan) => {
            let plan = gen_batch_plan_fragmenter(&session, plan)?;
            let stream = create_chunk_stream_for_cursor(session.clone(), plan);
            #[cfg(feature = "datafusion")]
            let stream = stream.left_future();
            stream
        }
        #[cfg(feature = "datafusion")]
        BatchPlanChoice::Df(plan) => {
            let session = session.clone();
            async move {
                let chunks =
                    crate::datafusion::stream_datafusion_plan(&session, &plan, false).await?;
                Ok((
                    CursorDataChunkStream::LocalDataChunk(Some(chunks)),
                    plan.schema.fields,
                ))
            }
            .right_future()
        }
    };

    Ok(async move {
        let (chunk_stream, fields) = stream.await?;
        session
            .get_cursor_manager()
            .add_query_cursor(cursor_name.real_value(), chunk_stream, fields)
            .await?;
        Ok(PgResponse::empty_result(StatementType::DECLARE_CURSOR))
    })
}

pub async fn create_chunk_stream_for_cursor(
    session: Arc<SessionImpl>,
    plan_fragmenter_result: BatchPlanFragmenterResult,
) -> Result<(CursorDataChunkStream, Vec<Field>)> {
    let BatchPlanFragmenterResult {
        plan_fragmenter,
        query_mode,
        schema,
        snapshot_override,
        ..
    } = plan_fragmenter_result;

    let can_timeout_cancel = true;

    let query = plan_fragmenter.generate_complete_query().await?;
    tracing::trace!("Generated query after plan fragmenter: {:?}", &query);

    Ok((
        match query_mode {
            QueryMode::Auto => unreachable!(),
            QueryMode::Local => CursorDataChunkStream::LocalDataChunk(Some(
                local_execute(
                    session.clone(),
                    query,
                    can_timeout_cancel,
                    snapshot_override,
                )
                .await?,
            )),
            QueryMode::Distributed => CursorDataChunkStream::DistributedDataChunk(Some(
                distribute_execute(
                    session.clone(),
                    query,
                    can_timeout_cancel,
                    snapshot_override,
                )
                .await?,
            )),
        },
        schema.fields.clone(),
    ))
}
