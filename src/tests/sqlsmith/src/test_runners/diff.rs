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

//! Provides E2E Test runner functionality.

use anyhow::bail;
use itertools::Itertools;
use rand::Rng;
use risingwave_sqlparser::ast::Statement;
use similar::{ChangeTag, TextDiff};
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::config::Configuration;
use crate::test_runners::utils::{
    Result, create_base_tables, create_mviews, drop_mview_table, drop_tables, format_drop_mview,
    generate_rng, populate_tables, run_query, run_query_inner, set_variable, update_base_tables,
};
use crate::{Table, differential_sql_gen};

/// Number of mviews which share one round of changes to the base tables.
const MVIEWS_PER_ROUND: usize = 10;
/// Number of rows inserted into each base table per round.
const ROWS_PER_ROUND: usize = 10;

/// A pair of equivalent batch and stream queries. The mview of the stream query has been created.
struct DiffCase {
    id: usize,
    batch: String,
    stream: String,
    mview: Table,
}

/// Differential testing for batch and stream.
///
/// The base tables are changed after the mviews are created, so that the results of the mviews
/// depend on both backfilling and incremental computation.
pub async fn run_differential_testing(
    client: &Client,
    testdata: &str,
    count: usize,
    config: &Configuration,
    seed: u64,
) -> Result<()> {
    let mut rng = generate_rng(seed);

    set_variable(client, "RW_IMPLICIT_FLUSH", "TRUE").await;
    set_variable(client, "QUERY_MODE", "DISTRIBUTED").await;
    tracing::info!("Set session variables");

    let base_tables = create_base_tables(testdata, client).await.unwrap();

    let rows_per_table = 50;
    let mut inserts = populate_tables(
        client,
        &mut rng,
        base_tables.clone(),
        rows_per_table,
        config,
    )
    .await;
    tracing::info!("Populated base tables");

    let (tables, _mviews) = create_mviews(&mut rng, base_tables.clone(), client, config)
        .await
        .unwrap();
    tracing::info!("Created tables");

    // Generate an update for some inserts, on the corresponding table.
    update_base_tables(client, &mut rng, &base_tables, &inserts, config).await;
    tracing::info!("Ran updates");

    for start in (0..count).step_by(MVIEWS_PER_ROUND) {
        let mut cases = vec![];
        for id in start..count.min(start + MVIEWS_PER_ROUND) {
            cases.extend(create_diff_case(&mut rng, tables.clone(), client, id, config).await?);
        }

        let new_inserts =
            change_base_tables(client, &mut rng, &base_tables, &inserts, config).await;
        inserts.extend(new_inserts);

        for case in &cases {
            diff_stream_and_batch(client, case).await?;
        }
    }

    drop_tables(testdata, client).await;
    tracing::info!("[EXECUTION SUCCESS]");
    Ok(())
}

/// Insert, update and delete some rows of the base tables. Returns the insert statements.
async fn change_base_tables(
    client: &Client,
    rng: &mut impl Rng,
    base_tables: &[Table],
    inserts: &[Statement],
    config: &Configuration,
) -> Vec<Statement> {
    // Flush once at the end instead of after every statement to save time.
    set_variable(client, "RW_IMPLICIT_FLUSH", "FALSE").await;
    let new_inserts =
        populate_tables(client, rng, base_tables.to_vec(), ROWS_PER_ROUND, config).await;
    update_base_tables(client, rng, base_tables, inserts, config).await;
    client.simple_query("FLUSH").await.unwrap();
    set_variable(client, "RW_IMPLICIT_FLUSH", "TRUE").await;
    new_inserts
}

/// Generate a pair of batch and stream queries, and create the mview of the stream query.
/// Returns `None` if the mview is skipped.
async fn create_diff_case(
    rng: &mut impl Rng,
    mvs_and_base_tables: Vec<Table>,
    client: &Client,
    id: usize,
    config: &Configuration,
) -> Result<Option<DiffCase>> {
    let mview_name = format!("stream_{}", id);
    let (batch, stream, mview) =
        differential_sql_gen(rng, mvs_and_base_tables, &mview_name, config)?;
    tracing::info!("[RUN CREATE MVIEW id={}]: {}", id, stream);
    let skip_count = run_query(12, client, &stream).await?;
    if skip_count > 0 {
        drop_diff_mview(client, id, &mview).await;
        return Ok(None);
    }
    Ok(Some(DiffCase {
        id,
        batch,
        stream,
        mview,
    }))
}

async fn drop_diff_mview(client: &Client, id: usize, mview: &Table) {
    tracing::info!("[RUN DROP MVIEW id={}]: {}", id, format_drop_mview(mview));
    drop_mview_table(mview, client).await;
}

/// Compare the content of the mview with the result of the batch query, then drop the mview.
async fn diff_stream_and_batch(client: &Client, case: &DiffCase) -> Result<()> {
    let DiffCase {
        id,
        batch,
        stream,
        mview,
    } = case;

    let select = format!("SELECT * FROM {}", mview.name);
    tracing::info!("[RUN SELECT * FROM MVIEW id={}]: {}", id, select);
    let (skip_count, stream_result) = run_query_inner(12, client, &select, true).await?;
    if skip_count > 0 {
        bail!("SQL should not fail: {:?}", select)
    }

    tracing::info!("[RUN - BATCH QUERY id={}]: {}", id, batch);
    let (skip_count, batch_result) = run_query_inner(12, client, batch, true).await?;
    if skip_count > 0 {
        drop_diff_mview(client, *id, mview).await;
        return Ok(());
    }
    let n_stream_rows = count_rows(&stream_result);
    let n_batch_rows = count_rows(&batch_result);
    let formatted_stream_rows = format_rows(&stream_result);
    let formatted_batch_rows = format_rows(&batch_result);
    tracing::debug!(
        "[COMPARE - STREAM_FORMATTED_ROW id={}]: {formatted_stream_rows}",
        id,
    );
    tracing::debug!(
        "[COMPARE - BATCH_FORMATTED_ROW id={}]: {formatted_batch_rows}",
        id,
    );

    let diff = TextDiff::from_lines(&formatted_batch_rows, &formatted_stream_rows);

    let diff: String = diff
        .iter_all_changes()
        .filter_map(|change| match change.tag() {
            ChangeTag::Delete => Some(format!("-{}", change)),
            ChangeTag::Insert => Some(format!("+{}", change)),
            ChangeTag::Equal => None,
        })
        .collect();

    if diff.is_empty() {
        tracing::info!("[PASSED DIFF id={}, rows_compared={n_stream_rows}]", id);
        drop_diff_mview(client, *id, mview).await;
        Ok(())
    } else {
        bail!(
            "
Different results for batch and stream:

BATCH SQL:
{batch}

STREAM SQL:
{stream}

SELECT FROM STREAM SQL:
{select}

BATCH_ROW_LEN:
{n_batch_rows}

STREAM_ROW_LEN:
{n_stream_rows}

BATCH_ROWS:
{formatted_batch_rows}

STREAM_ROWS:
{formatted_stream_rows}

ROW DIFF (+/-):
{diff}
",
        )
    }
}

/// The messages also contain the row description and the command completion.
fn count_rows(messages: &[SimpleQueryMessage]) -> usize {
    messages
        .iter()
        .filter(|message| matches!(message, SimpleQueryMessage::Row(_)))
        .count()
}

/// Format + sort rows so they can be diffed.
fn format_rows(rows: &[SimpleQueryMessage]) -> String {
    rows.iter()
        .filter_map(|r| match r {
            SimpleQueryMessage::Row(row) => {
                let n_cols = row.columns().len();
                let formatted_row: String = (0..n_cols)
                    .map(|i| format!("{:#?}", row.get(i).unwrap_or("NULL")))
                    .join(", ");
                Some(formatted_row)
            }
            SimpleQueryMessage::RowDescription(_) => None,
            SimpleQueryMessage::CommandComplete(_n_rows) => None,
            _ => unreachable!(),
        })
        .sorted()
        .join("\n")
}
