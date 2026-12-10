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

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use rand::{RngExt as _, rng as thread_rng};
use risingwave_sqlparser::ast::{
    AstOption, CreateSink, CteInner, DropMode, Ident, ObjectName, ObjectType, Query, SetExpr,
    Statement, TableFactor,
};
use risingwave_sqlparser::parser::Parser;
use sqllogictest::{
    Condition, Connection, DefaultColumnType, Location, QueryExpect, Record, StatementExpect,
};

use super::MAX_RETRY;
use super::runner::is_recovery_error;
use crate::client::RisingWave;
use crate::cluster::{Cluster, KillOpts};

const PROGRESS_POLL_INTERVAL: Duration = Duration::from_millis(100);
const PROGRESS_POLL_ATTEMPTS: usize = 600;

#[derive(Default)]
struct CoverageStats {
    selected: usize,
    skipped: usize,
}

#[derive(Default)]
struct CrossDbBlacklist {
    entries: HashMap<String, BlacklistEntry>,
}

struct BlacklistEntry {
    reason: String,
    runtime_failure: bool,
}

impl CrossDbBlacklist {
    fn load(path: Option<&str>) -> Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };

        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read cross-database blacklist {path}"))?;
        let mut entries = HashMap::new();
        let mut current_reason = None;
        for (line_index, raw_line) in content.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            if let Some(comment) = line.strip_prefix('#') {
                let comment = comment.trim();
                if comment.is_empty() {
                    bail!("empty reason at {path}:{}", line_index + 1);
                }
                let (runtime_failure, reason) = match comment.strip_prefix("runtime:") {
                    Some(reason) => (true, reason.trim()),
                    None => (false, comment),
                };
                if reason.is_empty() {
                    bail!("empty reason at {path}:{}", line_index + 1);
                }
                current_reason = Some(BlacklistEntry {
                    reason: reason.to_owned(),
                    runtime_failure,
                });
                continue;
            }

            let reason = current_reason.as_ref().ok_or_else(|| {
                anyhow!(
                    "blacklist entry `{line}` at {path}:{} has no preceding reason comment",
                    line_index + 1
                )
            })?;
            let normalized = normalize_path(Path::new(line));
            if !Path::new(line).is_file() {
                bail!("blacklisted cross-database SLT does not exist: {line}");
            }
            if entries
                .insert(
                    normalized,
                    BlacklistEntry {
                        reason: reason.reason.clone(),
                        runtime_failure: reason.runtime_failure,
                    },
                )
                .is_some()
            {
                bail!("duplicate cross-database blacklist entry: {line}");
            }
        }
        Ok(Self { entries })
    }

    fn entry(&self, path: &Path) -> Option<&BlacklistEntry> {
        self.entries.get(&normalize_path(path))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RelationKey {
    schema: String,
    name: String,
}

impl RelationKey {
    fn from_object_name(name: &ObjectName) -> Result<Self> {
        match name.0.as_slice() {
            [name] => Ok(Self {
                schema: "public".to_owned(),
                name: name.real_value(),
            }),
            [schema, name] => Ok(Self {
                schema: schema.real_value(),
                name: name.real_value(),
            }),
            _ => bail!("database-qualified relation names are not supported"),
        }
    }

    fn sql_name(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.name))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RelationKind {
    Table,
    MaterializedView,
}

#[derive(Clone, Debug)]
struct LogicalRelation {
    key: RelationKey,
    physical_database: String,
    relation_id: i32,
    kind: RelationKind,
    dependencies: Vec<ProgressDependency>,
}

#[derive(Clone, Debug)]
struct ProgressDependency {
    upstream: RelationKey,
    progress_table_id: i32,
}

struct FailureInjector {
    cluster: Arc<Cluster>,
    kill_opts: KillOpts,
}

impl FailureInjector {
    fn new(cluster: Arc<Cluster>, kill_opts: KillOpts) -> Self {
        Self { cluster, kill_opts }
    }

    async fn maybe_kill(&self, phase: &str, database: &str) -> Result<()> {
        let enabled = self.kill_opts.kill_meta
            || self.kill_opts.kill_frontend
            || self.kill_opts.kill_compute
            || self.kill_opts.kill_compactor;
        if enabled && thread_rng().random_bool(self.kill_opts.kill_rate as f64) {
            tracing::info!(phase, "injecting cross-database SLT recovery failure");
            self.cluster.kill_node(&self.kill_opts).await;
            // Match the existing recovery SLT runner: give the heartbeat and worker-membership
            // paths time to observe the failure before accepting a RUNNING recovery status. Without
            // this fence, a batch query can still be scheduled to the just-killed compute node.
            tokio::time::sleep(Duration::from_secs(15)).await;
            for _ in 0..2000 {
                if let Ok(rw) = RisingWave::connect("frontend".into(), database.to_owned()).await
                    && let Ok(row) = rw
                        .pg_client()
                        .query_one("SELECT rw_recovery_status()", &[])
                        .await
                    && row.get::<_, String>(0) == "RUNNING"
                {
                    return Ok(());
                }
                tokio::time::sleep(PROGRESS_POLL_INTERVAL).await;
            }
            bail!("timed out waiting for database {database} recovery after {phase}");
        }
        Ok(())
    }
}

struct CrossDbFileState {
    source_database: String,
    current_database: String,
    next_mv_database_id: usize,
    relations: HashMap<RelationKey, LogicalRelation>,
    relation_by_id: HashMap<i32, RelationKey>,
    mv_creation_order: Vec<RelationKey>,
    created_mv_databases: Vec<String>,
}

impl CrossDbFileState {
    fn new(source_database: String) -> Self {
        Self {
            current_database: "dev".to_owned(),
            source_database,
            next_mv_database_id: 0,
            relations: HashMap::new(),
            relation_by_id: HashMap::new(),
            mv_creation_order: Vec::new(),
            created_mv_databases: Vec::new(),
        }
    }

    fn next_mv_database(&mut self, file_id: usize) -> String {
        let id = self.next_mv_database_id;
        self.next_mv_database_id += 1;
        format!("__cross_db_slt_{file_id}_mv_{id}")
    }

    fn insert_relation(&mut self, relation: LogicalRelation) -> Result<()> {
        if self.relations.contains_key(&relation.key) {
            bail!("relation {} already exists", relation.key.sql_name());
        }
        self.relation_by_id
            .insert(relation.relation_id, relation.key.clone());
        if relation.kind == RelationKind::MaterializedView {
            self.mv_creation_order.push(relation.key.clone());
        }
        self.relations.insert(relation.key.clone(), relation);
        Ok(())
    }

    fn remove_relation(&mut self, key: &RelationKey) -> Option<LogicalRelation> {
        let relation = self.relations.remove(key)?;
        self.relation_by_id.remove(&relation.relation_id);
        Some(relation)
    }
}

/// Validate and print the cross-database SLT selection without starting a cluster.
pub fn report_cross_db_slt_coverage(glob: &str, blacklist_path: Option<&str>) -> Result<()> {
    let blacklist = CrossDbBlacklist::load(blacklist_path)?;
    let mut stats = CoverageStats::default();
    for file in glob::glob(glob).context("failed to read glob pattern")? {
        let path = file.context("failed to read glob entry")?;
        let records = sqllogictest::parse_file(&path)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        if let Some(reason) = selection_skip_reason(&path, &records, &blacklist)? {
            stats.skipped += 1;
            println!("[skip cross-db] {}: {reason}", path.display());
        } else {
            stats.selected += 1;
            println!("[run cross-db] {}", path.display());
        }
    }
    println!(
        "[cross-db coverage] selected={}, skipped={}",
        stats.selected, stats.skipped
    );
    Ok(())
}

/// Run `SQLLogicTests` with every materialized view physically placed in its own database.
pub async fn run_cross_db_slt_task(
    cluster: Arc<Cluster>,
    glob: &str,
    blacklist_path: Option<&str>,
    kill_opts: KillOpts,
) -> Result<()> {
    let blacklist = CrossDbBlacklist::load(blacklist_path)?;
    let failure_injector = FailureInjector::new(cluster, kill_opts);
    let mut stats = CoverageStats::default();
    for (file_id, file) in glob::glob(glob)
        .context("failed to read glob pattern")?
        .enumerate()
    {
        let path = file.context("failed to read glob entry")?;
        let records = sqllogictest::parse_file(&path)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        if let Some(reason) = selection_skip_reason(&path, &records, &blacklist)? {
            stats.skipped += 1;
            println!("[skip cross-db] {}: {reason}", path.display());
            continue;
        }

        stats.selected += 1;
        println!("[run cross-db] {}", path.display());
        run_cross_db_file(file_id, &path, records, &failure_injector)
            .await
            .with_context(|| format!("cross-database SLT failed for {}", path.display()))?;
    }
    println!(
        "[cross-db coverage] ran={}, skipped={}",
        stats.selected, stats.skipped
    );
    Ok(())
}

fn selection_skip_reason<'a>(
    path: &Path,
    records: &[Record<DefaultColumnType>],
    blacklist: &'a CrossDbBlacklist,
) -> Result<Option<&'a str>> {
    let blacklist_entry = blacklist.entry(path);
    match (blacklist_entry, preflight_records(records)) {
        (Some(entry), Err(_)) | (Some(entry), Ok(())) if entry.runtime_failure => {
            Ok(Some(&entry.reason))
        }
        (Some(entry), Err(_)) => Ok(Some(&entry.reason)),
        (Some(_), Ok(())) => bail!(
            "{} is blacklisted but is now supported; remove it from the blacklist",
            path.display()
        ),
        (None, Ok(())) => Ok(None),
        (None, Err(reason)) => bail!(
            "{} is not supported by the cross-database runner and is not blacklisted: {reason:#}",
            path.display()
        ),
    }
}

fn preflight_records(records: &[Record<DefaultColumnType>]) -> Result<()> {
    let mut materialized_views = HashSet::new();
    let mut has_materialized_view = false;
    let mut has_sink_into_table = false;
    for record in records {
        match record {
            Record::Statement {
                conditions,
                connection,
                sql,
                expected,
                ..
            } if is_active_in_madsim(conditions) => {
                ensure_default_connection(connection)?;
                if matches!(expected, StatementExpect::Error(_)) {
                    continue;
                }
                ensure_no_watermark_dependency(sql)?;
                ensure_no_temporal_join(sql)?;
                let statement = parse_one_statement(sql)?;
                preflight_statement(&statement, sql, &materialized_views)?;
                match &statement {
                    Statement::CreateView {
                        materialized: true,
                        name,
                        ..
                    } => {
                        has_materialized_view = true;
                        materialized_views.insert(RelationKey::from_object_name(name)?);
                    }
                    Statement::CreateSink { stmt } if stmt.into_table_name.is_some() => {
                        has_sink_into_table = true;
                    }
                    Statement::Drop(drop) if drop.object_type == ObjectType::MaterializedView => {
                        materialized_views
                            .remove(&RelationKey::from_object_name(&drop.object_name)?);
                    }
                    _ => {}
                }
            }
            Record::Query {
                conditions,
                connection,
                sql,
                expected,
                ..
            } if is_active_in_madsim(conditions) => {
                ensure_default_connection(connection)?;
                if matches!(expected, QueryExpect::Error(_)) {
                    continue;
                }
                ensure_no_watermark_dependency(sql)?;
                ensure_no_temporal_join(sql)?;
                if contains_catalog_introspection(sql) {
                    bail!("catalog and internal-state queries observe a different physical layout");
                }
                match parse_one_statement(sql)? {
                    Statement::Query(_) | Statement::ShowVariable { .. } => {}
                    Statement::Insert { returning, .. }
                    | Statement::Update { returning, .. }
                    | Statement::Delete { returning, .. }
                        if !returning.is_empty() => {}
                    statement => bail!(
                        "query record contains unsupported row-producing statement: {statement}"
                    ),
                }
            }
            Record::Let { conditions, .. } if is_active_in_madsim(conditions) => {
                bail!("let records are not supported");
            }
            Record::System { conditions, .. } if is_active_in_madsim(conditions) => {
                bail!("system records are not supported in madsim");
            }
            Record::Connection(Connection::Named(_)) => {
                bail!("named connections are not supported");
            }
            _ => {}
        }
    }
    if has_sink_into_table && !has_materialized_view {
        bail!(
            "sink-into-table without a materialized view does not exercise cross-database MV topology"
        );
    }
    Ok(())
}

fn preflight_statement(
    statement: &Statement,
    sql: &str,
    materialized_views: &HashSet<RelationKey>,
) -> Result<()> {
    match statement {
        Statement::CreateTable {
            name,
            temporary,
            query,
            ..
        } => {
            RelationKey::from_object_name(name)?;
            if *temporary {
                bail!("temporary tables cannot be referenced cross-database");
            }
            if query.is_some() {
                bail!("CREATE TABLE AS is not supported");
            }
        }
        Statement::CreateView {
            materialized: true,
            or_replace,
            name,
            with_options,
            ..
        } => {
            RelationKey::from_object_name(name)?;
            if *or_replace {
                bail!("CREATE OR REPLACE MATERIALIZED VIEW is not supported");
            }
            if !with_options.is_empty() && sql.to_ascii_lowercase().contains("refresh.interval") {
                bail!("batch-refresh materialized views are not supported");
            }
        }
        Statement::CreateSink { stmt } => {
            RelationKey::from_object_name(&stmt.sink_name)?;
            if let Some(target) = &stmt.into_table_name {
                RelationKey::from_object_name(target)?;
            }
            if let CreateSink::From(from) = &stmt.sink_from
                && materialized_views.contains(&RelationKey::from_object_name(from)?)
            {
                bail!(
                    "sinks directly consuming a cross-database materialized view need dependency lifecycle handling"
                );
            }
        }
        Statement::Insert { table_name, .. }
        | Statement::Update { table_name, .. }
        | Statement::Delete { table_name, .. }
        | Statement::Truncate { table_name } => {
            RelationKey::from_object_name(table_name)?;
        }
        Statement::Drop(drop) => {
            if !matches!(
                drop.drop_mode,
                AstOption::None | AstOption::Some(DropMode::Restrict)
            ) {
                bail!("DROP CASCADE is not supported");
            }
            match drop.object_type {
                ObjectType::Table | ObjectType::MaterializedView | ObjectType::Sink => {
                    RelationKey::from_object_name(&drop.object_name)?;
                }
                ObjectType::Schema => {}
                _ => bail!("only DROP TABLE, MATERIALIZED VIEW, SINK, and SCHEMA are supported"),
            }
        }
        Statement::CreateSchema { .. } => {}
        Statement::SetVariable { variable, .. } => {
            let variable = variable.real_value().to_ascii_lowercase();
            if matches!(
                variable.as_str(),
                "database" | "search_path" | "background_ddl" | "backfill_rate_limit"
            ) {
                bail!("session variable {variable} changes cross-database runner semantics");
            }
        }
        Statement::SetTimeZone { .. } | Statement::Flush => {}
        _ => bail!("unsupported statement: {statement}"),
    }
    Ok(())
}

async fn run_cross_db_file(
    file_id: usize,
    path: &Path,
    records: Vec<Record<DefaultColumnType>>,
    failure_injector: &FailureInjector,
) -> Result<()> {
    let source_database = format!("__cross_db_slt_{file_id}_src");
    create_database(&source_database).await?;
    let mut state = CrossDbFileState::new(source_database.clone());
    let first_location = records
        .iter()
        .find_map(record_location)
        .cloned()
        .ok_or_else(|| anyhow!("{} has no executable records", path.display()))?;
    let mut tester =
        sqllogictest::Runner::new(|| RisingWave::connect("frontend".into(), "dev".into()));
    tester.add_label("madsim");

    let result = async {
        switch_database(&mut tester, &first_location, &mut state, &source_database).await?;
        for record in records {
            if matches!(record, Record::Halt { .. }) {
                break;
            }
            run_record(file_id, &mut tester, &mut state, record, failure_injector).await?;
        }
        Result::<()>::Ok(())
    }
    .await;

    cleanup_file_databases(&state).await;
    result
}

async fn run_record<M>(
    file_id: usize,
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    state: &mut CrossDbFileState,
    mut record: Record<DefaultColumnType>,
    failure_injector: &FailureInjector,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let active = record_conditions(&record).is_none_or(is_active_in_madsim);
    if !active {
        if let Some(location) = record_location(&record) {
            switch_to_source(tester, Some(location), state).await?;
        }
        tester.run_async(record).await.map_err(|err| anyhow!(err))?;
        return Ok(());
    }

    let references_hidden_row_id = record_sql(&record).is_some_and(references_hidden_row_id);
    let mut statement = record_sql(&record).map(parse_one_statement).transpose()?;
    if let Some(statement) = &mut statement {
        let mut changed = rewrite_changelog_sources(statement, state)?;
        if references_hidden_row_id {
            changed |= rewrite_upstream_table_references(statement, state)?;
        }
        if changed {
            set_record_sql(&mut record, statement.to_string())?;
        }
    }

    if record_expects_error(&record) {
        let expected_mv_name = statement.as_ref().and_then(|statement| match statement {
            Statement::CreateView {
                materialized: true,
                name,
                ..
            } if RelationKey::from_object_name(name).is_ok() => Some(name.clone()),
            _ => None,
        });
        if let Some(name) = expected_mv_name {
            return run_expected_materialized_view_error(file_id, tester, state, record, &name)
                .await;
        }

        switch_to_source(tester, record_location(&record), state).await?;
        tester.run_async(record).await.map_err(|err| anyhow!(err))?;
        return Ok(());
    }

    match statement {
        Some(Statement::CreateView {
            materialized: true,
            name,
            if_not_exists,
            ..
        }) => {
            create_materialized_view(
                file_id,
                tester,
                state,
                record,
                &name,
                if_not_exists,
                failure_injector,
            )
            .await
        }
        Some(Statement::Drop(drop)) if drop.object_type == ObjectType::MaterializedView => {
            drop_materialized_view(
                tester,
                state,
                record,
                &drop.object_name,
                drop.if_exists,
                failure_injector,
            )
            .await
        }
        Some(Statement::CreateTable { name, .. }) => {
            switch_to_source(tester, record_location(&record), state).await?;
            tester.run_async(record).await.map_err(|err| anyhow!(err))?;
            let key = RelationKey::from_object_name(&name)?;
            let relation_id = relation_id(&state.source_database, &key).await?;
            state.insert_relation(LogicalRelation {
                key,
                physical_database: state.source_database.clone(),
                relation_id,
                kind: RelationKind::Table,
                dependencies: vec![],
            })
        }
        Some(Statement::Drop(drop)) if drop.object_type == ObjectType::Table => {
            switch_to_source(tester, record_location(&record), state).await?;
            tester.run_async(record).await.map_err(|err| anyhow!(err))?;
            let key = RelationKey::from_object_name(&drop.object_name)?;
            state.remove_relation(&key);
            Ok(())
        }
        Some(Statement::Insert { .. })
        | Some(Statement::Update { .. })
        | Some(Statement::Delete { .. })
        | Some(Statement::Truncate { .. }) => {
            let location = record_location(&record).cloned();
            switch_to_source(tester, record_location(&record), state).await?;
            tester.run_async(record).await.map_err(|err| anyhow!(err))?;
            cascade_flush(tester, location.as_ref(), state, false, failure_injector).await
        }
        Some(Statement::Flush) => {
            let location = record_location(&record).cloned();
            switch_to_source(tester, record_location(&record), state).await?;
            tester.run_async(record).await.map_err(|err| anyhow!(err))?;
            cascade_flush(tester, location.as_ref(), state, true, failure_injector).await
        }
        _ => {
            if let Some(location) = record_location(&record) {
                switch_to_source(tester, Some(location), state).await?;
            }
            tester.run_async(record).await.map_err(|err| anyhow!(err))?;
            Ok(())
        }
    }
}

async fn run_expected_materialized_view_error<M>(
    file_id: usize,
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    state: &mut CrossDbFileState,
    record: Record<DefaultColumnType>,
    name: &ObjectName,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let location = record_location(&record)
        .cloned()
        .ok_or_else(|| anyhow!("expected materialized-view error has no location"))?;
    let key = RelationKey::from_object_name(name)?;
    let database = state.next_mv_database(file_id);
    create_database(&database).await?;
    state.created_mv_databases.push(database.clone());

    let proxy_relations: Vec<_> = state.relations.values().cloned().collect();
    create_schema(&database, &key.schema).await?;
    create_proxy_views(&database, &proxy_relations).await?;
    switch_database(tester, &location, state, &database).await?;

    // The statement is expected to fail before creating a catalog object. Do not use background
    // creation or attempt progress discovery after the assertion succeeds.
    let assertion_result = tester.run_async(record).await.map_err(|err| anyhow!(err));
    let switch_result = switch_to_source(tester, Some(&location), state).await;
    let cleanup_result = async {
        for proxy in &proxy_relations {
            drop_proxy_view(&database, &proxy.key).await?;
        }
        drop_database(&database).await
    }
    .await;
    if cleanup_result.is_ok() {
        state
            .created_mv_databases
            .retain(|created| created != &database);
    }

    assertion_result?;
    switch_result?;
    cleanup_result
}

async fn create_materialized_view<M>(
    file_id: usize,
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    state: &mut CrossDbFileState,
    record: Record<DefaultColumnType>,
    name: &ObjectName,
    if_not_exists: bool,
    failure_injector: &FailureInjector,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let location = record_location(&record)
        .cloned()
        .ok_or_else(|| anyhow!("materialized view record has no location"))?;
    let key = RelationKey::from_object_name(name)?;
    if if_not_exists && state.relations.contains_key(&key) {
        switch_to_source(tester, Some(&location), state).await?;
        tester.run_async(record).await.map_err(|err| anyhow!(err))?;
        return Ok(());
    }
    let database = state.next_mv_database(file_id);
    println!("[create cross-db mv] {} in {}", key.sql_name(), database);
    create_database(&database).await?;
    state.created_mv_databases.push(database.clone());

    let proxy_relations: Vec<_> = state
        .relations
        .values()
        .filter(|relation| relation.key != key)
        .cloned()
        .collect();
    create_schema(&database, &key.schema).await?;
    create_proxy_views(&database, &proxy_relations).await?;

    switch_database(tester, &location, state, &database).await?;
    // Keep the job in `Creating` long enough to capture its cross-database progress table. Both
    // `rw_backfill_info` and `internal_backfill_progress()` intentionally hide finished jobs.
    run_statement(tester, &location, "SET BACKGROUND_DDL = true").await?;
    run_statement(tester, &location, "SET BACKFILL_RATE_LIMIT = 0").await?;
    tester.run_async(record).await.map_err(|err| anyhow!(err))?;

    // Recover while the background job is still paused. This exercises catalog recovery and the
    // implicit subscription before progress discovery resumes the job.
    failure_injector
        .maybe_kill("create-materialized-view", &database)
        .await?;

    let job_id = relation_id(&database, &key).await?;
    let progress_dependencies = progress_dependencies(&database, job_id).await?;
    println!(
        "[captured cross-db mv] {} with {} progress tables",
        key.sql_name(),
        progress_dependencies.len()
    );
    if !progress_dependencies.is_empty() {
        run_statement(
            tester,
            &location,
            &format!(
                "ALTER MATERIALIZED VIEW {} SET BACKFILL_RATE_LIMIT = DEFAULT",
                key.sql_name()
            ),
        )
        .await?;
        println!("[resumed cross-db mv] {}", key.sql_name());
    }
    run_statement(
        tester,
        &location,
        &format!("WAIT MATERIALIZED VIEW {}", key.sql_name()),
    )
    .await?;
    println!("[waited cross-db mv] {}", key.sql_name());
    run_statement(tester, &location, "SET BACKGROUND_DDL = false").await?;
    run_statement(tester, &location, "SET BACKFILL_RATE_LIMIT = DEFAULT").await?;
    switch_database(tester, &location, state, &state.source_database.clone()).await?;

    let progress_dependency_ids: HashSet<_> = progress_dependencies
        .iter()
        .map(|(_, upstream_relation_id)| *upstream_relation_id)
        .collect();
    let mut dependencies = Vec::new();
    for proxy in proxy_relations {
        if progress_dependency_ids.contains(&proxy.relation_id) {
            continue;
        }
        if let Err(err) = drop_proxy_view(&database, &proxy.key).await {
            bail!(
                "materialized view {} depends on proxy {} but has no cross-database progress entry: {err:#}",
                key.sql_name(),
                proxy.key.sql_name()
            );
        }
    }
    for (progress_table_id, upstream_relation_id) in progress_dependencies {
        let upstream = state
            .relation_by_id
            .get(&upstream_relation_id)
            .cloned()
            .ok_or_else(|| {
                anyhow!(
                    "materialized view {} has unknown upstream relation id {}",
                    key.sql_name(),
                    upstream_relation_id
                )
            })?;
        dependencies.push(ProgressDependency {
            upstream,
            progress_table_id,
        });
    }

    create_facade_view(&state.source_database, &database, &key).await?;
    println!("[created cross-db mv] {}", key.sql_name());
    state.insert_relation(LogicalRelation {
        key,
        physical_database: database,
        relation_id: job_id,
        kind: RelationKind::MaterializedView,
        dependencies,
    })
}

async fn drop_materialized_view<M>(
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    state: &mut CrossDbFileState,
    record: Record<DefaultColumnType>,
    name: &ObjectName,
    if_exists: bool,
    failure_injector: &FailureInjector,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let location = record_location(&record)
        .cloned()
        .ok_or_else(|| anyhow!("drop materialized view record has no location"))?;
    let key = RelationKey::from_object_name(name)?;
    let Some(relation) = state.relations.get(&key).cloned() else {
        switch_to_source(tester, Some(&location), state).await?;
        tester.run_async(record).await.map_err(|err| anyhow!(err))?;
        return Ok(());
    };
    if relation.kind != RelationKind::MaterializedView {
        bail!("{} is not a materialized view", key.sql_name());
    }

    drop_facade_view(&state.source_database, &key, if_exists).await?;
    failure_injector
        .maybe_kill("drop-materialized-view", &relation.physical_database)
        .await?;
    switch_database(tester, &location, state, &relation.physical_database).await?;
    tester.run_async(record).await.map_err(|err| anyhow!(err))?;
    switch_database(tester, &location, state, &state.source_database.clone()).await?;
    drop_database(&relation.physical_database).await?;
    state.remove_relation(&key);
    Ok(())
}

async fn cascade_flush<M>(
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    location: Option<&Location>,
    state: &mut CrossDbFileState,
    source_already_flushed: bool,
    failure_injector: &FailureInjector,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let location = location.ok_or_else(|| anyhow!("flush record has no location"))?;
    if !source_already_flushed {
        flush_database(&state.source_database).await?;
    }

    let mut committed_epochs = HashMap::new();
    let creation_order = state.mv_creation_order.clone();
    for key in creation_order {
        let Some(relation) = state.relations.get(&key).cloned() else {
            continue;
        };
        for progress_dependency in &relation.dependencies {
            let dependency = state
                .relations
                .get(&progress_dependency.upstream)
                .ok_or_else(|| {
                    anyhow!(
                        "missing dependency {} of {}",
                        progress_dependency.upstream.sql_name(),
                        relation.key.sql_name()
                    )
                })?;
            let target_epoch = match committed_epochs.get(&dependency.relation_id) {
                Some(epoch) => *epoch,
                None => {
                    let epoch =
                        committed_epoch(&dependency.physical_database, dependency.relation_id)
                            .await?;
                    committed_epochs.insert(dependency.relation_id, epoch);
                    epoch
                }
            };
            // The downstream must resume from its progress state after recovery, rather than from
            // the retention window of an explicit subscription.
            failure_injector
                .maybe_kill("wait-cross-db-progress", &relation.physical_database)
                .await?;
            wait_for_progress(
                &relation.physical_database,
                progress_dependency.progress_table_id,
                target_epoch,
            )
            .await?;
        }

        flush_database(&relation.physical_database).await?;
        let epoch = committed_epoch(&relation.physical_database, relation.relation_id).await?;
        committed_epochs.insert(relation.relation_id, epoch);
    }
    switch_database(tester, location, state, &state.source_database.clone()).await
}

async fn wait_for_progress(
    database: &str,
    progress_table_id: i32,
    target_epoch: i64,
) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    let sql = format!("SELECT min(epoch) FROM rw_table({progress_table_id})");
    for _ in 0..PROGRESS_POLL_ATTEMPTS {
        let row = rw.pg_client().query_one(&sql, &[]).await?;
        let progress_epoch: Option<i64> = row.get(0);
        if progress_epoch.is_some_and(|epoch| epoch >= target_epoch) {
            return Ok(());
        }
        tokio::time::sleep(PROGRESS_POLL_INTERVAL).await;
    }
    bail!(
        "timed out waiting for progress table {progress_table_id} in database {database} to reach epoch {target_epoch}"
    )
}

async fn relation_id(database: &str, key: &RelationKey) -> Result<i32> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    let row = rw
        .pg_client()
        .query_opt(
            "SELECT r.id \
             FROM rw_catalog.rw_relations AS r \
             JOIN rw_catalog.rw_schemas AS s ON r.schema_id = s.id \
             WHERE r.name = $1 AND s.name = $2",
            &[&key.name, &key.schema],
        )
        .await?
        .ok_or_else(|| anyhow!("relation {} not found in {database}", key.sql_name()))?;
    Ok(row.get(0))
}

async fn progress_dependencies(database: &str, job_id: i32) -> Result<Vec<(i32, i32)>> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    let rows = rw
        .pg_client()
        .query(
            "SELECT backfill_state_table_id, backfill_target_relation_id \
             FROM rw_catalog.rw_backfill_info \
             WHERE job_id = $1 AND backfill_type = 'SNAPSHOT_BACKFILL'",
            &[&job_id],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

async fn committed_epoch(database: &str, relation_id: i32) -> Result<i64> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    let row = rw
        .pg_client()
        .query_opt(
            "SELECT committed_epoch FROM rw_catalog.rw_hummock_snapshot WHERE table_id = $1",
            &[&relation_id],
        )
        .await?
        .ok_or_else(|| {
            anyhow!("committed epoch for relation {relation_id} not found in {database}")
        })?;
    Ok(row.get(0))
}

async fn create_proxy_views(database: &str, relations: &[LogicalRelation]) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    let schemas: HashSet<_> = relations
        .iter()
        .map(|relation| relation.key.schema.as_str())
        .filter(|schema| *schema != "public")
        .collect();
    for schema in schemas {
        rw.pg_client()
            .simple_query(&format!(
                "CREATE SCHEMA IF NOT EXISTS {}",
                quote_ident(schema)
            ))
            .await?;
    }
    for relation in relations {
        let sql = format!(
            "CREATE VIEW {} AS SELECT * FROM {}.{}",
            relation.key.sql_name(),
            quote_ident(&relation.physical_database),
            relation.key.sql_name()
        );
        rw.pg_client()
            .simple_query(&sql)
            .await
            .with_context(|| format!("failed to create proxy view with `{sql}`"))?;
    }
    Ok(())
}

async fn create_schema(database: &str, schema: &str) -> Result<()> {
    if schema == "public" {
        return Ok(());
    }
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    rw.pg_client()
        .simple_query(&format!(
            "CREATE SCHEMA IF NOT EXISTS {}",
            quote_ident(schema)
        ))
        .await?;
    Ok(())
}

async fn drop_proxy_view(database: &str, key: &RelationKey) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    let sql = format!("DROP VIEW {}", key.sql_name());
    rw.pg_client().simple_query(&sql).await?;
    Ok(())
}

async fn create_facade_view(
    source_database: &str,
    physical_database: &str,
    key: &RelationKey,
) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), source_database.to_owned()).await?;
    let sql = format!(
        "CREATE VIEW {} AS SELECT * FROM {}.{}",
        key.sql_name(),
        quote_ident(physical_database),
        key.sql_name()
    );
    rw.pg_client().simple_query(&sql).await?;
    Ok(())
}

async fn drop_facade_view(source_database: &str, key: &RelationKey, if_exists: bool) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), source_database.to_owned()).await?;
    let if_exists = if if_exists { " IF EXISTS" } else { "" };
    let sql = format!("DROP VIEW{if_exists} {}", key.sql_name());
    rw.pg_client().simple_query(&sql).await?;
    Ok(())
}

async fn flush_database(database: &str) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), database.to_owned()).await?;
    rw.pg_client().simple_query("FLUSH").await?;
    Ok(())
}

async fn create_database(database: &str) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), "dev".into()).await?;
    rw.pg_client()
        .simple_query(&format!("CREATE DATABASE {}", quote_ident(database)))
        .await?;
    Ok(())
}

async fn drop_database(database: &str) -> Result<()> {
    let rw = RisingWave::connect("frontend".into(), "dev".into()).await?;
    rw.pg_client()
        .simple_query(&format!(
            "DROP DATABASE IF EXISTS {}",
            quote_ident(database)
        ))
        .await?;
    Ok(())
}

async fn cleanup_file_databases(state: &CrossDbFileState) {
    for database in state.created_mv_databases.iter().rev() {
        if let Err(err) = drop_database(database).await {
            tracing::warn!(%database, ?err, "failed to clean up cross-database SLT database");
        }
    }
    if let Err(err) = drop_database(&state.source_database).await {
        tracing::warn!(database = %state.source_database, ?err, "failed to clean up cross-database SLT source database");
    }
}

async fn switch_to_source<M>(
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    location: Option<&Location>,
    state: &mut CrossDbFileState,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let location = location.ok_or_else(|| anyhow!("record has no location"))?;
    let source_database = state.source_database.clone();
    switch_database(tester, location, state, &source_database).await
}

async fn switch_database<M>(
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    location: &Location,
    state: &mut CrossDbFileState,
    database: &str,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    if state.current_database == database {
        return Ok(());
    }
    let record = Record::Statement {
        loc: location.clone(),
        conditions: vec![],
        connection: Connection::Default,
        sql: format!("SET DATABASE TO {}", quote_ident(database)),
        expected: StatementExpect::Ok,
        retry: None,
    };
    run_internal_statement(tester, record).await?;
    state.current_database = database.to_owned();
    Ok(())
}

async fn run_statement<M>(
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    location: &Location,
    sql: &str,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    let record = Record::Statement {
        loc: location.clone(),
        conditions: vec![],
        connection: Connection::Default,
        sql: sql.to_owned(),
        expected: StatementExpect::Ok,
        retry: None,
    };
    run_internal_statement(tester, record).await
}

async fn run_internal_statement<M>(
    tester: &mut sqllogictest::Runner<RisingWave, M>,
    record: Record<DefaultColumnType>,
) -> Result<()>
where
    M: sqllogictest::MakeConnection<Conn = RisingWave>,
{
    for attempt in 0..=MAX_RETRY {
        match tester.run_async(record.clone()).await {
            Ok(_) => return Ok(()),
            Err(err) if attempt < MAX_RETRY && is_recovery_error(&err.to_string()) => {
                let delay = Duration::from_secs((1_u64 << attempt).min(10));
                tracing::warn!(attempt, ?delay, %err, "retrying internal cross-database SLT statement after recovery");
                tokio::time::sleep(delay).await;
            }
            Err(err) => return Err(anyhow!(err)),
        }
    }
    unreachable!("retry loop returns on success or final error")
}

fn rewrite_changelog_sources(statement: &mut Statement, state: &CrossDbFileState) -> Result<bool> {
    match statement {
        Statement::Query(query) => rewrite_query_changelog_sources(query, state),
        Statement::CreateView { query, .. } | Statement::Insert { source: query, .. } => {
            rewrite_query_changelog_sources(query, state)
        }
        Statement::CreateSink { stmt } => match &mut stmt.sink_from {
            CreateSink::AsQuery(query) => rewrite_query_changelog_sources(query, state),
            CreateSink::From(_) => Ok(false),
        },
        _ => Ok(false),
    }
}

fn rewrite_query_changelog_sources(query: &mut Query, state: &CrossDbFileState) -> Result<bool> {
    let mut changed = false;
    if let Some(with) = &mut query.with {
        for cte in &mut with.cte_tables {
            match &mut cte.cte_inner {
                CteInner::Query(query) => {
                    changed |= rewrite_query_changelog_sources(query, state)?;
                }
                CteInner::ChangeLog { from, .. } => {
                    let key = RelationKey::from_object_name(from)?;
                    let relation = state.relations.get(&key).ok_or_else(|| {
                        anyhow!(
                            "CHANGELOG FROM relation {} has not been created",
                            key.sql_name()
                        )
                    })?;
                    *from = ObjectName(vec![
                        Ident::from_real_value(&relation.physical_database),
                        Ident::from_real_value(&key.schema),
                        Ident::from_real_value(&key.name),
                    ]);
                    changed = true;
                }
            }
        }
    }
    changed |= rewrite_set_expr_changelog_sources(&mut query.body, state)?;
    Ok(changed)
}

fn rewrite_set_expr_changelog_sources(
    set_expr: &mut SetExpr,
    state: &CrossDbFileState,
) -> Result<bool> {
    match set_expr {
        SetExpr::Query(query) => rewrite_query_changelog_sources(query, state),
        SetExpr::SetOperation { left, right, .. } => {
            Ok(rewrite_set_expr_changelog_sources(left, state)?
                | rewrite_set_expr_changelog_sources(right, state)?)
        }
        SetExpr::Select(_) | SetExpr::Values(_) => Ok(false),
    }
}

fn references_hidden_row_id(sql: &str) -> bool {
    sql.split(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
        .any(|token| token.eq_ignore_ascii_case("_row_id"))
}

fn rewrite_upstream_table_references(
    statement: &mut Statement,
    state: &CrossDbFileState,
) -> Result<bool> {
    match statement {
        Statement::Query(query) => rewrite_query_table_references(query, state),
        Statement::CreateView { query, .. } | Statement::Insert { source: query, .. } => {
            rewrite_query_table_references(query, state)
        }
        Statement::CreateSink { stmt } => match &mut stmt.sink_from {
            CreateSink::AsQuery(query) => rewrite_query_table_references(query, state),
            CreateSink::From(_) => Ok(false),
        },
        _ => Ok(false),
    }
}

fn rewrite_query_table_references(query: &mut Query, state: &CrossDbFileState) -> Result<bool> {
    let mut changed = false;
    if let Some(with) = &mut query.with {
        for cte in &mut with.cte_tables {
            if let CteInner::Query(query) = &mut cte.cte_inner {
                changed |= rewrite_query_table_references(query, state)?;
            }
        }
    }
    changed |= rewrite_set_expr_table_references(&mut query.body, state)?;
    Ok(changed)
}

fn rewrite_set_expr_table_references(
    set_expr: &mut SetExpr,
    state: &CrossDbFileState,
) -> Result<bool> {
    match set_expr {
        SetExpr::Select(select) => {
            let mut changed = false;
            for from in &mut select.from {
                changed |= rewrite_table_factor(&mut from.relation, state)?;
                for join in &mut from.joins {
                    changed |= rewrite_table_factor(&mut join.relation, state)?;
                }
            }
            Ok(changed)
        }
        SetExpr::Query(query) => rewrite_query_table_references(query, state),
        SetExpr::SetOperation { left, right, .. } => {
            Ok(rewrite_set_expr_table_references(left, state)?
                | rewrite_set_expr_table_references(right, state)?)
        }
        SetExpr::Values(_) => Ok(false),
    }
}

fn rewrite_table_factor(table_factor: &mut TableFactor, state: &CrossDbFileState) -> Result<bool> {
    match table_factor {
        TableFactor::Table { name, .. } => {
            let Ok(key) = RelationKey::from_object_name(name) else {
                return Ok(false);
            };
            let Some(relation) = state.relations.get(&key) else {
                return Ok(false);
            };
            *name = ObjectName(vec![
                Ident::from_real_value(&relation.physical_database),
                Ident::from_real_value(&key.schema),
                Ident::from_real_value(&key.name),
            ]);
            Ok(true)
        }
        TableFactor::Derived { subquery, .. } => rewrite_query_table_references(subquery, state),
        TableFactor::NestedJoin(table_with_joins) => {
            let mut changed = rewrite_table_factor(&mut table_with_joins.relation, state)?;
            for join in &mut table_with_joins.joins {
                changed |= rewrite_table_factor(&mut join.relation, state)?;
            }
            Ok(changed)
        }
        TableFactor::MatchRecognize { table, .. } => rewrite_table_factor(table, state),
        TableFactor::TableFunction { .. } => Ok(false),
    }
}

fn set_record_sql(record: &mut Record<DefaultColumnType>, sql: String) -> Result<()> {
    match record {
        Record::Statement {
            sql: record_sql, ..
        }
        | Record::Query {
            sql: record_sql, ..
        } => {
            *record_sql = sql;
            Ok(())
        }
        _ => bail!("cannot replace SQL on a non-SQL record"),
    }
}

fn parse_one_statement(sql: &str) -> Result<Statement> {
    let mut statements = Parser::parse_sql(sql)?;
    if statements.len() != 1 {
        bail!("expected one SQL statement, got {}", statements.len());
    }
    Ok(statements.pop().unwrap())
}

fn normalize_path(path: &Path) -> String {
    path.to_string_lossy()
        .trim_start_matches("./")
        .replace('\\', "/")
}

fn is_active_in_madsim(conditions: &[Condition]) -> bool {
    conditions.iter().all(|condition| match condition {
        Condition::SkipIf { label } => label != "madsim",
        Condition::OnlyIf { label } => label == "madsim",
    })
}

fn ensure_default_connection(connection: &Connection) -> Result<()> {
    if matches!(connection, Connection::Named(_)) {
        bail!("named connections are not supported");
    }
    Ok(())
}

fn contains_catalog_introspection(sql: &str) -> bool {
    let sql = sql.to_ascii_lowercase();
    [
        "rw_catalog.",
        "pg_catalog.",
        "information_schema.",
        "internal_",
        "current_database",
    ]
    .iter()
    .any(|pattern| sql.contains(pattern))
}

fn ensure_no_watermark_dependency(sql: &str) -> Result<()> {
    let sql = sql.to_ascii_lowercase();
    if sql.contains("watermark") || sql.contains("emit on window close") {
        bail!("watermark metadata is not preserved through proxy views");
    }
    Ok(())
}

fn ensure_no_temporal_join(sql: &str) -> Result<()> {
    if sql.to_ascii_lowercase().contains("for system_time as of") {
        bail!("temporal-table identity is not preserved through proxy views");
    }
    Ok(())
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn record_sql(record: &Record<DefaultColumnType>) -> Option<&str> {
    match record {
        Record::Statement { sql, .. } | Record::Query { sql, .. } => Some(sql),
        _ => None,
    }
}

fn record_expects_error(record: &Record<DefaultColumnType>) -> bool {
    matches!(
        record,
        Record::Statement {
            expected: StatementExpect::Error(_),
            ..
        } | Record::Query {
            expected: QueryExpect::Error(_),
            ..
        }
    )
}

fn record_conditions(record: &Record<DefaultColumnType>) -> Option<&[Condition]> {
    match record {
        Record::Statement { conditions, .. }
        | Record::Query { conditions, .. }
        | Record::Let { conditions, .. }
        | Record::System { conditions, .. } => Some(conditions),
        _ => None,
    }
}

fn record_location(record: &Record<DefaultColumnType>) -> Option<&Location> {
    match record {
        Record::Include { loc, .. }
        | Record::Statement { loc, .. }
        | Record::Query { loc, .. }
        | Record::System { loc, .. }
        | Record::Sleep { loc, .. }
        | Record::Subtest { loc, .. }
        | Record::Halt { loc, .. }
        | Record::HashThreshold { loc, .. }
        | Record::Let { loc, .. } => Some(loc),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MV_ON_MV: &str = "../../../e2e_test/streaming/mv_on_mv.slt";
    const UNSUPPORTED: &str = "../../../e2e_test/streaming/watermark.slt";
    const EXPECTED_ERROR: &str = "../../../e2e_test/streaming/basic.slt";
    const INCLUDE: &str = "../../../e2e_test/streaming/bug_fixes/issue_19352.slt";

    #[test]
    fn test_preflight_mv_on_mv() {
        let records = sqllogictest::parse_file(Path::new(MV_ON_MV)).unwrap();
        preflight_records(&records).unwrap();
    }

    #[test]
    fn test_preflight_expected_error() {
        let records = sqllogictest::parse_file(Path::new(EXPECTED_ERROR)).unwrap();
        assert!(records.iter().any(record_expects_error));
        preflight_records(&records).unwrap();
    }

    #[test]
    fn test_preflight_expanded_include() {
        let records = sqllogictest::parse_file(Path::new(INCLUDE)).unwrap();
        assert!(
            records
                .iter()
                .any(|record| matches!(record, Record::Injected(_)))
        );
        preflight_records(&records).unwrap();
    }

    #[test]
    fn test_unlisted_unsupported_file_fails() {
        let path = Path::new(UNSUPPORTED);
        let records = sqllogictest::parse_file(path).unwrap();
        let err = selection_skip_reason(path, &records, &CrossDbBlacklist::default()).unwrap_err();
        assert!(err.to_string().contains("is not blacklisted"));
    }

    #[test]
    fn test_blacklist_must_only_contain_unsupported_files() {
        let path = Path::new(MV_ON_MV);
        let records = sqllogictest::parse_file(path).unwrap();
        let blacklist = CrossDbBlacklist {
            entries: HashMap::from([(
                normalize_path(path),
                BlacklistEntry {
                    reason: "test reason".to_owned(),
                    runtime_failure: false,
                },
            )]),
        };
        let err = selection_skip_reason(path, &records, &blacklist).unwrap_err();
        assert!(err.to_string().contains("is now supported"));
    }

    #[test]
    fn test_blacklisted_unsupported_file_skips() {
        let path = Path::new(UNSUPPORTED);
        let records = sqllogictest::parse_file(path).unwrap();
        let blacklist = CrossDbBlacklist {
            entries: HashMap::from([(
                normalize_path(path),
                BlacklistEntry {
                    reason: "test reason".to_owned(),
                    runtime_failure: false,
                },
            )]),
        };
        assert_eq!(
            selection_skip_reason(path, &records, &blacklist).unwrap(),
            Some("test reason")
        );
    }

    #[test]
    fn test_runtime_failure_can_blacklist_preflight_supported_file() {
        let path = Path::new(MV_ON_MV);
        let records = sqllogictest::parse_file(path).unwrap();
        let blacklist = CrossDbBlacklist {
            entries: HashMap::from([(
                normalize_path(path),
                BlacklistEntry {
                    reason: "observed runtime failure".to_owned(),
                    runtime_failure: true,
                },
            )]),
        };
        assert_eq!(
            selection_skip_reason(path, &records, &blacklist).unwrap(),
            Some("observed runtime failure")
        );
    }

    #[test]
    fn test_relation_key() {
        let name = ObjectName::from_test_str("t");
        assert_eq!(
            RelationKey::from_object_name(&name).unwrap(),
            RelationKey {
                schema: "public".to_owned(),
                name: "t".to_owned()
            }
        );
    }
}
