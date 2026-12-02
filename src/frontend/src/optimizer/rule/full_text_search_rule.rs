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

use std::collections::HashSet;
use std::sync::Arc;

use itertools::Itertools;
use risingwave_common::fulltext::{Analyzer, DEFAULT_ANALYZER, analyze_phrase, analyze_query};
use risingwave_common::id::TableId;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::plan_common::JoinType;
use risingwave_storage::store::FullTextClause;

use crate::catalog::index_catalog::FullTextIndex;
use crate::error::Result;
use crate::expr::{ExprImpl, ExprType, to_disjunctions};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    BatchFilter, BatchFullTextSearch, BatchHashAgg, BatchPlanRef, BatchProject, BatchUnion,
    EqJoinPredicate, LogicalJoin, LogicalPlanRef, LogicalScan, ToBatch, generic,
};
use crate::optimizer::plan_visitor::{
    DefaultBehavior, DefaultValue, LogicalPlanVisitor, PlanVisitor,
};
use crate::optimizer::rule::IndexSelectionRule;
use crate::scheduler::ReadSnapshot;
use crate::utils::Condition;

/// Uses full-text indexes for a top-level conjunct that is either one indexed predicate or an
/// OR of indexed predicates. The index returns exact keys at the same epoch as the row lookup,
/// so the whole conjunct can be removed. A mixed indexed/unindexed disjunction must stay intact.
pub struct FullTextSearchRule;

struct ResolvedSearch<'a> {
    conjunct_idx: usize,
    indexes: Vec<ResolvedIndex<'a>>,
}

struct ResolvedIndex<'a> {
    index: &'a Arc<FullTextIndex>,
    queries: Vec<(String, FullTextClause)>,
}

fn may_use_full_text(expr: &ExprImpl) -> bool {
    expr.as_function_call()
        .is_some_and(|call| match call.func_type() {
            ExprType::KeywordMatch | ExprType::PhraseMatch | ExprType::Like => true,
            ExprType::Or => call.inputs().iter().all(may_use_full_text),
            _ => false,
        })
}

/// Translates a SQL predicate into an exact condition on the indexed document.
fn analyze_predicate(expr: &ExprImpl) -> Option<(&ExprImpl, Analyzer, String, FullTextClause)> {
    let call = expr.as_function_call()?;
    let (doc, query, analyzer) = match call.inputs() {
        [doc, query] => (doc, query, None),
        [doc, query, analyzer] => (doc, query, Some(analyzer)),
        _ => return None,
    };
    let query = query.try_fold_const_varchar()?;
    let (analyzer, clause) = match call.func_type() {
        ExprType::KeywordMatch | ExprType::PhraseMatch => {
            let analyzer = match analyzer {
                None => Analyzer::from_name(DEFAULT_ANALYZER),
                Some(analyzer) => analyzer
                    .try_fold_const_varchar()
                    .and_then(|name| Analyzer::from_name(&name)),
            }?;
            let clause = if call.func_type() == ExprType::PhraseMatch {
                FullTextClause::Phrase(analyze_phrase(analyzer, &query))
            } else {
                FullTextClause::All(analyze_query(analyzer, &query))
            };
            (analyzer, clause)
        }
        ExprType::Like if analyzer.is_none() => {
            let needle = query.strip_prefix('%')?.strip_suffix('%')?;
            if needle.contains(['%', '_', '\\']) {
                return None;
            }
            // Consecutive overlapping trigrams imply the whole literal occurs verbatim.
            // The input expression already applies LOWER if the query calls for it.
            let analyzer = Analyzer::Trigram;
            (
                analyzer,
                FullTextClause::Phrase(analyze_phrase(analyzer, needle)),
            )
        }
        _ => return None,
    };
    (!clause.tokens().is_empty()).then_some((doc, analyzer, query, clause))
}

#[derive(Default)]
struct SearchSnapshotTables {
    tables: HashSet<TableId>,
    has_candidate: bool,
}

impl LogicalPlanVisitor for SearchSnapshotTables {
    type Result = ();

    type DefaultBehavior = impl DefaultBehavior<Self::Result>;

    fn default_behavior() -> Self::DefaultBehavior {
        DefaultValue
    }

    fn visit_logical_scan(&mut self, scan: &LogicalScan) {
        if scan.as_of().is_none() {
            self.tables.insert(scan.table().id);
            self.has_candidate |= !scan.full_text_indexes().is_empty()
                && scan.predicate().conjunctions.iter().any(may_use_full_text);
        }
    }
}

impl FullTextSearchRule {
    pub(crate) fn read_epoch(plan: LogicalPlanRef) -> Option<u64> {
        let ctx = plan.ctx();
        let session = ctx.session_ctx();
        if !session.config().enable_index_selection() {
            return None;
        }
        let mut tables = SearchSnapshotTables::default();
        tables.visit(plan);
        if !tables.has_candidate {
            return None;
        }
        // Both operators must read the same committed epoch. Backup and uncommitted reads
        // need the filter, as do latest-committed reads that resolve an epoch per operator.
        let ReadSnapshot::FrontendPinned { snapshot } = session.pinned_snapshot() else {
            return None;
        };
        // The binder sees today's catalog. A previously pinned version may predate the index
        // or see only part of its backfill, even if its state table already exists.
        let latest = session.env().hummock_snapshot_manager().acquire();
        if snapshot.version().id != latest.version().id {
            return None;
        }
        // Predict the epoch the scheduler will read. Another database may have an older committed
        // epoch, before this index finished backfilling.
        snapshot
            .batch_query_epoch(&tables.tables)
            .ok()
            .map(|epoch| epoch.0)
    }

    /// Returns the batch plan using a full-text index, or `None` if no index applies.
    pub fn to_batch(scan: &LogicalScan) -> Result<Option<BatchPlanRef>> {
        let Some(resolved) = Self::resolve(scan) else {
            return Ok(None);
        };
        Self::build(scan, resolved)
    }

    fn resolve(scan: &LogicalScan) -> Option<ResolvedSearch<'_>> {
        if scan.full_text_indexes().is_empty() || scan.as_of().is_some() || scan.table().has_ttl() {
            return None;
        }
        let ctx = scan.ctx();
        let read_epoch = ctx.batch_full_text_epoch()?;
        let Some(ReadSnapshot::FrontendPinned { snapshot }) =
            ctx.session_ctx().get_pinned_snapshot()
        else {
            return None;
        };
        let committed_tables = snapshot.version().state_table_info.info();
        'conjunct: for (conjunct_idx, conjunct) in scan.predicate().conjunctions.iter().enumerate()
        {
            if !may_use_full_text(conjunct) {
                continue;
            }
            let mut indexes: Vec<ResolvedIndex<'_>> = Vec::new();
            for expr in to_disjunctions(conjunct.clone()) {
                let Some((doc, analyzer, query, clause)) = analyze_predicate(&expr) else {
                    continue 'conjunct;
                };
                let Some(index) = scan.full_text_indexes().iter().find(|index| {
                    &index.indexed_expr == doc
                        && index.info.analyzer == analyzer.name()
                        && committed_tables
                            .get(&index.index_table.id)
                            .is_some_and(|info| info.committed_epoch == read_epoch)
                        && index
                            .primary_key_idx_in_key_columns(scan.table())
                            .is_some_and(|positions| !positions.is_empty())
                }) else {
                    continue 'conjunct;
                };
                if let Some(resolved) = indexes.iter_mut().find(|resolved| resolved.index == index)
                {
                    resolved.queries.push((query, clause));
                } else {
                    indexes.push(ResolvedIndex {
                        index,
                        queries: vec![(query, clause)],
                    });
                }
            }
            return Some(ResolvedSearch {
                conjunct_idx,
                indexes,
            });
        }
        None
    }

    fn build(scan: &LogicalScan, resolved: ResolvedSearch<'_>) -> Result<Option<BatchPlanRef>> {
        let remaining_predicate = Condition {
            conjunctions: (scan.predicate().conjunctions.iter().enumerate())
                .filter(|(idx, _)| *idx != resolved.conjunct_idx)
                .map(|(_, conjunct)| conjunct.clone())
                .collect(),
        };
        // Without the answered conjunct, the document column may no longer be required.
        let scan = &scan.clone_with_predicate(remaining_predicate);
        let ctx = scan.ctx();
        let table = scan.table();

        let pk_idx_in_key = resolved.indexes[0]
            .index
            .primary_key_idx_in_key_columns(table)
            .expect("resolved full-text index must include the primary key");
        // Every full-text index on this table encodes the same stream key in the same order.
        let mut searches: Vec<BatchPlanRef> = resolved
            .indexes
            .into_iter()
            .map(|resolved| {
                BatchFullTextSearch::new(ctx.clone(), resolved.index, table.id, resolved.queries)
                    .into()
            })
            .collect_vec();
        let search: BatchPlanRef = if searches.len() == 1 {
            searches.pop().unwrap()
        } else {
            let key_len = searches[0].schema().len();
            let union = BatchUnion::new(generic::Union {
                all: true,
                inputs: searches,
                source_col: None,
            })
            .into();
            BatchHashAgg::new(
                generic::Agg::new(vec![], (0..key_len).collect(), union)
                    .with_enable_two_phase(false),
            )
            .into()
        };
        let key_len = search.schema().len();

        // The predicate is rewritten to refer to the required columns of the scan.
        let (_, predicate, project_expr) = scan.predicate_pull_up();
        let required_col_idx = scan.required_col_idx();

        // Look up the required columns, plus the primary key columns for the join condition.
        let mut lookup_col_idx = required_col_idx.clone();
        let pk_idx_in_lookup = table
            .pk()
            .iter()
            .map(|order| {
                if let Some(pos) = lookup_col_idx
                    .iter()
                    .position(|idx| *idx == order.column_index)
                {
                    pos
                } else {
                    lookup_col_idx.push(order.column_index);
                    lookup_col_idx.len() - 1
                }
            })
            .collect_vec();
        let lookup_scan = LogicalScan::from(generic::TableScan::new(
            lookup_col_idx,
            table.clone(),
            vec![],
            vec![],
            vec![],
            ctx,
            Condition::true_cond(),
            None,
        ));
        let lookup_batch_scan = lookup_scan.to_batch()?;

        let on_condition = Condition {
            conjunctions: pk_idx_in_key
                .iter()
                .zip_eq_fast(pk_idx_in_lookup)
                .map(|(key_idx, lookup_idx)| {
                    IndexSelectionRule::create_null_safe_equal_expr(
                        *key_idx,
                        search.schema()[*key_idx].data_type(),
                        key_len + lookup_idx,
                        lookup_batch_scan.schema()[lookup_idx].data_type(),
                    )
                })
                .collect(),
        };
        let eq_predicate = EqJoinPredicate::create(
            key_len,
            lookup_batch_scan.schema().len(),
            on_condition.clone(),
        );
        let join = generic::Join::new(
            search,
            lookup_batch_scan,
            on_condition,
            JoinType::Inner,
            (key_len..key_len + required_col_idx.len()).collect(),
        );
        let Some(lookup_join) =
            LogicalJoin::gen_batch_lookup_join(&lookup_scan, eq_predicate, join, false)?
        else {
            return Ok(None);
        };

        let mut plan: BatchPlanRef = lookup_join.into();
        if !predicate.always_true() {
            plan = BatchFilter::new(generic::Filter::new(predicate, plan)).into();
        }
        if let Some(exprs) = project_expr {
            plan = BatchProject::new(generic::Project::new(exprs, plan)).into();
        }
        assert_eq!(plan.schema(), scan.schema());
        Ok(Some(plan))
    }
}

#[cfg(test)]
mod tests {
    use risingwave_pb::hummock::StateTableInfoDelta;

    use crate::test_utils::{LocalFrontend, get_explain_output};

    #[tokio::test]
    async fn test_full_text_index_plans_phrase_or_and_literal_like() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE TABLE docs (id INT PRIMARY KEY, body VARCHAR, output VARCHAR)",
            "CREATE INDEX docs_fts ON docs USING fulltext (body)",
            "CREATE INDEX body_trigrams ON docs USING fulltext ((lower(body))) WITH (analyzer = 'trigram')",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }

        let cases = [
            ("phrase_match(body, 'go go now')", 1, false),
            (
                "phrase_match(body, 'go go') OR keyword_match(body, 'now')",
                1,
                false,
            ),
            (
                "phrase_match(body, 'go') OR phrase_match(output, 'now')",
                0,
                false,
            ),
            ("phrase_match(body, 'go') OR id > 10", 0, false),
            ("phrase_match(body, output)", 0, false),
            ("lower(body) LIKE '%ploy%'", 1, false),
            ("body LIKE '%ploy%'", 0, false),
            ("lower(body) LIKE '%lo%'", 0, false),
            ("lower(body) LIKE '%pl_y%'", 0, false),
            ("lower(body) LIKE '%pl%oy%'", 0, false),
            ("lower(body) LIKE '%ploy%' ESCAPE '!'", 0, false),
            (
                "lower(body) LIKE '%ploy%' OR lower(output) LIKE '%ploy%'",
                0,
                false,
            ),
        ];
        for (filter, searches, union) in cases {
            let plan = frontend
                .get_explain_output(&format!("EXPLAIN SELECT id FROM docs WHERE {filter}"))
                .await;
            assert_eq!(
                plan.matches("BatchFullTextSearch").count(),
                searches,
                "{plan}"
            );
            assert_eq!(plan.contains("BatchUnion"), union, "{plan}");
        }

        frontend
            .run_sql("CREATE INDEX output_trigrams ON docs USING fulltext ((lower(output))) WITH (analyzer = 'trigram')")
            .await
            .unwrap();
        let plan = frontend
            .get_explain_output(
                "EXPLAIN SELECT id FROM docs WHERE lower(body) LIKE '%ploy%' OR lower(output) LIKE '%ploy%'",
            )
            .await;
        assert_eq!(plan.matches("BatchFullTextSearch").count(), 2, "{plan}");
        assert!(
            plan.contains("BatchUnion") && plan.contains("BatchHashAgg"),
            "{plan}"
        );
    }

    #[tokio::test]
    async fn test_full_text_index_requires_current_pinned_snapshot() {
        let frontend = LocalFrontend::new(Default::default()).await;
        frontend
            .run_sql("CREATE TABLE docs (id INT PRIMARY KEY, body VARCHAR)")
            .await
            .unwrap();
        let old_session = frontend.session_ref();
        frontend
            .run_sql_with_session(old_session.clone(), "BEGIN READ ONLY")
            .await
            .unwrap();
        old_session.pinned_snapshot();
        frontend
            .run_sql("CREATE INDEX docs_fts ON docs USING fulltext (body)")
            .await
            .unwrap();
        let query = "EXPLAIN SELECT id FROM docs WHERE keyword_match(body, 'hello')";
        let normal = frontend.get_explain_output(query).await;
        assert!(normal.contains("BatchFullTextSearch"), "{normal}");

        let old_plan = get_explain_output(
            frontend
                .run_sql_with_session(old_session, query)
                .await
                .unwrap(),
        )
        .await;
        assert!(!old_plan.contains("BatchFullTextSearch"), "{old_plan}");
        assert!(old_plan.contains("KeywordMatch"), "{old_plan}");
    }

    #[tokio::test]
    async fn test_full_text_index_requires_committed_read_epoch() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE TABLE docs (id INT PRIMARY KEY, body VARCHAR)",
            "CREATE INDEX docs_fts ON docs USING fulltext (body)",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }
        let query = "EXPLAIN SELECT id FROM docs WHERE keyword_match(body, 'hello')";
        let plan = frontend.get_explain_output(query).await;
        assert!(plan.contains("BatchFullTextSearch"), "{plan}");

        for setting in [
            "SET batch_read_latest_committed = true",
            "SET query_epoch = 65536",
            "SET visibility_mode = 'all'",
        ] {
            let session = frontend.session_ref();
            frontend
                .run_sql_with_session(session.clone(), setting)
                .await
                .unwrap();
            let plan =
                get_explain_output(frontend.run_sql_with_session(session, query).await.unwrap())
                    .await;
            assert!(!plan.contains("BatchFullTextSearch"), "{setting}: {plan}");
            assert!(plan.contains("KeywordMatch"), "{setting}: {plan}");
        }

        let plan = frontend
            .get_explain_output(
                "EXPLAIN SELECT id FROM docs FOR SYSTEM_TIME AS OF '2025-01-01T00:00:00Z' \
                 WHERE keyword_match(body, 'hello')",
            )
            .await;
        assert!(!plan.contains("BatchFullTextSearch"), "{plan}");
        assert!(plan.contains("KeywordMatch"), "{plan}");
    }

    #[tokio::test]
    async fn test_full_text_index_requires_primary_key_in_stream_key() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE TABLE docs (id INT PRIMARY KEY, body VARCHAR)",
            "CREATE MATERIALIZED VIEW single AS SELECT max(body) AS body FROM docs",
            "CREATE MATERIALIZED VIEW ordered AS SELECT id, body FROM docs ORDER BY body",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }
        for (sql, expected) in [
            (
                "CREATE INDEX single_fts ON single USING fulltext (body)",
                "to have a primary key",
            ),
            (
                "CREATE INDEX ordered_fts ON ordered USING fulltext (body)",
                "outside its stream key",
            ),
        ] {
            let err = frontend.run_sql(sql).await.unwrap_err().to_string();
            assert!(err.contains(expected), "{sql}: {err}");
        }
    }

    #[tokio::test]
    async fn test_full_text_index_does_not_replace_equality_lookups() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE TABLE docs (id INT PRIMARY KEY, tag VARCHAR, body VARCHAR)",
            "CREATE INDEX docs_tag ON docs (tag)",
            "CREATE INDEX docs_fts ON docs USING fulltext (body)",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }
        for (filter, uses_full_text) in [
            ("id = 1", false),
            ("id IN (1, 2)", false),
            ("tag = 'a'", false),
            ("id > 1", true),
            ("tag > 'a'", true),
            ("true", true),
        ] {
            let plan = frontend
                .get_explain_output(&format!(
                    "EXPLAIN SELECT * FROM docs WHERE {filter} AND keyword_match(body, 'hello')"
                ))
                .await;
            assert_eq!(
                plan.contains("BatchFullTextSearch"),
                uses_full_text,
                "{filter}: {plan}"
            );
        }
    }

    #[tokio::test]
    async fn test_full_text_index_falls_back_when_another_scan_lowers_read_epoch() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE TABLE docs (id INT PRIMARY KEY, body VARCHAR)",
            "CREATE INDEX docs_fts ON docs USING fulltext (body)",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }
        let session = frontend.session_ref();
        let manager = session.env().hummock_snapshot_manager();
        let mut version = manager.acquire().version().clone();
        version.id += 1;
        let updates = version
            .state_table_info
            .info()
            .iter()
            .map(|(&id, info)| {
                (
                    id,
                    StateTableInfoDelta {
                        committed_epoch: 65536,
                        compaction_group_id: info.compaction_group_id,
                    },
                )
            })
            .collect();
        version
            .state_table_info
            .apply_delta(&updates, &Default::default());
        manager.init(version);
        frontend
            .run_sql("CREATE TABLE lagging (other_id INT PRIMARY KEY)")
            .await
            .unwrap();

        let plan = frontend
            .get_explain_output(
                "EXPLAIN SELECT id FROM docs JOIN lagging ON id = other_id \
                 WHERE keyword_match(body, 'hello')",
            )
            .await;
        assert!(!plan.contains("BatchFullTextSearch"), "{plan}");
        assert!(plan.contains("KeywordMatch"), "{plan}");
    }
}
