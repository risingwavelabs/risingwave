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

//! Streaming `MATCH_RECOGNIZE` executor over **ordered input**.
//!
//! Scope: append-only input, `ONE ROW PER MATCH`,
//! `AFTER MATCH SKIP {PAST LAST ROW | TO NEXT ROW | TO {FIRST | LAST} <var>}`,
//! `MEASURES` with per-variable navigation (`FIRST`/`LAST`/bare `var.col`) and `CLASSIFIER()`.
//!
//! The ordered-input model: an upstream `EowcSort` (same fragment) delivers rows already in
//! full `ORDER BY` order, strictly below each watermark it then forwards, with partitions
//! interleaved. This executor therefore owns **only NFA state and match finalization**: each
//! partition keeps an [`IncrementalMatcher`] fed on arrival, plus the retained rows its live
//! matches still reference. There is no out-of-order buffer here, and consumed history is never
//! rescanned; the matcher does re-scan the *unfrozen suffix* on arrival, so per-row work is
//! proportional to the rows a still-open partial holds live, not to the new rows alone.
//!
//! Emission is on decidability, gated by [`match_is_final`]: the first provisional match is
//! emitted once no gap position before it is alive at the boundary (an alive gap could still
//! yield an earlier, leftmost-preferred match), and no more-preferred path from its own start can
//! be completed by future rows ([`Nfa::may_extend`] probed at the buffer boundary), or its
//! `WITHIN` deadline has strictly passed the watermark, which decides both questions at once.
//! Consumed rows are deleted; rows are retained only while a live partial or held match references
//! them. `AFTER MATCH SKIP TO FIRST|LAST` degradations and scan-budget exhaustion are *reported*,
//! never silent and never actor-fatal — see [`report_skip_degradation_once`] and
//! [`report_scan_budget_once`].
//!
//! State: one table of the retained rows, keyed `(partition..., order..., seq)`. Recovery rebuilds
//! each partition's matcher by re-feeding its retained rows in key order — deterministic, so
//! replayed emission (the hidden `_match_id` is the match's start-row `seq`) is byte-identical.
//! That guarantee is scoped to recovery and rescale, for matches anchored at committed rows:
//! a match whose start row was uncommitted at a crash re-mints that row's seq on replay (as
//! generated ids do system-wide), and `seq` freezes each tie's *arrival* order, so re-creating
//! the MV or replaying the topic may interleave equal-ORDER-BY rows differently and legitimately
//! produce different matches (the standard leaves tie order implementation-defined).

use std::collections::BTreeMap;

use futures::{StreamExt, pin_mut};
use risingwave_common::array::{Op, StreamChunk};
use risingwave_common::hash::VnodeBitmapExt;
use risingwave_common::row::{OwnedRow, Row, RowExt, once};
use risingwave_common::types::{
    DataType, Datum, DefaultOrd, DefaultOrdered, ScalarImpl, ToOwnedDatum,
};
use risingwave_expr::ExprError;
use risingwave_expr::aggregate::{AggCall, BoxedAggregateFunction, build_append_only};
use risingwave_expr::expr::{EvalErrorReport, NonStrictExpression, build_non_strict_from_prost};
use risingwave_pb::stream_plan::{
    MatchRecognizeDefine as PbMatchRecognizeDefine,
    MatchRecognizeMeasure as PbMatchRecognizeMeasure,
};
use risingwave_storage::StateStore;

use super::incremental::{Finalized, IncrementalMatcher, Seq};
use super::nfa::{CandidateMatcher, Nfa, ScanBudget, SkipDegradation, SkipMode, WalkScratch};
use crate::common::table::state_table::StateTable;
use crate::executor::match_recognize::nfa::VarId;
use crate::executor::monitor::MatchRecognizeMetrics;
use crate::executor::prelude::*;
use crate::task::ActorEvalErrorReport;

/// Report an `AFTER MATCH SKIP` degradation ([`SkipDegradation`]) — unless the same degradation was
/// already reported in this watermark pass, in which case it is dropped.
///
/// The condition is data-dependent and deliberately not fatal (see [`SkipMode::next_pos`] for why an
/// error would turn a committed materialized view into a crash loop), so the only thing left is to
/// make it visible. It goes to the actor's [`EvalErrorReport`], which is the surface every expression
/// evaluation error in this operator already uses: the rate-limited `stream_expr_error` log and the
/// `user_compute_error` metric, labelled `["ExprError", executor_name, fragment_id]`.
///
/// **The carrier is new, the surface is not.** Nothing else in the tree hands `EvalErrorReport` a
/// *synthesized* error — every other reporter passes on an error produced by an actual expression
/// evaluation. [`ExprError`] is nonetheless the only type the trait accepts, and
/// `ExprError::InvalidParam` is the honest fit: the query's `AFTER MATCH SKIP` parameter cannot be
/// honored. (`ExprError::Custom` was rejected — it is the UDF error channel and slated for removal;
/// `Internal`/`InvalidState` would misreport a user-query problem as an engine fault.) Two
/// consequences to expect when reading the output:
///
///  * the log line carries the surface's fixed prefix `failed to evaluate expression`, hardcoded in
///    `ActorContext::on_compute_error`, even though no expression was evaluated here. The actionable
///    content is the `error=` field, which is self-contained;
///  * the metric labels separate this operator from others, but not this operator's own
///    `DEFINE`/`MEASURES`/`WITHIN` evaluation errors, which report through the same labels. So the
///    metric reads as "this `MATCH_RECOGNIZE` query is unhealthy" and the log line is what says why.
///
/// **Volume policy.** The cause is a property of the query, not of one row: a skip target that no
/// match can ever bind degrades on every match, forever, and even a target that only *sometimes*
/// fails to bind (`PATTERN (a? b)` with `SKIP TO FIRST b`, degrading on the matches where `a` did not
/// bind) repeats without bound. The diagnostic names the skip clause, its target variable and the
/// applied fallback — and nothing row-, match- or partition-specific — so every repetition within one
/// watermark pass is a byte-identical duplicate carrying no new information, at the cost of a
/// `format!` on the emit path. `already_reported` therefore holds the kinds already reported in this
/// pass (at most two exist, and `Vec::new()` allocates only if one actually fires); it is reset per
/// pass, so a persisting condition keeps producing one report per kind per watermark — a steady
/// signal, bounded by watermark frequency rather than by match or partition count. The trade-off is
/// deliberate: the metric counts *passes* that degraded, not degradations.
fn report_skip_degradation_once(
    report: &impl EvalErrorReport,
    skip: &SkipMode,
    degradation: SkipDegradation,
    already_reported: &mut Vec<SkipDegradation>,
) {
    if already_reported.contains(&degradation) {
        return;
    }
    already_reported.push(degradation);
    // The mode is named once, by `clause_name`; `describe` names the target variable and the fallback.
    report.report(ExprError::InvalidParam {
        name: skip.clause_name(),
        reason: degradation.describe(skip).into(),
    });
}

/// Walk steps — predicate evaluations plus recursion descents, ε-transitions included — one
/// partition visit may spend across all its NFA walks (matching, eviction liveness, extension
/// probing) before the visit degrades; see [`ScanBudget`]. The
/// matcher's worst case is exponential for pathological patterns whose `DEFINE`s read the running
/// label assignment (path-independent patterns are memoized and never approach this); the budget
/// converts that from a pinned compute node into a bounded, reported degradation. Sized so that
/// realistic patterns stay orders of magnitude below it: a memoized scan costs
/// O(states × rows) per start.
const SCAN_BUDGET_EVALUATIONS: usize = 1 << 20;

/// Report a spent [`ScanBudget`] — once per message pass (the cause is a property of the query
/// and its buffered data, so per-visit repeats add volume, not information).
fn report_scan_budget_once(report: &impl EvalErrorReport, already_reported: &mut bool) {
    if *already_reported {
        return;
    }
    *already_reported = true;
    report.report(ExprError::InvalidParam {
        name: "MATCH_RECOGNIZE",
        reason: format!(
            "pattern-match scan budget ({SCAN_BUDGET_EVALUATIONS} predicate evaluations) \
             exhausted while processing one partition; the partition is left undecided for this \
             visit (nothing emitted or evicted beyond what was already decided) and will be \
             retried. This indicates a pattern with catastrophic backtracking over the buffered \
             data — simplify nested optional/alternation quantifiers, or add/tighten WITHIN"
        )
        .into(),
    });
}

/// Close a watermark pass: the generic exhaustion report, unless a stuck visit already reported.
///
/// Both reports end in the same rate-limited log line (`ActorContext::on_compute_error`, one per
/// second by default), and the stuck one carries strictly more: reported as it happens, the
/// generic line of an earlier, progressing partition — or of the stuck visit itself — would take
/// the slot pass after pass and the stuck line with its retained-row count would never print. So
/// the pass holds the generic report back until it knows no visit was stuck. The two counters are
/// unaffected: each still counts every visit.
fn report_scan_budget_unless_stuck(
    report: &impl EvalErrorReport,
    exhausted: bool,
    reported_stuck: bool,
) {
    if exhausted && !reported_stuck {
        report_scan_budget_once(report, &mut false);
    }
}

/// Report a stuck visit once per pass: the budget was spent and nothing moved, so the partition
/// will spend it again next visit with the same outcome. Only sizes are reported — never the
/// partition key or its rows; the actor and table labels on the counter locate the query.
fn report_stuck_visit_once(
    report: &impl EvalErrorReport,
    retained_rows: usize,
    already_reported: &mut bool,
) {
    if *already_reported {
        return;
    }
    *already_reported = true;
    report.report(ExprError::InvalidParam {
        name: "MATCH_RECOGNIZE",
        reason: format!(
            "a partition visit exhausted the pattern-match scan budget \
             ({SCAN_BUDGET_EVALUATIONS} predicate evaluations) without making progress: no scan \
             or freeze cursor moved, nothing was emitted and nothing evicted, over {retained_rows} \
             retained rows. The next visit will repeat the same work until new rows change the \
             partition. Without WITHIN the partition will not decide unless rows or the query \
             change; with WITHIN, window closure drains only the matches the truncated scan \
             reached, and a scan starved before finding any sheds nothing. Simplify the pattern, \
             or add or tighten WITHIN if the scan does find matches"
        )
        .into(),
    });
}

/// How a [`MeasureSlot`] resolves against the rows of a match: the wire enum, used directly (the
/// variants are documented in `stream_plan.proto`) — a parallel executor-side enum was one more
/// thing to keep in lockstep with the planner for no representational gain. `Unspecified` is
/// rejected in [`CompiledMeasure::from_protobuf`], so no constructed slot carries it.
use risingwave_pb::stream_plan::match_recognize_measure_slot::Kind as MeasureSlotKind;

/// A `SUM`/`AVG` aggregate kernel for a slot, plus the input column type used to feed it.
struct AggSlot {
    func: BoxedAggregateFunction,
    col_type: DataType,
}

/// One navigation input that a measure expression reads. The executor materializes one value per
/// slot from a match's rows and labels, forming the synthetic row the measure is evaluated over.
struct MeasureSlot {
    kind: MeasureSlotKind,
    /// Pattern variables this slot navigates over (several for a `SUBSET`). A row matches if its
    /// label is any of these. Empty for [`MeasureSlotKind::Classifier`].
    vars: Vec<String>,
    /// Input column index to read. Unused for [`MeasureSlotKind::Classifier`].
    col_idx: usize,
    /// The aggregate kernel for [`MeasureSlotKind::Sum`] (`AVG` is lowered to `Sum` plus `Count`).
    agg: Option<AggSlot>,
}

/// A `MEASURES` item compiled for execution.
pub struct CompiledMeasure {
    /// Expression over the synthetic per-match row: `InputRef(i)` reads `slots[i]`.
    expr: NonStrictExpression,
    slots: Vec<MeasureSlot>,
}

impl CompiledMeasure {
    /// Builds a compiled measure from its protobuf, building any aggregate kernels its slots need.
    pub fn from_protobuf(
        pb: &PbMatchRecognizeMeasure,
        error_report: impl EvalErrorReport + 'static,
    ) -> StreamExecutorResult<Self> {
        let expr = build_non_strict_from_prost(
            pb.expr
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("MATCH_RECOGNIZE measure missing expression"))?,
            error_report,
        )?;
        let slots = pb
            .slots
            .iter()
            .map(|s| {
                let kind = s.kind();
                // Fail fast rather than silently changing measure semantics under a corrupt plan
                // or version skew. (An out-of-range wire value decodes as UNSPECIFIED via
                // `s.kind()`.) Every later match on the kind relies on this rejection.
                if kind == MeasureSlotKind::Unspecified {
                    return Err(anyhow::anyhow!(
                        "invalid MATCH_RECOGNIZE measure slot kind: {}",
                        s.kind
                    )
                    .into());
                }
                let agg = match kind {
                    MeasureSlotKind::Sum => {
                        let call =
                            AggCall::from_protobuf(s.agg_call.as_ref().ok_or_else(|| {
                                anyhow::anyhow!(
                                    "MATCH_RECOGNIZE SUM/AVG measure slot missing agg_call"
                                )
                            })?)?;
                        let col_type = call.args.arg_types()[0].clone();
                        let func = build_append_only(&call)?;
                        Some(AggSlot { func, col_type })
                    }
                    _ => None,
                };
                Ok(MeasureSlot {
                    kind,
                    vars: s.vars.clone(),
                    col_idx: s.col_idx as usize,
                    agg,
                })
            })
            .collect::<StreamExecutorResult<Vec<_>>>()?;
        Ok(CompiledMeasure { expr, slots })
    }
}

impl MeasureSlot {
    /// Resolves this slot against a match: `rows[start..]` are the matched rows and `labels[i]` is
    /// the pattern variable bound to `rows[start + i]`.
    async fn resolve(
        &self,
        rows: &[BufferedRow],
        start: usize,
        labels: &[String],
        error_report: &impl risingwave_expr::expr::EvalErrorReport,
    ) -> StreamExecutorResult<Datum> {
        // The column value of the row at match-relative index `j`.
        let col_at = |j: usize| rows[start + j].row.datum_at(self.col_idx).to_owned_datum();
        // Whether a row's label is one this slot navigates over (a plain var, or any SUBSET member).
        let matches = |l: &String| self.vars.iter().any(|v| v == l);
        Ok(match self.kind {
            MeasureSlotKind::Classifier => {
                labels.last().map(|s| ScalarImpl::Utf8(s.as_str().into()))
            }
            MeasureSlotKind::First => labels.iter().position(&matches).and_then(col_at),
            MeasureSlotKind::Last => labels.iter().rposition(&matches).and_then(col_at),
            MeasureSlotKind::CountStar => Some(ScalarImpl::Int64(labels.len() as i64)),
            MeasureSlotKind::Count => {
                // Compare by reference: owning every candidate datum just to count non-nulls
                // would clone each one.
                let n = labels
                    .iter()
                    .enumerate()
                    .filter(|(j, l)| {
                        matches(l) && rows[start + *j].row.datum_at(self.col_idx).is_some()
                    })
                    .count();
                Some(ScalarImpl::Int64(n as i64))
            }
            MeasureSlotKind::Min => labels
                .iter()
                .enumerate()
                .filter(|(_, l)| matches(l))
                .filter_map(|(j, _)| rows[start + j].row.datum_at(self.col_idx))
                .min_by(|a, b| a.default_cmp(b))
                .map(|r| r.into_scalar_impl()),
            MeasureSlotKind::Max => labels
                .iter()
                .enumerate()
                .filter(|(_, l)| matches(l))
                .filter_map(|(j, _)| rows[start + j].row.datum_at(self.col_idx))
                .max_by(|a, b| a.default_cmp(b))
                .map(|r| r.into_scalar_impl()),
            // Rejected in `from_protobuf`; a constructed slot never carries it. NULL (the
            // non-strict convention) rather than a panic, should that invariant ever break.
            MeasureSlotKind::Unspecified => None,
            MeasureSlotKind::Sum => {
                let agg = self.agg.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("MATCH_RECOGNIZE SUM measure slot has no kernel")
                })?;
                // Feed the kernel a single-column chunk of the col values over the matching rows.
                let input: Vec<(Op, OwnedRow)> = labels
                    .iter()
                    .enumerate()
                    .filter(|(_, l)| matches(l))
                    .map(|(j, _)| (Op::Insert, OwnedRow::new(vec![col_at(j)])))
                    .collect();
                if input.is_empty() {
                    None
                } else {
                    let chunk = StreamChunk::from_rows(&input, std::slice::from_ref(&agg.col_type));
                    // A kernel error here is a DATA error — numeric overflow in SUM is the
                    // canonical one — on rows that recovery will replay verbatim: propagating it
                    // kills the actor and every restart replays the same rows into the same
                    // overflow, an unrecoverable crash loop from one bad match. Mirror what
                    // `NonStrictExpression` does for every other expression in this operator:
                    // report through the actor's error report and yield NULL for the measure.
                    let evaluated = async {
                        let mut state = agg.func.create_state()?;
                        agg.func.update(&mut state, &chunk).await?;
                        agg.func.get_result(&state).await
                    }
                    .await;
                    match evaluated {
                        Ok(d) => d,
                        Err(e) => {
                            error_report.report(e);
                            None
                        }
                    }
                }
            }
        })
    }
}

/// How a [`DefineSlot`] resolves against the candidate row: the wire enum, used directly (see
/// [`MeasureSlotKind`] for the rationale). `Unspecified` and physical `Next` — which the binder
/// rejects in `DEFINE` — are rejected in [`CompiledDefine::from_protobuf`], so no constructed
/// slot carries them.
use risingwave_pb::stream_plan::match_recognize_define_slot::Kind as DefineSlotKind;

/// One input a `DEFINE` predicate reads (mirrors the planner's [`DefineSlot`]).
struct DefineSlot {
    kind: DefineSlotKind,
    vars: Vec<String>,
    /// `vars` by [`VarId`], bound against the automaton in [`DefineTable::bind`]: whether a label
    /// belongs to the set this slot navigates over, as one index instead of a name comparison per
    /// label per question. Empty for the kinds that read no labels (the candidate row, a physical
    /// `PREV`), so a pattern pays for the table only where a running navigation uses it.
    members: Vec<bool>,
    col_idx: usize,
    offset: usize,
}

impl DefineSlot {
    /// Whether the slot navigates over the running label assignment (`FIRST`/`LAST`), the only
    /// kinds that ask which variables a label belongs to.
    fn reads_labels(&self) -> bool {
        matches!(
            self.kind,
            DefineSlotKind::RunningFirst | DefineSlotKind::RunningLast
        )
    }
}

/// A `DEFINE` predicate compiled for execution: a boolean condition over a synthetic slot row.
pub struct CompiledDefine {
    symbol: String,
    condition: NonStrictExpression,
    slots: Vec<DefineSlot>,
    /// Column of this predicate in a [`VerdictCache`], when its verdict at a row is a function of
    /// the row's position alone — every slot reads the candidate row or a physical `PREV` — so it
    /// can be evaluated once per row per matcher instead of once per path that reaches the row.
    /// `None` for a predicate that reads the running label assignment (`FIRST`/`LAST`), whose
    /// verdict depends on the match path. Assigned by [`DefineTable::assign_verdict_slots`].
    verdict_slot: Option<usize>,
}

impl CompiledDefine {
    /// Whether the verdict at a row is a function of the row's position alone: every slot reads
    /// the candidate row or a physical `PREV`, none the running label assignment. The one
    /// condition behind both the walker's `(state, position)` failure memo (query-wide, see
    /// `Memo` in the NFA module) and the per-predicate [`VerdictCache`].
    fn is_path_independent(&self) -> bool {
        self.slots
            .iter()
            .all(|s| matches!(s.kind, DefineSlotKind::SelfCol | DefineSlotKind::Prev))
    }
}

impl CompiledDefine {
    pub fn from_protobuf(
        pb: &PbMatchRecognizeDefine,
        error_report: impl EvalErrorReport + 'static,
    ) -> StreamExecutorResult<Self> {
        let condition = build_non_strict_from_prost(
            pb.condition
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("MATCH_RECOGNIZE define missing condition"))?,
            error_report,
        )?;
        let slots = pb
            .slots
            .iter()
            .map(|s| {
                let kind = s.kind();
                // The binder rejects physical NEXT in DEFINE (a verdict depending on rows after
                // the candidate needs per-candidate decidability), so no plan this frontend
                // produces carries it — reject rather than evaluate a watermark-unsafe,
                // arrival-order-dependent read from a skewed plan. UNSPECIFIED (also what an
                // out-of-range wire value decodes to) fails fast rather than silently changing
                // the predicate's meaning. Every later match on the kind relies on this.
                if kind == DefineSlotKind::Next {
                    return Err(StreamExecutorError::from(anyhow::anyhow!(
                        "physical NEXT in a MATCH_RECOGNIZE DEFINE is not supported"
                    )));
                }
                if kind == DefineSlotKind::Unspecified {
                    return Err(StreamExecutorError::from(anyhow::anyhow!(
                        "invalid MATCH_RECOGNIZE define slot kind: {}",
                        s.kind
                    )));
                }
                Ok(DefineSlot {
                    kind,
                    vars: s.vars.clone(),
                    members: Vec::new(),
                    col_idx: s.col_idx as usize,
                    offset: s.offset as usize,
                })
            })
            .collect::<StreamExecutorResult<Vec<_>>>()?;
        Ok(CompiledDefine {
            symbol: pb.symbol.clone(),
            condition,
            slots,
            verdict_slot: None,
        })
    }
}

/// The compiled `DEFINE`s by pattern variable, bound against the automaton's interned ids: the
/// walker asks [`DefineMatcher::matches`] once per candidate row per path, and this makes the
/// predicate lookup an index instead of a hash of the variable's name.
pub struct DefineTable {
    by_var: Vec<Option<CompiledDefine>>,
}

impl DefineTable {
    /// Bind the compiled defines to the pattern's variables. A define whose symbol the pattern
    /// does not use cannot come from the binder (it rejects the shape), so it means a corrupt or
    /// skewed plan: fail the build, like every other decode check, rather than run a plan whose
    /// meaning is in doubt.
    pub fn bind(nfa: &Nfa, defines: Vec<CompiledDefine>) -> StreamExecutorResult<Self> {
        let names = nfa.var_names();
        let mut by_var: Vec<Option<CompiledDefine>> = (0..names.len()).map(|_| None).collect();
        for mut def in defines {
            let Some(var) = nfa.var_id(&def.symbol) else {
                return Err(anyhow::anyhow!(
                    "MATCH_RECOGNIZE DEFINE for `{}`, which the pattern does not use",
                    def.symbol
                )
                .into());
            };
            for slot in &mut def.slots {
                if !slot.reads_labels() {
                    continue;
                }
                slot.members = names
                    .iter()
                    .map(|name| slot.vars.iter().any(|v| v == name))
                    .collect();
            }
            by_var[var as usize] = Some(def);
        }
        Ok(Self { by_var })
    }

    fn get(&self, var: VarId) -> Option<&CompiledDefine> {
        self.by_var.get(var as usize).and_then(|d| d.as_ref())
    }

    fn iter(&self) -> impl Iterator<Item = &CompiledDefine> {
        self.by_var.iter().flatten()
    }

    /// Give every path-independent `DEFINE` a dense column index in the [`VerdictCache`], in
    /// variable-id order; returns the number of columns. Nothing persists the assignment.
    fn assign_verdict_slots(&mut self) -> usize {
        let mut next = 0;
        for def in self.by_var.iter_mut().flatten() {
            def.verdict_slot = def.is_path_independent().then(|| {
                next += 1;
                next - 1
            });
        }
        next
    }
}

/// Evaluates `DEFINE` predicates against the in-progress match, driving the NFA. Holds the
/// retained rows of one partition and the compiled `DEFINE`s; a variable with no `DEFINE` is
/// universally true.
struct DefineMatcher<'a> {
    rows: &'a [BufferedRow],
    defines: &'a DefineTable,
    /// `WITHIN` span predicate over `[last_order_key, first_order_key]`. Applied as a candidate is
    /// bound so the NFA prunes any extension that would push the match's span past the bound,
    /// yielding the longest match that fits the window rather than rejecting an overshooting greedy
    /// match after the fact.
    within: Option<&'a NonStrictExpression>,
    /// Verdicts of the path-independent predicates at every row, filled on first evaluation. The
    /// matcher borrows `rows` immutably for its whole life, so no entry can go stale; the cache
    /// simply dies with the matcher.
    verdicts: VerdictCache,
}

/// Per-matcher memo of `DEFINE` verdicts: one cell per `(row, path-independent predicate)`.
///
/// A backtracking walk asks the same `(var, pos)` question once per path that reaches the row —
/// every pending start of an unbroken run re-evaluates every row of the run, so a run of `r` rows
/// costs `Θ(r²)` predicate evaluations per arrival, each an expression-tree evaluation over a
/// synthetic row. For a predicate whose slots read only the candidate row or a physical `PREV`,
/// the answer is a function of `pos` alone (the read positions are position-determined, the
/// running label assignment is not consulted), so it is computed once per row per matcher and the
/// remaining `Θ(r²)` are cell loads. The `WITHIN` span test stays outside the cache: it depends on
/// the match start.
///
/// Cells are allocated lazily in chunks of [`VERDICT_CHUNK_ROWS`] rows, on the first verdict
/// stored in a chunk. A matcher is built per arriving row, per gate check and per prune pass over
/// a buffer that can be far longer than the region the walk touches — a run of matchless rows
/// awaiting the next watermark's prune sits in the buffer while each arrival's rescan is `O(1)` —
/// and an eager `rows × slots` reservation would make every such construction `Θ(buffer)`,
/// quadratic over a watermark interval (the trap `Memo` in the NFA module documents for its
/// per-walk reservation). Construction is one pointer slot per chunk; memory touched follows the
/// positions the walk visits.
///
/// Cells are atomics only because the walker requires `Sync` (the matcher is shared by reference
/// across its async recursion). There is one logical thread of execution and never a concurrent
/// accessor, so every access is `Relaxed`.
struct VerdictCache {
    chunks: Box<[std::sync::OnceLock<Box<[std::sync::atomic::AtomicU8]>>]>,
    slots: usize,
    /// Predicate evaluations actually performed, for tests that pin the cache's effect.
    #[cfg(test)]
    evaluations: std::sync::atomic::AtomicUsize,
}

/// Rows per lazily allocated chunk of [`VerdictCache`] cells.
const VERDICT_CHUNK_ROWS: usize = 256;
const VERDICT_UNKNOWN: u8 = 0;
const VERDICT_FALSE: u8 = 1;
const VERDICT_TRUE: u8 = 2;

impl VerdictCache {
    fn new(rows: usize, slots: usize) -> Self {
        // No qualifying predicate: no chunks, and `get` is never reached (`verdict_slot` is `None`
        // for every define).
        let n_chunks = if slots == 0 {
            0
        } else {
            rows.div_ceil(VERDICT_CHUNK_ROWS)
        };
        Self {
            chunks: std::iter::repeat_with(std::sync::OnceLock::new)
                .take(n_chunks)
                .collect(),
            slots,
            #[cfg(test)]
            evaluations: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn get(&self, pos: usize, slot: usize) -> Option<bool> {
        let chunk = self.chunks[pos / VERDICT_CHUNK_ROWS].get()?;
        let cell = &chunk[(pos % VERDICT_CHUNK_ROWS) * self.slots + slot];
        match cell.load(std::sync::atomic::Ordering::Relaxed) {
            VERDICT_TRUE => Some(true),
            VERDICT_FALSE => Some(false),
            _ => None,
        }
    }

    fn set(&self, pos: usize, slot: usize, verdict: bool) {
        let chunk = self.chunks[pos / VERDICT_CHUNK_ROWS].get_or_init(|| {
            // Zeroed cells: `VERDICT_UNKNOWN`.
            std::iter::repeat_with(|| std::sync::atomic::AtomicU8::new(VERDICT_UNKNOWN))
                .take(VERDICT_CHUNK_ROWS * self.slots)
                .collect()
        });
        let v = if verdict { VERDICT_TRUE } else { VERDICT_FALSE };
        chunk[(pos % VERDICT_CHUNK_ROWS) * self.slots + slot]
            .store(v, std::sync::atomic::Ordering::Relaxed);
    }

    /// Chunks whose cells were allocated, for tests that pin the laziness.
    #[cfg(test)]
    fn allocated_chunks(&self) -> usize {
        self.chunks.iter().filter(|c| c.get().is_some()).count()
    }
}

impl<'a> DefineMatcher<'a> {
    fn new(
        rows: &'a [BufferedRow],
        defines: &'a DefineTable,
        within: Option<&'a NonStrictExpression>,
    ) -> Self {
        let slots = defines.iter().filter(|d| d.verdict_slot.is_some()).count();
        // The columns must be exactly `0..slots`: a gap or a duplicate would alias two predicates
        // onto one cell and answer one predicate's question with the other's verdict.
        debug_assert!(
            {
                let mut seen = vec![false; slots];
                defines
                    .iter()
                    .filter_map(|d| d.verdict_slot)
                    .all(|c| c < slots && !std::mem::replace(&mut seen[c], true))
            },
            "verdict slots must be dense and unique; assign them with `DefineTable::assign_verdict_slots`"
        );
        Self {
            rows,
            defines,
            within,
            verdicts: VerdictCache::new(rows.len(), slots),
        }
    }
}

impl DefineMatcher<'_> {
    /// The value a slot reads for a candidate at `pos` being tested for pattern variable `var`, where
    /// `match_start` is the match's first row and `labels[k]` is the variable bound to
    /// `rows[match_start + k]`.
    ///
    /// `labels` covers only the rows *already* bound, so for running navigation the candidate is the
    /// implicit trailing label: while its membership is still tentative, the running set a `DEFINE`
    /// predicate sees is `labels ++ [var]`. It therefore participates in `RunningFirst`/`RunningLast`
    /// whenever the slot's variable set contains `var` — including via a `SUBSET` that has `var` as a
    /// member. This is what makes `DEFINE a AS LAST(a.v) = a.v` a tautology, as SQL:2016 requires: a
    /// pattern-variable-qualified column reference *is* `RUNNING LAST` of that column, and the binder
    /// already lowers the bare `a.v` inside `a`'s own `DEFINE` to the candidate row.
    fn slot_value(
        &self,
        slot: &DefineSlot,
        var: VarId,
        pos: usize,
        match_start: usize,
        labels: &[VarId],
    ) -> Datum {
        let col_at = |i: usize| self.rows[i].row.datum_at(slot.col_idx).to_owned_datum();
        // A slot reaches a matcher only through a bound table (`DefineTable::bind` is the sole
        // constructor), so a label-reading slot's `members` covers every id the automaton can ask
        // about; the other kinds carry none.
        debug_assert_eq!(
            slot.members.len(),
            if slot.reads_labels() {
                self.defines.by_var.len()
            } else {
                0
            }
        );
        let in_var = |l: VarId| slot.members.get(l as usize).copied().unwrap_or(false);
        // Whether the candidate row itself belongs to the set this slot navigates over.
        let candidate_in_var = in_var(var);
        match slot.kind {
            DefineSlotKind::SelfCol => col_at(pos),
            DefineSlotKind::Prev => pos.checked_sub(slot.offset).and_then(col_at),
            // The candidate is the running first only when no earlier row of the match is in the set.
            DefineSlotKind::RunningFirst => labels
                .iter()
                .position(|&l| in_var(l))
                .map(|k| match_start + k)
                .or_else(|| candidate_in_var.then_some(pos))
                .and_then(col_at),
            // The candidate is the newest row, so it is the running last whenever it is in the set.
            DefineSlotKind::RunningLast => candidate_in_var
                .then_some(pos)
                .or_else(|| {
                    labels
                        .iter()
                        .rposition(|&l| in_var(l))
                        .map(|k| match_start + k)
                })
                .and_then(col_at),
            // Both rejected in `from_protobuf`; a constructed slot never carries them. NULL (the
            // non-strict convention) rather than a panic, should that invariant ever break.
            DefineSlotKind::Next | DefineSlotKind::Unspecified => None,
        }
    }
}

impl CandidateMatcher for DefineMatcher<'_> {
    async fn matches(
        &self,
        var: VarId,
        pos: usize,
        labels: &[VarId],
    ) -> StreamExecutorResult<bool> {
        // `labels` covers the rows before the candidate (see the trait contract), so it is never
        // longer than `pos`. A caller that broke that would, without overflow checks, wrap
        // `match_start` past the buffer; refuse the candidate instead and say so.
        let Some(match_start) = pos.checked_sub(labels.len()) else {
            crate::consistency::consistency_panic!(
                pos,
                labels = labels.len(),
                "MATCH_RECOGNIZE candidate has more bound labels than preceding rows",
            );
            return Ok(false);
        };
        // A pattern variable with no DEFINE matches every row; one with a DEFINE must satisfy it.
        if let Some(def) = self.defines.get(var) {
            let cached = def
                .verdict_slot
                .and_then(|slot| self.verdicts.get(pos, slot));
            let holds = match cached {
                Some(holds) => holds,
                None => {
                    #[cfg(test)]
                    self.verdicts
                        .evaluations
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let synthetic: Vec<Datum> = def
                        .slots
                        .iter()
                        .map(|slot| self.slot_value(slot, var, pos, match_start, labels))
                        .collect();
                    let value = def
                        .condition
                        .eval_row_infallible(&OwnedRow::new(synthetic))
                        .await;
                    let holds = value.is_some_and(|s| s.into_bool());
                    if let Some(slot) = def.verdict_slot {
                        self.verdicts.set(pos, slot, holds);
                    }
                    holds
                }
            };
            if !holds {
                return Ok(false);
            }
        }
        // WITHIN: binding `pos` extends the match to span `[match_start, pos]`. Reject the candidate
        // if that span exceeds the bound, so the NFA backtracks to a shorter match that fits.
        //
        // One comparison, not an expression call. The span predicate is `last <= first + bound` and
        // `BufferedRow::deadline` is that same `first + bound`, already evaluated once per row at
        // ingest — the binder builds both from one expression precisely so its two WITHIN consumers
        // agree on every input, including calendar intervals, and `lower_within`'s
        // `within_predicate_right_hand_side_is_the_deadline` test pins that. Reusing it here removes
        // an allocation, two `Datum` clones and a boxed expression walk from the hottest path in the
        // operator: this runs once per predicate evaluation, up to the whole scan budget per visit,
        // and for a pattern variable with no `DEFINE` it was the entire cost of an evaluation.
        //
        // A deadline past the order key type's range admits every row ([`Deadline::Never`]; see
        // [`eval_deadline`]). `order_key` is never NULL for a buffered row — those are dropped at
        // ingest.
        if self.within.is_some() {
            let fits = match &self.rows[pos].order_key {
                Some(last) => self.rows[match_start].deadline.admits(last),
                None => false,
            };
            if !fits {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub struct MatchRecognizeExecutorArgs<S: StateStore> {
    pub ctx: ActorContextRef,
    pub input: Executor,
    /// Output schema: the `PARTITION BY` columns followed by the `MEASURES` columns.
    pub schema: Schema,
    pub chunk_size: usize,
    pub partition_key_indices: Vec<usize>,
    pub order_key_indices: Vec<usize>,
    pub measures: Vec<CompiledMeasure>,
    pub defines: Vec<CompiledDefine>,
    /// `WITHIN` span check over `[last_order_key, first_order_key]`; rejects matches that exceed it.
    pub within: Option<NonStrictExpression>,
    /// `WITHIN` deadline `first_order_key + interval` over a synthetic `[first_order_key]` row; the
    /// watermark at which a partial starting at that row expires. Used to wake idle partitions to
    /// evict timed-out partials. `None` when there is no `WITHIN`.
    ///
    /// Non-strict like every other expression here, but built over a [`DeadlineErrorReport`]: a sum
    /// that leaves the order key's range is a meaningful outcome ([`Deadline::Never`]), not a
    /// failure to report. See [`eval_deadline`].
    pub within_deadline: Option<NonStrictExpression>,
    pub nfa: Nfa,
    pub skip: SkipMode,
    /// Where the actor's compute-error reports go. The compiled `DEFINE`/`MEASURES`/`WITHIN`
    /// expressions already report evaluation errors through it; the executor itself uses it for
    /// `AFTER MATCH SKIP` degradations (see [`report_skip_degradation_once`]).
    pub eval_error_report: ActorEvalErrorReport,
    pub state_table: StateTable<S>,
}

pub struct MatchRecognizeExecutor<S: StateStore> {
    ctx: ActorContextRef,
    input: Executor,
    schema: Schema,
    chunk_size: usize,
    partition_key_indices: Vec<usize>,
    /// Input column index of the leading ORDER BY column (the watermark column). The full ORDER BY
    /// is encoded in the state-table key, so the buffer scans back already ordered; the executor
    /// only needs the leading column here, to find the safe prefix against the watermark.
    time_col: usize,
    measures: Vec<CompiledMeasure>,
    /// Compiled `DEFINE` predicates keyed by their pattern variable.
    defines: DefineTable,
    within: Option<NonStrictExpression>,
    /// `WITHIN` deadline expr (see [`MatchRecognizeExecutorArgs`]); the per-row deadline it
    /// yields is what [`WakeupIndex`] files partitions under, so a watermark pass visits exactly
    /// the idle partitions whose timed-out partial it can emit or evict — without new input there.
    within_deadline: Option<NonStrictExpression>,
    nfa: Nfa,
    skip: SkipMode,
    /// Where `AFTER MATCH SKIP` degradations are reported (see [`MatchRecognizeExecutorArgs`]).
    eval_error_report: ActorEvalErrorReport,
    state_table: StateTable<S>,
}

/// When a row's `WITHIN` window closes: the watermark at which a partial match starting at that row
/// expires, and the latest order key a row may carry and still extend such a match.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Deadline {
    /// `first + bound`, in the order key's type (`lower_within` guarantees that), so it compares
    /// directly against order keys and watermarks.
    At(ScalarImpl),
    /// The window never closes. Without a `WITHIN` clause that is simply the semantics; with one,
    /// it is what `first + bound` denotes when the sum lies past the order key type's range: every
    /// representable order key is `<= first + bound`, so every candidate row is inside the span,
    /// and no representable watermark can pass the deadline. Folding the overflow into NULL
    /// instead — what non-strict evaluation did — rejected every such match (a `smallint` key at
    /// `32766` with `WITHIN 2::smallint` could not match its own next row) while leaving the
    /// partial unevictable.
    ///
    /// The reading rests on the addition being monotone in the bound, so that "out of range" can
    /// only mean "past the maximum": the binder guarantees a positive bound with, for intervals,
    /// no negative component (`timestamp + interval` adds months, days and microseconds as
    /// separate checked steps, and a mixed-sign interval could overflow on one while its true sum
    /// is representable).
    Never,
}

// `BufferedRow` is the operator's whole retained state; the enum must not cost more than the
// `Datum` it replaced (the `ScalarImpl` niche carries the second variant for free).
const _: () = assert!(std::mem::size_of::<Deadline>() == std::mem::size_of::<Datum>());

impl Deadline {
    /// The finality test: the window has closed at watermark `w`. Strict, because a row with
    /// `order_key == w` may still arrive and would still fall inside the inclusive span bound.
    fn closed_at(&self, w: &ScalarImpl) -> bool {
        match self {
            Deadline::At(d) => d.default_cmp(w).is_lt(),
            Deadline::Never => false,
        }
    }

    /// The span test: a match starting at this row may extend to a row with order key `last`.
    /// This is the lowered span predicate `last <= first + bound`, read off the cached deadline.
    fn admits(&self, last: &ScalarImpl) -> bool {
        match self {
            Deadline::At(d) => last.default_cmp(d).is_le(),
            Deadline::Never => true,
        }
    }

    /// Whether this window closes strictly before `other`'s. A window that never closes is
    /// before nothing and after every finite deadline.
    fn is_before(&self, other: &Deadline) -> bool {
        match (self, other) {
            (Deadline::At(a), Deadline::At(b)) => a.default_cmp(b).is_lt(),
            (Deadline::At(_), Deadline::Never) => true,
            (Deadline::Never, _) => false,
        }
    }
}

/// The error report the `WITHIN` deadline expression is built over: the sum leaving the order key
/// type's range is not a failure but the window that never closes ([`Deadline::Never`]), so it is
/// dropped here instead of being counted and logged as a compute error on every affected row. Every
/// other error still reaches the actor's report.
///
/// The expression is `first + bound` with `bound` a positive constant of the order key's own type
/// (`lower_within` enforces both), so out-of-range is the one error it can raise; anything else
/// would mean the expression is no longer the one the binder emits, and deserves the report.
#[derive(Clone)]
pub struct DeadlineErrorReport<R> {
    inner: R,
}

impl<R: EvalErrorReport> DeadlineErrorReport<R> {
    pub fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: EvalErrorReport> EvalErrorReport for DeadlineErrorReport<R> {
    fn report(&self, error: ExprError) {
        if !is_out_of_range(&error) {
            self.inner.report(error);
        }
    }
}

/// Whether `error` is, or wraps, an out-of-range arithmetic error. A generated function
/// implementation does not return its function's error bare: it wraps it in
/// [`ExprError::Function`] with the call rendered for display (`add('32766', '2')`), so the variant
/// has to be found through that wrapper.
fn is_out_of_range(error: &ExprError) -> bool {
    match error {
        // Not `NumericUnderflow`: the bound is positive at bind time, so the sum can only leave
        // the range upwards. An underflow would mean the expression is not the one the binder
        // emits, and must be reported rather than read as a window that never closes.
        ExprError::NumericOutOfRange | ExprError::NumericOverflow => true,
        ExprError::Function { source, .. } => source
            .downcast_ref::<ExprError>()
            .is_some_and(is_out_of_range),
        _ => false,
    }
}

/// Per-row WITHIN-deadline evaluation, run once when a row enters the buffer; every later
/// consultation reads [`BufferedRow::deadline`].
///
/// A NULL result can only be an evaluation error padded to NULL: a NULL sum needs a NULL operand,
/// and the order key is non-null for every buffered row (NULLs are dropped at ingest) while a NULL
/// bound is rejected at bind time. And the one reachable error is the sum leaving the order key
/// type's range (see [`DeadlineErrorReport`]) — the window that never closes. An unexpected error
/// has already been reported by the wrapper and is read the same way, since the alternative —
/// rejecting every match from that row — is the silent data loss this exists to prevent.
async fn eval_deadline(
    within_deadline: &Option<NonStrictExpression>,
    order_key: &Datum,
) -> Deadline {
    let Some(expr) = within_deadline else {
        return Deadline::Never;
    };
    let synthetic = OwnedRow::new(vec![order_key.clone()]);
    match expr.eval_row_infallible(&synthetic).await {
        Some(deadline) => Deadline::At(deadline),
        None => Deadline::Never,
    }
}

/// A buffered input row, materialized from the state table while processing one partition.
struct BufferedRow {
    /// Per-actor monotonic id; the state-table key tiebreaker (keeps rows with equal ORDER BY keys
    /// distinct and stably ordered).
    seq: i64,
    /// Leading ORDER BY value (a copy of `row[time_col]`), compared against the watermark to find
    /// the safe prefix. The buffer arrives pre-sorted by the full ORDER BY key (state-table PK).
    order_key: Datum,
    /// Precomputed `WITHIN` deadline (`order_key + bound`). A pure function of the row, consulted
    /// on every finality test and every prune pass — evaluating the expression per consultation
    /// would put a boxed expression call on each of those paths for what is one comparison.
    deadline: Deadline,
    /// The raw input row, read by DEFINE and MEASURES navigation slots at match time.
    row: OwnedRow,
}

impl<S: StateStore> MatchRecognizeExecutor<S> {
    pub fn new(args: MatchRecognizeExecutorArgs<S>) -> StreamExecutorResult<Self> {
        let time_col = args.order_key_indices[0];
        let mut defines = DefineTable::bind(&args.nfa, args.defines)?;
        defines.assign_verdict_slots();
        Ok(Self {
            ctx: args.ctx,
            input: args.input,
            schema: args.schema,
            chunk_size: args.chunk_size,
            partition_key_indices: args.partition_key_indices,
            time_col,
            measures: args.measures,
            defines,
            within: args.within,
            within_deadline: args.within_deadline,
            nfa: args.nfa,
            skip: args.skip,
            eval_error_report: args.eval_error_report,
            state_table: args.state_table,
        })
    }

    /// Emit every match the current state has decided, in scan order, mirroring the batch
    /// executor's guard: a match is final when a fed row follows it, or — ending exactly at the
    /// fed boundary — when its accepting path is terminal ([`Nfa::may_extend`] false) or, given a
    /// watermark, its `WITHIN` deadline has strictly passed. Emitting a match consumes everything
    /// up to its skip-resume position — including any earlier still-live partial, which can no
    /// longer produce a non-overlapping match before the emitted one (the same abandonment the
    /// batch scan performs). Returns the chunks that filled while appending.
    #[allow(clippy::too_many_arguments)]
    async fn emit_ready(
        run: &mut PartitionRun,
        partition_key: &OwnedRow,
        nfa: &Nfa,
        skip: &SkipMode,
        defines: &DefineTable,
        within: Option<&NonStrictExpression>,
        measures: &[CompiledMeasure],
        watermark: Option<&ScalarImpl>,
        state_table: &mut StateTable<S>,
        builder: &mut StreamChunkBuilder,
        eval_error_report: &ActorEvalErrorReport,
        reported_degradations: &mut Vec<SkipDegradation>,
        budget: &mut ScanBudget,
        memoizable: bool,
        statically_terminal: bool,
        metrics: &MatchRecognizeMetrics,
    ) -> StreamExecutorResult<Vec<StreamChunk>> {
        let mut out = Vec::new();
        // With no watermark there is no `within_final`, so a spent budget can decide nothing at all
        // on this path — bail before the per-match seq lookup below rather than walking the whole
        // buffer once per arriving row only to break. (The data path always passes `None`; only the
        // watermark path can reach the drain.)
        if budget.hit && watermark.is_none() {
            return Ok(out);
        }
        // Only the `Copy` identity fields before the gate: cloning the whole match (its label vector
        // in particular) on every ATTEMPT would copy it once per visit for a held match; the clone
        // happens below, after the gate passes.
        // One set of walk buffers for every gate check of this visit (see `WalkScratch`).
        let mut scratch = WalkScratch::default();
        while let Some((start_seq, labels_len)) = run
            .matcher
            .provisional()
            .first()
            .map(|m| (m.start_seq, m.labels.len()))
        {
            // `end_seq` is a synthetic exclusive bound (last row's seq + 1), not a real row's
            // seq; the span length is the label count (one label per matched row). The scan runs
            // from 0, NOT from the matcher's resume position: `provisional()` leads with FROZEN
            // but not-yet-emitted matches, whose starts sit before the resume position (it points
            // past the LAST frozen match).
            let resume_pos = run.matcher.resume_pos().min(run.rows.len());
            // The gap check below walks `[resume_pos, start)`; positions the freeze already proved
            // dead (`dead_prefix_end`, monotone under appends) need no walk, so start it past them.
            let gap_from = resume_pos.max(run.matcher.dead_prefix_end());
            // `seq` is strictly increasing in buffer position — rows are appended in mint order and
            // the recovery rebuild re-feeds them in key order — the same invariant the dead-prefix
            // prune already binary-searches on.
            let Ok(start) = run.rows.binary_search_by_key(&start_seq.0, |r| r.seq) else {
                // A provisional match referencing an unfed seq is a matcher-invariant violation.
                // Fail loud: breaking here instead would re-hit the same match on every visit —
                // the partition would silently never emit or evict again while its state grows.
                return Err(anyhow::anyhow!(
                    "provisional match references seq {:?} not present in the row buffer",
                    start_seq
                )
                .into());
            };
            let end = start + labels_len;
            debug_assert!(end <= run.rows.len());

            let within_final = if let Some(w) = watermark {
                run.rows[start].deadline.closed_at(w)
            } else {
                false
            };
            // Over a buffer in deadline order, a closed start row means every gap row before it
            // has closed too. Otherwise the gate must look at each gap row's own window.
            let gap_windows = match watermark {
                Some(w) if within_final && run.deadlines_inverted() => Some(w),
                _ => None,
            };
            // A spent budget cannot decide a STRUCTURAL hold: every walk short-circuits to
            // "undecided", which the gate must read as hold. A WITHIN-final match is different —
            // its window has closed, so `match_is_final` returns FINAL for it before spending
            // anything, and it needs no walk at all (unless a gap row's window is still open,
            // which holds it like any structural hold; the prune below never passes an open,
            // undecided row, so the match is not lost). Those MUST still be drained: leaving one
            // withheld while `prune_dead_prefix` treats its window-closed start row as dead is how
            // a starved visit loses a match outright. It is also the ONLY way a starved partition
            // sheds anything — `prune_dead_prefix` returns early while the matcher is incomplete —
            // though only about one match per visit: emitting a provisional match rebuilds the
            // matcher under the same spent budget, which empties the tail and ends this loop. That
            // is an improvement on shedding nothing, not convergence; see the design doc.
            //
            // (Nothing between the loop head and here spends budget: the provisional read, the seq
            // lookup and the deadline comparison are all plain reads.)
            if budget.hit && !within_final {
                break;
            }
            // Short-circuit a match the gate already held under identical state: only the
            // watermark-dependent WITHIN test can change the answer.
            if run.held == Some((start_seq, resume_pos, run.rows.len())) && !within_final {
                break;
            }
            let final_now = {
                let matcher = DefineMatcher::new(&run.rows, defines, within);
                match_is_final(
                    nfa,
                    &matcher,
                    gap_from,
                    start,
                    run.rows.len(),
                    within_final,
                    gap_windows.map(|w| (run.rows.as_slice(), w)),
                    statically_terminal,
                    budget,
                    memoizable,
                    &mut scratch,
                )
                .await?
            };
            if !final_now {
                if !budget.hit {
                    run.held = Some((start_seq, resume_pos, run.rows.len()));
                }
                break;
            }
            let m = run
                .matcher
                .provisional()
                .first()
                .cloned()
                .expect("checked non-empty above; nothing mutated the matcher since");

            // Evaluate each measure over the synthetic row its slots produce from the matched rows
            // and labels. WITHIN is enforced inside the matcher.
            let mut measure_datums: Vec<Datum> = Vec::with_capacity(measures.len());
            for measure in measures {
                let mut synthetic = Vec::with_capacity(measure.slots.len());
                for slot in &measure.slots {
                    synthetic.push(
                        slot.resolve(&run.rows, start, &m.labels, eval_error_report)
                            .await?,
                    );
                }
                let synthetic = OwnedRow::new(synthetic);
                measure_datums.push(measure.expr.eval_row_infallible(&synthetic).await);
            }
            // The match's identity is its start row's `seq`: deterministic across recovery replay,
            // and unique forever — consumption alone does not guarantee that (consumed rows are
            // deleted, so a naively re-seeded counter could re-mint their seqs); the epoch floor
            // on the seq counter (see the seeding comment in `execute_inner`) is what makes reuse
            // impossible.
            let match_id = run.rows[start].seq;
            let measures_row = OwnedRow::new(measure_datums);
            metrics.match_recognize_matches_emitted_count.inc();
            if let Some(c) = builder.append_row(
                Op::Insert,
                partition_key
                    .chain(&measures_row)
                    .chain(once(Some(ScalarImpl::Int64(match_id)))),
            ) {
                out.push(c);
            }

            // Where the scan resumes. A variable-targeted skip whose target row does not exist in
            // this match degrades to a weaker strategy instead of failing the actor; reported, not
            // silent.
            let (resume, degradation) = skip.next_pos(start, end, &m.labels);
            if let Some(degradation) = degradation {
                report_skip_degradation_once(
                    eval_error_report,
                    skip,
                    degradation,
                    reported_degradations,
                );
            }
            Self::consume_prefix(
                run,
                resume,
                defines,
                within,
                state_table,
                budget,
                memoizable,
            )
            .await?;
        }
        Ok(out)
    }

    /// Drop the dead prefix at a watermark: rows before the first position that is still a live
    /// match start — structurally alive at the fed boundary AND, under `WITHIN`, its window still
    /// open (`deadline >= w`, the strict complement of the finality test) — can never join a match
    /// again. On a spent budget everything undecided is retained.
    #[allow(clippy::too_many_arguments)]
    async fn prune_dead_prefix(
        run: &mut PartitionRun,
        nfa: &Nfa,
        defines: &DefineTable,
        within: Option<&NonStrictExpression>,
        w: &ScalarImpl,
        state_table: &mut StateTable<S>,
        budget: &mut ScanBudget,
        memoizable: bool,
    ) -> StreamExecutorResult<()> {
        // A budget-truncated provisional tail means absence-of-a-match is NOT evidence: the
        // WITHIN-deadline skip below treats window-closed rows as dead on the argument that
        // `emit_ready` already drained every within-final match — which only holds for a COMPLETE
        // tail. The executor re-derives (fresh budget) before this pass; if even that was
        // truncated, retain everything and let the next visit retry.
        if run.matcher.is_incomplete() {
            return Ok(());
        }
        let n = run.rows.len();
        // Positions the matcher's freeze walks already proved dead at the boundary (monotone under
        // appends; see `IncrementalMatcher::dead_prefix_end`) need no walk here. Buffer positions
        // and fed positions coincide (`consume_prefix` keeps them aligned).
        let proven_dead = run.matcher.dead_prefix_end().min(n);
        let mut retain_from = n;
        // One matcher for the whole pass: the liveness walks from successive starts read the same
        // rows, and the rows do not change until `consume_prefix` below.
        let matcher = DefineMatcher::new(&run.rows, defines, within);
        // One set of walk buffers for the whole pass (see `WalkScratch`).
        let mut scratch = WalkScratch::default();
        for (p, row) in run.rows.iter().enumerate() {
            // Window closed (deadline < w): `p` is dead, skip it. A window that never closes (no
            // WITHIN, or a deadline past the type's range) fails this test, so `p` is retained.
            if row.deadline.closed_at(w) {
                continue;
            }
            if p < proven_dead {
                continue;
            }
            let alive = nfa
                .reaches_boundary_alive_with(p, n, &matcher, budget, memoizable, &mut scratch)
                .await?;
            if budget.hit || alive {
                // Spent budget: `p` is undecided — retain it all rather than fabricate "dead".
                retain_from = p;
                break;
            }
        }
        // Never consume the start row of a match the matcher still holds.
        //
        // This is NOT about a spent budget — do not gate it on `budget.hit`. With the budget spent
        // this function has already returned above, and even reaching here the loop stops at the
        // first window-open position it cannot prove dead. The case it
        // guards has budget to spare: the loop skips a window-closed row on `deadline < w` WITHOUT
        // consulting the matcher, while the emission gate holds a match because a *gap* position
        // before its start is still alive at the boundary. The held match's own start row can then
        // be dead at the boundary (a path from it accepts before the buffer end), so the loop marches
        // straight past it and `consume_prefix` deletes the row of a match that was never emitted —
        // losing it, and emitting in its place a match a batch evaluation never produces.
        //
        // `provisional()` is ordered by start position and includes frozen-but-unemitted matches, so
        // its first entry is a lower bound on every undrained match. Skipped entirely when nothing
        // would be consumed, since the scan below is O(n) and cannot change a zero.
        if retain_from > 0
            && let Some(first) = run.matcher.provisional().first()
            // `seq` is strictly increasing in buffer position: rows are appended in mint order, and
            // the recovery rebuild re-feeds them in `(partition.., order.., seq)` key order, which
            // under the ordered-input model is the same order.
            && let Ok(pos) = run.rows.binary_search_by_key(&first.start_seq.0, |r| r.seq)
        {
            retain_from = retain_from.min(pos);
        }
        Self::consume_prefix(
            run,
            retain_from,
            defines,
            within,
            state_table,
            budget,
            memoizable,
        )
        .await
    }

    /// Consume `rows[..upto]`: delete them from the state table, drain the window, and bring the
    /// matcher along — rebasing in place where its finalize contract allows, rebuilding it from the
    /// survivors otherwise (the straddle shapes).
    #[allow(clippy::too_many_arguments)]
    async fn consume_prefix(
        run: &mut PartitionRun,
        upto: usize,
        defines: &DefineTable,
        within: Option<&NonStrictExpression>,
        state_table: &mut StateTable<S>,
        budget: &mut ScanBudget,
        memoizable: bool,
    ) -> StreamExecutorResult<()> {
        if upto == 0 {
            return Ok(());
        }
        // Invalidate the emission-gate cache: its key is `(start_seq, resume_pos, rows.len())`,
        // which identifies gate state only while `rows` is immutable — and this function rebases
        // the buffer, so both the position and the length can return to a value they held under a
        // DIFFERENT set of rows. A stale hit then skips the gate for a match the gate would now
        // decide FINAL, withholding it until the next row arrives in that partition (and, without
        // WITHIN on an idle partition, indefinitely). Cheaper to drop the cache on every rebase
        // than to carry a generation counter: the cache exists to save repeated walks on a HELD
        // match, and a rebase means the next visit has to re-walk anyway.
        run.held = None;
        for c in &run.rows[..upto] {
            state_table.delete(once(Some(ScalarImpl::Int64(c.seq))).chain(&c.row));
        }
        let rebuild = if upto >= run.rows.len() {
            run.rows.clear();
            true
        } else {
            let boundary = Seq(run.rows[upto].seq);
            let rebased = matches!(
                run.matcher.finalize_evicted_prefix(boundary),
                Finalized::Rebased
            );
            run.rows.drain(..upto);
            !rebased
        };
        if rebuild {
            // Full reset (keeps the shared automaton and the allocations) — reconstructing here
            // would deep-copy the skip mode once per emitted match under PAST LAST ROW.
            run.matcher.reset();
            if !run.rows.is_empty() {
                let seqs: Vec<Seq> = run.rows.iter().map(|r| Seq(r.seq)).collect();
                let matcher = DefineMatcher::new(&run.rows, defines, within);
                run.matcher
                    .advance(&seqs, &matcher, budget, memoizable)
                    .await?;
            }
        }
        Ok(())
    }

    /// Recovery rebuild (rescale restarts the actor and re-enters through this same path):
    /// re-feed every retained row in key order — `(partition...,
    /// order..., seq)`, so each partition arrives contiguous and ordered. No emission here: an
    /// emittable match is consumed in the same epoch it emits, so retained rows only carry held or
    /// partial matches; anything mid-epoch at a crash is re-delivered by replay and re-triggers.
    ///
    /// Rows are collected first and each partition is fed with ONE `advance` call: feeding
    /// row-by-row would rescan the partition's live suffix per row — O(retained²) predicate
    /// evaluations inside the barrier path, turning a partition legitimately retaining many rows
    /// (long `WITHIN`, no completion) into a recovery stall.
    ///
    /// Returns the largest committed `seq` seen (`-1` if none), so the caller can seed the
    /// per-actor seq counter strictly above every retained row.
    #[allow(clippy::too_many_arguments)]
    async fn rebuild_partitions(
        parts: &mut hashbrown::HashMap<OwnedRow, PartitionRun>,
        wakeups: &mut WakeupIndex,
        state_table: &StateTable<S>,
        partition_key_indices: &[usize],
        time_col: usize,
        nfa: &std::sync::Arc<Nfa>,
        skip: &SkipMode,
        defines: &DefineTable,
        within: Option<&NonStrictExpression>,
        within_deadline: &Option<NonStrictExpression>,
        memoizable: bool,
        eval_error_report: &ActorEvalErrorReport,
        metrics: &MatchRecognizeMetrics,
    ) -> StreamExecutorResult<i64> {
        parts.clear();
        *wakeups = WakeupIndex::default();
        let mut max_seq: i64 = -1;
        let vnodes: Vec<_> = state_table.vnodes().iter_vnodes().collect();
        for vnode in vnodes {
            let stream = state_table
                .iter_keyed_row_with_vnode(
                    vnode,
                    &(
                        std::ops::Bound::<OwnedRow>::Unbounded,
                        std::ops::Bound::<OwnedRow>::Unbounded,
                    ),
                    Default::default(),
                )
                .await?;
            pin_mut!(stream);
            while let Some(kv) = stream.next().await {
                let kv = kv?;
                let stored = kv.row();
                // Stored layout: `[ seq, <input cols..> ]`. Fail descriptive on a corrupt row —
                // a panic here would crash-loop recovery on state that recovery cannot fix.
                let seq = match stored.datum_at(0) {
                    Some(ScalarRefImpl::Int64(s)) => s,
                    other => {
                        return Err(anyhow::anyhow!(
                            "corrupt MATCH_RECOGNIZE state row: seq column must be a non-null \
                             int64, got {other:?}"
                        )
                        .into());
                    }
                };
                max_seq = max_seq.max(seq);
                let input_row = OwnedRow::new(
                    (1..stored.len())
                        .map(|i| stored.datum_at(i).to_owned_datum())
                        .collect(),
                );
                let pk = (&input_row).project(partition_key_indices).into_owned_row();
                let order_key = input_row.datum_at(time_col).to_owned_datum();
                // Not counted here: the ingest path counted this row once already, and a rebuild
                // re-evaluates every retained row on each recovery.
                let deadline = eval_deadline(within_deadline, &order_key).await;
                let run = parts
                    .entry(pk)
                    .or_insert_with(|| PartitionRun::new(nfa.clone(), skip.clone()));
                // State-table key order feeds each partition in buffer order; `push_row` pins it.
                run.push_row(BufferedRow {
                    seq,
                    order_key,
                    deadline,
                    row: input_row,
                });
            }
        }
        // One BOUNDED budget per partition, exactly like a steady-state visit: recovery and
        // rescale run inside the barrier path, so an unmetered exponential pattern here would
        // hang the actor instead of degrading. A spent budget is safe for the same reason it is
        // safe on the data path — no emission happens during rebuild, the freeze loop holds on
        // exhaustion, and the next visit rescans the suffix with a fresh budget.
        let mut reported_budget = false;
        for (pk, run) in parts.iter_mut() {
            let mut budget = ScanBudget::new(SCAN_BUDGET_EVALUATIONS);
            let fed: Vec<Seq> = run.rows.iter().map(|r| Seq(r.seq)).collect();
            let matcher = DefineMatcher::new(&run.rows, defines, within);
            run.matcher
                .advance(&fed, &matcher, &mut budget, memoizable)
                .await?;
            // Every rebuilt partition is owed a first visit: rows that arrived after the last
            // watermark before the restart were never structurally pruned.
            wakeups.sync(pk, run, true);
            if budget.hit {
                metrics.match_recognize_scan_budget_exhausted_count.inc();
                report_scan_budget_once(eval_error_report, &mut reported_budget);
            }
        }
        Ok(max_seq)
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(self: Box<Self>) {
        let Self {
            ctx,
            input,
            schema,
            chunk_size,
            partition_key_indices,
            time_col,
            measures,
            defines,
            within,
            within_deadline,
            nfa,
            skip,
            eval_error_report,
            mut state_table,
        } = *self;

        // Whether the per-start `(state, position)` failure memo is sound for this query: no
        // `DEFINE` slot may read the running label assignment. See `Memo` in the NFA module.
        let memoizable = defines.iter().all(CompiledDefine::is_path_independent);

        // One shared automaton for every per-partition matcher (and every post-consumption
        // reset); the matchers hold it by `Arc`.
        let nfa = std::sync::Arc::new(nfa);
        // Fixed-length linear patterns ((a b) and friends) can skip the per-emit extension probe.
        let statically_terminal = nfa.is_linear();

        let metrics = ctx.streaming_metrics.new_match_recognize_metrics(
            state_table.table_id(),
            ctx.id,
            ctx.fragment_id,
        );

        let mut input = input.execute();
        let barrier = expect_first_barrier(&mut input).await?;
        let first_epoch = barrier.epoch;
        yield Message::Barrier(barrier);
        state_table.init_epoch(first_epoch).await?;

        // `hashbrown` rather than std for `entry_ref` (see the ingest path below); std's raw
        // entry API never stabilized.
        let mut parts: hashbrown::HashMap<OwnedRow, PartitionRun> = hashbrown::HashMap::new();
        let mut wakeups = WakeupIndex::default();

        // Recovery / rescale rebuild: see `rebuild_partitions`.
        let max_seq = Self::rebuild_partitions(
            &mut parts,
            &mut wakeups,
            &state_table,
            &partition_key_indices,
            time_col,
            &nfa,
            &skip,
            &defines,
            within.as_ref(),
            &within_deadline,
            memoizable,
            &eval_error_report,
            &metrics,
        )
        .await?;

        // `seq` is the PK tiebreaker for rows with equal ORDER BY keys, so it MUST be monotonic
        // in arrival order — the state-table order is the re-feed order on recovery/rescale, and
        // a tie re-fed in a different order than the live matcher saw silently changes which row
        // a match binds (a snowflake-style generator breaks this: its ids interleave vnode bits
        // above the sequence bits, so they are not monotonic within a millisecond). A plain
        // counter is monotonic by construction; its seed must be strictly above BOTH every
        // retained row's seq AND every seq ever minted before — consumed rows are deleted, so
        // "max retained + 1" alone would re-mint the seqs of fully-consumed matches after a
        // restart or rescale, and a reused seq collides `_match_id` values: the new match's
        // output row silently REPLACES the old one in the materialized view (same stream key).
        // The epoch floor provides the never-look-back bound: barrier epochs carry a physical
        // timestamp that only grows, and 2^20 seqs per millisecond is beyond any actor's mint
        // rate. `_match_id` is NOT minted here — it is the match's start-row `seq` (see
        // `emit_ready`), so replayed emission is deterministic.
        let seq_floor = |epoch: risingwave_common::util::epoch::EpochPair| -> i64 {
            (risingwave_common::util::epoch::Epoch(epoch.curr).physical_time() as i64) << 20
        };
        let mut next_seq: i64 = (max_seq + 1).max(seq_floor(first_epoch));

        // Rows currently retained in memory across this actor's partitions, mirrored into the
        // `retained_rows` gauge at the end of every buffer-mutating message (chunk, watermark,
        // and the recovery rebuild; a plain barrier mutates no buffer). Retention is bounded only by
        // match liveness and `WITHIN`, so without this gauge a partition set growing toward memory
        // exhaustion (a pattern whose closer never arrives keeps its rows forever) is invisible
        // until the OOM. The chunk arm maintains it incrementally (an increment beside the push,
        // a decrement beside its eviction counter) because it never iterates the whole partition
        // map, and so does the watermark arm now that it visits only the partitions the
        // watermark can change; the rebuild site recounts exactly, and a debug assertion in the
        // watermark arm checks the incremental count against a recount.
        let mut retained_rows: i64 = parts.values().map(|r| r.rows.len() as i64).sum();
        metrics.match_recognize_retained_rows.set(retained_rows);
        metrics
            .match_recognize_retained_partitions
            .set(parts.len() as i64);

        #[for_await]
        for msg in input {
            let msg = msg?;
            match msg {
                Message::Chunk(chunk) => {
                    let chunk = chunk.compact_vis();
                    let mut builder = StreamChunkBuilder::new(chunk_size, schema.data_types());
                    let mut reported_budget = false;
                    let mut reported_degradations: Vec<SkipDegradation> = Vec::new();
                    // One budget per CHUNK, not per row. Per-row was 256 fresh budgets for a default
                    // chunk, so a single degraded partition could spend 2^28 predicate evaluations in
                    // one message — tens of seconds of single-threaded work with the barrier queued
                    // behind it, which stalls checkpointing well beyond this job. Sharing it across
                    // the chunk bounds a message at 2^20 regardless of chunk size.
                    //
                    // Safe because nothing on this path needs budget for correctness: every row is
                    // still buffered and fed, a truncated `advance` only defers match derivation and
                    // latches `incomplete`, and the next watermark re-derives with a fresh budget.
                    // Later rows of a chunk that exhausts the budget emit nothing, which is the same
                    // degraded-latency behaviour the design describes.
                    //
                    // TODO: the watermark arm still grants one budget per partition, so a pass costs
                    // `starved_partitions * 2^20` and a message is bounded only by partition count.
                    // Fixing that needs a pass-level cap plus a rotating start offset — a shared
                    // budget alone would starve whichever partitions sort last, pass after pass, as
                    // the comment on that arm says. Left for the follow-up that also addresses
                    // convergence (scanning the window-bounded expiring region under its own budget).
                    let mut budget = ScanBudget::new(SCAN_BUDGET_EVALUATIONS);
                    for (op, row_ref) in chunk.rows() {
                        // Append-only input is enforced at planning time, so a non-Insert here is
                        // an upstream inconsistency. Follow the operator convention rather than
                        // erroring the actor unconditionally: panic under strict consistency,
                        // report-and-skip the record when the cluster runs with strict consistency
                        // disabled — the escape hatch that lets a job limp past bad data instead of
                        // crash-looping on it.
                        if !matches!(op, Op::Insert) {
                            crate::consistency::consistency_panic!(
                                ?op,
                                "MATCH_RECOGNIZE requires append-only input",
                            );
                            continue;
                        }
                        let order_key = row_ref.datum_at(time_col).to_owned_datum();
                        // A NULL order key has no event time: the sort would never release it in
                        // any defined position. Drop it, as event-time processing does.
                        if order_key.is_none() {
                            continue;
                        }
                        let seq = next_seq;
                        next_seq += 1;
                        let deadline = eval_deadline(&within_deadline, &order_key).await;
                        // A `WITHIN` that silently stopped bounding this row's partial is worth
                        // seeing: an integer order key near its type's maximum is a schema smell.
                        if within_deadline.is_some() && deadline == Deadline::Never {
                            metrics.match_recognize_within_deadline_overflow_count.inc();
                        }
                        state_table.insert(once(Some(ScalarImpl::Int64(seq))).chain(row_ref));
                        let pk = row_ref.project(&partition_key_indices).into_owned_row();
                        // `entry_ref` hashes and probes once, materializing the key only on a
                        // vacant insert — one probe fewer than the contains_key/get_mut pair it
                        // replaced. (The `pk` allocation above is per-row either way.)
                        let run = parts
                            .entry_ref(&pk)
                            .or_insert_with(|| PartitionRun::new(nfa.clone(), skip.clone()));
                        // Rows arrive order-key sorted (the ordered-input contract). The deadline
                        // usually follows the order key, but need not: `push_row` tracks the
                        // exception (see `PartitionRun::deadlines_inverted`).
                        run.push_row(BufferedRow {
                            seq,
                            order_key,
                            deadline,
                            row: row_ref.into_owned_row(),
                        });
                        retained_rows += 1;
                        {
                            let fed = [Seq(seq)];
                            let matcher = DefineMatcher::new(&run.rows, &defines, within.as_ref());
                            run.matcher
                                .advance(&fed, &matcher, &mut budget, memoizable)
                                .await?;
                        }
                        let rows_before = run.rows.len();
                        let filled = Self::emit_ready(
                            run,
                            &pk,
                            &nfa,
                            &skip,
                            &defines,
                            within.as_ref(),
                            &measures,
                            None,
                            &mut state_table,
                            &mut builder,
                            &eval_error_report,
                            &mut reported_degradations,
                            &mut budget,
                            memoizable,
                            statically_terminal,
                            &metrics,
                        )
                        .await?;
                        // Eviction only shrinks the buffer; saturate rather than wrap a counter
                        // should that ever stop holding.
                        let evicted = rows_before.saturating_sub(run.rows.len()) as u64;
                        metrics.match_recognize_evicted_rows_count.inc_by(evicted);
                        retained_rows -= evicted as i64;
                        // Captured while the entry is still borrowed; the removal below needs the
                        // borrow released.
                        let partition_emptied = run.rows.is_empty();
                        let emptied_capacity = run.rows.capacity();
                        const DROP_EMPTY_PARTITION_CAPACITY: usize = 1024;
                        let drop_now =
                            partition_emptied && emptied_capacity >= DROP_EMPTY_PARTITION_CAPACITY;
                        if !drop_now {
                            // An arrival changed this partition's buffer: it is owed one watermark
                            // visit (the structural prune runs only there), and its filed deadline
                            // may have moved if the emission above consumed its first rows. An
                            // emptied entry kept below is synced too — unfiled and pending — so the
                            // next watermark sweeps it, as the full pass used to; without that it
                            // would be reachable by nothing and live forever. The key is cloned
                            // only on the first touch since the last visit.
                            wakeups.sync(&pk, run, true);
                        }
                        for c in filled {
                            yield Message::Chunk(c);
                        }
                        // Only drop a partition whose buffers actually grew. Removing it
                        // unconditionally looked tidier but cost more than the wart it fixed: any
                        // pattern that consumes its whole buffer per match (the common case under
                        // the default PAST LAST ROW — `PATTERN (d w)`, say) empties its partition on
                        // essentially every row, and each removal forces the next row down the slow
                        // branch, paying a partition-key clone, a skip-mode clone and regrowth of
                        // three vectors — exactly the reconstruction `consume_prefix`'s `reset()`
                        // exists to avoid. Above the threshold the retained capacity is worth more
                        // than the reconstruction: a partition that peaked at tens of thousands of
                        // rows holds a large allocation for an entry with nothing in it. Below it,
                        // the entry was marked pending above and the next watermark pass sweeps it.
                        if drop_now {
                            // Safe for the same reason as the watermark arm: `consume_prefix` resets
                            // the matcher when it consumes the whole buffer, so an empty-rows
                            // partition carries no state a later row would need.
                            if let Some(mut run) = parts.remove(&pk) {
                                wakeups.remove(&pk, &mut run);
                            }
                        }
                    }
                    // Once per chunk, not once per row: the budget is now shared across the chunk, so
                    // a per-row check would count every row seen after exhaustion and the counter
                    // would read as "rows processed while starved" rather than "visits that ran out".
                    if budget.hit {
                        metrics.match_recognize_scan_budget_exhausted_count.inc();
                        report_scan_budget_once(&eval_error_report, &mut reported_budget);
                    }
                    metrics.match_recognize_retained_rows.set(retained_rows);
                    metrics
                        .match_recognize_retained_partitions
                        .set(parts.len() as i64);
                    if let Some(c) = builder.take() {
                        yield Message::Chunk(c);
                    }
                    // Bound mem-table growth between barriers, as the sibling EOWC executors do.
                    state_table.try_flush().await?;
                }
                Message::Watermark(w) => {
                    // Only the leading ORDER BY column's watermark drives WITHIN finality and
                    // pruning; the output schema carries no watermark columns, so none is
                    // forwarded downstream.
                    if w.col_idx != time_col {
                        continue;
                    }
                    // Only the partitions this watermark can change: those whose earliest
                    // deadline has passed, and those touched since their last visit. See
                    // `WakeupIndex` for why skipping the rest is exact, not approximate.
                    let (due, pending) = wakeups.take_due(&w.val);
                    if due.is_empty() && pending.is_empty() {
                        // The idle watermark: nothing to visit, so no builder, no budget, no
                        // pass — the common case for a watermark tick over many quiet partitions.
                        debug_check_accounting(&parts, &wakeups, retained_rows);
                        continue;
                    }
                    let due_len = due.len();
                    let mut builder = StreamChunkBuilder::new(chunk_size, schema.data_types());
                    let mut budget_exhausted = false;
                    let mut reported_stuck = false;
                    let mut reported_degradations: Vec<SkipDegradation> = Vec::new();
                    let mut emptied: Vec<OwnedRow> = Vec::new();
                    for (i, pk) in due.into_iter().chain(pending).enumerate() {
                        let Some(run) = parts.get_mut(&pk) else {
                            // Both removal sites unfile before dropping, and this arm defers its
                            // removals to after the loop, so a filed key is always in the map.
                            debug_assert!(false, "wakeup index holds a key that is not in `parts`");
                            continue;
                        };
                        if i < due_len {
                            // Popped from `due`: no longer filed until `sync` re-files it below.
                            run.indexed_deadline = None;
                        }
                        // Drained from the pending set by `take_due` (deduplicated against `due`),
                        // so a visit that ends owing another one re-files it from scratch.
                        run.pending = false;
                        // One budget per partition VISIT: a shared pass-wide budget would let a
                        // single pathological partition starve emission and eviction for every
                        // partition iterated after it, pass after pass (map order is stable).
                        // The budget is a cap, not a spend — a healthy partition never nears it.
                        let mut budget = ScanBudget::new(SCAN_BUDGET_EVALUATIONS);
                        // A previous visit's rescan may have been budget-truncated, leaving the
                        // provisional tail an under-approximation. Re-derive with this visit's
                        // fresh budget BEFORE deciding anything: the deadline prune below treats
                        // missing matches as decided, which is only sound over a complete tail.
                        // A budget-truncated FREEZE asks for the same: it left proven-dead
                        // progress to resume from, and an idle partition gets no arrival to do it.
                        let progress_before = run.matcher.progress_marker();
                        let held_before = run.held;
                        let rows_before = run.rows.len();
                        if run.matcher.needs_refresh() {
                            let matcher = DefineMatcher::new(&run.rows, &defines, within.as_ref());
                            run.matcher
                                .refresh(&matcher, &mut budget, memoizable)
                                .await?;
                        }
                        let filled = Self::emit_ready(
                            run,
                            &pk,
                            &nfa,
                            &skip,
                            &defines,
                            within.as_ref(),
                            &measures,
                            Some(&w.val),
                            &mut state_table,
                            &mut builder,
                            &eval_error_report,
                            &mut reported_degradations,
                            &mut budget,
                            memoizable,
                            statically_terminal,
                            &metrics,
                        )
                        .await?;
                        for c in filled {
                            yield Message::Chunk(c);
                        }
                        // The gate above read the gap rows as the buffer held them, and its gap
                        // check is structural — it ignores the watermark. So a gap row whose
                        // window has closed but which is still structurally alive holds back a
                        // match the prune below is about to free, by evicting that row. The full
                        // pass re-asked the gate at the next watermark; the index must owe that
                        // visit too, or the partition sits under its new first deadline (not
                        // pending) and the match waits for that deadline or an arrival.
                        let rows_before_prune = run.rows.len();
                        Self::prune_dead_prefix(
                            run,
                            &nfa,
                            &defines,
                            within.as_ref(),
                            &w.val,
                            &mut state_table,
                            &mut budget,
                            memoizable,
                        )
                        .await?;
                        let pruned = run.rows.len() < rows_before_prune;
                        let evicted = rows_before.saturating_sub(run.rows.len()) as u64;
                        metrics.match_recognize_evicted_rows_count.inc_by(evicted);
                        retained_rows -= evicted as i64;
                        if budget.hit {
                            metrics.match_recognize_scan_budget_exhausted_count.inc();
                            // Counted per visit; reported once, after the loop.
                            budget_exhausted = true;
                            // Exhaustion is self-healing while each visit moves something: a
                            // cursor, a frozen boundary, a match out, rows out — or a gate
                            // verdict newly cached in `held`, which the next visit reuses and so
                            // does strictly less work. A visit that spent the budget and moved
                            // none of them will do exactly the same next time, until rows arrive
                            // or a WITHIN window closes — the stuck partition the design doc
                            // describes, and the one signal an operator can act on.
                            let stuck = run.matcher.progress_marker() == progress_before
                                && run.rows.len() == rows_before
                                && run.held == held_before;
                            if stuck {
                                metrics.match_recognize_stuck_visit_count.inc();
                                report_stuck_visit_once(
                                    &eval_error_report,
                                    run.rows.len(),
                                    &mut reported_stuck,
                                );
                            }
                        }
                        if run.rows.is_empty() {
                            wakeups.remove(&pk, run);
                            emptied.push(pk);
                        } else {
                            // Re-file under the (possibly new) first deadline. A visit that ended on
                            // a spent budget or with a refresh outstanding decided nothing final,
                            // and one whose prune evicted rows ran its gate over a buffer the
                            // prune has since shortened; each is owed the next visit too.
                            let revisit = budget.hit || run.matcher.needs_refresh() || pruned;
                            wakeups.sync(&pk, run, revisit);
                        }
                    }
                    report_scan_budget_unless_stuck(
                        &eval_error_report,
                        budget_exhausted,
                        reported_stuck,
                    );
                    for pk in emptied {
                        parts.remove(&pk);
                    }
                    // The pass no longer iterates every partition, so the gauge is maintained
                    // incrementally here as on the chunk arm; the exact recount is a debug check.
                    debug_check_accounting(&parts, &wakeups, retained_rows);
                    metrics.match_recognize_retained_rows.set(retained_rows);
                    metrics
                        .match_recognize_retained_partitions
                        .set(parts.len() as i64);
                    if let Some(c) = builder.take() {
                        yield Message::Chunk(c);
                    }
                    // A watermark can expire rows across every partition at once (a WITHIN cliff);
                    // bound the mem-table growth exactly as the chunk arm does.
                    state_table.try_flush().await?;
                }
                Message::Barrier(barrier) => {
                    // In-place vnode-bitmap updates are a deprecated scaling path: rescale
                    // restarts the actor, and the post-first-barrier rebuild above reconstructs
                    // every partition from the re-sharded table (the epoch floor on the seq
                    // counter is what keeps re-minted seqs impossible across that restart — see
                    // the seeding comment above). Assert the assumption instead of carrying a
                    // second, in-place rebuild branch.
                    barrier.assume_no_update_vnode_bitmap(ctx.id)?;
                    state_table
                        .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                        .await?;
                    yield Message::Barrier(barrier);
                }
            }
        }
    }
}

/// Per-partition live state: the retained rows (exactly what live partials and held matches still
/// reference) and the incremental matcher fed with them. `rows` and the matcher's fed positions
/// stay aligned: pushed exactly when fed, drained exactly when the matcher finalizes past them.
struct PartitionRun {
    rows: Vec<BufferedRow>,
    matcher: IncrementalMatcher,
    /// Emission-gate short-circuit: `(first match's start seq, resume_pos, rows.len())` for which
    /// the gate last answered "hold" with an UNSPENT budget. The gate's gap-liveness and
    /// extension verdicts are pure functions of that triple over immutable rows, so while it is
    /// unchanged only the watermark-dependent `WITHIN`-finality test can flip the answer — a held
    /// match would otherwise re-pay the full walk set on every visit until decided. Budget-hit
    /// verdicts are never cached (they are not verdicts).
    ///
    /// The triple identifies gate state only over an UNCHANGED buffer, so `consume_prefix` clears
    /// this on every rebase: after a prune, the same `(resume_pos, len)` can recur over a different
    /// set of rows and a stale hit would withhold a now-decidable match.
    held: Option<(Seq, usize, usize)>,
    /// The deadline this partition is filed under in [`WakeupIndex::due`] (`None` = not filed:
    /// empty buffer, `Deadline::Never`, or popped for the current visit). Owned by the index; the
    /// executor only reads it through [`WakeupIndex::sync`].
    indexed_deadline: Option<ScalarImpl>,
    /// Whether the partition is in [`WakeupIndex::pending`]: touched since its last watermark visit
    /// (an arrival, a spent budget, a truncated scan) and therefore owed one visit regardless of
    /// its deadline. Kept here so the hot path sets it with a byte store and clones the key only
    /// on the `false → true` transition.
    pending: bool,
    /// `seq` of the latest row pushed with a deadline below that of the row before it. See
    /// [`Self::deadlines_inverted`].
    last_inverted_seq: Option<i64>,
}

impl PartitionRun {
    fn new(nfa: std::sync::Arc<Nfa>, skip: SkipMode) -> Self {
        Self {
            rows: Vec::new(),
            matcher: IncrementalMatcher::new(nfa, skip),
            held: None,
            indexed_deadline: None,
            pending: false,
            last_inverted_seq: None,
        }
    }

    /// Append a row to the buffer. Every push goes through here: it pins the order the buffer
    /// relies on and tracks where the deadlines fall out of it.
    fn push_row(&mut self, row: BufferedRow) {
        if let Some(last) = self.rows.last() {
            // The emit path and the dead-prefix prune binary-search `rows` by `seq`, and
            // `deadlines_inverted` compares against it: both the ordered input and the
            // state-table key order must feed a partition strictly increasing seqs and
            // non-decreasing order keys.
            debug_assert!(
                last.seq < row.seq,
                "a non-increasing seq was fed into a partition buffer"
            );
            debug_assert!(
                last.order_key.default_cmp(&row.order_key).is_le(),
                "a decreasing order key was fed into a partition buffer"
            );
            if row.deadline.is_before(&last.deadline) {
                self.last_inverted_seq = Some(row.seq);
            }
        }
        self.rows.push(row);
    }

    /// Whether the buffer holds a row whose deadline is earlier than that of a row before it.
    ///
    /// Order keys are non-decreasing along the buffer, but `deadline = order_key + bound` is not
    /// always monotone in the order key: a `timestamptz` key with a calendar-day bound is
    /// evaluated in the session time zone, and across a DST transition (in either direction) a
    /// later row can get an earlier deadline. The first row's deadline is then not the earliest
    /// one in the buffer, and a closed window no longer implies that every earlier one closed.
    ///
    /// `last_inverted_seq` is the last row that fell below its predecessor. Rows leave the buffer
    /// only as a prefix ([`MatchRecognizeExecutor::consume_prefix`]) and seqs only grow, so once
    /// the first buffered row is that row or a later one, the buffer is in deadline order.
    fn deadlines_inverted(&self) -> bool {
        match (self.last_inverted_seq, self.rows.first()) {
            (Some(inverted), Some(first)) => first.seq < inverted,
            _ => false,
        }
    }
}

/// Debug-build checks the watermark arm runs on every watermark: the incremental `retained_rows`
/// against an exact recount, and the wakeup index against the partition map (every filed key is a
/// live partition filed under its first row's deadline, so the index cannot outgrow the map).
/// Compiled out in release, where both are `O(partitions)`.
#[inline]
fn debug_check_accounting(
    parts: &hashbrown::HashMap<OwnedRow, PartitionRun>,
    wakeups: &WakeupIndex,
    retained_rows: i64,
) {
    debug_assert_eq!(
        retained_rows,
        parts.values().map(|r| r.rows.len() as i64).sum::<i64>(),
        "retained_rows accounting drifted"
    );
    debug_assert!(
        wakeups.check_consistent(parts).is_ok(),
        "wakeup index inconsistent: {:?}",
        wakeups.check_consistent(parts)
    );
    // Release builds: the parameters are unused.
    let _ = (parts, wakeups, retained_rows);
}

/// Which partitions a watermark visit can change — so the watermark arm visits only those.
///
/// A watermark `w` changes a partition's state in exactly three ways, each with a known lower
/// bound on `w`: the deadline prune skips rows with `deadline < w`; `WITHIN` finality decides the
/// first provisional match once its start row's `deadline < w`; and a budget-truncated scan or
/// freeze resumes. While the buffer is in deadline order (an overflow is `Deadline::Never`, which
/// sorts last), the first two happen no earlier than `rows[0].deadline`, and the third is not
/// watermark-dependent at all.
/// Everything else a visit does — the emission gate's gap and extension verdicts, the structural
/// liveness prune — is a pure function of the buffer and cannot change without the buffer
/// changing. An arrival changes it; so does the visit's own deadline prune, which runs AFTER the
/// gate: a gap row the prune evicts may have been what held the gate's first match.
///
/// Hence a partition needs the visit at `w` iff `rows[0].deadline < w` **or** it is *pending*:
/// touched since its last watermark visit. Pending covers the structural prune of rows that
/// arrived since (that prune runs only on watermark visits), a gate that held on a spent budget
/// rather than a verdict, a matcher asking for a refresh, and a visit whose deadline prune evicted
/// rows (its gate ran over the buffer before them). A partition that is neither has nothing a
/// watermark could change, and skipping it yields exactly the output the full pass did.
///
/// The buffer is in deadline order whenever the deadline is monotone in the order key, which is
/// not guaranteed: see [`PartitionRun::deadlines_inverted`]. A partition whose buffer may be out
/// of deadline order is kept pending, so it is visited at every watermark as the full pass did,
/// until the out-of-order rows are consumed.
///
/// `due` buckets partitions by deadline so a whole expired bucket pops at once and a re-key is
/// two `O(log n)` map operations; `Deadline::Never` partitions are never filed and wake only via
/// `pending` or an arrival — the only ways their state can change. An emptied partition the chunk
/// arm keeps for its capacity is synced like any other (unfiled, pending), so the watermark sweep
/// of empty entries the full pass performed is preserved.
///
/// Size: a key is filed only while its partition is in the map with a non-empty buffer and a
/// finite first deadline, under exactly that deadline; both removal sites unfile before dropping,
/// every buffer mutation re-syncs, and an emptied bucket is dropped with its last key. So the index
/// holds at most one entry per retained partition and is bounded by whatever bounds the partition
/// map itself (`match_recognize_retained_partitions`); [`WakeupIndex::check_consistent`] pins this
/// in debug builds.
#[derive(Default)]
struct WakeupIndex {
    due: BTreeMap<DefaultOrdered<ScalarImpl>, hashbrown::HashSet<OwnedRow>>,
    pending: hashbrown::HashSet<OwnedRow>,
}

impl WakeupIndex {
    /// Bring the index in line with the partition's current buffer, and file it as pending if
    /// asked. Call after anything that may have changed `rows[0]` or the matcher's refresh state.
    fn sync(&mut self, pk: &OwnedRow, run: &mut PartitionRun, pending: bool) {
        // Compared by reference: on the per-row common path (first row unchanged) this is a tag
        // and value comparison with no clone.
        let desired = run.rows.first().and_then(|r| match &r.deadline {
            Deadline::At(d) => Some(d),
            Deadline::Never => None,
        });
        if run.indexed_deadline.as_ref() != desired {
            if let Some(old) = run.indexed_deadline.take() {
                self.unfile(&old, pk);
            }
            if let Some(d) = desired {
                self.due
                    .entry(DefaultOrdered(d.clone()))
                    .or_default()
                    .insert(pk.clone());
            }
            run.indexed_deadline = desired.cloned();
        }
        // The first row's deadline is the earliest only over a buffer in deadline order. Without
        // that, fall back to visiting at every watermark.
        let pending = pending || run.deadlines_inverted();
        if pending && !run.pending {
            run.pending = true;
            self.pending.insert(pk.clone());
        }
    }

    /// Forget a partition that is being dropped from the map.
    fn remove(&mut self, pk: &OwnedRow, run: &mut PartitionRun) {
        if let Some(old) = run.indexed_deadline.take() {
            self.unfile(&old, pk);
        }
        if run.pending {
            run.pending = false;
            self.pending.remove(pk);
        }
    }

    fn unfile(&mut self, deadline: &ScalarImpl, pk: &OwnedRow) {
        let key = DefaultOrdered(deadline.clone());
        if let Some(bucket) = self.due.get_mut(&key) {
            bucket.remove(pk);
            if bucket.is_empty() {
                self.due.remove(&key);
            }
        }
    }

    /// Partitions to visit at watermark `w`: every bucket with `deadline < w` (the strict
    /// `Deadline::closed_at` boundary) plus every pending partition. Popped partitions are no
    /// longer filed and the pending set is drained; the caller clears `run.pending` on every
    /// visit and re-files through [`WakeupIndex::sync`] afterwards. Returns `(due, pending)` with
    /// no partition in both: a due partition is visited once, so a visit that ends owing another
    /// (spent budget, refresh) gets exactly one more, not a second one in the same pass.
    fn take_due(&mut self, w: &ScalarImpl) -> (Vec<OwnedRow>, Vec<OwnedRow>) {
        // `split_off` keeps `< w` in `self.due` and returns `>= w`; swap so the retained map is
        // the unexpired part and the split-off one is what expired.
        let mut expired = self.due.split_off(&DefaultOrdered(w.clone()));
        std::mem::swap(&mut self.due, &mut expired);
        let due: Vec<OwnedRow> = expired.into_values().flatten().collect();
        if self.pending.is_empty() {
            // Nothing to dedupe against and nothing to drain. The `is_empty` test matters:
            // draining an empty `hashbrown` set still resets its whole control array, which keeps
            // the capacity of the largest burst it ever held — an `O(capacity)` memset on every
            // idle watermark, not `O(1)`.
            return (due, Vec::new());
        }
        for pk in &due {
            self.pending.remove(pk);
        }
        // `drain` keeps the allocation and resets its whole control array, sized for the largest
        // burst the set ever held: fine while the set is about that full, but `O(peak)` per
        // watermark once only a few partitions are pending after a large burst (a load, a
        // recovery). When the set is mostly empty, hand the allocation back instead: one last
        // `O(capacity)` pass, after which the set is sized for what is actually pending. The
        // factor keeps a set that is steadily small, or steadily full, on the `drain` path, so
        // neither reallocates per watermark.
        let pending: Vec<OwnedRow> = if self.pending.len() * 4 < self.pending.capacity() {
            std::mem::take(&mut self.pending).into_iter().collect()
        } else {
            self.pending.drain().collect()
        };
        (due, pending)
    }

    /// The index invariant, checked in debug builds and tests: every filed key names a partition
    /// in `parts` whose `indexed_deadline` is the bucket key and whose first row carries that
    /// deadline (so a filed partition is non-empty), no bucket is empty, every pending key names a
    /// partition with `pending` set, no partition is filed or pending without the index knowing,
    /// and a partition whose deadlines may be out of order is pending.
    /// Together these bound the index by the partition map.
    fn check_consistent(
        &self,
        parts: &hashbrown::HashMap<OwnedRow, PartitionRun>,
    ) -> Result<(), String> {
        let mut filed = 0usize;
        for (deadline, bucket) in &self.due {
            if bucket.is_empty() {
                return Err(format!("empty bucket at {deadline:?}"));
            }
            for pk in bucket {
                let run = parts
                    .get(pk)
                    .ok_or_else(|| format!("filed key {pk:?} not in the partition map"))?;
                if run.indexed_deadline.as_ref() != Some(&deadline.0) {
                    return Err(format!(
                        "{pk:?} filed at {deadline:?} but records {:?}",
                        run.indexed_deadline
                    ));
                }
                match run.rows.first().map(|r| &r.deadline) {
                    Some(Deadline::At(d)) if d == &deadline.0 => {}
                    first => {
                        return Err(format!(
                            "{pk:?} filed at {deadline:?} but its first row has {first:?}"
                        ));
                    }
                }
                filed += 1;
            }
        }
        for pk in &self.pending {
            match parts.get(pk) {
                Some(run) if run.pending => {}
                Some(_) => return Err(format!("pending key {pk:?} not marked on its partition")),
                None => return Err(format!("pending key {pk:?} not in the partition map")),
            }
        }
        let recorded = parts
            .values()
            .filter(|r| r.indexed_deadline.is_some())
            .count();
        if recorded != filed {
            return Err(format!(
                "{recorded} partitions record a filing, {filed} are filed"
            ));
        }
        if let Some((pk, _)) = parts
            .iter()
            .find(|(_, r)| r.deadlines_inverted() && !r.pending)
        {
            return Err(format!(
                "{pk:?} holds out-of-order deadlines but is not pending"
            ));
        }
        if let Some((pk, _)) = parts.iter().find(|(_, r)| {
            !r.deadlines_inverted()
                && !r
                    .rows
                    .is_sorted_by(|a, b| !b.deadline.is_before(&a.deadline))
        }) {
            return Err(format!(
                "{pk:?} holds out-of-order deadlines that were not tracked"
            ));
        }
        let marked = parts.values().filter(|r| r.pending).count();
        if marked != self.pending.len() {
            return Err(format!(
                "{marked} partitions marked pending, {} in the pending set",
                self.pending.len()
            ));
        }
        Ok(())
    }
}

impl<S: StateStore> Execute for MatchRecognizeExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

/// Whether the first provisional match `[start, ..)` is FINAL — emitting it now agrees with the
/// batch answer over every possible future input — or must be held.
///
/// "A later row exists" is not finality. Two shapes prove it: a more-preferred branch from the
/// same start can be blocked at the BUFFER boundary rather than the match's end (`(a b c d | a b)`
/// over rows a,b,c: the provisional match (0,2) is followed, but a future `d` makes the preferred
/// branch win), and a *gap* position in `[resume_pos, start)` can still be alive at the boundary
/// (`(x n n | n)` over rows x,n: the match at 1 is terminal from its own start, but position 0
/// plus a future `n` yields the leftmost-preferred match). The matcher's freeze gate proves region
/// deadness before retiring its cursor; this is the same discipline anchored at emission:
///
/// - a closed `WITHIN` window (`within_final`) decides everything, provided every gap row's
///   window has closed as well: a gap match over the existing rows would have been the finder's
///   leftmost result already, and any future row violates the inclusive span bound for this
///   start and for every gap start. Over a buffer in deadline order the gap rows closed no later
///   than this match's start row. Otherwise (`gap_windows`, see
///   [`PartitionRun::deadlines_inverted`]) each gap row is checked: one whose window is still
///   open can still start a leftmost-preferred match with a future row, so it must be provably
///   dead at the boundary like any other gap position;
/// - otherwise every gap position must be provably dead at the boundary — on a spent budget the
///   answer is HOLD, since a fabricated "dead" is precisely the lost-match bug class — and the
///   finder's preferred result from `start` must be un-improvable by future rows
///   ([`Nfa::may_extend`] probed at the buffer boundary, which itself answers "may extend" on a
///   spent budget).
///
/// Positions strictly inside the match (past `start`) are deliberately NOT checked: once the
/// leftmost match is final, the skip mode consumes through them in batch too — abandoning their
/// partials is the batch semantics, not a divergence.
#[allow(clippy::too_many_arguments)]
async fn match_is_final(
    nfa: &Nfa,
    matcher: &(impl CandidateMatcher + Sync),
    resume_pos: usize,
    start: usize,
    n_rows: usize,
    within_final: bool,
    gap_windows: Option<(&[BufferedRow], &ScalarImpl)>,
    statically_terminal: bool,
    budget: &mut ScanBudget,
    memoize: bool,
    scratch: &mut WalkScratch,
) -> StreamExecutorResult<bool> {
    // All three positions are in the same coordinate system: indices into the partition's
    // retained-row buffer (= the matcher's fed positions; `consume_prefix` keeps them aligned).
    // `resume_pos > start` is a LEGITIMATE state, not a violation: a frozen but not-yet-emitted
    // match starts before the resume position (which points past the LAST frozen match), and for
    // it the gap range below is deliberately empty — its region was already proven dead by the
    // freeze gate.
    debug_assert!(
        start <= n_rows,
        "match_is_final start out of range: start={start} n={n_rows}"
    );
    if within_final && gap_windows.is_none() {
        return Ok(true);
    }
    for p in resume_pos..start {
        if within_final
            && let Some((rows, w)) = gap_windows
            && rows[p].deadline.closed_at(w)
        {
            continue;
        }
        let alive = nfa
            .reaches_boundary_alive_with(p, n_rows, matcher, budget, memoize, scratch)
            .await?;
        if budget.hit || alive {
            return Ok(false);
        }
    }
    // A fixed-length linear pattern has exactly one path: an accepted match can never be
    // superseded from its own start, so the probe is statically decided (see [`Nfa::is_linear`]).
    // A closed window decides it too: no future row can satisfy the span bound from `start`.
    if within_final || statically_terminal {
        return Ok(true);
    }
    let extend = nfa
        .may_extend_with(start, n_rows, matcher, budget, memoize, scratch)
        .await?;
    Ok(!extend)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use risingwave_expr::expr::LogReport;
    use risingwave_pb::expr::expr_node::{RexNode, Type as PbExprType};
    use risingwave_pb::expr::{ExprNode, FunctionCall as PbFunctionCall};
    use risingwave_pb::stream_plan::MatchRecognizeDefineSlot as PbDefineSlot;

    use super::*;
    use crate::executor::match_recognize::nfa::{LabeledMatch, Pattern, Quantifier};

    /// Slot kinds as the planner encodes them (see `MatchRecognizeDefineSlot.kind`).
    const KIND_SELF: i32 = 1;
    const KIND_PREV: i32 = 2;
    const KIND_RUNNING_FIRST: i32 = 4;
    const KIND_RUNNING_LAST: i32 = 5;

    /// One `int` column named `v` at index 0; `order_key` mirrors the physical position (unused
    /// without `WITHIN`, but kept consistent).
    fn buffered(vals: &[i32]) -> Vec<BufferedRow> {
        vals.iter()
            .enumerate()
            .map(|(i, v)| BufferedRow {
                seq: i as i64,
                order_key: Some(ScalarImpl::Int32(i as i32)),
                deadline: Deadline::Never,
                row: OwnedRow::new(vec![Some(ScalarImpl::Int32(*v))]),
            })
            .collect()
    }

    fn input_ref(idx: u32) -> ExprNode {
        ExprNode {
            function_type: PbExprType::Unspecified as i32,
            return_type: Some(DataType::Int32.to_protobuf()),
            rex_node: Some(RexNode::InputRef(idx)),
        }
    }

    /// `slots[0] = slots[1]`, i.e. the navigation slot compared against the candidate's own column.
    fn nav_eq_self_condition() -> ExprNode {
        ExprNode {
            function_type: PbExprType::Equal as i32,
            return_type: Some(DataType::Boolean.to_protobuf()),
            rex_node: Some(RexNode::FuncCall(PbFunctionCall {
                children: vec![input_ref(0), input_ref(1)],
            })),
        }
    }

    /// A navigation slot over column `v`.
    fn nav_slot(kind: i32, vars: &[&str], offset: u32) -> PbDefineSlot {
        PbDefineSlot {
            kind,
            vars: vars.iter().map(|v| (*v).to_owned()).collect(),
            col_idx: 0,
            offset,
        }
    }

    /// `DEFINE <symbol> AS <nav> = <symbol>.v`, compiled through the real proto lowering so the slot
    /// kinds are the planner's.
    fn nav_eq_self(symbol: &str, nav: PbDefineSlot) -> CompiledDefine {
        let pb = PbMatchRecognizeDefine {
            symbol: symbol.to_owned(),
            condition: Some(nav_eq_self_condition()),
            slots: vec![nav, nav_slot(KIND_SELF, &[], 0)],
        };
        CompiledDefine::from_protobuf(&pb, LogReport).unwrap()
    }

    fn plus(var: &str) -> Pattern {
        Pattern::Quantified(
            Box::new(Pattern::Var(var.to_owned())),
            Quantifier::Plus,
            false,
        )
    }

    fn labels(s: &str) -> Vec<String> {
        s.chars().map(|c| c.to_string()).collect()
    }

    /// All matches over `vals`, with the whole buffer safe (no watermark boundary in play).
    ///
    /// Runs the finder twice — over the defines as given (fresh ones carry no verdict slots, so
    /// the cache is off) and again after [`DefineTable::assign_verdict_slots`] — and asserts the
    /// outputs agree, so every finder test doubles as a cache-equivalence check.
    async fn find_all(nfa: &Nfa, defines: &mut DefineTable, vals: &[i32]) -> Vec<LabeledMatch> {
        let rows = buffered(vals);
        let plain = {
            let matcher = DefineMatcher::new(&rows, defines, None);
            nfa.find_matches_dynamic(rows.len(), &matcher, &SkipMode::PastLastRow)
                .await
                .unwrap()
        };
        defines.assign_verdict_slots();
        let matcher = DefineMatcher::new(&rows, defines, None);
        let cached = nfa
            .find_matches_dynamic(rows.len(), &matcher, &SkipMode::PastLastRow)
            .await
            .unwrap();
        assert_eq!(
            plain, cached,
            "the verdict cache changed the finder's output"
        );
        cached
    }

    /// `DEFINE a AS LAST(a.v) = a.v` is a tautology: SQL:2016 defines a pattern-variable-qualified
    /// column reference as `RUNNING LAST` of that column, and the binder already resolves the bare
    /// `a.v` inside `a`'s own DEFINE to the candidate row. So the running navigation must see the
    /// candidate too — including on the match's first row, where no earlier `a` exists.
    #[tokio::test]
    async fn define_running_last_of_self_sees_candidate() {
        let nfa = Nfa::compile(&plus("a"));
        let mut defines = DefineTable::bind(
            &nfa,
            vec![nav_eq_self("a", nav_slot(KIND_RUNNING_LAST, &["a"], 0))],
        )
        .unwrap();
        assert_eq!(
            find_all(&nfa, &mut defines, &[1, 2, 3]).await,
            vec![LabeledMatch {
                start: 0,
                end: 3,
                labels: labels("aaa"),
            }]
        );
    }

    /// The eviction walker shares the finder's satisfies-source, so it must reach the same verdict:
    /// a lone row that satisfies `a AS LAST(a.v) = a.v` is a live partial match of `(a b)` and must
    /// be retained. Were the two to disagree, eviction would delete rows the matcher still needs.
    #[tokio::test]
    async fn define_running_last_of_self_keeps_start_alive() {
        let rows = buffered(&[1]);
        let nfa = Nfa::compile(&Pattern::Concat(vec![
            Pattern::Var("a".to_owned()),
            Pattern::Var("b".to_owned()),
        ]));
        let defines = DefineTable::bind(
            &nfa,
            vec![nav_eq_self("a", nav_slot(KIND_RUNNING_LAST, &["a"], 0))],
        )
        .unwrap();
        let matcher = DefineMatcher::new(&rows, &defines, None);
        assert!(
            nfa.reaches_boundary_alive(
                0,
                rows.len(),
                &matcher,
                &mut ScanBudget::unlimited(),
                false,
            )
            .await
            .unwrap()
        );
    }

    /// `DEFINE a AS FIRST(a.v) = a.v`: the candidate is the *first* `a` only while no earlier `a` is
    /// bound, so this holds for the match's first row and then pins later rows to that value.
    #[tokio::test]
    async fn define_running_first_of_self_sees_candidate() {
        let nfa = Nfa::compile(&plus("a"));
        let mut defines = DefineTable::bind(
            &nfa,
            vec![nav_eq_self("a", nav_slot(KIND_RUNNING_FIRST, &["a"], 0))],
        )
        .unwrap();
        assert_eq!(
            find_all(&nfa, &mut defines, &[5, 5, 7]).await,
            vec![
                // 5, 5 share the first value; 7 breaks it and starts its own match.
                LabeledMatch {
                    start: 0,
                    end: 2,
                    labels: labels("aa"),
                },
                LabeledMatch {
                    start: 2,
                    end: 3,
                    labels: labels("a"),
                },
            ]
        );
    }

    /// Running navigation that falls back on `labels` still indexes from the match's start. Here
    /// `x AS PREV(x.v) = x.v` cannot hold at position 0 (there is no previous row), so the match
    /// starts at 1, and `a+` binds two rows, so the third row's `FIRST(a.v)` resolves through
    /// `labels[1]` — pinning the `match_start + k` arithmetic where neither term is 0.
    #[tokio::test]
    async fn define_running_first_indexes_from_match_start() {
        let nfa = Nfa::compile(&Pattern::Concat(vec![
            Pattern::Var("x".to_owned()),
            plus("a"),
        ]));
        let mut defines = DefineTable::bind(
            &nfa,
            vec![
                nav_eq_self("x", nav_slot(KIND_PREV, &[], 1)),
                nav_eq_self("a", nav_slot(KIND_RUNNING_FIRST, &["a"], 0)),
            ],
        )
        .unwrap();
        assert_eq!(
            // `x` = the second 9 (its physical predecessor is the first 9); the run of 7s is `a+`,
            // whose `FIRST` is `rows[2]`, so the trailing 5 ends the match.
            find_all(&nfa, &mut defines, &[9, 9, 7, 7, 5]).await,
            vec![LabeledMatch {
                start: 1,
                end: 4,
                labels: labels("xaa"),
            }]
        );
    }

    /// Only a running navigation gets a membership table; the candidate-row and `PREV` slots of
    /// a define stay empty, so a pattern does not pay variables × slots for them.
    #[test]
    fn only_label_reading_slots_carry_a_membership_table() {
        let nfa = Nfa::compile(&Pattern::Concat(vec![plus("a"), plus("b")]));
        let defines = DefineTable::bind(
            &nfa,
            vec![
                nav_eq_self("a", nav_slot(KIND_RUNNING_LAST, &["b"], 0)),
                nav_eq_self("b", nav_slot(KIND_PREV, &[], 1)),
            ],
        )
        .unwrap();
        let sizes = |symbol: &str| -> Vec<usize> {
            let def = defines.get(nfa.var_id(symbol).unwrap()).unwrap();
            def.slots.iter().map(|s| s.members.len()).collect()
        };
        assert_eq!(
            sizes("a"),
            vec![2, 0],
            "running LAST, then the candidate row"
        );
        assert_eq!(sizes("b"), vec![0, 0], "PREV, then the candidate row");
    }

    /// `SUBSET u = (a, b)` + `DEFINE a AS LAST(u.v) = a.v`: the candidate is tentatively an `a`, and
    /// `a ∈ u`, so it counts as the running last of `u`. Both spellings lower to this same slot —
    /// `LAST(u.v)` via the navigation path and the bare `u.v` via the input-ref rewriter (whose
    /// self-reference exemption is name-exact and therefore misses the subset).
    #[tokio::test]
    async fn define_running_last_of_subset_containing_self_sees_candidate() {
        // The slot's `vars` is `members_of(u)`, which preserves the SUBSET's declaration order, so
        // both orders must behave identically: membership is a set test, not a look at `vars[0]`.
        for members in [["a", "b"], ["b", "a"]] {
            let nfa = Nfa::compile(&plus("a"));
            let mut defines = DefineTable::bind(
                &nfa,
                vec![nav_eq_self("a", nav_slot(KIND_RUNNING_LAST, &members, 0))],
            )
            .unwrap();
            assert_eq!(
                find_all(&nfa, &mut defines, &[1, 2, 3]).await,
                vec![LabeledMatch {
                    start: 0,
                    end: 3,
                    labels: labels("aaa"),
                }],
                "SUBSET u = ({}, {})",
                members[0],
                members[1]
            );
        }
    }

    /// Navigation over a variable set that does *not* contain the candidate's own variable keeps
    /// resolving to the earlier row: `DEFINE b AS LAST(a.v) = b.v` compares against the `a`, never
    /// against the candidate `b`. This is the shape every existing DEFINE test uses.
    #[tokio::test]
    async fn define_running_last_of_other_var_excludes_candidate() {
        let nfa = Nfa::compile(&Pattern::Concat(vec![
            Pattern::Var("a".to_owned()),
            Pattern::Var("b".to_owned()),
        ]));
        let mut defines = DefineTable::bind(
            &nfa,
            vec![nav_eq_self("b", nav_slot(KIND_RUNNING_LAST, &["a"], 0))],
        )
        .unwrap();
        // Equal values: the `b` row equals the running `a`, so `(a b)` matches.
        assert_eq!(
            find_all(&nfa, &mut defines, &[7, 7]).await,
            vec![LabeledMatch {
                start: 0,
                end: 2,
                labels: labels("ab"),
            }]
        );
        // Different values: had the candidate been treated as the running last of `a`, this would
        // become a tautology and match.
        assert_eq!(find_all(&nfa, &mut defines, &[7, 8]).await, vec![]);
    }

    /// Collects what the executor reports, so the `AFTER MATCH SKIP` diagnostic can be asserted
    /// without an actor (in production the report goes to `ActorEvalErrorReport`).
    #[derive(Clone, Default)]
    struct CollectReport(Arc<Mutex<Vec<String>>>);

    impl EvalErrorReport for CollectReport {
        fn report(&self, error: ExprError) {
            self.0.lock().unwrap().push(error.to_string());
        }
    }

    impl CollectReport {
        fn messages(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    /// The reported error must be actionable on its own — it is what lands in the `error=` field of
    /// the `stream_expr_error` log line. Pinned verbatim: it names the skip mode (once), the target
    /// variable, and the strategy the resume position degraded to.
    #[test]
    fn skip_degradation_report_names_clause_and_fallback() {
        let report = CollectReport::default();
        let mut reported = Vec::new();
        report_skip_degradation_once(
            &report,
            &SkipMode::ToLast("c".to_owned()),
            SkipDegradation::TargetAbsent,
            &mut reported,
        );
        report_skip_degradation_once(
            &report,
            &SkipMode::ToFirst("a".to_owned()),
            SkipDegradation::TargetAtMatchStart,
            &mut reported,
        );
        assert_eq!(
            report.messages(),
            vec![
                "Invalid parameter AFTER MATCH SKIP TO LAST: target variable `c` is bound to no row \
                 of the match, so there is no row to resume at; the scan resumed past the match's \
                 last row instead (degraded to SKIP PAST LAST ROW)",
                "Invalid parameter AFTER MATCH SKIP TO FIRST: target variable `a` resolves to the \
                 match's own first row, so resuming there would re-find the same match forever; the \
                 scan resumed at the row after the match's first row instead (degraded to SKIP TO \
                 NEXT ROW)",
            ]
        );
    }

    /// Volume policy: the degradation repeats without bound (on every match, when no match can bind
    /// the target), and the message has no row, match or partition identity, so a per-match report
    /// would be byte-identical chatter. One report per kind per watermark pass.
    #[test]
    fn skip_degradation_report_is_deduplicated_per_pass() {
        let report = CollectReport::default();
        let skip = SkipMode::ToLast("x".to_owned());
        let mut reported = Vec::new();
        for _ in 0..5 {
            report_skip_degradation_once(
                &report,
                &skip,
                SkipDegradation::TargetAbsent,
                &mut reported,
            );
        }
        assert_eq!(report.messages().len(), 1, "{:?}", report.messages());
        // A different degradation is a different diagnostic, so it is reported once too.
        report_skip_degradation_once(
            &report,
            &skip,
            SkipDegradation::TargetAtMatchStart,
            &mut reported,
        );
        assert_eq!(report.messages().len(), 2, "{:?}", report.messages());
        // The next pass starts with a fresh set, so a persisting condition keeps being visible.
        let mut next_pass = Vec::new();
        report_skip_degradation_once(
            &report,
            &skip,
            SkipDegradation::TargetAbsent,
            &mut next_pass,
        );
        assert_eq!(report.messages().len(), 3, "{:?}", report.messages());
    }

    /// The emit-finality gate must agree with batch preference semantics, not with the positional
    /// "a later row exists" proxy. These pin the two supersession shapes that proxy gets wrong.
    /// `WITHIN` deadline evaluation, and the two tests the executor reads off the cached value.
    mod within_deadline {
        use risingwave_common::types::DatumRef;
        use risingwave_expr::expr::{LiteralExpression, build_from_pretty};

        use super::*;

        /// Records every error it is handed, so a test can see what a wrapper let through.
        #[derive(Clone, Default)]
        struct RecordingReport(Arc<Mutex<Vec<String>>>);

        impl EvalErrorReport for RecordingReport {
            fn report(&self, error: ExprError) {
                self.0.lock().unwrap().push(error.to_string());
            }
        }

        /// `first + 2::smallint` over an int2 order key — the deadline `lower_within` emits for
        /// `ORDER BY <smallint> ... WITHIN 2::smallint` — built the way `from_proto` builds it.
        fn int2_plus_two(report: RecordingReport) -> Option<NonStrictExpression> {
            Some(NonStrictExpression::new_topmost(
                build_from_pretty("(add:int2 $0:int2 2:int2)"),
                DeadlineErrorReport::new(report),
            ))
        }

        async fn deadline_of(order_key: i16) -> Deadline {
            eval_deadline(
                &int2_plus_two(RecordingReport::default()),
                &Some(ScalarImpl::Int16(order_key)),
            )
            .await
        }

        #[tokio::test]
        async fn representable_sum_is_the_deadline() {
            assert_eq!(deadline_of(1).await, Deadline::At(ScalarImpl::Int16(3)));
            // Landing exactly on the type's maximum is still representable.
            assert_eq!(
                deadline_of(32765).await,
                Deadline::At(ScalarImpl::Int16(i16::MAX))
            );
        }

        /// `32766 + 2` leaves int2. Non-strict evaluation folded that into NULL, which the span
        /// check read as "outside the window": a valid zero-span match at the top of the key's
        /// range was silently dropped. Past the type's range the window never closes.
        #[tokio::test]
        async fn overflowing_sum_never_closes() {
            assert_eq!(deadline_of(32766).await, Deadline::Never);
            assert_eq!(deadline_of(i16::MAX).await, Deadline::Never);
        }

        #[tokio::test]
        async fn absent_within_never_closes() {
            let d = eval_deadline(&None, &Some(ScalarImpl::Int16(0))).await;
            assert_eq!(d, Deadline::Never);
        }

        /// The overflow is a legitimate outcome, not a compute error: it must not be counted and
        /// logged against the actor for every row at the top of the key's range. Anything else
        /// the expression raises still is — bare or inside the `Function` wrapper a generated
        /// implementation puts around its function's error.
        #[tokio::test]
        async fn overflow_is_not_reported_but_other_errors_are() {
            let report = RecordingReport::default();
            let expr = int2_plus_two(report.clone());
            assert_eq!(
                eval_deadline(&expr, &Some(ScalarImpl::Int16(32766))).await,
                Deadline::Never
            );
            assert!(
                report.0.lock().unwrap().is_empty(),
                "an out-of-range deadline must not reach the actor's error report"
            );

            let wrapper = DeadlineErrorReport::new(report.clone());
            let no_args = || Vec::<DatumRef<'_>>::new();
            wrapper.report(ExprError::NumericOutOfRange);
            wrapper.report(ExprError::function(
                "add",
                no_args(),
                ExprError::NumericOverflow,
            ));
            assert!(report.0.lock().unwrap().is_empty());

            let wrapped = ExprError::function("divide", no_args(), ExprError::DivisionByZero);
            let wrapped_text = wrapped.to_string();
            wrapper.report(ExprError::DivisionByZero);
            wrapper.report(wrapped);
            assert_eq!(
                *report.0.lock().unwrap(),
                vec![ExprError::DivisionByZero.to_string(), wrapped_text],
                "every other error is forwarded untouched"
            );
        }

        /// Against a never-closing window the span test admits every order key and the finality
        /// test never fires — so a match whose deadline overflowed is decided structurally,
        /// exactly like a match without `WITHIN`. A representable deadline keeps the inclusive
        /// span bound and the strict watermark boundary.
        #[test]
        fn never_admits_everything_and_never_closes() {
            let never = Deadline::Never;
            assert!(never.admits(&ScalarImpl::Int16(i16::MAX)));
            assert!(!never.closed_at(&ScalarImpl::Int16(i16::MAX)));

            let at = Deadline::At(ScalarImpl::Int16(10));
            assert!(
                at.admits(&ScalarImpl::Int16(10)),
                "the span bound is inclusive"
            );
            assert!(!at.admits(&ScalarImpl::Int16(11)));
            assert!(
                !at.closed_at(&ScalarImpl::Int16(10)),
                "the watermark boundary is strict"
            );
            assert!(at.closed_at(&ScalarImpl::Int16(11)));
        }

        /// Two rows with int2 order keys, each carrying the deadline `eval_deadline` computes for
        /// it, no `DEFINE` (every row satisfies every variable), matched against `(a b)` with the
        /// span check armed.
        async fn ab_matches(order_keys: [i16; 2]) -> Vec<LabeledMatch> {
            let mut rows = Vec::new();
            let expr = int2_plus_two(RecordingReport::default());
            for (i, k) in order_keys.into_iter().enumerate() {
                let order_key = Some(ScalarImpl::Int16(k));
                let deadline = eval_deadline(&expr, &order_key).await;
                rows.push(BufferedRow {
                    seq: i as i64,
                    order_key,
                    deadline,
                    row: OwnedRow::new(vec![Some(ScalarImpl::Int32(0))]),
                });
            }
            // Only `is_some()` is read on the hot path; the predicate itself is never evaluated.
            let within = NonStrictExpression::for_test(LiteralExpression::new(
                DataType::Boolean,
                Some(ScalarImpl::Bool(true)),
            ));
            let nfa = Nfa::compile(&Pattern::Concat(vec![
                Pattern::Var("a".to_owned()),
                Pattern::Var("b".to_owned()),
            ]));
            let defines = DefineTable::bind(&nfa, vec![]).unwrap();
            let matcher = DefineMatcher::new(&rows, &defines, Some(&within));
            nfa.find_matches_dynamic(rows.len(), &matcher, &SkipMode::PastLastRow)
                .await
                .unwrap()
        }

        /// The reported case: `a`@32766, `b`@32766, `WITHIN 2::smallint`. The span is 0, and the
        /// start row's deadline overflows. The match must be found.
        #[tokio::test]
        async fn overflowed_deadline_does_not_reject_a_match_inside_the_bound() {
            assert_eq!(
                ab_matches([32766, 32766]).await,
                vec![LabeledMatch {
                    start: 0,
                    end: 2,
                    labels: labels("ab"),
                }]
            );
        }

        /// Control: the span check still bites where the deadline IS representable. `a`@32763 has
        /// deadline 32765, so `b`@32766 is outside the window; `b` cannot start `(a b)` alone.
        #[tokio::test]
        async fn representable_deadline_still_rejects_a_match_past_the_bound() {
            assert!(ab_matches([32763, 32766]).await.is_empty());
        }
    }

    mod finality_gate {
        use std::collections::BTreeSet;

        use super::super::match_is_final;
        use super::*;
        use crate::executor::match_recognize::nfa::{Nfa, ScanBudget, SetMatcher};

        fn sets(seq: &str) -> Vec<BTreeSet<String>> {
            seq.chars()
                .map(|c| BTreeSet::from([c.to_string()]))
                .collect()
        }

        fn var(s: &str) -> Pattern {
            Pattern::Var(s.to_owned())
        }

        fn concat(names: &str) -> Pattern {
            Pattern::Concat(names.chars().map(|c| var(&c.to_string())).collect())
        }

        async fn gate(
            pattern: &Pattern,
            rows: &str,
            resume_pos: usize,
            start: usize,
            within_final: bool,
        ) -> bool {
            gate_with_windows(pattern, rows, resume_pos, start, within_final, None).await
        }

        /// `deadlines`, when given, are the rows' `WITHIN` deadlines, read at watermark 10.
        async fn gate_with_windows(
            pattern: &Pattern,
            rows: &str,
            resume_pos: usize,
            start: usize,
            within_final: bool,
            deadlines: Option<&[i64]>,
        ) -> bool {
            let nfa = Nfa::compile(pattern);
            let matcher = SetMatcher::new(&nfa, sets(rows));
            let mut budget = ScanBudget::unlimited();
            let buffer: Option<Vec<BufferedRow>> = deadlines.map(|ds| {
                ds.iter()
                    .enumerate()
                    .map(|(i, &d)| BufferedRow {
                        seq: i as i64,
                        order_key: Some(ScalarImpl::Int64(0)),
                        deadline: Deadline::At(ScalarImpl::Int64(d)),
                        row: OwnedRow::new(vec![]),
                    })
                    .collect()
            });
            let w = ScalarImpl::Int64(10);
            match_is_final(
                &nfa,
                &matcher,
                resume_pos,
                start,
                rows.len(),
                within_final,
                buffer.as_deref().map(|rows| (rows, &w)),
                // Always exercise the real probe in these tests, even for linear patterns.
                false,
                &mut budget,
                true,
                &mut WalkScratch::default(),
            )
            .await
            .unwrap()
        }

        /// `PATTERN (a b c d | a b)` over rows a,b,c: the provisional match is (0,2) via the
        /// second branch and a later row exists (`c`), but the preferred first branch is blocked
        /// at the BUFFER boundary (it consumed a,b,c and needs d) — a future `d` row makes the
        /// batch answer (0,4). "Followed" is not "final": the match must be held.
        #[tokio::test]
        async fn blocked_preferred_branch_holds_followed_match() {
            let pattern = Pattern::Alt(vec![concat("abcd"), concat("ab")]);
            assert!(!gate(&pattern, "abc", 0, 0, false).await);
        }

        /// `PATTERN (x n n | n)` over rows x,n: the only provisional match is (1,2) via the second
        /// branch and it is terminal from its own start — but position 0 is still alive at the
        /// boundary (`x n` inside the preferred branch), and a future `n` row makes the batch
        /// answer (0,3). Leftmost preference: the gap position must hold the emission.
        #[tokio::test]
        async fn alive_gap_position_holds_boundary_match() {
            let pattern = Pattern::Alt(vec![concat("xnn"), var("n")]);
            assert!(!gate(&pattern, "xn", 0, 1, false).await);
        }

        /// Positive control: `PATTERN (a b)` over rows a,b,z — the follower `z` kills every
        /// extension path, no gap, so the match is final at arrival.
        #[tokio::test]
        async fn decided_followed_match_is_final() {
            let pattern = concat("ab");
            assert!(gate(&pattern, "abz", 0, 0, false).await);
        }

        /// Positive control: a boundary match whose pattern has no extension path is final
        /// without any follower.
        #[tokio::test]
        async fn terminal_boundary_match_is_final() {
            let pattern = var("b");
            assert!(gate(&pattern, "b", 0, 0, false).await);
        }

        /// A closed WITHIN window decides everything over a buffer in deadline order: the gap
        /// row's window closed no later than the match's own, and no future row can satisfy the
        /// span bound, so within-finality bypasses both the gap and the extension probe.
        #[tokio::test]
        async fn within_finality_overrides_alive_gap() {
            let pattern = Pattern::Alt(vec![concat("xnn"), var("n")]);
            assert!(gate(&pattern, "xn", 0, 1, true).await);
            // The same with the windows spelled out: both closed at watermark 10.
            assert!(gate_with_windows(&pattern, "xn", 0, 1, true, Some(&[8, 9])).await);
        }

        /// Out of deadline order, the match's start row can close while the gap row before it
        /// is still open: a future `n` inside `x`'s window makes the batch answer (0,3), so the
        /// alive gap row holds the match until its own window closes.
        #[tokio::test]
        async fn open_alive_gap_holds_a_match_whose_own_window_closed() {
            let pattern = Pattern::Alt(vec![concat("xnn"), var("n")]);
            assert!(!gate_with_windows(&pattern, "xn", 0, 1, true, Some(&[12, 9])).await);
        }

        /// An open gap row that is dead at the boundary holds nothing, and the closed window
        /// still skips the extension probe: `(z n n | n+)` over rows x,n — `x` starts no match,
        /// and `n+` could extend but for the closed window.
        #[tokio::test]
        async fn open_dead_gap_does_not_hold_a_closed_match() {
            let pattern = Pattern::Alt(vec![concat("znn"), plus("n")]);
            assert!(!gate(&pattern, "xn", 0, 1, false).await, "extensible");
            assert!(gate_with_windows(&pattern, "xn", 0, 1, true, Some(&[12, 9])).await);
        }
    }

    /// A candidate with more bound labels than preceding rows breaks the `CandidateMatcher`
    /// contract; previously `pos - labels.len()` wrapped into a match start past the buffer.
    /// Under strict consistency (the default) the breach panics; non-strict refuses the candidate.
    #[tokio::test]
    #[should_panic(expected = "inconsistency")]
    async fn more_labels_than_rows_is_reported_not_wrapped() {
        let rows = buffered(&[1, 2]);
        let nfa = Nfa::compile(&Pattern::Var("a".to_owned()));
        let a = nfa.var_id("a").unwrap();
        let defines = DefineTable::bind(&nfa, vec![]).unwrap();
        let matcher = DefineMatcher::new(&rows, &defines, None);
        let _ = matcher.matches(a, 1, &[a, a, a]).await;
    }

    /// Non-strict: the same breach refuses the candidate instead of reading past the buffer.
    #[tokio::test]
    async fn non_strict_more_labels_than_rows_refuses_the_candidate() {
        let config = risingwave_common::config::StreamingConfig {
            unsafe_disable_strict_consistency: true,
            ..Default::default()
        };
        crate::CONFIG
            .scope(Arc::new(config), async {
                let rows = buffered(&[1, 2]);
                let nfa = Nfa::compile(&Pattern::Var("a".to_owned()));
                let a = nfa.var_id("a").unwrap();
                let defines = DefineTable::bind(&nfa, vec![]).unwrap();
                let matcher = DefineMatcher::new(&rows, &defines, None);
                assert!(!matcher.matches(a, 1, &[a, a, a]).await.unwrap());
                // A well-formed question on the same matcher still answers normally.
                assert!(matcher.matches(a, 1, &[a]).await.unwrap());
            })
            .await;
    }

    mod wakeup_index {
        use super::*;

        fn pk(i: i64) -> OwnedRow {
            OwnedRow::new(vec![Some(ScalarImpl::Int64(i))])
        }

        fn row(seq: i64, deadline: Deadline) -> BufferedRow {
            BufferedRow {
                seq,
                order_key: Some(ScalarImpl::Int64(0)),
                deadline,
                row: OwnedRow::new(vec![]),
            }
        }

        fn at(d: i64) -> Deadline {
            Deadline::At(ScalarImpl::Int64(d))
        }

        fn run_with(deadlines: &[Deadline]) -> PartitionRun {
            let nfa = Nfa::compile(&Pattern::Var("a".to_owned()));
            let mut run = PartitionRun::new(std::sync::Arc::new(nfa), SkipMode::PastLastRow);
            for (i, d) in deadlines.iter().enumerate() {
                run.push_row(row(i as i64, d.clone()));
            }
            run
        }

        fn sorted(mut v: Vec<OwnedRow>) -> Vec<OwnedRow> {
            v.sort_by(|a, b| a.datum_at(0).default_cmp(&b.datum_at(0)));
            v
        }

        /// A partition is due once the watermark passes its FIRST row's deadline — the strict
        /// `closed_at` boundary — and never before; `Deadline::Never` is never filed.
        #[test]
        fn files_by_first_deadline_and_pops_strictly_before_the_watermark() {
            let mut idx = WakeupIndex::default();
            let mut early = run_with(&[at(5), at(9)]);
            let mut late = run_with(&[at(10)]);
            let mut never = run_with(&[Deadline::Never]);
            idx.sync(&pk(1), &mut early, false);
            idx.sync(&pk(2), &mut late, false);
            idx.sync(&pk(3), &mut never, false);
            assert_eq!(early.indexed_deadline, Some(ScalarImpl::Int64(5)));
            assert_eq!(never.indexed_deadline, None, "Never is not filed");

            // w == 5: the boundary is strict (`deadline < w`), nothing is due yet.
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(5));
            assert!(due.is_empty() && pending.is_empty());
            // w == 6: only the partition whose first deadline is 5.
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(6));
            assert_eq!(due, vec![pk(1)]);
            assert!(pending.is_empty());
            // Popped means unfiled until the caller re-syncs; `late` is still filed.
            let (due, _) = idx.take_due(&ScalarImpl::Int64(6));
            assert!(due.is_empty());
            let (due, _) = idx.take_due(&ScalarImpl::Int64(11));
            assert_eq!(due, vec![pk(2)]);
        }

        /// Consuming the first rows re-files the partition under the new first deadline; an
        /// unchanged first row is a no-op; an emptied buffer unfiles it.
        #[test]
        fn resync_follows_the_first_row() {
            let mut idx = WakeupIndex::default();
            let mut run = run_with(&[at(5), at(9)]);
            idx.sync(&pk(1), &mut run, false);
            // Appending later rows does not move the key.
            run.push_row(row(2, at(12)));
            idx.sync(&pk(1), &mut run, false);
            assert_eq!(run.indexed_deadline, Some(ScalarImpl::Int64(5)));
            // Consuming the head re-keys to 9: not due at 7, due at 10.
            run.rows.remove(0);
            idx.sync(&pk(1), &mut run, false);
            assert_eq!(run.indexed_deadline, Some(ScalarImpl::Int64(9)));
            assert!(idx.take_due(&ScalarImpl::Int64(7)).0.is_empty());
            assert_eq!(idx.take_due(&ScalarImpl::Int64(10)).0, vec![pk(1)]);
            // Empty buffer: unfiled, and `remove` is a clean no-op afterwards.
            run.indexed_deadline = None;
            idx.sync(&pk(1), &mut run, false);
            run.rows.clear();
            idx.sync(&pk(1), &mut run, false);
            assert_eq!(run.indexed_deadline, None);
            assert!(idx.due.is_empty());
            idx.remove(&pk(1), &mut run);
            assert!(idx.due.is_empty() && idx.pending.is_empty());
        }

        /// Pending is filed once per touch-window regardless of how many rows arrive, drained by
        /// the next `take_due` independent of the watermark, and can coexist with being due.
        #[test]
        fn pending_is_filed_once_and_drained_by_the_next_visit() {
            let mut idx = WakeupIndex::default();
            let mut run = run_with(&[Deadline::Never]);
            idx.sync(&pk(1), &mut run, true);
            idx.sync(&pk(1), &mut run, true);
            idx.sync(&pk(1), &mut run, true);
            assert_eq!(idx.pending.len(), 1);
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(0));
            assert!(due.is_empty());
            assert_eq!(pending, vec![pk(1)]);
            assert!(idx.pending.is_empty(), "drained");
            // The caller clears `run.pending` on visit; until then a re-sync must not re-file it.
            idx.sync(&pk(1), &mut run, true);
            assert!(idx.pending.is_empty());
            run.pending = false;
            idx.sync(&pk(1), &mut run, true);
            assert_eq!(idx.pending.len(), 1);

            // Due and pending at once: reported once, as due.
            let mut both = run_with(&[at(1)]);
            idx.sync(&pk(2), &mut both, true);
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(2));
            assert_eq!(due, vec![pk(2)]);
            assert_eq!(pending, vec![pk(1)]);
            assert!(idx.pending.is_empty());
        }

        /// After a burst, a mostly empty pending set gives its allocation back, so the next
        /// watermarks do not pay for the burst's capacity; a full set keeps it.
        #[test]
        fn pending_capacity_is_released_once_the_set_is_sparse() {
            let mut idx = WakeupIndex::default();
            let mut runs: Vec<PartitionRun> =
                (0..1000).map(|_| run_with(&[Deadline::Never])).collect();
            for (i, run) in runs.iter_mut().enumerate() {
                idx.sync(&pk(i as i64), run, true);
            }
            let (_, pending) = idx.take_due(&ScalarImpl::Int64(0));
            assert_eq!(pending.len(), 1000);
            assert!(
                idx.pending.capacity() >= 1000,
                "a full set keeps its capacity"
            );

            runs[0].pending = false;
            idx.sync(&pk(0), &mut runs[0], true);
            let (_, pending) = idx.take_due(&ScalarImpl::Int64(0));
            assert_eq!(pending, vec![pk(0)]);
            assert!(idx.pending.capacity() < 16, "{}", idx.pending.capacity());

            // A steadily small set stays on the `drain` path and keeps its small allocation.
            runs[0].pending = false;
            idx.sync(&pk(0), &mut runs[0], true);
            let small = idx.pending.capacity();
            let (_, pending) = idx.take_due(&ScalarImpl::Int64(0));
            assert_eq!(pending, vec![pk(0)]);
            assert_eq!(idx.pending.capacity(), small);
        }

        /// A due-and-pending partition whose visit ends owing another one (the arm re-syncs with
        /// `pending = true`) is filed for exactly one more visit, not visited twice in the same
        /// pass: the pending copy was removed when the due copy popped.
        #[test]
        fn due_and_pending_visit_owed_again_is_filed_once() {
            let mut idx = WakeupIndex::default();
            let mut run = run_with(&[at(1)]);
            idx.sync(&pk(1), &mut run, true);
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(2));
            assert_eq!((due.len(), pending.len()), (1, 0));
            // The arm's visit: popped, cleared, then re-synced as owed.
            run.indexed_deadline = None;
            run.pending = false;
            idx.sync(&pk(1), &mut run, true);
            assert_eq!(idx.pending.len(), 1);
            assert_eq!(idx.due.len(), 1, "still expired, still filed");
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(2));
            assert_eq!((due, pending), (vec![pk(1)], vec![]));
        }

        /// Removing a partition that is both filed and pending clears both structures.
        #[test]
        fn remove_clears_filed_and_pending() {
            let mut idx = WakeupIndex::default();
            let mut run = run_with(&[at(1)]);
            idx.sync(&pk(1), &mut run, true);
            assert_eq!((idx.due.len(), idx.pending.len()), (1, 1));
            idx.remove(&pk(1), &mut run);
            assert!(idx.due.is_empty() && idx.pending.is_empty());
            assert!(run.indexed_deadline.is_none() && !run.pending);
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(2));
            assert!(due.is_empty() && pending.is_empty());
        }

        /// The size bound: through arrivals, re-keys, emptying and removal the index never holds
        /// more filed keys than there are non-empty partitions, and `check_consistent` accepts
        /// every intermediate state a caller can reach through the public sequence.
        #[test]
        fn index_is_bounded_by_the_partition_map() {
            let mut idx = WakeupIndex::default();
            let mut parts: hashbrown::HashMap<OwnedRow, PartitionRun> = hashbrown::HashMap::new();
            for i in 0..64 {
                let deadlines = [at(i % 7), at(i % 7 + 10)];
                let mut run = run_with(&deadlines);
                idx.sync(&pk(i), &mut run, true);
                parts.insert(pk(i), run);
            }
            idx.check_consistent(&parts).unwrap();
            assert!(idx.due.len() <= parts.len());
            // A visit at 4 pops deadlines 0..=3; emulate the arm: pop, clear, mutate, re-sync.
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(4));
            let mut emptied = Vec::new();
            for (i, key) in due.iter().chain(&pending).enumerate() {
                let run = parts.get_mut(key).unwrap();
                if i < due.len() {
                    run.indexed_deadline = None;
                }
                run.pending = false;
                // Consume the head; empty every third partition entirely.
                run.rows.remove(0);
                if i % 3 == 0 {
                    run.rows.clear();
                }
                if run.rows.is_empty() {
                    idx.remove(key, run);
                    emptied.push(key.clone());
                } else {
                    idx.sync(key, run, i % 5 == 0);
                }
            }
            for key in emptied {
                parts.remove(&key);
            }
            idx.check_consistent(&parts).unwrap();
            let filed: usize = idx.due.values().map(|b| b.len()).sum();
            assert_eq!(
                filed,
                parts.values().filter(|r| !r.rows.is_empty()).count(),
                "every non-empty partition is filed exactly once"
            );
            // An emptied partition kept in the map (the chunk arm's capacity branch) is unfiled
            // and pending, never orphaned.
            let key = parts.keys().next().unwrap().clone();
            let run = parts.get_mut(&key).unwrap();
            run.rows.clear();
            idx.sync(&key, run, true);
            assert!(run.indexed_deadline.is_none() && run.pending);
            idx.check_consistent(&parts).unwrap();
            assert!(idx.pending.contains(&key));
        }

        /// A buffer whose deadlines are out of order is not safe to file under its first row
        /// alone: the partition stays pending through every visit until the rows before the last
        /// out-of-order one are consumed, then returns to deadline-only filing.
        #[test]
        fn out_of_order_deadlines_keep_the_partition_pending() {
            let mut idx = WakeupIndex::default();
            let mut run = run_with(&[at(10), at(5), at(12)]);
            assert!(run.deadlines_inverted());
            idx.sync(&pk(1), &mut run, false);
            assert_eq!(run.indexed_deadline, Some(ScalarImpl::Int64(10)));
            // The second row's window closes at 6, before the filed deadline: visited anyway.
            let (due, pending) = idx.take_due(&ScalarImpl::Int64(6));
            assert!(due.is_empty());
            assert_eq!(pending, vec![pk(1)]);
            // A visit that owes nothing else still leaves it pending.
            run.pending = false;
            idx.sync(&pk(1), &mut run, false);
            assert!(run.pending && idx.pending.contains(&pk(1)));

            // Consuming the head leaves `[5, 12]`, which is in order again.
            let (_, pending) = idx.take_due(&ScalarImpl::Int64(6));
            assert_eq!(pending, vec![pk(1)]);
            run.pending = false;
            run.rows.remove(0);
            assert!(!run.deadlines_inverted());
            idx.sync(&pk(1), &mut run, false);
            assert!(!run.pending && idx.pending.is_empty());
            assert_eq!(run.indexed_deadline, Some(ScalarImpl::Int64(5)));
        }

        /// In-order and equal deadlines are not flagged; a finite deadline after a window that
        /// never closes is; rows lower than an already consumed one are not; and a buffer is in
        /// order again as soon as the rows before the last descent are gone.
        #[test]
        fn deadline_order_tracking() {
            assert!(!run_with(&[at(1), at(1), at(2), Deadline::Never]).deadlines_inverted());
            assert!(run_with(&[Deadline::Never, at(3)]).deadlines_inverted());

            let mut run = run_with(&[at(10)]);
            run.rows.clear();
            run.push_row(row(1, at(5)));
            run.push_row(row(2, at(6)));
            assert!(!run.deadlines_inverted());
            // Below a row that is still buffered: flagged.
            run.push_row(row(3, at(4)));
            assert!(run.deadlines_inverted());

            // `[10, 5, 7]`: only the 5 is a descent, so `[5, 7]` is in order.
            let mut run = run_with(&[at(10), at(5), at(7)]);
            assert!(run.deadlines_inverted());
            run.rows.remove(0);
            assert!(!run.deadlines_inverted());
        }

        /// Against brute force, over random pushes and prefix drains: whenever the buffer is not
        /// flagged it is sorted by deadline, so its first row carries the earliest one.
        #[test]
        fn deadline_order_tracking_matches_brute_force() {
            // A fixed LCG: reproducible, no dependency.
            let mut state = 0x2545_f491_4f6c_dd1d_u64;
            let mut next = |n: u64| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (state >> 33) % n
            };
            let mut run = run_with(&[]);
            let mut seq = 0;
            for _ in 0..20_000 {
                if next(3) < 2 {
                    let deadline = if next(16) == 0 {
                        Deadline::Never
                    } else {
                        at(next(8) as i64)
                    };
                    run.push_row(row(seq, deadline));
                    seq += 1;
                } else {
                    let upto = next(run.rows.len() as u64 + 1) as usize;
                    run.rows.drain(..upto);
                }
                let sorted = run
                    .rows
                    .is_sorted_by(|a, b| !b.deadline.is_before(&a.deadline));
                assert_eq!(
                    run.deadlines_inverted(),
                    !sorted,
                    "deadlines: {:?}",
                    run.rows.iter().map(|r| &r.deadline).collect::<Vec<_>>()
                );
            }
        }

        /// Many partitions sharing one deadline pop as a bucket; re-keying one of them does not
        /// disturb the others.
        #[test]
        fn shared_deadline_bucket() {
            let mut idx = WakeupIndex::default();
            let mut runs: Vec<PartitionRun> = (0..5).map(|_| run_with(&[at(3), at(8)])).collect();
            for (i, run) in runs.iter_mut().enumerate() {
                idx.sync(&pk(i as i64), run, false);
            }
            assert_eq!(idx.due.len(), 1, "one bucket");
            runs[2].rows.remove(0);
            idx.sync(&pk(2), &mut runs[2], false);
            assert_eq!(idx.due.len(), 2);
            let (due, _) = idx.take_due(&ScalarImpl::Int64(4));
            assert_eq!(sorted(due), vec![pk(0), pk(1), pk(3), pk(4)]);
            let (due, _) = idx.take_due(&ScalarImpl::Int64(9));
            assert_eq!(due, vec![pk(2)]);
        }
    }

    /// Executor-level: the watermark arm no longer walks every partition, so the sweep of emptied
    /// entries the full pass performed must be reproduced through the index.
    mod executor_sweep {
        use futures::StreamExt;
        use risingwave_common::array::{Op, StreamChunk};
        use risingwave_common::bitmap::Bitmap;
        use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
        use risingwave_common::hash::VirtualNode;
        use risingwave_common::util::epoch::test_epoch;
        use risingwave_common::util::sort_util::OrderType;
        use risingwave_storage::memory::MemoryStateStore;

        use super::*;
        use crate::common::table::state_table::StateTable;
        use crate::common::table::test_utils::gen_pbtable_with_dist_key;
        use crate::executor::test_utils::{MessageSender, MockSource};
        use crate::executor::{ActorContext, BoxedMessageStream, Execute, Message};
        use crate::task::ActorEvalErrorReport;

        /// Distinct from every other test's table id: the metrics registry is process-global.
        const TABLE_ID: u32 = 27205;

        fn input_types() -> Vec<DataType> {
            vec![DataType::Int64, DataType::Int64, DataType::Int64]
        }

        /// `PARTITION BY $0 ORDER BY $1`, `PATTERN (a b)`, no `DEFINE`, no `WITHIN`: every row
        /// satisfies every variable, so two rows in a partition complete a match at once and
        /// leave the partition empty — the shape that exercises the empty-entry sweep.
        async fn build() -> (MessageSender, BoxedMessageStream, MatchRecognizeMetrics) {
            let input_schema = Schema::new(input_types().into_iter().map(Field::unnamed).collect());
            let output_schema = Schema::new(vec![
                Field::with_name(DataType::Int64, "partition_0"),
                Field::with_name(DataType::Int64, "_match_id"),
            ]);
            let table_columns = (0..4)
                .map(|i| ColumnDesc::unnamed(ColumnId::new(i), DataType::Int64))
                .collect();
            let state_table = StateTable::from_table_catalog(
                &gen_pbtable_with_dist_key(
                    TableId::new(TABLE_ID),
                    table_columns,
                    vec![OrderType::ascending(); 3],
                    vec![1, 2, 0],
                    0,
                    vec![1],
                ),
                MemoryStateStore::new(),
                Some(Bitmap::ones(VirtualNode::COUNT_FOR_TEST).into()),
            )
            .await;
            let ctx = ActorContext::for_test(1);
            let metrics = ctx.streaming_metrics.new_match_recognize_metrics(
                TableId::new(TABLE_ID),
                ctx.id,
                ctx.fragment_id,
            );
            let report = ActorEvalErrorReport {
                actor_context: ctx.clone(),
                identity: Arc::from("test MatchRecognize"),
            };
            let nfa = Nfa::compile(&Pattern::Concat(vec![
                Pattern::Var("a".to_owned()),
                Pattern::Var("b".to_owned()),
            ]));
            let (mut tx, source) = MockSource::channel();
            let source = source.into_executor(input_schema, vec![0, 1]);
            let executor = MatchRecognizeExecutor::new(MatchRecognizeExecutorArgs {
                ctx,
                input: source,
                schema: output_schema,
                chunk_size: 1024,
                partition_key_indices: vec![0],
                order_key_indices: vec![1],
                measures: vec![],
                defines: vec![],
                within: None,
                within_deadline: None,
                nfa,
                skip: SkipMode::PastLastRow,
                eval_error_report: report,
                state_table,
            })
            .unwrap();
            let mut stream = executor.boxed().execute();
            tx.push_barrier(test_epoch(1), false);
            drain_until_barrier(&mut stream, test_epoch(1)).await;
            (tx, stream, metrics)
        }

        async fn drain_until_barrier(stream: &mut BoxedMessageStream, epoch: u64) -> usize {
            let mut emitted = 0;
            while let Some(msg) = stream.next().await {
                match msg.unwrap() {
                    Message::Barrier(b) if b.epoch.curr == epoch => return emitted,
                    Message::Chunk(c) => emitted += c.cardinality(),
                    _ => {}
                }
            }
            panic!("stream ended before barrier {epoch}");
        }

        fn two_rows_per_partition(n: i64) -> StreamChunk {
            let rows: Vec<(Op, OwnedRow)> = (0..n)
                .flat_map(|p| {
                    [0i64, 1].map(|ts| {
                        (
                            Op::Insert,
                            OwnedRow::new(vec![
                                Some(ScalarImpl::Int64(p)),
                                Some(ScalarImpl::Int64(ts)),
                                Some(ScalarImpl::Int64(1)),
                            ]),
                        )
                    })
                })
                .collect();
            StreamChunk::from_rows(&rows, &input_types())
        }

        /// A partition emptied by an arrival (match completed, buffer consumed, capacity below the
        /// drop threshold) stays in the map until a watermark sweeps it. Without `WITHIN` it is
        /// never due, so only the pending mark can bring the sweep to it: this pins that it does.
        #[tokio::test]
        async fn emptied_partitions_are_swept_by_the_next_watermark() {
            let (mut tx, mut stream, metrics) = build().await;
            tx.push_chunk(two_rows_per_partition(3));
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(2), test_epoch(1), false);
            let emitted = drain_until_barrier(&mut stream, test_epoch(2)).await;
            assert_eq!(emitted, 3, "one match per partition");
            assert_eq!(metrics.match_recognize_retained_rows.get(), 0);
            assert_eq!(
                metrics.match_recognize_retained_partitions.get(),
                3,
                "emptied entries below the capacity threshold are kept until a watermark"
            );

            // No row arrives for any of them; the watermark alone must free the entries.
            tx.push_int64_watermark(1, 5);
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(3), test_epoch(2), false);
            drain_until_barrier(&mut stream, test_epoch(3)).await;
            assert_eq!(
                metrics.match_recognize_retained_partitions.get(),
                0,
                "an emptied partition nothing files must still be reachable by the sweep"
            );
        }
    }

    /// The emission gate runs before the deadline prune and its gap check is structural, so a
    /// gap row whose `WITHIN` window has closed but which is still structurally alive holds back
    /// an otherwise final match for one more visit: the prune evicts the row in the same visit,
    /// and the full pass emitted the match at the next watermark. The wakeup index must owe that
    /// visit — re-filed under the surviving row's deadline and not pending, the partition would
    /// otherwise emit only when that deadline passes or a row arrives.
    mod gate_before_prune {
        use futures::StreamExt;
        use risingwave_common::array::{Op, StreamChunk};
        use risingwave_common::bitmap::Bitmap;
        use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
        use risingwave_common::hash::VirtualNode;
        use risingwave_common::util::epoch::test_epoch;
        use risingwave_common::util::sort_util::OrderType;
        use risingwave_expr::expr::test_utils::make_i32_literal;
        use risingwave_expr::expr::{LiteralExpression, build_from_pretty};
        use risingwave_storage::memory::MemoryStateStore;

        use super::*;
        use crate::common::table::state_table::StateTable;
        use crate::common::table::test_utils::gen_pbtable_with_dist_key;
        use crate::executor::test_utils::{MessageSender, MockSource};
        use crate::executor::{ActorContext, BoxedMessageStream, Execute, Message};
        use crate::task::ActorEvalErrorReport;

        /// Distinct from every other test's table id: the metrics registry is process-global.
        const TABLE_ID: u32 = 27210;
        const WITHIN: i64 = 10;

        /// Input: `(partition int8, ts int8, v int4)`; `v` tells `x` (0) from `n` (1).
        fn input_types() -> Vec<DataType> {
            vec![DataType::Int64, DataType::Int64, DataType::Int32]
        }

        /// `DEFINE <symbol> AS <symbol>.v = <v>`.
        pub(super) fn v_equals(symbol: &str, v: i32) -> CompiledDefine {
            let condition = ExprNode {
                function_type: PbExprType::Equal as i32,
                return_type: Some(DataType::Boolean.to_protobuf()),
                rex_node: Some(RexNode::FuncCall(PbFunctionCall {
                    children: vec![input_ref(0), make_i32_literal(v)],
                })),
            };
            let pb = PbMatchRecognizeDefine {
                symbol: symbol.to_owned(),
                condition: Some(condition),
                slots: vec![PbDefineSlot {
                    kind: KIND_SELF,
                    vars: vec![],
                    col_idx: 2,
                    offset: 0,
                }],
            };
            CompiledDefine::from_protobuf(&pb, LogReport).unwrap()
        }

        /// `PARTITION BY $0 ORDER BY $1 ... PATTERN (x n n | n) WITHIN 10`, `DEFINE x AS x.v = 0,
        /// n AS n.v = 1`. `within` is a placeholder literal: the matcher never evaluates it, its
        /// presence only turns on the span check, which reads the cached deadline (`ts + 10`) —
        /// the same expression under test here. No candidate spans more than the bound.
        async fn build() -> (MessageSender, BoxedMessageStream, MatchRecognizeMetrics) {
            let input_schema = Schema::new(input_types().into_iter().map(Field::unnamed).collect());
            let output_schema = Schema::new(vec![
                Field::with_name(DataType::Int64, "partition_0"),
                Field::with_name(DataType::Int64, "_match_id"),
            ]);
            // State table: `seq` then the input columns; key = partition, ts, seq.
            let table_columns = [
                DataType::Int64,
                DataType::Int64,
                DataType::Int64,
                DataType::Int32,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, t)| ColumnDesc::unnamed(ColumnId::new(i as i32), t))
            .collect();
            let state_table = StateTable::from_table_catalog(
                &gen_pbtable_with_dist_key(
                    TableId::new(TABLE_ID),
                    table_columns,
                    vec![OrderType::ascending(); 3],
                    vec![1, 2, 0],
                    0,
                    vec![1],
                ),
                MemoryStateStore::new(),
                Some(Bitmap::ones(VirtualNode::COUNT_FOR_TEST).into()),
            )
            .await;
            let ctx = ActorContext::for_test(1);
            let metrics = ctx.streaming_metrics.new_match_recognize_metrics(
                TableId::new(TABLE_ID),
                ctx.id,
                ctx.fragment_id,
            );
            let report = ActorEvalErrorReport {
                actor_context: ctx.clone(),
                identity: Arc::from("test MatchRecognize"),
            };
            let var = |s: &str| Pattern::Var(s.to_owned());
            let nfa = Nfa::compile(&Pattern::Alt(vec![
                Pattern::Concat(vec![var("x"), var("n"), var("n")]),
                var("n"),
            ]));
            let within = NonStrictExpression::for_test(LiteralExpression::new(
                DataType::Boolean,
                Some(ScalarImpl::Bool(true)),
            ));
            let within_deadline = NonStrictExpression::new_topmost(
                build_from_pretty(format!("(add:int8 $0:int8 {WITHIN}:int8)")),
                DeadlineErrorReport::new(LogReport),
            );
            let (mut tx, source) = MockSource::channel();
            let source = source.into_executor(input_schema, vec![0, 1]);
            let executor = MatchRecognizeExecutor::new(MatchRecognizeExecutorArgs {
                ctx,
                input: source,
                schema: output_schema,
                chunk_size: 1024,
                partition_key_indices: vec![0],
                order_key_indices: vec![1],
                measures: vec![],
                defines: vec![v_equals("x", 0), v_equals("n", 1)],
                within: Some(within),
                within_deadline: Some(within_deadline),
                nfa,
                skip: SkipMode::PastLastRow,
                eval_error_report: report,
                state_table,
            })
            .unwrap();
            let mut stream = executor.boxed().execute();
            tx.push_barrier(test_epoch(1), false);
            drain_until_barrier(&mut stream, test_epoch(1)).await;
            (tx, stream, metrics)
        }

        pub(super) async fn drain_until_barrier(
            stream: &mut BoxedMessageStream,
            epoch: u64,
        ) -> usize {
            let mut emitted = 0;
            while let Some(msg) = stream.next().await {
                match msg.unwrap() {
                    Message::Barrier(b) if b.epoch.curr == epoch => return emitted,
                    Message::Chunk(c) => emitted += c.cardinality(),
                    _ => {}
                }
            }
            panic!("stream ended before barrier {epoch}");
        }

        fn rows(rows: &[(i64, i32)]) -> StreamChunk {
            let rows: Vec<(Op, OwnedRow)> = rows
                .iter()
                .map(|&(ts, v)| {
                    (
                        Op::Insert,
                        OwnedRow::new(vec![
                            Some(ScalarImpl::Int64(0)),
                            Some(ScalarImpl::Int64(ts)),
                            Some(ScalarImpl::Int32(v)),
                        ]),
                    )
                })
                .collect();
            StreamChunk::from_rows(&rows, &input_types())
        }

        /// `x@0 n@9`: the start at `x` has bound `x n` and wants one more `n`, so it is
        /// structurally alive at the boundary and the gate holds the boundary match `n@9` behind
        /// it. Watermark 11 closes `x`'s window (deadline 10): the gate still holds (it ran first),
        /// then the prune evicts `x`. Watermark 12 must emit the match, as the full pass did — not
        /// watermark 20, when `n`'s own window closes.
        #[tokio::test]
        async fn a_match_freed_by_the_prune_is_emitted_at_the_next_watermark() {
            let (mut tx, mut stream, metrics) = build().await;
            tx.push_chunk(rows(&[(0, 0), (9, 1)]));
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(2), test_epoch(1), false);
            let emitted = drain_until_barrier(&mut stream, test_epoch(2)).await;
            assert_eq!(emitted, 0, "`n@9` is held behind the alive start at `x@0`");
            assert_eq!(metrics.match_recognize_retained_rows.get(), 2);

            tx.push_int64_watermark(1, 11);
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(3), test_epoch(2), false);
            let emitted = drain_until_barrier(&mut stream, test_epoch(3)).await;
            assert_eq!(emitted, 0, "the gate ran before the prune evicted `x`");
            assert_eq!(
                metrics.match_recognize_retained_rows.get(),
                1,
                "`x`'s window closed at 11; the prune must have evicted it"
            );

            tx.push_int64_watermark(1, 12);
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(4), test_epoch(3), false);
            let emitted = drain_until_barrier(&mut stream, test_epoch(4)).await;
            assert_eq!(
                emitted, 1,
                "the visit that evicted the gap row owes the next one; nothing holds `n@9` now"
            );
            assert_eq!(metrics.match_recognize_retained_rows.get(), 0);

            tx.push_int64_watermark(1, 20);
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(5), test_epoch(4), false);
            let emitted = drain_until_barrier(&mut stream, test_epoch(5)).await;
            assert_eq!(emitted, 0, "emitted once");
        }
    }

    /// `WITHIN INTERVAL '1 day'` over a `timestamptz` order key is evaluated in the session time
    /// zone, so across a DST transition a later row can get an earlier deadline. A match starting
    /// at the later row must then wait for an alive row before it whose window is still open,
    /// and the wakeup index must not rely on the first row's deadline being the earliest.
    mod deadline_inversion {
        use risingwave_common::array::{Op, StreamChunk};
        use risingwave_common::bitmap::Bitmap;
        use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
        use risingwave_common::hash::VirtualNode;
        use risingwave_common::types::Timestamptz;
        use risingwave_common::util::epoch::test_epoch;
        use risingwave_common::util::sort_util::OrderType;
        use risingwave_expr::expr::{LiteralExpression, build_from_pretty};
        use risingwave_storage::memory::MemoryStateStore;

        use super::gate_before_prune::{drain_until_barrier, v_equals};
        use super::*;
        use crate::common::table::state_table::StateTable;
        use crate::common::table::test_utils::gen_pbtable_with_dist_key;
        use crate::executor::test_utils::{MessageSender, MockSource};
        use crate::executor::{ActorContext, BoxedMessageStream, Execute};
        use crate::task::ActorEvalErrorReport;

        /// Distinct from every other test's table id, and one per test here: the metrics registry
        /// is process-global, and tests sharing an id would read each other's gauges.
        const TABLE_ID: u32 = 27212;

        /// Input: `(partition int8, ts timestamptz, v int4)`; `v` tells `x` (0) from `n` (1).
        fn input_types() -> Vec<DataType> {
            vec![DataType::Int64, DataType::Timestamptz, DataType::Int32]
        }

        fn ts(s: &str) -> ScalarImpl {
            ScalarImpl::Timestamptz(s.parse::<Timestamptz>().unwrap())
        }

        /// `PARTITION BY $0 ORDER BY $1 ... PATTERN (x n n | n) WITHIN INTERVAL '1 day'` with
        /// `TimeZone = 'America/New_York'`, `DEFINE x AS x.v = 0, n AS n.v = 1`. The deadline is
        /// the expression the frontend emits for this clause. `within` is a placeholder literal,
        /// as in `gate_before_prune`.
        async fn build(
            table_id: u32,
        ) -> (MessageSender, BoxedMessageStream, MatchRecognizeMetrics) {
            let input_schema = Schema::new(input_types().into_iter().map(Field::unnamed).collect());
            let output_schema = Schema::new(vec![
                Field::with_name(DataType::Int64, "partition_0"),
                Field::with_name(DataType::Int64, "_match_id"),
            ]);
            // State table: `seq` then the input columns; key = partition, ts, seq.
            let table_columns = [
                DataType::Int64,
                DataType::Int64,
                DataType::Timestamptz,
                DataType::Int32,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, t)| ColumnDesc::unnamed(ColumnId::new(i as i32), t))
            .collect();
            let state_table = StateTable::from_table_catalog(
                &gen_pbtable_with_dist_key(
                    TableId::new(table_id),
                    table_columns,
                    vec![OrderType::ascending(); 3],
                    vec![1, 2, 0],
                    0,
                    vec![1],
                ),
                MemoryStateStore::new(),
                Some(Bitmap::ones(VirtualNode::COUNT_FOR_TEST).into()),
            )
            .await;
            let ctx = ActorContext::for_test(1);
            let metrics = ctx.streaming_metrics.new_match_recognize_metrics(
                TableId::new(table_id),
                ctx.id,
                ctx.fragment_id,
            );
            let report = ActorEvalErrorReport {
                actor_context: ctx.clone(),
                identity: Arc::from("test MatchRecognize"),
            };
            let var = |s: &str| Pattern::Var(s.to_owned());
            let nfa = Nfa::compile(&Pattern::Alt(vec![
                Pattern::Concat(vec![var("x"), var("n"), var("n")]),
                var("n"),
            ]));
            let within = NonStrictExpression::for_test(LiteralExpression::new(
                DataType::Boolean,
                Some(ScalarImpl::Bool(true)),
            ));
            let within_deadline = NonStrictExpression::new_topmost(
                build_from_pretty(
                    "(add_with_time_zone:timestamptz $0:timestamptz 1day:interval \
                     America/New_York:varchar)",
                ),
                DeadlineErrorReport::new(LogReport),
            );
            let (mut tx, source) = MockSource::channel();
            let source = source.into_executor(input_schema, vec![0, 1]);
            let executor = MatchRecognizeExecutor::new(MatchRecognizeExecutorArgs {
                ctx,
                input: source,
                schema: output_schema,
                chunk_size: 1024,
                partition_key_indices: vec![0],
                order_key_indices: vec![1],
                measures: vec![],
                defines: vec![v_equals("x", 0), v_equals("n", 1)],
                within: Some(within),
                within_deadline: Some(within_deadline),
                nfa,
                skip: SkipMode::PastLastRow,
                eval_error_report: report,
                state_table,
            })
            .unwrap();
            let mut stream = executor.boxed().execute();
            tx.push_barrier(test_epoch(1), false);
            drain_until_barrier(&mut stream, test_epoch(1)).await;
            (tx, stream, metrics)
        }

        fn rows(rows: &[(&str, i32)]) -> StreamChunk {
            let rows: Vec<(Op, OwnedRow)> = rows
                .iter()
                .map(|&(t, v)| {
                    (
                        Op::Insert,
                        OwnedRow::new(vec![
                            Some(ScalarImpl::Int64(0)),
                            Some(ts(t)),
                            Some(ScalarImpl::Int32(v)),
                        ]),
                    )
                })
                .collect();
            StreamChunk::from_rows(&rows, &input_types())
        }

        /// New York leaves DST at 06:00Z on 2026-11-01. `x@05:50Z` is 01:50 EDT and its deadline
        /// is 01:50 EST the next day, 06:50Z; `n@06:10Z` is 01:10 EST and its deadline is 06:10Z
        /// the next day — forty minutes BEFORE that of the row ahead of it.
        const X: &str = "2026-11-01 05:50:00Z";
        const N: &str = "2026-11-01 06:10:00Z";

        async fn step(
            tx: &mut MessageSender,
            stream: &mut BoxedMessageStream,
            epoch: u64,
            watermark: Option<&str>,
        ) -> usize {
            if let Some(w) = watermark {
                tx.push_watermark(1, DataType::Timestamptz, ts(w));
            }
            tx.push_barrier_with_prev_epoch_for_test(
                test_epoch(epoch),
                test_epoch(epoch - 1),
                false,
            );
            drain_until_barrier(stream, test_epoch(epoch)).await
        }

        /// `n` is held behind the alive start at `x`. A watermark past `n`'s deadline but not
        /// `x`'s must not emit it: a row inside `x`'s window could still complete `x n n`. Once
        /// `x`'s window closes too, `n` is the batch answer and is emitted.
        #[tokio::test]
        async fn a_match_waits_for_an_earlier_row_whose_window_closes_later() {
            let (mut tx, mut stream, metrics) = build(TABLE_ID).await;
            tx.push_chunk(rows(&[(X, 0), (N, 1)]));
            assert_eq!(step(&mut tx, &mut stream, 2, None).await, 0);

            let emitted = step(&mut tx, &mut stream, 3, Some("2026-11-01 07:00:00Z")).await;
            assert_eq!(emitted, 0, "no window has closed");

            let emitted = step(&mut tx, &mut stream, 4, Some("2026-11-02 06:20:00Z")).await;
            assert_eq!(
                emitted, 0,
                "`n`'s window closed, `x`'s is open until 06:50Z"
            );
            assert_eq!(metrics.match_recognize_retained_rows.get(), 2);

            let emitted = step(&mut tx, &mut stream, 5, Some("2026-11-02 06:51:00Z")).await;
            assert_eq!(emitted, 1, "both windows closed: `n` alone is the match");
            assert_eq!(metrics.match_recognize_retained_rows.get(), 0);
        }

        /// The row the hold above waits for: `n@06:30Z` the next day is past `n`'s deadline but
        /// inside `x`'s, and completes `x n n` — one match over all three rows, as in batch, not
        /// `n` and then `n`.
        #[tokio::test]
        async fn a_row_inside_the_earlier_window_completes_the_leftmost_match() {
            let (mut tx, mut stream, metrics) = build(TABLE_ID + 1).await;
            tx.push_chunk(rows(&[(X, 0), (N, 1)]));
            assert_eq!(step(&mut tx, &mut stream, 2, None).await, 0);
            assert_eq!(
                step(&mut tx, &mut stream, 3, Some("2026-11-02 06:20:00Z")).await,
                0
            );

            tx.push_chunk(rows(&[("2026-11-02 06:30:00Z", 1)]));
            let emitted = step(&mut tx, &mut stream, 4, None).await;
            assert_eq!(emitted, 1, "`x n n`");
            assert_eq!(metrics.match_recognize_retained_rows.get(), 0);

            let emitted = step(&mut tx, &mut stream, 5, Some("2026-11-03 00:00:00Z")).await;
            assert_eq!(emitted, 0, "nothing else to emit");
        }

        /// The other direction inverts too. New York enters DST at 07:00Z on 2026-03-08:
        /// `07:50Z` the day before is 02:50 EST and `08:10Z` is 03:10 EST; a day later 03:10 is
        /// EDT (07:10Z), which is before whatever the nonexistent 02:50 resolves to.
        #[tokio::test]
        async fn spring_forward_also_puts_deadlines_out_of_order() {
            let expr = Some(NonStrictExpression::new_topmost(
                build_from_pretty(
                    "(add_with_time_zone:timestamptz $0:timestamptz 1day:interval \
                     America/New_York:varchar)",
                ),
                DeadlineErrorReport::new(LogReport),
            ));
            let earlier = eval_deadline(&expr, &Some(ts("2026-03-07 07:50:00Z"))).await;
            let later = eval_deadline(&expr, &Some(ts("2026-03-07 08:10:00Z"))).await;
            assert_eq!(later, Deadline::At(ts("2026-03-08 07:10:00Z")));
            assert!(later.is_before(&earlier), "{later:?} vs {earlier:?}");
        }
    }

    /// The per-matcher verdict cache: a path-independent `DEFINE` is evaluated once per row per
    /// matcher and answers every later path from the cache; a path-dependent one is never cached.
    mod verdict_cache {
        use std::sync::atomic::Ordering;

        use super::*;

        /// `DEFINE a AS PREV(a.v) = a.v`: path-independent (a physical `PREV` and the candidate
        /// column) but value-dependent, so a wrong cache would be visible.
        fn prev_eq_self(assign: bool) -> DefineTable {
            let nfa = Nfa::compile(&plus("a"));
            let mut defines =
                DefineTable::bind(&nfa, vec![nav_eq_self("a", nav_slot(KIND_PREV, &[], 1))])
                    .unwrap();
            if assign {
                assert_eq!(defines.assign_verdict_slots(), 1);
            }
            defines
        }

        /// The id of `a` in the single-variable automata these tests bind against.
        const A: VarId = 0;

        async fn verdicts(matcher: &DefineMatcher<'_>, n: usize) -> Vec<bool> {
            let mut out = Vec::new();
            for pos in 0..n {
                // A candidate at `pos` with the match starting at 0: `labels` covers `[0, pos)`.
                let labels = vec![A; pos];
                out.push(matcher.matches(A, pos, &labels).await.unwrap());
            }
            out
        }

        #[tokio::test]
        async fn cached_matcher_agrees_with_uncached_and_evaluates_once_per_row() {
            // PREV(v) = v: NULL at the first row (false), then equal / unequal neighbours.
            let rows = buffered(&[1, 1, 2, 2, 2]);
            let expected = vec![false, true, false, true, true];

            let plain = prev_eq_self(false);
            let m = DefineMatcher::new(&rows, &plain, None);
            for _ in 0..3 {
                assert_eq!(verdicts(&m, rows.len()).await, expected);
            }
            assert_eq!(
                m.verdicts.evaluations.load(Ordering::Relaxed),
                3 * rows.len(),
                "without a slot every call evaluates"
            );

            let cached = prev_eq_self(true);
            let m = DefineMatcher::new(&rows, &cached, None);
            for _ in 0..3 {
                assert_eq!(verdicts(&m, rows.len()).await, expected);
            }
            assert_eq!(
                m.verdicts.evaluations.load(Ordering::Relaxed),
                rows.len(),
                "with a slot each row is evaluated once"
            );
        }

        /// A predicate reading the running label assignment gets no slot: its verdict depends on
        /// the path, and the cache would answer a different path's question.
        #[tokio::test]
        async fn path_dependent_define_is_never_cached() {
            let nfa = Nfa::compile(&plus("a"));
            let mut defines = DefineTable::bind(
                &nfa,
                vec![nav_eq_self("a", nav_slot(KIND_RUNNING_LAST, &["a"], 0))],
            )
            .unwrap();
            assert_eq!(defines.assign_verdict_slots(), 0);
            assert!(defines.get(A).unwrap().verdict_slot.is_none());
            let rows = buffered(&[1, 2, 3]);
            let m = DefineMatcher::new(&rows, &defines, None);
            for _ in 0..2 {
                verdicts(&m, rows.len()).await;
            }
            assert_eq!(
                m.verdicts.evaluations.load(Ordering::Relaxed),
                2 * rows.len()
            );
            assert!(m.verdicts.chunks.is_empty(), "no slots, no allocation");
        }

        /// Through the finder: the cache must not change which matches are found. `(a+ b)` with
        /// `a AS PREV(a.v) = a.v` and `b AS PREV(b.v) = b.v` (the same predicate, so the cache
        /// columns are exercised for two variables) over runs of equal values.
        #[tokio::test]
        async fn finder_output_is_identical_with_the_cache() {
            let nfa = Nfa::compile(&Pattern::Concat(vec![
                plus("a"),
                Pattern::Var("b".to_owned()),
            ]));
            let mk = |assign: bool| {
                let mut defines = DefineTable::bind(
                    &nfa,
                    vec![
                        nav_eq_self("a", nav_slot(KIND_PREV, &[], 1)),
                        nav_eq_self("b", nav_slot(KIND_PREV, &[], 1)),
                    ],
                )
                .unwrap();
                if assign {
                    assert_eq!(defines.assign_verdict_slots(), 2);
                }
                defines
            };
            let vals = [1, 1, 1, 2, 2, 3, 3, 3, 3];
            // `find_all` itself asserts cached == uncached; this pins that the shape produces
            // matches so that assertion is not vacuous, and that pre-assigned slots survive it.
            let plain = find_all(&nfa, &mut mk(false), &vals).await;
            let cached = find_all(&nfa, &mut mk(true), &vals).await;
            assert_eq!(plain, cached);
            assert!(!plain.is_empty(), "the shape must produce matches");
        }

        /// Only the `DEFINE` verdict is cached; the `WITHIN` span test depends on the match start
        /// and must run on every call, cache hit or not.
        #[tokio::test]
        async fn within_is_tested_outside_the_cache() {
            use risingwave_expr::expr::build_from_pretty;
            // Three equal rows, order key = position, every window closing one key later.
            let rows: Vec<BufferedRow> = (0..3)
                .map(|i| BufferedRow {
                    seq: i,
                    order_key: Some(ScalarImpl::Int32(i as i32)),
                    deadline: Deadline::At(ScalarImpl::Int32(i as i32 + 1)),
                    row: OwnedRow::new(vec![Some(ScalarImpl::Int32(1))]),
                })
                .collect();
            let defines = prev_eq_self(true);
            // Only its presence matters to the matcher: the span is read off the cached deadline.
            let within = NonStrictExpression::new_topmost(
                build_from_pretty("(less_than_or_equal:boolean $0:int4 $1:int4)"),
                LogReport,
            );
            let m = DefineMatcher::new(&rows, &defines, Some(&within));
            // Candidate 2 as the second row of a match from 1: predicate true, span [1, 2] fits.
            assert!(m.matches(A, 2, &[A]).await.unwrap());
            // Same candidate as the third row of a match from 0: the predicate verdict comes from
            // the cache, but the span [0, 2] exceeds the bound — the answer must still be false.
            assert!(!m.matches(A, 2, &[A, A]).await.unwrap());
            assert_eq!(
                m.verdicts.evaluations.load(Ordering::Relaxed),
                1,
                "the second call hit the cache for the predicate"
            );
        }

        /// Cells are allocated per visited chunk, not per buffer: a matcher over a long buffer
        /// whose walk touches one row allocates one chunk.
        #[tokio::test]
        async fn cells_are_allocated_per_visited_chunk() {
            let vals: Vec<i32> = vec![1; 5 * VERDICT_CHUNK_ROWS];
            let rows = buffered(&vals);
            let defines = prev_eq_self(true);
            let m = DefineMatcher::new(&rows, &defines, None);
            assert_eq!(m.verdicts.allocated_chunks(), 0);
            let last = rows.len() - 1;
            assert!(m.matches(A, last, &vec![A; last]).await.unwrap());
            assert_eq!(
                m.verdicts.allocated_chunks(),
                1,
                "one chunk for one visited row"
            );
            assert!(m.matches(A, 0, &[]).await.is_ok());
            assert_eq!(m.verdicts.allocated_chunks(), 2);
        }
    }

    /// A partition whose every visit spends the whole scan budget and moves nothing — the stuck
    /// shape the design doc describes — counts one stuck visit per watermark visit; the arrival
    /// that first exhausted the budget does not (it fed rows, which is progress).
    mod stuck_visits {
        use futures::StreamExt;
        use risingwave_common::array::{Op, StreamChunk};
        use risingwave_common::bitmap::Bitmap;
        use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
        use risingwave_common::hash::VirtualNode;
        use risingwave_common::util::epoch::test_epoch;
        use risingwave_common::util::sort_util::OrderType;
        use risingwave_storage::memory::MemoryStateStore;

        use super::*;
        use crate::common::table::state_table::StateTable;
        use crate::common::table::test_utils::gen_pbtable_with_dist_key;
        use crate::executor::test_utils::{MessageSender, MockSource};
        use crate::executor::{ActorContext, BoxedMessageStream, Execute, Message};
        use crate::task::ActorEvalErrorReport;

        /// Distinct from every other test's table id: the metrics registry is process-global.
        const TABLE_ID: u32 = 27259;
        /// `(a? × OPTIONALS b)`: without the failure memo, one start explores every subset of the
        /// optionals — `2^OPTIONALS` paths, past the `2^20` budget before it finishes.
        const OPTIONALS: usize = 20;
        const ROWS: i64 = 26;

        /// Input: `(partition int8, ts int8, v int4)`; `v` is the row's position.
        fn input_types() -> Vec<DataType> {
            vec![DataType::Int64, DataType::Int64, DataType::Int32]
        }

        /// `DEFINE b AS FIRST(a.v) = b.v`: a running-navigation slot, so the walk's failure memo
        /// is off (path-dependent verdicts), and over rows whose `v` is their position it never
        /// holds — every path ends in a failed `b`. `a` has no DEFINE.
        fn b_define() -> CompiledDefine {
            let pb = PbMatchRecognizeDefine {
                symbol: "b".to_owned(),
                condition: Some(nav_eq_self_condition()),
                slots: vec![
                    PbDefineSlot {
                        kind: KIND_RUNNING_FIRST,
                        vars: vec!["a".to_owned()],
                        col_idx: 2,
                        offset: 0,
                    },
                    PbDefineSlot {
                        kind: KIND_SELF,
                        vars: vec![],
                        col_idx: 2,
                        offset: 0,
                    },
                ],
            };
            CompiledDefine::from_protobuf(&pb, LogReport).unwrap()
        }

        async fn build() -> (MessageSender, BoxedMessageStream, MatchRecognizeMetrics) {
            let input_schema = Schema::new(input_types().into_iter().map(Field::unnamed).collect());
            let output_schema = Schema::new(vec![
                Field::with_name(DataType::Int64, "partition_0"),
                Field::with_name(DataType::Int64, "_match_id"),
            ]);
            // State table: `seq` then the input columns; key = partition, ts, seq.
            let table_columns = [
                DataType::Int64,
                DataType::Int64,
                DataType::Int64,
                DataType::Int32,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, t)| ColumnDesc::unnamed(ColumnId::new(i as i32), t))
            .collect();
            let state_table = StateTable::from_table_catalog(
                &gen_pbtable_with_dist_key(
                    TableId::new(TABLE_ID),
                    table_columns,
                    vec![OrderType::ascending(); 3],
                    vec![1, 2, 0],
                    0,
                    vec![1],
                ),
                MemoryStateStore::new(),
                Some(Bitmap::ones(VirtualNode::COUNT_FOR_TEST).into()),
            )
            .await;
            let ctx = ActorContext::for_test(1);
            let metrics = ctx.streaming_metrics.new_match_recognize_metrics(
                TableId::new(TABLE_ID),
                ctx.id,
                ctx.fragment_id,
            );
            let report = ActorEvalErrorReport {
                actor_context: ctx.clone(),
                identity: Arc::from("test MatchRecognize"),
            };
            let mut parts: Vec<Pattern> = (0..OPTIONALS)
                .map(|_| {
                    Pattern::Quantified(
                        Box::new(Pattern::Var("a".to_owned())),
                        Quantifier::Question,
                        false,
                    )
                })
                .collect();
            parts.push(Pattern::Var("b".to_owned()));
            let nfa = Nfa::compile(&Pattern::Concat(parts));
            let (mut tx, source) = MockSource::channel();
            let source = source.into_executor(input_schema, vec![0, 1]);
            let executor = MatchRecognizeExecutor::new(MatchRecognizeExecutorArgs {
                ctx,
                input: source,
                schema: output_schema,
                chunk_size: 1024,
                partition_key_indices: vec![0],
                order_key_indices: vec![1],
                measures: vec![],
                defines: vec![b_define()],
                within: None,
                within_deadline: None,
                nfa,
                skip: SkipMode::PastLastRow,
                eval_error_report: report,
                state_table,
            })
            .unwrap();
            let mut stream = executor.boxed().execute();
            tx.push_barrier(test_epoch(1), false);
            drain_until_barrier(&mut stream, test_epoch(1)).await;
            (tx, stream, metrics)
        }

        async fn drain_until_barrier(stream: &mut BoxedMessageStream, epoch: u64) {
            while let Some(msg) = stream.next().await {
                if let Message::Barrier(b) = msg.unwrap()
                    && b.epoch.curr == epoch
                {
                    return;
                }
            }
            panic!("stream ended before barrier {epoch}");
        }

        fn rows_chunk() -> StreamChunk {
            let rows: Vec<(Op, OwnedRow)> = (0..ROWS)
                .map(|i| {
                    (
                        Op::Insert,
                        OwnedRow::new(vec![
                            Some(ScalarImpl::Int64(0)),
                            Some(ScalarImpl::Int64(i)),
                            Some(ScalarImpl::Int32(i as i32)),
                        ]),
                    )
                })
                .collect();
            StreamChunk::from_rows(&rows, &input_types())
        }

        /// The generic line and the stuck line share one rate-limited log slot, so a pass that
        /// reported a stuck visit must not also send the generic one.
        #[test]
        fn a_pass_reports_the_generic_exhaustion_only_when_no_visit_was_stuck() {
            let sent = |exhausted, reported_stuck| {
                let report = CollectReport::default();
                report_scan_budget_unless_stuck(&report, exhausted, reported_stuck);
                report.messages().len()
            };
            assert_eq!(sent(false, false), 0, "nothing exhausted, nothing to say");
            assert_eq!(
                sent(true, false),
                1,
                "exhausted with progress: the generic line"
            );
            assert_eq!(
                sent(true, true),
                0,
                "the stuck line already covers the pass"
            );
        }

        #[tokio::test]
        async fn a_stuck_partition_counts_once_per_visit() {
            let (mut tx, mut stream, metrics) = build().await;
            let exhausted_before = metrics.match_recognize_scan_budget_exhausted_count.get();
            let stuck_before = metrics.match_recognize_stuck_visit_count.get();

            tx.push_chunk(rows_chunk());
            tx.push_barrier_with_prev_epoch_for_test(test_epoch(2), test_epoch(1), false);
            drain_until_barrier(&mut stream, test_epoch(2)).await;
            assert!(
                metrics.match_recognize_scan_budget_exhausted_count.get() > exhausted_before,
                "setup: the arrival must exhaust the budget"
            );
            assert_eq!(
                metrics.match_recognize_stuck_visit_count.get(),
                stuck_before,
                "an arrival feeds rows: progress by definition, never a stuck visit"
            );

            // Each watermark visit refreshes under a fresh budget, exhausts it at the same start,
            // and leaves every cursor where it was: one stuck visit per watermark.
            for (visit, epoch) in [(1u64, 3u64), (2, 4)] {
                tx.push_int64_watermark(1, ROWS + visit as i64);
                tx.push_barrier_with_prev_epoch_for_test(
                    test_epoch(epoch),
                    test_epoch(epoch - 1),
                    false,
                );
                drain_until_barrier(&mut stream, test_epoch(epoch)).await;
                assert_eq!(
                    metrics.match_recognize_stuck_visit_count.get(),
                    stuck_before + visit,
                    "after watermark visit {visit}"
                );
            }
        }
    }
}
