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

use std::collections::BTreeMap;

use itertools::Itertools;
use risingwave_pb::plan_common::JoinType;

use super::index_delta_join_rule::to_arrangement;
use crate::catalog::index_catalog::IndexType;
use crate::catalog::table_catalog::TableType;
use crate::expr::ExprType;
use crate::optimizer::delta_join_solver::{
    DeltaJoinSolver, JoinEdge, JoinTable, LookupPathWithEdges, StreamStrategy,
};
use crate::optimizer::plan_node::generic::{self, GenericPlanRef, PhysicalPlanRef};
use crate::optimizer::plan_node::stream::StreamPlanNodeMetadata;
use crate::optimizer::plan_node::{
    BackfillType, MultiwayDeltaJoinLookup, MultiwayDeltaJoinPath, PlanTreeNodeBinary,
    PlanTreeNodeUnary, Stream, StreamMultiwayDeltaJoin, StreamPlanRef as PlanRef, StreamTableScan,
};
use crate::optimizer::property::Distribution;
use crate::optimizer::rule::{BoxedRule, Rule};
use crate::utils::Condition;

/// Rewrites a tree of three or more inner equi-joins over table scans into a
/// [`StreamMultiwayDeltaJoin`], which joins the inputs by looking up their indexes without keeping
/// any join state.
///
/// The rule applies when:
///
/// * Every join in the tree is an inner join with only null-unsafe equal conditions. Filters of
///   `IS NOT NULL` on join keys, which the optimizer derives from the join conditions, are allowed,
///   because a lookup never matches a null join key.
/// * The equal conditions can be reduced to a tree of join edges, so that every lookup joins with
///   exactly one join input that has already been joined. Conditions implied by others through
///   transitivity are dropped. Join graphs that are still cyclic are left to the two-way
///   [`super::IndexDeltaJoinRule`].
/// * Every join input can be looked up by each of its join keys, see [`to_arrangement`].
/// * The output of the join tree is hash distributed or not distributed in a known way. The output
///   of the delta join keeps the hash distribution, so the plan above it does not change.
pub struct MultiwayIndexDeltaJoinRule {}

/// An equal condition between two columns, as `(join input, column of the join input)`.
type EqCond = ((usize, usize), (usize, usize));

/// Join edges between pairs of join inputs `(a, b)` with `a < b`, with the join keys of `a` and `b`.
type JoinEdges = BTreeMap<(usize, usize), (Vec<usize>, Vec<usize>)>;

/// A tree of inner equi-joins, flattened into its join inputs.
struct FlattenedJoin {
    /// The join inputs, from left to right.
    inputs: Vec<StreamTableScan>,
    /// Every output column, as `(join input, column of the join input)`.
    columns: Vec<(usize, usize)>,
    /// The equal conditions.
    eq_conds: Vec<EqCond>,
    /// The columns filtered by `IS NOT NULL`, as `(join input, column of the join input)`.
    not_null: Vec<(usize, usize)>,
}

/// A scan of a join input from a table that can be looked up by `key`.
struct Arrangement {
    input: usize,
    scan: StreamTableScan,
    /// The distribution key of the table, as column indices of the join input.
    key: Vec<usize>,
}

impl Rule<Stream> for MultiwayIndexDeltaJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        plan.as_stream_hash_join()?;
        let flattened = flatten(plan.clone())?;
        if flattened.inputs.len() < 3 {
            return None;
        }
        // The lookups do not pass on watermarks, and the operators on top rely on them.
        if !plan.watermark_columns().is_empty() {
            return None;
        }
        // Only snapshot backfill tracks the upstream epoch of the changes, see [`IndexDeltaJoinRule`].
        if flattened
            .inputs
            .iter()
            .any(|scan| scan.backfill_type() != BackfillType::SnapshotBackfill)
        {
            return None;
        }
        let stream_key = plan.stream_key()?.to_vec();
        let dist_key = match plan.distribution() {
            Distribution::HashShard(dist_key) => Some(dist_key.clone()),
            Distribution::SomeShard => None,
            _ => return None,
        };
        build_multiway_delta_join(flattened, stream_key, dist_key)
    }
}

impl MultiwayIndexDeltaJoinRule {
    pub fn create() -> BoxedRule<Stream> {
        Box::new(Self {})
    }
}

fn strip_exchange(mut plan: PlanRef) -> PlanRef {
    while let Some(exchange) = plan.as_stream_exchange() {
        plan = exchange.input();
    }
    plan
}

/// Returns a scan of the primary table with all its indexes, if `scan` reads an index table.
///
/// The streaming index selection may have replaced the scan of a join input with the scan of the
/// index distributed by the join key. Delta join may need other indexes of the same table, for
/// example when the table is joined on two different keys, so we go back to the primary table.
fn primary_table_scan(scan: &StreamTableScan) -> Option<StreamTableScan> {
    let core = scan.core();
    let index_table = &core.table_catalog;
    if index_table.table_type != TableType::Index || !core.predicate.always_true() {
        return None;
    }
    let session = scan.ctx().session_ctx().clone();
    let reader = session.env().catalog_reader().read_guard();
    let schema = reader
        .get_schema_by_id(index_table.database_id, index_table.schema_id)
        .ok()?;
    let index = schema
        .iter_index()
        .find(|index| index.index_table().id == index_table.id)?;
    let IndexType::Table(table_index) = &index.index_type else {
        return None;
    };
    let secondary_to_primary_mapping = table_index.secondary_to_primary_mapping();
    let output_col_idx = core
        .output_col_idx
        .iter()
        .map(|i| secondary_to_primary_mapping.get(i).copied())
        .collect::<Option<Vec<_>>>()?;
    let table_indexes = schema
        .get_created_indexes_by_table_id(index.primary_table.id)
        .into_iter()
        .filter_map(|index| match &index.index_type {
            IndexType::Table(table_index) => Some(table_index.clone()),
            IndexType::Vector(_) => None,
        })
        .collect();
    let primary_core = generic::TableScan::new(
        output_col_idx,
        index.primary_table.clone(),
        table_indexes,
        vec![],
        core.ctx.clone(),
        Condition::true_cond(),
        core.as_of.clone(),
        Some(index.primary_table.stream_key()),
    );
    Some(StreamTableScan::new_with_backfill_type(
        primary_core,
        scan.backfill_type(),
    ))
}

fn flatten(plan: PlanRef) -> Option<FlattenedJoin> {
    let plan = strip_exchange(plan);
    if let Some(scan) = plan.as_stream_table_scan() {
        let scan = primary_table_scan(scan).unwrap_or_else(|| scan.clone());
        return Some(FlattenedJoin {
            inputs: vec![scan.clone()],
            columns: (0..scan.schema().len()).map(|col| (0, col)).collect(),
            eq_conds: vec![],
            not_null: vec![],
        });
    }

    if let Some(filter) = plan.as_stream_filter() {
        let not_null = filter
            .predicate()
            .conjunctions
            .iter()
            .map(|conj| {
                let func_call = conj.as_function_call()?;
                if func_call.func_type() != ExprType::IsNotNull {
                    return None;
                }
                let [input] = func_call.inputs() else {
                    return None;
                };
                input.as_input_ref().map(|input_ref| input_ref.index())
            })
            .collect::<Option<Vec<_>>>()?;
        let mut flattened = flatten(filter.input())?;
        flattened
            .not_null
            .extend(not_null.into_iter().map(|col| flattened.columns[col]));
        return Some(flattened);
    }

    let join = plan.as_stream_hash_join()?;
    let predicate = join.eq_join_predicate();
    if join.join_type() != JoinType::Inner
        || predicate.has_non_eq()
        || predicate
            .null_safes()
            .into_iter()
            .any(|null_safe| null_safe)
    {
        return None;
    }

    let left = flatten(join.left())?;
    let right = flatten(join.right())?;
    let offset = left.inputs.len();
    let shift = |(input, col): (usize, usize)| (input + offset, col);

    let concat_columns = left
        .columns
        .iter()
        .copied()
        .chain(right.columns.iter().copied().map(shift))
        .collect_vec();
    let mut eq_conds = left.eq_conds;
    eq_conds.extend(
        right
            .eq_conds
            .into_iter()
            .map(|(l, r)| (shift(l), shift(r))),
    );
    for (l, r) in predicate.eq_indexes() {
        eq_conds.push((concat_columns[l], concat_columns[left.columns.len() + r]));
    }
    let columns = join
        .output_indices()
        .iter()
        .map(|&i| concat_columns[i])
        .collect();

    let mut not_null = left.not_null;
    not_null.extend(right.not_null.into_iter().map(shift));
    let mut inputs = left.inputs;
    inputs.extend(right.inputs);
    Some(FlattenedJoin {
        inputs,
        columns,
        eq_conds,
        not_null,
    })
}

/// Reduces the equal conditions to a tree of join edges between the join inputs.
///
/// The equal conditions divide the columns into classes of columns that are equal to each other.
/// The conditions of a class are equivalent to any set of conditions connecting all columns of the
/// class, so conditions implied by transitivity can be dropped. For each class, we connect its
/// columns one by one: to a column of a join input that already has an edge with the new one, or
/// otherwise to any column of a join input that is not yet connected with the new one. Returns
/// `None` if the conditions can not form a tree, for example `a.x = b.x and b.y = c.y and c.z =
/// a.z`, or if a class has two columns of the same join input.
///
/// Returns the edges as a map from `(a, b)` with `a < b` to the join keys of `a` and `b`.
fn join_edges(input_num: usize, eq_conds: &[EqCond]) -> Option<JoinEdges> {
    // Group the columns into classes of equal columns, in the order they appear.
    let mut classes: Vec<Vec<(usize, usize)>> = vec![];
    for &(l, r) in eq_conds {
        let l_class = classes.iter().position(|c| c.contains(&l));
        let r_class = classes.iter().position(|c| c.contains(&r));
        match (l_class, r_class) {
            (Some(i), Some(j)) if i == j => {}
            (Some(i), Some(j)) => {
                let (i, j) = (i.min(j), i.max(j));
                let merged = classes.remove(j);
                classes[i].extend(merged);
            }
            (Some(i), None) => classes[i].push(r),
            (None, Some(j)) => classes[j].push(l),
            (None, None) => classes.push(vec![l, r]),
        }
    }

    let mut edges = JoinEdges::new();
    // The connected component of each join input, through the edges added so far.
    let mut component = (0..input_num).collect_vec();
    for class in classes {
        if !class.iter().map(|(input, _)| input).all_unique() {
            // A condition on the columns of one join input can not be looked up.
            return None;
        }
        let mut connected = vec![class[0]];
        for &(input, col) in &class[1..] {
            let with_edge = connected
                .iter()
                .find(|(other, _)| edges.contains_key(&(input.min(*other), input.max(*other))));
            let target = with_edge.or_else(|| {
                connected
                    .iter()
                    .find(|(other, _)| component[*other] != component[input])
            });
            let &(other, other_col) = target?;
            let (a, a_col, b, b_col) = if input < other {
                (input, col, other, other_col)
            } else {
                (other, other_col, input, col)
            };
            let (a_key, b_key) = edges.entry((a, b)).or_default();
            a_key.push(a_col);
            b_key.push(b_col);
            let (from, to) = (component[input], component[other]);
            if from != to {
                for c in &mut component {
                    if *c == from {
                        *c = to;
                    }
                }
            }
            connected.push((input, col));
        }
    }
    // The join graph is a tree only if it is connected, which also makes every join input
    // reachable for the solver.
    if edges.len() != input_num - 1 || !component.iter().all_equal() {
        return None;
    }
    Some(edges)
}

/// Finds a table with the rows of `scan` that can be looked up by `key`, in any order of its columns.
/// Returns the scan of the table, and the key in the order of its distribution key.
fn find_arrangement(
    scan: &StreamTableScan,
    key: &[usize],
) -> Option<(StreamTableScan, Vec<usize>)> {
    let core = scan.core();
    let key_in_order_of = |dist_key: &[usize], column_in_table: &dyn Fn(usize) -> Option<usize>| {
        dist_key
            .iter()
            .map(|dist_column| {
                key.iter()
                    .copied()
                    .find(|&i| column_in_table(core.output_col_idx[i]) == Some(*dist_column))
            })
            .collect::<Option<Vec<_>>>()
            .filter(|ordered_key| ordered_key.len() == key.len())
    };
    let in_table = key_in_order_of(&core.table_catalog.distribution_key, &Some);
    let in_indexes = core.table_indexes.iter().map(|index| {
        key_in_order_of(&index.index_table.distribution_key, &|column| {
            index.primary_to_secondary_mapping().get(&column).copied()
        })
    });
    std::iter::once(in_table)
        .chain(in_indexes)
        .flatten()
        .find_map(|key| Some((to_arrangement(scan, &key)?, key)))
}

/// Returns the index of the arrangement of a join input with the join key. Adds it if there is none yet.
fn arrangement_with_key(
    arrangements: &mut Vec<Arrangement>,
    inputs: &[StreamTableScan],
    input: usize,
    join_key: &[usize],
) -> Option<usize> {
    let (scan, key) = find_arrangement(&inputs[input], join_key)?;
    let existing = arrangements
        .iter()
        .position(|a| a.input == input && a.key == key);
    Some(existing.unwrap_or_else(|| {
        arrangements.push(Arrangement { input, scan, key });
        arrangements.len() - 1
    }))
}

fn build_multiway_delta_join(
    flattened: FlattenedJoin,
    stream_key: Vec<usize>,
    dist_key: Option<Vec<usize>>,
) -> Option<PlanRef> {
    let FlattenedJoin {
        inputs,
        columns,
        eq_conds,
        not_null,
    } = flattened;
    let input_num = inputs.len();

    // `IS NOT NULL` filters can be dropped only on join keys, which never match a null.
    if !not_null
        .iter()
        .all(|col| eq_conds.iter().any(|(l, r)| l == col || r == col))
    {
        return None;
    }

    let edges = join_edges(input_num, &eq_conds)?
        .into_iter()
        .map(|((a, b), (a_key, b_key))| JoinEdge {
            left: JoinTable(a),
            right: JoinTable(b),
            left_join_key: a_key,
            right_join_key: b_key,
        })
        .collect_vec();
    // The path of the leftmost input is emitted first. It reads the snapshot, and it does not wait for the
    // changes of the other inputs.
    let solver = DeltaJoinSolver::new(
        StreamStrategy::RightThisEpoch,
        edges,
        (0..input_num).map(JoinTable).collect(),
    );
    let solved: Vec<LookupPathWithEdges> = solver.solve_with_edges().ok()?;

    let input_widths = inputs.iter().map(|s| s.schema().len()).collect_vec();
    let mut arrangements = vec![];
    let mut paths = Vec::with_capacity(input_num);
    // Emit the path looking up only previous epochs first, so that each path produces the changes
    // from the result of the paths emitted before it.
    for solved_path in solved.iter().rev() {
        let stream_input = solved_path.stream.0;
        // The rows come in the order in which the first lookup needs them.
        let stream_arrangement = arrangement_with_key(
            &mut arrangements,
            &inputs,
            stream_input,
            &solved_path.edges[0].left_join_key,
        )?;
        // The offset of each join input in the rows joined on this path.
        let mut offsets = BTreeMap::new();
        offsets.insert(stream_input, 0);
        let mut width = input_widths[stream_input];

        let mut lookups = Vec::with_capacity(solved_path.edges.len());
        for edge in &solved_path.edges {
            let (joined, looked_up) = (edge.left.0, edge.right.0);
            let arrangement =
                arrangement_with_key(&mut arrangements, &inputs, looked_up, &edge.right_join_key)?;
            let arrange_key = arrangements[arrangement].key.clone();
            let stream_key = arrange_key
                .iter()
                .map(|column| {
                    let i = edge.right_join_key.iter().position(|c| c == column);
                    offsets[&joined] + edge.left_join_key[i.expect("should be in the join key")]
                })
                .collect_vec();
            lookups.push(MultiwayDeltaJoinLookup {
                arrangement,
                stream_key,
                arrange_key,
                use_current_epoch: looked_up < stream_input,
            });
            offsets.insert(looked_up, width);
            width += input_widths[looked_up];
        }
        paths.push(MultiwayDeltaJoinPath {
            stream_arrangement,
            lookups,
        });
    }

    let input_offsets = input_widths
        .iter()
        .scan(0, |offset, width| {
            let current = *offset;
            *offset += width;
            Some(current)
        })
        .collect_vec();
    let global = |(input, col): (usize, usize)| input_offsets[input] + col;
    let output_indices = columns.into_iter().map(global).collect();
    let eq_conds = eq_conds
        .into_iter()
        .map(|(l, r)| (global(l), global(r)))
        .collect();

    let (arrangement_inputs, arrangement_scans) = arrangements
        .into_iter()
        .map(|a| (a.input, PlanRef::from(a.scan)))
        .unzip();
    let join = StreamMultiwayDeltaJoin::new(
        arrangement_scans,
        arrangement_inputs,
        paths,
        eq_conds,
        output_indices,
        stream_key,
        dist_key,
    )
    .ok()?;
    Some(join.into())
}
