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

use itertools::Itertools;
use risingwave_common::util::functional::SameOrElseExt;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::plan_common::JoinType;

use super::stream::prelude::*;
use super::{EqJoinPredicate, StreamPlanRef as PlanRef, generic};
use crate::optimizer::plan_node::generic::GenericPlanNode;
use crate::optimizer::property::{Distribution, WatermarkColumns};
use crate::utils::ColIndexMappingRewriteExt;

pub struct StreamJoinCommon;

impl StreamJoinCommon {
    pub(super) fn get_dist_key_in_join_key(
        left_dk_indices: &[usize],
        right_dk_indices: &[usize],
        eq_join_predicate: &EqJoinPredicate,
    ) -> Vec<usize> {
        let left_jk_indices = eq_join_predicate.left_eq_indexes();
        let right_jk_indices = &eq_join_predicate.right_eq_indexes();
        assert_eq!(left_jk_indices.len(), right_jk_indices.len());
        let mut dk_indices_in_jk = vec![];
        for (l_dk_idx, r_dk_idx) in left_dk_indices.iter().zip_eq_fast(right_dk_indices.iter()) {
            for dk_idx_in_jk in left_jk_indices.iter().positions(|idx| idx == l_dk_idx) {
                if right_jk_indices[dk_idx_in_jk] == *r_dk_idx {
                    dk_indices_in_jk.push(dk_idx_in_jk);
                    break;
                }
            }
        }
        assert_eq!(dk_indices_in_jk.len(), left_dk_indices.len());
        dk_indices_in_jk
    }

    pub(super) fn derive_dist(
        left: &Distribution,
        right: &Distribution,
        logical: &generic::Join<impl GenericPlanRef>,
    ) -> Distribution {
        match (left, right) {
            (Distribution::Single, Distribution::Single) => Distribution::Single,
            (Distribution::HashShard(_), Distribution::HashShard(_)) => {
                // we can not derive the hash distribution from the side where outer join can
                // generate a NULL row
                match logical.join_type {
                    JoinType::Unspecified => {
                        unreachable!()
                    }
                    JoinType::FullOuter => Distribution::SomeShard,
                    JoinType::Inner
                    | JoinType::LeftOuter
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::AsofInner
                    | JoinType::AsofLeftOuter => {
                        let l2o = logical
                            .l2i_col_mapping()
                            .composite(&logical.i2o_col_mapping());
                        l2o.rewrite_provided_distribution(left)
                    }
                    JoinType::RightSemi | JoinType::RightAnti | JoinType::RightOuter => {
                        let r2o = logical
                            .r2i_col_mapping()
                            .composite(&logical.i2o_col_mapping());
                        r2o.rewrite_provided_distribution(right)
                    }
                }
            }
            (_, _) => unreachable!(
                "suspicious distribution: left: {:?}, right: {:?}",
                left, right
            ),
        }
    }
}

/// Derives the output watermark columns of a join from its conditions.
///
/// A condition between two columns that both carry a watermark gives the output the smaller of the
/// two: an equal key on both columns, an inequality only on that of its larger side, because a new
/// row of the larger side may match an old row of the smaller one. The side that the join pads with
/// NULL gets none, because no watermark closes NULL.
pub(super) struct JoinWatermarkDeriver<'a> {
    core: &'a generic::Join<PlanRef>,
    /// On the internal columns of the join.
    watermark_columns: WatermarkColumns,
}

impl<'a> JoinWatermarkDeriver<'a> {
    pub(super) fn new(core: &'a generic::Join<PlanRef>) -> Self {
        Self {
            core,
            watermark_columns: WatermarkColumns::new(),
        }
    }

    /// Returns whether both columns of the key carry a watermark.
    pub(super) fn add_equal_key(&mut self, left_idx: usize, right_idx: usize) -> bool {
        let (Some(left_group), Some(right_group)) = (
            self.core.left.watermark_columns().get_group(left_idx),
            self.core.right.watermark_columns().get_group(right_idx),
        ) else {
            return false;
        };
        for internal in [self.left_internal(left_idx), self.right_internal(right_idx)]
            .into_iter()
            .flatten()
        {
            let group =
                left_group.same_or_else(right_group, || self.core.ctx().next_watermark_group_id());
            self.watermark_columns.insert(internal, group);
        }
        true
    }

    /// Returns whether the inequality gives a watermark to a column that has none yet.
    pub(super) fn add_inequality(
        &mut self,
        left_idx: usize,
        right_idx: usize,
        left_is_larger: bool,
    ) -> bool {
        if !self.core.left.watermark_columns().contains(left_idx)
            || !self.core.right.watermark_columns().contains(right_idx)
        {
            return false;
        }
        let larger = if left_is_larger {
            self.left_internal(left_idx)
        } else {
            self.right_internal(right_idx)
        };
        if let Some(internal) = larger
            && !self.watermark_columns.contains(internal)
        {
            let group = self.core.ctx().next_watermark_group_id();
            self.watermark_columns.insert(internal, group);
            true
        } else {
            false
        }
    }

    pub(super) fn finish(self) -> WatermarkColumns {
        self.watermark_columns
            .map_clone(&self.core.i2o_col_mapping())
    }

    /// The internal index of a left input column. `None` if the join pads the left side with NULL or
    /// does not output it.
    fn left_internal(&self, idx: usize) -> Option<usize> {
        match self.core.join_type {
            JoinType::RightOuter | JoinType::FullOuter => None,
            _ => self.core.l2i_col_mapping().try_map(idx),
        }
    }

    fn right_internal(&self, idx: usize) -> Option<usize> {
        match self.core.join_type {
            JoinType::LeftOuter | JoinType::FullOuter | JoinType::AsofLeftOuter => None,
            _ => self.core.r2i_col_mapping().try_map(idx),
        }
    }
}
