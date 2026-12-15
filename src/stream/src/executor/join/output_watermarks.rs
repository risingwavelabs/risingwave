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

use crate::executor::Watermark;

/// Decides which of the watermarks that the conditions of a join give are emitted.
///
/// Several conditions can give a watermark to the same output column. Each of them holds, so the
/// column gets the largest, and its watermark never goes down.
pub struct OutputWatermarks {
    /// The output columns on which to emit watermarks, as the plan lists them. `None` for plans
    /// created before the list, which emit on every column that a condition gives a watermark to.
    columns: Option<HashSet<usize>>,
    /// The last watermark emitted on each output column. Kept across vnode updates, because it still
    /// holds for later output.
    last: HashMap<usize, Watermark>,
}

impl OutputWatermarks {
    pub fn new(columns: Option<HashSet<usize>>) -> Self {
        Self {
            columns,
            last: HashMap::new(),
        }
    }

    /// Keeps the watermarks to emit.
    pub fn retain(&mut self, watermarks: &mut Vec<Watermark>) {
        watermarks.retain(|watermark| {
            if let Some(columns) = &self.columns
                && !columns.contains(&watermark.col_idx)
            {
                return false;
            }
            if self
                .last
                .get(&watermark.col_idx)
                .is_some_and(|last| watermark < last)
            {
                return false;
            }
            self.last.insert(watermark.col_idx, watermark.clone());
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::types::{DataType, ScalarImpl};

    use super::*;

    #[test]
    fn test_output_watermarks() {
        let retain = |output: &mut OutputWatermarks, watermarks: &[(usize, i64)]| {
            let mut watermarks = watermarks
                .iter()
                .map(|&(col, val)| Watermark::new(col, DataType::Int64, ScalarImpl::Int64(val)))
                .collect();
            output.retain(&mut watermarks);
            watermarks
                .into_iter()
                .map(|watermark| (watermark.col_idx, watermark.val.into_int64()))
                .collect::<Vec<_>>()
        };

        // Two conditions give column 0 a watermark, and one of them lags behind.
        let mut output = OutputWatermarks::new(None);
        assert_eq!(retain(&mut output, &[(0, 10), (0, 5)]), [(0, 10)]);
        assert_eq!(retain(&mut output, &[(0, 7), (1, 3)]), [(1, 3)]);
        assert_eq!(retain(&mut output, &[(0, 10), (0, 12)]), [(0, 10), (0, 12)]);

        let mut output = OutputWatermarks::new(Some(HashSet::from([0])));
        assert_eq!(retain(&mut output, &[(0, 10), (1, 10)]), [(0, 10)]);
    }
}
