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

use risingwave_common::catalog::TableId;
use risingwave_pb::hummock::LevelType;

use crate::compact_task::CompactTask;
use crate::sstable_info::SstableInfo;

pub fn compact_task_output_to_string(compact_task: &CompactTask) -> String {
    use std::fmt::Write;

    let mut s = String::default();
    writeln!(
        s,
        "Compaction task id: {:?}, group-id: {:?}, type: {:?}, target level: {:?}, target sub level: {:?} target_file_size: {:?}, splits: {:?}, status: {:?}",
        compact_task.task_id,
        compact_task.compaction_group_id,
        compact_task.task_type,
        compact_task.target_level,
        compact_task.target_sub_level_id,
        compact_task.target_file_size,
        compact_task.splits.len(),
        compact_task.task_status
    )
    .unwrap();
    s.push_str("Output: \n");
    for sst in &compact_task.sorted_output_ssts {
        append_sstable_info_to_string(&mut s, sst);
    }
    s
}

pub fn compact_task_to_string(compact_task: &CompactTask) -> String {
    use std::fmt::Write;

    let mut s = String::new();
    writeln!(
        s,
        "Compaction task id: {:?}, group-id: {:?}, type: {:?}, target level: {:?}, target sub level: {:?} target_file_size: {:?}, splits: {:?}",
        compact_task.task_id,
        compact_task.compaction_group_id,
        compact_task.task_type,
        compact_task.target_level,
        compact_task.target_sub_level_id,
        compact_task.target_file_size,
        compact_task.splits.len(),
    )
    .unwrap();
    s.push_str("Input: \n");
    let mut input_sst_table_ids: HashSet<TableId> = HashSet::new();
    let mut dropped_only_sst_count = 0;
    for level_entry in &compact_task.input_ssts {
        let tables: Vec<String> = level_entry
            .table_infos
            .iter()
            .map(|table| {
                if table.table_ids.is_empty() {
                    dropped_only_sst_count += 1;
                } else {
                    input_sst_table_ids.extend(table.table_ids.iter().copied());
                }
                if let Some(stale_ratio) =
                    (table.stale_key_count * 100).checked_div(table.total_key_count)
                {
                    format!(
                        "[id: {}, obj_id: {} object_size {}KB sst_size {}KB stale_ratio {}]",
                        table.sst_id,
                        table.object_id,
                        table.file_size / 1024,
                        table.sst_size / 1024,
                        stale_ratio,
                    )
                } else {
                    format!(
                        "[id: {}, obj_id: {} object_size {}KB sst_size {}KB]",
                        table.sst_id,
                        table.object_id,
                        table.file_size / 1024,
                        table.sst_size / 1024,
                    )
                }
            })
            .collect();
        writeln!(s, "Level {:?} {:?} ", level_entry.level_idx, tables).unwrap();
    }
    if !compact_task.table_vnode_partition.is_empty() {
        writeln!(s, "Table vnode partition info:").unwrap();
        compact_task
            .table_vnode_partition
            .iter()
            .filter(|t| input_sst_table_ids.contains(t.0))
            .for_each(|(tid, partition)| {
                writeln!(s, " [{:?}, {:?}]", tid, partition).unwrap();
            });
    }

    if dropped_only_sst_count > 0 {
        writeln!(
            s,
            "Dropped-only input SST count: {:?} ",
            dropped_only_sst_count
        )
        .unwrap();
    }
    s
}

pub fn append_sstable_info_to_string(s: &mut String, sstable_info: &SstableInfo) {
    use std::fmt::Write;

    let key_range = &sstable_info.key_range;
    let left_str = if key_range.left.is_empty() {
        "-inf".to_owned()
    } else {
        hex::encode(&key_range.left)
    };
    let right_str = if key_range.right.is_empty() {
        "+inf".to_owned()
    } else {
        hex::encode(&key_range.right)
    };

    let stale_ratio = (sstable_info.stale_key_count * 100)
        .checked_div(sstable_info.total_key_count)
        .unwrap_or(0);
    writeln!(
        s,
        "SstableInfo: object id={}, SST id={}, KeyRange=[{:?},{:?}], table_ids: {:?}, object_size={}KB, sst_size={}KB stale_ratio={}%, filter_type {:?}, filter_layout {:?}",
        sstable_info.object_id,
        sstable_info.sst_id,
        left_str,
        right_str,
        sstable_info.table_ids,
        sstable_info.file_size / 1024,
        sstable_info.sst_size / 1024,
        stale_ratio,
        sstable_info.filter_type,
        sstable_info.filter_layout,
    )
    .unwrap();
}

pub fn statistics_compact_task(task: &CompactTask) -> CompactTaskStatistics {
    let mut total_key_count = 0;
    let mut total_file_count: u64 = 0;
    let mut total_file_size = 0;
    let mut total_uncompressed_file_size = 0;

    for sst in task.read_input_ssts() {
        total_file_count += 1;
        total_file_size += sst.file_size;
        total_uncompressed_file_size += sst.uncompressed_file_size;
        total_key_count += sst.total_key_count;
    }

    CompactTaskStatistics {
        total_file_count,
        total_key_count,
        total_file_size,
        total_uncompressed_file_size,
    }
}

#[derive(Debug)]
pub struct CompactTaskStatistics {
    pub total_file_count: u64,
    pub total_key_count: u64,
    pub total_file_size: u64,
    pub total_uncompressed_file_size: u64,
}

#[derive(Default)]
struct InputMetadataEstimate {
    active_streams: u64,
    active_read_bytes: u64,
    max_encoded_ratio: u64,
}

fn estimate_input_metadata(task: &CompactTask) -> InputMetadataEstimate {
    let mut estimate = InputMetadataEstimate::default();
    for level in &task.input_ssts {
        let mut inputs = 0;
        let mut sum = 0_u64;
        let mut largest = 0;
        for sst in level.read_sstable_infos() {
            let cost = sst.metadata_cost();
            inputs += 1;
            sum = sum.saturating_add(cost.read_memory_bytes);
            largest = largest.max(cost.read_memory_bytes);
            if sst.file_size != 0 {
                let ratio = (u128::from(cost.encoded_bytes) * 100 / u128::from(sst.file_size))
                    .min(100) as u64;
                estimate.max_encoded_ratio = estimate.max_encoded_ratio.max(ratio);
            }
        }
        if level.level_type == LevelType::Nonoverlapping {
            // Each concat iterator drops its old SST before opening the next.
            estimate.active_streams += u64::from(largest > 0);
            estimate.active_read_bytes = estimate.active_read_bytes.saturating_add(largest);
        } else {
            estimate.active_streams += inputs;
            estimate.active_read_bytes = estimate.active_read_bytes.saturating_add(sum);
        }
    }
    estimate
}

/// Additional metadata memory needed before fast compaction pins every input.
/// With no task admission reservation, the caller must cover all input metadata.
pub fn estimate_additional_raw_copy_metadata(task: &CompactTask, admitted_splits: usize) -> u64 {
    let all_read_bytes = task
        .read_input_ssts()
        .map(|sst| sst.raw_copy_metadata_memory())
        .fold(0_u64, u64::saturating_add);
    if admitted_splits == 0 {
        return all_read_bytes;
    }
    let estimate = estimate_input_metadata(task);
    all_read_bytes.saturating_sub(
        estimate
            .active_read_bytes
            .saturating_mul(admitted_splits as u64),
    )
}

pub fn estimate_memory_for_compact_task(
    task: &CompactTask,
    block_size: u64,
    recv_buffer_size: u64,
    sst_capacity: u64,
) -> u64 {
    let estimate = estimate_input_metadata(task);
    let stream_bytes = block_size.saturating_add(recv_buffer_size);

    // Keep the output budget proportional to the total physical metadata, even
    // when only one input partition is decoded at a time.
    let output_metadata_bytes =
        (u128::from(sst_capacity) * u128::from(estimate.max_encoded_ratio) / 100) as u64;
    stream_bytes
        .saturating_mul(estimate.active_streams)
        .saturating_add(estimate.active_read_bytes)
        .saturating_add(output_metadata_bytes)
        .saturating_add(sst_capacity)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level::InputLevel;
    use crate::sstable_info::{SstableInfo, SstableInfoInner, SstableMetadataEstimate};

    #[test]
    fn test_metadata_budget_uses_active_streams_and_encoded_output_ratio() {
        let sst = |encoded_bytes, read_memory_bytes| -> SstableInfo {
            SstableInfoInner {
                file_size: 1_000,
                meta_offset: 990,
                table_ids: vec![1.into()],
                metadata_estimate: Some(SstableMetadataEstimate {
                    encoded_bytes,
                    read_memory_bytes,
                }),
                ..Default::default()
            }
            .into()
        };
        let task = CompactTask {
            input_ssts: vec![
                InputLevel {
                    level_type: LevelType::Nonoverlapping,
                    table_infos: vec![sst(100, 1_800), sst(200, 2_400)],
                    ..Default::default()
                },
                InputLevel {
                    level_type: LevelType::Overlapping,
                    table_infos: vec![sst(30, 100), sst(40, 200)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            estimate_memory_for_compact_task(&task, 50, 150, 1_000),
            4_500
        );
        assert_eq!(estimate_additional_raw_copy_metadata(&task, 0), 4_500);
        assert_eq!(estimate_additional_raw_copy_metadata(&task, 1), 1_800);
        assert_eq!(estimate_additional_raw_copy_metadata(&task, 2), 0);
    }

    #[test]
    fn test_legacy_admission_and_raw_preflight_use_different_costs() {
        let sst = |tail_bytes: u64| -> SstableInfo {
            SstableInfoInner {
                file_size: 1_000,
                meta_offset: 1_000 - tail_bytes,
                table_ids: vec![1.into()],
                ..Default::default()
            }
            .into()
        };
        let task = CompactTask {
            input_ssts: vec![
                InputLevel {
                    level_type: LevelType::Nonoverlapping,
                    table_infos: vec![sst(100), sst(200)],
                    ..Default::default()
                },
                InputLevel {
                    level_type: LevelType::Overlapping,
                    table_infos: vec![sst(25), sst(50)],
                    ..Default::default()
                },
                InputLevel {
                    level_type: LevelType::Nonoverlapping,
                    table_infos: vec![sst(0)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        // Three stream buffers, 275 bytes of active tails, and 20% output metadata.
        assert_eq!(
            estimate_memory_for_compact_task(&task, 50, 150, 1_000),
            2_075
        );
        // Raw preflight covers all four tails with decode headroom and credits
        // only the actual ordinary metadata allowance for each admitted split.
        assert_eq!(estimate_additional_raw_copy_metadata(&task, 0), 3_548);
        assert_eq!(estimate_additional_raw_copy_metadata(&task, 1), 3_273);
        assert_eq!(estimate_additional_raw_copy_metadata(&task, 2), 2_998);
    }
}
