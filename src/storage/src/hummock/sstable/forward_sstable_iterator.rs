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

#[cfg(test)]
mod tests {
    use std::collections::Bound;
    use std::sync::Arc;

    use bytes::Bytes;
    use foyer::Hint;
    use itertools::Itertools;
    use rand::prelude::*;
    use rand::rng as thread_rng;
    use risingwave_common::catalog::TableId;
    use risingwave_common::hash::VirtualNode;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_hummock_sdk::EpochWithGap;
    use risingwave_hummock_sdk::key::{FullKey, TableKey, UserKey};
    use risingwave_hummock_sdk::sstable_info::{SstableInfo, SstableInfoInner};

    use crate::assert_bytes_eq;
    use crate::hummock::iterator::HummockIterator;
    use crate::hummock::iterator::test_utils::mock_sstable_store;
    use crate::hummock::test_utils::{
        TEST_KEYS_COUNT, default_builder_opt_for_test, gen_default_test_sstable,
        gen_test_sstable_info, gen_test_sstable_with_table_ids, test_key_of, test_value_of,
    };
    use crate::hummock::{
        CachePolicy, HummockValue, SstableIterator, SstableIteratorReadOptions,
        SstableIteratorType, SstableStoreRef, TableHolder,
    };
    use crate::monitor::StoreLocalStatistic;

    async fn inner_test_forward_iterator(
        sstable_store: SstableStoreRef,
        handle: TableHolder,
        sstable_info: SstableInfo,
    ) {
        // We should have at least 10 blocks, so that sstable iterator test could cover more code
        // path.
        let mut sstable_iter = SstableIterator::create(
            handle,
            sstable_store,
            Arc::new(SstableIteratorReadOptions::default()),
            &sstable_info,
        );
        let mut cnt = 0;
        sstable_iter.rewind().await.unwrap();

        while sstable_iter.is_valid() {
            let key = sstable_iter.key();
            let value = sstable_iter.value();
            assert_eq!(key, test_key_of(cnt).to_ref());
            assert_bytes_eq!(value.into_user_value().unwrap(), test_value_of(cnt));
            cnt += 1;
            sstable_iter.next().await.unwrap();
        }

        assert_eq!(cnt, TEST_KEYS_COUNT);
    }

    #[tokio::test]
    async fn test_table_iterator() {
        // Build remote sstable
        let sstable_store = mock_sstable_store().await;
        let (sstable, sstable_info) =
            gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                .await;
        // We should have at least 10 blocks, so that sstable iterator test could cover more code
        // path.
        assert!(sstable.meta.block_metas.len() > 10);

        inner_test_forward_iterator(sstable_store.clone(), sstable, sstable_info).await;
    }

    #[tokio::test]
    async fn test_table_seek() {
        let sstable_store = mock_sstable_store().await;
        let (sstable, sstable_info) =
            gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                .await;
        // We should have at least 10 blocks, so that sstable iterator test could cover more code
        // path.
        assert!(sstable.meta.block_metas.len() > 10);
        let mut sstable_iter = SstableIterator::create(
            sstable,
            sstable_store,
            Arc::new(SstableIteratorReadOptions::default()),
            &sstable_info,
        );
        let mut all_key_to_test = (0..TEST_KEYS_COUNT).collect_vec();
        let mut rng = thread_rng();
        all_key_to_test.shuffle(&mut rng);

        // We seek and access all the keys in random order
        for i in all_key_to_test {
            sstable_iter.seek(test_key_of(i).to_ref()).await.unwrap();
            // sstable_iter.next().await.unwrap();
            let key = sstable_iter.key();
            assert_eq!(key, test_key_of(i).to_ref());
        }

        // Seek to key #500 and start iterating.
        sstable_iter.seek(test_key_of(500).to_ref()).await.unwrap();
        for i in 500..TEST_KEYS_COUNT {
            let key = sstable_iter.key();
            assert_eq!(key, test_key_of(i).to_ref());
            sstable_iter.next().await.unwrap();
        }
        assert!(!sstable_iter.is_valid());

        // Seek to < first key
        let smallest_key = FullKey::for_test(
            TableId::default(),
            [
                VirtualNode::ZERO.to_be_bytes().as_slice(),
                format!("key_aaaa_{:05}", 0).as_bytes(),
            ]
            .concat(),
            test_epoch(233),
        );
        sstable_iter.seek(smallest_key.to_ref()).await.unwrap();
        let key = sstable_iter.key();
        assert_eq!(key, test_key_of(0).to_ref());

        // Seek to > last key
        let largest_key = FullKey::for_test(
            TableId::default(),
            [
                VirtualNode::ZERO.to_be_bytes().as_slice(),
                format!("key_zzzz_{:05}", 0).as_bytes(),
            ]
            .concat(),
            test_epoch(233),
        );
        sstable_iter.seek(largest_key.to_ref()).await.unwrap();
        assert!(!sstable_iter.is_valid());

        // Seek to non-existing key
        for idx in 1..TEST_KEYS_COUNT {
            // Seek to the previous key of each existing key. e.g.,
            // Our key space is `key_test_00000`, `key_test_00002`, `key_test_00004`, ...
            // And we seek to `key_test_00001` (will produce `key_test_00002`), `key_test_00003`
            // (will produce `key_test_00004`).
            sstable_iter
                .seek(
                    FullKey::for_test(
                        TableId::default(),
                        [
                            VirtualNode::ZERO.to_be_bytes().as_slice(),
                            format!("key_test_{:05}", idx * 2 - 1).as_bytes(),
                        ]
                        .concat(),
                        0,
                    )
                    .to_ref(),
                )
                .await
                .unwrap();

            let key = sstable_iter.key();
            assert_eq!(key, test_key_of(idx).to_ref());
            sstable_iter.next().await.unwrap();
        }
        assert!(!sstable_iter.is_valid());
    }

    #[tokio::test]
    async fn test_prefetch_table_read() {
        let sstable_store = mock_sstable_store().await;
        // when upload data is successful, but upload meta is fail and delete is fail
        let kv_iter =
            (0..TEST_KEYS_COUNT).map(|i| (test_key_of(i), HummockValue::put(test_value_of(i))));
        let sst_info = gen_test_sstable_info(
            default_builder_opt_for_test(),
            0,
            kv_iter,
            sstable_store.clone(),
        )
        .await;

        let end_key = test_key_of(TEST_KEYS_COUNT);
        let uk = UserKey::new(
            end_key.user_key.table_id,
            TableKey(Bytes::from(end_key.user_key.table_key.0)),
        );
        let options = Arc::new(SstableIteratorReadOptions {
            cache_policy: CachePolicy::Fill(Hint::Normal),
            read_table_id: None,
            scan_end_user_key: Some(Bound::Included(uk.clone())),
            prefetch: true,
            ..Default::default()
        });
        let mut stats = StoreLocalStatistic::default();
        let mut sstable_iter = SstableIterator::create(
            sstable_store.sstable(&sst_info, &mut stats).await.unwrap(),
            sstable_store.clone(),
            options.clone(),
            &sst_info,
        );
        let mut cnt = 1000;
        sstable_iter.seek(test_key_of(cnt).to_ref()).await.unwrap();
        while sstable_iter.is_valid() {
            let key = sstable_iter.key();
            let value = sstable_iter.value();
            assert_eq!(
                key,
                test_key_of(cnt).to_ref(),
                "fail at {}, get key :{:?}",
                cnt,
                String::from_utf8(key.user_key.table_key.key_part().to_vec()).unwrap()
            );
            assert_bytes_eq!(value.into_user_value().unwrap(), test_value_of(cnt));
            cnt += 1;
            sstable_iter.next().await.unwrap();
        }
        assert_eq!(cnt, TEST_KEYS_COUNT);
        let mut sstable_iter = SstableIterator::create(
            sstable_store.sstable(&sst_info, &mut stats).await.unwrap(),
            sstable_store,
            options.clone(),
            &sst_info,
        );

        // Cache hits produce a singleton prefetch stream. Seeking past its end must
        // fetch the requested block instead of repeatedly polling the exhausted stream.
        let mut first_block = None;
        for idx in [1000, TEST_KEYS_COUNT / 2, TEST_KEYS_COUNT - 1] {
            sstable_iter.seek(test_key_of(idx).to_ref()).await.unwrap();
            assert!(sstable_iter.is_valid());
            assert_eq!(sstable_iter.key(), test_key_of(idx).to_ref());
            let block = sstable_iter.value_meta().block_id.unwrap();
            if let Some(first) = first_block {
                assert!(block > first + 1);
            } else {
                first_block = Some(block);
            }
            assert_bytes_eq!(
                sstable_iter.value().into_user_value().unwrap(),
                test_value_of(idx)
            );
        }

        let mut cnt = 1000;
        sstable_iter.seek(test_key_of(cnt).to_ref()).await.unwrap();
        while sstable_iter.is_valid() {
            let key = sstable_iter.key();
            let value = sstable_iter.value();
            assert_eq!(key, test_key_of(cnt).to_ref());
            assert_bytes_eq!(value.into_user_value().unwrap(), test_value_of(cnt));
            cnt += 1;
            sstable_iter.next().await.unwrap();
        }
        assert_eq!(cnt, TEST_KEYS_COUNT);
    }

    #[tokio::test]
    async fn test_prefetch_seek_preserves_remaining_blocks() {
        let sstable_store = mock_sstable_store().await;
        let mut builder_options = default_builder_opt_for_test();
        builder_options.block_capacity = 128;
        let info = gen_test_sstable_info(
            builder_options,
            0,
            (0..64).map(|i| (test_key_of(i), HummockValue::put(test_value_of(i)))),
            sstable_store.clone(),
        )
        .await;
        let sstable = sstable_store
            .sstable(&info, &mut StoreLocalStatistic::default())
            .await
            .unwrap();
        assert!(sstable.meta.block_metas.len() > 16);
        let mut iter = SstableIterator::new(
            sstable.clone(),
            sstable_store.clone(),
            Arc::new(SstableIteratorReadOptions {
                prefetch: true,
                cache_policy: CachePolicy::Disable,
                ..Default::default()
            }),
            &info,
        );
        let mut reference = SstableIterator::new(
            sstable.clone(),
            sstable_store.clone(),
            Arc::new(SstableIteratorReadOptions {
                prefetch: false,
                cache_policy: CachePolicy::Disable,
                ..Default::default()
            }),
            &info,
        );
        let last = sstable.meta.block_metas.len() - 1;
        // Initial prefetch, forward skip, backward seek, reuse, final-block fallback,
        // rewind after exhaustion, and reread of an already consumed block.
        for (idx, prefetches, gets) in [
            (0, 1, 0),
            (2, 1, 0),
            (1, 1, 1),
            (3, 1, 1),
            (last, 1, 2),
            (0, 2, 2),
            (0, 2, 3),
        ] {
            let key = FullKey::decode(&sstable.meta.block_metas[idx].smallest_key);
            iter.seek(key).await.unwrap();
            reference.seek(key).await.unwrap();
            assert_eq!(iter.key(), reference.key(), "block {idx}");
            assert_bytes_eq!(
                iter.value().into_user_value().unwrap(),
                reference.value().into_user_value().unwrap()
            );
            let mut stats = StoreLocalStatistic::default();
            iter.collect_local_statistic(&mut stats);
            assert_eq!(stats.cache_data_prefetch_count, prefetches, "block {idx}");
            assert_eq!(stats.cache_data_block_total, gets, "block {idx}");
            stats.discard();
            if idx == last {
                assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
            } else {
                assert!(sstable_store.get_prefetch_memory_usage() > 0);
            }
        }
        drop(iter);
        assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
    }

    #[tokio::test]
    async fn test_scan_end_with_prefetch_on_or_off() {
        let sstable_store = mock_sstable_store().await;
        let mut builder_options = default_builder_opt_for_test();
        builder_options.block_capacity = 128;

        let test_user_key = |table_id, idx| {
            UserKey::new(
                TableId::new(table_id),
                TableKey(Bytes::from(
                    [
                        VirtualNode::ZERO.to_be_bytes().as_slice(),
                        format!("key_{idx:05}").as_bytes(),
                    ]
                    .concat(),
                )),
            )
        };
        let test_key = |table_id, idx| FullKey {
            user_key: test_user_key(table_id, idx),
            epoch_with_gap: EpochWithGap::new_from_epoch(test_epoch(1)),
        };
        let kv_pairs = (1..=3).flat_map(|table_id| {
            (0..8).map(move |idx| {
                (
                    test_key(table_id, idx),
                    HummockValue::put(Bytes::from(test_value_of(idx))),
                )
            })
        });
        let (sstable, sstable_info) = gen_test_sstable_with_table_ids(
            builder_options,
            10,
            kv_pairs,
            sstable_store.clone(),
            vec![1, 2, 3],
        )
        .await;

        let table_2_block_start = sstable
            .meta
            .block_metas
            .partition_point(|block_meta| block_meta.table_id() < TableId::new(2));
        let table_3_block_start = sstable
            .meta
            .block_metas
            .partition_point(|block_meta| block_meta.table_id() < TableId::new(3));
        assert!(table_2_block_start + 2 < table_3_block_start);

        let table_3_start = UserKey::new(TableId::new(3), TableKey(Bytes::from_static(b"")));
        for (case, prefetch) in [("prefetch off", false), ("prefetch on", true)] {
            let options = Arc::new(SstableIteratorReadOptions {
                cache_policy: CachePolicy::Disable,
                read_table_id: None,
                scan_end_user_key: Some(Bound::Excluded(table_3_start.clone())),
                prefetch,
                ..Default::default()
            });
            let mut sstable_iter = SstableIterator::create(
                sstable.clone(),
                sstable_store.clone(),
                options,
                &sstable_info,
            );

            assert_eq!(sstable_iter.blocks.end, table_3_block_start);
            sstable_iter.seek(test_key(2, 0).to_ref()).await.unwrap();
            let mut key_count = 0;
            while sstable_iter.is_valid() {
                assert_eq!(
                    sstable_iter.key().user_key.table_id,
                    TableId::new(2),
                    "{case}"
                );
                key_count += 1;
                sstable_iter.next().await.unwrap();
            }
            assert_eq!(key_count, 8, "{case}");

            let mut stats = StoreLocalStatistic::default();
            sstable_iter.collect_local_statistic(&mut stats);
            assert_eq!(
                stats.cache_data_block_total + stats.cache_data_prefetch_block_count,
                (table_3_block_start - table_2_block_start) as u64,
                "{case}"
            );
            if prefetch {
                assert!(stats.cache_data_prefetch_block_count > 0, "{case}");
            } else {
                assert_eq!(stats.cache_data_prefetch_block_count, 0, "{case}");
            }
        }

        let options = Arc::new(SstableIteratorReadOptions {
            cache_policy: CachePolicy::Disable,
            read_table_id: Some(TableId::new(2)),
            scan_end_user_key: None,
            prefetch: false,
            ..Default::default()
        });
        let mut sstable_iter = SstableIterator::create(
            sstable.clone(),
            sstable_store.clone(),
            options,
            &sstable_info,
        );
        assert_eq!(sstable_iter.blocks.start, table_2_block_start);
        assert_eq!(sstable_iter.blocks.end, table_3_block_start);
        sstable_iter.rewind().await.unwrap();
        assert!(sstable_iter.is_valid());
        while sstable_iter.is_valid() {
            assert_eq!(sstable_iter.key().user_key.table_id, TableId::new(2));
            sstable_iter.next().await.unwrap();
        }

        for missing_table_id in [0, 4] {
            let options = Arc::new(SstableIteratorReadOptions {
                read_table_id: Some(TableId::new(missing_table_id)),
                ..Default::default()
            });
            let mut sstable_iter = SstableIterator::create(
                sstable.clone(),
                sstable_store.clone(),
                options,
                &sstable_info,
            );
            sstable_iter.rewind().await.unwrap();
            for table_id in 1..=3 {
                for idx in 0..8 {
                    assert!(sstable_iter.is_valid());
                    assert_eq!(sstable_iter.key(), test_key(table_id, idx).to_ref());
                    sstable_iter.next().await.unwrap();
                }
            }
            assert!(!sstable_iter.is_valid());
        }

        let mut table_2_sstable_info = sstable_info.get_inner();
        table_2_sstable_info.table_ids = vec![TableId::new(2)];
        let table_2_sstable_info = SstableInfo::from(table_2_sstable_info);
        let table_2_start: UserKey<Bytes> =
            FullKey::decode(&sstable.meta.block_metas[table_2_block_start].smallest_key)
                .user_key
                .copy_into();
        let options = Arc::new(SstableIteratorReadOptions {
            cache_policy: CachePolicy::Disable,
            read_table_id: None,
            scan_end_user_key: Some(Bound::Excluded(table_2_start)),
            prefetch: false,
            ..Default::default()
        });
        let mut sstable_iter =
            SstableIterator::create(sstable, sstable_store, options, &table_2_sstable_info);

        assert_eq!(sstable_iter.blocks.start, sstable_iter.blocks.end);
        sstable_iter.seek(test_key(2, 0).to_ref()).await.unwrap();
        assert!(!sstable_iter.is_valid());
        let mut stats = StoreLocalStatistic::default();
        sstable_iter.collect_local_statistic(&mut stats);
        assert_eq!(stats.cache_data_block_total, 0);
        assert_eq!(stats.cache_data_prefetch_block_count, 0);
    }

    #[tokio::test]
    async fn test_read_table_id_range() {
        {
            let sstable_store = mock_sstable_store().await;
            let (sstable, sstable_info) =
                gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                    .await;
            let mut sstable_iter = SstableIterator::create(
                sstable,
                sstable_store.clone(),
                Arc::new(SstableIteratorReadOptions::default()),
                &sstable_info,
            );
            sstable_iter.rewind().await.unwrap();
            assert!(sstable_iter.is_valid());
            assert_eq!(sstable_iter.key(), test_key_of(0).to_ref());
        }

        {
            let sstable_store = mock_sstable_store().await;
            // test key_range right
            let k1 = {
                let mut table_key = VirtualNode::ZERO.to_be_bytes().to_vec();
                table_key.extend_from_slice(format!("key_test_{:05}", 1).as_bytes());
                let uk = UserKey::for_test(TableId::from(1), table_key);
                FullKey {
                    user_key: uk,
                    epoch_with_gap: EpochWithGap::new_from_epoch(test_epoch(1)),
                }
            };

            let k2 = {
                let mut table_key = VirtualNode::ZERO.to_be_bytes().to_vec();
                table_key.extend_from_slice(format!("key_test_{:05}", 2).as_bytes());
                let uk = UserKey::for_test(TableId::from(2), table_key);
                FullKey {
                    user_key: uk,
                    epoch_with_gap: EpochWithGap::new_from_epoch(test_epoch(1)),
                }
            };

            let k3 = {
                let mut table_key = VirtualNode::ZERO.to_be_bytes().to_vec();
                table_key.extend_from_slice(format!("key_test_{:05}", 3).as_bytes());
                let uk = UserKey::for_test(TableId::from(3), table_key);
                FullKey {
                    user_key: uk,
                    epoch_with_gap: EpochWithGap::new_from_epoch(test_epoch(1)),
                }
            };

            {
                let kv_pairs = vec![
                    (k1.clone(), HummockValue::put(test_value_of(1))),
                    (k2.clone(), HummockValue::put(test_value_of(2))),
                    (k3.clone(), HummockValue::put(test_value_of(3))),
                ];

                let (sstable, sstable_info) = gen_test_sstable_with_table_ids(
                    default_builder_opt_for_test(),
                    10,
                    kv_pairs.into_iter(),
                    sstable_store.clone(),
                    vec![1, 2, 3],
                )
                .await;
                let mut sstable_iter = SstableIterator::create(
                    sstable,
                    sstable_store.clone(),
                    Arc::new(SstableIteratorReadOptions::default()),
                    &SstableInfo::from(SstableInfoInner {
                        object_id: sstable_info.object_id,
                        table_ids: vec![1.into(), 2.into(), 3.into()],
                        ..Default::default()
                    }),
                );
                sstable_iter.rewind().await.unwrap();
                assert!(sstable_iter.is_valid());
                assert!(sstable_iter.key().eq(&k1.to_ref()));

                let mut cnt = 0;
                let mut last_key = k1.clone();
                while sstable_iter.is_valid() {
                    last_key = sstable_iter.key().to_vec();
                    cnt += 1;
                    sstable_iter.next().await.unwrap();
                }

                assert_eq!(3, cnt);
                assert_eq!(last_key, k3.clone());
            }

            {
                let kv_pairs = vec![
                    (k1.clone(), HummockValue::put(test_value_of(1))),
                    (k2.clone(), HummockValue::put(test_value_of(2))),
                    (k3.clone(), HummockValue::put(test_value_of(3))),
                ];

                let (sstable, sstable_info) = gen_test_sstable_with_table_ids(
                    default_builder_opt_for_test(),
                    10,
                    kv_pairs.into_iter(),
                    sstable_store.clone(),
                    vec![1, 2, 3],
                )
                .await;

                let mut sstable_iter = SstableIterator::create(
                    sstable,
                    sstable_store.clone(),
                    Arc::new(SstableIteratorReadOptions::default()),
                    &SstableInfo::from(SstableInfoInner {
                        object_id: sstable_info.object_id,
                        table_ids: vec![1.into(), 2.into()],
                        ..Default::default()
                    }),
                );
                sstable_iter.rewind().await.unwrap();
                assert!(sstable_iter.is_valid());
                assert!(sstable_iter.key().eq(&k1.to_ref()));

                let mut cnt = 0;
                let mut last_key = k1.clone();
                while sstable_iter.is_valid() {
                    last_key = sstable_iter.key().to_vec();
                    cnt += 1;
                    sstable_iter.next().await.unwrap();
                }

                assert_eq!(2, cnt);
                assert_eq!(last_key, k2.clone());
            }

            {
                let kv_pairs = vec![
                    (k1.clone(), HummockValue::put(test_value_of(1))),
                    (k2.clone(), HummockValue::put(test_value_of(2))),
                    (k3.clone(), HummockValue::put(test_value_of(3))),
                ];

                let (sstable, sstable_info) = gen_test_sstable_with_table_ids(
                    default_builder_opt_for_test(),
                    10,
                    kv_pairs.into_iter(),
                    sstable_store.clone(),
                    vec![1, 2, 3],
                )
                .await;

                let mut sstable_iter = SstableIterator::create(
                    sstable,
                    sstable_store.clone(),
                    Arc::new(SstableIteratorReadOptions::default()),
                    &SstableInfo::from(SstableInfoInner {
                        object_id: sstable_info.object_id,
                        table_ids: vec![2.into(), 3.into()],
                        ..Default::default()
                    }),
                );
                sstable_iter.rewind().await.unwrap();
                assert!(sstable_iter.is_valid());
                assert!(sstable_iter.key().eq(&k2.to_ref()));

                let mut cnt = 0;
                let mut last_key = k1.clone();
                while sstable_iter.is_valid() {
                    last_key = sstable_iter.key().to_vec();
                    cnt += 1;
                    sstable_iter.next().await.unwrap();
                }

                assert_eq!(2, cnt);
                assert_eq!(last_key, k3.clone());
            }

            {
                let kv_pairs = vec![
                    (k1.clone(), HummockValue::put(test_value_of(1))),
                    (k2.clone(), HummockValue::put(test_value_of(2))),
                    (k3.clone(), HummockValue::put(test_value_of(3))),
                ];

                let (sstable, sstable_info) = gen_test_sstable_with_table_ids(
                    default_builder_opt_for_test(),
                    10,
                    kv_pairs.into_iter(),
                    sstable_store.clone(),
                    vec![1, 2, 3],
                )
                .await;

                let mut sstable_iter = SstableIterator::create(
                    sstable,
                    sstable_store.clone(),
                    Arc::new(SstableIteratorReadOptions::default()),
                    &SstableInfo::from(SstableInfoInner {
                        object_id: sstable_info.object_id,
                        table_ids: vec![2.into()],
                        ..Default::default()
                    }),
                );
                sstable_iter.rewind().await.unwrap();
                assert!(sstable_iter.is_valid());
                assert!(sstable_iter.key().eq(&k2.to_ref()));

                let mut cnt = 0;
                let mut last_key = k1.clone();
                while sstable_iter.is_valid() {
                    last_key = sstable_iter.key().to_vec();
                    cnt += 1;
                    sstable_iter.next().await.unwrap();
                }

                assert_eq!(1, cnt);
                assert_eq!(last_key, k2.clone());
            }
        }
    }
}
