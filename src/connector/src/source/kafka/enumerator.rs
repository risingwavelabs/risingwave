// Copyright 2025 RisingWave Labs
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
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use moka::future::Cache as MokaCache;
use moka::ops::compute::Op;
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::consumer::BaseConsumer;
#[cfg(not(madsim))]
use rdkafka::consumer::Consumer;
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use risingwave_common::bail;
use risingwave_common::id::FragmentId;
use risingwave_common::metrics::LabelGuardedIntGauge;
use thiserror_ext::AsReport;

use crate::connector_common::read_kafka_log_level;
use crate::error::{ConnectorError, ConnectorResult};
use crate::source::SourceEnumeratorContextRef;
use crate::source::base::SplitEnumerator;
use crate::source::kafka::split::KafkaSplit;
use crate::source::kafka::{
    KAFKA_ISOLATION_LEVEL, KafkaConnectionProps, KafkaContextCommon, KafkaProperties,
    RwConsumerContext,
};

type KafkaConsumer = BaseConsumer<RwConsumerContext>;
type KafkaAdmin = AdminClient<RwConsumerContext>;

/// Consumer client is shared, and the cache doesn't manage the lifecycle, so we store `Weak` and no eviction.
pub static SHARED_KAFKA_CONSUMER: LazyLock<MokaCache<KafkaConnectionProps, Weak<KafkaConsumer>>> =
    LazyLock::new(|| moka::future::Cache::builder().build());
/// Admin client is short-lived, so we store `Arc` and sets a time-to-idle eviction policy.
pub static SHARED_KAFKA_ADMIN: LazyLock<MokaCache<KafkaConnectionProps, Arc<KafkaAdmin>>> =
    LazyLock::new(|| {
        moka::future::Cache::builder()
            .time_to_idle(Duration::from_secs(5 * 60))
            .build()
    });

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum KafkaEnumeratorOffset {
    Earliest,
    Latest,
    Timestamp(i64),
    None,
}

pub struct KafkaSplitEnumerator {
    context: SourceEnumeratorContextRef,
    broker_address: String,
    topic: String,
    client: Arc<KafkaConsumer>,
    start_offset: KafkaEnumeratorOffset,
    /// Start offsets already resolved from a `Timestamp` start offset, keyed by partition.
    ///
    /// The timestamp is fixed for the lifetime of the enumerator, and `offsets_for_times` is
    /// expensive for the broker when the timestamp is older than the local log retention (it has
    /// to consult tiered storage), so each partition is resolved only on the tick that first
    /// observes it.
    resolved_start_offsets: HashMap<i32, Option<i64>>,

    // maybe used in the future for batch processing
    stop_offset: KafkaEnumeratorOffset,

    sync_call_timeout: Duration,
    high_watermark_metrics: HashMap<i32, LabelGuardedIntGauge>,

    properties: KafkaProperties,
    config: rdkafka::ClientConfig,
}

impl KafkaSplitEnumerator {
    fn report_consumer_group_delete_failure(&self, group_id: &str) {
        let source_id = self.context.info.source_id.to_string();
        self.context
            .metrics
            .kafka_consumer_group_delete_failure_count
            .with_label_values(&[&source_id, group_id])
            .inc();
    }

    async fn drop_consumer_groups(&self, fragment_ids: Vec<FragmentId>) -> ConnectorResult<()> {
        let admin = Box::pin(SHARED_KAFKA_ADMIN.try_get_with_by_ref(
            &self.properties.connection,
            async {
                tracing::info!("build new kafka admin for {}", self.broker_address);
                Ok(Arc::new(
                    build_kafka_admin(&self.config, &self.properties).await?,
                ))
            },
        ))
        .await?;

        let group_ids = fragment_ids
            .iter()
            .map(|fragment_id| self.properties.group_id(*fragment_id))
            .collect::<Vec<_>>();
        let group_id_refs = group_ids
            .iter()
            .map(|group_id| group_id.as_str())
            .collect::<Vec<_>>();

        let res = match admin
            .delete_groups(&group_id_refs, &AdminOptions::default())
            .await
        {
            Ok(res) => res,
            Err(err) => {
                for group_id in &group_ids {
                    self.report_consumer_group_delete_failure(group_id);
                }
                tracing::warn!(
                    error = %err.as_report(),
                    topic = self.topic,
                    ?group_ids,
                    "failed to delete Kafka consumer groups"
                );
                return Err(err.into());
            }
        };

        let mut failure_count = 0;
        for result in &res {
            if let Err((group_id, error_code)) = result {
                failure_count += 1;
                self.report_consumer_group_delete_failure(group_id);
                tracing::warn!(
                    topic = self.topic,
                    group_id,
                    error = %error_code.as_report(),
                    "failed to delete Kafka consumer group"
                );
            }
        }
        tracing::debug!(
            topic = self.topic,
            ?fragment_ids,
            ?res,
            failure_count,
            "delete groups result"
        );
        Ok(())
    }
}

#[async_trait]
impl SplitEnumerator for KafkaSplitEnumerator {
    type Properties = KafkaProperties;
    type Split = KafkaSplit;

    async fn new(
        properties: KafkaProperties,
        context: SourceEnumeratorContextRef,
    ) -> ConnectorResult<KafkaSplitEnumerator> {
        let mut config = rdkafka::ClientConfig::new();
        let common_props = &properties.common;

        let broker_address = properties.connection.brokers.clone();
        let topic = common_props.topic.clone();
        config.set("bootstrap.servers", &broker_address);
        config.set("isolation.level", KAFKA_ISOLATION_LEVEL);
        if let Some(log_level) = read_kafka_log_level() {
            config.set_log_level(log_level);
        }
        properties.connection.set_client_properties(&mut config);
        properties.set_client(&mut config);
        // The meta-side split enumerator does not export librdkafka native stats, so disable
        // periodic statistics callbacks here even if the source properties enable them for
        // compute-side readers.
        config.set("statistics.interval.ms", "0");
        let mut scan_start_offset = match properties
            .scan_startup_mode
            .as_ref()
            .map(|s| s.to_lowercase())
            .as_deref()
        {
            Some("earliest") => KafkaEnumeratorOffset::Earliest,
            Some("latest") => KafkaEnumeratorOffset::Latest,
            None => KafkaEnumeratorOffset::Earliest,
            _ => bail!(
                "properties `scan_startup_mode` only supports earliest and latest or leaving it empty"
            ),
        };

        if let Some(s) = &properties.time_offset {
            let time_offset = s.parse::<i64>().map_err(|e| anyhow!(e))?;
            scan_start_offset = KafkaEnumeratorOffset::Timestamp(time_offset)
        }

        let mut client: Option<Arc<KafkaConsumer>> = None;
        SHARED_KAFKA_CONSUMER
            .entry_by_ref(&properties.connection)
            .and_try_compute_with::<_, _, ConnectorError>(|maybe_entry| async {
                if let Some(entry) = maybe_entry {
                    let entry_value = entry.into_value();
                    if let Some(client_) = entry_value.upgrade() {
                        // return if the client is already built
                        tracing::info!("reuse existing kafka client for {}", broker_address);
                        client = Some(client_);
                        return Ok(Op::Nop);
                    }
                }
                tracing::info!("build new kafka client for {}", broker_address);
                client = Some(build_kafka_client(&config, &properties).await?);
                Ok(Op::Put(Arc::downgrade(client.as_ref().unwrap())))
            })
            .await?;

        Ok(Self {
            context,
            broker_address,
            topic,
            client: client.unwrap(),
            start_offset: scan_start_offset,
            resolved_start_offsets: HashMap::new(),
            stop_offset: KafkaEnumeratorOffset::None,
            sync_call_timeout: properties.common.sync_call_timeout,
            high_watermark_metrics: HashMap::new(),
            properties,
            config,
        })
    }

    async fn invalidate_cached_client(&mut self) {
        // The worker still owns this client while constructing the replacement. Only remove
        // our own entry, as another source may already have replaced the shared client.
        let failed = Arc::downgrade(&self.client);
        SHARED_KAFKA_CONSUMER
            .entry_by_ref(&self.properties.connection)
            .and_compute_with(|entry| async move {
                if entry.is_some_and(|e| e.value().ptr_eq(&failed)) {
                    Op::Remove
                } else {
                    Op::Nop
                }
            })
            .await;
    }

    async fn list_splits(&mut self) -> ConnectorResult<Vec<KafkaSplit>> {
        // `KafkaSplitEnumerator` uses `BaseConsumer`, which does not have a background polling
        // thread. Poll once per `list_splits` invocation so meta's periodic source-manager tick
        // can serve queued callbacks like librdkafka statistics events.
        //
        // This meta-side enumerator does not have a fragment id, so it cannot derive the
        // compute-side consumer group id. Polling this no-group client may therefore return
        // `UnknownGroup`, which is expected and intentionally filtered below. Other poll errors
        // are still logged as warnings.
        if let Some(Err(poll_err)) = {
            #[cfg(not(madsim))]
            {
                self.client.poll(Duration::ZERO)
            }
            #[cfg(madsim)]
            {
                self.client.poll(Duration::ZERO).await
            }
        } && !is_expected_no_group_poll_error(&poll_err)
        {
            tracing::warn!(
                error = %poll_err.as_report(),
                topic = self.topic,
                broker_address = self.broker_address,
                "failed to poll kafka client");
        }

        let topic_partitions = self.fetch_topic_partition().await.with_context(|| {
            format!(
                "failed to fetch metadata from kafka ({})",
                self.broker_address
            )
        })?;

        let watermarks = self.get_watermarks(topic_partitions.as_ref()).await?;
        let mut start_offsets = self
            .fetch_start_offset(topic_partitions.as_ref(), &watermarks)
            .await?;

        let mut stop_offsets = self
            .fetch_stop_offset(topic_partitions.as_ref(), &watermarks)
            .await?;

        let ret: Vec<_> = topic_partitions
            .into_iter()
            .map(|partition| KafkaSplit {
                topic: self.topic.clone(),
                partition,
                start_offset: start_offsets.remove(&partition).unwrap(),
                stop_offset: stop_offsets.remove(&partition).unwrap(),
            })
            .collect();

        Ok(ret)
    }

    async fn on_drop_fragments(&mut self, fragment_ids: Vec<FragmentId>) -> ConnectorResult<()> {
        self.drop_consumer_groups(fragment_ids).await
    }

    async fn on_finish_backfill(&mut self, fragment_ids: Vec<FragmentId>) -> ConnectorResult<()> {
        self.drop_consumer_groups(fragment_ids).await
    }
}

fn is_expected_no_group_poll_error(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownGroup)
    )
}

async fn build_kafka_client(
    config: &ClientConfig,
    properties: &KafkaProperties,
) -> ConnectorResult<Arc<KafkaConsumer>> {
    let ctx_common = KafkaContextCommon::new(
        properties.privatelink_common.broker_rewrite_map.clone(),
        None,
        None,
        properties.aws_auth_props.clone(),
        properties.connection.is_aws_msk_iam(),
    )
    .await?;
    let client_ctx = RwConsumerContext::new(ctx_common);
    let client: KafkaConsumer = config.create_with_context(client_ctx).await?;

    // Note that before any SASL/OAUTHBEARER broker connection can succeed the application must call
    // rd_kafka_oauthbearer_set_token() once – either directly or, more typically, by invoking either
    // rd_kafka_poll(), rd_kafka_consumer_poll(), rd_kafka_queue_poll(), etc, in order to cause retrieval
    // of an initial token to occur.
    // https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html#a988395722598f63396d7a1bedb22adaf
    if properties.connection.is_aws_msk_iam() {
        #[cfg(not(madsim))]
        client.poll(Duration::from_secs(10)); // note: this is a blocking call
        #[cfg(madsim)]
        client.poll(Duration::from_secs(10)).await;
    }
    Ok(Arc::new(client))
}
async fn build_kafka_admin(
    config: &ClientConfig,
    properties: &KafkaProperties,
) -> ConnectorResult<KafkaAdmin> {
    let ctx_common = KafkaContextCommon::new(
        properties.privatelink_common.broker_rewrite_map.clone(),
        None,
        None,
        properties.aws_auth_props.clone(),
        properties.connection.is_aws_msk_iam(),
    )
    .await?;
    let client_ctx = RwConsumerContext::new(ctx_common);
    let client: KafkaAdmin = config.create_with_context(client_ctx).await?;
    // AdminClient calls start_poll_thread on creation, so the additional poll seems not needed. (And currently no API for this.)
    Ok(client)
}

impl KafkaSplitEnumerator {
    async fn get_watermarks(
        &mut self,
        partitions: &[i32],
    ) -> KafkaResult<HashMap<i32, (i64, i64)>> {
        let mut map = HashMap::new();
        for partition in partitions {
            let (low, high) = self
                .client
                .fetch_watermarks(self.topic.as_str(), *partition, self.sync_call_timeout)
                .await?;
            self.report_high_watermark(*partition, high);
            map.insert(*partition, (low, high));
        }
        tracing::debug!("fetch kafka watermarks: {map:?}");
        Ok(map)
    }

    pub async fn list_splits_batch(
        &mut self,
        expect_start_timestamp_millis: Option<i64>,
        expect_stop_timestamp_millis: Option<i64>,
    ) -> ConnectorResult<Vec<KafkaSplit>> {
        let topic_partitions = self.fetch_topic_partition().await.with_context(|| {
            format!(
                "failed to fetch metadata from kafka ({})",
                self.broker_address
            )
        })?;

        // Watermark here has nothing to do with watermark in streaming processing. Watermark
        // here means smallest/largest offset available for reading.
        let mut watermarks = self.get_watermarks(topic_partitions.as_ref()).await?;

        // here we are getting the start offset and end offset for each partition with the given
        // timestamp if the timestamp is None, we will use the low watermark and high
        // watermark as the start and end offset if the timestamp is provided, we will use
        // the watermark to narrow down the range
        let mut expect_start_offset = if let Some(ts) = expect_start_timestamp_millis {
            Some(
                self.fetch_offset_for_time(topic_partitions.as_ref(), ts, &watermarks)
                    .await?,
            )
        } else {
            None
        };

        let mut expect_stop_offset = if let Some(ts) = expect_stop_timestamp_millis {
            Some(
                self.fetch_offset_for_time(topic_partitions.as_ref(), ts, &watermarks)
                    .await?,
            )
        } else {
            None
        };

        Ok(topic_partitions
            .iter()
            .map(|partition| {
                let (low, high) = watermarks.remove(partition).unwrap();
                let start_offset = {
                    let earliest_offset = low - 1;
                    let start = expect_start_offset
                        .as_mut()
                        .map(|m| m.remove(partition).flatten().unwrap_or(earliest_offset))
                        .unwrap_or(earliest_offset);
                    i64::max(start, earliest_offset)
                };
                let stop_offset = {
                    let stop = expect_stop_offset
                        .as_mut()
                        .map(|m| m.remove(partition).unwrap_or(Some(high)))
                        .unwrap_or(Some(high))
                        .unwrap_or(high);
                    i64::min(stop, high)
                };

                if start_offset > stop_offset {
                    tracing::warn!(
                        "Skipping topic {} partition {}: requested start offset {} is greater than stop offset {}",
                        self.topic,
                        partition,
                        start_offset,
                        stop_offset
                    );
                }
                KafkaSplit {
                    topic: self.topic.clone(),
                    partition: *partition,
                    start_offset: Some(start_offset),
                    stop_offset: Some(stop_offset),
                }
            })
            .collect::<Vec<KafkaSplit>>())
    }

    async fn fetch_stop_offset(
        &self,
        partitions: &[i32],
        watermarks: &HashMap<i32, (i64, i64)>,
    ) -> KafkaResult<HashMap<i32, Option<i64>>> {
        match self.stop_offset {
            KafkaEnumeratorOffset::Earliest => unreachable!(),
            KafkaEnumeratorOffset::Latest => {
                let mut map = HashMap::new();
                for partition in partitions {
                    let (_, high_watermark) = watermarks.get(partition).unwrap();
                    map.insert(*partition, Some(*high_watermark));
                }
                Ok(map)
            }
            KafkaEnumeratorOffset::Timestamp(time) => {
                self.fetch_offset_for_time(partitions, time, watermarks)
                    .await
            }
            KafkaEnumeratorOffset::None => partitions
                .iter()
                .map(|partition| Ok((*partition, None)))
                .collect(),
        }
    }

    async fn fetch_start_offset(
        &mut self,
        partitions: &[i32],
        watermarks: &HashMap<i32, (i64, i64)>,
    ) -> KafkaResult<HashMap<i32, Option<i64>>> {
        match self.start_offset {
            KafkaEnumeratorOffset::Earliest | KafkaEnumeratorOffset::Latest => {
                let mut map = HashMap::new();
                for partition in partitions {
                    let (low_watermark, high_watermark) = watermarks.get(partition).unwrap();
                    let offset = match self.start_offset {
                        KafkaEnumeratorOffset::Earliest => low_watermark - 1,
                        KafkaEnumeratorOffset::Latest => high_watermark - 1,
                        _ => unreachable!(),
                    };
                    map.insert(*partition, Some(offset));
                }
                Ok(map)
            }
            KafkaEnumeratorOffset::Timestamp(time) => {
                let unresolved =
                    sync_resolved_partitions(&mut self.resolved_start_offsets, partitions);
                if !unresolved.is_empty() {
                    let resolved = self
                        .fetch_offset_for_time(&unresolved, time, watermarks)
                        .await?;
                    self.resolved_start_offsets.extend(resolved);
                }
                Ok(self.resolved_start_offsets.clone())
            }
            KafkaEnumeratorOffset::None => partitions
                .iter()
                .map(|partition| Ok((*partition, None)))
                .collect(),
        }
    }

    async fn fetch_offset_for_time(
        &self,
        partitions: &[i32],
        time: i64,
        watermarks: &HashMap<i32, (i64, i64)>,
    ) -> KafkaResult<HashMap<i32, Option<i64>>> {
        let mut tpl = TopicPartitionList::new();

        for partition in partitions {
            tpl.add_partition_offset(self.topic.as_str(), *partition, Offset::Offset(time))?;
        }

        let offsets = self
            .client
            .offsets_for_times(tpl, self.sync_call_timeout)
            .await?;

        let mut result = HashMap::with_capacity(partitions.len());

        for elem in offsets.elements_for_topic(self.topic.as_str()) {
            match elem.offset() {
                Offset::Offset(offset) => {
                    // XXX(rc): currently in RW source, `offset` means the last consumed offset, so we need to subtract 1
                    result.insert(elem.partition(), Some(offset - 1));
                }
                Offset::End => {
                    let (_, high_watermark) = watermarks.get(&elem.partition()).unwrap();
                    tracing::info!(
                        source_id = %self.context.info.source_id,
                        "no message found before timestamp {} (ms) for partition {}, start from latest",
                        time,
                        elem.partition()
                    );
                    result.insert(elem.partition(), Some(high_watermark - 1)); // align to Latest
                }
                Offset::Invalid => {
                    // special case for madsim test
                    // For a read Kafka, it returns `Offset::Latest` when the timestamp is later than the latest message in the partition
                    // But in madsim, it returns `Offset::Invalid`
                    // So we align to Latest here
                    tracing::info!(
                        source_id = %self.context.info.source_id,
                        "got invalid offset for partition  {} at timestamp {}, align to latest",
                        elem.partition(),
                        time
                    );
                    let (_, high_watermark) = watermarks.get(&elem.partition()).unwrap();
                    result.insert(elem.partition(), Some(high_watermark - 1)); // align to Latest
                }
                Offset::Beginning => {
                    let (low, _) = watermarks.get(&elem.partition()).unwrap();
                    tracing::info!(
                        source_id = %self.context.info.source_id,
                        "all message in partition {} is after timestamp {} (ms), start from earliest",
                        elem.partition(),
                        time,
                    );
                    result.insert(elem.partition(), Some(low - 1)); // align to Earliest
                }
                err_offset @ Offset::Stored | err_offset @ Offset::OffsetTail(_) => {
                    tracing::error!(
                        source_id = %self.context.info.source_id,
                        "got invalid offset for partition {}: {err_offset:?}",
                        elem.partition(),
                        err_offset = err_offset,
                    );
                    return Err(KafkaError::OffsetFetch(RDKafkaErrorCode::NoOffset));
                }
            }
        }

        Ok(result)
    }

    #[inline]
    fn report_high_watermark(&mut self, partition: i32, offset: i64) {
        let high_watermark_metrics =
            self.high_watermark_metrics
                .entry(partition)
                .or_insert_with(|| {
                    self.context
                        .metrics
                        .high_watermark
                        .with_guarded_label_values(&[
                            &self.context.info.source_id.to_string(),
                            &partition.to_string(),
                        ])
                });
        high_watermark_metrics.set(offset);
    }

    pub async fn check_reachability(&self) -> ConnectorResult<()> {
        let _ = self
            .client
            .fetch_metadata(Some(self.topic.as_str()), self.sync_call_timeout)
            .await?;
        Ok(())
    }

    async fn fetch_topic_partition(&self) -> ConnectorResult<Vec<i32>> {
        // for now, we only support one topic
        let metadata = self
            .client
            .fetch_metadata(Some(self.topic.as_str()), self.sync_call_timeout)
            .await?;

        let topic_meta = match metadata.topics() {
            [meta] => meta,
            _ => bail!("topic {} not found", self.topic),
        };

        if topic_meta.partitions().is_empty() {
            bail!("topic {} not found", self.topic);
        }

        Ok(topic_meta
            .partitions()
            .iter()
            .map(|partition| partition.id())
            .collect())
    }
}

/// Drops cached start offsets of partitions that are no longer present and returns the
/// partitions whose start offset still has to be resolved.
fn sync_resolved_partitions(
    resolved: &mut HashMap<i32, Option<i64>>,
    partitions: &[i32],
) -> Vec<i32> {
    // `partitions` holds distinct ids, so equal length plus full containment means the set is
    // unchanged, which is the case on almost every tick.
    let unchanged = resolved.len() == partitions.len()
        && partitions
            .iter()
            .all(|partition| resolved.contains_key(partition));
    if unchanged {
        return Vec::new();
    }
    let current: HashSet<i32> = partitions.iter().copied().collect();
    resolved.retain(|partition, _| current.contains(partition));
    partitions
        .iter()
        .copied()
        .filter(|partition| !resolved.contains_key(partition))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_refresh_replaces_only_the_failed_shared_client() {
        use rdkafka::mocking::MockCluster;

        use crate::source::{AnySplitEnumerator, SourceEnumeratorContext};

        let cluster = MockCluster::new(1).unwrap();
        let brokers = cluster.bootstrap_servers();
        let context = Arc::new(SourceEnumeratorContext::dummy());
        let new_enumerator = |topic: &str| {
            let properties = serde_json::from_value(serde_json::json!({
                "properties.bootstrap.server": brokers,
                "topic": topic,
            }))
            .unwrap();
            KafkaSplitEnumerator::new(properties, context.clone())
        };

        let mut first = new_enumerator("first").await.unwrap();
        let mut second = new_enumerator("second").await.unwrap();
        assert!(Arc::ptr_eq(&first.client, &second.client));

        // The old enumerators remain alive while the worker builds their replacements.
        AnySplitEnumerator::invalidate_cached_client(&mut first).await;
        let refreshed = new_enumerator("first").await.unwrap();
        assert!(!Arc::ptr_eq(&first.client, &refreshed.client));

        // A delayed refresh of the second source must keep the replacement in the cache.
        AnySplitEnumerator::invalidate_cached_client(&mut second).await;
        let second_refreshed = new_enumerator("second").await.unwrap();
        assert!(Arc::ptr_eq(&refreshed.client, &second_refreshed.client));
    }

    #[test]
    fn test_sync_resolved_partitions() {
        let mut resolved = HashMap::new();

        // First tick: every partition needs resolving.
        assert_eq!(sync_resolved_partitions(&mut resolved, &[0, 1]), vec![0, 1]);
        resolved.extend([(0, Some(10)), (1, Some(20))]);

        // Stable partition set: nothing to resolve, cache untouched.
        assert!(sync_resolved_partitions(&mut resolved, &[0, 1]).is_empty());
        assert_eq!(resolved, HashMap::from([(0, Some(10)), (1, Some(20))]));

        // New partition: only the new one needs resolving.
        assert_eq!(sync_resolved_partitions(&mut resolved, &[0, 1, 2]), vec![2]);

        // Removed partition: its cached entry is dropped; nothing else to resolve.
        assert!(sync_resolved_partitions(&mut resolved, &[1]).is_empty());
        assert_eq!(resolved, HashMap::from([(1, Some(20))]));
    }
}
