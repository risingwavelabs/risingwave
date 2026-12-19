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

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::mem::swap;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use futures_async_stream::try_stream;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use risingwave_common::metrics::{
    LabelGuardedIntCounter, LabelGuardedIntGauge, RelabeledAggregatedIntGauge,
};
use risingwave_pb::plan_common::additional_column::ColumnType as AdditionalColumnType;

use crate::connector_common::read_kafka_log_level;
use crate::error::ConnectorResult as Result;
use crate::parser::ParserConfig;
use crate::source::base::SourceMessage;
use crate::source::kafka::{
    KAFKA_ISOLATION_LEVEL, KafkaClientOwner, KafkaContextCommon, KafkaProperties, KafkaSplit,
    RwConsumerContext,
};
use crate::source::{
    BackfillInfo, BoxSourceChunkStream, BoxSourceReaderEventStream, Column, SourceContextRef,
    SourceMessageEvent, SplitId, SplitImpl, SplitMetaData, SplitReader, into_chunk_event_stream,
    into_chunk_stream,
};

pub struct KafkaSplitReader {
    consumer: StreamConsumer<RwConsumerContext>,
    backfill_info: HashMap<SplitId, BackfillInfo>,
    splits: Vec<KafkaSplit>,
    sync_call_timeout: Duration,
    bytes_per_second: usize,
    max_num_messages: usize,
    parser_config: ParserConfig,
    source_ctx: SourceContextRef,
}

#[async_trait]
impl SplitReader for KafkaSplitReader {
    type Properties = KafkaProperties;
    type Split = KafkaSplit;

    async fn new(
        properties: KafkaProperties,
        splits: Vec<KafkaSplit>,
        parser_config: ParserConfig,
        source_ctx: SourceContextRef,
        _columns: Option<Vec<Column>>,
    ) -> Result<Self> {
        let mut config = ClientConfig::new();

        let bootstrap_servers = &properties.connection.brokers;
        let broker_rewrite_map = properties.privatelink_common.broker_rewrite_map.clone();

        // Enable partition EOF to emit split progress updates when the fetched data ends with
        // non-deliverable records, e.g. transactional control records in read-committed mode.
        config.set("enable.partition.eof", "true");
        config.set("auto.offset.reset", "smallest");
        config.set("isolation.level", KAFKA_ISOLATION_LEVEL);
        config.set("bootstrap.servers", bootstrap_servers);

        properties.connection.set_security_properties(&mut config);
        properties.set_client(&mut config);

        config.set("group.id", properties.group_id(source_ctx.fragment_id));

        let ctx_common = KafkaContextCommon::new(
            broker_rewrite_map,
            Some(format!(
                "fragment-{}-source-{}-actor-{}",
                source_ctx.fragment_id, source_ctx.source_id, source_ctx.actor_id
            )),
            // thread consumer will keep polling in the background, we don't need to call `poll`
            // explicitly
            Some(source_ctx.metrics.rdkafka_native_metric.clone()),
            properties.aws_auth_props,
            properties.connection.is_aws_msk_iam(),
        )
        .await?
        .with_owner(KafkaClientOwner::Source {
            source_id: source_ctx.source_id.to_string(),
            source_name: source_ctx.source_name.clone(),
            fragment_id: source_ctx.fragment_id.to_string(),
        });

        let client_ctx = RwConsumerContext::new(ctx_common);

        if let Some(log_level) = read_kafka_log_level() {
            config.set_log_level(log_level);
        }
        let consumer: StreamConsumer<RwConsumerContext> = config
            .create_with_context(client_ctx)
            .await
            .context("failed to create kafka consumer")?;
        // Skip the final offset commit on drop. The consumer is closed in the background, so that
        // commit could land after meta has deleted the group and recreate it. Committed offsets
        // only expose progress to external tools.
        consumer.set_no_consumer_close_on_drop();

        let mut tpl = TopicPartitionList::with_capacity(splits.len());

        let mut backfill_info = HashMap::new();
        for split in splits.clone() {
            if let Some(offset) = split.start_offset {
                tpl.add_partition_offset(
                    split.topic.as_str(),
                    split.partition,
                    Offset::Offset(offset + 1),
                )?;
            } else {
                tpl.add_partition(split.topic.as_str(), split.partition);
            }

            let (low, high) = consumer
                .fetch_watermarks(
                    split.topic.as_str(),
                    split.partition,
                    properties.common.sync_call_timeout,
                )
                .await?;
            tracing::info!("fetch kafka watermarks: low: {low}, high: {high}, split: {split:?}");
            split.validate_high_watermark(high)?;
            // note: low is inclusive, high is exclusive, start_offset is exclusive
            let has_data_to_backfill =
                low != high && split.start_offset.is_none_or(|offset| offset + 1 < high);
            if !has_data_to_backfill {
                backfill_info.insert(split.id(), BackfillInfo::NoDataToBackfill);
            } else {
                backfill_info.insert(
                    split.id(),
                    BackfillInfo::HasDataToBackfill {
                        latest_offset: (high - 1).to_string(),
                    },
                );
            }
        }
        tracing::info!(
            topic = properties.common.topic,
            source_name = source_ctx.source_name,
            fragment_id = %source_ctx.fragment_id,
            source_id = %source_ctx.source_id,
            actor_id = %source_ctx.actor_id,
            "backfill_info: {:?}",
            backfill_info
        );

        consumer.assign(&tpl)?;

        // The two parameters below are only used by developers for performance testing purposes,
        // so we panic here on purpose if the input is not correctly recognized.
        let bytes_per_second = match properties.bytes_per_second {
            None => usize::MAX,
            Some(number) => number
                .parse::<usize>()
                .expect("bytes.per.second expect usize"),
        };
        let max_num_messages = match properties.max_num_messages {
            None => usize::MAX,
            Some(number) => number
                .parse::<usize>()
                .expect("max.num.messages expect usize"),
        };

        Ok(Self {
            consumer,
            splits,
            backfill_info,
            bytes_per_second,
            sync_call_timeout: properties.common.sync_call_timeout,
            max_num_messages,
            parser_config,
            source_ctx,
        })
    }

    fn into_stream(self) -> BoxSourceChunkStream {
        let parser_config = self.parser_config.clone();
        let source_context = self.source_ctx.clone();
        let data_stream = self
            .into_data_event_stream()
            .try_filter_map(|event| async move {
                Ok(match event {
                    SourceMessageEvent::Data(batch) => Some(batch),
                    SourceMessageEvent::SplitProgress(_) => None,
                })
            });
        into_chunk_stream(data_stream, parser_config, source_context)
    }

    fn into_event_stream(self) -> BoxSourceReaderEventStream {
        let parser_config = self.parser_config.clone();
        let source_context = self.source_ctx.clone();
        into_chunk_event_stream(self.into_data_event_stream(), parser_config, source_context)
    }

    fn backfill_info(&self) -> HashMap<SplitId, BackfillInfo> {
        self.backfill_info.clone()
    }

    async fn seek_to_latest(&mut self) -> Result<Vec<SplitImpl>> {
        let mut latest_splits: Vec<SplitImpl> = Vec::new();
        let mut tpl = TopicPartitionList::with_capacity(self.splits.len());
        for mut split in self.splits.clone() {
            // we can't get latest offset if we use Offset::End, so we just fetch watermark here.
            let (_low, high) = self
                .consumer
                .fetch_watermarks(
                    split.topic.as_str(),
                    split.partition,
                    self.sync_call_timeout,
                )
                .await?;
            tpl.add_partition_offset(split.topic.as_str(), split.partition, Offset::Offset(high))?;
            split.start_offset = Some(high - 1);
            latest_splits.push(split.into());
        }
        // replace the previous assignment
        self.consumer.assign(&tpl)?;
        Ok(latest_splits)
    }
}

impl KafkaSplitReader {
    fn offset_before(next_offset: i64) -> Option<i64> {
        next_offset.checked_sub(1).filter(|offset| *offset >= 0)
    }

    fn record_split_progress(
        progress: &mut HashMap<SplitId, String>,
        latest_progress_offsets: &mut HashMap<SplitId, i64>,
        split_id: &SplitId,
        inclusive_offset: i64,
    ) {
        let should_emit = latest_progress_offsets
            .get(split_id)
            .is_none_or(|offset| *offset < inclusive_offset);
        if should_emit {
            latest_progress_offsets.insert(split_id.clone(), inclusive_offset);
            progress.insert(split_id.clone(), inclusive_offset.to_string());
        }
    }

    /// Return the inclusive offset reached within the scan and retire a split at its bound.
    /// A missing entry means that the split has already finished.
    fn advance_split(
        remaining_splits: &mut HashMap<i32, &KafkaSplit>,
        partition: i32,
        offset: i64,
    ) -> Option<i64> {
        let Entry::Occupied(entry) = remaining_splits.entry(partition) else {
            return None;
        };
        if let Some(stop) = entry.get().stop_offset
            && offset >= stop - 1
        {
            tracing::debug!(
                partition,
                offset,
                stop,
                "Kafka split reached its stop offset"
            );
            entry.remove();
            return Some(stop - 1);
        }
        Some(offset)
    }

    fn snapshot_split_progress(
        eof_offsets: &HashMap<i32, i64>,
        batch_message_offsets: &HashMap<i32, i64>,
        latest_progress_offsets: &mut HashMap<SplitId, i64>,
    ) -> Option<HashMap<SplitId, String>> {
        let mut progress = HashMap::new();

        for (partition, inclusive_offset) in eof_offsets {
            // Progress follows the data batch. An EOF can precede a newer record
            // in the same ready chunk, in which case it would rewind the split.
            if batch_message_offsets
                .get(partition)
                .is_some_and(|offset| offset > inclusive_offset)
            {
                continue;
            }
            Self::record_split_progress(
                &mut progress,
                latest_progress_offsets,
                &partition.to_string().into(),
                *inclusive_offset,
            );
        }

        (!progress.is_empty()).then_some(progress)
    }

    #[try_stream(ok = SourceMessageEvent, error = crate::error::ConnectorError)]
    async fn into_data_event_stream(self) {
        let mut remaining_splits: HashMap<_, _> = self
            .splits
            .iter()
            .filter(|split| !split.is_empty())
            .map(|split| (split.partition, split))
            .collect();
        if remaining_splits.is_empty() {
            yield SourceMessageEvent::Data(Vec::new());
            return Ok(());
        }

        let is_bounded = self.splits.iter().any(|split| split.stop_offset.is_some());
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.tick().await;
        let mut bytes_current_second = 0;
        let mut num_messages = 0;
        let max_chunk_size = self.source_ctx.source_ctrl_opts.chunk_size;
        let mut res = Vec::with_capacity(max_chunk_size);
        // ingest kafka message header can be expensive, do it only when required
        let require_message_header = self.parser_config.common.rw_columns.iter().any(|col_desc| {
            matches!(
                col_desc.additional_column.column_type,
                Some(AdditionalColumnType::Headers(_) | AdditionalColumnType::HeaderInner(_))
            )
        });

        let mut latest_message_id_metrics: HashMap<String, RelabeledAggregatedIntGauge> =
            HashMap::new();
        let mut partition_eof_count_metrics: HashMap<String, LabelGuardedIntCounter> =
            HashMap::new();
        let mut partition_eof_offset_metrics: HashMap<String, LabelGuardedIntGauge> =
            HashMap::new();
        let mut latest_progress_offsets = self
            .splits
            .iter()
            .filter_map(|split| split.start_offset.map(|offset| (split.id(), offset)))
            .collect::<HashMap<_, _>>();

        #[for_await]
        'for_outer_loop: for raw_msgs in self.consumer.stream().ready_chunks(max_chunk_size) {
            let mut eof_offsets = HashMap::new();
            let mut eof_progress = HashMap::new();
            let mut split_msg_offsets = HashMap::new();
            let mut msgs = Vec::with_capacity(max_chunk_size);
            for msg in raw_msgs {
                match msg {
                    Ok(msg) => {
                        let partition = msg.partition();
                        let offset = msg.offset();
                        // The last in-range offset may be compacted or hold a control record.
                        if !is_bounded
                            || Self::advance_split(&mut remaining_splits, partition, offset)
                                == Some(offset)
                        {
                            split_msg_offsets.insert(partition, offset);
                            msgs.push(msg);
                        }
                    }
                    Err(KafkaError::PartitionEOF { partition, offset }) => {
                        let split_id = partition.to_string();
                        partition_eof_count_metrics
                            .entry(split_id.clone())
                            .or_insert_with(|| {
                                self.source_ctx
                                    .metrics
                                    .partition_eof_count
                                    .with_guarded_label_values(&[
                                        &self.source_ctx.source_id.to_string(),
                                        &split_id,
                                        &self.source_ctx.source_name,
                                        &self.source_ctx.fragment_id.to_string(),
                                    ])
                            })
                            .inc();
                        // The log can shrink after reader startup. Confirm a short EOF against
                        // the broker before waiting for more records in a bounded scan.
                        if is_bounded
                            && let Some(split) = remaining_splits.get(&partition)
                            && split.stop_offset.is_some_and(|stop| offset < stop)
                        {
                            let (_, high) = self
                                .consumer
                                .fetch_watermarks(&split.topic, partition, self.sync_call_timeout)
                                .await?;
                            split.validate_high_watermark(high)?;
                        }
                        if let Some(inclusive) = Self::offset_before(offset) {
                            eof_offsets.insert(partition, inclusive);
                            if let Some(progress) =
                                Self::advance_split(&mut remaining_splits, partition, inclusive)
                            {
                                eof_progress.insert(partition, progress);
                            }
                        }
                    }
                    Err(err) => return Err(err.into()),
                }
                if remaining_splits.is_empty() {
                    break;
                }
            }

            for (partition, eof_offset) in &eof_offsets {
                let split_id_label = partition.to_string();
                partition_eof_offset_metrics
                    .entry(split_id_label.clone())
                    .or_insert_with(|| {
                        self.source_ctx
                            .metrics
                            .partition_eof_offset
                            .with_guarded_label_values(&[
                                &self.source_ctx.source_id.to_string(),
                                &split_id_label,
                                &self.source_ctx.source_name,
                                &self.source_ctx.fragment_id.to_string(),
                            ])
                    })
                    .set(*eof_offset);
                tracing::info!(
                    actor_id = %self.source_ctx.actor_id,
                    source_id = %self.source_ctx.source_id,
                    source_name = self.source_ctx.source_name,
                    fragment_id = %self.source_ctx.fragment_id,
                    split_id = partition,
                    eof_offset,
                    "received kafka partition EOF"
                );
            }
            let split_progress = Self::snapshot_split_progress(
                &eof_progress,
                &split_msg_offsets,
                &mut latest_progress_offsets,
            );
            for (partition, offset) in split_msg_offsets {
                let split_id = partition.to_string();
                latest_message_id_metrics
                    .entry(split_id.clone())
                    .or_insert_with(|| {
                        self.source_ctx
                            .metrics
                            .latest_message_id
                            .with_guarded_label_values(&[
                                // source name is not available here
                                &self.source_ctx.actor_id.to_string(),
                                &self.source_ctx.source_id.to_string(),
                                &split_id,
                            ])
                    })
                    .set(offset);
            }

            for msg in msgs {
                bytes_current_second += match &msg.payload() {
                    None => 0,
                    Some(payload) => payload.len(),
                };
                num_messages += 1;
                let source_message =
                    SourceMessage::from_kafka_message(&msg, require_message_header);
                res.push(source_message);

                if bytes_current_second > self.bytes_per_second {
                    // swap to make compiler happy
                    let mut cur = Vec::with_capacity(res.capacity());
                    swap(&mut cur, &mut res);
                    yield SourceMessageEvent::Data(cur);
                    interval.tick().await;
                    bytes_current_second = 0;
                    res.clear();
                }
                if num_messages >= self.max_num_messages {
                    yield SourceMessageEvent::Data(res);
                    break 'for_outer_loop;
                }
            }
            if !res.is_empty() {
                let mut cur = Vec::with_capacity(res.capacity());
                swap(&mut cur, &mut res);
                yield SourceMessageEvent::Data(cur);
            }
            if let Some(progress) = split_progress {
                yield SourceMessageEvent::SplitProgress(progress);
            }
            if remaining_splits.is_empty() {
                break 'for_outer_loop;
            }
            // don't clear `bytes_current_second` here as it is only related to `.tick()`.
            // yield in the outer loop so that we can always guarantee that some messages are read
            // every `MAX_CHUNK_SIZE`.
        }
        tracing::info!("kafka reader finished");
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::KafkaSplitReader;
    use crate::source::SplitId;
    use crate::source::kafka::KafkaSplit;

    #[cfg(not(madsim))]
    async fn mock_reader(
        topic: &str,
        record_count: usize,
        stop_offset: Option<i64>,
        fetch_offset: i64,
    ) -> crate::error::ConnectorResult<(
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        KafkaSplitReader,
    )> {
        use rdkafka::consumer::Consumer;
        use rdkafka::mocking::MockCluster;
        use rdkafka::producer::{FutureProducer, FutureRecord};
        use rdkafka::{ClientConfig, Offset, TopicPartitionList};

        use crate::source::{SourceContext, SplitReader};

        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic(topic, 1, 1).unwrap();
        let brokers = cluster.bootstrap_servers();
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .create()
            .await
            .unwrap();
        for _ in 0..record_count {
            let record = FutureRecord::to(topic)
                .partition(0)
                .key("key")
                .payload("value");
            producer
                .send_result(record)
                .unwrap()
                .await
                .unwrap()
                .unwrap();
        }

        let properties = serde_json::from_value(serde_json::json!({
            "properties.bootstrap.server": brokers,
            "topic": topic,
        }))
        .unwrap();
        let reader = KafkaSplitReader::new(
            properties,
            vec![KafkaSplit::new(0, None, stop_offset, topic.to_owned())],
            Default::default(),
            SourceContext::dummy().into(),
            None,
        )
        .await?;

        // Assign the fetch offset independently to model gaps in the records visible to the reader.
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(topic, 0, Offset::Offset(fetch_offset))
            .unwrap();
        reader.consumer.assign(&assignment).unwrap();
        Ok((cluster, reader))
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_eof_progress_follows_data_and_stops_at_fetch_position() {
        use std::time::Duration;

        use futures::{StreamExt, pin_mut};

        use crate::source::SourceMessageEvent;

        let topic = "eof_progress";
        let (_original, mut reader) = mock_reader(topic, 10, None, 0).await.unwrap();
        // Keep the startup high watermark of 10, then read the last record of a shorter log.
        let (_replacement, shorter_reader) = mock_reader(topic, 3, None, 2).await.unwrap();
        reader.consumer = shorter_reader.consumer;
        tokio::time::timeout(Duration::from_secs(15), async {
            let events = reader.into_data_event_stream();
            pin_mut!(events);
            let SourceMessageEvent::Data(batch) = events.next().await.unwrap().unwrap() else {
                panic!("expected data before EOF");
            };
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].offset, "2");
            let SourceMessageEvent::SplitProgress(progress) = events.next().await.unwrap().unwrap()
            else {
                panic!("expected EOF progress");
            };
            assert_eq!(
                progress,
                HashMap::from([(SplitId::from("0"), "2".to_owned())])
            );
        })
        .await
        .unwrap();
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_bounded_scan_ends_on_record_at_exclusive_stop() {
        use std::time::Duration;

        use futures::{StreamExt, pin_mut};

        use crate::source::SourceMessageEvent;

        let (_cluster, reader) = mock_reader("bounded_scan", 3, Some(2), 2).await.unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            let events = reader.into_data_event_stream();
            pin_mut!(events);
            while let Some(event) = events.next().await {
                if let SourceMessageEvent::Data(batch) = event.unwrap() {
                    assert!(batch.is_empty(), "record at exclusive stop was emitted");
                }
            }
        })
        .await
        .expect("bounded scan should finish");
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_bounded_scan_finishes_on_eof_without_visible_records() {
        use std::time::Duration;

        use futures::{StreamExt, pin_mut};

        use crate::source::SourceMessageEvent;

        // Fetch from the end of the log. EOF at 3 proves the scan reached its stop at 2.
        let (_cluster, reader) = mock_reader("bounded_eof", 3, Some(2), 3).await.unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            let events = reader.into_data_event_stream();
            pin_mut!(events);
            let SourceMessageEvent::SplitProgress(progress) = events.next().await.unwrap().unwrap()
            else {
                panic!("expected EOF progress");
            };
            assert_eq!(progress.get("0").unwrap(), "1");
            assert!(events.next().await.is_none());
        })
        .await
        .expect("EOF should finish the bounded scan");
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_bounded_scan_rejects_stale_stop_at_startup() {
        let Err(err) = mock_reader("truncated_topic", 1, Some(10), 0).await else {
            panic!("a planned stop beyond the current high watermark should fail");
        };
        assert_eq!(
            err.to_string(),
            "Kafka topic truncated_topic partition 0 has high watermark 1 below the planned stop offset 10"
        );
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_bounded_scan_rechecks_stale_stop_at_eof() {
        use std::time::Duration;

        use futures::{StreamExt, pin_mut};

        let topic = "truncated_during_scan";
        let (_original, mut reader) = mock_reader(topic, 10, Some(10), 0).await.unwrap();
        // Switch to an empty log for the same topic after validating the original stop.
        let (_replacement, empty_reader) = mock_reader(topic, 0, None, 0).await.unwrap();
        reader.consumer = empty_reader.consumer;
        let events = reader.into_data_event_stream();
        pin_mut!(events);
        let err = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .expect("the bounded scan should fail at EOF")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Kafka topic truncated_during_scan partition 0 has high watermark 0 below the planned stop offset 10"
        );
    }

    #[test]
    fn test_eof_overtaken_by_data_in_same_batch() {
        let eof_offsets = HashMap::from([(0, 4), (1, 8)]);
        let data_offsets = HashMap::from([(0, 5), (1, 6)]);
        let mut latest = HashMap::new();
        let progress =
            KafkaSplitReader::snapshot_split_progress(&eof_offsets, &data_offsets, &mut latest);
        assert_eq!(
            progress,
            Some(HashMap::from([(SplitId::from("1"), "8".to_owned())]))
        );
        assert!(
            KafkaSplitReader::snapshot_split_progress(&eof_offsets, &data_offsets, &mut latest)
                .is_none()
        );
    }

    #[test]
    fn test_exclusive_eof_offset() {
        assert_eq!(KafkaSplitReader::offset_before(7), Some(6));
        assert_eq!(KafkaSplitReader::offset_before(1), Some(0));
        assert_eq!(KafkaSplitReader::offset_before(0), None);
        assert_eq!(KafkaSplitReader::offset_before(-1), None);
    }

    #[test]
    fn test_bounded_eof_followed_by_newer_data() {
        let split = KafkaSplit::new(0, None, Some(5), "topic".into());
        let mut remaining = HashMap::from([(0, &split)]);
        // Offset 4 is a control record. EOF at 5 closes the split before the
        // next visible record at offset 5 in the same ready chunk.
        let eof = KafkaSplitReader::offset_before(5).unwrap();
        assert_eq!(
            KafkaSplitReader::advance_split(&mut remaining, 0, eof),
            Some(4)
        );
        assert_eq!(KafkaSplitReader::advance_split(&mut remaining, 0, 5), None);
        assert!(remaining.is_empty());
    }

    #[test]
    fn test_bounded_split_skips_offsets_past_stop() {
        let splits = [
            KafkaSplit::new(0, None, Some(10), "topic".into()),
            KafkaSplit::new(1, None, Some(20), "topic".into()),
            KafkaSplit::new(2, None, None, "topic".into()),
        ];
        let mut remaining = splits
            .iter()
            .map(|split| (split.partition, split))
            .collect();
        assert_eq!(
            KafkaSplitReader::advance_split(&mut remaining, 0, 8),
            Some(8)
        );
        // Offset 9 is invisible. The next data record proves the split is finished.
        assert_eq!(
            KafkaSplitReader::advance_split(&mut remaining, 0, 10),
            Some(9)
        );
        assert_eq!(KafkaSplitReader::advance_split(&mut remaining, 0, 11), None);
        // A visible last record still belongs to the scan.
        assert_eq!(
            KafkaSplitReader::advance_split(&mut remaining, 1, 19),
            Some(19)
        );
        assert_eq!(KafkaSplitReader::advance_split(&mut remaining, 1, 20), None);
        assert_eq!(
            KafkaSplitReader::advance_split(&mut remaining, 2, 20),
            Some(20)
        );
        assert_eq!(remaining, HashMap::from([(2, &splits[2])]));
    }
}
