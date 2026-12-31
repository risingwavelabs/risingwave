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

use chrono::DateTime;
use gcloud_pubsub::subscriber::ReceivedMessage;
use itertools::Itertools;
use risingwave_common::types::{
    Datum, DatumCow, DatumRef, ListValue, ScalarImpl, ScalarRefImpl, StructValue, Timestamptz,
};
use risingwave_pb::data::DataType as PbDataType;
use risingwave_pb::data::data_type::TypeName as PbTypeName;
use risingwave_pb::plan_common::additional_column::ColumnType as AdditionalColumnType;

use crate::parser::additional_columns::get_kafka_header_item_datatype;
use crate::source::{SourceMessage, SourceMeta, SplitId};

#[derive(Debug, Clone)]
pub struct GooglePubsubMeta {
    /// The time at which the server received the message. `None` if it is missing or invalid.
    pub publish_time: Option<Timestamptz>,
    /// Empty if no column needs the attributes.
    pub attributes: HashMap<String, String>,
    /// `None` if the message has no ordering key.
    ///
    /// This is deliberately not used as [`SourceMessage::key`], which is visible to all parsers:
    /// `FORMAT DEBEZIUM` would parse it as JSON, and messages without data would no longer be skipped.
    pub ordering_key: Option<String>,
    pub message_id: String,
    /// `None` if the subscription has no dead-letter policy.
    pub delivery_attempt: Option<i32>,
}

impl GooglePubsubMeta {
    /// Whether the column is extracted from [`GooglePubsubMeta`].
    pub fn contains_column(column_type: &AdditionalColumnType) -> bool {
        matches!(
            column_type,
            AdditionalColumnType::Timestamp(_)
                | AdditionalColumnType::Key(_)
                | AdditionalColumnType::Headers(_)
                | AdditionalColumnType::HeaderInner(_)
                | AdditionalColumnType::MessageId(_)
                | AdditionalColumnType::DeliveryAttempt(_)
        )
    }

    /// Whether the column would be `NULL` because the message does not have the metadata.
    pub fn is_missing(&self, column_type: &AdditionalColumnType) -> bool {
        match column_type {
            AdditionalColumnType::Timestamp(_) => self.publish_time.is_none(),
            AdditionalColumnType::Key(_) => self.ordering_key.is_none(),
            AdditionalColumnType::Headers(_) => self.attributes.is_empty(),
            AdditionalColumnType::HeaderInner(header) => {
                !self.attributes.contains_key(&header.inner_field)
            }
            AdditionalColumnType::DeliveryAttempt(_) => self.delivery_attempt.is_none(),
            _ => false,
        }
    }

    pub fn extract_timestamp(&self) -> DatumRef<'_> {
        self.publish_time.map(ScalarRefImpl::Timestamptz)
    }

    pub fn extract_ordering_key(&self) -> DatumRef<'_> {
        self.ordering_key
            .as_ref()
            .map(|key| ScalarRefImpl::Bytea(key.as_bytes()))
    }

    pub fn extract_message_id(&self) -> DatumRef<'_> {
        Some(ScalarRefImpl::Utf8(&self.message_id))
    }

    pub fn extract_delivery_attempt(&self) -> DatumRef<'_> {
        self.delivery_attempt.map(ScalarRefImpl::Int32)
    }

    pub fn extract_header_inner<'a>(
        &'a self,
        inner_field: &str,
        data_type: Option<&PbDataType>,
    ) -> Option<DatumCow<'a>> {
        let value = self.attributes.get(inner_field)?;

        let datum = if let Some(data_type) = data_type
            && data_type.type_name == PbTypeName::Varchar as i32
        {
            ScalarRefImpl::Utf8(value)
        } else {
            ScalarRefImpl::Bytea(value.as_bytes())
        };

        Some(Some(datum).into())
    }

    /// Returns the attributes sorted by name, because the order of a [`HashMap`] is not stable.
    pub fn extract_headers(&self) -> Option<Datum> {
        if self.attributes.is_empty() {
            return None;
        }

        let header_items = self
            .attributes
            .iter()
            .sorted_unstable()
            .map(|(name, value)| {
                Some(ScalarImpl::Struct(StructValue::new(vec![
                    Some(ScalarImpl::Utf8(name.as_str().into())),
                    Some(ScalarImpl::Bytea(value.as_bytes().into())),
                ])))
            });

        Some(Some(ScalarImpl::List(ListValue::from_datum_iter(
            &get_kafka_header_item_datatype(),
            header_items,
        ))))
    }
}

/// Converts the fields of a protobuf timestamp. Returns `None` if they are out of range.
fn parse_publish_time(seconds: i64, nanos: i32) -> Option<Timestamptz> {
    // A protobuf timestamp is between years 0001 and 9999. `chrono` accepts a wider range, and
    // nanoseconds over one second as leap seconds.
    if !(-62_135_596_800..=253_402_300_799).contains(&seconds)
        || !(0..1_000_000_000).contains(&nanos)
    {
        return None;
    }
    let time = DateTime::from_timestamp(seconds, nanos.try_into().ok()?)?;
    Timestamptz::from_micros(time.timestamp_micros())
}

impl SourceMessage {
    /// `split_id` is virtual, because Pub/Sub has no partitions. The metadata is only kept if
    /// `require_meta` is set, and its attributes only if `require_header` is set as well.
    pub(crate) fn from_pubsub_message(
        split_id: SplitId,
        received: ReceivedMessage,
        require_meta: bool,
        require_header: bool,
    ) -> Self {
        let message = received.message;

        let meta = if require_meta {
            SourceMeta::GooglePubsub(Box::new(GooglePubsubMeta {
                publish_time: message
                    .publish_time
                    .and_then(|t| parse_publish_time(t.seconds, t.nanos)),
                attributes: if require_header {
                    message.attributes
                } else {
                    HashMap::new()
                },
                ordering_key: Some(message.ordering_key).filter(|key| !key.is_empty()),
                message_id: message.message_id,
                delivery_attempt: received
                    .delivery_attempt
                    .and_then(|attempt| attempt.try_into().ok()),
            }))
        } else {
            SourceMeta::Empty
        };

        Self {
            key: None,
            payload: Some(message.data).filter(|data| !data.is_empty()),
            offset: received.ack_id,
            split_id,
            meta,
        }
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::types::{DataType, ToOwnedDatum};

    use super::*;

    fn meta() -> GooglePubsubMeta {
        GooglePubsubMeta {
            publish_time: parse_publish_time(1_700_000_000, 123_456_789),
            attributes: HashMap::from([
                ("b".to_owned(), "2".to_owned()),
                ("c".to_owned(), "".to_owned()),
                ("a".to_owned(), "1".to_owned()),
            ]),
            ordering_key: Some("order-1".to_owned()),
            message_id: "42".to_owned(),
            delivery_attempt: Some(3),
        }
    }

    #[test]
    fn test_extract_metadata() {
        let meta = meta();
        assert_eq!(
            meta.extract_timestamp(),
            Some(ScalarRefImpl::Timestamptz(
                Timestamptz::from_micros(1_700_000_000_123_456).unwrap()
            ))
        );
        assert_eq!(
            meta.extract_ordering_key(),
            Some(ScalarRefImpl::Bytea(b"order-1"))
        );
        assert_eq!(meta.extract_message_id(), Some(ScalarRefImpl::Utf8("42")));
        assert_eq!(
            meta.extract_delivery_attempt(),
            Some(ScalarRefImpl::Int32(3))
        );
    }

    #[test]
    fn test_extract_missing_metadata() {
        let meta = GooglePubsubMeta {
            publish_time: None,
            attributes: HashMap::new(),
            ordering_key: None,
            message_id: "42".to_owned(),
            delivery_attempt: None,
        };
        assert_eq!(meta.extract_timestamp(), None);
        assert_eq!(meta.extract_ordering_key(), None);
        assert_eq!(meta.extract_delivery_attempt(), None);
        assert_eq!(meta.extract_headers(), None);
        assert!(meta.extract_header_inner("a", None).is_none());
    }

    #[test]
    fn test_parse_invalid_publish_time() {
        assert_eq!(parse_publish_time(i64::MAX, 0), None);
        assert_eq!(parse_publish_time(0, -1), None);
        assert_eq!(parse_publish_time(0, i32::MAX), None);
        // `chrono` would accept these as a leap second and as years 0 and 10000.
        assert_eq!(parse_publish_time(59, 1_500_000_000), None);
        assert_eq!(parse_publish_time(-62_135_596_801, 0), None);
        assert_eq!(parse_publish_time(253_402_300_800, 0), None);

        assert!(parse_publish_time(-62_135_596_800, 0).is_some());
        assert!(parse_publish_time(253_402_300_799, 999_999_999).is_some());
    }

    #[test]
    fn test_extract_header_inner() {
        let meta = meta();
        let extract = |name: &str, data_type: Option<DataType>| {
            meta.extract_header_inner(name, data_type.map(|t| t.to_protobuf()).as_ref())
                .map(|datum| datum.to_owned_datum())
        };

        let bytea = |value: &[u8]| Some(Some(ScalarImpl::Bytea(value.into())));
        assert_eq!(extract("a", None), bytea(b"1"));
        assert_eq!(extract("a", Some(DataType::Bytea)), bytea(b"1"));
        assert_eq!(
            extract("a", Some(DataType::Varchar)),
            Some(Some(ScalarImpl::Utf8("1".into())))
        );
        // An empty value is not the same as a missing attribute.
        assert_eq!(extract("c", None), bytea(b""));
        assert_eq!(extract("unknown", None), None);
    }

    #[test]
    fn test_extract_headers_sorted_by_name() {
        let headers = meta().extract_headers().unwrap().unwrap().into_list();
        let expected = [("a", "1"), ("b", "2"), ("c", "")].map(|(name, value)| {
            Some(ScalarImpl::Struct(StructValue::new(vec![
                Some(ScalarImpl::Utf8(name.into())),
                Some(ScalarImpl::Bytea(value.as_bytes().into())),
            ])))
        });
        assert_eq!(
            headers,
            ListValue::from_datum_iter(&get_kafka_header_item_datatype(), expected)
        );
    }

    /// Creates a message without any field set. The client needs a connection, but does not use it.
    #[cfg(not(madsim))]
    async fn empty_received_message() -> ReceivedMessage {
        use gcloud_gax::conn::{ConnectionOptions, Environment};
        use gcloud_pubsub::apiv1::conn_pool::ConnectionManager;
        use gcloud_pubsub::apiv1::subscriber_client::SubscriberClient;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let environment = Environment::Emulator(listener.local_addr().unwrap().to_string());
        let connect = || async {
            ConnectionManager::new(1, "", &environment, &ConnectionOptions::default())
                .await
                .unwrap()
        };

        ReceivedMessage {
            message: Default::default(),
            ack_id: "ack-1".to_owned(),
            subscription: "subscription".to_owned(),
            subscriber_client: SubscriberClient::new(connect().await, connect().await),
            delivery_attempt: None,
        }
    }

    #[cfg(not(madsim))]
    fn into_source_message(received: ReceivedMessage) -> (SourceMessage, GooglePubsubMeta) {
        let message = SourceMessage::from_pubsub_message("0".into(), received, true, true);
        let SourceMeta::GooglePubsub(meta) = message.meta.clone() else {
            panic!("unexpected meta: {:?}", message.meta);
        };
        (message, *meta)
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_convert_received_message() {
        let mut received = empty_received_message().await;
        received.message.data = b"{}".to_vec();
        received.message.attributes = HashMap::from([("a".to_owned(), "1".to_owned())]);
        received.message.message_id = "42".to_owned();
        received.message.publish_time = Some(prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        });
        received.message.ordering_key = "order-1".to_owned();
        received.delivery_attempt = Some(3);

        let (message, meta) = into_source_message(received);
        assert_eq!(message.key, None);
        assert_eq!(message.payload.as_deref(), Some(b"{}".as_slice()));
        assert_eq!(message.offset, "ack-1");
        assert_eq!(&*message.split_id, "0");
        assert_eq!(meta.publish_time, Timestamptz::from_secs(1_700_000_000));
        assert_eq!(meta.attributes["a"], "1");
        assert_eq!(meta.ordering_key.as_deref(), Some("order-1"));
        assert_eq!(meta.message_id, "42");
        assert_eq!(meta.delivery_attempt, Some(3));
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_convert_received_message_without_data() {
        let mut received = empty_received_message().await;
        received.message.ordering_key = "order-1".to_owned();

        let (message, meta) = into_source_message(received);
        assert_eq!(message.key, None);
        assert_eq!(message.payload, None);
        // The ordering key does not make the message non-empty, so it is still skipped.
        assert!(message.is_cdc_heartbeat());
        assert_eq!(meta.publish_time, None);
        assert_eq!(meta.delivery_attempt, None);
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_drop_unused_metadata() {
        let mut received = empty_received_message().await;
        received.message.data = b"{}".to_vec();
        received.message.message_id = "42".to_owned();

        let message = SourceMessage::from_pubsub_message("0".into(), received, false, false);
        assert_eq!(message.payload.as_deref(), Some(b"{}".as_slice()));
        assert_eq!(message.offset, "ack-1");
        assert!(matches!(message.meta, SourceMeta::Empty));
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_drop_unused_attributes() {
        let mut received = empty_received_message().await;
        received.message.attributes = HashMap::from([("a".to_owned(), "1".to_owned())]);
        received.message.message_id = "42".to_owned();

        let message = SourceMessage::from_pubsub_message("0".into(), received, true, false);
        let SourceMeta::GooglePubsub(meta) = message.meta else {
            panic!("unexpected meta: {:?}", message.meta);
        };
        assert_eq!(meta.message_id, "42");
        assert!(meta.attributes.is_empty());
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_convert_received_message_without_ordering_key() {
        let mut received = empty_received_message().await;
        received.message.data = b"{}".to_vec();

        let (_, meta) = into_source_message(received);
        assert_eq!(meta.ordering_key, None);
    }
}
