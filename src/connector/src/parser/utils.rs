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

use std::borrow::Cow;
use std::collections::BTreeMap;

use anyhow::Context;
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use reqwest::Url;
use risingwave_common::bail;
use risingwave_common::types::{Datum, DatumCow, DatumRef, ScalarRefImpl};
use risingwave_pb::data::DataType as PbDataType;

use crate::aws_utils::load_file_descriptor_from_s3;
use crate::connector_common::{AwsAuthProps, GcsAuthProps};
use crate::error::ConnectorResult;
use crate::source::SourceMeta;

macro_rules! log_error {
    ($name:expr, $err:expr, $message:expr) => {
        if let Ok(suppressed_count) = LOG_SUPPRESSOR.check() {
            tracing::error!(
                column = $name,
                error = %$err.as_report(),
                suppressed_count,
                $message,
            );
        }
    };
}
pub(crate) use log_error;

fn get_topic<'a>(
    props: &'a BTreeMap<String, String>,
    connector_topic_key: &str,
) -> ConnectorResult<&'a String> {
    const TOPIC_KEY: &str = "topic";

    if let Some(topic) = props.get(connector_topic_key) {
        return Ok(topic);
    }
    if let Some(topic) = props.get(TOPIC_KEY) {
        return Ok(topic);
    }

    bail!("Must specify '{}' or '{}'", connector_topic_key, TOPIC_KEY)
}

/// Get the Kafka topic name.
pub(super) fn get_kafka_topic(props: &BTreeMap<String, String>) -> ConnectorResult<&String> {
    get_topic(props, "kafka.topic")
}

/// Get the Pulsar topic name.
pub(super) fn get_pulsar_topic(props: &BTreeMap<String, String>) -> ConnectorResult<&String> {
    get_topic(props, "pulsar.topic")
}

/// download bytes from http(s) url
pub(super) async fn download_from_http(location: &Url) -> ConnectorResult<Bytes> {
    let res = reqwest::get(location.clone())
        .await
        .with_context(|| format!("failed to make request to {location}"))?
        .error_for_status()
        .with_context(|| format!("http request failed for {location}"))?;

    let bytes = res
        .bytes()
        .await
        .with_context(|| format!("failed to read HTTP body of {location}"))?;

    Ok(bytes)
}

// For parser that doesn't support key currently
#[macro_export]
macro_rules! only_parse_payload {
    ($self:ident, $payload:ident, $writer:ident) => {
        if let Some(payload) = $payload {
            $self.parse_inner(payload, $writer).await
        } else {
            risingwave_common::bail!("empty payload with non-empty key")
        }
    };
}

/// Load raw bytes from:
/// * local file, for on-premise or testing.
/// * http/https, for common usage.
/// * s3 file location format: <s3://bucket_name/file_name>
/// * gcs file location format: <gs://bucket_name/file_name>
pub(super) async fn bytes_from_url(
    url: &Url,
    aws_config: Option<&AwsAuthProps>,
    gcs_config: Option<&GcsAuthProps>,
) -> ConnectorResult<Vec<u8>> {
    match url.scheme() {
        // TODO(Tao): support local file only when it's compiled in debug mode.
        "file" => {
            let path = url
                .to_file_path()
                .ok()
                .with_context(|| format!("illegal path: {url}"))?;
            Ok(std::fs::read(&path)
                .with_context(|| format!("failed to read file from `{}`", path.display()))?)
        }
        "https" | "http" => Ok(download_from_http(url).await?.into()),
        "s3" if let Some(aws_config) = aws_config => {
            load_file_descriptor_from_s3(url, aws_config).await
        }
        "gs" if let Some(gcs_config) = gcs_config => load_file_from_gcs(url, gcs_config).await,
        scheme => bail!("path scheme `{scheme}` is not supported"),
    }
}

/// The object key of an `s3://` or `gs://` URL. `Url` keeps the path percent-encoded,
/// and the storage clients encode the key again.
pub(crate) fn object_key(url: &Url) -> ConnectorResult<Cow<'_, str>> {
    let encoded = url
        .path()
        .strip_prefix('/')
        .with_context(|| format!("url {url} should have a '/' at the start of path"))?;
    let key = percent_decode_str(encoded)
        .decode_utf8()
        .with_context(|| format!("object key in `{url}` is not valid UTF-8"))?;
    Ok(key)
}

async fn load_file_from_gcs(url: &Url, config: &GcsAuthProps) -> ConnectorResult<Vec<u8>> {
    let bucket = url
        .host_str()
        .with_context(|| format!("illegal file path {url}"))?;
    let key = object_key(url)?;
    let operator = config.build_operator(bucket)?;
    let buffer = operator
        .read(&key)
        .await
        .with_context(|| format!("failed to read file from gcs at `{url}`"))?;
    Ok(buffer.to_vec())
}

pub fn extract_timestamp_from_meta(meta: &SourceMeta) -> DatumRef<'_> {
    match meta {
        SourceMeta::Kafka(kafka_meta) => kafka_meta.extract_timestamp(),
        SourceMeta::DebeziumCdc(cdc_meta) => cdc_meta.extract_timestamp(),
        SourceMeta::Kinesis(kinesis_meta) => kinesis_meta.extract_timestamp(),
        _ => None,
    }
}

pub fn extract_headers_from_meta(meta: &SourceMeta) -> Option<Datum> {
    match meta {
        SourceMeta::Kafka(kafka_meta) => kafka_meta.extract_headers(), /* expect output of type `array[struct<varchar, bytea>]` */
        SourceMeta::Pulsar(pulsar_meta) => pulsar_meta.extract_headers(), /* expect output of type `array[struct<varchar, bytea>]` */
        SourceMeta::Nats(nats_meta) => nats_meta.extract_headers(), /* expect output of type `array[struct<varchar, bytea>]` */
        _ => None,
    }
}

pub fn extract_pulsar_message_id_data_from_meta(meta: &SourceMeta) -> Option<DatumRef<'_>> {
    match meta {
        SourceMeta::Pulsar(pulsar_meta) => pulsar_meta
            .ack_message_id
            .as_ref()
            .map(|message_id| Some(ScalarRefImpl::Bytea(message_id))),
        _ => None,
    }
}

pub fn extract_header_inner_from_meta<'a>(
    meta: &'a SourceMeta,
    inner_field: &str,
    data_type: Option<&PbDataType>,
) -> Option<DatumCow<'a>> {
    match meta {
        SourceMeta::Kafka(kafka_meta) => kafka_meta.extract_header_inner(inner_field, data_type), /* expect output of type `bytea` or `varchar` */
        SourceMeta::Pulsar(pulsar_meta) => pulsar_meta.extract_header_inner(inner_field, data_type),
        SourceMeta::Nats(nats_meta) => nats_meta.extract_header_inner(inner_field, data_type), /* expect output of type `bytea` or `varchar` */
        _ => None,
    }
}

pub fn extract_subject_from_meta(meta: &SourceMeta) -> Option<DatumRef<'_>> {
    match meta {
        SourceMeta::Nats(nats_meta) => Some(nats_meta.extract_subject()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use async_nats::HeaderMap;
    use risingwave_common::types::{DataType, ScalarImpl, ToOwnedDatum};
    use thiserror_ext::AsReport;

    use super::*;
    use crate::source::nats::source::NatsMeta;

    fn nats_meta(subject: &str, headers: Option<HeaderMap>) -> SourceMeta {
        SourceMeta::Nats(NatsMeta {
            subject: subject.to_owned(),
            headers,
        })
    }

    #[test]
    fn extract_headers_from_meta_dispatches_to_nats() {
        let mut headers = HeaderMap::new();
        headers.insert("k", "v");
        let meta = nats_meta("subj", Some(headers));

        let datum = extract_headers_from_meta(&meta).expect("outer Option");
        assert!(matches!(datum, Some(ScalarImpl::List(_))));
    }

    #[test]
    fn extract_header_inner_from_meta_dispatches_to_nats() {
        let mut headers = HeaderMap::new();
        headers.insert("trace", "abc");
        let meta = nats_meta("subj", Some(headers));
        let pb = DataType::Varchar.to_protobuf();

        let result = extract_header_inner_from_meta(&meta, "trace", Some(&pb))
            .unwrap()
            .to_owned_datum();
        assert_eq!(result, Some(ScalarImpl::Utf8("abc".into())));
    }

    #[test]
    fn test_object_key_is_percent_decoded() {
        for (location, key) in [
            ("gs://bucket/dir/schema.pb", "dir/schema.pb"),
            ("gs://bucket/dir/my schema.pb", "dir/my schema.pb"),
            ("s3://bucket/dir/my%20schema.pb", "dir/my schema.pb"),
            ("s3://bucket/a%23b%3Fc.pb", "a#b?c.pb"),
            ("gs://bucket/🌊.pb", "🌊.pb"),
            ("s3://bucket/a+b%25.pb", "a+b%.pb"),
        ] {
            let url = Url::parse(location).unwrap();
            assert_eq!(object_key(&url).unwrap(), key, "{location}");
        }

        let url = Url::parse("gs://bucket/%FF.pb").unwrap();
        assert!(object_key(&url).is_err());
    }

    #[tokio::test]
    async fn test_bytes_from_gs_url_requires_gcs_config() {
        let url = Url::parse("gs://bucket/schema.pb").unwrap();
        let err = bytes_from_url(&url, None, None).await.unwrap_err();
        assert!(
            err.to_report_string()
                .contains("path scheme `gs` is not supported"),
            "{err:?}"
        );
    }

    /// Set `RW_TEST_GCS_SCHEMA_LOCATION` to a `gs://` URL readable by the ambient Google credentials.
    #[tokio::test]
    #[ignore]
    async fn test_bytes_from_gs_url() {
        let url = Url::parse(&std::env::var("RW_TEST_GCS_SCHEMA_LOCATION").unwrap()).unwrap();
        let config = GcsAuthProps {
            credential: None,
            service_account: None,
        };
        let bytes = bytes_from_url(&url, None, Some(&config)).await.unwrap();
        assert!(!bytes.is_empty());
    }
}
