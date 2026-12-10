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

use std::sync::Arc;
use std::time::Duration;

use opendal::layers::LoggingLayer;
use opendal::services::S3;
use opendal::{HttpTransporter, OperationContext, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;
use risingwave_common::config::ObjectStoreConfig;
use thiserror_ext::AsReport as _;

use super::rotating_transport::RotatingTransport;
use super::{MediaType, OpendalObjectStore, new_operator};
use crate::object::object_metrics::ObjectStoreMetrics;
use crate::object::{ObjectError, ObjectResult};

impl OpendalObjectStore {
    /// create opendal s3 engine.
    pub fn new_s3_engine(
        bucket: String,
        config: Arc<ObjectStoreConfig>,
        metrics: Arc<ObjectStoreMetrics>,
    ) -> ObjectResult<Self> {
        // Create s3 builder.
        let mut builder = S3::default().bucket(&bucket);

        let s3_endpoint = std::env::var("RW_S3_ENDPOINT").ok();
        let is_force_path_style = std::env::var("RW_IS_FORCE_PATH_STYLE").ok();

        // For AWS S3, there is no need to set an endpoint; for other S3 compatible object stores, it is necessary to set this field.
        if let Some(endpoint_url) = &s3_endpoint {
            builder = builder.endpoint(endpoint_url);
        }

        if Self::should_enable_virtual_host_style(
            &bucket,
            s3_endpoint.as_deref(),
            is_force_path_style.as_deref(),
        ) {
            builder = builder.enable_virtual_host_style();
        }

        let transport = Self::new_http_transport(config.clone())?;

        let op = new_operator(
            &config,
            Operator::new(builder)?
                .with_context(OperationContext::new().with_http_transport(transport))
                .layer(LoggingLayer::default()),
        );

        Ok(Self {
            op,
            media_type: MediaType::S3,
            config,
            metrics,
        })
    }

    fn should_enable_virtual_host_style(
        bucket: &str,
        s3_endpoint: Option<&str>,
        is_force_path_style: Option<&str>,
    ) -> bool {
        if is_force_path_style.is_some() {
            return false;
        }

        let is_http_endpoint =
            s3_endpoint.is_some_and(|url| url.trim().to_ascii_lowercase().starts_with("http://"));

        if bucket.contains('.') && !is_http_endpoint {
            tracing::warn!(
                "S3 bucket '{}' contains '.', which is incompatible with virtual-hosted-style addressing over HTTPS; falling back to path-style addressing.",
                bucket
            );
            return false;
        }

        true
    }

    /// Creates a minio client. The server should be like `minio://key:secret@address:port/bucket`.
    pub fn new_minio_engine(
        server: &str,
        config: Arc<ObjectStoreConfig>,
        metrics: Arc<ObjectStoreMetrics>,
    ) -> ObjectResult<Self> {
        let server = server.strip_prefix("minio://").unwrap();
        let (access_key_id, rest) = server.split_once(':').unwrap();
        let (secret_access_key, mut rest) = rest.split_once('@').unwrap();

        let endpoint_prefix = if let Some(rest_stripped) = rest.strip_prefix("https://") {
            rest = rest_stripped;
            "https://"
        } else if let Some(rest_stripped) = rest.strip_prefix("http://") {
            rest = rest_stripped;
            "http://"
        } else {
            "http://"
        };
        let (address, bucket) = rest.split_once('/').unwrap();
        let builder = S3::default()
            .bucket(bucket)
            .region("custom")
            .access_key_id(access_key_id)
            .secret_access_key(secret_access_key)
            .endpoint(&format!("{}{}", endpoint_prefix, address))
            .disable_config_load();

        let transport = Self::new_http_transport(config.clone())?;

        let op = new_operator(
            &config,
            Operator::new(builder)?
                .with_context(OperationContext::new().with_http_transport(transport))
                .layer(LoggingLayer::default()),
        );

        Ok(Self {
            op,
            media_type: MediaType::Minio,
            config,
            metrics,
        })
    }

    fn new_http_transport(config: Arc<ObjectStoreConfig>) -> ObjectResult<HttpTransporter> {
        match config.s3.http_client_rotation_interval_ms {
            None => Ok(HttpTransporter::new(ReqwestTransport::new(
                Self::new_http_client(&config)?,
            ))),
            Some(interval_ms) => Ok(HttpTransporter::new(RotatingTransport::new(
                move || {
                    Self::new_http_client(&config)
                        .map(ReqwestTransport::new)
                        .map_err(|err| {
                            opendal::Error::new(
                                opendal::ErrorKind::Unexpected,
                                "failed to build rotating HTTP client",
                            )
                            .set_source(err)
                        })
                },
                Duration::from_millis(interval_ms),
            )?)),
        }
    }

    pub fn new_http_client(config: &ObjectStoreConfig) -> ObjectResult<reqwest::Client> {
        let mut client_builder = reqwest::ClientBuilder::new();

        if let Some(keepalive_ms) = config.s3.keepalive_ms.as_ref() {
            client_builder = client_builder.tcp_keepalive(Duration::from_millis(*keepalive_ms));
        }

        if let Some(nodelay) = config.s3.nodelay.as_ref() {
            client_builder = client_builder.tcp_nodelay(*nodelay);
        }
        client_builder.build().map_err(|e| {
            ObjectError::internal(format!("failed to build HTTP client: {}", e.as_report()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dotted_bucket_defaults_to_path_style_on_aws() {
        let bucket = "risingwave.us-east-1.dev";
        let s3_endpoint = None;
        let is_force_path_style = None;

        let enabled = OpendalObjectStore::should_enable_virtual_host_style(
            bucket,
            s3_endpoint,
            is_force_path_style,
        );
        assert!(!enabled);
    }

    #[test]
    fn test_dotted_bucket_falls_back_to_path_style_on_https_endpoint() {
        let bucket = "risingwave.us-east-1.dev";
        let s3_endpoint = Some("https://s3.us-east-1.amazonaws.com");
        let is_force_path_style = None;
        let enabled = OpendalObjectStore::should_enable_virtual_host_style(
            bucket,
            s3_endpoint,
            is_force_path_style,
        );
        assert!(!enabled);
    }

    #[test]
    fn test_dotted_bucket_preserves_virtual_host_style_on_http_endpoint() {
        let bucket = "risingwave.us-east-1.dev";
        let s3_endpoint = Some("http://127.0.0.1:9000");
        let is_force_path_style = None;

        let enabled = OpendalObjectStore::should_enable_virtual_host_style(
            bucket,
            s3_endpoint,
            is_force_path_style,
        );
        assert!(enabled);
    }

    #[test]
    fn test_plain_bucket_uses_virtual_host_style() {
        let bucket = "risingwave-bucket";
        let s3_endpoint = None;
        let is_force_path_style = None;
        let enabled = OpendalObjectStore::should_enable_virtual_host_style(
            bucket,
            s3_endpoint,
            is_force_path_style,
        );
        assert!(enabled);
    }

    #[test]
    fn test_force_path_style_overrides_http_endpoint() {
        let bucket = "risingwave.us-east-1.dev";
        let s3_endpoint = Some("http://127.0.0.1:9000");
        let is_force_path_style = Some("true");

        let enabled = OpendalObjectStore::should_enable_virtual_host_style(
            bucket,
            s3_endpoint,
            is_force_path_style,
        );
        assert!(!enabled);
    }
}
