// Copyright 2023 RisingWave Labs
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
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use futures::future::select_all;
use itertools::Itertools;
use reqwest::header::{
    AUTHORIZATION, COOKIE, HeaderMap, HeaderName, HeaderValue, PROXY_AUTHORIZATION,
};
use reqwest::{Method, Url, redirect};
use risingwave_common::util::retry::exponential_backoff;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use thiserror_ext::AsReport as _;
use tokio_retry::Retry;
use tokio_retry::strategy::jitter;

use super::util::*;
use crate::connector_common::ConfluentSchemaRegistryConnection;
use crate::schema::{InvalidOptionError, invalid_option_error};
use crate::with_options::Get;

pub const SCHEMA_REGISTRY_USERNAME: &str = "schema.registry.username";
pub const SCHEMA_REGISTRY_PASSWORD: &str = "schema.registry.password";
pub const SCHEMA_REGISTRY_CA_PEM_PATH: &str = "schema.registry.ca_pem_path";
/// Extra HTTP headers for every registry request, as `name1=value1;name2=value2`.
/// Prefer a `SECRET` when a value is a credential. Credential headers require HTTPS URLs.
pub const SCHEMA_REGISTRY_HEADER: &str = "schema.registry.header";

pub const SCHEMA_REGISTRY_MAX_DELAY_KEY: &str = "schema.registry.max.delay.sec";
pub const SCHEMA_REGISTRY_BACKOFF_DURATION_KEY: &str = "schema.registry.backoff.duration.ms";
pub const SCHEMA_REGISTRY_BACKOFF_FACTOR_KEY: &str = "schema.registry.backoff.factor";
pub const SCHEMA_REGISTRY_RETRIES_MAX_KEY: &str = "schema.registry.retries.max";

const DEFAULT_MAX_DELAY_SEC: u32 = 3;
const DEFAULT_BACKOFF_DURATION_MS: u64 = 100;
const DEFAULT_BACKOFF_FACTOR: u64 = 2;
const DEFAULT_RETRIES_MAX: usize = 3;

#[derive(Debug, Clone)]
struct SchemaRegistryRetryConfig {
    pub max_delay_sec: u32,
    pub backoff_duration_ms: u64,
    pub backoff_factor: u64,
    pub retries_max: usize,
}

impl Default for SchemaRegistryRetryConfig {
    fn default() -> Self {
        Self {
            max_delay_sec: DEFAULT_MAX_DELAY_SEC,
            backoff_duration_ms: DEFAULT_BACKOFF_DURATION_MS,
            backoff_factor: DEFAULT_BACKOFF_FACTOR,
            retries_max: DEFAULT_RETRIES_MAX,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SchemaRegistryConfig {
    username: Option<String>,
    password: Option<String>,
    ca_pem_path: Option<String>,
    header: Option<String>,

    retry_config: SchemaRegistryRetryConfig,
}

/// Parses `name1=value1;name2=value2`. Only the first `=` of a pair separates name and value.
fn parse_headers(header: &str) -> Result<HeaderMap, InvalidOptionError> {
    let mut headers = HeaderMap::new();
    for pair in header.split(';').map(str::trim).filter(|p| !p.is_empty()) {
        // Do not print the pair itself, since the value may be a credential.
        let (name, value) = pair.split_once('=').ok_or_else(|| {
            invalid_option_error!(
                "`{SCHEMA_REGISTRY_HEADER}` must look like `name1=value1;name2=value2`"
            )
        })?;
        let name = HeaderName::try_from(name.trim()).map_err(|_| {
            invalid_option_error!("invalid header name in `{SCHEMA_REGISTRY_HEADER}`")
        })?;
        let mut value = HeaderValue::try_from(value.trim()).map_err(|_| {
            invalid_option_error!("invalid value for header `{name}` in `{SCHEMA_REGISTRY_HEADER}`")
        })?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    Ok(headers)
}

impl<T: Get> From<&T> for SchemaRegistryConfig {
    fn from(props: &T) -> Self {
        SchemaRegistryConfig {
            username: props.get(SCHEMA_REGISTRY_USERNAME).cloned(),
            password: props.get(SCHEMA_REGISTRY_PASSWORD).cloned(),
            ca_pem_path: props.get(SCHEMA_REGISTRY_CA_PEM_PATH).cloned(),
            header: props.get(SCHEMA_REGISTRY_HEADER).cloned(),

            retry_config: SchemaRegistryRetryConfig {
                max_delay_sec: props
                    .get(SCHEMA_REGISTRY_MAX_DELAY_KEY)
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(DEFAULT_MAX_DELAY_SEC),
                backoff_duration_ms: props
                    .get(SCHEMA_REGISTRY_BACKOFF_DURATION_KEY)
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(DEFAULT_BACKOFF_DURATION_MS),
                backoff_factor: props
                    .get(SCHEMA_REGISTRY_BACKOFF_FACTOR_KEY)
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(DEFAULT_BACKOFF_FACTOR),
                retries_max: props
                    .get(SCHEMA_REGISTRY_RETRIES_MAX_KEY)
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(DEFAULT_RETRIES_MAX),
            },
        }
    }
}

/// An client for communication with schema registry
#[derive(Debug)]
pub struct Client {
    inner: reqwest::Client,
    url: Vec<Url>,
    username: Option<String>,
    password: Option<String>,

    retry_config: SchemaRegistryRetryConfig,
}

#[derive(Debug, thiserror::Error)]
#[error("all request confluent registry all timeout, {context}\n{}", errs.iter().map(|e| format!("\t{}", e.as_report())).join("\n"))]
pub struct ConcurrentRequestError {
    errs: Vec<itertools::Either<RequestError, tokio::task::JoinError>>,
    context: String,
}

type SrResult<T> = Result<T, ConcurrentRequestError>;

#[derive(thiserror::Error, Debug)]
pub enum SchemaRegistryClientError {
    #[error(transparent)]
    InvalidOption(#[from] InvalidOptionError),
    #[error("read ca file error: {0}")]
    ReadFile(#[source] std::io::Error),
    #[error("parse ca file error: {0}")]
    ParsePem(#[source] reqwest::Error),
    #[error("build schema registry client error: {0}")]
    Build(#[source] reqwest::Error),
}

impl TryFrom<&ConfluentSchemaRegistryConnection> for Client {
    type Error = InvalidOptionError;

    fn try_from(value: &ConfluentSchemaRegistryConnection) -> Result<Self, Self::Error> {
        let urls = handle_sr_list(value.url.as_str())?;

        Client::new(
            urls,
            &SchemaRegistryConfig {
                username: value.username.clone(),
                password: value.password.clone(),
                ..Default::default()
            },
        )
        .map_err(|e| match e {
            SchemaRegistryClientError::InvalidOption(e) => e,
            e => {
                invalid_option_error!("failed to create schema registry client: {}", e.as_report())
            }
        })
    }
}

impl Client {
    pub(crate) fn new(
        url: Vec<Url>,
        client_config: &SchemaRegistryConfig,
    ) -> Result<Self, SchemaRegistryClientError> {
        let valid_urls = url
            .iter()
            .map(|url| (url.cannot_be_a_base(), url))
            .filter(|(x, _)| !*x)
            .map(|(_, url)| url.clone())
            .collect_vec();
        if valid_urls.is_empty() {
            return Err(SchemaRegistryClientError::InvalidOption(
                invalid_option_error!(
                    "the following schema registry URLs are not valid base URLs: {}",
                    url.iter().join(" ")
                ),
            ));
        } else {
            tracing::debug!(
                "schema registry client will use url {:?} to connect",
                valid_urls
            );
        }

        let mut client_builder = reqwest::Client::builder();
        if let Some(ca_path) = client_config.ca_pem_path.as_ref() {
            if ca_path.eq_ignore_ascii_case("ignore") {
                client_builder = client_builder.danger_accept_invalid_certs(true);
            } else {
                client_builder = client_builder.add_root_certificate(
                    reqwest::Certificate::from_pem(
                        &std::fs::read(ca_path).map_err(SchemaRegistryClientError::ReadFile)?,
                    )
                    .map_err(SchemaRegistryClientError::ParsePem)?,
                );
            }
        }

        if let Some(header) = client_config.header.as_ref() {
            let headers = parse_headers(header)?;
            if client_config.username.is_some() && headers.contains_key(AUTHORIZATION) {
                return Err(SchemaRegistryClientError::InvalidOption(
                    invalid_option_error!(
                        "`{SCHEMA_REGISTRY_HEADER}` must not set `Authorization` together with `{SCHEMA_REGISTRY_USERNAME}`"
                    ),
                ));
            }
            if [AUTHORIZATION, PROXY_AUTHORIZATION, COOKIE]
                .iter()
                .any(|name| headers.contains_key(name))
                && valid_urls.iter().any(|url| url.scheme() != "https")
            {
                return Err(SchemaRegistryClientError::InvalidOption(
                    invalid_option_error!(
                        "`{SCHEMA_REGISTRY_HEADER}` must not set a credential header (`Authorization`, `Proxy-Authorization` or `Cookie`) unless every schema registry URL uses HTTPS"
                    ),
                ));
            }
            // `reqwest` only drops well-known credential headers when redirected to another origin,
            // so do not follow such a redirect with user-defined headers.
            client_builder =
                client_builder
                    .default_headers(headers)
                    .redirect(redirect::Policy::custom(|attempt| {
                        let previous = attempt.previous().last().map(Url::origin);
                        if previous.is_some_and(|origin| origin != attempt.url().origin()) {
                            attempt.error(
                                "redirect to another origin is not allowed with custom headers",
                            )
                        } else {
                            redirect::Policy::default().redirect(attempt)
                        }
                    }));
        }

        let inner = client_builder
            .build()
            .map_err(SchemaRegistryClientError::Build)?;

        Ok(Client {
            inner,
            url: valid_urls,
            username: client_config.username.clone(),
            password: client_config.password.clone(),
            retry_config: client_config.retry_config.clone(),
        })
    }

    async fn concurrent_req<'a, T>(
        &'a self,
        method: Method,
        path: &'a [&'a (impl AsRef<str> + ?Sized + Debug + ToString)],
    ) -> SrResult<T>
    where
        T: DeserializeOwned + Send + Sync + 'static,
    {
        let mut fut_req = Vec::with_capacity(self.url.len());
        let mut errs = Vec::with_capacity(self.url.len());
        let ctx = Arc::new(SchemaRegistryCtx {
            username: self.username.clone(),
            password: self.password.clone(),
            client: self.inner.clone(),
            path: path.iter().map(|p| p.to_string()).collect_vec(),
        });
        tracing::debug!("retry config: {:?}", self.retry_config);

        let retry_strategy = exponential_backoff(
            Duration::from_millis(self.retry_config.backoff_duration_ms),
            self.retry_config.backoff_factor,
            Duration::from_secs(self.retry_config.max_delay_sec as u64),
        )
        .take(self.retry_config.retries_max)
        .map(jitter);

        for url in &self.url {
            let url_clone = url.clone();
            let ctx_clone = ctx.clone();
            let method_clone = method.clone();

            let retry_future = Retry::spawn(retry_strategy.clone(), move || {
                let ctx = ctx_clone.clone();
                let url = url_clone.clone();
                let method = method_clone.clone();
                async move { req_inner(ctx, url, method).await }
            });

            fut_req.push(tokio::spawn(retry_future));
        }

        while !fut_req.is_empty() {
            let (result, _index, remaining) = select_all(fut_req).await;
            match result {
                Ok(Ok(res)) => {
                    let _ = remaining.iter().map(|ele| ele.abort());
                    return Ok(res);
                }
                Ok(Err(e)) => errs.push(itertools::Either::Left(e)),
                Err(e) => errs.push(itertools::Either::Right(e)),
            }
            fut_req = remaining;
        }

        Err(ConcurrentRequestError {
            errs,
            context: format!("req path {:?}, urls {}", path, self.url.iter().join(" ")),
        })
    }

    /// get schema by id
    pub async fn get_schema_by_id(&self, id: i32) -> SrResult<ConfluentSchema> {
        let res: GetByIdResp = self
            .concurrent_req(Method::GET, &["schemas", "ids", &id.to_string()])
            .await?;
        Ok(ConfluentSchema {
            id,
            content: res.schema,
        })
    }

    /// get the latest schema of the subject
    pub async fn get_schema_by_subject(&self, subject: &str) -> SrResult<ConfluentSchema> {
        self.get_subject(subject).await.map(|s| s.schema)
    }

    // used for connection validate, just check if request is ok
    pub async fn validate_connection(&self) -> SrResult<()> {
        #[derive(Debug, Deserialize)]
        struct GetConfigResp {
            #[serde(rename = "compatibilityLevel")]
            _compatibility_level: String,
        }

        let _: GetConfigResp = self.concurrent_req(Method::GET, &["config"]).await?;
        Ok(())
    }

    /// get the latest version of the subject
    pub async fn get_subject(&self, subject: &str) -> SrResult<Subject> {
        let res: GetBySubjectResp = self
            .concurrent_req(Method::GET, &["subjects", subject, "versions", "latest"])
            .await?;
        tracing::debug!("update schema: {:?}", res);
        Ok(Subject {
            schema: ConfluentSchema {
                id: res.id,
                content: res.schema,
            },
            version: res.version,
            name: res.subject,
        })
    }

    /// get the latest version of the subject and all it's references(deps)
    pub async fn get_subject_and_references(
        &self,
        subject: &str,
    ) -> SrResult<(Subject, Vec<Subject>)> {
        let mut subjects = vec![];
        let mut visited = HashSet::new();
        let mut queue = vec![(subject.to_owned(), "latest".to_owned())];
        // use bfs to get all references
        while let Some((subject, version)) = queue.pop() {
            let res: GetBySubjectResp = self
                .concurrent_req(Method::GET, &["subjects", &subject, "versions", &version])
                .await?;
            let ref_subject = Subject {
                schema: ConfluentSchema {
                    id: res.id,
                    content: res.schema,
                },
                version: res.version,
                name: res.subject.clone(),
            };
            subjects.push(ref_subject);
            visited.insert(res.subject);
            queue.extend(
                res.references
                    .into_iter()
                    .filter(|r| !visited.contains(&r.subject))
                    .map(|r| (r.subject, r.version.to_string())),
            );
        }
        let origin_subject = subjects.remove(0);

        Ok((origin_subject, subjects))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_headers() {
        let headers = parse_headers("X-Registry-GroupId=orders; X-Token=a=b;").unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(headers["x-registry-groupid"], "orders");
        assert_eq!(headers["x-token"], "a=b");

        assert!(parse_headers("").unwrap().is_empty());
        for invalid in [
            "no-separator",
            "=value",
            "bad name=value",
            "name=bad\nvalue",
        ] {
            let err = parse_headers(invalid).unwrap_err().to_string();
            assert!(err.contains(SCHEMA_REGISTRY_HEADER), "{err}");
        }
    }

    #[test]
    fn test_authorization_header_conflicts_with_username() {
        let config = SchemaRegistryConfig {
            username: Some("user".to_owned()),
            header: Some("authorization=Bearer token".to_owned()),
            ..Default::default()
        };
        let url = "http://127.0.0.1:1".parse().unwrap();
        let err = Client::new(vec![url], &config).unwrap_err().to_string();
        assert!(err.contains("must not set `Authorization`"), "{err}");
        assert!(!err.contains("token"), "{err}");
    }

    #[test]
    fn test_credential_header_requires_https() {
        let new_client = |urls: &[&str], header: &str| {
            let config = SchemaRegistryConfig {
                header: Some(header.to_owned()),
                ..Default::default()
            };
            let urls = urls.iter().map(|u| u.parse().unwrap()).collect();
            Client::new(urls, &config)
        };

        for header in [
            "Authorization=Bearer token",
            "Proxy-Authorization=Basic token",
            "Cookie=session=token",
        ] {
            for urls in [
                &["http://registry.example.com:8081"][..],
                &[
                    "https://registry.example.com:8081",
                    "http://registry.example.com:8082",
                ][..],
            ] {
                let err = new_client(urls, header).unwrap_err().to_string();
                assert!(err.contains(SCHEMA_REGISTRY_HEADER), "{err}");
                assert!(err.contains("HTTPS"), "{err}");
                assert!(!err.contains("token"), "{err}");
            }
        }

        new_client(
            &["http://registry.example.com:8081"],
            "X-Test-A=1;X-Test-B=2",
        )
        .unwrap();
        new_client(
            &["https://registry.example.com:8081"],
            "Authorization=Bearer token",
        )
        .unwrap();
    }

    #[cfg(not(madsim))]
    #[test]
    fn test_credential_header_over_http_sends_no_request() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let config = SchemaRegistryConfig {
            header: Some("Authorization=Bearer disposable-test-token".to_owned()),
            ..Default::default()
        };

        let err = Client::new(vec![format!("http://{addr}").parse().unwrap()], &config)
            .unwrap_err()
            .to_string();
        assert!(!err.contains("disposable-test-token"), "{err}");
        let accepted = listener.accept().map(|_| ());
        assert_eq!(accepted.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_credential_header_over_http_fetch_sends_no_request() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let format_options = [
            (crate::schema::SCHEMA_REGISTRY_KEY, format!("http://{addr}")),
            (
                SCHEMA_REGISTRY_HEADER,
                "Authorization=Bearer disposable-test-token".to_owned(),
            ),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();

        // The timeout only matters if a request is sent: nothing answers it.
        let fetch =
            crate::schema::protobuf::fetch_from_registry("test.Order", &format_options, "order");
        let result = tokio::time::timeout(Duration::from_secs(5), fetch).await;
        assert!(matches!(result, Ok(Err(_))), "{result:?}");
        let accepted = listener.accept().map(|_| ());
        assert_eq!(accepted.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }
}
