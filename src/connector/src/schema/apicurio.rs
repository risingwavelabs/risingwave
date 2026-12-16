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

//! Loads Protobuf schemas from [Apicurio Registry](https://www.apicur.io/registry/) 3.x through its
//! core API (`/apis/registry/v3`). Unlike the Confluent-compatible API, it returns the group of each
//! reference, so a schema can import files from other groups.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use anyhow::Context;
use prost_reflect::DescriptorPool;
use reqwest::{Client as HttpClient, StatusCode, Url};
use risingwave_common::bail;
use risingwave_common::util::retry::exponential_backoff;
use risingwave_connector_codec::common::protobuf::compile_pb;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use thiserror_ext::AsReport;
use tokio_retry::RetryIf;
use tokio_retry::strategy::jitter;

use super::{AWS_GLUE_SCHEMA_ARN_KEY, SCHEMA_LOCATION_KEY, SCHEMA_REGISTRY_KEY};
use crate::error::ConnectorResult;

pub const APICURIO_PREFIX: &str = "schema.apicurio.";
const URL_KEY: &str = "schema.apicurio.url";
const GROUP_KEY: &str = "schema.apicurio.group";
const ARTIFACT_KEY: &str = "schema.apicurio.artifact";
const VERSION_KEY: &str = "schema.apicurio.version";
const WIRE_FORMAT_KEY: &str = "schema.apicurio.wire.format";

const DEFAULT_GROUP: &str = "default";
const LATEST_VERSION: &str = "branch=latest";
/// The name of the main file when compiling. An artifact ID is not an import path, and could be the
/// same as the path of an import.
const MAIN_FILE: &str = "__apicurio_main.proto";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_DELAY_MS: u64 = 100;
const MAX_RETRY_DELAY: Duration = Duration::from_secs(3);
const MAX_RETRIES: usize = 3;

/// Whether any `schema.apicurio.*` option is set. The options are checked by
/// [`ApicurioConfig::from_options`].
pub fn uses_apicurio<'a>(mut keys: impl Iterator<Item = &'a String>) -> bool {
    keys.any(|key| key.starts_with(APICURIO_PREFIX))
}

#[derive(Debug, Clone)]
pub struct ApicurioConfig {
    url: Url,
    main: Coordinates,
    /// Whether messages have the Confluent header. By default, they are plain Protobuf.
    pub confluent_header: bool,
}

impl ApicurioConfig {
    pub fn from_options(options: &BTreeMap<String, String>) -> ConnectorResult<Option<Self>> {
        if !uses_apicurio(options.keys()) {
            return Ok(None);
        }
        for key in options.keys() {
            if key.starts_with(APICURIO_PREFIX)
                && ![
                    URL_KEY,
                    GROUP_KEY,
                    ARTIFACT_KEY,
                    VERSION_KEY,
                    WIRE_FORMAT_KEY,
                ]
                .contains(&key.as_str())
            {
                bail!("unsupported Apicurio option `{key}`");
            }
            if [
                SCHEMA_LOCATION_KEY,
                SCHEMA_REGISTRY_KEY,
                AWS_GLUE_SCHEMA_ARN_KEY,
            ]
            .contains(&key.as_str())
                || key.starts_with("schema.registry.")
                || key.starts_with("schema.pulsar.")
            {
                bail!("`{key}` cannot be combined with `{APICURIO_PREFIX}*` options");
            }
            if key.starts_with(APICURIO_PREFIX) && options[key].is_empty() {
                bail!("`{key}` must not be empty");
            }
        }

        let required = |key: &str| {
            options
                .get(key)
                .with_context(|| format!("`{key}` is required to use Apicurio Registry"))
        };
        let or_default = |key: &str, default: &str| {
            options
                .get(key)
                .cloned()
                .unwrap_or_else(|| default.to_owned())
        };

        let url = Url::parse(required(URL_KEY)?)
            .with_context(|| format!("`{URL_KEY}` is not a valid URL"))?;
        if !matches!(url.scheme(), "http" | "https") {
            bail!("`{URL_KEY}` must use HTTP or HTTPS");
        }
        if !url.username().is_empty() || url.password().is_some() {
            bail!("`{URL_KEY}` must not contain credentials");
        }
        if url.query().is_some() || url.fragment().is_some() {
            bail!("`{URL_KEY}` must not contain a query or fragment");
        }

        Ok(Some(Self {
            url,
            main: Coordinates {
                group: or_default(GROUP_KEY, DEFAULT_GROUP),
                artifact: required(ARTIFACT_KEY)?.clone(),
                version: or_default(VERSION_KEY, LATEST_VERSION),
            },
            confluent_header: match or_default(WIRE_FORMAT_KEY, "none").as_str() {
                "none" => false,
                "confluent" => true,
                other => {
                    bail!("`{WIRE_FORMAT_KEY}` must be `none` or `confluent`, but got `{other}`")
                }
            },
        }))
    }
}

/// Identifies one version of a schema.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Coordinates {
    group: String,
    artifact: String,
    version: String,
}

impl std::fmt::Display for Coordinates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "artifact `{}` version `{}` in group `{}`",
            self.artifact, self.version, self.group
        )
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VersionMetadata {
    version: String,
    artifact_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reference {
    /// The import path.
    name: String,
    group_id: Option<String>,
    artifact_id: String,
    version: String,
}

/// The error body of the core API.
#[derive(Debug, Deserialize)]
struct ProblemDetails {
    title: String,
}

#[derive(Debug, thiserror::Error)]
enum RequestError {
    #[error("failed to send request")]
    Send(#[source] reqwest::Error),
    #[error("failed to read response body")]
    Body(#[source] reqwest::Error),
    #[error("HTTP status {status}: {message}")]
    Status { status: StatusCode, message: String },
}

impl RequestError {
    fn is_retryable(&self) -> bool {
        match self {
            Self::Send(_) | Self::Body(_) => true,
            Self::Status { status, .. } => {
                *status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
            }
        }
    }
}

/// A file name, which is the import path for references, and its content.
type ProtoFile = (String, String);

/// Loads the schema and all files that it imports, directly or not.
pub async fn load_protobuf(config: &ApicurioConfig) -> ConnectorResult<DescriptorPool> {
    let (main, imports) = fetch_files(config).await?;
    let fd_set =
        compile_pb(main, imports).with_context(|| format!("failed to compile {}", config.main))?;
    Ok(DescriptorPool::from_file_descriptor_set(fd_set)
        .context("failed to convert fd set to descriptor pool")?)
}

async fn fetch_files(config: &ApicurioConfig) -> ConnectorResult<(ProtoFile, Vec<ProtoFile>)> {
    let client = Client {
        inner: HttpClient::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("failed to build Apicurio Registry client")?,
        url: config.url.clone(),
    };

    let main = client.resolve_version(config.main.clone()).await?;
    let mut files = vec![];
    let mut seen: HashMap<String, Coordinates> = HashMap::new();
    let mut queue = VecDeque::from([(MAIN_FILE.to_owned(), main)]);
    while let Some((name, coordinates)) = queue.pop_front() {
        let (content, references) = tokio::try_join!(
            client.get(&coordinates, &["content"]),
            client.get_json::<Vec<Reference>>(&coordinates, &["references"]),
        )?;
        files.push((name, content));

        for reference in references {
            let target = Coordinates {
                group: reference.group_id.unwrap_or_else(|| DEFAULT_GROUP.into()),
                artifact: reference.artifact_id,
                version: reference.version,
            };
            match seen.get(&reference.name) {
                None => {
                    seen.insert(reference.name.clone(), target.clone());
                    queue.push_back((reference.name, target));
                }
                Some(used) if *used == target => {}
                // Files can be registered against different versions of a common import, but only
                // one file can be compiled per path. Use the first one found, which is the one
                // closest to the main schema.
                Some(used)
                    if (&used.group, &used.artifact) == (&target.group, &target.artifact) =>
                {
                    tracing::warn!(
                        import = reference.name,
                        used = used.version,
                        ignored = target.version,
                        "Protobuf import references several versions in Apicurio Registry"
                    );
                }
                Some(used) => bail!(
                    "import `{}` is ambiguous: it references both {used} and {target}",
                    reference.name
                ),
            }
        }
    }
    let main_file = files.remove(0);
    Ok((main_file, files))
}

struct Client {
    inner: HttpClient,
    url: Url,
}

impl Client {
    /// Replaces a branch with its current version, so that the content and the references are read
    /// from the same version.
    async fn resolve_version(&self, coordinates: Coordinates) -> ConnectorResult<Coordinates> {
        let metadata: VersionMetadata = self.get_json(&coordinates, &[]).await?;
        if metadata.artifact_type != "PROTOBUF" {
            bail!(
                "expected a PROTOBUF schema, but {coordinates} is {}",
                metadata.artifact_type
            );
        }
        Ok(Coordinates {
            version: metadata.version,
            ..coordinates
        })
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        coordinates: &Coordinates,
        suffix: &[&str],
    ) -> ConnectorResult<T> {
        let body = self.get(coordinates, suffix).await?;
        Ok(serde_json::from_str(&body).with_context(|| {
            format!("failed to parse the response of Apicurio Registry for {coordinates}")
        })?)
    }

    async fn get(&self, coordinates: &Coordinates, suffix: &[&str]) -> ConnectorResult<String> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("`{URL_KEY}` must be a base URL"))?
            .pop_if_empty()
            .extend([
                "groups",
                &coordinates.group,
                "artifacts",
                &coordinates.artifact,
                "versions",
                &coordinates.version,
            ])
            .extend(suffix);
        if suffix == ["content"] {
            // Servers can be configured to return a binary descriptor by default.
            url.query_pairs_mut().append_pair("references", "PRESERVE");
        }

        let retry_strategy =
            exponential_backoff(Duration::from_millis(RETRY_DELAY_MS), 2, MAX_RETRY_DELAY)
                .take(MAX_RETRIES)
                .map(jitter);
        let body = RetryIf::spawn(
            retry_strategy,
            || self.request(&url),
            |error: &RequestError| {
                let retryable = error.is_retryable();
                if retryable {
                    tracing::debug!(error = %error.as_report(), "retrying Apicurio Registry request");
                }
                retryable
            },
        )
        .await
        .with_context(|| format!("failed to fetch {coordinates} from {url}"))?;
        Ok(body)
    }

    async fn request(&self, url: &Url) -> Result<String, RequestError> {
        let response = self
            .inner
            .get(url.clone())
            .send()
            .await
            .map_err(RequestError::Send)?;
        let status = response.status();
        let body = response.text().await.map_err(RequestError::Body)?;
        if !status.is_success() {
            let message = serde_json::from_str::<ProblemDetails>(&body)
                .map_or_else(|_| "no details".to_owned(), |problem| problem.title);
            return Err(RequestError::Status { status, message });
        }
        Ok(body)
    }
}

#[cfg(test)]
mod option_tests {
    use super::*;

    fn parse(options: &[(&str, &str)]) -> ConnectorResult<Option<ApicurioConfig>> {
        let options = options
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
        ApicurioConfig::from_options(&options.collect())
    }

    const URL: (&str, &str) = (URL_KEY, "http://localhost:8080/apis/registry/v3");
    const ARTIFACT: (&str, &str) = (ARTIFACT_KEY, "order.proto");

    #[test]
    fn test_valid_options() {
        assert!(parse(&[(SCHEMA_REGISTRY_KEY, "url")]).unwrap().is_none());

        let config = parse(&[URL, ARTIFACT]).unwrap().unwrap();
        assert_eq!(config.main.group, "default");
        assert_eq!(config.main.version, "branch=latest");
        assert!(!config.confluent_header);

        let config = parse(&[
            URL,
            ARTIFACT,
            (VERSION_KEY, "3"),
            (WIRE_FORMAT_KEY, "confluent"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(config.main.version, "3");
        assert!(config.confluent_header);
    }

    #[test]
    fn test_invalid_options() {
        for (options, expected) in [
            (vec![URL], "`schema.apicurio.artifact` is required"),
            (vec![ARTIFACT], "`schema.apicurio.url` is required"),
            (vec![(URL_KEY, "nope"), ARTIFACT], "not a valid URL"),
            (vec![(URL_KEY, "ftp://host"), ARTIFACT], "HTTP or HTTPS"),
            (vec![(URL_KEY, "http://u:p@host"), ARTIFACT], "credentials"),
            (vec![URL, ARTIFACT, (GROUP_KEY, "")], "must not be empty"),
            (vec![URL, ARTIFACT, (WIRE_FORMAT_KEY, "avro")], "`avro`"),
            (
                vec![URL, ARTIFACT, ("schema.apicurio.x", "1")],
                "unsupported",
            ),
            (
                vec![URL, ARTIFACT, (SCHEMA_REGISTRY_KEY, "url")],
                "cannot be combined",
            ),
            (
                vec![URL, ARTIFACT, ("schema.registry.subject", "s")],
                "cannot be combined",
            ),
        ] {
            let error = parse(&options).unwrap_err().to_report_string();
            assert!(error.contains(expected), "{options:?}: {error}");
        }
    }
}

// `axum` does not work with the simulated network.
#[cfg(all(test, not(madsim)))]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::http::Uri;
    use prost_reflect::{Kind, MessageDescriptor};
    use serde_json::json;

    use super::*;
    use crate::parser::{
        EncodingProperties, ProtobufParserConfig, ProtobufProperties, SchemaLocation,
    };

    /// A fake registry. The keys are paths under `/groups`, such as `sales/order.proto/1/content`.
    #[derive(Default, Clone)]
    struct Registry {
        responses: HashMap<String, (StatusCode, String)>,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl Registry {
        /// Adds version `1` of a Protobuf file. Each reference is (import path, group, artifact,
        /// version). An empty group is left out, like Apicurio does for the default group.
        fn file(
            mut self,
            group: &str,
            artifact: &str,
            content: &str,
            references: &[(&str, &str, &str, &str)],
        ) -> Self {
            let references: Vec<_> = references
                .iter()
                .map(|(name, group, artifact, version)| {
                    let mut reference =
                        json!({"name": name, "artifactId": artifact, "version": version});
                    if !group.is_empty() {
                        reference["groupId"] = json!(group);
                    }
                    reference
                })
                .collect();
            let key = format!("{group}/{artifact}/1");
            let content = format!("syntax = \"proto3\"; {content}");
            self.responses.insert(
                format!("{key}/content?references=PRESERVE"),
                (StatusCode::OK, content),
            );
            self.responses.insert(
                format!("{key}/references"),
                (StatusCode::OK, json!(references).to_string()),
            );
            self.latest(group, artifact, "PROTOBUF")
        }

        /// Makes version `1` the latest one.
        fn latest(mut self, group: &str, artifact: &str, artifact_type: &str) -> Self {
            let metadata = json!({"version": "1", "artifactType": artifact_type}).to_string();
            self.responses.insert(
                format!("{group}/{artifact}/branch=latest"),
                (StatusCode::OK, metadata),
            );
            self
        }

        /// Loads `sales/order.proto` the way that a source does.
        async fn load(&self) -> ConnectorResult<MessageDescriptor> {
            let registry = self.clone();
            let handler = move |uri: Uri| async move {
                let key = uri
                    .path_and_query()
                    .unwrap()
                    .as_str()
                    .trim_start_matches("/base/groups/")
                    .replace("/artifacts/", "/")
                    .replace("/versions/", "/");
                registry.requests.lock().unwrap().push(key.clone());
                registry.responses.get(&key).cloned().unwrap_or_else(|| {
                    let body = json!({"title": format!("No artifact {key}"), "status": 404});
                    (StatusCode::NOT_FOUND, body.to_string())
                })
            };
            let app = axum::Router::new().fallback(handler);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/base/", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

            let options = [
                (URL_KEY, url.as_str()),
                (GROUP_KEY, "sales"),
                (ARTIFACT_KEY, "order.proto"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned()));
            let config = ApicurioConfig::from_options(&options.into())?.unwrap();
            let properties = EncodingProperties::Protobuf(ProtobufProperties {
                schema_location: SchemaLocation::Apicurio(config),
                message_name: "Order".to_owned(),
                ..Default::default()
            });
            Ok(ProtobufParserConfig::new(properties)
                .await?
                .message_descriptor)
        }

        async fn load_err(&self) -> String {
            self.load().await.unwrap_err().to_report_string()
        }
    }

    const ORDER: &str = r#"import "shop/customer.proto"; message Order { Customer customer = 1; }"#;
    const CUSTOMER: &str = "message Customer { string name = 1; }";

    fn field_names(message: &MessageDescriptor) -> Vec<String> {
        message.fields().map(|f| f.name().to_owned()).collect()
    }

    #[tokio::test]
    async fn test_import_from_other_group() {
        // The import path also differs from the artifact ID.
        let reference = ("shop/customer.proto", "common", "customer", "1");
        let registry = Registry::default()
            .file("sales", "order.proto", ORDER, &[reference])
            .file("common", "customer", CUSTOMER, &[]);

        let order = registry.load().await.unwrap();
        let Kind::Message(customer) = order.get_field_by_name("customer").unwrap().kind() else {
            panic!("not a message");
        };
        assert_eq!(field_names(&customer), ["name"]);
        // Only the main schema is read through the branch, and only once.
        let requests = registry.requests.lock().unwrap();
        let latest = requests.iter().filter(|r| r.contains("branch="));
        assert_eq!(
            latest.collect::<Vec<_>>(),
            ["sales/order.proto/branch=latest"]
        );
        assert_eq!(requests.len(), 5);
    }

    #[tokio::test]
    async fn test_same_import_with_other_version() {
        // `order.proto` uses version 1 and `address.proto` uses version 0, which is not fetched.
        let order = r#"import "customer.proto"; import "address.proto";
            message Order { Customer customer = 1; Address address = 2; }"#;
        let address = r#"import "customer.proto"; message Address { Customer owner = 1; }"#;
        let registry = Registry::default()
            .file(
                "sales",
                "order.proto",
                order,
                &[
                    ("address.proto", "common", "address.proto", "1"),
                    ("customer.proto", "common", "customer.proto", "1"),
                ],
            )
            .file(
                "common",
                "address.proto",
                address,
                &[("customer.proto", "common", "customer.proto", "0")],
            )
            .file("common", "customer.proto", CUSTOMER, &[]);

        let order = registry.load().await.unwrap();
        assert_eq!(field_names(&order), ["customer", "address"]);
    }

    #[tokio::test]
    async fn test_ambiguous_import() {
        let order = r#"import "a.proto"; import "b.proto"; message Order {}"#;
        let registry = Registry::default()
            .file(
                "sales",
                "order.proto",
                order,
                &[
                    ("a.proto", "x", "a.proto", "1"),
                    ("b.proto", "x", "b.proto", "1"),
                ],
            )
            .file("x", "a.proto", "", &[("b.proto", "y", "b.proto", "1")])
            .file("x", "b.proto", "", &[]);

        let error = registry.load_err().await;
        assert!(error.contains("import `b.proto` is ambiguous"), "{error}");
    }

    #[tokio::test]
    async fn test_import_from_default_group() {
        // The import has the same name as the main artifact.
        let order = r#"import "order.proto"; message Order { Customer customer = 1; }"#;
        let registry = Registry::default()
            .file(
                "sales",
                "order.proto",
                order,
                &[("order.proto", "", "order.proto", "1")],
            )
            .file("default", "order.proto", CUSTOMER, &[]);

        let order = registry.load().await.unwrap();
        assert_eq!(field_names(&order), ["customer"]);
    }

    #[tokio::test]
    async fn test_not_found() {
        let error = Registry::default().load_err().await;
        assert!(error.contains("group `sales`"), "{error}");
        assert!(error.contains("No artifact sales/order.proto"), "{error}");

        let reference = ("shop/customer.proto", "common", "customer", "1");
        let registry = Registry::default().file("sales", "order.proto", ORDER, &[reference]);
        let error = registry.load_err().await;
        assert!(error.contains("group `common`"), "{error}");
        // Client errors are not retried.
        let requests = registry.requests.lock().unwrap();
        let content = requests
            .iter()
            .filter(|r| *r == "common/customer/1/content?references=PRESERVE");
        assert_eq!(content.count(), 1);
    }

    #[tokio::test]
    async fn test_not_protobuf() {
        let registry = Registry::default().latest("sales", "order.proto", "AVRO");
        let error = registry.load_err().await;
        assert!(error.contains("expected a PROTOBUF schema"), "{error}");
    }
}
