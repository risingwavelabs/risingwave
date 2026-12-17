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
use std::fmt;
use std::time::Duration;

use anyhow::Context;
use reqwest::redirect::Policy;
use reqwest::{Client as HttpClient, StatusCode, Url};
use risingwave_common::bail;
use risingwave_common::util::retry::exponential_backoff;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use thiserror_ext::AsReport;
use tokio_retry::RetryIf;
use tokio_retry::strategy::jitter;

use super::loader::{LoadedSchema, SchemaVersion};
use super::schema_registry::{
    ConfluentSchema, SchemaRegistryClientError, Subject, http_client_builder,
};
use super::{
    AWS_GLUE_SCHEMA_ARN_KEY, InvalidOptionError, MalformedResponseError, SCHEMA_LOCATION_KEY,
    SCHEMA_REGISTRY_KEY, SchemaFetchError, invalid_option_error, malformed_response_error,
};
use crate::error::ConnectorResult;

pub const APICURIO_PREFIX: &str = "schema.apicurio.";
const URL_KEY: &str = "schema.apicurio.url";
const GROUP_KEY: &str = "schema.apicurio.group";
const ARTIFACT_KEY: &str = "schema.apicurio.artifact";
const VERSION_KEY: &str = "schema.apicurio.version";
const WIRE_FORMAT_KEY: &str = "schema.apicurio.wire.format";
const USERNAME_KEY: &str = "schema.apicurio.username";
const PASSWORD_KEY: &str = "schema.apicurio.password";
const CA_PEM_PATH_KEY: &str = "schema.apicurio.ca_pem_path";

const DEFAULT_GROUP: &str = "default";
const LATEST_VERSION: &str = "branch=latest";
/// The name of the main file when compiling. An artifact ID is not an import path, and could be the
/// same as the path of an import. If an import uses this name, a numbered one is used instead.
const MAIN_FILE: &str = "__apicurio_main.proto";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_DELAY_MS: u64 = 100;
const MAX_RETRY_DELAY: Duration = Duration::from_secs(3);
const MAX_RETRIES: usize = 3;
const MAX_REDIRECTS: usize = 5;

/// Whether any `schema.apicurio.*` option is set. The options are checked by
/// [`ApicurioConfig::from_options`].
pub fn uses_apicurio<'a>(mut keys: impl Iterator<Item = &'a String>) -> bool {
    keys.any(|key| key.starts_with(APICURIO_PREFIX))
}

#[derive(Debug, Clone)]
pub struct ApicurioConfig {
    url: Url,
    main: Coordinates,
    login: Option<Login>,
    ca_pem_path: Option<String>,
    /// Whether messages have the Confluent header. By default, they are plain Protobuf.
    pub confluent_header: bool,
}

#[derive(Clone)]
struct Login {
    username: String,
    password: String,
}

impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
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
                    USERNAME_KEY,
                    PASSWORD_KEY,
                    CA_PEM_PATH_KEY,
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

        let login = match (options.get(USERNAME_KEY), options.get(PASSWORD_KEY)) {
            (Some(username), Some(password)) => Some(Login {
                username: username.clone(),
                password: password.clone(),
            }),
            (None, None) => None,
            _ => bail!("`{USERNAME_KEY}` and `{PASSWORD_KEY}` must be set together"),
        };
        if login.is_some() && url.scheme() != "https" {
            bail!("`{USERNAME_KEY}` requires `{URL_KEY}` to use HTTPS");
        }
        // `ignore` turns off certificate verification in `http_client_builder`.
        if login.is_some()
            && options
                .get(CA_PEM_PATH_KEY)
                .is_some_and(|path| path.eq_ignore_ascii_case("ignore"))
        {
            bail!(
                "`{USERNAME_KEY}` requires certificate verification, so `{CA_PEM_PATH_KEY}` cannot be `ignore`"
            );
        }

        Ok(Some(Self {
            url,
            main: Coordinates {
                group: or_default(GROUP_KEY, DEFAULT_GROUP),
                artifact: required(ARTIFACT_KEY)?.clone(),
                version: or_default(VERSION_KEY, LATEST_VERSION),
            },
            login,
            ca_pem_path: options.get(CA_PEM_PATH_KEY).cloned(),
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

impl fmt::Display for Coordinates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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
    content_id: i64,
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
            // A refused redirect is also reported as a failure to send.
            Self::Send(error) => !error.is_redirect(),
            Self::Body(_) => true,
            Self::Status { status, .. } => {
                *status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("failed to fetch {coordinates} from {url}")]
pub struct FetchError {
    coordinates: Coordinates,
    url: Url,
    source: RequestError,
}

pub struct ApicurioSchemaLoader {
    client: Client,
    main: Coordinates,
}

impl ApicurioSchemaLoader {
    pub fn new(config: ApicurioConfig) -> Result<Self, SchemaFetchError> {
        let inner = http_client_builder(config.ca_pem_path.as_deref())?
            .timeout(REQUEST_TIMEOUT)
            // Apicurio Registry 3.3.6 compresses responses twice over HTTP/2, but declares it once.
            .no_gzip()
            .redirect(Policy::custom(|attempt| {
                match redirect_error(attempt.previous(), attempt.url()) {
                    Some(error) => attempt.error(error),
                    None => attempt.follow(),
                }
            }))
            .build()
            .map_err(SchemaRegistryClientError::Build)?;
        Ok(Self {
            client: Client {
                inner,
                url: config.url,
                login: config.login,
            },
            main: config.main,
        })
    }

    pub(super) async fn load_schema<Out: LoadedSchema, const IS_KEY: bool>(
        &self,
    ) -> Result<(SchemaVersion, Out), SchemaFetchError> {
        if IS_KEY {
            return Err(invalid_option_error!(
                "key schemas from Apicurio Registry are not supported"
            )
            .into());
        }
        // Replace a branch with its current version, so that the content and the references are read
        // from the same version.
        let metadata: VersionMetadata = self.client.get_json(&self.main, &[]).await?;
        if metadata.artifact_type != Out::SCHEMA_TYPE {
            return Err(invalid_option_error!(
                "expected a {} schema, but {} is {}",
                Out::SCHEMA_TYPE,
                self.main,
                metadata.artifact_type
            )
            .into());
        }
        let main = Coordinates {
            version: metadata.version,
            ..self.main.clone()
        };
        let (primary, references) = self.fetch_with_references(main.clone()).await?;
        let out = Out::compile(primary, references).map_err(|error| {
            // Errors of the compiler contain the main file's name instead of the artifact.
            SchemaFetchError::SchemaCompile(
                anyhow::Error::new(error)
                    .context(format!("failed to compile {main}"))
                    .into(),
            )
        })?;
        Ok((SchemaVersion::Apicurio(metadata.content_id), out))
    }

    /// Fetches a schema and everything that it references, directly or not.
    async fn fetch_with_references(
        &self,
        main: Coordinates,
    ) -> Result<(Subject, Vec<Subject>), SchemaFetchError> {
        let mut files = vec![];
        // Imports by name. The main schema is not one of them: it is named after the walk, so that
        // no import is confused with it.
        let mut seen = HashMap::new();
        let mut queue = VecDeque::from([(String::new(), main)]);
        while let Some((name, coordinates)) = queue.pop_front() {
            let (content, references) = tokio::try_join!(
                self.client.get(&coordinates, &["content"]),
                self.client
                    .get_json::<Vec<Reference>>(&coordinates, &["references"]),
            )?;
            files.push(Subject {
                // Versions are strings in Apicurio. Neither field is used to compile.
                version: 0,
                name,
                schema: ConfluentSchema { id: 0, content },
            });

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
                    // Only one file can be compiled per path, so a schema would be decoded against
                    // a version of the import that it did not declare.
                    Some(used)
                        if (&used.group, &used.artifact) == (&target.group, &target.artifact) =>
                    {
                        return Err(malformed_response_error!(
                            "import `{}` references two versions of the same artifact: {used} and \
                             {target}",
                            reference.name
                        )
                        .into());
                    }
                    Some(used) => {
                        return Err(malformed_response_error!(
                            "import `{}` is ambiguous: it references both {used} and {target}",
                            reference.name
                        )
                        .into());
                    }
                }
            }
        }
        let mut main_file = files.remove(0);
        main_file.name = (0..)
            .map(|i| match i {
                0 => MAIN_FILE.to_owned(),
                i => format!("__apicurio_main_{i}.proto"),
            })
            .find(|name| !seen.contains_key(name))
            .unwrap();
        Ok((main_file, files))
    }
}

/// Returns why a redirect is refused. Only redirects within the registry's origin, or from HTTP to
/// HTTPS on the same host, are followed.
fn redirect_error(previous: &[Url], next: &Url) -> Option<&'static str> {
    let from = previous.last()?;
    let upgrade = from.scheme() == "http" && next.scheme() == "https";
    if previous.len() > MAX_REDIRECTS {
        Some("too many redirects")
    } else if from.host() != next.host() || !(upgrade || from.origin() == next.origin()) {
        Some("redirect to another origin")
    } else {
        None
    }
}

struct Client {
    inner: HttpClient,
    url: Url,
    login: Option<Login>,
}

impl Client {
    async fn get_json<T: DeserializeOwned>(
        &self,
        coordinates: &Coordinates,
        suffix: &[&str],
    ) -> Result<T, SchemaFetchError> {
        let body = self.get(coordinates, suffix).await?;
        serde_json::from_str(&body).map_err(|error| {
            malformed_response_error!(
                "failed to parse the response of Apicurio Registry for {coordinates}: {}",
                error.as_report()
            )
            .into()
        })
    }

    async fn get(
        &self,
        coordinates: &Coordinates,
        suffix: &[&str],
    ) -> Result<String, SchemaFetchError> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .expect("HTTP URLs can be a base")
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
        RetryIf::spawn(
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
        .map_err(|source| {
            Box::new(FetchError {
                coordinates: coordinates.clone(),
                url,
                source,
            })
            .into()
        })
    }

    async fn request(&self, url: &Url) -> Result<String, RequestError> {
        let mut request = self.inner.get(url.clone());
        if let Some(login) = &self.login {
            request = request.basic_auth(&login.username, Some(&login.password));
        }
        let response = request.send().await.map_err(RequestError::Send)?;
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
    fn test_login() {
        const HTTPS_URL: (&str, &str) = (URL_KEY, "https://localhost/apis/registry/v3");
        const USERNAME: (&str, &str) = (USERNAME_KEY, "reader");
        const PASSWORD: (&str, &str) = (PASSWORD_KEY, "hunter2");

        let config = parse(&[HTTPS_URL, ARTIFACT, USERNAME, PASSWORD])
            .unwrap()
            .unwrap();
        let login = config.login.as_ref().unwrap();
        assert_eq!((&*login.username, &*login.password), ("reader", "hunter2"));
        // The config is logged as a part of the parser config.
        let debug = format!("{config:?}");
        assert!(!debug.contains("hunter2"), "{debug}");

        for (options, expected) in [
            (vec![URL, ARTIFACT, USERNAME, PASSWORD], "HTTPS"),
            (vec![HTTPS_URL, ARTIFACT, USERNAME], "set together"),
            (vec![HTTPS_URL, ARTIFACT, PASSWORD], "set together"),
            (
                vec![
                    HTTPS_URL,
                    ARTIFACT,
                    USERNAME,
                    PASSWORD,
                    (CA_PEM_PATH_KEY, "IGNORE"),
                ],
                "certificate verification",
            ),
        ] {
            let error = parse(&options).unwrap_err().to_report_string();
            assert!(error.contains(expected), "{options:?}: {error}");
            assert!(!error.contains("hunter2"), "{error}");
        }

        // Without a login, nothing is sent that verification would protect.
        for url in [URL, HTTPS_URL] {
            parse(&[url, ARTIFACT, (CA_PEM_PATH_KEY, "ignore")])
                .unwrap()
                .unwrap();
        }
    }

    #[test]
    fn test_redirect_error() {
        for (from, to, allowed) in [
            ("https://a/x", "https://a/y", true),
            ("https://a/x", "https://a:443/x", true),
            ("http://a/x", "https://a/x", true),
            ("http://a:8080/x", "https://a:8443/x", true),
            ("https://a/x", "http://a/x", false),
            ("https://a/x", "https://b/x", false),
            ("http://a/x", "https://b/x", false),
            // The login would not be sent to the other port.
            ("https://a/x", "https://a:8443/x", false),
        ] {
            let error = redirect_error(&[from.parse().unwrap()], &to.parse().unwrap());
            assert_eq!(error.is_none(), allowed, "{from} to {to}: {error:?}");
        }
    }

    #[test]
    fn test_missing_ca_file() {
        let options = [URL, ARTIFACT, (CA_PEM_PATH_KEY, "/nonexistent/ca.pem")];
        let config = parse(&options).unwrap().unwrap();
        let error = ApicurioSchemaLoader::new(config).err().unwrap();
        assert!(error.to_string().contains("read ca file"), "{error}");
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

    use axum::http::header::{ACCEPT_ENCODING, AUTHORIZATION, LOCATION};
    use axum::http::{HeaderMap, Uri};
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
        /// If set, requests without this `Authorization` header are rejected.
        authorization: Option<&'static str>,
        /// If set, all requests for `/base` are redirected to this URL, which is followed by the
        /// rest of the path.
        redirect: Option<String>,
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
            let metadata =
                json!({"version": "1", "artifactType": artifact_type, "contentId": 7}).to_string();
            self.responses.insert(
                format!("{group}/{artifact}/branch=latest"),
                (StatusCode::OK, metadata),
            );
            self
        }

        /// Starts the registry and returns its URL.
        async fn start(&self) -> String {
            let registry = self.clone();
            let handler = move |uri: Uri, headers: HeaderMap| async move {
                assert!(!headers.contains_key(ACCEPT_ENCODING));
                let path = uri.path_and_query().unwrap().as_str();
                if let Some(redirect) = &registry.redirect
                    && path.starts_with("/base")
                {
                    registry.requests.lock().unwrap().push(path.to_owned());
                    let location = path.replacen("/base", redirect, 1);
                    return Err((StatusCode::FOUND, [(LOCATION, location)]));
                }
                let authorization = headers.get(AUTHORIZATION).map(|v| v.to_str().unwrap());
                if registry.authorization != authorization {
                    return Ok((StatusCode::UNAUTHORIZED, String::new()));
                }
                let key = path
                    .trim_start_matches("/base/groups/")
                    .trim_start_matches("/moved/groups/")
                    .replace("/artifacts/", "/")
                    .replace("/versions/", "/");
                registry.requests.lock().unwrap().push(key.clone());
                Ok(registry.responses.get(&key).cloned().unwrap_or_else(|| {
                    let body = json!({"title": format!("No artifact {key}"), "status": 404});
                    (StatusCode::NOT_FOUND, body.to_string())
                }))
            };
            let app = axum::Router::new().fallback(handler);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/base/", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            url
        }

        /// Loads `sales/order.proto` the way that a source does.
        async fn load(&self) -> ConnectorResult<MessageDescriptor> {
            self.load_with_login(None).await
        }

        async fn load_with_login(
            &self,
            login: Option<Login>,
        ) -> ConnectorResult<MessageDescriptor> {
            let url = self.start().await;
            let options = [
                (URL_KEY, url.as_str()),
                (GROUP_KEY, "sales"),
                (ARTIFACT_KEY, "order.proto"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned()));
            let mut config = ApicurioConfig::from_options(&options.into())?.unwrap();
            // Set after the check for HTTPS, which the fake registry does not support.
            config.login = login;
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
        // `order.proto` uses version 1 and `address.proto` uses version 0. Only one file can be
        // compiled per path, so one of them would be decoded against a version it did not declare.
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

        let error = registry.load_err().await;
        let expected = "import `customer.proto` references two versions of the same artifact: \
            artifact `customer.proto` version `1` in group `common` and \
            artifact `customer.proto` version `0` in group `common`";
        assert!(error.contains(expected), "{error}");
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
    async fn test_import_named_like_main_file() {
        // The import keeps its name, and the main schema is compiled under another one.
        let order = format!(r#"import "{MAIN_FILE}"; message Order {{ Other other = 1; }}"#);
        let registry = Registry::default()
            .file(
                "sales",
                "order.proto",
                &order,
                &[(MAIN_FILE, "x", "other.proto", "1")],
            )
            .file(
                "x",
                "other.proto",
                "message Other { string name = 1; }",
                &[],
            );

        let order = registry.load().await.unwrap();
        assert_eq!(order.full_name(), "Order");
        let Kind::Message(other) = order.get_field_by_name("other").unwrap().kind() else {
            panic!("not a message");
        };
        assert_eq!(other.full_name(), "Other");
        assert_eq!(field_names(&other), ["name"]);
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
    async fn test_login() {
        let mut registry =
            Registry::default().file("sales", "order.proto", "message Order {}", &[]);
        registry.authorization = Some("Basic cmVhZGVyOmh1bnRlcjI=");
        let login = |password: &str| {
            Some(Login {
                username: "reader".to_owned(),
                password: password.to_owned(),
            })
        };

        registry.load_with_login(login("hunter2")).await.unwrap();
        for login in [None, login("wrong")] {
            let error = registry.load_with_login(login).await.unwrap_err();
            let error = error.to_report_string();
            assert!(error.contains("401 Unauthorized"), "{error}");
        }
    }

    #[tokio::test]
    async fn test_redirect() {
        let mut registry =
            Registry::default().file("sales", "order.proto", "message Order {}", &[]);
        registry.redirect = Some("/moved".to_owned());
        registry.load().await.unwrap();

        // The other server is neither reached nor retried.
        let other = Registry::default();
        registry.redirect = Some(other.start().await.trim_end_matches('/').to_owned());
        registry.requests.lock().unwrap().clear();
        let error = registry.load_err().await;
        assert!(error.contains("redirect to another origin"), "{error}");
        assert_eq!(registry.requests.lock().unwrap().len(), 1);
        assert!(other.requests.lock().unwrap().is_empty());

        // Redirects to itself.
        registry.redirect = Some("/base".to_owned());
        let error = registry.load_err().await;
        assert!(error.contains("too many redirects"), "{error}");
    }

    #[tokio::test]
    async fn test_compile_error() {
        // The import is not registered as a reference.
        let registry = Registry::default().file("sales", "order.proto", ORDER, &[]);
        let error = registry.load_err().await;
        assert!(
            error.contains("artifact `order.proto` version `1` in group `sales`"),
            "{error}"
        );
        assert!(error.contains("shop/customer.proto"), "{error}");
    }

    #[tokio::test]
    async fn test_not_protobuf() {
        let registry = Registry::default().latest("sales", "order.proto", "AVRO");
        let error = registry.load_err().await;
        assert!(error.contains("expected a PROTOBUF schema"), "{error}");
    }
}
