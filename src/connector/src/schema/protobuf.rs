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

use std::collections::BTreeMap;

use anyhow::Context as _;
use prost_reflect::{DescriptorPool, FileDescriptor, MessageDescriptor};
use prost_types::FileDescriptorSet;
use risingwave_connector_codec::common::protobuf::compile_pb;

use super::loader::{LoadedSchema, SchemaLoader};
use super::schema_registry::Subject;
use super::{
    InvalidOptionError, MESSAGE_NAME_KEY, SCHEMA_LOCATION_KEY, SCHEMA_REGISTRY_KEY,
    SchemaFetchError, invalid_option_error,
};
use crate::connector_common::{AwsAuthProps, GcsAuthProps};
use crate::parser::{EncodingProperties, ProtobufParserConfig, ProtobufProperties};

/// `aws_auth_props` is only required when reading `s3://` URL,
/// and `gcs_auth_props` when reading `gs://` URL.
pub async fn fetch_descriptor(
    format_options: &BTreeMap<String, String>,
    topic: &str,
    aws_auth_props: Option<&AwsAuthProps>,
    gcs_auth_props: Option<&GcsAuthProps>,
) -> Result<(MessageDescriptor, Option<i32>), SchemaFetchError> {
    let message_name = format_options
        .get(MESSAGE_NAME_KEY)
        .ok_or_else(|| invalid_option_error!("`{MESSAGE_NAME_KEY}` is required"))?
        .clone();
    let schema_location = format_options.get(SCHEMA_LOCATION_KEY);
    let schema_registry = format_options.get(SCHEMA_REGISTRY_KEY);
    let row_schema_location = match (schema_location, schema_registry) {
        (Some(_), Some(_)) => {
            return Err(invalid_option_error!(
                "cannot use {SCHEMA_LOCATION_KEY} and {SCHEMA_REGISTRY_KEY} together"
            )
            .into());
        }
        (None, None) => {
            return Err(invalid_option_error!(
                "requires one of {SCHEMA_LOCATION_KEY} or {SCHEMA_REGISTRY_KEY}"
            )
            .into());
        }
        (None, Some(_)) => {
            let (md, sid) = fetch_from_registry(&message_name, format_options, topic).await?;
            return Ok((md, Some(sid)));
        }
        (Some(url), None) => url.clone(),
    };

    if row_schema_location.starts_with("s3://") && aws_auth_props.is_none() {
        return Err(invalid_option_error!("`s3://` schema locations are not supported yet").into());
    }
    if row_schema_location.starts_with("gs://") && gcs_auth_props.is_none() {
        return Err(invalid_option_error!("`gs://` schema locations are not supported yet").into());
    }

    let enc = EncodingProperties::Protobuf(ProtobufProperties {
        schema_location: crate::parser::SchemaLocation::File {
            url: row_schema_location,
            aws_auth_props: aws_auth_props.cloned(),
            gcs_auth_props: gcs_auth_props.cloned(),
        },
        message_name,
        // name_strategy, topic, key_message_name, enable_upsert, client_config
        ..Default::default()
    });
    // Ideally, we should extract the schema loading logic from source parser to this place,
    // and call this in both source and sink.
    // But right now this function calls into source parser for its schema loading functionality.
    // This reversed dependency will be fixed when we support schema registry.
    let conf = ProtobufParserConfig::new(enc)
        .await
        .map_err(SchemaFetchError::YetToMigrate)?;
    Ok((conf.message_descriptor, None))
}

pub async fn fetch_from_registry(
    message_name: &str,
    format_options: &BTreeMap<String, String>,
    topic: &str,
) -> Result<(MessageDescriptor, i32), SchemaFetchError> {
    let loader = SchemaLoader::from_format_options(topic, format_options).await?;

    let (vid, vpb) = loader.load_val_schema::<FileDescriptor>().await?;
    let vid = match vid {
        super::SchemaVersion::Confluent(vid) => vid,
        super::SchemaVersion::Glue(_) => {
            return Err(invalid_option_error!(
                "Protobuf with Glue Schema Registry is not supported"
            )
            .into());
        }
    };
    let message_descriptor = vpb
        .parent_pool()
        .get_message_by_name(message_name)
        .ok_or_else(|| {
            invalid_option_error!("message `{message_name}` is not defined in the Protobuf schema")
        })?;

    Ok((message_descriptor, vid))
}

impl LoadedSchema for FileDescriptor {
    fn compile(primary: Subject, references: Vec<Subject>) -> Result<Self, SchemaFetchError> {
        let primary_name = primary.name.clone();

        match compile_pb_subject(primary, references)
            .context("failed to compile protobuf schema into fd set")
        {
            Err(e) => Err(SchemaFetchError::SchemaCompile(e.into())),
            Ok(fd_set) => DescriptorPool::from_file_descriptor_set(fd_set)
                .context("failed to convert fd set to descriptor pool")
                .and_then(|pool| {
                    pool.get_file_by_name(&primary_name)
                        .context("file lost after compilation")
                })
                .map_err(|e| SchemaFetchError::SchemaCompile(e.into())),
        }
    }
}

fn compile_pb_subject(
    primary_subject: Subject,
    dependency_subjects: Vec<Subject>,
) -> Result<FileDescriptorSet, SchemaFetchError> {
    compile_pb(
        (primary_subject.name.clone(), primary_subject.schema.content),
        dependency_subjects
            .into_iter()
            .map(|s| (s.name.clone(), s.schema.content)),
    )
    .map_err(|e| SchemaFetchError::SchemaCompile(e.into()))
}

// `axum` does not work with the simulated network.
#[cfg(all(test, not(madsim)))]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::Json;
    use axum::extract::Path;
    use axum::http::StatusCode;
    use axum::routing::get;
    use serde_json::{Value, json};
    use thiserror_ext::AsReport as _;

    use super::*;

    const WRAPPERS: &str = "google/protobuf/wrappers.proto";

    /// Loads a schema whose only import is `import_path`, from a registry that answers with
    /// `import_resp` when asked for the imported subject.
    async fn load(
        import_path: &'static str,
        import_subject: &'static str,
        import_resp: (StatusCode, Value),
    ) -> Result<FileDescriptor, SchemaFetchError> {
        let subject = move |Path((subject, _version)): Path<(String, String)>| async move {
            if subject == "order.proto" {
                let schema = format!(
                    r#"syntax = "proto3"; import "{import_path}";
                       message Order {{ google.protobuf.StringValue note = 1; }}"#
                );
                let references =
                    json!([{"name": import_path, "subject": import_subject, "version": 1}]);
                let body = json!({
                    "id": 1, "version": 1, "subject": subject,
                    "schema": schema, "references": references,
                });
                (StatusCode::OK, Json(body))
            } else {
                assert_eq!(subject, import_subject);
                (import_resp.0, Json(import_resp.1))
            }
        };
        load_from(axum::Router::new().route("/subjects/{subject}/versions/{version}", get(subject)))
            .await
    }

    /// Loads `order.proto` from a registry served by `app`.
    async fn load_from(app: axum::Router) -> Result<FileDescriptor, SchemaFetchError> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let options = [
            ("schema.registry", url.as_str()),
            ("schema.registry.name.strategy", "record_name_strategy"),
            ("schema.registry.retries.max", "0"),
            ("message", "order.proto"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()));
        let loader = SchemaLoader::from_format_options("events", &options.into()).await?;
        Ok(loader.load_val_schema().await?.1)
    }

    fn error(status: StatusCode, error_code: i32) -> (StatusCode, Value) {
        let body = json!({"error_code": error_code, "message": "test error"});
        (status, body)
    }

    #[tokio::test]
    async fn test_missing_reference_to_bundled_file() {
        for code in [40401, 40402] {
            let resp = error(StatusCode::NOT_FOUND, code);
            let file = load(WRAPPERS, "wrappers.proto", resp).await.unwrap();
            let order = file.messages().next().unwrap();
            let kind = order.get_field_by_name("note").unwrap().kind();
            let note = kind.as_message().unwrap();
            assert_eq!(note.full_name(), "google.protobuf.StringValue");
        }
    }

    #[tokio::test]
    async fn test_missing_reference_to_other_file() {
        let resp = error(StatusCode::NOT_FOUND, 40401);
        let err = load("note.proto", "note.proto", resp).await.unwrap_err();
        assert!(err.to_report_string().contains("40401"), "{err:?}");
    }

    #[tokio::test]
    async fn test_bundled_file_does_not_hide_other_errors() {
        for (status, code) in [
            (StatusCode::UNAUTHORIZED, 40101),
            (StatusCode::INTERNAL_SERVER_ERROR, 50001),
        ] {
            let resp = error(status, code);
            let err = load(WRAPPERS, "wrappers.proto", resp).await.unwrap_err();
            let err = err.to_report_string();
            assert!(err.contains(&code.to_string()), "{err}");
        }
    }

    #[tokio::test]
    async fn test_not_found_body_needs_not_found_status() {
        for status in [StatusCode::FORBIDDEN, StatusCode::INTERNAL_SERVER_ERROR] {
            let resp = error(status, 40401);
            let err = load(WRAPPERS, "wrappers.proto", resp).await.unwrap_err();
            assert!(err.to_report_string().contains("40401"), "{err:?}");
        }
    }

    #[tokio::test]
    async fn test_same_subject_at_two_versions() {
        // `order.proto` and `child.proto` reference different versions of the same subject.
        let requested = Arc::new(Mutex::new(vec![]));
        let log = requested.clone();
        let subject = move |Path((subject, version)): Path<(String, String)>| async move {
            log.lock().unwrap().push((subject.clone(), version.clone()));
            let wrappers = |v| json!({"name": WRAPPERS, "subject": WRAPPERS, "version": v});
            let child = json!({"name": "child.proto", "subject": "child.proto", "version": 1});
            let (schema, references) = match subject.as_str() {
                "order.proto" => (
                    format!(
                        r#"syntax = "proto3"; import "{WRAPPERS}"; import "child.proto";
                           message Order {{ google.protobuf.StringValue note = 1; }}"#
                    ),
                    // Listed in this order so that the queue pops `child.proto` first.
                    json!([wrappers(1), child]),
                ),
                "child.proto" => (
                    format!(r#"syntax = "proto3"; import "{WRAPPERS}"; message Child {{}}"#),
                    json!([wrappers(2)]),
                ),
                _ => (
                    r#"syntax = "proto3"; package google.protobuf;
                       message StringValue { string value = 1; }"#
                        .to_owned(),
                    json!([]),
                ),
            };
            let body = json!({
                "id": 1, "version": version.parse::<i32>().unwrap_or(1), "subject": subject,
                "schema": schema, "references": references,
            });
            (StatusCode::OK, Json(body))
        };
        let app = axum::Router::new().route("/subjects/{subject}/versions/{version}", get(subject));
        load_from(app).await.unwrap();

        let requested = requested.lock().unwrap();
        for version in ["1", "2"] {
            let expected = (WRAPPERS.to_owned(), version.to_owned());
            assert!(requested.contains(&expected), "{requested:?}");
        }
    }

    #[tokio::test]
    async fn test_root_version_wins_over_later_edge() {
        // `order.proto` uses a message that only version 1 of the subject defines.
        let requested = Arc::new(Mutex::new(vec![]));
        let log = requested.clone();
        let subject = move |Path((subject, version)): Path<(String, String)>| async move {
            log.lock().unwrap().push((subject.clone(), version.clone()));
            let wrappers = |v| json!({"name": WRAPPERS, "subject": WRAPPERS, "version": v});
            let child = json!({"name": "child.proto", "subject": "child.proto", "version": 1});
            let (schema, references) = match (subject.as_str(), version.as_str()) {
                ("order.proto", _) => (
                    format!(
                        r#"syntax = "proto3"; import "{WRAPPERS}"; import "child.proto";
                           message Order {{ google.protobuf.StringValue note = 1; }}"#
                    ),
                    // Listed in this order so that the queue pops `wrappers(1)` first.
                    json!([child, wrappers(1)]),
                ),
                ("child.proto", _) => (
                    format!(r#"syntax = "proto3"; import "{WRAPPERS}"; message Child {{}}"#),
                    json!([wrappers(2)]),
                ),
                (_, "1") => (
                    r#"syntax = "proto3"; package google.protobuf;
                       message StringValue { string value = 1; }"#
                        .to_owned(),
                    json!([]),
                ),
                _ => (
                    r#"syntax = "proto3"; package google.protobuf;"#.to_owned(),
                    json!([]),
                ),
            };
            let body = json!({
                "id": 1, "version": version.parse::<i32>().unwrap_or(1), "subject": subject,
                "schema": schema, "references": references,
            });
            (StatusCode::OK, Json(body))
        };
        let app = axum::Router::new().route("/subjects/{subject}/versions/{version}", get(subject));
        let result = load_from(app).await;

        let requested = requested.lock().unwrap();
        let v2 = (WRAPPERS.to_owned(), "2".to_owned());
        assert!(!requested.contains(&v2), "{requested:?}");
        result.unwrap();
    }

    #[tokio::test]
    async fn test_registry_overrides_bundled_file() {
        // For now, this needs the subject to be named after the import path.
        let schema = r#"syntax = "proto3"; package google.protobuf;
            message StringValue { string value = 1; string from_registry = 2; }"#;
        let body = json!({"id": 2, "version": 1, "subject": WRAPPERS, "schema": schema});
        let file = load(WRAPPERS, WRAPPERS, (StatusCode::OK, body))
            .await
            .unwrap();
        let note = file
            .parent_pool()
            .get_message_by_name("google.protobuf.StringValue")
            .unwrap();
        assert!(note.get_field_by_name("from_registry").is_some());
    }
}
