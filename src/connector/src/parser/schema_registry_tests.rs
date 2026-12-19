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

//! Tests for the options that control how a source uses `schema.registry`.

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::Path;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Redirect;
use axum::routing::get;
use risingwave_common::bail;
use risingwave_common::types::{DataType, ToOwnedDatum as _};
use risingwave_connector_codec::decoder::Access as _;
use risingwave_pb::catalog::{SchemaRegistryNameStrategy, StreamSourceInfo};
use risingwave_pb::plan_common::{EncodeType, FormatType};
use serde_json::{Value, json};
use thiserror_ext::AsReport as _;

use crate::WithOptionsSecResolved;
use crate::error::ConnectorResult;
use crate::parser::{
    AccessBuilder as _, AvroParserConfig, EncodingProperties, ProtobufAccessBuilder,
    ProtobufParserConfig, SpecificParserConfig,
};
use crate::schema::SchemaLoader;
use crate::source::SourceMeta;

/// A registry that has `orders.proto` and its import in group `sales`. Like Apicurio, it only
/// finds them when the request names the group in a header.
async fn spawn_registry() -> String {
    async fn subject(
        headers: HeaderMap,
        Path((subject, _version)): Path<(String, String)>,
    ) -> (StatusCode, Json<Value>) {
        let in_group = headers
            .get("x-registry-groupid")
            .is_some_and(|g| g == "sales");
        let (schema, references) = match subject.as_str() {
            "orders.proto" if in_group => (
                r#"syntax = "proto3"; package shop; import "customer.proto";
                   message Order { int32 id = 1; Customer customer = 2; }"#,
                json!([{"name": "customer.proto", "subject": "customer.proto", "version": 1}]),
            ),
            "customer.proto" if in_group => (
                r#"syntax = "proto3"; package shop; message Customer { string name = 1; }"#,
                json!([]),
            ),
            "orders.avsc" if in_group => (
                r#"{"type": "record", "name": "Order", "fields": [{"name": "id", "type": "int"}]}"#,
                json!([]),
            ),
            _ => {
                let body = json!({"error_code": 40401, "message": "Subject not found"});
                return (StatusCode::NOT_FOUND, Json(body));
            }
        };
        let body = json!({
            "id": 7, "version": 1, "subject": subject, "schema": schema, "references": references,
        });
        (StatusCode::OK, Json(body))
    }

    let app = axum::Router::new().route("/subjects/{subject}/versions/{version}", get(subject));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

fn encoding_config(
    encode: EncodeType,
    url: &str,
    use_schema_registry: bool,
    options: &[(&str, &str)],
) -> ConnectorResult<EncodingProperties> {
    let info = StreamSourceInfo {
        format: FormatType::Plain as i32,
        row_encode: encode as i32,
        row_schema_location: url.to_owned(),
        use_schema_registry,
        proto_message_name: "shop.Order".to_owned(),
        name_strategy: SchemaRegistryNameStrategy::Unspecified as i32,
        format_encode_options: options
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .chain([("schema.registry.retries.max".to_owned(), "0".to_owned())])
            .collect(),
        ..Default::default()
    };
    let source = WithOptionsSecResolved::without_secrets(BTreeMap::from([(
        "topic".to_owned(),
        "events".to_owned(),
    )]));
    Ok(SpecificParserConfig::new(&info, &source)?.encoding_config)
}

async fn parser_config(
    url: &str,
    use_schema_registry: bool,
    options: &[(&str, &str)],
) -> ConnectorResult<ProtobufParserConfig> {
    let config = encoding_config(EncodeType::Protobuf, url, use_schema_registry, options)?;
    ProtobufParserConfig::new(config).await
}

async fn parse_id(config: &ProtobufParserConfig, payload: &[u8]) -> ConnectorResult<i32> {
    let mut builder = ProtobufAccessBuilder::new(config.clone())?;
    let access = builder
        .generate_accessor(payload.to_vec(), &SourceMeta::Empty)
        .await?;
    let id = access.access(&["id"], &DataType::Int32)?;
    match id.to_owned_datum() {
        Some(id) => Ok(id.into_int32()),
        None => bail!("missing id"),
    }
}

#[tokio::test]
async fn test_registry_subject_header_and_wire_format() {
    const SUBJECT: (&str, &str) = ("schema.registry.subject", "orders.proto");
    const HEADER: (&str, &str) = ("schema.registry.header", "X-Registry-GroupId=sales");
    const NO_FRAMING: (&str, &str) = ("schema.registry.wire.format", "none");

    let url = spawn_registry().await;
    let plain = [0x08, 0x2a]; // id = 42
    let framed = [0, 0, 0, 0, 7, 0, 0x08, 0x2a];

    // The default subject `events-value` does not exist, and the header alone does not help.
    parser_config(&url, true, &[]).await.unwrap_err();
    parser_config(&url, true, &[HEADER]).await.unwrap_err();
    // The subject exists, but only in the group named by the header.
    parser_config(&url, true, &[SUBJECT]).await.unwrap_err();

    // Both the schema and its import are fetched with the header. Framing stays the default.
    let config = parser_config(&url, true, &[SUBJECT, HEADER]).await.unwrap();
    assert_eq!(parse_id(&config, &framed).await.unwrap(), 42);
    parse_id(&config, &plain).await.unwrap_err();

    let config = parser_config(&url, true, &[SUBJECT, HEADER, NO_FRAMING])
        .await
        .unwrap();
    assert_eq!(parse_id(&config, &plain).await.unwrap(), 42);
}

#[tokio::test]
async fn test_registry_invalid_options() {
    for (use_schema_registry, options, expected) in [
        (
            true,
            vec![
                ("schema.registry.subject", "a"),
                ("schema.registry.name.strategy", "record_name_strategy"),
            ],
            "only one of",
        ),
        (
            true,
            vec![("schema.registry.subject", "")],
            "must not be empty",
        ),
        (
            true,
            vec![("schema.registry.wire.format", "glue")],
            "must be `confluent` or `none`",
        ),
        (
            false,
            vec![("schema.registry.subject", "a")],
            "only works with `schema.registry`",
        ),
        (
            false,
            vec![("schema.registry.wire.format", "none")],
            "only works with `schema.registry`",
        ),
    ] {
        let err = parser_config("http://127.0.0.1:1", use_schema_registry, &options)
            .await
            .unwrap_err()
            .to_report_string();
        assert!(err.contains(expected), "{options:?}: {err}");
    }
}

#[tokio::test]
async fn test_registry_subject_avro() {
    const HEADER: (&str, &str) = ("schema.registry.header", "X-Registry-GroupId=sales");
    let url = spawn_registry().await;

    let config = encoding_config(EncodeType::Avro, &url, true, &[HEADER]).unwrap();
    AvroParserConfig::new(config).await.unwrap_err();

    let options = [HEADER, ("schema.registry.subject", "orders.avsc")];
    let config = encoding_config(EncodeType::Avro, &url, true, &options).unwrap();
    let columns = AvroParserConfig::new(config)
        .await
        .unwrap()
        .map_to_columns()
        .unwrap();
    assert_eq!(columns.len(), 1);
    assert_eq!(columns[0].name, "id");
}

/// Sinks read the header through `SchemaLoader` instead of the source parsers.
#[tokio::test]
async fn test_registry_header_for_sink() {
    let url = spawn_registry().await;
    let mut options = BTreeMap::from(
        [
            ("schema.registry", url.as_str()),
            ("schema.registry.name.strategy", "record_name_strategy"),
            ("schema.registry.retries.max", "0"),
            ("message", "orders.avsc"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned())),
    );
    let loader = SchemaLoader::from_format_options("events", &options)
        .await
        .unwrap();
    assert!(
        loader
            .load_val_schema::<apache_avro::Schema>()
            .await
            .is_err()
    );

    options.insert(
        "schema.registry.header".to_owned(),
        "X-Registry-GroupId=sales".to_owned(),
    );
    let loader = SchemaLoader::from_format_options("events", &options)
        .await
        .unwrap();
    assert!(
        loader
            .load_val_schema::<apache_avro::Schema>()
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn test_registry_header_not_sent_to_other_origin() {
    let target = spawn_registry().await;
    let location = format!("{target}/subjects/orders.proto/versions/latest");
    let app = axum::Router::new().fallback(move || async move { Redirect::temporary(&location) });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let options = [
        ("schema.registry.subject", "orders.proto"),
        ("schema.registry.header", "X-Registry-GroupId=sales"),
    ];
    let err = parser_config(&url, true, &options).await.unwrap_err();
    let err = err.to_report_string();
    assert!(err.contains("redirect to another origin"), "{err}");
}
