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

use std::str::FromStr as _;

use anyhow::Context as _;
use serde::Serialize;
use serde::de::DeserializeOwned;
use toml::map::Entry;
use toml::{Table, Value};

use crate::config::StreamingConfig;

def_anyhow_newtype! { pub ConfigMergeError }

/// Extract the section at `partial_path` from `partial`, merge it into `base` to override entries.
///
/// Tables will be merged recursively, while other fields (including arrays) will be replaced by
/// the `partial` config, if exists.
///
/// Returns an error if any of the input is invalid, or the merged config cannot be parsed.
/// Returns `None` if there's nothing to override.
pub fn merge_config<C: Serialize + DeserializeOwned + Clone>(
    base: &C,
    partial: &str,
    partial_path: impl IntoIterator<Item = &str>,
) -> Result<Option<C>, ConfigMergeError> {
    let partial_table = {
        let mut partial_table =
            Table::from_str(partial).context("failed to parse partial config")?;
        for k in partial_path {
            if let Some(v) = partial_table.remove(k)
                && let Value::Table(t) = v
            {
                partial_table = t;
            } else {
                // The section to override is not relevant.
                return Ok(None);
            }
        }
        partial_table
    };

    if partial_table.is_empty() {
        // Nothing to override.
        return Ok(None);
    }

    let mut base_table = Table::try_from(base).context("failed to serialize base config")?;

    fn merge_table(base_table: &mut Table, partial_table: Table) {
        for (k, v) in partial_table {
            match base_table.entry(k) {
                Entry::Vacant(entry) => {
                    // Unrecognized entry might be tolerated.
                    // So we simply keep it and defer the error (if any) until final deserialization.
                    entry.insert(v);
                }
                Entry::Occupied(mut entry) => {
                    let base_v = entry.get_mut();
                    merge_value(base_v, v);
                }
            }
        }
    }

    fn merge_value(base: &mut Value, partial: Value) {
        if let Value::Table(base_table) = base
            && let Value::Table(partial_table) = partial
        {
            merge_table(base_table, partial_table);
        } else {
            // We don't validate the type, but defer until final deserialization.
            *base = partial;
        }
    }

    merge_table(&mut base_table, partial_table);

    let merged: C = base_table
        .try_into()
        .context("failed to deserialize merged config")?;

    Ok(Some(merged))
}

/// Extract the `streaming` section from `partial`, merge it into `base` to override entries.
///
/// See [`merge_config`] for more details.
pub fn merge_streaming_config_section(
    base: &StreamingConfig,
    partial: &str,
) -> Result<Option<StreamingConfig>, ConfigMergeError> {
    let merged: Option<StreamingConfig> = merge_config(base, partial, ["streaming"])?;
    if let Some(config) = &merged {
        // Validate after merging so inherited values, including the compute node's actual
        // global settings, are checked together with the job override.
        config.validate()?;
    }
    Ok(merged)
}

#[cfg(test)]
#[expect(clippy::bool_assert_comparison)]
mod tests {
    use thiserror_ext::AsReport;

    use super::*;
    use crate::config::StreamingConfig;

    #[test]
    fn test_exchange_permits_validate_inherited_values() {
        let base = StreamingConfig::default();
        for initial in [128, 256] {
            let partial = format!("[streaming.developer]\nexchange_initial_permits = {initial}");
            let error = merge_streaming_config_section(&base, &partial).unwrap_err();
            assert_eq!(
                error.to_report_string(),
                format!(
                    "exchange_initial_permits ({initial}) must be greater than exchange_batched_permits (256)"
                )
            );
        }

        let partial = "[streaming.developer]\nexchange_batched_permits = 2048";
        assert!(merge_streaming_config_section(&base, partial).is_err());
    }

    #[test]
    fn test_exchange_permits_validate_actual_base() {
        let mut base = StreamingConfig::default();
        base.developer.exchange_batched_permits = 512;
        let partial = "[streaming.developer]\nexchange_initial_permits = 512";
        // This override is valid with defaults, but not with the actual inherited batch size.
        assert!(merge_streaming_config_section(&StreamingConfig::default(), partial).is_ok());
        assert!(merge_streaming_config_section(&base, partial).is_err());

        base.developer.exchange_batched_permits = 64;
        let partial = "[streaming.developer]\nexchange_initial_permits = 128";
        let merged = merge_streaming_config_section(&base, partial)
            .unwrap()
            .unwrap();
        assert_eq!(merged.developer.exchange_initial_permits, 128);
        assert_eq!(merged.developer.exchange_batched_permits, 64);
    }

    #[test]
    fn test_exchange_permits_valid_overrides() {
        let base = StreamingConfig::default();
        for (partial, initial, batched) in [
            ("exchange_initial_permits = 512", 512, 256),
            ("exchange_batched_permits = 128", 2048, 128),
            (
                "exchange_initial_permits = 128\nexchange_batched_permits = 64",
                128,
                64,
            ),
        ] {
            let partial = format!("[streaming.developer]\n{partial}");
            let merged = merge_streaming_config_section(&base, &partial)
                .unwrap()
                .unwrap();
            assert_eq!(merged.developer.exchange_initial_permits, initial);
            assert_eq!(merged.developer.exchange_batched_permits, batched);
        }
    }

    #[test]
    fn test_merge_streaming_config() {
        let mut base = StreamingConfig::default();
        base.developer.compute_client_config.connection_window_size = 64 * 1024 * 1024;
        base.developer.compute_client_config.stream_window_size = 1024 * 1024;
        assert_eq!(base.unsafe_disable_strict_consistency, false);
        assert_ne!(base.developer.chunk_size, 114514);
        assert_ne!(
            base.developer.compute_client_config.connect_timeout_secs,
            114514
        );

        let partial = r#"
            [streaming]
            unsafe_disable_strict_consistency = true

            [streaming.developer]
            chunk_size = 114514
            compute_client_config = { connect_timeout_secs = 114514 }
        "#;
        let merged = merge_streaming_config_section(&base, partial)
            .unwrap()
            .unwrap();

        // Demonstrate that the entries are merged.
        assert_eq!(merged.unsafe_disable_strict_consistency, true);
        assert_eq!(merged.developer.chunk_size, 114514);
        assert_eq!(
            merged.developer.compute_client_config.connect_timeout_secs,
            114514
        );

        // Demonstrate that the rest of the config is not affected.
        {
            let mut merged = merged;
            merged.unsafe_disable_strict_consistency = base.unsafe_disable_strict_consistency;
            merged.developer.chunk_size = base.developer.chunk_size;
            merged.developer.compute_client_config.connect_timeout_secs =
                base.developer.compute_client_config.connect_timeout_secs;

            pretty_assertions::assert_eq!(format!("{base:?}"), format!("{merged:?}"));
        }
    }

    #[test]
    fn test_projection_job_overrides_are_independent() {
        let mut base = StreamingConfig::default();
        base.developer.project_expr_concurrency = 3;
        base.developer.project_expr_inflight_request_concurrency = 20;
        let job_a = merge_streaming_config_section(
            &base,
            "[streaming.developer]\nproject_expr_concurrency = 7\nproject_expr_inflight_request_concurrency = 0",
        )
        .unwrap()
        .unwrap();
        let job_b = merge_streaming_config_section(
            &base,
            "[streaming.developer]\nproject_expr_inflight_request_concurrency = 5",
        )
        .unwrap()
        .unwrap();
        assert_eq!(job_a.developer.project_expr_concurrency, 7);
        assert_eq!(job_a.developer.project_expr_inflight_request_concurrency, 0);
        assert_eq!(job_b.developer.project_expr_concurrency, 3);
        assert_eq!(job_b.developer.project_expr_inflight_request_concurrency, 5);
        assert_eq!(base.developer.project_expr_concurrency, 3);
        assert_eq!(base.developer.project_expr_inflight_request_concurrency, 20);
    }

    #[test]
    fn test_not_relevant() {
        let base = StreamingConfig::default();
        let partial = r#"
            [batch.developer]
            chunk_size = 114514
        "#;
        let merged = merge_streaming_config_section(&base, partial).unwrap();
        assert!(
            merged.is_none(),
            "nothing to override, but got: {merged:#?}"
        );
    }

    #[test]
    fn test_nothing_to_override() {
        let base = StreamingConfig::default();
        let partial = r#"
            [streaming]
        "#;
        let merged = merge_streaming_config_section(&base, partial).unwrap();
        assert!(
            merged.is_none(),
            "nothing to override, but got: {merged:#?}"
        );
    }

    #[test]
    fn test_unrecognized_entry() {
        let base = StreamingConfig::default();
        let partial = r#"
            [streaming]
            no_such_entry = 114514

            [streaming.developer]
            no_such_dev_entry = 1919810
        "#;
        let merged = merge_streaming_config_section(&base, partial)
            .unwrap()
            .unwrap();

        let unrecognized = merged.unrecognized.into_inner();
        assert_eq!(unrecognized.len(), 1);
        assert_eq!(unrecognized["no_such_entry"], 114514);

        let dev_unrecognized = merged.developer.unrecognized.into_inner();
        assert_eq!(dev_unrecognized.len(), 1);
        assert_eq!(dev_unrecognized["no_such_dev_entry"], 1919810);
    }

    #[test]
    fn test_invalid_type() {
        let base = StreamingConfig::default();
        let partial = r#"
            [streaming.developer]
            chunk_size = "omakase"
        "#;
        let error = merge_streaming_config_section(&base, partial).unwrap_err();
        expect_test::expect![[r#"
            failed to deserialize merged config: invalid type: string "omakase", expected usize
            in `developer.chunk_size`
        "#]]
        .assert_eq(&error.to_report_string());
    }

    // Even though we accept `stream_` prefixed config key when deserializing the config, since
    // we perform merging atop of the raw `toml::Value`, we don't have the information about
    // the aliasing. Therefore, using a prefixed config key in config override will result in
    // a duplicate field error.
    #[test]
    fn test_override_with_legacy_prefixed_config() {
        let base = StreamingConfig::default();
        let partial = r#"
            [streaming.developer]
            stream_chunk_size = 114514
        "#;
        let error = merge_streaming_config_section(&base, partial).unwrap_err();
        expect_test::expect![[r#"
            failed to deserialize merged config: duplicate field `chunk_size`
            in `developer`
        "#]]
        .assert_eq(&error.to_report_string());
    }

    // Show that by explicitly overriding to empty string, we can set a `Some` back to `None`.
    #[test]
    fn test_some_back_to_none() {
        assert!(
            StreamingConfig::default()
                .actor_runtime_worker_threads_num
                .is_none()
        );

        let base = toml::from_str(
            r#"
            [streaming]
            actor_runtime_worker_threads_num = 114514
        "#,
        )
        .unwrap();
        let partial = r#"
            [streaming]
            actor_runtime_worker_threads_num = ""
        "#;

        let merged = merge_streaming_config_section(&base, partial)
            .unwrap()
            .unwrap();
        assert!(merged.actor_runtime_worker_threads_num.is_none());
    }
}
