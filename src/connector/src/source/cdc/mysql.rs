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

use std::collections::BTreeMap;

use rand::Rng;
use risingwave_common::bail;
use risingwave_pb::secret::PbSecretRef;

use crate::WithPropertiesExt;
use crate::connector_common::SslMode;
use crate::error::ConnectorResult;
use crate::source::cdc::{
    CdcSourceDdlValidator, CdcSourceExternalTableIdentifier, CdcSourceRuntimeFlags,
    CdcSourceTypeTrait, Mysql, check_alter_with_options_inner, check_common_with_options,
};

/// Persisted in source properties and inherited by CDC table descriptors. Only CREATE
/// stamps this marker, so restarting or replanning an old source keeps its TLS policy.
const MYSQL_SSL_MODE_VERSION: &str = "rw.mysql.ssl.mode.version";

/// Resolve the TLS mode for Rust connections without changing the options sent to Debezium.
pub(super) fn mysql_ssl_mode(props: &BTreeMap<String, String>) -> ConnectorResult<SslMode> {
    let Some(value) = props.get("ssl.mode") else {
        return Ok(SslMode::Disabled);
    };
    let mode = match value.trim().to_ascii_lowercase().as_str() {
        "verify_ca" => SslMode::VerifyCa,
        "verify_identity" => SslMode::VerifyFull,
        mode => mode
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid MySQL `ssl.mode`"))?,
    };
    // The old Rust reader required encryption for verification modes but did not
    // verify certificates. Decide before connecting, never retry a failed handshake.
    if !props.contains_key(MYSQL_SSL_MODE_VERSION)
        && matches!(mode, SslMode::VerifyCa | SslMode::VerifyFull)
    {
        static WARN: std::sync::Once = std::sync::Once::new();
        WARN.call_once(|| {
            tracing::warn!(
                "Using legacy MySQL CDC TLS policy for Rust monitoring and snapshot reads. \
                 Connections are encrypted without certificate verification. \
                 Create a new source to enforce certificate verification."
            );
        });
        return Ok(SslMode::Required);
    }
    Ok(mode)
}

// ------- Runtime flags -------

impl CdcSourceRuntimeFlags for Mysql {
    const CAN_AUTO_SCHEMA_CHANGE: bool = true;
    const CAN_BACKFILL: bool = true;
    const CAN_USE_TRANSACTION_METADATA: bool = true;
    const NEEDS_NON_EMPTY_INITIAL_OFFSET: bool = true;
}

// ------- DDL validation -------

impl CdcSourceDdlValidator for Mysql {
    fn check_and_fill_create_with_options(
        props: &mut BTreeMap<String, String>,
        secret_refs: &BTreeMap<String, PbSecretRef>,
    ) -> ConnectorResult<()> {
        check_common_with_options::<Self>(props, secret_refs)?;
        // MariaDB shares this validator for server ID generation only.
        if props.get_connector().as_deref() == Some(Self::CDC_CONNECTOR_NAME) {
            if props.contains_key(MYSQL_SSL_MODE_VERSION)
                || secret_refs.contains_key(MYSQL_SSL_MODE_VERSION)
            {
                bail!("'{MYSQL_SSL_MODE_VERSION}' is reserved for internal use");
            }
            props.insert(MYSQL_SSL_MODE_VERSION.into(), "1".into());
        }
        // Generate a random server id for mysql cdc source if needed
        // `server.id` (in the range from 1 to 2^32 - 1). This value MUST be unique across whole replication
        // group (that is, different from any other server id being used by any master or slave)
        props
            .entry("server.id".to_owned())
            .or_insert(rand::rng().random_range(1..u32::MAX).to_string());
        Ok(())
    }

    fn check_alter_with_options(
        props: &BTreeMap<String, String>,
        secret_refs: &BTreeMap<String, PbSecretRef>,
    ) -> ConnectorResult<()> {
        check_common_with_options::<Self>(props, secret_refs)?;
        check_alter_with_options_inner(
            Self::CDC_CONNECTOR_NAME,
            props,
            secret_refs,
            &[
                "cdc.source.wait.streaming.start.timeout",
                "debezium.max.queue.size",
                "debezium.queue.memory.ratio",
                "hostname",
                "port",
                "password",
            ],
        )
    }
}

// ------- External table identifier -------

impl CdcSourceExternalTableIdentifier for Mysql {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::cdc::{MYSQL_CDC_CONNECTOR, Mariadb};

    #[test]
    fn mysql_ssl_mode_for_new_and_persisted_sources() {
        let mut props = BTreeMap::from([("connector".into(), MYSQL_CDC_CONNECTOR.into())]);
        let mut created = props.clone();
        Mysql::check_and_fill_create_with_options(&mut created, &BTreeMap::new()).unwrap();
        assert_eq!(mysql_ssl_mode(&props).unwrap(), SslMode::Disabled);
        assert_eq!(mysql_ssl_mode(&created).unwrap(), SslMode::Disabled);
        for (value, expected) in [
            ("disabled", SslMode::Disabled),
            ("PREFERRED", SslMode::Preferred),
            ("Prefer", SslMode::Preferred),
            ("ReQuIrEd", SslMode::Required),
            ("VERIFY_CA", SslMode::VerifyCa),
            ("verify_identity", SslMode::VerifyFull),
            (" Verify_Identity ", SslMode::VerifyFull),
            ("VERIFY-CA", SslMode::VerifyCa),
            ("verify-full", SslMode::VerifyFull),
        ] {
            props.insert("ssl.mode".into(), value.into());
            let legacy = match expected {
                SslMode::VerifyCa | SslMode::VerifyFull => SslMode::Required,
                _ => expected.clone(),
            };
            assert_eq!(mysql_ssl_mode(&props).unwrap(), legacy);

            created.insert("ssl.mode".into(), value.into());
            assert_eq!(mysql_ssl_mode(&created).unwrap(), expected);
            assert_eq!(created["ssl.mode"], value);
        }
        for value in ["", "typo"] {
            props.insert("ssl.mode".into(), value.into());
            created.insert("ssl.mode".into(), value.into());
            assert!(mysql_ssl_mode(&props).is_err());
            assert!(mysql_ssl_mode(&created).is_err());
        }
    }

    #[test]
    fn mysql_ssl_version_is_internal_and_mysql_only() {
        let mut props = BTreeMap::from([("connector".into(), MYSQL_CDC_CONNECTOR.into())]);
        let reserved = BTreeMap::from([(MYSQL_SSL_MODE_VERSION.into(), "0".into())]);
        let secret = BTreeMap::from([(MYSQL_SSL_MODE_VERSION.into(), PbSecretRef::default())]);
        assert!(Mysql::check_and_fill_create_with_options(&mut props, &secret).is_err());
        props.extend(reserved.clone());
        assert!(Mysql::check_and_fill_create_with_options(&mut props, &BTreeMap::new()).is_err());
        assert!(Mysql::check_alter_with_options(&reserved, &BTreeMap::new()).is_err());
        assert!(Mysql::check_alter_with_options(&BTreeMap::new(), &secret).is_err());

        let mut maria = BTreeMap::from([("connector".into(), Mariadb::CDC_CONNECTOR_NAME.into())]);
        Mariadb::check_and_fill_create_with_options(&mut maria, &BTreeMap::new()).unwrap();
        assert!(!maria.contains_key(MYSQL_SSL_MODE_VERSION));
    }
}
