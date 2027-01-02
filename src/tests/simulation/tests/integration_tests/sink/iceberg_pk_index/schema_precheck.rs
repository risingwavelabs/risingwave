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

// Reuse the catalog fixture, but exercise the ordinary Iceberg coordinator (without a PK index).
// Keep the failpoint_limited module name so nextest serializes access to the global registry.
mod failpoint_limited {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use anyhow::Result;
    use iceberg::spec::{
        NestedField, PrimitiveType, Schema, TableMetadataBuilder, Transform, Type,
        UnboundPartitionSpec,
    };
    use iceberg::{Catalog, TableCreation, TableIdent};
    use risingwave_common::catalog::{ColumnCatalog, ColumnDesc, ColumnId};
    use risingwave_common::config::RwConfig;
    use risingwave_common::types::DataType;
    use risingwave_common::util::addr::HostAddr;
    use risingwave_common::util::meta_addr::MetaAddressStrategy;
    use risingwave_connector::sink::iceberg::mock_v3_catalog_registry::register;
    use risingwave_meta_model::{pending_sink_state, table};
    use risingwave_pb::common::WorkerType;
    use risingwave_pb::common::worker_node::Property;
    use risingwave_pb::ddl_service::auto_schema_change_result::Outcome;
    use risingwave_pb::ddl_service::table_schema_change::TableChangeType;
    use risingwave_pb::ddl_service::{SchemaChangeEnvelope, TableSchemaChange};
    use risingwave_rpc_client::MetaClient;
    use risingwave_simulation::cluster::Session;
    use sea_orm::sea_query::Expr;
    use sea_orm::{ColumnTrait, Database, EntityTrait, QueryFilter};

    use super::super::mock_catalog::MockIcebergV3Catalog;
    use crate::sink::utils::start_sink_test_cluster;

    struct ApplyProbeGuard;

    impl Drop for ApplyProbeGuard {
        fn drop(&mut self) {
            fail::remove("sink_schema_change_apply");
        }
    }

    async fn recovery_count(session: &mut Session) -> Result<String> {
        session
            .run("SELECT count(*) FROM rw_catalog.rw_event_logs WHERE event_type LIKE '%RECOVERY%'")
            .await
    }

    async fn request_schema_change(
        expected: Outcome,
        attempts: usize,
        second_change: bool,
    ) -> Result<()> {
        let (client, _) = MetaClient::register_new(
            "http://meta-1:5690".parse::<MetaAddressStrategy>()?,
            WorkerType::RiseCtl,
            &"schema-precheck-test:0".parse::<HostAddr>()?,
            Property::default(),
            Arc::new(RwConfig::default().meta),
        )
        .await;
        let column = |name, ty| {
            ColumnCatalog::visible(ColumnDesc::named(name, ColumnId::placeholder(), ty))
                .to_protobuf()
        };
        let mut columns = vec![
            column("id", DataType::Int32),
            column("a.b", DataType::Varchar),
            column("event_time", DataType::Timestamp),
            column("added", DataType::Int32),
        ];
        if second_change {
            columns.push(column("added_again", DataType::Varchar));
        }
        let change = SchemaChangeEnvelope {
            table_changes: vec![TableSchemaChange {
                cdc_table_id: "1.public.precheck_table".to_owned(),
                change_type: TableChangeType::Alter as _,
                columns,
                upstream_ddl: if second_change {
                    "ALTER TABLE precheck_table ADD COLUMN added_again VARCHAR"
                } else {
                    "ALTER TABLE precheck_table ADD COLUMN added INT"
                }
                .to_owned(),
            }],
        };
        for _ in 0..attempts {
            let response = tokio::time::timeout(
                Duration::from_secs(30),
                client.auto_schema_change(change.clone()),
            )
            .await??;
            assert_eq!(response.results.len(), 1);
            assert!(
                response.results[0].table_id.is_some(),
                "CDC request must resolve the test table"
            );
            assert_eq!(response.results[0].outcome(), expected);
        }
        client.try_unregister().await;
        Ok(())
    }

    async fn bind_cdc_table(meta_sqlite_path: &std::path::Path) -> Result<()> {
        let db =
            Database::connect(format!("sqlite://{}?mode=rw", meta_sqlite_path.display())).await?;
        let result = table::Entity::update_many()
            .col_expr(
                table::Column::CdcTableId,
                Expr::value("1.public.precheck_table"),
            )
            .filter(table::Column::Name.eq("precheck_table"))
            .exec(&db)
            .await?;
        assert_eq!(result.rows_affected, 1);
        db.close().await?;
        Ok(())
    }

    async fn check_rejected_schema_change(is_exactly_once: bool) -> Result<()> {
        let mut cluster = start_sink_test_cluster().await?;
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "a.b", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "event_time", Type::Primitive(PrimitiveType::Timestamp))
                    .into(),
            ])
            .build()?;
        let metadata = TableMetadataBuilder::from_table_creation(
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .location("memory://precheck".to_owned())
                .build(),
        )?
        .add_default_partition_spec(
            UnboundPartitionSpec::builder()
                .add_partition_field(3, "event_day", Transform::Day)?
                .build(),
        )?
        .set_default_partition_spec(0)?
        .build()?
        .metadata;
        let ident = TableIdent::from_strs(["ns", "t"])?;
        let mock = MockIcebergV3Catalog::new(ident.clone(), metadata);
        let _catalog_guard = register(Arc::new(mock.clone()));
        let mut session = cluster.start_session();
        session.run("SET streaming_parallelism = 1").await?;
        session.run("SET sink_decouple = true").await?;
        session
            .run(r#"CREATE TABLE precheck_table (id INT PRIMARY KEY, "a.b" VARCHAR, event_time TIMESTAMP)"#)
            .await?;
        session
            .run(format!(
                "CREATE SINK precheck_sink FROM precheck_table WITH (
                    connector = 'iceberg', catalog.type = 'mock_v3',
                    warehouse.path = 'memory://precheck', database.name = 'ns', table.name = 't',
                    type = 'append-only', force_append_only = 'true',
                    is_exactly_once = '{is_exactly_once}', commit_checkpoint_interval = '1',
                    auto.schema.change = 'true')"
            ))
            .await?;
        session
            .run("INSERT INTO precheck_table VALUES (1, 'before', NULL)")
            .await?;
        session.run("FLUSH").await?;
        tokio::time::timeout(Duration::from_secs(60), mock.wait_for_event_count('I', 1)).await??;

        let apply_calls = Arc::new(AtomicUsize::new(0));
        let _probe_guard = ApplyProbeGuard;
        fail::cfg_callback("sink_schema_change_apply", {
            let apply_calls = apply_calls.clone();
            move || {
                apply_calls.fetch_add(1, Ordering::SeqCst);
            }
        })
        .unwrap();
        // Allow baseline recovery events to reach the event-log buffer before taking the baseline.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let recoveries = recovery_count(&mut session).await?;
        let original_table = session.run("DESCRIBE precheck_table").await?;
        let original_sink = session.run("DESCRIBE precheck_sink").await?;
        let original = mock.load_table(&ident).await?;
        for (column, reason) in [
            ("a STRUCT<b INT>", "multiple fields for name a.b"),
            ("event_day DATE", "partition field name"),
            (r#""other.name" INT"#, "contains a dot"),
        ] {
            let err = session
                .run(format!("ALTER TABLE precheck_table ADD COLUMN {column}"))
                .await
                .unwrap_err();
            assert!(format!("{err:#}").contains(reason), "{err:#}");
        }
        assert_eq!(
            mock.load_table(&ident).await?.metadata().current_schema(),
            original.metadata().current_schema()
        );
        let db = Database::connect(format!(
            "sqlite://{}?mode=rw",
            cluster.meta_sqlite_path().display()
        ))
        .await?;
        assert!(
            pending_sink_state::Entity::find()
                .filter(pending_sink_state::Column::SchemaChange.is_not_null())
                .one(&db)
                .await?
                .is_none()
        );
        db.close().await?;

        // Exercise the CDC Meta/Frontend RPC path without requiring an external CDC connector.
        bind_cdc_table(cluster.meta_sqlite_path()).await?;
        mock.set_err_rate_catalog_load(1.0);

        cluster
            .run_on_client(request_schema_change(Outcome::Failed, 3, false))
            .await?;

        assert!(
            mock.count_events('i') >= 3,
            "each request must exercise the catalog outage"
        );
        assert_eq!(apply_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            session.run("DESCRIBE precheck_table").await?,
            original_table
        );
        assert_eq!(session.run("DESCRIBE precheck_sink").await?, original_sink);
        session
            .run("INSERT INTO precheck_table VALUES (2, 'after', NULL)")
            .await?;
        session.run("FLUSH").await?;
        assert_eq!(
            session.run("SELECT count(*) FROM precheck_table").await?,
            "2"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(recovery_count(&mut session).await?, recoveries);
        assert_eq!(apply_calls.load(Ordering::SeqCst), 0);
        mock.set_err_rate_catalog_load(0.0);
        tokio::time::timeout(Duration::from_secs(60), mock.wait_for_event_count('I', 2)).await??;
        cluster
            .run_on_client(request_schema_change(Outcome::Applied, 1, false))
            .await?;
        tokio::time::timeout(Duration::from_secs(60), async {
            while apply_calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await?;
        // This ordinary table stands in for a CDC table. Replacement replans its SQL definition,
        // so restore the synthetic CDC binding before issuing more CDC requests.
        bind_cdc_table(cluster.meta_sqlite_path()).await?;
        // A replayed CDC event must be filtered by the current table catalog before precheck.
        // Make the catalog unavailable again: the no-op must still succeed without a probe.
        mock.set_err_rate_catalog_load(1.0);
        cluster
            .run_on_client(request_schema_change(Outcome::Noop, 1, false))
            .await?;
        assert_eq!(apply_calls.load(Ordering::SeqCst), 1);
        mock.set_err_rate_catalog_load(0.0);
        // A distinct second change must pass through precheck with the updated writer schema.
        cluster
            .run_on_client(request_schema_change(Outcome::Applied, 1, true))
            .await?;
        session
            .run("INSERT INTO precheck_table VALUES (3, 'second change', NULL, 30, 'new value')")
            .await?;
        session.run("FLUSH").await?;
        tokio::time::timeout(Duration::from_secs(60), mock.wait_for_event_count('I', 3)).await??;
        assert_eq!(apply_calls.load(Ordering::SeqCst), 2);
        let description = session.run("DESCRIBE precheck_sink").await?;
        assert!(description.contains("added_again"), "{description}");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(recovery_count(&mut session).await?, recoveries);
        session.run("DROP SINK precheck_sink").await?;
        session.run("DROP TABLE precheck_table").await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_schema_precheck_failure_avoids_recovery_single_phase() -> Result<()> {
        check_rejected_schema_change(false).await
    }

    #[tokio::test]
    async fn test_schema_precheck_failure_avoids_recovery_two_phase() -> Result<()> {
        check_rejected_schema_change(true).await
    }
}
