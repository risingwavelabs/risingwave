use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};
use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

const INDEXES: [(&str, UserPrivilege); 2] = [
    ("idx_user_privilege_oid_m20261201", UserPrivilege::Oid),
    (
        "idx_user_privilege_dependent_id_m20261201",
        UserPrivilege::DependentId,
    ),
];

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for (name, column) in INDEXES {
            // Object deletion looks up oid, and each deleted privilege looks up dependent_id.
            // The existing (user_id, oid, action, granted_by) index cannot serve these lookups
            // efficiently. Reuse operator-created indexes and MySQL's implicit FK indexes too.
            if !has_supporting_index(manager, &column.to_string()).await? {
                // An operator may have used even the migration's preferred name for an index
                // that does not cover this lookup. Keep it and choose an unused name instead.
                let mut index_name = name.to_owned();
                let mut suffix = 0;
                while index_name_exists(manager, &index_name).await? {
                    suffix += 1;
                    index_name = format!("{name}_{suffix}");
                }
                manager
                    .create_index(
                        Index::create()
                            .name(&index_name)
                            .table(UserPrivilege::Table)
                            .col(column)
                            .to_owned(),
                    )
                    .await?;
            }
        }
        Ok(())
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        // These physical indexes are compatible with older versions. Keep them on rollback:
        // reused operator indexes and collision-dependent names have no persisted ownership.
        // Dropping the table will remove the indexes normally.
        Ok(())
    }
}

async fn index_name_exists(manager: &SchemaManager<'_>, name: &str) -> Result<bool, DbErr> {
    let backend = manager.get_database_backend();
    let sql = match backend {
        // PostgreSQL and SQLite share index names with other relations in the same schema,
        // so checking only indexes attached to user_privilege would miss name collisions.
        DatabaseBackend::Postgres => {
            "SELECT 1 FROM pg_class WHERE relname = $1 AND relnamespace = \
             (SELECT relnamespace FROM pg_class WHERE oid = 'user_privilege'::regclass) LIMIT 1"
        }
        DatabaseBackend::MySql => {
            "SELECT 1 FROM information_schema.statistics \
             WHERE table_schema = DATABASE() AND table_name = 'user_privilege' \
             AND LOWER(index_name) = LOWER(?) LIMIT 1"
        }
        DatabaseBackend::Sqlite => {
            "SELECT 1 FROM sqlite_master WHERE name = ? COLLATE NOCASE LIMIT 1"
        }
    };
    Ok(manager
        .get_connection()
        .query_one(Statement::from_sql_and_values(backend, sql, [name.into()]))
        .await?
        .is_some())
}

/// Require an unconditional index whose first key is the lookup column, regardless of its name.
/// In particular, an interrupted migration can reuse its first index when retried.
async fn has_supporting_index(manager: &SchemaManager<'_>, column: &str) -> Result<bool, DbErr> {
    let backend = manager.get_database_backend();
    let sql = match backend {
        DatabaseBackend::Postgres => {
            "SELECT 1 FROM pg_index i \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
             JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_am am ON am.oid = c.relam \
             WHERE i.indrelid = 'user_privilege'::regclass AND a.attname = $1 \
             AND i.indisvalid AND i.indisready AND i.indpred IS NULL \
             AND am.amname = 'btree' LIMIT 1"
        }
        DatabaseBackend::MySql => {
            "SELECT 1 FROM information_schema.statistics \
             WHERE table_schema = DATABASE() AND table_name = 'user_privilege' \
             AND column_name = ? AND seq_in_index = 1 \
             AND index_type = 'BTREE' AND sub_part IS NULL LIMIT 1"
        }
        DatabaseBackend::Sqlite => {
            "SELECT 1 FROM pragma_index_list('user_privilege') AS i \
             JOIN pragma_index_xinfo(i.name) AS c \
             WHERE i.partial = 0 AND c.seqno = 0 AND c.name = ? \
             AND c.coll = 'BINARY' LIMIT 1"
        }
    };
    Ok(manager
        .get_connection()
        .query_one(Statement::from_sql_and_values(
            backend,
            sql,
            [column.into()],
        ))
        .await?
        .is_some())
}

#[derive(DeriveIden, Clone, Copy)]
enum UserPrivilege {
    Table,
    Oid,
    DependentId,
}

#[cfg(test)]
mod tests {
    use sea_orm::{Database, DatabaseConnection};

    use super::*;

    async fn legacy_database() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE object (oid INTEGER PRIMARY KEY)",
            "CREATE TABLE user_privilege (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, \
             oid INTEGER NOT NULL REFERENCES object(oid) ON DELETE CASCADE, \
             action TEXT NOT NULL, granted_by INTEGER NOT NULL, \
             dependent_id INTEGER REFERENCES user_privilege(id) ON DELETE CASCADE)",
            "CREATE UNIQUE INDEX idx_user_privilege_item \
             ON user_privilege(user_id, oid, action, granted_by)",
            "INSERT INTO object VALUES (1), (2)",
            "INSERT INTO user_privilege VALUES \
             (1, 1, 1, 'SELECT', 1, NULL), (2, 2, 1, 'SELECT', 1, 1), \
             (3, 3, 2, 'SELECT', 2, 2), (4, 4, 2, 'SELECT', 1, NULL)",
        ] {
            db.execute_unprepared(sql).await.unwrap();
        }
        db
    }

    #[tokio::test]
    async fn test_indexes_support_cascade_lookups() {
        let db = legacy_database().await;
        let manager = SchemaManager::new(&db);
        Migration.up(&manager).await.unwrap();

        for (name, column) in INDEXES {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
            let plan = db
                .query_all(Statement::from_string(
                    DatabaseBackend::Sqlite,
                    format!(
                        "EXPLAIN QUERY PLAN SELECT id FROM user_privilege WHERE {} = 1",
                        column.to_string()
                    ),
                ))
                .await
                .unwrap();
            assert!(plan.iter().any(|row| {
                let detail: String = row.try_get("", "detail").unwrap();
                detail.contains("SEARCH") && detail.contains(name)
            }));
        }

        // The second object's derived grant must be removed through the self-referencing FK,
        // while its independent grant and the object itself remain intact.
        db.execute_unprepared("DELETE FROM object WHERE oid = 1")
            .await
            .unwrap();
        let rows = db
            .query_all(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT id FROM user_privilege ORDER BY id",
            ))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].try_get::<i32>("", "id").unwrap(), 4);
        assert!(
            db.query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT oid FROM object WHERE oid = 2",
            ))
            .await
            .unwrap()
            .is_some()
        );
    }

    #[tokio::test]
    async fn test_partial_migration_retry_and_down() {
        let db = legacy_database().await;
        let manager = SchemaManager::new(&db);
        // Simulate a non-transactional backend exiting between the two CREATE INDEX statements.
        db.execute_unprepared(&format!(
            "CREATE INDEX {} ON user_privilege(oid)",
            INDEXES[0].0
        ))
        .await
        .unwrap();
        Migration.up(&manager).await.unwrap();
        Migration.up(&manager).await.unwrap();
        for (name, _) in INDEXES {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
        }

        Migration.down(&manager).await.unwrap();
        Migration.down(&manager).await.unwrap();
        for (name, _) in INDEXES {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
        }
        assert!(
            manager
                .has_index("user_privilege", "idx_user_privilege_item")
                .await
                .unwrap()
        );
        Migration.up(&manager).await.unwrap();
    }

    #[tokio::test]
    async fn test_reuses_existing_leading_column_indexes() {
        let db = legacy_database().await;
        let manager = SchemaManager::new(&db);
        for sql in [
            "CREATE INDEX manual_oid ON user_privilege(oid, action)",
            "CREATE INDEX manual_dependent_id ON user_privilege(dependent_id, id)",
        ] {
            db.execute_unprepared(sql).await.unwrap();
        }
        Migration.up(&manager).await.unwrap();
        for (name, _) in INDEXES {
            assert!(!manager.has_index("user_privilege", name).await.unwrap());
        }
        Migration.down(&manager).await.unwrap();
        for name in ["manual_oid", "manual_dependent_id"] {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_partial_and_nonleading_indexes_do_not_cover_all_grants() {
        let db = legacy_database().await;
        let manager = SchemaManager::new(&db);
        for sql in [
            "CREATE INDEX partial_oid ON user_privilege(oid) WHERE action = 'SELECT'",
            "CREATE INDEX nonleading_dependent_id ON user_privilege(user_id, dependent_id)",
        ] {
            db.execute_unprepared(sql).await.unwrap();
        }
        Migration.up(&manager).await.unwrap();
        for (name, _) in INDEXES {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_operator_index_names_do_not_block_upgrade() {
        let db = legacy_database().await;
        let manager = SchemaManager::new(&db);
        let operator_indexes = ["idx_user_privilege_oid", "idx_user_privilege_dependent_id"];
        for sql in [
            "CREATE INDEX idx_user_privilege_oid ON user_privilege(oid) WHERE action = 'SELECT'",
            "CREATE INDEX idx_user_privilege_dependent_id ON user_privilege(user_id, dependent_id)",
        ] {
            db.execute_unprepared(sql).await.unwrap();
        }

        Migration.up(&manager).await.unwrap();
        Migration.up(&manager).await.unwrap();
        for (name, column) in INDEXES {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
            assert!(
                has_supporting_index(&manager, &column.to_string())
                    .await
                    .unwrap()
            );
        }

        Migration.down(&manager).await.unwrap();
        for name in operator_indexes {
            assert!(manager.has_index("user_privilege", name).await.unwrap());
        }
        for (_, column) in INDEXES {
            assert!(
                has_supporting_index(&manager, &column.to_string())
                    .await
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn test_occupied_migration_names_and_cross_table_collision() {
        let db = legacy_database().await;
        let manager = SchemaManager::new(&db);
        db.execute_unprepared("CREATE TABLE other_table (value INTEGER)")
            .await
            .unwrap();
        for (name, _) in INDEXES {
            db.execute_unprepared(&format!("CREATE INDEX {name} ON other_table(value)"))
                .await
                .unwrap();
            // SQLite index names are case-insensitive, including names on other tables.
            db.execute_unprepared(&format!(
                "CREATE INDEX {}_1 ON user_privilege(user_id)",
                name.to_uppercase()
            ))
            .await
            .unwrap();
        }

        Migration.up(&manager).await.unwrap();
        Migration.up(&manager).await.unwrap();
        for (name, _) in INDEXES {
            assert!(
                manager
                    .has_index("user_privilege", format!("{name}_2"))
                    .await
                    .unwrap()
            );
        }
        Migration.down(&manager).await.unwrap();
        for (name, column) in INDEXES {
            assert!(manager.has_index("other_table", name).await.unwrap());
            assert!(
                has_supporting_index(&manager, &column.to_string())
                    .await
                    .unwrap()
            );
        }
    }
}
