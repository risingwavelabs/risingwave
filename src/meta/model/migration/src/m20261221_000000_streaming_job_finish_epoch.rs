use sea_orm_migration::prelude::*;

use crate::sea_orm::ConnectionTrait;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // MySQL commits DDL implicitly, so a retry may find the column.
        if !manager.has_column("streaming_job", "finish_epoch").await? {
            manager
                .alter_table(
                    Table::alter()
                        .table(StreamingJob::Table)
                        .add_column(
                            ColumnDef::new(StreamingJob::FinishEpoch)
                                .big_integer()
                                .null(),
                        )
                        .to_owned(),
                )
                .await?;
        }

        // The epochs that completed the existing jobs are unknown, but they are not after the last
        // committed epoch. If there is none, no time before the upgrade can be read.
        manager
            .get_connection()
            .execute_unprepared(
                "UPDATE streaming_job \
                 SET finish_epoch = (SELECT COALESCE(MAX(epoch), 0) FROM hummock_epoch_to_version) \
                 WHERE job_status = 'CREATED'",
            )
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(StreamingJob::Table)
                    .drop_column(StreamingJob::FinishEpoch)
                    .to_owned(),
            )
            .await
    }
}

#[derive(DeriveIden)]
enum StreamingJob {
    Table,
    FinishEpoch,
}

#[cfg(test)]
mod tests {
    use sea_orm::{Database, DatabaseBackend, Statement};

    use super::*;

    #[tokio::test]
    async fn test_existing_jobs() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared(
            "CREATE TABLE streaming_job (job_id INTEGER, job_status TEXT); \
             CREATE TABLE hummock_epoch_to_version (epoch BIGINT, table_id BIGINT); \
             INSERT INTO streaming_job VALUES (1, 'CREATED'), (2, 'CREATING')",
        )
        .await
        .unwrap();
        let manager = SchemaManager::new(&db);
        let finish_epochs = async || -> Vec<Option<i64>> {
            let sql = "SELECT finish_epoch FROM streaming_job ORDER BY job_id";
            db.query_all(Statement::from_string(DatabaseBackend::Sqlite, sql))
                .await
                .unwrap()
                .into_iter()
                .map(|row| row.try_get_by_index(0).unwrap())
                .collect()
        };

        Migration.up(&manager).await.unwrap();
        assert_eq!(finish_epochs().await, [Some(0), None]);

        db.execute_unprepared("INSERT INTO hummock_epoch_to_version VALUES (100, 1), (200, 3)")
            .await
            .unwrap();
        Migration.up(&manager).await.unwrap();
        assert_eq!(finish_epochs().await, [Some(200), None]);
    }
}
