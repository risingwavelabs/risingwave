use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // MySQL commits DDL implicitly, so a retry may find the column.
        if manager
            .has_column("hummock_epoch_to_version", "prev_committed_epoch")
            .await?
        {
            return Ok(());
        }
        manager
            .alter_table(
                Table::alter()
                    .table(HummockEpochToVersion::Table)
                    .add_column(
                        ColumnDef::new(HummockEpochToVersion::PrevCommittedEpoch)
                            .big_integer()
                            .null(),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(HummockEpochToVersion::Table)
                    .drop_column(HummockEpochToVersion::PrevCommittedEpoch)
                    .to_owned(),
            )
            .await
    }
}

#[derive(DeriveIden)]
enum HummockEpochToVersion {
    Table,
    PrevCommittedEpoch,
}
