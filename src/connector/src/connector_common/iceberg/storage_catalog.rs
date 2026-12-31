// Copyright 2024 RisingWave Labs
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

//! This module provide storage catalog.

#![expect(
    clippy::disallowed_types,
    reason = "construct iceberg::Error to implement the trait"
)]

use std::collections::HashMap;
use std::sync::{Arc, Once};

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use iceberg::io::{
    AZBLOB_ACCOUNT_KEY, AZBLOB_ACCOUNT_NAME, AZBLOB_ENDPOINT, FileIO, FileIOBuilder,
    GCS_CREDENTIALS_JSON, GCS_DISABLE_CONFIG_LOAD, S3_ACCESS_KEY_ID, S3_ASSUME_ROLE_ARN,
    S3_DISABLE_CONFIG_LOAD, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg::spec::{TableMetadata, TableMetadataBuilder, TableProperties};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime, TableCommit,
    TableCreation, TableIdent,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use itertools::Itertools;
use thiserror_ext::AsReport;
use typed_builder::TypedBuilder;

#[derive(Debug)]
pub enum StorageCatalogConfig {
    S3(StorageCatalogS3Config),
    Gcs(StorageCatalogGcsConfig),
    Azblob(StorageCatalogAzblobConfig),
}

#[derive(Clone, Debug, TypedBuilder)]
pub struct StorageCatalogS3Config {
    warehouse: String,
    access_key: Option<String>,
    secret_key: Option<String>,
    iam_role_arn: Option<String>,
    endpoint: Option<String>,
    region: Option<String>,
    path_style_access: Option<bool>,
    enable_config_load: Option<bool>,
}

#[derive(Clone, Debug, TypedBuilder)]
pub struct StorageCatalogGcsConfig {
    warehouse: String,
    credential: Option<String>,
    enable_config_load: Option<bool>,
}

#[derive(Clone, Debug, TypedBuilder)]
pub struct StorageCatalogAzblobConfig {
    warehouse: String,
    account_name: Option<String>,
    account_key: Option<String>,
    endpoint: Option<String>,
}

/// File system catalog, with the file layout of Iceberg's `HadoopCatalog`.
///
/// Version `N` of a table is the file `metadata/v{N}.metadata.json`. A commit creates the file of
/// the next version, which only succeeds if that file does not exist, so concurrent commits
/// conflict instead of overwriting each other.
///
/// `metadata/version-hint.text` is written after the commit and only saves readers from
/// searching the latest version. It can be missing or too low, because a writer can die before it
/// writes the hint or write it late.
#[derive(Debug)]
pub struct StorageCatalog {
    warehouse: String,
    file_io: FileIO,
}

impl StorageCatalog {
    pub fn new(config: StorageCatalogConfig) -> Result<Self> {
        let (warehouse, file_io) = match config {
            StorageCatalogConfig::S3(config) => {
                let mut file_io_builder = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::s3()));
                if let Some(access_key) = &config.access_key {
                    file_io_builder = file_io_builder.with_prop(S3_ACCESS_KEY_ID, access_key)
                };
                if let Some(secret_key) = &config.secret_key {
                    file_io_builder = file_io_builder.with_prop(S3_SECRET_ACCESS_KEY, secret_key)
                };
                if let Some(iam_role_arn) = &config.iam_role_arn {
                    file_io_builder = file_io_builder.with_prop(S3_ASSUME_ROLE_ARN, iam_role_arn);
                }
                if let Some(endpoint) = &config.endpoint {
                    file_io_builder = file_io_builder.with_prop(S3_ENDPOINT, endpoint)
                }
                if let Some(region) = &config.region {
                    file_io_builder = file_io_builder.with_prop(S3_REGION, region)
                }
                if let Some(path_style_access) = &config.path_style_access {
                    file_io_builder =
                        file_io_builder.with_prop(S3_PATH_STYLE_ACCESS, path_style_access);
                }
                let enable_config_load = config.enable_config_load.unwrap_or(false);
                file_io_builder = file_io_builder
                    .with_prop(S3_DISABLE_CONFIG_LOAD, (!enable_config_load).to_string());
                (config.warehouse, file_io_builder.build())
            }
            StorageCatalogConfig::Gcs(config) => {
                let mut file_io_builder =
                    FileIOBuilder::new(Arc::new(OpenDalStorageFactory::gcs()));
                if let Some(credential) = &config.credential {
                    file_io_builder = file_io_builder.with_prop(GCS_CREDENTIALS_JSON, credential)
                };
                let enable_config_load = config.enable_config_load.unwrap_or(false);
                file_io_builder = file_io_builder
                    .with_prop(GCS_DISABLE_CONFIG_LOAD, (!enable_config_load).to_string());
                (config.warehouse, file_io_builder.build())
            }
            StorageCatalogConfig::Azblob(config) => {
                let mut file_io_builder =
                    FileIOBuilder::new(Arc::new(OpenDalStorageFactory::azblob()));
                if let Some(account_name) = &config.account_name {
                    file_io_builder = file_io_builder.with_prop(AZBLOB_ACCOUNT_NAME, account_name)
                };
                if let Some(account_key) = &config.account_key {
                    file_io_builder = file_io_builder.with_prop(AZBLOB_ACCOUNT_KEY, account_key)
                };
                if let Some(endpoint) = &config.endpoint {
                    file_io_builder = file_io_builder.with_prop(AZBLOB_ENDPOINT, endpoint)
                };
                (config.warehouse, file_io_builder.build())
            }
        };

        Ok(StorageCatalog { warehouse, file_io })
    }

    /// Read version hint of table.
    ///
    /// `table_path`: relative path of table dir under warehouse root.
    async fn read_version_hint(&self, table_path: &str) -> Result<i32> {
        let content = self
            .file_io
            .new_input(version_hint_path(table_path))?
            .read()
            .await?;
        let version_hint = String::from_utf8(content.to_vec()).map_err(|err| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Fail to convert version_hint from utf8 to string: {}",
                    err.as_report()
                ),
            )
        })?;

        version_hint
            .parse()
            .map_err(|_| Error::new(ErrorKind::DataInvalid, "parse version hint failed"))
    }

    fn namespace_path(&self, namespace: &NamespaceIdent) -> String {
        std::iter::once(self.warehouse.trim_end_matches('/'))
            .chain(namespace.iter().map(String::as_str))
            .join("/")
    }

    fn table_path(&self, table: &TableIdent) -> String {
        format!("{}/{}", self.namespace_path(&table.namespace), table.name)
    }

    /// Find the latest committed version of a table, going forward from the version hint.
    async fn latest_version(&self, table_path: &str) -> Result<i32> {
        let mut version = if self.file_io.exists(version_hint_path(table_path)).await? {
            self.read_version_hint(table_path).await?
        } else {
            0
        };
        while self
            .file_io
            .exists(metadata_file_path(table_path, version + 1))
            .await?
        {
            version += 1;
        }
        if version == 0 {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("no version hint or metadata file found for table {table_path}"),
            ));
        }
        Ok(version)
    }

    async fn load_metadata(&self, table_path: &str, version: i32) -> Result<TableMetadata> {
        let content = self
            .file_io
            .new_input(metadata_file_path(table_path, version))?
            .read()
            .await?;
        Ok(serde_json::from_slice(&content)?)
    }

    fn build_table(&self, table: &TableIdent, metadata: TableMetadata) -> Result<Table> {
        Table::builder()
            .metadata(metadata)
            .identifier(table.clone())
            .file_io(self.file_io.clone())
            .runtime(Runtime::try_current()?)
            // Only support readonly table for storage catalog now.
            .readonly(true)
            .build()
    }

    /// Commit `metadata` as the given version. Returns `false` if this version already exists.
    async fn try_commit(
        &self,
        table_path: &str,
        version: i32,
        metadata: &TableMetadata,
    ) -> Result<bool> {
        let path = metadata_file_path(table_path, version);
        let content = Bytes::from(serde_json::to_vec(metadata)?);
        let output = self.file_io.new_output(&path)?;
        match output.write_if_not_exists(content.clone()).await {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::PreconditionFailed => {
                // If the response to a successful write is lost, the retry in the storage layer
                // finds the file of this commit.
                if output.to_input_file().read().await? != content {
                    return Ok(false);
                }
            }
            Err(err) if err.kind() == ErrorKind::FeatureUnsupported => {
                static WARN_ONCE: Once = Once::new();
                WARN_ONCE.call_once(|| {
                    tracing::warn!(
                        path,
                        error = %err.as_report(),
                        "object store does not support conditional writes, concurrent commits to an Iceberg table in a storage catalog can be lost",
                    );
                });
                if output.exists().await? {
                    return Ok(false);
                }
                output.write(content).await?;
            }
            Err(err) => return Err(err),
        }

        // The table is committed, so an outdated hint must not fail the commit.
        if let Err(err) = self
            .file_io
            .new_output(version_hint_path(table_path))?
            .write(version.to_string().into())
            .await
        {
            tracing::warn!(
                path,
                error = %err.as_report(),
                "failed to write the version hint of an Iceberg table",
            );
        }
        Ok(true)
    }

    /// Remove the metadata files of a dropped table from the path of a new one. A commit that runs
    /// while the table is dropped can leave them, and they look like later versions of the new table.
    async fn remove_dropped_metadata(&self, table_path: &str) -> Result<()> {
        let entries: Vec<_> = self
            .file_io
            .list(format!("{table_path}/metadata"), false)
            .await?
            .try_collect()
            .await?;
        // The first version is always written first, so with it the files belong to a table that has
        // been created at the same time.
        if entries
            .iter()
            .any(|entry| entry.path.ends_with("/v1.metadata.json"))
        {
            return Ok(());
        }
        for entry in entries {
            if entry.path.ends_with(".metadata.json") {
                self.file_io.delete(&entry.path).await?;
            }
        }
        Ok(())
    }
}

fn metadata_file_path(table_path: &str, version: i32) -> String {
    format!("{table_path}/metadata/v{version}.metadata.json")
}

fn version_hint_path(table_path: &str) -> String {
    format!("{table_path}/metadata/version-hint.text")
}

#[async_trait]
impl Catalog for StorageCatalog {
    /// List namespaces from table.
    async fn list_namespaces(
        &self,
        _parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        return Ok(vec![]);
    }

    /// Create a new namespace inside the catalog.
    async fn create_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        Ok(iceberg::Namespace::new(namespace.clone()))
    }

    /// Get a namespace information from the catalog.
    async fn get_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        todo!()
    }

    /// Check if namespace exists in catalog.
    async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        Ok(false)
    }

    /// Drop a namespace from the catalog.
    async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
        todo!()
    }

    /// List tables from namespace, i.e. the directories directly under the namespace directory
    /// that have a version hint.
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        let namespace_path = self.namespace_path(namespace);
        let mut entries = self.file_io.list(&namespace_path, false).await?;
        let mut tables = vec![];
        while let Some(entry) = entries.try_next().await? {
            if !entry.is_dir {
                continue;
            }
            let Some((parent, name)) = entry.path.trim_end_matches('/').rsplit_once('/') else {
                continue;
            };
            // Some storages also return the listed directory itself.
            if parent != namespace_path {
                continue;
            }
            let table = TableIdent::new(namespace.clone(), name.to_owned());
            if self.table_exists(&table).await? {
                tables.push(table);
            }
        }
        Ok(tables)
    }

    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        todo!()
    }

    /// Create a new table inside the namespace.
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> iceberg::Result<Table> {
        let table_ident = TableIdent::new(namespace.clone(), creation.name.clone());
        let table_path = self.table_path(&table_ident);

        // Remove format-version from properties if exists, because TableMetadataBuilder doesn't allow this field in properties.
        // But we still allow users to set this field in TableCreation properties for other catalog like jdbc.
        creation
            .properties
            .remove(TableProperties::PROPERTY_FORMAT_VERSION);

        let table_metadata = TableMetadataBuilder::from_table_creation(creation)?.build()?;

        let already_exists = || {
            Error::new(
                ErrorKind::TableAlreadyExists,
                format!("table {table_ident} already exists"),
            )
        };
        if self.table_exists(&table_ident).await? {
            return Err(already_exists());
        }
        self.remove_dropped_metadata(&table_path).await?;
        if !self
            .try_commit(&table_path, 1, &table_metadata.metadata)
            .await?
        {
            return Err(already_exists());
        }

        Table::builder()
            .metadata(table_metadata.metadata)
            .identifier(table_ident)
            .file_io(self.file_io.clone())
            .runtime(Runtime::try_current()?)
            .build()
    }

    /// Load table from the catalog.
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        let table_path = self.table_path(table);
        let version = self.latest_version(&table_path).await?;
        let metadata = self.load_metadata(&table_path, version).await?;
        self.build_table(table, metadata)
    }

    /// Drop a table from the catalog.
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        let table = self.load_table(table).await?;
        table
            .file_io()
            .delete_prefix(table.metadata().location())
            .await
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.drop_table(table).await
    }

    /// Check if a table exists in the catalog.
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        let table_path = self.table_path(table);
        // The hint is missing if the creation was interrupted after the first version.
        Ok(self.file_io.exists(version_hint_path(&table_path)).await?
            || self
                .file_io
                .exists(metadata_file_path(&table_path, 1))
                .await?)
    }

    /// Rename a table in the catalog.
    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
        todo!()
    }

    /// Update a table to the catalog.
    async fn update_table(&self, mut commit: TableCommit) -> iceberg::Result<Table> {
        let table_path = self.table_path(commit.identifier());
        let version = self.latest_version(&table_path).await?;
        let metadata = self.load_metadata(&table_path, version).await?;
        let requirements = commit.take_requirements();
        let updates = commit.take_updates();

        for requirement in requirements {
            requirement.check(Some(&metadata))?;
        }

        let mut metadata_builder = metadata.into_builder(None);
        for update in updates {
            metadata_builder = update.apply(metadata_builder)?;
        }

        let metadata = metadata_builder.build()?.metadata;
        // The checks above only hold for the loaded version, so this must be the version after it.
        if !self.try_commit(&table_path, version + 1, &metadata).await? {
            return Err(Error::new(
                ErrorKind::CatalogCommitConflicts,
                format!(
                    "version {} of table {} has been committed concurrently",
                    version + 1,
                    commit.identifier()
                ),
            )
            .with_retryable(true));
        }

        self.build_table(commit.identifier(), metadata)
    }

    async fn register_table(
        &self,
        _table_ident: &TableIdent,
        _metadata_location: String,
    ) -> iceberg::Result<Table> {
        Err(Error::new(
            ErrorKind::Unexpected,
            "register_table is not supported in storage catalog",
        ))
    }
}

#[cfg(test)]
mod tests {
    use iceberg::io::{MemoryStorageFactory, StorageFactory};
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};

    use super::*;

    fn catalog_with(storage: impl StorageFactory + 'static) -> StorageCatalog {
        StorageCatalog {
            warehouse: "memory:/warehouse/".to_owned(),
            file_io: FileIOBuilder::new(Arc::new(storage)).build(),
        }
    }

    fn memory_catalog() -> StorageCatalog {
        catalog_with(OpenDalStorageFactory::memory())
    }

    fn table_ident() -> TableIdent {
        TableIdent::from_strs(["db", "t"]).unwrap()
    }

    async fn create_table(catalog: &StorageCatalog, table: &TableIdent) -> Result<Table> {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name(table.name().to_owned())
            .location(catalog.table_path(table))
            .schema(schema)
            // Many conflicts must not exhaust the retries of a transaction.
            .properties([
                ("commit.retry.num-retries".to_owned(), "100".to_owned()),
                ("commit.retry.min-wait-ms".to_owned(), "1".to_owned()),
                ("commit.retry.max-wait-ms".to_owned(), "10".to_owned()),
            ])
            .build();
        catalog.create_table(table.namespace(), creation).await
    }

    /// Commits a change that can be found again in the table, whatever is committed after it.
    async fn set_property(catalog: &StorageCatalog, key: &str) -> Result<Table> {
        let table = catalog.load_table(&table_ident()).await?;
        let txn = Transaction::new(&table);
        txn.update_table_properties()
            .set(key.to_owned(), "true".to_owned())
            .apply(txn)?
            .commit(catalog)
            .await
    }

    async fn write_file(catalog: &StorageCatalog, path: String, content: impl Into<Bytes>) {
        let output = catalog.file_io.new_output(path).unwrap();
        output.write(content.into()).await.unwrap();
    }

    async fn check_concurrent_commits(catalog: StorageCatalog) {
        let table = create_table(&catalog, &table_ident()).await.unwrap();
        let path = catalog.table_path(&table_ident());

        // Of two commits that are based on the same version, only the first one succeeds.
        let with_property = |key: &str| {
            let builder = table.metadata().clone().into_builder(None);
            let properties = HashMap::from([(key.to_owned(), "true".to_owned())]);
            let builder = builder.set_properties(properties).unwrap();
            builder.build().unwrap().metadata
        };
        assert!(
            catalog
                .try_commit(&path, 2, &with_property("first"))
                .await
                .unwrap()
        );
        assert!(
            !catalog
                .try_commit(&path, 2, &with_property("second"))
                .await
                .unwrap()
        );
        let table = set_property(&catalog, "second").await.unwrap();
        assert_eq!(catalog.latest_version(&path).await.unwrap(), 3);
        for key in ["first", "second"] {
            assert!(table.metadata().properties().contains_key(key));
        }
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test]
    async fn test_commits_from_the_same_version_conflict() {
        check_concurrent_commits(memory_catalog()).await;
        // This storage does not support conditional writes.
        check_concurrent_commits(catalog_with(MemoryStorageFactory)).await;
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_no_concurrent_commit_is_lost() {
        let catalog = Arc::new(memory_catalog());
        create_table(&catalog, &table_ident()).await.unwrap();
        let writers = (0..4).map(|writer| {
            let catalog = catalog.clone();
            tokio::spawn(async move {
                for commit in 0..20 {
                    set_property(&catalog, &format!("{writer}-{commit}"))
                        .await
                        .unwrap();
                }
            })
        });
        futures::future::try_join_all(writers).await.unwrap();

        let table = catalog.load_table(&table_ident()).await.unwrap();
        for (writer, commit) in (0..4).cartesian_product(0..20) {
            let key = format!("{writer}-{commit}");
            assert!(table.metadata().properties().contains_key(&key), "{key}");
        }
        let path = catalog.table_path(&table_ident());
        assert_eq!(catalog.latest_version(&path).await.unwrap(), 81);
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test]
    async fn test_outdated_version_hint() {
        let catalog = memory_catalog();
        create_table(&catalog, &table_ident()).await.unwrap();
        let hint = version_hint_path(&catalog.table_path(&table_ident()));

        // The creation is interrupted before the hint is written.
        catalog.file_io.delete(&hint).await.unwrap();
        assert!(catalog.table_exists(&table_ident()).await.unwrap());

        // A late writer sets the hint back, or a commit is interrupted before it writes the hint.
        set_property(&catalog, "a").await.unwrap();
        set_property(&catalog, "b").await.unwrap();
        write_file(&catalog, hint.clone(), "1").await;
        let table = set_property(&catalog, "c").await.unwrap();
        for key in ["a", "b", "c"] {
            assert!(table.metadata().properties().contains_key(key));
        }
        assert_eq!(
            catalog
                .file_io
                .new_input(hint)
                .unwrap()
                .read()
                .await
                .unwrap(),
            "4"
        );
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test]
    async fn test_commit_with_lost_response_succeeds() {
        let catalog = memory_catalog();
        let table = create_table(&catalog, &table_ident()).await.unwrap();
        let path = catalog.table_path(&table_ident());
        // The first attempt has written the file, and the retry sends the same content.
        let content = serde_json::to_vec(table.metadata()).unwrap();
        write_file(&catalog, metadata_file_path(&path, 2), content).await;
        assert!(
            catalog
                .try_commit(&path, 2, table.metadata())
                .await
                .unwrap()
        );
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test]
    async fn test_create_existing_table_fails() {
        let catalog = memory_catalog();
        create_table(&catalog, &table_ident()).await.unwrap();
        let err = create_table(&catalog, &table_ident()).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TableAlreadyExists);

        // A creation that has not seen the table yet must not remove its commits.
        let table = set_property(&catalog, "a").await.unwrap();
        let path = catalog.table_path(&table_ident());
        catalog.remove_dropped_metadata(&path).await.unwrap();
        let loaded = catalog.load_table(&table_ident()).await.unwrap();
        assert_eq!(loaded.metadata(), table.metadata());
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test]
    async fn test_create_table_after_drop() {
        let catalog = memory_catalog();
        create_table(&catalog, &table_ident()).await.unwrap();
        let old = set_property(&catalog, "old").await.unwrap();
        catalog.drop_table(&table_ident()).await.unwrap();
        // A commit that runs while the table is dropped leaves its metadata file.
        let path = catalog.table_path(&table_ident());
        let content = serde_json::to_vec(old.metadata()).unwrap();
        write_file(&catalog, metadata_file_path(&path, 2), content).await;
        assert!(!catalog.table_exists(&table_ident()).await.unwrap());

        let new = create_table(&catalog, &table_ident()).await.unwrap();
        let loaded = catalog.load_table(&table_ident()).await.unwrap();
        assert_eq!(loaded.metadata(), new.metadata());
        let committed = set_property(&catalog, "new").await.unwrap();
        assert_eq!(committed.metadata().uuid(), new.metadata().uuid());
        assert!(!committed.metadata().properties().contains_key("old"));
    }

    #[cfg_attr(madsim, ignore = "requires Iceberg's native Tokio runtime")]
    #[tokio::test]
    async fn test_list_tables() {
        let catalog = memory_catalog();
        let db = NamespaceIdent::new("db".to_owned());
        let nested = NamespaceIdent::from_strs(["db", "nested"]).unwrap();
        for (namespace, name) in [(&db, "t2"), (&db, "t1"), (&nested, "t3")] {
            let table = TableIdent::new(namespace.clone(), name.to_owned());
            create_table(&catalog, &table).await.unwrap();
        }
        // A directory without a version hint is not a table.
        write_file(
            &catalog,
            "memory:/warehouse/db/not_a_table/data/0.parquet".to_owned(),
            "",
        )
        .await;

        let list = async |namespace: &NamespaceIdent| {
            let mut tables = catalog.list_tables(namespace).await.unwrap();
            tables.sort_by(|a, b| a.name.cmp(&b.name));
            tables
        };
        assert_eq!(
            list(&db).await,
            vec![
                TableIdent::new(db.clone(), "t1".to_owned()),
                TableIdent::new(db.clone(), "t2".to_owned()),
            ]
        );
        assert_eq!(
            list(&nested).await,
            vec![TableIdent::new(nested.clone(), "t3".to_owned())]
        );
        assert!(
            list(&NamespaceIdent::new("missing".to_owned()))
                .await
                .is_empty()
        );
    }
}
