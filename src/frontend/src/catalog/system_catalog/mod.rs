// Copyright 2022 RisingWave Labs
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

pub mod information_schema;
pub mod pg_catalog;
pub mod rw_catalog;

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use futures::stream::BoxStream;
use itertools::Itertools;
use parking_lot::RwLock;
use risingwave_common::acl::AclMode;
use risingwave_common::array::DataChunk;
use risingwave_common::catalog::{
    ColumnCatalog, ColumnDesc, DEFAULT_SUPER_USER_ID, Field, MAX_SYS_CATALOG_NUM,
    SYS_CATALOG_START_ID, SysCatalogReader, TableId,
};
use risingwave_common::error::BoxedError;
use risingwave_common::id::ObjectId;
use risingwave_common::metrics_reader::MetricsReader;
use risingwave_common::session_config::SessionConfig;
use risingwave_common::system_param::AdaptiveParallelismStrategy;
use risingwave_common::system_param::adaptive_parallelism_strategy::parse_strategy;
use risingwave_common::system_param::local_manager::SystemParamsReaderRef;
use risingwave_common::types::DataType;
use risingwave_pb::meta::list_streaming_job_states_response::StreamingJobState;
use risingwave_pb::meta::table_parallelism::{PbFixedParallelism, PbParallelism};
use risingwave_pb::user::GrantPrivilege;
use risingwave_pb::user::grant_privilege::Object as GrantObject;

use crate::catalog::catalog_service::CatalogReader;
use crate::catalog::view_catalog::ViewCatalog;
use crate::meta_client::FrontendMetaClient;
use crate::session::AuthContext;
use crate::user::UserId;
use crate::user::user_catalog::UserCatalog;
use crate::user::user_manager::UserInfoManager;
use crate::user::user_privilege::available_prost_privilege;
use crate::user::user_service::UserInfoReader;

#[derive(Clone, Debug, PartialEq, Hash)]
pub struct SystemTableCatalog {
    pub id: TableId,

    pub name: String,

    // All columns in this table.
    pub columns: Vec<ColumnCatalog>,

    /// Primary key columns indices.
    pub pk: Vec<usize>,

    // owner of table, should always be default super user, keep it for compatibility.
    pub owner: UserId,

    /// description of table, set by `comment on`.
    pub description: Option<String>,
}

impl SystemTableCatalog {
    /// Get a reference to the system catalog's table id.
    pub fn id(&self) -> TableId {
        self.id
    }

    pub fn with_id(mut self, id: TableId) -> Self {
        self.id = id;
        self
    }

    /// Get a reference to the system catalog's columns.
    pub fn columns(&self) -> &[ColumnCatalog] {
        &self.columns
    }

    /// Get a reference to the system catalog's name.
    pub fn name(&self) -> &str {
        self.name.as_ref()
    }
}

pub struct SysCatalogReaderImpl {
    // Read catalog info: database/schema/source/table.
    catalog_reader: CatalogReader,
    // Read user info.
    user_info_reader: UserInfoReader,
    // Read from meta.
    meta_client: Arc<dyn FrontendMetaClient>,
    // Read auth context.
    auth_context: Arc<AuthContext>,
    // Read config.
    config: Arc<RwLock<SessionConfig>>,
    // Read system params.
    system_params: SystemParamsReaderRef,
    // Read metrics.
    pub(super) metrics_reader: Arc<dyn MetricsReader>,
}

impl SysCatalogReaderImpl {
    pub fn new(
        catalog_reader: CatalogReader,
        user_info_reader: UserInfoReader,
        meta_client: Arc<dyn FrontendMetaClient>,
        auth_context: Arc<AuthContext>,
        config: Arc<RwLock<SessionConfig>>,
        system_params: SystemParamsReaderRef,
        metrics_reader: Arc<dyn MetricsReader>,
    ) -> Self {
        Self {
            catalog_reader,
            user_info_reader,
            meta_client,
            auth_context,
            config,
            system_params,
            metrics_reader,
        }
    }
}

pub struct BuiltinTable {
    name: &'static str,
    schema: &'static str,
    columns: Vec<SystemCatalogColumnsDef<'static>>,
    pk: &'static [usize],
    function: for<'a> fn(
        &'a SysCatalogReaderImpl,
        SystemCatalogProjection<'a>,
    ) -> BoxStream<'a, Result<DataChunk, BoxedError>>,
}

/// Columns consumed by a system table scan, including those used by downstream predicates.
pub(super) struct SystemCatalogProjection<'a> {
    columns: &'a [SystemCatalogColumnsDef<'static>],
    indices: &'a [usize],
}

impl SystemCatalogProjection<'_> {
    fn includes(&self, column: &str) -> bool {
        self.indices
            .iter()
            .any(|&idx| self.columns[idx].0 == column)
    }
}

pub struct BuiltinView {
    name: &'static str,
    schema: &'static str,
    columns: Vec<SystemCatalogColumnsDef<'static>>,
    sql: String,
}

pub enum BuiltinCatalog {
    Table(BuiltinTable),
    View(BuiltinView),
}

impl BuiltinCatalog {
    fn full_name(&self) -> String {
        match self {
            BuiltinCatalog::Table(t) => format!("{}.{}", t.schema, t.name),
            BuiltinCatalog::View(t) => format!("{}.{}", t.schema, t.name),
        }
    }
}

impl From<&BuiltinTable> for SystemTableCatalog {
    fn from(val: &BuiltinTable) -> Self {
        SystemTableCatalog {
            id: TableId::placeholder(),
            name: val.name.to_owned(),
            columns: val
                .columns
                .iter()
                .enumerate()
                .map(|(idx, (name, ty))| ColumnCatalog {
                    column_desc: ColumnDesc::named(*name, (idx as i32).into(), ty.clone()),
                    is_hidden: false,
                })
                .collect(),
            pk: val.pk.to_vec(),
            owner: DEFAULT_SUPER_USER_ID,
            description: None,
        }
    }
}

impl From<&BuiltinView> for ViewCatalog {
    fn from(val: &BuiltinView) -> Self {
        ViewCatalog {
            id: 0.into(),
            name: val.name.to_owned(),
            schema_id: 0.into(),
            database_id: 0.into(),
            columns: val
                .columns
                .iter()
                .map(|(name, ty)| Field::with_name(ty.clone(), name.to_string()))
                .collect(),
            sql: val.sql.clone(),
            owner: DEFAULT_SUPER_USER_ID,
            properties: Default::default(),
            created_at_epoch: None,
            created_at_cluster_version: None,
        }
    }
}

// TODO: support struct column and type name when necessary.
pub(super) type SystemCatalogColumnsDef<'a> = (&'a str, DataType);

/// `infer_dummy_view_sql` returns a dummy SQL statement for a view with the given columns that
/// returns no rows. For example, with columns `a` and `b`, it returns `SELECT NULL::integer AS a,
/// NULL::varchar AS b WHERE 1 != 1`.
// FIXME(noel): Tracked by <https://github.com/risingwavelabs/risingwave/issues/3431#issuecomment-1164160988>
#[inline(always)]
pub fn infer_dummy_view_sql(columns: &[SystemCatalogColumnsDef<'_>]) -> String {
    format!(
        "SELECT {} WHERE 1 != 1",
        columns
            .iter()
            .map(|(name, ty)| format!("NULL::{} AS {}", ty, name))
            .join(", ")
    )
}

// Shared by `rw_streaming_jobs` and `rw_table_fragments` so both catalogs present the same
// user-visible parallelism format.
fn extract_parallelism_from_table_state(state: &StreamingJobState) -> String {
    match state
        .parallelism
        .as_ref()
        .and_then(|parallelism| parallelism.parallelism.as_ref())
    {
        Some(PbParallelism::Fixed(PbFixedParallelism { parallelism })) => parallelism.to_string(),
        Some(PbParallelism::Auto(_)) | Some(PbParallelism::Adaptive(_)) => state
            .adaptive_parallelism_strategy
            .as_deref()
            .and_then(format_adaptive_parallelism_strategy)
            .unwrap_or_else(|| "adaptive".to_owned()),
        Some(PbParallelism::Custom(_)) => state
            .adaptive_parallelism_strategy
            .as_deref()
            .and_then(format_adaptive_parallelism_strategy)
            .unwrap_or_else(|| "custom".to_owned()),
        None => "unknown".to_owned(),
    }
}

fn format_adaptive_parallelism_strategy(strategy: &str) -> Option<String> {
    parse_strategy(strategy)
        .ok()
        .map(|strategy| match strategy {
            AdaptiveParallelismStrategy::Auto | AdaptiveParallelismStrategy::Full => {
                "adaptive".to_owned()
            }
            AdaptiveParallelismStrategy::Bounded(n) => format!("bounded({n})"),
            AdaptiveParallelismStrategy::Ratio(r) => format!("ratio({r})"),
        })
}

/// Index explicit grants once per scan, so each row visits only its grantees and superusers.
struct CatalogAcl<'a> {
    users: Vec<&'a UserCatalog>,
    superusers: Vec<usize>,
    grants_by_object: HashMap<GrantObject, Vec<(usize, &'a GrantPrivilege)>>,
    username_map: &'a HashMap<UserId, String>,
}

impl<'a> CatalogAcl<'a> {
    fn new(projection: SystemCatalogProjection<'_>, user_reader: &'a UserInfoManager) -> Self {
        let mut acl = Self {
            users: Vec::new(),
            superusers: Vec::new(),
            grants_by_object: HashMap::new(),
            username_map: user_reader.get_user_name_map(),
        };
        if projection.includes("acl") {
            for (idx, user) in user_reader.iter_users().enumerate() {
                acl.users.push(user);
                if user.is_super {
                    acl.superusers.push(idx);
                } else {
                    for privilege in &user.grant_privileges {
                        acl.grants_by_object
                            .entry(*privilege.object.as_ref().unwrap())
                            .or_default()
                            .push((idx, privilege));
                    }
                }
            }
        }
        acl
    }

    /// Get ACL items of `object` as strings, excluding PUBLIC.
    fn for_object(&self, object: impl Into<GrantObject>, for_dml_table: bool) -> Vec<String> {
        if self.users.is_empty() {
            return Vec::new();
        }

        let object = object.into();
        let super_privilege = available_prost_privilege(object, for_dml_table);
        let implicit_grants = self.superusers.iter().map(|&idx| (idx, &super_privilege));
        let explicit_grants = self
            .grants_by_object
            .get(&object)
            .into_iter()
            .flatten()
            .copied();
        // Merge by user index to preserve user order and combine grants for the same user.
        let grants =
            explicit_grants.merge_by(implicit_grants, |(left, _), (right, _)| left < right);
        let mut items = Vec::new();
        for (idx, privileges) in &grants.chunk_by(|(idx, _)| *idx) {
            let mut grantor_map = HashMap::new();
            for (_, privilege) in privileges {
                for action in &privilege.action_with_opts {
                    grantor_map
                        .entry(action.granted_by)
                        .or_insert_with(Vec::new)
                        .push((action.get_action().unwrap(), action.with_grant_option));
                }
            }

            for (granted_by, actions) in grantor_map {
                let mut item = self.users[idx].name.clone();
                item.push('=');
                for (action, with_grant_option) in actions {
                    item.push_str(&AclMode::from(action).to_string());
                    if with_grant_option {
                        item.push('*');
                    }
                }
                item.push('/');
                item.push_str(self.username_map.get(&granted_by).unwrap());
                items.push(item);
            }
        }
        items
    }
}

pub struct SystemCatalog {
    // table id = index + SYS_CATALOG_START_ID
    catalogs: Vec<BuiltinCatalog>,
}

pub fn get_sys_tables_in_schema(schema_name: &str) -> Vec<Arc<SystemTableCatalog>> {
    SYS_CATALOGS
        .catalogs
        .iter()
        .enumerate()
        .filter_map(|(idx, c)| match c {
            BuiltinCatalog::Table(t) if t.schema == schema_name => Some(Arc::new(
                SystemTableCatalog::from(t)
                    .with_id((idx as u32 + SYS_CATALOG_START_ID as u32).into()),
            )),
            _ => None,
        })
        .collect()
}

pub fn get_sys_views_in_schema(schema_name: &str) -> Vec<ViewCatalog> {
    SYS_CATALOGS
        .catalogs
        .iter()
        .enumerate()
        .filter_map(|(idx, c)| match c {
            BuiltinCatalog::View(v) if v.schema == schema_name => Some(
                ViewCatalog::from(v).with_id((idx as u32 + SYS_CATALOG_START_ID as u32).into()),
            ),
            _ => None,
        })
        .collect()
}

pub fn is_system_catalog(oid: ObjectId) -> bool {
    oid.as_raw_id() >= SYS_CATALOG_START_ID as u32
}

/// The global registry of all builtin catalogs.
pub static SYS_CATALOGS: LazyLock<SystemCatalog> = LazyLock::new(|| {
    tracing::info!("found {} catalogs", SYS_CATALOGS_SLICE.len());
    assert!(SYS_CATALOGS_SLICE.len() <= MAX_SYS_CATALOG_NUM as usize);
    let catalogs = SYS_CATALOGS_SLICE
        .iter()
        .map(|f| f())
        .sorted_by_key(|c| c.full_name())
        .collect();
    SystemCatalog { catalogs }
});

#[linkme::distributed_slice]
pub static SYS_CATALOGS_SLICE: [fn() -> BuiltinCatalog];

impl SysCatalogReader for SysCatalogReaderImpl {
    fn read_table<'a>(
        &'a self,
        table_id: TableId,
        column_indices: &'a [usize],
    ) -> BoxStream<'a, Result<DataChunk, BoxedError>> {
        let table_name = SYS_CATALOGS
            .catalogs
            .get((table_id.as_raw_id() - SYS_CATALOG_START_ID as u32) as usize)
            .unwrap();
        match table_name {
            BuiltinCatalog::Table(t) => (t.function)(
                self,
                SystemCatalogProjection {
                    columns: &t.columns,
                    indices: column_indices,
                },
            ),
            BuiltinCatalog::View(_) => panic!("read_table should not be called on a view"),
        }
    }
}

#[cfg(test)]
mod tests {
    use risingwave_pb::meta::TableParallelism;
    use risingwave_pb::meta::list_streaming_job_states_response::StreamingJobState;
    use risingwave_pb::meta::table_parallelism::{
        PbAdaptiveParallelism, PbFixedParallelism, PbParallelism,
    };

    use super::extract_parallelism_from_table_state;
    use crate::catalog::system_catalog::SYS_CATALOGS;
    use crate::test_utils::LocalFrontend;

    #[tokio::test]
    async fn test_builtin_view_definition() {
        let frontend = LocalFrontend::new(Default::default()).await;
        let sqls = SYS_CATALOGS.catalogs.iter().filter_map(|c| match c {
            super::BuiltinCatalog::View(v) => Some(v.sql.clone()),
            _ => None,
        });
        for sql in sqls {
            frontend.query_formatted_result(sql).await;
        }
    }

    #[tokio::test]
    async fn test_catalog_scan_preserves_acl_used_by_filter() {
        let frontend = LocalFrontend::new(Default::default()).await;
        frontend
            .run_sql("CREATE TABLE catalog_acl_test (id INT PRIMARY KEY)")
            .await
            .unwrap();
        let query = "SELECT name FROM rw_catalog.rw_relations WHERE name = 'catalog_acl_test'";
        let names = frontend.query_formatted_result(query).await;
        assert_eq!(names.len(), 1);
        assert_eq!(
            frontend
                .query_formatted_result(format!("{query} AND cardinality(acl) > 0"))
                .await,
            names,
        );
    }

    #[tokio::test]
    async fn test_catalog_acl_grants_only_apply_to_their_object() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE USER catalog_acl_grantee",
            "CREATE TABLE catalog_acl_granted (id INT PRIMARY KEY)",
            "CREATE TABLE catalog_acl_ungranted (id INT PRIMARY KEY)",
            "GRANT SELECT ON TABLE catalog_acl_granted TO catalog_acl_grantee WITH GRANT OPTION",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }

        let names = frontend
            .query_formatted_result(
                "SELECT name FROM rw_catalog.rw_tables, unnest(acl) AS item(entry)
                 WHERE name IN ('catalog_acl_granted', 'catalog_acl_ungranted')
                   AND entry LIKE 'catalog_acl_grantee=r*/%'",
            )
            .await;
        assert_eq!(
            names,
            frontend
                .query_formatted_result("SELECT 'catalog_acl_granted'")
                .await,
        );
    }

    #[test]
    fn test_extract_parallelism_from_table_state_uses_unified_display() {
        let fixed_state = StreamingJobState {
            parallelism: Some(TableParallelism {
                parallelism: Some(PbParallelism::Fixed(PbFixedParallelism { parallelism: 4 })),
            }),
            ..Default::default()
        };
        assert_eq!(extract_parallelism_from_table_state(&fixed_state), "4");

        let adaptive_state = StreamingJobState {
            parallelism: Some(TableParallelism {
                parallelism: Some(PbParallelism::Adaptive(PbAdaptiveParallelism {})),
            }),
            adaptive_parallelism_strategy: Some("RATIO(0.5)".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            extract_parallelism_from_table_state(&adaptive_state),
            "ratio(0.5)"
        );

        let fallback_state = StreamingJobState {
            parallelism: Some(TableParallelism {
                parallelism: Some(PbParallelism::Adaptive(PbAdaptiveParallelism {})),
            }),
            ..Default::default()
        };
        assert_eq!(
            extract_parallelism_from_table_state(&fallback_state),
            "adaptive"
        );
    }
}
