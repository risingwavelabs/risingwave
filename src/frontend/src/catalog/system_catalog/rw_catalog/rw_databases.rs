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

use risingwave_common::id::{DatabaseId, UserId};
use risingwave_common::types::Fields;
use risingwave_frontend_macro::system_catalog;

use crate::catalog::OwnedByUserCatalog;
use crate::catalog::system_catalog::{CatalogAcl, SysCatalogReaderImpl, SystemCatalogProjection};
use crate::error::Result;

#[derive(Fields)]
struct RwDatabases {
    #[primary_key]
    id: DatabaseId,
    name: String,
    owner: UserId,
    acl: Vec<String>,
    resource_group: String,
    barrier_interval_ms: Option<i32>,
    checkpoint_frequency: Option<i64>,
}

#[system_catalog(table, "rw_catalog.rw_databases")]
fn read(
    reader: &SysCatalogReaderImpl,
    projection: SystemCatalogProjection<'_>,
) -> Result<Vec<RwDatabases>> {
    let catalog_reader = reader.catalog_reader.read_guard();
    let user_reader = reader.user_info_reader.read_guard();
    let acl = CatalogAcl::new(projection, &user_reader);

    Ok(catalog_reader
        .iter_databases()
        .map(|db| RwDatabases {
            id: db.id(),
            name: db.name().into(),
            owner: db.owner(),
            acl: acl.for_object(db.id(), false),
            resource_group: db.resource_group.clone(),
            barrier_interval_ms: db.barrier_interval_ms.map(|v| v as i32),
            checkpoint_frequency: db.checkpoint_frequency.map(|v| v as i64),
        })
        .collect())
}
