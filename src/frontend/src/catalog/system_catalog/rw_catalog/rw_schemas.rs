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

use risingwave_common::id::{SchemaId, UserId};
use risingwave_common::types::Fields;
use risingwave_frontend_macro::system_catalog;

use crate::catalog::OwnedByUserCatalog;
use crate::catalog::system_catalog::{CatalogAcl, SysCatalogReaderImpl, SystemCatalogProjection};
use crate::error::Result;

#[derive(Fields)]
struct RwSchema {
    #[primary_key]
    id: SchemaId,
    name: String,
    owner: UserId,
    acl: Vec<String>,
}

#[system_catalog(table, "rw_catalog.rw_schemas")]
fn read_rw_schema_info(
    reader: &SysCatalogReaderImpl,
    projection: SystemCatalogProjection<'_>,
) -> Result<Vec<RwSchema>> {
    let catalog_reader = reader.catalog_reader.read_guard();
    let schemas = catalog_reader.iter_schemas(&reader.auth_context.database)?;
    let user_reader = reader.user_info_reader.read_guard();
    let acl = CatalogAcl::new(projection, &user_reader);

    Ok(schemas
        .map(|schema| RwSchema {
            id: schema.id(),
            name: schema.name(),
            owner: schema.owner(),
            acl: acl.for_object(schema.id(), false),
        })
        .collect())
}
