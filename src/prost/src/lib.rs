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

#![allow(unfulfilled_lint_expectations)]
#![allow(clippy::doc_overindented_list_items)]
#![allow(clippy::doc_lazy_continuation)]
// for derived code of `Message`
#![expect(clippy::doc_markdown)]
#![expect(clippy::upper_case_acronyms)]
#![expect(clippy::needless_lifetimes)]
// For tonic::transport::Endpoint::connect
#![expect(clippy::disallowed_methods)]
#![expect(clippy::enum_variant_names)]
#![expect(clippy::module_inception)]
// FIXME: This should be fixed!!! https://github.com/risingwavelabs/risingwave/issues/19906
#![expect(clippy::large_enum_variant)]

// Preserve the public API, including generated macros, without regenerating
// any of the imported message types.
pub use risingwave_pb_shared::*;

pub mod id;

use crate::ddl_service::streaming_job_resource_type;

#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/compute.rs")]
pub mod compute;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/cloud_service.rs")]
pub mod cloud_service;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/ddl_service.rs")]
pub mod ddl_service;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/task_service.rs")]
pub mod task_service;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/stream_service.rs")]
pub mod stream_service;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/compactor.rs")]
pub mod compactor;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/serverless_backfill_controller.rs")]
pub mod serverless_backfill_controller;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/frontend_service.rs")]
pub mod frontend_service;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/java_binding.rs")]
pub mod java_binding;
#[rustfmt::skip]
#[cfg_attr(madsim, path = "sim/health.rs")]
pub mod health;
#[rustfmt::skip]
#[path = "compute.serde.rs"]
pub mod compute_serde;
#[rustfmt::skip]
#[path = "cloud_service.serde.rs"]
pub mod cloud_service_serde;
#[rustfmt::skip]
#[path = "ddl_service.serde.rs"]
pub mod ddl_service_serde;
#[rustfmt::skip]
#[path = "task_service.serde.rs"]
pub mod task_service_serde;
#[rustfmt::skip]
#[path = "stream_service.serde.rs"]
pub mod stream_service_serde;
#[rustfmt::skip]
#[path = "compactor.serde.rs"]
pub mod compactor_serde;
#[rustfmt::skip]
#[path = "java_binding.serde.rs"]
pub mod java_binding_serde;
#[rustfmt::skip]
#[path = "serverless_backfill_controller.serde.rs"]
pub mod serverless_backfill_controller_serde;

impl streaming_job_resource_type::ResourceType {
    pub fn resource_group(&self) -> Option<String> {
        match self {
            streaming_job_resource_type::ResourceType::Regular(_) => None,
            streaming_job_resource_type::ResourceType::SpecificResourceGroup(group) => {
                Some(group.clone())
            }
            streaming_job_resource_type::ResourceType::ServerlessBackfill(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use crate::ddl_service::{CreateDatabaseRequest, DropDatabaseRequest, alter_name_request};
    use crate::id::DatabaseId;

    #[test]
    fn test_shared_message_round_trip() {
        let db = risingwave_pb_shared::catalog::Database {
            id: DatabaseId::new(7),
            name: "rw".into(),
            ..Default::default()
        };
        let request = CreateDatabaseRequest {
            db: Some(db.clone()),
        };
        let decoded = CreateDatabaseRequest::decode(request.encode_to_vec().as_slice()).unwrap();
        let actual: crate::catalog::Database = decoded.db.unwrap();
        assert_eq!(actual, db);
    }

    #[test]
    fn test_shared_ids_in_service_messages() {
        let id = risingwave_pb_shared::id::DatabaseId::new(42);
        let request = DropDatabaseRequest { database_id: id };
        assert_eq!(request.encode_to_vec(), [8, 42]);
        assert_eq!(
            alter_name_request::Object::from(id),
            alter_name_request::Object::DatabaseId(id)
        );
    }
}
