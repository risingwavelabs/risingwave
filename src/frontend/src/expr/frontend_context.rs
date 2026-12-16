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

use super::{ExprType, FunctionCall};

/// Whether a function needs runtime context supplied only by the frontend scheduler.
/// Pure frontend helpers and functions expanded during binding do not require FE execution.
pub(crate) fn is_frontend_context_function(call: &FunctionCall) -> bool {
    matches!(
        call.func_type(),
        ExprType::CastRegclass
            | ExprType::PgGetIndexdef
            | ExprType::PgGetViewdef
            | ExprType::PgGetUserbyid
            | ExprType::PgIndexesSize
            | ExprType::PgRelationSize
            | ExprType::PgIndexColumnHasProperty
            | ExprType::HasTablePrivilege
            | ExprType::HasAnyColumnPrivilege
            | ExprType::HasSchemaPrivilege
            | ExprType::HasFunctionPrivilege
            | ExprType::HasDatabasePrivilege
            | ExprType::PgTableIsVisible
            | ExprType::PgIsInRecovery
            | ExprType::RwRecoveryStatus
            | ExprType::RwWarmup
            | ExprType::RwClusterId
            | ExprType::RwFragmentVnodes
            | ExprType::RwActorVnodes
    )
}
