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

use sea_orm::entity::prelude::*;
use sea_orm::{DeriveEntityModel, DeriveRelation, EnumIter};

use crate::{Epoch, HummockVersionId};

#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Eq, Default)]
#[sea_orm(table_name = "hummock_epoch_to_version")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub epoch: Epoch,
    #[sea_orm(primary_key, auto_increment = false)]
    pub table_id: i64,
    pub version_id: HummockVersionId,
    /// The epoch of the table's previous commit, whether or not that commit has a row. `None` if it
    /// is the first commit, or if the row was written before this column was added.
    pub prev_committed_epoch: Option<Epoch>,
}

impl ActiveModelBehavior for ActiveModel {}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}
