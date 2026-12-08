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

//! The boundary between SST data-block I/O and native SST metadata.

mod read;
pub(super) mod v2;
mod write;

pub use read::{BlockWindow, SstableReadFormat};
pub(super) use v2::decode_metadata;
pub use v2::{MonotonicDeleteEvent, SstableMeta, V2FormatBuilder};
pub use write::{
    SstableFormatBuilder, SstableMetadataInput, SstableWriteTail, SstableWrittenMetadata,
};

use super::BlockMeta;
