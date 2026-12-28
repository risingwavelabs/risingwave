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

mod actor;
mod assignment;
mod fragment;
mod id;
mod schedule;
pub mod state_match;

pub use actor::{ActorGraphBuildResult, ActorGraphBuilder};
pub use assignment::*;
pub use fragment::{
    CompleteStreamFragmentGraph, ExtendedFragmentBackfillOrder, FragmentGraphDownstreamContext,
    FragmentGraphUpstreamContext, PkIndexSinkFragmentRewrite, StreamFragmentGraph,
    UserDefinedFragmentBackfillOrder, check_pk_index_sink_fragments_support_refresh_schema,
    check_sink_fragments_support_refresh_schema, copy_pk_index_sink_properties,
    copy_stream_scan_rate_limit, fill_snapshot_backfill_epoch, rewrite_pk_index_sink_fragments,
    rewrite_refresh_schema_sink_fragment,
};
pub(crate) use id::GlobalActorIdGen;
pub use schedule::Locations;
