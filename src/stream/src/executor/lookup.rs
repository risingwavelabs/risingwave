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

use async_trait::async_trait;
use risingwave_pb::stream_plan::lookup_node::ReceiveFirst;
use risingwave_storage::row_serde::value_serde::ValueRowSerde;

mod cache;
mod join;
mod sides;
use self::join::StreamJoinSide;
use self::sides::*;
mod impl_;
mod versions;

pub use impl_::LookupExecutorParams;

use crate::executor::prelude::*;

#[cfg(test)]
mod tests;

/// `LookupExecutor` takes one input stream and one arrangement. It joins the input stream with the
/// arrangement. Currently, it only supports inner join. See `LookupExecutorParams` for more
/// information.
///
/// The output schema is `| stream columns | arrangement columns |`.
/// The input is required to be first stream and then arrangement.
pub struct LookupExecutor<S: StateStore, SD: ValueRowSerde> {
    ctx: ActorContextRef,

    /// The join side of the arrangement
    arrangement: ArrangeJoinSide<S, SD>,

    /// The join side of the stream
    stream: StreamJoinSide,

    /// The executor for arrangement.
    arrangement_executor: Option<Executor>,

    /// The executor for stream.
    stream_executor: Option<Executor>,

    /// The inputs to receive up to the barrier before any row of the epoch is looked up.
    receive_first: ReceiveFirst,
}

#[async_trait]
impl<S: StateStore, SD: ValueRowSerde> Execute for LookupExecutor<S, SD> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}
