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

use std::sync::{Arc, OnceLock};

use anyhow::anyhow;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::sync::mpsc::UnboundedSender;

use crate::connector_common::IcebergSinkCompactionUpdate;
use crate::enforce_secret::EnforceSecret;
use crate::sink::boxed::BoxLogSinker;
use crate::sink::{Sink, SinkCommitCoordinator, SinkError, SinkParam, SinkWriterParam};

pub trait BuildBoxLogSinkerTrait = FnMut(SinkParam, SinkWriterParam) -> BoxFuture<'static, crate::sink::Result<BoxLogSinker>>
    + Send
    + 'static;
pub trait BuildSinkCoordinatorTrait = FnMut(SinkParam, Option<UnboundedSender<IcebergSinkCompactionUpdate>>) -> SinkCommitCoordinator
    + Send
    + 'static;

type BuildBoxLogSinker = Box<dyn BuildBoxLogSinkerTrait>;
type BuildSinkCoordinator = Box<dyn BuildSinkCoordinatorTrait>;
pub const TEST_SINK_NAME: &str = "test";

#[derive(Debug)]
pub struct TestSink {
    param: SinkParam,
}

impl EnforceSecret for TestSink {}

impl TryFrom<SinkParam> for TestSink {
    type Error = SinkError;

    fn try_from(param: SinkParam) -> Result<Self, Self::Error> {
        if cfg!(any(madsim, test)) {
            Ok(TestSink { param })
        } else {
            Err(SinkError::Config(anyhow!("test sink only support in test")))
        }
    }
}

impl Sink for TestSink {
    type LogSinker = BoxLogSinker;

    const AUTO_SCHEMA_CHANGE_REQUIRES_PRECHECK: bool = false;
    const SINK_NAME: &'static str = "test";

    fn support_schema_change() -> bool {
        true
    }

    async fn validate(&self) -> crate::sink::Result<()> {
        Ok(())
    }

    async fn new_log_sinker(
        &self,
        writer_param: SinkWriterParam,
    ) -> crate::sink::Result<Self::LogSinker> {
        build_box_log_sinker(self.param.clone(), writer_param).await
    }

    async fn new_coordinator(
        &self,
        iceberg_compact_stat_sender: Option<UnboundedSender<IcebergSinkCompactionUpdate>>,
    ) -> crate::sink::Result<SinkCommitCoordinator> {
        Ok(build_sink_coordinator(
            self.param.clone(),
            iceberg_compact_stat_sender,
        ))
    }
}

struct TestSinkRegistry {
    build_box_sink: Arc<Mutex<Option<(BuildBoxLogSinker, BuildSinkCoordinator)>>>,
}

impl TestSinkRegistry {
    fn new() -> Self {
        TestSinkRegistry {
            build_box_sink: Arc::new(Mutex::new(None)),
        }
    }
}

fn get_registry() -> &'static TestSinkRegistry {
    static GLOBAL_REGISTRY: OnceLock<TestSinkRegistry> = OnceLock::new();
    GLOBAL_REGISTRY.get_or_init(TestSinkRegistry::new)
}

pub struct TestSinkRegistryGuard;

impl Drop for TestSinkRegistryGuard {
    fn drop(&mut self) {
        assert!(get_registry().build_box_sink.lock().take().is_some());
    }
}

fn register_build_sink_inner(
    build_box_log_sinker: impl BuildBoxLogSinkerTrait,
    build_box_coordinator: impl BuildSinkCoordinatorTrait,
) -> TestSinkRegistryGuard {
    assert!(
        get_registry()
            .build_box_sink
            .lock()
            .replace((
                Box::new(build_box_log_sinker),
                Box::new(build_box_coordinator)
            ))
            .is_none()
    );
    TestSinkRegistryGuard
}

pub fn register_build_coordinated_sink(
    build_box_log_sinker: impl BuildBoxLogSinkerTrait,
    build_box_coordinator: impl BuildSinkCoordinatorTrait,
) -> TestSinkRegistryGuard {
    register_build_sink_inner(build_box_log_sinker, build_box_coordinator)
}

pub fn register_build_sink(
    build_box_log_sinker: impl BuildBoxLogSinkerTrait,
) -> TestSinkRegistryGuard {
    register_build_sink_inner(build_box_log_sinker, |_, _| {
        unreachable!("no coordinator registered")
    })
}

fn build_sink_coordinator(
    sink_param: SinkParam,
    iceberg_compact_stat_sender: Option<UnboundedSender<IcebergSinkCompactionUpdate>>,
) -> SinkCommitCoordinator {
    (get_registry()
        .build_box_sink
        .lock()
        .as_mut()
        .expect("should not be empty")
        .1)(sink_param, iceberg_compact_stat_sender)
}

async fn build_box_log_sinker(
    param: SinkParam,
    writer_param: SinkWriterParam,
) -> crate::sink::Result<BoxLogSinker> {
    let future = (get_registry()
        .build_box_sink
        .lock()
        .as_mut()
        .expect("should not be empty")
        .0)(param, writer_param);
    future.await
}
