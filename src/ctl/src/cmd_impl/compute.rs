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

use anyhow::{Context, ensure};
use risingwave_common::config::{BatchConfig, RpcClientConfig, StreamingConfig};
use risingwave_common::util::addr::HostAddr;
use risingwave_pb::common::WorkerType;
use risingwave_rpc_client::{ComputeClient, MonitorClientPool};

use crate::CtlContext;

pub async fn show_config(host: &str) -> anyhow::Result<()> {
    let listen_addr = HostAddr::try_from(host)?;
    let client = ComputeClient::new(listen_addr, &RpcClientConfig::default()).await?;
    let config_response = client.show_config().await?;
    let batch_config: BatchConfig = serde_json::from_str(&config_response.batch_config)?;
    let stream_config: StreamingConfig = serde_json::from_str(&config_response.stream_config)?;
    println!("{}", serde_json::to_string_pretty(&batch_config)?);
    println!("{}", serde_json::to_string_pretty(&stream_config)?);
    Ok(())
}

pub async fn thread_stats(context: &CtlContext, worker_id: u32) -> anyhow::Result<()> {
    let worker = context
        .meta_client()
        .await?
        .list_worker_nodes(None)
        .await?
        .into_iter()
        .find(|node| node.id.as_raw_id() == worker_id)
        .with_context(|| format!("unknown worker ID {worker_id}"))?;
    ensure!(
        worker.r#type() == WorkerType::ComputeNode,
        "worker {worker_id} has type {:?}. Native thread capture requires a compute node",
        worker.r#type()
    );
    let client = MonitorClientPool::adhoc().get(&worker).await?;
    let response = client.get_thread_stats().await.with_context(|| {
        format!("failed to capture thread stacks on compute worker {worker_id}")
    })?;
    print!("{}", response.thread_dump);
    Ok(())
}
