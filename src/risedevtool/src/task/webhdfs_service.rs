// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use anyhow::{Result, ensure};

use super::docker_service::{DockerService, DockerServiceConfig};
use super::{ExecuteContext, Task};
use crate::WebhdfsConfig;

pub struct WebhdfsService {
    service: DockerService<WebhdfsConfig>,
}

impl WebhdfsService {
    pub fn new(config: WebhdfsConfig) -> Result<Self> {
        ensure!(
            config.port != 0 && config.datanode_port != 0,
            "WebHDFS ports must not be zero"
        );
        ensure!(
            config.port != config.datanode_port,
            "WebHDFS HTTP ports must be different"
        );
        if !config.user_managed {
            for port in [config.port, config.datanode_port] {
                ensure!(
                    ![8020, 9866, 9867].contains(&port),
                    "WebHDFS HTTP port {port} conflicts with an internal HDFS RPC port"
                );
            }
        }
        Ok(Self {
            service: DockerService::new(config),
        })
    }
}

impl Task for WebhdfsService {
    fn execute(&mut self, ctx: &mut ExecuteContext<impl std::io::Write>) -> Result<()> {
        self.service.execute(ctx)
    }

    fn id(&self) -> String {
        self.service.id()
    }
}

impl DockerServiceConfig for WebhdfsConfig {
    fn id(&self) -> String {
        self.id.clone()
    }

    fn is_user_managed(&self) -> bool {
        self.user_managed
    }

    fn image(&self) -> String {
        self.image.clone()
    }

    fn entrypoint(&self) -> Option<String> {
        // The image's starter shell exits on SIGTERM before its children finish.
        // Signal only our supervisor, which forwards the signal and waits for both daemons.
        Some("/usr/local/bin/dumb-init".into())
    }

    fn args(&self) -> Vec<String> {
        vec![
            "--single-child".into(),
            "--".into(),
            "bash".into(),
            "-c".into(),
            include_str!("webhdfs/start.sh").into(),
        ]
    }

    fn envs(&self) -> Vec<(String, String)> {
        vec![
            (
                "CORE-SITE.XML_fs.defaultFS".into(),
                "hdfs://127.0.0.1:8020".into(),
            ),
            (
                "CORE-SITE.XML_hadoop.http.staticuser.user".into(),
                "hadoop".into(),
            ),
            (
                "HDFS-SITE.XML_dfs.namenode.rpc-address".into(),
                "127.0.0.1:8020".into(),
            ),
            (
                "HDFS-SITE.XML_dfs.namenode.http-address".into(),
                format!("0.0.0.0:{}", self.port),
            ),
            (
                "HDFS-SITE.XML_dfs.datanode.http.address".into(),
                format!("0.0.0.0:{}", self.datanode_port),
            ),
            (
                "HDFS-SITE.XML_dfs.datanode.hostname".into(),
                self.address.clone(),
            ),
            (
                "HDFS-SITE.XML_dfs.namenode.name.dir".into(),
                "file:///data/name".into(),
            ),
            (
                "HDFS-SITE.XML_dfs.datanode.data.dir".into(),
                "file:///data/data".into(),
            ),
            ("HDFS-SITE.XML_dfs.replication".into(), "1".into()),
            ("HDFS-SITE.XML_dfs.webhdfs.enabled".into(), "true".into()),
            // This unauthenticated, loopback-only cluster is for development.
            (
                "HDFS-SITE.XML_dfs.permissions.enabled".into(),
                "false".into(),
            ),
            ("HADOOP_HEAPSIZE_MAX".into(), "512".into()),
        ]
    }

    fn ports(&self) -> Vec<(String, String)> {
        // WebHDFS redirects contain the DataNode's listening port, so map it unchanged.
        [self.port, self.datanode_port]
            .map(|port| (format!("127.0.0.1:{port}"), port.to_string()))
            .into()
    }

    fn data_path(&self) -> Option<String> {
        self.persist_data.then(|| "/data".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConfigExpander, ServiceConfig};

    #[test]
    fn expand_webhdfs_user_profile() -> Result<()> {
        let root = tempfile::tempdir()?;
        fs_err::write(
            root.path().join("risedev.yml"),
            include_str!("../../../../risedev.yml"),
        )?;
        fs_err::write(
            root.path().join("risedev-profiles.user.yml"),
            r#"
webhdfs-test:
  steps:
    - use: webhdfs
      port: 19870
      datanode-port: 19864
      persist-data: false
    - use: webhdfs
      port: 29870
      address: external-hdfs
      user-managed: true
"#,
        )?;
        let (_, _, steps) = ConfigExpander::expand(root.path(), "webhdfs-test")?;
        let services = ConfigExpander::deserialize(&steps)?;
        let [
            ServiceConfig::Webhdfs(local),
            ServiceConfig::Webhdfs(external),
        ] = services.as_slice()
        else {
            panic!("expected two WebHDFS services");
        };
        assert_eq!(local.id, "webhdfs-19870");
        assert_eq!(local.address, "127.0.0.1");
        assert_eq!(local.datanode_port, 19864);
        assert!(!local.persist_data);
        assert!(!local.user_managed);
        assert!(external.user_managed);
        assert_eq!(external.address, "external-hdfs");
        assert_eq!(external.id, "webhdfs-29870");
        Ok(())
    }

    fn config(port: u16, datanode_port: u16, user_managed: bool) -> WebhdfsConfig {
        serde_json::from_value(serde_json::json!({
            "id": "webhdfs-test",
            "address": "127.0.0.1",
            "port": port,
            "datanode-port": datanode_port,
            "image": "ghcr.io/apache/hadoop:3.5.0",
            "persist-data": false,
            "user-managed": user_managed,
        }))
        .unwrap()
    }

    #[test]
    fn reject_conflicting_local_ports() {
        for (port, datanode_port) in [
            (0, 9864),
            (9870, 0),
            (9870, 9870),
            (8020, 9864),
            (9870, 9866),
            (9867, 9864),
        ] {
            assert!(WebhdfsService::new(config(port, datanode_port, false)).is_err());
        }
        assert!(WebhdfsService::new(config(19870, 19864, false)).is_ok());
        // External clusters need not use our container's internal RPC ports.
        assert!(WebhdfsService::new(config(8020, 9866, true)).is_ok());
    }
}
