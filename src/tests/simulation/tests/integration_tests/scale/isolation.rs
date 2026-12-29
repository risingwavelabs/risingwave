// Copyright 2025 RisingWave Labs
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

use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;
use risingwave_common::error::AsReport;
use risingwave_simulation::cluster::{Cluster, Configuration, Session};
use tokio::time::{sleep, timeout};

const DATABASE_RECOVERY_START: &str = "DATABASE_RECOVERY_START";
const DATABASE_RECOVERY_SUCCESS: &str = "DATABASE_RECOVERY_SUCCESS";

async fn assert_no_expected_global_recovery(session: &mut Session) -> Result<()> {
    let global_recovery_events = global_recovery_events(session).await?;

    assert!(
        global_recovery_events
            .iter()
            .all(|(_, reason)| ["adhoc recovery", "bootstrap"].contains(&&**reason)),
        "unexpected recovery reason: {:?}",
        global_recovery_events
    );
    Ok(())
}

const MAX_HEARTBEAT_INTERVAL_SEC: u64 = 10;

#[tokio::test]
async fn test_adhoc_database_recovery() -> Result<()> {
    let (_cluster, mut session) = prepare_isolation_env().await?;

    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;
    session.run("use group2").await?;
    session.run("create table t2 (v int)").await?;

    let database_mapping = database_id_mapping(&mut session).await?;
    let group1_database_id = database_mapping["group1"];
    let group2_database_id = database_mapping["group2"];
    let global_events_before = global_recovery_events(&mut session).await?;

    // Invalid targets must fail before any recovery is requested.
    for (sql, expected) in [
        ("recover missing_database", "missing_database"),
        ("recover group1.public", "database name"),
    ] {
        let error = session.run(sql).await.unwrap_err().to_report_string();
        assert!(error.contains(expected), "{error}");
    }

    // Both a new database and one whose last job was dropped should skip recovery.
    session.run("recover group3").await?;
    session.run("use group3").await?;
    session.run("create table t3 (v int)").await?;
    session.run("drop table t3").await?;
    session.run("flush").await?;
    session.run("recover group3").await?;
    session.run("recover group1").await?;

    let mut database_events = database_recovery_events(&mut session).await?;
    assert_eq!(
        database_events.remove(&group1_database_id),
        Some(vec![
            DATABASE_RECOVERY_START.to_owned(),
            DATABASE_RECOVERY_SUCCESS.to_owned(),
        ])
    );
    assert!(!database_events.contains_key(&group2_database_id));
    assert!(!database_events.contains_key(&database_mapping["group3"]));
    assert_eq!(
        session
            .run("select count(*) from rw_catalog.rw_event_logs where event_type = 'COLLECT_BARRIER_FAIL'")
            .await?,
        "0"
    );
    assert_eq!(
        global_recovery_events(&mut session).await?,
        global_events_before
    );

    session.run("use group1").await?;
    session.run("insert into t1 values (1)").await?;
    session.run("use group2").await?;
    session.run("insert into t2 values (2)").await?;

    Ok(())
}

#[cfg(madsim)]
#[tokio::test]
async fn test_adhoc_database_recovery_preserves_pause() -> Result<()> {
    let (mut cluster, mut session) = prepare_isolation_env().await?;
    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;
    // Keep an independent snapshot backfill active during the reset.
    session.run("insert into t1 values (0)").await?;
    session
        .run("set streaming_use_snapshot_backfill = true")
        .await?;
    session.run("set background_ddl = true").await?;
    session.run("set backfill_rate_limit = 0").await?;
    session
        .run("create materialized view mv as select * from t1")
        .await?;
    wait_until(&mut session, "select count(*) from rw_ddl_progress", "1").await?;

    cluster.pause().await?;
    timeout(Duration::from_secs(20), session.run("recover group1")).await??;

    let mut insert = Box::pin(session.run("insert into t1 values (1)"));
    assert!(timeout(Duration::from_secs(3), &mut insert).await.is_err());
    cluster.resume().await?;
    timeout(Duration::from_secs(10), insert).await??;
    // A completed Resume must also survive a reset, even on a non-checkpoint barrier.
    session.run("recover group1").await?;
    timeout(
        Duration::from_secs(10),
        session.run("insert into t1 values (2)"),
    )
    .await??;
    assert_eq!(session.run("select count(*) from t1").await?, "3");
    Ok(())
}

#[cfg(madsim)]
#[tokio::test]
async fn test_adhoc_database_recovery_discards_uncollected_pause_changes() -> Result<()> {
    use madsim::runtime::Handle;

    let (mut cluster, mut session) = prepare_isolation_env().await?;
    let mut admin = cluster.start_session();
    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;

    for was_paused in [false, true] {
        if was_paused {
            cluster.pause().await?;
        }
        // Keep the pause change in flight until RECOVER discards its barrier.
        Handle::current().pause("compute-1");
        let mut change = Box::pin(async {
            if was_paused {
                cluster.resume().await
            } else {
                cluster.pause().await
            }
        });
        assert!(timeout(Duration::from_secs(1), &mut change).await.is_err());
        let mut recovery = Box::pin(admin.run("recover group1"));
        tokio::select! {
            result = &mut recovery => panic!("RECOVER finished before reset: {result:?}"),
            result = &mut change => assert!(result.is_err()),
        }
        drop(change);
        Handle::current().resume("compute-1");
        timeout(Duration::from_secs(15), recovery).await??;

        let mut insert = Box::pin(session.run("insert into t1 values (1)"));
        if was_paused {
            assert!(timeout(Duration::from_secs(3), &mut insert).await.is_err());
            cluster.resume().await?;
        }
        timeout(Duration::from_secs(10), insert).await??;
    }
    assert_eq!(session.run("select count(*) from t1").await?, "2");
    Ok(())
}

#[cfg(madsim)]
#[tokio::test]
async fn test_adhoc_database_recovery_interrupts_source_change() -> Result<()> {
    use madsim::runtime::Handle;

    let (mut cluster, mut session) = prepare_isolation_env().await?;
    let mut admin = cluster.start_session();
    session.run("use group1").await?;
    session.run("create table t (v int)").await?;
    session.run("create source src (v int) with (connector='datagen', datagen.rows.per.second='1') format native encode native").await?;
    let source_id = session
        .run("select id from rw_sources where name='src'")
        .await?
        .parse()?;

    // Stop collection after the temporary pause has committed. The update's
    // matching Resume will be rejected while the database is resetting.
    let reached = std::sync::Arc::new(tokio::sync::Notify::new());
    let failpoint = std::mem::DropGuard::new("before_connector_props_change", |name| {
        fail::remove(name);
    });
    fail::cfg_callback(*failpoint, {
        let reached = reached.clone();
        move || {
            Handle::current().pause("compute-1");
            reached.notify_one();
        }
    })
    .unwrap();
    let mut update = Box::pin(cluster.run_on_client(async move {
        risingwave_ctl::cmd_impl::meta::alter_source_properties_safe(
            &risingwave_ctl::common::CtlContext::default(),
            source_id,
            r#"{"datagen.rows.per.second":"2"}"#.into(),
            false,
        )
        .await
    }));
    let result = tokio::select! {
        result = &mut update => panic!("source update finished before interruption: {result:?}"),
        result = timeout(Duration::from_secs(10), reached.notified()) => result,
    };
    drop(failpoint);
    result?;
    let mut recovery = Box::pin(admin.run("recover group1"));
    tokio::select! {
        result = &mut recovery => panic!("RECOVER finished before reset: {result:?}"),
        result = timeout(Duration::from_secs(5), update) => assert!(result?.is_err()),
    }
    Handle::current().resume("compute-1");
    timeout(Duration::from_secs(15), recovery).await??;
    timeout(
        Duration::from_secs(10),
        session.run("insert into t values (1)"),
    )
    .await??;
    Ok(())
}

#[cfg(madsim)]
#[tokio::test]
async fn test_adhoc_database_recovery_during_last_drop() -> Result<()> {
    use madsim::runtime::Handle;

    let (mut cluster, mut session) = prepare_isolation_env().await?;
    let mut admin = cluster.start_session();
    let mut observer = cluster.start_session();
    session.run("use group1").await?;
    session.run("create table t (v int)").await?;
    session.run("flush").await?;
    let id = session
        .run("select id from rw_tables where name='t'")
        .await?;
    let state = format!("select count(*) from rw_hummock_snapshot where table_id = {id}");
    assert_eq!(observer.run(&state).await?, "1");
    let before = global_recovery_events(&mut observer).await?;

    // DROP removes the last actors at injection, but the worker still owns their state.
    Handle::current().pause("compute-1");
    let mut dropping = Box::pin(session.run("drop table t"));
    tokio::select! {
        result = &mut dropping => panic!("DROP finished before collection: {result:?}"),
        result = wait_until(&mut observer, "select count(*) from rw_actors", "0") => result?,
    }
    let mut recovery = Box::pin(admin.run("recover group1"));
    tokio::select! {
        result = &mut recovery => panic!("RECOVER finished before reset: {result:?}"),
        result = &mut dropping => panic!("DROP finished before reset: {result:?}"),
        result = wait_until(&mut observer, "select count(*) from rw_event_logs where event_type = 'DATABASE_RECOVERY_START'", "1") => result?,
    }
    assert!(
        timeout(Duration::from_secs(1), &mut dropping)
            .await
            .is_err()
    );
    assert_eq!(observer.run(&state).await?, "1");
    Handle::current().resume("compute-1");
    timeout(Duration::from_secs(15), recovery).await??;
    timeout(Duration::from_secs(15), dropping).await??;
    assert_eq!(observer.run(&state).await?, "0");
    assert_eq!(global_recovery_events(&mut observer).await?, before);
    Ok(())
}

#[cfg(madsim)]
#[tokio::test]
async fn test_adhoc_database_recovery_during_independent_drop() -> Result<()> {
    recover_during_independent_drop(false).await
}

#[cfg(madsim)]
#[tokio::test]
async fn test_independent_drop_with_worker_reconnect() -> Result<()> {
    recover_during_independent_drop(true).await
}

#[cfg(madsim)]
async fn recover_during_independent_drop(restart_worker: bool) -> Result<()> {
    use madsim::runtime::Handle;

    let (mut cluster, mut session) = prepare_isolation_env().await?;
    let mut admin = cluster.start_session();
    let mut observer = cluster.start_session();
    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;
    session
        .run("insert into t1 select * from generate_series(1, 1000)")
        .await?;
    session
        .run("create materialized view mv_up as select * from t1")
        .await?;
    session.run("set background_ddl = true").await?;
    session.run("set backfill_rate_limit = 1").await?;
    session.run("create materialized view mv_batch with (refresh.interval.sec = 5) as select * from mv_up").await?;
    wait_until(
        &mut session,
        "select count(*) from rw_ddl_progress where progress like 'BatchRefresh Snapshot%'",
        "1",
    )
    .await?;
    let id = session
        .run("select id from rw_materialized_views where name = 'mv_batch'")
        .await?;
    let state = format!("select count(*) from rw_hummock_snapshot where table_id = {id}");
    wait_until(&mut observer, &state, "1").await?;

    // DROP starts a reset of the independent graph before the database reset.
    Handle::current().pause("compute-1");
    let mut dropping = Box::pin(session.run("drop materialized view mv_batch"));
    tokio::select! {
        result = &mut dropping => panic!("DROP finished before reset: {result:?}"),
        result = wait_until(&mut observer, "select count(*) from rw_ddl_progress", "0") => result?,
    }
    let mut recovery = Box::pin(admin.run("recover group1"));
    tokio::select! {
        result = &mut recovery => panic!("RECOVER finished before reset: {result:?}"),
        result = &mut dropping => panic!("DROP finished before reset: {result:?}"),
        result = wait_until(&mut observer, "select count(*) from rw_event_logs where event_type = 'DATABASE_RECOVERY_START'", "1") => result?,
    }
    assert_eq!(observer.run(&state).await?, "1");
    if restart_worker {
        cluster.simple_kill_nodes(["compute-1"]).await;
        // The worker is still registered. A stream error must not release its tables.
        assert!(
            timeout(Duration::from_secs(1), &mut dropping)
                .await
                .is_err()
        );
        assert_eq!(observer.run(&state).await?, "1");
        cluster.simple_restart_nodes(["compute-1"]).await;
    } else {
        Handle::current().resume("compute-1");
    }
    timeout(Duration::from_secs(30), recovery).await??;
    timeout(Duration::from_secs(30), dropping).await??;
    assert_eq!(observer.run(&state).await?, "0");
    Ok(())
}

#[cfg(madsim)]
#[tokio::test]
async fn test_drop_queued_during_database_reset() -> Result<()> {
    use madsim::runtime::Handle;

    let (mut cluster, mut session) = prepare_isolation_env().await?;
    let mut admin = cluster.start_session();
    let mut observer = cluster.start_session();
    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;
    let id = session
        .run("select id from rw_tables where name = 't1'")
        .await?;
    let state = format!("select count(*) from rw_hummock_snapshot where table_id = {id}");

    Handle::current().pause("compute-1");
    let mut recovery = Box::pin(admin.run("recover group1"));
    tokio::select! {
        result = &mut recovery => panic!("RECOVER finished before reset: {result:?}"),
        result = wait_until(&mut observer, "select count(*) from rw_event_logs where event_type = 'DATABASE_RECOVERY_START'", "1") => result?,
    }
    // This DROP is queued after the reset has started, so it has no barrier to collect.
    let mut dropping = Box::pin(session.run("drop table t1"));
    assert!(
        timeout(Duration::from_secs(1), &mut dropping)
            .await
            .is_err()
    );
    assert_eq!(observer.run(&state).await?, "1");
    cluster.simple_kill_nodes(["compute-1"]).await;
    assert!(
        timeout(Duration::from_secs(2), &mut dropping)
            .await
            .is_err()
    );
    assert_eq!(
        observer
            .run("select count(*) from rw_worker_nodes where host = '192.168.3.1'")
            .await?,
        "1"
    );
    assert_eq!(observer.run(&state).await?, "1");

    // Worker expiry allows runtime reload to apply the queued DROP.
    timeout(Duration::from_secs(30), recovery).await??;
    timeout(Duration::from_secs(30), dropping).await??;
    assert_eq!(observer.run(&state).await?, "0");
    Ok(())
}

#[tokio::test]
async fn test_adhoc_database_recovery_requires_isolation() -> Result<()> {
    let (_cluster, mut session) = prepare_isolation_env().await?;
    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;
    session
        .run("alter system set per_database_isolation = false")
        .await?;
    let before = global_recovery_events(&mut session).await?;

    let error = session
        .run("recover group1")
        .await
        .unwrap_err()
        .to_report_string();
    assert!(error.contains("per_database_isolation"), "{error}");

    session
        .run("alter system set per_database_isolation = true")
        .await?;
    session.run("alter system set license_key = ''").await?;
    let error = session
        .run("recover group1")
        .await
        .unwrap_err()
        .to_report_string();
    assert!(error.contains("DatabaseFailureIsolation"), "{error}");
    assert!(database_recovery_events(&mut session).await?.is_empty());
    assert_eq!(global_recovery_events(&mut session).await?, before);

    session.run("recover").await?;
    assert!(global_recovery_events(&mut session).await?.len() > before.len());
    session.run("insert into t1 values (1)").await?;
    Ok(())
}

#[tokio::test]
async fn test_adhoc_database_recovery_waiters() -> Result<()> {
    let (mut cluster, mut session) = prepare_isolation_env().await?;
    session.run("use group1").await?;
    session.run("create table t1 (v int)").await?;
    let database_id = database_id_mapping(&mut session).await?["group1"];

    // Keep group1 in recovery by removing its only worker.
    cluster.simple_kill_nodes(["compute-1"]).await;
    wait_until(
        &mut session,
        "select count(*) from rw_catalog.rw_worker_nodes where host = '192.168.3.1'",
        "0",
    )
    .await?;

    let mut first = cluster.start_session();
    let mut second = cluster.start_session();
    let mut requests =
        FuturesUnordered::from_iter([first.run("recover group1"), second.run("recover group1")]);
    let pending = Duration::from_secs(1);
    assert!(timeout(pending, requests.next()).await.is_err());

    // Global recovery replaces checkpoint control, but group1 still has no worker.
    session.run("recover").await?;
    assert!(timeout(pending, requests.next()).await.is_err());

    cluster.simple_restart_nodes(["compute-1"]).await;
    timeout(Duration::from_secs(100), requests.try_collect::<Vec<_>>()).await??;
    session.run("insert into t1 values (1)").await?;
    assert_eq!(
        database_recovery_events(&mut session)
            .await?
            .remove(&database_id),
        Some(vec![
            DATABASE_RECOVERY_START.to_owned(),
            DATABASE_RECOVERY_SUCCESS.to_owned(),
        ])
    );
    Ok(())
}

#[tokio::test]
async fn test_isolation_simple_two_databases() -> Result<()> {
    let (cluster, mut session) = prepare_isolation_env().await?;

    session.run("use group1").await?;
    session.run("create table t1 (v int);").await?;
    session.run("use group2").await?;
    session.run("create table t2 (v int);").await?;

    cluster.simple_kill_nodes(["compute-1"]).await;

    session.run("use group1").await?;

    let database_mapping = database_id_mapping(&mut session).await?;

    let group1_database_id = database_mapping["group1"];
    let group2_database_id = database_mapping["group2"];

    // should fail
    assert!(
        session
            .run("insert into t1 select * from generate_series(1, 100);")
            .await
            .is_err()
    );

    session.run("use group2").await?;
    session
        .run("insert into t2 select * from generate_series(1, 100);")
        .await?;

    cluster.simple_restart_nodes(["compute-1"]).await;

    sleep(Duration::from_secs(MAX_HEARTBEAT_INTERVAL_SEC)).await;

    session.run("use group1").await?;
    session
        .run("insert into t1 select * from generate_series(1, 100);")
        .await?;

    let mut database_recovery_events = database_recovery_events(&mut session).await?;

    assert!(!database_recovery_events.contains_key(&group2_database_id));
    assert_eq!(
        database_recovery_events.remove(&group1_database_id),
        Some(vec![
            DATABASE_RECOVERY_START.to_owned(),
            DATABASE_RECOVERY_SUCCESS.to_owned()
        ])
    );

    assert_no_expected_global_recovery(&mut session).await?;

    Ok(())
}

async fn database_id_mapping(session: &mut Session) -> Result<HashMap<String, u32>> {
    let events = session.run("select name, id from rw_databases").await?;

    let databases: HashMap<_, _> = events
        .lines()
        .map(|line| {
            let (name, num_str) = line.rsplit_once(' ').unwrap();
            let num = u32::from_str(num_str.trim()).unwrap();
            (name.to_owned(), num)
        })
        .collect();

    Ok(databases)
}

async fn database_recovery_events(session: &mut Session) -> Result<HashMap<u32, Vec<String>>> {
    let events = session.run("
    select event_type,
       case event_type
           when 'DATABASE_RECOVERY_START' then info -> 'recovery' -> 'databaseStart' ->> 'databaseId'
           when 'DATABASE_RECOVERY_SUCCESS' then info -> 'recovery' -> 'databaseSuccess' ->> 'databaseId'
           when 'DATABASE_RECOVERY_FAILURE' then info -> 'recovery' -> 'databaseFailure' ->> 'databaseId'
           end as database_id
from rw_catalog.rw_event_logs
where event_type like '%DATABASE_RECOVERY%'
order by timestamp;").await?;

    let mut result = HashMap::new();

    for line in events.lines() {
        let (event_type, num_str) = line.rsplit_once(' ').unwrap();
        let num = u32::from_str(num_str.trim())?;
        result
            .entry(num)
            .or_insert_with(Vec::new)
            .push(event_type.to_owned());
    }

    Ok(result)
}

async fn global_recovery_events(session: &mut Session) -> Result<Vec<(String, String)>> {
    let events = session
        .run(
            "select event_type,
       case event_type
           when 'GLOBAL_RECOVERY_START' then info -> 'recovery' -> 'globalStart' ->> 'reason'
           when 'GLOBAL_RECOVERY_SUCCESS' then info -> 'recovery' -> 'globalSuccess' ->> 'reason'
           end as reason
from rw_catalog.rw_event_logs
where event_type like '%GLOBAL_RECOVERY%'
order by timestamp;",
        )
        .await?;

    let events = events
        .lines()
        .map(|line| {
            let (event_type, reason) = line.split_once(' ').unwrap();
            (event_type.to_owned(), reason.to_owned())
        })
        .collect_vec();

    Ok(events)
}

#[tokio::test]
async fn test_isolation_simple_two_databases_join() -> Result<()> {
    let (cluster, mut session) = prepare_isolation_env().await?;

    let database_id_mapping = database_id_mapping(&mut session).await?;

    let group1_database_id = database_id_mapping["group1"];
    let group2_database_id = database_id_mapping["group2"];

    session.run("use group1").await?;
    session.run("create table t1 (v int);").await?;
    session
        .run("insert into t1 select * from generate_series(1, 100);")
        .await?;
    session
        .run("create subscription sub1 from t1 with(retention = '1D');")
        .await?;

    session.run("use group2").await?;
    session.run("create table t2 (v int);").await?;

    session
        .run("insert into t2 select * from generate_series(1, 50);")
        .await?;

    wait_until(
        &mut session,
        "select count(*) from group1.public.t1;",
        "100",
    )
    .await?;

    session
        .run("create materialized view mv_join as select t2.v as v from group1.public.t1 join t2 on t1.v = t2.v;")
        .await?;

    wait_until(&mut session, "select count(*) from mv_join;", "50").await?;

    cluster.simple_kill_nodes(["compute-1"]).await;

    session.run("use group1").await?;

    // should fail
    assert!(session.run("insert into t1 values (1)").await.is_err());

    session.run("use group2").await?;
    session
        .run("insert into t2 select * from generate_series(51, 120)")
        .await?;

    wait_until(&mut session, "select max(v) from t2", "120").await?;
    wait_until(&mut session, "select count(*) from mv_join;", "100").await?;

    // Wait until the killed compute node is removed from `rw_worker_nodes`.
    let wait_worker_unregister_sql = "select count(*) from rw_catalog.rw_worker_nodes \
where host = '192.168.3.1';";
    wait_until(&mut session, wait_worker_unregister_sql, "0").await?;

    session.run("recover").await?;

    cluster.simple_restart_nodes(["compute-1"]).await;

    sleep(Duration::from_secs(MAX_HEARTBEAT_INTERVAL_SEC * 2)).await;

    session.run("use group1").await?;
    session
        .run("insert into t1 select * from generate_series(101, 110);")
        .await?;

    session.run("use group2").await?;

    // flush is only oriented to the current database, so flush is required here
    session.run("flush").await?;

    wait_until(&mut session, "select count(*) from mv_join;", "110").await?;

    let mut database_recovery_events = database_recovery_events(&mut session).await?;

    assert!(!database_recovery_events.contains_key(&group2_database_id));

    assert_eq!(
        database_recovery_events.remove(&group1_database_id),
        Some(vec![
            DATABASE_RECOVERY_START.to_owned(),
            DATABASE_RECOVERY_SUCCESS.to_owned(),
        ])
    );

    assert_no_expected_global_recovery(&mut session).await?;

    Ok(())
}

#[tokio::test]
async fn test_isolation_simple_two_databases_join_in_other() -> Result<()> {
    let (cluster, mut session) = prepare_isolation_env().await?;

    let database_id_mapping = database_id_mapping(&mut session).await?;

    let group1_database_id = database_id_mapping["group1"];
    let group2_database_id = database_id_mapping["group2"];
    let group3_database_id = database_id_mapping["group3"];

    // group1
    session.run("use group1").await?;
    session.run("create table t1 (v int);").await?;
    session
        .run("insert into t1 select * from generate_series(1, 100);")
        .await?;
    session
        .run("create subscription sub1 from t1 with(retention = '1D');")
        .await?;

    // group2
    session.run("use group2").await?;
    session.run("create table t2 (v int);").await?;

    session
        .run("insert into t2 select * from generate_series(1, 50);")
        .await?;
    session
        .run("create subscription sub2 from t2 with(retention = '1D');")
        .await?;

    // group3
    session.run("use group3").await?;
    session
        .run("create materialized view mv_join as select t2.v as v from group1.public.t1 join group2.public.t2 on t1.v = t2.v;")
        .await?;

    wait_until(&mut session, "select count(*) from mv_join;", "50").await?;

    cluster.simple_kill_nodes(["compute-1", "compute-3"]).await;

    session.run("use group1").await?;

    // should fail
    assert!(session.run("insert into t1 values (1)").await.is_err());

    // should fail
    assert!(session.run("flush").await.is_err());

    session.run("use group2").await?;
    session
        .run("insert into t2 select * from generate_series(51, 120)")
        .await?;

    session.run("flush").await?;

    cluster.simple_restart_nodes(["compute-1"]).await;

    sleep(Duration::from_secs(MAX_HEARTBEAT_INTERVAL_SEC)).await;

    session.run("use group1").await?;

    session
        .run("insert into t1 select * from generate_series(101, 110);")
        .await?;

    cluster.simple_restart_nodes(["compute-3"]).await;

    sleep(Duration::from_secs(MAX_HEARTBEAT_INTERVAL_SEC)).await;

    session.run("use group3").await?;

    wait_until(&mut session, "select count(*) from mv_join;", "110").await?;

    let mut database_recovery_events = database_recovery_events(&mut session).await?;

    assert!(!database_recovery_events.contains_key(&group2_database_id));

    assert_eq!(
        database_recovery_events.remove(&group1_database_id),
        Some(vec![
            DATABASE_RECOVERY_START.to_owned(),
            DATABASE_RECOVERY_SUCCESS.to_owned()
        ])
    );

    assert_eq!(
        database_recovery_events.remove(&group3_database_id),
        Some(vec![
            DATABASE_RECOVERY_START.to_owned(),
            DATABASE_RECOVERY_SUCCESS.to_owned()
        ])
    );

    assert_no_expected_global_recovery(&mut session).await?;

    Ok(())
}

async fn wait_until(session: &mut Session, sql: &str, target: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(100), async {
        loop {
            if session.run(sql).await.unwrap() == target {
                return;
            }
            sleep(Duration::from_secs(1)).await;
        }
    })
    .await?;

    Ok(())
}

async fn prepare_isolation_env() -> Result<(Cluster, Session)> {
    let mut config = Configuration::for_auto_parallelism(MAX_HEARTBEAT_INTERVAL_SEC, true);

    config.compute_nodes = 3;
    config.compute_node_cores = 2;
    config.compute_resource_groups = HashMap::from([
        (1, "group1".to_owned()),
        (2, "group2".to_owned()),
        (3, "group3".to_owned()),
    ]);

    let mut cluster = Cluster::start(config).await?;
    let mut session = cluster.start_session();

    session
        .run("create database group1 with resource_group='group1'")
        .await?;
    session
        .run("create database group2 with resource_group='group2'")
        .await?;
    session
        .run("create database group3 with resource_group='group3'")
        .await?;

    session.run("set rw_implicit_flush = true;").await?;

    Ok((cluster, session))
}
