# Develop Connectors

This page describes the development workflow to develop connectors. For design docs, see

- [Source](./source.md)

RisingWave supports a lot of connectors (sources and sinks).
However, developing connectors is tricky because it involves external systems:

- Before developing and test, it's troublesome to set up the development environment
- During testing, we need to seed the external system with test data (perhaps with some scripts)
- The test relies on the configuration of the setup. e.g., the test needs to know the port of your Kafka in order to
- We need to do the setup for both CI and local development.

Our solution is: we resort to RiseDev, our all-in-one development tool, to help manage external systems and solve these
problems.

Before going to the specific methods described in the sections below, the principles we should follow are:

- *environment-independent*: It should easy to start cluster and run tests on your own machine, other developers'
  machines, and CI.
    * Don't use hard-coded configurations (e.g., `localhost:9092` for Kafka).
    * Don't write too many logic in `ci/scripts`. Let CI scripts be thin wrappers.
- *self-contained* tests: It should be straightforward to run one test case, without worrying about where is the script
  to prepare the test.
    * Don't put setup logic, running logic and verification logic of a test in different places.

Reference: for the full explanations of the difficulies and the design of our solution,
see [here](https://github.com/risingwavelabs/risingwave/issues/12451#issuecomment-2051861048).

The following sections first walk you through what is the development workflow for
existing connectors, and finally explain how to extend the development framework to support a new connector.

<!-- toc -->

## Set up the development environment

RiseDev supports starting external connector systems (e.g., Kafka, MySQL) just like how it starts the RisingWave
cluster, and other standard systems used as part of the RisingWave Cluster (e.g., MinIO, etcd, Grafana).

You write the profile in `risedev.yml` (Or `risedev-profiles.user.yml` ), e.g., the following config includes Kafka and
MySQL, which will be used to test sources.

```yml
  my-cool-profile:
    steps:
      # RisingWave cluster
      - use: minio
      - use: sqlite
      - use: meta-node
        meta-backend: sqlite
      - use: compute-node
      - use: frontend
      - use: compactor
      # Connectors
      - use: kafka
        address: message_queue
        port: 29092
      - use: mysql
        port: 3306
        address: mysql
        user: root
        password: 123456
```

Then

```sh
# will start the cluster along with Kafka and MySQL for you
risedev d my-cool-profile
```

For all config options of supported systems, check the comments in `template` section of `risedev.yml` .

### Escape hatch: `user-managed` mode

`user-managed` is a special config. When set to `true` , you will need to start the system by yourself. You may wonder
why bother to add it to the RiseDev profile if you start it by yourself. In this case, the config will still be loaded
by RiseDev, which will be useful in tests. See chapters below for more details.

The `user-managed` mode can be used as a workaround to start a system that is not yet supported by RiseDev, or is buggy.
It's also used to config the CI profile. (In CI, all services are pre-started by `ci/docker-compose.yml` )

Example of the config:

```yml
      - use: kafka
        user-managed: true
        address: message_queue
        port: 29092
```

## End-to-end tests

The e2e tests are written in `slt` files. There are 2 main points to note:

1. Use `system ok` to run `bash` commands to interact with external systems.
   Use this to prepare the test data, and verify the results. The whole lifecycle of
   a test case should be written in the same `slt` file.
2. Use `control substitution on` and then use environment variables to specify the config of the external systems, e.g.,
   the port of Kafka.

Refer to
the [sqllogictest-rs documentation](https://github.com/risinglightdb/sqllogictest-rs#extension-run-external-shell-commands)
for the details of `system` and `substitution` .

---

Take Kafka as an example about how to the tests are written:

When you use `risedev d` to start the external services, related environment variables for Kafka will be available when
you run `risedev slt`:

```sh
RISEDEV_KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:9092"
RISEDEV_KAFKA_WITH_OPTIONS_COMMON="connector='kafka',properties.bootstrap.server='127.0.0.1:9092'"
RPK_BROKERS="127.0.0.1:9092"
```

The `slt` test case looks like this:

```
control substitution on

# Note: you can also use envvars in `system` commands, but usually it's not necessary since the CLI tools can load envvars themselves.
system ok
rpk topic create my_source -p 4

# Prepared test topic above, and produce test data now
system ok
cat << EOF | rpk topic produce my_source -f "%p %v\n" -p 0
0 {"v1": 1, "v2": "a"}
1 {"v1": 2, "v2": "b"}
2 {"v1": 3, "v2": "c"}
EOF

# Create the source, connecting to the Kafka started by RiseDev
statement ok
create source s0 (v1 int, v2 varchar) with (
  ${RISEDEV_KAFKA_WITH_OPTIONS_COMMON},
  topic = 'my_source',
  scan.startup.mode = 'earliest'
) FORMAT PLAIN ENCODE JSON;
```

See `src/risedevtool/src/risedev_env.rs` for variables supported for each service.

> Note again: You need to use `risedev d` to start the cluster, and then use `risedev slt` to run the tests. It doesn't
> work if you start the cluster by yourself without telling RiseDev, or you use raw `sqllogictest` binary directly.
>
> How it works: `risedev d` will write env vars to `.risingwave/config/risedev-env`,
> and `risedev slt` will load env vars from this file.

For example, run the Redis sink test locally without preparing Redis separately:

```sh
./risedev d local-redis-sink-test
./risedev slt './e2e_test/sink/redis_sink.slt'
./risedev k
```

Run the ClickHouse sink test in the same way:

```sh
./risedev d local-clickhouse-sink-test
./risedev slt './e2e_test/sink/clickhouse_sink.slt'
./risedev k
```

For the Cassandra sink test, Start your Docker daemon and enable `ENABLE_MINIO=true` and
`ENABLE_BUILD_RW_CONNECTOR=true` in `risedev-components.user.env` (or use `./risedev configure`).
The Cassandra sink requires the Java connector libraries even though Cassandra itself runs in Docker.
Ensure JDK 21 is available to the build and runtime, and rebuild with `./risedev b` after enabling the connector.

From the repository root, run:

```sh
./risedev d local-cassandra-sink-test
./risedev slt './e2e_test/sink/cassandra_sink.slt'
./risedev k
```

Run the Doris sink test in the same way:

```sh
./risedev d local-doris-sink-test
./risedev slt './e2e_test/sink/doris_sink.slt'
./risedev k
```

Run the ClickHouse sink test in the same way:

```sh
./risedev d local-clickhouse-sink-test
./risedev slt './e2e_test/sink/clickhouse_sink.slt'
./risedev k
```

To run the StarRocks sink test locally, use the Docker-backed StarRocks profile:

```sh
./risedev d local-starrocks-sink-test
./risedev slt './e2e_test/sink/starrocks_sink.slt'
./risedev k
```

When running this test against user-managed StarRocks, configure the endpoint and admin credentials, and set
`database-is-disposable: true`. The test drops the configured database and its test users during setup and cleanup.

### Tips for writing `system` commands

Refer to
the [sqllogictest-rs documentation](https://github.com/risinglightdb/sqllogictest-rs#extension-run-external-shell-commands)
for the syntax.

For simple cases, you can directly write a bash command, e.g.,

```
system ok
mysql -e "
    DROP DATABASE IF EXISTS testdb1; CREATE DATABASE testdb1;
    USE testdb1;
    CREATE TABLE tt1 (v1 int primary key, v2 timestamp);
    INSERT INTO tt1 VALUES (1, '2023-10-23 10:00:00');
"

system ok
cat << EOF | rpk topic produce my_source -f "%p %v\n" -p 0
0 {"v1": 1, "v2": "a"}
1 {"v1": 2, "v2": "b"}
2 {"v1": 3, "v2": "c"}
EOF
```

For more complex cases, you can write a test script, and invoke it in `slt`. Scripts can be written in any language you
like, but kindly write a `README.md` to help other developers get started more easily.

- For ad-hoc scripts (only used for one test), it's better to put next to the test file.

  e.g., [`e2e_test/source_inline/kafka/consumer_group.mjs`](https://github.com/risingwavelabs/risingwave/blob/c22c4265052c2a4f2876132a10a0b522ec7c03c9/e2e_test/source_inline/kafka/consumer_group.mjs),
  which is invoked
  by [`consumer_group.slt`](https://github.com/risingwavelabs/risingwave/blob/c22c4265052c2a4f2876132a10a0b522ec7c03c9/e2e_test/source_inline/kafka/consumer_group.slt)
  next to it.
- For general scripts that can be used under many situations, put it in `e2e_test/commands/`. This directory will be
  loaded in `PATH` by `risedev slt`, and thus function as kind of "built-in" commands.

  A common scenario is when a CLI tool does not accept envvars as arguments. In such cases, instead of manually
  specifying the arguments each time invoking it in `slt`, you can create a wrapper to handle this implicitly, making it
  more
  concise. [`e2e_test/commands/mysql`](https://github.com/risingwavelabs/risingwave/blob/c22c4265052c2a4f2876132a10a0b522ec7c03c9/e2e_test/commands/mysql)
  is a good demonstration.

---
Tips for debugging:

- Use `echo` to check whether the environment is correctly set.

    ```
    system ok
    echo $PGPORT
    ----
    placeholder
    ```

  Then running `risedev slt` will return error "result mismatch", and shows what's the output
  of the `echo` command, i.e., the value of `PGPORT`.

- Use `risedev show-risedev-env` to see the environment variables available for `risedev slt`, after you starting the
  cluster with `risedev d`.

## Adding a new connector to the development framework

Refer to [#16449](https://github.com/risingwavelabs/risingwave/pull/16449) ( `user-managed` only MySQL),
and [#16514](https://github.com/risingwavelabs/risingwave/pull/16514) (Docker based MySQL) as examples.

1. Add a new service in `template` section of `risedev.yml`.
   And add corresponding config in `src/risedevtool/src/service_config.rs` .
2. Implement the new service task, and add it to `src/risedevtool/src/bin/risedev-dev.rs`.
3. Add environment variables you want to use in the `slt` tests in `src/risedevtool/src/risedev_env.rs`.
4. Write tests according to the style explained in the previous section.

### CDC primary-key ordering validation

CDC snapshot/stream merging compares primary keys in RisingWave, so upstream snapshot
ordering must agree with RisingWave ordering. PostgreSQL, MySQL, and SQL Server readers
reject known incompatible key types or text collations. Unknown types are not rejected
solely because ordering equivalence has not been established; existing schema and type
decoding restrictions still apply.

SQL Server alias types are checked using their underlying system type and the column's
collation. Column names are resolved by SQL Server's catalog collation, so identifier
case/accent handling agrees with the snapshot query. PostgreSQL matching B-tree indexes
must provide `ASC NULLS LAST` for every leading primary-key column, either by a forward
scan of `ASC NULLS LAST` keys or a backward scan of `DESC NULLS FIRST` keys.

For PostgreSQL TEXT/VARCHAR keys, collation identity must match between the query and
the index, even when different collations have identical sorting behavior. Native libc
C/POSIX columns keep their collation, so an ordinary primary-key index in a default-C
database is sufficient. Columns with other locale rules still require explicit C
ordering and a matching index. Selection is per column, including composite keys;
existing explicit-C secondary indexes remain usable. The database provider is checked
before treating its default locale as bytewise (an ICU database's libc locale is not
its actual ordering).

A CDC table can opt out with `WITH (bypass_pk_order_validation = 'true')` (default:
`false`). This bypasses primary-key ordering checks, including PostgreSQL's encoding
and matching-index checks, and logs a warning. PostgreSQL TEXT/VARCHAR snapshot
expressions still use bytewise ordering: native libc C/POSIX column collations (including
a database default with those semantics), or explicit `COLLATE pg_catalog."C"` otherwise.
Connection, schema, and value decoding errors remain errors. The option applies to both serial snapshot readers and
parallel snapshot split generation/readers.

Bypassing validation does not make incompatible orders equivalent: snapshot/CDC merging
can produce incorrect results if the upstream key order differs. It also does not make
previously persisted snapshot positions compatible with a changed ordering contract.

### MySQL CDC TLS compatibility

For `mysql-cdc`, `ssl.mode = 'preferred'` negotiates TLS when MySQL advertises
support, including for sources created before the upgrade. A failed TLS handshake
does not trigger a plaintext retry. Omitting `ssl.mode` keeps TLS disabled.

New sources store the internal `rw.mysql.ssl.mode.version` property. Their Rust
monitoring, schema discovery, and snapshot connections validate the server
certificate for `verify_ca` and also check the hostname for `verify_identity`.
For a private CA, make the `ssl.root.cert` file available on the relevant nodes
and configure JVM trust separately for JDBC and Debezium.

Sources created before this property was introduced retain encrypted connections
without certificate or hostname checks in Rust for both verification modes.
Changing unrelated options preserves that policy. An explicit change to
`ssl.mode` opts an existing source into the current policy, even when setting
the same value again. For example, to enable opportunistic TLS, run

```sql
ALTER SOURCE my_mysql_source CONNECTOR WITH (ssl.mode = 'preferred');
```

ALTER accepts the MySQL modes `disabled`, `preferred`, `required`, `verify_ca`,
and `verify_identity` (case insensitive). Choose `required` or a verification
mode when plaintext is unacceptable.

As with changes to `hostname`, `port`, or `password`, the monitor and streaming
reader reconnect automatically. New snapshots inherit the updated mode.
An unfinished snapshot keeps the connection settings stored in its plan,
even if it resumes after recovery.

RisingWave rejects unknown modes before saving them. If MySQL rejects the
connection for a valid mode, the catalog can still contain the new value.
Run `ALTER SOURCE` again with a working mode to restore connectivity.

### PostgreSQL CDC from a physical standby

A `postgres-cdc` source can read both the initial snapshot and the logical change
stream from the same physical standby. RisingWave detects recovery automatically.
Use a stable endpoint for one replica. A load-balanced reader endpoint can route
snapshot queries and replication connections to different servers with different
replay positions and slots.

1. Use [PostgreSQL 16 or later](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html)
   with `wal_level = logical` on both servers, enough replication slots and WAL
   senders, and `hot_standby_feedback = on` on the standby. Use a physical slot
   between the primary and standby to protect catalog history across disconnects.
   On [RDS for PostgreSQL 16.1 or later](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_PostgreSQL.Replication.ReadReplicas.LogicalDecoding.html),
   enable `rds.logical_replication = 1` on both instances and apply the parameter
   changes before creating the source.
2. On the primary, grant the CDC user replication and table read privileges and
   create the publication, for example `CREATE PUBLICATION orders_pub FOR TABLE public.orders`.
   Wait until the standby has replayed the DDL. Make future publication changes on
   the primary, including adding tables before creating their RisingWave tables.
3. Point RisingWave at the standby and give each source its own logical slot.
   RisingWave can create the slot there. On an idle primary, running
   `SELECT pg_log_standby_snapshot()` on the primary while the slot is being created
   can speed up initialization.

```sql
CREATE SOURCE orders_pg WITH (
    connector = 'postgres-cdc',
    hostname = 'orders-replica.example.com',
    port = '5432',
    username = 'cdc_reader',
    password = 'replace_me',
    database.name = 'shop',
    publication.name = 'orders_pub',
    publication.create.enable = 'false',
    slot.name = 'rw_orders'
);

CREATE TABLE orders (*) FROM orders_pg TABLE 'public.orders';
```

On both primaries and standbys, RisingWave checks at table creation that a snapshot
can stay consistent with the change stream. The publication must include all rows
of the table and publish inserts, updates, and deletes. To consume only future
changes from a publication that filters rows or omits operations, use
`CREATE TABLE orders (*) WITH (snapshot = 'false') FROM orders_pg TABLE 'public.orders'`.

Backfill uses the replay LSN because received WAL can contain changes that are
still invisible to SQL queries. The difference between `pg_cdc_upstream_max_lsn`
and `pg_cdc_confirmed_flush_lsn` measures local logical slot lag in bytes. Monitor
physical replication lag separately on the primary, along with retained WAL on
both servers and slot conflicts on the standby.

On both primaries and standbys, RisingWave ignores Debezium heartbeats until
their offsets include a processed LSN (`lsn_proc`). A transaction ID alone does
not establish a resume position. On a standby, Debezium sends heartbeats without
running SQL, so the CDC user needs no `EXECUTE` privilege on `pg_logical_emit_message`.
On recovery, a standby reader can report a live replication connection while
it waits for the next transaction to locate the resume point. Slot feedback
remains disabled during that search.

If published tables are idle while other tables generate WAL, the slot may
retain WAL. Operators can optionally schedule
`SELECT pg_logical_emit_message(true, 'heartbeat', now()::text)`
on the primary in the published database. RisingWave needs no primary credentials.

After a promotion or replica replacement, verify the endpoint and the original
slot's validity and continuity before resuming. A new slot with the same name on
another replica does not guarantee continuity. If the slot was invalidated or the
required WAL is gone, recreate the source and backfill its tables.
