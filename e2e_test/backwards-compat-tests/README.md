# Backwards Compatibility Tests

The backwards compatibility tests run in the following manner:
1. Prepare old-cluster artifacts
2. Configure the old-cluster.
3. Start the old-cluster.
4. Run DDL / DML / DQL.
5. Stop the old-cluster.
6. Prepare new-cluster artifacts.
7. Configure the new-cluster.
8. Start the new-cluster.
9. Verify results of step 4.

The old version is one of at most the two newest releases of the two newest release lines
at or below the version in `Cargo.toml`, picked by `VERSION_OFFSET` (1 to 4) in
`get_old_version` (`scripts/utils.sh`).

We currently cover the following:
1. Basic mv
2. Hash join with watermark / EOWC
3. Nexmark (on rw table not nexmark source)
4. EOWC over window numbering functions, and SESSION frames
5. TPC-H
6. Kafka Source
7. AsOf join
8. Hummock stale SST table ids after dropping one table from a mixed-table SST (2.8.0 <= old version < 2.8.4)
9. Decimal keys: vnode placement, point lookups, upserts, deletes and aggregation states
10. MySQL, PostgreSQL and SQL Server CDC: DML upstream while the cluster is down, read first by the new cluster, then more after the upgrade. MySQL and PostgreSQL also change the table schema before the shutdown, while down, and after the upgrade
