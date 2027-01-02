Changed:

- **Every configuration key is read from its environment variable (#2813)**: `QRDB_` and the key in upper case with underscores for the dots, such as `QRDB_RAFT_LEASE_READ`, overrides the configuration file for every key; until now a key without a default was ignored there. A value that does not parse is refused and the error names the variable, never the value. Look for `QRDB_` variables that had no effect before the upgrade.
- **All errors of a configuration are reported at once (#2813)**: loading returns one `InvalidConfigError` that lists each unknown key, each value that does not parse and each failed check, where it stopped at the first one before. `Config.Validate` returns the same type; find a single error in it with `errors.As`.
- **Breaking: a flag of `qrdbd start` is named after its configuration key (#2813)**: the key with dashes for dots and underscores, so `raft.data_dir` is `--raft-data-dir`. Every key has one flag, and the old names are refused as unknown flags. Change these in unit files, manifests and scripts:

  | Old flag | New flag |
  |---|---|
  | `--host` | `--server-host` |
  | `--listen` | `--raft-listen-address` |
  | `--raft-address` | `--raft-raft-address` |
  | `--data-dir` | `--raft-data-dir` |
  | `--deployment-id` | `--raft-deployment-id` |
  | `--sm` | `--raft-sm-type` |
  | `--sm-backend` | `--raft-sm-backend` |
  | `--sm-storage` | `--raft-sm-storage` |
  | `--discovery` | `--discovery-method` |
  | `--peers` | `--raft-peers` |
  | `--member-identities` | `--raft-member-identities` |
  | `--shard-id` | `--raft-shard-id` |
  | `--replica-id` | `--raft-replica-id` |
  | `--multicast-secret` | `--discovery-multicast-secret` |
  | `--multicast-group` | `--discovery-multicast-group` |
  | `--dns-domain` | `--discovery-dns-domain` |
  | `--dns-service` | `--discovery-dns-service` |
  | `--dns-proto` | `--discovery-dns-proto` |
  | `--discovery-endpoint` | `--discovery-token-endpoint` |
  | `--discovery-cluster-size` | `--discovery-token-cluster-size` |
  | `--discovery-insecure-http` | `--discovery-allow-insecure-token-http` |
  | `--cluster-min-peers` | `--discovery-min-peers` |
  | `--dynamic-membership` | `--discovery-dynamic-membership` |
  | `--replica-forwarding` | `--replica-forwarding-enabled` |
  | `--advertise-host` | `--server-advertise-host` |
  | `--admin-port` | `--server-admin-port` |
  | `--grpc-port` | `--server-grpc-port` |
  | `--quic-port` | `--server-quic-port` |
  | `--mysql-port` | `--server-mysql-port` |
  | `--pgsql-port` | `--server-pgsql-port` |
  | `--secure-memory-budget-mib` | `--server-secure-memory-budget-mib` |
  | `--max-in-mem-log-size` | `--raft-max-in-mem-log-size` |
  | `--max-total-in-mem-log-size` | `--raft-max-total-in-mem-log-size` |
  | `--snapshot-entries` | `--raft-snapshot-entries` |
  | `--compaction-overhead` | `--raft-compaction-overhead` |
  | `--join` | `--raft-join` |
  | `--lease-read` | `--raft-lease-read` |
  | `--check-quorum` | `--raft-check-quorum` |
  | `--log-format` | `--logging-format` |
  | `--log-level` | `--logging-level` |
  | `--enable-rest` | `--protocols-rest` |
  | `--enable-grpc` | `--protocols-grpc` |
  | `--enable-quic` | `--protocols-quic` |
  | `--enable-http3` | `--protocols-http3` |
  | `--enable-unix` | `--protocols-unix` |
  | `--enable-mcp` | `--protocols-mcp` |
  | `--enable-mysql` | `--protocols-mysql` |
  | `--enable-pgsql` | `--protocols-postgresql` |
  | `--cluster-trust-domain` | `--auth-cluster-trust-domain` |
  | `--sql-database` | `--sql-default-database` |
  | `--bootstrap-join-url` | `--bootstrap-join-http-url` |
  | `--allow-degraded-volume-boot` | `--storage-allow-degraded-volume-boot` |

  A list flag given twice holds the last value; separate the entries with commas. `--config`, `--debug-raft`, `--backup-dir`, `--backup-key-dir`, `--dek-key-dir` and the restore flags keep their names.
- **`qrdbd start --help` lists the settings of this node, `--help-all` the cluster settings too (#2813).**
- **`qrdbd start` without `--config` reads the `QRDB_` variables (#2813)**: until now they applied only with a file. Look for variables that had no effect before the upgrade.
- **`qrdbd start` checks flags as it checks the file (#2813)**: an empty `--server-host`, an unknown `--raft-sm-type` and every other value the file could not hold are refused before the node starts. `cluster_join.listen_host` takes `server.host` when it is not set, in the file as on the command line.
