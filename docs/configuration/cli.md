# Configuration — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

Configuration is a **daemon** concern. `qrdbd` reads it; the `qrdb` client has
no verb that changes it, only `admin capabilities` to report what took effect.

## Loading — `qrdbd --config`

```bash
qrdbd start --config /etc/qrdb/qrdb.yaml
```

Four layers, in order:

1. built-in defaults,
2. the YAML file — **only fields present in it** override the defaults,
3. `QRDB_`-prefixed environment variables — any key, named by its path
   upper-cased with separators as underscores (`server.host` →
   `QRDB_SERVER_HOST`, `seal.shamir_total` → `QRDB_SEAL_SHAMIR_TOTAL`),
4. CLI flags **explicitly set** — a flag left at its own default does not
   overwrite what the layers below said.

The environment is read with or without a file. An empty variable counts as
not set.

The file is decoded **strictly**: a key that names no field in the schema —
misspelled, or left over from a renamed or removed setting — refuses the
file rather than loading with that key silently having no effect:

```
config: unknown key "storage.cach_size" in /etc/qrdb/qrdb.yaml:14
```

Every error is reported at once: the unknown keys, each variable whose value
does not parse and each failed check, one to a line.

## Flags

Every configuration key has one flag, named after the key with dots and
underscores as dashes: `raft.data_dir` is `--raft-data-dir`. The flag, the
variable, the type and the default of every key are in
[All Keys](../12-configuration.md#all-keys), generated from the same
declaration the flags are. A list of strings is separated by commas; any other
list or map is written as YAML. A flag given twice holds the last value.

`qrdbd start --help` lists the flags of the keys a node sets for itself;
`--help-all` adds those that every node of a cluster sets to the same value.

These flags are input of `start` itself and have no key:

| Flag | Meaning |
|---|---|
| `--config` | the YAML file |
| `--debug-raft` | forces `logging.level: debug` |
| `--backup-dir` | directory of the backups ([../backup-restore/cli.md](../backup-restore/cli.md)) |
| `--backup-key-dir`, `--dek-key-dir` | key directories ([../key-wrapping/cli.md](../key-wrapping/cli.md)) |
| `--restore-backup-id`, `--restore-decryption-key-file`, `--allow-plaintext-restore` | restore at start ([../backup-restore/cli.md](../backup-restore/cli.md)) |
| `--help-all` | the help with the flags of every key |

`qrdbd` exits `0` on success and `1` on any error, which it prints to stderr;
a configuration that fails to load or validate is one such error.

`buildHostConfig` (`cmd/qrdbd/start.go`) sets only `MTLSConfig` on the
go-quicraft `TransportConfig` it builds for the Raft host transport; every
other field — stream pool sizing, snapshot receive rate/memory, connection
caps, and the inbound message-receive budget — is left at go-quicraft's own
default and has no `qrdbd` flag or YAML key. The receive budget defaults to
`MessageReceiveBudgetFrames` (default 4) maximum-size frame charges, 512 MiB at
the defaults. An operator
needing a different value must set `TransportConfig.MessageReceiveBudgetFrames`
or `TransportConfig.MaxMessageReceiveMemory` directly in a composing layer
that builds the `HostConfig` itself (e.g. go-quicbaas); go-qrdb does not
surface it.

Feature-specific flags are documented in their own folders: `--mode`
([../run-modes/cli.md](../run-modes/cli.md)), `--protocols-mysql` /
`--protocols-postgresql` / `--sql-default-database` ([../sql/cli.md](../sql/cli.md)),
`--discovery-dynamic-membership` / `--discovery-min-peers`
([../clustering/cli.md](../clustering/cli.md)),
`--replica-forwarding-enabled` / `--replica-forwarding-timeout`
([../replica-forwarding/cli.md](../replica-forwarding/cli.md)). The Shamir
`--shares` / `--threshold` are `qrdb init` flags, not `qrdbd` ones
([../firstboot/cli.md](../firstboot/cli.md)).

## Raft flags

Every `qrdbd start` flag that configures the Raft layer, with the `raft.*` key
and environment variable that set the same value. Every `raft.*` key takes
`QRDB_RAFT_<KEY>` (`raft.lease_read` → `QRDB_RAFT_LEASE_READ`); like any
environment override it is read with or without `--config`. [user.md](user.md#raft-settings)
has an example `raft:` section.

Two defaults depend on whether `--config` is given. Without it, `--raft-listen-address` is
`0.0.0.0:63001` and `--raft-peers` is empty. With it, an unset `raft.listen_address`
binds `raft.raft_address`, and `raft.peers` defaults to `1=127.0.0.1:63001`.
Both forms describe a single-node cluster.

| Flag | YAML key / env var | Type | Default | Validation | Effect |
|---|---|---|---|---|---|
| `--raft-data-dir` | `raft.data_dir` / `QRDB_RAFT_DATA_DIR` | string | `./data` | must not be empty | Base directory for Raft state: the WAL in `wal/`, host metadata in `nodehost/`. With `--discovery-method` other than `static` and no `--config`, an unset value becomes `./data/<replica-id>`. |
| `--raft-deployment-id` | `raft.deployment_id` / `QRDB_RAFT_DEPLOYMENT_ID` | uint64 | `1` | none | Isolates Raft clusters on the same network. Set the same value on every node of a cluster. |
| `--raft-shard-id` | `raft.shard_id` / `QRDB_RAFT_SHARD_ID` | uint64 | `1` (`shard.ShardKV`) | raft mode: greater than 0 and below 1000 (`shard.UserMin`) | ID of the node's own Raft group, the system shard. IDs from 1000 up are issued to databases. Leave it at 1. |
| `--raft-replica-id` | `raft.replica_id` / `QRDB_RAFT_REPLICA_ID` | uint64 | `1` | raft mode: greater than 0 | This node's replica ID in the shard; unique per node. With `--discovery-method` other than `static` and no `--config`, an unset value is generated at random. |
| `--raft-raft-address` | `raft.raft_address` / `QRDB_RAFT_RAFT_ADDRESS` | `host:port` | `127.0.0.1:63001` | raft mode: must not be empty | Address peers dial for Raft traffic (QUIC over UDP). Its host is the default `server.advertise_host`. |
| `--raft-listen-address` | `raft.listen_address` / `QRDB_RAFT_LISTEN_ADDRESS` | `host:port` | flag: `0.0.0.0:63001`; YAML: empty, meaning `raft.raft_address` | none | Bind address of the Raft transport. |
| `--raft-peers` | `raft.peers` / `QRDB_RAFT_PEERS` | comma-separated string | flag: empty; YAML: `1=127.0.0.1:63001` | each entry `replicaID=host:port`, else `PeerParseError` at start; standalone mode: at most one entry | Initial voting membership. None or one entry is a single-node cluster. |
| `--raft-member-identities` | `raft.member_identities` / `QRDB_RAFT_MEMBER_IDENTITIES` | same shapes as `--raft-peers` | empty | each entry `replicaID=spki:<hex>`; required on a multi-node replica | Raft identities of the other replicas ([../clustering/user.md](../clustering/user.md)). Ignored on a single-node cluster. |
| `--raft-join` | `raft.join` / `QRDB_RAFT_JOIN` | bool | `false` | refused in standalone mode | Join an existing cluster rather than form a new one. |
| `--raft-snapshot-entries` | `raft.snapshot_entries` / `QRDB_RAFT_SNAPSHOT_ENTRIES` | uint64 | `0`, which go-quicraft replaces with its default, 100000 | go-quicraft refuses the shard at start unless the effective value exceeds the effective `compaction_overhead` | Applied entries between automatic snapshots. `0` does **not** turn snapshots off; `18446744073709551615` (go-quicraft's `SnapshotsDisabled`) does, except the ones a set `--raft-max-in-mem-log-size` starts. |
| `--raft-compaction-overhead` | `raft.compaction_overhead` / `QRDB_RAFT_COMPACTION_OVERHEAD` | uint64 | `0`, meaning 5000 | none | Log entries kept after a snapshot so a lagging follower can catch up from the log. |
| `--raft-max-in-mem-log-size` | `raft.max_in_mem_log_size` / `QRDB_RAFT_MAX_IN_MEM_LOG_SIZE` | uint64, bytes | `0`, no limit | none | In-memory Raft log size per shard above which proposals are rate-limited, counting the entries the log store keeps in memory. A shard whose stored log reaches half of it takes a snapshot. |
| `--raft-max-total-in-mem-log-size` | `raft.max_total_in_mem_log_size` / `QRDB_RAFT_MAX_TOTAL_IN_MEM_LOG_SIZE` | uint64, bytes | `0`, no limit | none | In-memory Raft log size summed over every shard on the host; above it new proposals fail with `ErrSystemBusy`. |
| `--raft-sm-type` | `raft.sm_type` / `QRDB_RAFT_SM_TYPE` | string | `pebble` | `pebble`, `mvcc`, `memory`, `standard`, `concurrent`, `fast`, `disk`, `highperf`; `regular` passes validation and is refused at start | State machine type ([what differs](../run-modes/architecture.md#raft--single--or-multi-node)). |
| `--raft-sm-backend` | `raft.sm_backend` / `QRDB_RAFT_SM_BACKEND` | string | empty: `sm_type` is used as is | `standard`, `concurrent`, `fast`, `disk` | Backend variant when `sm_type` names a logical engine. |
| `--raft-sm-storage` | `raft.sm_storage` / `QRDB_RAFT_SM_STORAGE` | string | empty, meaning `pebble` | `pebble`, `file`, `memory`; `objstore` is refused; a value other than `pebble` needs `sm_type` or `sm_backend` `disk` or `fast` | Storage under the storage-generic state machines. Keep it the same on every replica of a shard. |
| `--raft-lease-read` | `raft.lease_read` / `QRDB_RAFT_LEASE_READ` | bool | `true` | needs `check_quorum` on; go-quicraft refuses the shard at start otherwise (`LeaseReadRequiresCheckQuorumError`) | The leader answers linearizable reads from its leadership lease, with no heartbeat round. When that is linearizable: [../key-value/engineering.md](../key-value/engineering.md#consistency-levels--pkgconsistency); what each replica needs: [../deployment/user.md](../deployment/user.md#keep-replica-clocks-disciplined). |
| `--raft-check-quorum` | `raft.check_quorum` / `QRDB_RAFT_CHECK_QUORUM` | bool | `true` | turning it off also needs `lease_read` off | The leader steps down when it cannot reach a quorum within an election timeout. go-quicraft calls turning it off unsafe in production. |
| `--debug-raft` | none | bool | `false` | none | Raises the log level to `debug`, which includes Raft protocol logging. |

A value from the file, the environment or a flag is checked when the
configuration is loaded and refused with a `ValidationError` naming the key.
The checks go-quicraft makes come later, when the shard starts.

No flag or key sets election or heartbeat timing (`ElectionRTT`,
`HeartbeatRTT`, `RTTMillisecond`) or pre-vote. A networked node runs
go-quicraft's defaults. A single-node daemon has no Raft transport and uses a
shorter tuning instead (`cluster.ApplyTransportlessHostTuning`).

## Environment variables

| Variable | Equivalent |
|---|---|
| `QRDB_BARRIER_STRATEGY` | `--barrier-strategy` |
| `QRDB_PASSPHRASE` | `--passphrase` |
| `QRDB_SHARES` | `--shares` |
| `QRDB_THRESHOLD` | `--threshold` |
| `QRDB_HOSTNAME` | `--hostname` |
| `QRDB_SANS` | `--sans` |
| `QRDB_SEAL_SHARE_TTL` | `seal.share_ttl` |
| `QRDB_SERVER_HOST` | `server.host` |
| `QRDB_SERVER_SECURE_MEMORY_BUDGET_MIB` | `server.secure_memory_budget_mib` |
| `QRDB_BOOTSTRAP_NOISE_HOST` | `bootstrap.noise_host` |

The rows from `QRDB_SEAL_SHARE_TTL` on are examples of the general rule, not a
closed list: **any** config key can be overridden by
`QRDB_<PATH_UPPER_CASED>`. The rows above it are different — they are inputs of
`qrdb init` that do not go through the config file.

One variable is neither: `QRDB_SECURE_ALLOW_PROCESS_INSPECTION` has no config
key or flag at all, by design. `start` reads it from the environment to leave
the process readable by a debugger, and logs a warning when it does — see
[../deployment/user.md](../deployment/user.md#attaching-a-debugger).

## Bind host

`server.host` is the bind host for **every** API listener: REST (and the HTTP/3
listener that shares its port), gRPC, native QUIC, MCP, MySQL and PostgreSQL.
Setting it to a specific address is a containment decision and it applies to all
of them; the HTTP/3 listener binds the host the REST listener actually got, and
the daemon refuses to start if the two ever land on different bind hosts rather
than serving the same handler on a wider surface than was asked for.

```bash
# every listener on loopback only
qrdbd start --config /etc/qrdb/qrdb.yaml --server-host 127.0.0.1
```

`server.host` is a **bind** host. The address peers and clients dial is
`server.advertise_host` (`--server-advertise-host`), which also supplies the admin URL
this node publishes for itself in the leader-forward peer registry; it defaults
to the host portion of `--raft-raft-address`.

The Noise enrollment listener follows `server.host` unless
`bootstrap.noise_host` says otherwise.

## Secure memory budget

`server.secure_memory_budget_mib` (`--server-secure-memory-budget-mib`) bounds the
process-wide locked-memory (mlock) budget that protected allocations going
through `pkg/secure` admit against: every `secure.Buffer` allocation and every
`secure.Secret.Open` — cluster DEKs, credentials, PINs. It is installed once,
by the `start` subcommand only, before anything else in the process can
allocate protected memory; `status`, `peers` and `version` never touch it.

```bash
qrdbd start --config /etc/qrdb/qrdb.yaml --server-secure-memory-budget-mib 128
```

**Unset (`0`, the default): derived from the host.** `start` reads the
process's `RLIMIT_MEMLOCK` and installs the smaller of 64 MiB and the limit
less 2 MiB of headroom, rounded down to whole pages. The headroom is for the
locked memory outside the budget, listed below. A limit that is unlimited, or
not enforced because the process holds `CAP_IPC_LOCK`, gets the full 64 MiB.
A stock 8 MiB container limit gets 6 MiB. A limit that leaves less than 1 MiB
after the headroom — the 64 KiB default of some older hosts, for example —
fails `start` closed with a `SecureMemoryBudgetError` wrapping
`SecureMemoryLimitTooSmallError`, which names the limit and how to raise it. A
limit that cannot be read at all fails closed the same way, wrapping
`enclave.ErrLimitDiscoveryFailed`. Every successful start logs the installed
figure as `secure memory budget installed`, with `budget_bytes`, `source`
(`configured`, `default` or `derived from RLIMIT_MEMLOCK`),
`rlimit_memlock_source` and `rlimit_memlock_bytes`.

**Set (a positive value): used as given.** A budget above a binding
`RLIMIT_MEMLOCK` fails `start` closed with a `SecureMemoryBudgetError` that
wraps `enclave.ErrBudgetExceedsRLimit`, names both figures, and says how to
raise the limit (`ulimit -l`, `LimitMEMLOCK=` in the systemd unit, or
`--ulimit memlock=-1:-1` and `--cap-add IPC_LOCK` for a container). See
[../deployment/](../deployment/) for shipping those caps.

A negative value, or one large enough to overflow converting MiB to bytes, is
refused when the configuration is loaded, wherever it was set, with a
`ValidationError` naming `server.secure_memory_budget_mib`. It never reaches the
allocator.

### Locked memory outside the budget

The budget is not a ceiling on every page this process locks. All of the
following lock pages against the same `RLIMIT_MEMLOCK` without being admitted
against the budget, which is why a derived budget leaves headroom:

- **Sealing a `secure.Secret`.** go-enclave has no budgeted seal
  path; the per-seal key and the process Sealer's own keys are locked outside
  the allocator.
- **Shamir quorum shares** (`StorageBarrier.SubmitHolderShare`, which wraps
  each admitted share with `shamir.NewProtectedShare` and reconstructs with
  `CombineProtected`) go through go-quicraft's `pkg/crypto/shamir`, which
  builds its enclaves with go-enclave's unbudgeted constructors; go-quicraft
  exposes no allocator-aware variant. A share is allocated only after its
  holder has been authenticated, so an unauthenticated caller cannot lock
  pages this way. Each share is one page-rounded enclave:
  - a round holds at most `threshold - 1` shares before it completes, and one
    round may be open per (domain, operation) per barrier;
  - a completed or failed round destroys its shares at once;
  - an expired round's shares are released when the round is next touched,
    not by a timer, so they can outlive the TTL on an idle node.

## Confirming what took effect

```bash
qrdb admin capabilities --output json
```

This reports the **sealed** profile — build tags ∩ run mode ∩ config — plus the
`mode`. It is more reliable than reading the file back, because it is what the
running server actually resolved.

## Default ports

Protocols, defaults and who must reach each listener:
[Network ports](../clustering/user.md#network-ports). The fields and flags that
move them:

| Service | Port | Field | Flag |
|---|---|---|---|
| Raft | 63001 | `raft.listen_address` / `raft.raft_address` | `--raft-listen-address` / `--raft-raft-address` |
| REST/admin | 63002 | `server.admin_port` | `--server-admin-port` |
| gRPC | 63003 | `server.grpc_port` | `--server-grpc-port` |
| Native QUIC | 63004 | `server.quic_port` | `--server-quic-port` |
| MCP | 63005 | `mcp.port` | `--mcp-port` |
| Noise trust anchor | 63006 | `bootstrap.noise_port` | `--bootstrap-noise-port` |
| CSR join | 63007 | `cluster_join.listen_port` | `--cluster-join-listen-port` |
| MySQL | 3306 | `server.mysql_port` | `--server-mysql-port` |
| PostgreSQL | 5432 | `server.pgsql_port` | `--server-pgsql-port` |
| etcd | none; `qrdb database create --etcd` uses `localhost:2379` | `databases[].etcd.listen_addr` | — |

## The full reference

Every section, every field, every default, plus worked example configurations:
[12-configuration.md](../12-configuration.md).

## Parity

No `qrdb` verb changes configuration. `qrdbd`'s flags are exercised by the
daemon's own tests.
