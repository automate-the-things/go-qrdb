# Configuration Reference

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-10-22
> Companion reference for the YAML keys; the code (`pkg/config`) wins on any disagreement.

QRDB reads its configuration at start from the YAML file named by `--config`,
from environment variables and from flags. A flag overrides a variable, a
variable overrides the file, and a key that none of them names keeps its
default from `DefaultConfig()`. [All Keys](#all-keys) lists the flag and the
variable of every key.

```bash
qrdbd start --config /etc/qrdb/qrdb.yaml
```

---

## Complete Default Configuration

The following YAML shows the core fields with their default values, as set by
`config.DefaultConfig()`; it is valid as-is for a single-node deployment. Each
section below lists its full set of keys.

```yaml
# =============================================================================
# QRDB Configuration Reference - All Defaults
# =============================================================================

# Run mode: "standalone" (no raft — standard database operations plus the
# always-on security core) or "raft" (single- or multi-node consensus, the
# full feature set). Empty means "raft".
# Under "standalone", raft.join or a multi-member raft.peers list is a
# validation error whose text names the remedy: "requires mode: raft".
# mvcc / watch / lease are served, and their enabled toggles valid, in both
# modes. See docs/run-modes.md for the three-gate
# feature model (build tag > run mode > config).
mode: ""

server:
  admin_port: 63002
  grpc_port: 63003
  quic_port: 63004
  mysql_port: 3306
  pgsql_port: 5432
  host: "0.0.0.0"

protocols:
  rest: true
  grpc: true
  quic: false
  http3: true
  unix: false
  mcp: false
  mysql: false
  postgresql: false

unix:
  socket_path: "/var/run/qrdbd/qrdbd.sock"

mcp:
  port: 63005
  endpoint: "/mcp"

raft:
  data_dir: "./data"
  deployment_id: 1
  shard_id: 1
  replica_id: 1
  raft_address: "127.0.0.1:63001"
  listen_address: ""
  peers: "1=127.0.0.1:63001"
  join: false
  snapshot_entries: 0
  compaction_overhead: 0
  max_in_mem_log_size: 0
  max_total_in_mem_log_size: 0
  sm_type: "pebble"
  # sm_storage: storage backend for the storage-generic state machines
  # (sm_type disk/fast): pebble (default), file, memory. Objstore is a
  # snapshot/backup tier and is refused as the hot apply path.
  # sm_storage: "pebble"

storage:
  backend: "pebble"
  cache_size: 0
  wal_dir: ""
  max_open_files: 0

tls:
  enabled: true
  ca_file: ""
  cert_file: ""
  key_file: ""
  # Leaving ca_file/cert_file/key_file empty auto-resolves TLS material
  # (generate for single-node, or enroll into an existing cluster); there is
  # no separate "auto_tls" toggle. See the "tls" section below.

logging:
  level: "info"
  format: "text"

discovery:
  method: "static"          # default: single-node; no network auto-join
  multicast_secret: ""      # no default PSK — required when method is "multicast"; min 16 bytes
  dns_domain: ""
  # token discovery (method: "token")
  token_endpoint: ""
  token: ""
  token_cluster_size: 0

mvcc:
  # enabled: narrows the feature in either mode. Omitted (null) means enabled.
  # enabled: true

watch:
  # enabled: same semantics as mvcc.enabled.
  # enabled: true
  buffer_size: 1024
  max_watchers: 0

lease:
  # enabled: same semantics as mvcc.enabled.
  # enabled: true
  min_ttl: 5
  max_ttl: 0
  check_interval: 1
  checkpoint_interval: 5m
  failover_grace: 5s

index:
  max_indexes: 0

timeseries:
  default_retention: 0
  max_metrics: 0

auth:
  enabled: true
  admin_username: "admin"
  default_tenant: "system"
  cert_ttl: "8760h"
  perm_cache_ttl: 30
  # The window during which a REVOKED certificate still authenticates.
  revocation_cache_ttl: "30s"
  separation_of_duties: false
  # How often the leader deletes pending users past their TTL; "off" disables.
  pending_user_sweep_interval: "1m"
  # What to do when a GATING audit record cannot be written -- the
  # authorization decision AND the Security Officer's PIN verification, on this
  # one setting. "fail-closed" (default) refuses the request; "fail-open"
  # permits it and counts the gap. See the note below before changing it.
  audit_failure_policy: "fail-closed"
  # Whether EVERY certificate login must present an enrolled key ("required",
  # the default) or only accounts that enrolled one ("enrolled"). Under
  # "required" a node whose bootstrap admin has no certificate binding
  # still boots, but serves ONLY the ceremony status and admin-credential
  # endpoints ("awaiting admin credential") until one binds.
  mtls_binding_policy: "required"
  # How long an invitation (users:invite) stays redeemable. Positive, at
  # most 7 days -- a token redeemable longer than that is a standing
  # credential, not an invitation.
  invitation_ttl: "24h"
  # Node default account registration mode: "invite_only" (default) or
  # "open" (an unauthenticated caller may create their own account with
  # `qrdb register`). A tenant may set its own; the system tenant is always
  # invite_only.
  registration_mode: "invite_only"
  # Refuse any invitation not pinned to the invited user's key. Off by
  # default; compliance profiles that must never issue a bearer-only token
  # turn it on.
  invitation_require_key_pin: false
  # Token-bucket throttles for invitation redemption -- the one verb any
  # caller may invoke with no credential. Zero fields take the defaults
  # (0.1/s burst 5 per source, 1/s burst 30 per tenant).
  invitation_redeem_limit:
    per_source:
      rate_per_second: 0.1
      burst: 5
    per_tenant:
      rate_per_second: 1
      burst: 30

seal:
  # auth.enabled (above) defaults to true and REQUIRES seal.enabled:
  # true too -- an auth-enabled, seal-disabled node is refused at config
  # validation with a typed error. The bootstrap admin's
  # certificate binding depends on `qrdb init` being able to bring the
  # system barrier up at all, which does not exist when the seal is off.
  # A deployment that does not want encryption runs strategy "none" below
  # rather than omitting this section; see barrier-seal/user.md.
  enabled: true
  strategy: "none"

cors:
  allowed_origins: ["*"]
  allowed_headers: ["Authorization", "Content-Type"]
  max_age: 3600

transport:
  max_message_bytes: 4194304    # 4 MiB; applied pre-auth, identically on every transport
  max_conns_per_peer: 256       # REST, gRPC, MCP, and native+HTTP/3 QUIC listeners
  max_streams_per_conn: 128     # native QUIC transport only
  client_rate_limit:            # pre-auth requests per client address; unset = no limit
    rate_per_second: 0
    burst: 0
    trusted_proxies: []

import_session:
  max_session_bytes: 67108864    # 64 MiB total staged per session
  max_chunks_per_session: 16384
  max_sessions_per_tenant: 16
  session_ttl_seconds: 3600

observability:
  slow_sync_threshold: 1s        # slow-sync WARN threshold, in (0, 1m]; observation only
```

---

## Configuration Sections

### server

Configures the QRDB server's network listeners.

| Field        | Type   | Default   | Required | CLI Flag       | Description                             |
|--------------|--------|-----------|----------|----------------|-----------------------------------------|
| `admin_port` | int    | `63002`   | yes      | `--server-admin-port` | Port for the REST/admin server: HTTPS on TCP and HTTP/3 on UDP, both on this number |
| `grpc_port`  | int    | `63003`   | no       | `--server-grpc-port`  | TCP port for the gRPC data-plane service |
| `quic_port`  | int    | `63004`   | no       | `--server-quic-port`  | UDP port for the native QUIC transport  |
| `mysql_port` | int    | `3306`    | no       | `--server-mysql-port` | Port for the MySQL wire protocol server |
| `pgsql_port` | int    | `5432`    | no       | `--server-pgsql-port` | Port for the PostgreSQL wire protocol server |
| `host`       | string | `0.0.0.0` | yes      | `--server-host`       | Bind host for every API listener        |
| `advertise_host` | string | host of `raft.raft_address` | no | `--server-advertise-host` | Host peers and clients dial to reach this node |
| `secure_memory_budget_mib` | int | `0` (derived from `RLIMIT_MEMLOCK`) | no | `--server-secure-memory-budget-mib` | Locked-memory budget for secure buffers, in MiB |
| `grpc_web.enabled` | bool | `false` | no | `--server-grpc-web-enabled` | Serve gRPC-Web under `/grpc-web/` on the admin server; requires `protocols.grpc` |
| `grpc_web.allowed_origins` | []string | `[]` | no | `--server-grpc-web-allowed-origins` | Browser origins CORS admits for gRPC-Web (`https://app.example.com`, or `"*"`); empty admits no cross-origin call |
| `grpc_web.allow_credentials` | bool | `false` | no | `--server-grpc-web-allow-credentials` | Let a cross-origin gRPC-Web call carry credentials; not with `"*"` |

**Validation rules:**

- `admin_port` must be between 1 and 65535 (inclusive).
- `grpc_port`, `quic_port`, `mysql_port` and `pgsql_port` must be between 0 and 65535 (inclusive).
- `host` must not be empty.
- `secure_memory_budget_mib` must not be negative.

**Notes:**

- The `admin_port` serves both the REST API and operational endpoints (`/status`, `/health`, `/metrics`, `/peers`, `/drain`).
- When using non-static discovery methods (multicast, dns) without a config file, the server auto-selects free ports for `admin_port` and `grpc_port`, and for `quic_port` when QUIC is enabled.
- `host` binds **every** API listener: REST, the HTTP/3 (QUIC) listener that
  shares the REST port, gRPC, the native QUIC transport, MCP, MySQL and
  PostgreSQL. Settable by `server.host`, `QRDB_SERVER_HOST` or `--server-host` under
  the documented precedence. The HTTP/3 listener takes the host the REST
  listener actually bound; if the two ever land on different bind hosts the
  daemon returns `*rest.ListenerHostMismatchError` from start rather than
  serving the same handler on a wider surface than was asked for.
- `host` is a **bind** host and is commonly a wildcard no peer can dial;
  `advertise_host` is what this node publishes — into the cluster API-endpoint
  registry and as its own admin URL in the leader-forwarding peer registry.
  A node whose advertise host resolves to a wildcard publishes nothing rather
  than an unreachable address.

---

### bootstrap

Configures TLS bootstrap for cluster enrollment: how a joining node obtains the
cluster CA, and where a member serves it from (every admitted, unsealed member
does, not only the node that generated the CA). Joining has two
independent halves — fetching the trust anchor (`noise_key`..`addr` below) and
submitting a CSR to an admitted member for signing (`join_addr`..`join_token_env`)
— both required for a join through enrollment to succeed; see
[docs/clustering/user.md](clustering/user.md#adding-a-node-member-side-csr-join).

| Field | Type | Default | CLI Flag | Description |
|---|---|---|---|---|
| `noise_key`   | string | `""` | `--bootstrap-noise-key`  | Hex Curve25519 public key of the Noise server named by `noise_addr` |
| `p256_key`    | string | `""` | `--bootstrap-p256-key`   | Hex uncompressed P-256 public key (65 bytes) of the same server's FIPS-approved P-256 suite |
| `noise_addr`  | string | `""` | `--bootstrap-noise-addr` | `host:port` of the bootstrap server to fetch from, over either suite |
| `noise_port`  | int    | `63006` | `--bootstrap-noise-port` | TCP port of the trust-anchor listener (Noise NK and P-256) every admitted, unsealed member runs when qrdbd manages TLS, never with `--tls-*-file` (see [Network ports](clustering/user.md#network-ports)) |
| `noise_host`  | string | `server.host` | `--bootstrap-noise-host` | Bind host for this node's trust-anchor listener |
| `spki_pin`    | string | `""` | `--bootstrap-spki-pin`   | Hex SHA-256 SPKI pin of the bootstrap server's TLS certificate |
| `dane_dns`    | string | `""` | `--bootstrap-dane-dns`   | DNS server for DANE TLSA lookup |
| `dane_dot`    | bool   | `false` | `--bootstrap-dane-dot`  | Use DNS-over-TLS for DANE lookups |
| `direct_url`  | string | `""` | `--bootstrap-direct-url` | Full HTTPS URL for direct CA bundle download |
| `addr`        | string | `""` | `--bootstrap-addr`       | `host:port` of the first node's admin server |
| `join_addr`       | string | `""` | `--bootstrap-join-addr`       | `host:port` of an admitted member's join listener (member-side CSR join, Noise_NK or P-256) |
| `join_key`        | string | `""` | `--bootstrap-join-key`        | Hex Curve25519 public key of that join listener (Noise_NK) |
| `join_p256_key`   | string | `""` | `--bootstrap-join-p256-key`   | Hex uncompressed P-256 public key (65 bytes) of that join listener (P-256 suite) |
| `join_http_url`   | string | `""` | `--bootstrap-join-http-url`        | Base admin HTTPS URL of an admitted member, for the SPKI/Direct join transport |
| `join_token_file` | string | `""` | `--bootstrap-join-token-file` | Path to a file holding the join-admission secret |
| `join_token_env`  | string | `""` | `--bootstrap-join-token-env`  | Name of an environment variable holding the join-admission secret |
| `join_approval_poll_interval` | duration | `0` (15s) | `--bootstrap-join-approval-poll-interval` | How often a tokenless CSR is re-presented while it waits in the signing member's approval queue |

**Notes:**

- `noise_host` is a bind host in the same sense as `server.host`, and defaults
  to it. The enrollment listener is the one socket a joining node reaches before
  it holds any credential, so containing a node to an interface contains
  enrollment too; give it a different address only when enrollment should be
  reachable somewhere the APIs are not.
- When neither `bootstrap.addr` nor `direct_url` is set, the bootstrap server
  URL is derived from the first static peer (or `discovery.dns_domain`) plus
  `server.admin_port`. If that port is unset the derivation **fails with
  `*clusterenroll.MissingAdminPortError`** rather than completing the URL with a
  guessed port.
- `join_token_file` and `join_token_env` are mutually exclusive (a typed
  `*ValidationError`); the join-admission secret is never configured inline in
  YAML. A join with neither sends a tokenless CSR, which waits in the signing
  member's approval queue. `join_http_url` must use `https://`.
- `join_addr` requires `join_key` or `join_p256_key`, and each of those
  requires `join_addr`; `p256_key` requires `noise_addr`. Both P-256 keys are
  validated as 65-byte uncompressed P-256 points. `join_http_url` needs none of
  them. Both transports may be configured together — the join listener is
  preferred when both are set.
- With both a Noise and a P-256 key for the same listener, the node uses
  Noise_NK where its runtime allows it and P-256 in FIPS 140-3 mode. With only
  a Noise key, a node in FIPS 140-3 mode is refused before it dials; see
  [docs/seal/fips140-mode.md](seal/fips140-mode.md).

---

### cluster_join

Configures this node to sign CSRs for joining nodes as an admitted,
unsealed member (the signing side of member-side CSR join; see `bootstrap`
above for the joining side).

| Field | Type | Default | CLI Flag | Description |
|---|---|---|---|---|
| `enabled`     | bool   | `false` | `--cluster-join-enabled`      | Run the Noise_NK join listener and register the SPKI/Direct `/v1/enroll/join` route |
| `listen_host` | string | `""` | `--cluster-join-listen-host` | Bind host for the Noise_NK join listener; empty means `server.host` |
| `listen_port` | int    | `63007` | `--cluster-join-listen-port`  | TCP port for the Noise_NK join listener |

`enabled: true` requires `seal.enabled: true`.

**Notes:**

- There is no admission-token field: a signing member checks presented join
  tokens against the single-use, identity-bound tokens an admin mints into the
  replicated store (`clusterenroll.MintJoinToken` / `ConsumeJoinToken`).
- The SPKI/Direct route needs no listener of its own: it is registered on the
  node's existing admin HTTPS listener, reachable only once the barrier is
  unsealed — the cluster CA (Key A) this node signs with is not available
  before that.

---

### protocols

Controls which API protocols are enabled.

| Field  | Type | Default | CLI Flag        | Description                     |
|--------|------|---------|-----------------|---------------------------------|
| `rest` | bool | `true`  | `--protocols-rest` | Enable the HTTP/REST admin and KV API |
| `grpc` | bool | `true`  | `--protocols-grpc` | Enable the gRPC KV service      |
| `quic` | bool | `false` | `--protocols-quic` | Enable the native QUIC transport |
| `http3` | bool | `true` | `--protocols-http3` | Serve REST over HTTP/3 on the REST port (UDP) and advertise it with `Alt-Svc`. `false` makes the REST port TCP only: no UDP listener and no `Alt-Svc` header. WebTransport is served over HTTP/3 and needs it. Env override: `QRDB_PROTOCOLS_HTTP3` |
| `unix` | bool | `false` | `--protocols-unix` | Enable the gRPC-over-Unix-socket service |
| `mcp`  | bool | `false` | `--protocols-mcp`  | Enable the Model Context Protocol service |
| `mysql` | bool | `false` | `--protocols-mysql` | Enable the MySQL wire protocol server; requires build tag `qrdb_mysql` |
| `postgresql` | bool | `false` | `--protocols-postgresql` | Enable the PostgreSQL wire protocol server; requires build tag `qrdb_pgsql` |

**Notes:**

- At least one protocol should be enabled for client access.
- Disabling both protocols still allows the Raft consensus layer to operate, but the node will not accept client requests.

---

### unix

The gRPC-over-Unix-socket service (`protocols.unix`).

| Field | Type | Default | CLI Flag | Description |
|---|---|---|---|---|
| `socket_path` | string | `/var/run/qrdbd/qrdbd.sock` | `--unix-socket-path` | Path of the socket |
| `peer_credentials` | list | none | `--unix-peer-credentials` | Maps the connecting process's kernel-reported uid or gid (`SO_PEERCRED`, Linux only) to a go-qrdb account |
| `peer_credentials[].uid` | uint32 | — | — | The uid to match. Set exactly one of `uid` and `gid` |
| `peer_credentials[].gid` | uint32 | — | — | The primary gid to match |
| `peer_credentials[].tenant` | string | `""` | — | The account's tenant |
| `peer_credentials[].user` | string | — | — | The account's username. Required |

```yaml
unix:
  socket_path: /var/run/qrdbd/qrdbd.sock
  peer_credentials:
    - uid: 1000
      tenant: acme
      user: deploy
    - gid: 2000
      tenant: acme
      user: ops
```

**Notes:**

- A mapping names an account, never a role. The account's roles decide what
  the caller may do, through the same RBAC as every other identity. A mapping
  whose account does not exist, or was deleted, is refused
  (`peer_credential_account_missing`, `UNAUTHENTICATED`), so no policy, an
  ABAC `subject.authenticated` allow included, can admit it. While the mapped
  tenant's IAM is sealed the account cannot be checked, so the peer is refused
  with the retryable sealed answer (`UNAVAILABLE`, 503), never admitted to the
  sealed-window barrier status or unseal surface.
- An unmapped peer is refused (`peer_credential_unmapped`, `UNAUTHENTICATED`).
  With no `peer_credentials` no peer-credential authenticator is installed.
- The authenticator is last in the authentication chain, so a client
  certificate or a consumer authenticator presented on the socket still
  decides the request first.
- A `uid` match wins over a `gid` match. A uid or gid may appear in only one
  mapping. The list is validated even while `protocols.unix` is off.
- The account's `auth_methods`, when set, must include `peercred`.

---

### raft

Configures the QuicRaft consensus layer.

| Field                       | Type   | Default             | Required | CLI Flag                        | Description                                                  |
|-----------------------------|--------|---------------------|----------|---------------------------------|--------------------------------------------------------------|
| `data_dir`                  | string | `./data`            | yes      | `--raft-data-dir`               | Base directory for Raft data files (WAL, snapshots, metadata) |
| `deployment_id`             | uint64 | `1`                 | no       | `--raft-deployment-id`               | Isolates Raft clusters on the same network                   |
| `shard_id`                  | uint64 | `1`                 | yes      | `--raft-shard-id`               | Raft shard (group) identifier                                |
| `replica_id`                | uint64 | `1`                 | yes      | `--raft-replica-id`             | This node's replica identifier within the shard              |
| `raft_address`              | string | `127.0.0.1:63001`   | yes      | `--raft-raft-address`           | Advertised address for Raft peer communication               |
| `listen_address`            | string | `""`                | no       | `--raft-listen-address`                      | Bind address for Raft peer communication                     |
| `peers`                     | string | `1=127.0.0.1:63001` | no       | `--raft-peers`                       | Comma-separated initial cluster members                      |
| `member_identities`         | string | `""`                | multi-node | `--raft-member-identities`         | Comma-separated `replicaID=spki:<hex>` Raft identities of the other replicas |
| `join`                      | bool   | `false`             | no       | `--raft-join`                        | Join an existing cluster instead of forming a new one         |
| `snapshot_entries`          | uint64 | `0` (100000) | no       | `--raft-snapshot-entries`            | Applied entries between automatic snapshots |
| `compaction_overhead`       | uint64 | `0` (5000)  | no       | `--raft-compaction-overhead`         | Log entries to keep after a snapshot for follower catch-up    |
| `max_in_mem_log_size`       | uint64 | `0` (none)  | no       | `--raft-max-in-mem-log-size`         | Per-shard in-memory Raft log size limit in bytes; above it proposals are rate-limited |
| `max_total_in_mem_log_size` | uint64 | `0` (none)  | no       | `--raft-max-total-in-mem-log-size`   | Total in-memory Raft log size across all shards in bytes; above it proposals fail with `ErrSystemBusy` |
| `sm_type`                   | string | `pebble`            | no       | `--raft-sm-type`                          | Raft state machine wrapper type                              |
| `sm_backend`                | string | `""`                | no       | `--raft-sm-backend`                  | Backend variant: `standard`, `concurrent`, `fast`, `disk`    |
| `sm_storage`                | string | `""` (`pebble`)     | no       | `--raft-sm-storage`                  | Storage under the storage-generic state machines             |
| `lease_read`                | bool   | `true`              | no       | `--raft-lease-read`                  | Serve linearizable reads from the leader lease; requires `check_quorum` |
| `check_quorum`              | bool   | `true`              | no       | `--raft-check-quorum`                | Leader steps down without a quorum; `false` requires `lease_read: false` |

Every key is also read from `QRDB_RAFT_<KEY>`. The
per-key bounds and what lease reads guarantee are in
[configuration/user.md](configuration/user.md#raft-settings).

**Validation rules:**

- `data_dir` must not be empty.
- In raft mode, `shard_id` must be greater than 0 and below 1000
  (`shard.UserMin`); IDs from 1000 up are issued to databases.
- In raft mode, `replica_id` must be greater than 0.
- In raft mode, `raft_address` must not be empty.
- `sm_type`, when non-empty, must be one of: `pebble`, `memory`, `mvcc`,
  `standard`, `concurrent`, `fast`, `disk`, `highperf`, `regular`. `regular`
  passes validation and is refused when the shard starts.
- `sm_backend`, when non-empty, must be one of: `standard`, `concurrent`,
  `fast`, `disk`.
- `sm_storage`, when non-empty, must be one of: `pebble`, `file`, `memory`
  (`objstore` is refused). A value other than `pebble` requires `sm_type` or
  `sm_backend` to be `disk` or `fast`.
- These checks apply to values from the file and the environment. go-quicraft
  refuses the shard at start when `lease_read` is on without `check_quorum`,
  or when the effective `snapshot_entries` does not exceed the effective
  `compaction_overhead`.

**`sm_type` values:**

| Value    | Description                                              |
|----------|----------------------------------------------------------|
| `pebble` | PebbleDB-backed persistent disk state machine (default)  |
| `memory` | In-memory state machine (data lost on restart)           |
| `mvcc`   | MVCC versioned key-value engine with revision history    |
| `standard`, `concurrent`, `fast`, `disk`, `highperf` | Raft state machine variants; see [run-modes/architecture.md](run-modes/architecture.md#raft--single--or-multi-node) |

The `sm_type` field selects which Raft state machine wrapper to use for
distributed (Raft) mode. The state machine is a thin wrapper that delegates
data operations to a store engine (`pkg/engine/`). For local/embedded mode,
the `engine` and `backend` fields in the `databases` configuration select
the store engine (`kv` or `mvcc`) and storage backend (`memory`, `file`,
`pebble`) independently, without involving a Raft state machine.

**Peers format:**

The `peers` field uses a comma-separated `replicaID=address` format:

```yaml
peers: "1=10.0.0.1:63001,2=10.0.0.2:63001,3=10.0.0.3:63001"
```

**Member identities format:**

`member_identities` names, by replica ID, the Raft identity of every other
replica — `spki:` plus the hex SHA-256 of that node's certificate public key,
as printed by `qrdbd node-identity --cert FILE`:

```yaml
member_identities: "2=spki:3f9a…,3=spki:c01d…"
```

A founding node must name every member in `peers`; a joining node at least one
existing member. The node's own entry is derived from its certificate and may be
omitted. Ignored for a single-node cluster.

**Notes:**

- When `listen_address` is empty, `raft_address` is used as the bind address.
- Setting `snapshot_entries` to `0` uses go-quicraft's default of 100000
  entries; it does not disable snapshots. `18446744073709551615`
  (go-quicraft's `SnapshotsDisabled`) disables automatic snapshots, except the
  ones a set `max_in_mem_log_size` starts (below).
- Setting `compaction_overhead` to `0` uses the system default of 5000 entries.
- `snapshot_entries` must be greater than `compaction_overhead` when both are set.
- `snapshot_entries`, `compaction_overhead`, `max_in_mem_log_size`, `lease_read`
  and `check_quorum` hold for every shard the node starts, on the daemon and on
  an embedded node: the system shard, each dedicated database shard, each strict
  tenant's home group, and each volume tenant's shard.
- Setting `max_in_mem_log_size` or `max_total_in_mem_log_size` to `0` means no
  limit, which is go-quicraft's default. A set limit counts the entries not yet
  saved and the entries the log store keeps in memory; a shard whose stored log
  reaches half of `max_in_mem_log_size` takes a snapshot so the log can be
  compacted. The gauge `quicraft_logdb_memory_bytes` reads the stored part.
- go-quicraft's own `TransportConfig` (stream pool sizing, snapshot receive
  limits, and the inbound message-receive budget) has no field here:
  `buildHostConfig` sets only the mTLS material, so those knobs run at
  go-quicraft's built-in defaults.
- With non-static discovery methods and no config file, `replica_id` is auto-generated from `crypto/rand` (48-bit) and `data_dir` is suffixed with the replica ID to avoid collisions.

---

### database_defaults

The node's defaults for a new database
([databases architecture](databases/architecture.md#what-stays-node-level)).
Each is filled into a database's record at creation when the caller left
that field empty, and is never consulted again for that database: changing
a default affects only databases created afterwards. The record stores the
values resolved at creation: the backend (from `backend`, else the node's
run mode), and for a raft database a `raft` block with its cluster mode,
`state_storage` and issued shard ID, added when the request carried none.

```yaml
database_defaults:
  backend: raft
  replicas: 3
  raft:
    cluster_mode: distributed
    state_storage: pebble
```

| Field                | Type   | Default | Required | Description |
|----------------------|--------|---------|----------|-------------|
| `backend`            | string | `""`    | no       | Backend of a database created without one; empty selects the run mode's default (raft in raft mode, pebble in standalone mode) |
| `replicas`           | int    | `1`     | no       | Replication factor of a raft database created without one; zero selects one |
| `raft.cluster_mode`  | string | `none`  | no       | Cluster mode recorded in a raft database's `raft` block when it names none; empty records `none` in a block the request did not carry |
| `raft.state_storage` | string | `pebble` | no       | State storage recorded in a raft database's `raft` block (`raft.state_storage`) when it names none; empty selects `pebble` at binding |

**Validation rules:**

- `backend`, when non-empty, must be one of: `memory`, `file`, `pebble`, `raft`, `objstore`.
- `replicas` must not be negative (>= 0).
- `raft.cluster_mode`, when non-empty, must be one of: `none`, `local`, `distributed`.
- `raft.clusterMode`, the spelling of earlier alpha releases, is refused as an unknown key.
- `raft.state_storage`, when non-empty, must be one of: `pebble`, `file`, `memory`.
- `replicas` and `raft.*` apply only to a database whose backend is `raft`.

---

### storage

Configures the underlying storage backend.

| Field            | Type  | Default  | Required | Description                                       |
|------------------|-------|----------|----------|---------------------------------------------------|
| `backend`        | string | `pebble` | no       | The standalone node store's engine; the only setting that selects it (no `databases[]` entry does) |
| `cache_size`     | int64  | `0`      | no       | PebbleDB block cache size in bytes                |
| `wal_dir`        | string | `""`     | no       | Separate directory for the PebbleDB WAL           |
| `max_open_files` | int    | `0`      | no       | Maximum number of open files for PebbleDB         |
| `max_open_homes` | int    | `128`    | no       | Most tenant homes a standalone node keeps open    |
| `volume_pools`   | []VolumePoolConfig | `[]` | no | Map of this node's local mounts to catalog pool names; see [volume-pools](volume-pools/user.md#2-map-it-on-each-node) |
| `allow_degraded_volume_boot` | bool | `false` | no | Start even when a `volume_pools` entry fails to open, skipping only that pool's databases (`--storage-allow-degraded-volume-boot`) |
| `objstore`       | ObjstoreConfig | — | no | Object-storage backend settings, used when a backend is `objstore`; see [storage-engines](storage-engines/engineering.md#configuration) |

**Validation rules:**

- `backend`, when non-empty, must be one of: `pebble`, `memory`, `file`, `objstore`.
- `cache_size` must not be negative (>= 0).
- `max_open_files` must not be negative (>= 0).
- `max_open_homes` must not be negative (>= 0).
- `objstore.settings` must not carry a credential (`secret_key`, `access_key_id`, `account_key`, `sas_token`, `session_token` and their spellings): the provider credential is referenced by file under `objstore.credentials`.
- `objstore.settings` and `volume_pools[].options` keys pass to the provider exactly as written (go-objstore's `forcePathStyle` stays camelCase); two keys in one map that differ only in case are refused.
- `objstore.credentials.key_file` requires `objstore.credentials.secret_file`.

**`storage.objstore.credentials`** (optional; omit both to use the provider's default credential chain):

| Field         | Type   | Default | Required | Description |
|---------------|--------|---------|----------|-------------|
| `key_file`    | string | `""`    | no       | Owner-only file (mode `0600`/`0400`) holding the access key ID |
| `secret_file` | string | `""`    | with `key_file` | Owner-only file holding the secret; alone, an account key |

**Valid `backend` values:**

| Value    | Description                                           |
|----------|-------------------------------------------------------|
| `pebble` | PebbleDB persistent storage (default, production use) |
| `memory` | In-memory storage (data lost on restart, testing use) |
| `file`     | File-per-key storage under the data directory         |
| `objstore` | Object-storage backend configured by `objstore`       |

**Notes:**

- Setting `cache_size` to `0` uses the PebbleDB default cache size.
- Setting `max_open_files` to `0` uses the PebbleDB default file limit.
- On a standalone node each tenant has a home store of its own. All homes
  share one block cache of `cache_size` and one budget of `max_open_files`,
  apart from the node's own store, which has a cache and files of the same
  sizes. At most `max_open_homes` homes are open (`0` is 128); one that no
  request, lease or watch has used for five minutes, or whose place another
  tenant needs, is closed and opened again on its next use. When every open
  home is in use, a request to another tenant fails as unavailable until one
  is free, so set the limit above the number of tenants that hold leases or
  watches at the same time. Each open home holds about ten files outside the
  shared table cache. The limit does not apply to the `memory` backend.
- When `wal_dir` is empty, the WAL is stored in the default data directory. Placing the WAL on a separate disk can improve write throughput by isolating sequential WAL writes from random SSTable I/O. A standalone node with a `wal_dir` outside its Pebble store cannot take an at-rest encryption migration: the migration is refused before it starts (see `docs/barrier-seal/engineering.md`, "What a system-scope migration re-encrypts").
- **`backend` selects the standalone node store, and nothing else does.** The first `databases[]` entry's `backend` no longer selects it: a file that named its store only there now opens `pebble` (or the `backend` set here). A `databases[]` entry naming `raft` is refused in standalone mode.
- **A node refuses another backend's store.** Before it creates or opens anything, a standalone node checks its data directory's node store roots (`pebble/`, `file/`, `objstore-lsm/`, `objstore/`). When a non-empty root of another backend than `backend` holds a store, start fails with `StoreBackendMismatchError`, which names the directory, the backend found and the one configured; the store is left as it was. `memory` refuses over a persistent store too. The way out: set `storage.backend` to the backend the directory holds.

---

### tls

Configures TLS for all network listeners (REST, gRPC, Raft).

| Field            | Type     | Default   | Required | CLI Flag          | Description                                       |
|------------------|----------|-----------|----------|-------------------|----------------------------------------------------|
| `enabled`        | bool     | `true`    | no       | `--tls-enabled` | Enable TLS for all listeners                       |
| `ca_file`        | string   | `""`      | no       | `--tls-ca-file`   | Path to CA certificate PEM file                     |
| `cert_file`      | string   | `""`      | no       | `--tls-cert-file` | Path to TLS certificate PEM file                    |
| `key_file`       | string   | `""`      | no       | `--tls-key-file`  | Path to TLS private key PEM file                    |
| `client_auth`    | string   | `""`      | no       | `--tls-client-auth` | Client certificate requirement; see below        |
| `additional_cas` | []string | `[]`      | no       | `--tls-additional-cas` | Extra CA PEM files layered onto the client-CA pool  |

TLS material comes from `resolveTLS` (`cmd/qrdbd/bootstrap.go`), an ordered
fallback driven by what is set:

1. `ca_file`, `cert_file` and `key_file` all set → loaded from those paths.
2. Otherwise, cached certificates in `raft.data_dir` from a previous start, if
   present → loaded from there.
3. Otherwise → generated (single node) or obtained by enrolling into an
   existing cluster (joining node), via `pkg/clusterenroll`.

Leaving all three paths empty is the common case (single node, or a node
enrolling into a cluster); setting all three is manual PKI. Setting only some
of the three is not a supported partial state.

**Validation rules:**

- `client_auth`, when non-empty, must be one of: `none`, `request`, `require`,
  `require_and_verify`. Empty derives the mode from whether `auth.enabled` is
  true (see [identity-rbac](identity-rbac/architecture.md)).
- Nothing selects a TLS version: every listener is TLS 1.3. A file that still
  has the removed `min_version` key is refused as an unknown field.
- When `enabled` is `false`, no TLS validation is performed.

**Notes:**

- A generated or enrolled CA certificate is written to `ca.pem` under
  `raft.data_dir` and reloaded on a later start; pass it to `qrdbd status` or
  `qrdbd peers` with `--tls-ca-file` to verify the server certificate.
- The generated/enrolled certificate supports both REST/gRPC client
  connections and mTLS on the QUIC transport for Raft peer communication.
- For production multi-node clusters, set `ca_file`/`cert_file`/`key_file`
  explicitly from a shared CA to enable mTLS between all cluster nodes.

---

### logging

Configures structured logging output.

| Field    | Type   | Default | CLI Flag       | Description                        |
|----------|--------|---------|-----------     |------------------------------------|
| `level`  | string | `info`  | `--logging-level` | Minimum log level                  |
| `format` | string | `text`  | `--logging-format` | Log output format                  |

**Validation rules:**

- `level`, when non-empty, must be one of: `debug`, `info`, `warn`, `error`.
- `format`, when non-empty, must be one of: `text`, `json`.

**Valid `level` values:**

| Value   | Description                                              |
|---------|----------------------------------------------------------|
| `debug` | Verbose output including Raft protocol internals         |
| `info`  | Standard operational messages (default)                  |
| `warn`  | Warnings about potentially problematic conditions        |
| `error` | Only errors that require operator attention               |

**Valid `format` values:**

| Value  | Description                                       |
|--------|---------------------------------------------------|
| `text` | Human-readable key=value format (default)         |
| `json` | Structured JSON, suitable for log aggregation     |

**Notes:**

- The `--debug-raft` CLI flag forces the log level to `debug` regardless of the configured level.
- The logger is configured early in the startup sequence so all pre-host log lines use the requested format and level.

---

### discovery

Configures peer discovery for cluster formation. The discovery engine
(`pkg/discovery`) and bootstrap orchestration (`pkg/cluster`) are described in
detail in [clustering](clustering/architecture.md).

| Field                       | Type   | Default      | CLI Flag                   | Description                                          |
|-----------------------------|--------|--------------|----------------------------|------------------------------------------------------|
| `method`                    | string | `static`     | `--discovery-method`              | Discovery mechanism (default: single-node static)    |
| `multicast_secret`          | string | `""`         | `--discovery-multicast-secret`       | Shared PSK for multicast auth; **required** for multicast, no default, minimum 16 bytes |
| `multicast_group`           | string | `""`         | `--discovery-multicast-group` | Override multicast address (host:port)               |
| `dns_domain`                | string | `""`         | `--discovery-dns-domain`             | DNS domain for DNS SRV peer discovery                |
| `dns_service`               | string | `_raft`      | `--discovery-dns-service` | SRV service label                                    |
| `dns_proto`                 | string | `_udp`       | `--discovery-dns-proto` | SRV protocol label                                   |
| `token_endpoint`            | string | `""`         | `--discovery-token-endpoint`     | Token discovery service URL (token method)           |
| `token`                     | string | `""`         | `--discovery-token`        | Shared bootstrap token (token method)                |
| `token_cluster_size`        | int    | `0`          | `--discovery-token-cluster-size` | Expected cluster size for token discovery            |
| `allow_insecure_token_http` | bool   | `false`      | `--discovery-allow-insecure-token-http`| Permit http:// token endpoints (dev/testing only)    |
| `min_peers`                 | int    | `0` (=3)     | `--discovery-min-peers`      | Minimum cluster size for bootstrap quorum + dynamic-membership removal guard |
| `dynamic_membership`        | bool   | `false`      | `--discovery-dynamic-membership`     | Enable opt-in lease/watch dynamic Raft membership (off by default)  |

**Validation rules:**

- `method`, when non-empty, must be one of: `static`, `multicast`, `dns`, `token`.

**Valid `method` values:**

| Value       | Description                                                            |
|-------------|------------------------------------------------------------------------|
| `static`    | Peers from `raft.peers` (default; empty/single entry = single node)    |
| `multicast` | Peers discover each other via authenticated multicast (opt-in, PSK req) |
| `dns`       | Peers are discovered via DNS SRV records                               |
| `token`     | Peers register with a shared-token HTTP discovery service (etcd-style) |

**Notes:**

- **Default is single-node `static`** with no network auto-join and no shared secret — the production-safe default. Multi-node discovery (multicast/dns/token) is an explicit opt-in.
- **Static discovery** requires the `raft.peers` field to contain the complete initial member list. A single entry (`1=127.0.0.1:63001`) creates a single-node cluster with transport disabled.
- **Multicast discovery** requires an operator-chosen `multicast_secret` shared across all nodes (the protocol is authenticated-only; there is deliberately **no well-known default** PSK). The secret must be at least 16 bytes: it is the HMAC-SHA256 key, and FIPS 140-3 (SP 800-107 §5.3.4) sets the floor for an HMAC key at 112 bits — a shorter secret is rejected at construction with a `*discovery.Error`, and would otherwise panic under `GODEBUG=fips140=only` (see [seal/fips140-mode.md](seal/fips140-mode.md)). The default minimum cluster size for bootstrap is 3 nodes.
- **DNS discovery** requires `dns_domain` to be set. It looks up SRV records at `{dns_service}.{dns_proto}.{dns_domain}` (default `_raft._udp.{dns_domain}`).
- **Token discovery** requires `token_endpoint` and `token`. Each node registers via the endpoint and polls until `token_cluster_size` (or `min_peers`) nodes have registered. The endpoint must use `https://` unless `allow_insecure_token_http` is set. The token is sent as an `Authorization: Bearer` header, never in the URL.
- When using multicast, dns, or token discovery without a config file, the server auto-generates `replica_id`, selects free ports, and appends the replica ID to `data_dir` to avoid collisions.

---

### mvcc

Configures the MVCC (Multi-Version Concurrency Control) service. In raft mode, revision history needs `raft.sm_type: mvcc` (below).

| Field     | Type | Default | Description                                   |
|-----------|------|---------|-----------------------------------------------|
| `enabled` | *bool | omitted (enabled) | Toggles the MVCC service in either mode; omitted means enabled |

There is no compaction setting. MVCC history is compacted per database, only
by the tenant that owns it: an explicit `Compact`, or the database's own
compaction policy. The node keyspace -- keys outside every tenant database --
is compacted only by the platform's policy, set with `qrdb admin
update-node-compaction` (system tenant only). Both policies are replicated
records set through the API, not configuration. See
[key-value/engineering.md](key-value/engineering.md).

**Features requiring `raft.sm_type: mvcc`:**

The following KV features are **only** available when using the MVCC state machine. The default `pebble` state machine does not retain revision history and refuses these operations with a clear error message:

- **As-of reads** (`mvcc:get_at_revision`) — read the value of a key at an earlier MVCC revision.
- **Watch replay** (`watch --start-revision`) — stream changes starting from a historical revision.
- **Selective restore** (`mvcc:restore`) — logical undo of a bounded key set to an earlier revision.

For these features, you must configure `raft.sm_type: mvcc` before the daemon starts. The state machine type cannot be changed on a running instance.

---

### watch

Configures the real-time watch notification system for key change events.

| Field          | Type | Default | Description                                         |
|----------------|------|---------|-----------------------------------------------------|
| `enabled`      | *bool | omitted (enabled) | Toggles the watch service in either mode; omitted means enabled |
| `buffer_size`  | int  | `1024`  | Per-watcher event channel buffer size               |
| `max_watchers` | int  | `0`     | Maximum number of concurrent watchers allowed       |

**Validation rules:**

- `buffer_size` must not be negative (>= 0).
- `max_watchers` must not be negative (>= 0).

**Notes:**

- Larger `buffer_size` values reduce back-pressure on publishers at the cost of increased memory usage per watcher.
- Setting `max_watchers` to `0` allows unlimited concurrent watchers. In production, consider setting a limit to bound memory usage.

---

### lease

Configures the distributed lease management system.

| Field                 | Type     | Default | Description                                                                 |
|-----------------------|----------|---------|-----------------------------------------------------------------------------|
| `enabled`             | *bool    | omitted (enabled) | Toggles the lease service in either mode; omitted means enabled  |
| `min_ttl`             | int64    | `5`     | Minimum lease TTL in seconds                                                |
| `max_ttl`             | int64    | `0`     | Maximum lease TTL in seconds                                                |
| `check_interval`      | int64    | `1`     | Interval in seconds between lease expiry checks                             |
| `checkpoint_interval` | duration | `5m`    | How often the leader checkpoints the remaining TTL of every lease longer than it |
| `failover_grace`      | duration | `5s`    | Extra life a new leader gives every lease beyond its checkpointed (or full) TTL after a leader change |

**Validation rules:**

- `min_ttl` must not be negative (>= 0).
- `max_ttl` must not be negative (>= 0).
- When `max_ttl` is greater than 0, `min_ttl` must not exceed `max_ttl`.
- `check_interval` must not be negative (>= 0).
- `checkpoint_interval` must parse as a duration, be greater than zero and not exceed `1h`.
- `failover_grace` must parse as a duration, not be negative and not exceed `1h`.

**Notes:**

- A keep-alive is renewed in the leader's memory, as in etcd. Every `checkpoint_interval` the leader records the remaining TTL of each lease whose TTL is longer than the interval; the next renewal of a checkpointed lease goes through the log and clears the record. After a leader change, or on a restart, a lease counts from its recorded remaining TTL (or its full TTL when it has none); a new leader adds `failover_grace`. Checkpoints need the `lease-checkpoint` cluster feature. An empty value takes the default. A standalone node has no other replica and ignores both. See [leases](leases/engineering.md#configuration).
- Requests for TTLs shorter than `min_ttl` are clamped to `min_ttl`.
- Requests for TTLs longer than `max_ttl` are clamped to `max_ttl`.
- Setting `max_ttl` to `0` allows unlimited lease durations.
- Lower `check_interval` values improve expiry accuracy at the cost of CPU usage. A value of `1` second provides a good balance for most workloads.

---

### index

Configures the secondary indexing system.

| Field         | Type | Default | Description                                  |
|---------------|------|---------|----------------------------------------------|
| `max_indexes` | int  | `0`     | Maximum number of secondary indexes allowed  |

**Validation rules:**

- `max_indexes` must not be negative (>= 0).

**Notes:**

- Setting `max_indexes` to `0` allows unlimited secondary indexes. Above zero it caps each shard: a create for a new index name past it is refused with `IndexLimitError` (HTTP 429, gRPC `RESOURCE_EXHAUSTED`), and a create naming an existing index never is. The cap is decided in the apply path, so it holds across nodes. In a cluster the cap is carried only once every replica runs a release with the `command-caps` cluster feature and the feature is activated; until then a create is proposed uncapped, as an older node would propose it. See [secondary indexes](secondary-indexes/engineering.md).
- Each secondary index consumes additional storage and incurs write amplification. Set a limit appropriate for your workload.

---

### timeseries

Configures the time-series storage engine.

| Field               | Type  | Default | Description                                                |
|---------------------|-------|---------|------------------------------------------------------------|
| `default_retention` | int64 | `0`     | Default data retention period in seconds                   |
| `max_metrics`       | int   | `0`     | Maximum number of distinct metric names allowed            |

**Validation rules:**

- `default_retention` must not be negative (>= 0).
- `max_metrics` must not be negative (>= 0).

**Notes:**

- Setting `default_retention` to `0` disables automatic data retention. Data points are retained indefinitely.
- Setting `max_metrics` to `0` allows unlimited distinct metric names. Above zero it caps each shard: a write that would create a metric past it is refused with `MetricLimitError` (HTTP 429, gRPC `RESOURCE_EXHAUSTED`), and a write to an existing metric never is. The cap is decided in the apply path, so it holds across nodes. In a cluster the cap is carried only once every replica runs a release with the `command-caps` cluster feature and the feature is activated; until then a write is proposed uncapped, as an older node would propose it. See [time series](time-series/engineering.md).
- Data points older than `default_retention` seconds are eligible for automatic deletion.

---

### auth

Configures authentication and role-based access control (RBAC).

| Field              | Type   | Default     | Required | CLI Flag           | Description                                  |
|--------------------|--------|-------------|----------|--------------------|----------------------------------------------|
| `enabled`          | bool   | `true`      | no       | `--auth-enabled`   | Enable authentication and RBAC               |
| `admin_username`   | string | `"admin"`   | no       | `--auth-admin-username` | Default admin username (certificate CN)      |
| `default_tenant`   | string | `"system"`  | no       | `--auth-default-tenant` | Bootstrap admin tenant ID (certificate OU)   |
| `cert_ttl`         | string | `"8760h"`   | no       | `--auth-cert-ttl` | Default certificate TTL (1 year)             |
| `perm_cache_ttl`   | int    | `30`        | no       | `--auth-perm-cache-ttl` | Permission cache TTL in seconds              |
| `revocation_cache_ttl` | string | `"30s"` | no       | `--auth-revocation-cache-ttl` | **The window during which a revoked certificate still authenticates.** See the note below |
| `separation_of_duties` | bool | `false`   | no       | `--auth-separation-of-duties` | Enforce strict FIPS/PCI role separation      |
| `pending_user_sweep_interval` | duration | `1m` | no | `--auth-pending-user-sweep-interval` | How often the leader deletes pending users past their TTL; `off` disables the reaper |
| `audit_failure_policy` | string | `"fail-closed"` | no | `--auth-audit-failure-policy` | **What happens when a gating decision cannot be audited** — the authorization decision and the SO PIN verification alike. See the note below |
| `cluster_trust_domain` | string | `"qrdb.cluster"` | no | `--auth-cluster-trust-domain` | The cluster's SPIFFE trust domain: the one its node certificates are under (`spiffe://<trust-domain>/node/<raft-address>`), the one the mTLS authenticator **pins**, and the one no tenant may be. The same value on every node. See the note below |
| `mtls_binding_policy` | string | `"required"` | no     | `--auth-mtls-binding-policy` | **Whether every certificate login must present an enrolled key** (`"required"`, the default) or only accounts that enrolled one are held to it (`"enrolled"`). See the note below |
| `invitation_ttl`   | string | `"24h"`     | no       | `--auth-invitation-ttl` | How long a `users:invite` token stays redeemable. Positive, at most 7 days |
| `invitation_require_key_pin` | bool | `false` | no   | `--auth-invitation-require-key-pin` | Refuse any invitation not pinned to the invited user's key            |
| `registration_mode` | string | `"invite_only"` | no | `--auth-registration-mode` | **Node default account registration mode.** `"invite_only"` admits no unauthenticated account creation; `"open"` lets a caller with no credential create their own account (`qrdb register`, the public `Register` verb), which gets only the tenant's built-in `user` role. A tenant may set its own mode (`qrdb tenant registration set <tenant> invite_only\|open\|inherit`, permission `tenants:set_registration`); one that does not inherits this default. The system tenant is always `"invite_only"`. See [identity-rbac/registration.md](identity-rbac/registration.md) |
| `invitation_redeem_limit` | object | see below | no  | `--auth-invitation-redeem-limit-…` | `per_source`/`per_tenant` token-bucket throttles for invitation redemption, each `{rate_per_second, burst}` |
| `so_dual_factor`   | bool   | `false`     | no       | `--auth-so-dual-factor` | Require the Security Officer PIN (`X-QRDB-SO-PIN` header) on SO-gated REST routes; needs an SO authenticator wired (`server.WithSOAuthenticator`) |
| `peer_admin_urls`  | list   | `[]`        | no       | `--auth-peer-admin-urls` | Peer admin HTTPS base URLs for cluster key delivery, each `{raft_addr, admin_url}`; a peer not listed is reached on its Raft host at the local `admin_port` |
| `abac`             | object | disabled    | no       | `--auth-abac-…` | `{enabled, policy_dir}`: YAML attribute-based policies evaluated before RBAC; `policy_dir` is required when `enabled` is `true` |

**Validation rules:**

- `enabled: true` requires `seal.enabled: true`: the bootstrap
  admin's certificate binding depends on `qrdb init` being able to bring
  the system barrier up at all, which does not exist when the seal is off.
  Refused with a typed `*ValidationError` on `seal.enabled` naming the fix
  (`seal.strategy: none` for a deployment that wants no encryption). See
  [barrier-seal/user.md](barrier-seal/user.md).
- `admin_username` must not be empty when `enabled` is `true`.
- `default_tenant` must not be empty when `enabled` is `true`.
- `cert_ttl` must be a valid Go duration string (e.g., `"8760h"`, `"720h"`).
- `perm_cache_ttl` must not be negative (>= 0).
- `revocation_cache_ttl` must be a valid, non-negative Go duration string
  (e.g. `"30s"`, `"0"`). An unparseable value fails the boot rather than
  reverting to the default: it is a security window, and a value silently
  different from the configured one is worse than a refusal to start.
- `cluster_trust_domain` must survive
  being written into a SPIFFE ID and parsed back unchanged (no `/`, `?`, `#`,
  `@` or whitespace). The validation error names the field and quotes the
  rejected value (`spiffe.TrustDomainError`).
- `mtls_binding_policy` must be `"enrolled"`, `"required"`, or empty (empty
  means `"required"`, so "omitted" cannot drift from the secure-by-default
  posture). An unrecognised value fails configuration validation — and, for
  a caller that builds its configuration without validating it, the boot —
  rather than resolving to either posture.
- `audit_failure_policy` must be `"fail-closed"`, `"fail-open"`, or empty
  (empty means `"fail-closed"`). An unrecognised value fails the boot rather
  than resolving to either posture: guessing fail-closed denies a fleet the
  operator meant to keep serving, and guessing fail-open weakens the security
  posture on a typo.
- `invitation_ttl` must be a positive Go duration string of at most 7 days
  (168h); empty means `"24h"`.
- `registration_mode` must be `"invite_only"`, `"open"`, or empty (empty
  means `"invite_only"`). Any other value, `inherit` included (it is a
  per-tenant setting only), fails validation with a `*ValidationError` on
  `auth.registration_mode`.
- `invitation_redeem_limit.{per_source,per_tenant}.{rate_per_second,burst}`
  must each be non-negative and finite; a zero field takes its documented
  default rather than disabling the bucket.

**Notes:**

- When `enabled` is `false`, all requests are treated as unauthenticated and all authorization checks are bypassed. `enabled: false` is the only way to run with `seal.enabled: false` too (see the `seal` section below) -- an auth-enabled node requires the seal.
- The `admin_username` is used as the CN for the bootstrap admin's certificate, issued and bound through the `qrdb init` ceremony (see [../firstboot/user.md](firstboot/user.md)) rather than auto-generated by the daemon itself.
- The `default_tenant` is used as the OU for the admin certificate, establishing the bootstrap admin's membership in the structurally privileged `system` tenant.
- The `perm_cache_ttl` controls how long resolved permissions are cached per user in the RBAC authorizer's `sync.Map`. Setting to `0` disables caching.
- **`revocation_cache_ttl` is a security window, not a performance knob.** Certificate revocation is enforced on the authentication path of every transport, on every request. To keep that off the replicated store in the overwhelmingly common not-revoked case, a NOT-REVOKED answer is cached for this duration — which makes it the maximum time a certificate that has *just been revoked* continues to authenticate on a node that had already seen it. Setting it to `0` closes the window entirely, at the cost of one key-value read per authenticated request. A REVOKED answer is cached without expiry and is unaffected, because revocation in go-qrdb is a one-way door (nothing un-revokes). See [certificate-authority/architecture.md](certificate-authority/architecture.md).
- **`audit_failure_policy` is a compliance setting, not a tuning knob.** qrdb
  audits every authorization decision. When the audit sink cannot write the
  record, the default posture **refuses the request** (HTTP 503 / gRPC
  `UNAVAILABLE`), because an unrecorded grant is precisely the event audit
  exists to prevent. Setting `"fail-open"` makes the node serve requests it
  cannot record: the trail acquires a gap whose size is exactly
  `qrdb_auth_audit_write_failures_total{outcome="permitted"}`, and every
  startup logs a `WARN` naming the property given up. It is not a fallback —
  nothing degrades to it automatically and nothing retries and then permits.
  For FedRAMP / PCI DSS / HIPAA, running `"fail-open"` is a reportable
  condition. See [audit/architecture.md](audit/architecture.md) and
  [audit/user.md](audit/user.md).
- **It governs the Security Officer's second factor too, and it is the ONLY key
  that does.** The authorization decision and the SO PIN verification are two
  distinct assertions about the same request; both refuse an unrecordable
  outcome under `"fail-closed"`, and `"fail-open"` gives up both at once. Their
  gaps are sized by `qrdb_auth_audit_write_failures_total{outcome="permitted"}`
  and `qrdb_audit_gate_failures_total{component,outcome="permitted"}`
  respectively. There is deliberately no `auth.so_audit_failure_policy`: two
  keys would let a deployment end up recording one assertion and not the other.
  See [seal/so-dual-factor.md](seal/so-dual-factor.md).
- **`cluster_trust_domain` is the cluster's own trust domain, which no tenant
  may be.** A tenant is a SPIFFE trust domain: a client certificate names a
  tenant only when its first Subject OU and the trust domain of its SPIFFE ID
  URI SAN (`spiffe://<tenant>/<kind>/<name>`) are both present and agree. A
  certificate that names no tenant must be under this trust domain, and one
  whose OU names it is refused, fail-closed. The CA writes the OU and
  `spiffe://<tenant>/user/<username>` into every client certificate it mints,
  and refuses a tenant that is not a valid trust domain name, a tenant equal to
  this trust domain, or a `/` in the username, and tenant creation refuses
such a tenant ID before the tenant exists. The value itself must be a bare host name that round-trips
  through a SPIFFE ID; anything else fails the load. When unset it is
  `"qrdb.cluster"`, so every deployment pins a trust domain and issues the
  SAN. Set the same value on every node. See
  [certificate-authority/architecture.md](certificate-authority/architecture.md#how-an-issued-certificate-names-its-tenant).
- **`mtls_binding_policy: "required"` (the default) closes the
  unenrolled-account hole and is a lockout risk.** Under `"enrolled"`, an
  account that has enrolled a certificate binding admits only that key, and
  an account that has not admits any certificate from the CA whose CN and
  tenant name it. `"required"` refuses the second kind — and a certificate
  that names no account — with 401. A node still **boots** under
  `"required"` when the bootstrap admin does not hold an unexpired binding
  (which is why `qrdb init` -- see [../firstboot/user.md](firstboot/user.md)
  -- issues and binds one in the same call that brings the system barrier
  up), but comes up in "awaiting admin credential," serving only the two
  verbs that can repair it, rather than admitting nobody able to.
  To relax to `"enrolled"` temporarily (e.g. while migrating), set it
  explicitly; roll back by removing it or setting `"required"`. Set the
  same value on every node. See [identity-rbac/architecture.md](identity-rbac/architecture.md#the-fleet-wide-posture-authmtls_binding_policy)
  and [identity-rbac/user.md](identity-rbac/user.md#moving-a-fleet-to-required-certificate-enrolment).
- `separation_of_duties` selects the RBAC posture:
  - **`false` (default, standard):** the bootstrap `admin` is also granted the `owner` role (full operational authority — `permission.All()`), so a single identity runs the entire database. This is the convenient posture for commercial deployments with no regulatory separation-of-duties requirement.
  - **`true` (strict):** the canonical six-role FIPS 140-3 / PCI-DSS least-privilege model is enforced — `admin` is control-plane only, the data plane requires the `operator` role, governance requires the `SO` role, and the SO→crypto deny-list applies. The `owner` role is neither seeded nor assigned.
  - This setting only **raises** strictness. A binary built in FIPS 140-3 mode (with a `GOFIPS140` module, i.e. `crypto/fips140.Enabled()` is true) — or run with `GODEBUG=fips140=on` — is **always** strict regardless of this flag, so a FIPS deployment cannot be relaxed into the standard posture. The `owner` role is additionally voided by the RBAC authorizer under strict mode as defense-in-depth.

---

### seal

Configures the storage barrier that encrypts data at rest. See
[barrier-seal/user.md](barrier-seal/user.md) for the full operational guide
(choosing a strategy, first run, unsealing, M-of-N, migrating to encryption
in place) and [firstboot/user.md](firstboot/user.md) for how `qrdb init`
brings the barrier up.

| Field | Type | Default | Required | CLI Flag | Description |
|---|---|---|---|---|---|
| `enabled` | bool | `true` | no | `--seal-enabled` | Enable the storage barrier. **Required when `auth.enabled` is `true`** — see Validation rules. |
| `strategy` | string | `"none"` | no | `--seal-strategy` | `"none"` \| `"passphrase"` \| `"shamir"`. Any other value is refused. |
| `root_key_path` | string | `"__sys:seal/root_key"` | no | `--seal-root-key-path` | Storage key the sealed root-key blob is persisted under. |
| `shamir_threshold` | int | — | when `strategy: shamir` | `--seal-shamir-threshold` | Minimum shares required to unseal; `>= 2` and `<= shamir_total`. |
| `shamir_total` | int | — | when `strategy: shamir` | `--seal-shamir-total` | Total Shamir shares to generate. |
| `share_ttl` | string | `"15m"` | no | `--seal-share-ttl` | How long an unseal-share quorum session stays open before submitted shares expire. |
| `credential_strategy` | string | `"barrier"` | no | `--seal-credential-strategy` | `"manual"` \| `"barrier"` — where named credentials (SO/user PINs, rotated credentials) are stored. |
| `credential_rotation_check_period` | string | `"1m"` | no | `--seal-credential-rotation-check-period` | How often each node's scheduler rotates the named credentials whose rotation policy is due. See [credentials/engineering.md](credentials/engineering.md#scheduled-rotation). |
| `cluster_lease` | string | `"15s"` | no | `--seal-cluster-lease` | How long a successful read of the cluster seal records lets this node serve; a node that cannot read them for longer stops serving, keeping its keys. At most `60s`. |
| `cluster_poll_interval` | string | `"1s"` | no | `--seal-cluster-poll-interval` | How often this node reads the cluster seal records. At most a third of `cluster_lease`. |
| `cluster_ack_timeout` | string | `"5s"` | no | `--seal-cluster-ack-timeout` | How long a node waits for every node to acknowledge a node-barrier seal before wiping its own key. At most half of `cluster_lease`. |
| `drain_timeout` | string | `"10s"` | no | `--seal-drain-timeout` | How long a seal waits for the flushes, durable writes (state-machine commits included) and compactions already in flight on the barrier's encrypted stores to end before it wipes the key. It applies to every barrier: the system barrier and each tenant and database barrier. A seal that waits it out still seals, and reports the stores that had not drained. |
| `migration_credentials_dir` | string | `""` | no | `--seal-migration-credentials-dir` | Directory of this node's own credentials for a cluster `enable-encryption` migration it did not accept the request for: `system` for the node barrier, `tenant-<id>` for a tenant barrier. Each file mode 0600 or stricter. |

`qrdb init` and `qrdb barrier init` take the strategy and the shares of one
ceremony as their own flags: `--barrier-strategy`, `--threshold`, and `--shares`
or `--total`.

**Validation rules:**

- `enabled: false` while `auth.enabled` is `true` (the default for both)
  fails configuration validation with a typed `*ValidationError` on
  `seal.enabled`, naming `seal.strategy: none` as the fix: the bootstrap
  admin's certificate binding depends on `qrdb init` being able to bring
  the system barrier up at all, which does not exist when the seal is off.
  Set `auth.enabled: false` too for a node that genuinely wants neither.
- The rules below apply when `enabled` is `true`.
- `strategy`, when non-empty, must be one of `none`, `passphrase`, `shamir`.
- `shamir_threshold`/`shamir_total` are validated only when `strategy` is
  `"shamir"`: the threshold must be `>= 2` and the total `>=` the threshold.
- `credential_strategy`, when non-empty, must be `manual` or `barrier`.
- `share_ttl`, when non-empty, must be a Go duration greater than zero.
- `credential_rotation_check_period`, when non-empty, must be a Go duration
  greater than zero.
- `drain_timeout`, when non-empty, must be a Go duration greater than zero.
- `cluster_lease`, `cluster_poll_interval` and `cluster_ack_timeout` must each
  be a Go duration greater than zero (empty takes the default) and keep the
  bounds in the table.

**Notes:**

- A fresh node's system barrier is brought up ONLY by `qrdb init`, which
  runs in the sealed window before anything else is unsealed and issues
  the bootstrap admin's credential in the same call.
  `qrdb barrier init` targeting the system barrier is refused with a typed
  error pointing back to `qrdb init`; it remains how a tenant admin
  initializes their own tenant barrier (`qrdb tenant barrier-init`) after
  the system is bootstrapped.
- `strategy: "none"` is a barrier-present-but-unencrypted strategy (the
  at-rest store is wrapped in zero-epoch/plaintext format), not the same as
  `enabled: false` (no barrier object at all). `"none"` is the canonical
  starting state for later migrating to a keyed strategy in place via
  `qrdb barrier enable-encryption`; `enabled: false` has no such path.

---

### audit

There is no `audit:` block; a file carrying one is refused at load as an
unknown key. Audit logging is **always on** and is composed at the node's wiring site, not
configured. Every node builds three sinks behind one fan-out:

| Sink | Destination |
|------|-------------|
| `ChainFileLogger` | `{data_dir}/audit-events.ndjson` — append-only NDJSON, SHA-256 hash chain, mode `0600`, size/daily rotation, 90-day retention |
| `RingBuffer` | the last 10,000 events, in memory, for `qrdb audit query` |
| `SlogSink` | mirrored to the operational log stream |

There is no master switch: FedRAMP, PCI DSS and HIPAA require a trail even
where RBAC is disabled.

The one audit-related setting is [`auth.audit_failure_policy`](#auth) — what
the authorization middleware does when a decision's audit record cannot be
written. See [audit/architecture.md](audit/architecture.md),
[audit/engineering.md](audit/engineering.md) and
[audit/user.md](audit/user.md).

---

### cors

Cross-Origin Resource Sharing settings for the REST API (`config.CORSConfig`).

| Field               | Type     | Default                              | Required | Description                            |
|---------------------|----------|--------------------------------------|----------|----------------------------------------|
| `allowed_origins`   | []string | none (CORS off)                      | no       | Allowed origins for CORS               |
| `allowed_headers`   | []string | `["Authorization", "Content-Type"]`  | no       | Allowed request headers                |
| `max_age`           | int      | `3600`                               | no       | Preflight cache duration in seconds    |
| `allow_credentials` | bool     | `false`                              | no       | Let cross-origin calls carry credentials |

**Validation rules:**

- `max_age` must not be negative (>= 0).
- `allow_credentials: true` cannot be combined with the `"*"` origin
  (the Fetch standard forbids it); the pair fails validation on
  `cors.allow_credentials`.

**Notes:**

- With no `allowed_origins` the REST API sends no CORS headers.
- `["*"]` answers every origin with `Access-Control-Allow-Origin: *`; any
  other list admits exactly those origins, echoing the request's origin.
  `max_age` sets `Access-Control-Max-Age` on preflight (OPTIONS) responses.
- `allow_credentials: true` adds `Access-Control-Allow-Credentials: true`
  to the preflight answer and to every response for an admitted origin, so
  a browser may send cookies, a TLS client certificate or an
  `Authorization` header it manages.

---

### databases

Configures named databases. Each entry defines an isolated data store with
its own backend and optional per-database wire protocols. There is no
per-database `engine` field: every database serves every compiled-in engine,
and a file carrying `engine` is refused at load as an unknown key.

| Field        | Type   | Default | Required | Description                                          |
|--------------|--------|---------|----------|-------------------------------------------------------|
| `name`       | string | --      | yes      | Unique database name                                  |
| `backend`    | string | --      | yes      | Storage backend: `memory`, `file`, `pebble`, `raft`, or `objstore`. The database's own; it never selects the node store (that is `storage.backend`). `raft` is refused in standalone mode |
| `mysql`      | bool   | `false` | no       | Enable the MySQL wire protocol for this database       |
| `postgresql` | bool   | `false` | no       | Enable the PostgreSQL wire protocol for this database  |
| `etcd`       | object | --      | no       | etcd v3 gRPC protocol configuration; see `DatabaseEtcdConfig` below |
| `sql`        | object | --      | no       | Per-database SQL settings; see `DatabaseSQLConfig` below |

`mysql`, `postgresql`, `etcd` and `sql` sit directly on the database entry —
flat, there is no `protocol` wrapper field.

**`DatabaseSQLConfig`** (the `sql` field):

| Field         | Type   | Default       | Description                                         |
|---------------|--------|---------------|------------------------------------------------------|
| `concurrency` | string | `"optimistic"`| Row-locking mode: `"optimistic"` or `"pessimistic"`. See [row-locking](row-locking/architecture.md). |

#### DatabaseEtcdConfig

Configures the etcd-compatible gRPC endpoint for a database. Unlike `mysql`
and `postgresql`, which are plain booleans, `etcd` is an object (it needs a
listen address and advertise URLs) — but it is still flat on the database
entry, not nested under anything else.

| Field                   | Type     | Default  | Required | Description                                      |
|-------------------------|----------|----------|----------|--------------------------------------------------|
| `enabled`               | bool     | `false`  | no       | Enable etcd v3 gRPC endpoint for this database   |
| `listen_addr`           | string   | --       | when `enabled` | Listen address for the etcd gRPC server (bound as given, not via `server.host`) |
| `advertise_client_urls` | []string | --       | no       | URLs advertised to clients for endpoint discovery |

**Validation rules:**

- `name` must not be empty and must be unique across `databases`.
- `backend` must be one of: `memory`, `file`, `pebble`, `raft`, `objstore`.
- `etcd.enabled`, when `true`, requires `etcd.listen_addr`
  (`database.EtcdListenAddrRequiredError`). The etcd listener also needs TLS
  and auth configured on the server; without them it refuses to start
  (`etcd.AuthRequiredError`). A binary without
  the `qrdb_etcd` build tag refuses it at boot (`service.RefuseEtcdNotCompiled`),
  checked over every configured database before any of them provisions.
  See [etcd-compatibility](etcd-compatibility/architecture.md) for the full
  contract, including the CLI/API verbs (`qrdb database create --etcd` /
  `update-etcd`) that set it without a restart.
- `sql.concurrency`, when set, must be `"optimistic"` or `"pessimistic"`.

**Example:**

```yaml
databases:
  - name: app
    backend: pebble
    mysql: true
    sql:
      concurrency: pessimistic
  - name: k8s-prod
    backend: raft
    etcd:
      enabled: true
      listen_addr: ":2379"
      advertise_client_urls:
        - "https://node1:2379"
  - name: cache
    backend: memory
```

**Notes:**

- The top-level `sql:` section (below) configures settings shared by every SQL
  connection (`default_database`, `max_connections`, `query_timeout`,
  `wait_timeout`, `write_timeout`); it does not enable a protocol. A database's own `mysql`/`postgresql` fields are what
  turn the wire protocols on, and `protocols.mysql`/`protocols.postgresql`
  must also be enabled server-wide (and compiled in — see
  `Config.ValidateCapabilities`). Either server-wide flag requires
  `tls.enabled`, auth enabled and a non-empty `sql.default_database`.

---

### embedding

Configures the embedding service for vector generation. With no providers
configured, the node builds neither the embedding service nor the RAG
pipeline.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `default_provider` | string | `""` | Name of the provider used when none is specified in a request |
| `cache_capacity` | int | `0` | Max embeddings in LRU cache; 0 disables caching |
| `providers` | []EmbeddingProviderConfig | `[]` | List of configured embedding provider endpoints |

#### EmbeddingProviderConfig

Configures a single OpenAI-compatible embedding provider endpoint.

| Field | Type | Default | Required | Description |
|-------|------|---------|----------|-------------|
| `name` | string | `"default"` | no | Unique provider identifier within the registry |
| `base_url` | string | `"https://api.openai.com"` | no | OpenAI-compatible API base URL (e.g., `http://localhost:11434/v1`); a trailing `/v1` is optional |
| `api_key` | string | `""` | no | Bearer token for authentication; leave empty for unauthenticated endpoints |
| `model` | string | `"text-embedding-3-small"` | no | Default embedding model name used when request does not specify one |
| `timeout` | string | `"30s"` | no | Per-request timeout in Go duration format (e.g., `"60s"`), whole seconds; an unparsable value takes the default |
| `max_retries` | int | `3` | no | Retry attempts for transient failures (5xx responses, network errors); 0 or less takes the default |

**Validation rules:**

- Each provider name must be unique; a duplicate fails node start.
- `cache_capacity`, when greater than 0, sizes the LRU cache; a value the
  cache refuses fails node start.

**Example configuration with Ollama:**

```yaml
embedding:
  default_provider: "ollama"
  cache_capacity: 10000
  providers:
    - name: "ollama"
      base_url: "http://localhost:11434/v1"
      model: "mxbai-embed-large"
      timeout: "30s"
      max_retries: 3
```

**Notes:**

- Caching is optional and improves performance by avoiding duplicate embedding requests.
- Values are read literally: the loader does no environment variable
  substitution, so `api_key: "${OPENAI_API_KEY}"` sends that string.
- The embedding service is required by the RAG pipeline.

---

### rag

Configures the Retrieval-Augmented Generation (RAG) pipeline for document ingestion
and semantic retrieval.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `default_chunk_strategy` | string | `"fixed"` | Chunking strategy: `"fixed"`, `"sentence"`, or `"paragraph"` |
| `default_chunk_size` | int | `512` | Target chunk size in characters |
| `default_overlap` | int | `50` | Overlapping characters/sentences between adjacent chunks |
| `max_document_size` | int64 | `0` | Max document size in bytes; 0 = unlimited |
| `default_top_k` | int | `5` | Default number of retrieval results when caller does not specify |

**Chunking strategies:**

| Strategy | Description | Use Case |
|----------|-------------|----------|
| `fixed` | Fixed-size chunks with character overlap | Prose, unstructured text (default) |
| `sentence` | Chunks split on sentence boundaries | Preserving semantic units |
| `paragraph` | Chunks split on paragraph boundaries | Essays, articles with clear paragraph structure |

**Example configuration:**

```yaml
rag:
  default_chunk_strategy: "fixed"
  default_chunk_size: 512
  default_overlap: 50
  max_document_size: 0
  default_top_k: 5
```

**Validation rules:**

- A request's own chunk setting or `top_k` wins; these keys fill only what it
  leaves unset. A key set to 0 takes the built-in default above.
- The node refuses to start when the chunker refuses the three chunk defaults
  together: `default_chunk_strategy` must be one of `"fixed"`, `"sentence"`,
  `"paragraph"`; `default_chunk_size` must be greater than 0;
  `default_overlap` must be non-negative and, for `"fixed"`, below
  `default_chunk_size`.
- `max_document_size` of 0 means unlimited.

**Notes:**

- RAG pipeline uses the embedding service to generate vectors for documents and queries.
- Chunk size significantly impacts retrieval quality; 256-1024 characters is typical.
- Overlap prevents losing context at chunk boundaries; 50+ characters is recommended.
- Document size limits protect against memory exhaustion from very large documents.

---

### tenant

Configures multi-tenant default quotas and entitlements. See
[docs/multi-tenancy/](multi-tenancy/architecture.md) for the full isolation
model.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `default_quotas` | object | see below | Limits applied to a tenant whose own quotas are unset |
| `default_entitlements` | object | see below | Entitlements applied to a tenant whose own entitlements are unset |
| `quota_reconcile_interval` | duration | `"5m"` | How often the storage-quota reconciler flushes byte counters and re-measures dedicated-volume tenants |
| `isolation_policy` | string | `""` | Cluster isolation-policy floor applied at start: `strict` or `operator-access`. Empty applies nothing. The floor tightens only: this key can set or tighten it, never loosen it; a refused change is logged and the stored floor stands |
| `signed_init_ttl` | duration | `"5m"` | How long a signed barrier-init reference (`qrdb tenant barrier-init-begin`) stays redeemable; positive and at most `5m`, so it can only shorten the default. Overridable via `QRDB_TENANT_SIGNED_INIT_TTL` |

`default_quotas` keys: `max_databases` (default `5`), `max_raft_groups`
(`0`), `max_replicas_per_group` (`3`), `max_total_replicas` (`3`),
`max_storage_bytes` (`1073741824`, 1 GiB), `max_database_size_bytes` (`0`),
`max_dedicated_wal_groups` (`0`), `system_barrier_quota` (`0`: unavailable;
`-1` unlimited; greater than 0 a byte cap), `max_sqlite_databases` (`0`:
unlimited, as is `-1`; the most sqlite-vfs databases the tenant may hold).

`default_entitlements` keys: `allowed_isolation_modes` (default
`["prefix"]`), `allow_dedicated_raft`, `allow_volume_storage`,
`allow_system_managed_barrier`, `allow_dedicated_wal`,
`allowed_barrier_modes`, `allowed_volume_pools`, `allow_replicated_audit`,
`allow_sqlite_vfs` (the tenant may create sqlite-vfs databases)
(the booleans default `false`, the lists empty).

Planned (SPEC row `system-barrier-tenant-keys`): the node key
`tenant.allow_system_barrier_keys`, default `false`, read from the file or from
`QRDB_TENANT_ALLOW_SYSTEM_BARRIER_KEYS`, with or without a file. While it is `false`,
`allow_system_managed_barrier` and a `system_barrier_quota` other than `0` are
refused here and in every grant.

**Vector namespace creation and the cluster isolation-policy floor**
([docs/multi-tenancy/architecture.md#the-isolation-policy](multi-tenancy/architecture.md#the-isolation-policy)):

- **Cluster floor is `strict`** (including a FIPS 140-3 build, which always
  tightens the floor to `strict`): vector namespace creation requires the
  authenticated identity to carry a non-system tenant. An identity resolving
  to the `system` tenant is rejected with `403 Forbidden`
  (`service.TenantRequiredError`).
- **Cluster floor is `operator-access`** (the default where no floor is set):
  un-tenanted identities pool into `system`. This is a single-tenant
  convenience, not cross-tenant isolation.

**Notes:**

- The tenant is derived from the authenticated identity, not a request header (see
  [scoping.md](scoping.md)).
- Vector namespaces are tenant-partitioned under either floor.

---

### transport

Bounds resources every API transport (REST, gRPC, the Unix domain socket,
native QUIC, MCP) admits to an unauthenticated TLS peer, before any identity
is established. These apply identically on every transport; there is no
larger-message opt-in.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_message_bytes` | int | `4194304` (4 MiB) | Caps a single request or response message any transport accepts or produces: the REST request body, the gRPC and Unix `MaxRecvMsgSize`, the QUIC wire frame payload (checked against this bound before a buffer is allocated for it), and the MCP JSON-RPC request body |
| `max_conns_per_peer` | int | `256` | Caps the number of concurrent connections a single remote IP may hold open against REST's HTTP/2 listener, gRPC, MCP, native QUIC, and REST's own HTTP/3 (QUIC) listener. A negative value means unlimited |
| `max_streams_per_conn` | int | `128` | Caps the number of concurrent streams a single QUIC connection may have open against the native QUIC transport. A negative value means unlimited |
| `client_rate_limit.rate_per_second` | float | `0` (off) | Sustained requests per second one client address may make, counted before authentication on REST, gRPC (gRPC-Web included), native QUIC, MCP, the Unix socket, MySQL, PostgreSQL and the etcd v3 listener, against one bucket per address the node's listeners share. Must be positive and finite when the limit is set |
| `client_rate_limit.burst` | int | `0` (off) | Requests one client address may make at once. Must be positive when the limit is set |
| `client_rate_limit.trusted_proxies` | []object | `[]` | Proxies whose connections may name the client they forward for. Each entry has `address`, a CIDR prefix or single address, and `header`, the one field that proxy appends to: `forwarded` (RFC 7239) or `x-forwarded-for`. Only that field is read for the proxy; the other is ignored. A request from any other peer is keyed by that peer's own address; with none listed no header is read. An entry without a known `header` is refused, as are overlapping entries naming different headers, and the list is refused when set without `rate_per_second` and `burst` |

**Example configuration:**

```yaml
transport:
  max_message_bytes: 4194304
  max_conns_per_peer: 256
  max_streams_per_conn: 128
  client_rate_limit:
    rate_per_second: 50
    burst: 100
    trusted_proxies:
      - address: 192.0.2.0/24
        header: x-forwarded-for
```

**Notes:**

- A caller with a payload larger than `max_message_bytes` splits it across
  multiple calls; there is no larger-message exception for any RPC,
  including bulk import.
- `max_conns_per_peer` has no effect on the Unix domain socket (no
  remote-IP concept). On native QUIC and REST's HTTP/3 listener it bounds
  concurrent CONNECTIONS per peer, the same as on the TCP transports;
  `max_streams_per_conn` separately bounds concurrent STREAMS within a
  single admitted QUIC connection.
- Zero resolves each field to its default; a negative `max_message_bytes`
  is refused at config validation rather than silently disabling the cap.
- `client_rate_limit` keys an IPv4 client by its address and an IPv6 client
  by its `/64` prefix (a link-local client by its `/64` on the interface it
  arrived on); every Unix-socket caller shares one bucket. A refused
  request gets 429 with `Retry-After` (REST, MCP), `ResourceExhausted` with
  RetryInfo (gRPC, Unix) or `RESOURCE_EXHAUSTED` (QUIC). The MySQL and
  PostgreSQL listeners charge a client once at connection and once per
  statement: MySQL refuses with error 1226 (`ER_USER_LIMIT_REACHED`,
  SQLSTATE `42000`), PostgreSQL with SQLSTATE `08004` at connection and
  `53400` for a statement. See
  [rate-limit/user.md](rate-limit/user.md#for-an-operator-limiting-each-client-address).

---

### import_session

Bounds a chunked bulk-import session (`ImportBegin`/`ImportAppend`/
`ImportCommit`/`ImportAbort`, see `docs/transactions/`), independently of
the per-call `transport.max_message_bytes` cap every individual chunk is
also subject to.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_session_bytes` | int64 | `67108864` (64 MiB) | Total staged bytes a single session may accumulate across all its chunks |
| `max_chunks_per_session` | int | `16384` | Chunk-count ceiling per session |
| `max_sessions_per_tenant` | int | `16` | Concurrent (not yet committed, aborted, or expired) sessions a tenant may hold open at once |
| `session_ttl_seconds` | int64 | `3600` | The session's lease TTL in seconds; renewed on every `ImportAppend`, so only an abandoned session ever expires |

**Example configuration:**

```yaml
import_session:
  max_session_bytes: 67108864
  max_chunks_per_session: 16384
  max_sessions_per_tenant: 16
  session_ttl_seconds: 3600
```

**Notes:**

- Zero or negative resolves each field to its default — there is no way to
  configure an unbounded session.
- A session over `max_session_bytes` or `max_chunks_per_session` is
  refused at the `ImportAppend` that would exceed it; the chunks already
  staged are not discarded, so a caller that lowered its chunk size can
  still commit what fits.
- An abandoned session (the caller never calls `ImportCommit` or
  `ImportAbort`) is reclaimed when `session_ttl_seconds` elapses, through
  the same lease-expiry mechanism as any other lease-bound key — see
  `docs/leases/`.

---

### observability

Configures the signals a node emits about itself (see `docs/api-server/`).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `slow_sync_threshold` | duration | `1s` | A durable sync — a Raft write-ahead-log fsync or a storage backend's sync — that takes longer logs one `WARN` (`slow raft WAL fsync` / `slow storage sync`) |

**Example configuration:**

```yaml
observability:
  slow_sync_threshold: 1s
```

**Notes:**

- `slow_sync_threshold` must be greater than zero and at most `1m`. `0`, a
  negative duration, anything above `1m` or a malformed duration is refused
  by `Config.Validate()` with a `*ValidationError` on
  `observability.slow_sync_threshold`, so `qrdbd start` and the Go SDK's node
  constructors stop before opening any storage. Unset means `1s`, etcd's
  slow-fdatasync threshold.
- It is an observation threshold for the stall signal only, NOT a durability
  knob: quicraft keeps per-entry fsync with no tunable. Every sync still
  happens; the threshold only decides which ones are logged.
- It applies to the Raft write-ahead log and to every storage backend in the
  process. `QRDB_OBSERVABILITY_SLOW_SYNC_THRESHOLD` overrides the file; there
  is no command-line flag.

---

## Configuration Loading

### Load Order

0. The YAML file is decoded **strictly** before anything else: a key that
   names no field in the `Config` schema fails the load as
   `*UnknownFieldError`, naming the key's full path (e.g.
   `databases[2].protocol`) and, where known, the file and line.
1. `DefaultConfig()` initializes all fields with production-ready defaults.
2. The YAML file (given with `--config`) overlays the defaults. Only fields
   present in the file override them.
3. `QRDB_`-prefixed environment variables override both, one for every key,
   with nested keys joined by `_` (`seal.shamir_total` →
   `QRDB_SEAL_SHAMIR_TOTAL`). An empty variable counts as not set. They are
   read with or without a file.
4. The flags given to `qrdbd start` override everything below them. Every key
   has one, named after it with dashes (`seal.shamir_total` →
   `--seal-shamir-total`).
5. With no `databases` entry, one database named `system` on
   `storage.backend` (`pebble` when that is empty) is added; then
   `Config.Validate()` runs over the result.

### Validation

After loading and merging, the configuration is validated by `Config.Validate()`.
Validation checks every field and returns one `*InvalidConfigError` with all
the errors found. Each is a `*DatabaseConfigError` for a `databases` entry, a
`*DatabaseDefaultsError` for `database_defaults`, otherwise a
`*ValidationError` containing the field path and reason. A single error reads:

```
config: validation failed for "raft.shard_id": must be greater than 0
```

Several are listed one to a line below their count, together with the unknown
keys and the environment variables whose value does not parse.

### Error Types

| Error Type           | Returned When                                              |
|-----------------------|-------------------------------------------------------------|
| `*InvalidConfigError` | Anything below except a `*LoadError` alone is wrong; it holds every error found |
| `*LoadError`          | The YAML file cannot be read or parsed                      |
| `*UnknownFieldError`  | The YAML file carries a key that names no field in the schema |
| `*ValidationError`    | A configuration field has an invalid value                   |
| `*DatabaseConfigError` | A `databases` entry has an empty or duplicate name, an unknown backend or an invalid `sql.concurrency` |

`InvalidConfigError`, `LoadError` and `ValidationError` implement `Unwrap()`
for use with `errors.Is` and `errors.As`.

A key for a feature this binary was not compiled with (e.g. `protocols.mysql`
without build tag `qrdb_mysql`) is never an `*UnknownFieldError` -- `pkg/config`
declares every field unconditionally regardless of build tags. It is refused
instead by the separate `Config.ValidateCapabilities()`, naming the missing
tag.

---

## Example Configurations

### Minimal Single-Node

The simplest deployment. Uses in-memory storage, static discovery and
auto-generated TLS, and leaves the native QUIC API off (the default).

```yaml
server:
  admin_port: 63002
  grpc_port: 63003
  host: "0.0.0.0"

raft:
  data_dir: "./data"
  shard_id: 1
  replica_id: 1
  raft_address: "127.0.0.1:63001"
  sm_type: "memory"

storage:
  backend: "memory"

tls:
  enabled: true  # ca_file/cert_file/key_file omitted: auto-generated

logging:
  level: "debug"
  format: "text"

discovery:
  method: "static"
```

### 3-Node Cluster with Static Discovery

A production cluster with three nodes using PebbleDB storage, manual TLS
certificates, and static peer discovery.

**Node 1** (`/etc/qrdb/qrdb.yaml` on `10.0.0.1`):

```yaml
server:
  admin_port: 63002
  grpc_port: 63003
  host: "0.0.0.0"

protocols:
  rest: true
  grpc: true

raft:
  data_dir: "/var/lib/qrdb"
  deployment_id: 1
  shard_id: 1
  replica_id: 1
  raft_address: "10.0.0.1:63001"
  listen_address: "0.0.0.0:63001"
  peers: "1=10.0.0.1:63001,2=10.0.0.2:63001,3=10.0.0.3:63001"
  # Identities of the other replicas: qrdbd node-identity --cert <their cert>
  member_identities: "2=spki:<node-2 identity>,3=spki:<node-3 identity>"
  snapshot_entries: 10000
  compaction_overhead: 5000
  sm_type: "pebble"
  # sm_storage: storage backend for the storage-generic state machines
  # (sm_type disk/fast): pebble (default), file, memory. Objstore is a
  # snapshot/backup tier and is refused as the hot apply path.
  # sm_storage: "pebble"

storage:
  backend: "pebble"
  cache_size: 1073741824  # 1 GB
  wal_dir: "/var/lib/qrdb/wal"
  max_open_files: 4096

tls:
  enabled: true
  ca_file: "/etc/qrdb/tls/ca.pem"
  cert_file: "/etc/qrdb/tls/node1.pem"
  key_file: "/etc/qrdb/tls/node1-key.pem"

logging:
  level: "info"
  format: "json"

discovery:
  method: "static"
```

**Node 2** (`/etc/qrdb/qrdb.yaml` on `10.0.0.2`):

```yaml
server:
  admin_port: 63002
  grpc_port: 63003
  host: "0.0.0.0"

raft:
  data_dir: "/var/lib/qrdb"
  deployment_id: 1
  shard_id: 1
  replica_id: 2
  raft_address: "10.0.0.2:63001"
  listen_address: "0.0.0.0:63001"
  peers: "1=10.0.0.1:63001,2=10.0.0.2:63001,3=10.0.0.3:63001"
  # Identities of the other replicas: qrdbd node-identity --cert <their cert>
  member_identities: "1=spki:<node-1 identity>,3=spki:<node-3 identity>"
  snapshot_entries: 10000
  compaction_overhead: 5000
  sm_type: "pebble"
  # sm_storage: storage backend for the storage-generic state machines
  # (sm_type disk/fast): pebble (default), file, memory. Objstore is a
  # snapshot/backup tier and is refused as the hot apply path.
  # sm_storage: "pebble"

storage:
  backend: "pebble"
  cache_size: 1073741824
  wal_dir: "/var/lib/qrdb/wal"
  max_open_files: 4096

tls:
  enabled: true
  ca_file: "/etc/qrdb/tls/ca.pem"
  cert_file: "/etc/qrdb/tls/node2.pem"
  key_file: "/etc/qrdb/tls/node2-key.pem"

logging:
  level: "info"
  format: "json"

discovery:
  method: "static"
```

**Node 3** (`/etc/qrdb/qrdb.yaml` on `10.0.0.3`):

```yaml
server:
  admin_port: 63002
  grpc_port: 63003
  host: "0.0.0.0"

raft:
  data_dir: "/var/lib/qrdb"
  deployment_id: 1
  shard_id: 1
  replica_id: 3
  raft_address: "10.0.0.3:63001"
  listen_address: "0.0.0.0:63001"
  peers: "1=10.0.0.1:63001,2=10.0.0.2:63001,3=10.0.0.3:63001"
  # Identities of the other replicas: qrdbd node-identity --cert <their cert>
  member_identities: "1=spki:<node-1 identity>,2=spki:<node-2 identity>"
  snapshot_entries: 10000
  compaction_overhead: 5000
  sm_type: "pebble"
  # sm_storage: storage backend for the storage-generic state machines
  # (sm_type disk/fast): pebble (default), file, memory. Objstore is a
  # snapshot/backup tier and is refused as the hot apply path.
  # sm_storage: "pebble"

storage:
  backend: "pebble"
  cache_size: 1073741824
  wal_dir: "/var/lib/qrdb/wal"
  max_open_files: 4096

tls:
  enabled: true
  ca_file: "/etc/qrdb/tls/ca.pem"
  cert_file: "/etc/qrdb/tls/node3.pem"
  key_file: "/etc/qrdb/tls/node3-key.pem"

logging:
  level: "info"
  format: "json"

discovery:
  method: "static"
```

### High-Throughput MVCC with Watches and Leases

A configuration tuned for high-throughput MVCC workloads with real-time watch
notifications, lease management, secondary indexes, and time-series data.

```yaml
server:
  admin_port: 63002
  grpc_port: 63003
  host: "0.0.0.0"

protocols:
  rest: true
  grpc: true

raft:
  data_dir: "/var/lib/qrdb"
  deployment_id: 1
  shard_id: 1
  replica_id: 1
  raft_address: "10.0.0.1:63001"
  listen_address: "0.0.0.0:63001"
  peers: "1=10.0.0.1:63001,2=10.0.0.2:63001,3=10.0.0.3:63001"
  # Identities of the other replicas: qrdbd node-identity --cert <their cert>
  member_identities: "2=spki:<node-2 identity>,3=spki:<node-3 identity>"
  snapshot_entries: 50000
  compaction_overhead: 10000
  max_in_mem_log_size: 10485760       # 10 MB per shard
  max_total_in_mem_log_size: 104857600 # 100 MB total
  sm_type: "mvcc"

storage:
  backend: "pebble"
  cache_size: 4294967296   # 4 GB block cache
  wal_dir: "/mnt/nvme/qrdb-wal"
  max_open_files: 16384

tls:
  enabled: true
  ca_file: "/etc/qrdb/tls/ca.pem"
  cert_file: "/etc/qrdb/tls/node.pem"
  key_file: "/etc/qrdb/tls/node-key.pem"

logging:
  level: "warn"
  format: "json"

discovery:
  method: "static"

watch:
  buffer_size: 4096
  max_watchers: 10000

lease:
  min_ttl: 5
  max_ttl: 86400          # 24 hours
  check_interval: 1
  checkpoint_interval: 5m
  failover_grace: 5s

index:
  max_indexes: 64

timeseries:
  default_retention: 604800  # 7 days
  max_metrics: 10000
```

**Tuning notes for this configuration:**

- **`raft.snapshot_entries: 50000`** -- Takes a snapshot every 50k entries to bound log replay time during recovery.
- **`raft.compaction_overhead: 10000`** -- Retains 10k entries after snapshot for slow followers to catch up without requiring a full snapshot transfer.
- **`raft.max_in_mem_log_size: 10485760`** -- Limits per-shard in-memory log to 10 MB, enabling rate limiting under sustained write pressure.
- **`storage.cache_size: 4294967296`** -- Allocates 4 GB to the PebbleDB block cache to minimize disk reads for hot keys.
- **`storage.wal_dir: "/mnt/nvme/qrdb-wal"`** -- Isolates WAL writes on a dedicated NVMe device to eliminate I/O contention with SSTable compaction.
- **`storage.max_open_files: 16384`** -- Raises the file descriptor limit to handle large LSM trees without thrashing.
- **`watch.buffer_size: 4096`** -- Large event buffers reduce back-pressure on the watch publisher under bursty write loads.
- **`watch.max_watchers: 10000`** -- Caps concurrent watchers to bound memory allocation.
- **`lease.max_ttl: 86400`** -- Prevents clients from acquiring leases longer than 24 hours.
- **`timeseries.default_retention: 604800`** -- Automatically expires time-series data points older than 7 days.

---

## All Keys

Every configuration key, generated from `pkg/config`. A `yaml` value in a flag
or an environment variable is a YAML list or map; `strings` are separated by
commas. Nodes of a cluster may differ in a `node` key; give a `cluster` key the
same value on every node. `qrdbd start --help` lists the flags of the `node`
keys, `--help-all` those of every key.

<!-- key table: start -->
| Key | Flag | Environment variable | Type | Default | Scope |
|---|---|---|---|---|---|
| `mode` | `--mode` | `QRDB_MODE` | string | `raft` | node |
| `server.admin_port` | `--server-admin-port` | `QRDB_SERVER_ADMIN_PORT` | int | `63002` | node |
| `server.grpc_port` | `--server-grpc-port` | `QRDB_SERVER_GRPC_PORT` | int | `63003` | node |
| `server.quic_port` | `--server-quic-port` | `QRDB_SERVER_QUIC_PORT` | int | `63004` | node |
| `server.mysql_port` | `--server-mysql-port` | `QRDB_SERVER_MYSQL_PORT` | int | `3306` | node |
| `server.pgsql_port` | `--server-pgsql-port` | `QRDB_SERVER_PGSQL_PORT` | int | `5432` | node |
| `server.host` | `--server-host` | `QRDB_SERVER_HOST` | string | `0.0.0.0` | node |
| `server.advertise_host` | `--server-advertise-host` | `QRDB_SERVER_ADVERTISE_HOST` | string |  | node |
| `server.secure_memory_budget_mib` | `--server-secure-memory-budget-mib` | `QRDB_SERVER_SECURE_MEMORY_BUDGET_MIB` | int64 | `0` | node |
| `server.grpc_web.enabled` | `--server-grpc-web-enabled` | `QRDB_SERVER_GRPC_WEB_ENABLED` | bool | `false` | node |
| `server.grpc_web.allowed_origins` | `--server-grpc-web-allowed-origins` | `QRDB_SERVER_GRPC_WEB_ALLOWED_ORIGINS` | strings |  | node |
| `server.grpc_web.allow_credentials` | `--server-grpc-web-allow-credentials` | `QRDB_SERVER_GRPC_WEB_ALLOW_CREDENTIALS` | bool | `false` | node |
| `protocols.rest` | `--protocols-rest` | `QRDB_PROTOCOLS_REST` | bool | `true` | node |
| `protocols.grpc` | `--protocols-grpc` | `QRDB_PROTOCOLS_GRPC` | bool | `true` | node |
| `protocols.quic` | `--protocols-quic` | `QRDB_PROTOCOLS_QUIC` | bool | `false` | node |
| `protocols.http3` | `--protocols-http3` | `QRDB_PROTOCOLS_HTTP3` | bool | `true` | node |
| `protocols.unix` | `--protocols-unix` | `QRDB_PROTOCOLS_UNIX` | bool | `false` | node |
| `protocols.mcp` | `--protocols-mcp` | `QRDB_PROTOCOLS_MCP` | bool | `false` | node |
| `protocols.mysql` | `--protocols-mysql` | `QRDB_PROTOCOLS_MYSQL` | bool | `false` | node |
| `protocols.postgresql` | `--protocols-postgresql` | `QRDB_PROTOCOLS_POSTGRESQL` | bool | `false` | node |
| `raft.data_dir` | `--raft-data-dir` | `QRDB_RAFT_DATA_DIR` | string | `./data` | node |
| `raft.deployment_id` | `--raft-deployment-id` | `QRDB_RAFT_DEPLOYMENT_ID` | uint64 | `1` | node |
| `raft.shard_id` | `--raft-shard-id` | `QRDB_RAFT_SHARD_ID` | uint64 | `1` | node |
| `raft.replica_id` | `--raft-replica-id` | `QRDB_RAFT_REPLICA_ID` | uint64 | `1` | node |
| `raft.raft_address` | `--raft-raft-address` | `QRDB_RAFT_RAFT_ADDRESS` | string | `127.0.0.1:63001` | node |
| `raft.listen_address` | `--raft-listen-address` | `QRDB_RAFT_LISTEN_ADDRESS` | string |  | node |
| `raft.peers` | `--raft-peers` | `QRDB_RAFT_PEERS` | string | `1=127.0.0.1:63001` | node |
| `raft.member_identities` | `--raft-member-identities` | `QRDB_RAFT_MEMBER_IDENTITIES` | string |  | node |
| `raft.join` | `--raft-join` | `QRDB_RAFT_JOIN` | bool | `false` | node |
| `raft.snapshot_entries` | `--raft-snapshot-entries` | `QRDB_RAFT_SNAPSHOT_ENTRIES` | uint64 | `0` | node |
| `raft.compaction_overhead` | `--raft-compaction-overhead` | `QRDB_RAFT_COMPACTION_OVERHEAD` | uint64 | `0` | node |
| `raft.max_in_mem_log_size` | `--raft-max-in-mem-log-size` | `QRDB_RAFT_MAX_IN_MEM_LOG_SIZE` | uint64 | `0` | node |
| `raft.max_total_in_mem_log_size` | `--raft-max-total-in-mem-log-size` | `QRDB_RAFT_MAX_TOTAL_IN_MEM_LOG_SIZE` | uint64 | `0` | node |
| `raft.sm_type` | `--raft-sm-type` | `QRDB_RAFT_SM_TYPE` | string | `pebble` | node |
| `raft.sm_backend` | `--raft-sm-backend` | `QRDB_RAFT_SM_BACKEND` | string |  | node |
| `raft.sm_storage` | `--raft-sm-storage` | `QRDB_RAFT_SM_STORAGE` | string | `pebble` | node |
| `raft.lease_read` | `--raft-lease-read` | `QRDB_RAFT_LEASE_READ` | bool | `true` | node |
| `raft.check_quorum` | `--raft-check-quorum` | `QRDB_RAFT_CHECK_QUORUM` | bool | `true` | node |
| `storage.backend` | `--storage-backend` | `QRDB_STORAGE_BACKEND` | string | `pebble` | node |
| `storage.cache_size` | `--storage-cache-size` | `QRDB_STORAGE_CACHE_SIZE` | int64 | `0` | node |
| `storage.wal_dir` | `--storage-wal-dir` | `QRDB_STORAGE_WAL_DIR` | string |  | node |
| `storage.max_open_files` | `--storage-max-open-files` | `QRDB_STORAGE_MAX_OPEN_FILES` | int | `0` | node |
| `storage.max_open_homes` | `--storage-max-open-homes` | `QRDB_STORAGE_MAX_OPEN_HOMES` | int | `128` | node |
| `storage.volume_pools` | `--storage-volume-pools` | `QRDB_STORAGE_VOLUME_POOLS` | yaml |  | node |
| `storage.allow_degraded_volume_boot` | `--storage-allow-degraded-volume-boot` | `QRDB_STORAGE_ALLOW_DEGRADED_VOLUME_BOOT` | bool | `false` | node |
| `storage.objstore.provider` | `--storage-objstore-provider` | `QRDB_STORAGE_OBJSTORE_PROVIDER` | string | `local` | node |
| `storage.objstore.settings` | `--storage-objstore-settings` | `QRDB_STORAGE_OBJSTORE_SETTINGS` | yaml |  | node |
| `storage.objstore.credentials.key_file` | `--storage-objstore-credentials-key-file` | `QRDB_STORAGE_OBJSTORE_CREDENTIALS_KEY_FILE` | string |  | node |
| `storage.objstore.credentials.secret_file` | `--storage-objstore-credentials-secret-file` | `QRDB_STORAGE_OBJSTORE_CREDENTIALS_SECRET_FILE` | string |  | node |
| `backup.destination.provider` | `--backup-destination-provider` | `QRDB_BACKUP_DESTINATION_PROVIDER` | string |  | node |
| `backup.destination.settings` | `--backup-destination-settings` | `QRDB_BACKUP_DESTINATION_SETTINGS` | yaml |  | node |
| `backup.destination.credentials.key_file` | `--backup-destination-credentials-key-file` | `QRDB_BACKUP_DESTINATION_CREDENTIALS_KEY_FILE` | string |  | node |
| `backup.destination.credentials.secret_file` | `--backup-destination-credentials-secret-file` | `QRDB_BACKUP_DESTINATION_CREDENTIALS_SECRET_FILE` | string |  | node |
| `tls.enabled` | `--tls-enabled` | `QRDB_TLS_ENABLED` | bool | `true` | node |
| `tls.ca_file` | `--tls-ca-file` | `QRDB_TLS_CA_FILE` | string |  | node |
| `tls.cert_file` | `--tls-cert-file` | `QRDB_TLS_CERT_FILE` | string |  | node |
| `tls.key_file` | `--tls-key-file` | `QRDB_TLS_KEY_FILE` | string |  | node |
| `tls.client_auth` | `--tls-client-auth` | `QRDB_TLS_CLIENT_AUTH` | string |  | node |
| `tls.additional_cas` | `--tls-additional-cas` | `QRDB_TLS_ADDITIONAL_CAS` | strings |  | node |
| `mtls.client_ca_files` | `--mtls-client-ca-files` | `QRDB_MTLS_CLIENT_CA_FILES` | strings |  | node |
| `unix.socket_path` | `--unix-socket-path` | `QRDB_UNIX_SOCKET_PATH` | string | `/var/run/qrdbd/qrdbd.sock` | node |
| `unix.peer_credentials` | `--unix-peer-credentials` | `QRDB_UNIX_PEER_CREDENTIALS` | yaml |  | node |
| `mcp.port` | `--mcp-port` | `QRDB_MCP_PORT` | int | `63005` | node |
| `mcp.endpoint` | `--mcp-endpoint` | `QRDB_MCP_ENDPOINT` | string | `/mcp` | node |
| `logging.level` | `--logging-level` | `QRDB_LOGGING_LEVEL` | string | `info` | node |
| `logging.format` | `--logging-format` | `QRDB_LOGGING_FORMAT` | string | `text` | node |
| `discovery.method` | `--discovery-method` | `QRDB_DISCOVERY_METHOD` | string | `static` | node |
| `discovery.multicast_secret` | `--discovery-multicast-secret` | `QRDB_DISCOVERY_MULTICAST_SECRET` | string |  | node |
| `discovery.multicast_group` | `--discovery-multicast-group` | `QRDB_DISCOVERY_MULTICAST_GROUP` | string | `239.255.77.77:63777` | node |
| `discovery.dns_domain` | `--discovery-dns-domain` | `QRDB_DISCOVERY_DNS_DOMAIN` | string |  | node |
| `discovery.dns_service` | `--discovery-dns-service` | `QRDB_DISCOVERY_DNS_SERVICE` | string | `_raft` | node |
| `discovery.dns_proto` | `--discovery-dns-proto` | `QRDB_DISCOVERY_DNS_PROTO` | string | `_udp` | node |
| `discovery.token_endpoint` | `--discovery-token-endpoint` | `QRDB_DISCOVERY_TOKEN_ENDPOINT` | string |  | node |
| `discovery.token` | `--discovery-token` | `QRDB_DISCOVERY_TOKEN` | string |  | node |
| `discovery.token_cluster_size` | `--discovery-token-cluster-size` | `QRDB_DISCOVERY_TOKEN_CLUSTER_SIZE` | int | `0` | node |
| `discovery.allow_insecure_token_http` | `--discovery-allow-insecure-token-http` | `QRDB_DISCOVERY_ALLOW_INSECURE_TOKEN_HTTP` | bool | `false` | node |
| `discovery.min_peers` | `--discovery-min-peers` | `QRDB_DISCOVERY_MIN_PEERS` | int | `3` | node |
| `discovery.dynamic_membership` | `--discovery-dynamic-membership` | `QRDB_DISCOVERY_DYNAMIC_MEMBERSHIP` | bool | `false` | node |
| `observability.slow_sync_threshold` | `--observability-slow-sync-threshold` | `QRDB_OBSERVABILITY_SLOW_SYNC_THRESHOLD` | string | `1s` | node |
| `replica_forwarding.enabled` | `--replica-forwarding-enabled` | `QRDB_REPLICA_FORWARDING_ENABLED` | bool | `true` | cluster |
| `replica_forwarding.timeout` | `--replica-forwarding-timeout` | `QRDB_REPLICA_FORWARDING_TIMEOUT` | string | `10s` | cluster |
| `mvcc.enabled` | `--mvcc-enabled` | `QRDB_MVCC_ENABLED` | bool | `true` | cluster |
| `watch.enabled` | `--watch-enabled` | `QRDB_WATCH_ENABLED` | bool | `true` | cluster |
| `watch.buffer_size` | `--watch-buffer-size` | `QRDB_WATCH_BUFFER_SIZE` | int | `1024` | node |
| `watch.max_watchers` | `--watch-max-watchers` | `QRDB_WATCH_MAX_WATCHERS` | int | `0` | node |
| `lease.enabled` | `--lease-enabled` | `QRDB_LEASE_ENABLED` | bool | `true` | cluster |
| `lease.min_ttl` | `--lease-min-ttl` | `QRDB_LEASE_MIN_TTL` | int64 | `5` | cluster |
| `lease.max_ttl` | `--lease-max-ttl` | `QRDB_LEASE_MAX_TTL` | int64 | `0` | cluster |
| `lease.check_interval` | `--lease-check-interval` | `QRDB_LEASE_CHECK_INTERVAL` | int64 | `1` | cluster |
| `lease.checkpoint_interval` | `--lease-checkpoint-interval` | `QRDB_LEASE_CHECKPOINT_INTERVAL` | string | `5m` | cluster |
| `lease.failover_grace` | `--lease-failover-grace` | `QRDB_LEASE_FAILOVER_GRACE` | string | `5s` | cluster |
| `index.max_indexes` | `--index-max-indexes` | `QRDB_INDEX_MAX_INDEXES` | int | `0` | cluster |
| `timeseries.default_retention` | `--timeseries-default-retention` | `QRDB_TIMESERIES_DEFAULT_RETENTION` | int64 | `0` | cluster |
| `timeseries.max_metrics` | `--timeseries-max-metrics` | `QRDB_TIMESERIES_MAX_METRICS` | int | `0` | cluster |
| `write_mode.default` | `--write-mode-default` | `QRDB_WRITE_MODE_DEFAULT` | string | `sync` | cluster |
| `write_mode.batch.max_size` | `--write-mode-batch-max-size` | `QRDB_WRITE_MODE_BATCH_MAX_SIZE` | int | `1000` | cluster |
| `write_mode.batch.flush_interval_ms` | `--write-mode-batch-flush-interval-ms` | `QRDB_WRITE_MODE_BATCH_FLUSH_INTERVAL_MS` | int | `50` | cluster |
| `write_mode.batch.queue_size` | `--write-mode-batch-queue-size` | `QRDB_WRITE_MODE_BATCH_QUEUE_SIZE` | int | `10000` | cluster |
| `auth.enabled` | `--auth-enabled` | `QRDB_AUTH_ENABLED` | bool | `true` | node |
| `auth.admin_username` | `--auth-admin-username` | `QRDB_AUTH_ADMIN_USERNAME` | string | `admin` | node |
| `auth.default_tenant` | `--auth-default-tenant` | `QRDB_AUTH_DEFAULT_TENANT` | string | `system` | node |
| `auth.cert_ttl` | `--auth-cert-ttl` | `QRDB_AUTH_CERT_TTL` | string | `8760h` | cluster |
| `auth.invitation_ttl` | `--auth-invitation-ttl` | `QRDB_AUTH_INVITATION_TTL` | string | `24h` | cluster |
| `auth.registration_mode` | `--auth-registration-mode` | `QRDB_AUTH_REGISTRATION_MODE` | string | `invite_only` | cluster |
| `auth.pending_user_sweep_interval` | `--auth-pending-user-sweep-interval` | `QRDB_AUTH_PENDING_USER_SWEEP_INTERVAL` | string | `1m` | cluster |
| `auth.invitation_require_key_pin` | `--auth-invitation-require-key-pin` | `QRDB_AUTH_INVITATION_REQUIRE_KEY_PIN` | bool | `false` | cluster |
| `auth.invitation_redeem_limit.per_source.rate_per_second` | `--auth-invitation-redeem-limit-per-source-rate-per-second` | `QRDB_AUTH_INVITATION_REDEEM_LIMIT_PER_SOURCE_RATE_PER_SECOND` | float64 | `0.1` | cluster |
| `auth.invitation_redeem_limit.per_source.burst` | `--auth-invitation-redeem-limit-per-source-burst` | `QRDB_AUTH_INVITATION_REDEEM_LIMIT_PER_SOURCE_BURST` | int | `5` | cluster |
| `auth.invitation_redeem_limit.per_tenant.rate_per_second` | `--auth-invitation-redeem-limit-per-tenant-rate-per-second` | `QRDB_AUTH_INVITATION_REDEEM_LIMIT_PER_TENANT_RATE_PER_SECOND` | float64 | `1` | cluster |
| `auth.invitation_redeem_limit.per_tenant.burst` | `--auth-invitation-redeem-limit-per-tenant-burst` | `QRDB_AUTH_INVITATION_REDEEM_LIMIT_PER_TENANT_BURST` | int | `30` | cluster |
| `auth.perm_cache_ttl` | `--auth-perm-cache-ttl` | `QRDB_AUTH_PERM_CACHE_TTL` | int | `30` | cluster |
| `auth.revocation_cache_ttl` | `--auth-revocation-cache-ttl` | `QRDB_AUTH_REVOCATION_CACHE_TTL` | string | `30s` | cluster |
| `auth.separation_of_duties` | `--auth-separation-of-duties` | `QRDB_AUTH_SEPARATION_OF_DUTIES` | bool | `false` | cluster |
| `auth.so_dual_factor` | `--auth-so-dual-factor` | `QRDB_AUTH_SO_DUAL_FACTOR` | bool | `false` | cluster |
| `auth.cluster_trust_domain` | `--auth-cluster-trust-domain` | `QRDB_AUTH_CLUSTER_TRUST_DOMAIN` | string | `qrdb.cluster` | node |
| `auth.peer_admin_urls` | `--auth-peer-admin-urls` | `QRDB_AUTH_PEER_ADMIN_URLS` | yaml |  | node |
| `auth.audit_failure_policy` | `--auth-audit-failure-policy` | `QRDB_AUTH_AUDIT_FAILURE_POLICY` | string | `fail-closed` | node |
| `auth.mtls_binding_policy` | `--auth-mtls-binding-policy` | `QRDB_AUTH_MTLS_BINDING_POLICY` | string | `required` | node |
| `auth.abac.enabled` | `--auth-abac-enabled` | `QRDB_AUTH_ABAC_ENABLED` | bool | `false` | node |
| `auth.abac.policy_dir` | `--auth-abac-policy-dir` | `QRDB_AUTH_ABAC_POLICY_DIR` | string |  | node |
| `cors.allowed_origins` | `--cors-allowed-origins` | `QRDB_CORS_ALLOWED_ORIGINS` | strings |  | node |
| `cors.allowed_headers` | `--cors-allowed-headers` | `QRDB_CORS_ALLOWED_HEADERS` | strings | `Authorization,Content-Type` | node |
| `cors.max_age` | `--cors-max-age` | `QRDB_CORS_MAX_AGE` | int | `3600` | node |
| `cors.allow_credentials` | `--cors-allow-credentials` | `QRDB_CORS_ALLOW_CREDENTIALS` | bool | `false` | node |
| `sql.default_database` | `--sql-default-database` | `QRDB_SQL_DEFAULT_DATABASE` | string | `qrdb` | cluster |
| `sql.max_connections` | `--sql-max-connections` | `QRDB_SQL_MAX_CONNECTIONS` | int | `100` | cluster |
| `sql.query_timeout` | `--sql-query-timeout` | `QRDB_SQL_QUERY_TIMEOUT` | string | `30s` | cluster |
| `sql.wait_timeout` | `--sql-wait-timeout` | `QRDB_SQL_WAIT_TIMEOUT` | string | `8h` | cluster |
| `sql.write_timeout` | `--sql-write-timeout` | `QRDB_SQL_WRITE_TIMEOUT` | string | `60s` | cluster |
| `codec.storage_codec` | `--codec-storage-codec` | `QRDB_CODEC_STORAGE_CODEC` | string | `msgpack` | node |
| `codec.wire_codec` | `--codec-wire-codec` | `QRDB_CODEC_WIRE_CODEC` | string | `json` | cluster |
| `codec.use_optimized` | `--codec-use-optimized` | `QRDB_CODEC_USE_OPTIMIZED` | bool | `true` | cluster |
| `seal.enabled` | `--seal-enabled` | `QRDB_SEAL_ENABLED` | bool | `true` | node |
| `seal.strategy` | `--seal-strategy` | `QRDB_SEAL_STRATEGY` | string | `none` | node |
| `seal.root_key_path` | `--seal-root-key-path` | `QRDB_SEAL_ROOT_KEY_PATH` | string | `__sys:seal/root_key` | node |
| `seal.shamir_threshold` | `--seal-shamir-threshold` | `QRDB_SEAL_SHAMIR_THRESHOLD` | int | `0` | node |
| `seal.shamir_total` | `--seal-shamir-total` | `QRDB_SEAL_SHAMIR_TOTAL` | int | `0` | node |
| `seal.share_ttl` | `--seal-share-ttl` | `QRDB_SEAL_SHARE_TTL` | string | `15m` | node |
| `seal.credential_strategy` | `--seal-credential-strategy` | `QRDB_SEAL_CREDENTIAL_STRATEGY` | string | `barrier` | node |
| `seal.credential_rotation_check_period` | `--seal-credential-rotation-check-period` | `QRDB_SEAL_CREDENTIAL_ROTATION_CHECK_PERIOD` | string | `1m` | node |
| `seal.cluster_lease` | `--seal-cluster-lease` | `QRDB_SEAL_CLUSTER_LEASE` | string | `15s` | node |
| `seal.cluster_poll_interval` | `--seal-cluster-poll-interval` | `QRDB_SEAL_CLUSTER_POLL_INTERVAL` | string | `1s` | node |
| `seal.cluster_ack_timeout` | `--seal-cluster-ack-timeout` | `QRDB_SEAL_CLUSTER_ACK_TIMEOUT` | string | `5s` | node |
| `seal.drain_timeout` | `--seal-drain-timeout` | `QRDB_SEAL_DRAIN_TIMEOUT` | string | `10s` | node |
| `seal.migration_credentials_dir` | `--seal-migration-credentials-dir` | `QRDB_SEAL_MIGRATION_CREDENTIALS_DIR` | string |  | node |
| `bootstrap.noise_key` | `--bootstrap-noise-key` | `QRDB_BOOTSTRAP_NOISE_KEY` | string |  | node |
| `bootstrap.p256_key` | `--bootstrap-p256-key` | `QRDB_BOOTSTRAP_P256_KEY` | string |  | node |
| `bootstrap.noise_addr` | `--bootstrap-noise-addr` | `QRDB_BOOTSTRAP_NOISE_ADDR` | string |  | node |
| `bootstrap.noise_port` | `--bootstrap-noise-port` | `QRDB_BOOTSTRAP_NOISE_PORT` | int | `63006` | node |
| `bootstrap.noise_host` | `--bootstrap-noise-host` | `QRDB_BOOTSTRAP_NOISE_HOST` | string |  | node |
| `bootstrap.spki_pin` | `--bootstrap-spki-pin` | `QRDB_BOOTSTRAP_SPKI_PIN` | string |  | node |
| `bootstrap.dane_dns` | `--bootstrap-dane-dns` | `QRDB_BOOTSTRAP_DANE_DNS` | string |  | node |
| `bootstrap.dane_dot` | `--bootstrap-dane-dot` | `QRDB_BOOTSTRAP_DANE_DOT` | bool | `false` | node |
| `bootstrap.direct_url` | `--bootstrap-direct-url` | `QRDB_BOOTSTRAP_DIRECT_URL` | string |  | node |
| `bootstrap.addr` | `--bootstrap-addr` | `QRDB_BOOTSTRAP_ADDR` | string |  | node |
| `bootstrap.join_addr` | `--bootstrap-join-addr` | `QRDB_BOOTSTRAP_JOIN_ADDR` | string |  | node |
| `bootstrap.join_key` | `--bootstrap-join-key` | `QRDB_BOOTSTRAP_JOIN_KEY` | string |  | node |
| `bootstrap.join_p256_key` | `--bootstrap-join-p256-key` | `QRDB_BOOTSTRAP_JOIN_P256_KEY` | string |  | node |
| `bootstrap.join_http_url` | `--bootstrap-join-http-url` | `QRDB_BOOTSTRAP_JOIN_HTTP_URL` | string |  | node |
| `bootstrap.join_token_file` | `--bootstrap-join-token-file` | `QRDB_BOOTSTRAP_JOIN_TOKEN_FILE` | string |  | node |
| `bootstrap.join_token_env` | `--bootstrap-join-token-env` | `QRDB_BOOTSTRAP_JOIN_TOKEN_ENV` | string |  | node |
| `bootstrap.join_approval_poll_interval` | `--bootstrap-join-approval-poll-interval` | `QRDB_BOOTSTRAP_JOIN_APPROVAL_POLL_INTERVAL` | duration | `15s` | node |
| `cluster_join.enabled` | `--cluster-join-enabled` | `QRDB_CLUSTER_JOIN_ENABLED` | bool | `false` | node |
| `cluster_join.listen_host` | `--cluster-join-listen-host` | `QRDB_CLUSTER_JOIN_LISTEN_HOST` | string |  | node |
| `cluster_join.listen_port` | `--cluster-join-listen-port` | `QRDB_CLUSTER_JOIN_LISTEN_PORT` | int | `63007` | node |
| `databases` | `--databases` | `QRDB_DATABASES` | yaml | `[{name: system, backend: pebble}]` | node |
| `database_defaults.backend` | `--database-defaults-backend` | `QRDB_DATABASE_DEFAULTS_BACKEND` | string |  | cluster |
| `database_defaults.replicas` | `--database-defaults-replicas` | `QRDB_DATABASE_DEFAULTS_REPLICAS` | int | `1` | cluster |
| `database_defaults.raft.cluster_mode` | `--database-defaults-raft-cluster-mode` | `QRDB_DATABASE_DEFAULTS_RAFT_CLUSTER_MODE` | string | `none` | cluster |
| `database_defaults.raft.state_storage` | `--database-defaults-raft-state-storage` | `QRDB_DATABASE_DEFAULTS_RAFT_STATE_STORAGE` | string | `pebble` | cluster |
| `embedding.default_provider` | `--embedding-default-provider` | `QRDB_EMBEDDING_DEFAULT_PROVIDER` | string |  | node |
| `embedding.cache_capacity` | `--embedding-cache-capacity` | `QRDB_EMBEDDING_CACHE_CAPACITY` | int | `0` | cluster |
| `embedding.providers` | `--embedding-providers` | `QRDB_EMBEDDING_PROVIDERS` | yaml |  | node |
| `rag.default_chunk_strategy` | `--rag-default-chunk-strategy` | `QRDB_RAG_DEFAULT_CHUNK_STRATEGY` | string | `fixed` | cluster |
| `rag.default_chunk_size` | `--rag-default-chunk-size` | `QRDB_RAG_DEFAULT_CHUNK_SIZE` | int | `512` | cluster |
| `rag.default_overlap` | `--rag-default-overlap` | `QRDB_RAG_DEFAULT_OVERLAP` | int | `50` | cluster |
| `rag.max_document_size` | `--rag-max-document-size` | `QRDB_RAG_MAX_DOCUMENT_SIZE` | int64 | `0` | cluster |
| `rag.default_top_k` | `--rag-default-top-k` | `QRDB_RAG_DEFAULT_TOP_K` | int | `5` | cluster |
| `tenant.default_quotas.max_databases` | `--tenant-default-quotas-max-databases` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_DATABASES` | int64 | `5` | cluster |
| `tenant.default_quotas.max_raft_groups` | `--tenant-default-quotas-max-raft-groups` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_RAFT_GROUPS` | int64 | `0` | cluster |
| `tenant.default_quotas.max_replicas_per_group` | `--tenant-default-quotas-max-replicas-per-group` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_REPLICAS_PER_GROUP` | int64 | `3` | cluster |
| `tenant.default_quotas.max_total_replicas` | `--tenant-default-quotas-max-total-replicas` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_TOTAL_REPLICAS` | int64 | `3` | cluster |
| `tenant.default_quotas.max_storage_bytes` | `--tenant-default-quotas-max-storage-bytes` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_STORAGE_BYTES` | int64 | `1073741824` | cluster |
| `tenant.default_quotas.max_database_size_bytes` | `--tenant-default-quotas-max-database-size-bytes` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_DATABASE_SIZE_BYTES` | int64 | `0` | cluster |
| `tenant.default_quotas.max_dedicated_wal_groups` | `--tenant-default-quotas-max-dedicated-wal-groups` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_DEDICATED_WAL_GROUPS` | int64 | `0` | cluster |
| `tenant.default_quotas.max_sqlite_databases` | `--tenant-default-quotas-max-sqlite-databases` | `QRDB_TENANT_DEFAULT_QUOTAS_MAX_SQLITE_DATABASES` | int64 | `0` | cluster |
| `tenant.default_quotas.system_barrier_quota` | `--tenant-default-quotas-system-barrier-quota` | `QRDB_TENANT_DEFAULT_QUOTAS_SYSTEM_BARRIER_QUOTA` | int64 | `0` | cluster |
| `tenant.default_entitlements.allowed_isolation_modes` | `--tenant-default-entitlements-allowed-isolation-modes` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOWED_ISOLATION_MODES` | strings | `prefix` | cluster |
| `tenant.default_entitlements.allow_dedicated_raft` | `--tenant-default-entitlements-allow-dedicated-raft` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOW_DEDICATED_RAFT` | bool | `false` | cluster |
| `tenant.default_entitlements.allow_volume_storage` | `--tenant-default-entitlements-allow-volume-storage` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOW_VOLUME_STORAGE` | bool | `false` | cluster |
| `tenant.default_entitlements.allow_system_managed_barrier` | `--tenant-default-entitlements-allow-system-managed-barrier` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOW_SYSTEM_MANAGED_BARRIER` | bool | `false` | cluster |
| `tenant.default_entitlements.allow_dedicated_wal` | `--tenant-default-entitlements-allow-dedicated-wal` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOW_DEDICATED_WAL` | bool | `false` | cluster |
| `tenant.default_entitlements.allow_sqlite_vfs` | `--tenant-default-entitlements-allow-sqlite-vfs` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOW_SQLITE_VFS` | bool | `false` | cluster |
| `tenant.default_entitlements.allowed_barrier_modes` | `--tenant-default-entitlements-allowed-barrier-modes` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOWED_BARRIER_MODES` | strings |  | cluster |
| `tenant.default_entitlements.allowed_volume_pools` | `--tenant-default-entitlements-allowed-volume-pools` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOWED_VOLUME_POOLS` | strings |  | cluster |
| `tenant.default_entitlements.allow_replicated_audit` | `--tenant-default-entitlements-allow-replicated-audit` | `QRDB_TENANT_DEFAULT_ENTITLEMENTS_ALLOW_REPLICATED_AUDIT` | bool | `false` | cluster |
| `tenant.quota_reconcile_interval` | `--tenant-quota-reconcile-interval` | `QRDB_TENANT_QUOTA_RECONCILE_INTERVAL` | string | `5m` | cluster |
| `tenant.isolation_policy` | `--tenant-isolation-policy` | `QRDB_TENANT_ISOLATION_POLICY` | string |  | cluster |
| `tenant.signed_init_ttl` | `--tenant-signed-init-ttl` | `QRDB_TENANT_SIGNED_INIT_TTL` | string | `5m` | node |
| `transport.max_message_bytes` | `--transport-max-message-bytes` | `QRDB_TRANSPORT_MAX_MESSAGE_BYTES` | int | `4194304` | node |
| `transport.max_conns_per_peer` | `--transport-max-conns-per-peer` | `QRDB_TRANSPORT_MAX_CONNS_PER_PEER` | int | `256` | node |
| `transport.max_streams_per_conn` | `--transport-max-streams-per-conn` | `QRDB_TRANSPORT_MAX_STREAMS_PER_CONN` | int | `128` | node |
| `transport.client_rate_limit.rate_per_second` | `--transport-client-rate-limit-rate-per-second` | `QRDB_TRANSPORT_CLIENT_RATE_LIMIT_RATE_PER_SECOND` | float64 | `0` | node |
| `transport.client_rate_limit.burst` | `--transport-client-rate-limit-burst` | `QRDB_TRANSPORT_CLIENT_RATE_LIMIT_BURST` | int | `0` | node |
| `transport.client_rate_limit.trusted_proxies` | `--transport-client-rate-limit-trusted-proxies` | `QRDB_TRANSPORT_CLIENT_RATE_LIMIT_TRUSTED_PROXIES` | yaml |  | node |
| `import_session.max_session_bytes` | `--import-session-max-session-bytes` | `QRDB_IMPORT_SESSION_MAX_SESSION_BYTES` | int64 | `67108864` | cluster |
| `import_session.max_chunks_per_session` | `--import-session-max-chunks-per-session` | `QRDB_IMPORT_SESSION_MAX_CHUNKS_PER_SESSION` | int | `16384` | cluster |
| `import_session.max_sessions_per_tenant` | `--import-session-max-sessions-per-tenant` | `QRDB_IMPORT_SESSION_MAX_SESSIONS_PER_TENANT` | int | `16` | cluster |
| `import_session.session_ttl_seconds` | `--import-session-session-ttl-seconds` | `QRDB_IMPORT_SESSION_SESSION_TTL_SECONDS` | int64 | `3600` | cluster |
<!-- key table: end -->

---

## Port Summary

The authoritative table — every listener, its protocol, whether it is on by
default, and who must reach it — is
[Network ports](clustering/user.md#network-ports) in the clustering feature
folder. The configuration fields that move each one:

| Service | Default Port | Configuration Field |
|---------|-------------|---------------------|
| Raft | 63001 | `raft.listen_address` / `raft.raft_address` |
| REST/admin (HTTPS + HTTP/3) | 63002 | `server.admin_port` |
| gRPC | 63003 | `server.grpc_port` |
| Native QUIC | 63004 | `server.quic_port` |
| MCP | 63005 | `mcp.port` |
| Noise trust anchor | 63006 | `bootstrap.noise_port` |
| CSR join (Noise_NK) | 63007 | `cluster_join.listen_port` |
| MySQL | 3306 | `server.mysql_port` |
| PostgreSQL | 5432 | `server.pgsql_port` |
| etcd | none; `qrdb database create --etcd` uses `localhost:2379` | `databases[].etcd.listen_addr` |
