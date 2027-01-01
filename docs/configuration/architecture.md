# Configuration — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

How the daemon is configured: the load order, the validation contract, and the
sections that exist.

## Problem

A store with six transports, four storage backends, two run modes, a dozen
build-tag-gated features and a barrier has a large configuration surface. A
config system that silently ignores an unrecognized or impossible setting turns
every misconfiguration into a production surprise.

## Shape chosen

**Four layers, in one order, then validate everything.**

1. `DefaultConfig()` initializes all fields with production-ready defaults.
2. The YAML file (if provided via `--config`) is unmarshaled on top of the defaults. Only fields present in the YAML file override the defaults.
3. `QRDB_`-prefixed environment variables override the file. Every key in `DefaultConfig()` is registered with Viper before the file is merged, so its env var works whether or not the file mentions the key. A key the default configuration leaves out (`backup`, `database_defaults`, `storage.volume_pools`, `storage.allow_degraded_volume_boot`, `storage.objstore`, `unix.peer_credentials`) is read from the environment only when the file names it, and an entry of a list has no variable of its own. The variable name is the key path upper-cased with separators as underscores (`server.host` -> `QRDB_SERVER_HOST`).
4. CLI flags that are explicitly set override everything below them.

**Only fields present in the YAML override the defaults**, and only flags
explicitly set override the layers below. A flag left at its own default does
not silently overwrite a YAML or environment value.

Layer 3 lives inside `config.Load`, which the daemon calls only when `--config`
names a file. A daemon started with no config file therefore resolves from
defaults and flags alone; environment overrides need a file, even an otherwise
empty one. The SPEC row stored-configuration moves the environment layer into
the one loader, which reads it with or without a file
([below](#what-the-spec-row-stored-configuration-changes)).

### Infrastructure values are never literals

Bind hosts, ports and advertised/peer addresses come from the config path above. A
literal in non-test code is a defect **unless it is the defaults-layer value
that path overrides** — `config.DefaultServerHost` is such a value, and it is
the single source both `DefaultConfig()` and the `--host` flag default read.

Two shapes follow from it:

- **The resolved value reaches the consumer.** `server.host` is not merely
  defined and validated; `cmd/qrdbd` puts it in the `*config.Config` handed to
  `server.New`, and every listener joins that field with its port.
- **Where a value is genuinely absent, fail closed.** `clusterenroll` returns
  `*MissingBindHostError` rather than binding the enrollment listener somewhere
  the operator did not ask for, and `*MissingAdminPortError` rather than
  completing a bootstrap URL with a guessed port.

Before any of that, `config.Load` decodes the file **strictly**: a key that
names no field anywhere in the `Config` schema fails the load rather than
being silently dropped. The check walks the YAML document tree against the
same struct tags Viper's own decode step reads, so the known-key set can
never drift from what `Load` actually honors into a second, separately
maintained list.

After merging, `config.Load` runs `Config.Validate()`, which returns the first
error it finds, normally a `*ValidationError` carrying the field path and the
reason:

```
config: validation failed for "raft.shard_id": must be greater than 0
```

### Error types

| Error | Returned when |
|---|---|
| `*LoadError` | the YAML file cannot be read or parsed |
| `*UnknownFieldError` | the YAML file carries a key that names no field in the schema |
| `*ValidationError` | a field has an invalid value |
| `*DatabaseConfigError` | a `databases[]` entry is invalid, for example a missing or duplicate name |
| `*DatabaseDefaultsError` | a `database_defaults` field has an invalid value |

All implement `error`; `LoadError` and `ValidationError` also implement
`Unwrap()` for `errors.Is` and `errors.As`.

### Unknown keys are refused, not dropped

A config carrying a stale or misspelled key must fail to load, naming the key.
Precedence is **build tag > run mode > config** for *values* config asks for
beyond what the mode or binary allow (see "Alternatives rejected" below); the
schema check is the matching gate for *keys* the schema never defined.

A key for a feature this binary was not compiled with (e.g. `protocols.mysql`
without build tag `qrdb_mysql`) is **not** an unknown key: `pkg/config`
declares every field unconditionally regardless of build tags, so the schema
check passes and `Config.ValidateCapabilities` refuses it by name instead,
keeping the two gates — schema shape and build-tag availability — separate.

### The separate capability gate

`Config.ValidateCapabilities` is a **deliberately separate** check, called by
the composition roots rather than by `Validate()`. It fails the boot when a
feature is enabled whose build tag is absent, **naming the tag**.

Keeping it separate is the point: pure configuration validation stays
**build-independent**, so the same config file is valid or invalid regardless of
how a particular binary was compiled. Only composition knows which tags are
present.

### Alternatives rejected

- **Ignoring unknown or impossible settings.** Rejected both ways: config
  asking for more than the mode or the binary allows is a **validation error,
  never a silent no-op** — see [../run-modes/](../run-modes/architecture.md) —
  and a key the schema never defined at all is a load error.
- **Folding the capability check into `Validate()`.** Rejected on the
  build-independence argument above.

## Sections

`mode`, `server`, `protocols`, `raft`, `storage`, `tls`, `mtls`, `unix`, `mcp`,
`logging`, `discovery`, `observability`, `replica_forwarding`, `mvcc`, `watch`,
`lease`, `index`, `timeseries`, `write_mode`, `auth`, `cors`, `sql`, `codec`,
`seal`, `bootstrap`, `cluster_join`, `databases` (with per-database `mysql`,
`postgresql`, `etcd`, `objstore` and `sql.concurrency` — flat on the entry, no `protocol`
wrapper field), `database_defaults`, `backup`, `embedding` (with
`EmbeddingProviderConfig`), `rag`, `tenant`, `transport` and `import_session`.
There is no `audit:` section — audit logging is always on and is not
configured; see [../audit/](../audit/architecture.md). See
[../etcd-compatibility/](../etcd-compatibility/architecture.md) for the
per-database `etcd` block's own validation (engine/backend/build-tag
requirements) and the CLI/API verbs (`qrdb database create --etcd` /
`update-etcd`) that set it without a restart.

Each is documented in its own feature folder; the complete field-by-field
reference with defaults is [12-configuration.md](../12-configuration.md).

The loader validates `write_mode`, but `qrdbd` does not act on it.

## Default ports

The authoritative listener table — port, transport protocol, on by default, and
who must reach it — is [Network ports](../clustering/user.md#network-ports).
Configuration owns only the fields that move each listener: `raft.raft_address`
(63001; `raft.listen_address` overrides the bind address), `server.admin_port` (63002), `server.grpc_port` (63003),
`server.quic_port` (63004), `mcp.port` (63005), `bootstrap.noise_port` (63006),
`cluster_join.listen_port` (63007), `server.mysql_port` (3306),
`server.pgsql_port` (5432) and the per-database `databases[].etcd.listen_addr` (no default; `qrdb database
create --etcd` uses `localhost:2379`).

## Trust boundaries

- **`qrdbd`'s configuration carries no secret reference.** An embedding
  application's protected fields resolve `credential://` or `literal://`
  references into enclave-backed values at boot, and **fail closed** if they
  cannot — see
  [../credentials/](../credentials/architecture.md#secret-resolution).
- **TLS and auth are mandatory for the SQL wire protocols.** `Validate`
  refuses a configuration that enables `protocols.mysql` or
  `protocols.postgresql` with `tls.enabled` or `auth.enabled` false, so the
  node does not start (`*ValidationError` on `tls.enabled` or `auth.enabled`).
- **TLS and auth are mandatory for the etcd protocol**; its listener refuses
  to start without them (`AuthRequiredError`).
- **A multicast discovery secret has no default.** Without an operator-chosen
  PSK the method does not run — see [../clustering/](../clustering/).

## What the SPEC row stored-configuration changes

**Not built.** This is the design the SPEC row stored-configuration is built
to. Until a slice of it
ships, the rest of this page is what runs.

- **One declaration per key.** The struct field is the declaration: its tags
  carry the name, the default, the scope (`node` or `cluster`) and when a
  change applies (`restart` or `live`). The registry is built from the struct
  at start. Flags, environment names and the field reference are generated
  from it, so none of them is kept by hand.
- **The environment is read with or without a file.** The environment layer
  is part of the one loader, not of reading the file.
- **Every key has one generated flag**, named from the key. The hand-written
  flags and the code that copies between flags and configuration go.
- **Validation reports every error**, not the first.
- **Cluster keys are held in the replicated system store.** A cluster key is
  read from the file, the environment and flags only as a seed, once per key:
  the first time a leader starts with a cluster key that has no stored record
  it writes one, holding the value given or "not set", which means the running
  release's default. From then on the stored value is the value on every
  node, and one start-up log line names every key whose file, environment or
  flag value differs from it, without the value. A key a node needs before
  its system store opens stays a node key and is read on every start.
- **Cluster keys change at run time.** One settings service (get, set, clear,
  list, show, history, rollback) is served on every transport and by
  `qrdb config`, under its own permissions and audited. A `restart` key takes
  effect at a node's next start; a `live` key has a handler and every node
  applies the change when it commits.
- **The separation-of-duties posture and the tenant isolation floor are
  cluster keys.** The floor's validation lets a change only tighten it.
- **A layer above keeps no loader.** The registry, the loader and the
  settings client are exported in `sdk/go`; a host registers its own struct
  and names its environment prefix.

## What this feature deliberately does not do

- **No separate bind host per protocol.** All API listeners share
  `server.host`. The two Noise NK listeners are the exceptions
  (`bootstrap.noise_host`, `cluster_join.listen_host`), because they serve a
  different trust boundary: a joining node reaches them before it holds any
  credential.
- **No config-driven database creation beyond the `databases:` block.**
