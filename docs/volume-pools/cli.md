# Volume Pools — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.
>
> Each verb below runs on every transport through the root `--transport`
> flag, documented in [../key-value/cli.md](../key-value/cli.md#global-flags).

Command group: `qrdb volume-pool`. This is a qrdb-owned control-plane group,
like `cluster` and `rebalance`. The tenant verbs that touch pools are in the
`tenant` group.

Every verb here needs a `system`-tenant identity holding the matching
`volume_pools:*` permission (see [api.md](api.md)).

Output formats: `--output table` (default), `json` or `yaml`, as elsewhere.

Exit codes:

| Code | Meaning |
|---|---|
| `0` | success |
| `1` | the server refused the request, or a usage error; the error is printed |

## `qrdb volume-pool list`

Lists every pool in the catalog with its capacity, reservation, usage, tenant
count and a per-node health summary. No arguments or flags beyond the global
ones.

```bash
qrdb volume-pool list
```

```
NAME   PROVIDER  CAPACITY  RESERVED  USED    TENANTS  NODES (ready/locked/unavail/unmapped)
fast   dir       2.0 TiB   200 GiB   50 GiB  3        3/0/0/0
vault  luks2     4.0 TiB   1.0 TiB   310 GiB 2        2/1/0/0
```

## `qrdb volume-pool get <pool>`

Inspects one pool, with one row per node: the provider state (`unmapped` when
the node does not map the pool), size, free space, when the node reported, and
the provider's detail text.

| Argument | Required | Meaning |
|---|---|---|
| `<pool>` | yes | the pool name |

```bash
qrdb volume-pool get vault
```

A node that has not reported within the lease TTL is shown as `no report`,
never with stale numbers.

## `qrdb volume-pool protection <pool>`

Reports how the pool's volumes are protected on the answering node: whether
they are encrypted, with which cipher, and what holds and releases the volume
key. `Encrypted: unknown` means the pool's provider does not say.

| Argument | Required | Meaning |
|---|---|---|
| `<pool>` | yes | the pool name |

```bash
qrdb volume-pool protection vault
```

## `qrdb volume-pool create <pool>`

Adds a pool to the catalog. The pool is not served until each node maps it in
its own configuration and restarts or reloads (see [user.md](user.md)).

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--provider` | string | `dir` | no | the volume provider every node uses for this pool; must be registered on the node handling the request |
| `--description` | string | — | no | free text |
| `--capacity` | size (`2TiB`, `500GiB`, bytes) | derived | no | allocatable capacity; unset means the smallest size a healthy node reports |
| `--overcommit` | float | `1.0` | no | reservations may reach capacity × overcommit; must be ≥ 1.0 |

```bash
qrdb volume-pool create fast --description "NVMe tier"
qrdb volume-pool create vault --provider luks2 --capacity 4TiB
```

## `qrdb volume-pool update <pool>`

Changes a pool's description, capacity or overcommit. The provider is
immutable. Lowering capacity below the current reservation is refused with
`RESOURCE_EXHAUSTED`.

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--description` | string | unchanged | no | free text |
| `--capacity` | size | unchanged | no | allocatable capacity; `0` returns to the derived value |
| `--overcommit` | float | unchanged | no | must be ≥ 1.0 |

```bash
qrdb volume-pool update fast --capacity 3TiB
```

## `qrdb volume-pool delete <pool>`

Removes a pool from the catalog. Refused while any tenant is assigned to it;
the error names the tenants. It changes nothing on disk.

```bash
qrdb volume-pool delete scratch
```

## `qrdb volume-pool tenants <pool>`

Lists the tenants assigned to a pool, with each one's reservation. Per-tenant
use is not reported: the `USED` column prints `-`. Paginated.

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--page-size` | int | server default | no | rows per page |
| `--page-token` | string | — | no | resume after a previous page |

```bash
qrdb volume-pool tenants fast --page-size 50
```

## `qrdb volume-pool move-tenant <tenant> --to <pool>`

Starts moving a `volume` or `raft` tenant to another pool the tenant is
entitled to, and prints the journalled move. The move then runs in the
background, node by node; follow it with `get-move`. Needs
`volume_pools:move`. Refused when the tenant is not entitled to the pool, when
a move is already journalled for it, and when the move goes from an encrypted
(`Lockable`) pool to an unencrypted one without
`--allow-unencrypted-destination` (decision Q9, ruling 1234). Stopping `qrdbd` during a
move (SIGTERM, or a system encryption migration) waits for the current move
step to return before any tenant store closes, and the move resumes at the
next start.

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--to` | string | — | yes | the destination pool |
| `--allow-unencrypted-destination` | bool | `false` | no | allow a move from an encrypted pool to an unencrypted one; this drops the tenant's at-rest encryption and is audited |

```bash
qrdb volume-pool move-tenant acme --to fast

# Leave an encrypted pool for an unencrypted one, dropping encryption.
qrdb volume-pool move-tenant acme --to bulk --allow-unencrypted-destination
```

A move that drops encryption prints `Encryption: dropped` (JSON
`"encryptionDropped": true`). The server records the drop as the audit
record `volume_pool.move_encryption_drop` (attributes `from_pool`, `to_pool`,
`encryption: dropped`, `allow_unencrypted_destination`) before it admits the
move, whatever the audit failure policy: when that record cannot be written,
or the server has no audit sink, the move is refused. Every move start is
also recorded as `volume_pool.move_start` with `allow_unencrypted_destination`
and `encryption_dropped`; the tenant's identities holding `audit:query` read
both with `qrdb audit query --action volume_pool.move_start --tenant-id acme`.

## `qrdb volume-pool get-move <tenant>`

Shows a tenant's move in progress: its state, the nodes copied, pending and
retired, and the current step with its attempts and last error. A tenant with
no move answers not found, so a move that has ended answers not found. Needs
`volume_pools:read`.

```bash
qrdb volume-pool get-move acme --output json
```

## `qrdb volume-pool cancel-move <tenant>`

Cancels a tenant's move before its cut over and prints the move in state
`aborting`; the move rolls back to the source pool. Refused once the move is
past its cut over, and not found when no move is journalled. Needs
`volume_pools:move`.

```bash
qrdb volume-pool cancel-move acme
```

## Tenant verbs that touch pools

### `qrdb tenant create --pool`

It applies to `volume` and `raft` tenants.

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--pool` | string | the tenant's default pool | no | the pool to place the tenant on; the tenant must be entitled to it |

```bash
qrdb tenant create --id big-co --name "Big Co" --isolation-type raft --pool fast
```

### `qrdb tenant set-entitlement --allowed-volume-pools`

A flag on the verb documented in [multi-tenancy](../multi-tenancy/cli.md).

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--allowed-volume-pools` | strings | — (no pool) | no | the pools the tenant may be placed on; the first is its default; **empty = no pool, fail-closed** |

```bash
qrdb tenant set-entitlement acme --isolation-modes prefix,raft \
     --allow-dedicated-raft --allowed-volume-pools fast,bulk
```

### `qrdb tenant get`

Prints `Pool:`, and `Refused:` with the refusal code and message when the
answering node will not serve the tenant.

## `qrdbd start --allow-degraded-volume-boot`

This is the daemon's own flag, `cmd/qrdbd`, not the `qrdb` client -- it
controls what happens when this node's `storage.volume_pools` names a pool
whose mount this node cannot open.

| Flag | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `--allow-degraded-volume-boot` | bool | `false` | no | start every volume and database this node CAN open and skip only the ones on a pool that failed, instead of the default: fail startup outright |

Equivalent config key: `storage.allow_degraded_volume_boot` (same default).
An explicit `--allow-degraded-volume-boot` on the command line wins over the
config file.

```bash
# Default: a configured pool that fails to open fails startup outright.
qrdbd start --config qrdbd.yaml
# volume: 1 volume pool(s) failed to open at boot (pass
# --allow-degraded-volume-boot to start anyway, serving every volume and
# database this node can): "fast" (provider "dir"): stat /mnt/nvme-a: no
# such file or directory;
# (exit 1)

# Start anyway and serve what this node can.
qrdbd start --config qrdbd.yaml --allow-degraded-volume-boot
```

Under `--allow-degraded-volume-boot`, the skip is never silent: it is logged
at ERROR, visible in `qrdb volume-pool get <pool>`, and exported as
`qrdb_volume_pool_ready{pool}` = 0. A request for a database on the skipped
pool is refused with `pool_unavailable` on every transport (see
[api.md](api.md)), never a not-found error.
