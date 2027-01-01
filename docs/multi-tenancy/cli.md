# Multi-Tenancy — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb tenant` — create, delete and list tenants, manage their
quotas and entitlements, and drive their dedicated barriers. All verbs accept
the root persistent flags documented in
[../key-value/cli.md](../key-value/cli.md#global-flags).

Note the flag inconsistency in this group: some verbs take `--id`, some take
`--tenant-id`, and some take the tenant as a positional argument. The tables
below give the real spelling per verb.

## Tenant lifecycle

### `qrdb tenant create`

Creates a tenant **together with its first admin**, or not at all.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--id` | string | — | required; tenant ID, must be unique and a SPIFFE trust domain (lowercase letters, digits, `.`, `-`, `_`) other than `auth.cluster_trust_domain` |
| `--name` | string | — | required; human-readable name |
| `--isolation-type` | string | `prefix` | `prefix \| barrier \| volume \| raft` |
| `--pool` | string | the tenant's default pool | for a `volume`/`raft` tenant, place it on this named volume pool instead of its default; the tenant must be entitled to the pool |
| `--barrier-auto-unseal` | bool | false | for a dedicated-isolation tenant, use **system-managed** auto-unseal instead of the secure self-managed default — **entitlement-gated** |
| `--admin-username` | string | — | required; the tenant's first admin |
| `--admin-csr` | string | — | the first admin's PEM certificate signing request: a `prefix` tenant's own CA signs it; for a `barrier`, `volume` or `raft` tenant the cluster CA signs it. A node with no cluster CA (bring-your-own TLS) signs a `--barrier-auto-unseal` tenant's with the tenant's CA and refuses a self-managed one's before creating anything; use `--admin-cert` with `--trust-anchors` there |
| `--admin-cert` | string | — | the first admin's own PEM certificate, leaf first; must chain to `--trust-anchors` |
| `--admin-chain` | string | — | optional PEM intermediates for `--admin-cert` |
| `--trust-anchors` | string | — | a PEM bundle of CA certificates to register as the tenant's trust anchors |
| `--so-username` | string | — | the tenant's optional security officer (SO), enrolled with the `so` role alone; under strict separation of duties, must differ from `--admin-username` |
| `--so-csr` | string | — | the SO's PEM certificate signing request, signed as `--admin-csr` is |
| `--so-cert` | string | — | the SO's own PEM certificate, leaf first; must chain to `--trust-anchors` |
| `--so-chain` | string | — | optional PEM intermediates for `--so-cert` |
| `--so-pin-file` | string | — | the SO's PIN, the second factor the SO gate asks for |
| `--out` | string | — | also write the admin's certificate to this directory as `admin-cert.pem`, and the SO's as `so-cert.pem` |

Exactly one of `--admin-csr` and `--admin-cert` is required. The admin keeps
its own key either way: it makes a CSR with `qrdb ca csr`
([../certificate-authority/cli.md](../certificate-authority/cli.md)) and hands
the operator only `csr.pem`.

```bash
# the admin, on the admin's machine:
qrdb ca csr --username alice --out ./alice

# the platform operator:
qrdb tenant create --id acme --name "Acme Corp" \
     --admin-username alice --admin-csr alice/csr.pem --out ./acme
qrdb tenant create --id secure-co --name "Secure Co" --isolation-type volume \
     --admin-username alice --admin-csr alice/csr.pem
qrdb tenant create --id big-co --name "Big Co" --isolation-type raft \
     --admin-username ops --admin-cert ops.pem --trust-anchors corp-root.pem
```

**The security officer is optional, and given whole or not at all.** Name it
with `--so-username`, `--so-pin-file` and exactly one of `--so-csr` and `--so-cert`;
a partial set, or both a CSR and a certificate, is refused as invalid before
anything is written. Under strict separation of duties
(`auth.separation_of_duties`, forced on in FIPS 140-3 mode) the SO must differ
from the admin by username and by key (SPKI), so the two are separate
principals, and only the SO -- not the tenant's Admin -- grants or revokes the
`so` role ([../identity-rbac/cli.md](../identity-rbac/cli.md)). Outside it the
admin may be named the SO, by the admin's username and the same CSR or
certificate, and its account is granted `so` beside `admin`; the Admin grants
and revokes `so` like any other role. A distinct SO is enrolled with the
tenant's `so` role alone, and its PIN is committed as the create's last step
in both postures.

```bash
# the SO, on the SO's machine:
qrdb ca csr --username sam --out ./sam

# the platform operator:
qrdb tenant create --id acme --name "Acme Corp" \
     --admin-username alice --admin-csr alice/csr.pem \
     --so-username sam --so-csr sam/csr.pem --so-pin-file "$SO_PIN_FILE" --out ./acme
```

There is no flag that pins a directory: a tenant's location is a named volume
pool resolved on each node, never a path.

On a cluster, a `barrier`, `volume` or `raft` create, and a
`qrdb tenant update --isolation-type barrier`, fail as unavailable
(503 / `UNAVAILABLE`,
`cluster feature "per-node-barrier-keys" is not active yet`) until every node
runs a release that initialises its own tenant barrier key; they write
nothing, and a retry after the rollout succeeds. A single-member cluster
activates the feature at its first check, a standalone node never refuses, and
a `prefix` tenant is never refused for it.

A `volume` or `raft` tenant is allocated a directory from the node's volume
pool. The replicated record names the pool and the slot within it, never a
path, and each node resolves that slot to its own directory, `{pool path}/{tenant}`.

The command prints the tenant, the admin's username, the certificate's SPKI
thumbprint and serial (none for `--admin-cert`), and the certificate, then the
same for the SO when one was given. Nothing it prints or writes is a private
key or the PIN.

**Validation comes first.** The CSR's signature and key, the trust anchors, and
an `--admin-cert`'s chain and identity (its CN must be `--admin-username` and
it must name the new tenant) are all checked before anything is written, so a
refused credential leaves no tenant behind and the id stays usable. A failure
after that point undoes what was written — but undoing a tenant deletes it,
and a deleted id is retired (below), so that id cannot be used again.

**When the admin's account exists.** For a `prefix` tenant the account is
created at once, with the tenant's Admin role and the certificate bound. A
`barrier`, `volume` or `raft` tenant keeps its accounts behind its own barrier,
which does not exist yet, so the command reports that the admin's account is
created when the admin runs `qrdb tenant barrier-init` with this certificate —
and only this certificate may run it. Such a tenant's SO is recorded the same
way and its account is created right after the admin's; its PIN is committed
at create.

`--barrier-auto-unseal` trades custody for convenience: the tenant's key is
wrapped under the *system* barrier so the node can unseal it without the tenant
present. It is off by default and entitlement-gated for that reason.

### `qrdb tenant get <id>` / `list` / `delete <id>`

Positional tenant ID; no flags.

**`delete` is permanent in both directions.** It reclaims the tenant's data
AND retires the id: `qrdb tenant create` with the same id afterwards is
refused, for good. There is no release, no retention window and no force flag,
because "is this the same customer as the one that held the name before?" is
not a question the server can answer about a name you chose.

It refuses reserved ids outright — `system`, `default`, `custodian`, `security-officer`, anything starting with
`_`, anything containing `:`. The platform's own tenant is not yours to
delete, and nothing was committed when it says so.

It refuses while the tenant still owns databases and tells you which:

```
$ qrdb tenant delete acme
Error: tenant: acme still owns 2 database(s) (ledger, reports); drop them before deleting the tenant

$ qrdb database drop ledger
$ qrdb database drop reports
$ qrdb tenant delete acme
```

Do not delete the tenant's users or roles first: the delete removes them
itself. Afterwards none of them is found by id, username or email, a new tenant
given the same name sees none of them, and the `tenant_deleted` audit record,
written once to the platform trail with the caller as its actor, carries
`tenant_id`, `deletion_id`, `actor_tenant`, `users_removed` and
`roles_removed` (for a sealed tenant, `identities_not_counted: sealed` instead
of the counts).

If a delete fails part-way, **re-run the same command**. The teardown is
idempotent and resumes where it stopped; the id is already retired by then, so
nothing can attach to whatever is left.

### `qrdb tenant list-deleted`

Lists retired tenant ids — every id that was deleted and can never be used
again — with when each was retired, in ascending id order, one page at a time.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--page-size` | int32 | `0` (server default, 100) | records per page; above the server maximum (1000) is served at the maximum |
| `--page-token` | string | — | the next page token the previous page printed |

```
$ qrdb tenant list-deleted --page-size 2
ID      NAME          ISOLATION  DELETED_AT
acme    Acme Corp     volume     2026-09-20T14:31:07Z
globex  Globex        prefix     2026-09-21T09:02:44Z

Next page token: Z2xvYmV4
$ qrdb tenant list-deleted --page-size 2 --page-token Z2xvYmV4
```

`DELETED_AT` reads `unknown` for a record that could not be decoded; the id is
retired either way. Requires `tenants:list_deleted`, a system-tenant
permission.

### `qrdb tenant reconcile-deleted`

Removes, **from the node the client is connected to**, the directories of
retired tenant ids — what a replica keeps when it was down, or not hosting the
tenant, when the tenant was deleted. No flags.

```
$ qrdb --server node-2.db.example.com tenant reconcile-deleted
Inspected: 3 retired tenant ids
ACTION     TENANT  PATH                          REASON
reclaimed  acme    <install-dir>/pool/acme
skipped    old     <install-dir>/disks/shared    overlaps-live-tenant
```

It never removes a directory a live tenant claims; such a path is reported as
`skipped` with the reason. A directory that is a mount point is emptied and
reported as `reclaimed`; the mount stays. If some tenant ids fail, the rest
are still reclaimed: the report is printed with a `failed` row per failed id
(its reason is the step and the node's message), and the command then exits
non-zero. It acts on one node, so run it against each node of
a cluster. Every node also runs it on its own at boot, so it is needed only to
reclaim disk without a restart. Requires `tenants:reconcile_deleted`, a
system-tenant permission.

### `qrdb tenant update <id>`

| Flag | Type | Meaning |
|---|---|---|
| `--name` | string | new human-readable name |
| `--isolation-type` | string | **`barrier \| prefix` only** |
| `--description` | string | new description; `--description ""` clears it |
| `--metadata` | `key=value`, repeatable | **replaces the whole metadata map** with the given entries |
| `--clear-metadata` | bool | removes every metadata entry; not with `--metadata` |
| `--status` | string | **`active \| suspended \| disabled`**; needs `tenants:set_status` (system-tenant Admin only) |
| `--isolation-policy` | string | **`inherit \| strict`**, any other value is refused before anything is sent; refused until the `strict-isolation` feature is active (see [`qrdb cluster-isolation-policy`](#qrdb-cluster-isolation-policy)) |

A flag that is not given leaves its field unchanged. `--metadata` splits each
entry at the first `=`, so a value may contain `=`; an entry with no `=` or an
empty key is refused before anything is sent. The server's limits: a
description of at most 1024 bytes of UTF-8; at most 64 metadata entries; keys
1 to 63 bytes of lowercase letters, digits, `.`, `_` and `-` that begin and end
with a letter or digit (`env`, `cost-center`); values at most 256 bytes of
UTF-8. Over a limit, the update is
refused and nothing changes (`invalid description: exceeds 1024 bytes`).

```
$ qrdb tenant update acme --description "Acme production" \
    --metadata env=prod --metadata team=storage
$ qrdb tenant get acme
ID:         acme
Name:       Acme Corp
...
Description: Acme production
Metadata:   env=prod,team=storage
$ qrdb tenant update acme --description "" --clear-metadata
```

`tenant get` prints the two lines only when set; `tenant list` shows them as
the `DESCRIPTION` and `METADATA` columns, metadata as sorted `key=value`
pairs.

`--status` moves the tenant between `active`, `suspended` and `disabled`; a
disabled tenant cannot move straight to suspended (`409`, reactivate it first),
and any other value is refused (`400`). While a tenant is not active, every
principal of it is refused on every transport (`403` / `PERMISSION_DENIED`,
`tenant is not active`); `--status active` restores access on the next
request. `tenant get` prints `Status:` and `tenant list` a `STATUS` column.

`tenant list --status <active|suspended|disabled>` lists only the tenants with
that status; without the flag it lists them all. Any other value, `deleted`
included, is refused (`400`, naming the allowed statuses); retired ids are
listed by `tenant list-deleted`. Against a server older than the filter, which
drops it and answers every tenant, the CLI and the Go SDK refuse the answer
(`unsupported capability: server ignored the tenant list status filter`, exit
status non-zero) rather than print an unfiltered list; upgrade the server.

```
$ qrdb tenant update acme --status suspended
$ qrdb tenant get acme
ID:         acme
Name:       Acme Corp
Status:     suspended
...
$ qrdb tenant update acme --status active
$ qrdb tenant list --status suspended
```

Note the restriction: `update` accepts only `barrier` and `prefix`, and any
change is refused once the tenant holds data (`ErrTenantHasData`). Changing
`--isolation-type` also needs `tenants:set_isolation`, which only a
`system`-tenant identity can exercise; a tenant's Admin can change `--name`,
`--description` and `--metadata` on its own tenant only.

### `qrdb tenant enrollment get <id>`

Shows the tenant's enrollment settings, and whether each is stored or the
default. Needs `tenants:read`, and `tenants:read:cross` for another tenant.

### `qrdb tenant enrollment set <id>`

| Flag | Type | Meaning |
|---|---|---|
| `--ek-required` | bool | whether device enrollment needs a TPM endorsement key (EK); `true` until the tenant sets it |

Sets the settings the flags name, leaves every other one as it is, and prints
the settings as stored. A `set` with no flag is refused before anything is
sent. Needs `tenants:set_enrollment`, and `tenants:set_enrollment:cross` for
another tenant. Write a false value with `=`: `--ek-required=false`.

```
$ qrdb tenant enrollment get acme
Tenant:       acme
EK required:  true (default)
$ qrdb tenant enrollment set acme --ek-required=false
Tenant:       acme
EK required:  false (stored)
Updated:      2026-12-28T09:30:00Z
Updated by:   admin
```

Both work over every `--protocol`. Several administrators may set at once: a
`set` that keeps losing to the others is refused and changes nothing; run it
again. See [api.md](api.md#enrollment-settings).

## Governance

Everything in this section is the tenant's **plan**, and only the platform
operator sets it: `set-entitlement` needs `tenants:set_entitlements` and
`update-quotas` needs `tenants:set_quotas`, both cross-scope, so the caller's
certificate must be a `system`-tenant identity. So does `tenant create`
(`tenants:create`). A tenant's Admin is refused 403 even on its own tenant. See
[api.md](api.md#who-may-call-what).

### `qrdb cluster-isolation-policy`

Reads or sets the cluster-wide tenant isolation floor
([api.md](api.md#strict-isolation--ruled)).

```
qrdb cluster-isolation-policy get
qrdb cluster-isolation-policy set <operator-access|strict>
```

The floor only tightens: a loosening is refused with the 409-class
`IsolationPolicyChangeError`, and an unknown value is refused as invalid input.
`qrdb tenant update <id> --isolation-policy strict` sets one tenant's policy,
and a strict tenant cannot go back to `inherit`.

Every one of these is refused, changing nothing, until the `strict-isolation`
feature is active (HTTP 503, gRPC/QUIC `Unavailable`, refusal reason
`FEATURE_NOT_ACTIVE`). A standalone node is active from the start; a cluster
once it has activated the feature cluster-wide. The `tenant.isolation_policy`
configuration key is not behind this gate.

### `qrdb tenant set-entitlement <id>`

Which tiers and features the tenant's **plan** permits. Checked **before**
quotas.

| Flag | Type | Meaning |
|---|---|---|
| `--isolation-modes` | strings | permitted isolation modes, e.g. `prefix,volume,raft` |
| `--allow-dedicated-raft` | bool | permit dedicated Raft-backed databases |
| `--allow-volume-storage` | bool | permit databases on a dedicated volume |
| `--allow-system-managed-barrier` | bool | permit opting into system-managed auto-unseal |
| `--allowed-volume-pools` | strings | named volume pools the tenant may be placed on; the first is its default; **empty = no pool, fail-closed** |
| `--allowed-barrier-modes` | strings | sealing strategies the tenant may select, e.g. `none,passphrase,shamir` or an xkms hardware id; **empty = software defaults, hardware fail-closed** |

```bash
qrdb tenant set-entitlement acme \
     --isolation-modes prefix,volume,raft \
     --allow-dedicated-raft --allow-volume-storage \
     --allowed-barrier-modes passphrase,shamir
```

The built-in defaults deny everything above `prefix`. Nothing is granted
implicitly.

### `qrdb tenant update-quotas <id>`

How much of each resource the tenant may hold. **`-1` means unlimited; `0` means
use the system default.**

| Flag | Caps |
|---|---|
| `--max-databases` | databases (`-1` = unlimited) |
| `--max-raft-groups` | dedicated Raft groups |
| `--max-replicas-per-group` | replication factor of one dedicated-raft database (`-1` = unlimited) |
| `--max-total-replicas` | aggregate replicas across the tenant's raft groups (`-1` = unlimited) |
| `--max-storage-bytes` | total on-disk bytes |
| `--max-database-size-bytes` | on-disk size of any single database |
| `--max-collections`, `--max-keys`, `--max-users`, `--max-roles`, `--max-certificates`, `--max-backups`, `--max-vector-dims`, `--max-ts-metrics` | the remaining caps |
| `--system-barrier-quota` | bytes an isolated tenant may consume via the **shared system barrier** (`0` = option unavailable, `-1` = unlimited) |

```bash
qrdb tenant update-quotas acme --max-databases 20 \
     --max-storage-bytes 107374182400 --max-total-replicas 9
```

## Per-tenant barrier

Applies only to tenants with a **dedicated** isolation type
(`barrier`/`volume`/`raft`). A tenant on the shared system barrier has no
barrier of its own.

### `qrdb tenant barrier-init`

On a tenant created with its first admin, only that admin's certificate may
initialize the barrier, and the admin's account is created as soon as the
barrier is usable. Under `auth.mtls_binding_policy: required` a tenant with no
onboarded admin cannot have its barrier initialized at all.

Over a network transport the command also **proves possession** of the first
admin's key: it asks the node for a nonce (`init/begin`) and signs it, bound
to the connection's TLS 1.3 exporter, with the key in the global `--key-file`
(`init/complete`), all on one connection. Run it with the first admin's own
`--cert-file`/`--key-file`. Without `--key-file` the node's request for a
proof is refused locally (`InitSignerRequiredError`); a key file that cannot
be read is refused before anything is sent. A signature by any other key is
refused by the node with `FirstAdminProofError`. The key is used only to sign
and is never sent. An embedded connection is in process and asks no proof.

A barrier served by several nodes holds its own key on each. A `passphrase`
init reads the serving nodes from `--server`'s `barrier-status` and is sent to
every one of them, over `--server`'s transport at the endpoint each node
publishes, with one result printed per node. When the serving nodes cannot be
listed (`nodes_unreadable` in the status), the init fails with
`TenantServingNodesUnknownError` and sends nothing. Under any other strategy the
init goes to `--server`'s node and the others initialize their own keys from it.

| Flag | Type | Meaning |
|---|---|---|
| `--id` | string | tenant ID |
| `--strategy` | string | `none \| passphrase \| shamir \| <registered hardware id>`; empty = `passphrase` |
| `--passphrase` | string | required for the passphrase strategy; ignored by none/hardware |
| `--threshold` | int | M, shamir only (`0` = default) |
| `--shares` | int | N, shamir only (`0` = default) |
| `--officers` | string, repeatable | Security Officer share holder: `username=path/to/csr.pem` (shamir only) |
| `--custodians` | string, repeatable | key custodian share holder: `username=path/to/csr.pem` (shamir only) |
| `--policy` | string | factor policy for `--officers`/`--custodians`: `designated` (default) or `any-enrolled` |

**Share material is never returned here.** A Shamir tenant barrier is split
to the tenant's enrolled share holders (`--shares` must equal their number),
and each claims their own envelope.

A dedicated tenant's own IAM is encrypted behind the very barrier its share
holders exist to help initialize, so standalone `tenant barrier-officer
register`/`list` (below) cannot reach it beforehand. `--officers`/
`--custodians` name the initial roster **inline**, mirroring `qrdb init`'s
own inline roster for the system barrier: every officer is validated as one
batch, then registered atomically with initialization — a later officer
failing validation refuses the whole call before any of them is registered,
and a failure partway through registration (or in the barrier's own key
split) rolls back every officer already registered. Their combined count
must equal `--shares`. Once initialized, the tenant's IAM is readable, so
later holder changes go through ordinary RBAC via `tenant barrier-officer
register`/`list`, exactly like the system barrier works post-init.
`--officers`/`--custodians` are refused on any strategy but `shamir`.

```bash
qrdb tenant barrier-init --id secure-co --strategy passphrase --passphrase "$PP"
qrdb tenant barrier-init --id secure-co --strategy shamir --threshold 2 --shares 2 \
     --officers alice=alice.csr --custodians bob=bob.csr
```

### `qrdb tenant barrier-status` / `barrier-seal`

| Flag | Type |
|---|---|
| `--id` | string |

### `qrdb tenant barrier-unseal`

The credential unseal. A Shamir tenant barrier refuses it: M of its share
holders unseal it with `qrdb tenant barrier-quorum submit --op unseal`.

A barrier served by several nodes holds its own key on each. The unseal reads
the nodes from `--server`'s barrier status and is sent to every one of them,
over `--server`'s transport (rest, grpc, quic or mcp) at the endpoint each node
publishes, with one result printed per node; the command fails naming the
nodes that refused. A barrier served by one node is unsealed on `--server`'s
node. When `--server`'s node cannot list the serving nodes (its status reports
`nodes_unreadable`), the command fails with `TenantServingNodesUnknownError`
naming the tenant and sends nothing: unsealing one node could leave the others
sealed.

A rerun after a partial unseal is safe: a node whose barrier is already open
checks the credential against the key it holds and reports success when it
matches, so the rerun unseals the nodes that refused before and reports every
node OK. A wrong credential is still refused on an open node, which stays
unsealed.

| Flag | Type | Meaning |
|---|---|---|
| `--id` | string | tenant ID |
| `--key` | string | base64-encoded barrier credential |

## Tenant share holders

`qrdb tenant barrier-officer`, `barrier-quorum` and `barrier-rekey` mirror the
system barrier's `officer`, `quorum` and `rekey` verbs
([../shamir-custody/cli.md](../shamir-custody/cli.md)) for one tenant, via
`--tenant-id`. Officer verbs: `register`, `list`, `claim`, `claim-begin`,
`claim-complete`, `revoke`. Quorum verbs: `begin`, `submit`.

```bash
qrdb tenant barrier-officer register --tenant-id secure-co \
     --username alice --role so --csr-file alice.csr
qrdb tenant barrier-officer list --tenant-id secure-co
qrdb tenant barrier-quorum submit --tenant-id secure-co --op unseal \
     --username alice --envelope alice.env --key alice.key
```

Applies only to dedicated-isolation tenants.

## Using a tenant

The tenant is taken from **your certificate's OU**, not from a flag. To operate
as a tenant, use that tenant's certificate:

```bash
qrdb --cert-file alice/cert.pem --key-file alice/key.pem kv list app/
```

That certificate is the one `tenant create` returned for the first admin, or
one the tenant's Admin issued later with `qrdb ca issue` — which always issues
into the caller's own tenant. Trust anchors, for a tenant whose users bring
certificates from their own CA, are managed with `qrdb tenant trust-anchors`:
[../trust-anchors/cli.md](../trust-anchors/cli.md).

## Strict isolation

`qrdb cluster-isolation-policy get|set` reads and sets the cluster floor, and
`qrdb tenant update --isolation-policy` sets a tenant's policy. They and the
REST, gRPC, QUIC and MCP verbs ([api.md](api.md)) are refused until the
`strict-isolation`
feature is active, which this build does not support (it is supported once
G1 lands): each answers `feature.NotActiveError` (HTTP 503, `Unavailable`)
and changes nothing. A node running in FIPS 140-3 mode raises the
cluster floor to `strict` when the node starts. Design:
[architecture.md](architecture.md#strict-tenant-isolation--design).
