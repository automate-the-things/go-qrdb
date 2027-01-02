# Barrier and Seal — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

The barrier is what encrypts your data at rest. Sealed, the database refuses
every read and write. Unsealed, everything works and the encryption is
invisible.

## Prerequisites

A reachable server, client certificates, and the `seal:*` permissions for what
you do. `barrier status` is read-only and is where you start when something is
refusing requests. A sealed node answers it with two facts, sealed and
whether it is initialized: `initialized: false` means the node is waiting for
its first boot and needs `qrdb init`; `initialized: true` means it is
initialized and needs unsealing. A node held by a cluster seal answers
`transport: barrier sealed` instead -- and that answer is the status: the node
is up, and held. A node cut off from the seal records answers `this node
cannot confirm the cluster seal state; retry` (`SEAL_STATE_UNCONFIRMED`): its
barrier is not sealed, and it serves again once it reads the records. Read the
seal record from a node that serves.

**A barrier secret travels only over TLS.** The SDK and the CLI refuse to send
an init secret, unseal key, passphrase, Shamir share or holder PIN on a
connection without TLS, the Unix socket included, with
`BarrierSecretRequiresTLSError`; connect with TLS.

## Choosing a strategy

You pick this at initialization and it is what protects the master key.

| Strategy | What unseals it | Use it when |
|---|---|---|
| `passphrase` (default) | one passphrase | a single operator, or an automated unseal with a secret store |
| `shamir` | M of N shares held by different people | no one person should be able to unseal alone |
| `none` | nothing — data is plaintext | development, tests, or a device already doing authenticated full-disk encryption |

Hardware strategies — TPM 2.0, PKCS#11, AWS KMS, GCP KMS, Azure Key Vault,
Vault — are available when the deployment composes go-xkms in. From your side
they are another `--barrier-strategy` name of `qrdb init` (`tpm2`, `pkcs11`,
`awskms`, `gcpkms`, `azurekv`, `vault`); `qrdb barrier init` takes only `none`
and `passphrase`.

## Auth requires the seal

`auth.enabled` defaults to `true`, and an auth-enabled node requires
`seal.enabled: true` too: the bootstrap admin's certificate
binding depends on `qrdb init` being able to bring the system barrier up at
all, which does not exist when the seal is off. Config validation refuses to
start an auth-enabled, seal-disabled node with a typed error naming the fix.
A deployment that does not want encryption runs the seal with strategy
`none` (below) rather than omitting it; only a node that also sets
`auth.enabled: false` may run with the seal off.

## Running with no barrier at all

`seal.enabled: false` is a step further than strategy `none`: there is no
barrier object in front of the data plane at all, and (per the previous
section) it is only reachable with auth also disabled. The node still answers
`barrier status`, on every transport and in process, with barrier protection
`none`: strategy `none`, initialized, unsealed, with no `initialized_at`.
Every barrier command that would change the barrier -- `init`, `unseal`,
`seal`, `change-passphrase`, `init-shamir`, recovery keys, holder enrolment,
share claims, quorum rounds, rekey and revocation -- is refused with
`FailedPrecondition` (`409 Conflict` over REST; `service.SealDisabledError`):
there is no key to act on, and a seal would report a sealed node while its
data stayed readable. Every node started this way logs one WARN at startup:

```
qrdb/seal: seal disabled; at-rest data is stored in plaintext
```

**There is no supported in-place path from here to encrypted.**
`barrier enable-encryption` only migrates an *existing* barrier that is
currently in a credential-free strategy — `none`, or a tenant's
`system-barrier`-wrapped root key (see "Turn on encryption for a deployment
that started with `none`" below) — by re-encoding files that are already in
qrdb's encrypted-file format. With `seal.enabled: false` there is no barrier
and the data-plane files were never written in that format at all, so
`enable-encryption` does nothing here, and simply flipping `seal.enabled` to
`true` and restarting does **not** encrypt anything either: qrdb's encrypting
filesystem passes pre-existing plaintext files through unmodified on read and
can fail outright (`encfs: invalid header`) the first time Pebble reopens one
for writing, which can wedge the boot. Nothing in qrdb rewrites those files
for you.

If you need encryption at rest for data that started this way, provision a
**new** node or tenant with `seal.enabled: true` (start it with `strategy:
none` if you want the option to migrate to a keyed strategy later without a
second re-provisioning) and move your data into it through a supported
data-path — a verified backup/restore ([../backup-restore/architecture.md](../backup-restore/architecture.md))
or an application-level re-seed — never a raw copy of the old data directory.

## First run

`qrdb init` is the only way a fresh node's system barrier is ever brought
up: it runs in the sealed window before anything is unsealed,
initializes the system barrier with the strategy and secret you give it, and
issues the bootstrap admin's certificate in the same call (see
[../firstboot/user.md](../firstboot/user.md)). The server refuses
`qrdb barrier init` and `qrdb barrier init-shamir` with a typed error naming
`qrdb init`. A tenant barrier is initialized
separately, after the system is up, by the tenant admin with
`qrdb tenant barrier-init`.

```bash
qrdb init --so-pin-file <so-pin-file> --user-pin-file <user-pin-file> \
  --barrier-strategy passphrase --passphrase '<passphrase>' --admin-csr admin.csr
qrdb barrier status
```

After a restart:

```bash
qrdb barrier unseal --passphrase '<passphrase>'
```

Unsealing a barrier that was never initialized is refused with a typed
"barrier not initialized" error (`seal.ErrNotInitialized`): run `qrdb init`
first.

### Embedding qrdb: a passphrase-sealed system barrier

An application that embeds a node through `sdk/go/node` brings its system
barrier up without the sealed-window listener. Set `seal.enabled: true` and
`seal.strategy: passphrase` in the node's configuration, then either:

- pass the passphrase at construction, and the node initializes the barrier
  on first boot and unseals it on every later one:

  ```go
  n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithSealPassphrase(passphrase))
  ```

- or construct the node without it. The node starts sealed, and
  `Node.Unseal` initializes the barrier the first time and unseals it after
  that:

  ```go
  n, err := node.NewStandaloneNode(ctx, cfg, nil)
  // ...
  err = n.Unseal(ctx, seal.MustCredentials(ctx, passphrase))
  ```

On a node that runs the first-boot ceremony, `BarrierInitialize` over any
transport is refused on the system barrier with
`service.SystemBarrierInitRefusedError`: the ceremony (`qrdb init`,
`Node.FirstBoot`) owns that barrier. Without a ceremony, the node's own
constructor or `Node.Unseal` is the path; do not mix the two. A wrong passphrase on a
later unseal returns an `*node.UnsealError` wrapping
`seal.ErrDecryptionFailed`.

### Embedding qrdb: enable encryption on a tenant

An embedded node can migrate a tenant's dedicated barrier itself. It must have
been built with `node.WithTenantIsolation()`; `n` is that node and `sdk` is
`github.com/jeremyhahn/go-qrdb/sdk/go`.

```go
creds, err := sdk.NewCredentials(ctx, []byte("tenant-secret"))
if err != nil {
	return err
}
err = n.EnableEncryption(ctx,
	sdk.BarrierScope{Kind: sdk.ScopeTenant, TenantID: "acme"},
	sdk.MigrationOptions{
		TargetStrategy: sdk.StrategyPassphrase,
		Mechanism:      sdk.MechanismSwap,
		Availability:   sdk.AvailabilityQuiesced,
		Credentials:    creds,
	})
```

- The barrier must be under `none` or `system-barrier`. One already under
  `passphrase` or `shamir` is not a valid source.
- A tenant on the shared system barrier is refused with
  `ErrSharedBarrierImmutable`.
- The node restarts the tenant's dedicated host in process. The tenant's data
  written before the migration is still readable after it.
- A standalone node also accepts the system scope. A clustered embedded node
  refuses it with `*node.MigrationNotSupportedError`; the `qrdbd` daemon
  supports it.

### Embedding qrdb: mount the sealed surface in a host

A host that runs its own listeners while qrdb's barrier is sealed mounts qrdb's sealed surface instead of reimplementing it. There is
one implementation: qrdb's own boot-time listener is built from the same
constructors (`rest.NewSealedWindowServer`, `mcp.NewSealedWindowServer`).

```go
import sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"

probe := sdkserver.NewSealedWindowListenerProbe(barrier, ceremonySvc)

// REST, and HTTP/3 on the same handler.
sealed := sdkserver.NewSealedWindowHandler(barrierSvc, ceremonySvc, credentialSvc, probe)
mux.Handle("/v1/barrier/", sealed)
mux.Handle("/v1/ceremony/", sealed)
mux.Handle("/health", sealed)

// MCP.
mcpServer.AddTools(sdkserver.SealedWindowMCPTools(barrierSvc, ceremonySvc, credentialSvc, probe)...)
```

- **The whole allowlist.** The unseal call -- passphrase unseal, the holder
  quorum, officer and recovery share claims -- barrier status, and the
  first-boot verbs while enrollment is open. The MCP set is exactly the allowlisted tools the given
  services can serve.
- **One status answer, no health.** Barrier status answers `sealed: true` and
  the `initialized` flag, on REST, MCP and gRPC alike. On REST, `GET /health`
  and ceremony status answer the sealed envelope, 503 `{"code":"SEALED"}`. The
  MCP set carries no health or node status tool, and the gRPC `Health` RPC is
  refused with the typed `Unavailable`.
- **One probe for every transport.** Build it once and pass it to the REST
  handler, the MCP tools and the gRPC listener interceptors
  (`sdkserver.SealedWindowListenerUnaryInterceptor` and
  `sdkserver.SealedWindowListenerStreamInterceptor`). They then share one
  `Admission`, so a request that unseals the barrier waits for requests already
  admitted on any transport. No request admitted afterwards runs anonymously
  against the unsealed barrier.
- **The gate travels with the handlers.** It allowlists anonymously while
  sealed and closes enrollment once the ceremony is operational or the
  barrier initialized. Once
  the barrier is unsealed, every mounted route and tool refuses: REST with 503
  `SEALED_WINDOW_CLOSED`, MCP with `UNAVAILABLE`.
- **The CA for officer CSRs comes from the ceremony core.** It is set with
  `CeremonyService.SetCA`, which qrdbd does at boot through
  `lifecycle.Infra.CeremonyCA`. Without a CA, officer registration answers
  `ceremony: CA not initialized`.

## Common tasks

**Check state before anything else.**

```bash
qrdb barrier status --output json
```

**Seal deliberately** — before maintenance, or in response to an incident.

```bash
qrdb barrier seal -y
```

Everything stops — on every node of the cluster, once the cluster has
activated cluster sealing. That is the point. See *Sealing in a cluster*
below.

Sealing the node barrier seals **every tenant and every encrypted database on
the node** with it: each tenant and database barrier is sealed and its keys
are wiped from memory, and every open watch and SQL connection ends. When you
unseal the node:

- tenants whose key the node manages (*system-managed*, the auto-unseal
  default) come back on their own -- unless they were sealed for their own
  reasons (by their admin, or cluster-wide), which still holds;
- tenants that manage their own key (*self-managed*) stay sealed until their
  own admins unseal them -- tell them before you seal;
- encrypted databases stay sealed until their owners unseal them -- with the
  database passphrase, or, for a Shamir database, by its holders' quorum --
  so tell their owners too.

A node that loses touch with the cluster is different: it stops serving but
keeps its keys (see below).

**Change the passphrase** of a passphrase-sealed barrier. The barrier must be
unsealed; the current passphrase must open it, and a wrong one is refused
with a typed credential mismatch and changes nothing. The root key is not
rotated: it is re-wrapped under the new passphrase, and the stored blob is
replaced in one guarded swap, so the next unseal takes the new passphrase and
the old one is refused. Data is not re-encrypted. It needs `seal:rekey` and
the Security Officer PIN, checked before the barrier is touched exactly as for
a seal or a rekey: a missing or wrong PIN is refused and changes nothing, and
a node with no PIN backend configured refuses the change outright.

```bash
qrdb barrier change-passphrase --current '<current>' --next '<next>' --so-pin-file "$SO_PIN_FILE"
```

An embedder calls `Node.ChangePassphrase(ctx, current, next)`, which returns
`seal.ErrCredentialMismatch` for a wrong current passphrase and
`node.ErrSealNotEnabled` on a node without a seal barrier.

**Set up M-of-N custody.** `qrdb init` enrols the share holders and
initializes the system barrier under Shamir in one call; one envelope is
sealed to each holder and each claims theirs once. The full
custody workflow is [../shamir-custody/user.md](../shamir-custody/user.md).

```bash
qrdb init --barrier-strategy shamir --shares 5 --threshold 3 --admin-csr admin.csr \
  --so-pin-file <so-pin-file> --user-pin-file <user-pin-file> \
  --officers alice=alice.csr --officers bob=bob.csr --officers carol=carol.csr \
  --custodians dave=dave.csr --custodians erin=erin.csr
```

**Unseal, seal and rotate with the holders.** A Shamir barrier opens only when
M holders each submit their share, authenticated; it seals the same way, and
it is rotated — after a holder leaves, or on a schedule — by a rekey that M
holders complete. Every earlier share stops working.

```bash
qrdb barrier quorum submit --op unseal --username alice --envelope alice.env --key alice.key
qrdb barrier rekey --threshold 3 --so-pin-file "$SO_PIN_FILE"
```

**Turn on encryption for a deployment that started with `none`.**

```bash
qrdb barrier enable-encryption --strategy passphrase --passphrase 'hunter2'

# then poll until it finishes
watch -n5 'qrdb barrier status --output json | jq -r .strategy'
```

This re-encrypts your data in place and runs asynchronously — the command
returns as soon as the migration starts, not when it finishes. It is one way:
no command turns encryption off again. Take a verified backup first
([../backup-restore/user.md](../backup-restore/user.md)).

- **Confirmation.** The command asks before it starts. Any answer but `y` or
  `yes`, or no input at all, aborts it. In a script, pass `--assume-yes`
  (`-y`).
- **One tenant.** `--tenant acme` migrates that tenant's dedicated barrier
  instead of the system barrier. A tenant on the shared system barrier is
  refused: it has no barrier of its own to change.
- **Shamir target.** Use
  `--strategy shamir --shamir-threshold 2 --shamir-total 3`.
- **How the data is converted.** `--mechanism swap` (the default) copies each
  store into an encrypted one beside it, so allow disk space for the copy;
  `--mechanism in-place` rewrites the files. `--availability` takes `quiesced`
  (the default) or `online`; both run the same migration and pause the stores
  being converted.
- **Afterwards.** A migrated system barrier comes back **sealed**: unseal it
  with the new credential. A tenant barrier comes back unsealed under
  `passphrase`, and sealed under `shamir` until its holder quorum unseals it.
  The rest of the node keeps serving during a tenant migration. Check a
  tenant with `qrdb tenant barrier-status --id acme`.

In a cluster, send the command to the leader of the system shard. Any other
node refuses it and names the leader.

In a cluster, the passphrase you send reaches only the node that accepts the
command; it is never stored in the cluster or sent to another node. Give
every other node its own copy, on that node, before or after the command:

```bash
# on each other node; seal.migration_credentials_dir points at this directory
install -d -m 0700 <install-dir>/migration-credentials
install -m 0600 /dev/null <install-dir>/migration-credentials/system
printf '%s\n' 'hunter2' > <install-dir>/migration-credentials/system
# a tenant barrier: <install-dir>/migration-credentials/tenant-<tenant-id>
```

The directory and the file must be owned by the user the daemon runs as; no
one else may write the directory or read the file. A node without its file waits, in phase `awaiting-credential`, and
carries on as soon as the file is there. A Shamir target needs no file.

Once every node runs a release with the `rolling-migration` cluster feature,
the nodes take their turn one at a time, the node that accepted the command
last: a node starts only after the one before it has come back and reported
the migration complete. A system-barrier migration brings each node back
sealed, so unseal each one with the new passphrase as it comes back; the next
node waits until you do. The cluster keeps its quorum, and keeps taking
writes, throughout. A node that never comes back holds the rest at its turn
rather than taking a second node away.

`qrdb barrier status`, against any node that serves, shows where the rollout
is: every owner by its Raft address in turn order, its step and its own
report.

```text
Migration:       to passphrase, generation 1, 1 of 3 owners done
  192.0.2.11:5000 serving    complete
  192.0.2.12:5000 recycling  awaiting-credential: clustermig: this node's migration credential is not available yet
  192.0.2.13:5000 pending    not reported
```

`awaiting-credential` there means that node's credential file is missing or
refused; put it in place and the node carries on. With `--output json` the
same data is the `cluster_migration` object
([api.md](api.md#the-cluster_migration-status-object)). Once the last owner is
done, the cluster removes the record and the line reads
`Migration:       none in progress`. `unconfirmed` means the node could not
read the record just now, for example during an election; ask again. A node
that is itself sealed shows no migration: ask another node. Only the node
barrier's status carries the line; `qrdb tenant barrier-status` and the
database barrier status do not.

**Dual control on the system barrier is in `qrdb init`.** `barrier init`
refuses the system barrier, PINs included (`POST /v1/barrier/initialize`
carries no tenant scope). `qrdb init` requires both `--so-pin-file` and
`--user-pin-file` on every call, so the system barrier's bring-up satisfies
FIPS 140-3 / PCI-DSS v4 dual control: one party supplying the SO PIN alone, or
the user PIN alone, is never enough. `tenant barrier-init` accepts no PIN
pair, so a tenant's own barrier has no dual-control path.

**Give one database its own key.** Only a non-raft database with its own
`--data-dir`, created by an operator as the system tenant, accepts one;
see [../databases/user.md](../databases/user.md) for why the other shapes are
refused:

```bash
qrdb database barrier-status secure
qrdb database seal secure
qrdb database unseal secure --secret "$SECRET"
```

## A seal lets in-flight writes finish

**Sealing does not cut off a write halfway.** A seal first stops new writes,
flushes and compactions on the encrypted stores, waits for the ones already
running, and only then wipes the key. The wait is bounded by
`seal.drain_timeout` (default `10s`, env `QRDB_SEAL_DRAIN_TIMEOUT`), which
applies to every barrier on the node: the system barrier and each tenant and
database barrier:

```yaml
seal:
  drain_timeout: 30s   # a node on slow disks may need longer
```

If a store is still busy when the bound runs out, the barrier **seals
anyway** — the seal is your control, and a wedged disk does not get to keep
the key in memory. The seal command then fails with
`in-flight work did not drain before the barrier sealed`, naming the stores
still busy, and the node logs it and audits it. The barrier is sealed all the
same; `qrdb barrier status` confirms it. Raise `drain_timeout` if it happens
on a healthy node.

## Running in FIPS mode

A node whose Go FIPS 140-3 module is on behaves differently in these places.
The reasons are in [architecture.md](architecture.md#fips-140-3-mode).

- **Joining a cluster.** The Noise enrollment suite is off. Give a joining node
  the P-256 keys, `--bootstrap-p256-key` and `--bootstrap-join-p256-key`; a
  node with only a Noise key refuses to join. SPKI-pinned TLS, DANE and direct
  HTTPS still work. See [../clustering/cli.md](../clustering/cli.md).
- **Share holders.** Enrol P-256 or P-384 envelope keys. X25519 keys are
  refused.
- **Separation of duties is always strict.** The system Owner cannot mint a
  join token; a system-tenant Admin can.
- **The tenant isolation floor is always `strict`,** whatever
  `tenant.isolation_policy` says. A node that cannot confirm the floor within
  30 seconds does not start, so start every founding node of a new cluster.
- **PKCS#12 export** is refused under `GODEBUG=fips140=only`. It still works
  under `fips140=on`.

In every mode the multicast discovery secret (`--multicast-secret`, or
`discovery.multicast_secret`) must be at least 16 bytes.

## Sealing in a cluster

**A seal reaches every node.** Once every node runs a release with cluster
sealing (the `cluster-seal` feature is then activated automatically), sealing
the node barrier, a tenant's barrier or a database's barrier through any node
writes a small replicated record, and every node seals itself: it refuses new
requests, ends open watches and lease streams, and wipes its own key. Nothing
secret is in the record, and no key moves between nodes.

```bash
qrdb barrier seal -y                      # platform operator: every node
qrdb tenant barrier-seal --id acme        # acme's own admins: acme on every node
qrdb database seal secure                 # the owning tenant: that database everywhere
```

Before the cluster has activated the feature — during a rolling upgrade, say —
a seal still acts only on the node you are connected to, and `barrier status`
shows `cluster_seal.active: false`.

**Activation does not interrupt service.** Every node reads the seal records
on every poll (`seal.cluster_poll_interval`) even before the feature is
active, without acting on them, so when the last node is upgraded and
`cluster-seal` turns on, each node already holds a fresh read and keeps
serving. No seal record can exist before activation, so a cluster that has
never been sealed has no refusal window at all, and no MySQL or PostgreSQL
connection is closed by the activation.

A node refuses requests (outside the barrier and health endpoints) only when
it cannot confirm the seal state: from the moment it starts until its first
read of the records -- made as soon as its monitor starts, before it has
anything to serve on a healthy cluster -- and whenever it cannot read them
for `seal.cluster_lease`. Clients see the ordinary sealed/unavailable answer
and should retry; open SQL connections are closed, since the refusal closes
the node's seal probe, and reconnect once the node serves again. A sealed
record is not a window: the barrier it names stays refused until it is
unsealed.

**Unsealing is per node.** Every node unseals with its own credential. Take
the nodes at whatever pace you need: a node unsealed ahead of the others logs
`waiting for a Raft leader` and waits, serving nothing, until enough of its
peers are unsealed to form a quorum.

- *A tenant or database:* unseal it on each node that serves it. The first
  unseal also clears the cluster record.
- *The node barrier:* unseal each node where it runs -- or restart it and
  unseal it at boot as usual. A sealed node keeps its Raft shards loaded but
  paused, and its unseal resumes them. Each comes back **held** — keys loaded,
  Raft running, requests refused as sealed — once it has read the seal
  records; in the moment before that it refuses them as
  `SEAL_STATE_UNCONFIRMED`, which a client retries. It stays held until you
  clear the record once, from any unsealed node:

  ```bash
  qrdb barrier cluster-unseal
  ```

**SQL connections close on a seal.** A MySQL or PostgreSQL connection
belonging to a sealed tenant, or to any tenant on a sealed or cut-off node, is
closed by the server: its open transaction is rolled back and an open cursor
ends. Clients reconnect once the barrier is unsealed, as after a restart.

**Auto-unseal volume tenants attach on first access.** With cluster sealing on,
a node starts no tenant at boot -- not even a system-managed (auto-unseal)
volume tenant, whose key it already holds -- because it has not yet read the
seal records. Each such tenant starts on its first request once the node has
read them, or when the placement reconciler reaches it. Expect that first
request to take longer than the ones after it.

**A node that loses touch with the cluster stops serving.** If a node cannot
read the seal records for about 15 seconds (`seal.cluster_lease`), it refuses
requests, ends its streams and closes every SQL connection, keeping its keys.
When it can read them again it resumes on its own — unless something was
sealed in the meantime, in which case it seals first. SQL clients reconnect.

**Every node gets its own key.** An isolated tenant's barrier has one key per
node, each initialised on its node from a signed init statement; no key is
carried between nodes. A Shamir key is the exception (below).

- A `raft` tenant whose key auto-unseals has one key per node: the
  platform signs its statement and each node initialises its own key, so
  barrier status on two nodes shows different key fingerprints. A node newly
  placed in the tenant's group reports the barrier sealed and uninitialised
  until it has done so. The platform signs with the node's cluster
  certificate, which a node embedded through the Go SDK carries just as a
  `qrdbd` node does: a single-node embedded cluster given no certificate
  issues its own on first boot, as `qrdbd` does with no TLS flags. An
  embedded node given the cluster CA but no node certificate cannot sign,
  and refuses such a tenant.
- A tenant whose own admin initialises a `passphrase` or `none` barrier
  has one key per node, and no key is carried between them. Run the
  init once, through any node: under `passphrase` it reaches every node
  serving the tenant at once, over the transport you connected with, and
  prints one result per node; under `none` the other nodes initialise from
  the first one's record. `qrdb tenant barrier-status --id acme` lists the
  nodes serving the tenant. A node that refused or could not be reached is
  named in the result; the others are initialised regardless.

  ```bash
  qrdb tenant barrier-init --id acme --strategy passphrase --passphrase "$PASS"
  ```

- A tenant whose own admin holds a Shamir key has it delivered, sealed,
  to each node that serves it.
- On a cluster, creating a `barrier`, `volume` or `raft` tenant is refused as
  unavailable until every node runs a release with the
  `per-node-barrier-keys` feature, which activates on its own once they all
  do; retry after the rollout. A standalone node is not affected.
- Whether a tenant's key auto-unseals stays the tenant's choice, among what the
  node allows: under SPEC row `system-barrier-tenant-keys` (planned), auto-unseal
  under the system barrier needs `tenant.allow_system_barrier_keys: true` in the node's configuration. A `prefix`
  tenant has no key of its own: its data is under the platform's barrier and
  readable by the platform; choose an isolated type to keep data from the
  platform.

## Security Officer dual factor (SO PIN)

The SO dual-factor gate adds an in-band Security Officer PIN as a
second factor — on top of the mTLS SO identity — for the governance
operations that change key material or ceremony membership. It exists
for FedRAMP / FIPS 140-3 separation-of-duties postures where possession
of the SO client certificate alone must not be sufficient to rekey the
barrier or alter the custodian set.

### Turning it on

The gate is OFF by default and is enabled explicitly:

```yaml
auth:
  so_dual_factor: true
```

Two conditions must both hold for the gate to be installed:

1. `auth.so_dual_factor: true` (threaded as `rest.WithSODualFactor()`
   by the orchestrator), and
2. an SO authenticator is wired (`server.WithSOAuthenticator` →
   `rest.WithSOAuthenticator`), backed by the PIN commit stored at SO
   bootstrap (`auth.SOAuthenticator.SetSOPIN`): an Argon2id hash, or
   PBKDF2-SHA256 in FIPS mode. The stored record names its KDF and the costs
   it was derived with, and a PIN check derives with those. A record that
   names only its KDF still verifies.

These two conditions are the only ones, and every network transport follows
them. The gate does not depend on authentication being configured. With the
gate on and no authentication, there is no Security Officer to admit, so
every SO-gated operation is refused on every transport. It is never skipped.

An embedded node (`sdk/go/node`) also commits each tenant SO's PIN through
the authenticator passed with `server.WithSOAuthenticator`. A tenant create
that names an SO needs it, in either posture: without the option the node refuses the create
with an error that names `server.WithSOAuthenticator` and wraps
`*bootstrap.MissingProvisioningSeamError`.

If the flag is set without a verifier the gate is not installed,
so a misconfigured deployment cannot lock out the SO surface behind an
unverifiable check. When disabled (default) every transport's chain is
unchanged.

### Sending the SO PIN from the Go SDK

Bind the PIN to the context of the SO call; every network transport sends it
in its own carrier:

```go
ctx, release, err := sdk.WithSOPIN(ctx, pin)
if err != nil {
	return err
}
defer release()
_, err = client.Barrier().BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2})
```

**The SDK sends the PIN only over TLS, and only to the configured host.**

- gRPC and the Unix socket send it only when the connection uses TLS
  credentials.
- REST and MCP send it only on a hop that is `https` and addressed to the host
  the transport was configured with, and neither one follows a redirect with
  the PIN.

A PIN-bound call on a plaintext connection, or redirected to `http`, is
refused with `sdk.SOPINRequiresTLSError` before anything is sent. A call
redirected to another host is refused with `sdk.SOPINForeignHostError`, and
any other redirect, to the configured host included, with
`sdk.SOPINRedirectError`. A
request that carries a barrier secret in its body (init secret, unseal key,
passphrase, Shamir share or holder PIN) gets the same TLS check and is refused
with `sdk.BarrierSecretRequiresTLSError`. A Unix
socket is a local channel, not an encrypted one: **SO operations over the Unix
socket need TLS**, like every other transport. The server refuses an SO PIN
read off a non-TLS connection in any case.

`WithSOPIN` seals a copy of the PIN in protected memory (`secure.Secret`) and
leaves the caller's buffer alone; `release` destroys the SDK's copy, after
which the context presents no PIN. Its error is a protected-memory failure
sealing the PIN. The transports open a plaintext copy per request, write it
and wipe it, and never log it; a PIN that cannot be opened fails the call
before it is sent. HTTP header and gRPC metadata values are Go strings, which
cannot be wiped.

Some operations also carry the PIN in their request's own `so_pin` field,
which the server reads as well: `BarrierSeal`, `BarrierInitializeShamir`,
`BarrierRekeyStart`, `BarrierOfficerRevoke`, `BarrierGenerateRecoveryKeys`,
`CeremonyInitialize` and `CeremonySignCSR`. On QUIC that field is the only
carrier. **Every network
transport fills `so_pin` from the bound PIN** when the request carries none, so a
caller never sets `SOPin` by hand on any transport. A request whose own
`SOPin` differs from the bound PIN is refused with `sdk.SOPINConflictError`
before anything is sent, on every transport. Every call wipes the request's
PINs when it returns, so a request object resent after an earlier call is
refused with `sdk.ConsumedPINError` (naming the method and which PIN, never its
value) before anything is sent, on every transport: the resend costs no SO PIN
attempt. Set the PIN again on a fresh request before retrying.

## Troubleshooting

**Everything returns "unavailable" or "barrier sealed".** The barrier is
sealed, or the node is held by a cluster seal or cut off from the seal
records. A sealed node serves only the unseal call and `barrier status`, which
says sealed and whether the node is initialized: health and `ceremony status`
answer `barrier sealed` too, and a held or cut-off node refuses
`barrier status` as well. Unseal with the
strategy you initialized with: `qrdb barrier unseal --passphrase` for a
passphrase barrier, `qrdb barrier unseal` with no passphrase for a `none` one
sealed by hand (a `none` node unseals itself at every start), or
`qrdb barrier quorum submit` from M holders for a Shamir one (a passphrase
unseal of a Shamir barrier is refused with an error that says so). On a node held by a cluster seal, `qrdb barrier cluster-unseal`
clears the record.

**"no sealing strategy specified".** More than one strategy is registered (typically
because hardware strategies were composed in) and the server will not guess.
Name one with `--barrier-strategy` on `qrdb init`.

**Your PIN was rejected.** Two rules: PINs come in pairs (an SO PIN source
requires a User PIN source), and no PIN is accepted at all with `--barrier-strategy=none` —
there is nothing to protect.

**You cannot change from `passphrase` to `shamir`.** The strategy is fixed at
initialization. `barrier enable-encryption` migrates **off `none`** (and off
`system-barrier`); it is not a general strategy switch. Changing between keyed
strategies means a new instance and a data migration.

**`enable-encryption` was rejected for a tenant.** A tenant sitting on the
shared system barrier has no encryption of its own to change. It needs a
dedicated barrier first. A permission refusal means the caller lacks the
permission for the barrier it named. The node barrier needs
`seal:enable_encryption` in the `system` tenant. A tenant's barrier needs
`tenant_barrier:enable_encryption` for that tenant, which that tenant's own
admin holds.

**`enable-encryption` returned immediately and nothing looks different.** It is
asynchronous. Poll `barrier status` until the strategy stops saying `none`.

**In a cluster, one node migrated and the others did not.** They are waiting
for their own credential file. Each node's migration status says
`awaiting-credential`, with the reason -- the file is missing, or it was
refused for its mode or owner. Fix the file; the node continues on its own.

**Certificate operations fail after sealing.** Expected: the CA private key is
destroyed in memory when the barrier seals, and CA calls return
`CAKeyNotAvailableError` until you unseal.

**A compliance gate refuses to start against your server.** You are running
`strategy: none`. Every barrier operation is audited with `strategy: none`
precisely so this is visible, and the go-xkms `--require-encryption` gate
refuses such a deployment.

**One node in the cluster will not unseal.** Each node's node barrier holds
its own key — there is no shared cluster DEK — so unsealing is per node: connect
to that node and unseal it there. Nothing unseals a node from its peers.

**Every request on a node says "barrier sealed", but it is unsealed.** The
cluster seal holds it, and it refuses `barrier status` too. Run
`qrdb barrier status --output json` against a node that serves: `cluster_seal`
shows the seal still recorded. Clear it with `qrdb barrier cluster-unseal`.

**Every request on a node says "cannot confirm the cluster seal state".** The
node is cut off from the seal records (`SEAL_STATE_UNCONFIRMED`), for example
while the system shard has no leader. Its barrier is not sealed and it keeps its
key; it refuses everything but the unseal call, `barrier status` included.
Check its connectivity to the rest of the cluster; it resumes by itself.

**You sealed a tenant and it is still answering on one node.** That node has
not activated cluster sealing yet (`cluster_seal.active: false`): it is running
an older release. Finish the upgrade, or seal the tenant on that node too.

**You lost the passphrase or too many shares.** Recovery keys are a separate,
independent split maintained for exactly this — see
[../shamir-custody/user.md](../shamir-custody/user.md). If there are no recovery
keys, the data is not recoverable. That is what at-rest encryption means.
