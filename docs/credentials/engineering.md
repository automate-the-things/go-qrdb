# Credentials and Secret Resolution — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Exported surface

`sdk/go`:

```go
func (c *Client) Credentials() transport.CredentialClient
```

`pkg/service` — the interface every transport handler routes through:

```go
type CredentialServicer interface {
    // Classic CRUD
    CredentialStore(ctx context.Context, name string, value []byte) error
    CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error)
    CredentialSubmit(ctx context.Context, name string, value []byte) error
    CredentialDelete(ctx context.Context, name string) error
    CredentialStrategy(ctx context.Context) (string, error)

    // Versioned rotation
    CredentialList(ctx context.Context) ([]string, error)
    CredentialRotate(ctx context.Context, name string, opts credentials.RotateOptions) (*credentials.RotateResult, error)
    CredentialRetrieveVersionBuffer(ctx context.Context, name string, version uint64) (*secure.Buffer, error)
    CredentialListVersions(ctx context.Context, name string) ([]credentials.CredentialVersion, error)
    CredentialGCExpired(ctx context.Context, name string) (int, error)

    // Scheduled rotation policy
    CredentialSetRotationPolicy(ctx context.Context, name string, policy credentials.RotationPolicy) error
    CredentialRotationPolicy(ctx context.Context, name string) (*CredentialRotationPolicyStatus, error)

    // Prefix migration
    CredentialMigrationConflicts(ctx context.Context) ([]credentials.CredentialMigrationConflictError, error)
    CredentialResolveMigrationConflict(ctx context.Context, name string, how credentials.MigrationResolution) error
}
```

The lifecycle verbs are a companion interface, `CredentialLifecycleServicer`
(`pkg/service/credential_lifecycle.go`): `CredentialSoftDelete`,
`CredentialUndelete`, `CredentialDestroyVersions`, `CredentialSetMetadata` and
`CredentialDescribe`. A handler reaches it with
`service.CredentialLifecycle(svc)`, which returns `ErrStrategyNotSupported`
for a servicer that does not serve them. The SDK reaches the same verbs with
`Client.CredentialLifecycle()`, which returns
`(transport.CredentialLifecycleClient, error)`.

`CredentialService` (`pkg/service/credential_service.go`) is the canonical
implementation. It resolves the caller's tenant's store on every call and then
passes through to that `credentials.CredentialService`. The system tenant's
store is the node-wide service, bound to the one replicated store on the
system shard (see "One store per cluster"). A tenant's store is built over its replicated
home store with `credentials.CredentialService.ForTenant(ctx, tenantID, home, legacy)`,
which opens the home store through the backend under the tenant's id
(`Backend.Open(tenant, local)`, so a remote backend keeps each tenant's records
apart, for example with `credentials.NamespacedStore`), refuses the system
tenant with `ErrForTenantSystem`, a nil home store with `ErrNilStore` and a nil barrier with
`ErrNilBarrier`, first migrates the records the tenant barrier holds under the
old `credentials/` layout into the home store (`MigrateLegacy`, once per
barrier; the service layer's `TenantStore` defers that migration to the
store's first operation, below), and shares the parent's logger, audit logger,
key wrapper, rotation value source and clock, so a tenant's scheduled rotations draw from
the same source as the system store's.
`service.WithCredentialTenantBarriers(registry)` binds the
`seal.BarrierRegistry` the tenant barriers come from. The node's lifecycle
passes it whenever the node has a registry; without it, every tenant call is
refused. The lifecycle also attaches the source of tenant home stores with
`SetTenantHomes` (`attachHomeSource` in `pkg/server/lifecycle/tenant_home.go`)
once the stores that host the homes have started; until then a tenant call is
refused with `CapabilityUnsupportedError`. The embedded transport is handed the same `CredentialServicer` as
the network transports (`embedded.WithCredentialService`).

Each credential value is stored sealed under the store's data key
(`pkg/credentials/keywrap.go`), but only once every member of the cluster reads
that format. `CredentialService.SetSealedFormatGate(check)` takes the check;
the lifecycle passes `CredentialSealedFormatRequired(host)`, which waits for the
`credential-sealed-values` feature gate (`featuregate.CredentialSealedValues`) on a
clustered node and is nil, so sealed from the first write, on a standalone one.
Until the check reports true, values are written in plaintext, the format an
older binary reads, and no data key is created. Reads accept both formats at
all times, so a version an earlier rotation kept in plaintext stays readable
after activation. A service `ForTenant` derives shares its parent's gate.

The same gate activates the credential lifecycle (`pkg/credentials/softdelete.go`):
until it reports true, `SoftDeleteCredential`, `UndeleteCredential`,
`DestroyCredentialVersions` and `SetCredentialMetadata` return
`*LifecycleInactiveError` (matched by `ErrLifecycleInactive`, which every
transport answers as `FailedPrecondition`, `pkg/api/errclass/table.go`) and
write nothing, as the `credentials` row of [SPEC.md](../SPEC.md) requires, because a
member that does not read the sealed format does not read lifecycle metadata
either.

Each of the four runs `lifecycleOnly` (`pkg/credentials/softdelete.go`)
first, which checks, in this order, the strategy (`ErrStrategyNotSupported`
under any strategy but `barrier`), the gate (`*LifecycleInactiveError`), the
name, and for `SetCredentialMetadata` the metadata (`ErrInvalidMetadata`:
too many entries, an empty or over-long key, an over-long value), and only
then the store's one-time migration (`ensureMigrated`,
`pkg/credentials/migrate.go`). A call any of these checks refuses returns
that check's error and writes nothing, also on a store whose migration is
pending: no layout move or legacy entry is written
(`TestLifecycle_GateInactiveOnUnmigratedStoreWritesNothing`,
`TestLifecycle_InvalidMetadataRefusedByStrategyAndGateFirst`,
`TestLifecycle_StrategyCheckedBeforeGate`). Once the checks pass, a
migration that fails returns its own error, an `*OperationError` with
`Op: "migrate"`. These operations, and `DescribeCredential`, require the
`barrier` strategy; under any other strategy they return
`ErrStrategyNotSupported`. After its checks a lifecycle operation runs the
same preamble as `DescribeCredential` (`barrierOnly`), so both take the
same admission lock and migration.

On the service layer every call first resolves the tenant's credential
service (`store`, `pkg/service/credential_service.go`, through `TenantStore`,
`pkg/credentials/tenant_store.go`). `TenantStore` builds it as `ForTenant`
(`pkg/credentials/service.go`) does, but without running `MigrateLegacy`.
The derived service migrates the tenant barrier's old records on its first
operation, through `ensureMigrated`, which every method that reads or writes
credentials runs. A tenant lifecycle call refused by the strategy, the gate
or validation therefore writes no migration record, and a failed migration
returns its error from the operation
(`TestCredentialService_TenantLifecycleChecksPrecedeMigration`,
`TestLifecycle_ActiveGateInvalidInputOnUnmigratedStoreWritesNothing`). A
hard delete on a tenant whose migration is pending migrates first, so the
deleted record does not come back
(`TestCredentialService_TenantHardDeleteWithMigrationPending`).
`CredentialStrategy` is the one exception: it returns the configured
strategy without running `ensureMigrated`, so it succeeds while the
migration is pending; the migration, and its error, come with the next
operation that reads or writes credentials
(`TestCredentialService_TenantStrategyDoesNotMigrate`).
Resolving the store still comes first: a tenant with no dedicated barrier, a
sealed tenant barrier or unattached home stores is refused with its resolution
error (`*NoTenantCredentialStoreError`, `*BarrierSealedError`,
`*CapabilityUnsupportedError`) before the gate is consulted.

Its
`CredentialRotateDue(ctx, now)` carries out every due policy in the system
store and in each unsealed tenant's store; it is not a wire operation.
`CredentialRotationPolicyFromWire(enabled, interval, retainVersions)` turns
the wire fields into a `credentials.RotationPolicy`. `CredentialRotationPolicyStatus` carries the
policy and `NextRotation`, and renders them for the wire with
`WireInterval()` (a Go duration string) and `WireNextRotation()` (RFC 3339 UTC,
or empty when nothing is scheduled).

`pkg/credentials` — the rotation policy and its value source:

```go
type RotationPolicy struct {
    Enabled        bool
    Interval       time.Duration
    RetainVersions int // versions kept after a scheduled rotation, the current one included
}

type RotationValueSource func(ctx context.Context, name, operation string) (*secure.Buffer, error)

func WithRotationValueSource(src RotationValueSource) Option
```

`transport.CredentialClient` (the SDK surface) carries the same pair:
`CredentialRetrieveBuffer(ctx, name)` and
`CredentialRetrieveVersionBuffer(ctx, req)`, each returning a
`*secure.Buffer` the caller must `Destroy`. Neither it nor
`credentials.CredentialService` has a `[]byte` retrieve method.

`make check-no-deprecated-credential-retrieve`
(`test/buildgates/no_deprecated_credential_retrieve_test.go`, in CI's `lint-gates` job)
fails if any Go file reintroduces a deleted credential retrieval declaration
that returns `[]byte`, or uses the unambiguous removed store-level selectors.
The protobuf `QRDBService` methods of the same names are allowed because they
return protobuf response messages, not heap credential bytes. A test that needs
the bytes uses its package's `retrieveBytes` helper (`retrieveBytesFrom` in
`pkg/service`), which goes through the
Buffer method and copies out.

**Protected-memory handle, end to end.** Retrieval returns a go-enclave-backed
`*secure.Buffer`. The architecture document's
[Protected-memory boundary](architecture.md#protected-memory-boundary) section
is the contract for where bytes may leave it. The rules a contributor works to:

- A handler that must put the value on the wire does so through
  `service.CredentialWireValue(buf)` and nowhere else. It copies out under a
  held borrow and destroys the Buffer; the returned slice is the wire DTO.
  REST, QUIC and MCP handlers wipe it after encoding; gRPC cannot, because it
  marshals after the handler returns.
- An SDK remote transport builds its Buffer from its own wire response. REST and
  MCP decode base64
  directly into protected memory (`transport.WireValue` as the JSON field type,
  `transport.BufferFromBase64`); gRPC, Unix and QUIC move the protobuf-owned
  slice in with `transport.BufferFromWire`, which wipes it. An empty
  wire value is refused with `*secure.InvalidSizeError` — the service never
  returns an empty credential, so an empty one is a fault, not a value.
- `secret.NewSecretValueFromBuffer` seals a Buffer into a `SecretValue`
  directly from protected pages and consumes the Buffer (including on failure,
  as `*secret.SealFailedError`). `CredentialResolver` calls it; there is no
  copy through a heap slice.
- The embedded SDK transport passes the Buffer through untouched. Its Buffer
  methods are declared in the embedded authorization registry under their own
  names, mapped to the `credentials:retrieve` /
  `credentials:retrieve_version` permissions that guard the wire retrieve
  operations, so an embedded caller is authorized as a remote one is.
- A test double that wraps a `[]byte` hook must clone it before
  `secure.NewBufferFromBytes`, which wipes its source; the real service never
  returns an empty value, and a double must not either.

`pkg/secret` provides the secret-reference resolver SPI: `SecretValue`,
`ConfigProcessor`, and the `credential://` / `literal://` schemes.

### Store backends (`pkg/credentials`)

A `Backend` opens the `Store` that credential records are kept in.
`Config.Backend` names it and `Config.BackendOptions` configures it; empty
selects `LocalBackend` (`"local"`), the barrier store. An embedder adds one with
`RegisterBackend(name, factory)` before it builds a service;
`RegisteredBackends()` lists the names. qrdb ships only `local`, and the server
configuration has no key that selects another. The `manual` strategy accepts
only `local`. `pkg/credentials/credtest` is the conformance suite a backend runs.

Each backend declares a custody class, recorded with every version written:

| Constant | Value | Who can read the value at rest |
|---|---|---|
| `CustodyPlatform` | `platform` | no provider |
| `CustodyProviderEnvelope` | `provider-envelope` | the provider, which holds the wrapping key |
| `CustodyProviderPlaintext` | `provider-plaintext` | the provider, in the clear |

- `ReadCredential(ctx, name, version)` returns a `*CredentialRead`: the value,
  its version, the backend and the custody class. No wire transport returns the
  custody class.
- `CreateCredential(ctx, name, value, CreateOptions{Release: ...})` and
  `SetReleasePolicy(ctx, name, policy)` record a `ReleasePolicy`, the kinds of
  evidence the composing service must verify before release. A
  `provider-plaintext` backend refuses such a policy with
  `*ReleaseOnEvidenceCustodyError`.
- `MoveCredential(ctx, name, to)` moves one credential to a service on another
  backend for the same tenant. A target that already holds the name returns
  `ErrMoveTargetExists`; a rotation in progress returns
  `ErrRotationMetaContended`; a source that changed during the move returns
  `ErrMoveSourceChanged`.

An unregistered name fails with `*UnknownBackendError`; a refused registration
or a faulty backend fails with `*InvalidBackendError`.

### Data-key wrapping (`pkg/credentials/keywrap.go`)

`WithKeyWrapper(w)` sets the `KeyWrapper` that wraps the store's data key, and
`node.WithCredentialKeyWrapper(w)` passes one to an embedded node.
`NewSoftwareKeyWrapper(kek)` takes a 32-byte key (`ErrInvalidKeyWrapKey`
otherwise). With no wrapper set, the key-encryption key is kept in the store.

| Error | Meaning |
|---|---|
| `ErrKeyWrapStrategyMismatch` | the stored data key was wrapped by another strategy |
| `ErrDataKeyMissing` | a sealed value exists but the store has no data key |
| `ErrSealedValueCorrupt` | a sealed value does not open |

## Strategies

| Strategy | Storage | Read semantics |
|---|---|---|
| `manual` | go-enclave sealed enclave (`secure.Secret`) | **blocks until an operator submits the value**; a read opens the enclave straight into a fresh `*secure.Buffer` |
| `barrier` | system records under `__sys:credentials/` (values) and `__sys:credential-meta/`, `__sys:credential-versions/`, `__sys:credential-staged/` on the system shard's replicated KV, encrypted at rest by each node's system barrier | the default; unreadable while sealed |

`CredentialStrategy(ctx)` reports the strategy of the caller's store: the
configured one for the system tenant, always `barrier` for a tenant. A strategy that cannot
enumerate returns `ErrEnumerationNotSupported` from `ListCredentials` rather
than change the interface.

## Invariants

- **Credentials never live in the user KV store.** They are system records
  under the reserved `__sys:` prefix, which user KV calls cannot reach, and
  are distinct from the KEK/DEK custody in the barrier.
- **A reserved name is refused before the store is read.** The core service
  carries the prefixes of `node.WithReservedCredentialPrefixes`
  (`pkg/credentials/reserved.go`). `service.CredentialService`, which every
  transport uses, refuses such a name in `storeFor`
  (`pkg/service/credential_reserved.go`), so neither the answer nor its error
  depends on whether the credential exists. The retriever
  from `Node.TenantScopedCredentialRetrieve` reads the core directly, so it
  makes the same check itself. Only the system store reserves names; a tenant's core
  is built with no prefixes. `node.ReservedCredentials` is the one way in: it
  acts on the core as the system tenant, and records its reads as well as its
  mutations on the audit trail.
- **One store per cluster.** `credentials.Store` is the seam; the service is
  built unbound (`NewCredentialService(cfg, nil, ...)`) by every composer
  (qrdbd, the SDK node, the embedded CLI server) and
  `lifecycle.buildSealServices` calls `BindStore` with the `kvSealBackend`
  over the system shard's KV once it exists. Its `PutIfAbsent` and
  `CompareAndSwap` are Raft transactions, so the rotation claim decides once
  for the cluster. Until the bind every call fails with
  `ErrStoreUnavailable` (503 / `UNAVAILABLE`). No composer may pass a
  node-local store.
- **`pkg/credentials` is the only secret-bearing store in qrdb.** There is no
  `secrets` or `kms` package.
- **A tenant's credentials live in the tenant's replicated home store, never
  in the system store.** The home store is the store of record; the tenant
  barrier on a node is read once, as the migration source of records under the
  old layout. The store is resolved from the caller's tenant, never from a
  request field. A tenant on the shared system barrier is refused, not given
  the node-wide store or a prefix inside it. Names and values in one tenant are
  invisible to every other tenant and to the platform.
- **Concurrent writers of one name commit one at a time.** A `barrier`
  rotation and a stored value each land in one guarded batch
  (`PutAllIfAllUnchanged`) that applies only while the records it read are
  unchanged; the writer whose batch is refused reads again, so no rotation
  retains a value another writer already replaced and no two rotations take
  the same version (see [Scheduled rotation](#scheduled-rotation)). The store
  must offer that batch; one that does not is refused with
  `ErrStoreNotAtomic`.
- **A legacy key is read from its end.** The node-local legacy store appended
  `#meta` and `#v<n>` to a credential's name, and a name may itself hold a
  `#`. The migration reads a legacy key as the metadata or version record of
  `<name>` only when it ends in exactly `#meta` or `#v<decimal>` and the
  node's legacy store also holds `<name>` and its metadata accounts for the
  key: a `#meta` value must decode as a metadata record, and a `#v<decimal>`
  must be a version that record lists. Every other key is the value of the
  credential the whole key names. So `db#prod` is its own credential
  whether or not `db` exists, and each migrates, conflicts and resolves under
  its own name.
- **`manual` values are never raw heap bytes.** They live in enclaves;
  a read opens the enclave into a fresh `*secure.Buffer`; the enclave is
  destroyed on delete and on a rotation with no grace period.
- **A read copies under a held borrow, and refuses an unreadable enclave.**
  The copy out of protected memory runs inside a single coordinated borrow
  (`secure.CopyOut`) rather than sizing the destination and then reading it as
  two separate calls, which would leave a gap between them in which a
  concurrent destroy of that same enclave (`enclave.WipeAll`, or any other
  caller with a handle to it) could land. An enclave whose pages are already
  gone by the time the read happens yields nothing, and the read **fails
  closed** rather than returning a correctly sized run of zeros that a caller
  cannot tell from the real credential. The same applies to a resolved
  `SecretValue`: its plaintext is read only through `WithBytes` or `Open`, and
  `WithBytes` holds the SAME enclave's
  borrow for its callback's entire duration rather than releasing it before
  the callback runs — a concurrent destroy blocks against that borrow instead
  of racing it.
- **A resolved value is handed on in place.** `NewSecretValueFromBuffer` seals
  the Buffer's own locked pages, never a heap copy of them, and a `WithBytes`
  callback is the place to hand the plaintext to a KEK, barrier or verifier:
  the callback may allocate, open, borrow and destroy any other protected
  memory, because every go-enclave object carries its own lock, and the only
  nesting that deadlocks — reentering the buffer being borrowed — is out of
  its reach: the callback sees the bytes of a transient buffer, never the
  buffer. Output runs the other way round: a protected destination is
  allocated first and written in place inside the source's borrow.
- **A sealing failure is `*secret.SealFailedError`, and it fails closed rather
  than returning an empty `SecretValue`.** `NewSecretValue` seals a resolved
  value into a `secure.Secret` before returning it; if that seal fails (most
  concretely a process Sealer wiped by `enclave.WipeAll`, or the kernel
  refusing to lock the seal's key pages), a `SecretValue` whose accessors silently reported empty would be
  indistinguishable from a reference that legitimately resolves to nothing —
  a credential could vanish from configuration with no error anywhere.
  `SealFailedError` unwraps to the underlying `secure.NewSecret` failure
  (`errors.Is` against `enclave.ErrSealerWiped`, `enclave.ErrSealFailed`,
  `enclave.ErrMaterialTooLarge` or `enclave.ErrLockedMemoryUnavailable` works
  through it; never `ErrBudgetExhausted`, because sealing is not admitted
  against the process locked-memory budget), and its `Ref` field never carries the resolved
  plaintext: for a literal reference (`literal://...` or an unclaimed bare
  value) the raw reference itself IS the secret rather than a pointer to one,
  and `Ref` is redacted to `"[redacted]"` in that case — computed once at
  construction and the only form of the reference this error retains, so
  neither `Error()`, `%#v`, reflection, nor JSON encoding can recover the
  plaintext through it. For every other strategy `Ref` is the raw reference
  verbatim, since it only ever pointed at the secret rather than being it.
- **An unreadable resolved value is `*secret.ResolvedReadError`, never `""`.**
  When `ConfigProcessor.Process` resolves a plain `string` field but cannot
  read the sealed result back (`SecretValue` open or copy failure), it leaves
  the reference in the field, records the path as `Unresolved`, records a
  `ResolvedReadError` wrapping the cause, and does not count it `Resolved`.
  See [secret-resolution.md](secret-resolution.md).
- **Rotation takes a grace period.** The previous version stays retrievable for
  that long; `0` wipes it immediately.
- **A credential rotates once per interval across the cluster, not once per
  node.** Any node may run `RotateDue`, and a due credential is claimed by a
  `CompareAndSwap` on its metadata record that records a claim expiring one
  lease (five minutes) ahead. Only the claim holder calls the
  `RotationValueSource`, so a source with effects outside the store runs once
  per rotation; the others see the claim and do nothing.
  See [Scheduled rotation](#scheduled-rotation).
- **A retried rotation recovers its value, not a second side effect.** The
  first claim of a rotation persists an operation identity
  (`credentialMeta.RotationOp`) in the same metadata write, before the source
  runs. Every call of the source for that rotation, the retry after a failed
  staging write and a later claimant after a crash, passes that operation;
  the source must be idempotent per operation, returning the value the
  operation already produced without repeating the external change. Any
  landed version clears the operation, so the next rotation carries a new one.
- **A rotation that does not complete leaves the credential due.**
  `NextRotation` moves one interval past now only when the claimed rotation
  lands. A failed rotation releases its claim, so the next check retries it; a
  claim whose holder crashed lapses after its lease, so the credential is due
  again on any node and after a restart.
- **No writer of the metadata record overwrites another.** The policy, the claim, a
  rotation's version fields and the history trim are each applied by a
  `CompareAndSwap` that re-reads the record on a conflict, so a policy disabled
  or changed concurrently with a scheduled rotation is kept.
- **`retrieve-version 0` means the current version.**
- **`delete` removes the credential and its non-current versions.** Under
  `barrier` this means the current value, the metadata record, and every
  retained version record regardless of grace status — not just the ones GC
  would have reaped on its own, and every staged rotation value. They go in
  one guarded batch (`deleteBarrierAll`) that applies only while the metadata,
  the value and the migration claim are as read, so a failure deletes nothing
  and a writer that lands in between makes the delete select again.
  Under `manual` the enclave-backed version map and meta sidecar are dropped
  under the same lock as the current credential.
- **A delete fences a pending legacy migration of the name.** A migration
  interrupted between its claim and its install leaves the claim
  (`credential-migrations/<name>`) pending, and its retry installs the legacy
  copy only while the name's records are absent. A `barrier` delete that finds
  that claim pending marks it complete in the same guarded batch that removes
  the value, metadata and versions, so the retry, on any node, restores none of
  the deleted value, history or policy and only removes the legacy copy. A
  delete that finds the claim complete marks it deleted too, so a later
  node's differing pre-upgrade copy is removed, not reported as a conflict
  to import. The
  settled claim stops nothing else: a credential stored under the name after
  the delete is kept, and the retry does not overwrite it.
- **GC reaps only expired historical versions** — it never touches the current
  one.
- **A protected config field resolves to a `SecretValue`, never a string.** It
  must reference a secret held elsewhere, so an inline `literal://` value is
  refused, and resolution **fails closed** when it cannot.
- **PINs are not credentials.** `pkg/pin` owns them, because PIN lockout is
  backend-native and credentials have no equivalent.

## Error semantics

| Condition | Behavior | Fails closed? |
|---|---|---|
| Retrieve under `manual` with nothing submitted | blocks until submitted | **yes** — never returns an empty value |
| Retrieve a version past its grace period | not-found | **yes** |
| Barrier sealed with the `barrier` strategy | refused | **yes** |
| Credential store not bound yet (the system shard's KV not built, or a node still sealed at first boot) | `ErrStoreUnavailable`, unavailable on every transport | **yes** — nothing is read or written |
| Protected config field with no secret reference | resolution fails | **yes** |
| Unresolvable `credential://` reference at boot | boot fails | **yes** |
| Resolved value cannot be sealed (`NewSecretValue`) | `*secret.SealFailedError`, resolution fails | **yes** |
| `ListCredentials` on a backend that cannot enumerate | `ErrEnumerationNotSupported` | n/a — explicit, not an empty list |
| Missing `credentials:*` permission | permission denied | **yes** |
| A system-store name under a prefix the hosting program reserves | `*credentials.ReservedCredentialNameError`, permission denied on every transport | **yes** — the store is not read |
| `node.ReservedCredentials` call on a sealed or closed node | `credentials.ErrStoreUnavailable` | **yes** |
| Store move (`BindStoreFrom`) finds a name the new store already holds any record of (current, metadata, version, staged or claim), or its guarded batch (every destination key of the name absent) does not apply | `moveLayout` returns `*credentials.LayoutConflictError` naming the names (never values) after moving every other name; the bind logs it once as a warning and the move ends | **yes** — neither store's records of the name change; no partial set is written or deleted |
| A name's migration claim record exists but does not decode | on a node that still holds an old copy of that name, `MigrateLegacy`, and so every credential verb on that store, returns `credentials.ErrCorruptMigrationClaim` naming the credential (never the bytes), classified DataLoss on every transport, not retryable; an operator must remove the record. With no migration pending, a delete proceeds and leaves the claim as it is | **yes** — the claim is never overwritten and nothing is installed under it |
| Store move cut short (list, read, write or delete error) | the bind logs it; the move runs again before the next credential operation | **yes** — a set's source records go only after its batch applied |
| Rotation policy refused: an enabled policy with a non-positive or unparsable interval or `RetainVersions` below 1, or any policy under `manual` | `*credentials.InvalidRotationPolicyError` | **yes** — nothing is stored |
| Rotation policy set or read for an unknown name | `ErrCredentialNotFound` | n/a |
| Due rotation with no `RotationValueSource` configured | `*credentials.RotationError` wrapping `ErrNoRotationValueSource`; `RotateDue` returns it and the credential stays due | **yes** — no rotation, no claim |
| `RotationValueSource` returns an error or a nil Buffer | `*credentials.RotationError` wrapping the cause (`ErrEmptyCredentialValue` for nil); the credential stays due | **yes** |
| Claimed rotation fails after the source (failed or contended commit batch, cancelled caller context) | `*credentials.RotationError` wrapping the cause; the claim is released and the credential stays due, so the next check retries, landing the staged value without calling the source again | **yes** — `NextRotation` does not move |
| Node crashes holding a rotation claim | the claim lapses after its five-minute lease; the credential is then due on every node | n/a |
| Expired-version reaping or the history trim fails after a rotation landed | `*credentials.RotationError` wrapping the cause; the rotation is not counted, `NextRotation` has moved, and the record keeps a pending cleanup that every later check retries without calling the value source | **yes** — the trimmed versions stay until the cleanup lands |
| Tenant on the shared system barrier | `*service.NoTenantCredentialStoreError` (no dedicated barrier; FailedPrecondition, REST 409), matching `credentials.ErrNoTenantBarrier` | **yes**, never the node-wide store |
| Tenant whose dedicated barrier is sealed | `*service.BarrierSealedError` | **yes** |
| Tenant caller on a node with no barrier registry bound | `*service.CapabilityUnsupportedError` (not bound) | **yes** |

The "blocks rather than returns empty" property is the load-bearing one for the
ceremony case: a non-resident secret that read as empty would let a boot
continue with no credential at all.

## Permission model

One permission per verb, listed in the [API capability matrix](api.md#capability-matrix)
(`pkg/permission/constants.go`). **Write, rotate and delete custody secret
material and are gated separately from reads.** Setting and reading a rotation
policy both take `credentials:rotate`: a policy decides when secret material
is replaced, so it is held to the same permission as the rotation itself. Every `credentials:*`
permission is tenant self-scope, declared in `pkg/permission/self_scope.go`,
so a tenant administrator can grant it inside the tenant. The grant reaches
only that tenant's store because the store is resolved from the caller's
tenant. No permission reaches a name the hosting program reserves
([Reserved credential names](api.md#reserved-credential-names)).

## Configuration

The active strategy is `seal.credential_strategy` in the server configuration
(`manual` or `barrier`; empty selects `barrier`); `credential strategy`
reports it. Secret references in config use the `credential://` and
`literal://` schemes and are processed by `ConfigProcessor` at boot. Scheme
ownership across the stack is documented in
[credentials/secret-resolution.md](../credentials/secret-resolution.md).

## Scheduled rotation

`SetRotationPolicy` validates the policy, stores it in the credential's metadata
record (`credential-meta/<name>`), and schedules `NextRotation` one interval from now. A disabled policy
clears the schedule. Setting a policy emits a `rotation_policy` audit event.
A credential that had a policy before its name was reserved is still rotated
when due; a failure is reported without its name.

`pkg/server` drives the checks (`credential_rotation_scheduler.go`). When the
server's credential service implements `CredentialRotateDue`, `Start` launches
one goroutine that ticks every `WithCredentialRotationPeriod`, else
`seal.credential_rotation_check_period` from the server's configuration, else
`credentials.DefaultRotationCheckPeriod` (one minute). Each tick runs one pass
unless a pass is still running (an atomic flag, so passes never overlap) or
the server's sealed-window probe reports the node sealed (the pass is skipped and logged at debug). A failed
pass is logged at warn with the count it did rotate; the next tick retries.
The pass runs under the scheduler's context alone, which `Stop` cancels before
it waits for the goroutine. qrdbd passes the configured period to both its
servers, the started node's and the sealed-window listener's.

`CredentialRotateDue` sweeps the system store and then the store of
every tenant the `seal.BarrierRegistry` lists (`ListTenants`), in tenant-ID
order, each under that tenant's context, so a tenant's due policy rotates
that tenant's credential and nothing else. A tenant whose barrier is sealed,
or which was removed between the listing and the visit, is skipped; its
policies fall due at the first check after it is unsealed. A tenant with no
dedicated barrier, or whose store cannot be served yet
(`*CapabilityUnsupportedError`), is skipped too. A tenant whose
sweep fails is reported as a `*CredentialTenantRotationError` naming it, and
the sweep goes on to the next. In each store it walks the `barrier`
strategy's credentials and, for each one that is not soft-deleted and whose
enabled policy is due:

1. claims the rotation with a `CompareAndSwap` on the metadata record (one Raft
   transaction on the system shard, so exactly one node wins) that records a claim
   expiring one lease after the moment it is taken, read on the service clock
   for this credential rather than at the start of the pass (see
   [Invariants](#invariants)), and stops here if another caller holds a claim
   that has not expired at that moment;
2. draws the new value from the `RotationValueSource`, unless an earlier
   attempt left a staged value (below). Steps 2 to 4 are one attempt, under a
   deadline of 30 seconds or the claim's own expiry, whichever is sooner. An
   attempt past it fails like any other, and the pass goes on to the next
   credential, so one slow source does not starve the rest; `RotateDue`
   sets no deadline on the pass, and only its caller's context ending stops one;
3. stages the new value: one guarded batch, refused unless the metadata record
   is exactly as read, writes the value under the next version's staged key
   (`credential-staged/<e>/<N+1>`) and the metadata record naming that version
   in `staged`;
4. commits the rotation in one guarded batch, refused unless the metadata
   record and the current value are both exactly as read: it writes the
   previous value under its version key, the new value as the current value,
   and the metadata record, which advances the version, clears `staged`, ends
   the claim, records the claim as a pending cleanup and moves `NextRotation`
   one interval past now, unless the policy or its schedule changed meanwhile.
   No record shows the version advanced and the interval still open, and no
   reader sees the new value without its metadata. A refused batch is re-read
   and re-applied, up to eight times, only while the fresh record still
   carries this claim and still names this staged version; otherwise the
   rotation ends with `ErrRotationClaimLost` having written nothing. If
   steps 2 to 4 failed it ends the claim instead and leaves `NextRotation`
   where it was, so the credential stays due. Ending a failed claim runs even
   after the caller's context is cancelled, under its own 30-second bound
   that starts once the rotation has returned; if that write fails too, the
   claim lapses;
5. deletes every staged value of a version up to the current one, runs `GCExpiredVersions`, then prunes history to `RetainVersions - 1`
   non-current versions, then clears the pending cleanup.

The staged value is the persisted evidence of a value the source already
produced. It is kept under its own `credential-staged/<e>/<n>` key, apart from the
`credential-versions/<e>/<n>` version records (`<e>` is the name in unpadded
URL-safe base64), so the deletes that spend it (step 5 and the rotation's own
post-commit delete) can never remove a version that a concurrent rotation
retained under the same number. A claimant whose metadata record names a
staged version that is still the next version, left by an attempt that failed
or crashed after step 3 and before step 4 landed, lands it from step 4 without
calling the source again, so the source runs once per interval even across
that failure. Only the version the record names is resumed: the staged keys
are never probed, so a staged value the record does not name is never landed.

Every writer of the current value commits through the same kind of batch. A
manual rotation writes the retained version, the current value and the
metadata (with `staged` cleared) in one batch guarded on the metadata record
and the current value as read, and numbers its versions again from the fresh
record when the batch is refused. `StoreCredential` and `SubmitCredential`
write the value as the next version, numbered as a rotation numbers it (a
first store is version 1), with the metadata record that advances the version,
in one batch guarded on the metadata record and the current value as read;
of two stores over one version exactly one lands, and the other numbers its
value again from the fresh record. The store keeps no copy of the value it
replaces (no version record, no history entry), so a version number never
names two values while the credential exists. The same batch clears `staged`
and the rotation operation and deletes the staged value of the record's
staged version and of the new version. A value stored over a destroyed
current version takes the next number, once. The rotation stays due, and the
next check calls the source again, takes the version after the store's and
retains the stored value as the previous version. A delete removes every staged value of the
credential.

A check that finds a pending cleanup on a credential that is not due, with no
unexpired claim held by another caller, runs step 5 alone and does not call the
value source. A failed cleanup is therefore retried on every check until it
lands, not left until the next rotation. Under a policy disabled meanwhile it
reaps expired versions and does no trim.

`RotateDue` reports a failed credential and goes on to the next. Under `manual` it does
nothing: a manual credential has no stored value to replace and the policy is
refused.

**The value source is a seam, and `qrdbd` ships none.** Minting a credential
value means knowing what the credential is for: a database password has to be
changed at the database, an API key issued by its provider. That knowledge
belongs to the application that embeds qrdb, so it supplies the source through
`credentials.WithRotationValueSource`. Without one, every due rotation fails
with `ErrNoRotationValueSource` and the credential stays due, so a source wired
in later picks it up on its next check. Each due credential is reported by
name and keeps its value, versions and `NextRotation`; a source that answers
`ErrNoRotationValueSource` for one credential leaves the next due one in the
same pass to rotate. A source that fails but still returns a Buffer has that
Buffer destroyed, so no copy of a value it produced outlives the attempt.

## Persistence

`barrier` credentials are system records under `__sys:credentials/` (the
values) and its sibling prefixes `__sys:credential-meta/`,
`__sys:credential-versions/` and `__sys:credential-staged/` on the system
shard's replicated KV, so every node reads the same value, policy and
version history; each node's system barrier encrypts them at rest. The
embedded transport's KV, MVCC, batch, transaction and watch services confine
each of those prefixes whole (`pkg/service/hard_confined_keys.go`,
`hardConfinedWholePrefixes`): an embedded caller with KV permission cannot
read or replace a record under any of them, and only the credential verbs
reach them. The migration claims (`__sys:credential-migrations/`) and import
records (`__sys:credential-migration-imports/`) are confined whole the same
way, and a store move (`BindStoreFrom`) carries a credential's import
records with it.
`manual` credentials are **not persisted at all** — they live only in memory
for the life of the process, which is why a restart re-blocks retrieval until
an operator submits again.

Version history carries the version number, the creation time and the
expiry implied by the rotation's grace period. Under `barrier`, a rotation
policy and its `NextRotation` live in the same metadata record, so they persist
with the credential and are removed with it by `delete`.

## Test strategy

**Integration target:** `make integration-test-credentials` (no Docker; selection in `test/integration/features.mk`). It runs the credential CLI suite per protocol on one node, the tenant-store CLI suite per protocol, and the embedded tenant-store suite; and on a three-node cluster a credential, rotation and delete made through one node are read through the others, per protocol. Per-transport accounting is the `credentials` row of `test/integration/COVERAGE.md`.

- **Replicated store, three nodes**: `TestReplicatedCluster`
  (`pkg/credentials/replicated_cluster_test.go`) starts three Raft hosts
  (`sdk/go/testutil/raftharness`) and builds every node's stores the way a
  server does: the system store over the system shard's KV and transaction
  services (`lifecycle.NewReplicatedSealBackend`, the store lifecycle binds),
  and a tenant store over a home group's KV, index and transaction services
  (`lifecycle.NewGuardedKVStoreAdapter`, the store `TenantHomes` serves)
  derived with `ForTenant`. On both stores a value and a rotation policy
  written through one node are read through the other two, a rotation and a
  delete made through one node are seen through the others, and `RotateDue`
  run on all three nodes at once rotates a due credential exactly once and
  draws one rotation value.
- **Unit**: store/retrieve/submit/delete for both strategies, rotation with and
  without a grace period, versioned retrieval including `0` meaning current, GC
  reaping only expired versions, and `CredentialStrategy()`.
- **The enclave lifecycle is tested, not assumed**: destroy on delete and on
  rotation, and opening into a fresh Buffer on read.
- **Delete is tested against the full version history, not just the current
  value**: rotate with a nonzero grace period, delete, then assert every
  version — current and in-grace history alike — is unretrievable, on both
  strategies, across a simulated process restart (a fresh `StorageBarrier`
  unsealing the same durable backend), through `CredentialServicer`, and
  through every CLI-exposed transport (REST, gRPC, QUIC, MCP, Unix).
- **The Buffer path is tested at every hop**: the store (both strategies,
  borrow tracing so no read holds a borrow past its callback), the service
  (`CredentialWireValue` copies out and destroys, and fails closed on a nil or
  already-destroyed Buffer), the resolver (the retrieved Buffer is consumed and
  destroyed; a nil Buffer without an error fails closed; a Buffer returned
  with an error is destroyed, `TestCredentialResolver_FailedRetrieveDestroysItsBuffer`), `BufferFromWire`
  (moves, wipes, refuses empty), and each of the six SDK transports (success,
  server error, nil request, closed transport).
- **Rotation policy**: validation and the `manual` refusal, scheduling and
  clearing, `RotateDue` calling the value source once when a second caller
  arrives while the first holds the claim, a crashed holder's claim lapsing,
  a failing or absent value source, a failed current-value write and a
  cancelled caller context each leaving the credential due (and retried by
  a restarted service), a policy changed during a rotation, the prune, the
  reaper or a rotation keeping it, and pruning to `RetainVersions`. The embedder's value source reaches the
  store through `node.WithCredentialRotationValueSource`.
- **Reserved names** (`TestReservedCredentialNames_*`): every verb refuses, an
  unknown name gets the same answer, lists leave the names out and a tenant's
  store is not affected (`pkg/service/credential_reserved_test.go`); the handle
  reads and writes on a standalone and a raft node, before and after a restart
  (`sdk/go/node/credential_reserved_test.go`); each transport, the embedded one
  included, answers with a permission denial.
- **A pass with no value** (`pkg/credentials/scheduled_faults_test.go`): with
  no source every due credential is reported by name and keeps its value,
  versions and `NextRotation`
  (`TestRotateDue_NoValueSourceLeavesEachCredential`); a source with no value
  for one credential lets the next rotate in the same pass
  (`TestRotateDue_SourceDeclinesOneNextStillRotates`); a failing source's
  Buffer is destroyed (`TestRotateDue_SourceErrorWithValueDestroysIt`).
  `seal.credential_rotation_check_period` refuses zero, negative and
  unparsable values through `Load` and on a hand-built configuration
  (`TestSealCredentialRotationCheckPeriodDuration_HandBuilt`). On every CLI
  protocol, an enabled policy that falls due on a `qrdbd` with no value
  source leaves the value, the version list and the next rotation unchanged
  until the next rotation is two check periods overdue; the api harness's
  `config.test.yaml` sets the period to 1s
  (`TestCLIMultiProtocolCredentialScheduledRotationNoValueSource`).
- **One store**: an unbound service fails every verb with
  `ErrStoreUnavailable`, `BindStore` refuses nil and replaces a bound store,
  and two services bound to one store see each other's credential and policy
  while two concurrent `RotateDue` passes rotate once and call the source once.
- **Tenant stores are tested end to end on every transport**: two tenants
  holding the same name with different values, each reading only its own; one
  tenant's list, retrieve, rotate and delete never reaching the other's or the
  platform's; a principal without the grants refused; and a shared-barrier
  tenant refused for want of a dedicated barrier. The CLI covers REST, gRPC,
  QUIC, MCP and Unix, and the SDK client covers embedded. Unit tests cover
  the service's store resolution, `ForTenant` and its one-time migration from
  the tenant barrier, and the lifecycle option that
  binds the registry.
- **Fail-closed tests** for the protected-config-field rule and for an
  unresolvable reference at boot.
- **Error tests** per function.

## Observability

Credential operations are audited through [../audit/](../audit/). **Values are
never logged or included in audit records** — only names, versions and
outcomes.
