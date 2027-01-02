# Extension seams

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-27
> Inventory of the seams a composer replaces; the options named here are the contract.

An upstream composer (go-xkms with hardware-backed cryptography, go-quicbaas
with managed key custody) extends go-qrdb by passing enhanced implementations
through its composition options. This document inventories every capability
such a composer may need to replace or extend, names the seam and the option
that reaches it, and lists the places where a code path still bypasses the seam
or needs raw key bytes.

## Rules the inventory measures against

1. Every capability has a seam, and go-qrdb ships a software default behind it.
2. The seam is reachable from the composition surfaces, not only from internal
   packages: `pkg/server` options, `sdk/go/node` `NodeOption`s, and the embedded
   transport. It is forwarded in **both** boot paths (`qrdbd` and the SDK node).
3. Operations go to the device that holds the key. A seam that takes a raw
   private key, or returns one, is a gap: a hardware-backed implementation
   cannot satisfy it.
4. Hardware backends are never implemented in go-qrdb. The composition
   direction is one way: composers import go-qrdb.
5. Every seam ships a fake device in tests that holds its key internally and
   serves only operations, which is what proves no key bytes are needed.

## Composition surfaces

| Surface | What it does | Caveat |
| --- | --- | --- |
| `pkg/server` `With*` options | Configure `server.New`. | Services are built by `lifecycle.BuildServices` **before** `server.New`. An option that is not also forwarded into `lifecycle.Infra` does not reach the services. |
| `server.ResolveCryptoOptions` / `CryptoOptions` | Lets a caller read the resolved options and forward them into `Infra`. | Only options surfaced here can be forwarded. |
| `lifecycle.Infra` | The dependency bag consumed by `BuildServices` and `BuildSealServicesOnly`. | `qrdbd` builds it directly; `sdk/go/node` builds it from its options. |
| `sdk/go/node` `NodeOption`s | The embedder entry point. | Options the caller passes as server options come last and win over the node's own. |
| Embedded transport | In-process calls with a caller identity. | The node-sanctioned service principal acts in the system tenant; inside a tenant only under a delegation the tenant issued or through the bounded ceremony context (see the scope note). |
| `sdk/go` re-exports | The seam types an embedder implements (`sdk.CAKeyProvider`, `sdk.CAKeyProviderFactory`, `sdk.ClientCertProvider`, `sdk.VolumeKeyProvider`, `sdk.BarrierKeyProvider`, ...), the SDK constructors over them, and the typed failures a seam returns (`sdk.BarrierKeyRefusedError`, `sdk.BarrierKeyUnavailableError`, matched by `sdk.ErrBarrierKeyRefused` and `sdk.ErrBarrierKeyUnavailable`). | `sdk/go/server` re-exports only part of the `pkg/server` options. `WithTrustAnchors`, `WithReplicatedAuditLogger`, `WithKeyWrapProvider`, `WithKeyWrapRegistry`, `WithKeyDir`, `WithCABootstrap` and `WithClusterJoin` are on `pkg/server` alone, and `keydelivery.NewDecrypter` on `pkg/keydelivery` alone. `test/buildgates/sdk_external_composer_test.go` builds an embedder in a module of its own over `sdk/go/...` for the CA key, login CA, volume key, barrier key, named-database DAO, SPIFFE, delegation, service principal and permission option seams. |

## Capability inventory

**Reachable** `Y` means a composer can supply the implementation through
`sdk/go/node` and `pkg/server` and it takes effect. The last column says what
remains; a remaining gap is listed under [Open gaps](#open-gaps).

| Capability | Seam | Option | Reachable | Remaining |
| --- | --- | --- | --- | --- |
| Node mTLS identity (raft, QUIC, cluster key plane) | `RaftMTLSConfig.Certificate` (`*tls.Certificate` whose `PrivateKey` is any `crypto.Signer`); `lifecycle.RaftTenantClusterConfig.Identity` | `WithRaftMTLS` | Y | none. The Raft transport, the member identity, the key plane's sender and receiver, and the cluster join all take the node identity from the one `*tls.Certificate`. The `Cert`/`Key` PEM pair remains the software path, and `qrdbd` builds the identity from its TLS bundle. |
| Cluster identity (CA trust, bootstrap bundle) | `cakey.CertOnlyProvider`, bootstrap bundle | `WithBootstrapCABundle`, `WithCABootstrap`, `WithClusterJoin` | Y | none for a composer: it enrolls its node however it chooses (see the next row) and hands the result to `WithRaftMTLS` as a signer-backed `Certificate`. `qrdbd`'s own joiner (`clusterenroll.Join`) generates its key in process; that is the daemon's software default, not a composition surface. |
| Cluster enrolment, CSR join | `cakey.Provider` on the server; a caller-built CSR on the joiner, so the key can sit behind a `crypto.Signer` | `StartJoinServer`, `MintJoinToken`, `JoinCSR`, `JoinCSRHTTP` in `sdk/go/clusterenroll` | Y | none |
| Cluster enrolment, convenience join | None. `Resolve`, `ResolveCA` and `Join` generate the node key in process and return PEM | `sdk/go/clusterenroll` | software path only | none: it is the default, and a composer uses the CSR join |
| Server TLS identity | `crypto.Signer` leaf key; `ceremony.CeremonyCA`, `cert.CertProvider`, explicit `tls.Config` | `WithServerTLSKey`, `WithCertProvider`, `WithCeremonyCA`, `WithTLS` | Y | none. `ceremony.ServerTLSConfig` takes the leaf key as a `crypto.Signer`, sends only its public half to the CA, and signs handshakes through it. Unset, each transport's leaf gets a fresh in-memory P-256 key. |
| CA signing | `cakey.Provider` (`crypto.Signer` plus certificate), `cakey.CertOnlyProvider`; in the SDK `sdk.CAKeyProvider`, `sdk.CAKeyAdapter`, `sdk.CAKeyCertOnlyProvider` | `node.WithClusterCAKeyProvider`, `WithCABootstrap`, `Infra.ClusterCAKeyProvider` | Y | none. `ceremony.CeremonyCA.IssueCertificate` certifies a caller-held `IssueCertRequest.PublicKey`. No path returns the CA key. |
| Per-tenant signing (login CA Key B) | `cakey.ProviderFactory` (`sdk.CAKeyProviderFactory`) | `WithCertKeyProviderFactory` on `pkg/server` and `sdk/go/node`, forwarded in both boot paths | Y | none. Mutually exclusive with `WithCertProvider`, which replaces the login CA the factory keys: a node given both fails to build with `CertProviderConflictError`. |
| Holder signing (share claims) | `ceremony.SignShareClaim(crypto.Signer, ...)` | caller supplies the signer | Y | none |
| Holder envelope decryption | `keydelivery.Decrypter` (`hpke.PrivateKey`); `keydelivery.NewDecrypter` over an `ecdh.KeyExchanger` (and a `crypto.Decapsulator` for the hybrid KEM) | caller: `ShareEnvelope.Open(keydelivery.Decrypter)` | Y | none. A device-held key opens through `keydelivery.NewDecrypter`, which sends the key agreement to the device; `OpenWithKey` remains the software path. |
| Node key delivery (HPKE receiver) | `keydelivery.NewReceiver(keydelivery.Decrypter, nodeID, ...)` | `WithKeyDeliveryDecrypter`; `RaftTenantClusterConfig.Decrypter` | Y | none. The receiver opens through the decrypter, which must be the DHKEM(P-256) key of the node's mTLS certificate; a mismatch turns the key plane off. Unset, the default composition converts the node's software key. |
| Seal strategy (system barrier) | `seal.SealingStrategy`, resolved through `seal.NewSystemStrategyRegistry` | `node.WithSealStrategy` (registered under its ID); `server.WithStrategyRegistry` | Y | none. Both boot paths resolve the system barrier's strategies through the registry. |
| Seal strategy registry (system, tenant and database barriers) | `seal.StrategyRegistry` | `server.WithStrategyRegistry`, passed as a node server option; `Infra.StrategyRegistry` | Y | none. `sdk/go/node` overlays it on the system barrier's software strategies; `pkg/database` resolves per-database barriers through it, and `pkg/tenant` through the default `BarrierKeyProvider` over it (next row). |
| Tenant barrier key (per node) | `seal.BarrierKeyProvider`: asked with a `BarrierKeyRequest` (barrier, node, strategy, opaque `KeyRef`, epoch), it returns the `SealingStrategy` plus the `CredentialKind` and `Custody` it declares | `server.WithBarrierKeyProvider`, passed as a node server option; `Infra.BarrierKeyProvider` | Y | none. An injected provider wins; otherwise `seal.NewBarrierKeyProvider` resolves over the `StrategyRegistry`. qrdb never parses a `KeyRef`. |
| Database barrier | Resolves its mode through the `StrategyRegistry` first, then the built-in passphrase, empty and shamir modes; anything else is `UnsupportedBarrierStrategyError` | `server.WithStrategyRegistry` (forwarded to `database.WithBarrierStrategyRegistry`) | Y | none |
| Seal store | `storage.Storage`, opened by the node under `<data-dir>/seal` | none, by design | node-local | see [The seal store](#the-seal-store) |
| Tenant DEK engine | `dek.Provider`; `dek.Keyring` is the software default | `WithDEKProvider` | Y | none |
| Tenant DEK keyring KEK (provider ID and key reference) | `dek.WithProviderID`, `dek.WithKeyRef` on the software `dek.Keyring` | `WithDEKProviderID`, `WithDEKKeyRef` on `pkg/server` and `sdk/go/node`, forwarded through `CryptoOptions` into `Infra.DEKProviderID` and `Infra.DEKKeyRef` in both boot paths | Y | none. Unset, the keyring wraps under the built-in `"software"` provider and the tenant ID. A `WithDEKProvider` device ignores both. |
| Scheduled credential rotation values | `credentials.RotationValueSource` (`sdk.RotationValueSource`), called with the owning tenant bound on its context and the rotation's persisted operation identity, the same on every retry of that rotation, so the source must be idempotent per operation; go-qrdb generates no values, so with none every due rotation reports `ErrNoRotationValueSource` | `node.WithCredentialRotationValueSource`; `credentials.WithRotationValueSource` (`sdk.WithCredentialRotationValueSource`) | Y | none |
| Verifiable-log head signing (create, rotate, sign) | `vlog.HeadSignerProvider` (`sdk.HeadSignerProvider`): `CreateKey` returns the key's reference and public key, which the descriptor records, and `HeadSigner` signs one key version; the software provider (`vlog.NewSoftwareHeadSignerProvider`, the log's sealed `k/<version>` record) is the default | `WithHeadSignerProvider` on `pkg/server` (re-exported by `sdk/go/server`) and `sdk/go/node`, forwarded through `CryptoOptions` into `Infra` | Y | none. A provider that keeps its keys outside go-qrdb returns no record and none is written; its heads verify against the descriptor's public key. An embedder checks a head (`sdk.VlogSignedHead`) with `sdk.VlogVerifyHead`, and matches a log that exists or is absent as `sdk.VlogLogExistsError` and `sdk.VlogLogNotFoundError`, which name it by `sdk.VlogLogID` |
| Key wrap (DEK and backup KEK) | `keywrap.Provider` (`sdk.KeyWrapProvider`), `keywrap.Registry` (`sdk.KeyWrapRegistry`, built by `sdk.NewKeyWrapRegistry`); the errors of the seam are the `sdk.KeyWrap...Error` types | `WithKeyWrapProvider`, `WithKeyWrapRegistry` on `pkg/server` (re-exported by `sdk/go/server`), passed as node server options; `WithKeyDir` on `pkg/server` | Y | none |
| Auth factors | `authfactors.FactorRegistry`, `Factor` | `WithFactorRegistry` | Y | none |
| PIN backend | `pin.PINBackend` | `WithPINBackend` | Y | none |
| Trust anchors | `trustanchor.Registry` | `WithTrustAnchors` | Y | none |
| Peer attestation verifier | `auth.PeerAttestationVerifier` through `middleware.PeerAttestationGate` | `WithPeerAttestationGate` | Y | none |
| Join attestation (a node must pass before it gets a replica) | `joinattest.Gate`, built with `sdk.NewJoinAttestationGate` | `node.WithJoinAttestation` | Y | none |
| Extra authenticators | the auth chain (`auth.Authenticator` at an `auth.ChainPosition`) | `node.WithAuthenticators` | Y | none |
| Authorization decision | `auth.Authorizer`, wrapped around the node's built RBAC and ABAC authorizer for every transport | `node.WithAuthorizerWrapper` | Y | none. A wrapper that returns nil fails the node's construction. |
| Caller identity on `Client` calls | `embedded.ContextBinder` | `node.WithContextBinder` | Y | none. It runs once per call made through `Client`; the node's own internal clients are not bound. |
| Login factor verification | `embedded.FactorVerifier` | `node.WithLoginFactorVerifier`, once per factor type | Y | none. The last verifier registered for a type wins. |
| Login sessions | `embedded.SessionIssuer` | `node.WithSessionIssuer` | Y | none. go-qrdb keeps no session store: without an issuer a login returns no bearer token. |
| Roles and metadata of a logged-in identity | `embedded.IdentityHydrator` | `node.WithIdentityHydrator` | Y | none. Without one the principal's own roles are used. |
| Public registration | `service.RegistrationGate` | `WithRegistrationGate` on `pkg/server` and `sdk/go/node` | Y | none |
| Credential data key wrap | `credentials.KeyWrapper` (`sdk.KeyWrapper`) | `node.WithCredentialKeyWrapper` | Y | none. A node restarted under a different strategy refuses credential reads with `credentials.ErrKeyWrapStrategyMismatch`. |
| Service module on every transport | `apimodule.ServiceModule` | `server.WithModule` (re-exported by `sdk/go/server`) | Y | none |
| Storage backend, standalone data plane | `storage.Storage` | `WithStorageFactory` | Y | none |
| DAO store over embedder-owned storage or services | `sdk.KVStore`; `sdk.NewEmbeddedKVStore(storage.Storage)` runs the KV engine in process with indexes maintained on every write, `server.NewServiceKVStore` (package `sdk/go/server`, so the `sdk/go` root links no server package) adapts a `sdk.KVServicer` with its index and transaction servicers; entities declare compound indexes as `sdk.CompoundIndexDef` through `sdk.CompoundIndexRegisterer`, and the index request types are `sdk.IndexQueryRequest`, `sdk.IndexScanRequest`, `sdk.CompoundIndexQueryRequest`, `sdk.CompoundIndexScanRequest`; both stores offer guarded batches (`sdk.MultiGuardedBatchKVStore`) | `sdk.NewDAO` and `sdk.NewDAOTransactional` over either store | Y | none. The embedded store refuses a numeric, caller-named or foreign-prefix index, and any index on a nested entity type (one containing `/`, whose namespace the engine would compose twice), with `sdk.ErrKVIndexUnsupported`, so a DAO falls back to scans rather than query an index nobody built. Which store to use, and what each maintains: [../run-modes/user.md](../run-modes/user.md#store-go-entities-with-a-dao). |
| Object-storage provider | the go-objstore backend behind an objstore store, by name, settings and credential files; go-objstore supplies the backends and go-qrdb designs none | `sdk/go/storage` `ObjStoreProviders`, `CheckObjStoreProvider`, `NewObjStoreStorage`, `RegisterObjStoreProvider` | Y, in process | none. Consumer: go-quicbaas, which reaches it through `sdk/go/storage` only, with no go-objstore import of its own; higher projects reach it through the go-quicbaas SDK. Refusals and design choices: [architecture.md](../storage-engines/architecture.md#consumers-outside-this-repo). |
| Object storage of a named database, standalone | `database.ObjectStorageOpener`, `database.ObjectStorageSettingsValidator`; `objstoredb.Open` and `objstoredb.ValidateSettings` are the ones go-qrdb ships | `node.WithObjectStorage`, `node.WithObjectStorageValidator` | Y | none. Without them a database with an object-storage block of its own is refused with `database.ObjectStorageNotWiredError`. |
| Storage backend, clustered replicas | `node.ReplicaStorageFactory` | `node.WithReplicaStorageFactory` | Y, `disk` and `fast` | none. The MVCC store and the state machines that carry their own storage refuse the option with `statemachine.ReplicaStorageNotApplicableError`. |
| Backup sink | `service.BackupSink` | `WithBackupSink` | Y | none |
| Audit sink | `audit.AuditLogger` | `WithAuditLogger` | Y | none |
| Replicated audit chain | `service.OptInAuditLogger` | `WithReplicatedAuditLogger`; the node's own is forwarded to every network transport | Y | none |
| Clock | `clock.Clock` | `WithClock` | Y | see [The clock](#the-clock) |
| Rate limiter, auth middleware | `ratelimit.Limiter` | `WithRateLimiter` | Y | none |
| Rate limiter, invitation redeem | `ratelimit.Limiter` | `WithInvitationRedeemLimiter` | Y | none |
| Rate limiter, holder act | `ratelimit.Limiter` | `WithHolderActLimiter` | Y | none |
| Login CA (client certificates) | `cert.CertProvider` (`sdk.ClientCertProvider`); `clienttrust.CertSource` (`sdk.ClientCertSource`) for the client-trust pool | `WithCertProvider` on `pkg/server` and `sdk/go/node`, forwarded into `Infra.CertProvider` in both boot paths | Y | none. It replaces the built-in login CA for every transport. A provider that is not also a `ClientCertSource` issues certificates no node trusts. |
| Volume key custody | `volume.KeyProvider` (`sdk.VolumeKeyProvider`) | `node.WithVolumeKeyProvider` | Y | none |
| Volume backend | `volume.Provider` (`sdk.VolumeProvider`) | `node.WithVolumeProvider` | Y | none |
| DAOs over a named database | `dao.Factory` (`sdk.DAOFactory`) partitioned by database name | `sdk.NewDatabaseDAO`, `sdk.NewDatabaseDAOTransactional`, `sdk.NewClientDAOFactory` | Y | none. A name the factory cannot resolve is refused, never served from the default store. |
| Tenant SPIFFE identity in issued certificates | `spiffe.ID.URI` (`sdk.SpiffeID.URI`) | the composer's own CA calls it | Y | none. It builds only a SAN `TenantFromCert` reads back as the same identity. |
| Tenant of a verified client certificate, before any tenant is bound | `sdk.TenantFromCert(cert, trustDomain)`, the composer-side form of `MTLSAuthenticator.TenantFromCert` | the composer calls it on a public route | Y | none. The same rule, refusals and errors as `sdk.TenantFromClientCert`. |
| System role identifiers | `sdk.SystemRoleIDs(tenantID)` (name to ID for every system role), `sdk.SystemRoleID(tenantID, name)` | the composer calls it to bind or match canonical roles | Y | none. One canonical UUIDv8 ID per role; a fresh map per call. |
| Permission matching (whole-segment wildcard) | `permission.Matches`, `permission.Granted` (`sdk.PermissionMatches`, `sdk.PermissionGranted`), the RBAC authorizer's own matcher | the composer calls it to decide a required permission against held grants | Y | none. Exact `resource:action`, `resource:*`, `*:action`, `*:*` only; a glob prefix admits nothing. Consumer: go-quicbaas. |
| Authorization of a service module's RPCs | the `(qrdb.v1.permission)` method option, `qrdb/v1/permission.proto` under `sdk/go/proto` | the module's own `.proto` imports it | Y | none |
| Service identity (embedder in-process calls) | `node.WithServicePrincipal`, `Node.ServiceContext` | `sdk/go/node` | Y, system tenant | see the scope note |
| Service identity inside a tenant (ceremony context) | `node.WithServicePrincipal`, `Node.TenantServiceContext` | `sdk/go/node` | Y, three operations: read a user, activate a pending user, record a login | refused in a strict-isolation tenant; see the scope note |
| Service identity inside a tenant (tenant-issued delegation) | `sdk.DelegationGrant`, `sdk.DelegationFromCertificate`, `sdk.DelegationCheckLifetime`; issued by `CertClient.IssueDelegation` | `node.WithServicePrincipal` names the one principal a node accepts delegations for; `Node.DelegatedContext` acts under one in process | Y | none. Only the tenant's own CA issues one; see the scope note. |

## What the seams guarantee

- **`dek.Provider`** is the tenant DEK engine: `Encrypt`, `Decrypt`, `Rewrap`,
  `Rotate`, `Retire`, `Status`. `dek.Keyring` is the default and wraps each
  version under a `keywrap.Provider` KEK. A composer's provider replaces the
  engine outright, so a device that holds the tenant keys seals and opens the
  data without ever exporting them. `keywrap.Provider` stays the **key-wrap**
  seam (a KEK wraps a DEK); `dek.Provider` is the **data-encryption** seam.
  They are distinct on purpose: an embedder that keeps the software keyring
  still registers a hardware KEK through `keywrap`. See
  [tenant-dek](../tenant-dek/architecture.md#key-wrapping).
- **`service.BackupSink`** carries backup artifacts to durable storage. Without
  one, backups go to the configured `backup.destination`; with neither they live
  in process memory only. A node given both fails with
  `BackupDestinationConflictError`. `qrdbd` takes `--backup-dir` or
  `backup.destination`, and has no default directory.
- **`ratelimit.Limiter`** replaces the invitation-redeem and holder-act token
  buckets. The redeem limiter is asked once per source address and once per
  tenant under distinct key prefixes. The caller closes any limiter it supplies.
  See [rate-limit](../rate-limit/architecture.md).
- **`StorageFactory`** opens a standalone node's data-plane storage in place of
  the configured backend. The factory receives the data directory and the
  data-plane file system, so a storage that writes files keeps its I/O under the
  barrier. The node closes what the factory returns.
- **`ReplicaStorageFactory`** opens the storage of each clustered replica of a
  `disk` or `fast` state machine in place of `raft.sm_storage`. The factory
  receives the shard ID, the replica ID, the replica's own directory
  (`<data-dir>/sm/shard-<S>-replica-<R>`) and the data-plane file system: the
  barrier's when the seal barrier is enabled, nil otherwise. Each call returns
  storage owned by that one replica, and the node closes it with the replica.
  A factory error fails the replica's open with
  `statemachine.ReplicaStorageOpenError`, so the shard does not start. The
  clustered MVCC store (`raft.sm_type` empty, `pebble` or `mvcc`) opens its own
  Pebble database, and it and the state machines that carry their own storage
  refuse the option with `statemachine.ReplicaStorageNotApplicableError`
  rather than ignore it. `WithStorageFactory` reaches only the standalone
  data plane.
- **`keydelivery.Decrypter`** is the HPKE receive seam. The receiver and
  `ShareEnvelope.Open` open through it, so a device that performs the key
  agreement never exposes the private key. `WithClock` on the receiver anchors
  its freshness window and replay guard to the node's clock.

### The clock

`clock.Clock` is threaded through the lessor (lease time and its expiry
sweeper), the key-delivery receiver (freshness and replay window), invitation
expiry, the token buckets behind the redeem and holder-act limiters, the SO PIN
lockout over the node's seal store (`pin.WithLockoutClock`: its backoffs,
aggregate window and stale-counter eviction), and a share holder's claim
challenge, which is issued and expires on it (`CeremonyService.SetClock`,
carried to every tenant and database holder authority through
`HolderDeps.Clock`). A nil clock keeps the real one. A PIN backend the composer
injects is decorated with the lockout where it is handed over, so a composer
that wants its own clock on that lockout decorates it first with
`pin.NewLockoutBackend(b, pin.WithLockoutClock(c))`; the first decoration of a
backend is the one every later wrapper shares. Certificate validity and
enrolment stamps are records, not gates, and stay on the wall clock.

### The seal store

The seal store holds the node's own seal state, including what the seal
strategy sealed. Per-node seal keys are the one node-local state the
architecture allows, so the store is opened by the node under
`<data-dir>/seal` and is not injectable. The seam a composer uses to put the
**root key** behind a device is the seal strategy, not the store: the store
holds only what the strategy sealed.

## Open gaps

None.

## Scope note: service identity

`node.WithServicePrincipal` sanctions one principal for the embedder's own
in-process work. Its identity is `qrdb-service:<name>` in the **system
tenant**, its permissions are exactly those registered for it, and no network
transport accepts it on its own say-so. See
[api-server engineering](../api-server/engineering.md#service-principal).

With the one exception below, it cannot act in another tenant on the platform's
authority, and that is deliberate. The system owner and the platform never read
tenant data, so no platform-side setting may let a service principal act as a
tenant.

The exception is the login ceremony. It is in process only, and it reaches one
tenant's user records and no other tenant data.
`Node.TenantServiceContext(ctx, tenantID)` returns a context in which the
principal can, inside that one tenant, read a user by id or email, activate a
pending user and record a login, and nothing else. It holds only those of
`users:read`, `users:enable` and `users:record_login` that the principal was
granted, acts for two minutes, is never forwarded to another node, and is
refused for the system tenant, for a tenant that is not active and for a
tenant under strict isolation. Its authorization decisions are audited to the
tenant's trail, and a call that cannot be recorded is refused.

For everything else the principal acts inside a tenant only under a delegation
the **tenant** issues. No option turns delegation on or off or changes its
scope, and there is no fallback. A delegation is:

- a short-lived X.509 client certificate from the tenant's own login CA (which
  may be hardware-held through `WithCertKeyProviderFactory`), at most 24 hours;
- naming the principal and the delegated permissions in a **critical**
  extension, so a verifier that does not understand it rejects it;
- issued only on the tenant's authority — its own `certs:delegate` path, or a
  standing delegation policy it wrote. The system tenant cannot issue one, and
  a delegated caller can only renew its own under such a policy;
- verified by the existing mTLS chain on every transport, re-verified when
  forwarded to the leader, and audited to the tenant's trail on every use;
- holding the delegated scope intersected with the permissions registered
  under the principal's name;
- withdrawn early through ordinary revocation by serial.

An embedder reads a grant with `sdk.DelegationFromCertificate` and
`sdk.DelegationCheckLifetime` without importing anything outside `sdk/go`. See
[identity-rbac](../identity-rbac/architecture.md#tenant-issued-delegations) and
[certificate-authority](../certificate-authority/architecture.md#delegations-to-a-service-principal).

The extension is named `tp-delegation`, object identifier
`1.3.6.1.4.1.29377.101.24`.
