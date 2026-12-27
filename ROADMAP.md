# go-qrdb roadmap

> **Status: REFERENCE** · Owner: Software Department · Last verified: 2026-11-20

## Mission

The cluster engine and database system for every project in the stack: embedded, standalone or Raft-clustered, on go-quicraft's multi-group Raft consensus and QUIC Raft transport. Its `sdk/go` and service interfaces are the base of go-xkms and go-quicbaas: the data plane, cluster formation, barrier and seal, Shamir custody, identity and the single RBAC PDP. One cluster engine and one datastore per deployment, tenants strictly isolated; boundaries in [docs/SPEC.md](docs/SPEC.md#boundaries).

## Milestones

- [Working fundamentally: Raft clustering and storage](../../milestone/28) — RC — projected 2026-10-21 16Z
- [Dev complete](../../milestone/12) — RC — projected 2026-10-22 10Z — criteria in [docs/SPEC.md](docs/SPEC.md#release-criteria)

## Complete

- **key-value** — KV, MVCC revisions, consistency levels, compaction — [docs/key-value/](docs/key-value/) — done
- **webui-kv-options** — the data tab sets consistency level and write mode, put-if-absent and CAS — [#1880](../../issues/1880), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **webui-data-workspace** — the data workspace and databases pages run on the shared design system, in the browser and on the desktop — [#1792](../../issues/1792), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **transactions** — CAS transactions, atomic batches, file import — [docs/transactions/](docs/transactions/) — done
- **guarded-swap** — `sdk.GuardedSwap` — [docs/guarded-swap/](docs/guarded-swap/) — done
- **storage-compare-and-swap** — `CompareAndSwap` on the `Storage` interface; atomic file-engine guarded writes — [#649](../../issues/649), [#632](../../issues/632), [docs/guarded-swap/](docs/guarded-swap/) — done
- **watch** — change streams with replay — [docs/watch/](docs/watch/) — done
- **leases** — TTL leases and cascade expiry — [docs/leases/](docs/leases/) — done
- **webtransport-upstream** — carry the patched webtransport-go copy for alpha and watch upstream (ruling 1957) — [#1688](../../issues/1688), [#1244](../../issues/1244), [docs/api-server/](docs/api-server/) — done
- **distributed-locks** — locks with fencing tokens — [docs/distributed-locks/](docs/distributed-locks/) — done
- **coordination** — the SDK coordination surface — [docs/coordination/](docs/coordination/) — done
- **secondary-indexes** — indexes, query planner, DAO aggregations — [docs/secondary-indexes/](docs/secondary-indexes/) — done
- **webui-index-case-insensitive** — the index manager creates case-insensitive indexes — [#1882](../../issues/1882), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **numeric-index-ranges** — numeric RANGE plans order numerically — [#36](../../issues/36), [docs/secondary-indexes/](docs/secondary-indexes/) — done
- **full-text-search** — inverted index under `qrdb_fts` — [docs/full-text-search/](docs/full-text-search/) — done
- **collections** — document collections and ID strategies — [docs/collections/](docs/collections/) — done
- **sql** — MySQL and PostgreSQL wire protocols — [docs/sql/](docs/sql/) — done
- **row-locking** — SQL row locks, deadlock detection — [docs/row-locking/](docs/row-locking/) — done
- **vectors** — vector namespaces, k-NN and hybrid search — [docs/vectors/](docs/vectors/) — done
- **time-series** — metrics, aggregation, retention — [docs/time-series/](docs/time-series/) — done
- **embeddings** — text-to-vector provider proxy — [docs/embeddings/](docs/embeddings/) — done
- **webui-embeddings** — the embeddings page embeds text and lists models — [#1884](../../issues/1884), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **rag** — chunking, ingestion, semantic retrieval — [docs/rag/](docs/rag/) — done
- **webui-etcd-endpoint** — the database wizard enables etcd and the detail page shows its endpoint — [#1886](../../issues/1886), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **databases** — multi-database lifecycle — [docs/databases/](docs/databases/) — done
- **webui-database-seal** — database detail seals and unseals a database — [#1887](../../issues/1887), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **storage-engines** — file, memory, pebble, namespace and go-objstore backends, selected by configuration — [docs/storage-engines/](docs/storage-engines/) — done
- **volume-pools** — named volume pools — [docs/volume-pools/](docs/volume-pools/) — done
- **volume-pool-tenant-moves** — tenant moves between volume pools, in phase 2 — [#1865](../../issues/1865), [docs/volume-pools/](docs/volume-pools/) — done
- **backup-restore** — snapshots, verification, selective restore — [docs/backup-restore/](docs/backup-restore/) — done
- **clustering** — discovery, formation, membership, rebalance — [docs/clustering/](docs/clustering/) — done
- **bounded-startup-read** — each startup wait of a restarted node bounded, retried and reported — [#668](../../issues/668), PR [#714](../../pulls/714), [docs/clustering/](docs/clustering/) — done
- **clusterenroll-coverage** — `pkg/clusterenroll` coverage back to its baseline — [#652](../../issues/652), [docs/clustering/](docs/clustering/) — done
- **run-modes** — standalone and Raft run modes — [docs/run-modes/](docs/run-modes/) — done
- **capabilities** — the effective runtime feature profile — [docs/capabilities/](docs/capabilities/) — done
- **wire-version** — every transport and the Go SDK report the wire protocol revision (`wireVersion`); a breaking `.proto` change must raise it, checked by `make check-proto-breaking` in lint-gates — [#1778](../../issues/1778), [docs/capabilities/](docs/capabilities/) — done
- **configuration** — load order, validation, flag and YAML mapping — [docs/configuration/](docs/configuration/) — done
- **deployment** — host requirements — [docs/deployment/](docs/deployment/) — done
- **release** — `make release-alpha`, lockstep module tags — [docs/release/](docs/release/) — done
- **ci-actionlint** — `make lint` runs actionlint — [#636](../../issues/636), [docs/release/](docs/release/) — done
- **port-reservation-package** — the shared port-reservation package — [#306](../../issues/306), [docs/api-server/](docs/api-server/) — done
- **api-server** — the unified multi-protocol server — [docs/api-server/](docs/api-server/) — done
- **webtransport-session** — WebTransport sessions (draft-ietf-webtrans-http3-16) on the REST HTTP/3 listener behind an authenticated, tenant-bound CONNECT route — [#1244](../../issues/1244), [docs/api-server/](docs/api-server/) — done
- **request-context-dpop** — DPoP proof, method and URI in the request context — [#646](../../issues/646), [docs/api-server/](docs/api-server/) — done
- **barrier-seal** — the at-rest barrier, strategies, per-node keys — [docs/barrier-seal/](docs/barrier-seal/) — done
- **seal-store-transports** — seal store data and management verbs are embedded-only and every remote transport refuses them; seal and unseal stay on every transport; permissions on all six transports — [#1647](../../issues/1647), PR [#1687](../../pulls/1687), [docs/barrier-seal/](docs/barrier-seal/) — done
- **sealed-mode-serving** — adopt the go-quicraft release candidate, with sealed-mode serving — [#659](../../issues/659), PR [#695](../../pulls/695), [docs/barrier-seal/](docs/barrier-seal/) — done
- **seal-pause-resume** — seal pauses every shard the node hosts; unseal resumes them — PR [#695](../../pulls/695), [docs/barrier-seal/](docs/barrier-seal/) — done
- **shamir-custody** — Security Officers, M-of-N shares, rekey — [docs/shamir-custody/](docs/shamir-custody/) — done
- **webui-recovery-keys** — the seal manager generates and deletes recovery keys — [#1898](../../issues/1898), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **ceremony** — the initialization ceremony and share lifecycle — [docs/ceremony/](docs/ceremony/) — done
- **firstboot** — system tenant, built-in roles, platform admin — [docs/firstboot/](docs/firstboot/) — done
- **trust-bootstrap** — the client-side CA trust command shape — [docs/trust-bootstrap/](docs/trust-bootstrap/) — done
- **certificate-authority** — client certificate issuance, export, revocation — [docs/certificate-authority/](docs/certificate-authority/) — done
- **trust-anchors** — per-tenant registered CAs — [docs/trust-anchors/](docs/trust-anchors/) — done
- **key-wrapping** — the KEK provider seam, backup envelopes — [docs/key-wrapping/](docs/key-wrapping/) — done
- **tenant-dek** — the per-tenant DEK keyring — [docs/tenant-dek/](docs/tenant-dek/) — done
- **hardware-crypto-seams** — every key, signing and encryption need is a composer-supplied seam with a software default — [#913](../../issues/913), [docs/barrier-seal/](docs/barrier-seal/), [docs/key-wrapping/](docs/key-wrapping/), [docs/tenant-dek/](docs/tenant-dek/), [docs/certificate-authority/](docs/certificate-authority/), [docs/clustering/](docs/clustering/), [docs/volume-pools/](docs/volume-pools/), [docs/auth-factors/](docs/auth-factors/), [docs/release/extension-seams.md](docs/release/extension-seams.md) — done
- **identity-rbac** — users, roles, the RBAC PDP — [docs/identity-rbac/](docs/identity-rbac/) — done
- **registration-policy** — account registration mode (invite_only by default, or open) as a node default with a per-tenant override, enforced in RegistrationService — [docs/identity-rbac/registration.md](docs/identity-rbac/registration.md) — done
- **webui-user-lifecycle** — the users page activates, suspends and looks up accounts — [#1892](../../issues/1892), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **webui-own-permissions** — a my-permissions page lists the caller's effective permissions — [#1894](../../issues/1894), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **webui-abac-policies** — the policies page manages ABAC policies — [#1895](../../issues/1895), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **identity-hydrator** — `WithIdentityHydrator`; the login Subject is the immutable user id — [#671](../../issues/671), [docs/identity-rbac/](docs/identity-rbac/) — done
- **embedded-explicit-identity** — `Node.ServiceContext` and `Node.DelegatedContext`: an embedded call carries an explicitly presented identity, a tenant delegation verified on every call — [#873](../../issues/873), [docs/identity-rbac/](docs/identity-rbac/) — done
- **user-password-self-scope** — the User role holds self-scoped `passwords:write` and `passwords:delete` — [docs/auth/](docs/auth/) — done
- **role-delete-cascade** — deleting a role removes it from every holder — [#697](../../issues/697), [docs/identity-rbac/](docs/identity-rbac/) — done
- **sdk-abac-condition-parser** — sdk/go type and constructor aliases for the ABAC condition parser, so consumers validate conditions with the server's own parser — [docs/auth/](docs/auth/) — done
- **webui-auth-factors** — the auth factors page enrols and manages factors — [#1897](../../issues/1897), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **audit** — compliance audit logging and query — [docs/audit/](docs/audit/) — done
- **webui-desktop-audit-verify** — the audit page verifies the chain on the desktop — [#1889](../../issues/1889), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **webui-desktop-metrics** — the metrics page charts on the desktop — [#1888](../../issues/1888), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **rate-limit** — per-permission throttling on every transport — [docs/rate-limit/](docs/rate-limit/) — done
- **attested-caller** — the attested-caller gate — [docs/attested-caller/](docs/attested-caller/) — done
- **multi-tenancy** — isolation ladder, quotas, per-tenant barriers — [docs/multi-tenancy/](docs/multi-tenancy/) — done
- **webui-tenant-metadata** — tenant detail shows and edits description and metadata — [#1890](../../issues/1890), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **webui-tenant-barrier-status** — the tenants page seals tenant barriers, shows status and lists deleted tenants — [#1891](../../issues/1891), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **typescript-sdk** — the `@qrdb/sdk` TypeScript client — [docs/typescript-sdk/](docs/typescript-sdk/) — done
- **desktop-gui** — the Wails desktop application — [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **protected-memory** — `RetrieveCredential` and secret DTOs; key material across the `EncryptionBarrier`; unseal shares; zeroizable entity field — [#22](../../issues/22), [#145](../../issues/145), [#79](../../issues/79), [#633](../../issues/633), PR [#681](../../pulls/681), [docs/barrier-seal/](docs/barrier-seal/), [docs/credentials/](docs/credentials/) — done
- **credentials** — named credentials, versioned rotation; scheduled rotation policies, their transport and CLI verbs, whole-store moves; consumer go-quicbaas — [#1201](../../issues/1201), [#1185](../../issues/1185), [docs/credentials/](docs/credentials/) — done
- **credential-store-seam** — the credential store's data key kept wrapped by a pluggable key-wrap strategy; soft delete, version destroy keeping the tombstone, per-secret metadata — [#2238](../../issues/2238), [docs/credentials/](docs/credentials/) — done
- **tenant-undo-id-reuse** — an undone tenant create leaves an undone tombstone; the ID is reusable once every serving node has acknowledged its cleanup — [#775](../../issues/775), [docs/multi-tenancy/](docs/multi-tenancy/) — done
- **tenant-first-admin** — a tenant exists only with its first Admin bound: every path that creates a tenant binds its first Admin in the same atomic step or creates nothing, so no tenant is left with nobody who can grant a role in it (go-quicbaas #2963) — [#1876](../../issues/1876), [docs/identity-rbac/](docs/identity-rbac/) — done
- **identity-tenant-owner** — a typed TenantOwner on transport.Identity, set by the identity hydrator from the role store; the field consumers authorize on — [docs/identity-rbac/](docs/identity-rbac/) — done
- **rbac-list-own-permissions** — RBACClient.ListOwnPermissions lists the authenticated caller's own effective permissions, authentication only, on every transport and the CLI — [docs/identity-rbac/](docs/identity-rbac/) — done
- **iam-policy-enabled-presence** — a presence-tracked enabled field on ABAC policies (absent = enabled, false = skipped), returned unchanged on every read — [docs/auth/](docs/auth/) — done
- **abac-condition-value-quoting** — RFC 8259 JSON-string quoting for ABAC condition values: a quoted value is one token, unquoted values unchanged, malformed quotes rejected — [docs/auth/](docs/auth/) — done
- **range-delete** — engine range delete for dropped databases — [#457](../../issues/457), [docs/key-value/](docs/key-value/) — done
- **dead-code-triage** — unreachable symbols triaged, wired or deleted — [#350](../../issues/350), [docs/release/](docs/release/) — done
- **documentation** — ROADMAP names every milestone and folder; document banners; RC spec scrub; agent spec home — [#657](../../issues/657), [#658](../../issues/658), [#635](../../issues/635), [#634](../../issues/634), [docs/README.md](docs/README.md) — done
- **default-roles** — shipped default roles every tenant starts with; they carry the OTA activate and confirm permissions — [#737](../../issues/737), [docs/identity-rbac/](docs/identity-rbac/), [docs/firstboot/](docs/firstboot/) — done
- **device-onboarding-permission** — device onboarding is a tenant-scoped permission, not a role; each tenant onboards its own devices — [#738](../../issues/738), [docs/identity-rbac/](docs/identity-rbac/) — done
- **ota-activate-confirm-permissions** — OTA activate and confirm are tenant-scoped permissions, not roles — [#737](../../issues/737), [docs/identity-rbac/](docs/identity-rbac/) — done
- **spiffe-trust-domain-tenant** — the tenant is the SPIFFE trust domain — [docs/auth/](docs/auth/) — done
- **embedder-seams** — `sdk/go` exposes the seams embedders need — [#626](../../issues/626), PR [#681](../../pulls/681), [docs/release/extension-seams.md](docs/release/extension-seams.md) — done
- **lease-reads** — lease reads documented as linearizable under the 1 % clock-rate bound — [#678](../../issues/678), PR [#681](../../pulls/681), [docs/key-value/](docs/key-value/) — done
- **auth-factor-claim** — conditional factor add; hard delete of a rolled-back add — [#655](../../issues/655), [#684](../../issues/684), PR [#681](../../pulls/681), [docs/auth-factors/](docs/auth-factors/) — done
- **storage-latency-observability** — go-quicraft host metrics on /metrics, storage syncs timed, a slow-sync warning — [#742](../../issues/742), [docs/api-server/](docs/api-server/) — done
- **rolling-enable-encryption** — `cluster enable-encryption` recycles one node at a time from a replicated per-node step record, behind a cluster feature gate — [#775](../../issues/775), [docs/barrier-seal/](docs/barrier-seal/) — done
- **identity-ou-spiffe-agree** — tenant identity requires both a subject OU and a SPIFFE ID SAN that agree; no fallbacks; every issuer sets both — [#777](../../issues/777), [docs/identity-rbac/](docs/identity-rbac/), [docs/firstboot/](docs/firstboot/) — done
- **optional-auth-route** — a `HandleOptional` route mode on `ModuleHTTPRegistrar`: a presented credential runs the auth chain, none admits an anonymous caller, an invalid one is rejected; consumer go-quicbaas #1457 — [docs/api-server/](docs/api-server/) — done
- **file-backend-encryption** — file backend encrypted at rest under the node barrier — [#630](../../issues/630), PR [#681](../../pulls/681), [docs/storage-engines/](docs/storage-engines/) — done
- **lease-keepalive-latency** — no heavy keepalive tail — [#275](../../issues/275), PR [#681](../../pulls/681), [docs/leases/](docs/leases/) — done
- **tenant-metadata-description** — `UpdateTenantRequest` and `TenantInfo` carry `Metadata` and `Description`, persisted in the tenant record, on every transport and the Go SDK; consumer go-quicbaas #1518 — [docs/multi-tenancy/api.md](docs/multi-tenancy/api.md) — done
- **batch-revision** — `transport.BatchResponse.Revision` is the one MVCC revision a batch committed at, on every transport — [#798](../../issues/798), [docs/transactions/](docs/transactions/) — done
- **webui-batch-revision** — the batch tab shows the committed revision — [#1881](../../issues/1881), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **sdk-embedded-index-service** — sdk/go type and constructor aliases for the index service — [#928](../../issues/928), [docs/secondary-indexes/](docs/secondary-indexes/) — done
- **sdk-compaction-policy-reexport** — sdk/go type, constant and value aliases for the compaction policy — [#927](../../issues/927), [docs/key-value/](docs/key-value/) — done
- **sdk-user-error-reexport** — sdk/go aliases for the user lifecycle and activation errors — [#1822](../../issues/1822), [docs/identity-rbac/](docs/identity-rbac/) — done
- **sdk-rbac-authorization-reexport** — sdk/go aliases for the surfaces a layer above authorizes its own requests with — [docs/identity-rbac/](docs/identity-rbac/), [docs/audit/](docs/audit/) — done
- **barrier-passphrase-change** — a supported system-barrier passphrase change on every transport, the CLI, the TypeScript SDK and `Node.ChangePassphrase` — [#632](../../issues/632), [docs/barrier-seal/](docs/barrier-seal/) — done
- **fsync-stall-leadership** — leadership survives a bounded follower WAL fsync stall; adopts go-quicraft's heartbeat-under-fsync seam — [docs/clustering/](docs/clustering/) — done
- **lean-node-build** — opt-in `qrdb_*` tags for a lean embedded node — [#627](../../issues/627), [docs/run-modes/](docs/run-modes/) — done
- **cluster-verification** — the qrdb-3-node-proven gate passes on the three-node cluster; cluster suites green on main — [#668](../../issues/668), [#671](../../issues/671), [#679](../../issues/679), [docs/cluster-verification/](docs/cluster-verification/) — done
- **fips-140-3** — the FIPS 140-3 job (ci.yml `fips`) green and measured; clusterenroll on the P-256 handshake — [#618](../../issues/618), [#608](../../issues/608), [#20](../../issues/20), [#118](../../issues/118), [docs/seal/fips140-mode.md](docs/seal/fips140-mode.md), [docs/clustering/architecture.md](docs/clustering/architecture.md#member-side-csr-join-key-a-cluster-ca) — done
- **tenant-delegation** — a tenant-controlled, revocable, audited delegation for an embedder's server-owned work in that tenant: a standing delegation policy, `Node.MintDelegation` and `Node.DelegatedContext`; consumer go-quicbaas #1814 — [#1187](../../issues/1187), [docs/identity-rbac/](docs/identity-rbac/), [docs/certificate-authority/](docs/certificate-authority/) — done
- **webui-delegation-policies** — tenant detail manages delegation policies — [#1896](../../issues/1896), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **invitation-reissue-supersedes** — re-inviting a pending account supersedes every earlier token in one guarded write (`invite.Store.Reissue`); activation recorded apart from redemption — [#1196](../../issues/1196), [docs/identity-rbac/](docs/identity-rbac/) — done
- **role-grant-rule** — a grantor may grant only permissions it holds (`*role.GrantExceedsHolderError`) — [#1279](../../issues/1279), [docs/identity-rbac/architecture.md](docs/identity-rbac/architecture.md#the-grant-rule) — done
- **webui-role-reconcile** — the roles page reconciles built-in roles — [#1893](../../issues/1893), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — done
- **tenant-agent-role** — a built-in, tenant-scoped `tenant-agent` role for a Tenant Agent principal with least-privilege grants within its one tenant (go-quicbaas #2462) — [#1877](../../issues/1877), [docs/identity-rbac/](docs/identity-rbac/) — done
- **tenant-barrier-signed-init** — a two-phase signed tenant barrier init for a first admin's key that signs away from the node; consumer go-quicbaas #1814 — [#1213](../../issues/1213), PR [#1402](../../pulls/1402), [docs/multi-tenancy/api.md](docs/multi-tenancy/api.md#signed-barrier-init-a-first-admins-key-that-signs-elsewhere) — done
- **seal-quiesce** — sealing an at-rest barrier quiesces the encrypted stores under it, then refuses new work with `ErrBarrierSealed` — PR [#1403](../../pulls/1403), [docs/barrier-seal/](docs/barrier-seal/) — done
- **kv-versions** — a caller reads a key's version, the number a transaction's `version` compare reads; transaction branches answer gets and ranges inside the transaction — [#1212](../../issues/1212), [docs/key-value/](docs/key-value/) — done
- **iam-exposure** — the IAM surface go-xkms needs: device-share permissions, roles only from the bound user record, sdk re-exports of devices:onboard, HoldsSystemRole and the keys/certs/passwords/ssh/pin/piv permissions, the object-owner rule, Unix-socket peer-credential identity, a shared-password override permission, a tenant status filter; consumer go-xkms — [#1651](../../issues/1651), [docs/identity-rbac/](docs/identity-rbac/) — done
- **verifiable-log** — an append-only Merkle-tree database type per tenant with proofs and owner-signed tree heads — [#1613](../../issues/1613), PR [#1655](../../pulls/1655), [docs/databases/](docs/databases/), [docs/plans/1613-verifiable-log.md](docs/plans/1613-verifiable-log.md) — done
- **object-storage-provider-seam** — the provider side of the object-storage seam: go-quicbaas configures the provider per go-objstore backend; go-qrdb designs no backend of its own — [docs/storage-engines/](docs/storage-engines/) — done
- **object-storage-provider** — object storage is configurable as a backend storage provider of go-qrdb's storage API, the `pkg/storage.Storage` seam; go-objstore supplies the backends; a database's `backend: objstore` opens in the node's bucket under a prefix of its own — [#1862](../../issues/1862), [docs/storage-engines/](docs/storage-engines/) — done
- **object-storage-credential-handle** — the object-storage credential crosses the seam as the go-enclave protected-memory credential handle; adopts go-objstore#16 — [#1143](../../issues/1143), [docs/storage-engines/](docs/storage-engines/) — done
- **etcd-watch** — etcd watch with ranges, `prev_kv`, filters, fragments and progress that never runs ahead of delivered events; lease expiry emits deletes — [#2207](../../issues/2207), [docs/etcd-watch/](docs/etcd-watch/) — done
- **etcd-status** — etcd `Status` reports an accepted server version, database size, Raft term, applied index and the actual leader — [#2208](../../issues/2208), [docs/etcd-status/](docs/etcd-status/) — done
- **etcd-range-delete** — etcd `Range` with `count` and `more` from one read at one revision, compacted and future-revision errors, `RangeStream` unimplemented; `DeleteRange` at one revision; `Put` returns `prev_kv` — [#2206](../../issues/2206), [docs/etcd-range-delete/](docs/etcd-range-delete/) — done
- **firstboot-seed** — first boot applies a signed seed exactly once, all or nothing, verified through an injected seam — [#2204](../../issues/2204), [docs/firstboot-seed/](docs/firstboot-seed/) — done
- **feature-withdraw** — an operator withdraws a prepared, not yet activated cluster feature — [#2123](../../issues/2123), [#2124](../../issues/2124) — done
- **secret-resolution-status** — `ConfigProcessor.Process` reports a per-reference outcome (path, resolved, error) and never a value; consumer go-quicbaas — [#2559](../../issues/2559), [docs/credentials/](docs/credentials/) — done
- **etcd-range-page-memory** — a limited etcd `Range` loads the values of only the keys it answers — [#2452](../../issues/2452) — done
- **etcd-range-bounds** — a key and `range_end` address the same keys in `Range`, `DeleteRange` and the compares and operations of a `Txn` — [#2452](../../issues/2452), [docs/etcd-compatibility/](docs/etcd-compatibility/) — done

## Now

- **etcd-compatibility** — per-database etcd v3 endpoints; ships with etcd-txn — [docs/etcd-compatibility/](docs/etcd-compatibility/) — in progress
- **replica-forwarding** — forward to the replica leader on every transport; for an isolated tenant only inside its serving set — [docs/replica-forwarding/](docs/replica-forwarding/) — in progress
- **strict-tenant-isolation** — a home store per strict tenant; per-node tenant barrier init; every group confined to the serving set with a dedicated WAL; a tighten-only floor; only the first Admin's public data on the platform before setup — [#683](../../issues/683), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **tenant-isolated-by-default** — every tenant, the system tenant included, in its own isolated store; the prefix type removed — [#1729](../../issues/1729), [docs/multi-tenancy/](docs/multi-tenancy/), [docs/plans/1729.md](docs/plans/1729.md) — open
- **arm64-release** — linux-arm64 and arm64-fips release artifacts; the integration suite once on arm64 before the RC — [#702](../../issues/702), [docs/release/](docs/release/) — in progress
- **separation-of-duties** — SO separation of duties is enforced in compliance mode only; the optional SO holds in both postures — [#1128](../../issues/1128), [#1042](../../issues/1042), [docs/identity-rbac/](docs/identity-rbac/) — in progress
- **webui-access** — the Access pages run on the shared design system — [#1793](../../issues/1793), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — in progress
- **webui-sql-schema-privileges** — the SQL tab browses the schema and manages privileges — [#1883](../../issues/1883), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — in progress
- **webui-rag** — the RAG page ingests documents and runs semantic queries — [#1885](../../issues/1885), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — in progress
- **webui-tenant-dek** — the tenant keys page shows and rotates the DEK — [#1899](../../issues/1899), [qrdb-console](https://github.com/automate-the-things/qrdb-console) — in progress
- **maintenance** — the standing maintenance row: dependency updates and CI configuration, worked on `row/1708-maintenance`; it never gates a release — [#1708](../../issues/1708) — in progress
- **auth-factors** — the `Factor` framework, PIN custody — [#1809](../../issues/1809), [docs/auth-factors/](docs/auth-factors/) — in progress
- **credential-store-backends** — the credential store keeps values through a registered backend that names its custody class, with one exported conformance suite (registry, custody record and suite landed in PR #2246; custody on every transport read, the release-on-evidence refusal in `provider-envelope` stores, and the suite's refusal cases on a move for `provider-plaintext` and `provider-envelope` fakes and on create and policy addition for a `provider-envelope` fake remain); consumers go-xkms and go-quicbaas — [#2227](../../issues/2227), [docs/credentials/](docs/credentials/) — in progress
- **module-single-descriptor** — a module registers one protobuf service descriptor; the host serves it on embedded, unix, gRPC, QUIC, REST and MCP from it, each in its own wire protocol, and reads permissions only from the proto option — [#2353](../../issues/2353), [docs/plans/2353.md](docs/plans/2353.md) — in progress
- **module-rest-derivation** — REST routes for module methods come from HTTP annotations or a default route, with proto JSON bodies under the proto field names — [#2355](../../issues/2355), [#2597](../../issues/2597) — in progress
- **module-mcp-derivation** — MCP tools are generated from the method descriptor: name, schema and permission — [#2356](../../issues/2356) — in progress
- **module-shared-request-policy** — authentication, authorization, rate limiting and audit run through one transport-neutral pipeline keyed by method name — [#2357](../../issues/2357), [#2682](../../issues/2682), [docs/plans/2357.md](docs/plans/2357.md) — in progress
- **module-quic-streaming** — QUIC carries a module's server-streaming methods — [#2359](../../issues/2359) — in progress
- **index-paging** — an index page reads no more than its limit — [#2570](../../issues/2570), [docs/secondary-indexes/](docs/secondary-indexes/) — in progress

## Next


## Later

- **sbom** — signed CycloneDX SBOM per released artifact; licence check on every PR against `docs/licence-allowlist` (owner rulings 2121, 2122) — [#2818](../../issues/2818) — planned
- **release-readiness** — release readiness for the public release — [#565](../../issues/565), [docs/release/](docs/release/) — open
- **rolling-upgrades** — mixed-version rolling upgrades between adjacent releases: wire-version negotiation, typed refusal of version gaps, a cross-release compatibility matrix (N to N+1 both ways, mid-upgrade cluster) — [#1628](../../issues/1628), PR [#1638](../../pulls/1638), [docs/rolling-upgrades/](docs/rolling-upgrades/) — in review
- **etcd-txn** — an etcd `Txn` is one entry of the atomic transaction service at one revision, with an absent key comparing as zero; completes etcd-compatibility — [docs/etcd-compatibility/](docs/etcd-compatibility/) — open
- **public-surface-stability** — every public surface listed with its version; free to change until the version 1 release-candidate freeze, additive only after it; guards that fail the build on an incompatible change — open
- **serving-set-placement** — every Raft group of a tenant has replicas only on the nodes its signed placement policy admits — [docs/serving-set-placement/](docs/serving-set-placement/) — open
- **module-transport-coverage-assert** — at start-up every method of every module is served on each enabled transport or excluded in its proto with a reason — [#2354](../../issues/2354), [docs/plans/2354.md](docs/plans/2354.md) — open
- **module-transport-e2e** — an end-to-end test registers one module once and calls it on all six transports with one identity — [#2358](../../issues/2358), [docs/plans/2358.md](docs/plans/2358.md) — open
- **module-client-connections** — `sdk/go` gives one gRPC client connection per transport, so a service's generated client is its client on every transport; consumers go-xkms, go-quicbaas and go-trusted-platform — [#2765](../../issues/2765), [docs/plans/2765.md](docs/plans/2765.md) — open
- **module-embedded-derivation** — an in-process connection calls a registered service through the same admission path as every other transport; consumers go-xkms, go-quicbaas and go-trusted-platform — [#2766](../../issues/2766), [docs/plans/2766.md](docs/plans/2766.md) — open
- **builtin-services-as-modules** — the built-in time-series service is registered as a module; its per-transport handlers, embedded code and per-transport clients are removed — [#2360](../../issues/2360), [docs/plans/2360.md](docs/plans/2360.md) — open
- **builtin-data-as-modules** — the data services (key-value, batch, transactions, MVCC, leases, locks, watch, collections, indexes, SQL) are registered as modules; their per-transport handlers, embedded code and per-transport clients are removed — [#2767](../../issues/2767), [docs/plans/2767.md](docs/plans/2767.md) — open
- **builtin-search-as-modules** — the search services (vector, embeddings, RAG) are registered as modules; their per-transport handlers, embedded code and per-transport clients are removed — [#2768](../../issues/2768), [docs/plans/2768.md](docs/plans/2768.md) — open
- **builtin-identity-as-modules** — the identity services (users, groups, roles, policies, credentials, invitations, registrations, auth factors, delegation, tenants) are registered as modules; their per-transport handlers, embedded code and per-transport clients are removed — [#2769](../../issues/2769), [docs/plans/2769.md](docs/plans/2769.md) — open
- **builtin-security-as-modules** — the security services (barrier, holders, ceremony, DEKs, certificates, trust anchors, audit, guarded operations) are registered as modules; their per-transport handlers, embedded code and per-transport clients are removed — [#2770](../../issues/2770), [docs/plans/2770.md](docs/plans/2770.md) — open
- **builtin-cluster-as-modules** — the cluster services (admin, join, shards, rebalance, backup, config, databases, volume pools, compaction) are registered as modules; their per-transport handlers, embedded code and per-transport clients are removed — [#2771](../../issues/2771), [docs/plans/2771.md](docs/plans/2771.md) — open
- **etcd-kubernetes-conformance** — a scheduled job runs the upstream API server storage and integration tests, etcd's robustness tests and a linearizability check against a three-node go-qrdb through the etcd listener — [docs/etcd-kubernetes-conformance/](docs/etcd-kubernetes-conformance/) — open
- **log-cosigning** — the verifiable log accepts C2SP co-signatures on its checkpoints from a configured co-signer set and reports a checkpoint co-signed at the threshold — [#2231](../../issues/2231) — open
- **hybrid-log-heads** — a verifiable log's tree head signed in the hybrid class by default: the owner's classical signature and an ML-DSA signature on the one signed note — [#3129](../../issues/3129), [docs/databases/](docs/databases/) — planned
- **dispersed-storage-backend** — the storage API offers the object store's dispersal engine as a backend option with the caller's key provider — [#2233](../../issues/2233) — open
- **async-replica** — an asynchronous replica of a tenant's databases in another cluster, with bounded reported lag and a fenced promote — [#2234](../../issues/2234) — open
- **ephemeral-replica-join** — a replica joins a Raft group only with fresh attestation and takes its state from the group, never its own disk — [#2235](../../issues/2235) — open
- **tenant-export-import** — export a tenant's databases to a signed, encrypted bundle and import it elsewhere on a chosen isolation rung — [#2236](../../issues/2236) — open
- **idp-role-mapping** — tenant identity provider claim mappings set a federated user's roles through one bind call; groups and per-user role bindings are removed — [#2404](../../issues/2404), [docs/identity-rbac/](docs/identity-rbac/) — open
- **etcd-txn-requests** — the operations inside an etcd `Txn` answer as etcd's do: absent-key value compares fail, puts honour `ignore_value` and `ignore_lease` — [#2452](../../issues/2452) — open
- **transaction-delete-credit** — a delete a transaction applies credits the tenant's storage-byte usage with the value bytes it removed, once — [#2452](../../issues/2452) — open
- **dek-named-lifecycle** — a tenant keeps named data-encryption keys beside its default keyring, on every transport, with a guarded rewrap; consumer go-xkms — [#2560](../../issues/2560) — open
- **tenant-object-storage** — the tenant object API over go-objstore: objects, buckets, multipart, tags and rules, create-only writes, versions and a retention floor, one catalog and one policy set per tenant in the tenant's own store, bytes sealed under the tenant's data keys unless the embedder turns encryption off — [#2745](../../issues/2745) — open
- **dao-guarded-unit-of-work** — a DAO unit of work carries guarded create, swap and delete — [#2568](../../issues/2568), [docs/transactions/](docs/transactions/) — open
- **index-key-order** — text index entries are stored in value order — [#2569](../../issues/2569), [docs/secondary-indexes/](docs/secondary-indexes/) — open
- **barrier-key-provider** — a tenant or database barrier with a key reference opens only on the injected provider's key, a refusal and an unreachable provider are typed outcomes in status, and no sealed key leaves a node; consumer go-xkms — [#2574](../../issues/2574) — open
- **credential-expected-version** — a credential is written only at the version the caller expects — [#2577](../../issues/2577), [docs/credentials/](docs/credentials/) — open
- **iam-ek-required** — a per-tenant IAM setting `enrollment.ek_required`, true by default, read and set on every transport; consumer go-xkms — [#2165](../../issues/2165), [docs/identity-rbac/](docs/identity-rbac/) — open
- **unified-login-ceremony** — one unauthenticated sign-in ceremony and one sign-up ceremony run by go-qrdb with no caller identity: the ceremony owns the pre-login read, the session issuer returns and renews a refresh credential, an invitation is redeemed with a first factor, and sign-up is a two-step registration ceremony; consumers go-xkms and go-quicbaas — [#2705](../../issues/2705), [#2706](../../issues/2706), [#2707](../../issues/2707), [#2708](../../issues/2708) — open
- **credential-key-wraps** — each member of a cluster wraps the credential store's data key with its own hardware, and a wrapping can be replaced; consumer go-xkms — [#3337](../../issues/3337), [docs/credentials/](docs/credentials/) — open
- **credential-reserved-names** — a program that hosts a node keeps credential name prefixes for itself, on every transport; consumer go-xkms — [#3338](../../issues/3338), [docs/credentials/](docs/credentials/) — open
- **second-factor-ceremony** — a second factor (`totp`, `recovery-code`) is asked for after the first proof and never instead of it: the sign-in ceremony gains the step, and replay and lockout are kept on the factor record; consumer go-xkms — [#2760](../../issues/2760), [docs/auth-factors/](docs/auth-factors/) — open
- **browser-sign-in** — the browser's session (token in memory, bound by DPoP; renewal in a cookie scripts cannot read) and go-qrdb's sign-in screens as one released package every console signs in through (company ruling 2229); consumers qrdb-console, go-xkms — [#3196](../../issues/3196) — blocked: `unified-login-ceremony`, `second-factor-ceremony`
- **sdk-raw-request** — one raw request call on the Go client, in memory on the embedded transport; consumers go-xkms, go-quicbaas — [#3197](../../issues/3197) — open
- **client-desktop-app** — the desktop app of the `qrdb` client: its own frame on the console's released screens, one bridge call, a local node in process with no listener; in a build only under the tag `desktop`, released for Linux beside the plain command line; the 298 hand-written bridge methods and their TypeScript mirror go — [#3198](../../issues/3198) — blocked: `sdk-raw-request`
- **web-console-switch** — `qrdbd`'s web console is in a build only under the tag `webui` (it replaces `qrdbd_webui` and `qrdb_console`); no setting; both builds are released — [#3210](../../issues/3210) — blocked: `browser-sign-in`
- **abac-policy-paging-quota** — the ABAC policy list is paged and returns a total, and a tenant quota `max_abac_policies` caps a tenant's policies; consumer go-quicbaas — [#2761](../../issues/2761), [docs/auth/](docs/auth/) — open
- **daemon-on-node-package** — `qrdbd` starts through `sdk/go/node`, and every start-up step the daemon has is in the node package; consumer go-xkms — [#2764](../../issues/2764), [docs/plans/2764.md](docs/plans/2764.md) — open
- **raft-operator** — a cluster founded with one node forms, grows and repairs itself: the RaftOperator on the system shard's leader keeps every shard at its desired size inside each tenant's serving set, replaces lost replicas and silent nodes, and replaces `--dynamic-membership`; discovery runs with the built-in node and admits nobody; consumers go-xkms, go-quicbaas and go-trusted-platform — [#3260](../../issues/3260), [docs/plans/3260.md](docs/plans/3260.md) — open; slices 1, 2, 5 and 6 wait on nothing; the RaftOperator waits on `service-principals`, `stored-configuration` and `daemon-on-node-package`, its tenant groups also on `serving-set-placement` and `per-replica-tenant-keys`
- **tenant-home-catalog** — a strict tenant's database catalog replicated in its home store; placement by opaque database id — [#2725](../../issues/2725), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **tenant-only-backups** — a strict tenant's groups backed up only under its own permission and key — [#2730](../../issues/2730), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **per-replica-tenant-keys** — every serving node holds its own tenant key; no tenant key leaves a node — [#2726](../../issues/2726), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **tenant-wal-key-rotation** — a dedicated WAL's key epochs rotate with a purge floor per barrier — [#2731](../../issues/2731), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **tenant-records-home** — the remaining tenant records leave the system shard; the residue test passes — [#2727](../../issues/2727), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **tenant-l4-passthrough** — a node outside the serving set relays a strict tenant's connection unterminated, by SNI, the tenant named by its own name or by a name under a trusted domain — [#2728](../../issues/2728), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **tenant-audit-home** — each isolated tenant's audit trail in its home group; no tenant name in platform trail or metrics — [#2729](../../issues/2729), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **store-protection-report** — how each store and pool is protected, as data — [#2720](../../issues/2720) — open
- **pq-key-delivery** — node and tenant key delivery over ML-KEM and hybrid HPKE suites from the stack's one suite registry — [#2721](../../issues/2721) — open
- **pq-cluster-pki** — every cluster key and certificate in the configured class, ML-DSA and hybrid included — [#2722](../../issues/2722) — open
- **at-rest-algorithm-parameters** — every stored-data construction records its algorithm and parameters — [#2723](../../issues/2723) — open
- **tenant-dao-opener** — one go-qrdb call opens a DAO in a tenant's own store, resolved on every open, with its indexes registered once; consumers go-xkms and go-quicbaas — [#2732](../../issues/2732), [docs/secondary-indexes/](docs/secondary-indexes/) — open
- **tenant-login-routing** — a tenant's trusted domains as one tenant attribute: any number per tenant, each name held by one tenant, no default, claimed by the system Admin, the tenant's Admin or proof, resolved before authentication, with the one rule, the re-check and the watch; seam `DomainProofVerifier` filled by go-xkms; consumers go-xkms and go-quicbaas — [#2733](../../issues/2733), [docs/plans/2733.md](docs/plans/2733.md), [docs/multi-tenancy/](docs/multi-tenancy/) — open
- **module-runtime-surface** — services added and removed while the node serves, from a descriptor set and a forwarder, each method with a permission; consumer go-quicbaas — [#2775](../../issues/2775), [docs/module-runtime-surface/](docs/module-runtime-surface/) — open
- **delegation-principals** — delegations accepted for each principal on a stored list; a scope may name a permission set by reference; consumer go-quicbaas — [#2776](../../issues/2776), [docs/delegation-principals/](docs/delegation-principals/) — open
- **service-principals** — a service is a principal record of kind `svc`; created with its role by the install step from the release's signed declaration; a locally signed seed where none is supplied; a principal managed by its creator; disabled at once on every member; an identifier never used again; no identity or grant in code — [#3011](../../issues/3011), [docs/plans/3011.md](docs/plans/3011.md) — open; slice 1 waits on nothing, slices 2, 3, 5, 8 and 9 wait only on earlier slices of the row, and slice 6 also waits on go-qrdb's signed release ([#3139](../../issues/3139))
- **permission-namespaces** — permissions registered and removed under an owner's prefix at run time, replicated to every node; consumer go-quicbaas — [#2777](../../issues/2777), [docs/permission-namespaces/](docs/permission-namespaces/) — open
- **namespace-scoped-grants** — a grant confined to named databases or key prefixes, refused everywhere else; consumer go-quicbaas — [#2778](../../issues/2778), [docs/namespace-scoped-grants/](docs/namespace-scoped-grants/) — open
- **plugin-contract** — the manifest schema, `plugin.v1`, the Go SDK `sdk/go/plugin` and the in-process adapter; consumers go-xkms, go-quicbaas and go-trusted-platform — [#2779](../../issues/2779), [docs/plans/2779.md](docs/plans/2779.md) — open
- **plugin-lock** — a distribution's in-process plugins are a lock file; the import file is generated from it; the binary reports the set; consumer go-quicbaas — [#2780](../../issues/2780), [docs/plans/2780.md](docs/plans/2780.md) — open
- **feature-data-manifest** — the data directory records each build-time feature that wrote to it; a binary that lacks one refuses to start, naming it — [#2781](../../issues/2781), [docs/plans/2781.md](docs/plans/2781.md) — open
- **cluster-feature-agreement** — the data-path feature set is part of membership; a mismatched node is refused; time-series opcodes are gated by it — [#2782](../../issues/2782), [docs/plans/2782.md](docs/plans/2782.md) — open
- **reproducible-builds** — two builds of one commit are byte-identical; CI builds twice and compares — [#2783](../../issues/2783), [docs/plans/2783.md](docs/plans/2783.md) — open
- **stored-configuration** — one configuration system: every key declared once on the configuration struct; node keys from file, environment and generated flags; cluster keys seeded once per key, then held in the replicated system store, where the stored value wins; set over one settings service on every transport, with history and rollback; exported in `sdk/go`; consumers go-xkms, go-quicbaas and go-trusted-platform — [#2813](../../issues/2813), [docs/plans/2813.md](docs/plans/2813.md), [docs/configuration/](docs/configuration/) — open
- **tls13-only** — every TLS connection is TLS 1.3 from one exported constructor: no version setting, no early data, no resumed session where a client certificate is checked, the hybrid post-quantum key exchange offered first; the `tls.min_version` key and every `tls.Config` literal in product code go; consumers take the constructor through `sdk/go` — [#2856](../../issues/2856), [docs/plans/2856.md](docs/plans/2856.md) — open
- **quic-link** — one general QUIC link in `sdk/go` for an embedder's own protocols: mutual certificates, streams opened by either side, datagrams, a certificate replaced live, the API served on a stream the far side opened; the replica forwarder adopts it — [#2857](../../issues/2857), [docs/plans/2857.md](docs/plans/2857.md) — open; waits on `tls13-only`; its slice `api-on-a-stream` waits on `module-quic-streaming`
- **holds** — one hold mechanism for every kind of target: a replicated record per source, a target active only while no hold stands, kinds and sources registered by the embedder — [#2859](../../issues/2859), [docs/plans/2859.md](docs/plans/2859.md) — open
- **attested-connection** — the embedder's verifier is asked at every connection; a deadline on each open connection; a peer that loses standing is cut off on every member within a stated bound; the mode and the guarded permissions as configuration keys — [#2858](../../issues/2858), [docs/plans/2858.md](docs/plans/2858.md) — open; waits on `tls13-only` and `holds`; the link part waits on `quic-link`
- **connection-admission** — one admission step per connection: under a policy that asks for the hybrid class no call is served until the peer's RFC 9261 exported authenticator has verified; the constructor's key-exchange groups come from policy — [#3116](../../issues/3116) — open; waits on its plan, which names the address of the exchange, on `tls13-only`, on go-truststrap `exported-authenticator` and on go-xkms `pq-tls-auth`; shares the connection tracking of `attested-connection`
- **scheduled-backups** — captures, verification, retention and a restore test on a schedule, from settings alone, on a cluster and on a standalone node — [#3120](../../issues/3120), [docs/backup-restore/](docs/backup-restore/) — planned
- **lifecycle-principal** — lifecycle operations by one built-in service principal on a registered source's request; no role a person holds carries them; `manual` off by default — [#2860](../../issues/2860), [docs/plans/2860.md](docs/plans/2860.md) — open; slice 1 waits on nothing, slice 2 on `service-principals` slice `in-process-binding` and through it on go-qrdb's signed release ([#3139](../../issues/3139)), the rest on `holds` and `stored-configuration`
- **fenced-writes** — key-value and vector writes carry a condition on a key and are refused, changing nothing, when it no longer holds; consumer go-quicbaas — [#2803](../../issues/2803), [docs/plans/2803.md](docs/plans/2803.md), [docs/rag/](docs/rag/), [docs/vectors/](docs/vectors/) — open
- **role-attributes** — a role carries attributes, a display name, a description and metadata, on every transport and in `sdk/go`, with a read-back test; consumer go-quicbaas — [#2808](../../issues/2808), [docs/identity-rbac/](docs/identity-rbac/) — open
- **writer-class** — tenant, role, role assignment and user records carry a writer-class record, and a write from another class is refused with a typed conflict; consumer go-quicbaas — [#2807](../../issues/2807), [docs/plans/2807.md](docs/plans/2807.md), [docs/identity-rbac/](docs/identity-rbac/) — open

## Future

- **multi-model-databases** — a database as a multi-model container over one storage choice — [docs/databases/](docs/databases/) — open
- **object-storage-lsm** — the object-storage LSM segment layout over Pebble's remote storage — [#1864](../../issues/1864), [docs/storage-engines/](docs/storage-engines/) — open
- **deduplicated-captures** — captures through go-objstore's deduplicated backup repository, so only changes are stored — open
- **sqlite-vfs** — go-qrdb as a SQLite backend through a VFS — [docs/sqlite-vfs/](docs/sqlite-vfs/) — open

## Dependencies

- Up: go-quicraft v0.24.2-alpha ([#944](../../issues/944)) — Raft consensus, QUIC Raft transport, `EpochBarrier` and the L1 strategies — clustering, barrier-seal, sealed-mode-serving.
- Up: go-enclave v0.10.0-alpha — protected-memory primitives under `pkg/secure` — credentials, barrier-seal, protected-memory.
- Up: go-objstore v0.7.0-alpha — the go-objstore storage backend and backup destinations — storage-engines, backup-restore.
- Up: go-truststrap v0.7.0-alpha — the cluster-enrollment bootstrap; the P-256 handshake ([#118](../../issues/118)) — clustering, fips-140-3.
- Up: go-codec v1.4.0 — the codecs — secondary-indexes, collections.
- standards-watch: draft-ietf-hpke-pq pinned at -05 — pkg/keydelivery (provisional: reached through Go's crypto/hpke, whose implemented revision is unconfirmed; docs/reference/README.md)
- standards-watch: draft-ietf-webtrans-http3 pinned at -16 — pkg/api/rest (through the patched webtransport-go v0.13.0 copy in internal/webtransport, carried for alpha; upstream watched in its README; the legacy SETTINGS it sends are recorded as deviations in docs/reference/README.md)
- Down: go-xkms — embeds go-qrdb and adds its services through `ServiceModule`; supplies hardware `Factor` and `SealingStrategy` implementations.
- Down: go-quicbaas — exposes the database services via go-qrdb and composes go-xkms; delegates first boot through `sdk/go/node`.
