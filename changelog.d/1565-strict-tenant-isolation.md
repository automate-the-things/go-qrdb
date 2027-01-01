Changed:

- **Placements are keyed by an opaque database id, with no feature gate.** An
  entry written before the upgrade keeps its name key and stays readable; it is
  never re-keyed. An entry an upgraded node writes carries no database name, so
  an older node reads it with an empty one. During a rolling upgrade, do not
  create, scale, rebalance or drop a raft database until every node runs the
  new version (#1565).
- **Vector data of an isolated tenant goes to its home store.** Every vector
  read and write is routed by the namespace's tenant; other tenants keep the
  shared store. On a home store an upsert is committed against the namespace
  it was checked against, so a delete and re-create in between refuses it, and
  a metadata update is one guarded read-modify-write, so updates on two
  replicas are merged and neither is lost. A vector service that writes through
  the shared raft shard refuses a write for an isolated tenant
  (`RaftVectorIsolatedHomeError`) (#1565).
- A strict tenant's first admin (and the security officer a FIPS-140 create names) waits on the platform store as username and public-key fingerprint only, nothing secret, never in the tenant's home store; the completion after the admin initializes the barrier binds the account and deletes the platform record (#1565, ruling 1888 QR-1a (c)).
- The strict-tenant-isolation engineering contract's status note, phase 7 row and remaining-work list now match what is built (isolation-policy transports, serving set, dedicated WAL, unseal fan-out) (#1565).
- A barrier tenant's `system` audit route is held from resolution until the append's proposal returns, so a refused append no longer retires it while another append to it is in flight; only a `home` audit route is cached, and an unmarked onboarding audit event that applies after its marked retry appends nothing (#1565).
- A tightening of a tenant to the strict isolation policy is refused (`tenant.NodeKeyLogsError`) when the tenant holds data under the SQL default database or a database of the shared registry, as it already was for `system`: those logs are on the shared, node-keyed WAL. `qrdbd start`, the SDK node and the `qrdb` bindings server each declare those names through `lifecycle.SharedNames` (#1565).
- A tenant's vector namespaces in a shared database now count as tenant data on the node-keyed WAL, so a tenant whose only shared-store data is a vector namespace is refused strict. A shared-store write through an already-resolved handle rechecks the tenant's isolation policy and the cluster floor when it is proposed: once strict, it gets `StrictTenantSharedStoreError`, and an unreadable record or floor refuses the write. A write already in flight when the tightening commits is now refused at apply time once guarded writes are on: the tightening writes the tenant's isolation epoch before its probe, and the write's Raft command carries a guard on that epoch (#1565).
- The vector quota's distinct stored-id count is a new vector command rule gated on the `vector-stored-count` feature: the proposer sets it only once every replica of the shard supports it, and a command without it applies the old one-per-upsert count on every binary.
- The audit chain's apply-time onboarding dedupe is a new event marker gated on the `audit-append-once` feature: the proposer sets it only once every replica of the shard supports it, and an event without it is appended on every apply, on every binary.
- **An isolated tenant's audit trail applies in its home group in cluster
  mode.** Once tenant home groups are wired, a dedicated-isolation tenant's
  replicated audit events go to its home group's `<tenant>/system/audit`
  instead of being refused, and a barrier tenant's go wherever its audit route
  says: a recorded fact, written once and first writer wins, that stays on the
  system shard when the tenant already has a chain there or
  `verifiable-log-audit` is off, and is the home group otherwise. The route
  never changes and no record moves, so an existing chain is never split. A
  home-group write while `verifiable-log-audit` is not active on every replica
  is refused as unavailable (`AuditHomeNotActiveError`). Standalone nodes are
  unchanged. This ships in the same release as the replicated-audit
  verifiable log (#1409); a release must not carry one without the other.
