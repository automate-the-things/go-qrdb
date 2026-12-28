Added:

- **The Go SDK reports how a tenant's store and a volume pool are protected
  (#2720).** `TenantProtectionReport` and `VolumePoolProtectionReport` return a
  `ProtectionReport`: the barrier that guards the subject, its sealing
  strategy, key reference and custody, whether the Raft log and the volumes are
  encrypted, and where the tenant's credentials are kept. A tenant's report
  needs `tenant_barrier:status` and works while the tenant is sealed; a pool's
  needs `volume_pools:read`. They answer on a node's in-process client; the
  network transports refuse both for now.
