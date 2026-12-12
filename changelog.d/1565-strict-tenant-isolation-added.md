Added:

- **Isolation-policy verbs, gated on strict-isolation**
  (#1423). REST (`GET`/`PUT /v1/cluster/isolation-policy`), gRPC
  (`Get`/`SetClusterIsolationPolicy`), QUIC (`cluster.IsolationPolicyGet`/
  `Set`) and MCP (`qrdb_cluster_isolation_policy_get`/`_set`) read and set the
  cluster floor, and a tenant update carries `isolation_policy`. The Go SDK
  has `GetClusterIsolationPolicy`/`SetClusterIsolationPolicy` and
  `UpdateTenantRequest.IsolationPolicy` on every transport, and the CLI has
  `qrdb cluster-isolation-policy get|set` and
  `qrdb tenant update --isolation-policy`. Each verb
  answers `feature.NotActiveError` (HTTP 503, `Unavailable`) and changes
  nothing until the `strict-isolation` feature (`featuregate.StrictIsolation`)
  is active: from the start on a standalone node, and on a cluster once it has
  activated the feature. An unknown policy value is
  `InvalidArgument` (HTTP 400). The floor now tightens from `operator-access`
  to `strict` in one compare-and-swap, so a racing writer is refused and the
  floor is never unset in between. The Go SDK's `TenantInfo` reports the
  tenant's isolation policy (`IsolationPolicy`) on every transport. A tenant
  update that changes `isolation_policy` always needs `tenants:update` on the
  target tenant (and `tenants:update:cross` for another tenant), even when it
  also carries `status` or `isolation_type`.
- **Strict tenant isolation fails closed and recovers stranded state**
  (#1565). An operator's access to a tenant's identity records whose
  isolation policy cannot be read answers `Unavailable` (HTTP 503,
  `OperatorAccessUnresolvedError`), so the client retries, and a target
  tenant that does not exist answers `NotFound` (HTTP 404) on REST and gRPC,
  as on MCP and QUIC. A strict tenant's audit append is checked against the
  route that won the route record, and a concurrent tightening fences it. A
  drop of a name whose refused create left a provisional database record
  reclaims that record, so the name can be created again.
  `qrdb_vector_vector_count` follows the committed change of each write, so
  concurrent writes of one id count once.
