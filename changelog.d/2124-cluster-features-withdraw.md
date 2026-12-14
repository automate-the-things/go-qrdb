Added:

- **`qrdb cluster features withdraw <feature>` rolls back a cluster feature
  activation that has not committed (#2124).** The connected node's
  system-shard replica records the feature's decision as `withdrawn`, so a
  mixed-release cluster whose activation waits on a member that will not
  upgrade can return to a release without the feature. It is on every
  transport: REST `POST /admin/features/withdraw`, gRPC and Unix
  `WithdrawFeature`, QUIC `admin.WithdrawFeature`, MCP `qrdb_feature_withdraw`,
  embedded `WithdrawFeature`, and the Go SDK's `ClusterClient.WithdrawFeature`.
  A committed activation is refused with `FEATURE_WITHDRAW_ACTIVATED`, and a
  feature the connected node's binary does not gate with `FEATURE_UNKNOWN`.
  A withdrawal is sticky and has no undo: the feature stays off until every
  member that withdrew it has left the system shard. The CLI asks for
  confirmation unless `--assume-yes` (`-y`) is given. Every call, allowed or
  refused, leaves an `auth.authorize` audit record on `admin:feature_withdraw`,
  and the decision record names the members that withdrew (`withdrawn_by`).

Changed:

- **The built-in Admin role gains `admin:feature_withdraw`.** It is a new
  cross-scope permission that only the `system` tenant can exercise, so on
  upgrade every existing `system`-tenant Admin can withdraw a cluster feature.
  Until now Admin carried no shard-lifecycle grant other than
  `admin:start_shard`; remove the grant from a custom role, or assign a role
  without it, where that matters.
