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
  feature the connected node's binary does not gate with `FEATURE_UNKNOWN`. It
  requires the new cross-scope permission `admin:feature_withdraw`, which the
  built-in Admin role carries and only the `system` tenant can exercise.
