Added:

- **The join ledger records which nodes are the system tenant's own (#3770).**
  An administrator says so with `--system-node` on `qrdb admin join-token mint`
  or `qrdb admin join-request approve`, or later with
  `qrdb admin member system-node <replica-id>`, which `--withdraw` reverses. It
  needs the new permission `admin:system_node`, which only a principal of the
  system tenant can use and which the built-in Admin role holds; on a token and
  an approval it is needed besides `cluster:join_token`. After an upgrade, run
  `qrdb roles reconcile --tenant system` once: the stored built-in roles get the
  permission only then. An admission that does
  not say so records none, and a node cannot say it of itself. A node is recorded
  only once the cluster feature `system-node-record` is active, and an SDK sends
  the mark only to a server that reports it. Each change is audited with
  its outcome, which is unknown when a write may or may not have been stored; a
  node without an audit trail writes the events to its process log. The verb is
  on every transport: `POST /v1/cluster/members/system-node`,
  `SetSystemNode` in gRPC, `admin.SetSystemNode` in QUIC, the
  `qrdb_set_system_node` tool, and `transport.SystemNodeSetter` in the Go SDK.
- **Go API:** `transport.JoinRequestReviewer.ApproveJoinRequest` and
  `clusterenroll.MintJoinToken` take a further `systemNode bool`, and
  `transport.MintJoinTokenRequest` has a field `SystemNode`. Callers that do not
  record a system node pass `false`.
