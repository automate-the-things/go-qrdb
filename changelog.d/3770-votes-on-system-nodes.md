Changed:

- **Only system nodes vote in the system shard (#3770).** `qrdb admin member add`
  and `qrdb admin member promote` on shard 1 are refused with
  `not recorded as a system node`, on every transport, unless the join ledger
  records the node as one of the system tenant's own. Mint its join token with
  `--system-node`, or run `qrdb admin member system-node <replica-id>` once it is
  admitted. Any other node is added with `qrdb admin member add-observer`; it
  serves requests and has no vote. The nodes that found a cluster are recorded
  by themselves once the cluster feature `system-node-record` is active. Until
  every node runs this release, no other node can be recorded: add voters to
  shard 1 before or after a rolling upgrade. Other shards are not concerned.
- `--dynamic-membership` adds a node that is no system node to the system shard
  as an observer.
- `qrdb admin member system-node <replica-id> --withdraw` is refused while the
  node holds a replica of the system shard. Remove the node first.

Added:

- **Go API:** `*transport.NotSystemNodeError` and
  `*transport.SystemNodeMemberError` are the two refusals on every transport
  (REST `409`, gRPC and QUIC `FailedPrecondition`).
