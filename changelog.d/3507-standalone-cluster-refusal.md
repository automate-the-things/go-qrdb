Fixed:

- **A standalone node refuses every cluster and rebalance verb the same way
  (#3507).** Each one answers `501` / `UNIMPLEMENTED` with
  `requires mode: raft` on REST, gRPC, QUIC, MCP, the Unix socket and the
  embedded transport. Before, membership and snapshot calls answered an
  internal error, `peers`, `drain`, `topology`, the shard state, the state
  hashes, the pending join requests and `stop-shard` answered success for a
  cluster that does not exist, and a rebalance call answered `404` on REST.
