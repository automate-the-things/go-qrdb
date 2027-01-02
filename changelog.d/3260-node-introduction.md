Added:

- **A node that waits to be added stays addable (#3260).** A node started with
  `--join` (`raft.join`) introduces itself to the peers it was given, over
  mutual TLS, for as long as it waits. A member that finds the node's identity
  in the join ledger publishes its advertisement and renews it, so `member add`
  no longer has to follow the enrolment within the advertisement's lifetime.
  Any other introduction is refused and audited.
- **A cluster node answers whether it is in a cluster (#3260).**
  `GET /v1/cluster/formation`, for callers with a node certificate of the
  cluster CA. A node with authentication and the seal both disabled has no
  certificate revocations to check and serves neither request.
