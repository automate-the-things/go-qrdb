Fixed:

- **The etcd listener answers a cluster fault with etcd's own error (#2928).**
  A leader change, a missing leader, a timeout or a stopping node answers
  `UNAVAILABLE` on KV, `Txn` and lease calls, a call the client ended answers
  `CANCELED` or `DEADLINE_EXCEEDED`, and a lack of space or of proposal slots
  answers `RESOURCE_EXHAUSTED`, each with etcd's message. All of them answered
  `INTERNAL`, which an etcd client does not retry. A write that may have been
  applied never answers `RESOURCE_EXHAUSTED`, and an empty key answers etcd's
  `key is not provided`.
- **A database lookup refused while the leader changes no longer answers "not
  found" (#2928).** On every transport, such a request answered that the
  database does not exist. It now answers the refusal itself: gRPC
  `UNAVAILABLE`, HTTP 503, or the transport's timeout code.
