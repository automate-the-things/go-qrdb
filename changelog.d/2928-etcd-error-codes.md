Fixed:

- **The etcd listener answers a cluster fault with etcd's own error (#2928).**
  A leader change, a missing leader, a timeout or a stopping node answers
  `UNAVAILABLE` on KV, `Txn` and lease calls, a call the client ended answers
  `CANCELED` or `DEADLINE_EXCEEDED`, and a lack of space or of proposal slots
  answers `RESOURCE_EXHAUSTED`, each with etcd's message. All of them answered
  `INTERNAL`, which an etcd client does not retry. A write that may have been
  applied never answers `RESOURCE_EXHAUSTED`, and an empty key answers etcd's
  `key is not provided`.
