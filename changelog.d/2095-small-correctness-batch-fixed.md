Fixed:

- **Embedding caches key by provider as well as model and text (#2095).** Two
  providers serving the same model name no longer answer from each other's
  cached embeddings.
- **A follower read named in gRPC metadata is served as one (#2096).** The
  gRPC and Unix-socket servers honour the SDK's `x-qrdb-consistency:
  follower_read` metadata instead of serving the read as eventual. A request
  that asks for a strong or linearizable read in its body is never downgraded
  by a follower_read inherited in its metadata.
- **A pebble iterator keeps its first error across the store's Close
  (#2097).** `Error()` reports the read error the iterator hit, not "storage is
  closed".
- **A cancelled volume move records the step's fail transition (#1939).** A
  cancel honoured while a settle waits for a shard leader or a tenant unseal
  now records the fail transition, as a counted failure does.
- **The chain audit log recovers from a failed fsync and no longer stalls
  writes on idempotent emits (#1972).** After an fsync fails, the next write
  reopens the file, rewrites the bytes since the last durable sync and syncs
  them before appending, failing closed if it cannot. A trail now has one
  writer: a second `NewFileLogger` on a path another logger holds open, in this
  process or another, fails with `ErrTrailInUse` until the first is closed
  (an exclusive lock on a `<file>.lock` sidecar). A record written short is cut
  off before the next one is appended. A rotation whose anchor is written short
  or fails to sync stops before the rename, with or without per-write sync.
  `EmitOnce` scans the rotation archives without the writer's lock.
