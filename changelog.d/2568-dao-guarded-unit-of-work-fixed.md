Fixed:

- **`sdk/go`'s REST transport refuses a non-UTF-8 `/tx` value (#2568).**
  `/tx` carries values as JSON strings, which replace invalid bytes, so a
  compare or op value that is not valid UTF-8 (a MessagePack record) is
  refused with `*transport.CapabilityUnsupportedError` before anything is
  sent, instead of being stored or compared as other bytes.
- **A remote node without a transaction service refuses a guarded batch as
  unsupported.** The KV adapter returns the transport's capability refusal
  from `PutAllIfAllUnchanged` as `*kvstore.GuardedBatchUnsupportedError`
  (cause kept), so a DAO unit of work's commit reports
  `DAOAtomicBatchUnsupportedError`.
- **`sdk/go`'s KV adapter refuses a guarded batch its transport cannot run.**
  `PutAllIfAllUnchanged` over an embedded transport built without
  `WithTransactionService` returns `ErrKVAtomicWriteUnsupported` before
  sending anything, so a DAO unit of work's commit reports
  `DAOAtomicBatchUnsupportedError`, as `HasGuardedBatch` already said.
