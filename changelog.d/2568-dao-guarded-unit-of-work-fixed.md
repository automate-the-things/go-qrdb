Fixed:

- **`sdk/go`'s REST transport refuses a non-UTF-8 `/tx` key or value
  (#2568).** `/tx` carries keys, values and range ends as JSON strings, which
  replace invalid bytes, so one that is not valid UTF-8 (a MessagePack
  record, a binary key) is refused with `*transport.CapabilityUnsupportedError`
  before anything is sent, instead of being stored, compared or written
  under other bytes. The MCP transport refuses a non-UTF-8 key the same way.
- **A remote node without a transaction service refuses a guarded batch as
  unsupported.** The KV adapter returns the transport's capability refusal
  from `PutAllIfAllUnchanged` as `*kvstore.GuardedBatchUnsupportedError`
  (cause kept), so a DAO unit of work's commit reports
  `DAOAtomicBatchUnsupportedError`. Over MCP, a server without the
  `qrdb_tx_execute` tool is that capability refusal too.
- **A unit of work reports a confirmed ID collision alone.** A commit in
  which both a hash-derived ID collision and a condition fail returns
  `IDCollisionError`, not `GuardRefusedError`: no retry clears a collision.
- **A unit of work refuses a second operation on a derived save's key.** A
  `RegisterSave` whose ID a deterministic generator derived carries a
  condition, so a later `RegisterSave` or `RegisterDelete` on that key is
  refused at registration with `InvalidConditionError`, as a guarded one is.
- **`sdk/go`'s KV adapter refuses a guarded batch its transport cannot run.**
  `PutAllIfAllUnchanged` over an embedded transport built without
  `WithTransactionService` returns `ErrKVAtomicWriteUnsupported` before
  sending anything, so a DAO unit of work's commit reports
  `DAOAtomicBatchUnsupportedError`, as `HasGuardedBatch` already said.
