Fixed:

- **REST `/tx` and `/batch` carry binary values (#2568).** A compare or op
  value that is not valid UTF-8 travels in the new `value_base64` field
  (base64, RFC 4648) instead of `value`, so a MessagePack or other binary
  record is compared and written byte for byte instead of with its invalid
  bytes replaced. `sdk/go`'s REST transport sends such a value that way and
  any other value in `value`, as before. A compare or op that sends both a
  non-empty `value` and `value_base64` is refused with 400
  (`ConflictingValueEncodingError`).
- **`sdk/go`'s KV adapter refuses a guarded batch its transport cannot run.**
  `PutAllIfAllUnchanged` over an embedded transport built without
  `WithTransactionService` returns `ErrKVAtomicWriteUnsupported` before
  sending anything, so a DAO unit of work's commit reports
  `DAOAtomicBatchUnsupportedError`, as `HasGuardedBatch` already said.
