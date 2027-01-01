Fixed:

- **`sdk/go`'s REST transport refuses a non-UTF-8 `/batch` key or value
  (#2787).** `ExecuteBatch` sent keys, values and range ends as JSON strings,
  which replace invalid bytes, so a binary value was stored changed with no
  error. An op with one that is not valid UTF-8 is now refused with
  `*transport.CapabilityUnsupportedError` before anything is sent, as `/tx`
  refuses it; `qrdb batch execute` over REST reports the same refusal.
