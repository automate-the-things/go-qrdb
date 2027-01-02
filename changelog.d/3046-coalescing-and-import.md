Fixed:

- **A failed file import leaves no session behind (#3046).** The Go SDK's `ImportFile`, on every transport, now releases its import session when the commit fails, for example on a malformed file, and also when the caller's context has ended. Before, the session and its uploaded chunks stayed on the server until the lease expired.
- **The Go SDK's coalescing transport honours call options and never hangs on `Close` (#3046).** A `Put`, `Get` or `Delete` with options (write mode, read consistency) goes to the wrapped transport directly; the options were dropped before. A call that races `Close` returns its result or `ClosedError`; it could block forever before.
