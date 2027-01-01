Fixed:

- **A watch ended because its consumer fell behind says so over gRPC and Unix
  (#3356).** The server ended it with the status `CANCELLED` alone, which the
  Go SDK takes for the caller's own cancellation, so the channel closed with no
  reason and the caller could not tell that events were lost. The server now
  sends a terminal response with `canceled` and `cancel_reason` before that
  status. A watch the caller cancels still closes without one.
- **An entity watch ends with its caller's context (#3356).** Its relay could
  stay blocked on an event its consumer had stopped reading until the database
  stopped serving.
