Fixed:

- **A gRPC forward to a slow replica no longer closes its own connection
  (#3045).** The forwarding node gave each connection attempt only the
  reconnect delay, 100ms at first, instead of half of
  `replica_forwarding.timeout`. A handshake slower than that was cut off and
  started again, and one that finished just as the delay passed was closed and
  used all the same: the caller got `Unavailable` with "use of closed network
  connection". A handshake now has the whole connection budget, and an attempt
  that reaches it fails before a request is sent on it, also when a later
  forward waits on the attempt an earlier one started.
