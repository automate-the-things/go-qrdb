Fixed:

- **A gRPC forward to a slow replica no longer closes its own connection
  (#3045).** The forwarding node gave each connection attempt only the
  reconnect delay, 100ms at first, instead of half of
  `replica_forwarding.timeout`. A handshake slower than that was cut off and
  started again, and one that finished just as the delay passed was closed with
  the request already sent: the caller got `Unavailable` with "use of closed
  network connection". An attempt now has the whole connection budget.
