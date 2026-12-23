Added:

- **One constructor for TLS configurations (#2856).** `sdk/go/tlsconfig` builds
  the TLS configuration of a server, a client or a QUIC endpoint. The floor is
  TLS 1.3 and cannot be passed in, a server that asks for a client certificate
  issues no session ticket, a client keeps no session cache, early data is
  refused, and the hybrid post-quantum key exchanges are offered first.
