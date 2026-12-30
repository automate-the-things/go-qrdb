Added:

- **An embedder can refuse a QUIC connection before its TLS handshake
  (#3335).** `sdk/go/server.WithPreHandshakeAdmission` takes one check of the
  remote address, and REST over HTTP/3 and the native QUIC API ask it for every
  new connection. An error refuses the connection with no handshake. The
  cluster's Raft transport does not ask it yet.
- **The built-in rate limiter holds at most 65536 keys (#3335).** A flood of
  forged source addresses no longer grows its memory without limit. Past the
  bound a new key takes the place of a bucket that is close to full again.
