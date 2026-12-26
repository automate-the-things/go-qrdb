Added:

- **The QUIC, HTTP/3 and WebTransport listeners can close one peer's
  connections (#2858).** Each listener can keep its open connections by the
  client certificate's key, and close all of one peer's the way its own stop
  closes a connection. Nothing turns this on yet: until the peer attestation
  verifier is asked at the handshake, no connection is kept and no listener
  changes behaviour.
