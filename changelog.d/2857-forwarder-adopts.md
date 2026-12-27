Changed:

- **QUIC replica forwarding uses one socket for every target (#2857).** A node forwards every QUIC frame over one endpoint, made at the first forward, instead of a socket per target. Concurrent first forwards to a target share one handshake. A connection to a target that fell silent ends after five seconds: until then a forward written to a dead target is answered unavailable or deadline exceeded and is not sent again, and after that forwards go to the next replica.
