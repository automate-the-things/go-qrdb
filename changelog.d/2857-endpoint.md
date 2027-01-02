Added:

- **`sdk/go/quiclink`: one QUIC endpoint that listens and dials on one UDP socket (#2857).** Both ends present a certificate and verify the other's, with the configuration `sdk/go/tlsconfig` builds: no session is resumed and no early data is taken. `Config.Authorize` is asked about every peer at every handshake, on both ends, and is required. A peer it refuses, or that `Peer.Close` cuts off, gets a `PeerRefusedError`, and so does the end that refused it. A peer that cannot be reached is a `PeerUnreachableError`. Streams and datagrams follow.
