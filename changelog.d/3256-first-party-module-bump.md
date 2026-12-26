Changed:

- **go-enclave v0.13.24-alpha and go-quicraft v1.0.110-alpha in every module (#3256).** The root module, `sdk/go` with its gorm harness, `test/clusterproof` and the test/performance modules build on these tags, with quic-go v0.67.0. go-enclave stays at the version go-quicraft v1.0.110-alpha requires, and its licence is now Apache-2.0 (it was MIT).
- **Cluster members no longer resume TLS sessions (go-quicraft v1.0.110-alpha).** Every Raft connection between members, a reconnect included, is a full handshake that verifies the peer's certificate chain against the current trust pool and, when revocation is configured, checks its leaf for revocation.
