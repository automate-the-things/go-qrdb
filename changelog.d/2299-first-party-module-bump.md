Changed:

- **go-enclave v0.13.0-alpha and go-quicraft v1.0.0-rc.2 in every module (#2299).** Owner ruling 1978: the root module, `sdk/go` and the test/performance modules build on the newest tags. From go-quicraft: a membership add whose configuration changes on the leader before it commits is refused with `ErrStaleConfigChange` instead of entering the log, the Raft layer refuses messages from a peer outside its wire version window, and the host health check reports `not-ready` for a started shard that has had no leader for longer than its election window.
