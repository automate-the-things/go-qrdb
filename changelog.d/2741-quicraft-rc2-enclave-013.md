Changed:

- **go-qrdb builds on go-quicraft v1.0.0-rc.2 and go-enclave v0.13.0-alpha
  (#2741).** `raftadmin.Host`'s `RequestAddNodeWithIdentity` and
  `RequestAddObserverWithIdentity` take go-quicraft's trailing
  `...quicraft.ConfigChangeOption`, so a caller can pass
  `quicraft.WithBoundConfigChangeIndex`; a host implementing the interface adds
  the parameter. The performance harness modules require
  `go-quicraft/test/performance` v1.0.0-rc.2.
