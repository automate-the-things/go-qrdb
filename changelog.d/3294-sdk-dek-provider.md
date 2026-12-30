Added:

- feat(sdk): the Go SDK names everything the tenant DEK provider that
  `node.WithDEKProvider` takes is written from, as aliases of `pkg/dek`: the
  interfaces `DEKProvider`, `DEKNamedProvider` and `DEKKeyRewrapper`, their
  results, and the typed errors a provider returns. An embedder writes its
  provider without importing `pkg/dek` (#3294).
