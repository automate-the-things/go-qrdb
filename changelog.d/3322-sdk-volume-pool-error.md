Added:

- **The Go SDK names the missing volume pool refusal (#3322).** `sdk.ErrPoolNotConfigured` and `sdk.PoolsUnresolvedError` are aliases of the `pkg/seal` names, so an embedder tells the refusal of a barrier-isolated tenant on a node with no usable volume pool from an internal fault without importing `pkg/seal`. `CreateTenant` answers `PoolsUnresolvedError` when none of the node's open pools resolves, as `UpdateTenant` does.
