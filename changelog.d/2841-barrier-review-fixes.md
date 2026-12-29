Fixed:

- **A placed barrier tenant on a node with no volume pool is refused with 422 (#2841).** A tenant the catalog had already placed answered the pool's 503 on a node that configures no `storage.volume_pools`; it now answers 422 (`seal.ErrPoolNotConfigured`), as an unplaced tenant does. A node whose configured pools were all skipped at boot still answers 503.
- **A symlink at a tenant's barrier store path is refused (#2841).** An isolation change to `barrier`, and a barrier store's create or re-attach, refuse when the tenant's `barrier` path is a symbolic link, dangling or not, instead of following it.
- **A pool's node-local cause stays out of the refusal message (#2841).** When the pool a barrier tenant is placed on fails to open, the REST and gRPC message names only the pool and node, not the cause's mount path; the refusal still answers 503 / `UNAVAILABLE`.
- **An all-pools-failed refusal keeps its 422 (#2841).** When every pool fails and a pool's cause wraps a sealed or unseal-failed error, the refusal is no longer classified as 503 or 500.
