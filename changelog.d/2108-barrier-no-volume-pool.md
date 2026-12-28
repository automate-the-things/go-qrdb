Fixed:

- **A barrier tenant on a node with no volume pool is refused with 422 (#2108).** On a node that runs the seal but configures no `storage.volume_pools`, a barrier-tier create answered 500 and an isolation change to `barrier` failed with an unrelated data-check error. Both now answer 422 (gRPC `FAILED_PRECONDITION`, `seal.ErrPoolNotConfigured`): a refused create creates no tenant, and a refused update leaves the tenant record unchanged.
