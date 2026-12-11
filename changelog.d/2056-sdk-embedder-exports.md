Added:

- **`sdk/go` exports the tenant-undo options and the service-principal constructor (#2056).** `sdk.WithTenantUndoGate`, `sdk.WithTenantUndoCleanupRoster` and `sdk.TenantUndoCleanupRoster` alias `pkg/tenant`, so an embedder composes a tenant service with tenant undo from `sdk/go` names alone. `sdk.NewServicePrincipal` (aliasing `pkg/auth.NewServicePrincipal`) builds a service principal's identity for an embedder to bind in process, and `sdk.IssueDelegationRequest` (aliasing `pkg/service.IssueDelegationRequest`) asks the node to issue a tenant's delegation to it.
