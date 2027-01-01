Added:

- **A tenant is created under a plan of the catalogue (#3741).** The create takes
  the plan's id on every transport, in the Go SDK (`CreateTenantRequest.Plan`)
  and as `qrdb tenant create --plan`. The isolation, the features, the volume
  pool and the storage it asks for are checked against what the plan grants,
  and the plan's id, quotas and entitlements are in the first record of the
  tenant. A plan the catalogue does not have is refused and creates nothing. It
  needs the new permission `tenants:set_plan`, which only an identity of the
  system tenant can use, and the cluster feature `tenant-plan-record`.
