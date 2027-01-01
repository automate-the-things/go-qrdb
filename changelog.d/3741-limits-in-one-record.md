Added:

- **A tenant's one record holds the limits and entitlements of every layer
  (#3741).** `layers` in a tenant's quotas and entitlements holds the values of
  the layers above go-qrdb by dimension name, and every transport, both SDKs and
  the CLI (`qrdb tenant update-quotas --limit <name>=<value>`) return them as
  written. The record also carries the tenant's plan and a change of plan that
  waits for an answer, and a read names the values the node does not enforce
  (`not_enforced`). `tenant.default_quotas` and `tenant.default_entitlements`
  take `layers` too. In a cluster, a layer's value is accepted once the feature
  `tenant-plan-record` is active.
