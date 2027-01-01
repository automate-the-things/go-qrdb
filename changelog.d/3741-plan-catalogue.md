Added:

- **`tenant.plans` holds a deployment's catalogue of plans (#3741).** A plan has
  the fields of the Open Service Broker plan object (`id`, `name`,
  `description`, `free`, `metadata`), its `quotas` and `entitlements` by
  dimension name for go-qrdb and the layers above it, and a `grace_time` and
  `keeping_time` for the product on top. A paid plan has a `grace_time`, ids and
  names are unique, and the id `custom` is reserved. The node checks the
  catalogue when it starts and accepts it whole, or stops with every error in
  it.
