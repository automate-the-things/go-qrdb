Added:

- **A node answers protection reports on every transport (#2720).** gRPC
  `TenantProtectionReport` and `VolumePoolProtectionReport`, REST
  `GET /v1/tenants/{id}/protection` and
  `GET /v1/volume-pools/{pool}/protection`, QUIC `tenant.ProtectionReport` and
  `volumepool.ProtectionReport`, and MCP `qrdb_tenant_protection_report` and
  `qrdb_volume_pool_protection_report` serve them. The five network transports
  of the Go SDK now read both reports, where they refused them before.
- **`qrdb tenant protection <tenant-id>` and `qrdb volume-pool protection
  <pool>` print the reports (#2720).** Both take `--output table`, `json` or
  `yaml`.
