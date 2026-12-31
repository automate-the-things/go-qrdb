Fixed:

- **The Go SDK's tenant database client creates databases over REST (#3555).**
  `TenantDatabaseClient.CreateDatabase` names its tenant in the request, and
  the REST server refused the member `tenantId` with 400. The server now
  accepts and discards it, as the embedded transport and QUIC do: a new
  database belongs to the caller's authenticated tenant, whatever tenant the
  request names. Every other unknown member is still refused with 400. The
  REST request carries no `mode` and no `connection`, so the SDK's REST client
  now refuses a create that sets either, before sending, with a
  `transport.ConfigError` naming the field.
