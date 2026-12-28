Added:

- **A tenant's enrollment settings are read and set on every transport (#2165).** `qrdb tenant enrollment get` and `qrdb tenant enrollment set --ek-required=<true|false>`, REST `GET` and `PUT /v1/tenants/{id}/enrollment`, gRPC and the Unix socket `TenantGetEnrollment` and `TenantSetEnrollment`, QUIC `tenant.GetEnrollment` and `tenant.SetEnrollment`, MCP `qrdb_tenant_get_enrollment` and `qrdb_tenant_set_enrollment`, and the Go SDK `GetTenantEnrollment` and `SetTenantEnrollment` work standalone and in Raft mode. A read needs `tenants:read`, a change `tenants:set_enrollment`, and another tenant's `tenants:set_enrollment:cross`.
- **A set that keeps losing to other setters is refused with `EnrollmentContendedError` (#2165).** It changes nothing and answers `ABORTED`, or 409 on REST.
