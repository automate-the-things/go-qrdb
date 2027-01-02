# Delegation principals

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-19
> Conflicts with this document are defects. Fix them here first.

## Scope

A node accepts delegations for one named principal today. This row makes acceptance a field of the service principal's record, so each system-wide plugin has its own delegated principal, and lets a delegation take its scope from the tenant's standing policy when the grant is larger than a certificate can carry.

## Acceptance

A node accepts tenant-issued delegations for each service principal of the system tenant whose record accepts them (`accepts_delegations`), and a delegation's scope may be the tenant's standing policy for that principal, as it stands at each call, in place of a list. Any other principal is refused; the scope still only narrows, the tenant revokes it, and every call lands in the tenant's audit trail, as `tenant-delegation` states.

Seam: go-quicbaas `plugin-capabilities` binds a system-wide plugin acting inside a tenant through it.
