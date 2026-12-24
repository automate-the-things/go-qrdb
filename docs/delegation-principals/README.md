# Delegation principals

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-19
> Conflicts with this document are defects. Fix them here first.

## Scope

A node accepts delegations for one named principal today. This row makes the accepted principals a stored list, so each system-wide plugin has its own delegated principal, and lets a delegation name a stored permission set when the grant is larger than a certificate can carry.

## Acceptance

A node accepts tenant-issued delegations for each principal on a stored list, and a delegation's scope may name a permission set by reference when it exceeds the certificate limit. A principal not on the list is refused; the scope still only narrows, the tenant revokes it, and every call lands in the tenant's audit trail, as `tenant-delegation` states.

Seam: go-quicbaas `plugin-capabilities` binds a system-wide plugin acting inside a tenant through it.
