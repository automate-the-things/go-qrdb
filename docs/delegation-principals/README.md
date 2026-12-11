# Delegation principals

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

A node accepts delegations for one named principal today. This row makes the accepted principals a stored list, so each system-scope plugin has its own delegated principal, and lets a delegation name a stored permission set when the grant is larger than a certificate can carry.

## Acceptance

A node accepts tenant-issued delegations for each principal on a stored list, and a delegation's scope may name a permission set by reference when it exceeds the certificate limit. A principal not on the list is refused; the scope still only narrows, the tenant revokes it, and every call lands in the tenant's audit trail, as `tenant-delegation` states. Seam: go-quicbaas `plugin-capabilities` binds a system-scope plugin acting inside a tenant through it.

Acceptance: two principals on the list each mint and run a delegation in one tenant, a principal not on the list is refused with a typed error, and a delegation naming a stored permission set larger than the certificate limit allows exactly that set and nothing outside it.
