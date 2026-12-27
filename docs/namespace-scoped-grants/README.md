# Namespace-scoped grants

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-19
> Conflicts with this document are defects. Fix them here first.

## Scope

A permission is `resource:action` and applies tenant-wide. This row lets a role's grant be confined to named databases or key prefixes, so a plugin holding a data permission can use it only in its own namespace. It also lets a role assignment be confined to one named object of a kind, so a principal holds a permission for one project and for no other.

## Acceptance

A grant confined to named databases or key prefixes is refused everywhere else, proven per data service (key-value, collections, time series, vectors, object references).

A role assignment may name one object of one kind, for example one project. The permissions of that role then hold for a call on that object only. The decision point compares the object the call names; a call on another object, and a call that names none, are refused, and the refusal is audited. An assignment that names no object holds as today. This part is built after the grants confined to databases and key prefixes, and those do not wait for it.

Seam: go-quicbaas `authorization` keeps an agent's place in a project as such an assignment.

Seam: go-quicbaas `plugin-data` confines a plugin to its own storage namespace `ext/<plugin id>/` through it.

Seam: go-xkms `attestation-verifier-nodes` confines the principal of its program `xkms-verifierd` to the databases `attestation` and `trust_roots` through it.
