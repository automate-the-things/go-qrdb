# Namespace-scoped grants

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-19
> Conflicts with this document are defects. Fix them here first.

## Scope

A permission is `resource:action` and applies tenant-wide. This row lets a role's grant be confined to named databases or key prefixes, so a plugin holding a data permission can use it only in its own namespace.

## Acceptance

A grant confined to named databases or key prefixes is refused everywhere else, proven per data service (key-value, collections, time series, vectors, object references).

Seam: go-quicbaas `plugin-data` confines a plugin to its own storage namespace `ext/<plugin id>/` through it.

Seam: go-xkms `attestation-verifier-nodes` confines the principal of its program `xkms-verifierd` to the databases `attestation` and `trust_roots` through it.
