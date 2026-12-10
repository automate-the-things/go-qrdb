# Store protection report

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Facts about a store's protection for a consumer's attestation manifest. The engine reports them; it attests nothing.

## Acceptance

For each tenant store and volume pool the engine reports how it is protected: the barrier's seal strategy and the reference of the key it is sealed under, the data-encryption cipher and its parameters, whether the Raft log is encrypted, and the credential store's backend and custody class; the report is read through `sdk/go`, carries no key material, and changes when the protection changes. Seam: go-quicbaas hands it to the attestation manifest's properties layer (go-xkms `attestation-manifest`).

Acceptance: a test reads the report for a tenant store and a volume pool, changes the seal strategy and the credential backend, reads a report that states the new values, and a scan of every report finds no key material.
