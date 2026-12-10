# pq-key-delivery

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Node and tenant key delivery over ML-KEM and hybrid HPKE suites from the stack's one suite registry.

## Acceptance

Node and tenant key delivery (`keydelivery`, `clusterkeys`, tenant Raft keys) chooses its HPKE suite by the cryptographic agility contract of go-xkms from the stack's one HPKE suite registry, which lives in this repository's public SDK and which go-xkms uses: the offer and choice are in the HPKE `info`, any registered suite whose KEM matches the recipient's key is accepted (ML-KEM-768, ML-KEM-1024, MLKEM768-X25519, MLKEM768-P256, DHKEM-P-256/P-384), the default is the hybrid suite (MLKEM768-P256 in a FIPS build), and a node key of any allowed class is admitted. Acceptance: a tenant Raft key delivered to a node enrolled with an ML-KEM-768 or hybrid key opens only on that node; a delivery whose suite was rewritten in transit fails; a policy requiring post-quantum refuses a DHKEM-P256-only recipient.
