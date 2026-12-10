# at-rest-algorithm-parameters

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Every stored-data construction records its algorithm and parameters.

## Acceptance

Every stored-data construction (key wrap of the at-rest KEK, encrypted-filesystem blocks, backup DEKs, volume key derivation, unseal check value, root token MAC, filename key, multicast discovery MAC, SO PIN KDF) records its algorithm identifier and parameters in its header and reads them back, defaulting to AES-256-GCM, HKDF-SHA-256 and HMAC-SHA-256 and the current KDF costs; a KEK wrapped to an asymmetric key uses an ML-KEM or hybrid suite through `pq-key-delivery`. Acceptance: data written under a non-default AEAD and KDF reads back after restart; data under an algorithm retired by policy is refused after its grace period and is rewrapped by the rotation path.
