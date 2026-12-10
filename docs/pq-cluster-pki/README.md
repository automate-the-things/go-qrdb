# pq-cluster-pki

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Every cluster key and certificate in the configured class, ML-DSA and hybrid included.

## Acceptance

Every key qrdb generates or certifies (cluster CA, intermediates, leaves, client, enrolment, admin credential, ceremony and auto-provisioned TLS, CLI CSR) takes its key type and signature algorithm from configuration, named by go-xkms identifiers, through the `cakey` seam so go-xkms supplies ML-DSA, hybrid and hardware keys; the software implementation covers ECDSA, Ed25519 and ML-DSA; mTLS peers are authenticated in their class per go-xkms `pq-tls-auth`. Acceptance: a cluster formed with ML-DSA-65 (and with hybrid) node certificates elects, replicates and refuses a node whose certificate class is outside policy.
