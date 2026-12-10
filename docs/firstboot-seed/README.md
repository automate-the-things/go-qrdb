# First-boot seed

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

A seed is one signed document a node is started with. It declares what must exist before the first authenticated call: the first tenants, each with its first Admin, and their roles, assignments and databases. First boot applies it once under the cluster-wide first-boot claim. It is never a merge source: an initialised cluster refuses a seed that differs from the one it applied.

The seed carries certificates or CSRs, never private keys. go-qrdb verifies the seed's signature through an injected seam and holds no signing or hardware code for it; go-xkms supplies the verifier.

## Acceptance

First boot applies a signed seed exactly once, all or nothing: its tenants, each with its first Admin bound by a presented certificate or a CSR (tenant-first-admin), and its roles, assignments and databases. A restart with the same seed changes nothing. A different seed presented to an initialised cluster, and a seed that fails verification, are each refused with a typed error and no write. The seed holds no private key. Its signature is verified through an injected verification seam before anything is written, and a seed presented with no verifier supplied is refused. The signature scheme is an identified parameter carried in the seed, inside what is signed, negotiated per the cryptographic agility contract (go-xkms `docs/crypto-agility/engineering.md`); default envelope: DSSE; a scheme outside the node's policy is refused. Standalone and raft. Seams: go-xkms fills the verification seam (`seed-signing`); consumer go-quicbaas `seed`.
