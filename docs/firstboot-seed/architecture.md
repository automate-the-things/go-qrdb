# First-boot seed — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

A seed is one signed document that declares a cluster's first tenants, each with its first Admin, and their roles, assignments and databases. An embedder hands it to a started node, which applies it once per cluster, all or nothing.

A seed is not a merge source. A cluster that has applied one seed refuses any other, and a cluster that already has a tenant refuses its first.

## Components

| Component | Holds |
|---|---|
| `sdk/go/node` | `Node.ApplyFirstBootSeed`, the only entry point on a node |
| `pkg/firstboot/seed` | the envelope and document, `Open` (decode, verify, check) and `Apply` (claim, journal, rollback) |
| `pkg/firstboot/seed/seedsvc` | `Target`, which performs the writes through the node's tenant onboarding, tenant, role, user and database services |
| the embedder | the `seed.Verifier` and the `seed.Policy`; go-xkms supplies a verifier (`seed-signing`) |

go-qrdb holds no signing, trust-key or hardware code for the seed. The signature scheme is an opaque name that the verifier interprets.

## Data flow

1. The embedder starts the node, then calls `ApplyFirstBootSeed` with the envelope.
2. `seed.Open` checks the scheme against the policy, calls the verifier and checks the document. Nothing is written.
3. The node checks that it is unsealed and has the services a seed needs.
4. `seed.Apply` takes the cluster-wide claim in the system tenant's key space. The claim is replicated through Raft on a clustered node and local on a standalone one.
5. Each item is journalled in the claim, then written.
6. The claim is marked applied. It stays, and is how a later call recognises the same or a different seed.

## Trust boundaries

- The scheme name is inside the signed payload, so it cannot be swapped without breaking the signature. It is read before verification only to check the policy and select the scheme.
- The payload type is bound into the signature, so an envelope signed for another purpose does not verify as a seed.
- A seed carries certificates or CSRs. One that carries a private key is refused.
- A presented certificate must chain to the trust anchors the seed gives for that tenant. The tenant's own CA issues the certificate for a CSR.

## What it does not do

- `qrdbd` does not read a seed. There is no CLI verb, configuration key or network endpoint for one.
- A seed is bound to no cluster and carries no expiry. A seed signed by a trusted key applies to any fresh cluster whose policy accepts its scheme, so protect signed seeds.
- A seed creates no user other than each tenant's first Admin, and no tenant security officer.
- A seed does not choose a tenant's isolation type, quotas, entitlements or placement. Its tenants have `prefix` isolation (`tenant.IsolationPrefix`).

First boot of the system tenant is a separate feature: [../firstboot/architecture.md](../firstboot/architecture.md).
