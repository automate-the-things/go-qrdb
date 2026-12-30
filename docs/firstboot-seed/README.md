# First-boot seed

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Scope

A seed is one signed document a node is started with. It declares what must exist before the first authenticated call: the first tenants, each with its first Admin, and their roles, assignments and databases. First boot applies it once under the cluster-wide first-boot claim. It is never a merge source: an initialised cluster refuses a seed that differs from the one it applied.

The seed carries certificates or CSRs, never private keys. go-qrdb verifies the seed's signature through an injected seam and holds no signing or hardware code for it; go-xkms supplies the verifier.

## Acceptance

First boot applies a signed seed exactly once, all or nothing: its tenants, each with its first Admin bound by a presented certificate or a CSR (tenant-first-admin), and its roles, assignments and databases. A restart with the same seed changes nothing. A different seed presented to an initialised cluster, and a seed that fails verification, are each refused with a typed error and no write. The seed holds no private key. Its signature is verified through an injected verification seam before anything is written, and a seed presented with no verifier supplied is refused. The signature scheme is an identified parameter carried in the seed, inside what is signed, negotiated per the cryptographic agility contract (go-xkms `docs/crypto-agility/engineering.md`); default envelope: DSSE; a scheme outside the node's policy is refused. Standalone and raft. Seams: go-xkms fills the verification seam (`seed-signing`); consumer go-quicbaas `seed`.

## The surface

An embedder applies a seed after it starts the node:

```go
res, err := n.ApplyFirstBootSeed(ctx, raw, node.SeedOptions{
    Verifier: v,                                     // seed.Verifier, filled by go-xkms
    Policy:   seed.Policy{Schemes: []string{"..."}}, // the schemes this node accepts
    Holder:   replicaID,                             // unique per node; required on a raft node
})
```

`Holder` names this node in the claim and must differ on every node of a cluster. A raft node given no holder is refused before any write; a standalone node defaults to `"node"`. `TakeOverFrom` names the holder of a stale claim (one whose node is gone) that this call may take over.

`raw` is the DSSE envelope. `res.Unchanged` is true when the cluster had already applied this seed. `res.IssuedCertPEM` holds, by tenant id, the certificate issued for each first Admin that presented a CSR. The node must have its services and a CA (tenant onboarding); otherwise the call returns `*node.SeedNotReadyError` and writes nothing.

The pieces live in `pkg/firstboot/seed`. `Open` decodes and verifies, `Apply` writes, and `seedsvc.Target` performs the writes through the node's own services. A seed producer uses `seed.Seal` and `seed.PAE` to build an envelope.

## The envelope

The seed is a DSSE envelope (`seed.EnvelopeDSSE`) whose `payloadType` is `application/vnd.qrdb.firstboot-seed+json`. Its payload is a `seed.Document`:

| Field | Meaning |
|---|---|
| `version` | `seed.DocumentVersion` (1) |
| `signature_scheme` | the scheme the envelope's signatures use, as the crypto-agility contract names it |
| `tenants[].id`, `display_name` | the tenant |
| `tenants[].first_admin` | `username` and exactly one of `cert_pem` (with `trust_anchors_pem`, and optionally `chain_pem`) or `csr_pem` |
| `tenants[].roles[]` | `name` and `permissions` of a custom role; a built-in role name is refused |
| `tenants[].assignments[]` | `username` (the tenant's first Admin) and `role` (a seeded or built-in role) |
| `tenants[].databases[]` | `name` |

The scheme sits inside the payload, so the signature covers it. The payload is decoded strictly: an unknown field or trailing data is refused.

## Verification

`seed.Open` runs, in order, before anything is written:

1. With no verifier it returns `*seed.NoVerifierError`.
2. It decodes the envelope. A malformed one returns `*seed.MalformedSeedError`.
3. It refuses a `signature_scheme` outside `Policy.Schemes` with `*seed.SchemeRefusedError`. An empty policy accepts no scheme.
4. It calls `Verifier.VerifySeed(ctx, scheme, PAE(payloadType, payload), signatures)`. Any error returns `*seed.VerificationError`.
5. It refuses a payload that carries a private key with `*seed.PrivateKeyError`.
6. It checks every item. An invalid one returns `*seed.InvalidSeedError`, so `Apply` never meets an item it must refuse after an earlier one is written.

The seed's identity is the hex SHA-256 of the signed payload (`Seed.Digest`). `seed.Apply` refuses a seed that `Open` did not return with `*seed.UnverifiedSeedError`.

## Apply: once, all or nothing

`Apply` takes the cluster-wide claim: the key `firstboot-seed` in the node's system KV, which is replicated on raft and local when standalone. It writes the claim only if the key is absent, and every later write of the claim (journal, commit, release) is a compare-and-swap against the bytes this run last wrote. Calls in one process run one at a time.

- **Fresh claim.** The cluster must hold no tenant other than the system tenant. A cluster initialised without a seed refuses one with `*seed.ClusterInitialisedError`, naming its tenants, and the claim is released. The seed's items are then written in order: each tenant, then its roles, its assignments and its databases. Each item is journalled in the claim before it is written.
- **Claim held for this seed, applied.** Nothing is written, and the call returns `Unchanged`.
- **Claim held for another seed.** `*seed.SeedMismatchError` is returned and nothing is written.
- **Claim left applying by a crashed run.** Only the same holder resumes it. Any other holder gets `*seed.SeedInProgressError`, unless it names the stale holder in `TakeOverFrom`: it then swaps itself in as holder and resumes.
- **Claim changed under a run.** A run whose compare-and-swap fails has lost the claim to another claimant. It stops with `*seed.ClaimLostError` and removes nothing.

If a step fails, every item the run created is removed, newest first, and the claim is released. The error is `*seed.ApplyError` with `RolledBack` set. A removal that fails leaves the claim held with its journal, and the holder's retry converges. An item that already existed is never removed: the target is probed before an item is journalled, so a pre-existing item is journalled `existing`, and an ensure that fails because the item exists (a conflicting role, a tenant or database another writer created first) is classed `existing` too. The rollback changes only a tenant the seed created. It reads the owner before each removal, and leaves the roles, assignments, databases and record of any other tenant as they are; an owner read that fails stops the removal. A tenant is rolled back with `UndoOwnedCreate`, not a delete, so a retry of the same seed can reuse its id. The undo checks the owner again on the record it removes, so a tenant another caller creates in between survives.

**A crash inside a tenant's create.** The seed marks each tenant record it creates with its own digest (`tenant.WithCreateOwner`), inside the record itself, so the mark and the record are written and removed together. `tenant.CreateOwnerReader` reads it back; `TenantInfo` does not carry it. Only the claim's holder reads the mark, after a crash:

- Its own tenant, not yet active: the create is finished. An admin account the crash left is deleted and made again, its certificate is bound, and the tenant becomes active. If that fails, the tenant is removed like any item the run created.
- Its own tenant, active: it is kept, and the seed goes on with the next item.
- A tenant without the mark, or with another seed's: the seed is refused, and the tenant is neither changed nor removed, even if it was created after the seed journalled its own.

The claim is therefore never `applied` while a seeded tenant is not active.

## Proofs

- `pkg/firstboot/seed`: `seed_test.go` covers the envelope, the scheme policy, the verifier seam, private-key refusal and item validation. `apply_test.go` covers apply once, restart, mismatch, all-or-nothing, a failed commit, resume, never removing a pre-existing item, a compare-and-swap claim that stops on a lost claim, takeover from a named holder, serialised calls, and refusal on a cluster initialised without a seed.
- `sdk/go/node/firstboot_seed_test.go` runs on a standalone node and on a raft node:
  - `TestNode_ApplyFirstBootSeed` checks the refusals (no verifier, a foreign signature, a scheme outside the policy) and that they write nothing. It rolls back a seed whose last database the node refuses, then applies the seed: acme with a presented certificate, a role, an assignment and a database, and globex with a CSR and a database. A restart then changes nothing, and a different seed is refused.
  - `TestNode_ApplyFirstBootSeed_RefusedOnClusterInitialisedWithoutOne` checks the refusal on a cluster that already has a tenant.
  - `TestNode_ApplyFirstBootSeed` also checks that a raft node given no holder is refused, and `TestNode_ApplyFirstBootSeed_RefusedOnASealedNode` that a sealed node refuses a seed.
- `sdk/go/node/firstboot_seed_resume_test.go` runs on a standalone node and on a raft node, with the real tenant service. `TestNode_ApplyFirstBootSeed_ResumesAHalfMadeTenant` crashes a create before the admin account, after it, and after its certificate is bound; each resume ends applied, and a later provisioning reconcile removes nothing. `TestNode_ApplyFirstBootSeed_ResumeLeavesAnotherCallersTenant` checks that a tenant another caller created is refused and unchanged. `TestNode_ApplyFirstBootSeed_RollbackLeavesAnotherTenantsItems` checks that such a tenant, and one without a mark, keeps the role, assignment and database the seed's journal names. `TestNode_ApplyFirstBootSeed_RollbackRemovesItsOwnHalfMadeTenant` checks that the seed's own is removed with all of them.

## Limits

- A seed is bound to no cluster and carries no expiry. A seed signed by a trusted key can be applied to any fresh cluster whose policy accepts its scheme, at any time; keep signed seeds as secret as the key that signs them.
- `qrdbd` does not read a seed. The verifier is a seam that an embedder fills (go-xkms `seed-signing`), so the surface is `Node.ApplyFirstBootSeed` in `sdk/go/node`, for go-quicbaas `seed`.
- `Result.IssuedCertPEM` reports only certificates that the returning call issued. If a crashed run had already made a tenant active, the certificate it issued for that tenant's CSR is not returned again on resume, and the first Admin stays bound to it. A tenant the resume finishes gets a new certificate, which is returned.
- The provisioning reconcile, which also runs at boot, removes a tenant left half made for 10 minutes. After a longer outage it can do so before the seed is resumed. The resume then creates the tenant again, unless the cluster does not support reusing an undone tenant's id: the id is then retired and the seed cannot be applied.
- A tenant that a run on a release without the mark created is not recognised as the seed's. A claim left applying by such a run is refused on resume.
