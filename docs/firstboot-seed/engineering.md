# First-boot seed — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Exported surface

`sdk/go/node`: `Node.ApplyFirstBootSeed`, `SeedOptions`, `SeedNotReadyError`. The options, the result and the wire format are in [api.md](api.md).

`pkg/firstboot/seed`:

| Name | Role |
|---|---|
| `Open(ctx, raw, v, policy)` | decodes, verifies and checks an envelope; returns a `*Seed` and writes nothing |
| `Apply(ctx, s, ledger, target, holder, opts...)` | writes a `*Seed` that `Open` returned; returns a `*Result` |
| `TakeOverFrom(old)` | the `ApplyOption` that takes over an unfinished claim held by `old` |
| `Seal(payload, sigs...)`, `PAE(payloadType, payload)` | build an envelope, and the bytes a signature covers; for a seed producer |
| `Envelope`, `Signature`, `PayloadType`, `EnvelopeDSSE` | the envelope |
| `Document`, `DocumentVersion`, `Tenant`, `FirstAdmin`, `Role`, `Assignment`, `Database` | the payload |
| `Verifier`, `VerifierFunc`, `Policy` | the verification seam and the scheme policy |
| `Ledger`, `LedgerKey` | the store that holds the claim, and its key |
| `Target`, `Item`, `ItemKind` | the writes of a seed |
| `Initialised`, `Prober`, `ExistedError` | optional behaviour of a `Target` and of its errors |

`pkg/firstboot/seed/seedsvc`: `Target` (a `seed.Target` over a node's services), the service interfaces it takes (`Onboarder`, `Tenants`, `Roles`, `Users`, `Databases`), `ConflictError` and `DefaultUserWait` (30 seconds, the wait for a first Admin's account before an assignment fails).

## Verification order

`ApplyFirstBootSeed` calls `Open` before it looks at the node, so a bad seed is refused even on a sealed node. `Open` runs in this order:

1. No verifier: `*seed.NoVerifierError`.
2. The envelope or payload does not decode: `*seed.MalformedSeedError`.
3. The scheme is outside `Policy.Schemes`: `*seed.SchemeRefusedError`.
4. `Verifier.VerifySeed(ctx, scheme, pae, sigs)` returns an error: `*seed.VerificationError`.
5. The payload holds the text `PRIVATE KEY`: `*seed.PrivateKeyError`. The decoded fields are searched too, so a JSON escape does not hide it.
6. The document has an unknown field or trailing data: `*seed.MalformedSeedError`.
7. An item breaks a rule in [api.md](api.md#the-document): `*seed.InvalidSeedError`. Text before a PEM block is refused here.

`Open` does not check everything the services check. A database name the node refuses, a permission that is not registered, or a certificate that does not chain to its trust anchors passes `Open`, fails in `Apply` and is rolled back.

## Apply

The claim is a JSON record under the key `firstboot-seed` (`seed.LedgerKey`) in the system tenant's identity namespace of the node's KV. It holds the seed's digest, its state (`applying` or `applied`), its holder and, while applying, a journal of items.

It is created only if absent. Every later write or delete of it is a compare-and-swap against the bytes the run last read or wrote. Calls in one process run one at a time.

| Claim found | Outcome |
|---|---|
| none, and no tenant but the system tenant | the seed is applied |
| none, but other tenants exist | the claim is released; `*seed.ClusterInitialisedError` names the tenants |
| another seed's, in either state | `*seed.SeedMismatchError`; nothing is written |
| this seed's, applied | `Unchanged`; nothing is written |
| this seed's, applying, same holder | the run resumes from the journal |
| this seed's, applying, another holder | `*seed.SeedInProgressError`, unless `TakeOverFrom` names that holder; then this node becomes the holder and resumes |

Tenants are written in document order: each tenant with its first Admin, then its roles, assignments and databases. Before an item is written it is probed and journalled, as `existing` if it is already there and `intended` if not. An intended item becomes `created` once written.

### Rollback

When a step fails, the run removes every item it created or intended, newest first, and releases the claim. The call returns `*seed.ApplyError` with `RolledBack` true.

- An `existing` item is never removed. An item another writer creates between the probe and the write also counts as existing.
- If a removal or the release fails, `RolledBack` is false, `RollbackErr` says why, and the claim stays held. The same holder's retry with the same seed resumes it.
- Rollback runs on the caller's context. A cancelled call can therefore leave the claim held.
- A run that finds its claim changed returns `*seed.ClaimLostError` and removes nothing. If it finds this while rolling back, the call returns an `ApplyError` whose `RollbackErr` is, or wraps, the `ClaimLostError`.
- A tenant is removed with `UndoCreateTenant`. While the cluster's tenant-undo feature is active, the id can be used again once every serving node has acknowledged the cleanup. While it is not active, the undo is a deletion and retires the id, so a retry of the same seed cannot create that tenant.

## Errors

Match each with `errors.As`.

| Error | Returned when |
|---|---|
| `*node.SeedNotReadyError` | the node is sealed, its services are not started, it has no tenant onboarding (no CA), or its role, user, database or KV service is missing |
| `*seed.NoVerifierError` | `Verifier` is nil |
| `*seed.MalformedSeedError` | the envelope or document does not decode |
| `*seed.SchemeRefusedError` | the scheme is outside the policy |
| `*seed.VerificationError` | the verifier refused the signature; unwraps to its error |
| `*seed.PrivateKeyError` | the seed carries a private key; `Where` names the place |
| `*seed.InvalidSeedError` | an item breaks a document rule |
| `*seed.UnverifiedSeedError` | `seed.Apply` was given a seed `Open` did not return |
| `*seed.ClusterInitialisedError` | the cluster already has tenants and never took a seed |
| `*seed.SeedMismatchError` | the cluster applied, or is applying, another seed |
| `*seed.SeedInProgressError` | another holder's claim on this seed is unfinished |
| `*seed.ClaimLostError` | another claimant took the claim during the run |
| `*seed.ApplyError` | a step failed; unwraps to the cause |
| `*seed.LedgerError` | the claim could not be read or written; from a journal or commit write it is the cause of an `ApplyError` |
| `*seedsvc.ConflictError` | an item exists but differs from the seed, or another writer created it first; the cause of an `ApplyError` |

A clustered node with no `Holder` is refused before any write with an error that has no exported type.

## Limits

`Result.IssuedCertPEM` holds only certificates the returning call issued. A certificate that a crashed run issued for a CSR is not returned on resume, though the first Admin stays bound to it.

## Compatibility

The document format is versioned by `seed.DocumentVersion`, and a node reads only that version. A golden fixture guards it ([../release/compatibility.md](../release/compatibility.md)).

## Tests

| Tests | Cover |
|---|---|
| `pkg/firstboot/seed/seed_test.go`, `refusals_test.go` | the envelope, scheme policy, verifier seam, private-key refusal, item rules, ledger failures |
| `pkg/firstboot/seed/apply_test.go` | apply once, mismatch, rollback, resume, takeover, a lost claim, pre-existing items, concurrent calls |
| `pkg/firstboot/seed/document_golden_test.go` | the document format against `testdata/seed-document.v1.json` |
| `pkg/firstboot/seed/seedsvc/target_test.go` | each write, probe and removal through the services |
| `sdk/go/node/firstboot_seed_test.go` | refusals, rollback, apply, repeat and mismatch on a standalone and a raft node; the refusal on a cluster that has a tenant; the refusal on a sealed node |
