# Serving-Set Placement — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

A stored policy moves nothing yet: see
[What works today](user.md#what-works-today).

Tasks are in [user.md](user.md). The CLI is in
[../multi-tenancy/cli.md](../multi-tenancy/cli.md#placement-policy).

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Go SDK (`Client.Tenants()`) | Permission |
|---|---|---|---|---|---|---|
| Set a tenant's policy | `PUT /v1/tenants/{id}/placement-policy` | `SetTenantPlacementPolicy` | `tenant.SetPlacementPolicy` | `qrdb_tenant_set_placement_policy` | `SetTenantPlacementPolicy` | `tenants:update` |
| Read a tenant's policy | `GET /v1/tenants/{id}/placement-policy` | `GetTenantPlacementPolicy` | `tenant.GetPlacementPolicy` | `qrdb_tenant_get_placement_policy` | `GetTenantPlacementPolicy` | `tenants:read` |

The permission is checked on the tenant the call names.

Set is refused as `Unavailable` until the cluster feature
`serving-set-placement` is active. This release does not support it, so every
node refuses set, a standalone one included. Get is not gated.

### Request and answer

REST set takes the signed policy's JSON, base64-encoded:

```json
{"policy": "<base64 of the policy JSON>"}
```

The policy's `tenant` must equal `{id}`. Both REST routes answer:

```json
{"tenant_id": "acme", "found": true, "policy": "<base64 of the policy JSON>"}
```

A tenant without a policy answers `"found": false` and no `policy`.

The MCP set tool takes `policy`, the policy JSON as a string; the tenant is the
one the policy names. The get tool takes `id`. Both answer the same three
fields, with `policy` as a JSON object instead of base64.

### With a tenant's create

A tenant create can carry the first policy: `placement_policy` in the REST body
(base64) and in the MCP tool (JSON string), and
`transport.CreateTenantRequest.PlacementPolicy` in the Go SDK. It must be epoch
1, signed by the key of the admin the create names.

## The policy

| Field | Meaning |
|---|---|
| `tenant` | required; the tenant id, without `/` |
| `epoch` | required; 1 for the first policy, then one higher each time |
| `issued_at` | required; Unix seconds, not in the future |
| `algorithm` | `ecdsa-sha256`, `rsa-pkcs1v15-sha256` or `ed25519`; set by signing when empty |
| `nodes` | member identities, `spki:` and 64 hex digits; not with `selector` |
| `selector` | attribute names and the value each must have; not with `nodes` |
| `spread` | attribute names to spread replicas over; only with `selector` |
| `require_attestation` | the policy asks for attested nodes |
| `signer_spki` | the signer's public key, base64 DER; set by signing |
| `signer_certificate` | the signer's certificate, base64 DER; required above epoch 1 |
| `signature` | base64; covers every other field |

Limits: 16 KiB for one field, 1024 entries in one list or map, 256 KiB for the
encoded policy. Names are UTF-8, non-empty and distinct.

At epoch 1 a policy without a certificate must be signed by the tenant's first
admin. An epoch 1 policy that carries a certificate is accepted only for a tenant
whose owner chose platform custody, and the certificate must chain to the
cluster CA. Above epoch 1 the certificate must chain to the tenant's own CA, or,
under platform custody, to the cluster CA.

## Errors

| Error (`sdk/go/transport`) | Class | HTTP | Reason code | Cause |
|---|---|---|---|---|
| `PlacementPolicyRefusedError` | `PermissionDenied` | 403 | `PLACEMENT_POLICY_REFUSED` | malformed, or not signed by the tenant's signer; `Reason` says which |
| `PlacementPolicyEpochConflictError` | `Aborted` | 409 | `PLACEMENT_POLICY_EPOCH_CONFLICT` | the epoch is not the next one; `Current` is the epoch in force, 0 for none |
| `PlacementPolicyTooFewNodesError` | `InvalidArgument` | 400 | `PLACEMENT_POLICY_TOO_FEW_NODES` | the policy admits fewer cluster nodes than a group needs |
| `PlacementPolicyTenantMismatchError` | `InvalidArgument` | 400 | `PLACEMENT_POLICY_TENANT_MISMATCH` | the policy names another tenant |

Match them with `errors.As`; each transport rebuilds the same type. An inactive
cluster feature is `Unavailable` (503). An unreadable stored record is
`Internal` (500). A REST server without the placement service answers 501.

`PlacementPolicyRefusedError.Reason` is one of:

- `statement malformed`
- `signer key malformed`
- `no trust anchor for this epoch`
- `signer is not the barrier owner`
- `signer certificate not trusted`
- `statement issued in the future`
- `signer certificate not valid at issue time`
- `signer certificate not valid at acceptance`
- `signature does not verify`
- `signature algorithm does not match the signer key`
- `signature algorithm outside the cluster's policy`

## Go SDK helpers

Package `github.com/jeremyhahn/go-qrdb/sdk/go`:

| Function | Use |
|---|---|
| `SignPlacementPolicy(signer, p)` | sign with a `crypto.Signer` |
| `PlacementPolicyForSigner(p, pub)` | fill in the algorithm and public key for a key that signs elsewhere; sign `p.Message()` |
| `AttachPlacementPolicySignature(p, signature)` | add that signature |
| `ParsePlacementPolicy(raw)`, `p.Marshal()` | read and write the JSON |
| `VerifyPlacementPolicy(p, trust)` | check a policy against a `PlacementPolicyTrust` |
| `DefaultPlacementPolicyAlgorithms()` | the algorithms accepted by default: all three |

## Seams for an embedding program

```go
type NodeAttributeSource interface {
	NodeAttributes(ctx context.Context, identity string) (map[string]string, error)
}

type NodeAdmission interface {
	AdmitNode(ctx context.Context, tenantID, identity string) error
}
```

Pass them with `node.WithNodeAttributeSource` and `node.WithNodeAdmission`
(`sdk/go/node`). **They are not enforced yet:** no placement path consults them.

`NodeAttributeSource` answers what a node's attributes are, and `NodeAdmission`
whether a node may be in a tenant's set now. go-qrdb supplies neither answer: it
defines no attributes and does not appraise a node.

The policy evaluator reports a node it does not admit as `NodeRefusedError`
(`Tenant`, `Node`, `Reason`, `Detail`, `Err`), which matches `ErrNodeRefused`. No
request returns it today.
