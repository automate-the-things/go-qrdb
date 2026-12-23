# First-boot seed — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

| Capability | REST | gRPC | QUIC | MCP | Unix | Go |
|---|---|---|---|---|---|---|
| Apply a first-boot seed | none | none | none | none | none | `(*node.Node).ApplyFirstBootSeed` |

A seed is applied by the process that hosts the node, before any client can authenticate, so it has no wire form and no `scp` permission.

## `ApplyFirstBootSeed`

```go
func (n *Node) ApplyFirstBootSeed(ctx context.Context, raw []byte, opts SeedOptions) (*seed.Result, error)
```

`raw` is the DSSE envelope below.

| `node.SeedOptions` field | Meaning | Default |
|---|---|---|
| `Verifier` | the `seed.Verifier` that checks the signature | none; required |
| `Policy` | `seed.Policy{Schemes: []string{...}}`, the schemes this node accepts | empty, which accepts none |
| `Holder` | names this node in the cluster-wide claim; unique per node, such as its replica id | `"node"` on a standalone node; required on a clustered one |
| `TakeOverFrom` | the holder of an unfinished claim, whose node will not return, that this call may take over | empty, which takes over nothing |

| `seed.Result` field | Meaning |
|---|---|
| `Digest` | the hex SHA-256 of the signed payload: the seed's identity |
| `Unchanged` | true when the cluster had already applied this seed and the call wrote nothing |
| `IssuedCertPEM` | by tenant id, the certificate this call issued for a first Admin that presented a CSR |

The errors are listed in [engineering.md](engineering.md#errors).

## The envelope

The seed is a [DSSE](https://github.com/secure-systems-lab/dsse) JSON envelope, `seed.Envelope`:

| Field | Value |
|---|---|
| `payloadType` | `application/vnd.qrdb.firstboot-seed+json` (`seed.PayloadType`) |
| `payload` | the document, standard base64 |
| `signatures[].sig` | the signature over `seed.PAE(payloadType, payload)`, base64; at least one, none empty |
| `signatures[].keyid` | optional hint naming the key; not signed |

## The document

The payload is a JSON `seed.Document`:

| Field | Meaning |
|---|---|
| `version` | `1` (`seed.DocumentVersion`) |
| `signature_scheme` | the scheme the envelope's signatures use |
| `tenants[]` | at least one tenant |
| `tenants[].id` | the tenant id; not a reserved one, and not listed twice |
| `tenants[].display_name` | optional; the id is used when it is empty |
| `tenants[].first_admin.username` | required |
| `tenants[].first_admin.cert_pem` | the Admin's certificate; give this or `csr_pem`, not both |
| `tenants[].first_admin.csr_pem` | the Admin's certificate request, with a valid signature |
| `tenants[].first_admin.chain_pem` | optional intermediates for `cert_pem`; refused with `csr_pem` |
| `tenants[].first_admin.trust_anchors_pem` | the tenant's trust anchors; required with `cert_pem`, optional with `csr_pem` |
| `tenants[].roles[]` | custom roles: `name`, and `permissions` with at least one entry; a built-in role name is refused |
| `tenants[].assignments[]` | `username`, which must be the tenant's first Admin, and `role`, a role of this tenant in the seed or a built-in one |
| `tenants[].databases[]` | `name` |

Within a tenant, no role, assignment or database may be listed twice. The envelope and the document are decoded strictly: an unknown field or trailing data is refused.
