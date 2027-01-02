# First-boot seed — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Use a seed to start a new cluster with its first tenants already in place. You need a Go program that embeds a node; `qrdbd` does not read a seed.

## Before you start

- A new cluster, with no tenant other than the system tenant.
- A node that is unsealed and has a CA.
- A key to sign seeds, and a verifier for it.
- For each tenant, its first Admin's certificate with the CA certificates it chains to, or the Admin's CSR. Never put a private key in a seed.

## Write the document

```json
{
  "version": 1,
  "signature_scheme": "ed25519",
  "tenants": [
    {
      "id": "acme",
      "display_name": "Acme",
      "first_admin": {
        "username": "alice",
        "csr_pem": "-----BEGIN CERTIFICATE REQUEST-----\n...\n-----END CERTIFICATE REQUEST-----\n"
      },
      "roles": [
        { "name": "reporting", "permissions": ["databases:read", "audit:read"] }
      ],
      "assignments": [
        { "username": "alice", "role": "reporting" }
      ],
      "databases": [
        { "name": "orders" }
      ]
    }
  ]
}
```

Your verifier decides which scheme names it understands. Every field is described in [api.md](api.md#the-document).

## Sign it

Sign the encoded form of the document, not the document itself. With an Ed25519 key:

```go
sig := ed25519.Sign(priv, seed.PAE(seed.PayloadType, payload))
raw, err := seed.Seal(payload, seed.Signature{KeyID: "seed-key", Sig: sig})
```

Keep the signed seed as safe as the key. It has no expiry and works on any new cluster that trusts the key.

## Apply it

After the node starts:

```go
verifier := seed.VerifierFunc(func(_ context.Context, scheme string, pae []byte, sigs []seed.Signature) error {
    if scheme != "ed25519" {
        return errors.New("unsupported scheme " + scheme)
    }
    for _, s := range sigs {
        if ed25519.Verify(pub, pae, s.Sig) {
            return nil
        }
    }
    return errors.New("no valid signature")
})

res, err := n.ApplyFirstBootSeed(ctx, raw, node.SeedOptions{
    Verifier: verifier,
    Policy:   seed.Policy{Schemes: []string{"ed25519"}},
    Holder:   "replica-1", // different on every node of a cluster
})
```

Save `res.IssuedCertPEM["acme"]` and give it to the Admin who sent the CSR. Only the call that issues a certificate returns it.

You can make the same call on every start. Once the seed is applied, it returns `Unchanged` and writes nothing.

## Troubleshooting

| What you see | What to do |
|---|---|
| `node not ready` | Unseal the node, wait for its services to start, or configure a CA. |
| `signature scheme ... is outside this node's policy` | Add the scheme to `Policy.Schemes`, or sign with one that is there. |
| `failed verification` | Check that the verifier has the right public key and that the signature covers `seed.PAE(...)`. |
| `the cluster was initialised without a seed` | The cluster already has tenants. Create further tenants through the tenant API ([../multi-tenancy/user.md](../multi-tenancy/user.md)). |
| `cluster is initialised with seed ...; refused seed ...` | The cluster has taken a different seed. Present that one, or make the change through the normal APIs. |
| `is being applied by ...` | Another node is applying the seed. Try again shortly. If that node is gone for good, set `TakeOverFrom` to its holder name. |
| `(rolled back)` | Everything the seed created was removed. Fix the cause in the message and apply again. If the retry is refused because the tenant id was used before, choose a new id ([why](engineering.md#rollback)). |
| `(rollback incomplete: ...)` | Call again on the same node with the same seed and `Holder`; it carries on from where it stopped. |
