# Serving-Set Placement — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

A placement policy names the nodes that may hold a tenant's replicas. The
tenant signs it; the cluster checks the signature and stores it. This guide
shows how to write, sign, set and read one. [api.md](api.md) lists every field
and error, and [SPEC.md](../SPEC.md) has the requirement.

## What a policy requires

This is the requirement of SPEC row serving-set-placement. The next section
says which parts are active.

- Every Raft group of the tenant, its home group included, has replicas only on
  nodes the policy admits.
- Create, scale, rebalance and the reconciler refuse any other node with a typed
  error.
- A refused node gets no replica, no init statement, no sealed blob and no
  passphrase verifier of the tenant.
- A node outside the set holds only the closed list of facts the system tenant
  keeps: id, display name, isolation type, plan and usage counters, placement,
  public CA certificate and trusted domains. It also sees the tenant's name in
  the TLS server name.
- A deployment that must not disclose even that runs the tenant on its own
  cluster.

## What works today

- **A stored policy moves nothing.** No create, scale or rebalance reads it.
  Do not rely on it to keep data on chosen nodes.
- **A cluster refuses to store one.** Setting a policy needs the cluster feature
  `serving-set-placement`, which this release does not activate. On a clustered
  node, `set`, and a tenant create that carries a policy, are refused and
  nothing is written:

  ```text
  featuregate: cluster feature "serving-set-placement" is not active yet: every node must run a release that supports it
  ```

- **A standalone node stores a selector policy only.** It has no member
  identities, so a policy with `nodes` is refused as admitting too few nodes.
- **Reading works everywhere.**

You can write, prepare and sign a policy without a cluster.

## 1. Write the policy

A policy is a JSON file. Use exactly one of `nodes` and `selector`.

By name, for a fixed set of nodes:

```json
{
  "tenant": "acme",
  "epoch": 1,
  "issued_at": 1798000000,
  "nodes": [
    "spki:abababababababababababababababababababababababababababababababab",
    "spki:cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"
  ]
}
```

By attribute, for any node whose attributes match every selector entry:

```json
{
  "tenant": "acme",
  "epoch": 1,
  "issued_at": 1798000000,
  "selector": {"jurisdiction": "eu"},
  "spread": ["site"]
}
```

- `nodes` holds Raft member identities, never addresses. Print a node's
  identity from its transport certificate:

  ```bash
  qrdbd node-identity --cert node.crt
  ```

- `issued_at` is the current time in Unix seconds (`date +%s`). The CLI does not
  fill it in, and a time in the future is refused.
- `epoch` is 1 for the first policy. Add 1 for each later one.
- Attribute names such as `jurisdiction` and `site` are the deployment's own;
  go-qrdb defines none.
- Leave out `algorithm`, `signer_spki` and `signature`: signing fills them in.

## 2. Choose the signing key

| Epoch | Signer |
|---|---|
| 1 | the key of the tenant's first admin, as given when the tenant was created; leave out `signer_certificate` |
| 2 and later | a key whose client certificate chains to the tenant's own CA, or to the cluster CA under platform custody; put the certificate in `signer_certificate` as base64 DER |

The CLI does not fill in `signer_certificate`. Encode it with:

```bash
openssl x509 -in alice.crt -outform DER | base64 -w0
```

The certificate must be valid at `issued_at` and when the cluster accepts the
policy.

## 3. Sign and set it

`qrdb tenant placement` signs with a key file, or prepares the bytes for a key
that signs elsewhere. Commands and flags:
[../multi-tenancy/cli.md](../multi-tenancy/cli.md#placement-policy).

For a key that signs elsewhere, sign the file `--message-out` wrote with ECDSA
or RSA PKCS #1 v1.5 over its SHA-256 digest, or with pure Ed25519. Set the file
`--policy-out` wrote, not the one you started from.

From Go:

```go
p, err := sdk.SignPlacementPolicy(signer, sdk.PlacementPolicy{
	Tenant:   "acme",
	Epoch:    1,
	IssuedAt: time.Now().Unix(),
	Selector: map[string]string{"jurisdiction": "eu"},
})
if err != nil {
	return err
}
raw, err := p.Marshal()
if err != nil {
	return err
}
_, err = client.Tenants().SetTenantPlacementPolicy(ctx, &transport.SetTenantPlacementPolicyRequest{
	TenantID: "acme",
	Policy:   raw,
})
if err != nil {
	return err
}
```

Setting the policy that is already in force again succeeds, so a retry is safe.

## 4. Change the policy

1. Read the policy in force and note its `epoch`.
2. Write the new policy with `epoch` one higher and a new `issued_at`.
3. Sign it with a certified key (step 2) and set it.

If someone else changed it first, the call is refused with an epoch conflict
that names the current epoch. Read the policy again and start over. There is no
command to remove a policy.

## Refusals

| Message contains | Do this |
|---|---|
| `is not active yet` | nothing; this release cannot store a policy on a cluster |
| `does not follow it` | use the current epoch plus 1 |
| `admits N of the cluster's nodes` | check the identities in `nodes` with `qrdbd node-identity` |
| `signer is not the barrier owner` | sign epoch 1 with the first admin's key, and a later epoch with the key `signer_certificate` is for |
| `signer certificate not trusted` | set `signer_certificate` to a certificate from the tenant's CA |
| `signature does not verify` | sign the exact bytes `prepare` wrote; change nothing in the policy after |
