# Shamir Custody — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

M-of-N custody means no one person can open the database alone. This guide is
for the people who hold the shares — Security Officers and key custodians —
and for the administrator who sets custody up.

## Who is who

- **Administrator** — enrols holders, starts rekeys and revocations. Never
  sees a share.
- **Security Officer** — holds a share and also has governance rights.
- **Key custodian** — holds a share and nothing else.

Officers and custodians are **share holders**. They receive, protect and use
their shares in exactly the same way.

## Prerequisites

- A cluster CA. Every node of a cluster whose CA qrdb manages signs with the
  replicated cluster CA key once unsealed, so any node can enrol a holder. A
  node started on operator-supplied TLS certificates has no cluster CA: it
  serves every holder operation that only verifies, and refuses enrolment with
  `FAILED_PRECONDITION` (see [../ceremony/user.md](../ceremony/user.md)).
- For each holder: a private key and a CSR for it. The CSR contributes only the
  public key; the CA decides the certificate's name.
- Optionally, a separate envelope key per holder — for instance an ML-KEM
  hybrid key for post-quantum protection of the envelope — and any hardware
  factor your deployment provides (FIDO2, PIV, PKCS#11).
- The cluster CA certificate on each client machine. The node serves TLS, so a
  `qrdb` command that connects to it needs `--ca-file`. The claim and
  `tenant barrier-init` examples below show it; the other examples leave it out.

## The shape of it

1. The administrator names every holder and **initializes** custody at M-of-N.
2. The node enrols the holders and splits the key. Nobody sees a share: each is
   sealed to its holder.
3. Each holder **claims** their sealed envelope, once, and keeps it.
4. Whenever the node needs its key — to unseal, to seal, to mint a root token,
   to rekey — M holders each **submit** their share, authenticated.

## Setting it up

`qrdb init` is the only way to set up the system barrier. It enrols the holders
and splits the key in one step. A running `qrdbd` refuses
`qrdb barrier init-shamir`.

**Name the holders and initialize.** Two officers and three custodians, for a
3-of-5:

```bash
qrdb init --barrier-strategy shamir --threshold 3 --shares 5 \
     --so-pin-file so.pin --user-pin-file user.pin \
     --admin-csr admin.csr \
     --officers alice=alice.csr --officers bob=bob.csr \
     --custodians carol=carol.csr --custodians dave=dave.csr \
     --custodians erin=erin.csr
```

The SO PIN and the user PIN are both required. Each PIN file must be a regular
file owned by you, mode 0600 or stricter; on a terminal you may omit the flags
and be prompted.

`--shares` must equal the number of holders. The answer never contains a share.
Give each holder their certificate. One person cannot hold two shares.

For a holder with a separate envelope key, an extra factor or a designated
factor, use `--officers-file` instead of `--officers` and `--custodians`. See
[../ceremony/cli.md](../ceremony/cli.md) for the file and for the other `init`
flags.

**Choose a factor policy.** By default each holder must authenticate with the
one factor fixed at enrolment (`designated`): a holder with a hardware key
cannot be let in with a weaker one. `--policy any-enrolled` lets holders use
any factor they enrolled. The policy is part of the share set; changing it is
a rekey.

## For holders: claim your envelope

Connect with your certificate and claim, once:

```bash
qrdb --ca-file ca.crt --cert-file alice.crt --key-file alice.key \
     barrier officer claim --username alice --key alice.key --out alice.env
```

The envelope is sealed to your key — only you can open it — and the node keeps
no copy. Keep the file safe; it is useless without your private key, and your
key is useless without it. If your key lives on a smart card, use
`claim-begin`, sign the message it prints (`SignMessageHex`) with the card,
and finish with `claim-complete`.

Claim within the claim window, 24 hours by default; an unclaimed envelope is wiped, and only a rekey
replaces it.

The web UI does not claim or submit: your keys never enter a browser page.
Claim and submit with the CLI, as here, or from the desktop app.

## For holders: take part in a quorum

When the node is sealed — after a restart, for instance — it serves the holder
routes on its sealed window. Each holder submits:

```bash
qrdb barrier quorum submit --op unseal --username alice \
     --envelope alice.env --key alice.key
```

A holder with a hardware factor asks for a challenge first, answers it with
the device, then submits:

```bash
qrdb barrier quorum begin --op unseal --username dave --output json
qrdb barrier quorum submit --op unseal --username dave --envelope dave.env \
     --key dave.key --challenge-id <id> --factor fido2 --response-file dave.assertion
```

Each submission reports how many of M have been counted. The M-th unseals the
node. The same flow with `--op seal` seals it, and `--op root-token` mints a
one-time root token.

You are counted once per round; submitting again is refused. So is a
submission with a factor the policy does not admit, and a submission from
someone no longer a holder.

## Adding, removing and rotating holders

Every change to who holds the key is a **rekey**, and a rekey needs M current
holders to agree.

- **Add a holder**: enrol them with `qrdb barrier officer register --username
  frank --role custodian --csr-file frank.csr` (you cannot enrol yourself), then `qrdb barrier rekey --threshold M --so-pin-file …`, and M
  holders submit with `--op rekey`.
- **Remove a holder**: `qrdb barrier officer revoke --username erin --so-pin-file …`, and M of
  the *remaining* holders submit with `--op rekey`. It is refused if the
  remaining holders could not meet the threshold.
- **Change M or the policy**: `qrdb barrier rekey --threshold 4 --policy any-enrolled --so-pin-file …`.

Starting a rekey or revocation on the system barrier needs the Security
Officer PIN.

When the round completes every earlier share stops working, including the
revoked holder's. Every remaining holder claims a new envelope.

## Recovery holders

A separate group can hold an independent **recovery key**, for when the
unseal holders are unavailable. Enrol them with `--domain recovery`, generate
the key with `qrdb barrier recovery generate --threshold M --so-pin-file …`, have them claim
with `--domain recovery`, and they unseal with `quorum submit --domain
recovery --op recover`. The two groups
never share keys, and a rekey of one never affects the other.

```bash
# administrator: enrol each recovery holder, then generate the key
qrdb barrier officer register --domain recovery --username frank \
     --role custodian --csr-file frank.csr
qrdb barrier officer register --domain recovery --username grace \
     --role custodian --csr-file grace.csr
qrdb barrier recovery generate --threshold 2 --so-pin-file so.pin
# each recovery holder: claim once
qrdb --ca-file ca.crt --cert-file frank.crt --key-file frank.key \
     barrier officer claim --domain recovery --username frank --key frank.key --out frank.env
# to unseal with the recovery key: M recovery holders each submit
qrdb barrier quorum submit --domain recovery --op recover --username frank \
     --envelope frank.env --key frank.key
```

On a barrier with seal strategy `none` there is no root key to protect. The
recovery key wraps a random key, the node logs a warning when it generates
one, and the `none` strategy accepts any reconstructed key.
A recover there is therefore authorised only by the holders' verified
submissions and the ceremony's own checks (roster, factor, threshold), never
by the key the shares rebuild. Such recovery keys last until encryption is
enabled: once the encryption migration has committed the new root key, it
deletes them (the audit log records `recovery_keys_deleted`). Generate new
ones on the migrated barrier.

## Tenants

A tenant with its own barrier has its own holders: the same commands under
`qrdb tenant barrier-officer`, `barrier-quorum` and `barrier-rekey`, with
`--tenant-id`. `qrdb tenant barrier-init --strategy shamir` sets custody up,
names the tenant with `--id` and takes the holders as `--officers` and
`--custodians`. When several nodes serve the tenant, holders submit to each
node.

```bash
qrdb --ca-file ca.crt --cert-file admin.crt --key-file admin.key \
     tenant barrier-init --id acme --strategy shamir --threshold 2 --shares 3 \
     --officers alice=alice.csr \
     --custodians carol=carol.csr --custodians dave=dave.csr
```

A database with its own Shamir barrier has the same commands under
`qrdb database`, with `--database`.

## Troubleshooting

| Symptom | Meaning |
|---|---|
| `claim` refused: certificate | the connection is not presenting your enrolled certificate |
| `claim` refused: already claimed / expired | claims are once only; ask for a rekey |
| submission refused: already submitted | you are already counted in this round |
| submission refused: share holder authentication failed | the factor's answer is wrong, the policy does not admit the factor, or you are not a holder of the current share set. Use your designated factor, or ask for a rekey to `any-enrolled` |
| submission refused: being revoked | the open rekey round removes you |
| the count of submitted shares started again | a round lasts 15 minutes by default, then its shares are discarded; every holder submits again. An expired rekey must be started again |
| revocation refused | the remaining holders could not meet the current threshold. First complete a rekey that lowers it or adds a holder, then revoke |
