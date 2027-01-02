# Initialization Ceremony — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

The ceremony is the barrier's custody bootstrap and the home of the share
holder engine: it establishes the PINs and the CA, enrols the initial share
holders, has the barrier split its unseal key to them, and holds each sealed
envelope until its holder claims it. It is **not** the admin bootstrap — that
is [../firstboot/](../firstboot/). What share holders are and how the quorum
works is [../shamir-custody/](../shamir-custody/).

## Problem

A fresh system has no CA, no holders, no key and no admin. Getting from
nothing to a running M-of-N custody arrangement is a sequence whose order
matters: holders must exist, with CA-issued identities, before the key is
split; the split must go only to them; and no step may let the person running
the ceremony see a share.

## Shape chosen

A three-state machine, plus one fail-closed state:

```
awaiting_init  --Initialize()-->  enrolling  --every holder claimed-->  operational
```

- **awaiting_init** — freshly deployed; no ceremony performed.
- **enrolling** — M-of-N custody initialized; holders are claiming their
  envelopes.
- **operational** — every initial holder has claimed. In single-admin mode
  (`threshold < 2`) the state goes straight here from `awaiting_init`.
- **restore_failed** — not on the path above. The node could not restore its
  persisted ceremony state at startup, so it reports this state and
  `Initialize` refuses with `ErrRestoreFailed` instead of guessing.

`Initialize`:

1. provisions the SO and User PINs through the `pin.PINBackend` (or verifies
   them, when barrier initialization already established them);
2. issues the server TLS certificate from the ceremony CA (a node with
   operator-supplied TLS and no CA key keeps its own server certificate);
3. with `threshold >= 2`, enrols each named holder (Security Officer or
   custodian, from a CSR) through the same `register` path the holder routes
   use, then asks the barrier to initialize Shamir custody at
   `threshold`-of-`len(holders)` under the requested factor policy. The barrier
   splits its **unseal key** and the ceremony, as the barrier's distributor,
   seals one envelope per holder.

The response carries the CA bundle, its SPKI pin, the TLS certificate and each
holder's CA-issued certificate. It never carries a share, and **nothing but
the unseal key is split**: the User PIN is a PIN, not a Shamir secret.

## PIN handling — never raw bytes

PIN material is owned by a `pin.PINBackend` injected with `WithPINBackend`;
composers wire `pin.SoftwareBackend` over the node's seal store
(`lifecycle.NewSealStorePINBackend`, which also adds the SO PIN lockout), and
hardware deployments inject go-xkms backends through the same option.

- `pin.Provision` sets the SO PIN and then the User PIN (gated by the SO PIN),
  hashed with Argon2id, or PBKDF2 in FIPS mode. The stored hash records its KDF
  and its costs.
- Every SO-PIN check anywhere in the stack goes through the backend, which
  compares hashes in constant time. Nothing compares raw PINs.
- Every SO-PIN-gated operation **fails closed** without a backend
  (`pin.ErrBackendNotConfigured`).
- Receive buffers are wiped before the call returns.

## The holder engine

`pkg/ceremony` owns one share-holder engine, `holderScope`, instantiated for
the system unseal domain, the system recovery domain and every tenant barrier.
Each scope has its own registry (public records behind the barrier), its own
envelope store and its own pending challenges. The engine:

- **enrols** holders: the CA issues a certificate with a CA-assigned identity
  (`CN=<username>`, `OU=[<scope tenant>, <profile>]`, and exactly one URI SAN,
  the holder's tenant SPIFFE ID `spiffe://<tenant>/user/<username>`); the CSR
  contributes only its public key, and a certificate a CA returns that differs
  is refused. Self-enrolment and a second share for the same person
  (same username, certificate key or envelope key) are refused;
- **distributes**: as the barrier's `CeremonyDistributor` it prepares the
  roster and HPKE-seals each share to its holder into a `secure.Secret` with a
  time-to-live;
- **delivers** each envelope once, over a connection presenting the holder's
  certificate, after a signed-nonce challenge;
- **verifies** quorum submissions: as the barrier's `HolderVerifier` it issues
  and checks factor challenges against the roster.

## Share lifecycle

Shares are **never persisted, anywhere**:

1. The barrier generates the domain key and splits it.
2. Each share is HPKE-sealed to its holder's recipient key and held as a
   `secure.Secret` with a timer (24h by default). Storing a new envelope for a
   holder destroys the old one first.
3. The holder claims it — `claim/begin`, sign the share-claim message over the
   nonce ([../shamir-custody/api.md](../shamir-custody/api.md#schemas)),
   `claim/complete` —
   and the held copy is destroyed.
4. An unclaimed envelope is destroyed at its deadline; only a rekey replaces
   it.

If the node restarts before every holder has claimed, the unclaimed envelopes
are gone; the claimed ones, and the key, are unaffected. A rekey by M holders
redistributes.

## The CA seam

```go
type CeremonyCA interface {
    SignCSR(ctx context.Context, csrPEM []byte, opts *SignCSROptions) (*x509.Certificate, error)
    CACertificate(ctx context.Context) (*x509.Certificate, error)
    CABundle() ([]byte, error)
    IssueCertificate(ctx context.Context, req *IssueCertRequest) (*IssuedCert, error)
}
```

`SignCSROptions` carries the **Subject** and **URIs** the ceremony assigns. An
implementation must write those — and nothing from the CSR but its public key —
into the certificate. `ceremony.LocalCA` and `ceremony.ProviderCA` do.
`ProviderCA` signs through a `cakey.Provider`; go-xkms's CA is composed in as a
`cakey.Adapter` behind it.

`IssueCertificate` certifies a public key the caller already holds
(`IssueCertRequest.PublicKey`); no CA generates or returns a leaf private key.
The server TLS leaf is built on this: its key is a `crypto.Signer` the server
chooses — a device-held one composed in with `server.WithServerTLSKey`, or by
default a fresh in-memory P-256 key per transport — and only its public half
reaches the CA.

**The `SignCSR` contract is a MUST, and it is enforced.** The ceremony CA signs
under the node's cluster CA, which the mTLS listener trusts for client logins,
so every certificate it issues is a login claim. Every `CeremonyCA` —
qrdb's `LocalCA` and any CA composed in from outside, such as go-xkms's —
**MUST**:

- sign with `SignCSROptions.RawSubject()` as the certificate's raw Subject:
  `CN=<Username>`, `OU=[<TenantID>, <Profile>]`, one RDN per attribute so the
  tenant stays the first OU. Encoding the same `pkix.Name` through
  `x509.Certificate.Subject` packs the OUs into one sorted DER SET, which can
  put the profile first;
- carry exactly the Subject Alternative Names `SignCSROptions.URIs()` lists —
  the one tenant SPIFFE URI `spiffe://<TenantID>/user/<Username>` — and no DNS,
  IP, email or other URI SAN, and take nothing from the CSR but its public key,
  after checking its proof of possession;
- issue a leaf: not a CA, no certificate-signing key usage, key usage
  exactly `SignCSROptions.KeyUsage`, and extended key usages exactly the set
  `SignCSROptions.ExtKeyUsage` names (order aside, no duplicates).

A CA that does not conform is **refused, fail-closed**: the ceremony re-checks
every certificate a `CeremonyCA` returns and records nothing for it, returning
`*ceremony.CertSubjectError` (Subject, SANs or key differ) or
`*ceremony.IssuedCertCapabilityError` (a CA, certificate signing or another
key usage, or another set of extended key usages).

## Threshold initializers

`ThresholdInitializer` supports hardware-native threshold ceremonies;
implementations are registered through `ThresholdRegistry` and ship in go-xkms.
qrdb ships only `NoopThresholdInitializer`.

## Relationship to firstboot

`CeremonyService.Initialize` is barrier-and-CA custody, plus resolving
and ISSUING the bootstrap admin's certificate — CSR-sign, BYOC, or generate,
whichever the request selected. It is still **NOT** the canonical admin
bootstrap: it has no admin ACCOUNT to bind the certificate to yet, because
that account does not exist until firstboot creates it, possibly later and on
a different cluster node (the result travels through the replicated system
store, not in-process — see [../firstboot/architecture.md](../firstboot/architecture.md)).

| Concern | Package | Function |
|---------|---------|----------|
| Barrier custody (M-of-N split, custodian enrolment, Shamir share lifecycle) | `pkg/ceremony` | `CeremonyService.Initialize` |
| Bootstrap admin certificate ISSUANCE (not binding) | `pkg/ceremony` | `CeremonyService.Initialize` / `CeremonyService.ReissueAdminCredential` |
| System tenant + built-in roles + platform admin user + admin cert BINDING | `pkg/firstboot` | `firstboot.Initialize` |

`qrdb init`, or an SDK `CeremonyInitialize` call, runs the ceremony (PINs, barrier,
TLS certificate, admin cert ISSUED, holder certs, shares). The daemon runs
firstboot (system tenant → built-in roles → admin user → admin cert BOUND).
**Firstboot is idempotent; the ceremony is not**: a second
`CeremonyService.Initialize` is refused with `ErrAlreadyInitialized`. Re-running
`qrdb init` on an already-initialized ceremony repeats only the admin-credential
step, the retry path for a crash between issuance and binding; see
[../firstboot/architecture.md](../firstboot/architecture.md).

## Alternatives rejected

- **Splitting the User PIN as the Shamir secret.** Rejected: it makes a login
  credential into key material and gives the store a second share path. The
  ceremony enrols holders and lets the barrier split its own unseal key through
  the one distributor.
- **Adopting holder certificates or bare public keys.** Enrolling an existing
  certificate or key let the enroller choose the identity. Holders are enrolled
  from a CSR only and the CA assigns the identity.
- **Persisting shares server side.** Rejected: shares are secrets that belong to
  custodians, not the system. A server restart mid-enrolment loses the
  unclaimed envelopes, and a rekey by M holders redistributes. That is
  intentional.
- **Storing raw PIN bytes in the credential store.** Rejected: PIN material is
  owned by a `pin.PINBackend`, hashed with Argon2id or PBKDF2 depending on FIPS
  mode. Raw receive buffers are wiped (`secure.Wipe`) before the bootstrap call
  returns.
- **A single monolithic bootstrap.** Rejected: barrier custody and admin
  identity have different trust models and different failure modes. Splitting
  them is what lets an operator run one without the other.
- **Serving a claimed share twice.** Rejected — `Claim` destroys the enclave and
  retains only the fact that a claim occurred, so a second attempt is refused.

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| Ceremony state machine, holder engine, envelopes, CA seam | `pkg/ceremony` | go-qrdb |
| PIN backend contract and software implementation | `pkg/pin` — see [../auth-factors/](../auth-factors/) | go-qrdb |
| Barrier, roster, quorum | `pkg/seal` — see [../shamir-custody/](../shamir-custody/) | go-qrdb |
| Admin/tenant/role bootstrap | `pkg/firstboot` — see [../firstboot/](../firstboot/) | go-qrdb |
| Hardware factors, threshold initializers | — | **go-xkms**, injected |
| Shamir GF(256) primitive | — | **go-quicraft** |

## Trust boundaries

- **Envelopes live only in `secure.Secret` enclaves**, destroyed on claim or at
  their deadline.
- **What persists is the holder record**: certificate, envelope recipient key,
  factor public material, share index, timestamps. **Never a share.**
- **Certificate identity is CA-assigned.**
- **The claim is a signed-nonce challenge over a connection presenting the
  enrolled certificate.**
- **A holder certificate always authenticates, regardless of
  `auth.mtls_binding_policy`.** The fleet-wide posture (required by default)
  governs ACCOUNT certificate enrolment; a holder is never an account
  (`auth.IsHolderIdentity`), so the posture does not reach it — it
  reaches the `permission.IdentityGated` surface (share claim begin/complete,
  quorum begin/submit) with no roles, and RBAC refuses it every other
  permission. **Registering a NEW holder is not on that surface**: enrolment
  (`seal:officer_register`, `tenant_barrier:officer_register`,
  `databases:officer_register`) is a real, registered RBAC permission on
  every transport, requiring an Admin or Security Officer role grant — a
  holder certificate's empty role set cannot reach it, so a holder can only
  ever complete its own enrolment or claim its own share, never register
  another holder. **Claiming is not the holder's binding either**: a
  holder-shaped certificate for a username never enrolled through officer
  registration authenticates the identical way and is refused when it tries
  to claim, at the roster lookup the claim handler makes (by thumbprint), not
  by auth middleware. See
  [../identity-rbac/architecture.md](../identity-rbac/architecture.md#the-fleet-wide-posture-authmtls_binding_policy).

## What this feature deliberately does not do

- **No admin, tenant or role creation.** That is firstboot.
- **No share recovery.** A lost envelope is replaced by a rekey.
- **No hardware factors or threshold ceremony of its own.**
- **No `qrdb ceremony init` verb.** The root `qrdb init` is the entry point.

## Companion documents

- [api.md](api.md#go-sdk) — the ceremony from the SDK side.
