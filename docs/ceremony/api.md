# Initialization Ceremony — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.Ceremony()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Initialize | `POST /v1/ceremony/initialize` | `CeremonyInitialize` | `ceremony.Initialize` | `qrdb_ceremony_initialize` | `CeremonyInitialize` | `ceremony:initialize` |
| Status | `GET /v1/ceremony/status` | `CeremonyStatus` | `ceremony.Status` | `qrdb_ceremony_status` | `CeremonyStatus` | `ceremony:status` |
| Sign CSR | `POST /v1/ceremony/sign-csr` | `CeremonySignCSR` | `ceremony.SignCSR` | `qrdb_ceremony_sign_csr` | `CeremonySignCSR` | `ceremony:sign_csr` |

Share holders — enrolment after initialization, claims, quorum rounds, rekey
and revocation — are the barrier holder routes in
[../shamir-custody/api.md](../shamir-custody/api.md). The ceremony has no
share-claim route of its own.

## Ceremony states

`CeremonyStatus` returns one of:

| State | Meaning |
|---|---|
| `awaiting_init` | freshly deployed, no ceremony performed |
| `enrolling` | M-of-N custody initialized; holders claiming their envelopes |
| `operational` | every initial holder has claimed, or single-admin mode |
| `restore_failed` | the node could not read its ceremony records at startup; `Initialize` refuses (`ErrRestoreFailed`) until the cause is fixed and the node restarts |

## Schemas

`POST /v1/ceremony/initialize` — `CeremonyInitializeRequest`. The object shows
every field and is not one valid request: the admin inputs exclude each other, so
do `so_csr_pem` and `so_cert_pem`, and `secret` is for `threshold < 2` only.

```json
{
  "so_pin": "…", "user_pin": "…", "credential_seal_strategy": "passphrase",
  "threshold": 3, "policy": "designated",
  "officers": [
    { "username": "alice", "role": "so",        "csr_pem": "-----BEGIN CERTIFICATE REQUEST-----…" },
    {
      "username": "carol", "role": "custodian", "csr_pem": "…",
      "encryption_kem": "DHKEM-X25519/HKDF-SHA-256/AES-256-GCM", "encryption_key": "yJRYgAtmk1A…",
      "factors": [{ "name": "fido2", "params": { "attestation": "…" } }],
      "designated": "fido2"
    }
  ],
  "hostname": "db.example.com", "sans": ["db.example.com"],
  "admin_csr_pem": "…", "admin_cert_pem": "…", "admin_cert_pool_pem": "…",
  "admin_generate": false,
  "so_username": "secofficer", "so_csr_pem": "…", "so_cert_pem": "…", "so_chain_pem": "…",
  "secret": "YmFycmllci1wYXNzcGhyYXNl"
}
```

The SO and User PINs go straight to the configured `pin.PINBackend`; without
one the request is refused. `threshold >= 2` requires `officers` — every
initial share holder, officers and custodians alike, each with its role — and
fails closed with `ErrNoOfficers` without them. The unseal key is split
`threshold`-of-`len(officers)`. The caller may not name itself among them
(`ceremony.ErrSelfEnrolment`). `credential_seal_strategy` names the strategy
credentials are sealed under at rest; `qrdb init` sends its
`--barrier-strategy`.

**Each officer carries the same fields `POST /v1/barrier/officers`
(`OfficerRegisterRequest`, [../shamir-custody/api.md](../shamir-custody/api.md))
does**: `Initialize` is the only place Shamir custody over the system barrier
is established. `encryption_kem`/
`encryption_key` name an optional separate share-envelope recipient key
(HPKE suite, base64 public key); without one the certificate key receives
the envelope. `factors` are additional authentication factors to enrol
(`mtls` is always enrolled, from the issued certificate). `designated`
names the factor fixed at enrolment under the designated factor policy;
`mtls` when empty. `Initialize` registers every officer through the
identical holder-engine call `BarrierOfficerRegister` makes — there is no
second registration path.

**`secret` is `bytes`, base64-encoded on the wire**, like
`BarrierInitializeRequest.secret`: a Go string is immutable and can never be
wiped from memory after use the way a `[]byte` can. It is the system
barrier's passphrase for the single-admin path (`threshold < 2`); omit it for
`--barrier-strategy none` and for M-of-N, where the barrier stays sealed
until officers reconstruct it from their shares. On the MCP tool
`qrdb_ceremony_initialize`, `secret`, `so_pin` and `user_pin` each take one of
two forms, the same convention as the barrier and tenant-barrier tools
([barrier API](../barrier-seal/api.md#secret-arguments-over-mcp)): the plain
`<name>` argument as UTF-8 text, or `<name>_b64` as standard base64 (RFC 4648
§4, padded), which carries any bytes exactly. A call carrying both forms of one
argument is refused, and so is either form sent as anything but a JSON string,
which is never read as an absent PIN or secret. The Go SDK's MCP client always sends `<name>_b64`.

**`credential_seal_strategy` names how credentials are sealed at rest.** It
is optional; the CLI sets it from `qrdb init --barrier-strategy`.

**`admin_csr_pem`, `admin_cert_pem`/`admin_cert_pool_pem`, and
`admin_generate` select the bootstrap admin's credential path**: CSR-sign,
BYOC, or generate — dev/test/evaluation only, not suitable for production.
Exactly one must be set; a request selecting none is refused
(`*ceremony.NoAdminCredentialSelectedError`, 400), and more than one is
refused too (`*ceremony.ConflictingAdminCredentialInputsError`, 400).

**`so_username` names the system tenant's Security Officer**, which first
boot enrols with only the `so` role. It needs exactly one of `so_csr_pem`
(signed by the ceremony CA under the system tenant) and `so_cert_pem` (a
certificate the SO already holds, verified against `admin_cert_pool_pem`, or
the ceremony's own CA bundle when that is empty, through `so_chain_pem`'s
intermediates). The SO's PIN is `so_pin`. The ceremony keeps it only as its
`auth.HashSOPIN` hash, and that hash is what reaches first boot. The SO is
optional as a whole, in both postures; a strict server booted without one
refuses only the SO-exclusive operations (see
[../firstboot/architecture.md](../firstboot/architecture.md#the-system-security-officer)).
A username without a certificate input (or the reverse), both inputs, no
`so_pin`, a CSR that does not parse, or a certificate that does not verify is
refused with `*ceremony.SystemSORejectedError` (400). So is an SO that is the
admin under strict separation, by username or by key; the standard posture
lets the admin be named as the SO, and refuses only another SO that holds the
admin's key.

Response — `CeremonyInitializeResponse`: `spki_pin`, `ca_cert_pem`,
`tls_cert_pem`, `state`, `share_count`, `holders` — each initial holder's
`username`, `role` and CA-issued `cert_pem` (**never a share**: each holder
claims its own envelope) — and the bootstrap admin's credential result:
`admin_cert_pem`, `admin_credential_source` (`"csr"`, `"byoc"` or
`"generated"`), and `admin_key_pem`. `so_cert_pem` is the system SO's signed
or adopted certificate, set when the request named an SO.

On a node with operator-supplied TLS and no CA key, `tls_cert_pem` is the node's
own server certificate, `spki_pin` is that certificate's pin and `ca_cert_pem`
is the configured client CA.

```json
{ "spki_pin": "…", "ca_cert_pem": "…", "state": "operational",
  "admin_cert_pem": "…", "admin_credential_source": "generated",
  "admin_key_pem": "LS0tLS1CRUdJTiBFQyBQUklWQVRFIEtFWS0tLS0tCuKApg==" }
```

**`admin_key_pem` is `bytes`, base64-encoded on the wire**: the PEM text re-encoded as
base64 by the JSON marshaler: decode it to recover the PEM. It is present
**only** when `admin_credential_source` is
`"generated"`. It is returned exactly once; the server retains no copy and
wipes its own in-memory copy once the response has been sent, on every
transport. First boot binds `admin_cert_pem`'s thumbprint to the admin
account once that account exists — see
[../firstboot/api.md](../firstboot/api.md).

`POST /v1/ceremony/sign-csr` — `{ "username", "so_pin", "csr_pem", "role" }`
issues a HOLDER certificate only (`role` is `so` or `custodian`, which
carries no roles) whose identity the CA assigns; the SO PIN is verified by
the PIN backend. A login certificate for a user-facing account (admin,
operator, user, auditor) is a SEPARATE path: the tenant Admin issues it
through the certs CSR-sign or BYOC flow
([../certificate-authority/api.md](../certificate-authority/api.md)), which
requires an authenticated, authorized caller rather than only the SO PIN.
`sign-csr` refuses any other role with `ceremony.ErrInvalidRole`.

## Go SDK

Defined in `sdk/go/transport/client.go`:

```go
type CeremonyClient interface {
    CeremonyInitialize(ctx context.Context, req *CeremonyInitializeRequest) (*CeremonyInitializeResponse, error)
    CeremonyStatus(ctx context.Context) (*CeremonyStatusResponse, error)
    CeremonySignCSR(ctx context.Context, req *SignCSRInitRequest) (*SignCSRInitResponse, error)
}
```

Each method delegates to the method of the same name on `CeremonyServicer`
(`pkg/service/ceremony_service.go`). The request types are in
`sdk/go/transport/ceremony_types.go`:

| Type | Fields |
|---|---|
| `CeremonyInitializeRequest` | `SOPin`, `UserPin` (both `transport.Secret`, a `[]byte`), `Threshold`, `Policy`, `Officers`, `Hostname`, `SANs`, `AdminCSRPEM`, `AdminCertPEM`, `AdminCertPoolPEM`, `AdminGenerate`, `SOUsername`, `SOCSRPEM`, `SOCertPEM`, `SOChainPEM`, `Secret`, `CredentialSealStrategy` |
| `CeremonyOfficerRequest` | `Username`, `Role` (`transport.RoleSecurityOfficer` or `transport.RoleCustodian`), `CSRPEM`, `EncryptionKEM`, `EncryptionKey`, `Factors`, `Designated` |
| `CeremonyInitializeResponse` | `SPKIPin`, `CACertPEM`, `TLSCertPEM`, `State`, `ShareCount`, `Holders` (`[]CeremonyHolderCert{Username, Role, CertPEM}`), `AdminCertPEM`, `AdminKeyPEM`, `AdminCredentialSource`, `SOCertPEM` |
| `CeremonyStatusResponse` | `State`, `SPKIPin` |
| `SignCSRInitRequest` | `Username`, `SOPin`, `CSRPEM`, `Role` |
| `SignCSRInitResponse` | `CertPEM` |

The transport consumes and zeroes `SOPin` and `UserPin` on every
`CeremonyInitialize` call, and `SOPin` on every `CeremonySignCSR` call, success or
failure. Build a new request for each attempt.

Every SDK transport (embedded, REST, gRPC, Unix, QUIC and MCP) implements
`CeremonyClient` with a compile-time interface assertion.

`CeremonyInitialize` must name the bootstrap admin's credential path: exactly
one of `AdminCSRPEM`, `AdminCertPEM` or `AdminGenerate`. A request that selects
none is refused with `*NoAdminCredentialSelectedError`.

## Bootstrap-window routes

| Route | Auth | Purpose |
|---|---|---|
| `GET /v1/config/initialized` | **public** | has this system been initialized? |
| `GET /v1/ca/bootstrap` | **public**, registered only when a bootstrap cert is configured | fetch the CA bootstrap certificate |

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| `threshold >= 2` with no holders | 400 | `INVALID_ARGUMENT` — `ErrNoOfficers` |
| Threshold above the holder count | 400 | `INVALID_ARGUMENT` — `ErrInvalidThreshold` |
| Duplicate holder, self-enrolment, bad CSR or role | per [../shamir-custody/api.md](../shamir-custody/api.md#error-classes) | |
| Wrong SO PIN (sign-csr) | 401 | `UNAUTHENTICATED` |
| SO PIN locked out after repeated wrong PINs | 429 with `Retry-After` | `RESOURCE_EXHAUSTED` |
| No PIN backend | 412 | `FAILED_PRECONDITION` |
| CSR-sign or generate admin path on a node with no CA key (a composer's gRPC registration without `sdk/go/server.WithRegisterCeremonyCA`) | 409 | `FAILED_PRECONDITION` — `*ceremony.AdminCredentialRequiresCAError`, refusal reason `ADMIN_CREDENTIAL_REQUIRES_CA` with metadata `path` (`csr-sign` or `generate`); the SDK rebuilds the typed error on every transport |
| System SO given in part, with both inputs, matching the admin (by username or key under strict; by key alone, for an SO other than the admin, under standard), without `so_pin`, or with a bad CSR or certificate | 400 | `INVALID_ARGUMENT` — `*ceremony.SystemSORejectedError` |
| Ceremony already performed | 409 | `FAILED_PRECONDITION` — `ErrAlreadyInitialized`; on a node that serves the admin-credential retry, `*service.AdminAlreadyBoundError` once the admin's certificate is bound |
| Missing permission | 403 | `PERMISSION_DENIED` |

## Versioning

Ceremony REST paths are under `/v1/`; none is deprecated. The CLI entry point
is the root `qrdb init`; there is no `qrdb ceremony init` verb.
