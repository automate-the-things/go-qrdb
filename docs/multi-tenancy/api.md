# Multi-Tenancy — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Two gRPC services: tenant lifecycle and governance on
`qrdb.v1.QRDBService`, and the per-tenant barrier on the dedicated
`qrdb.v1.TenantBarrierService`. The Unix socket transport serves the same gRPC
wire over a UDS.

## Capability matrix — tenant lifecycle and governance

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.Tenants()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create | `POST /v1/tenants` | `TenantCreate` | `tenant.Create` | `qrdb_tenant_create` | `CreateTenant` | `tenants:create` (platform operator) |
| Get | `GET /v1/tenants/{id}` | `TenantGet` | `tenant.Get` | `qrdb_tenant_get` | `GetTenant` | `tenants:read` |
| List | `GET /v1/tenants/list` | `TenantList` | `tenant.List` | `qrdb_tenant_list` | `ListTenants` | `tenants:list`; the full list needs `tenants:list:cross`; optional `status` filter, see [Status](#status) |
| Update | `PUT /v1/tenants/{id}` | `TenantUpdate` | `tenant.Update` | `qrdb_tenant_update` | `UpdateTenant` | `tenants:update`; an isolation change also needs `tenants:set_isolation`, a status change `tenants:set_status` (platform operator) |
| Delete | `DELETE /v1/tenants/{id}` | `TenantDelete` | `tenant.Delete` | `qrdb_tenant_delete` | `DeleteTenant` | `tenants:delete` |
| Update quotas | `POST /v1/tenants/{id}/quotas` | `TenantUpdateQuotas` | `tenant.UpdateQuotas` | `qrdb_tenant_update_quotas` | `UpdateTenantQuotas` | `tenants:set_quotas` (platform operator) |
| Update entitlements | `PATCH /v1/tenants/{id}/entitlements` | `TenantUpdateEntitlements` | `tenant.UpdateEntitlements` | `qrdb_tenant_update_entitlements` | `UpdateTenantEntitlements` | `tenants:set_entitlements` (platform operator) |
| Get enrollment settings | `GET /v1/tenants/{id}/enrollment` | `TenantGetEnrollment` | `tenant.GetEnrollment` | `qrdb_tenant_get_enrollment` | `GetTenantEnrollment` | `tenants:read`; another tenant needs `tenants:read:cross`, see [Enrollment settings](#enrollment-settings) |
| Set enrollment settings | `PUT /v1/tenants/{id}/enrollment` | `TenantSetEnrollment` | `tenant.SetEnrollment` | `qrdb_tenant_set_enrollment` | `SetTenantEnrollment` | `tenants:set_enrollment`; another tenant needs `tenants:set_enrollment:cross` |
| List deleted (retired ids) | `GET /v1/tenants/deleted/list` | `TenantListDeleted` | `tenant.ListDeleted` | `qrdb_tenant_list_deleted` | `ListDeletedTenants` | `tenants:list_deleted` |
| Set placement policy | `PUT /v1/tenants/{id}/placement-policy` | `SetTenantPlacementPolicy` | `tenant.SetPlacementPolicy` | `qrdb_tenant_set_placement_policy` | `SetTenantPlacementPolicy` | `tenants:update`; the policy is signed by the tenant's own key |
| Get placement policy | `GET /v1/tenants/{id}/placement-policy` | `GetTenantPlacementPolicy` | `tenant.GetPlacementPolicy` | `qrdb_tenant_get_placement_policy` | `GetTenantPlacementPolicy` | `tenants:read` |
| Set or get self-service registration | see [../identity-rbac/api.md](../identity-rbac/api.md#capability-matrix--self-registration) | `TenantSetRegistration`, `TenantGetRegistration` | `tenant.SetRegistration`, `tenant.GetRegistration` | `qrdb_tenant_set_registration`, `qrdb_tenant_get_registration` | see the same page | `tenants:set_registration`, `tenants:read` |
| Reconcile deleted (this node) | `POST /v1/tenants/deleted/reconcile` | `TenantReconcileDeleted` | `tenant.ReconcileDeleted` | `qrdb_tenant_reconcile_deleted` | `ReconcileDeletedTenants` | `tenants:reconcile_deleted` |

List deleted and Reconcile deleted carry **cross-scope** permissions, effective only
for an identity in the system tenant, because a retirement names ids across
every tenant and the reconcile acts on a node's disk across every tenant.

Provisioning-governance permissions checked in addition where relevant:
`tenants:set_isolation`, `databases:create_raft`, `databases:create_volume`.


## Who may call what

The tenant a request NAMES is not the tenant it runs in, so every network
transport (REST, gRPC, the Unix socket, QUIC, MCP) makes a second decision
after its per-route permission check. The built-in Admin role holds
`tenants:read`, `tenants:update`, `tenants:delete` and `tenants:list` in every
tenant, and these rules are what keep a tenant's Admin inside its own tenant.

- **A tenant's plan is set by the platform operator only.** Creating a tenant
  and setting its quotas, its entitlements or its isolation tier need
  `tenants:create`, `tenants:set_quotas`, `tenants:set_entitlements` and
  `tenants:set_isolation`. All four are **cross-scope**: only an identity in the
  `system` tenant can exercise them, whichever tenant the request names. The
  built-in Admin role carries them in every tenant, as it carries its other
  cross-scope grants, so only Admin in the `system` tenant can use them. A
  tenant's Admin cannot raise its own quotas, grant itself entitlements, change
  its own isolation tier, or create tenants. A tenant-local caller is refused
  with `*rbac.PermissionDeniedError` (403 / `PERMISSION_DENIED`), on every
  transport including the embedded one.
- **Get, update and delete are authorized against the tenant they name.** A
  tenant's Admin may read, rename and delete its own tenant and no other; the
  platform operator may act on any tenant. Deleting its own tenant is
  deliberately within a tenant Admin's reach:
  `tenants:delete` stays self-scoped.
- **Update carries only what a tenant may edit on itself.** `tenants:update`
  covers the display name, the description and the metadata. A request that carries `isolation_type` needs
  `tenants:set_isolation` as well, and is refused whole without it. The check
  is on the field's presence, not on whether it changes anything: a request
  naming the tenant's CURRENT isolation type still needs
  `tenants:set_isolation`, and is then a no-op for the isolation type -- it
  moves no data and consults no data probe (see below).
- **Changing the isolation type requires an empty tenant, on every
  transport.** The tenant service refuses the change with 409 /
  `FAILED_PRECONDITION` (`ErrTenantHasData`) while the tenant holds any data,
  relational tables included. When the node cannot verify that the tenant is
  empty -- the data plane is unreachable, or no data probe is wired -- the
  change is refused with 503 / `UNAVAILABLE` rather than risk orphaning data.
- **List is narrowed, not refused.** A caller holding `tenants:list:cross`
  (the platform operator) gets every tenant. Anyone else gets only its own
  tenant, because the full list carries every tenant's configuration.
- **A tenant id that cannot name a tenant is refused before anything else.**
  An id containing `/`, `\` or a byte below 0x20, or the relative segments `.` and
  `..`, is a 400 / `INVALID_ARGUMENT`, on create and on every by-id operation.
  On REST a `/` in the URL is a path separator, so a by-id route never sees
  one; it reaches a tenant id only through the create body.
- **The barrier bootstrap windows do not override the rate limiter.** The
  trust-on-first-init and sealed-window fallbacks admit a tenant's own identity
  when RBAC cannot, but a refusal from a rate-limit policy (for example on
  `tenant_barrier:unseal`) is final: 429 / `RESOURCE_EXHAUSTED`.

The embedded transport (`Client.Tenants()`) applies the same decisions through
the same middleware. A node run with authentication disabled applies none of
them, on any transport.

## Enrollment settings

A tenant's enrollment settings hold two settings, each at its default until
the tenant sets it:

| Setting | Default | Meaning |
|---|---|---|
| `ek_required` | `true` | whether device enrollment needs a TPM endorsement key (EK) |
| `endorsement_enabled` | `false` | whether an administrator's endorsement may enroll a device (ACME challenge `endorse-01`) |

qrdb stores the settings, audits each change and answers them; the layer that
enrolls devices reads them and enforces them.

```
PUT /v1/tenants/acme/enrollment
{"ek_required": false}

200
{"tenant_id": "acme", "ek_required": false, "ek_required_set": true,
 "endorsement_enabled": false, "endorsement_enabled_set": false,
 "updated_at": "2026-12-28T09:30:00Z", "updated_by": "admin"}
```

- **A set names only the settings it changes**, one or both, and leaves the
  other as it is. It answers the settings as
  stored, as a get does. A set that names none is refused
  (`enrollpolicy.ErrNoSetting`, 400 / `INVALID_ARGUMENT`). On REST and MCP a
  setting given as `null` refuses the whole set; the protobuf requests of the
  other transports have no null.
- **`ek_required_set` and `endorsement_enabled_set` tell a stored value from
  the default.** `updated_at` and `updated_by` are of the last change to either
  setting, and absent while nothing is stored.
- **Another tenant's settings are reached as its users and roles are.** Beside
  the permission, the target's effective isolation policy must be
  `operator-access`; the settings of a strict tenant are neither read nor set
  from outside it (`*middleware.CrossTenantIsolationError`, 403 /
  `PERMISSION_DENIED`). A read of another tenant's settings is audited.
- **Setters running at once do not overwrite each other unseen.** Each change
  commits only over the record it was decided on and is decided again when that
  record moved. A set that keeps losing is refused, and changes nothing, with
  `*enrollpolicy.EnrollmentContendedError`: 409 on REST, `ABORTED` on every
  other transport. Send it again.
- **Each change is audited** as `tenant.enrollment.set`, one record for each
  setting the set names, with the value it replaced. A change the audit trail
  cannot record is refused, and so is a set that names `endorsement_enabled` on
  a node that has no audit logger (`*audit.GateError`): nothing is stored.
- **In a cluster, `endorsement_enabled` is set only once every member supports
  it.** Until then a set that names it is refused whole and changes nothing
  (`*feature.NotActiveError` for `enrollment-endorsement`, 503 /
  `UNAVAILABLE`); send it again when the capability report lists
  `enrollment-endorsement` in `activeFeatures`. A get, and a set of
  `ek_required` alone, do not wait.
- **The Go SDK sends both settings in one request only to a server that lists
  the feature.** Every remote transport reads the capability report first, which
  needs `admin:capabilities`. When the report does not list
  `enrollment-endorsement`, or the caller may not read it, the call returns
  `*transport.CapabilityUnsupportedError` and nothing is sent. A request that
  names one setting reads no report.
- **The record lives in the tenant's home store**, beside its users and roles.
  Of a tenant with its own home group, no other store holds a copy.

## Capability matrix — per-tenant barrier

Served by `qrdb.v1.TenantBarrierService`.

| Capability | REST | gRPC / Unix (`TenantBarrierService/`) | QUIC | MCP tool | `scp` permission |
|---|---|---|---|---|---|
| Init begin (nonce) | `POST /v1/tenants/{id}/barrier/init/begin` | `InitBegin` | `tenant.BarrierInitBegin` | `qrdb_tenant_barrier_init_begin` | **identity-gated** |
| Init complete | `POST /v1/tenants/{id}/barrier/init/complete` | `InitComplete` | `tenant.BarrierInitComplete` | `qrdb_tenant_barrier_init_complete` | **identity-gated** |
| Signed init begin (statement to sign) | `POST /v1/tenants/{id}/barrier/signed-init/begin` | `SignedInitBegin` | `tenant.BarrierSignedInitBegin` | `qrdb_tenant_barrier_signed_init_begin` | **identity-gated** |
| Signed init complete (detached signature) | `POST /v1/tenants/{id}/barrier/signed-init/complete` | `SignedInitComplete` | `tenant.BarrierSignedInitComplete` | `qrdb_tenant_barrier_signed_init_complete` | **identity-gated** |
| Status | `GET /v1/tenants/{id}/barrier/status` | `Status` | `tenant.BarrierStatus` | `qrdb_tenant_barrier_status` | **identity-gated** |
| Unseal | `POST /v1/tenants/{id}/barrier/unseal` | `Unseal` | `tenant.BarrierUnseal` | `qrdb_tenant_barrier_unseal` | **identity-gated** |
| Seal | `POST /v1/tenants/{id}/barrier/seal` | `Seal` | `tenant.BarrierSeal` | `qrdb_tenant_barrier_seal` | `tenant_barrier:seal` |
| Officer register | `POST /v1/tenants/{id}/barrier/officers` | `OfficerRegister` | `tenant.BarrierOfficerRegister` | `qrdb_tenant_barrier_officer_register` | `tenant_barrier:officer_register` |
| Officer list | `GET /v1/tenants/{id}/barrier/officers` | `OfficerList` | `tenant.BarrierOfficerList` | `qrdb_tenant_barrier_officer_list` | `tenant_barrier:officer_list` |
| Share claim begin | `POST /v1/tenants/{id}/barrier/officers/{username}/claim/begin` | `ShareClaimBegin` | `tenant.BarrierShareClaimBegin` | `qrdb_tenant_barrier_share_claim_begin` | **identity-gated** |
| Share claim complete | `POST /v1/tenants/{id}/barrier/officers/{username}/claim/complete` | `ShareClaimComplete` | `tenant.BarrierShareClaimComplete` | `qrdb_tenant_barrier_share_claim_complete` | **identity-gated** |

Share-holder quorum rounds, rekey and revocation are listed in
[../shamir-custody/api.md](../shamir-custody/api.md#capability-matrix--tenant-barrier-share-holders).
A Shamir tenant barrier is unsealed and sealed only through its holder quorum.

### Init's inline Shamir officer roster

`TenantBarrierInitRequest` (the init-complete request) carries an optional `officers` field (the same
`username`/`role`/`csr_pem`/`encryption_kem`/`encryption_key`/`factors`/
`designated` shape as `OfficerRegister`) and a `policy` field (factor
policy, `""` = `designated`). Supplying `officers` on the Shamir strategy
validates the whole roster as one pure batch — before any of them is
registered — then registers every entry atomically with initialization
through the same holder engine `OfficerRegister` uses, rolling back every
officer already registered on any later failure (a registration conflict,
or the barrier's own key split). The response's `holders` field then
carries each officer's issued certificate, in roster order. Supplying
`officers` on any strategy but Shamir is refused (not silently discarded);
an empty/absent `officers` is the pre-enrolled-holders path (every holder
already registered standalone via `OfficerRegister`).

`officers`/`holders` are wired on every transport: REST, gRPC, QUIC, MCP,
Unix and the embedded transport. gRPC and Unix carry `officers` as
`repeated CeremonyOfficer` (the same message `qrdb init`'s own inline
roster uses for the system barrier) and `holders` as `repeated
CeremonyHolderCert`.

**Identity-gated** means the caller's own authenticated identity authorizes the
call — a tenant acts on its own barrier, and a share holder authorizes itself
with its certificate or factor proof. Seal and the officer register and list
carry named permissions because they are administrative acts on the tenant.

These endpoints apply only to tenants with a **dedicated** isolation type. A
tenant on the shared system barrier has no barrier of its own.

### Go client methods and messages

Every transport implements the same Go methods on `transport.TenantClient`:

| Method | Purpose |
|--------|---------|
| `TenantBarrierInit(ctx, *TenantBarrierInitRequest) (*TenantBarrierInitResponse, error)` | Initialize a per-tenant barrier. Share-free response: `{Threshold, TotalShares, ShareCount}` for shamir. |
| `TenantBarrierSignedInitBegin(ctx, *TenantBarrierSignedInitBeginRequest) (*TenantBarrierSignedInitBeginResponse, error)` | Return the init statement and a single-use reference, for a first admin whose key signs away from the connection. |
| `TenantBarrierSignedInitComplete(ctx, *TenantBarrierSignedInitCompleteRequest) (*TenantBarrierInitResponse, error)` | Redeem the statement with the detached signature and initialize the barrier. |
| `TenantBarrierUnseal(ctx, *TenantBarrierUnsealRequest) error` | Unseal with the barrier credential (`Key`); refused for Shamir. |
| `TenantBarrierSeal(ctx, *TenantBarrierSealRequest) error` | Seal a previously-initialized barrier (`none`/`passphrase`; Shamir seals through the holder quorum). |
| `TenantBarrierStatus(ctx, *TenantBarrierStatusRequest) (*TenantBarrierStatusResponse, error)` | Report `Sealed`, `Initialized`, `Strategy`, `HardwareBacked`, the Shamir parameters, the cluster seal state, this node's key fingerprint and the replica nodes. |
| `TenantBarrierOfficerRegister(ctx, *TenantOfficerRegisterRequest) (*OfficerRegisterResponse, error)` | Enrol a tenant share holder (CSR → CA-issued certificate). |
| `TenantBarrierOfficerList(ctx, tenantID) ([]*OfficerStatus, error)` | List tenant holders and their claim state (never share bytes). |
| `TenantBarrierShareClaimBegin(ctx, *TenantShareClaimBeginRequest) (*ShareClaimBeginResponse, error)` | Issue the holder's claim nonce. |
| `TenantBarrierShareClaimComplete(ctx, *TenantShareClaimCompleteRequest) (*ShareClaimCompleteResponse, error)` | Verify the nonce signature; deliver the sealed envelope once. |
| `TenantBarrierQuorumBegin(ctx, *TenantQuorumBeginRequest) (*QuorumChallenge, error)` | Issue a holder's factor challenge. |
| `TenantBarrierQuorumSubmit(ctx, *TenantQuorumSubmitRequest) (*QuorumOutcome, error)` | Submit a holder's share to the open round. The share that completes an unseal quorum leaves the barrier usable and runs the tenant service's barrier-ready hook, as `TenantBarrierUnseal` does. |
| `TenantBarrierRekeyStart(ctx, *TenantRekeyStartRequest) (*QuorumRound, error)` | Open a quorum-gated rekey round. |
| `TenantBarrierOfficerRevoke(ctx, *TenantOfficerRevokeRequest) (*QuorumRound, error)` | Revoke a holder through a quorum-gated rekey. |

`TenantBarrierInitRequest` carries an optional `strategy` field (empty = passphrase default):

```go
type TenantBarrierInitRequest struct {
    TenantID   string // required
    Passphrase []byte // required for "passphrase" strategy; base64 on the REST wire
    Threshold  int    // Shamir threshold
    Shares     int    // Shamir shares
    Strategy   string // seal strategy ID; empty = "passphrase"
    Officers   []OfficerRegisterRequest // inline Shamir roster
    Policy     string                   // factor policy for Officers
    Signer     crypto.Signer            // first admin's key; never serialized
}
```

`Signer` is the first admin's key; see [Barrier init proof of possession](#barrier-init-proof-of-possession).
The embedded transport is in process and does not use it.

`TenantBarrierStatusResponse` shape:

```go
type TenantBarrierStatusResponse struct {
    TenantID        string
    Sealed          bool
    Initialized     bool
    Strategy        string // active StrategyID:
                           //   qrdb-owned:    "passphrase" | "shamir" | "none"
                           //   xkms-injected: "tpm2" | "pkcs11" | "aws-kms" | ...
    HardwareBacked  bool
    ShamirThreshold int                 // zero unless Shamir
    ShamirTotal     int                 // zero unless Shamir
    ClusterSeal     *ClusterSeal        // the barrier's cluster seal state
    KeyFingerprint  string              // the answering node's own key; empty while sealed
    Nodes           []TenantBarrierNode // replica nodes; empty on a standalone node
    KeyProvider     *TenantBarrierKeyProvider // last key-provider release attempt; nil without a provider or before one was asked
}
```

## Scoping — how the tenant is determined

**The tenant comes from the authenticated mTLS identity (certificate OU), never
from a request field, header or metadata value.** The database is selected
separately by `X-QRDB-Database` or its per-transport equivalent. Detail:
[architecture.md](architecture.md#scoping).

## Schemas

`POST /v1/tenants` creates a tenant **with its first admin**, or not at all:

```json
{ "id": "acme", "name": "Acme Corp",
  "isolation_type": "volume",
  "barrier_auto_unseal": false,
  "admin_username": "alice",
  "admin_csr_pem": "<PEM CERTIFICATE REQUEST>" }
```

`isolation_type`: `prefix` (default) · `barrier` · `volume` · `raft`.
`barrier_auto_unseal` selects **system-managed** auto-unseal over the secure
self-managed default and is **entitlement-gated**; under SPEC row `system-barrier-tenant-keys` (planned)
it also needs `tenant.allow_system_barrier_keys` in the node's configuration, and
without that key a grant of `allow_system_managed_barrier` and a
`system_barrier_quota` other than `0`, `-1` included, are refused; `0` clears a
quota on every node. `volume_pool` (optional)
names the volume pool a `volume` or `raft` tenant is placed on; empty uses the
tenant's default pool, the first of its allowed pools. A tenant's location is a
volume pool resolved on each node; no request or response names a directory.
`placement_policy` (optional) carries the tenant's first signed placement
policy; see [serving-set placement](../serving-set-placement/api.md#with-a-tenants-create).

The first admin:

| Field | Meaning |
|---|---|
| `admin_username` | required; the admin's account name |
| `admin_csr_pem` | the admin's certificate signing request: a `prefix` tenant's own CA signs it; for a `barrier`, `volume` or `raft` tenant the cluster CA signs it. A node with no cluster CA (bring-your-own TLS) signs a system-managed tenant's with the tenant's CA and refuses a self-managed one's; send `admin_cert_pem` instead |
| `admin_cert_pem` | the admin's own certificate, leaf first; must chain to `trust_anchors_pem` |
| `admin_chain_pem` | optional intermediates for `admin_cert_pem` |
| `trust_anchors_pem` | CA certificates registered as the tenant's trust anchors in the same call; required with `admin_cert_pem` |

Exactly one of `admin_csr_pem` and `admin_cert_pem`. Only the CSR's key is
used. A bring-your-own certificate must chain to one of `trust_anchors_pem`
for client authentication, its CN must be `admin_username`, and it must name
the new tenant.

The optional security officer (SO), given whole or not at all:

| Field | Meaning |
|---|---|
| `so_username` | the SO's account name; under strict separation of duties, must differ from `admin_username` |
| `so_csr_pem` | the SO's certificate signing request, signed as `admin_csr_pem` is |
| `so_cert_pem` | the SO's own certificate, leaf first; must chain to `trust_anchors_pem` |
| `so_chain_pem` | optional intermediates for `so_cert_pem` |
| `so_pin` | the SO's PIN, the second factor the SO gate asks for; the SDK sends it only over TLS |

A request carrying `so_pin` is a secret carrier in the Go SDK, as the barrier's
secrets are: over a connection that is not TLS (plaintext gRPC, a Unix
socket without TLS, an `http://` REST or MCP address) the SDK refuses it with
`SOPINRequiresTLSError` before anything is sent, and on REST and MCP a redirect
to `http://` or to another host is refused before the PIN is resent. A request
without `so_pin` is sent on any transport.

With an SO, `so_username`, `so_pin` and exactly one of `so_csr_pem` and
`so_cert_pem` are required; a partial set or both a CSR and a certificate is
`400` (`InvalidArgument` on gRPC), and nothing is written. Under strict
separation of duties (`auth.separation_of_duties`, forced on in FIPS 140-3
mode) an SO matching the admin by username or by key (SPKI) is `400` too.
Outside it an SO matching the admin by both is the admin, whose account is
granted `so` beside `admin`; one matching by only one of the two is `400`. A
distinct SO is enrolled with the tenant's `so` role alone; its PIN is committed as the create's last step, and is never
answered.

Response `201` — the tenant's fields, plus the admin. **There is never a
private key:**

```json
{ "id": "acme", "name": "Acme Corp", "isolation_type": "volume", "...": "...",
  "admin": { "user_id": 42, "username": "alice", "cert_pem": "<PEM>",
             "serial": "3f2a9c…", "thumbprint": "<SPKI SHA-256>" } }
```

`serial` is omitted for a bring-your-own certificate. On gRPC, QUIC and MCP the
same response is `{ "tenant": {…}, "admin": {…} }` (`TenantCreateResponse`),
with the same admin fields. With an SO the response also carries `"so": {…}`,
the SO's credential in the admin's shape.

For a `barrier`, `volume` or `raft` tenant the admin's account cannot be written
yet — it lives behind the tenant's own barrier — so `user_id` is omitted and
`"awaits_barrier_init": true` is set. The certificate is recorded as the
tenant's pending admin; the barrier's trust-on-first-init window then admits
**only** that certificate, presented as that username, and the account is
created, granted the tenant's Admin role and bound to it as soon as the barrier
is usable (on init, on every unseal, and on every status read that finds it
unsealed, until it succeeds).

The SO of such a tenant is recorded the same way (`awaits_barrier_init` on its
credential) and its account is created, granted the `so` role, right after the
admin's.

A system-managed (`barrier_auto_unseal`) tenant's barrier is usable at
creation, so its response omits both `user_id` and `awaits_barrier_init`: the
account is completed right **after** the response, not inside the request.
That step writes through the tenant's own shard and can take longer than the
request's deadline; it runs on its own bound (each attempt cut off at 10s,
retried with backoff for up to 2 minutes), and a step that still fails leaves
the pending record for the next unseal or status read to finish. Until the
account exists, a request made with the admin's certificate is refused — 401
(`CertBindingRequiredError`) under the default `mtls_binding_policy: required`,
403 otherwise — so a client that calls straight after the create retries that
refusal for a few seconds.

**The response is the record the create committed.** The create does not read
the tenant back after committing it, so a slow read cannot turn a committed
create into an error.

**The answering node already trusts the returned certificate.** A CSR-issued
admin certificate is signed by the tenant's new login CA. Before answering, the
create rebuilds the answering node's client-certificate trust, so the next TLS
handshake on that node admits the certificate. Other nodes pick up the new CA
within their 2-second rebuild interval. If the rebuild fails, the failure is
logged and the create still answers; the next periodic rebuild admits the
certificate.

**One unit.** Every input that can be refused — the anchors, the CSR, the
certificate's chain and identity — is judged before anything is written, so a
refusal leaves no tenant and the id stays usable. A failure after the first
write undoes every write in reverse order; any undo step that itself failed is
listed in the error (`ProvisioningUndoneError`) for an operator to finish.

**An undone id can be created again** once every node has cleaned up what the
undone create left. Until then a create of it is refused with
`*tenant.TenantUndoPendingError` (503 / `UNAVAILABLE`), which names the nodes
still pending and carries a 5-second retry delay. While a member's release
predates the `tenant-undo` cluster feature, an undo retires the id as a
deletion does. See
[architecture.md](architecture.md#feature-gate-and-upgrade).

**Deadline.** Running out of time is such a failure, so the deadline is sized
for the whole sequence of Raft writes -- the tenant record, its pool
reservation and barrier, then roles, the admin's account and its certificate
binding -- not for one read. The server bounds onboarding itself, the same on
every transport: 60 seconds (`service.DefaultTenantOnboardingTimeout`), or the
caller's own deadline when that is sooner. REST's other tenant endpoints use
5 seconds. A caller that cancels or disconnects still cancels the creation,
and the undo then runs on its own 30-second budget. An onboarding the deadline
cuts short answers 504 / `DEADLINE_EXCEEDED`; the undone id
can be retried as above.

### Description and metadata

A tenant carries two free-form descriptive fields, returned on every read
(`TenantInfo` / `TenantResponse`) and set only by **Update**, a patch. Neither
field affects isolation, quotas or authorization; qrdb stores them and returns
them.

| Field | Patch semantics | Limits |
|---|---|---|
| `description` | absent: unchanged · present: replaces · `""`: clears | at most 1024 bytes of UTF-8 |
| `metadata` | absent: unchanged · present: **replaces the whole map** · empty map: clears | at most 64 entries; keys 1-63 bytes matching `[a-z0-9]([a-z0-9._-]*[a-z0-9])?`; values at most 256 bytes of UTF-8 |

On each transport:

| Transport | `description` | `metadata` |
|---|---|---|
| REST `PUT /v1/tenants/{id}` | `"description"`; omitted or `null` is unchanged | `"metadata": {…}`; omitted or `null` is unchanged, `{}` clears |
| gRPC / Unix `TenantUpdate`, QUIC `tenant.Update` | `optional string description` | `TenantMetadata metadata` (`map<string,string> entries`); an unset message is unchanged, a set empty message clears |
| MCP `qrdb_tenant_update` | `description` string | `metadata` as a JSON object string; `clear_metadata: true` clears when `metadata` is absent |
| Go SDK `UpdateTenantRequest`, every SDK transport (embedded included) | `Description *string`: nil unchanged, `""` clears | `Metadata map[string]string`: nil unchanged, non-nil empty clears |

```json
PUT /v1/tenants/acme
{ "description": "Acme production",
  "metadata": { "env": "prod", "team": "storage" } }
```

A value over a limit is refused before anything is written —
`*tenant.TenantFieldError` naming the field, 400 / `INVALID_ARGUMENT` — so a
refused update changes none of the tenant's fields.

Quotas — `-1` unlimited, `0` system default:

```json
{ "max_databases": 20, "max_raft_groups": 5,
  "max_replicas_per_group": 3, "max_total_replicas": 9,
  "max_storage_bytes": 107374182400, "max_database_size_bytes": 10737418240,
  "max_dedicated_wal_groups": 2, "max_sqlite_databases": 10,
  "system_barrier_quota": 0 }
```

The request replaces the whole quota set: an omitted field is `0`. For
`max_sqlite_databases`, `0` is unlimited.

Entitlements:

```json
{ "allowed_isolation_modes": ["prefix","volume","raft"],
  "allow_dedicated_raft": true, "allow_volume_storage": true,
  "allow_system_managed_barrier": false,
  "allow_dedicated_wal": false, "allow_sqlite_vfs": false,
  "allowed_volume_pools": ["pool-a"],
  "allowed_barrier_modes": ["passphrase","shamir"] }
```

The request replaces every entitlement: an omitted field is `false` or empty.
`allowed_barrier_modes` empty means built-in software defaults with **hardware
fail-closed**. `allowed_volume_pools` empty entitles no pool.

Tenant barrier init takes `strategy` (`none`/`passphrase`/`shamir`/a registered
hardware id; empty means `passphrase`), `passphrase`, and `threshold`/`shares`
for shamir. **Share material is never returned** — officers claim individually.

`passphrase` is a **byte string** — base64 in REST JSON, `bytes` in protobuf,
`[]byte` in the Go SDK — matching the `key` field the unseal endpoint already
uses. A Go string cannot be zeroized, so a credential is never one: the caller
may wipe the slice it supplied as soon as the call returns, and the daemon
wipes the slice its decoder produced before the handler returns. See
[../barrier-seal/api.md](../barrier-seal/api.md#the-barrier-credential-is-bytes-and-therefore-base64-in-rest-json).

### Status

Every tenant read returns `status`: `active`, `suspended` or `disabled`. A
tenant is created `active`. The update request's optional `status` moves it;
absent leaves it unchanged. Any status may move to any other except
`disabled` → `suspended`; a disabled tenant is reactivated first.

| Transport | Field |
|---|---|
| REST `PUT /v1/tenants/{id}` | `"status"`; omitted or `null` is unchanged |
| gRPC / Unix `TenantUpdate`, QUIC `tenant.Update` | `optional string status`; `TenantResponse.status` |
| MCP `qrdb_tenant_update` | `status` string |
| Go SDK `transport.UpdateTenantRequest` | `Status *TenantStatus`: nil unchanged; `TenantInfo.Status` |
| CLI | `qrdb tenant update <id> --status suspended`; `tenant get` / `list` show it |

The list takes an optional `status` filter. Empty or absent lists every tenant
the caller may see. `active`, `suspended` or `disabled` keeps only the tenants
stored with exactly that status; a legacy tenant with no stored status matches
only the unfiltered list. Any other value, `deleted` included, is refused with
400 / `INVALID_ARGUMENT` (`*InvalidStatusError` listing the allowed values):
a deleted tenant is a retired-id record, listed by List deleted, not a status.
The filter applies after the `tenants:list:cross` narrowing, so it never
widens what a caller sees.

A server older than the filter drops it and answers every tenant. The Go SDK's
network transports (REST, gRPC, Unix, QUIC, MCP) and so the CLI check the answer
(`transport.EnforceStatusFilter`): when a status was asked for and any returned
tenant's status differs from it, a tenant with no stored status included, the
answer is refused with no tenants and a `*transport.CapabilityUnsupportedError`
(`transport: unsupported capability: server ignored the tenant list status
filter "<status>": it answered tenant "<id>" with status "<got>"; upgrade the
server`); the CLI exits non-zero rather than print an unfiltered list. An
unfiltered request, or an answer whose every tenant matches, passes unchanged.
The embedded transport is the same build as its server and is not checked.

| Transport | List filter |
|---|---|
| REST `GET /v1/tenants/list` | `?status=suspended` |
| gRPC / Unix `TenantList`, QUIC `tenant.List` | `TenantListRequest.status` |
| MCP `qrdb_tenant_list` | optional `status` string |
| Go SDK `TenantClient.ListTenants(ctx, req)` | `*transport.ListTenantsRequest{Status}`; nil lists all |
| CLI | `qrdb tenant list --status suspended` |

A status change needs `tenants:set_status`, which is cross-scope: only a
system-tenant Admin holds it, so a tenant's own Admin cannot suspend or
reactivate its tenant. While a tenant is not active the auth chain refuses
every principal of it on every transport and credential — a token issued
before the change included — with 403 / `PERMISSION_DENIED`. Reactivating it
restores access on the next request. Principals of other tenants and the
system administrator's calls on the tenant are unaffected.

Every status change is audited as `tenant.status_change`, keyed by the
affected tenant and carrying the caller and the `from` and `to` status. A
`permitted` record is written before the change is stored and a `success` or
`failure` record once it is. Under the default `fail-closed`
`auth.audit_failure_policy` a change whose record cannot be written is
refused and nothing is stored. An update that leaves the status as it was
records nothing.

```json
PUT /v1/tenants/acme
{ "status": "suspended" }
```

## Delete semantics

`DELETE /v1/tenants/{id}` (and its peers on every transport) is **permanent in
both directions**: it reclaims the tenant's data AND retires the id.

- It **refuses a reserved id** — `system`, `default`, `custodian`, `security-officer`, anything starting with
  `_`, anything containing `:` — with 400, before it reads anything. The
  platform's own tenant is not deletable through the API, and no flag makes it
  so.
- It **refuses while the tenant still owns databases**, naming them. Drop them
  first.
- It **records the id as deleted** and removes the tenant's metadata. A later
  `POST /v1/tenants` with the same id is refused with 409, permanently. There
  is no release, no retention window and no force flag.
- It **destroys the tenant's barrier**, and with it the tenant's keys.
- It **reclaims the tenant's keyspace** synchronously before returning.

Re-issuing a delete that failed part-way is the supported remedy and is safe:
the reclamation is idempotent, and a tenant whose metadata is already gone but
whose id is retired resumes rather than reporting 404. An id that was never
used is still 404.

## Retired tenant ids

A deleted id is retired permanently, and the retirements are enumerable.

`GET /v1/tenants/deleted/list?page_size=2&page_token=...` returns one page in
ascending id order:

```json
{ "tombstones": [
    { "id": "acme", "name": "Acme Corp", "isolation_type": "volume",
      "volume_pool": "pool-a",
      "created_at": "2026-08-01T10:00:00Z",
      "deleted_at": "2026-09-20T14:31:07Z" } ],
  "next_page_token": "YWNtZQ" }
```

- `page_size` `0` or absent uses the default (100); larger than the maximum
  (1000) is served at the maximum; negative is refused with 400 /
  `INVALID_ARGUMENT`.
- `page_token` is opaque: pass back the previous page's `next_page_token`. A
  value that is not a valid token is refused with 400 / `INVALID_ARGUMENT`.
  `next_page_token` is absent on the last page.
- A record whose body cannot be decoded is still listed, by id, with a zero
  `deleted_at`: the id is retired either way.
- `volume_pool` is the volume pool the tenant was placed on; absent for
  prefix isolation.

`POST /v1/tenants/deleted/reconcile` reclaims, **on the node that serves the
request**, the directories of retired tenant ids — what a replica keeps when it
was down, or not hosting the tenant, when the tenant was deleted. It is never
forwarded to the leader: run it against each node.

```json
{ "inspected": 3,
  "reclaimed": [ { "tenant_id": "acme", "path": "<install-dir>/pool/acme" } ],
  "skipped":   [ { "tenant_id": "old", "path": "<install-dir>/disks/shared",
                   "reason": "overlaps-live-tenant" } ],
  "failed":    [ { "tenant_id": "gone", "op": "remove",
                   "path": "<install-dir>/disks/gone", "error": "..." } ] }
```

**A pass that failed for some ids still answers with its report.** `failed`
lists each retired id the pass could not fully reclaim — the step (`op`), the
path when the step is about one, and the node's message — and the others are
still reclaimed. The status is success (200 / `OK`) because the response is
the report; the failures are in it. A failed id keeps its records, so running
the reconcile again retries it. Only a failure to read the pass's guards (the
tombstones, or the live tenant set) is an error status, with no report.

The Go SDK returns **both** for a partly failed pass: the response, with
`Failed` populated, and a `*transport.ReconcileDeletedTenantsError` naming the
same failures. On the embedded transport that error also unwraps to the
node's own `*tenant.ResidueReconcileFailuresError`.

The only predicate is the retirement record. A directory a live tenant claims
is never removed and is reported with `reason`:

| `reason` | Left in place because |
|---|---|
| `live-tenant-record` | the retired id also has a live tenant record; nothing of the id is touched (`path` empty) |
| `overlaps-live-tenant` | the path is, contains or lies inside a directory a live tenant claims |
| `overlaps-reserved-root` | the path is, or contains, a volume-pool base or a reserved system data root, or it lies inside a reserved root without lying strictly inside a volume-pool base |
| `not-canonical` | the path, as recorded, is not absolute and canonical (relative, or carrying `.`/`..` segments), so it is never resolved and removed |

Every skipped path is also logged on the node at `WARN`. A dedicated
directory that is a mount point is emptied and reported as reclaimed; the
mount itself is left for the operator to unmount.

The same reconcile runs at boot, before any tenant barrier is restored.

## Undo in a composed tenant service (Go embedders)

A node built with `sdk/go/node` wires undo itself, and needs nothing from this
section. A service that builds its own tenant service with
`sdk.NewServiceTenantService` must supply three options. Without them an undone
create retires its id, as a deletion does.

| Name | What it supplies |
|---|---|
| `sdk.WithTenantUndoGate(required func() error)` | Decides whether undo may leave the id reusable. `nil` from `required` means yes; an error means the undo retires the id |
| `sdk.WithTenantUndoCleanupRoster(roster)` | The nodes that must finish their cleanup before the id can be created again |
| `sdk.TenantUndoCleanupRoster` | The roster's type: `func(ctx context.Context) ([]string, error)`, returning node identities |
| `sdk.WithTenantNodeID(id string)` | The identity this node records its own cleanup under. The roster must list the same string |

```go
var roster sdk.TenantUndoCleanupRoster = func(ctx context.Context) ([]string, error) {
	return []string{"node-a"}, nil // every serving node, by identity
}

svc, err := sdk.NewServiceTenantService(store, barrierRegistry, logger,
	sdk.WithTenantNodeID("node-a"),
	sdk.WithTenantUndoGate(func() error { return nil }),
	sdk.WithTenantUndoCleanupRoster(roster),
)
```

The example is a single node. In a cluster, `required` must return an error
until every member runs a release that supports undo, because an older member
never records its cleanup and the id would wait on it.

`svc.UndoCreateTenant(ctx, id)` undoes a create. The id is then released in
these steps:

1. The undo removes the tenant and marks the id as undone. The node that ran
   it records its own cleanup at once. If that record fails, the undo still
   succeeds, the failure is logged, and the node's next reconcile retries it.
2. Every other node on the roster records its cleanup when it runs
   `svc.ReconcileUndone(ctx, id)` for that id, or its next
   `svc.ReconcileDeletedTenants(ctx)`. The composing service must call one of
   them on each node.
3. The next `CreateTenant` of the id reads the roster. When every listed node
   has recorded its cleanup, the create goes ahead. Otherwise it returns
   `*sdk.TenantUndoPendingError`; wait for its `RetryAfter` (5 seconds) and
   retry.

`svc.UndoAvailable()` returns `nil` when an undo leaves the id reusable, and
otherwise the reason it does not.

| What is wrong | What happens |
|---|---|
| No gate, or the gate returns an error | The undo retires the id for good, as `DeleteTenant` does |
| Gate active, no roster or an empty one | The id is never released: each create returns `TenantUndoPendingError` with an empty `Pending` |
| The roster lists a node that never records its cleanup | Each create returns `TenantUndoPendingError` with that node in `Pending` |
| Gate active, no `WithTenantNodeID` | This node cannot record its cleanup, so the id stays pending. The undo succeeds and logs `undone tenant cleanup left to the next reconcile`, with the error `tenant: undo cleanup acknowledgement needs this node's identity` |
| The roster function returns an error | The create fails with that error, wrapped, and the id stays undone |

## Governance ordering

**Entitlements are checked before quotas.** A plan that does not include a tier
is refused without consulting usage counters at all, so counter state never
leaks to a caller with no access to the tier.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 (201 for create) | `OK` |
| Database does not exist | 404 | `NOT_FOUND` — `service: database not found: <database> (tenant: <tenant>)` |
| Vector namespace create as the `system` tenant under a `strict` floor | 403 | `PERMISSION_DENIED` — `*service.TenantRequiredError` (`service: tenant required for <operation>: strict tenant isolation is enabled`) |
| Isolation change with data present | 409 | `FAILED_PRECONDITION` — `ErrTenantHasData` (`tenant: has data, isolation type cannot be changed`) |
| Mode or feature not entitled | 403 | `PERMISSION_DENIED` — `*EntitlementError` |
| Seal strategy not in `allowed_barrier_modes` | 403 | `PERMISSION_DENIED` — hardware fail-closed by default |
| Quota exceeded | 429 | `RESOURCE_EXHAUSTED` |
| `barrier` tier without `storage.volume_pools`: a `barrier` create, or an isolation change to `barrier` from another type (a tenant the catalog already placed included, on a node configured with no pool) | 422 | `FAILED_PRECONDITION` — `seal.ErrPoolNotConfigured` (`volume pool not configured on barrier registry`); a refused create creates no tenant, and a refused update leaves the tenant record unchanged. An update that keeps `barrier` is no change and is not refused. A change for a tenant with no placement whose selected pool is open on the node but has no catalog record is refused the same way, the message naming the catalog's `*volume.PoolNotFoundError`. A tenant the catalog already placed, on a node with volume pools configured none of which it opened (its pool skipped at boot under `--allow-degraded-volume-boot`), is not refused with 422: a retried create and an isolation change alike answer its pool's `*volume.PoolUnavailableError` (503 / `UNAVAILABLE`), as [volume pools](../volume-pools/api.md) documents for a skipped pool. An isolation change to `barrier` on a node none of whose pools resolves (every volume locked) has no usable pool and is refused the same way, with 422; the error keeps each pool's own failure (`*seal.PoolsUnresolvedError`). A `barrier` create on such a node is not judged ahead of registration: registration opens the first pool and is refused with its `*volume.PoolUnavailableError` (503 / `UNAVAILABLE`), and no tenant is created. An isolation change to `barrier` is judged, writing nothing, as the barrier's registration would judge it: a pool the catalog would refuse to reserve on (over capacity) is refused with `*volume.PoolCapacityExceededError` (429 / `RESOURCE_EXHAUSTED`), and a node with no per-tenant store registry with `seal.ErrPerTenantRegistryNotConfigured`; a path under the pool that exists where the tenant's directory would be but is not a directory (a regular file) is refused with `*seal.TenantPathIsSymlinkError` (500 / `INTERNAL`), as a symlink there is, and the record is left unchanged. When the pool the barrier would be placed on will not resolve (a locked volume) while another pool on the node does, the change is refused with that pool's error, `*volume.PoolUnavailableError` (503 / `UNAVAILABLE`) |
| Barrier endpoint on a `prefix` tenant | 409 | `FAILED_PRECONDITION` |
| Tenant barrier sealed | 503 | `UNAVAILABLE` |
| Tenant barrier init, unseal or quorum submission on a connection without TLS, or redirected to `http` | not sent | not sent — the SDK returns `sdk.BarrierSecretRequiresTLSError`, naming the transport and the kind of secret, never its value |
| A REST or MCP tenant barrier init, unseal or quorum submission redirected (307 or 308) to a host other than the one it was sent to | not sent — the SDK returns `sdk.BarrierSecretForeignHostError`, naming the transport, the kind of secret and both hosts, never its value. A redirect to the same host is followed | not applicable — gRPC and Unix do not redirect |
| Unknown tenant, tenant service configured | 404 | `NOT_FOUND` |
| Tenant lookup that could not run: the system shard has no leader, or the lookup's 3 s bound expired | 503 / 504 | `UNAVAILABLE` / `DEADLINE_EXCEEDED` — classified as the cause, never `NOT_FOUND`: a lookup that did not run has not found the tenant absent |
| Create without `admin_username`, or with neither or both of `admin_csr_pem` / `admin_cert_pem` | 400 | `INVALID_ARGUMENT` — `*service.TenantOnboardingFieldError`, `*bootstrap.MissingAdminCredentialError`, `*bootstrap.ConflictingAdminCredentialError` |
| Create with an admin CSR or certificate that is refused, or invalid trust anchors | 400 | `INVALID_ARGUMENT` — classified as the cause (`cert.InvalidCSRError`, `trustanchor.CertificateNotTrustedError`, `certenroll.IdentityMismatchError`, `*bootstrap.InvalidTrustAnchorsError`); nothing written |
| Create with `admin_cert_pem` and no `trust_anchors_pem` | 409 | `FAILED_PRECONDITION` — `trustanchor.NoAnchorsError`; nothing written |
| Create a self-managed `barrier`, `volume` or `raft` tenant with `admin_csr_pem` on a node with no cluster CA | 409 | `FAILED_PRECONDITION` — `*ceremony.AdminCredentialRequiresCAError`; nothing written, so the id stays free |
| Create failed after a write and was undone | as the cause | `*bootstrap.ProvisioningUndoneError`; the id can be created again once every node has released it; `UndoFailures` lists any undo step that failed |
| Tenant onboarding not configured on this node, including every node with the seal subsystem off (see [Seal-off nodes](#seal-off-nodes)) | 501 | `UNIMPLEMENTED`; nothing written |
| Isolation change to `barrier` on a node with the seal subsystem off, whether or not the tenant exists (see [Seal-off nodes](#seal-off-nodes)) | 422 | `FAILED_PRECONDITION` — `tenant.ErrBarrierIsolationUnavailable`, class `Unprocessable`; nothing changed or created |
| Barrier init by any certificate other than the onboarded admin's | 403 | `PERMISSION_DENIED` — `*middleware.FirstInitCertificateMismatchError` |
| Barrier init, `auth.mtls_binding_policy: required`, tenant has no onboarded admin | 403 | `PERMISSION_DENIED` — `*middleware.FirstInitNotOnboardedError` |
| Create with an id that is not a SPIFFE trust domain (anything but lowercase letters, digits, `.`, `-`, `_`), or that equals `auth.cluster_trust_domain`; every creation path refuses it, onboarding and the tenant service's own `CreateTenant` alike | 400 | `INVALID_ARGUMENT` — `*tenant.TenantTrustDomainError`; nothing written |
| Create **or delete** a RESERVED tenant id | 400 | `INVALID_ARGUMENT` — `*ReservedTenantIDError` |
| Create under an UNDONE tenant id some node has not released yet | 503, with `Retry-After` | `UNAVAILABLE` — `*tenant.TenantUndoPendingError`, names the pending nodes; retry |
| Create under a DELETED tenant id | 409 | `ALREADY_EXISTS` — `*TenantDeletedError`, carries the retirement time |
| Delete while the tenant owns databases | 409 | `FAILED_PRECONDITION` — `*TenantHasDatabasesError`, names them |
| Delete: tombstone write or metadata delete failed | 500 | `INTERNAL` — `*StoreError`; **nothing changed**, the tenant and its key are intact |
| Delete: keyspace reclaim failed | 500 | `INTERNAL` — `*TeardownError` wrapping `*KeyspaceReclaimError`; the id is already retired, retry to resume |
| List deleted: bad `page_size` or `page_token` | 400 | `INVALID_ARGUMENT` — `*InvalidPageRequestError` |
| Reconcile deleted: a live tenant record is unreadable, or the tombstones cannot be listed | 500 | `INTERNAL` — `*ResidueReconcileError` naming the step; the pass stopped, and re-running resumes |
| Reconcile deleted: one or more retired ids failed | 200 | `OK` — the report, with `failed` naming each failed tenant, step, path and message; every other id was still reclaimed, a failed id keeps its records, and re-running resumes. The Go SDK returns the response and a `*transport.ReconcileDeletedTenantsError` |
| Update with a `description` or `metadata` over its limit, a metadata key outside the key grammar, or invalid UTF-8 | 400 | `INVALID_ARGUMENT` — `*TenantFieldError` naming the field; nothing written |
| List with a `status` filter that is not `active`, `suspended` or `disabled` | 400 | `INVALID_ARGUMENT` — `*InvalidStatusError` listing the allowed values |
| List with a `status` filter against a server older than the filter, which dropped it and answered a tenant of another status | client-side, no wire status (the server answered 200 / `OK`) | `*transport.CapabilityUnsupportedError` (`server ignored the tenant list status filter ...; upgrade the server`) from the Go SDK's network transports and the CLI; no tenants returned |
| Update with a `status` that is not `active`, `suspended` or `disabled` | 400 | `INVALID_ARGUMENT` — `*InvalidStatusError` listing the allowed values; nothing written |
| Update with a `status` the tenant cannot move to from its current one (`disabled` → `suspended`) | 409 | `FAILED_PRECONDITION` — `*StatusTransitionError`; nothing written |
| Any request by a principal of a suspended, disabled or provisioning tenant | 403 | `PERMISSION_DENIED` — `*middleware.TenantNotActiveError`, classed as a disabled account |
| Missing permission | 403 | `PERMISSION_DENIED` |
| A tenant's Admin naming another tenant, or setting its own plan or status | 403 | `PERMISSION_DENIED` |
| Tenant id containing `/`, `\`, a control byte, or `.`/`..` | 400 | `INVALID_ARGUMENT` — `*InvalidTenantIDCharError` / `*InvalidTenantIDError` |
| Rate-limit policy exhausted, including inside a barrier bootstrap window | 429 | `RESOURCE_EXHAUSTED` |
| Isolation change while the tenant cannot be verified empty | 503 | `UNAVAILABLE` — `ErrTenantDataUnverifiable` (`tenant: cannot verify the tenant holds no data, isolation type cannot be changed`) / `*TenantDataProbeError` |
| A tenant read or write whose raft wait ran out (`quicraft: timeout`) | 503 | `UNAVAILABLE`. On create it means the tenant's record did not commit within the deadline: the create answers with the record it committed and reads nothing back, and its admin-account step for a system-managed tenant runs after the answer. A proposal cut off by the deadline can still commit, so read the tenant before retrying; a create retried after its commit answers 409 |

#### Seal-off nodes

A node with the seal subsystem off (`--auth-enabled=false` and no config) has
no cluster CA, so it cannot bind a tenant's first admin and has no tenant
onboarding. It answers 501 to every tenant create, of any isolation type. The
501 comes after the route's `tenants:create` authorization and the body's
decoding, and before the request's isolation type, the tenant's entitlements
or the first admin's credential are read: a caller with no credential gets
401 and a denied caller 403, never the 501, while an authorized create with an
unknown or unentitled isolation type, or with no admin, answers 501 too.

Such a node reads, deletes and updates its tenants, except an isolation change
to `barrier`, which it refuses whether or not the tenant exists. gRPC clients
receive `codes.FailedPrecondition` (9); REST clients receive 422, not the 409
of the `FailedPrecondition` rows above, because
`tenant.ErrBarrierIsolationUnavailable` is of class `Unprocessable`
([../api-server/api.md](../api-server/api.md)): the node's configuration
refuses the feature, and no retry by the caller restores it.

> **Deployment gap.** If the data-plane service registry is wired **without**
> a tenant service, the unknown-tenant rejection is **skipped**: a tenant name
> the auth chain accepts is namespaced and barrier-checked but **not validated
> against a tenant registry**. Production multi-tenant deployments must
> configure the tenant service.

## Strict isolation

> **Status: partially implemented.** Design: [architecture.md](architecture.md#strict-tenant-isolation--design).
> What is not built: [engineering.md](engineering.md#remaining-work).

`qrdbd` applies the `tenant.isolation_policy` configuration key (`strict` or
`operator-access`) to the cluster isolation-policy floor at start, before it
binds a listener. A node in FIPS 140-3 mode forces `strict` and does not start
unless it confirms it; outside FIPS mode a write that does not complete within
30 seconds goes on in the background. The floor only tightens (unset to either
value, `operator-access` to `strict`; `strict` is final) and does not look at
the tenants that already exist: a refused change is logged and the stored floor
stands. A tenant's own policy goes from `inherit` to `strict` only, through the
Go API (`tenant.WithIsolationPolicy` at create, `TenantPatch.IsolationPolicy`
on update), at any time, whether or not the tenant holds data. Unlike a change
of isolation type, neither setting needs an empty tenant. No transport or CLI
verb reads or sets the floor or a tenant's policy.

### Capabilities

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Create a tenant | `POST /v1/tenants` | `TenantCreate` | `tenant.Create` | `qrdb_tenant_create` | `CreateTenant` | `tenants:create`; the request carries `admin_username` plus one of `admin_csr_pem` / `admin_cert_pem` |
| Read another tenant's registry entry | `GET /v1/tenants/{id}` | `TenantGet` | `tenant.Get` | `qrdb_tenant_get` | `GetTenant` | own tenant: `tenants:read`; any other: **`tenants:read:cross`** |
| Delete another tenant | `DELETE /v1/tenants/{id}` | `TenantDelete` | `tenant.Delete` | `qrdb_tenant_delete` | `DeleteTenant` | own tenant: `tenants:delete`; any other: **`tenants:delete:cross`**, audited |
| Tenant barrier init, as proof of possession of the first admin's key | `POST /v1/tenants/{id}/barrier/init/begin`, `…/init/complete` | `TenantBarrierService.InitBegin`, `InitComplete` | `tenant.BarrierInitBegin`, `tenant.BarrierInitComplete` | `qrdb_tenant_barrier_init_begin`, `qrdb_tenant_barrier_init_complete` | `Tenants().TenantBarrierInit` (in process: no connection to bind, no proof asked) | **identity-gated by the CSR key**: `complete` carries a signature by the pending first admin's key over the tenant, the `begin` nonce and the connection's TLS 1.3 exporter, and the owner's signed epoch-1 init statement (`init_statement`; see [../barrier-seal/api.md](../barrier-seal/api.md#status-and-error-mapping)), which the node claims before its key and from which every other serving node initialises its own. The SDK sends it to the node it is connected to; `qrdb tenant barrier-init` sends a passphrase init to every serving node `barrier-status` lists |
| Tenant barrier init, signed by a first admin's key away from the node | `POST /v1/tenants/{id}/barrier/signed-init/begin`, `…/signed-init/complete` | `TenantBarrierService.SignedInitBegin`, `SignedInitComplete` | `tenant.BarrierSignedInitBegin`, `tenant.BarrierSignedInitComplete` | `qrdb_tenant_barrier_signed_init_begin`, `qrdb_tenant_barrier_signed_init_complete` | `Tenants().TenantBarrierSignedInitBegin`, `TenantBarrierSignedInitComplete` | **identity-gated**, as init; `complete` carries a detached signature by the key `begin` named over the statement `begin` returned, redeemed once ([below](#signed-barrier-init-a-first-admins-key-that-signs-elsewhere)) |

#### Barrier init proof of possession

A self-managed tenant's barrier is initialized in two calls on **one** TLS 1.3
connection:

1. **`init/begin`** (`POST /v1/tenants/{id}/barrier/init/begin`, empty body)
   is authorized like init itself and returns
   `{"nonce": "<base64, 32 bytes>", "expires": <Unix seconds>}`. The nonce is
   single-use, bound to this connection's exporter, and expires after five
   minutes. An unauthenticated deployment returns neither and asks no proof.
2. **`init/complete`** (`POST /v1/tenants/{id}/barrier/init/complete`)
   carries the usual init fields plus `nonce`, `public_key` (DER
   SubjectPublicKeyInfo) and `signature`. The signature is by the key whose
   SPKI the pending first admin records, over the tenant, the nonce and the
   connection's exporter (`pkg/initproof`).

A proof that is absent, replayed, issued on another connection, expired, or by
another key returns `FirstAdminProofError` (401 / `UNAUTHENTICATED`) and
initializes nothing; ask a fresh nonce. The SDK takes a `crypto.Signer` on
`TenantBarrierInitRequest.Signer`, never key bytes, so a device-held key signs
in place. A connection that is not TLS 1.3 has no exporter, and `begin` is
refused.

#### Signed barrier init: a first admin's key that signs elsewhere

When the first admin's key cannot sign over the connection — it is held by an
HSM, a smart card or another host — the barrier is initialized in two calls
that carry only the public key and a detached signature:

1. **`signed-init/begin`** (`POST /v1/tenants/{id}/barrier/signed-init/begin`)
   carries the usual init fields (`strategy`, `key_ref`, `threshold`,
   `shares`, and for Shamir `officers` and `policy`) plus `public_key`, the
   signing key's DER SubjectPublicKeyInfo (base64). The node prepares the
   epoch-1 init statement naming that key as its signer and returns
   `statement` (the exact bytes to sign), `reference` (single-use, base64) and
   `expires_at`. The reference lapses after `SignedInitTTL` (five minutes), or
   sooner when the node sets `tenant.signed_init_ttl` (at most `5m`), and a
   node holds at most `MaxOutstandingSignedInits` (1024) unredeemed
   statements.
2. **`signed-init/complete`** (`POST /v1/tenants/{id}/barrier/signed-init/complete`)
   carries `reference`, `signature` and, for the passphrase strategy,
   `passphrase`. The signature is ECDSA (ASN.1) or RSA PKCS #1 v1.5 over the
   statement's SHA-256 digest, or pure Ed25519 over the statement itself.

Every complete attempt spends its reference, whatever the outcome: a refused
signature needs a new begin. The statement is kept in the memory of the node
that issued it, so begin and complete go to the same node. Under every strategy
but passphrase one node's completed init is enough, and the other serving nodes
initialize their own keys from the claimed record; a passphrase barrier is
begun and completed on each serving node. The Go SDK exposes the pair as
`Tenants().TenantBarrierSignedInitBegin` and `TenantBarrierSignedInitComplete`
on every transport, the CLI as `qrdb tenant barrier-init-begin` (`--public-key`
takes a PEM `PUBLIC KEY` or `CERTIFICATE`; `--statement-out` writes the raw
statement for the signing tool) and `qrdb tenant barrier-init-complete`
(`--reference-hex`, `--sig-file`).

| Condition | REST | gRPC / Unix / QUIC / MCP |
|---|---|---|
| Reference unknown, already used, or never issued | 403 | `PERMISSION_DENIED` — `tenant.SignedInitError`, reason `statement reference unknown or already used` |
| Reference expired | 403 | `PERMISSION_DENIED` — `tenant.SignedInitError`, reason `statement reference expired` |
| Signature not by the named key, or malformed | 403 | `PERMISSION_DENIED` — `barrierinit.InitStatementError` |
| `public_key`, `reference` or `signature` missing | 400 | `INVALID_ARGUMENT` — `tenant.SignedInitFieldRequiredError` |
| Too many unredeemed statements on the node | 429 | `RESOURCE_EXHAUSTED` — `tenant.TooManySignedInitsError` |
| The node keeps no init book | 409 | `FAILED_PRECONDITION` — `tenant.SignedInitUnsupportedError` |

**Not granted:**
- a system-tenant identity holds no `ScopeSelf` permission over another
  tenant; `tenants:read:cross`, `tenants:delete:cross`, `tenants:update:cross`,
  `tenants:set_registration:cross` and `tenants:set_enrollment:cross` are the
  cross-tenant grants on tenants, and `roles:read:cross`, `roles:list:cross`,
  `users:read:cross` and `users:list:cross` the read-only cross-tenant view of
  roles and users, refused for a tenant whose effective isolation policy is
  `strict`;
- an audit query's `tenant_id` filter is confined to the caller's own tenant;
- barrier init by "a certificate naming the tenant": only the onboarded
  admin's certificate may init.

### Status and error mapping

| Condition | REST | gRPC / Unix / QUIC / MCP |
|---|---|---|
| Home group without quorum, or sealed on a quorum | 503 | `UNAVAILABLE` — `*TenantHomeUnavailableError` |
| This node's home-group replica is still catching up after it joined (retry on another node) | 503 | `UNAVAILABLE` — `*TenantHomeUnavailableError` wrapping `*lifecycle.TenantHomeCatchingUpError` |
| A system identity in another tenant on a non-cross permission | 403 | `PERMISSION_DENIED` |
| Init proof of possession absent, stale or by the wrong key | 401 | `UNAUTHENTICATED` — `*FirstAdminProofError` |
| Creating a `barrier`, `volume` or `raft` tenant, or updating a tenant to one of those types, before `per-node-barrier-keys` is activated cluster-wide (retry after rollout) | 503 | `UNAVAILABLE` — `*feature.NotActiveError` |

## Pagination

`ListTenants` returns every tenant the caller may see (and the `status`
filter keeps) and is not paginated. `ListDeletedTenants`
is paginated as described under "Retired tenant ids".

## Versioning

Tenant REST paths are under `/v1/`. Nothing here is deprecated.
