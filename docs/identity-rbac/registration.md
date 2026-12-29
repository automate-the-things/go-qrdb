# Registration policy (design note)

> **Status: SHIPPED (#1861) — Q1 to Q5 ruled** · Scope: go-qrdb
> Last verified: 2026-12-09 on row/1861-registration-policy
> SPEC row `registration-policy` in [../SPEC.md](../SPEC.md). Built: `auth.registration_mode`, `qrdb tenant registration set|get`, and the public `Register` verb on REST, gRPC, QUIC, MCP and Unix (`transport.Client.Register`, `qrdb register`). The system tenant is always `invite_only` (Q5 B). The owner ruled every question as recommended; see Ruling.

## Problem

Whether a stranger may create an account is decided today in two products
above go-qrdb, each with its own setting: go-xkms
`webauthn.allow_public_registration` (default invite-only) and go-quicbaas
IAM `self_registration_disabled`. go-qrdb has invitations (`InviteUser`,
`RedeemInvitation`, `auth.invitation_ttl`) but no registration mode, and no
way for an unauthenticated caller to create an account. Every product that
builds on go-qrdb should use one implementation: a hosted SaaS lets new
customers sign up, while an internal deployment stays invite-only.

## Accounts today

Every account goes through `user.Service.CreateUser`
(`pkg/user/routing.go`, `pkg/user/store.go` `kvUserStore.CreateUser`). The
callers are:

| Path | Authorization | Public |
|---|---|---|
| Admin create (`POST /users`, gRPC `CreateUser`, QUIC `user.Create`, MCP `qrdb_user_create`) | `users:create` | no |
| `InvitationService.InviteUser`: pending account plus a token | `users:invite` | no |
| `RedeemInvitation`: activates the pending account, creates none | the token | yes (`publicverbs.VerbInvitationRedeem`) |
| `RedeemInvitationWithFactor`: activates the pending account with a first passkey, creates none | the token | embedded transport only |
| firstboot admin, tenant provisioning, pending tenant-admin completion | internal | n/a |

### Dependencies

No lower-project API is needed: go-quicraft and go-objstore are not touched.
The design reuses `publicverbs.Table`, the guarded tenant update,
`user.Service.CreateUser`, `users.ActivateWithCertBinding`,
`certenroll.IssueFromCSR` and the tenant user quota. It adds no Raft opcode.
go-xkms and go-quicbaas each remove their own setting in their own
repository after this row ships, and go-qrdb does not depend on them.

## Design

### The policy

A registration mode has two values:

- `invite_only`, the default. No unauthenticated account creation. Accounts
  come from admin create and from invitations, as today.
- `open`. An unauthenticated caller may create an account for themselves in
  the tenant with the new `Register` verb.

The invitation flow is the same in both modes. `open` adds a path. It
removes none.

### Where it is set

1. **Node default:** a new config key `auth.registration_mode` (`invite_only`
   | `open`, empty means `invite_only`), a field on `config.AuthConfig` beside
   `InvitationTTL`. It is parsed and validated by `config.ParseRegistrationMode`
   (a `ValidationError` on `auth.registration_mode` for any other value), and
   documented in [../12-configuration.md](../12-configuration.md) when the row
   is built. It applies to every tenant without its own value, the system
   tenant included (see Q5).
2. **Per tenant:** `tenant.TenantInfo.RegistrationMode` (empty means inherit
   the node default) and `TenantPatch.RegistrationMode`. The value lives in
   the replicated tenant record, written through the existing guarded tenant
   update. It adds no Raft opcode and no node-local state.
3. **API:**
   - `SetTenantRegistrationMode(tenant, mode)`, where `mode` is `invite_only`,
     `open` or `inherit`.
   - `GetTenantRegistrationMode(tenant)`, which returns the stored value and
     the effective mode, so a reader can tell "inherited" from "set".

   Both exist on every transport (REST `PUT|GET /v1/tenants/{id}/registration`,
   gRPC, QUIC `tenant.SetRegistration|GetRegistration`, unix, MCP, embedded)
   and in the CLI as `qrdb tenant registration set|get`.
4. **Permission:** a new `tenants:set_registration`. It is self-scoped, so a
   tenant Admin may set its own tenant (a tenant Admin does everything in its
   own tenant except SO and custodian duties: see
   [architecture.md](architecture.md), the certificate target guard, and
   [engineering.md](engineering.md)). The cross-tenant form
   `tenants:set_registration:cross` is for platform operators. It is a
   separate permission rather than `tenants:update`, so
   ABAC policy and audit can name the act of opening sign-up. Reads use
   `tenants:read`.

### Enforcement

`RegistrationService.Register` in `pkg/service` is the only place a mode is
read for account creation. The transports call it and decide nothing
themselves. In order:

1. Resolve the tenant named in the request. An unknown tenant, a tenant that
   is not `active`, and a tenant whose effective mode is `invite_only` all
   return the same `ErrRegistrationClosed`. A caller learns nothing about
   which tenants exist. It maps to `PermissionDenied` on gRPC, QUIC, MCP,
   unix and embedded, and to `403` on REST.
2. Call the composer's `RegistrationGate`, if one is set (see Seam). A denial
   is returned as-is, as `PermissionDenied`.
3. Create the account through `user.Service.CreateUser` in the tenant, with
   exactly one role: the tenant's built-in `user` role
   (`role.SystemRoleID(tenant, role.RoleNameUser)`). The request carries no
   roles, permissions or tenant-admin flags, so self sign-up cannot assign
   privilege.
4. Set the credential exactly as `RedeemInvitation` sets one. The request
   carries a CSR (required; it proves the caller holds the key) and,
   optionally, a bring-your-own certificate and chain over that key.
   `Register` issues through `certenroll.IssueFromCSR` or verifies the BYO
   certificate, then binds it with `users.ActivateWithCertBinding`. It shares
   that code with redemption, so the credential rules of both flows cannot
   drift apart, and it returns the issued certificate as redemption does.
   There is no other credential path.
5. Write an audit record: `user.registered` with the tenant, the account and
   the transport, in the tenant's trail.

The tenant's user quota (`quota.MaxUsers`) applies, so `open` cannot grow a
tenant past its quota. `Register` is a pre-auth verb. It gets the pre-auth
message cap (`transport.max_message_bytes`, default 4 MiB), and its `publicverbs.Table` entry carries a `RateLimit`
dimension, as redemption's does.

### The new public verb

`Register` is added to `publicverbs.Table` (`pkg/api/publicverbs`) beside
`VerbHealth` and `VerbInvitationRedeem`. That table is the single allowlist
every transport reads, so the verb is public on all transports at once and
nowhere else:

| Transport | Name |
|---|---|
| REST | `POST /v1/registrations` |
| gRPC | `Register` (`identity:public`) |
| QUIC | `user.Register` |
| MCP | `qrdb_register` |
| unix, embedded | `Register` |
| CLI | `qrdb register --tenant-id T --username U [--csr F [--cert F [--chain F]]] [--out DIR]` |

The CLI flags have the same meanings as `qrdb enroll`: without `--csr`, a
key is generated locally and written only to `--out`.

### Seam

```go
// RegistrationGate is consulted by Register before an account is created.
// A composer uses it for checks go-qrdb does not own: email or phone
// verification, CAPTCHA, billing. A nil gate admits every request that the
// tenant's mode allows.
type RegistrationGate interface {
    AdmitRegistration(ctx context.Context, req RegistrationRequest) (RegistrationDecision, error)
}

type RegistrationDecision struct {
    // Pending creates the account pending. It is activated through the
    // existing activation path once the composer's check completes.
    Pending bool
}
```

It is installed with `WithRegistrationGate` on the server and the embedded
SDK, like the other `With*` seams. The gate can only make sign-up stricter.
It cannot open a tenant whose mode is `invite_only`, because the mode is
checked first.

### Upstream mapping

| Product setting | go-qrdb |
|---|---|
| go-xkms `webauthn.allow_public_registration: false` (default) | mode `invite_only` (default) |
| go-xkms `webauthn.allow_public_registration: true` | mode `open` for that tenant |
| go-quicbaas `self_registration_disabled: true` | mode `invite_only` |
| go-quicbaas self-registration on | mode `open`, with its verification as the `RegistrationGate` |

Each product's own setting is then removed in its repository, with no
compatibility layer. go-xkms keeps WebAuthn credential registration, which
is about factors and is a separate thing.

## Redeeming an invitation with a passkey

An invited user can activate their account with a passkey instead of a
certificate (#2707). Two methods of `transport.InvitationClient` do it, beside
`RedeemInvitation`:

1. `BeginRedeemInvitationWithFactor` checks the token and the account and
   returns a challenge (`transport.EnrollmentChallenge`). It writes nothing
   and spends nothing.
2. `RedeemInvitationWithFactor` takes the token again and the answer to that
   challenge, and records the passkey as the account's first `fido2` factor in
   the same guarded batch that activates the account. No certificate is issued.

**Embedded only.** Both are in `transport.EmbeddedOnlyOperations`: no network
transport serves them, and a remote SDK client refuses them with
`*transport.EmbeddedOnlyError` before any I/O. The caller is the host that
embeds the node and runs the ceremony with the user's browser. The token is
the authority, so neither runs the node's context binder and neither checks a
permission; the sealed-node gate applies. Any type other than `fido2` is
`*transport.FactorTypeUnsupportedError`.

**The host verifies the passkey.** go-qrdb ships no WebAuthn code. The host
registers an `embedded.FactorEnroller` with `node.WithFactorEnroller`:
`BeginEnrollment` issues the challenge, `VerifyEnrollment` verifies the answer
and returns the factor to store and what the ceremony proved about its key. A
node without one refuses both calls with `*transport.FactorTypeUnsupportedError`.
`VerifyEnrollment` gets a `transport.EnrollmentProof`, which keeps two sources
apart: `Challenge` and `ChallengeMetadata` are the server's own copy of what it
issued, `Response` and `MethodMetadata` are what the caller sent. They are
never merged, so a caller's key cannot replace a server-issued value. The
server's copy lives in the memory of the node that issued it, for five minutes
at most, and one answer consumes it, right or wrong.

**What refuses.** A bad, expired, used or other tenant's token, an account that
is not pending or may not be activated by an invitation, an account that has an
active passkey, a passkey some account already has, a key-pinned invitation and
a failed proof all get the one opaque answer of `RedeemInvitation`
(`*service.InvitationInvalidError`). Every check is made before the token is
spent, so those refusals leave it redeemable. After that only the final write
can fail: one that loses to a concurrent change of the account or its factors,
or that the store refuses, writes nothing but has spent the token, and the user
is then invited again.

**Factors not yet in their tenant.** A node that still holds factor records in
the old common keyspace places them in their tenants before it decides that a
passkey is new. When it cannot place them all, because a tenant that owns some
is sealed or cannot be read, the redemption is refused with
`*service.FactorMigrationRefusedError` and the token stays redeemable.

**An unknown outcome.** When the store cannot say whether the batch was
committed, the node reads the result back. If it still cannot tell, the call
returns `*user.CommitOutcomeUnknownError`. The token is spent. Read the account:
if it is active, the passkey is its first factor; if it is still pending, invite
the user again.

## Open questions

### Q1. Does "new customers sign up" mean a user in an existing tenant, or a new tenant?

- **A (recommended). User accounts only.** This row covers a new user in an
  existing tenant. go-quicbaas creates a customer's tenant in its own
  onboarding, with its platform credential, then sets that tenant's mode and
  lets the customer's users register. Dependency: none.
- **B. A public tenant-creation verb.** An unauthenticated caller creates a
  new tenant per customer. Dependency: none in a lower project, but a new
  public verb that provisions a tenant.

**Reason:** go-qrdb's tenant Admin cannot create tenants (see
[Trust boundaries](../multi-tenancy/architecture.md#trust-boundaries),
"A tenant's plan belongs to the platform operator"), and an unauthenticated
tenant-creation verb would be a much larger surface. A keeps tenant creation
with the platform operator, where it is today.

### Q2. Which permission sets the mode?

- **A (recommended). A new `tenants:set_registration`** (self-scoped), plus
  `tenants:set_registration:cross` for platform operators. Dependency: none.
- **B. Reuse `tenants:update`.** Dependency: none.

**Reason:** a separate permission lets ABAC policy and audit name the act of
opening sign-up, rather than folding it into every tenant update.

### Q3. How is a refusal reported?

- **A (recommended). One `ErrRegistrationClosed`** (`PermissionDenied`, REST
  `403`) for an unknown, an inactive and an `invite_only` tenant alike.
  Dependency: none.
- **B. Distinct errors:** `NotFound` for an unknown tenant and
  `FailedPrecondition` for a closed one. Dependency: none.

**Reason:** the caller is unauthenticated. B tells a stranger which tenants
exist; A tells them nothing, as `RedeemInvitation` already does with its one
opaque refusal.

### Q4. How does a gate-pending account become active?

- **A (recommended). Through the existing invitation path.** The account is
  created pending, with no credential bound. Once the composer's check
  completes, it calls `InvitationService.InviteUser` for that username:
  `InviteUser` finds the existing account and, because it is still
  `LifecyclePending` with no certificate binding, re-invites it
  (`InvitationService.reinvite`) with a fresh single-use token. The user then
  activates with `RedeemInvitation`, which binds the credential. Dependency:
  none; both APIs exist today.
- **B. The gate decides synchronously.** `AdmitRegistration` returns only
  admit or deny, and `Pending` is dropped from `RegistrationDecision`.
  Dependency: none.

**Reason:** A supports checks that complete later (email or phone
verification, billing) with no new activation code: the pending account and
its activation reuse what invitations already prove. B is simpler but leaves
a composer with an asynchronous check no way to use the gate.

### Q5. May the system tenant be `open`?

- **A. The node default applies to it as written** (see "Where it is set",
  item 1). Dependency: none.
- **B (recommended). The system tenant is always `invite_only`.**
  `SetTenantRegistrationMode` refuses `open` on it, and the node default never
  applies to it. Dependency: none.

**Reason:** open sign-up into the operator tenant hands strangers accounts
beside the platform operators, even if only with the `user` role. A node
default of `open` set for customer tenants should not reach it by accident.

## Recommendation summary

| Question | Recommended | Reason |
|---|---|---|
| Q1. Users or tenants | A, user accounts only | tenant creation stays with the platform operator |
| Q2. Permission | A, `tenants:set_registration` (+ `:cross`) | ABAC and audit can name opening sign-up |
| Q3. Refusal | A, one `ErrRegistrationClosed` | a stranger learns nothing about which tenants exist |
| Q4. Pending activation | A, re-invite then `RedeemInvitation` | asynchronous checks with no new activation code |
| Q5. System tenant | B, always `invite_only` | no stranger accounts beside the platform operators |

## Tests that would prove it

- Unit tests:
  - mode parsing and validation;
  - effective-mode resolution (tenant value, inherit, node default);
  - `Register` refuses `invite_only`, unknown and suspended tenants with the
    same error;
  - the gate can deny and can make an account pending, but cannot override
    `invite_only`;
  - exactly the `user` role is assigned;
  - the quota is enforced;
  - the audit record is written;
  - if Q5 is ruled B, `SetTenantRegistrationMode` refuses `open` on the
    system tenant, and a node default of `open` leaves it `invite_only`.
- CLI end-to-end on every transport (m651, tier 1). Under `invite_only`,
  `qrdb register` is refused. `qrdb tenant registration set open` then makes
  `qrdb register` succeed, and the new user logs in with the issued
  certificate and holds only the `user` role. `set inherit` returns the tenant to the node default.
  Invitation redemption works the same in both modes.
- A buildgates check that `Register` is in `publicverbs.Table` and is public
  on every transport.

## Ruling

The owner ruled each question as recommended (Tenant ruling 1873, item 461,
and the SPEC row text approved under ruling 979):

- Q1 A: `Register` creates a user account in an existing tenant; tenant
  creation stays with the platform operator.
- Q2 A: `tenants:set_registration`, self-scoped, plus
  `tenants:set_registration:cross` for platform operators.
- Q3 A: one `ErrRegistrationClosed` for an unknown, an inactive and an
  `invite_only` tenant.
- Q4 A: a gate-pending account is activated through the invitation path
  (re-invite, then `RedeemInvitation`).
- Q5 B: the system tenant is always `invite_only`;
  `SetTenantRegistrationMode` refuses `open` on it and the node default never
  applies to it.

The code on this row implements these rulings.
