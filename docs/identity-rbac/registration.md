# Registration policy

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> SPEC row `registration-policy` in [../SPEC.md](../SPEC.md).

Whether a stranger may create an account of their own in a tenant. The commands
are in [cli.md](cli.md#qrdb-register).

## Modes

| Mode | Meaning |
|---|---|
| `invite_only` | the default. No unauthenticated account creation: accounts come from admin create and from invitations |
| `open` | an unauthenticated caller may also create an account for themselves with `Register` |

Invitations work the same in both modes.

## Where the mode is set

1. **Node default:** `auth.registration_mode` (`invite_only` or `open`; empty
   means `invite_only`). Any other value fails configuration validation. It
   governs every tenant without a value of its own.
2. **Per tenant:** `tenant.TenantInfo.RegistrationMode`, in the replicated
   tenant record. Setting `inherit` clears it, so the tenant follows the node
   default again.

**The system tenant is always `invite_only`.** Setting `open` on it is refused
(`tenant.ErrSystemTenantRegistrationOpen`), and the node default never applies
to it. `tenant.EffectiveRegistrationMode` resolves the mode and fails closed.

| Surface | Set | Get |
|---|---|---|
| Go client (`Client.Tenants()`), every transport | `SetTenantRegistration` | `GetTenantRegistration` |
| REST | `PUT /v1/tenants/{id}/registration` | `GET /v1/tenants/{id}/registration` |
| QUIC | `tenant.SetRegistration` | `tenant.GetRegistration` |
| MCP | `qrdb_tenant_set_registration` | `qrdb_tenant_get_registration` |
| CLI | `qrdb tenant registration set` | `qrdb tenant registration get` |

Both answer the tenant's own value (`mode`) and the mode in force
(`effective`), so a reader can tell "inherited" from "set".

Setting needs `tenants:set_registration`, which a tenant Admin holds for its own
tenant; a platform operator sets another tenant's with
`tenants:set_registration:cross`. Reading needs `tenants:read`.

## `Register`

`Register` is a public verb of `publicverbs.Table`: the caller has no credential.

| Transport | Name |
|---|---|
| REST | `POST /v1/registrations` |
| gRPC, Unix | `Register` |
| QUIC | `user.Register` |
| MCP | `qrdb_register` |
| Embedded | `Register` |
| CLI | `qrdb register` |

The request carries the tenant, a username, a CSR, and optionally an email, a
display name, and a certificate with its chain over the CSR's key. It carries no
role or permission. The REST body fields are `tenantID`, `username`, `email`,
`name`, `csrPEM`, `certPEM` and `chainPEM`; the answer is `201` with `userID`,
`username`, `tenantID`, `pending` and, unless pending, `certificate`.

`service.RegistrationService.Register` is the only place the mode is read for
account creation; the transports decide nothing. In order:

1. An unknown tenant, one that is not active, one whose effective mode is
   `invite_only`, and a caller over the pre-auth rate limit all get the same
   `service.ErrRegistrationClosed` (permission denied; `403` on REST). The
   refusal does not tell a stranger which tenants exist.
2. The composer's `RegistrationGate`, if one is installed, admits or denies the
   request. A denial is a `*service.RegistrationDeniedError` (permission
   denied).
3. The account is created with exactly one role, the tenant's built-in `user`
   role. The tenant's user quota applies.
4. The credential is bound by the code `RedeemInvitation` uses: the tenant's CA
   signs the CSR, or the caller's own certificate is verified against the
   tenant's trust anchors. If this step fails, the account is deleted.
5. A `user.registered` audit event is written in the tenant's trail.

## The gate

A composer installs a `service.RegistrationGate` with `WithRegistrationGate`
(`sdk/go/node`, `pkg/server`) for checks go-qrdb does not own, such as email
verification or billing:

```go
type RegistrationGate interface {
	AdmitRegistration(ctx context.Context, req RegistrationRequest) (RegistrationDecision, error)
}

type RegistrationDecision struct {
	Pending bool
}
```

Any error denies the request. `Pending` creates the account pending, with no
credential bound; once the composer's check completes, it calls `InviteUser` for
that username and the user redeems the invitation. The gate cannot open an
`invite_only` tenant, because the mode is checked first.
