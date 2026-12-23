# Pluggable Authentication

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-10-23
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

<!--
Copyright 2026 Jeremy Hahn
Licensed under the Apache License, Version 2.0
-->

go-qrdb defines pluggable `Authenticator` and `Authorizer` interfaces in `pkg/auth/`. The default implementation extracts identity from mTLS client certificates; `auth.PeerCredentialAuthenticator` joins it when the Unix socket maps peer credentials to accounts. An embedding application can add its own authenticators.

## Interfaces

```go
type Identity struct {
    Subject   string // the account's immutable user id once resolved
    UserID    uint64 // the resolved account; 0 when none
    Username  string // the resolved account's current name
    TenantID  string
    Roles     []string
    Metadata  map[string]string
    // also Groups, RoleBindings, TenantOwner, ScopePermissions, Attributes:
    // see pkg/auth/auth.go
}

type Authenticator interface {
    Authenticate(ctx context.Context) (*Identity, error)
    Name() string
}

type Authorizer interface {
    Authorize(ctx context.Context, identity *Identity, resource, action string) error
}
```

## Default mTLS Authenticator

Extracts identity from TLS peer certificates:

| Field | Source |
|-------|--------|
| `Subject` | Certificate Subject CN, until the account is resolved (below) |
| `TenantID` | the SPIFFE ID URI SAN's trust domain, which must equal Certificate Subject OU[0]; a certificate lacking either, whose two disagree, or whose OU is the pinned cluster trust domain is refused (`*CertificateTenantError`), and the tenant must exist |
| `Roles` | Not set by the authenticator; the middleware fills them from the bound user record and its groups |

**Those fields SELECT the account; they do not prove it.** The authenticator
produces a claim, and `AuthMiddleware.finalizeIdentity` (`pkg/auth/middleware`) then decides whether
to believe it: an account with at least one SPKI `CertBindings` entry
authenticates only with a certificate matching one of them
(`*CertBindingNotPermittedError`, 401), while an account with none
authenticates on the CN and OU alone. The SPIFFE SAN is not exempt — the same
CA issues it. See
[../identity-rbac/architecture.md](../identity-rbac/architecture.md#what-a-certificate-actually-claims).

**Once the account is resolved, the Subject is its user id.**
`finalizeIdentity` calls `Identity.BindUser`, the one place a Subject is set
from an account: `Subject` becomes the account's immutable user id in decimal,
`UserID` that id, and `Username` its current name. A rename or an email change
moves neither the id nor anything keyed on it — the authorizer's cache, the
audit actor, the rate-limit bucket. A caller that resolves to no account keeps
the name its authenticator produced. An identity that arrives already carrying
a `UserID` is resolved by that id within its tenant, never by name; an
unresolved Subject shaped like a user id is refused
(`*UnresolvedUserSubjectError`, 401), so a certificate CN of digits cannot
pose as an account. `Identity.AccountName()` returns the account name for the
readers that want one (SQL grantee, ABAC `subject.name`).

**It also enforces certificate revocation, on every request.** A peer
certificate whose serial has been revoked is refused (`ErrCertificateRevoked`,
401 / `UNAUTHENTICATED`) before any identity is derived from it.

This lives here rather than in a TLS `VerifyConnection` callback on purpose: a
handshake hook fires once per connection, so on QUIC — one long-lived
connection carrying every request — a peer revoked mid-session would stay
authorised for the life of that connection. The authenticator runs per request.

| Outcome of the revocation check | Result |
|---|---|
| Revoked | 401 / `UNAUTHENTICATED`, no identity produced |
| The lookup failed | 503 / `UNAVAILABLE` — fails **closed**, and tells a legitimate caller to retry rather than that its credential is bad |
| No revocation state to read (barrier sealed) | admitted; the reachable surface is separately confined to the sealed-window allowlist |

Two authorization paths verify a peer certificate without ever running the
authenticator chain, and each applies the identical policy itself:

- The REST **on-behalf forwarding** path — a follower forwarding a write to the
  leader under a signed assertion. A revoked cluster node cannot forward.
- The **cluster key plane**, whose routes are on the public allowlist because
  they authorize by node identity plus the replicated placement table rather
  than by user RBAC. A revoked node cannot receive a tenant root key, and a
  leader will not seal one to a revoked recipient.

A NOT-REVOKED answer is cached for `auth.revocation_cache_ttl` (default `30s`),
which makes that value **the window during which a freshly revoked certificate
still authenticates** on a node that had already seen it; `0` disables caching.
A REVOKED answer is cached without expiry, because revocation in go-qrdb is a
one-way door. Detail:
[certificate-authority/architecture.md](../certificate-authority/architecture.md).

## Middleware Integration

The authenticator is wired into protocol middleware:

- **REST**: `pkg/auth/middleware/rest.go` extracts TLS peer cert, calls `Authenticate()`
- **gRPC and gRPC over the Unix socket**: `pkg/auth/middleware/grpc.go` extracts from gRPC TLS credentials; the Unix socket server applies the same middleware as TCP gRPC, never a local-trust bypass
- **QUIC**: `pkg/auth/middleware/quic.go`
- **MCP**: `pkg/auth/middleware/mcp.go`; bearer-token validation is an embedder authenticator ([embedder authenticators and authorizers](../identity-rbac/api.md#embedder-authenticators-and-authorizers))
- **MySQL / PostgreSQL**: `pkg/auth/middleware/sql.go`

## RBAC Authorizer

The `pkg/auth/rbac/` package implements the `auth.Authorizer` interface with role-based access control.

`RBACAuthorizer` (`pkg/auth/rbac/rbac.go`) resolves roles through a
`role.RoleServicer`, caches the resolved permission set per identity, and
optionally takes a stale-read role fallback and a tenant-aware scope
resolver.

### Behavior

- Loads the user's assigned roles through the `role.RoleServicer`
- Collects all permissions across the assigned roles (built-in roles use concrete `resource:action` grants; whole-segment wildcards like `resource:*` also match)
- Allows the request only when the requested `resource:action` is present, and denies otherwise (`PermissionDeniedError`). There is no superadmin role that skips the check — an unknown role simply grants nothing
- Refuses a share-holder certificate every permission and, under strict separation of duties, refuses an identity holding `so` together with `admin`
- Applies the permission's scope to a grant: a cross-scope permission needs a `system`-tenant identity, and every other scope needs the identity's tenant to be the request's target tenant (`ScopeTenantOnly` also refuses the `system` tenant)
- **SO deny-list (FIPS 140-3 AS10.03)**: an identity holding the `so` role is denied cryptographic operations regardless of any grant, and this runs before permissions are resolved. It covers the `keys:*` crypto verbs (`sign`, `encrypt`, `decrypt`, `verify`, `wrap`, `unwrap`, `derive`), hardware-token key use (`piv:use`), `dek:rewrap`, `vlog:sign_head`, and any resource whose action names a cryptographic primitive (`attest`, `quote`, `mac`, `kdf`, ...) -- including permissions contributed by a higher layer. Barrier lifecycle (`seal:unseal`, `seal:seal`) and issuance (`ceremony:sign_csr`, `certs:issue`) are the SO's own duties and are not denied
- **Permission cache**: a `sync.Map` caches resolved permissions per user with a configurable TTL (default 30 seconds) to avoid repeated store lookups on every request

## Auth Middleware

The `pkg/auth/middleware/` package provides protocol-specific middleware that wires authentication and authorization into the request path.

### AuthMiddleware

`AuthMiddleware` accepts one or more `Authenticator` implementations and an `Authorizer`. It tries each authenticator in order until one succeeds.

| File | Description |
|------|-------------|
| `middleware/grpc.go` | gRPC unary + stream interceptors that extract TLS peer state and invoke the auth chain |
| `middleware/rest.go` | REST middleware wrapping the HTTP dispatch mux |
| `middleware/rest_routes.go` | HTTP route to `resource:action` permission mapping |
| `middleware/grpc_descriptor.go` | gRPC method to `resource:action` permission mapping, read from the service descriptors |
| `middleware/quic.go`, `middleware/mcp.go` | The same chain for QUIC methods and MCP tools (`perm_registry.go`) |

### Auth Chain Flow

```
Request
  -> Extract TLS State (peer certificates)
  -> Authenticator Chain (mTLS -> next -> ...)
  -> User Lookup (AuthMiddleware.lookupUser)
  -> Lifecycle Check (reject any account not in lifecycle active)
  -> RBAC Authorization (Authorizer.Authorize)
  -> Handler
```

If any step fails, the request is rejected with the appropriate error: **401
Unauthorized** when the caller could not be authenticated, **403 Forbidden**
when an authenticated caller's grants do not cover a route that exists, and
**405 Method Not Allowed** (with an `Allow` header) when the path is a
registered API route but the method carries no registered permission — a wrong
verb, not an authorization failure.

The 405 is evaluated *after* authentication, so an anonymous caller gets 401
and never learns which verbs a path serves. A caller on a capability module's
own session-token plane reaches it as well: for a method that matches no route,
the module auth fallback is resolved from the path's owner rather than from one
verb of it. Full mapping:
[../api-server/api.md](../api-server/api.md#common-status-mapping).

## Admin Bootstrap

Admin bootstrap is owned by [`pkg/firstboot`](../../pkg/firstboot/firstboot.go). It is the canonical place where the system tenant, built-in roles, and the platform admin user are created. The package is reusable across qrdb, xkms, quicbaas, and any future binary in the stack — dependencies are passed by interface (`TenantCreator`, `RoleCreator`, `UserCreator`, `CertProvider`, `CertSigner`).

`firstboot.Initialize` checks its dependencies first, then runs these steps:

1. **System tenant**: Create the reserved `system` tenant via an internal-call context that bypasses the public reserved-id rejection.
2. **Built-in roles**: Register the five built-in roles (SO / Admin / Operator / User / Auditor) returned by `role.BuiltInRoles(tenantID)` under the system tenant. Under the standard posture (`Dependencies.SeparationOfDuties` false) it also registers the `owner` role, `role.OwnerRole(tenantID)`, which holds every permission; under strict separation of duties no such role is stored. Already-exists errors are tolerated so re-runs are idempotent.
3. **Admin user**: Create user `admin` in the system tenant with the role grant `Admin@system`, plus `Owner@system` under the standard posture; under strict separation of duties `Admin@system` is its only grant. The system-tenant rule in `pkg/auth/rbac` promotes the `Admin@system` grant to cross-tenant authority.
4. **Admin client certificate**: Issue an mTLS client certificate (the `CertSigner` signs the admin's CSR when `AdminCSRPEM` is supplied; otherwise the `CertProvider` generates the key pair) and bind its SPKI thumbprint to the admin, so the CLI can authenticate immediately after first start.
5. **System Security Officer** (when `Dependencies.SO` is set; strict separation of duties refuses to start without one): create an account holding the `so` role alone, bind its certificate and commit its PIN.
6. **Outcome check**: re-read the admin and refuse a required certificate binding that is missing.

Every step is idempotent. In raft mode the writes are replicated, and follower nodes observe the leader's writes and skip duplication on their own runs.

The function returns a `firstboot.Result` describing which artifacts were created in *this* run (the `*Created` flags reflect this run only, not the overall presence of the resource — useful for distinguishing a true first boot from a follower replay).

## go-xkms Integration

go-xkms registers its own `Authenticator` implementations through the embedder hooks below (`node.WithAuthenticators`, `AuthMiddlewareConfig.ExtraAuthenticators`). go-qrdb accepts any implementation of the interface.

## Embedder Hooks (OAuth 2.1 / custom authorizers)

The registration seams an embedding application uses to supply custom
authenticators and authorizers — including the MCP OAuth 2.1 discovery
surface (401 + `WWW-Authenticate`, RFC 9728 Protected Resource Metadata) —
are documented in
[embedder authenticators and authorizers](../identity-rbac/api.md#embedder-authenticators-and-authorizers).
qrdb defines the interfaces and transport plumbing only; token validation is
always the embedder's implementation.

## Embedder Service Principal

An embedding host such as go-xkms, go-quicbaas or go-trusted-platform does
work of its own through the node's embedded client: loading its CA state, its
stores and its signing keys. No end user is behind those calls. With
authentication on, a call that carries no identity is refused
(`qrdb/auth: unauthenticated`). The node therefore sanctions one principal
for that work:

```go
sdk.RegisterPermissionRoleGrant("xkms", sdk.PermissionCredentialsStore, sdk.PermissionCredentialsRetrieve)
n, _ := node.NewStandaloneNode(ctx, cfg, serverOpts, node.WithServicePrincipal("xkms"))
svcCtx, _ := n.ServiceContext(ctx) // identity "qrdb-service:xkms", system tenant
_, err := n.Client().Credentials().CredentialRetrieveBuffer(svcCtx, "ca-state")
```

| Property | How |
|---|---|
| Authority | Exactly the permissions registered under the principal's name, carried as `ScopePermissions` with no roles. The RBAC authorizer applies every rule (scope, the SO deny-list, ABAC) unchanged. There is no superuser and no bypass. |
| Denial | `*sdk.PermissionDeniedError`, like any other caller's |
| Audit | Every `auth.authorize` decision names actor `qrdb-service:<name>` |
| Network | Refused on every transport: `AuthMiddleware.finalizeIdentity` rejects an identity whose subject starts with `qrdb-service:`, or that carries the principal marker, with `*ServicePrincipalPresentedError` (unwraps to `ErrUnauthenticated`). The one network path is a delegation certificate a tenant's own CA issued to the principal: it then acts inside that tenant, never the system tenant (`Node.DelegatedContext`). Inside a tenant, the one in-process exception is the ceremony context below, which a strict-isolation tenant refuses |
| Forwarding | A call forwarded to another replica carries the `WithEmbeddedCaller` identity, never the principal |

### Inside one tenant: the ceremony set

A host that runs a tenant's WebAuthn ceremonies (go-xkms) acts inside that
tenant, not the system tenant, and may make three operations only: read a user, activate a pending user, record a login. None of
them changes a credential, and every other call made through `n.Client()`
is refused.

This context is the one exception to the rule that the principal acts in
a tenant only under a delegation the tenant issues (`Node.DelegatedContext`),
and it never applies in a strict-isolation tenant: a strict
tenant is never acted in from outside. A
tenant whose effective isolation policy is strict, by its own policy or by
the cluster floor (`tenant.EffectiveIsolationPolicy`), refuses the context
at mint and on every call, and go-xkms runs that tenant's ceremonies under a
delegation the tenant issues. The context binds no certificate at
activation: `ActivateWithCertBinding` is outside the set.

```go
sdk.RegisterPermissionRoleGrant("xkms", sdk.PermissionUsersRead, sdk.PermissionUsersEnable, permission.UsersRecordLogin)
tctx, err := n.TenantServiceContext(ctx, "acme") // "qrdb-service:xkms", tenant acme
u, err := n.Client().Users().GetUserByEmail(tctx, "acme", "alice@acme.test")
u, err = n.Client().Users().ActivatePending(tctx, u.ID)
err = n.Client().Users().(interface {
	RecordLogin(context.Context, uint64, time.Time) error
}).RecordLogin(tctx, u.ID, time.Now()) // the embedded transport's RecordLogin
```

| Operation | Method | What it does |
|---|---|---|
| Read a user | `GetUser`, `GetUserByEmail` | Read one user of the tenant by id or by email. The reply carries `ID`, `Email`, `Name`, `TenantID`, `Lifecycle` and `AuthMethods` only: no bindings, roles, attributes, factors or timestamps |
| Activate a pending user | `ActivatePending` | Pending to active, conditionally; any other lifecycle state is refused with `*AccountNotPendingError` |
| Record a login | `RecordLogin` (embedded) | Authorized under `users:record_login`. Raises the user's `LastAuth` (never backwards) and writes nothing else. The time is the server's: a zero time records now, and a time later than now is clamped to now, so a caller cannot pin the mark in the future. Only an active account records a login: a pending, suspended, locked, disabled or deleting one is refused with `*transport.AccountNotActiveError` and nothing is written |

| Property | How |
|---|---|
| Authority | The principal's grants intersected with a fixed ceiling, `users:read`, `users:enable` and `users:record_login` (`permission.UsersRecordLogin`, for `RecordLogin` only); `users:update` and `users:add_cert_binding` are not in it. A wildcard grant (`users:*`, `*:*`) yields the concrete ceiling permissions it covers, no more. The ceiling is not configurable; the embedded transport refuses a ceremony method whose permission the intersection lacks before any authorizer runs, so an ABAC allow policy cannot widen it, and the authorizer still checks each operation's own permission |
| Everything else | Every other call made through `n.Client()` (the embedded transport) is refused with `*node.CeremonyOperationRefusedError` (`errors.Is` `ErrCeremonyOperationRefused`) before it runs, whatever the principal holds: `UpdateUser`, `EnableUser` and `ActivateWithCertBinding` included (no credential is bound or changed), every role call, `GetUserByUsername`, list, create and delete. No field other than `LastAuth` is written, the fields next to it (display name, email, username, lifecycle, auth methods, attributes) included |
| Scope | An ordinary tenant-scoped identity: the authorizer's existing checks refuse another tenant. No bypass |
| Refusals at mint | `ErrNoServicePrincipal` with no principal; `*service.DataPlaneRecyclingError` while the data plane is rebuilt; `*node.TenantServiceContextError` for an empty, invalid, system, reserved, unknown or not-active tenant, for a tenant whose effective isolation policy is strict (cause `node.ErrTenantServiceContextStrictTenant`; the check fails closed when the cluster floor cannot be read), or when the principal holds no grant of a ceremony operation |
| Per-call re-check | The embedded transport re-checks before every call: past the context's fixed lifetime (two minutes) once the tenant is no longer active, or once its effective isolation policy has become strict, the call is refused with `*node.TenantServiceContextError` (cause `ErrTenantServiceContextExpired` for an expiry, `ErrTenantServiceContextStrictTenant` for a strict tenant), so a tenant suspended or made strict mid-ceremony refuses the next call. Each ceremony takes a fresh context. A hand-built ceremony identity with no check fails closed (`auth.ErrCeremonyCheckMissing`) |
| Audit | Actor `qrdb-service:<name>`, in that tenant's trail; each decision carries `principal_kind` = `tenant-service-ceremony` (`auth.PrincipalKindMetadataKey`, `auth.TenantServiceCeremonyKind`). Every refusal before authorization (a method outside the set, a grant not held, a context past its lifetime, a tenant no longer active, a tenant overridden after mint) is recorded too, as action `auth.ceremony`, result denied, with the marker, the `method` and the `reason`. The trail fails closed: with no audit logger wired, or when the write fails, the call is refused whatever the operator's audit-failure policy (`*middleware.CeremonyUnauditedError` for no logger, wrapped in `*audit.GateError`; a refusal that could not be recorded is returned joined with that cause) |
| Tenant | Fixed at mint: a context whose tenant is re-scoped or stripped afterwards is refused with `auth.ErrCeremonyTenantOverridden` |
| Forwarding | Never forwarded to the leader: on a follower the replica forwarding path refuses a ceremony identity with `*CeremonyOperationRefusedError` rather than reach the leader as the embedded caller |
| Network | Refused when presented, like every service-principal identity (`*ServicePrincipalPresentedError`) |
| Modes | Standalone and raft alike |

The engineering contract is in
[../api-server/engineering.md](../api-server/engineering.md#service-principal).
