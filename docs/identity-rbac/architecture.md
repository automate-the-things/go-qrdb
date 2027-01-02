# Identity and RBAC — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.

Users, roles, the permission vocabulary, and the single policy decision point
that authorizes every request on every transport.

## Problem

Every capability in the store needs an answer to "may this caller do this?", on
six transports, for two dozen subsystems. Answering it in each subsystem
produces two dozen slightly different answers. Answering it against a
per-transport model produces six.

## Shape chosen

**One identity model, one permission vocabulary, one PDP.**

```
mTLS certificate  →  identity (CN=username, OU=tenant, SPKI thumbprint)
                  →  user record (RoleIDs + RoleBindings + Attributes)
                  →  RBAC PDP  →  allow / deny on a resource:action permission
```

- **Authentication is passwordless mTLS.** The certificate *is* the credential.
- **Permissions are `resource:action` strings**, registered in one global
  registry with categories for UI rendering.
- **The PDP is single.** Every transport handler resolves the same permission
  constant against the same decision point.

### One authentication chain, with consumer authenticators placed in it

Authentication is one ordered, first-success-wins list of authenticators,
built once per node by `wiring.BuildAuthMiddleware` and shared by every
transport — REST, gRPC, gRPC over a Unix socket, native QUIC, MCP, MySQL,
PostgreSQL, and the embedded client's forwarding caller. The first
authenticator that returns an identity decides the request; nothing after it
runs. qrdb ships one authenticator, mTLS. A composer adds its own
(`node.WithAuthenticators`, or `AuthMiddlewareConfig.ExtraAuthenticators` for a
composer that wires the middleware itself) and names, for each, a position:

| Position | Chain | A request presenting a valid client certificate and the consumer's credential |
|---|---|---|
| `ChainBeforeMTLS` | consumer…, mTLS | is decided by the consumer authenticator; one it declines falls through to mTLS |
| `ChainAfterMTLS` | mTLS, consumer… | is decided by mTLS; the consumer authenticator never runs for it |
| `ChainReplaceMTLS` | consumer… (mTLS removed) | is decided by the consumer authenticator; a certificate alone authenticates nobody |

Positions combine: `auth.AuthenticatorChain` lays out every
`ChainBeforeMTLS` placement, then mTLS — or, when any placement is
`ChainReplaceMTLS`, those placements in its slot — then every `ChainAfterMTLS`
placement, each group in registration order.

**Why the position is the composer's to state.** A host that adds bearer
authentication with its own checks — token binding, revocation, audience —
needs those checks to run on every request that carries its bearer. Placed
after mTLS, they never run for a request that also presents a client
certificate, because mTLS has already decided it. Placing the bearer before
mTLS, or in its place, is how the host's checks become the deciding ones.

**Replacing mTLS leaves TLS in place.** `ChainReplaceMTLS` removes only the
mTLS authenticator's decision. Every listener still terminates TLS, still
verifies any client certificate presented against its CA pool, and still hands
the verified connection state to the chain (`auth.TLSStateFromContext`), where
the replacing authenticator may read it — to bind a bearer to the certificate
that carried it, for instance. The on-behalf forwarding path between cluster
nodes is not part of this chain and is unaffected.

**What is refused at construction.** The zero `ChainPosition` is not a
position, so a placement that never chose one fails node construction with
`*auth.InvalidChainPositionError`, as does any value outside the three.
`ChainReplaceMTLS` with no authenticator anywhere in the chain fails with
`*auth.EmptyAuthenticatorChainError`: a chain no request can pass is a wiring
bug, not a posture.

**What was rejected.** A mode in which every authenticator must agree. The
chain stays first-success-wins; a composer that wants its checks applied to
certificate-bearing requests places its authenticator ahead of mTLS or in its
place, rather than qrdb running a second, conjunctive chain beside the first.

**An authenticator says who, never what** (SPEC `authz-claim-roles`). An
authenticator — qrdb's mTLS, a consumer's bearer, a capability module's REST
fallback (the JWT plane go-xkms's FIDO2/PIV logins mint) — establishes the
caller's `Subject`, `TenantID` and metadata. The `Roles`, `RoleBindings`,
`Attributes` and `TenantOwner` it returns are discarded by `finalizeIdentity`
before anything else; a role list read from a token's claims is never an
authorization source, and there is no claim-to-role mapping. The roles an
identity is authorized on are the `RoleIDs` and `RoleBindings` of the go-qrdb
user record it binds to. A subject with no record, a tenant whose IAM is
sealed and a node with no user store configured all carry no roles: RBAC
default-denies them and only the `IdentityGated` surface stays reachable.

### The Unix peer-credential authenticator

A local process on the Unix socket can be identified by the kernel rather than
by a certificate. When `unix.peer_credentials` lists any mapping, the node
installs a second qrdb authenticator, `peercred`, **last** in the chain: after
mTLS and after every consumer placement, so a certificate or a consumer
credential presented on the socket still decides the request first.

- **Where the credential comes from.** On Linux the Unix listener reads
  `SO_PEERCRED` (uid, gid, pid) from each accepted connection before the TLS
  handshake and carries it with the connection; the gRPC interceptors put it
  in the request context (`auth.WithPeerCredential`). Only the Unix transport
  sets it, so on every other transport the authenticator declines. A decline
  never masks an earlier method's error in the chain: an mTLS
  revocation-lookup failure stays 503 / `UNAVAILABLE`. Other platforms carry
  no peer credential.
- **A mapping names an account, never a role.** A mapping takes a uid, or a
  primary gid, to a tenant and username. A uid match wins over a gid match.
  The bound identity is filled from the stored account like every other
  identity, so the account's roles decide through the one PDP. A mapped
  account that does not exist, or was deleted, is refused
  (`peer_credential_account_missing`, `UNAUTHENTICATED`), so no policy, an
  ABAC `subject.authenticated` allow included, can admit it. While the
  tenant's IAM is sealed the account cannot be checked, so the peer is
  refused with the retryable sealed answer (`*middleware.StoreUnavailableError`
  wrapping `tenant.ErrTenantSealed`), not admitted unenriched to the
  sealed-window barrier status/unseal fallback as other methods are. An
  account whose `auth_methods` are set must list `peercred`.
- **An unmapped peer is refused.** A peer whose uid and gid match no mapping
  is refused with `peer_credential_unmapped` (`UNAUTHENTICATED`). With no
  mappings the authenticator is not installed at all.

**Why last.** The peer credential is ambient: every request on the
connection carries it whether the caller meant to use it or not. Placed ahead
of mTLS, it would decide a request that also presents a certificate for a
different, perhaps more privileged, identity. Last, it only decides requests
nothing else claimed.

**What was rejected.** Mapping a uid or gid straight to roles. That would be
a second source of grants outside the account store, invisible to role reads
and to the role-assignment audit trail.

### Identity mapping

| Certificate field | User field | Role |
|---|---|---|
| Subject CN | `Username` | unique identity within a tenant |
| Subject OU (the first) | `TenantID` | tenant isolation boundary; must agree with the SAN |
| SPIFFE ID SAN's trust domain | `TenantID` | tenant isolation boundary; must agree with the OU |
| SHA-256(SubjectPublicKeyInfo), base64url | `CertBindings[].Thumbprint` | **the authoritative mTLS identity** — `User.MatchesCert(cert)` |

**A tenant is a SPIFFE trust domain, and a certificate names it twice.** A
tenant's principal is `spiffe://<tenant>/<kind>/<name>`, kind `user` or `svc`:
the trust domain is the tenant ID verbatim. The first Subject OU and that trust
domain must both be present and must agree; there is no fallback from one to
the other. A certificate that names no tenant is under the cluster trust
domain (`auth.cluster_trust_domain`), and no tenant may be the cluster trust
domain, so no tenant shares the cluster's trust bundle. Tenant creation
enforces both halves: an ID that is not a valid trust domain, or that equals
the cluster trust domain, is refused before anything is written
(`*tenant.TenantTrustDomainError`; see
[multi-tenancy/architecture.md](../multi-tenancy/architecture.md#the-tenant-id-is-a-trust-domain)).
A certificate missing either name,
whose two names disagree (which is how a foreign trust domain presents), whose
OU names the cluster trust domain, or with no OU and a SAN under a foreign
trust domain is refused (`*auth.CertificateTenantError`). So is one whose two
names agree on a tenant that was never created or has been deleted
(`*auth.UnknownTenantError`): a trust domain names a tenant only while that
tenant exists. The system tenant always exists. Both of qrdb's CAs
always issue the pair and refuse to mint one whose SAN would disagree with its
OU. See
[../certificate-authority/](../certificate-authority/architecture.md#how-an-issued-certificate-names-its-tenant).

**The thumbprint is computed over the public key, not the certificate.** A
renewed certificate for the same key produces the same thumbprint, so bindings
survive renewal — which is what makes certificate rotation an operation rather
than a re-enrolment.

### The Subject is the user id

Once a request resolves to an account, its identity's `Subject` is that
account's **immutable user id**, in decimal — not the username, and not the
email. `auth.Identity.BindUser` is the one place it is set, from
`AuthMiddleware.finalizeIdentity` on the network transports, the on-behalf
assertion a forwarding node carries, and the embedded login ceremony
(`FinishLogin`, after any `node.WithIdentityHydrator` hydrator has run, so a
hydrator cannot name the account). `UserID` carries the same id and
`Username` the account's current name; `Identity.AccountName()` returns that
name for the readers that want one.

So every reader keyed on the Subject — the authorizer's decision cache, the
audit `actor`, the rate-limit bucket, an import session's owner, the enroller
recorded on a barrier or ceremony — names the account by an id that a rename
or an email change does not move. A caller that resolves to no account (a
holder certificate, a certificate naming no account under a non-`required`
binding policy) keeps the name its authenticator produced; one whose
unresolved Subject is shaped like a user id is refused
(`*middleware.UnresolvedUserSubjectError`, 401), so a CN of digits cannot pose as one.

The certificate CN still **selects** the account by its username. After a
rename, a certificate naming the old username selects nothing; re-certify the
same key under the new name and its SPKI binding carries over unchanged.

### Tenant ownership is a typed field

`auth.Identity.TenantOwner`, and its projection
`transport.Identity.TenantOwner` (JSON `tenantOwner`), say whether the
identity holds the **`admin`** system role of its own `TenantID`. Consumers
authorize on this field. Exactly one function decides it:
`role.IsTenantOwner`. That function collects the identity's role ids, plus its
role bindings in `TenantID` (bindings in any other tenant are dropped), and
asks `role.HoldsSystemRole` whether one of them is the id the role store
persisted for that tenant's `admin` role. It compares by id and never by name. A
built-in role can be neither renamed nor deleted, and no custom role can be
renamed to `admin`, so no rename can turn a role into the owner role. An
unseeded tenant has no owner. A missing role store or a store error is
returned to the caller and is never read as "not owner".

The step that establishes the identity sets the field:

| Path | Where it is set |
|---|---|
| Embedded login, `FinishLogin` | the identity hydrator. The default hydrator calls `role.IsTenantOwner` over the transport's role service and refuses the login without one. Every `WithIdentityHydrator` implementation must set the field from the same function, after its role set and `TenantID` are final. `FinishLogin` enforces that before it issues a bearer: it calls `role.IsTenantOwner` again over the transport's role service and refuses the login with that call's error (a missing role service included) or with `HydratorTenantOwnerMismatchError` when the hydrator's value differs. |
| Embedded `LoginClient.ResolveIdentity`, `SessionClient.ResolveIdentity` | carried by the session the issuer minted at login, projected by `identityToTransport` |
| Network transports (REST, gRPC, QUIC, MCP, unix socket) | the auth middleware, on every authenticated request, for mTLS, bearer and service principals alike, and for a tenant-issued delegation, presented, forwarded or bound in-process by `AuthenticateDelegation`. It clears whatever the authenticator or delegation verifier claimed, then calls `role.IsTenantOwner` over the role store given to `WithRoleResolver`. An on-behalf request is decided for the asserted caller on the serving node, never carried in from the forwarder. A delegated identity holds no role, so it is never its tenant's owner. No wire type returns the identity to the caller; server-side consumers read it from the request context. |

`identityToTransport` is the only function that produces a `transport.Identity`,
so every embedded projection agrees. The reverse mapping, `identityToDomain`,
used when a caller hands an identity back for `Authorize` or `ListPermissions`,
never takes `TenantOwner` from that input. The module's own authorizer does not
read the field either: it decides from roles and grants.

Because the value is computed when the identity is established, its lifetime
follows the path. On the network transports the identity is established per
request, and the role store is read uncached each time, so a demotion or
promotion takes effect on the caller's next request. On the embedded login it
lives as long as the session bearer, as the role set does, and a demotion or
promotion shows at the next login.

The network decision fails closed. A middleware built without a role store
refuses every authenticated request, and `wiring.BuildAuthMiddleware` refuses to
build one without a `RoleService`, even when an `Authorizer` is supplied. A
role-store error refuses the request with `TenantOwnerUnresolvedError`, classed
`AuthFailureUnavailable`: retryable, 503 on REST, `UNAVAILABLE` on gRPC, and
each transport's unavailable status elsewhere. It is never read as "not owner". For the system tenant alone, a failed read is
retried once against the stale-read store given to `WithRoleResolverFallback`.
A sealed tenant is not retried. `Metadata` never carries ownership. A system-tenant
identity's `TenantOwner` refers to the system tenant alone and grants no power
in any other tenant.

### What a certificate actually claims

The three fields above are not equally trusted, and the difference is the whole
of mTLS security here:

| Field | What it is |
|---|---|
| Subject CN, Subject OU, SPIFFE tenant SAN | **an assertion by the CA** about who this certificate is for. They select WHICH account the login is attempted against. |
| SPKI thumbprint | **proof of possession**, established by the TLS handshake itself. The peer signed with the private key; nobody else could have. |

So the CN and the OU say who the holder claims to be, and only the thumbprint
says who the holder demonstrably is. An account is **enrolled** when it has at
least one `CertBindings` entry, and enrolment is what makes the difference
load-bearing:

- **An enrolled account authenticates only by possession.** The certificate is
  matched against the account's bindings with `User.MatchesCert`, which is
  SPKI-based and expiry-checked. A certificate whose CN and OU name that
  account but whose key it never enrolled is refused — even when the
  certificate is validly signed by the cluster CA, and even when its OU and
  SPIFFE SAN agree. **The SAN carries no extra weight: it is issued by the
  same CA as the OU.**
- **An unenrolled account authenticates by the CA's assertion alone**, under
  the `enrolled` policy below. An empty binding set
  states no restriction, the same statement an empty `AuthMethods` makes.

**Enrolment narrows; withdrawal can widen.** The first binding closes an
account from "any certificate the CA signed naming it" to "only these keys".
Withdrawing the LAST one reopens it to the former. The two directions are
therefore separate authorities — `users:add_cert_binding` and
`users:remove_cert_binding` — rather than one "manage bindings" grant, because
a grant that lets a caller tighten an account's admission must not silently let
them loosen it.

**Withdrawal is not certificate revocation.** Revocation refuses a
*certificate*; a binding is over the *key*, and outlives every certificate
issued for it. A re-issue for the same key therefore authenticates again until
the binding is withdrawn — so withdrawal is the remediation for a compromised
key, and revocation is not. They stay independent operations: coupling them
would make a routine rotation's revoke silently unenrol the key it is rotating.

**An expired binding is not a withdrawn binding.** Expiry makes one binding
inert (`MatchesCert` is expiry-checked) while leaving the set non-empty, so the
account stays closed and authenticates on its other keys. Withdrawal removes
the entry, and when it was the last one the set becomes empty and the account
reopens. Both are correct; they are not interchangeable.

**By default this is fail-closed per FLEET** (`auth.mtls_binding_policy:
required`): FedRAMP, HIPAA and PCI DSS 4.0 require
possession-based authentication of every account, not only the ones an
operator happened to enrol. `auth.mtls_binding_policy: enrolled` is the
explicit, visible opt-out for a fleet still migrating — it does NOT meet those
controls, because an account with no bindings under it is exactly as
impersonable as the CA's issuance paths make it. Every composition in this
module (`qrdbd`, `sdk/go/node`, embedded) enrols the bootstrap admin's
certificate as part of first boot, so the default does not lock a fresh node
out of itself; see "The fleet-wide posture" below for how.

### The fleet-wide posture: `auth.mtls_binding_policy`

A fleet still migrating accounts onto certificate enrolment can say so, and
have the server relax to match:

| `auth.mtls_binding_policy` | An account with bindings | An account with none | A certificate naming no account |
|---|---|---|---|
| `required` (default) | admits only a matching, unexpired key | **refused** — `*CertBindingRequiredError`, 401 | **refused** — `*CertBindingRequiredError`, 401¹ |
| `enrolled` (non-compliant opt-out) | admits only a matching, unexpired key | admits on the CA's assertion | admits, unenriched — no roles, so RBAC denies |

¹ Except a holder certificate, which this column would otherwise describe: it
names no account by design, so it is excepted from the refusal under BOTH
postures — see "What `required` does not reach" below.

Under `required` **possession is the only way a certificate identifies anyone**:
an unguarded issuance path cannot mint an identity for an unenrolled account,
because no unenrolled account admits a certificate. An unrecognised value fails the boot rather than
resolving to either posture.

**`required` boots into "awaiting admin credential" rather than locking the
admin out, or refusing to boot, outright.** The bootstrap admin (`admin` in
the `system` tenant) must exist and hold at least one unexpired binding for
the node to serve normally; when it does not, the node comes up anyway,
serving ONLY ceremony status and ceremony-initialize (the admin-credential
retry) — every other request is refused with
`*middleware.AwaitingAdminCredentialError` until a certificate binds, with no
restart required once it does (`firstboot.AwaitingAdminCredentialProbe`,
`firstboot.WatchForAdminBound` — see
[../firstboot/architecture.md](../firstboot/architecture.md)). This posture
is decided in two places, because two different layers create the admin:

- **`firstboot.Initialize`** does not refuse when it would create an admin
  it cannot bind (no `CertBinder`, or no admin certificate path): that is
  the ordinary "awaiting" case. It refuses outright, before writing
  anything, for a genuine wiring bug — a credential path configured with no
  way to bind it at all — and for a lifecycle or permitted-method block no
  certificate could fix regardless.
- **The composer**, after first boot, calls `firstboot.VerifyAdminCertBinding`
  and lets its result decide the "awaiting" posture rather than refusing to
  start. The daemon does this on every boot, reading the admin through the
  **linearizable** store: a follower's StaleRead copy may not yet hold a
  binding the leader enrolled, and judging it would wrongly enter "awaiting"
  on a boot that should serve normally. A read that cannot be served yet is
  retried for up to 30 seconds (`firstboot.VerifyAdminCertBindingWithin`),
  and only a lookup FAILURE (not a verdict) logs and serves normally
  rather than entering "awaiting" over an infrastructure fault alone. **The
  daemon's own first boot DOES wire a `CertBinder`**
  (`firstboot.UserCertBinder` over its own user store) and an
  admin certificate path (the one `qrdb init` resolved through
  `--admin-csr`/`--admin-cert`/generate, carried from the ceremony to first
  boot through the replicated system store), so a fresh daemon under the
  `required` default serves normally rather than entering "awaiting" at all.
- **The SDK node** checks at start the same way (with the same bounded
  wait), and re-checks immediately after `Node.FirstBoot`/
  `Node.FirstBootWithCeremony` runs, so a node whose first boot just created
  the admin unbound enters "awaiting" in the same call rather than needing a
  restart. `Node.FirstBoot` runs first-boot under the node's own policy —
  raising, never lowering, what the embedder passed — and verifies the
  result against the store the node authenticates with.

**Only `Node.FirstBoot`/`Node.FirstBootWithCeremony` re-decide "awaiting"
immediately on an embedded node.** An embedder that calls
`firstboot.Initialize` (or the SDK's `FirstBootInitialize`) directly, without
going through one of those two methods, can create an admin with no binding
inside a node that is already serving; that node admits nobody by
certificate but does not enter "awaiting" either, since nothing told its
probe to re-check, until it is restarted, when its start check correctly
finds the now-existing, now-unbound admin and enters "awaiting" then.
Embedders should bootstrap through `Node.FirstBoot` or
`Node.FirstBootWithCeremony` to get that reconciliation without a restart.

**First boot runs after the cluster isolation floor.** The daemon starts its
feature gate, waits for the features the floor needs
(`lifecycle.IsolationFloorFeatures()`), sets the floor, and only then runs
first boot and serves (`preBootOrder.run` in `cmd/qrdbd/start_order.go`). The
floor wanted is `tenant.isolation_policy`, forced to `strict` in FIPS 140-3
mode; a FIPS daemon that cannot confirm `strict` within
`lifecycle.IsolationFloorWait` exits with
`lifecycle.IsolationFloorUnconfirmedError` before first boot. The embedded
node runs the floor step at the start of `Node.FirstBoot` and
`Node.FirstBootWithCeremony`, before first boot, and returns the same error
from them; it wants a floor only in FIPS mode. An embedder that calls neither
FirstBoot entry runs no floor step. Joiners and restarts read the stored
floor: a floor already at the wanted value is kept without waiting.

**The same posture guards the admin at runtime.** Under `required`, every user
store the daemon and the SDK node build (`user.WithBootstrapAdminBindingRequired`,
applied through `lifecycle.UserStoreOptions`) refuses every change that would
leave the bootstrap admin unable to log in by certificate: deleting it,
renaming it, moving it to a lifecycle state that cannot authenticate, dropping
`mtls` from its permitted methods, or leaving it with no live binding —
whichever verb makes the change. The refusal is
`user.BootstrapAdminLockoutError`, on every transport, so a running node
cannot be talked into the state its next boot would refuse.

The guard is judged on the whole resulting record inside the store's
conditional write (`updateUserAt` for every update, the binding verbs among
them; `DisableUser`; `DeleteUser` before it marks the record), against the
version the write is conditioned on, so two changes that are each safe alone
cannot both commit. It refuses a change only when it breaks a requirement the
admin currently meets. That keeps repair possible, and it means an admin
already locked out by the clock — its last key expired — is not rescued by the
store: the recovery path is to set `auth.mtls_binding_policy: enrolled`,
restart, enrol a key, and return to `required`.

The admin is identified the way the boot check finds it — `admin` in the
`system` tenant — evaluated on the record as committed, before the change. A
rename is therefore itself refused, so under `required` the admin cannot stop
being the admin, and the username index keeps any other account from taking
the name. It is also the `System` user: first boot creates it with
`System: true` (and promotes an existing admin record that lacks it), so
`DeleteUser` refuses it whatever the binding policy.

**A live binding is not the whole check.** The boot check also refuses an admin
whose lifecycle state does not permit a login (`AdminBindingCannotAuthenticate`)
and one whose permitted-method policy excludes `mtls`
(`AdminBindingMTLSNotPermitted`): either locks the admin out as surely as a
missing key.

Every successful check also records the admin's deadline:
`qrdb_auth_admin_cert_binding_not_after_timestamp_seconds` — the Unix time at
which the admin's last live binding expires, `+Inf` when one never expires —
and a `WARN` naming the remedy once it is under 30 days away. Under `required`,
that moment is when the node stops being able to boot. It is refreshed by every
boot check and by every committed change to the admin (it drops to `0` when the
admin is deleted, which only `enrolled` allows), and it is a timestamp rather
than a countdown so it stays true in between. The warning is the `required`
posture's: a store built without the option refreshes the metric but does not
warn, and a store logs it through its own logger (`user.WithLogger`). Alert on
the metric against the current time:

```
qrdb_auth_admin_cert_binding_not_after_timestamp_seconds - time() < 30 * 86400
```

A failure to *read* the admin while checking also refuses the boot: the posture
cannot be shown to hold, and starting anyway is the lockout the check prevents.

**What `required` does not reach**, stated rather than implied:

- **Forwarded on-behalf assertions and a capability module's session-token
  plane.** They present no certificate of the subject's — the certificate on
  those connections belongs to the forwarding node or the module — so there is
  nothing to compare. The origin node enforces the posture where the subject's
  certificate was presented; a fleet must therefore set the same value on every
  node.
- **A sealed tenant's IAM window.** While a dedicated-isolation tenant's barrier
  is sealed its user records are unreadable, so no binding can be checked; the
  identity proceeds unenriched to the `IdentityGated` barrier surface exactly as
  under `enrolled`. Refusing it would make the tenant's own unseal unreachable
  by certificate.
- **A holder certificate.** `auth.mtls_binding_policy` names an ACCOUNT's
  certificate enrolment, and a share holder (`auth.IsHolderIdentity`, a
  Security Officer or custodian the ceremony CA signed — see
  [../ceremony/architecture.md](../ceremony/architecture.md)) is by design
  never an account: it has no user record and no binding to check, so the
  posture's rationale does not reach it. It is ALWAYS admitted, with no roles,
  regardless of `required`/`enrolled` — the same as every certificate login no
  account resolves to, it still reaches only the `IdentityGated` surface
  (share claim begin/complete, quorum begin/submit). RBAC refuses it every
  other permission on its empty role set, holder or not — **including officer
  registration itself**: enrolling a NEW holder (`seal:officer_register`,
  `tenant_barrier:officer_register`, `databases:officer_register`) is a real,
  registered RBAC permission requiring an `admin` or `so` role
  grant, never `IdentityGated`, on every transport. A holder certificate can
  only ever complete its own enrolment or claim its own share; it cannot
  register another holder. Its binding for the verbs it CAN reach is the
  ceremony/officer roster, checked by thumbprint at the handler layer — a
  holder-shaped certificate for a username never enrolled through officer
  registration authenticates exactly like an enrolled one and is refused when
  it tries to claim, at that roster check, not here.
- **Non-certificate methods.** The posture is about certificate logins; other
  methods are governed by the account's permitted-method policy.

**Migration and rollback.** `required` is
the default, so a FRESH fleet needs no migration at all — every composition
enrols the bootstrap admin as part of first boot, and every other account is
enrolled the ordinary way (`POST /users/{id}/cert-bindings`) before it ever
logs in. An EXISTING fleet with unenrolled accounts sets
`auth.mtls_binding_policy: enrolled` explicitly first — the
pre-flight is listing the accounts whose `cert_bindings` are empty (see
[user.md](user.md#moving-a-fleet-to-required-certificate-enrolment)) — enrols
every one, then removes the explicit `enrolled` setting (or sets `required`
explicitly) on every node. Rolling back to the non-compliant opt-out is
setting `enrolled` and restarting; nothing is migrated in either direction,
because the policy is read at boot and stored nowhere.

**The consequence for certificate issuance** is that every path that mints a
certificate remains security-relevant for unenrolled accounts — an unguarded
one hands out an identity, not merely a misfiled certificate. Enrolment is what
contains that, one layer below issuance: see
[../certificate-authority/](../certificate-authority/architecture.md).

The check runs in `auth/middleware.finalizeIdentity`, the single funnel every
authenticated identity crosses on every transport, beside the lifecycle and
permitted-method gates. It applies only where the presented credential IS the
certificate on the connection: a forwarded on-behalf assertion and a capability
module's own session-token plane reach that funnel with no observable method,
and the certificate on those connections belongs to the forwarding node or the
module, not to the subject.

### Three authorization inputs on one user

| Field | Model | Meaning |
|---|---|---|
| `RoleIDs` | RBAC, system-scoped | roles held globally |
| `RoleBindings` | RBAC, own tenant only | `{RoleID, TenantID}` — additive to `RoleIDs`; `TenantID` must be the user's own tenant |
| `Attributes` | ABAC | key/value pairs evaluated by policy |

**A binding names only its holder's own tenant.** A binding naming any other
tenant is refused on write on every transport and by the store, for a
system-tenant user as for any other, so no binding grants anything outside
its holder's tenant. A tenant's own administrators act only in their tenant.
**Known gap:** a system-tenant `admin` can administer a tenant's users
and roles — the routed services resolve a system-tenant caller into the
tenant it names, and the system-tenant scope rule admits it there.

All three fields influence an authorization decision. `finalizeIdentity`
carries `RoleIDs` (as the identity's `Roles`), `RoleBindings` and
`Attributes` onto the authenticated identity. The user store is the only
source of all three: whatever the authenticator carried in is always cleared, and the store's current state
replaces it, so a withdrawn binding or a cleared attribute stops applying on
the next request — including when the record is not found, the tenant is
sealed, or no user store is configured at all (then the identity carries
none). `rbac.RBACAuthorizer.Authorize` (`pkg/auth/rbac`) resolves `RoleIDs` in the identity's own tenant and, separately,
resolves any `RoleBindings` entry whose `TenantID` equals the tenant the
check targets, in THAT tenant, then unions the two permission sets — a
binding for tenant A grants there and nowhere else. The FIPS 140-3 SO
deny-list and the strict separation-of-duties Owner strip both apply to the
effective role set: a bound SO role is denied exactly as a directly held
one, and a bound Owner role is stripped in the tenant that issued it.

`Attributes` reaches `pkg/auth/abac` in its own namespace
(`subject.user_attrs.<key>`, or a `user_attrs.<key>` match key), never in
the authenticated one (`subject.attrs.<key>`) that certificate fields and
token claims populate, so an attribute written to a user record can never
satisfy a policy written against an authentication-derived value of the same
name. See [../auth/abac.md](../auth/abac.md#tenant-scoping).

**Which tenant a request is authorized in.** Every transport, the embedded
one included, makes its entry permission check in the caller's own tenant —
the tenant the authenticated context is bound to. There is no route-level
re-targeting to a tenant the request names. For a caller outside the system
tenant, a request naming another tenant's user or role finds nothing (the
routed services hide it), and one naming another tenant outright (`tenantID`
on a create or a list) is refused with `tenant.CrossTenantDeniedError`. A
system-tenant caller is routed into the tenant it names; that is the known
gap above. An operation whose handler acts on a tenant
the request names — a per-tenant barrier operation, a tenant's own record,
certificate issuance and revocation, an audit query, enabling encryption —
re-checks its permission in that tenant at the handler.

Writing `RoleIDs`, `RoleBindings`, or `Attributes` — on `CreateUser` for
`RoleIDs`, on `UpdateUser` for all three — requires `roles:assign` in
addition to the route's own `users:create`/`users:update` permission, on
every transport including embedded, which authorizes through the node's own
`AuthMiddleware`. The check targets the tenant the record lives in (read from
the record on update, the effective create tenant on create). After it, a
`RoleBindings` entry naming any tenant other than the user's own is refused
with `user.RoleBindingTenantError`, with or without RBAC. Every
referenced role is validated to exist and to belong to that tenant itself
(each tenant seeds its own built-in roles, and a role from another tenant —
the system tenant's included — cannot be resolved there) before the write
commits — whether or not RBAC is enabled. See
[engineering.md](engineering.md#authorization-model) for the mechanism and
its tests.

The user store owns two invariants on `RoleBindings`, so they hold whatever
path the write took. Each binding's `TenantID` is stored normalized (an empty
tenant becomes `system`), because the read side matches it against the
normalized target tenant. And every user — the system tenant's included — may
hold a binding only in its own tenant; any other is refused with
`user.RoleBindingTenantError`.

### IAM groups resolve to roles

A user record also carries `GroupIDs`: the IAM groups (`pkg/group`) it is a
member of. A group is a named set of role IDs of one tenant, and it is not a
fourth authorization input: when `finalizeIdentity` binds the record, it
unions the roles of every group in `GroupIDs` that resolves in the user's own
tenant into the identity's `Roles` (`AuthMiddleware.effectiveRoles`,
installed by `WithGroupResolver`), and carries the group IDs as
`Identity.Groups` (ABAC `subject.groups`). From there the identity is
authorized exactly as one holding those roles directly, the SO deny-list and
the Owner strip included. The union fails closed: a group that is gone, of
another tenant, or cannot be read adds nothing, and the request goes on with
the user's own roles. Because the union is made on every request, a
membership or group change applies from the next request, like a withdrawn
binding.

Two stores split the state. The group store holds the group records in the
store of the tenant that owns them, routed per tenant exactly like roles:
`group.NewRoutingService` resolves every operation through the tenant
`StoreResolver`, so a dedicated-isolation tenant's groups live inside its own
barrier and a sealed tenant's groups fail closed with `tenant.ErrTenantSealed`.
By-id operations find the owning tenant in the identity index (kind
`tenant.IdentityGroup`), which each per-tenant store claims at create and
releases at delete; a delete whose record is already gone reconciles the stale
claim. A node without a resolver serves `group.NewStore` over the auth store.
The store claims each name within its tenant
atomically, and refuses a role of another tenant
(`group.RoleNotInTenantError`, `WithRoleLookup`). Membership is the user
record's own field, written by `user.GroupMembership` with compare-and-swap,
so a member's groups are read with its record and nothing else. Deleting a
group first strips it from every member (`WithMemberRevoker`), then deletes
the record.

Every transport reaches the stores through one path, `groupauthz.Service`
(`pkg/group/groupauthz`): the permission check in the target tenant, then the
escalation guards in `pkg/auth/middleware/role_assignment.go`.
`AuthorizeGroupRoles` holds a group's role set to the `AssignRole` rules for
each role it adds; `AuthorizeGroupMembership` holds adding a member to them
for every role the group carries and requires the user to be of the group's
tenant; `AuthorizeGroupMemberRemoval` keeps taking the `so` role away
through a group the Security Officer's alone under strict separation, and
`AuthorizeGroupRoleRemoval` does the same for the group itself: an update that
drops `so` from a group's roles, or the delete of a group that carries `so`, is
refused (`SORoleRequiredError`) unless the caller is the tenant's Security
Officer.

### Alternatives rejected

- **Passwords.** Rejected outright — the user model is passwordless. There is no
  password field to leak, rotate or brute-force.
- **Binding to the full certificate by default.** Rejected as the default:
  `CertBindingSPKIThumbprint` is canonical precisely so renewal does not break
  the binding. `CertBindingFullCertFingerprint` exists for exact-certificate
  pinning where that is genuinely wanted, and is **not** the default.
- **Per-subsystem authorization.** Rejected — one PDP, one vocabulary.
- **Interpreting factor credential blobs.** Rejected: qrdb stores
  `auth.AuthFactor.Credential` and **never interprets it**. Verification
  belongs to the registered `authfactors.Factor`; the hardware factors are
  go-xkms's.

## Built-in roles

Five roles are bootstrapped by `firstboot.Initialize` with deterministic UUIDv8
(SHA-256) identifiers, undeletable — see [../firstboot/](../firstboot/architecture.md) for
the permission matrix. The load-bearing one is the **Security Officer's explicit
denial of crypto operations**: governance and key use are different people, and
that is the FIPS 140-3 AS10.03 separation-of-duties control.

Every tenant other than `system` also carries a sixth built-in, `tenant-agent`
(row #1877), which is not a FIPS role: `BuiltInRoles(tenantID)` appends it
when `!tenantid.IsSystem(tenantID)`, so it is seeded at tenant create and
reconciled like the five. Its grant set (`registerTenantAgentGrants`) reads
the tenant's users, roles, permissions, groups and audit, reads and writes
its KV, watch, lease, index, time series and vector data, and assigns and unassigns roles (`roles:assign`, `roles:unassign`, row
#1877 slice 3); every grant is one the tenant's Admin, Operator or Auditor holds, and
it holds no `roles:create`, `roles:update` or `roles:delete`. The agent
assigns and unassigns custom roles only (ruling 1876, item 436 (c)): a custom
role passes [the grant rule](#the-grant-rule) like any other, so it may carry
only permissions the agent holds, and every built-in role is refused, to and
from any account, the agent's own included, with
`*role.TenantAgentBuiltInRoleError` (`PermissionDenied`) when the caller
holds `tenant-agent` and not `admin` in the tenant
(`role.HoldsTenantAgentWithoutAdmin`). `validateAssignable` refuses the
assignment, and `AuthMiddleware.AuthorizeRoleUnassignment` the removal, which
recognises a built-in role by its canonical id (`role.SystemRoleIDs`). A
caller that also holds `admin` is unaffected. Slice 4 (ruling 1873, item
464) adds the further data families and group reads: watch, leases (with
`mvcc:put_with_lease`), `index:query` and `index:scan`, time series write,
batch write, query and aggregate, vector data (upsert, get, delete, batch,
list, metadata update and the four searches), the vector namespace list
and info, index stats and rebuild and compaction progress reads, and
`groups:read` and `groups:list`. Owner ruling 1888 (QR-10b) adds
`audit:stream` and `timeseries:write_point`, `rich_query`, `get_retention`
and `list_metrics`; the built-in Operator gains the four time series calls
in every tenant on reconcile (`registerOperatorGrants`), and the Auditor
holds `audit:stream`. `TestTenantAgentGrants_SubsetOfAdminOperatorOrAuditor`
keeps every grant one the tenant's Admin, Operator or Auditor holds, so
`permissions:resolve`, which none of the three holds, stays out (the agent
holds `permissions:list`). SQL data statements need none of their own: the ad-hoc SQL
surface is authorized as `kv:range`. It holds no schema permission (index,
vector namespace or database create, update or drop), no compaction, rebuild
or `mvcc:restore`, no `timeseries:set_retention` or
`timeseries:delete_series`, no `secrets:*` or `credentials:*`, no
`audit:delete` or `audit:verify_replicated` and no broker data-plane
permission; `TestTenantAgentGrants_HoldNoneOfTheRefusedPermissions` pins
that. Its name is reserved in every tenant, `system` included
(`systemRoleNames`). `validateAssignable` refuses the system tenant's
would-be id, `SystemRoleID(tenantid.System, "tenant-agent")`, before it
resolves the role, with `*role.TenantAgentScopeError`; the tenant's own copy
named from another tenant does not resolve there and is a
`*role.ReferenceError`. See [../auth/roles.md](../auth/roles.md#the-tenant-agent-role-not-a-fips-role).

### Reconciliation: the one sanctioned writer

A built-in role is immutable — `UpdateRole` refuses to replace its permission
set and `DeleteRole` refuses to remove it — so that an operator cannot widen
`auditor` or re-permission `so` by hand.

A **renamed** permission breaks that. Roles are copied out of `BuiltInRoles()`
when a tenant is provisioned and never touched again, so a tenant created
before the rename keeps the retired verbs forever, never gains
the live ones, and every write path that could repair it is closed: update is
refused, delete-and-reseed is refused, and create-over-the-top collides with the
name index. The symptom is a 403 on a live endpoint with nothing explaining it.

`RoleServicer.ReconcileBuiltInRoles(ctx, tenantID)` is the seam. It is **not** a
relaxation of the invariant, because its target is not arbitrary: it is
`BuiltInRoles()` itself, by construction the definition the guard exists to
protect. The caller chooses only WHICH tenant to converge, never what to
converge it to, and every other caller is still refused. The guard was never
about the write; it was about who chooses the value.

Three properties make it safe to run unattended:

- **Idempotent, and measurably so.** A built-in already in agreement is skipped
  entirely — no write, no `UpdatedAt` bump, no audit record. A no-op `Put` would
  still replicate a Raft entry on every boot of every node.
- **Bounded blast radius.** Only names `IsSystemRoleName` recognises are read or
  written. A custom role — including one an operator created to work around the
  drift this repairs — survives untouched.
- **Owner is repaired but never created.** Owner drifts for the same reason (its
  grant is `permission.All()`) and is equally immutable, so it is converged when
  the tenant already holds it. It is never seeded, because Owner is
  posture-conditional: creating it would hand a strict separation-of-duties
  deployment a superuser reconciliation was never asked to create.

**Timing is part of the contract.** `BuiltInRoles()` resolves its permission
sets through the global registry at call time, and a composing layer contributes
permissions when its modules register. A composer must therefore call this
AFTER module registration, or it will converge every tenant onto a definition
missing the modules' own verbs and then report success.

Drift is also visible **before** the repair runs: `Role.RetiredPermissions` is
derived on every read from the live registry and lists the stored permissions
the build no longer defines. It is never persisted — one marshal seam clears it
— so it can only ever report the current disagreement, and it is the field an
operator reads on a listing to see which tenants need converging.

**Converging every tenant.** A rename strands every tenant, not one, and the
per-tenant verb needs each tenant's own Admin, because the system tenant may not
act on another tenant's roles. `role.ReconcileAllTenants` is the platform
operator's single pass. It enumerates the live tenants from the tenant service
(`TenantLister`), with retired IDs excluded, because `pkg/role` cannot import
`pkg/tenant`'s service. It then converges each tenant through the routed role
service's own store for that tenant. For a barrier tenant that is the tenant's
sealed store, not the shared one. The system tenant goes first and the rest
follow in order, each one independently:

- a tenant whose barrier is sealed (`tenant.ErrTenantSealed`) is **skipped**
  with reason `sealed`, and the next run reaches it once it is unsealed;
- a tenant that refuses the call is **skipped** with reason `refused`;
- any other error is reported in **failed** and does not stop the pass. The
  report is the answer, and the CLI turns a non-empty `failed` into a non-zero
  exit.

It is gated twice. First by the cross-scope permission `roles:reconcile_all`,
granted to the built-in Admin role and effective only in the system tenant;
under strict separation of duties it is the system SO's instead (the
authorizer extends `permission.StrictSOGrants` to the SO) and the transports
also require a
separate SO (`AuthorizeSOExclusive`), so the system Admin is refused. Second, inside the function,
by a refusal of any caller whose context is bound to a tenant other than the
system tenant (`tenant.PlatformOperatorRequiredError`, a 403). The second gate
does not depend on the role store being correct, which is what this verb
repairs. The per-tenant write is the same `ReconcileBuiltInRoles` convergence,
so every property above holds per tenant. Custom roles are untouched and a
converged tenant writes nothing.

A system Admin role stored before `roles:reconcile_all` existed does not hold
it. That case needs no migration: the single-tenant reconcile of the system
tenant needs only `roles:create`, and it converges the system Admin onto a
definition that includes `roles:reconcile_all`. The operator runs that first.

### Device onboarding and OTA updates

Device onboarding and over-the-air update control are **permissions, not
roles**, in the one RBAC model every layer above inherits. qrdb holds no device
or update records; it owns the vocabulary, so the layer that admits devices and
ships updates gates on these exact strings through the same PDP:

| Permission | Grants |
|---|---|
| `devices:onboard` | Admit a device into the caller's own tenant and bind its identity there. |
| `ota:activate` | Activate a staged update image on the tenant's own devices. |
| `ota:confirm` | Confirm an activated image, so the device no longer rolls back. |
| `device:pair` | Pair a device to a user or account in the caller's own tenant. |
| `device:revoke` | Revoke a paired device in the caller's own tenant. |
| `device:share` | Share a device's access with another identity in the tenant. |
| `device:sync` | Sync state across a user's paired devices in the tenant. |

The four `device:*` permissions (the singular resource is the SPEC's name)
stand beside `devices:onboard` in the "Device Sharing" category; like it they
are granted to the tenant **`admin`** and reach **`owner`**, which holds every
registered permission, and no other built-in role.

All of them are `ScopeSelf`: each tenant onboards and updates its own devices,
and a grant held in one tenant reaches no other — the system tenant's included,
since `ScopeSelf` carries no system-tenant lift. The confinement is checked
against the target tenant the handler names (`AuthorizeTenant`), never against
the caller's own.

Of the built-in roles, the tenant **`admin`** carries all three: it does
everything in its tenant except key custody, and onboarding a device or rolling
out an update is neither. **`user`** (a crypto consumer) and **`auditor`**
(read-only) carry none. A tenant whose stored built-ins lack them gains them
through `ReconcileBuiltInRoles`; a custom role may grant any of them.

A custom role is created in one tenant, and so is its grant. A role in `acme`
holding `ota:activate` authorizes activation on `acme` and is denied on any
other tenant. Another tenant's identity that presents the role's ID gets
nothing, because roles are resolved within the caller's own tenant, where that
ID does not exist. Activation and confirmation are separate grants, so a tenant
can give them to different roles. A layer above asks the question through the
`Authorize` endpoint on any transport, which decides with this same PDP: either
for the caller itself, or, with `permissions:resolve`, for another identity in
the caller's own tenant. A caller never gets an answer about another tenant's
identity. The task-shaped version, with commands, is in
[user.md](user.md#common-tasks).

#### The grant rule

A grantor may grant only permissions it holds. The rule is enforced once, in
`pkg/role`, and every transport inherits it:

- `CreateRole` and `UpdateRole` are refused when the role would carry a
  permission the calling principal does not hold in the role's tenant
  (`role.NewGrantGuard`, wired in the server for every network transport,
  and by the embedded node for the embedded transport, over the same
  authorizer).
  Every permission counts, cluster-wide ones included, and a held wildcard
  covers what it matches.
- Assigning a custom role is refused unless the assigner holds every
  permission the role carries (`role.ValidateAssignable`).
- A built-in role is assigned to another account under its usual rules, so
  the tenant Admin still gives the built-in `user` role, which carries the
  crypto-use duty that Admin lacks, to the accounts that sign. No principal
  may bind to itself a role, built-in or custom, that carries a permission it
  does not hold (`role.ValidateSelfAssignable`).
- The separation-of-duties checks on assignment run first, with their own
  errors.
- Work with no principal (bootstrap, first boot, the tenant seeder,
  `ReconcileBuiltInRoles`) is not a grant and is not checked.

A refusal is `*role.GrantExceedsHolderError`, which names the caller, the
tenant, the first permission it lacks and, on assignment, the role. Every
transport maps it to its permission-denied status: REST 403, gRPC
`PermissionDenied`, and the same denial on QUIC, MCP and the Unix socket.

Because a role can be written only by a principal that holds what it carries,
some built-in role must hold each permission a tenant hands out. The tenant
Admin holds its own tenant's database lifecycle (`databases:create`,
`databases:read`, `databases:list`, `databases:update`, `databases:delete`,
`databases:create_raft`, `databases:create_volume`, `databases:scale`,
`databases:barrier_status`, `databases:seal`, `databases:unseal`) and
`tenant_barrier:enable_encryption`, beside the tenant barrier's init, seal,
unseal and rekey, for that reason; a database's key custody
(`databases:rekey`, `databases:initialize_shamir`, `databases:officer_*`) is in
none of the five built-in roles. It holds the `credentials:*` family
(`credentials:submit`, `credentials:store`, `credentials:strategy`,
`credentials:retrieve`, `credentials:delete`, `credentials:list`,
`credentials:rotate`, `credentials:retrieve_version`,
`credentials:list_versions`, `credentials:gc_expired`) in its own tenant for
the same reason, so a tenant administrator can grant its tenant's accounts use
of the tenant's credential store.
To write a role mixing the Admin's and the Operator's permissions, such as one
carrying `databases:create` and `kv:put`, the Admin gives a second account in
its tenant the built-in `admin` and `operator` roles, and that account writes
the role.

The property that remains is designed: a tenant Admin who assigns a built-in
role to another account it controls acts through that account with that
role's permissions. Given User, it gets crypto-use; given Admin or Operator, it
gets the second seat described above. The fix for that is the Admin/User duty
split itself, not this guard.

#### Permissions reserved for a service principal

A permission can be marked as reserved for one service principal of the system
tenant (`permission.ReserveFor`); `permission.ReservedHolder` names it. That
principal may hold the permission and nothing else may:

- No role is given one. `CreateRole`, `UpdateRole` and the assignment of a
  custom role that names one are refused with `*role.ReservedPermissionError`, which names
  the permission and its holder, whatever the caller holds; every transport
  maps it to its permission-denied status. `permission.RegisterRoleGrant`
  refuses one as well, so no built-in role starts with one.
- A wildcard that covers a reserved permission is accepted and does not include
  it. `permission.All()`, and so the Owner role, leaves it out.
- The authorizer refuses it to every other identity before it looks at any
  grant: a stored role that names one, a token scope, a delegation to the
  holder and a tenant service ceremony in the holder's name give nothing.
- The check comes before the ABAC policies. No policy's allow gives a reserved
  permission, to the holder either; a policy's explicit deny applies to the
  holder as to any caller.

The mark is not a grant. The holder has the permission only when it was given
it by its exact name, and the permission's scope and the separation-of-duties
rules apply to it unchanged. No permission is marked today, so no role and no
caller is affected.

#### Granting device onboarding through a custom role

To let someone onboard devices without the rest of `admin`, the tenant's admin
defines a custom role in its own tenant carrying `devices:onboard` alone and
assigns it ([cli.md](cli.md#granting-device-onboarding-alone)). The grant
belongs to the tenant that defined the role:

- A holder in tenant A is allowed `devices:onboard` against A and refused
  against B, as is every `ScopeSelf` grant.
- A custom role carries exactly the permissions it lists: `devices:onboard`
  brings neither OTA permission with it.
- A role ID is resolved in the tenant that defined it, so an identity of
  tenant B presenting tenant A's role ID is granted nothing, in B or in A.

Nothing inside qrdb onboards a device, so qrdb gates no operation of its own on
`devices:onboard`. The layer that admits devices asks the PDP through the
remote `Authorize` endpoint (`RBACClient.Authorize`, [api.md](api.md)) on any
transport, and gets the same answer on each: allowed in the holder's tenant,
denied with a reason in any other. Asking about an identity other than the
caller needs `permissions:resolve` in that identity's tenant, and is never
answered across tenants.

### Shared-password ownership override

`passwords:override_ownership` lets its holder act on a shared password it does
not own: read, update, delete or re-share it whatever its owner. It is
`ScopeSelf` like the rest of `passwords:*`, declared a governance duty, and
held by the **`so`** and the **`admin`** (and so by **`owner`**). qrdb stores no
passwords: the consumer's password store (go-xkms) enforces the override by
asking the PDP for this permission before it lets a non-owner act on a shared
record.

## The canonical login key

Identity in qrdb has two handles, and they answer different questions.

`Username` is the tenant-scoped human name, and for a system identity it is the
only one — `admin` is not an address. `Email` is the **canonical login key**:
the handle every layer above this one resolves a principal by, from the WebAuthn
credential name to the CLI's user identifier.

Neither is the Subject. Both can change, so the identity a login produces
names the account by its immutable user id
([The Subject is the user id](#the-subject-is-the-user-id)); the handles only
find the account.

The key is tenant-scoped, not global: the same person may legitimately hold an
account in two tenants, and every login path supplies the tenant alongside the
handle, so a global index would forbid that while buying nothing.

## The login identity

The unified-login ceremony ends by turning the resolved account and the
verified factor into the identity the session bearer carries. That step is an
`IdentityHydrator`, and a composer replaces it with `node.WithIdentityHydrator`
([api.md](api.md#login-identity-nodewithidentityhydrator)). The account's
immutable user id reaches it as `Principal.ID`, and `FinishLogin` binds the
identity's Subject to that id (`auth.Identity.BindUser`) after the hydrator
returns, so a hydrator cannot name the account.

There is one hydrator per node because there is one ceremony per node: the
embedded transport serves it. The network transports never mint a login
identity. Each request on them carries its own credential, and the
authentication chain decides who it is. The auth middleware then resolves the
name the authenticator produced to an account by username and binds the
Subject to that account's id.

## Invitation self-enrolment

An invitation is how an ORDINARY account gets its first certificate without
anyone else minting a credential for it: the admin creates the account `pending` and hands the
user a single-use token out of band, and the user enrols a key of their own
with it. The inviter never holds a credential for the account, which is the
property direct issuance cannot offer: whoever signs the CSR holds the
account.

`users:invite` (`ScopeSelfStrict`, granted to the built-in `admin` and `so`)
creates the pending account in the caller's own tenant — or re-invites one
still pending, taking no other field — and returns the token exactly once
(`pkg/service.InvitationService.InviteUser`). Only the token's SHA-256
digest is ever stored, in the tenant's own identity store
(`pkg/invite.TenantStore`), so a token for one tenant is absent from every
other's. It expires after `auth.invitation_ttl` (default `24h`, capped at
seven days — a token redeemable longer than that is a standing credential,
not an invitation). Requested role IDs go through the same
`roles:assign` gate `CreateUser` already applies, and the target account is
judged by the SAME certificate target guard `certs:issue` is
(`pkg/service.certTargetGuard`, see [Trust boundaries](#trust-boundaries)):
no Security Officer target, and an Owner target only when the caller itself
holds Owner.

**A re-invitation supersedes every earlier token.** Re-inviting a pending
account goes through `invite.TenantStore.Reissue`. The store keeps a
per-user record whose generation names the one live invitation: the new
invitation is written at the next generation, not yet redeemable, and one
compare-and-swap of the user's generation then supersedes every earlier
invitation and makes the new one live together. At most one token for an
account is therefore ever redeemable; a token sent before the re-invite gets
the same opaque refusal as a spent one (`invite.ErrSuperseded` inside the
store), and the garbage collector removes superseded records with expired
ones. Superseded means minted below the live generation: a record minted
above it is a re-invite staged before its swap, about to become the live
token, and the collector keeps it until it expires, since after a swap with
an unknown outcome it cannot tell whether that happened. That swap orders every race: of two concurrent re-invites exactly one
wins, and a re-invite that a concurrent redemption beat loses too; the loser
gets `invite.ErrReissueConflict` (`pkg/api/errclass`: Aborted), which a
retry resolves. Redemption records only that the token was redeemed;
activation is recorded separately (`invite.TenantStore.Activate`) once the
service has activated the account, and a re-invite of a user recorded active
is refused with `invite.ErrUserActive`, reported as the same precondition
failure a re-invite of a non-pending account gets. Keeping the two apart
keeps a redemption whose activation then failed recoverable: the account is
still pending and can be re-invited. A pending account the invite store has
no record of (`invite.ErrUserNotFound`) gets a first invitation instead. A
user's record begins at generation 1, and an invitation written before the
store kept these records carries generation 0, so that first invitation
supersedes any such earlier token as a re-invite would: an upgraded database
never holds two redeemable tokens for one account.

**Redemption is the one verb a caller may invoke with no credential at
all.** `InvitationService.RedeemInvitation` takes the tenant, the token, and
either a CSR for the redeemer's own key (the CSR's self-signature is the
proof of possession) or a bring-your-own certificate over that key verified
against the tenant's trust anchors. Everything refusable is judged BEFORE
the token is spent — including a key already bound in the tenant, which is
how the inviter's own key is refused without disturbing the invited user's
ability to redeem — and then the token is consumed and the account is
activated with the binding in ONE conditional commit that requires it still
`pending` (`user.CertActivator.ActivateWithCertBinding`); a failure after
that point revokes the certificate it issued. An unknown, other-tenant,
expired, already-used, or ceremony-role-held token gets the identical
opaque refusal: telling an unauthenticated caller that a token exists but is
spent would confirm a real account was invited, which is exactly the
enumeration the opaque token exists to prevent.

A genuine storage or transport fault behind the lookup or the consuming
write is NOT folded into that refusal. It says nothing about any particular
token or tenant — unlike a sealed or deleted tenant, which the opaque
refusal above does cover — so reporting it as itself leaks nothing an
enumerating caller could use, and folding it in anyway would silently read
an outage as "every token presented right now is forged" for as long as it
lasts. `pkg/invite.DAOStore` tells the two apart with `dao.IsNotFound` (the
DAO layer's typed not-found on an empty read, distinct from a storage
error) and reports the fault as `*invite.StoreError`;
`InvitationService.RedeemInvitation` propagates that type unchanged instead
of collapsing it, so it classifies as a server fault
(`pkg/api/errclass`: Internal) rather than the credential refusal
(Unauthenticated) a bad token gets.

Because the caller is unauthenticated, two further controls apply only to
redemption:

- **Optional key pinning.** An invitation may carry the invited user's SPKI
  thumbprint (`invite.WithKeyPin`), sent to the inviter out of band. A
  pinned invitation redeems only with a CSR or certificate over exactly that
  key; any other key gets the same opaque refusal, and the token is NOT
  spent, so the invited user can still redeem it with the right key.
  `auth.invitation_require_key_pin` refuses every unpinned invitation at
  issuance, for a posture that must never hand out a bearer-only token.
- **Per-source and per-tenant throttling.** Redemption draws on two
  token-bucket limits (`auth.invitation_redeem_limit.{per_source,per_tenant}`,
  `pkg/ratelimit`) before anything else runs: one keyed by the caller's
  network address (an IPv6 caller is bucketed by its `/64`), one by the
  tenant the request names. A throttled redemption gets the same opaque
  answer as a bad token.

Redemption is served without authentication on REST
(`POST /invitations/redeem`, a declared public route), native QUIC
(`invitation.Redeem`, the one frame method with no registered permission at
all — `QUICMethodRegistry.RegisterPublic`), gRPC and the Unix socket
(`RedeemInvitation`, registered with
`AuthMiddleware.RegisterPublicGRPCMethods` — the gRPC twin of
`RegisterPublic` — so the unary interceptor skips both authentication and
authorization for it alone), MCP (a SEPARATE public server on
`/mcp/enroll` carrying exactly that one tool, since the main `/mcp` endpoint
answers an unauthenticated caller nothing beyond the tools an embedder
declares public) and
the embedded transport (still gated on the node's seal/boot-state, since a
sealed barrier can serve no invitation data, but with no identity or
permission check beyond that).

## Tenant-issued delegations

An embedding host (an HSM front end, a managed-service control plane) runs a
**service principal**, `qrdb-service:<name>`, for its own in-process work. Some
of that work is on a tenant's behalf: the host serves the tenant's keys out of
the tenant's own data. The platform must never be able to grant that, because
the system owner never reads tenant data. So **the tenant grants it**, and the
grant is an ordinary X.509 client certificate.

```
tenant admin ──certs:delegate──▶ tenant's own login CA (Key B)
                                   │ signs a short-lived client certificate:
                                   │   CN  qrdb-service:<name>
                                   │   OU  <tenant>   (or the tenant's service SPIFFE SAN)
                                   │   critical extension: DelegationGrant{tenant, principal, scope}
                                   ▼
service principal ──mTLS, any transport──▶ node
                                   │ chain → that tenant's login CA, nothing else
                                   │ principal = the one this node accepts
                                   │ lifetime ≤ 24h, not revoked, not the system tenant
                                   ▼
             permissions = scope ∩ the principal's own grants, audited to the tenant
```

**The one mechanism.** A delegation certificate the tenant issues is the
only way an embedder's service principal acts in a tenant's scope. There is
no tenant-scoped `ServiceContext`, no configuration key or `With*` option that
turns delegation on or off or changes its scope, and no fallback path.
`Node.ServiceContext` binds the principal to the system tenant alone, for the
host's own in-process work, and never reaches tenant data.

**Shape chosen: a certificate, not a token.** A delegation is a short-lived
client certificate the tenant's login CA issues, in the spirit of RFC 3820
proxy certificates and SPIFFE X.509-SVIDs. It adds one **critical** extension
(`DelegationGrant`, DER: version, tenant, principal, scope). Critical, so a
verifier that does not understand it refuses the certificate (RFC 5280
§4.2) rather than reading it as a user login. The existing mTLS chain
authenticates it on every transport, the CA's existing revocation revokes it,
and `crypto/x509` builds and verifies it. There is no new token format and no
signature code of its own.

- **Only the tenant issues one.** Issuance is `certs:delegate`, a
  tenant-only permission: it is confined to the caller's own tenant, the
  system tenant has none to give, and a caller that is itself delegated cannot
  issue another (a delegation that could renew itself would have no lifetime),
  except a renewal within a standing policy the tenant wrote
  ([below](#standing-delegation-policy)).
  The tenant's Key B may be device-held through the certificate-key seam
  (`WithCertKeyProviderFactory`); the delegation is signed wherever Key B is.
- **Only the tenant's own CA speaks for it.** The verifier requires the leaf's
  direct issuer to be the delegating tenant's registered login CA. A
  certificate signed by the cluster CA, a static client CA, a trust anchor or
  another tenant's CA is refused even when it chains.
- **The node names the one principal it accepts.** That is the principal the
  host runs as (`node.WithServicePrincipal`); there is no separate setting. A delegation naming
  any other principal is refused, and a node naming none (`qrdbd`) accepts no
  delegation at all.
- **Authority is an intersection.** A delegated request holds the
  delegation's scope intersected with the grants the host declared for its
  principal (`sdk.RegisterPermissionRoleGrant`), resolved on every request.
  The tenant can narrow the principal's authority, never widen it, and a grant
  the host withdraws stops applying at once. The identity carries no roles,
  role bindings, attributes or user account.
- **Short-lived; revocation is the exception.** One hour by default and never
  more than 24 hours. The cap is one constant, `delegation.MaxLifetime`, not a
  setting: issuance refuses a longer request and the verifier refuses a longer
  certificate whatever the issuing CA wrote. The issuer may only ask for less.
  `ca revoke --serial` refuses one before then.
- **Every use is audited to the tenant's trail.** Each authorization decision
  for a delegated request, allowed or denied, is recorded under the
  delegating tenant with the principal, serial and scope. With no audit logger,
  or a record that cannot be written, the request is refused (503), whatever
  the operator's fail-open setting: that setting covers the operator's own
  trail, not acting on a tenant's behalf unrecorded.
- **Forwarding re-verifies.** A follower forwarding a delegated request to the
  leader carries the certificate itself in the signed on-behalf assertion, and
  the leader verifies it again with its own authenticator. See
  [engineering.md](engineering.md#invariants).
- **In-process, the same certificate and the same check.** An embedder
  holding a delegation in process presents it with `Node.DelegatedContext`,
  which hands the certificate to the node's own delegation verifier, the one
  the mTLS path and forwarding use, and returns a context bound to the
  delegated identity in the delegating tenant. The embedded transport and the
  service layer honour that context exactly as they honour a delegated mTLS
  caller: the same intersection, the same tenant confinement, the same audit
  to the tenant's trail. Each refusal is typed: no service principal
  configured, a chain that does not verify, an expired or revoked
  certificate, or a principal other than the node's.

**Alternatives rejected.**

- **A platform-side switch letting the principal act in a tenant.** The
  platform would then hold tenant data access, which it must not.
- **A tenant-scoped `ServiceContext`, or a delegation on/off or scope
  option.** Each is a second way in beside the certificate, granted by the
  host rather than the tenant, unaudited to the tenant's trail and
  unrevocable by it. In process, the credential stays the tenant-issued
  certificate: `Node.DelegatedContext` takes the certificate, not a tenant
  name.
- **A second, in-process verifier.** Checking a delegation the embedder
  holds by any path but the node's own authenticator would let the two drift;
  `Node.DelegatedContext` reuses the one verifier rather than restating it.
- **A new bearer token (JWT, macaroon).** That is a second credential
  format, a second verifier and a second revocation path, beside an mTLS
  chain that already authenticates every transport.
- **A non-critical extension.** A verifier that did not know it would admit
  the certificate as a user named `qrdb-service:<name>`.

The extension is named `tp-delegation` and its OID is
`1.3.6.1.4.1.29377.101.24`. The arc `29377.101` is the company's IANA Private
Enterprise Number (29377) certificate-extension arc, shared with
go-trusted-platform and go-xkms.

### Standing delegation policy

A certificate that lives at most 24 hours needs a tenant admin to issue the
next one, every day, for as long as the host serves the tenant. A **standing
delegation policy** lets the tenant decide that once: it names the principal,
the most scope it may hold and the longest lifetime, and the node mints and
renews within it with no admin at hand. The tenant still grants everything;
the policy is that grant written down.

- **The tenant writes it.** Put, list and delete are `certs:delegate`, in the
  caller's own tenant. The system tenant has no policy to write, and a
  delegated caller cannot write, list or delete one. The record is one per
  (tenant, principal), stored under `__sys:cert_delegation_policy/` and
  replicated like any system record.
- **First mint, in process.** `Node.MintDelegation` mints the first
  certificate as the node's service principal, for the principal the node
  runs as; it is refused unless a policy names that principal in that tenant.
  The in-process entry point refuses a delegated caller with
  `DelegationDeniedError`: a delegated caller renews only through
  `IssueDelegation`, which re-authenticates its certificate and checks
  `certs:delegate`. `sdk/go` re-exports the request, the result and the
  refusal (`sdk.MintDelegationRequest`, `sdk.IssuedDelegation`,
  `sdk.DelegationPolicyNotFoundError`), so an embedder mints without
  importing `pkg/*`.
- **Renewal, by the delegation itself.** The one exception to "a delegated
  caller cannot issue another": a caller authenticated by a delegation may call
  `IssueDelegation` for its own principal in its own tenant while a policy
  stands for it. `Policy.Bound` bounds the request: it may narrow the scope
  and shorten the lifetime, never widen either, and the 24-hour cap still
  holds. The renewal is a fresh certificate the tenant's CA signs; the old one
  lives out its own lifetime.
- **Revoked by deleting it.** A delete stops every further mint and renewal at
  once (`DelegationPolicyNotFoundError`, NotFound on every transport).
  Certificates already minted live until they expire or are revoked by serial,
  so a tenant that wants the principal out at once deletes the policy and
  revokes the live serial.
- **Audited to the tenant.** `cert.delegation_policy.put`,
  `cert.delegation_policy.delete` and `cert.delegation.mint` are recorded under
  the tenant, and every use of a minted certificate is audited as any
  delegation is.
- **What an embedder runs under it.** The four server-owned operations an
  embedder needs inside tenant X run under a policy-minted delegation, through
  the node's authorization middleware, with no system grant: role and
  effective-permission reads for one account before it authenticates
  (`roles:read`, `users:read`, `permissions:resolve`), role-binding writes for
  federated login (`roles:assign`, `roles:unassign`), and
  `tenant_barrier:officer_list` and `tenant_barrier:seal` for X. Each is
  allowed in X and audited there (`auth.authorize` under X), refused in every
  other tenant and in the system tenant, and refused on the next call once the
  policy is deleted and the serial revoked; every transport applies the same
  requirement.

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| User model, lifecycle state, cert bindings, role bindings, attributes | `pkg/user` | go-qrdb |
| Roles | `pkg/role` | go-qrdb |
| Permission vocabulary and registry | `pkg/permission` | go-qrdb |
| The RBAC PDP, ABAC, middleware, authenticators | `pkg/auth` | go-qrdb |
| Stored ABAC policies (tenant records at `__sys:abac_policy/<name>`; not yet read by the evaluator) | `pkg/service` (`PolicyServicer`) | go-qrdb |
| Separation-of-duties posture: its resolver, the cluster record `__sys:cluster/separation_of_duties` and the `posture-change` audit event, emitted after the record is written by the node whose write wins | `pkg/auth/wiring` (`ResolveStrictSeparation`, `RecordSeparationPosture`); read by embedders as `node.Node.StrictSeparation()` | go-qrdb |
| Certificate issuance | `pkg/cert` — see [../certificate-authority/](../certificate-authority/) | go-qrdb |
| Auth factors framework and the mTLS factor | `pkg/authfactors` — see [../auth-factors/](../auth-factors/) | go-qrdb |
| FIDO2 / PIV / PKCS#11 factor implementations | — | **go-xkms**, injected |

## Trust boundaries

- **The tenant comes from the certificate, never from the request.** This is the
  root of tenant isolation across every feature.
- **No user record or credential can become the embedder's service
  principal.** `node.WithServicePrincipal` gives an embedding host an
  in-process identity, `qrdb-service:<name>` in the system tenant. Its grant
  set is the permissions registered under its name, and the RBAC PDP decides
  each of its calls as it decides any caller's. The subject namespace is
  reserved: an identity in it, or one carrying the principal marker, is
  refused as unauthenticated on every network transport, even when a user
  record of that name exists. The one way the principal reaches a request
  from the network is a delegation its tenant's own CA issued, and it then
  acts inside that tenant only. See
  [Tenant-issued delegations](#tenant-issued-delegations) and
  [../api-server/engineering.md](../api-server/engineering.md#service-principal).
- **No caller mints another tenant's identities or reads another tenant's
  audit trail — the system tenant included.** `certs:issue`, `certs:enroll`,
  `certs:list`, `certs:revoke`, `certs:read` and
  `trust_anchors:add|list|remove` are `ScopeSelfStrict`, which the
  system-tenant rule does not lift: a certificate this node's CA signs — or
  one chaining to a tenant's trust anchor — authenticates as the user and
  tenant it names, so minting or enrolling one for another tenant's user is
  logging in as that user. Issuance and enrolment take no tenant at all; they
  act on the caller's own. The only exception is a new tenant's first admin,
  certified at tenant creation by the platform operator from the admin's own
  CSR or certificate (see
  [../multi-tenancy/architecture.md](../multi-tenancy/architecture.md)), with
  no private key generated on the server. An audit query is confined to the
  caller's own tenant on every transport (`tenant.ConfineAuditFilter`); the
  system tenant additionally sees the platform events that carry no tenant.
  See [../certificate-authority/architecture.md](../certificate-authority/architecture.md#which-tenant-a-certs-call-may-act-on)
  and [../audit/architecture.md](../audit/architecture.md).
- **Enrolment bindings are SPKI thumbprints**, so possession of the private key
  is what authenticates. An account holding at least one binding is refused any
  certificate that matches none of them, whatever its CN, OU or SPIFFE SAN say;
  an account holding none states no restriction under the default posture and
  is refused under `auth.mtls_binding_policy: required`. See
  [What a certificate actually claims](#what-a-certificate-actually-claims).
- **Key custody stays with the ceremony: the certificate target guard**
  (`pkg/service.certTargetGuard`) refuses `certs:issue`, `certs:enroll` and
  `users:add_cert_binding` (granted to the built-in tenant Admin) against an
  account holding the tenant's Security Officer role, and against an account
  holding the Owner role unless the CALLER itself holds Owner too — a tenant
  Admin otherwise does everything in its own tenant. There is no Custodian
  role to refuse: a custodian authenticates by holder certificate
  (`pkg/holderprofile`), never by user account, so it is never a target to
  begin with. `users:add_cert_binding` binds a thumbprint, which is binding a
  key, so it is held to the SAME guard on every transport: the auth
  middleware reads the target account's record and asks the guard the node
  built for issuance (`AuthMiddleware.AuthorizeCertBindingTarget`, wired by
  `wiring.AuthMiddlewareConfig.CertTargetGuard` from
  `lifecycle.Node.CertTargets`; without a guard the verb fails closed with
  `*middleware.CertTargetGuardRequiredError`).
- **A binding can be withdrawn, and withdrawal is the only unenrolment.**
  `users:remove_cert_binding` removes the record entry and both index entries.
  It is a distinct grant from enrolment because it is the direction that can
  widen an account, and it is distinct from `certs:revoke` because a binding
  outlives the certificates issued for its key.
- **`Lifecycle` is the only account-state field and the single source of truth
  for whether an account may authenticate** — `pending` · `active` ·
  `suspended` · `locked` · `disabled` · `deleting`. `User.CanAuthenticate()` is
  the check, and it fails closed on an absent state and on a state this build
  does not recognize.
- **A pending account can expire, and only the leader reaps it.** A pending
  create may set a TTL, stored as `User.PendingExpiresAt`; activation clears
  it. `user.PendingReaper` runs on the node on a ticker
  (`auth.pending_user_sweep_interval`, default `1m`, `off` disables) and acts
  only while the node is the Raft leader (a standalone node is always leader).
  Each sweep walks every tenant's users, re-reads each candidate, and deletes
  only a record still `pending` past its expiry — with its role assignments
  and enrolled factors — auditing `pending_reaped`. An `active` account, or a
  pending one with no TTL, is never touched.
- **`deleting` is terminal.** A deletion writes it before its first mutation,
  and from that instant no concurrent enable, and no credential ceremony
  finishing late, can make the account authenticable again. `DeleteUser` marks
  the record before its own cascade, and a terminal record accepts no mutation
  at all — not an update, not a login timestamp, and above all not a new
  certificate binding.
- **`AuthMethods` is a policy qrdb enforces for the authenticators it owns.**
  An empty policy states no restriction. Where the method is not observable to
  qrdb — a forwarded assertion, a capability module's own session token — the
  layer that ran the ceremony enforces it, through the same exported
  `CheckAuthMethod` the middleware runs and with the method spelled by a qrdb
  constant (`MethodMTLS`, `MethodPIV`, `MethodWebAuthn`).
- **Group membership is not a qrdb field.** qrdb authorization resolves
  user → role bindings → roles → permissions, and nothing in it reads a group.
  A layer that needs group membership stores it itself.
- **`System: true` marks exactly one user — the cluster-wide bootstrap admin —
  and it, like the built-in roles, cannot be deleted.** No request on any
  transport can set the flag; it is populated once, in-process, by first-boot.
  A per-tenant admin created by tenant provisioning is an ordinary, deletable
  user.
- **Factor data is opaque.** qrdb never parses it, so a factor implementation
  cannot smuggle a decision past the PDP through its blob.
- **Invitation redemption is the one write any caller may make with no
  credential at all**, and every refusal before the token is spent is the
  SAME opaque answer regardless of cause. See
  [Invitation self-enrolment](#invitation-self-enrolment).

## What this feature deliberately does not do

- **No passwords.**
- **No hardware factor verification.** The `Factor` framework and the software
  mTLS factor are here; FIDO2, PIV and PKCS#11 come from go-xkms.
- **No external identity providers** (LDAP, PAM, TACACS+, RADIUS).
- **No permission invention at runtime.** The vocabulary is a registry populated
  at `init()`; `Parse` validates against it.
- **No groups.** qrdb stores no group membership, owns no group catalog, no
  group CRUD and no group→role resolution. Roles live here because qrdb's own
  PDP evaluates them; a group is an indirection for assigning roles to many
  users, and the layer that owns the mapping stores the membership and resolves
  it.

[Strict tenant isolation](../multi-tenancy/architecture.md#strict-tenant-isolation--design)
is partly built; where its design and this document differ, this document
describes the code.

## Companion documents

- [auth/README.md](../auth/README.md) — pluggable authentication interfaces and
  the default mTLS authenticator.
- [auth/roles.md](../auth/roles.md) — the built-in roles with their full
  permission matrix and the FIPS 140-3 AS10.03 separation-of-duties
  constraints.
- [auth/abac.md](../auth/abac.md) — attribute-based access control.
- [auth/layering.md](../auth/layering.md) — how the authorization layers compose.
- [auth/custom-authorizers.md](../auth/custom-authorizers.md) — replacing or
  extending the authorizer.
- [registration.md](registration.md) — registration policy design note (proposed, not built): `invite_only` or `open` per tenant and the public `Register` verb.
