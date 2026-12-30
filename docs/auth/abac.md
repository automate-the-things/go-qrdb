# ABAC Authorization Decorator

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-10-23
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

`pkg/auth/abac` layers attribute-based access control over the RBAC
authorizer. It is the canonical home of the policy engine (compiler,
resource trie, condition parser, evaluator); it does not store, replicate or
cache policies, which the host supplies.

## Decorator semantics

`abac.Decorate(inner, opts...)` returns an `auth.Authorizer` composing
ABAC with the wrapped (RBAC) authorizer:

1. **Explicit DENY match** → deny immediately with `*abac.PolicyDeniedError`
   (wraps `auth.ErrUnauthorized`, names the policy and rule). ABAC deny
   overrides an RBAC allow.
2. **Explicit ALLOW match** → allow immediately. ABAC can grant beyond RBAC.
3. **No rule matched** → delegate to the inner authorizer. RBAC decides.

With zero policies configured (and `WithLiveReload` not supplied), `Decorate`
returns the inner authorizer unchanged. Deny rules of
**all** applicable policies are evaluated before any allow rule
(deny-overrides combining), so an allow in one policy can never shadow a
deny in another.

### Tenant scoping

Policies are owned by `metadata.tenant`. A request targeting tenant *T*
(from `tenant.FromContext`) is evaluated against *T*'s policies **plus the
reserved system tenant's policies** — system-tenant policies are
platform-wide guardrails. One tenant's policies never affect another
tenant. When the target *is* the system tenant, the set is evaluated once.

The check subject is built from the `auth.Identity`: `Subject` becomes
the subject's `ID` (`subject.id`), `AccountName()` its `Name`
(`subject.name`), and `TenantID` and `Roles` map directly; `Authenticated`
is true only for a non-nil identity. A nil identity matches no policy and always falls through
to the inner authorizer. The target tenant is available in conditions as
`request.tenant`.

The subject carries two attribute namespaces, and they are never merged:

| Namespace | Source | Condition | `match` key |
|---|---|---|---|
| authenticated | `Identity.Metadata` — certificate fields, token claims | `subject.attrs.<key>` | `<key>` |
| user record | `Identity.Attributes` — the user's stored `attributes`, written by an administrator holding `roles:assign` | `subject.user_attrs.<key>` | `user_attrs.<key>` |

A bare name only ever reads the authenticated namespace. A user-record
attribute called `organization` is therefore invisible to a policy that
matches `organization`, whether or not the authenticator set one: nobody who
can edit a user record can forge a value a policy treats as coming from the
certificate or token.

### Live reload

The active policy set can be replaced at runtime, without restarting the
process, via `Decorator.Reload(policies []*abac.Policy) error`. Reload
compiles and validates the new set before swapping it in: a failed reload
(bad policy, parse error) returns the typed compilation/validation error and
leaves the previously active set fully in force — a reload never partially
applies. The swap is a single atomic pointer store, so `Authorize` reads the
active set lock-free and concurrently with any number of in-flight `Reload`
calls.

`Decorate` returns a `*Decorator` (which implements `Reload`) whenever it
wraps at all — i.e. whenever at least one policy was configured, or
`WithLiveReload()` was passed. `WithLiveReload` forces the wrapper even with
zero initial policies, so an embedder that starts with none can still add
its first policy later (e.g. from a downstream policy CRUD store) instead of
restarting.

`sdk/go/node.Node` exposes the seam as `Node.ABACPolicyReloader()
abac.PolicyReloader`, non-nil whenever the node was built with
`WithABACPolicies`, `WithABACPolicyDir`, or `WithABACLiveReload`. The
embedded in-process transport (`node.Client().RBAC()`) and, when auth is
enabled, every network transport's `AuthMiddleware` (REST, gRPC, unix, QUIC,
MCP, MySQL, PostgreSQL) share the SAME composed authorizer instance
(`pkg/auth/wiring.AuthorizerConfig.Authorizer` /
`AuthMiddlewareConfig.Authorizer`), so a single `Reload` call is visible to
every transport atomically — qrdb stays the one authorization decision
point rather than each transport caching an independently-reloadable copy.

## Configuration

qrdbd (`auth.abac` in the daemon YAML; config-only, no CLI flag):

```yaml
auth:
  enabled: true
  abac:
    enabled: true
    policy_dir: /etc/qrdb/abac
```

`enabled: true` with an empty `policy_dir` fails validation. A missing
directory, unparsable file, or invalid/uncompilable policy aborts the boot
(fail closed). The decorator wraps the single authorizer handed to the
auth middleware, so every transport (REST/gRPC/QUIC/MCP/Unix) enforces the
composed decision, and the middleware audits it on the one path.

Embedded hosts (xkms, quicbaas) enable it per node — via the SDK only:

```go
n, err := node.NewStandaloneNode(ctx, cfg, nil,
    node.WithABACPolicyDir("/etc/xkms/abac"),          // and/or
    node.WithABACPolicies([]*qrdbsdk.ABACPolicy{...}), // programmatic
    node.WithABACLiveReload(),                         // keep Reload available even from zero policies
)

// Later, e.g. from a policy CRUD handler:
if reloader := n.ABACPolicyReloader(); reloader != nil {
    if err := reloader.Reload(updatedPolicies); err != nil {
        // typed error (e.g. *abac.CompilationFailedError); the previous
        // policy set is still fully in force.
    }
}
```

SDK re-exports (`sdk/go/types_abac.go`): `ABACPolicy`, `ABACRule`,
`ABACEffectAllow/Deny`, `ABACPolicyReloader`, `DecorateAuthorizer`,
`ABACWithPolicyDir`, `ABACWithPolicies`, `ABACWithLiveReload`,
`LoadABACPolicyDir`, `LoadABACPolicyFile`, `ABACPolicyDeniedError`, plus
`DaemonAuthABACConfig` in the daemon config aliases. `node.WithABACLiveReload`
and `Node.ABACPolicyReloader` live in `sdk/go/node`, imported directly (not
re-exported through `sdk/go`).

The condition parser is re-exported beside them, so a consumer validates a
condition expression with the parser the server evaluates, not a fork of it:

- `ABACConditionParser` is `abac.ConditionParser`.
- `NewABACConditionParser` is `abac.NewConditionParser`.
- `ABACCompiledCondition` is `abac.CompiledCondition`, the result of `Parse`.
- `ABACConditionParseError` is `abac.ConditionParseError`, the error `Parse`
  returns; match it with `errors.As`.

## Policy schema

```yaml
apiVersion: abac.qrdb.io/v1
kind: Policy
metadata:
  name: engineering-guardrail
  tenant: system        # system = platform-wide; otherwise tenant-scoped
  priority: 100         # higher evaluates first
spec:
  enabled: true         # optional; absent means enabled, false skips the policy
  subjects:             # who the policy applies to (any one selector matches)
    users: ["alice"]
    groups: ["editors"]
    roles: ["admin"]
    services: ["api-service"]
    match: { department: engineering, level: { gte: 3 }, user_attrs.region: us-east }
    authenticated: true # any authenticated subject
    any: false          # everyone, including anonymous
  variables:
    env: production
  rules:
    - name: deny-secret-reads
      effect: deny      # allow | deny
      priority: 10
      actions: ["read", "write*"]        # "*" and trailing-* prefix match
      resources: ["/secrets/**"]         # exact, *, **, ${var}, in-segment globs
      when:                              # all must be true
        - expression: subject.attrs.clearance < 3
      unless:                            # all must be false
        - expression: request.tenant == "system"
```

### Service subjects

`subjects.services` names service principals. An entry is the service's name,
the identifier of its record, or its subject identifier
(`qrdb-service:<name>`). The entry resolves to the service's record in the
service's own tenant
([service principals](../identity-rbac/api.md#capability-matrix--service-principals)):

| The service's record | An `allow` that names it | A `deny` that names it |
|---|---|---|
| Active, in the policy's tenant | applies | applies |
| Disabled | does not apply | applies |
| None, or in another tenant than the policy's | does not apply | applies |
| Cannot be read | the call is refused | the call is refused |

A service of another tenant is named together with that tenant, as
`spiffe://<tenant>/svc/<name>`. Every other form of the entry means a service
of the policy's own tenant. See
[a service of another tenant](#a-service-of-another-tenant).

So a policy written before service principals had records keeps every `deny`
that names a service, and **each `allow` that names a service stops applying
until an active record of that name exists in the policy's tenant**. Create
the record in that tenant to bring the allow back: no policy changes. For the
principal of `node.WithServicePrincipal`, that tenant is the system tenant.
Until then the call falls through to RBAC, as any call that no rule matches.

The record is read on each call, so a create, disable or delete applies from
the service's next call. A policy that selects its subjects another way
(`any`, `authenticated`, `match`, `roles`) reads no record.

#### A service of another tenant

A service principal is refused in every tenant but its own. A tenant admits
one with an `allow` in a policy of its own that names the service with its
tenant:

```yaml
apiVersion: abac.qrdb.io/v1
kind: Policy
metadata:
  name: partner-billing
  tenant: acme                              # the tenant that admits
spec:
  subjects:
    services: ["spiffe://globex/svc/billing"]   # the service, and its tenant
  rules:
    - name: read-keys
      effect: allow
      actions: ["get"]
      resources: ["kv"]
```

- **Only a policy of the tenant the call acts in admits.** A policy of the
  service's own tenant or of the system tenant does not.
- **Only that entry admits.** No bare name, record identifier, role, group,
  `match`, `authenticated` or `any` lets a service of another tenant in, and a
  service of the same name in a third tenant stays refused.
- **The service gets what the policy allows, and nothing more.** The
  permissions it holds in its own tenant do not count, and one allowed action
  implies no other.
- **Its record in its own tenant must be active.** A disabled or deleted
  service is refused from its next call; a record that cannot be read refuses
  the call.
- **A `deny` needs no such care.** Any selector that matches the service
  refuses it, in a policy of the tenant or of the system tenant.
- **A service of the system tenant is never admitted this way.** It acts in a
  tenant only with a
  [delegation the tenant issues](../identity-rbac/architecture.md#tenant-issued-delegations).
- **Some calls stay refused.** A call that always works on the caller's own
  tenant (the audit query, certificates, trust anchors, delegations and
  invitations) is refused to a service of another tenant, whatever the policy
  says.
- **A tenant whose name is no SPIFFE trust domain** (lower-case letters,
  digits, `.`, `-` and `_`) cannot be named, so its services are not admitted
  anywhere else.

The `auth.authorize` record of such a call names the service as its subject
and the service's own tenant as its tenant, with the tenant it acted in under
`target_tenant`.

A service principal reaches a node under its own name in process only: a
network transport refuses it, unless it presents a delegation.

### Enabled

`spec.enabled` switches a policy off without deleting it. The field is
optional and presence-tracked: in Go it is `PolicySpec.Enabled *bool`, `nil`
when the document did not set it, and an absent field means enabled. With
`enabled: false` the evaluator skips the policy: its deny rules do not deny
and its allow rules do not allow, and a policy set holding only disabled
policies behaves as an empty one. A disabled policy is still validated and
compiled, so a malformed document fails the boot or the `Reload` whether or
not it is enabled.

The document is never normalised. A policy written without `enabled` is
held and re-serialised without it, and one written with `false` keeps
`false`, so a reader sees whether the field was set and not only its
effective value. `PolicySpec.EnabledSet()` reports presence and
`PolicySpec.IsEnabled()` the effective value (true when absent). The field
reaches the evaluator through its two policy inputs, the `policy_dir` files
and the SDK's `ABACPolicySpec`.

Every transport also carries a policy document, through the stored-policy
API: `qrdb abac policy create|get|list|update|delete`, REST
`/v1/abac/policies[/{name}]`, and the gRPC, Unix socket, QUIC and MCP
equivalents (the identity-rbac feature's [api.md](../identity-rbac/api.md)
and [cli.md](../identity-rbac/cli.md)). It stores the document as a record
of the caller's own tenant and returns it unchanged, `enabled` included: the
gRPC message's `spec.enabled` is an `optional bool`, so an unset field stays
unset. An update whose document carries `metadata.updated` replaces only
that stored version: if the policy was written since (every write moves
`updated` forward), the update fails as a conflict and the stored document
is unchanged, so a client resending a copy it read earlier cannot undo
another writer's edit. A document without `updated` replaces whatever is
stored. A stored policy does **not** feed the evaluator; the evaluator reads
only the two inputs above.

Condition expressions support comparison (`==`, `!=`, `>`, `>=`, `<`,
`<=`, `between`), string (`startswith`, `endswith`, `contains`,
`matches`, `like`), set (`in` — including CIDR for IPs — `notin`, `containsall`,
`containsany`, `notcontains`, `overlaps`, `disjoint`), existence (`exists`, `notexists`),
and logical (`and`, `or`, `not`) operators over `subject.*`, `request.*`,
`resource`, and `time.*` fields. Parentheses group a sub-expression.

### Quoted condition values

A condition value may be written as an RFC 8259 (section 7) JSON string:
double quotes, backslash escapes and `\uXXXX`. The parser tokenizes before it
splits, so a quoted value is one token whatever it contains, including an
operator, ` and `, ` or `, a parenthesis or a comma:

```yaml
when:
  - expression: subject.attrs.team == "research and development" and request.tenant != "system"
  - expression: subject.attrs.label in ["a,b", "c"]
  - expression: subject.email matches "^[a-z]+@example\\.com$"
```

The escapes are exactly RFC 8259's: `\"`, `\\`, `\/`, `\b`, `\f`, `\n`,
`\r`, `\t` and `\uXXXX` with four hex digits; a character outside the Basic
Multilingual Plane is written as a UTF-16 surrogate pair of two `\uXXXX`
escapes. A quoted value is decoded once, when the condition is parsed, and
compares equal to the attribute value it decodes to:

```yaml
when:
  # matches the attribute value: R&D, "core" and ops
  - expression: subject.attrs.department == "R&D, \"core\" and ops"
```

An unquoted value keeps its meaning and is read as written. A quoted value is
a whole operand or list element; JSON double quotes are the only quoting form.
`Parse` returns `ConditionParseError` for an unterminated quote, an escape
RFC 8259 does not define (a regular expression writes `\.` as `\\.`), a
`\uXXXX` escape without four hex digits, a surrogate escape that is not half
of a high-then-low pair (RFC 8259 section 8.2 leaves its meaning
unpredictable, so it is refused rather than replaced), an unescaped control
character (U+0000 to U+001F), text that is not UTF-8, text joined to a quoted
value, and a single-quoted value, whose error names the double-quoted form.
The error's `Offset` is the byte offset in its `Expression` at which the
failure was found: the offending byte of a quoted value, or the start of the
operand that could not be parsed.
