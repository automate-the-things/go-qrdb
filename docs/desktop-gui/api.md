# Desktop GUI — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

**The GUI adds no server API.** That is the design: both of its transports reach
the same surfaces every other client uses.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Everything the GUI does (browser path) | the ordinary REST API **+ CORS** | — | — | — | — | the same permissions as any REST client |
| Everything the GUI does (desktop path) | — | — | — | — | Wails IPC → Go bindings → `sdk/go` → the embedded server, or a remote `qrdbd`, per the connection profile | the same permissions |
| A GUI-only endpoint | **none exists** | — | — | — | — | n/a |

**There is deliberately no privileged GUI surface.** A GUI user can do exactly
what a CLI user holding the same certificate can do, and nothing more.

The only server-side accommodation is **CORS** on the REST API, so a browser
can reach it.

## The two client paths

| Path | Chain |
|---|---|
| Desktop | Svelte → `@qrdb/sdk` `WailsClient` → Wails IPC → Go bindings (`cmd/qrdb/bindings_*.go`) → `sdk/go` → the embedded `qrdbd`, or a remote `qrdbd`, per the connection profile |
| Browser | Svelte → `@qrdb/sdk` `RestClient` → `fetch()` + JSON → `pkg/api/rest` (+ CORS) → `qrdbd` |

`getClient()` auto-detects the runtime and returns the right one. Frontend code
does not branch.

### Desktop access bindings

The access pages (roles, policies, permissions, auth factors, tenants) call
these bindings on the desktop path. Each one calls the same `sdk/go` method the
REST route reaches.

| Go binding method | TS client call | What it does |
|---|---|---|
| `RoleBinding.Reconcile(tenantID)` | `client.roles.reconcile(tenantId?)` | Converges a tenant's built-in roles (empty: the caller's tenant) onto this build's definitions and reports what changed |
| `RoleBinding.Authorize(req)` | `client.roles.authorize(req)` | Evaluates whether an identity may perform an action on a resource; returns the decision and reason (the identity is required) |
| `PolicyBinding.List()` | `client.policies.list()` | Lists the ABAC policies |
| `PolicyBinding.Get(name)` | `client.policies.get(name)` | Reads one ABAC policy |
| `PolicyBinding.Create(policy)` | `client.policies.create(policy)` | Creates an ABAC policy |
| `PolicyBinding.Update(name, policy)` | `client.policies.update(name, policy)` | Replaces an ABAC policy |
| `PolicyBinding.Delete(name)` | `client.policies.delete(name)` | Deletes an ABAC policy |
| `UserFactorBinding.List(userID)` | `client.userFactors.list(userId)` | Lists a user's auth factors (user IDs travel as decimal strings) |
| `UserFactorBinding.Get(factorID)` | `client.userFactors.get(factorId)` | Reads one auth factor |
| `UserFactorBinding.Add(input)` | `client.userFactors.add(req)` | Enrols a new auth factor for a user |
| `UserFactorBinding.SetLabel(factorID, label)` | `client.userFactors.setLabel(factorId, label)` | Renames an auth factor |
| `UserFactorBinding.Revoke(factorID, force)` | `client.userFactors.revoke(factorId, force?)` | Revokes an auth factor |
| `UserFactorBinding.Delete(factorID, force)` | `client.userFactors.delete(factorId, force?)` | Deletes an auth factor |
| `UserFactorBinding.Rotate(oldFactorID, input)` | `client.userFactors.rotate(oldFactorId, newFactor)` | Replaces an auth factor with a new one |
| `CertBinding.ListDelegationPolicies()` | `client.certs.listDelegationPolicies()` | Lists the certificate delegation policies of the caller's tenant |
| `CertBinding.PutDelegationPolicy(req)` | `client.certs.putDelegationPolicy(req)` | Creates or replaces a principal's delegation policy (scope, TTL) |
| `CertBinding.DeleteDelegationPolicy(principal)` | `client.certs.deleteDelegationPolicy(principal)` | Deletes a principal's delegation policy |
| `TenantBinding.ListDeleted(pageSize, pageToken)` | `client.tenants.listDeleted(opts?)` | Lists the deleted-tenant tombstones, one page at a time |
| `TenantBinding.ReconcileDeleted()` | `client.tenants.reconcileDeleted()` | Finishes the cleanup of deleted tenants and reports the result |

## `@qrdb/sdk`

The TypeScript package mirrors the Go SDK's shape: a client interface, per-area
service interfaces, a factory, two transport implementations, watch streaming,
and a typed error hierarchy — transport, service, vector, management and feature
errors, so a frontend can tell "the server refused" from "the connection
failed".

Full reference: [typescript-sdk/](../typescript-sdk/).

## Authentication

**mTLS at the TLS handshake; no login endpoint, no password field, no token.**
The identity shown in the GUI header is the client certificate's Subject CN.

## Capability gating

Views follow the server's reported capabilities
(`GET /capabilities`, permission `admin:capabilities` — see
[../configuration/api.md](../configuration/api.md#capability-profile-response)). A
capability the server does not have produces no view, rather than a view that
errors on use.

## Versioning

Not applicable — this feature introduces no routes. The npm package is versioned
independently of the server; see
[typescript-sdk/](../typescript-sdk/).
