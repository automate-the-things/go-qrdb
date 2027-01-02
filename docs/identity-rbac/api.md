# Identity and RBAC — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

## Capability matrix — users

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.Users()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create | `POST /users` | `CreateUser` | `user.Create` | `qrdb_user_create` | `CreateUser` | `users:create` |
| Get by ID | `GET /users/{id}` | `GetUser` | `user.Get` | `qrdb_user_get` | `GetUser` | `users:read` |
| Get by username | `GET /users/by-username/{username}` | `GetUserByUsername` | `user.GetByUsername` | `qrdb_user_get_by_username` | `GetUserByUsername` | own tenant: `users:read`; another tenant: **`users:read:cross`** |
| Get by email (canonical login key) | `POST /users/lookup` | `GetUserByEmail` | `user.GetByEmail` | `qrdb_user_get_by_email` | `GetUserByEmail` | own tenant: `users:read`; another tenant: **`users:read:cross`** |
| Get by cert thumbprint | `GET /users/by-cert-thumbprint/{thumbprint}` | `GetUserByCertThumbprint` | `user.GetByCertThumbprint` | `qrdb_user_get_by_cert_thumbprint` | `GetUserByCertThumbprint` | `users:get_by_cert_thumbprint` |
| Add cert binding | `POST /users/{id}/cert-bindings` | `AddCertBinding` | `user.AddCertBinding` | `qrdb_user_add_cert_binding` | `AddCertBinding` | `users:add_cert_binding` |
| Activate pending with first cert binding | `POST /users/{id}/activate-with-cert-binding` | `ActivateWithCertBinding` | `user.ActivateWithCertBinding` | `qrdb_user_activate_with_cert_binding` | `ActivateWithCertBinding` | `users:add_cert_binding` |
| Withdraw cert binding | `DELETE /users/{id}/cert-bindings/{thumbprint}` | `RemoveCertBinding` | `user.RemoveCertBinding` | `qrdb_user_remove_cert_binding` | `RemoveCertBinding` | `users:remove_cert_binding` |
| Update | `PUT /users/{id}` | `UpdateUser` | `user.Update` | `qrdb_user_update` | `UpdateUser` | `users:update` |
| Delete | `DELETE /users/{id}` | `DeleteUser` | `user.Delete` | `qrdb_user_delete` | `DeleteUser` | `users:delete` |
| List | `GET /users/list` | `ListUsers` | `user.List` | `qrdb_user_list` | `ListUsers` | own tenant: `users:list`; another tenant: **`users:list:cross`** |
| Enable | `POST /users/{id}/enable` | `EnableUser` | `user.Enable` | `qrdb_user_enable` | `EnableUser` | `users:enable` |
| Activate pending | `POST /users/{id}/activate` | `ActivatePending` | `user.ActivatePending` | `qrdb_user_activate_pending` | `ActivatePending` | `users:enable` |
| Disable | `POST /users/{id}/disable` | `DisableUser` | `user.Disable` | `qrdb_user_disable` | `DisableUser` | `users:disable` |
| Suspend | `POST /users/{id}/suspend` | `SuspendUser` | `user.Suspend` | `qrdb_user_suspend` | `SuspendUser` | `users:suspend` |
| Unsuspend | `POST /users/{id}/unsuspend` | `UnsuspendUser` | `user.Unsuspend` | `qrdb_user_unsuspend` | `UnsuspendUser` | `users:unsuspend` |

Activate-with-cert-binding takes the same body as add cert binding
(`thumbprint`, optional `notAfterUnix`/`not_after_unix`). It is authorized
exactly like add cert binding (`users:add_cert_binding` plus the
certificate-target guard). It moves a `pending` account to `active` and
records its first binding in one commit. An account that is no longer
pending, or is still pending but already holds a binding, is refused with
`transport.AccountNotPendingError{ID, Lifecycle, HasCredential}` and nothing
is written. Of N concurrent callers, exactly one succeeds. The refusal is the
structured reason `ACCOUNT_NOT_PENDING` (class FailedPrecondition) on every
wire, so `errors.As` matches it on every transport. It is distinct from a
validation error, `CertBindingExpiredError` and store errors.

## Capability matrix — invitation self-enrolment

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`transport.InvitationClient`) | `scp` permission |
|---|---|---|---|---|---|---|
| Invite a user | `POST /users/invite` | `InviteUser` | `user.Invite` | `qrdb_user_invite` | `InviteUser` | `users:invite` |
| Redeem an invitation | `POST /invitations/redeem` (public) | `RedeemInvitation` (public method) | `invitation.Redeem` (public frame) | `qrdb_invitation_redeem` on the separate, public `/mcp/enroll` server | `RedeemInvitation` | none — unauthenticated |

Invite is `ScopeSelfStrict`: it acts on the caller's own tenant, same as
every certificate-enrolment verb. Redeem is the one capability in this
document reachable with no credential at all; see
[../identity-rbac/architecture.md#invitation-self-enrolment](architecture.md#invitation-self-enrolment)
for why, and for the per-source/per-tenant throttling and optional key
pinning that compensate for having no identity to rate-limit by.

Both requests take the same fields regardless of transport: `username`,
optional `email`, `name`, `roleIDs` (or `role_ids`) and
`keyPinFingerprint`/`key_pin_fingerprint` for invite; `tenantID`/`tenant_id`,
`token`, `csrPEM`/`csr_pem` (required — the proof of possession) and
optional `certPEM`/`cert_pem` plus `chainPEM`/`chain_pem` for a
bring-your-own certificate, for redeem. A successful invite returns the
token exactly once:

```json
{
  "id": "3",
  "token": "a94e3f1b...",
  "expiresAt": "<RFC 3339 time>",
  "userID": "9",
  "username": "bob",
  "tenantID": "acme",
  "created": true,
  "keyPinFingerprint": ""
}
```

A successful redemption returns the same `enrolledCertResponse` shape
`POST /certs/issue` and `POST /certs/enroll` do. Every refusal of a redeem
request, whatever the cause, is `401 Unauthorized` with the same message:
see [Status and error mapping](#status-and-error-mapping).

## Capability matrix — roles and permissions

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.Roles()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create role | `POST /roles` | `CreateRole` | `role.Create` | `qrdb_role_create` | `CreateRole` | `roles:create` |
| Get role | `GET /roles/{id}` | `GetRole` | `role.Get` | `qrdb_role_get` | `GetRole` | `roles:read` |
| Get role by name | `GET /roles/by-name?tenant_id=&name=` | `GetRoleByName` | `role.GetByName` | `qrdb_role_get_by_name` | `GetRoleByName` | own tenant: `roles:read`; another tenant: **`roles:read:cross`** |
| Update role | `PUT /roles/{id}` | `UpdateRole` | `role.Update` | `qrdb_role_update` | `UpdateRole` | `roles:update` |
| Delete role | `DELETE /roles/{id}` | `DeleteRole` | `role.Delete` | `qrdb_role_delete` | `DeleteRole` | `roles:delete` |
| List roles | `GET /roles/list` | `ListRoles` | `role.List` | `qrdb_role_list` | `ListRoles` | own tenant: `roles:list`; another tenant: **`roles:list:cross`** |
| Assign role | `POST /roles/assign` | `AssignRole` | `role.Assign` | `qrdb_role_assign` | `AssignRole` | `roles:assign` |
| Unassign role | `POST /roles/unassign` | `UnassignRole` | `role.Unassign` | `qrdb_role_unassign` | `UnassignRole` | `roles:unassign` |
| List permissions | `GET /permissions` | `ListPermissions` | `role.ListPermissions` | `qrdb_permissions_list` | `Client.Permissions()` | `permissions:list` |
| List the permission catalog (with scopes) | `GET /permissions/catalog` | `ListPermissionCatalog` | `role.ListPermissionCatalog` | `qrdb_permissions_catalog` | `Client.Permissions().List` / `Lookup` / `LookupScope` | `permissions:list` |
| Resolve role permissions | `POST /roles/resolve-permissions` | `ResolveRolePermissions` | `role.ResolvePermissions` | `qrdb_permissions_resolve` | `ResolvePermissions` | `permissions:resolve` |
| List own effective permissions | `GET /permissions/own` | `ListOwnPermissions` | `role.ListOwnPermissions` | `qrdb_permissions_own` | `Client.RBAC().ListOwnPermissions` | identity-gated |
| Authorize an identity | `POST /permissions/authorize` | `Authorize` | `role.Authorize` | `qrdb_permissions_authorize` | `Client.RBAC().Authorize` | identity-gated; `permissions:resolve` for another identity |
| Reconcile built-in roles | `POST /roles/reconcile` | `ReconcileBuiltInRoles` | `role.ReconcileBuiltIn` | `qrdb_role_reconcile_builtin` | `ReconcileBuiltInRoles` | `roles:create` |
| Reconcile built-in roles in every tenant | `POST /roles/reconcile/all-tenants` | `ReconcileBuiltInRolesAllTenants` | `role.ReconcileBuiltInAllTenants` | `qrdb_role_reconcile_builtin_all_tenants` | `ReconcileBuiltInRolesAllTenants` | `roles:reconcile_all`, system tenant only |

Reconcile carries **`roles:create`**, not a permission of its own. It IS the
seeding operation applied to an existing tenant, and a dedicated permission
would be absent from any role that lacks it — so nobody would hold the grant
needed to repair that exact absence.

**All-tenant reconcile** takes no request body and answers
`{"tenants": [<reconcile report>...], "skipped": [{"tenant_id", "reason",
"detail"}], "failed": [{"tenant_id", "error"}]}`. Every live tenant is
reconciled independently, the system tenant first. A sealed tenant is skipped
with reason `sealed`, a tenant that refuses the call with reason `refused`. A
tenant that fails is reported in `failed` and the pass continues, so the call
itself succeeds. It carries the cross-tenant permission `roles:reconcile_all`,
which the system tenant's built-in Admin role holds in the standard posture
and the system SO alone holds under strict separation. A caller
bound to any other tenant is refused with 403 / `PermissionDenied`. Under
strict separation of duties both the single-tenant and the all-tenants
reconcile run only as an SO, and the system Admin is refused them with 403 /
`PermissionDenied`. A node without a tenant service
answers 501 / `Unimplemented`, and its MCP server does not list the tool. QUIC
carries the request and response as protobuf
(`ReconcileBuiltInRolesAllTenantsResponse`).

The bootstrap problem that `roles:create` avoids for the single-tenant verb
applies here once: a system Admin role stored before `roles:reconcile_all`
existed lacks it. The single-tenant reconcile of the system tenant, which needs
only `roles:create`, grants it. Run that first.

Under strict separation of duties (below), `CreateRole` and
`ReconcileBuiltInRoles` additionally run only as a **separate Security
Officer** of the tenant they act on: a caller holding that tenant's `so` role
and not its `admin` role. The tenant Admin, which holds `roles:create`, is
refused with `SORoleRequiredError`; an account left holding both `so` and
`admin` from the standard posture is refused with `SORoleConflictError`; a
caller of another tenant, the `system` tenant's included, is refused with
`SORoleRequiredError`. The check runs on every transport after the route's own
permission check. In the standard posture `roles:create` alone decides, as
before.

**Permission catalog.** `ListPermissionCatalog` takes no request and answers
every registered permission with its resource, action and scope, sorted by
name:

```json
{"permissions": [{"name": "kv:get", "resource": "kv", "action": "get", "scope": "self"}]}
```

`Client.Permissions()` is a required capability: every transport (embedded,
gRPC, REST, QUIC, Unix, MCP) implements `transport.PermissionProvider`, so it
never returns nil on an open client (it returns nil only after `Close`). The
remote transports serve it over `ListPermissionCatalog`. `Lookup` and
`LookupScope` return `*transport.PermissionNotFoundError` for an unknown name,
and `LookupScope` returns an error, never `self`, when an entry has an empty
scope. `Client.RBAC()` still returns **nil** on a transport that does not
implement `RBACProvider`; nil-check it.

`CustodianGroups()` and `Shares()` are not part of this capability set: they
were removed when share holders were unified (b53a019c15) and the
ShareService was deleted (f704da972e).

**Own permissions and Authorize are identity-gated.** Any authenticated
caller may list its own effective permissions and ask whether it may perform
an action: neither needs a grant of its own, because the answer is about the
caller. A grant admits a required permission when it is the exact
`resource:action`, `resource:*`, `*:action` or `*:*` (whole-segment wildcards
only; a glob prefix such as `ke*:sign` admits nothing). That rule is
`permission.Matches` (one grant) and `permission.Granted` (a resolved set),
which the RBAC authorizer calls and the Go SDK re-exports as
`sdk.PermissionMatches` and `sdk.PermissionGranted`, so an embedding service
decides with the server's own matcher. The own-permissions answer is the
caller's roles resolved and every wildcard expanded, deduplicated and sorted,
with each entry's scope:

```json
{"permissions": [{"name": "kv:get", "resource": "kv", "action": "get", "scope": "self"}]}
```

Authorize takes `{"identity": {"subject", "tenant_id", "roles"}, "resource",
"action"}` and answers `{"allowed": bool, "reason": string}`. An omitted
identity, or the caller's own, is evaluated directly; any other identity needs
`permissions:resolve` in that identity's tenant.

`Client.RBAC()` is non-nil on every transport. The REST, gRPC, Unix, QUIC and
MCP transports implement it over these endpoints, and the embedded transport
in process. `RBACClient.Authorize` returns nil when the action is allowed and
an `*transport.AuthorizationDeniedError` carrying the server's reason when it
is not; that error matches `auth.ErrUnauthorized` under `errors.Is`.
`RBACClient.ListPermissions(identity)` resolves the identity's roles through
the resolve-permissions endpoint, so it needs `permissions:resolve`, and
expands them the same way the own-permissions answer is expanded.

A composer addresses qrdb's system roles by their canonical, cluster-stable
IDs. `sdk.SystemRoleID(tenantID, name)` returns one role's ID, and
`sdk.SystemRoleIDs(tenantID)` returns the name-to-ID map of every system role
(the built-in roles and the owner role), each value equal to
`sdk.SystemRoleID(tenantID, name)`. Each role has exactly one canonical
(UUIDv8) ID; there is no legacy UUIDv5 alias. An empty tenant ID means the
system tenant, and each call returns a fresh map the caller may change.
Every tenant other than `system` has the built-in `tenant-agent` role
(`sdk.RoleNameTenantAgent`); the `system` tenant has none, and assigning
`sdk.SystemRoleID("system", sdk.RoleNameTenantAgent)` returns
`*sdk.RoleTenantAgentScopeError` (`InvalidArgument` on every transport).
A caller holding `tenant-agent` and not `admin` assigns and unassigns custom
roles only, each within its own permissions (the grant rule); its
`AssignRole` or `UnassignRole` of any built-in role, on any account, its own
included, returns `*sdk.RoleTenantAgentBuiltInRoleError`
(`*role.TenantAgentBuiltInRoleError`, `PermissionDenied` on every transport;
`Op` is `"assigned"` or `"unassigned"`) and changes nothing.
The `tenant-agent` role holds: `users:read`, `users:list`, `roles:read`,
`roles:list`, `permissions:list`, `groups:read`, `groups:list`,
`roles:assign`, `roles:unassign`, `audit:read`, `audit:query`,
`audit:stream`; the KV and
MVCC-read data permissions, `transaction:execute`, `batch:execute`,
`databases:read`, `databases:list`; `watch:watch`, `watch:watch_prefix`;
`lease:grant`, `lease:revoke`, `lease:keepalive`, `lease:ttl`, `lease:list`,
`mvcc:put_with_lease`; `index:query`, `index:scan`; `timeseries:write`,
`timeseries:write_batch`, `timeseries:query`, `timeseries:aggregate`,
`timeseries:write_point`, `timeseries:rich_query`, `timeseries:get_retention`,
`timeseries:list_metrics`; and the
vector data permissions (`vector:upsert`, `vector:get`, `vector:delete`,
`vector:batch_upsert`, `vector:batch_delete`, `vector:list`,
`vector:update_metadata`, `vector:search_similar`,
`vector:search_by_metadata`, `vector:hybrid_search`, `vector:search_by_id`,
`vector:namespace_list`, `vector:namespace_info`, `vector:get_index_stats`,
`vector:get_rebuild_progress`, `vector:get_compaction_progress`).
SQL data statements are authorized as `kv:range`. Any other call, including
schema changes, compaction, `secrets:*` and `credentials:*`, returns
`PermissionDenied`. See [../auth/roles.md](../auth/roles.md#the-tenant-agent-role-not-a-fips-role).

## Capability matrix — IAM groups

A group (`pkg/group`) is a named set of roles of one tenant; a member holds
the group's roles in addition to its own. The roles are unioned in when the
identity is bound, on every request, so a membership or group change applies
from the member's next request. The group is not a scope of its own: only
roles of the group's tenant, and only users of that tenant, take part.

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.Groups()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create group | `POST /groups` (201) | `CreateGroup` | `group.Create` | `qrdb_group_create` | `CreateGroup` | `groups:create` |
| Get group | `GET /groups/{id}` | `GetGroup` | `group.Get` | `qrdb_group_get` | `GetGroup` | `groups:read` |
| Get group by name | `GET /groups/by-name?tenantID=&name=` | `GetGroupByName` | `group.GetByName` | `qrdb_group_get_by_name` | `GetGroupByName` | `groups:read` |
| Update group | `PUT /groups/{id}` | `UpdateGroup` | `group.Update` | `qrdb_group_update` | `UpdateGroup` | `groups:update` |
| Delete group (members first) | `DELETE /groups/{id}` (204) | `DeleteGroup` | `group.Delete` | `qrdb_group_delete` | `DeleteGroup` | `groups:delete` |
| List groups | `GET /groups/list?tenantID=&page=&pageSize=` | `ListGroups` | `group.List` | `qrdb_group_list` | `ListGroups` | `groups:list` |
| Add member | `POST /groups/members/add` (204) | `AddGroupMember` | `group.AddMember` | `qrdb_group_add_member` | `AddGroupMember` | `groups:add_member` |
| Remove member | `POST /groups/members/remove` (204) | `RemoveGroupMember` | `group.RemoveMember` | `qrdb_group_remove_member` | `RemoveGroupMember` | `groups:remove_member` |
| List members | `GET /groups/members?groupID=` | `ListGroupMembers` | `group.ListMembers` | `qrdb_group_list_members` | `ListGroupMembers` | `groups:read` |

The JSON body of a group on REST, QUIC and MCP is
`{"id", "tenantID", "name", "description", "roleIDs", "createdAt",
"updatedAt"}`; a member is `{"userID", "username", "tenantID"}`; a membership
write is `{"userID", "groupID"}`. `userID` is the uint64 user ID as a decimal
JSON string (`"userID":"18446744073709551557"`) on REST, QUIC, MCP and the
desktop bindings, so a JavaScript client never rounds an ID above 2^53-1; a
JSON number is refused as a malformed request (REST 400). gRPC `user_id` is
a uint64 field, which protojson also renders as a string. Only a user account
is a member: a service principal's identifier, or any other string that is not
a user ID, is refused with `group.MemberNotUserError` (REST 400). An update sets only the fields it carries:
REST and QUIC `roleIDs` replaces the role set when present (`[]` clears it),
gRPC sets `role_ids` when `set_role_ids` is true, and the MCP `role_ids`
argument is comma-separated (empty clears).

The guards are the role guards (`pkg/auth/middleware/role_assignment.go`):
giving a group roles at create, or adding roles at update, requires the
caller to be allowed to assign each one, as `AssignRole` does; adding a
member requires that for every role the group carries; under strict
separation only the tenant's Security Officer may put the `so` role on a
group or take it from a member through one. Every verb acts in the caller's
own tenant unless the caller is of the system tenant, as the role verbs do.
The built-in `so` role holds every `groups:*` verb, `admin` all but
`groups:delete`, and `auditor` `groups:list` and `groups:read`.

## Capability matrix — service principals

A service principal (`pkg/serviceprincipal`) is the record of a service in one
tenant: a name, a state and a generated identifier. The subjects of an ABAC
policy resolve a service to it ([service
subjects](../auth/abac.md#service-subjects)). A service logs in with a
credential bound to its record ([below](#a-services-credentials)). The record
grants nothing by itself: a service may do what the roles bound to its record
give, and what a policy that names it allows.

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.ServicePrincipals()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create | `POST /service-principals` (201) | `CreateServicePrincipal` | `serviceprincipal.Create` | `qrdb_service_principal_create` | `CreateServicePrincipal` | `service_principals:create` |
| Get by ID | `GET /service-principals/{id}` | `GetServicePrincipal` | `serviceprincipal.Get` | `qrdb_service_principal_get` | `GetServicePrincipal` | `service_principals:read` |
| List | `GET /service-principals/list?tenantID=&page=&pageSize=` | `ListServicePrincipals` | `serviceprincipal.List` | `qrdb_service_principal_list` | `ListServicePrincipals` | `service_principals:list` |
| Disable | `POST /service-principals/{id}/disable` | `DisableServicePrincipal` | `serviceprincipal.Disable` | `qrdb_service_principal_disable` | `DisableServicePrincipal` | `service_principals:disable` |
| Delete | `DELETE /service-principals/{id}` (204) | `DeleteServicePrincipal` | `serviceprincipal.Delete` | `qrdb_service_principal_delete` | `DeleteServicePrincipal` | `service_principals:delete` |
| Bind a certificate | `POST /service-principals/{id}/certificates` (201) | `BindServicePrincipalCertificate` | `serviceprincipal.BindCertificate` | `qrdb_service_principal_bind_certificate` | `BindServicePrincipalCertificate` | `service_principals:bind_credential` |
| Create a client credential | `POST /service-principals/{id}/client-credentials` (201) | `CreateServicePrincipalClientCredential` | `serviceprincipal.CreateClientCredential` | `qrdb_service_principal_create_client_credential` | `CreateServicePrincipalClientCredential` | `service_principals:bind_credential` |
| Unbind a credential | `DELETE /service-principals/{id}/credentials/{credentialId}` (204) | `UnbindServicePrincipalCredential` | `serviceprincipal.UnbindCredential` | `qrdb_service_principal_unbind_credential` | `UnbindServicePrincipalCredential` | `service_principals:unbind_credential` |
| Bind a role | `PUT /service-principals/{id}/roles/{roleId}` | `BindServicePrincipalRole` | `serviceprincipal.BindRole` | `qrdb_service_principal_bind_role` | `BindServicePrincipalRole` | `roles:assign` |
| Unbind a role | `DELETE /service-principals/{id}/roles/{roleId}` | `UnbindServicePrincipalRole` | `serviceprincipal.UnbindRole` | `qrdb_service_principal_unbind_role` | `UnbindServicePrincipalRole` | `roles:unassign` |

The JSON body of a service principal is `{"id", "tenantId", "kind", "name",
"state", "createdAt", "updatedAt", "credentials", "roleIds", "management"}`.
`kind` is always `svc`; `state` is `active` or `disabled`; `management` is on a
[managed](#a-managed-service-principal) one only. A create takes `{"name",
"tenantId", "managed", "transports"}`; a list answers
`{"servicePrincipals", "total", "hasMore"}`, 50 to a page unless `pageSize`
asks for up to 1000.

- **The caller's own tenant, only.** A tenant in the request is optional and,
  when set, must be the caller's own, a system-tenant caller included. An
  identifier of another tenant's record is reported as not found.
- **A name** is 1 to 253 letters, digits, `.`, `_` and `-`, and not `.` or
  `..`. It is unique in its tenant while the record exists.
- **Disable** is final and answers the record; on a disabled record it changes
  nothing. A disabled service matches no `allow` of a policy; every `deny`
  that names it still applies.
- **Delete** removes the record and its credentials for good. A later record
  of the same name has a new identifier.
- **A role** is one of the principal's tenant, at most 64 to a record. The guard
  of `AssignRole` applies: the caller may bind only a role it could assign to an
  account. A bind and an unbind answer the record; binding a role already bound
  changes nothing. Deleting a role takes it off every record.
- **Each verb is audited** with the caller, as `service_principal.create`,
  `.read`, `.list`, `.disable`, `.delete`, `.bind_certificate`,
  `.create_client_credential`, `.unbind_credential`, `.bind_role` or
  `.unbind_role`, beside the
  `auth.authorize` record every call leaves, a refused one included.

| Condition | REST | gRPC / Unix |
|---|---|---|
| Name, issuer, identifier or transport not usable, or a 65th credential or role | 400 | `INVALID_ARGUMENT` |
| A tenant other than the caller's own | 403 | `PERMISSION_DENIED` |
| A role of a managed principal changed by any but its creator, or a managed create by a caller with no account or record | 403 | `PERMISSION_DENIED` |
| The tenant holds no record of the identifier, or the record no such credential or role | 404 | `NOT_FOUND` |
| Create of a name the tenant already holds, or bind of a certificate already bound | 409 | `ALREADY_EXISTS` |
| A change lost to concurrent writes (retry) | 409 | `ABORTED` |
| Client credential in a tenant with no credential store of its own | 409 | `FAILED_PRECONDITION` |

QUIC and MCP report the same error class as gRPC. On a cluster, create is
refused until every member supports the record, a new credential until every
member supports credentials, and a managed create and a role binding until every
member supports managed principals.

### A managed service principal

A create with `"managed": true` makes a principal that its creator manages:

- **The creator is the caller of the create**, read from its login and never
  from the request: an account, or another service principal. It is kept by
  identifier and tenant, in `management.creator`, so a later account of the same
  name is not the creator.
- **Only the creator binds and unbinds its roles.** Any other caller is refused,
  an administrator included (`serviceprincipal.ManagedError`), and the refusal
  is audited. The creator needs `roles:assign` or `roles:unassign`, and binds
  only a role it could assign.
- **It joins no group.** No service principal does.
- **A policy only narrows it.** An `allow` that matches it, by name, by role or
  by `any`, adds nothing to what its roles give; every `deny` applies
  ([service subjects](../auth/abac.md#service-subjects)).
- **It logs in only on the transports in `transports`**, from `grpc`, `mcp`,
  `quic`, `rest` and `unix`. With none named it logs in on none. On any other
  the login is refused after its credential is checked
  (`auth.ServiceTransportError`, REST 403, gRPC `PERMISSION_DENIED`), and the
  refusal is audited with the principal and the transport.

`managed` and `transports` are set at create and never change. Disabling or
deleting a managed principal takes the same permission as for any other.

### A service's credentials

A record holds up to 64 credentials, each `{"id", "kind", "createdAt"}` with
the fields of its kind. A credential proves the one record it is bound to, and
a disabled record proves nothing at a new login.

**A certificate** (`kind` `certificate`, with `name` and `issuer`) is a workload
certificate with the SPIFFE ID `spiffe://<tenant>/svc/<name>`. Bind it with
`{"name", "issuer"}`; `issuer` is the hex SHA-256 of the public key of the CA
that signs it:

```bash
openssl x509 -in ca.pem -noout -pubkey | openssl pkey -pubin -outform DER | sha256sum
```

- The CA must be the tenant's own: its login CA or a trust anchor it registered.
- A name and issuer is bound to one record of the tenant at a time.
- A `svc` certificate that is not bound, of another issuer or of another tenant
  is refused with 401. It is never read as a user's.

**A client credential** (`kind` `client_credential`, with `secretRef`) is an
identifier and a secret the server generates. The answer to its creation is
`{"servicePrincipal", "credentialId", "clientId", "secret"}`, and **the only
one that carries the secret**: it cannot be read again. The service sends both
as HTTP Basic credentials, `clientId` as the user name:

```bash
curl --cacert ca.pem -u "$CLIENT_ID:$CLIENT_SECRET" https://qrdb.example.com:8443/kv/invoice
```

- REST and MCP read them from the `Authorization` header, gRPC and the Unix
  socket from the `authorization` metadata. QUIC carries no such header: a
  service logs in there with a certificate.
- The SDK clients create the credential but have no option to send it.
- A listener that requires a client certificate ends such a connection first.
  Set `tls.client_auth` to `request` to accept both.
- The secret is held in the tenant's credential store under the name in
  `secretRef`. The credential verbs refuse that name, so access to the store's
  API gives no access to the secret. **A tenant without a barrier of its own has
  no such store**, and is refused a client credential.

A login gives the service no role. What it may do is what the ABAC policies that
name it allow. Unbinding a credential, or disabling or deleting the record, ends
its use at the next login; a connection already open is not closed.

## Capability matrix — stored ABAC policies

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.ABACPolicies()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create policy | `POST /v1/abac/policies` | `CreateABACPolicy` | `abacpolicy.Create` | `qrdb_abac_policy_create` | `CreateABACPolicy` | `abac_policies:create` |
| Get policy | `GET /v1/abac/policies/{name}` | `GetABACPolicy` | `abacpolicy.Get` | `qrdb_abac_policy_get` | `GetABACPolicy` | `abac_policies:read` |
| List policies | `GET /v1/abac/policies` | `ListABACPolicies` | `abacpolicy.List` | `qrdb_abac_policy_list` | `ListABACPolicies` | `abac_policies:list` |
| Update policy | `PUT /v1/abac/policies/{name}` | `UpdateABACPolicy` | `abacpolicy.Update` | `qrdb_abac_policy_update` | `UpdateABACPolicy` | `abac_policies:update` |
| Delete policy | `DELETE /v1/abac/policies/{name}` | `DeleteABACPolicy` | `abacpolicy.Delete` | `qrdb_abac_policy_delete` | `DeleteABACPolicy` | `abac_policies:delete` |

A stored policy is the ABAC policy document of [the ABAC
reference](../auth/abac.md) (`apiVersion`, `kind`, `metadata`, `spec`), kept
as a record of the **caller's own tenant**. Every capability acts on that
tenant: a `tenant_id`, or a document's `metadata.tenant`, is optional and,
when set, must name it; any other tenant is refused with 403 /
`PERMISSION_DENIED`, a system-tenant caller included. The five permissions
are self-scoped and the built-in `admin` role holds all of them. A node wires
the policy service whenever it has a tenant store resolver; without one, REST,
QUIC and MCP do not register these routes and tools, and the gRPC and Unix
RPCs answer `UNIMPLEMENTED` (the policy service is not configured).

**Stored policies do not feed the evaluator yet.** The ABAC evaluator still
reads only the `policy_dir` files and the SDK's `ABACPolicySpec`; storing,
updating or deleting a policy here does not change an authorization
decision.

Request and response bodies:

- **Create** and **Update** take one policy document and return the stored
  document. REST answers create with 201 and update with 200; REST takes the
  document as JSON, MCP as a JSON string in the `policy` argument, gRPC, Unix
  and QUIC as the `ABACPolicy` message, whose fields follow the document field
  for field. The server validates and compiles the document first, so a
  document the evaluator would reject is refused with 400 /
  `INVALID_ARGUMENT`. On REST update, the `{name}` in the path must equal
  `metadata.name` (400 otherwise).
- **Get** returns one document; **List** returns
  `{"policies": [<document>, ...]}` (gRPC `ABACPolicyListResponse`), sorted by
  name. Both take an optional tenant: REST and MCP `tenant_id`, gRPC, Unix and
  QUIC `ABACPolicyRequest.tenant_id` / `ABACPolicyListRequest.tenant_id`.
- **Delete** returns REST 204 and gRPC `google.protobuf.Empty`.

Every read returns the document exactly as it was written. `spec.enabled` is
presence-tracked (an `optional bool` in the gRPC message): an unset field
stays unset and `false` stays `false`. `metadata.created` and
`metadata.updated` are RFC 3339 timestamps the server sets; a value sent on a
write is ignored, and an update keeps the creation time.

A policy name is 1 to 253 bytes of letters, digits, `.`, `_` and `-`,
starting with a letter or digit.

| Condition | REST | gRPC / Unix |
|---|---|---|
| Created | 201 | `OK` |
| Read, listed or updated | 200 | `OK` |
| Deleted | 204 | `OK` |
| Document or name invalid, does not decode, or does not compile; REST path name differs from `metadata.name` | 400 | `INVALID_ARGUMENT` |
| Create of a name the tenant already holds | 409 | `ALREADY_EXISTS` |
| Get, update or delete of a name the tenant does not hold | 404 | `NOT_FOUND` |
| Update or delete lost to a concurrent write (re-read and retry) | 409 | `ABORTED` |
| A tenant other than the caller's own | 403 | `PERMISSION_DENIED` |
| The tenant's store does not support guarded writes | 501 | `UNIMPLEMENTED` |
| A stored record does not decode, or its name does not match its key | 500 | `DATA_LOSS` |

QUIC and MCP report the same error class as gRPC. List returns the tenant's
whole policy set and is not paginated.

## Authentication

**mTLS, passwordless, on every transport.** There is no login endpoint that
takes a password, and no password field anywhere in the user model.

| Certificate field | Maps to |
|---|---|
| Subject CN | `Username` |
| Subject OU (the first) | `TenantID`, which must agree with the SAN |
| SPIFFE ID URI SAN `spiffe://<tenant>/<kind>/<name>`: its trust domain | `TenantID`, which must agree with the OU |
| base64url SHA-256 of `SubjectPublicKeyInfo` | `CertBindings[].Thumbprint` |

**The tenant comes from the certificate, never from a request field.** That is
the root of tenant isolation in every other feature.

**The CN selects the account; the Subject is its user id.** Once a request
resolves to an account, `Identity.Subject` is that account's immutable user id
in decimal, `Identity.UserID` the same id and `Identity.Username` its current
name, on every transport. A rename or an email change moves no Subject, so no
audit actor or other reader keyed on it
([architecture](architecture.md#the-subject-is-the-user-id)).

`GET /users/by-cert-thumbprint/{thumbprint}` is the lookup that turns a
presented certificate into a user. Because the thumbprint is over the public
key, a renewed certificate for the same key resolves to the same user.

**The lookup searches the context tenant only.** There is no cross-tenant
thumbprint index. A composing host that resolves a verified certificate before
any tenant is bound (a public route, where the middleware authenticates
nothing) derives the tenant with the same rule the mTLS authenticator uses,
binds it, and looks the thumbprint up within it:

```go
tenantID, err := sdk.TenantFromClientCert(cert, clusterTrustDomain)
if err != nil {
	// no OU, no SPIFFE ID, the two disagreeing, foreign trust domain,
	// tenant equal to the cluster trust domain, malformed SPIFFE SAN,
	// nil certificate: refuse
}
ctx = sdk.ContextWithTenant(ctx, sdk.NormalizeTenantID(tenantID))
u, err := client.Users().GetUserByCertThumbprint(ctx, sdk.ComputeSPKIThumbprint(cert))
```

`sdk.TenantFromClientCert` is `auth.TenantFromClientCert`, the one
implementation `MTLSAuthenticator.TenantFromCert` delegates to.
`sdk.TenantFromCert(cert, trustDomain)` is the composer-side form of
`MTLSAuthenticator.TenantFromCert`, with the trust domain passed in rather than
pinned: the same rule, refusals and errors as `sdk.TenantFromClientCert`. A tenant is a
SPIFFE trust domain: a tenant's principal is `spiffe://<tenant>/<kind>/<name>`,
where the kind is `user` or `svc`. A certificate names a tenant only when two
independent fields carry it and agree: the first Subject OU, and the trust
domain of its SPIFFE ID SAN. There is no fallback in either direction. Every
URI SAN is examined, not only the first; a URI that is not a SPIFFE ID names
nothing. The certificate is refused when:

- it has no workload SPIFFE ID SAN (`sdk.ErrSpiffeNoTenantID`);
- it has no Subject OU: `sdk.ErrNoClientCertificateTenantOU` when its SAN is
  under the cluster trust domain, which names no tenant, and
  `sdk.ErrSpiffeTrustDomainMismatch` when it is under any other;
- the OU names the cluster trust domain
  (`sdk.ErrClientCertificateTenantIsClusterTrustDomain`): no tenant is the
  cluster's own trust domain;
- the OU names a different tenant from the SAN's trust domain, which is how a
  foreign trust domain presents
  (`*sdk.ClientCertificateTenantNameMismatchError`, carrying both names);
- a SPIFFE SAN is malformed (`sdk.ErrSpiffeURIInvalid`,
  `sdk.ErrSpiffePathInvalid`, `sdk.ErrSpiffeKindInvalid`,
  `sdk.ErrSpiffeTrustDomainInvalid`);
- its SPIFFE SANs are under more than one trust domain
  (`sdk.SpiffeAmbiguousTenantError`).

Every refusal is a `*sdk.ClientCertificateTenantError` that matches
`sdk.ErrInvalidClientCertificate` and carries the cause. The mTLS
authenticator applies the same rule, so such a certificate cannot log in
either. Every transport reports that refusal to the client the same way: REST,
QUIC, MCP, and the gRPC and unix-socket `Connect`, which return the server's
refusal as a typed `*transport.RequestError` whose `StatusCode` is
`codes.Unauthenticated`, rather than a failed health check.

**A login also needs the tenant to exist.** `TenantFromClientCert` checks only
the certificate. The node's mTLS authenticator also requires that the tenant
it names has been created. A trust domain names a tenant once that tenant is
created, and stops naming one when the tenant is deleted. The authenticator
reads this through `auth.WithTenantDirectory`, which qrdbd and the embedded
node wire to the tenant service:

- a certificate whose two fields agree on a tenant that does not exist is a
  `*auth.CertificateTenantError` wrapping `*auth.UnknownTenantError` (401,
  `UNAUTHENTICATED`);
- a tenant record that cannot be read is a `*auth.TenantLookupError` (503,
  `UNAVAILABLE`, retryable).

The system tenant always exists and is not looked up. A node with no tenant
service has no tenant except system.

**Pass the cluster trust domain.** `clusterTrustDomain == ""` skips the two
cluster checks and exists for tests. A composer passes the trust domain its CA
issues under, the same value it configures the node with.

A composer whose own CA issues tenant certificates builds the SAN with
`sdk.SpiffeID.URI`, the builder the node's certificate provider uses, rather
than formatting the string itself:

```go
san, err := sdk.SpiffeID{
	TrustDomain: "acme", // the tenant ID
	Kind:        sdk.SpiffeKindUser, // or sdk.SpiffeKindService
	Name:        "alice",
}.URI()
// san == spiffe://acme/user/alice
template.URIs = []*url.URL{san}
```

It returns the URI only when `sdk.WorkloadFromCert` reads it back as exactly
the identity it was built from. Otherwise it refuses with a
`*sdk.SpiffeIDError` that matches one of the field sentinels:
`sdk.ErrSpiffeTrustDomainEmpty`, `sdk.ErrSpiffeTrustDomainInvalid`,
`sdk.ErrSpiffeKindInvalid`, `sdk.ErrSpiffeNameEmpty`, or
`sdk.ErrSpiffePathInvalid` for a name carrying a path separator, which would
otherwise authenticate as a different identity.

**Once an account has at least one binding, only a certificate matching one of
them authenticates as it** — the CN and OU select the account, the thumbprint
proves the holder. A certificate naming an enrolled account that matches none
of its bindings is refused with **401**, and the message carries the presented
thumbprint so an operator can enrol it if the refusal was a missed enrolment.
An account with NO bindings authenticates on the CN and OU alone. See [architecture.md](architecture.md#what-a-certificate-actually-claims).

`POST /users/{id}/cert-bindings` is therefore an authentication-affecting
write, not bookkeeping. It is **additive** — enrol a new key alongside the old
one and both work, which is how a key rotation happens without an interruption.

A thumbprint already bound to a **different** user in the same tenant is
refused with 409 / `ALREADY_EXISTS`: a thumbprint resolves to exactly one
identity, and silently rebinding it would let the caller take over that user's
mTLS identity. The message names the user that holds the thumbprint, which is
the fact an operator investigating a failed enrolment needs; QUIC and MCP
answer with their `AlreadyExists` equivalents. Enrolling a thumbprint the
**same** account already holds is not a conflict.

### Consumer authenticators: `node.WithAuthenticators`

A composer embedding qrdb adds its own authenticators to the node's one
authentication chain, each at an explicit position relative to mTLS:

```go
n, err := node.NewStandaloneNode(ctx, cfg, serverOpts,
	node.WithAuthenticators(sdk.ChainBeforeMTLS, platformBearer),
)
```

```go
func WithAuthenticators(position auth.ChainPosition, authenticators ...auth.Authenticator) NodeOption
```

| Position (`sdk.` / `auth.`) | Effect |
|---|---|
| `ChainBeforeMTLS` | Runs ahead of mTLS. Decides every request it accepts, including one that also presents a valid client certificate. A request it declines falls through to mTLS. |
| `ChainAfterMTLS` | Runs after mTLS. A request with a valid client certificate is decided by mTLS; only one mTLS declines reaches it. |
| `ChainReplaceMTLS` | Removes mTLS from the chain and takes its place. A client certificate authenticates nobody by itself. |

The chain is first-success-wins on every transport, and one list on all of
them. Several calls compose: every `ChainBeforeMTLS` authenticator in call
order, then mTLS (or the `ChainReplaceMTLS` authenticators in its slot), then
every `ChainAfterMTLS` authenticator in call order.

**`ChainReplaceMTLS` does not turn TLS off.** The listener still terminates
TLS and verifies any client certificate presented against its CA pool; the
verified state still reaches the chain through `sdk.TLSStateFromContext`, so a
replacing authenticator can bind its credential to the certificate. What goes
is the mTLS authenticator's decision.

**Native QUIC carries no bearer.** Its request frames have no credential
field, so with `ChainReplaceMTLS` a QUIC caller authenticates only if a
replacing authenticator accepts what QUIC does carry: the verified client
certificate in `sdk.TLSStateFromContext`.

**On a listener the node's trust pool wired, `VerifiedChains` is empty.** The
dynamic client-auth trust pool remaps `RequireAndVerifyClientCert` to
`RequireAnyClientCert` (and `VerifyClientCertIfGiven` to `RequestClientCert`)
and verifies the peer itself, so crypto/tls builds no chain. A handler that
needs the caller's verified certificate resolves it against the node's own
pool, the one its mTLS authenticator verifies against:

```go
verifier, err := n.IssuerVerifier() // node.ErrTrustPoolNotWired before boot, after Close
if err != nil {
	return err
}
chains, err := sdk.ResolveVerifiedChains(ctx, state, verifier)
if err != nil {
	return err
}
leaf := chains[0][0]
```

| Error | When |
|---|---|
| `sdk.ErrNoPeerCertificate` | the connection presented no certificate, or `state` is nil |
| `sdk.ErrInvalidClientCertificate` | the pool does not trust the certificate |
| `*sdk.TrustStateUnavailableError` | the pool refused while it could not read its trust state; retry |

`ResolveVerifiedChains` returns `state.VerifiedChains` unchanged when crypto/tls
built them. Never read `PeerCertificates[0]` as the caller's identity, and
never build a second verifier: the pool is the one canonical verifier.

Construction refuses an invalid chain, wrapped in `*node.AuthMiddlewareWiringError`:

| Error | When |
|---|---|
| `*sdk.InvalidChainPositionError` | the position is not one of the three — including the zero value |
| `*sdk.EmptyAuthenticatorChainError` | `ChainReplaceMTLS` with no authenticator anywhere in the chain |

With auth disabled (`auth.enabled: false`) there is no chain, and the option
has no effect.

### Delegation certificates

A certificate carrying the delegation extension authenticates as a service
principal acting inside a tenant, never as a user. Issuing one is
`certs:delegate` on every transport; see
[../certificate-authority/api.md](../certificate-authority/api.md#issuing-a-delegation).
So is writing a standing delegation policy, under which the node mints the
first certificate and the delegation renews itself; see
[../certificate-authority/api.md](../certificate-authority/api.md#standing-delegation-policies).
Why it is shaped this way is in
[architecture.md](architecture.md#tenant-issued-delegations).

The extension is `tp-delegation`, OID `1.3.6.1.4.1.29377.101.24`, marked
**critical**. Its value is DER:

```
DelegationGrant ::= SEQUENCE {
    version    INTEGER (1),
    tenant     UTF8String,
    principal  UTF8String,
    scope      SEQUENCE SIZE (1..64) OF UTF8String }
```

`principal` is `[a-z0-9][a-z0-9._-]*`, at most 64 bytes, and never a built-in
role name. Each `scope` entry is a `resource:action` permission, with no
duplicates. A Go host reads one with `sdk.DelegationFromCertificate`
(`sdk.DelegationGrant`, `sdk.DelegationCheckLifetime` and `sdk.DelegationOID`
beside it), which reports an extension that is not critical or does not parse
as a `*sdk.DelegationExtensionError`, never as "no delegation".

The mTLS authenticator admits the certificate only when **all** of these hold.
It never falls back to reading a delegation certificate as a user login.

| Check | Refused when | REST | gRPC / Unix |
|---|---|---|---|
| Chain | it does not verify, including after `NotAfter` | 401 | `UNAUTHENTICATED` |
| Principal | it is not the principal this node accepts, or the node accepts none | 401 | `UNAUTHENTICATED` — `*auth.DelegationRefusedError` |
| Lifetime | `NotAfter - NotBefore` exceeds 24 hours, whatever the issuer wrote | 401 | `UNAUTHENTICATED` — `*auth.DelegationRefusedError` |
| Revocation | its serial is revoked | 401 | `UNAUTHENTICATED` — `auth.ErrCertificateRevoked` |
| Revocation | revocation state cannot be read: a delegation is never admitted unchecked | 503 | `UNAVAILABLE` — `*auth.RevocationCheckError` |
| Tenant | the SPIFFE SAN does not name the grant's tenant, or does not name the principal as a service | 401 | `UNAUTHENTICATED` — `*auth.DelegationRefusedError` |
| Tenant | the SPIFFE SAN is missing or malformed, the first Subject OU is missing and the SAN is not under the cluster trust domain, or names a different tenant from the SAN's trust domain, or names the cluster trust domain | 401 | `UNAUTHENTICATED` — `*auth.CertificateTenantError` |
| Not the platform | the grant's tenant is the system tenant | 401 | `UNAUTHENTICATED` — `*auth.DelegationRefusedError` |
| Tenant exists | the grant's tenant was never created, or was deleted | 401 | `UNAUTHENTICATED` — `*auth.CertificateTenantError` wrapping `*auth.UnknownTenantError` |
| Tenant exists | the tenant record cannot be read | 503 | `UNAVAILABLE` — `*auth.TenantLookupError` |
| Issuer | the leaf's direct issuer is not that tenant's own registered login CA | 401 | `UNAUTHENTICATED` — `*auth.DelegationRefusedError` |

`DelegationRefusedError` matches `auth.ErrInvalidCertificate`, so QUIC and MCP
classify it as they classify any unusable certificate. A revocation takes
effect within `auth.revocation_cache_ttl`, exactly as for a user's
certificate.

The identity it yields is subject `qrdb-service:<principal>` in the grant's
tenant. Its permissions are the grant's `scope` intersected with the
permissions the host registered for the principal. Anything else is **403**
like any other missing permission.

Each delegated request's authorization record goes to the delegating tenant's
trail, carrying `delegation_principal`, `delegation_serial` and
`delegation_scope`. A node with no audit logger refuses every delegated request
with **503** (`*audit.GateError` wrapping
`*middleware.DelegationUnauditedError`).

### Login identity: `node.WithIdentityHydrator`

The unified-login ceremony (`LoginClient.BeginLogin` / `FinishLogin`) turns
the account it resolved and the factor that verified into the identity its
session bearer carries. A composer supplies that step:

```go
n, err := node.NewStandaloneNode(ctx, cfg, serverOpts,
	node.WithSessionIssuer(sessions),
	node.WithIdentityHydrator(hydrator),
)
```

```go
func WithIdentityHydrator(h embedded.IdentityHydrator) NodeOption

type IdentityHydrator interface {
	Hydrate(ctx context.Context, principal *auth.Principal, factor *auth.AuthFactor) (*auth.Identity, error)
}
```

`principal.ID` is the account's immutable user id. The hydrator does not name
the account: once it returns, `FinishLogin` sets the identity's `Subject` to
that id whatever the hydrator set, so every session's subject survives a
rename. The parameter and result types are aliased as `sdk.Principal`,
`sdk.AuthFactor` and `sdk.Identity`, so the signature needs no `pkg/` import.
A hydrator error aborts the login: no session is issued and `FinishLogin`
returns the error.

A hydrator sets `TenantOwner` only from `role.IsTenantOwner` over the identity
it returns, after its `Roles` and `TenantID` are final, and returns that
function's error rather than guess. `FinishLogin` holds it to that: it decides
`role.IsTenantOwner` again over the node's role service and refuses the login,
issuing no session, when the role store cannot decide or when the two values
differ (`*embedded.HydratorTenantOwnerMismatchError`).

Without the option the identity's `TenantID` and `Roles` are the account's,
`TenantOwner` is decided by `role.IsTenantOwner`, and its metadata names the
factor. `nil` is ignored and leaves an earlier hydrator in place.

The ceremony is served by the embedded transport, so this is the one place a
node mints a login identity. A request on REST, gRPC, QUIC, MCP or Unix runs no
ceremony: its identity is whatever the authentication chain above produced,
and the hydrator does not see it.

### Login sessions: `node.WithSessionIssuer`

go-qrdb owns no session store. The host supplies one, and the login ceremony
asks it to mint, renew, resolve and revoke sessions:

```go
func WithSessionIssuer(issuer embedded.SessionIssuer) NodeOption

type SessionIssuer interface {
	Issue(ctx context.Context, identity *auth.Identity) (*transport.Session, error)
	Refresh(ctx context.Context, refreshToken string) (*transport.Session, error)
	Resolve(ctx context.Context, bearer string) (*auth.Identity, error)
	Revoke(ctx context.Context, bearer string) error
}
```

`transport.Session` is what `Issue` and `Refresh` return:

| Field | Meaning |
|---|---|
| `Bearer` | the opaque session bearer; never empty |
| `ExpiresAt` | when the bearer stops being valid |
| `RefreshToken` | the credential that renews the session; empty when the issuer mints none |
| `RefreshExpiresAt` | when the refresh token stops being valid; zero when there is none |

`FinishLogin` copies the four fields into its `FinishLoginResponse`. An issuer
that returns an error, no session, or a session with an empty bearer refuses the
login: `FinishLogin` returns no session and leaves no last-use mark on the
factor.

`LoginClient.Refresh(ctx, refreshToken)` exchanges a refresh token for a new
session. It needs no identity on the context: the token is the credential. The
issuer alone decides whether a token is known, expired or already used, and its
error reaches the caller unchanged. The response carries the session only; its
`Identity` and `FactorID` are empty, because no login ran. go-qrdb itself
refuses two calls:

- a node with no session issuer returns `*embedded.MissingSessionIssuerError`;
- an empty refresh token returns `*transport.InvalidBearerError`, and the issuer
  is not asked. An issuer that answers with no session, or with an empty bearer,
  is refused with the same error type.

### Permitted authentication methods

A non-empty `authMethods` policy is enforced at the authentication gate on
every transport: an account that authenticated by a method outside it is
refused with **403** / `PERMISSION_DENIED` (`AuthMethodNotPermittedError`). The
tokens are `mtls`, `piv` and `webauthn`, exported as `sdk.MethodMTLS`,
`sdk.MethodPIV` and `sdk.MethodWebAuthn` (`sdk.BuiltinAuthMethods()` lists
them). A node's vocabulary also holds the name of every authenticator in ITS
chain, so a node that plugs in, say, an `oauth` authenticator can write
`["mtls","oauth"]` — and a second node in the same process that does not,
cannot. A create or update naming a token outside that live set is
refused with **400** / `INVALID_ARGUMENT` (`UnknownAuthMethodError`, a
validation error). A stored policy is not re-validated on read, and an update
may keep an entry it already holds.

A composing host that runs its own login ceremony enforces the same policy
with `sdk.CheckAuthMethod(user, method)`, which returns nil or
`*sdk.AuthMethodNotPermittedError`. It is the function the gate itself runs, so
the host cannot be more or less permissive than the transports.

### Withdrawing a binding

`DELETE /users/{id}/cert-bindings/{thumbprint}` withdraws one binding. It
removes the record entry and both index entries, so the thumbprint resolves
nothing and a certificate issued for that key no longer authenticates as the
account. It returns the user as it now stands.

**Withdrawal is not revocation, and neither replaces the other.** They act on
different objects and the two are deliberately NOT coupled:

| | Acts on | Effect |
|---|---|---|
| `certs:revoke` | one **certificate**, by serial | that certificate is refused |
| `users:remove_cert_binding` | one **key**, by SPKI thumbprint | every certificate for that key stops authenticating as this account |

A binding is over the `SubjectPublicKeyInfo`, so it outlives every certificate
issued for that key — a re-issue for the same key authenticates again until the
binding is withdrawn. Conversely, revoking a certificate during a routine
rotation must not silently unenrol the key being rotated, which is why revoking
does not drop a matching binding. **Withdrawing the binding is the remediation
for a compromised key; revoking the certificate is not.**

**Withdrawing an account's LAST binding WIDENS it** under
`auth.mtls_binding_policy: enrolled`. An empty binding set states no
restriction, so the account returns to admitting any certificate whose CN and
OU name it — the state every account was in before enrolment. That is a real
posture change and it is audited as `remove_cert_binding` with
`last_binding_removed: true`. **Enrol the replacement first, then withdraw.**

Under `required` the store refuses **every change that would leave the
bootstrap admin (`admin` in the `system` tenant) unable to log in by
certificate**, with `user.BootstrapAdminLockoutError` naming the `Reason`:

| Change | `Reason` |
|---|---|
| Withdrawing its last live binding — through `DELETE …/cert-bindings/{thumbprint}`, or a `PUT /users/{id}` that replaces its bindings with none live | `no_live_binding` |
| `DELETE /users/{id}` | `delete` |
| `POST /users/{id}/disable`, `POST /users/{id}/suspend`, or a lifecycle change to `suspended`, `locked`, `disabled` or `deleting` | `lifecycle` |
| A permitted-method list that omits `mtls` | `mtls_not_permitted` |
| A new `username` | `rename` |

It is **409** on REST, `FAILED_PRECONDITION` on gRPC (and the Unix socket) and
QUIC, `CodeFailedPrecondition` on MCP, and the typed error itself on the
embedded transport. Each is refused only when it would break a requirement the
admin currently meets, so a change that leaves an already-broken one broken —
or repairs it — goes through. The check runs inside the guarded write, so two
concurrent changes that are each safe alone (withdrawing the admin's last two
keys, one each) cannot both succeed. If the admin is locked out anyway — its
last key expired — the way back is operational: set
`auth.mtls_binding_policy: enrolled`, restart, enrol a key, then return to
`required`.

`POST /users/{id}/cert-bindings` refuses a `not_after_unix` that is not in the
future with `user.CertBindingExpiredError` — **400** on REST,
`INVALID_ARGUMENT` on gRPC and QUIC, `CodeInvalidArgument` on MCP — for every
account and under either policy. Such a binding could never authenticate, and
because enrolment replaces a binding with the same thumbprint, accepting one
for a key already bound would silently withdraw that key.

A withdrawal naming a thumbprint the account does not hold is **404**, not a
vacuous success: an operator who mistypes a thumbprint must not be told a live
key was withdrawn. A 404 from this endpoint means the user or the binding is
absent; the message says which.

The verb is narrow — one thumbprint, named in the path — rather than a
whole-set replacement, because a replacement carries the caller's snapshot of
the rest of the set. Committing that snapshot is how a concurrent enrolment
resurrects a binding that was just withdrawn. `add` and `withdraw` each say what
to do to the set without depending on what the caller last saw it contain, so
the server can re-apply them against whatever committed first.

## Schemas

`Role`:

```json
{ "id": "…", "name": "admin", "tenant_id": "acme",
  "permissions": ["keys:create", "devices:onboard", "example:retired"],
  "system": true,
  "retired_permissions": ["example:retired"],
  "created_at": "…", "updated_at": "…" }
```

`retired_permissions` is **derived on read** from the server's live permission
registry and is never stored: it lists the members of `permissions` that this
build no longer defines. It is drift between what the tenant was seeded with and
what the server now grants — visible on an ordinary listing, **before**
`POST /roles/reconcile` is run to repair it. It is absent when there is none,
and a whole-segment wildcard (`keys:*`) never appears in it, because the
authorizer matches wildcards at authorization time (`permission.Granted`,
re-exported as `sdk.PermissionGranted`) and there is no registry entry for one
to lose.

`ReconcileRolesResponse` — the body of `POST /roles/reconcile`:

```json
{ "tenant_id": "acme",
  "roles": [
    { "role_id": "…", "name": "admin",  "created": false,
      "added": ["devices:onboard"], "removed": ["example:retired"] },
    { "role_id": "…", "name": "operator", "created": true,
      "added": ["orchestrator:task_block"] }
  ] }
```

Only **changed** roles are reported, so `"roles"` absent or empty means the
tenant already agreed with the build and **nothing was written**. Reconciliation
is idempotent: a second call reports no roles and performs zero store writes.
A `created` entry is a built-in the tenant did not hold at all; `added` then
holds its whole permission set. Roles whose names are not built-in names are
never read and never written — a custom role survives untouched.

The request body is `{"tenant_id": "…"}`, and an **empty body** means the
caller's own effective tenant. A normal tenant caller may converge only its own
tenant; naming another returns the cross-tenant refusal.

`User`:

```json
{ "id": "…", "username": "alice", "email": "alice@acme.example",
  "tenantID": "acme", "roleIDs": ["…"],
  "lifecycle": "active", "system": false,
  "authMethods": ["webauthn", "piv"], "lastAuth": "…",
  "roleBindings": [ { "roleID": "…", "tenantID": "acme" } ],
  "attributes": { "department": "eng" },
  "certBindings": [ { "thumbprint": "…", "kind": "spki_thumbprint", "notAfter": "…" } ],
  "factors": [ { "id": "…", "factorName": "fido2", "createdAt": "…" } ],
  "mfaEnabled": true, "mfaMethods": ["fido2"], "mfaEnrolledAt": "…",
  "createdAt": "…", "updatedAt": "…" }
```

(Field names above are QUIC/MCP camelCase; REST, gRPC and the SDK spell the
same fields snake_case — `tenant_id`, `role_ids`, `auth_methods`,
`last_auth` (gRPC `last_auth_unix`), `role_bindings` (`role_id`),
`cert_bindings` (`not_after`), `factor_name`, `created_at`, `mfa_enabled`,
`mfa_methods`, `mfa_enrolled_at`.)

`system` marks the **single, cluster-wide bootstrap admin** created by
first-boot — the one account a cluster can never be locked out of by an
accidental delete. `DeleteUser` refuses it with `SystemUserImmutableError`
(403 / `PERMISSION_DENIED`). **No request on any transport can set this
field**: `CreateUserRequest` and `UpdateUserProtoRequest`/the REST and QUIC
wire requests carry no `system` input at all, on either create or update —
only the internal first-boot orchestration produces one, in-process, never
over a transport. A per-tenant admin created by tenant provisioning does
**not** carry this flag and remains deletable when its tenant is
deprovisioned.

`factors` lists the account's enrolled auth-factor **metadata only** — `id`,
`factorName` and `createdAt`. The opaque `data` blob a registered
`pkg/authfactors.Factor` interprets during verification **never crosses any
transport, on read or write**; enrollment and rotation stay their own
factor-specific verbs (`POST /v1/users/factors`, `AuthFactorService`, …),
never `CreateUser` or `UpdateUser`. `factors` is **read-only**: no create or
update request on any transport can set it.

`mfaEnabled` / `mfaMethods` / `mfaEnrolledAt` are **DERIVED from `factors`,
never stored**: `mfaEnabled` is true iff the account has at least one
enrolled factor, `mfaMethods` lists the distinct factor names in
first-enrollment order, and `mfaEnrolledAt` is the earliest enrollment among
them. An enrolled factor is a fact about what the account **has**, not a
policy statement that MFA is **required** for it — a requirement bit, if one
is ever needed, belongs in policy, not on this record. These three fields are
also read-only.

`certBindings` lists the account's enrolled mTLS keys on **every transport**
(`cert_bindings` in the REST/SDK spelling), in enrolment order and **in full —
an expired binding is listed with its `notAfter`** rather than hidden. It is
listed because it still holds the account in the enforcing posture: an account
with any binding admits only a matching certificate, so a reader who could not
see the expired one could not explain why the account refuses a certificate.

`kind` is `spki_thumbprint` (canonical), `full_cert_fingerprint` or
`piv_attested`; `notAfter` is absent for a binding that does not expire on its
own. The thumbprint is a hash of public material — listing it discloses
nothing — and is read back byte-identical to the one enrolled, so it can be
passed straight to the withdrawal verb. It is part of the record, so reading
it needs what reading the record needs: `users:read` on a single user,
`users:list` on a listing.

`lifecycle` is the **canonical and only account state**: `pending` · `active` ·
`suspended` · `locked` · `disabled` · `deleting`. Only `active` authenticates;
an absent or unrecognized state fails closed.

There is no `enabled` field on any transport; read `lifecycle`. In the gRPC
`UserResponse`, field number 5 and the name `enabled` are reserved.

Transitions are checked against a fixed table. `pending → active` is the only
activation; `disabled` and `deleting` are reachable from every non-terminal
state; **nothing transitions out of `deleting` to another state**. Re-asserting
the state a record already holds is a no-op, not an error, so a retried request
— including a retried `deleting` on a partially completed deletion — is safe.
A refused move returns a `LifecycleTransitionError`; an undefined or
not-permitted-here state returns an `InvalidLifecycleError` naming what is
allowed. Only `pending`, `active` and `disabled` may be created directly.

**Pending TTL.** A pending create may carry a time-to-live; an account still
`pending` when it lapses is deleted by the leader's reaper, together with its
role assignments and enrolled factors, and each deletion is audited
(`pending_reaped`). Activating the account (`EnableUser` or `ActivatePending`) clears the expiry; an
`active` account is never reaped, and nothing moves an account back to
`pending`. A TTL on a non-pending create, or a negative TTL, is refused; zero
or absent means the account never expires. The expiry is read back on the
user record while it is set.

| Transport | TTL on create | Expiry on read |
|---|---|---|
| REST `POST /users` | `pending_ttl` (Go duration, e.g. `"15m"`) | `pending_expires_at` (RFC 3339) |
| gRPC / unix `CreateUser` | `pending_ttl_seconds` (int64) | `UserResponse.pending_expires_at_unix` (int64, 0 = none) |
| QUIC | `pendingTTL` (Go duration) | `pendingExpiresAt` (RFC 3339) |
| MCP `qrdb_user_create` | `pending_ttl` (Go duration) | `pendingExpiresAt` (RFC 3339) |
| sdk/go | `CreateUserRequest.PendingTTL` | `User.PendingExpiresAt` |

A malformed duration is refused as an invalid argument before the account is
created. gRPC and unix carry whole seconds, so the Go SDK refuses a positive
`PendingTTL` that is not a whole number of seconds (`FractionalPendingTTLError`)
on those transports before the request is sent.

`EnableUser` and `DisableUser` are the transitions to `active` and `disabled`;
they are refused on an account already marked `deleting`. `ActivatePending`
moves only a `pending` account to `active`, in one commit conditional on the
record it read, for credential-first flows that must not revive an account
disabled or deleted in the meantime: any other state — `active`, `disabled`,
`deleting`, or one committed between its read and its write — is refused with
`AccountNotPendingError` (`ID`, `Lifecycle`; the structured refusal reason
`ACCOUNT_NOT_PENDING` on every transport, rebuilt by the Go SDK as
`*transport.AccountNotPendingError` for `errors.As`) and nothing is written. Of
concurrent activations of one pending account exactly one succeeds. It is
authorized as `users:enable`, like `EnableUser`. `SuspendUser` and
`UnsuspendUser` move only between `active` and `suspended`: each is a no-op on
an account already in its target state and a `LifecycleTransitionError` from
any other state. A suspended account is refused on every request, including
one carrying a credential issued before the suspension.

The `User` schema and its create and update requests carry no group
membership: access resolves user → role bindings → roles → permissions, and a
layer that needs groups stores them itself. gRPC reserves `group_ids` and
`has_group_ids` (`CreateUserRequest` 7; `UpdateUserProtoRequest` 6 and 7;
`UserResponse` 12). On REST and QUIC an unknown key in a request body is
ignored, so a body carrying `group_ids` is not refused and nothing is stored.

`authMethods` is a **policy** statement of what the account may present
(`webauthn`, `piv`, …), distinct from `factors`, which records what it has
actually enrolled. Trimmed, de-duplicated and **lowercased** — these are
protocol names from the method vocabulary (the built-in `mtls`, `piv`,
`webauthn`, plus the name of every authenticator in the configured chain).
Empty means no restriction.

It is **enforced**, not merely stored: an authentication that succeeds by a
method the policy does not list is refused with **403** (gRPC
`PermissionDenied`) — the credential is valid and retrying the same method will
never work, so 401 would be the wrong instruction. The check applies only where
the method is observable to qrdb (its own authenticator chain); a forwarded
on-behalf assertion and a capability module's session token are enforced by the
layer that ran that ceremony.

`lastAuth` is a **high-water mark**: a value at or before the one already
recorded is ignored rather than written, so two logins that overlap in flight
cannot move an account's last-seen time backwards. A request that sets **only**
`lastAuth` takes a merge path that RETRIES a lost conditional commit instead of
returning a conflict — the merge is commutative, so there is nothing stale for
the caller to reconcile. Combined with any other field it is an ordinary update
again.

### Setting the identity fields

`authMethods` distinguishes three states on an update, and every transport
carries the distinction in its own idiom:

| Intent | REST / QUIC / MCP-response JSON | gRPC | MCP tool arguments |
|---|---|---|---|
| Leave alone | key absent, or `null` | `has_auth_methods` unset | argument absent |
| Clear | `[]` | `has_auth_methods: true` with no values | `clear_auth_methods: true` |
| Replace | `["a","b"]` | `has_auth_methods: true` + values | `auth_methods: "[\"a\",\"b\"]"` |

The flag and the clear-argument exist because proto3 cannot distinguish an
absent repeated field from an empty one, and a flat tool argument cannot either.
Without them a restriction could be set but never **lifted** — an empty list
would read as "no change" and the clear would report success while doing
nothing.

The MCP list argument is a **JSON array**, never comma-separated: a CSV
encoding splits a value containing a comma in two and drops blank elements the
store would have refused, writing something other than what the caller asked
for while reporting success. A malformed list is an error, not a silent "leave
alone".

`lastAuth` is RFC 3339 on the JSON transports and MCP, and
`last_auth_unix` (seconds since the epoch, UTC) on gRPC, where `0` means the
account has never authenticated. On the JSON transports "never" is the **absent
key**, never a zero timestamp — `1970` is not a login.

`roleBindings` and `attributes` follow the identical leave-alone / clear /
replace contract `authMethods` does, on `UpdateUser` only — neither is
settable on `CreateUser`, matching the domain request shape:

| Intent | REST / QUIC JSON | gRPC | MCP tool arguments |
|---|---|---|---|
| Leave alone | key absent, or `null` | `has_role_bindings`/`has_attributes` unset | argument absent |
| Clear | `[]` / `{}` | flag `true` with no entries | `clear_role_bindings`/`clear_attributes: true` |
| Replace | `[{...}]` / `{"k":"v"}` | flag `true` + entries | `role_bindings`/`attributes: "<json>"` |

`roleBindings` are **additive** to `roleIDs`; effective permissions are the
union. A binding's `tenantID` must be the user's own tenant — for a
system-tenant user too — and a binding naming any other tenant is refused.
A tenant's own administrators act only in their tenant; a system-tenant
`admin` can also administer a tenant's users and roles (see
[architecture.md](architecture.md#three-authorization-inputs-on-one-user)). `attributes` are ABAC inputs in their own
namespace — `subject.user_attrs.<key>` in a policy condition, `user_attrs.<key>`
as a match key — so an attribute can never satisfy a policy written against a
certificate- or token-derived value of the same name (see
[../auth/abac.md](../auth/abac.md#tenant-scoping)).

Writing `roleIDs` (on `CreateUser` or `UpdateUser`), or `roleBindings`/
`attributes` (on `UpdateUser` only — neither is settable at create time)
requires `roles:assign`, the same permission the RBAC model already defines
for granting a role directly, IN ADDITION to the route's own
`users:create`/`users:update` permission, in the tenant the user belongs to.
Every referenced role — in `roleIDs` or in a binding — must exist and belong
to that tenant itself. Each tenant
has its own copy of the built-in roles, so assign that tenant's copy: the
system tenant's built-ins are not valid in other tenants. A role that does
not exist, or belongs to another tenant, is refused with a client error before anything
is written. The role check runs whether or not RBAC is enabled; only the
`roles:assign` check depends on it. See
[engineering.md](engineering.md#authorization-model) for the full mechanism.

Under strict separation of duties (`auth.separation_of_duties`, forced on in
FIPS 140-3 mode), a write that changes whether a user holds the tenant's
Security Officer role (`so`) — `AssignRole` or `UnassignRole` of it, or a
`CreateUser`/`UpdateUser` whose `roleIDs` or `roleBindings` add or drop it —
additionally requires the caller to be a Security Officer **of that same tenant**, judged by the
caller's own roles together with its role bindings scoped to that tenant: a
caller bound to the tenant's `so` role may grant and revoke it, and a binding
scoped to any other tenant counts for nothing. `roles:assign`/`roles:unassign`
alone, as the tenant Admin holds them, is refused with `SORoleRequiredError`
before anything is written, and so is the `system` tenant's Security Officer
or another tenant's. A write that leaves the user's Security Officer standing
as it was is not affected. Under the same posture no account holds the `so`
role together with the `admin` role of its tenant (the `system` Admin for a
`system`-tenant account): any role write that leaves its target holding both
is refused with `SORoleConflictError`, whoever the caller, and a Security
Officer that itself holds both may not grant or revoke `so` either. Outside
strict separation of duties the `so` role
is granted and revoked like any other, by a caller holding
`roles:assign`/`roles:unassign`, the tenant Admin included. A tenant's first
Security Officer is enrolled by
tenant create's optional `so_*` fields
([../multi-tenancy/api.md](../multi-tenancy/api.md)), not by a role write.

An embedder reads the posture its node resolved with
`node.Node.StrictSeparation()` (`true` under strict separation), and tells
the two refusals apart through `sdk/go` alone: `sdk.SORoleRequiredError` (the
caller does not hold `so`) and `sdk.SORoleConflictError` (the write or the
caller combines `so` with `admin`), both 403 / PermissionDenied. The
resolution itself is `sdk.ResolveStrictSeparation(configured bool) bool`:
FIPS 140-3 mode answers `true`, and otherwise `configured` decides. The
setting `auth.separation_of_duties` is system-wide (every tenant shares the
node's posture), read at first boot and at every start, and defaults to off
(the standard posture) unless FIPS 140-3 mode forces it on. go-quicbaas is
the embedder this seam serves: it reads the posture through
`node.Node.StrictSeparation()` and matches the refusals as
`sdk.SORoleRequiredError` and `sdk.SORoleConflictError`. The
posture last recorded is the cluster record `__sys:cluster/separation_of_duties`
(`strict` or `standard`). When a start or first boot resolves a posture that
differs from the record, or no posture is recorded, the record is written
first. The node whose conditional write wins then emits one audit event,
which `audit query --action posture-change` returns:

| Field | Value |
|---|---|
| `actor` | `system` |
| `resource` | `auth/separation_of_duties` |
| `action` | `posture-change` |
| `outcome` | `success` |
| `attributes.previous` | `none`, `strict` or `standard` |
| `attributes.posture` | `strict` or `standard` |
| `attributes.fips_forced` | `true` when FIPS 140-3 mode forced strict separation |

A record that cannot be read or written refuses the daemon's start, and fails
`Node.FirstBoot` / `Node.FirstBootWithCeremony`, with
`*wiring.SeparationPostureError`.

Under strict separation, the user store judges the rule again against the record version the write
commits over, not the one the request was first checked against. An Admin's
write that would remove a Security Officer grant committed after its first
check is refused with `SORoleRequiredError`; a grant that commits after that
judgement fails the Admin's write with `ConcurrentUpdateError`. Either way the
grant stands.

`factors` is **read-only on every transport, on both `CreateUser` and
`UpdateUser`**: no wire request — REST, gRPC, QUIC, MCP or the SDK's
`transport.CreateUserRequest`/`UpdateUserRequest` — declares a `factors`
input. Enrolling or rotating a factor is its own verb (`AuthFactorService`,
`/v1/users/factors`).

Role creation takes a name, a tenant and a permission list of `resource:action`
strings, each validated against the registry.

`ListPermissions` returns the registry, grouped into categories with display
names for UI rendering.

The SDK's `Client.RBAC().ListPermissions(ctx, identity)`, on every transport,
is the per-identity view: the union of what the identity's roles grant, each entry carrying its
declared scope (`self`, `cross` or `tenant-only`) so a UI can filter to what
the caller can do where it is. A whole-segment wildcard grant (`objstore:*`,
`*:read`, `*:*`) is expanded to the registered permissions it matches, each
with its own scope, and the result is deduplicated and sorted by name — a
wildcard is how the authorizer matches a name, not a permission with a scope
of its own, and the listing never contains one.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| User or role not found | 404 | `NOT_FOUND` |
| Duplicate username within a tenant | 409 | `ALREADY_EXISTS` |
| Duplicate email within a tenant | 409 | `ALREADY_EXISTS` |
| Thumbprint already bound to another user in the tenant (the message names that user) | 409 | `ALREADY_EXISTS` |
| Withdrawing a binding the account does not hold | 404 | `NOT_FOUND` |
| Empty email without `without_email_login_key` | 400 | `INVALID_ARGUMENT` |
| Lost a concurrent update (re-read and retry) | 409 | `ABORTED` |
| Commit outcome unknown (reconcile, then retry) | 503 | `UNAVAILABLE` |
| Unregistered permission string | 400 | `INVALID_ARGUMENT` |
| Deleting a `system` user or a built-in role | 403 | `PERMISSION_DENIED` |
| Certificate with no matching binding | 401 | `UNAUTHENTICATED` |
| A request authenticated with a holder (officer or custodian) certificate or a tenant-issued delegation must be forwarded to the leader, and this node cannot sign the on-behalf assertion (`UnsignedForwardRefusedError`) | 502 | — (REST leader forwarding only) |
| Disabled user | 401 | `UNAUTHENTICATED` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Granting or revoking the tenant's `so` role by a caller that is not that tenant's own Security Officer (`SORoleRequiredError`) | 403 | `PERMISSION_DENIED` |
| Under strict separation: a role write leaving a user holding both `so` and `admin` of its tenant, or a grant, revocation, `CreateRole` or `ReconcileBuiltInRoles` by a caller holding both (`SORoleConflictError`) | 403 | `PERMISSION_DENIED` |
| Under strict separation: `CreateRole` or `ReconcileBuiltInRoles` by a caller that is not the target tenant's own Security Officer, the tenant Admin included (`SORoleRequiredError`) | 403 | `PERMISSION_DENIED` |
| Granting or revoking the `so` role when the tenant's `so` role cannot be looked up (`SORoleUnresolvedError`) | 503 | `UNAVAILABLE` |
| Role-assignment write names a role that does not exist, or belongs to another tenant | 400 | `INVALID_ARGUMENT` |
| `roleBindings` entry naming a tenant other than the user's own, system-tenant users included (`user.RoleBindingTenantError`) | 400 | `INVALID_ARGUMENT` |
| Role-assignment write names a role but the node has no role service | 501 | `UNIMPLEMENTED` |
| Role-assignment write, or an update to the role itself, while a delete of that role is in progress (`role.RoleDeletingError`) | 400 | `INVALID_ARGUMENT` |
| Deleting a role on a node whose role service cannot reach the user store to strip holders (`role.HolderRevokerRequiredError`) | 501 | `UNIMPLEMENTED` |
| Deleting a role whose holders kept being reassigned it through every sweep (`user.RoleRevocationIncompleteError`; retry the delete) | 409 | `ABORTED` |
| Deleting a role whose holder strip failed part way (`role.HolderRevocationError`; the role stays, marked, and a retry of the delete finishes it) | the cause's status, e.g. 500 for a store failure | the cause's code, e.g. `INTERNAL` |
| The user's auth factors could not be listed while building the response | 503 | `UNAVAILABLE` |
| A user/role request whose body (REST) or payload (QUIC) does not decode | 400 | `INVALID_ARGUMENT` |
| A REST user or role administration body larger than 1 MiB | 413 | — |
| A create, list or name lookup by a caller outside the system tenant naming a tenant other than its own (`tenant.CrossTenantDeniedError`) | 403 | `PERMISSION_DENIED` |
| An invitation token cannot be redeemed — unknown, wrong tenant, expired, already used, superseded by a later re-invite, or for an account no longer pending — whatever the specific cause | 401 | `UNAUTHENTICATED` |
| Invite or redeem request missing a required field | 400 | `INVALID_ARGUMENT` |
| Redeemed key already bound to an account of the tenant | 409 | `ALREADY_EXISTS` |
| Re-inviting an account that already holds a credential or is not pending | 409 | `FAILED_PRECONDITION` |
| Re-inviting an account while a concurrent re-invite or redemption of it commits first (`invite.ErrReissueConflict`; retry) | 409 | `ABORTED` |
| Group not found, or of another tenant (`group.GroupNotFoundError`) | 404 | `NOT_FOUND` |
| Group name already used in the tenant (`group.GroupNameTakenError`) | 409 | `ALREADY_EXISTS` |
| Group role that is not a role of the group's tenant (`group.RoleNotInTenantError`), or a malformed group request (`group.ValidationError`) | 400 | `INVALID_ARGUMENT` |
| Group verb on a node with no group service, or a user store that cannot hold memberships (`user.GroupMembershipUnsupportedError`) | 501 | `UNIMPLEMENTED` |

## Pagination

`ListUsers` and `ListRoles` are **page-based**: `page` and `page_size` on
gRPC, the `page` and `pageSize` query parameters on REST.
`ListPermissions` returns the whole registry and is not paginated.

## Versioning

The user, role and permission REST paths are unversioned (`/users/...`,
`/roles/...`, `/permissions/...`); the auth-factor paths are under
`/v1/users/factors`. Nothing here is deprecated: a removed field is removed
outright.

## The email login key

`Email` is the **canonical login key**: unique within a tenant, and what every
layer above qrdb resolves a principal by — the WebAuthn credential handle and
the CLI's user identifier. It is not the session Subject: that is the account's
immutable user id, so changing the email moves no Subject.

- **Tenant-scoped, not global.** The same person may hold an account in two
  tenants, and every login path supplies the tenant alongside the handle.
- **Normalized** by `sdk.NormalizeEmail` (lowercase, trimmed) on both the stored
  record and its index key. Comparison is case-insensitive, so `Op@x.com` and
  `op@x.com` are one account rather than two.
- **Required on create** unless the caller sets `without_email_login_key`, which
  creates a certificate-only or bootstrap identity that cannot be resolved by
  email. The omission must be declared; it is never a default.

### Why the lookup is a POST

`POST /users/lookup` takes `{"email": "...", "tenant_id": "..."}` in the body
rather than `GET /users/by-email/{email}`. Email is the canonical login
identifier, and a path parameter is captured by reverse-proxy access logs, load
balancers, tracing middleware and browser history on every successful lookup.
The gRPC, QUIC and MCP surfaces carry it in the payload; REST does too.

## Index consistency

Secondary indexes (username, email, certificate thumbprint) are maintained with
atomic claims rather than read-then-write:

- A handle is **claimed** with `PutIfAbsent` and **released** with
  `CompareAndDelete` against the owning id, so a claim cannot be taken twice and
  a release cannot evict an entry another account has since taken.
- `Update`, `Enable`, `Disable` and `Delete` **commit conditionally** against the
  record version they read. Losing yields `ConcurrentUpdateError` — nothing is
  wrong; re-read and retry.
- A store error from a conditional commit is **ambiguous**, not a failure: the
  record is read back to decide. Only an inconclusive read yields
  `CommitOutcomeUnknownError`, which asks the caller to reconcile before
  retrying rather than assuming either outcome.
- Compensation undoes only what its own invocation did, and a losing update
  restores exactly the handles the winning record still relies on.

A store that cannot claim atomically is refused (`ErrStoreNotAtomic`) rather
than silently degraded to a check-then-write, which would be a uniqueness
guarantee that is not one.
