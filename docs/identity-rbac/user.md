# Identity and RBAC — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Who someone is, and what they may do. There are no passwords: a certificate is
the identity, and roles carry the permissions.

## Prerequisites

A reachable server, client certificates, and the `users:*` / `roles:*`
permissions.

## How identity works

Your certificate carries everything:

| Certificate field | Becomes |
|---|---|
| CN | your username |
| OU | your tenant |
| the public key's SHA-256 | the binding the server matches you by |

Separately from the certificate, your account carries an **email login key**.
That is the identifier everything above the database resolves you by — the
passkey you register, the session you get, the address you type into a sign-in
form. It is unique within your tenant and compared case-insensitively, so
`Alice@acme.com` and `alice@acme.com` are the same account.

Service identities that authenticate only by certificate can be created without
one; they simply cannot be looked up by email.

Because the binding is over the **public key**, renewing your certificate with
the same key keeps you the same user. Rotate the key and you need a new
binding.

### A local process without a certificate: Unix peer credentials

On Linux, a process that connects to the Unix socket can be identified by the
uid or gid the kernel reports for it, with no client certificate. The operator
maps each uid or gid to an account:

```yaml
unix:
  peer_credentials:
    - uid: 1000        # the deploy service's uid
      tenant: acme
      user: deploy
```

The mapping names an account, never a role. Create the account and give it
the roles it needs; the built-in `operator` role, for example, lets it read
and write keys but not create users:

```sh
qrdb users create --without-email-login-key --username deploy --roles <operator role id>
```

Then, as uid 1000, `qrdb --server unix:///var/run/qrdbd/qrdbd.sock --ca-file ca.pem kv get mykey`
works with no certificate, and `qrdb users create` is still refused. Until the
account exists the caller holds no roles and every command is denied. A uid
or gid with no mapping is refused as `unauthenticated`. A client certificate
presented on the socket still wins over the peer credential. Field rules are
in [../12-configuration.md](../12-configuration.md#unix).

## What needs no identity

Three verbs need no certificate, token or role at all, on every transport:
`qrdb admin health`, invitation redemption (`qrdb enroll`) and registration
(`qrdb register`), which creates an account only in a tenant whose
registration mode is `open` (see
[Letting people register themselves](#letting-people-register-themselves)). Health needs
no `admin:health` permission; a role that lists it grants nothing more by
it. A client with no credential connects, and is
refused with an `unauthenticated` error at its first command that needs an
identity — `qrdb kv get`, for example. `admin:health` is only the
name of Health's per-address rate-limit bucket (see
[../rate-limit/user.md](../rate-limit/user.md)).

These three are the commands. The server also has a few fixed routes that take
no user credential, such as the bootstrap and join routes.
[../api-server/api.md](../api-server/api.md#unauthenticated-routes--the-complete-list)
has the complete list.

## Enrolling somebody, end to end

Run as an Admin of the tenant the user belongs to (here `acme`). Under the
default `auth.mtls_binding_policy: required`, a certificate logs in only when
its key is bound to the account; `ca issue` makes that binding in the same
call.

```bash
# 1. Create the user record — the email is the login key
qrdb users create --username alice --email alice@acme.com --tenant-id acme

# 2. Issue a certificate. The key is generated on this machine (or pass
#    --csr with a CSR alice made herself); the certificate is bound to
#    alice's account in the same call.
qrdb ca issue --username alice --out ./alice

# 3. Find the IDs (both assign flags take IDs, not names)
ROLE=$(qrdb roles get-by-name operator --tenant-id acme --output json | jq -r .id)
USER=$(qrdb users list --tenant-id acme --output json \
       | jq -r '.users[] | select(.username=="alice") | .id')

# 4. Give them a role
qrdb roles assign --user "$USER" --role "$ROLE"
```

The account must exist before step 2: a certificate is only ever issued for an
existing account of the issuer's own tenant, which is also why `ca issue` takes
no tenant. A user whose certificate comes from their organisation's own CA is
enrolled with `qrdb ca enroll` instead
([../trust-anchors/user.md](../trust-anchors/user.md)).

## Inviting somebody instead

The walkthrough above has the Admin sign alice's CSR directly — the Admin's
own credential touches the act of issuing alice's certificate. An invitation
avoids that: the Admin creates alice's account `pending` and hands her a
one-time token out of band (chat, email, however you reach her); alice
redeems it herself, with a key nobody else — the Admin included — ever
holds.

```bash
# 1. Invite alice into your own tenant. --roles is optional; an invitation
#    may not target the Security Officer role, or the Owner role unless you
#    hold Owner yourself -- the same rule direct issuance (step 2 above)
#    follows. The token is returned exactly once: save it now.
qrdb users invite --username alice --email alice@acme.com --roles "$ROLE"
# => Token: a94e3f1b...   ExpiresAt: <RFC 3339 time>   ...

# 2. Deliver the token to alice out of band. She redeems it herself, from her
#    own machine, with NO credential of her own yet -- "qrdb enroll" needs no
#    --cert-file/--key-file at all, and generates her key and CSR for her:
qrdb enroll --server https://db.example.com --tenant-id acme \
  --token a94e3f1b... --username alice --out ./alice
# => writes ./alice/key.pem and ./alice/cert.pem: her certificate, already
#    bound to her account and active. The key never left her machine.
```

The same two verbs work on every transport (see
[api.md](api.md#capability-matrix--invitation-self-enrolment) for the raw
wire shapes, and [cli.md](cli.md) for every flag). `qrdb enroll` can also submit a CSR made
elsewhere (`--csr`) or bring your own certificate over that CSR's key
(`--cert`, `--chain`) instead of generating a key and letting the tenant's CA
sign it.

An invitation expires after `auth.invitation_ttl` (24 hours by default) and
can be redeemed exactly once; re-running step 1 with just `--username` issues
a fresh token for the same still-pending account and cancels every token sent
before it, so only the newest one works. If the operator has set
`auth.invitation_require_key_pin`, step 1 also needs alice's key fingerprint
(computed from her CSR — ask her to send it first) as `--key-pin-fingerprint`,
and only a CSR over that exact key redeems it.

## Letting people register themselves

By default a tenant is `invite_only`: nobody gets an account without an Admin.
Open a tenant when anybody who can reach the server may create an account in
it:

```bash
# 1. As the tenant's Admin or Security Officer: open the tenant
qrdb tenant registration set acme open
qrdb tenant registration get acme     # its own mode, and the one in force

# 2. As the new user, with no credential: create the account
qrdb register --server https://db.example.com --tenant-id acme \
  --username alice --out ./alice
# => writes ./alice/key.pem and ./alice/cert.pem
```

The new account has the built-in `user` role and nothing more. Give it other
roles with `qrdb roles assign`. If your host holds registrations for approval,
the answer says `Status: pending` and there is no certificate yet; keep the
generated `key.pem`.

To close the tenant again, set `invite_only`. To follow the node's default,
`auth.registration_mode`, set `inherit`. Accounts that exist stay as they are.
The `system` tenant cannot be opened. The flags are in
[cli.md](cli.md#qrdb-register), and the design is in
[architecture.md](architecture.md#self-registration).

## Common tasks

**See what somebody can actually do.** Resolve the effective permissions for
their roles before you assign, not after.

```bash
qrdb roles resolve-permissions "$ROLE_A" "$ROLE_B"
```

**See the whole permission vocabulary.**

```bash
qrdb roles permissions --output json
```

Anything not in that list will be refused when you create a role.

**Make a narrow role.**

```bash
qrdb roles create --name readonly --tenant-id acme \
     --permissions "kv:get,kv:list,kv:range"
```

You can grant only what you hold yourself. The tenant Admin holds no data-plane
or key-custody permission, so a role carrying `kv:get` or `keys:sign` is made by
an account that holds them. An Admin's `roles create` with them is refused, as
is assigning yourself a role carrying a permission you lack, the built-in
`user` role included. Assigning `user` to somebody else is how their account
gets crypto-use ([architecture.md](architecture.md#the-grant-rule)).

**Let a release team activate and confirm updates on your devices.** The
`ota:activate` and `ota:confirm` permissions belong to your tenant, so a custom
role carrying them in `acme` reaches `acme`'s devices and no other tenant's.
They are separate grants. To keep the person who activates an image from also
confirming it, put them in two roles.

```bash
qrdb roles create --name ota-release --tenant-id acme \
     --permissions "ota:activate,ota:confirm"
ROLE=$(qrdb roles get-by-name ota-release --tenant-id acme --output json | jq -r .id)
qrdb roles assign --user "$USER" --role "$ROLE"
```

The built-in Admin already holds both. go-qrdb does not activate or confirm
anything itself. The layer that ships updates gates each step on these
permissions through the `Authorize` endpoint (`POST /permissions/authorize`, or
the SDK's RBAC client), so a new role applies on its next check.

**Turn somebody off without deleting them.**

```bash
qrdb users disable "$USER"     # authentication stops
qrdb users enable  "$USER"     # and starts again
```

Prefer this to `delete` for anyone you might want back — the record, its role
bindings and its certificate bindings all survive.

**Retire a role.**

```bash
qrdb roles delete "$ROLE"
```

Deleting a role takes it away from everyone who held it. You do not need to
unassign it first, and nobody is left carrying a role that no longer exists.
From the moment the delete starts, the role grants nothing. If the delete
fails part way, for example because a node is unavailable, run it again: it
picks up where it stopped.

Deleting a role is the Security Officer's: the built-in `so` role carries
`roles:delete` and the Admin role does not, so an Admin that creates and
updates roles is refused their delete with permission denied (HTTP 403).

**Store an ABAC policy and read it back.**

```bash
qrdb abac policy create --file ./deny-after-hours.yaml
qrdb abac policy get deny-after-hours
```

The policy is kept in your own tenant and comes back exactly as you wrote it.
Stored policies do not change any authorization decision: the evaluator
reads only the `policy_dir` files and the SDK's `ABACPolicySpec`. See [cli.md](cli.md#abac-policies).

**List and page.**

```bash
qrdb users list --tenant-id acme --page-size 50 --output json
qrdb roles list --tenant-id acme
```

## The built-in roles

Five exist from the first boot and cannot be deleted. `get-by-name` takes
the name in the first column:

| Role | For |
|---|---|
| `so` (Security Officer) | governance — barrier, certificates, roles, users, key escrow. **Crypto operations are explicitly denied**, on purpose |
| `admin` | users, roles, certificates, key lifecycle, tenants, key escrow; its own tenant's databases and tenant barrier, including database seal and unseal and turning on tenant encryption, but no database key custody |
| `operator` | routine operations, including seal and unseal |
| `user` | crypto operations only |
| `auditor` | read-only, in its own tenant |

Every tenant except `system` also has `tenant-agent`, for an application that
acts inside the tenant: it reads users, roles, groups and audit, reads and
writes the tenant's data, and assigns custom roles, never a built-in one.

A key custodian — a Shamir share holder — is not a role: it is enrolled in the
holder roster and authenticates with its holder certificate and factors. See
[../shamir-custody/](../shamir-custody/).

The Security Officer's inability to use keys is the separation-of-duties
control, not an oversight.

The other half of that control, under strict separation of duties
(`auth.separation_of_duties: true`, always on in FIPS 140-3 mode): only your
tenant's Security Officer can make someone a Security Officer, or stop them
being one. An Admin assigns and
unassigns every other role, but `roles assign`, `roles unassign`, and a
`users create` or `users update` whose role list adds or drops `so` are
refused for an Admin with permission denied (HTTP 403), and nothing is
written. The `system` tenant's Security Officer is refused too: your tenant's
`so` role is granted by your tenant's own. Your tenant's first Security
Officer is named at `tenant create`
([../multi-tenancy/user.md](../multi-tenancy/user.md)).

Under strict separation the Security Officer is also a separate person: no
account holds `so` together with your tenant's `admin` role, and a role change
that would leave someone holding both is refused with permission denied.
Creating a role (`roles create`) and reconciling the built-in roles
(`roles reconcile`) are the Security Officer's alone: an Admin is refused
them. An account that already holds both roles is refused everything until one
of them is taken away. Without strict separation an Admin assigns and
unassigns `so` like any other role, may hold it, and creates roles and
reconciles the built-in ones itself.

Turning `auth.separation_of_duties` on or off is audited. When the daemon
starts under a posture other than the recorded one, or on the first start, it
first records the new posture and then writes one `posture-change` audit
event, which names the previous posture, the new one, and whether FIPS
140-3 mode forced it. Restarting with the setting unchanged writes nothing.
To see the changes:

```
qrdb audit query --action posture-change
```

If the daemon cannot read or write that record, it refuses to start.
Changing the setting does not change any account's roles: an Admin created
under strict separation keeps the roles it was given.

Every tenant gets these roles, but the node's own barrier is not any tenant's.
Initializing, unsealing, sealing, rekeying or recovering the node barrier,
registering or listing its Security Officers, submitting node unseal shares,
and running its key ceremony are done by the Security Officer, Admin or
Operator **of the `system` tenant**. The same role in your tenant carries
those grants but is refused them; your tenant's own barrier and officers are
managed through `tenant_barrier:*` instead. See
[api.md](api.md#platform-operator-permissions).

The cluster is the platform's too: adding or removing replicas, draining the
node, requesting snapshots, starting or stopping shards, reading the topology
and rebalancing are done by the `system` tenant. See
[architecture.md](architecture.md#platform-operator-permissions).

If the node sets `auth.so_dual_factor`, key ceremonies, root-key rotation,
rekey, recovery-share generation and Shamir setup also need the Security
Officer's PIN. `qrdb ceremony sign-csr`, `qrdb barrier rekey`,
`qrdb barrier recovery generate` and `qrdb barrier init-shamir` take it from
`--so-pin-file` (a regular file you own, mode 0600 or stricter) or
`--so-pin-stdin`. See [The SO PIN](api.md#the-so-pin).

You cannot edit the built-in roles: their permissions are fixed. The full list
is in [api.md](api.md#built-in-role-grants). What you *can* do is bring them
back into line with the software you are
running, after an upgrade renamed or added a permission:

```bash
qrdb roles reconcile --tenant acme
```

Your tenant's built-in roles are seeded when it is created and not changed by
an upgrade, so a tenant older than an upgrade keeps verbs the software has
retired and lacks the ones it added until you reconcile. Reconciling adds what is missing, removes what is retired, and leaves
your own roles alone. Running it twice is harmless: the second run reports that
everything is already current and changes nothing. Under strict separation of
duties your tenant's Security Officer runs it, not an Admin.

## Two ways to hold a role

- **Held directly** (`role_ids`) — the role applies in the user's own tenant.
- **Bound to a tenant** (`role_bindings`) — the role applies only inside one tenant,
  and that tenant must be the user's own.

They add up. A binding can name only the tenant the user belongs to, and that
includes users of the system tenant: no binding grants anything in another
tenant. To make somebody an administrator of tenant `acme`, create their
account in `acme` and give it `acme`'s Admin role; an `acme` administrator
acts only in `acme`. This holds on REST, gRPC, the unix socket, QUIC, MCP and
the embedded SDK.

An Admin of the system tenant manages the system tenant's users and roles,
and no other tenant's. It can read and list another tenant's users and roles,
and only where that tenant's isolation policy is `operator-access`; each such
read is audited.

```bash
qrdb users update "$ACME_USER" --role-binding "$ACME_ROLE:acme"
qrdb users update "$USER" --attribute department=eng --attribute region=us-east
```

Both flags **replace** the whole set each time you use them; there is no "add
one" verb. `qrdb users update "$USER" --clear-role-bindings` removes every
tenant-scoped binding, and `--clear-attributes` does the same for ABAC
attributes.

Setting `--role-binding`, `--clear-role-bindings`, `--attribute`, or
`--clear-attributes` requires the operator's identity to hold `roles:assign`
— the same permission required to assign a role directly — in addition to
the `users:update` permission the plain update needs, in the tenant the
account belongs to. The named role must exist and belong to that tenant: every tenant has
its own copy of the built-in roles (`admin`, `operator`, `user`, ...), so use that
tenant's copy. A role that does not exist, or belongs to some other tenant —
including the system tenant's built-ins — is refused before anything
is written.

A `--role-binding` naming any tenant other than the account's own is refused
with 400 and nothing is written — a `globex` binding on an `acme` user, and an
`acme` binding on a system-tenant user, alike. An empty tenant in a binding
means the system tenant and is stored as `system`.

An attribute set with `--attribute` is visible to ABAC policies as
`subject.user_attrs.<name>` (or the match key `user_attrs.<name>`), never as
a certificate or token attribute: setting `--attribute organization=acme`
cannot satisfy a policy that trusts the organization in the caller's
certificate. See [Attribute-based policies](#attribute-based-policies-abac).

## Giving a set of people the same roles: groups

A group is a named set of roles inside one tenant. Everyone you add to the
group holds its roles on top of their own, from their next request; remove
them and the roles go with it. Change the group's roles and every member's
access changes with it.

```bash
ROLE=$(qrdb roles get-by-name operator --output json | jq -r .id)
GROUP=$(qrdb groups create --name on-call --roles "$ROLE" --output json | jq -r .id)
qrdb groups add-member --user "$ALICE_ID" --group "$GROUP"
qrdb groups members "$GROUP"
qrdb groups update "$GROUP" --roles "$ROLE,$READER_ROLE"   # replaces the set
qrdb groups remove-member --user "$ALICE_ID" --group "$GROUP"
```

The group, its roles and its members are all of the same tenant. You can
give a group, or add someone to a group, only roles you could assign to them
directly; putting the `so` role on a group, or taking it away through one, is
the Security Officer's alone under strict separation. A tenant Admin manages
groups; deleting one is the Security Officer's, as deleting a role is.

`qrdb roles own-permissions`, run by the member, shows what they hold through
their groups. Every verb: [cli.md](cli.md#groups).

## Letting an application act inside your tenant

Some applications embed qrdb and run their own **service principal** — for
example a key-management front end that serves your keys out of your tenant's
data. The platform operator cannot let that principal into your tenant; only
you can, by issuing it a **delegation**: a short-lived certificate signed by
your tenant's own CA that names the principal and the permissions you hand
it.

```bash
qrdb ca delegate --principal billing --scope kv:get,kv:put --csr billing.csr --out ./billing
```

Give `cert.pem` to the application. It presents the certificate either over
mTLS or, when it runs qrdb in its own process, with `Node.DelegatedContext`;
both are checked the same way. Then:

- **It can do no more than you delegated, and no more than the application
  itself allows its principal.** Its permissions are the overlap of the two;
  anything else is refused with a permission error.
- **It expires on its own** — after one hour unless you pass `--ttl`, and never
  later than 24 hours. Issue a fresh one before it lapses.
- **You can end it sooner** with `qrdb ca revoke --serial <serial>`, using the
  serial `ca delegate` printed. It stops working within the node's revocation
  cache window (`auth.revocation_cache_ttl`, 30 seconds by default).
- **Every request it makes is recorded in your tenant's audit trail**, with the
  principal, the certificate serial and the delegated scope. A node that cannot
  record it refuses the request instead.
- **Only a certificate from your own CA works.** One signed by another
  tenant's CA, or by the platform's CA, is refused, as is one naming a
  principal the application does not run.

Issuing a delegation needs `certs:delegate`, which your Admin role grants.
Your Admin role grants no data permissions (`kv:get` and the like) of its own,
so the application's own grants are what bound the delegation, not yours.
Full reference: [../certificate-authority/cli.md](../certificate-authority/cli.md#qrdb-ca-delegate).

### Letting it renew on its own: a standing policy

Issuing a fresh certificate every day is a chore. Instead, write a **standing
delegation policy** once: it names the principal, the most it may be handed,
and the longest each certificate may live. Writing, listing and deleting
policies needs `certs:delegate`, and deleting a policy revokes it: no further
certificate is minted under it.

While the policy stands, the application mints its first certificate itself
and renews it with the certificate it holds, with no one from your tenant at
hand. A renewal may ask for less scope or a shorter life than the policy, never
more, and never past 24 hours. A renewal needs `certs:delegate` twice: in the
policy's scope, and in the grants of the principal's role. Every put, delete
and mint is recorded in your tenant's audit trail. Deleting the tenant
deletes its policies.

Deleting the policy stops every further mint and renewal at once. The
certificate the application already holds keeps working until it expires;
revoke its serial too if you want it out now. Writing, listing and deleting a
policy all need `certs:delegate`, in your own tenant.

A policy-minted certificate is enough for the four things an embedded
application does for your tenant on its own: read one account's roles and
effective permissions before that account signs in (`roles:read`,
`users:read`, `permissions:resolve`; `qrdb users get`, `qrdb roles
get-by-name`, `qrdb roles resolve-permissions`), bind and unbind roles for
federated login (`roles:assign`, `roles:unassign`; `qrdb roles assign|unassign`),
and list the barrier's officers and seal it (`tenant_barrier:officer_list`,
`tenant_barrier:seal`; `qrdb tenant barrier-officer list`, `qrdb tenant
barrier-seal`). Put exactly those permissions in the policy's scope. Each works
only in your tenant, is recorded in your audit trail, and stops on the next
call once you delete the policy and revoke the serial.

## Telling whether a caller owns its tenant

An application built on the embedded SDK often needs one answer: is this
caller its tenant's administrator? The identity a login returns answers it
directly. `transport.Identity.TenantOwner` (`tenantOwner` in JSON) is `true`
exactly when the caller holds its own tenant's **Admin** role, either as a
role id or as a role binding in that tenant. Authorize on that field. Do not
compare role names, and do not look in `Metadata`, which never carries it.

```go
fin, err := client.Login().FinishLogin(ctx, req)
if err != nil {
	return err
}
if fin.Identity.TenantOwner {
	// fin.Identity.TenantID's administrator
}
```

The field always refers to `Identity.TenantID` and nothing else. The `system`
tenant's administrator has `TenantOwner` set for the `system` tenant, and that
says nothing about any other tenant. A role id from another tenant never makes
a caller the owner of its own tenant.

The answer is fixed at login. The login ceremony reads it from the role store,
and the session bearer carries it from then on, the same way it carries the
caller's roles. If you withdraw or grant Admin, the change shows at the
caller's next login. A node with no role store refuses the login rather than
return an identity that might wrongly say "not owner". The embedded login
(`FinishLogin`) and session resolution (`ResolveIdentity`) return the field.
No `qrdb` command prints a caller's identity.

Over REST, gRPC, QUIC, MCP and the unix socket nothing returns the identity,
but the node still decides ownership on every authenticated request, from the
role store and uncached, for the caller the request names. Code on the node
that reads the request's identity sees a withdrawn or granted Admin role on
the caller's very next request. If the node cannot read the role store, the
request is refused as temporarily unavailable, which a client may retry. It is
never answered as "not owner".

## Limiting an action to the object's owner

An application that keeps its own objects (a key, a certificate, a shared
password) often lets only the object's owner act on it. go-qrdb decides that
for you, the same way it decides the tenant. Your store loads the object,
puts its recorded owner on the request context, and asks the authorizer. A
policy then names the built-in condition `subject.owns_resource`:

```yaml
apiVersion: abac.qrdb.io/v1
kind: Policy
metadata:
  name: owner-only-delete
  tenant: acme
spec:
  subjects:
    any: true
  rules:
    - name: deny-non-owner-delete
      effect: deny
      actions: [delete]
      resources: ["/objects/**"]
      unless:
        - expression: 'subject.owns_resource'
```

```go
ctx = sdk.WithResourceOwner(ctx, obj.OwnerID) // the owner's user id, from your store
if err := authorizer.Authorize(ctx, identity, "/objects/"+obj.ID, "delete"); err != nil {
	return err
}
```

`subject.owns_resource` is true only when the context carries a non-empty
owner equal to the caller's user id (`Identity.Subject`). It is false when
your store set no owner, so the deny above refuses everyone, the owner too,
when the owner is unknown. The owner always comes from your store, never
from a field the caller sends.

Without a policy, call the rule directly: `sdk.OwnObject(ctx, obj.OwnerID,
"delete")` returns `nil` for the owner and a `*sdk.ObjectOwnerDeniedError`
(a permission denial, HTTP 403) for anyone else, for a caller with no
identity, and for an object with no recorded owner. It is the object twin of
`sdk.OwnTenant`.

## Seeing whether someone has a second factor

`qrdb users get "$USER"` prints `MFAEnabled`, and `MFAMethods` when it is
true — computed at read time from the account's real enrolled factors
(never a stored field you set directly, and never something a role-
assignment write can forge). A `Factor:` line, when one is present, shows the
factor's id and type — never its credential material, which never leaves the
server on any interface. Enroll or remove a factor through
[../auth-factors/user.md](../auth-factors/user.md); this account's `MFAEnabled`
reflects that enrollment immediately, on every transport. If the factor
records cannot be read at that moment, the command fails with an
"unavailable" error rather than showing `MFAEnabled: false`; retry it.

## Moving a fleet to required certificate enrolment

`auth.mtls_binding_policy: required` is the default and the only
posture that meets FedRAMP, HIPAA and PCI DSS 4.0: every certificate login
must present a key the named account actually enrolled. A **fresh** fleet
needs no migration — first boot enrols the bootstrap admin's certificate for
you, and every other user is enrolled the ordinary way
(`qrdb users cert-binding add <id> --cert <pem>`, or
`POST /users/{id}/cert-bindings`) before their first login.

This section is for an **existing** fleet still running with
`auth.mtls_binding_policy: enrolled` set explicitly (the non-compliant
opt-out, where an account nobody has enrolled still logs in on its
certificate's CN and OU alone) and moving off it:

```yaml
auth:
  mtls_binding_policy: enrolled   # TEMPORARY, while migrating -- see below
```

1. **Pre-flight: find who would be refused once you remove this line.** List
   each tenant's users and look for empty `cert_bindings`:

   ```bash
   qrdb users list --tenant-id acme --output json \
     | jq -r '.users[] | select((.cert_bindings // []) | length == 0) | .username'
   ```

   Page through with `--page` until `has_more` is false. Every name printed
   would be refused under `required`. Enrol each one's certificate
   (`qrdb users cert-binding add <id> --cert <pem>` — see [cli.md](cli.md) —
   `POST /users/{id}/cert-bindings`, or `AddCertBinding` on any other
   transport — see [api.md](api.md)). **Start with `admin` in the `system`
   tenant.**
2. **Remove the `enrolled` line (or set it to `required`) on every node** and
   restart them. A node checks at boot that the bootstrap admin holds an
   unexpired binding; if it does not, the node still starts, but serves ONLY
   the ceremony status and admin-credential-retry endpoints ("awaiting admin
   credential") until a certificate binds, with a message naming the reason.
3. **Rolling back** is setting `enrolled` again and restarting. Nothing else
   changes — but remember `enrolled` does not meet FedRAMP, HIPAA or PCI DSS
   4.0, so treat it as a temporary step back, not a resting configuration.
4. **Watch the admin's key expiry.** Every boot check exports
   `qrdb_auth_admin_cert_binding_not_after_timestamp_seconds` — when the
   admin's last unexpired binding expires, as a Unix time — and logs a warning,
   "the bootstrap admin's last live certificate binding expires soon", once that
   is within 30 days. Enrol a replacement key before then: under `required` a
   node started after it has expired serves nothing but the admin ceremony. Alert on the time remaining, with
   your own lead time:

   ```
   qrdb_auth_admin_cert_binding_not_after_timestamp_seconds - time() < 30 * 86400
   ```

If you embed qrdb with the Go SDK, run first boot through `Node.FirstBoot`
rather than `firstboot.Initialize` directly: it holds first boot to the node's
policy and checks the result against the node's own user store.

## Strict and FIPS: two switches

Strict is about **who may do what**. FIPS mode is about **the cryptography**.
They are set in different places. FIPS mode turns strict on; strict never turns
FIPS mode on.

| | Strict | FIPS mode |
|---|---|---|
| The question it answers | Can one account hold all the power, and how far apart are tenants kept? | Is every cryptographic operation done by the FIPS 140-3 module, with approved algorithms? |
| Where it is set | Two settings of the configuration: `auth.separation_of_duties: true` and `tenant.isolation_policy: strict` | The build and the start of the program: built with `GOFIPS140`, run with `GODEBUG=fips140=only`. No key of the configuration turns it on. `fips140=on` counts as FIPS mode too, but lets algorithms that are not approved through; `only` is the one to run |
| Can it be relaxed | `auth.separation_of_duties` by a change of the configuration. The isolation floor only tightens | Not at run time. A program without the mode is another build or another start |
| What it brings along | Nothing of FIPS mode | Both strict settings, whatever the configuration says |
| Specification | rows [`separation-of-duties`](../SPEC.md) and [`strict-tenant-isolation`](../SPEC.md) | row [`fips-140-3`](../SPEC.md) |

### "Strict" has two settings

| Setting | What it does |
|---|---|
| `auth.separation_of_duties` | No account is both Security Officer and administrator. What is the Security Officer's alone is done by a separate account. The role Owner, which can do everything, is not made and not honoured |
| `tenant.isolation_policy: strict` | The floor for every tenant: no tenant is kept apart less than strictly |

Each can be set without the other. In FIPS mode both are on, and a node that
cannot confirm the isolation floor does not start.

### What FIPS mode changes beyond strict

- Algorithms that are not approved are refused, X25519 among them: a cluster
  enrols with the P-256 suite, and a share holder's key has to be of an
  approved suite ([FIPS 140-3 mode](../barrier-seal/user.md)).
- Planned: every sign-in is FIPS certified. A passkey needs a model with a
  FIPS 140 certification (row `authenticator-list`). A client certificate needs
  an approved algorithm and a stated FIPS level, and so do a PIV card and a
  token (row `sign-in-key-policy`). A key has to be in hardware unless the
  tenant allows software keys, which FIPS 140 permits at level 1.

A strict node that is not in FIPS mode has none of these rules. It takes the
sign-ins its tenant's own policy allows.

### What holds for both

Planned, row `client-certificate-policy`:

- A person always signs in with a passkey, without a client certificate. The
  session is then bound to a key.
- A plain bearer token is refused.

### Which node is it

| Question | Where the answer is |
|---|---|
| Is the strict posture on | The line in the log at the start, and the cluster's record of the posture ([identity and RBAC](api.md)). A host reads `Node.StrictSeparation()` |
| Is FIPS mode on | `fips140` in the line in the log at the start |

### Which one to choose

- One person runs the database, with no rule from outside: neither.
- An auditor asks for separate duties, for PCI DSS or HIPAA: strict, both
  settings.
- A contract asks for FIPS 140-3, for FedRAMP for one: FIPS mode, and strict
  comes with it.

## Attribute-based policies (ABAC)

ABAC policies sit in front of the role-based check: a matching deny rule
refuses, a matching allow rule admits, and otherwise the roles decide. See
[ABAC authorization decorator](architecture.md#abac-authorization-decorator).
The policies that are evaluated come from the `policy_dir` files and the SDK.
The `qrdb abac policy` verbs store documents and do not feed the evaluator
([cli.md](cli.md#abac-policies)).

### Turning ABAC on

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

Embedded hosts enable it per node — via the SDK only:

```go
n, err := node.NewStandaloneNode(ctx, cfg, nil,
    node.WithABACPolicyDir("/etc/qrdb/abac"),          // and/or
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

### Policy schema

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

#### Enabled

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

Condition expressions support comparison (`==`, `!=`, `>`, `>=`, `<`,
`<=`, `between`), string (`startswith`, `endswith`, `contains`,
`matches`, `like`), set (`in` — including CIDR for IPs — `notin`, `containsall`,
`containsany`, `notcontains`, `overlaps`, `disjoint`), existence (`exists`, `notexists`),
and logical (`and`, `or`, `not`) operators over `subject.*`, `request.*`,
`resource`, and `time.*` fields. `subject.owns_resource` is a built-in
condition that fails closed: it is false when the object's ownership is not
known. Parentheses group a sub-expression.

#### Quoted condition values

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

## From the SDK

A Go program that authorizes its own requests imports only the SDK
(`github.com/jeremyhahn/go-qrdb/sdk/go`) and gets the server's own decision:

- `sdk.Identity`, `sdk.IdentityFromContext` and `sdk.WithIdentity` carry the caller.
- `sdk.NewRBACAuthorizer(roles, opts...)` builds the authorizer over a
  `sdk.RoleServicer`. Its options are `sdk.WithRBACCacheTTL`,
  `sdk.WithRBACStrictSeparation`, `sdk.WithRBACRoleServiceFallback` and
  `sdk.WithRBACScopeResolver`.
- `Authorize(ctx, identity, resource, action)` returns nil when the call is allowed.
  `*sdk.PermissionDeniedError` means the caller was denied.
  `*sdk.RBACResolveError` means the role store could not be read, so no
  decision was made. Use `errors.As` to tell the two apart.
- The user and role management permissions are `sdk.PermissionUsers*` and
  `sdk.PermissionRoles*`.
- `sdk.EffectivePermissions(ctx, roles, roleIDs)` returns the concrete
  permissions a set of roles grants in the context tenant, with every
  wildcard grant expanded. It checks no permission itself, so call it only
  where your own code has already decided the caller may read those grants,
  such as issuing a token at login.

To put the server's own mTLS authentication and authorization in front of a
router of your own, build the middleware from the SDK (`sdk` is
`github.com/jeremyhahn/go-qrdb/sdk/go`, `sdkserver` is
`github.com/jeremyhahn/go-qrdb/sdk/go/server`):

- `sdk.NewMTLSAuthenticator()` is the built-in mTLS authenticator.
  `sdk.NewMTLSAuthenticatorWithTrustDomain(trustDomain)` pins your cluster's
  SPIFFE trust domain. Use that one in production.
- `sdkserver.NewAuthMiddleware(authorizer, opts...)` builds the `sdkserver.AuthMiddleware`.
  Its options (`sdkserver.AuthMiddlewareOption`) are
  `sdkserver.WithAuthMiddlewareAuthenticator`, `sdkserver.WithAuthMiddlewareUserService`
  (an `sdk.UserServicer`) and `sdkserver.WithAuthMiddlewareRoleResolver` (an
  `sdk.RoleNameResolver`). The role resolver is required: without it every
  authenticated request is refused.
- `sdkserver.NewRESTRouteRegistry()` returns an `sdkserver.RESTRouteRegistry`. `Register`
  each route with its permission, then wrap your router with the middleware's
  `RESTMiddleware(routes, router)` method. A request whose method has no
  registered entry on a registered path is refused. A path you did not register
  needs an authenticated caller but no permission, so register every route.
- `sdk.HoldsSystemRole(ctx, resolver, tenantID, roleIDs, roleName)` reports
  whether `roleIDs` holds the built-in role `roleName` in the tenant, matching
  the persisted role ID through an `sdk.RoleNameResolver`, never the name. A
  nil resolver is an `sdk.RoleResolverRequiredError` (use `errors.As`).
- `sdk.Permission*` names the keys, certs, passwords (including
  `sdk.PermissionPasswordsOverrideOwnership`), ssh, pin and piv permissions,
  `sdk.PermissionDevicesOnboard` and `sdk.PermissionDevicePair`, `DeviceRevoke`,
  `DeviceShare` and `DeviceSync`, so a consumer checks them without importing
  `pkg/permission`.

## Troubleshooting

**"role not found" when assigning.** `assign` and `unassign` take role and user
**IDs**, not names. `qrdb roles get-by-name <name>` gives you the ID.

**Your certificate works but nothing is authorized.** Authentication and
authorization are separate steps. The certificate proves who you are; a role
grants what you may do. Check that a user record exists with a binding matching
your certificate, and that it has a role.

**You renewed a certificate and got locked out.** Renewal with the *same key*
keeps the same binding. If you generated a new key, add a binding for it
(`qrdb users cert-binding add <id> --cert <pem>`, or
`POST /users/{id}/cert-bindings`) or issue against the original key. Bindings
are additive, so the safe order for a key rotation is: enrol the new key first,
then retire the old certificate. Done that way there is no window where you
cannot log in.

**A private key was exposed and you need it to stop working.** Withdraw its
binding:

```bash
qrdb users cert-binding list <id>                    # find the key's thumbprint
qrdb users cert-binding remove <id> -- <thumbprint>  # DELETE /users/{id}/cert-bindings/{thumbprint}; '--' since a thumbprint can begin with '-'
```

Revoking the certificate is **not** enough on its own. A binding is over the
*key*, not the certificate, so a certificate re-issued for the same key
authenticates again — which is exactly what a renewal does on purpose. Revoke
the certificate *and* withdraw the binding; the first stops that certificate
being trusted anywhere, the second stops that key being this account's
credential.

The order that never locks you out is: **enrol the replacement key first, then
withdraw the compromised one.** Withdrawing is refused with a 404 if the
thumbprint is not one this account holds — that is deliberate, so a typo cannot
look like a successful withdrawal.

**Careful: under `mtls_binding_policy: enrolled`, withdrawing an account's LAST
binding opens it back up.** An account with no bindings accepts *any*
certificate from your CA whose CN and OU name it. So withdrawing the only
binding on an account does not lock it down, it widens it. If your intent is
"this account should not log in", disable the account
(`POST /users/{id}/disable`); if your intent is "this key should not log in",
make sure another key is enrolled first.

**Under `mtls_binding_policy: required` it is the other way round.** An account
with no live binding cannot log in by certificate at all, so withdrawing the
last one locks it out rather than opening it. For the bootstrap `admin` in the
`system` tenant the server refuses that withdrawal outright — **409** on REST,
`FAILED_PRECONDITION` on gRPC and QUIC, a tool error on MCP — because a
restart after it would find the admin unbound and come up in "awaiting admin
credential," unable to repair itself by certificate: the recovery path out of
that state (the SO-PIN-gated admin-credential reissue) is the only way back
in, and this refusal keeps a node from reaching it by accident. Enrol the
replacement key first; an expired binding does not count as one. For any other account the withdrawal is
allowed and the account is locked out of certificate login until a key is
enrolled again.

The same goes for everything else that would lock the admin out under
`required`: the server also refuses to delete, disable, suspend or rename the
admin, or to take `mtls` out of its permitted methods, and the error names
which. If the admin's last key expires anyway, the node comes up awaiting
an admin credential the next time it starts under `required`; see
[Troubleshooting](#troubleshooting).

An enrolment whose expiry is already in the past is refused (400) for every
account: it could never log in, and for a key that is already enrolled it would
quietly replace the working binding with a dead one.

Note that an **expired** binding is not the same as a withdrawn one. An expired
binding stops working but still counts as an enrolment, so the account stays
closed to everything except its other keys. Withdrawing the last binding is what
empties the set.

**"auth.mtls_binding_policy is "required" and … has no enrolled certificate
binding" (401).** The account has no enrolled key, so under `required` its
certificate cannot log in. Enrol the thumbprint the message quotes. The same
message ending "names no account" means the certificate's CN and tenant match no
user at all.

**The node starts but serves only the ceremony; its log says "the bootstrap
admin … could not log in under it".** The policy is `required` and the admin
has no live binding, or does not exist: the node is awaiting an admin
credential. Run `qrdb init` against the leader with `--admin-csr`,
`--admin-cert` or `--admin-generate`; the node then serves normally, with no
restart. The other way is to start it with `mtls_binding_policy: enrolled`,
enrol the admin's certificate, then set `required` again.

**"presented certificate … is not bound to …" (401).** The account has enrolled
certificate bindings and the one you presented matches none of them. The CN and
the OU on a certificate say which account you are attempting; the key is what
proves it is yours, and this account has said which keys are its. Either you
are using a certificate issued for a different key — enrol it, with the
thumbprint the message quotes — or the certificate was issued for someone other
than its subject, which is the case this check exists for.

**Nobody can log in and there is no second administrator.** This is the
break-glass for total credential loss: restart the node with authentication
disabled (`auth.enabled: false`), enrol the certificate you do hold, and
restart with authentication on.

**"permission denied" on something you think you have.** Run
`qrdb roles resolve-permissions` over the user's roles and look for the exact
`resource:action` string. Effective permissions are the union of the roles
held directly, the role bindings and the roles of the user's groups.

**A built-in role is missing a verb the release notes say it has.** Your tenant
predates the change. `qrdb roles get <id>` shows a `Retired:` line if the role
also carries verbs the build has dropped — either way,
`qrdb roles reconcile --tenant <id>` converges it. This is the one supported way
to change a built-in role's permissions; `roles update` refuses. After an
upgrade, the platform operator converges every tenant in one pass with
`qrdb roles reconcile --all-tenants`; it lists sealed tenants as skipped and
exits non-zero if any tenant failed.

**`roles reconcile --all-tenants` is refused for the system Admin.** The node
was upgraded from a build that predates `roles:reconcile_all`, so the stored
system Admin role does not hold it yet. Run `qrdb roles reconcile` as the system
Admin first; converging the system tenant grants the permission. Then rerun
`--all-tenants`. Under strict separation of duties the system Admin is
refused `--all-tenants` outright: run it as the system SO, which holds
`roles:reconcile_all` only under strict separation.

**Creating a role failed on a permission string.** The vocabulary is a fixed
registry — you cannot invent `kv:frobnicate`. `qrdb roles permissions` lists
what exists.

**You cannot delete a user or a role.** The bootstrap admin — the one built-in
user, created the first time the cluster ever comes up — and the five built-in
roles are undeletable, and a built-in role cannot be re-permissioned either.
Disable the user instead; for a built-in role's permissions, use
`qrdb roles reconcile`, which is the only writer the guard admits. Every other
user, including an additional tenant's own admin account, is an ordinary
account and can be deleted like any other.

**You are looking for the password field.** There isn't one. The user model is
passwordless throughout; the credential is the certificate. For a second factor
— FIDO2, PIV — see [../auth-factors/user.md](../auth-factors/user.md).

**You want LDAP or RADIUS.** Those are external auth backends from go-auth,
composed above this layer, not part of qrdb's own identity model.
