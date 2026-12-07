// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"crypto/x509"
	"errors"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// servicePrincipalField names WithServicePrincipal in a *ConfigError.
const servicePrincipalField = "WithServicePrincipal"

// ErrNoServicePrincipal is returned by ServiceContext on a node built without
// WithServicePrincipal.
var ErrNoServicePrincipal = errors.New("node: no service principal configured (WithServicePrincipal)")

// WithServicePrincipal names the node-sanctioned service principal the
// embedding host's OWN in-process calls run as (docs/auth): loading its CA
// state, its stores, its signing keys -- work no end user is behind.
// ServiceContext binds it to a context for the node's embedded client.
//
// Its authority is exactly what the host declares under the same name through
// the permission role-grant seam, and nothing else:
//
//	sdk.RegisterPermissionRoleGrant("xkms", sdk.PermissionCredentialsStore, sdk.PermissionCredentialsRetrieve)
//	n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithServicePrincipal("xkms"))
//
// Every call is authorized by the node's authorizer against those grants,
// like any caller's -- there is no implicit superuser and no bypass -- and the
// audit trail attributes it to the subject "qrdb-service:<name>". The
// principal lives in the system tenant.
//
// No network transport accepts it on its own authority: a presented identity
// claiming the principal is refused as unauthenticated
// (*ServicePrincipalPresentedError), and a call the embedded client forwards
// to another replica travels as the WithEmbeddedCaller identity, never as the
// principal. The one way the principal reaches a request from the network is
// a delegation certificate a tenant's own CA issued to it (docs/identity-rbac):
// it then acts inside that tenant, never the system tenant, holding the
// delegation's scope intersected with these grants. A node built without
// WithServicePrincipal accepts no delegation.
//
// name is lowercase letters, digits, '.', '_' and '-', starts with a letter
// or digit, is at most 64 bytes and is not a built-in role name; anything
// else refuses to start the node (*ConfigError).
func WithServicePrincipal(name string) NodeOption {
	return func(o *nodeOptions) {
		n := name
		o.servicePrincipal = &n
	}
}

// parseServicePrincipal validates the configured principal's name, returning
// "" when none was configured.
func parseServicePrincipal(name *string) (string, error) {
	if name == nil {
		return "", nil
	}
	// Its grants are declared under its own name, and a built-in role's
	// grants are every account's that holds it.
	if permission.IsBuiltinRole(*name) {
		return "", &ConfigError{Field: servicePrincipalField, Message: "name " + *name + " is a built-in role"}
	}
	// The syntax is the delegation's: a tenant names this principal in the
	// delegations it issues, so the two must accept exactly the same names.
	var invalid *delegation.GrantError
	if err := delegation.ValidatePrincipal(*name); errors.As(err, &invalid) {
		return "", &ConfigError{Field: servicePrincipalField, Message: "name " + invalid.Reason}
	}
	return *name, nil
}

// ServiceContext returns ctx carrying the node's service principal
// (WithServicePrincipal), for calls through the node's embedded client
// (Client). It holds the permissions granted to the principal's name at the
// moment of the call, so a grant registered later is honoured by the next
// ServiceContext. It returns ErrNoServicePrincipal on a node configured
// without one.
func (n *Node) ServiceContext(ctx context.Context) (context.Context, error) {
	if n.servicePrincipal == "" {
		return nil, ErrNoServicePrincipal
	}
	grants := permission.RolePermissions(n.servicePrincipal)
	perms := make([]string, len(grants))
	for i, p := range grants {
		perms[i] = string(p)
	}
	return auth.WithIdentity(ctx, auth.NewServicePrincipal(n.servicePrincipal, tenantid.System, perms)), nil
}

// DelegatedContext returns ctx carrying the identity a tenant-issued
// delegation certificate (chain, leaf first) grants this node's service
// principal: the principal acting inside the delegating tenant, holding the
// delegation's scope intersected with its own grants. Every call made with
// the returned context through the node's in-process client is authorized
// as that identity, and audited under it in the delegating tenant's trail.
//
// The certificate is verified exactly as one presented over mTLS is: by the
// node's trust pool, as the delegating tenant's login CA's own issue,
// carrying the critical delegation extension, within its lifetime,
// unrevoked, and naming the principal WithServicePrincipal configured. It
// is verified on every call, so a delegation revoked or expired since the
// last one is refused.
//
// It returns ErrNoServicePrincipal when no service principal is configured,
// *service.DataPlaneRecyclingError while the data plane is between servers, and
// otherwise the refusal of whichever check failed: a *auth.DelegationRefusedError
// (with auth.ErrForeignDelegationPrincipal as its cause when the delegation
// names another principal, and a crypto/x509 CertificateInvalidError when it
// does not verify, its Reason x509.Expired once it has expired), or
// auth.ErrCertificateRevoked. Nothing falls back to the system tenant or
// to ServiceContext's identity.
func (n *Node) DelegatedContext(ctx context.Context, chain []*x509.Certificate) (context.Context, error) {
	if n.servicePrincipal == "" {
		return nil, ErrNoServicePrincipal
	}
	srv := n.srv.Load()
	if srv == nil {
		return nil, &service.DataPlaneRecyclingError{Service: "delegated context"}
	}
	return srv.AuthenticateDelegation(ctx, chain)
}

// ceremonyOperationGrants maps each tenant service ceremony operation to the
// permission it is authorized under: reading one user by id or by email
// (users:read), activating a pending user, pending to active only
// (users:enable, the conditional ActivatePending), and recording a login
// (users:record_login, RecordLogin: the LastAuth write alone, an active
// account only). The permissions only authorize those operations (owner
// ruling 362), and none changes a credential: the embedded transport refuses
// every other method a ceremony identity calls through n.Client() --
// ActivateWithCertBinding, UpdateUser and EnableUser included -- with
// *CeremonyOperationRefusedError, whatever the principal's grants hold.
var ceremonyOperationGrants = []permission.Permission{
	permission.UsersRead,
	permission.UsersEnable,
	permission.UsersRecordLogin,
}

// ErrCeremonyOperationRefused is matched (errors.Is) by the refusal of any
// operation a tenant service context calls outside its ceremony operations.
var ErrCeremonyOperationRefused = auth.ErrCeremonyOperationRefused

// CeremonyOperationRefusedError is the typed refusal of an operation outside
// the ceremony operations; it matches ErrCeremonyOperationRefused.
type CeremonyOperationRefusedError = auth.CeremonyOperationRefusedError

// TenantServiceContextError reports why TenantServiceContext refused to act
// inside a tenant. Match it with errors.As.
type TenantServiceContextError struct {
	// TenantID is the tenant that was asked for.
	TenantID string
	// Reason says why the request was refused.
	Reason string
	// Err is the underlying cause, when there is one.
	Err error
}

// Error implements error.
func (e *TenantServiceContextError) Error() string {
	msg := "node: tenant service context for tenant " + strconv.Quote(e.TenantID) + " refused: " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying cause.
func (e *TenantServiceContextError) Unwrap() error { return e.Err }

// TenantServiceContext returns ctx carrying the node's service principal
// acting inside one tenant, limited to the ceremony operations: read one
// user of the tenant by id or by email (GetUser, GetUserByEmail; ID, Email,
// Name, TenantID, Lifecycle and AuthMethods only), ActivatePending (pending
// to active only) and RecordLogin (the LastAuth of an active user, at the
// server's time or an earlier supplied one, and nothing else). Every other
// operation called through n.Client() is refused with
// *CeremonyOperationRefusedError, ActivateWithCertBinding, UpdateUser and
// EnableUser included, whatever the principal's grants hold: no credential
// and no other field is written. Each refusal is audited, and a ceremony
// call fails closed when the audit write cannot be made. The
// identity carries only the ceremony grants the principal holds, by name or
// through a wildcard, and the embedded transport refuses a ceremony method
// whose grant it lacks even when an ABAC policy would allow it. A ceremony
// call is never forwarded to the leader. The identity is tenant-scoped and
// marked auth.TenantServiceCeremonyKind, so the authorizer refuses calls on
// any other tenant with its existing checks, and records each decision under "qrdb-service:<name>" in
// that tenant's audit trail. Network transports refuse the identity when it
// is presented, as they refuse every service-principal identity.
//
// It fails closed: ErrNoServicePrincipal when no principal is configured;
// *service.DataPlaneRecyclingError while the data plane is being rebuilt;
// *TenantServiceContextError when tenantID is empty, invalid, the system
// tenant, reserved, unknown or not active, when its effective isolation
// policy is strict (ErrTenantServiceContextStrictTenant as the cause), or
// when the principal holds no grant of a ceremony operation. A
// strict-isolation tenant is never acted in through this context (owner
// ruling 1807 item 1): go-xkms runs its ceremonies under a delegation the
// tenant issues (DelegatedContext). The context then re-checks on every
// call: past its fixed lifetime (two minutes), once the tenant is no longer
// active, or once it has become strict, each call is refused with
// *TenantServiceContextError (ErrTenantServiceContextExpired as the cause
// of an expiry), so a tenant suspended or made strict mid-ceremony refuses
// the next call.
func (n *Node) TenantServiceContext(ctx context.Context, tenantID string) (context.Context, error) {
	if n.servicePrincipal == "" {
		return nil, ErrNoServicePrincipal
	}
	if tenantID == "" {
		return nil, &TenantServiceContextError{TenantID: tenantID, Reason: "no tenant named"}
	}
	if tenantid.IsSystem(tenantID) {
		return nil, &TenantServiceContextError{TenantID: tenantID, Reason: "the system tenant is reached with ServiceContext"}
	}
	if err := tenant.ValidateTenantID(tenantID); err != nil {
		return nil, &TenantServiceContextError{TenantID: tenantID, Reason: "invalid or reserved tenant id", Err: err}
	}
	if err := n.tenantServiceTenantActive(ctx, tenantID); err != nil {
		return nil, err
	}
	held := make(map[permission.Permission]struct{})
	for _, p := range permission.RolePermissions(n.servicePrincipal) {
		held[p] = struct{}{}
	}
	// The intersection names each ceremony grant the principal holds, by
	// its exact name or through a whole-segment wildcard (users:*, *:read,
	// *:*): the context carries the concrete ceremony permission, never
	// the wildcard, so a wildcard grant neither empties the set nor widens
	// it past the ceremony operations.
	var perms []string
	for _, p := range ceremonyOperationGrants {
		if permission.Granted(held, p) {
			perms = append(perms, string(p))
		}
	}
	if len(perms) == 0 {
		return nil, &TenantServiceContextError{TenantID: tenantID, Reason: "the service principal holds no grant of a ceremony operation (reading a user, activating a pending user, recording a login)"}
	}
	identity := auth.NewTenantServiceCeremony(n.servicePrincipal, tenantID, perms)
	expires := ceremonyNow().Add(tenantServiceContextLifetime)
	check := func(cctx context.Context) error {
		if !ceremonyNow().Before(expires) {
			return &TenantServiceContextError{TenantID: tenantID, Reason: "the context outlived its lifetime", Err: ErrTenantServiceContextExpired}
		}
		return n.tenantServiceTenantActive(cctx, tenantID)
	}
	ctx = auth.WithCeremonyCheck(auth.WithIdentity(ctx, identity), check)
	return tenant.WithTenantID(ctx, tenantID), nil
}

// tenantServiceContextLifetime is how long one TenantServiceContext may act.
// A ceremony -- read the user, activate it -- takes a few round trips, so two
// minutes covers a slow one, while a context kept past its ceremony (leaked,
// cached, or held by a stalled caller) stops acting soon after rather than
// for as long as the tenant stays active. Each ceremony takes a fresh context.
const tenantServiceContextLifetime = 2 * time.Minute

// ceremonyNow is the clock the lifetime is measured on; tests replace it.
var ceremonyNow = time.Now

// ErrTenantServiceContextExpired is the cause of the *TenantServiceContextError
// refusing a call made through a TenantServiceContext past its lifetime.
var ErrTenantServiceContextExpired = errors.New("node: tenant service context expired")

// ErrTenantServiceContextStrictTenant is the cause a TenantServiceContextError
// wraps when the tenant's effective isolation policy is strict, at mint or
// on a call made with a context minted before the tenant became strict
// (owner ruling 1807 item 1).
var ErrTenantServiceContextStrictTenant = errors.New("node: tenant service context refused in a strict-isolation tenant")

// tenantServiceTenantActive refuses unless tenantID is a known, active tenant
// on this node's data plane. TenantServiceContext runs it when it mints the
// context and the embedded transport before every call made with it, so a
// tenant suspended mid-ceremony refuses the next call.
func (n *Node) tenantServiceTenantActive(ctx context.Context, tenantID string) error {
	if n.srv.Load() == nil {
		return &service.DataPlaneRecyclingError{Service: "tenant service context"}
	}
	sv := n.svcNode.Load()
	if sv == nil || sv.Tenant == nil {
		return &service.DataPlaneRecyclingError{Service: "tenant service context"}
	}
	info, err := sv.Tenant.GetTenant(ctx, tenantID)
	if err != nil {
		return &TenantServiceContextError{TenantID: tenantID, Reason: "tenant lookup failed", Err: err}
	}
	if info == nil || info.Status != tenant.StatusActive {
		status := "unknown"
		if info != nil {
			status = string(info.Status)
		}
		return &TenantServiceContextError{TenantID: tenantID, Reason: "tenant is not active (" + status + ")"}
	}
	return tenantServiceIsolationAllows(ctx, sv.Tenant, info)
}

// tenantServiceIsolationAllows refuses a tenant whose effective isolation
// policy (tenant.EffectiveIsolationPolicy of the cluster floor and the
// tenant's own policy) is strict: a strict tenant is never acted in from
// outside (owner ruling 363 (a)), so the ceremony context does not apply
// there and go-xkms runs that tenant's ceremonies under a delegation the
// tenant issues (Node.DelegatedContext; owner ruling 1807 item 1). It fails
// closed: a tenant service with no floor reader, or a floor read that
// fails, refuses as strict would.
func tenantServiceIsolationAllows(ctx context.Context, svc tenant.TenantServicer, info *tenant.TenantInfo) error {
	reader, ok := svc.(tenant.ClusterIsolationPolicyReader)
	if !ok {
		return &TenantServiceContextError{TenantID: info.ID, Reason: "the cluster isolation floor cannot be read"}
	}
	floor, err := reader.ClusterIsolationPolicy(ctx)
	if err != nil {
		return &TenantServiceContextError{TenantID: info.ID, Reason: "the cluster isolation floor cannot be read", Err: err}
	}
	if tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) == tenant.ClusterIsolationPolicyStrict {
		return &TenantServiceContextError{TenantID: info.ID, Reason: "the tenant is under strict isolation; act in it under a delegation it issues", Err: ErrTenantServiceContextStrictTenant}
	}
	return nil
}

// MintDelegation mints, as this node's service principal, a delegation
// certificate under the standing policy the tenant req.TenantID wrote for
// that principal (sdk.DelegationPolicy, #1186): the scope and lifetime are
// the policy's, narrowed by req, and the tenant's own login CA signs it. It
// is the first mint, and it is refused when no policy stands. The principal
// then presents the certificate (DelegatedContext, or mTLS on any transport)
// and renews it through IssueDelegation, within the same policy, until the
// tenant deletes the policy.
func (n *Node) MintDelegation(ctx context.Context, req *service.MintDelegationRequest) (*service.IssuedDelegation, error) {
	sctx, err := n.ServiceContext(ctx)
	if err != nil {
		return nil, err
	}
	srv := n.srv.Load()
	if srv == nil {
		return nil, &service.DataPlaneRecyclingError{Service: "delegation mint"}
	}
	return srv.MintDelegation(sctx, req)
}
