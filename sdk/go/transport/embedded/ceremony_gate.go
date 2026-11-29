// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ceremonyOperations is the fixed set of embedded methods a tenant service
// ceremony identity (auth.IsTenantServiceCeremony) may call, each with the
// grant it needs, and nothing else (owner ruling 362): read one user of its
// tenant by id or by email; activate a pending user (ActivatePending); and
// record a login (RecordLogin, the LastAuth write alone, under its own
// users:record_login grant). None of them changes a credential. Every other
// method -- UpdateUser, EnableUser and ActivateWithCertBinding included -- is
// refused with *auth.CeremonyOperationRefusedError whatever the node's grants
// hold. The refusal holds for calls made through n.Client(), the embedded
// transport; a ceremony context is never forwarded to a remote transport.
var ceremonyOperations = map[string]permission.Permission{
	"GetUser":         permission.UsersRead,
	"GetUserByEmail":  permission.UsersRead,
	"ActivatePending": permission.UsersEnable,
	"RecordLogin":     permission.UsersRecordLogin,
}

// ceremonyGate refuses method when ctx carries a tenant service ceremony
// identity and method is not a ceremony operation, or is one whose grant the
// identity's own permissions -- the service principal's grants intersected
// with the ceremony set -- do not hold. The second check is what keeps the
// intersection binding on every authorizer: an ABAC policy that allows the
// call explicitly answers before RBAC reads those permissions, so without it
// a policy could admit a ceremony operation the principal was never granted.
// It fails closed: an identity with no permissions is refused every method.
func ceremonyGate(ctx context.Context, method string) error {
	// A nil context carries no identity, so it is not a tenant service
	// context: the transport's own rules decide the call.
	if ctx == nil {
		return nil
	}
	identity := auth.IdentityFromContext(ctx)
	if !auth.IsTenantServiceCeremony(identity) {
		return nil
	}
	// The tenant is fixed at mint: a context re-scoped to another tenant
	// (or stripped of its tenant) after Node.TenantServiceContext is refused.
	if tenant.FromContext(ctx) != identity.TenantID {
		return auth.ErrCeremonyTenantOverridden
	}
	perm, ok := ceremonyOperations[method]
	if !ok {
		return &auth.CeremonyOperationRefusedError{Method: method}
	}
	held := make(map[permission.Permission]struct{}, len(identity.ScopePermissions))
	for _, p := range identity.ScopePermissions {
		held[permission.Permission(p)] = struct{}{}
	}
	if !permission.Granted(held, perm) {
		return &auth.CeremonyOperationRefusedError{Method: method}
	}
	return nil
}

// ceremonyAdmit is ceremonyGate plus the per-call ceremony check
// (auth.RunCeremonyCheck): a ceremony context past its lifetime, or whose
// tenant is no longer active, is refused before the call runs, and one with
// no check at all fails closed with auth.ErrCeremonyCheckMissing.
func ceremonyAdmit(ctx context.Context, method string) error {
	if err := ceremonyGate(ctx, method); err != nil {
		return err
	}
	if ctx == nil || !auth.IsTenantServiceCeremony(auth.IdentityFromContext(ctx)) {
		return nil
	}
	return auth.RunCeremonyCheck(ctx)
}

// ceremonyTransportUser renders u for the caller: a tenant service ceremony
// sees ID, Email, Name, TenantID, Lifecycle and AuthMethods only (no
// bindings, roles, attributes, factors or timestamps); any other caller gets
// the full userToTransport view.
func ceremonyTransportUser(ctx context.Context, lister user.FactorLister, u *user.User) (*transport.User, error) {
	if !auth.IsTenantServiceCeremony(auth.IdentityFromContext(ctx)) {
		return userToTransport(ctx, lister, u)
	}
	if u == nil {
		return nil, nil
	}
	return &transport.User{
		ID:          u.ID,
		Email:       u.Email,
		Name:        u.Name,
		TenantID:    u.TenantID,
		Lifecycle:   string(u.Lifecycle),
		AuthMethods: append([]string(nil), u.AuthMethods...),
	}, nil
}
