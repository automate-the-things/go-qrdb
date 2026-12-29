// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package authtest

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CredentialKeys is a service.CredentialServicer that serves the data-key
// verbs and counts the calls that reached them, so a test can tell a refused
// request from one the service performed. Reaching any other method panics
// unless the test sets the embedded CredentialServicer.
type CredentialKeys struct {
	service.CredentialServicer
	// Err, when set, is what both verbs answer.
	Err   error
	calls atomic.Int64
}

var _ service.CredentialKeyServicer = (*CredentialKeys)(nil)

// RewrapCredentialKey records the call.
func (c *CredentialKeys) RewrapCredentialKey(context.Context) error {
	c.calls.Add(1)
	return c.Err
}

// CredentialKeyStatus records the call and answers CredentialKeyWrappings.
func (c *CredentialKeys) CredentialKeyStatus(context.Context) ([]credentials.CredentialKeyWrapping, error) {
	c.calls.Add(1)
	if c.Err != nil {
		return nil, c.Err
	}
	return CredentialKeyWrappings(), nil
}

// Calls reports how many data-key calls reached the service.
func (c *CredentialKeys) Calls() int64 { return c.calls.Load() }

// CredentialKeyWrappings is the status CredentialKeys answers: a wrapping of
// the system store and one of a tenant's store, by two members.
func CredentialKeyWrappings() []credentials.CredentialKeyWrapping {
	return []credentials.CredentialKeyWrapping{
		{ReplicaID: 1, Wrapper: "software", CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)},
		{ReplicaID: 2, TenantID: "acme", Wrapper: "kms", CreatedAt: time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)},
	}
}

// CredentialKeyCallers returns a role store and the callers every transport's
// data-key authorization test drives. Only the caller of the system tenant
// whose role holds the permissions is served: no built-in role below Owner
// holds them, and an identity of another tenant is refused although its role
// names them.
func CredentialKeyCallers(t testing.TB) (role.RoleServicer, []ClusterAdminCaller) {
	t.Helper()
	roles := BuiltInRoles(t, tenantid.System, ClusterAdminTenant)
	custodian := func(tenantID string) *auth.Identity {
		return &auth.Identity{
			Subject:  "custodian",
			TenantID: tenantID,
			Roles: []string{CustomRole(t, roles, tenantID, "key-custodian",
				permission.CredentialsRewrapKey, permission.CredentialsKeyStatus)},
		}
	}
	return roles, []ClusterAdminCaller{
		{Name: "a system caller with the permissions is served", Identity: custodian(tenantid.System), Admitted: true},
		{Name: "a system caller without the permissions is refused", Identity: AdminIdentity(tenantid.System, "operator")},
		{Name: "a caller of another tenant is refused", Identity: custodian(ClusterAdminTenant)},
	}
}
