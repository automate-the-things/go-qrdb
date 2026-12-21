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

package servicetest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/invite"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// Tenants of the registration stack NewRealRegistration builds: each exists
// and is active, and they differ only in their own registration mode.
const (
	// RegistrationOpenTenant has registration_mode open.
	RegistrationOpenTenant = "acme"
	// RegistrationInviteOnlyTenant has registration_mode invite_only.
	RegistrationInviteOnlyTenant = "beta"
	// RegistrationUnknownTenant does not exist.
	RegistrationUnknownTenant = "nosuchtenant"
	// RegistrationSystemTenant is the system tenant. Its record says
	// registration_mode open, so a refusal can only come from the rule that
	// the system tenant is always invite-only (ruling 1873 item 461).
	RegistrationSystemTenant = tenantid.System
)

// RegistrationTrustDomain is the SPIFFE trust domain the stack's CA issues
// under.
const RegistrationTrustDomain = "db.example.com"

// RealRegistration is a real service.RegistrationService over real user,
// role and invitation stores and a real, initialized CA, with every store in
// memory. Users is the account store a test reads a registered account back
// from.
type RealRegistration struct {
	Service *service.RegistrationService
	Users   user.UserServicer
	// Invitations is the invitation service Service registers through, so
	// a test can re-invite and redeem an account the gate left pending.
	Invitations *service.InvitationService
}

// memoryResolver maps every tenant to its own in-memory store.
type memoryResolver struct {
	mu     sync.Mutex
	stores map[string]kvstore.KVStore
}

func (r *memoryResolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.stores[tenantID]
	if !ok {
		s = kvstoretest.NewGuardedMemoryStore()
		r.stores[tenantID] = s
	}
	return s, nil
}

// InHome makes memoryResolver a tenant.HomeLocator that keeps every
// identity claim in the shared store, so a claim and its per-tenant entry
// are written in one guarded batch there.
func (r *memoryResolver) InHome(context.Context, string) (bool, error) { return false, nil }

// registrationTenants answers GetTenant for the stack's tenants; any other
// id is unknown, as the tenant service answers for one never created.
type registrationTenants map[string]*tenant.TenantInfo

func (r registrationTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if info, ok := r[id]; ok {
		cp := *info
		return &cp, nil
	}
	return nil, tenant.ErrTenantNotFound
}

// NewRealRegistration builds the registration stack with nodeDefault as
// auth.registration_mode. RegistrationOpenTenant and
// RegistrationInviteOnlyTenant carry their own modes, so nodeDefault governs
// neither.
func NewRealRegistration(t testing.TB, nodeDefault tenant.RegistrationMode) *RealRegistration {
	t.Helper()
	resolver := &memoryResolver{stores: map[string]kvstore.KVStore{}}
	u, err := user.NewRoutingService(resolver, dao.NewAtomicIncrementGenerator(1))
	if err != nil {
		t.Fatalf("NewRealRegistration: user routing: %v", err)
	}
	users, ok := u.(service.InvitationUsers)
	if !ok {
		t.Fatal("NewRealRegistration: the routing user service is not an InvitationUsers")
	}
	roles, err := role.NewRoutingService(resolver)
	if err != nil {
		t.Fatalf("NewRealRegistration: role routing: %v", err)
	}
	for _, tid := range []string{RegistrationOpenTenant, RegistrationInviteOnlyTenant} {
		ctx := tenant.WithTenantID(context.Background(), tid)
		for _, r := range role.BuiltInRoles(tid) {
			if _, err := roles.CreateRole(ctx, &role.CreateRoleRequest{ID: r.ID, Name: r.Name, TenantID: r.TenantID, Permissions: r.Permissions}); err != nil {
				t.Fatalf("NewRealRegistration: seed role %s/%s: %v", tid, r.Name, err)
			}
		}
	}
	invites, err := invite.NewTenantStore(resolver)
	if err != nil {
		t.Fatalf("NewRealRegistration: invite store: %v", err)
	}
	ca := cert.NewDefaultProvider(kvstoretest.NewGuardedMemoryStore(), sealtest.UnsealedBarrier(t),
		cert.WithTrustDomain(RegistrationTrustDomain))
	if err := ca.Initialize(context.Background()); err != nil {
		t.Fatalf("NewRealRegistration: CA Initialize: %v", err)
	}
	inv := service.NewInvitationService(service.InvitationDeps{
		Invitations: invites,
		Users:       users,
		Certs:       ca,
		Tenants: registrationTenants{
			RegistrationOpenTenant:       {ID: RegistrationOpenTenant, Status: tenant.StatusActive, RegistrationMode: tenant.RegistrationModeOpen},
			RegistrationInviteOnlyTenant: {ID: RegistrationInviteOnlyTenant, Status: tenant.StatusActive, RegistrationMode: tenant.RegistrationModeInviteOnly},
			RegistrationSystemTenant:     {ID: RegistrationSystemTenant, Status: tenant.StatusActive, RegistrationMode: tenant.RegistrationModeOpen},
		},
		TTL:         time.Hour,
		MaxCertTTL:  24 * time.Hour,
		TrustDomain: RegistrationTrustDomain,
	})
	return &RealRegistration{
		Service:     service.NewRegistrationService(service.RegistrationDeps{Invitations: inv, NodeDefault: nodeDefault}),
		Users:       users,
		Invitations: inv,
	}
}

// RegistrationCSR is a PEM CSR over a fresh key: the proof of possession a
// Register request carries.
func RegistrationCSR(t testing.TB) string {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("the subject is ignored")
	if err != nil {
		t.Fatalf("RegistrationCSR: %v", err)
	}
	return string(csrPEM)
}
