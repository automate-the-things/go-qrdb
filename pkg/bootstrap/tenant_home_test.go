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

package bootstrap

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeHomes is a HomeEnsurer recording the tenants it was asked for and how
// many users existed at that moment.
type fakeHomes struct {
	users         *fakeUsers
	ensured       []string
	usersAtEnsure int
	err           error
}

func (f *fakeHomes) EnsureHome(_ context.Context, tenantID string) error {
	f.ensured = append(f.ensured, tenantID)
	f.usersAtEnsure = len(f.users.createCalls)
	return f.err
}

func TestProvisionTenant_EnsuresHomeBeforeFirstRecord(t *testing.T) {
	users := &fakeUsers{}
	homes := &fakeHomes{users: users}

	_, err := ProvisionTenant(context.Background(), TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: &fakeTenants{}, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		TrustDomain: onboardingTrustDomain,
		Homes:       homes, Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}
	if len(homes.ensured) != 1 || homes.ensured[0] != "acme" {
		t.Fatalf("EnsureHome calls = %v, want [acme]", homes.ensured)
	}
	if homes.usersAtEnsure != 0 {
		t.Fatalf("%d users existed when the home was ensured, want 0 (home first)", homes.usersAtEnsure)
	}
	if len(users.createCalls) != 1 {
		t.Fatalf("user createCalls = %d, want 1", len(users.createCalls))
	}
}

func TestProvisionTenant_HomeFailureStopsProvisioning(t *testing.T) {
	users, roles := &fakeUsers{}, &fakeRoles{}
	homeErr := errors.New("no quorum")
	homes := &fakeHomes{users: users, err: homeErr}

	_, err := ProvisionTenant(context.Background(), TenantProvisionConfig{AdminUsername: "admin",
		TenantID:    "acme",
		Isolation:   tenant.IsolationPrefix,
		AdminCSRPEM: validAdminCSR(t),
	}, Dependencies{
		Tenants: &fakeTenants{}, Users: users, Roles: roles,
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		TrustDomain: onboardingTrustDomain,
		Homes:       homes, Logger: discardLogger(),
	})
	var want *TenantHomeProvisionError
	if !errors.As(err, &want) || !errors.Is(err, homeErr) {
		t.Fatalf("err = %v, want *TenantHomeProvisionError wrapping the home error", err)
	}
	if len(users.createCalls) != 0 || roles.createCount.Load() != 0 {
		t.Fatal("no identity record may be written when the home store is unavailable")
	}
}

// unpinDouble is a pinDouble that can release a pin.
type unpinDouble struct{ pinDouble }

func (p *unpinDouble) UnpinFirstAdmin(_ context.Context, b clusterseal.Barrier, thumbprint string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pins[b] == thumbprint {
		delete(p.pins, b)
	}
	return nil
}

// undoableHomes is a fakeHomes with an UndoHome, which records its tenants.
type undoableHomes struct {
	fakeHomes
	undone []string
}

func (h *undoableHomes) UndoHome(_ context.Context, tenantID string) error {
	h.undone = append(h.undone, tenantID)
	return nil
}

// An undone create releases its admin's pin and takes back what its home
// recorded: the id can be created again with another admin.
func TestProvisionTenant_UndoneCreateReleasesItsPinAndHome(t *testing.T) {
	users := &fakeUsers{}
	pins := &unpinDouble{}
	homes := &undoableHomes{fakeHomes: fakeHomes{users: users, err: errors.New("no quorum")}}
	_, err := ProvisionTenant(context.Background(), TenantProvisionConfig{AdminUsername: "admin",
		TenantID: "acme", Isolation: tenant.IsolationPrefix, AdminCSRPEM: validAdminCSR(t), Exclusive: true,
	}, Dependencies{
		Tenants: &fakeTenants{}, Users: users, Roles: &fakeRoles{},
		Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
		TrustDomain: onboardingTrustDomain, BarrierAnchors: pins,
		Homes: homes, Logger: discardLogger(),
	})
	if err == nil {
		t.Fatal("ProvisionTenant succeeded without a home")
	}
	if got := pins.pinned(clusterseal.TenantBarrier("acme")); got != "" {
		t.Fatalf("pin after an undone create = %q, want none", got)
	}
	if len(homes.undone) != 1 || homes.undone[0] != "acme" {
		t.Fatalf("UndoHome calls = %v, want [acme]", homes.undone)
	}
}

// A cluster without guarded writes cannot pin. A tenant with no barrier of
// its own is still created; any other pin failure stops the create.
func TestProvisionTenant_PrefixTenantWithoutGuardedWrites(t *testing.T) {
	provision := func(pinErr error) error {
		_, err := ProvisionTenant(context.Background(), TenantProvisionConfig{AdminUsername: "admin",
			TenantID: "acme", Isolation: tenant.IsolationPrefix, AdminCSRPEM: validAdminCSR(t), Exclusive: true,
		}, Dependencies{
			Tenants: &fakeTenants{}, Users: &fakeUsers{}, Roles: &fakeRoles{},
			Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{},
			TrustDomain: onboardingTrustDomain, BarrierAnchors: &pinDouble{err: pinErr}, Logger: discardLogger(),
		})
		return err
	}
	if err := provision(&barrierinit.GuardedWritesUnavailableError{}); err != nil {
		t.Fatalf("create without guarded writes: %v", err)
	}
	storeErr := errors.New("store unavailable")
	if err := provision(storeErr); !errors.Is(err, storeErr) {
		t.Fatalf("create whose pin failed = %v, want the pin's error", err)
	}
}

func TestTenantHomeProvisionError_Message(t *testing.T) {
	err := &TenantHomeProvisionError{Cause: errors.New("no quorum")}
	if got, want := err.Error(), "bootstrap: tenant home store provisioning failed: no quorum"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
