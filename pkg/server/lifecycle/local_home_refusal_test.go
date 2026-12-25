// Copyright (c) 2025 Jeremy Hahn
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

package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestNewLocalTenantHomes_RefusesNoRegistryAndUnknownBackend: the opener is
// refused without a registry and over a backend it has no home engine for.
func TestNewLocalTenantHomes_RefusesNoRegistryAndUnknownBackend(t *testing.T) {
	if _, err := NewLocalTenantHomes(LocalTenantHomesConfig{Backend: database.BackendPebble}); !errors.Is(err, tenant.ErrNilRegistry) {
		t.Fatalf("NewLocalTenantHomes(no registry) = %v; want tenant.ErrNilRegistry", err)
	}
	f := encryptedHomeFixture(t)
	_, err := NewLocalTenantHomes(LocalTenantHomesConfig{Backend: database.BackendType("bogus"), Registry: f.reg})
	var be *LocalHomeBackendError
	if !errors.As(err, &be) || be.Backend != "bogus" {
		t.Fatalf("NewLocalTenantHomes(bogus backend) = %v; want *LocalHomeBackendError for bogus", err)
	}
	if !strings.Contains(err.Error(), "bogus") {
		t.Fatalf("error %q does not name the backend", err)
	}
}

// TestLocalHome_OpenRefusesNoBarrierAndClosedHomes: a home is not opened
// without a barrier, nor once the node's homes are closed.
func TestLocalHome_OpenRefusesNoBarrierAndClosedHomes(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	if _, _, err := f.homes.OpenHome(ctx, nil); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("OpenHome(nil) = %v; want seal.ErrSealed", err)
	}
	tb := f.addTenant(t, "acme")
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, err := f.homes.OpenHome(ctx, tb); !errors.Is(err, ErrLocalHomesClosed) {
		t.Fatalf("OpenHome after Close = %v; want ErrLocalHomesClosed", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("a home opened after Close")
	}
}

// recordingRetirer is a tenant.HomeRetirer that records the tenants it
// retires.
type recordingRetirer struct{ retired []string }

func (r *recordingRetirer) RetireTenantHome(_ context.Context, tenantID string) error {
	r.retired = append(r.retired, tenantID)
	return nil
}

// TestLocalHomeRetirer_StopsOnRefusalAndChains: a tenant ID that cannot name
// a home is refused before anything is retired, and the next retirer runs
// only after the standalone home is reclaimed.
func TestLocalHomeRetirer_StopsOnRefusalAndChains(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	next := &recordingRetirer{}
	r := localHomeRetirer{homes: f.homes, next: next}

	err := r.RetireTenantHome(ctx, "a/b")
	if !errors.Is(err, ErrInvalidHomeTenantID) {
		t.Fatalf("RetireTenantHome(a/b) = %v; want ErrInvalidHomeTenantID", err)
	}
	if !strings.Contains(err.Error(), "a/b") {
		t.Fatalf("error %q does not name the tenant", err)
	}
	if len(next.retired) != 0 {
		t.Fatalf("next retirer ran after a refusal: %v", next.retired)
	}

	openHome(t, f.homes, f.addTenant(t, "acme"))
	if err := r.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome(acme): %v", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the retired home is still open")
	}
	if len(next.retired) != 1 || next.retired[0] != "acme" {
		t.Fatalf("next retirer retired %v; want [acme]", next.retired)
	}
	if err := (localHomeRetirer{homes: f.homes}).RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome(acme) with no next retirer: %v", err)
	}
}
