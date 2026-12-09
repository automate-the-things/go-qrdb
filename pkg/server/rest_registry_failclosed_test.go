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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ---------------------------------------------------------------------------
// H-1 — fail closed when a tenant's isolation backend is not wired.
//
// A volume- or raft-isolated tenant must NOT silently fall back to the shared
// system store when its dedicated backend (tenantHosts / raftBackend) is nil:
// that downgrades the isolation guarantee and strands the tenant's data.
// resolve must instead return *rest.IsolationBackendUnavailableError.
// ---------------------------------------------------------------------------

// isolationTenantServicer returns a TenantInfo with a fixed isolation type.
type isolationTenantServicer struct {
	mockTenantServicer
	isolation tenant.IsolationType
}

func (s *isolationTenantServicer) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{
		ID:            tenantID,
		Name:          tenantID,
		IsolationType: s.isolation,
	}, nil
}

func TestRESTServiceRegistry_FailsClosedWhenIsolationBackendUnwired(t *testing.T) {
	cases := []struct {
		name      string
		isolation tenant.IsolationType
	}{
		{"volume_without_tenant_hosts", tenant.IsolationVolume},
		{"raft_without_raft_backend", tenant.IsolationRaft},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// No withTenantHostRegistry / withRaftBackendFactory option is set,
			// so the dedicated backend is nil.
			r := NewRESTServiceRegistry(
				newFilledRegistry(),
				nil,
				"system",
				WithTenantServicer(&isolationTenantServicer{isolation: c.isolation}),
			)
			svc, err := r.KVService("acme", "default")
			if svc != nil {
				t.Fatal("must not return a shared-store servicer when the isolation backend is unwired")
			}
			var ibu *rest.IsolationBackendUnavailableError
			if !errors.As(err, &ibu) {
				t.Fatalf("err = %v, want *rest.IsolationBackendUnavailableError", err)
			}
			if ibu.Isolation != string(c.isolation) {
				t.Errorf("Isolation = %q, want %q", ibu.Isolation, string(c.isolation))
			}
		})
	}
}

// TestRESTServiceRegistry_NoTenantServiceRefusesCustomerTenants pins row 1729
// slice 6 (ruling 1897): with no tenant service wired, no customer tenant is
// registered, so a customer tenant id resolves to no store -- never to a
// namespace of the shared store that holds the system tenant's data and the
// cluster metadata. The system tenant itself still resolves.
func TestRESTServiceRegistry_NoTenantServiceRefusesCustomerTenants(t *testing.T) {
	r := NewRESTServiceRegistry(newFilledRegistry(), nil, "system")

	for _, id := range []string{"acme", "systemx", "System"} {
		svc, err := r.KVService(id, "default")
		if svc != nil {
			t.Fatalf("KVService(%q) returned a store for an unregistered tenant", id)
		}
		var nf *rest.TenantNotFoundError
		if !errors.As(err, &nf) || nf.TenantID != id {
			t.Fatalf("KVService(%q) err = %v, want *rest.TenantNotFoundError", id, err)
		}
		if lock, lerr := r.LockService(id, "default"); lock != nil || lerr == nil {
			t.Fatalf("LockService(%q) = (%v, %v), want a refusal", id, lock, lerr)
		}
		if coll, cerr := r.CollectionService(id, "default"); coll != nil || cerr == nil {
			t.Fatalf("CollectionService(%q) = (%v, %v), want a refusal", id, coll, cerr)
		}
	}

	if svc, err := r.KVService("system", "default"); err != nil || svc == nil {
		t.Fatalf("KVService(system) = (%v, %v), want the system tenant's store", svc, err)
	}
}
