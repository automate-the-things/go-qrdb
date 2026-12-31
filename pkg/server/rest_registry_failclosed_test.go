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

// IsolationEpochs reports no epoch recorded, as a cluster where no
// isolation policy has been written yet reads them: every shared-store
// write carries the epoch guard, a prefix tenant's included.
func (s *isolationTenantServicer) IsolationEpochs(context.Context, string) (map[string][]byte, error) {
	return map[string][]byte{}, nil
}

func (s *isolationTenantServicer) IsolationTightening(context.Context, string) (bool, error) {
	return false, nil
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
