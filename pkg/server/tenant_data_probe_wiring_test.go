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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// recordingProbeWiring records the probe server.New wires into the tenant
// service. It embeds a nil TenantServicer: server.New calls nothing on it but
// SetTenantDataProbe.
type recordingProbeWiring struct {
	tenant.TenantServicer
	probe tenant.TenantDataProbe
	calls int
}

func (w *recordingProbeWiring) SetTenantDataProbe(p tenant.TenantDataProbe) {
	w.probe = p
	w.calls++
}

var _ tenant.IsolationChangeWiring = (*recordingProbeWiring)(nil)

// server.New wires the isolation-change data probe over the node's service
// registry, so every transport -- the embedded one included -- reaches the
// same "tenant must be empty" check.
func TestNew_WiresTheTenantDataProbe(t *testing.T) {
	w := &recordingProbeWiring{}
	New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithTenantService(w), WithDatabaseServiceRegistry(NewDatabaseServiceRegistry("default")))
	if w.calls != 1 || w.probe == nil {
		t.Fatalf("probe wired %d times (probe %v), want once", w.calls, w.probe)
	}
}

// With no service registry there is nothing to probe with; the probe stays
// unwired and an isolation change fails closed in the tenant service.
func TestNew_NoRegistryLeavesTheProbeUnwired(t *testing.T) {
	w := &recordingProbeWiring{}
	New(testConfig(t, false, false), newMockKVService(), &mockAdminService{}, WithTenantService(w))
	if w.calls != 0 {
		t.Fatalf("probe wired %d times with no registry, want 0", w.calls)
	}
}
