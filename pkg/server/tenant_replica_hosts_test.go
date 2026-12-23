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

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// identityHost is a service.AdminHost compared by identity only; no method of it
// is called.
type identityHost struct {
	service.AdminHost
	name string
}

var _ service.AdminHost = (*identityHost)(nil)

// replicaHostsAdmin records the TenantReplicaHosts the server binds.
type replicaHostsAdmin struct {
	service.AdminServicer
	bound service.TenantReplicaHosts
}

func (a *replicaHostsAdmin) SetTenantReplicaHosts(h service.TenantReplicaHosts) { a.bound = h }

func TestTenantHostRegistry_StartedHostsListsBuiltHostsOnly(t *testing.T) {
	acme := &identityHost{name: "acme"}
	reg := NewTenantHostRegistry(nil, nil, nil)
	reg.hosts["acme"] = &tenantHost{tenantID: "acme", adapter: acme}
	reg.hosts["no-adapter"] = &tenantHost{tenantID: "no-adapter"}

	got := reg.StartedHosts()
	if len(got) != 1 || got["acme"] != service.AdminHost(acme) {
		t.Fatalf("StartedHosts = %v, want only acme's adapter", got)
	}
	if len(reg.hosts) != 2 {
		t.Fatalf("StartedHosts changed the registry: %d hosts", len(reg.hosts))
	}
}

func TestTenantHostRegistry_StartedHostsNilAndEmpty(t *testing.T) {
	var nilReg *TenantHostRegistry
	if got := nilReg.StartedHosts(); got != nil {
		t.Fatalf("nil registry StartedHosts = %v, want nil", got)
	}
	if got := NewTenantHostRegistry(nil, nil, nil).StartedHosts(); len(got) != 0 {
		t.Fatalf("empty registry StartedHosts = %v, want none", got)
	}
}

func TestNew_BindsTenantReplicaHosts(t *testing.T) {
	admin := &replicaHostsAdmin{}
	reg := NewTenantHostRegistry(nil, nil, nil)
	New(&config.Config{}, nil, admin, WithTenantHostRegistry(reg))
	if admin.bound != service.TenantReplicaHosts(reg) {
		t.Fatalf("bound = %v, want the server's tenant host registry", admin.bound)
	}
}

func TestNew_NoTenantRegistryBindsNothing(t *testing.T) {
	admin := &replicaHostsAdmin{}
	New(&config.Config{}, nil, admin)
	if admin.bound != nil {
		t.Fatalf("bound = %v without a tenant host registry", admin.bound)
	}
	// An admin service without the wiring is left alone.
	New(&config.Config{}, nil, nil, WithTenantHostRegistry(NewTenantHostRegistry(nil, nil, nil)))
}
