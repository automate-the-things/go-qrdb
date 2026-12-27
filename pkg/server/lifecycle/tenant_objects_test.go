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

package lifecycle_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantobjects"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// objectNode is a node whose tenants' objects are on two directories.
type objectNode struct {
	node     *lifecycle.Node
	registry *seal.BarrierRegistry
	set      *tenantobjects.Set
	roots    map[string]string
}

// newObjectNode builds a node with a set of object backends: without a seal
// barrier, with one, and with one and standalone homes attached.
func newObjectNode(t *testing.T, sealed, localHomes bool) *objectNode {
	t.Helper()
	n := &objectNode{roots: map[string]string{
		"disk": filepath.Join(t.TempDir(), "objects"), "second": filepath.Join(t.TempDir(), "objects"),
	}}
	backends := make([]tenantobjects.Backend, 0, len(n.roots))
	for name, root := range n.roots {
		backends = append(backends, tenantobjects.Backend{Name: name, Provider: "local", Settings: map[string]string{"path": root}})
	}
	var err error
	if n.set, err = tenantobjects.NewSet(backends); err != nil {
		t.Fatalf("NewSet: %v", err)
	}

	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	infra := lifecycle.Infra{Host: host, WatchHub: hub, DataDir: t.TempDir(), TenantObjects: n.set}
	if sealed {
		barrier, _, credSvc := newTestBarrier(t)
		n.registry = newPooledRegistry(t, barrier)
		infra.SealBarrier, infra.BarrierRegistry, infra.CredentialCoreSvc = barrier, n.registry, credSvc
		infra.KeyWrapRegistry = fakeSoftwareKeyWrapRegistry()
	}
	if n.node, err = lifecycle.BuildServices(t.Context(), infra); err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.node.Stop(context.Background()) })
	if localHomes && !lifecycle.AttachLocalTenantHomes(n.node, n.registry, nil) {
		t.Fatal("AttachLocalTenantHomes = false")
	}
	return n
}

// createWithObjects creates tenant id, with its barrier initialized when it has
// one, and stores its objects on each backend.
func (n *objectNode) createWithObjects(t *testing.T, id string, isolation tenant.IsolationType) {
	t.Helper()
	if _, err := n.node.Tenant.CreateTenant(t.Context(), id, id, isolation, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(%s): %v", id, err)
	}
	if isolation == tenant.IsolationBarrier {
		if err := n.registry.InitializeTenant(t.Context(), id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant(%s): %v", id, err)
		}
	}
	for name := range n.roots {
		store, err := n.set.For(id, name)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"a", "dir/b"} {
			if err := store.PutWithContext(t.Context(), tenantobjects.Prefix(id)+key, strings.NewReader("v")); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// requireObjectCount fails unless tenant id has want objects on the backend.
func (n *objectNode) requireObjectCount(t *testing.T, id, backend string, want int) {
	t.Helper()
	store, err := n.set.For(id, backend)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := store.ListWithContext(t.Context(), tenantobjects.Prefix(id))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != want {
		t.Fatalf("tenant %s has the objects %q on %s, want %d", id, keys, backend, want)
	}
}

// objectNodeShapes are the ways a node wires the deletion of a tenant's home.
var objectNodeShapes = []struct {
	name               string
	sealed, localHomes bool
	isolation          tenant.IsolationType
}{
	{name: "seal disabled", isolation: tenant.IsolationPrefix},
	{name: "no standalone homes", sealed: true, isolation: tenant.IsolationPrefix},
	{name: "standalone homes, prefix tenant", sealed: true, localHomes: true, isolation: tenant.IsolationPrefix},
	{name: "standalone homes, barrier tenant", sealed: true, localHomes: true, isolation: tenant.IsolationBarrier},
}

func TestDeleteTenantRemovesItsObjects(t *testing.T) {
	for _, shape := range objectNodeShapes {
		t.Run(shape.name, func(t *testing.T) {
			n := newObjectNode(t, shape.sealed, shape.localHomes)
			n.createWithObjects(t, "acme", shape.isolation)
			n.createWithObjects(t, "acme2", shape.isolation)

			if err := n.node.Tenant.DeleteTenant(t.Context(), "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			for name := range n.roots {
				n.requireObjectCount(t, "acme", name, 0)
				n.requireObjectCount(t, "acme2", name, 2)
			}
		})
	}
}

func TestDeleteTenantWithUnreachableBackendResumes(t *testing.T) {
	for _, shape := range objectNodeShapes {
		t.Run(shape.name, func(t *testing.T) {
			n := newObjectNode(t, shape.sealed, shape.localHomes)
			n.createWithObjects(t, "acme", shape.isolation)
			away := n.roots["disk"] + "-away"
			if err := os.Rename(n.roots["disk"], away); err != nil {
				t.Fatal(err)
			}

			err := n.node.Tenant.DeleteTenant(t.Context(), "acme")
			var teardown *tenant.TeardownError
			if !errors.As(err, &teardown) || !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), `"disk"`) {
				t.Fatalf("DeleteTenant = %v, want a *tenant.TeardownError about the backend disk", err)
			}
			n.requireObjectCount(t, "acme", "second", 0)
			if shape.isolation == tenant.IsolationBarrier {
				if _, err := n.registry.GetTenant("acme"); err != nil {
					t.Fatalf("the tenant's barrier went before its objects: %v", err)
				}
			}

			if err := os.Rename(away, n.roots["disk"]); err != nil {
				t.Fatal(err)
			}
			n.requireObjectCount(t, "acme", "disk", 2)
			if err := n.node.Tenant.DeleteTenant(t.Context(), "acme"); err != nil {
				t.Fatalf("the second DeleteTenant: %v", err)
			}
			n.requireObjectCount(t, "acme", "disk", 0)
			if shape.isolation == tenant.IsolationBarrier {
				if _, err := n.registry.GetTenant("acme"); !errors.Is(err, seal.ErrTenantNotFound) {
					t.Fatalf("GetTenant after the deletion = %v, want seal.ErrTenantNotFound", err)
				}
			}
		})
	}
}
