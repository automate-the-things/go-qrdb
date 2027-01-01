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
	"fmt"
	"sync"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// newQuotaTenant composes a node with one tenant held to limits, and returns
// it with a context acting as that tenant.
func newQuotaTenant(t *testing.T, limits *quota.Quotas) (*lifecycle.Node, context.Context) {
	t.Helper()
	return newQuotaTenantOn(t, buildSeamNode(t, lifecycle.Infra{}), limits)
}

func newQuotaTenantOn(t *testing.T, node *lifecycle.Node, limits *quota.Quotas) (*lifecycle.Node, context.Context) {
	t.Helper()
	ctx := context.Background()
	if _, err := node.Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := node.Tenant.UpdateQuotas(ctx, "acme", limits); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	return node, tenant.WithTenantID(ctx, "acme")
}

func createDB(ctx context.Context, node *lifecycle.Node, name string) error {
	_, err := node.Database.CreateForTenant(ctx, database.DatabaseConfig{Name: name})
	return err
}

func mustCreateDB(t *testing.T, ctx context.Context, node *lifecycle.Node, name string) {
	t.Helper()
	if err := createDB(ctx, node, name); err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
}

// wantExceeded asserts err is the typed quota refusal for resource.
func wantExceeded(t *testing.T, err error, resource quota.Resource) {
	t.Helper()
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) || exceeded.Resource != resource || exceeded.TenantID != "acme" {
		t.Fatalf("err = %v, want a *quota.ExceededError for %s", err, resource)
	}
}

func wantUsage(t *testing.T, node *lifecycle.Node, resource quota.Resource, want int64) {
	t.Helper()
	got, err := node.Tenant.GetQuotaUsage(context.Background(), "acme", resource)
	if err != nil || got != want {
		t.Fatalf("%s usage = %d, %v, want %d", resource, got, err, want)
	}
}

// setUsage writes the stored counter, as a release that did not maintain it
// left it.
func setUsage(t *testing.T, node *lifecycle.Node, resource quota.Resource, value int64) {
	t.Helper()
	setter, ok := node.Tenant.(interface {
		SetQuotaUsage(context.Context, string, quota.Resource, int64) (*tenant.TenantInfo, error)
	})
	if !ok {
		t.Fatal("the tenant service cannot set usage")
	}
	if _, err := setter.SetQuotaUsage(context.Background(), "acme", resource, value); err != nil {
		t.Fatalf("SetQuotaUsage: %v", err)
	}
}

func TestDatabaseQuota_CreatePastTheLimitIsRefusedUntilADrop(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: new(int64(2))})
	mustCreateDB(t, ctx, node, "one")
	mustCreateDB(t, ctx, node, "two")
	wantExceeded(t, createDB(ctx, node, "three"), quota.ResourceDatabases)
	if _, err := node.Database.GetForTenant(ctx, "three"); err == nil {
		t.Fatal("the refused database exists")
	}
	wantUsage(t, node, quota.ResourceDatabases, 2)

	if err := node.Database.DropForTenant(ctx, "one"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	wantUsage(t, node, quota.ResourceDatabases, 1)
	if err := node.Database.DropForTenant(ctx, "one"); err == nil {
		t.Fatal("a second drop of one database passed")
	}
	wantUsage(t, node, quota.ResourceDatabases, 1)
	mustCreateDB(t, ctx, node, "three")
	wantExceeded(t, createDB(ctx, node, "four"), quota.ResourceDatabases)
}

func TestDatabaseQuota_ConcurrentCreatesTakeTheLastSlotOnce(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: new(int64(2))})
	mustCreateDB(t, ctx, node, "held")

	errs := make([]error, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			<-start
			errs[i] = createDB(ctx, node, fmt.Sprintf("racer%d", i))
		})
	}
	close(start)
	wg.Wait()

	if (errs[0] == nil) == (errs[1] == nil) {
		t.Fatalf("creates = %v, %v, want exactly one to pass", errs[0], errs[1])
	}
	wantExceeded(t, errors.Join(errs...), quota.ResourceDatabases)
	wantUsage(t, node, quota.ResourceDatabases, 2)
}

func TestDatabaseQuota_FailedCreateLeavesUsageUnchanged(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: new(int64(3))})
	mustCreateDB(t, ctx, node, "one")
	err := createDB(ctx, node, "one")
	if exceeded := (*quota.ExceededError)(nil); err == nil || errors.As(err, &exceeded) {
		t.Fatalf("create of an existing name = %v, want a refusal that is not the quota's", err)
	}
	wantUsage(t, node, quota.ResourceDatabases, 1)
}

// TestDatabaseQuota_DatabasesFromBeforeTheCounterCount: databases created by a
// release that never counted them hold their slots.
func TestDatabaseQuota_DatabasesFromBeforeTheCounterCount(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: new(int64(2))})
		mustCreateDB(t, ctx, node, "one")
		mustCreateDB(t, ctx, node, "two")
		setUsage(t, node, quota.ResourceDatabases, 0)
		wantExceeded(t, createDB(ctx, node, "three"), quota.ResourceDatabases)
		wantUsage(t, node, quota.ResourceDatabases, 2)
	})
	t.Run("drop", func(t *testing.T) {
		node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: new(int64(2))})
		mustCreateDB(t, ctx, node, "one")
		mustCreateDB(t, ctx, node, "two")
		setUsage(t, node, quota.ResourceDatabases, 0)
		if err := node.Database.DropForTenant(ctx, "one"); err != nil {
			t.Fatalf("drop: %v", err)
		}
		wantUsage(t, node, quota.ResourceDatabases, 1)
	})
}

// TestDatabaseQuota_AbsentZeroUnlimited: -1 is unlimited, 0 is none, and an
// absent limit is the default, which is unlimited on a node without a seal.
func TestDatabaseQuota_AbsentZeroUnlimited(t *testing.T) {
	for _, limit := range []*int64{new(int64(-1)), nil} {
		node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: limit})
		for i := range 6 {
			mustCreateDB(t, ctx, node, fmt.Sprintf("db%d", i))
		}
		wantUsage(t, node, quota.ResourceDatabases, 6)
	}
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxDatabases: new(int64(0))})
	wantExceeded(t, createDB(ctx, node, "db0"), quota.ResourceDatabases)
}

// placedHost is a local host that reports itself as the cluster's one node, so
// a raft database has somewhere to be placed.
type placedHost struct{ *backend.LocalBackend }

func (placedHost) NodeHostInfo(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	return &quicraft.NodeHostInfo{RaftAddress: "node1"}
}

func TestDedicatedWALQuota_LimitHoldsAndADropFreesTheSlot(t *testing.T) {
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	barrier, registry, credSvc := newTestBarrier(t)
	built, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:              placedHost{host},
		WatchHub:          hub,
		DataDir:           t.TempDir(),
		SealBarrier:       barrier,
		BarrierRegistry:   registry,
		CredentialCoreSvc: credSvc,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = built.Stop(context.Background()) })
	node, ctx := newQuotaTenantOn(t, built, &quota.Quotas{MaxDatabases: new(int64(-1)), MaxDedicatedWALGroups: new(int64(1))})
	if _, err := node.Tenant.UpdateEntitlements(context.Background(), "acme", &quota.Entitlements{
		AllowedIsolationModes: []string{quota.IsolationModeRaft},
		AllowDedicatedRaft:    true,
		AllowDedicatedWAL:     true,
	}); err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}
	create := func(name string) error {
		_, err := node.Database.CreateForTenant(ctx, database.DatabaseConfig{
			Name:         name,
			Backend:      database.BackendRaft,
			Raft:         &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal},
			DedicatedWAL: true,
		})
		return err
	}
	if err := create("one"); err != nil {
		t.Fatalf("first dedicated-WAL create: %v", err)
	}
	wantExceeded(t, create("two"), quota.ResourceDedicatedWALGroups)
	wantUsage(t, node, quota.ResourceDatabases, 1)
	wantUsage(t, node, quota.ResourceRaftGroups, 1)
	if err := node.Database.DropForTenant(ctx, "one"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	wantUsage(t, node, quota.ResourceDedicatedWALGroups, 0)
	if err := create("two"); err != nil {
		t.Fatalf("create after the drop: %v", err)
	}
}
