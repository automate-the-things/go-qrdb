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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// notEntitled answers as the entitlement lookup does for a tenant whose
// record is gone: the defaults, no replicated trail.
type notEntitled struct{}

func (notEntitled) ReplicatedAuditEnabled(context.Context, string) (bool, error) {
	return false, nil
}

// indexWithoutReleaser is an identity index that cannot release claims.
type indexWithoutReleaser struct{ tenant.IdentityIndex }

func newKVTenantService(t *testing.T, store kvstore.KVStore) tenant.TenantServicer {
	t.Helper()
	svc, err := tenant.NewKVTenantService(store, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	return svc
}

func TestWireIdentityTeardown_NilResolverFailsTheBoot(t *testing.T) {
	svc := newKVTenantService(t, kvstore.NewMemoryKVStore())
	if err := wireIdentityTeardown(svc, nil, nil); err == nil {
		t.Fatalf("wiring with no resolver succeeded; want the index error")
	}
}

func TestWireIdentityTeardown_ServiceWithoutWiringIsNoop(t *testing.T) {
	if err := wireIdentityTeardown(struct{}{}, nil, nil); err != nil {
		t.Fatalf("wireIdentityTeardown on a service without wiring = %v", err)
	}
}

func TestWireIdentityTeardownIndex_NoReleaserFailsTheBoot(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := newKVTenantService(t, store)
	resolver, err := tenant.NewStoreResolver(store, nil, svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	wiring := svc.(tenant.IdentityTeardownWiring)
	for name, index := range map[string]tenant.IdentityIndex{
		"nil":         nil,
		"no releaser": indexWithoutReleaser{},
	} {
		if err := wireIdentityTeardownIndex(wiring, index, resolver, nil); !errors.Is(err, errNoIdentityReleaser) {
			t.Fatalf("%s index: %v, want errNoIdentityReleaser", name, err)
		}
	}
	if err := wireIdentityTeardownIndex(wiring, indexWithoutReleaser{}, nil, nil); !errors.Is(err, errNoIdentityReleaser) {
		t.Fatalf("no releaser, nil resolver: %v, want errNoIdentityReleaser", err)
	}
}

// The tenant_deleted event reaches the real opt-in sink on the platform
// trail: keyed on the deleted tenant, the entitlement lookup would answer
// with the defaults and the event would be dropped (go-qrdb#1783).
func TestWireIdentityTeardown_TenantDeletedReachesThePlatformTrail(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := newKVTenantService(t, store)
	resolver, err := tenant.NewStoreResolver(store, nil, svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	// The platform trail is a real trail that appends a keyed event once
	// (audit.OnceEmitter), as the node's ReplicatedLogger does: the
	// teardown refuses a trail that cannot, so a fake that only records
	// Emit would never see the event.
	inner := audit.NewRingBuffer(64)
	sink := service.NewOptInAuditLogger(inner, notEntitled{}, true)
	if err := wireIdentityTeardown(svc, resolver, sink); err != nil {
		t.Fatalf("wireIdentityTeardown: %v", err)
	}

	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "admin-7", TenantID: tenantid.System})
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	home, err := resolver.Resolve(ctx, "acme")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for _, key := range []string{tenant.UserRecordPrefix + "1", tenant.RoleRecordPrefix + "2", tenant.RoleRecordPrefix + "3"} {
		if err := home.Put(ctx, key, []byte(`{}`)); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
	}
	if err := svc.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}

	got := deletedEvents(inner)
	if len(got) != 1 {
		t.Fatalf("tenant_deleted events = %+v, want one", got)
	}
	ev := got[0]
	if id, _ := ev.Attributes["deletion_id"].(string); id == "" {
		t.Fatalf("event = %+v, want a deletion_id", ev)
	}
	// A stalled pass that delivers the same deletion again, through the
	// same opt-in sink, appends nothing: the sink hands the keyed event to
	// the trail's EmitOnce rather than to Emit.
	once, ok := any(sink).(audit.OnceEmitter)
	if !ok {
		t.Fatalf("%T is not an audit.OnceEmitter", sink)
	}
	if appended, err := once.EmitOnce(ctx, ev, "deletion_id"); err != nil || appended {
		t.Fatalf("replayed EmitOnce = (%v, %v), want (false, nil)", appended, err)
	}
	if again := deletedEvents(inner); len(again) != 1 {
		t.Fatalf("tenant_deleted events after a replay = %+v, want one", again)
	}
	if ev.TenantID != tenantid.System || ev.Resource != "tenant:acme" || ev.Actor != "admin-7" {
		t.Fatalf("event = %+v, want the platform trail, Resource tenant:acme, actor admin-7", ev)
	}
	want := map[string]any{"tenant_id": "acme", "actor_tenant": tenantid.System, "users_removed": 1, "roles_removed": 2}
	for k, v := range want {
		if ev.Attributes[k] != v {
			t.Fatalf("attribute %s = %v, want %v (%+v)", k, ev.Attributes[k], v, ev.Attributes)
		}
	}
}

// deletedEvents returns the tenant_deleted events trail holds.
func deletedEvents(trail *audit.RingBuffer) []audit.AuditEvent {
	var got []audit.AuditEvent
	for _, ev := range trail.Snapshot() {
		if ev.Action == tenant.AuditActionTenantDeleted {
			got = append(got, ev)
		}
	}
	return got
}
