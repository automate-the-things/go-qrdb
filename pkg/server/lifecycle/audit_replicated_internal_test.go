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

package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// fakeTenantServicer answers GetTenant from a fixed map; a zero value
// answers ErrTenantNotFound for everything, matching an unpopulated
// Node.Tenant's absence of metadata.
type fakeTenantServicer struct {
	tenant.TenantServicer
	tenants map[string]*tenant.TenantInfo
}

func (f *fakeTenantServicer) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, ok := f.tenants[tenantID]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

// TestNodeAuditIsolationLookup_NilTenantReportsNotFound asserts the lookup
// degrades to "no metadata" -- never a panic -- before Node.Tenant exists,
// which is the state BuildServices wires the replicated audit sink in.
func TestNodeAuditIsolationLookup_NilTenantReportsNotFound(t *testing.T) {
	n := &Node{}
	l := &nodeAuditIsolationLookup{node: n}
	_, err := l.GetTenant(context.Background(), "acme")
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("err = %v, want tenant.ErrTenantNotFound", err)
	}
}

// TestNodeAuditIsolationLookup_DelegatesOnceTenantIsSet asserts the lazy
// indirection actually reads n.Tenant's CURRENT value, not a value
// snapshotted at construction time -- the whole point of binding to n
// rather than to n.Tenant directly.
func TestNodeAuditIsolationLookup_DelegatesOnceTenantIsSet(t *testing.T) {
	n := &Node{}
	l := &nodeAuditIsolationLookup{node: n}

	n.Tenant = &fakeTenantServicer{tenants: map[string]*tenant.TenantInfo{
		"acme": {ID: "acme", IsolationType: tenant.IsolationPrefix},
	}}

	info, err := l.GetTenant(context.Background(), "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.ID != "acme" {
		t.Fatalf("info.ID = %q, want acme", info.ID)
	}
}

// fakeEntitledTenantServicer additionally satisfies service.AuditEntitlementLookup,
// the shape *tenant.TenantService has and other TenantServicer
// implementations may not.
type fakeEntitledTenantServicer struct {
	tenant.TenantServicer
	enabled map[string]bool
}

// GetTenant knows every tenant but "ghost", which has no metadata record.
func (f *fakeEntitledTenantServicer) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if tenantID == "ghost" {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: tenantID, IsolationType: tenant.IsolationPrefix}, nil
}

func (f *fakeEntitledTenantServicer) ReplicatedAuditEnabled(_ context.Context, tenantID string) (bool, error) {
	return f.enabled[tenantID], nil
}

// TestNodeAuditEntitlementLookup_NilTenantIsNotEntitled asserts the
// entitlement lookup degrades to "not entitled" -- the secure default --
// before Node.Tenant exists.
func TestNodeAuditEntitlementLookup_NilTenantIsNotEntitled(t *testing.T) {
	n := &Node{}
	l := &nodeAuditEntitlementLookup{node: n}
	on, err := l.ReplicatedAuditEnabled(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if on {
		t.Fatal("want false with no Tenant servicer wired")
	}
}

// TestNodeAuditEntitlementLookup_TenantServicerWithoutTheMethodIsNotEntitled
// asserts a TenantServicer implementation that does not expose
// ReplicatedAuditEnabled (e.g. the KV-routed service some compositions use)
// degrades to "not entitled" rather than a type-assertion panic.
func TestNodeAuditEntitlementLookup_TenantServicerWithoutTheMethodIsNotEntitled(t *testing.T) {
	n := &Node{Tenant: &fakeTenantServicer{}}
	l := &nodeAuditEntitlementLookup{node: n}
	on, err := l.ReplicatedAuditEnabled(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if on {
		t.Fatal("want false when the servicer does not implement AuditEntitlementLookup")
	}
}

// TestNodeAuditEntitlementLookup_DelegatesWhenSupported asserts the lookup
// delegates to a TenantServicer that DOES implement ReplicatedAuditEnabled.
func TestNodeAuditEntitlementLookup_DelegatesWhenSupported(t *testing.T) {
	n := &Node{Tenant: &fakeEntitledTenantServicer{enabled: map[string]bool{"acme": true}}}
	l := &nodeAuditEntitlementLookup{node: n}
	on, err := l.ReplicatedAuditEnabled(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if !on {
		t.Fatal("want true: the wired servicer reports acme entitled")
	}
}

// TestNodeAuditEntitlementLookup_UnregisteredTenantIsNotEntitled: the
// operator defaults entitle a tenant that does not exist yet, but it has no
// home to hold a chain, so its events stay in the node-local trail instead of
// being refused by the resolver.
func TestNodeAuditEntitlementLookup_UnregisteredTenantIsNotEntitled(t *testing.T) {
	n := &Node{Tenant: &fakeEntitledTenantServicer{enabled: map[string]bool{"ghost": true}}}
	l := &nodeAuditEntitlementLookup{node: n}
	on, err := l.ReplicatedAuditEnabled(context.Background(), "ghost")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if on {
		t.Fatal("want false for a tenant with no metadata record")
	}
}

// TestNodeAuditHomeLookup_NilTenantIsAPrefixTenant: on a node with no tenant
// service the audit resolver, which refuses an unknown tenant, still serves
// every tenant from the node's own store.
func TestNodeAuditHomeLookup_NilTenantIsAPrefixTenant(t *testing.T) {
	n := &Node{}
	l := &nodeAuditHomeLookup{nodeAuditIsolationLookup{node: n}}
	info, err := l.GetTenant(context.Background(), "acme")
	if err != nil || info.ID != "acme" || info.EffectiveIsolationType() != tenant.IsolationPrefix {
		t.Fatalf("no tenant service: GetTenant = %+v, %v; want acme as a prefix tenant", info, err)
	}
	n.Tenant = &fakeTenantServicer{}
	if _, err := l.GetTenant(context.Background(), "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("with a tenant service: err = %v, want tenant.ErrTenantNotFound", err)
	}
}

// homeAuditLogger returns the replicated audit logger of a standalone node
// whose isolated tenants ids have their homes in f, and the group source it
// resolves them through.
func homeAuditLogger(t *testing.T, f *homeFixture, ids ...string) (*service.ReplicatedLogger, *auditGroups) {
	t.Helper()
	mvcc, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCLogs(vlog.NewChain()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(mvcc)
	t.Cleanup(func() { _ = host.Close() })
	infos := map[string]*tenant.TenantInfo{}
	for _, id := range ids {
		infos[id] = &tenant.TenantInfo{ID: id, IsolationType: tenant.IsolationBarrier}
	}
	groups := &auditGroups{groups: &logGroups{host: host}}
	groups.groups.attachLocal(f.reg, nil, f.homes)
	return service.NewReplicatedLogger(service.NewSystemShardAuditResolver(host, 0, &fakeTenantServicer{tenants: infos}, groups)), groups
}

// wantChain checks that id's chain verifies from its genesis and holds
// records events.
func wantChain(t *testing.T, l *service.ReplicatedLogger, id string, records int64) {
	t.Helper()
	report, err := l.VerifyTenantChain(context.Background(), id)
	if err != nil {
		t.Fatalf("VerifyTenantChain(%s): %v", id, err)
	}
	if report.Records != records || (records > 0 && (!report.Verified || !report.Genesis)) {
		t.Fatalf("VerifyTenantChain(%s) = %+v, want %d records verified from genesis", id, report, records)
	}
}

// TestAuditHome_ChainContinuesAcrossAnIdleClose: the pool closes an idle
// tenant's home to open another's, and each tenant's chain goes on from its
// head when its home opens again.
func TestAuditHome_ChainContinuesAcrossAnIdleClose(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.homes.pool.limit = 1
	f.addTenant(t, "acme")
	f.addTenant(t, "globex")
	l, _ := homeAuditLogger(t, f, "acme", "globex")
	for _, action := range []string{"one", "two", "three"} {
		for _, id := range []string{"acme", "globex"} {
			if err := l.Emit(context.Background(), audit.AuditEvent{TenantID: id, Action: action}); err != nil {
				t.Fatalf("Emit(%s, %s): %v", id, action, err)
			}
		}
		if f.homeIsOpen("acme") {
			t.Fatal("acme's home is still open, so the chain crossed no close")
		}
	}
	wantChain(t, l, "acme", 3)
	wantChain(t, l, "globex", 3)
	wantChain(t, l, tenantid.System, 0)
}

// TestAuditHome_FullPoolRefusesTheEvent: while every open home is in use, an
// event of a tenant whose home is closed is refused as unavailable. The
// tenant is not sealed, so the event is not recorded on the system chain.
func TestAuditHome_FullPoolRefusesTheEvent(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.homes.pool.limit = 1
	busy := f.addTenant(t, "busy")
	f.addTenant(t, "acme")
	l, _ := homeAuditLogger(t, f, "acme")
	ev := audit.AuditEvent{TenantID: "acme", Action: "secret.read"}
	_, release, err := f.homes.OpenHome(context.Background(), busy)
	if err != nil {
		t.Fatalf("OpenHome(busy): %v", err)
	}
	err = l.Emit(context.Background(), ev)
	release()
	if !errors.Is(err, homecoord.ErrHomeUnavailable) || errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Emit over the limit = %v, want homecoord.ErrHomeUnavailable and not tenant.ErrTenantSealed", err)
	}
	wantChain(t, l, tenantid.System, 0)
	if err := l.Emit(context.Background(), ev); err != nil {
		t.Fatalf("Emit once a home is idle: %v", err)
	}
	wantChain(t, l, "acme", 1)
}

// TestAuditHome_EveryOperationReachesTheHome: each read and write of the
// audit host is served by the tenant's home, and each is refused with
// tenant.ErrTenantSealed once the barrier seals, also through a host resolved
// before the seal.
func TestAuditHome_EveryOperationReachesTheHome(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	f.addTenant(t, "acme")
	_, groups := homeAuditLogger(t, f, "acme")
	host, shardID, err := groups.TenantHomeGroup(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantHomeGroup: %v", err)
	}
	cmd, err := protocol.EncodeAuditAppend("acme", audit.AuditEvent{TenantID: "acme", Action: "secret.read", Timestamp: time.Now().UTC()})
	if err != nil {
		t.Fatalf("EncodeAuditAppend: %v", err)
	}
	query := audit.VerifyRequest{TenantID: "acme"}
	writes := map[string]func() error{
		"SyncPropose": func() error { _, err := host.SyncPropose(ctx, shardID, cmd); return err },
		"ProposeWithMode": func() error {
			_, err := host.ProposeWithMode(ctx, shardID, cmd, writemode.Sync)
			return err
		},
	}
	reads := map[string]func() (any, error){
		"SyncRead":  func() (any, error) { return host.SyncRead(ctx, shardID, query) },
		"StaleRead": func() (any, error) { return host.StaleRead(ctx, shardID, query) },
		"ReadWithConsistency": func() (any, error) {
			return host.ReadWithConsistency(ctx, shardID, query, consistency.ReadOptions{})
		},
		"FollowerRead": func() (any, error) { return host.FollowerRead(ctx, shardID, query) },
	}
	for name, write := range writes {
		if err := write(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for name, read := range reads {
		got, err := read()
		report, ok := got.(*audit.ChainContinuityReport)
		if err != nil || !ok || !report.Verified || report.Records != int64(len(writes)) {
			t.Fatalf("%s = %+v, %v; want the %d events verified", name, got, err, len(writes))
		}
	}
	// The home belongs to its opener: closing the host leaves it open.
	if err := host.Close(); err != nil || !f.homeIsOpen("acme") {
		t.Fatalf("Close = %v with the home open = %t, want the home left open", err, f.homeIsOpen("acme"))
	}

	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	for name, write := range writes {
		if err := write(); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Errorf("%s while sealed = %v, want tenant.ErrTenantSealed", name, err)
		}
	}
	for name, read := range reads {
		if _, err := read(); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Errorf("%s while sealed = %v, want tenant.ErrTenantSealed", name, err)
		}
	}
	if _, _, err := groups.TenantHomeGroup(ctx, "acme"); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Errorf("TenantHomeGroup while sealed = %v, want tenant.ErrTenantSealed", err)
	}
}

// TestAuditHome_ClosingHomeIsSealed: a seal closes the home before the
// barrier reports sealed, so a tenant whose home is closing answers as a
// sealed one; and an append that waits for the pool to close the home ends
// with its caller's context.
func TestAuditHome_ClosingHomeIsSealed(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.addTenant(t, "acme")
	_, groups := homeAuditLogger(t, f, "acme")
	host, shardID, err := groups.TenantHomeGroup(context.Background(), "acme")
	if err != nil {
		t.Fatalf("TenantHomeGroup: %v", err)
	}
	h := openHome(t, f.homes, f.barrier(t, "acme"))
	read := func(ctx context.Context) error {
		_, err := host.SyncRead(ctx, shardID, audit.VerifyRequest{TenantID: "acme"})
		return err
	}

	f.homes.mu.Lock()
	f.homes.detachLocked(h)
	f.homes.mu.Unlock()
	var unavailable *tenant.TenantHomeUnavailableError
	if err := read(context.Background()); !errors.As(err, &unavailable) || unavailable.TenantID != "acme" || !errors.Is(err, tenant.ErrTenantSealed) {
		t.Errorf("read of a closing home = %v, want *tenant.TenantHomeUnavailableError for acme", err)
	}

	f.homes.mu.Lock()
	h.gone = make(chan struct{})
	f.homes.mu.Unlock()
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := read(ended); !errors.Is(err, context.Canceled) || errors.Is(err, tenant.ErrTenantSealed) {
		t.Errorf("read waiting for an idle close = %v, want context.Canceled and not tenant.ErrTenantSealed", err)
	}
	if err := f.homes.closeDetached(h, nil); err != nil {
		t.Fatalf("closeDetached: %v", err)
	}
	if err := read(context.Background()); err != nil {
		t.Errorf("read once the home is closed = %v, want it opened again", err)
	}
}
