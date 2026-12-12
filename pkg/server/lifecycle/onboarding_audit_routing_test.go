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

package lifecycle_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const (
	onbStrictTenant  = "onb-strict"
	onbInheritTenant = "onb-inherit"
	onbAdminUsername = "alice-admin"
)

// buildOnboardingAuditNode builds a standalone node with a real node-local
// audit trail (a chain file) and no replicated-audit entitlement, and creates
// one strict and one inherit raft tenant with unsealed homes.
func buildOnboardingAuditNode(t *testing.T) (*lifecycle.Node, audit.AuditLogger) {
	t.Helper()
	node, local, _ := buildOnboardingAuditNodeWithRegistry(t)
	return node, local
}

// buildOnboardingAuditNodeWithRegistry is buildOnboardingAuditNode that also
// returns the node's tenant barrier registry, for a test that initializes a
// sealed tenant's barrier itself.
func buildOnboardingAuditNodeWithRegistry(t *testing.T) (*lifecycle.Node, audit.AuditLogger, *seal.BarrierRegistry) {
	t.Helper()
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	barrier, _, credSvc := newTestBarrier(t)
	registry := newPooledRegistry(t, barrier)
	local, err := audit.NewFileLogger(filepath.Join(t.TempDir(), "audit.log"))
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = local.Close() })

	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		// Strict tenants need authentication enabled on the node.
		AuthEnabled:        true,
		Host:               host,
		WatchHub:           hub,
		DataDir:            t.TempDir(),
		SealBarrier:        barrier,
		BarrierRegistry:    registry,
		CredentialCoreSvc:  credSvc,
		AuditLogger:        local,
		ClusterTrustDomain: "cluster.example.com",
		DefaultTenantEntitlements: &quota.Entitlements{
			AllowedIsolationModes: []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
			AllowDedicatedRaft:    true,
			AllowedVolumePools:    []string{"default"},
		},
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	// The standalone home source: each isolated tenant's home store is its
	// own barrier's backend.
	if !lifecycle.AttachLocalTenantHomes(node, registry, nil) {
		t.Fatal("AttachLocalTenantHomes = false")
	}

	ctx := context.Background()
	for id, opts := range map[string][]tenant.CreateTenantOption{
		onbStrictTenant:  {tenant.WithIsolationPolicy(tenant.TenantIsolationPolicyStrict)},
		onbInheritTenant: nil,
	} {
		if _, err := node.Tenant.CreateTenant(ctx, id, id, tenant.IsolationRaft, append(opts, tenanttest.FirstAdmin())...); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
		if err := registry.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant(%s): %v", id, err)
		}
	}
	return node, local, registry
}

// onboardEvent is the identifying tenant onboarding event: it names the
// tenant's first admin.
func onboardEvent(tenantID, requestID string) audit.AuditEvent {
	return audit.AuditEvent{
		Timestamp:  time.Now().UTC(),
		Actor:      "system",
		TenantID:   tenantID,
		Resource:   "tenant:" + tenantID,
		Action:     "tenant.onboard",
		Outcome:    audit.OutcomeSuccess,
		RequestID:  requestID,
		Attributes: map[string]any{"admin_username": onbAdminUsername},
	}
}

func countEvents(t *testing.T, l audit.AuditLogger, tenantID string) int {
	t.Helper()
	page, err := l.Query(context.Background(), audit.Filter{TenantID: tenantID})
	if err != nil {
		t.Fatalf("Query(%s): %v", tenantID, err)
	}
	if page == nil {
		return 0
	}
	return len(page.Events)
}

// strictOnboardingWiring builds the node and returns the onboarding wiring
// with an identifying strict-tenant event.
func strictOnboardingWiring(t *testing.T) (*lifecycle.Node, audit.AuditLogger, audit.AuditEvent,
	tenantadmin.AuditStore, audit.AuditLogger, audit.AuditLogger, audit.AuditLogger) {
	t.Helper()
	node, local := buildOnboardingAuditNode(t)
	pending, sink, tenantTrail, localTrail := node.OnboardingAuditForTest()
	if pending == nil || sink == nil || tenantTrail == nil || localTrail == nil {
		t.Fatalf("onboarding audit not wired: pending=%v sink=%v tenant=%v local=%v",
			pending != nil, sink != nil, tenantTrail != nil, localTrail != nil)
	}
	return node, local, onboardEvent(onbStrictTenant, "req-strict"), pending, sink, tenantTrail, localTrail
}

// TestOnboardingAudit_StrictPendingRecordInHome proves a strict tenant's
// pending onboarding record (it names the admin) is written under the
// tenant's own home store, never platform storage (#1576 round 20 P0
// lifecycle.go:2346).
func TestOnboardingAudit_StrictPendingRecordInHome(t *testing.T) {
	node, _, ev, pending, _, _, _ := strictOnboardingWiring(t)
	ctx := context.Background()
	record, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := pending.Create(ctx, onbStrictTenant, record); err != nil {
		t.Fatalf("pending Create: %v", err)
	}
	platform := tenantadmin.NewAuditKVStore(lifecycle.NewKVStoreAdapter(node.KV))
	if got, err := platform.Get(ctx, onbStrictTenant); err != nil || got != nil {
		t.Fatalf("platform storage holds the strict tenant's onboarding record (%q, err=%v)", got, err)
	}
	home, err := node.StoreResolver.Resolve(ctx, onbStrictTenant)
	if err != nil {
		t.Fatalf("Resolve home: %v", err)
	}
	if got, err := tenantadmin.NewAuditKVStore(home).Get(ctx, onbStrictTenant); err != nil || got == nil {
		t.Fatalf("home store lacks the onboarding record (err=%v)", err)
	}
}

// TestOnboardingAudit_StrictEventNotOnNodeLocalTrail proves neither the
// onboarding service's audit sink nor its local trail writes a strict
// tenant's onboarding event to the node-local trail (#1576 round 20 P0
// lifecycle.go:2346).
func TestOnboardingAudit_StrictEventNotOnNodeLocalTrail(t *testing.T) {
	_, local, ev, _, sink, _, localTrail := strictOnboardingWiring(t)
	ctx := context.Background()
	if err := localTrail.Emit(ctx, ev); err != nil {
		t.Fatalf("local Emit: %v", err)
	}
	// The sink routes the strict tenant to the tenant's own trail, which on
	// this standalone node refuses the write explicitly; either way it must
	// not reach the node-local trail.
	_ = sink.Emit(ctx, ev)
	if n := countEvents(t, local, onbStrictTenant); n != 0 {
		t.Fatalf("node-local trail holds %d strict-tenant onboarding events", n)
	}
}

// TestOnboardingAudit_StrictEventKeptWithoutReplicatedAudit proves a strict
// tenant's onboarding event is never silently dropped when replicated audit
// is not enabled (#1576 round 20 P1 lifecycle.go:2363): the onboarding trail
// sends it to the tenant's own trail, which either holds it or refuses it
// explicitly. A refusal keeps the pending record (in the tenant's home) for a
// retry. Before the fix the opt-in gate answered nil and wrote nothing.
func TestOnboardingAudit_StrictEventKeptWithoutReplicatedAudit(t *testing.T) {
	node, _, ev, _, _, tenantTrail, _ := strictOnboardingWiring(t)
	ctx := context.Background()
	err := tenantTrail.Emit(ctx, ev)
	if err != nil {
		// A standalone node has no home group for a dedicated tenant's
		// replicated trail: the tenant trail's own refusal.
		var refused *service.DedicatedTenantAuditNotSupportedError
		if !errors.As(err, &refused) || refused.TenantID != onbStrictTenant {
			t.Fatalf("onboarding trail Emit = %v, want the tenant trail's answer for %s", err, onbStrictTenant)
		}
		return
	}
	page, qerr := node.TenantTrail.Query(ctx, audit.Filter{TenantID: onbStrictTenant})
	if qerr != nil || page == nil || len(page.Events) != 1 {
		t.Fatalf("strict tenant's onboarding event dropped: Emit answered nil but the tenant trail does not hold it (query err=%v)", qerr)
	}
}

// TestOnboardingAudit_InheritTenantUnchanged pins the non-strict path: the
// pending record stays on platform storage and the node-local trail records
// the event.
func TestOnboardingAudit_InheritTenantUnchanged(t *testing.T) {
	node, local := buildOnboardingAuditNode(t)
	ctx := context.Background()
	pending, _, _, localTrail := node.OnboardingAuditForTest()

	ev := onboardEvent(onbInheritTenant, "req-inherit")
	record, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := pending.Create(ctx, onbInheritTenant, record); err != nil {
		t.Fatalf("pending Create: %v", err)
	}
	platform := tenantadmin.NewAuditKVStore(lifecycle.NewKVStoreAdapter(node.KV))
	if got, err := platform.Get(ctx, onbInheritTenant); err != nil || got == nil {
		t.Fatalf("platform store lacks the inherit tenant's record (err=%v)", err)
	}
	if err := localTrail.Emit(ctx, ev); err != nil {
		t.Fatalf("local Emit: %v", err)
	}
	if n := countEvents(t, local, onbInheritTenant); n != 1 {
		t.Fatalf("node-local trail holds %d inherit-tenant events, want 1", n)
	}
}
