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

package tenant

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// While the composer's per-node-barrier-keys check refuses, an isolated
// tenant is refused before anything is written -- a node that predates the
// feature would neither honour the tenant's init statement nor initialise its
// own barrier key from it. A shared tenant needs no per-node key and is not
// gated. Activation lifts the refusal; it is a toggle here, the node
// composition answering it from its featuregate.Gate.
func TestTenantService_CreateTenant_IsolatedBeforePerNodeBarrierKeysActivation(t *testing.T) {
	ctx := context.Background()
	var active atomic.Bool
	required := func() error {
		if active.Load() {
			return nil
		}
		return notActivePerNodeBarrierKeys()
	}
	svc, _ := newRaftService(t, WithPerNodeBarrierKeysGate(required))

	for _, isolation := range []IsolationType{IsolationBarrier, IsolationVolume, IsolationRaft} {
		_, err := svc.CreateTenant(ctx, "acme", "Acme", isolation, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin())
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.PerNodeBarrierKeys {
			t.Fatalf("CreateTenant(%s) before activation = %v, want NotActiveError(%s)", isolation, err, featuregate.PerNodeBarrierKeys)
		}
		if _, gerr := svc.GetTenant(ctx, "acme"); gerr == nil {
			t.Fatalf("a refused %s create left a record behind", isolation)
		}
	}
	if _, err := svc.CreateTenant(ctx, "shared", "Shared", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(prefix) before activation: %v", err)
	}

	active.Store(true)
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationRaft, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(raft) after activation: %v", err)
	}
}

// A prefix tenant cannot be changed into an isolated one before activation
// either: the change is the same new barrier a create would make.
func TestTenantService_UpdateTenant_ToIsolatedBeforePerNodeBarrierKeysActivation(t *testing.T) {
	ctx := context.Background()
	svc, _ := newRaftService(t, WithPerNodeBarrierKeysGate(notActivePerNodeBarrierKeys))
	if _, err := svc.CreateTenant(ctx, "shared", "Shared", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(prefix): %v", err)
	}
	var notActive *feature.NotActiveError
	if _, err := svc.UpdateTenant(ctx, "shared", TenantPatch{IsolationType: IsolationRaft}); !errors.As(err, &notActive) || notActive.Feature != featuregate.PerNodeBarrierKeys {
		t.Fatalf("UpdateTenant(prefix -> raft) before activation = %v, want NotActiveError(%s)", err, featuregate.PerNodeBarrierKeys)
	}
	if _, err := svc.UpdateTenant(ctx, "shared", TenantPatch{Name: "Renamed", IsolationType: IsolationPrefix}); err != nil {
		t.Fatalf("UpdateTenant keeping prefix isolation: %v", err)
	}
}

func TestWithPerNodeBarrierKeysGate_NilGatesNothing(t *testing.T) {
	ctx := context.Background()
	svc, _ := newRaftService(t, WithPerNodeBarrierKeysGate(nil))
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationRaft, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(raft) on a node that gates nothing: %v", err)
	}
}

// notActivePerNodeBarrierKeys is the refusal the composer's check returns
// before activation (pkg/server/lifecycle featureRequired).
func notActivePerNodeBarrierKeys() error {
	return &feature.NotActiveError{Feature: featuregate.PerNodeBarrierKeys}
}
