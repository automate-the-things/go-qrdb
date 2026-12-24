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

package tenant

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// floorGate is a switchable isolation-floor activation check: closed, it
// refuses with the *feature.NotActiveError a server-built check returns for
// an inactive feature; it counts its calls.
type floorGate struct {
	open  atomic.Bool
	calls atomic.Int32
}

func (g *floorGate) check() error {
	g.calls.Add(1)
	if g.open.Load() {
		return nil
	}
	return &feature.NotActiveError{Feature: feature.Feature("guarded-writes")}
}

// newGatedTestService is newTestService with the isolation-floor gate wired
// through WithIsolationFloorGate, as the server's builder wires it.
func newGatedTestService(t *testing.T, required func() error) *TenantService {
	t.Helper()
	reg := newTestBarrierRegistry(t)
	svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger(),
		WithVolumeAllocator(volumeAllocatorFor(t, reg)), WithIsolationFloorGate(required))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc
}

func requireNotActive(t *testing.T, err error) {
	t.Helper()
	var notActive *feature.NotActiveError
	if !errors.As(err, &notActive) || notActive.Feature != "guarded-writes" {
		t.Fatalf("err = %v, want *feature.NotActiveError for guarded-writes", err)
	}
}

func requireFloor(t *testing.T, svc ClusterIsolationPolicyReader, want ClusterIsolationPolicy) {
	t.Helper()
	got, err := svc.ClusterIsolationPolicy(context.Background())
	if err != nil || got != want {
		t.Fatalf("stored floor = (%q, %v), want %q", got, err, want)
	}
}

func TestTenantService_SetClusterIsolationPolicy_GateClosed(t *testing.T) {
	ctx := context.Background()
	gate := &floorGate{}
	svc := newGatedTestService(t, gate.check)

	requireNotActive(t, svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict))
	requireFloor(t, svc, ClusterIsolationPolicyOperatorAccess)
	raw, err := getRawClusterIsolationPolicy(ctx, svc.store)
	if err != nil || raw != ClusterIsolationPolicyUnset {
		t.Fatalf("raw floor after a gated refusal = (%q, %v), want unset: the gate must write nothing", raw, err)
	}
}

func TestKVTenantService_SetClusterIsolationPolicy_GateClosed(t *testing.T) {
	ctx := context.Background()
	gate := &floorGate{}
	kv := &kvTenantService{store: newMemKVStore(), logger: slog.Default()}
	var wiring IsolationFloorWiring = kv
	wiring.SetIsolationFloorGate(gate.check)

	requireNotActive(t, kv.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict))
	requireFloor(t, kv, ClusterIsolationPolicyOperatorAccess)

	// operator-access → strict is the other real transition: still refused,
	// still unwritten.
	gate.open.Store(true)
	if err := kv.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyOperatorAccess); err != nil {
		t.Fatalf("Set(operator-access) with the gate open: %v", err)
	}
	gate.open.Store(false)
	requireNotActive(t, kv.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict))
	requireFloor(t, kv, ClusterIsolationPolicyOperatorAccess)
}

func TestTenantService_SetClusterIsolationPolicy_SameValueNeedsNoGate(t *testing.T) {
	ctx := context.Background()
	gate := &floorGate{}
	gate.open.Store(true)
	svc := newGatedTestService(t, gate.check)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("Set(strict) with the gate open: %v", err)
	}
	gate.open.Store(false)
	gate.calls.Store(0)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("re-Set(strict) with the gate closed = %v, want nil: the floor is already there", err)
	}
	if n := gate.calls.Load(); n != 0 {
		t.Fatalf("the gate was consulted %d times for a same-value set, want 0", n)
	}
	requireFloor(t, svc, ClusterIsolationPolicyStrict)
}

func TestTenantService_SetClusterIsolationPolicy_NilGateIsUngated(t *testing.T) {
	ctx := context.Background()
	svc := newGatedTestService(t, nil)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("Set(strict) with a nil gate: %v", err)
	}
	requireFloor(t, svc, ClusterIsolationPolicyStrict)
}

func TestTenantService_SetClusterIsolationPolicy_GateOpensThenTightens(t *testing.T) {
	ctx := context.Background()
	gate := &floorGate{}
	svc := newGatedTestService(t, gate.check)

	requireNotActive(t, svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyOperatorAccess))
	gate.open.Store(true)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyOperatorAccess); err != nil {
		t.Fatalf("Set(operator-access) once the gate opens: %v", err)
	}
	requireFloor(t, svc, ClusterIsolationPolicyOperatorAccess)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("Set(strict) once the gate opens: %v", err)
	}
	requireFloor(t, svc, ClusterIsolationPolicyStrict)
}

func TestTenantService_SetClusterIsolationPolicy_InvalidValueRefusedBeforeTheGate(t *testing.T) {
	gate := &floorGate{}
	svc := newGatedTestService(t, gate.check)
	err := svc.SetClusterIsolationPolicy(context.Background(), ClusterIsolationPolicy("bogus"))
	var invalid *InvalidIsolationPolicyError
	if !errors.As(err, &invalid) {
		t.Fatalf("Set(bogus) with the gate closed = %v, want *InvalidIsolationPolicyError", err)
	}
	if n := gate.calls.Load(); n != 0 {
		t.Fatalf("the gate was consulted %d times for an invalid value, want 0", n)
	}
}

func TestTenantService_SetClusterIsolationPolicy_LooseningRefusedBeforeTheGate(t *testing.T) {
	ctx := context.Background()
	gate := &floorGate{}
	gate.open.Store(true)
	svc := newGatedTestService(t, gate.check)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("Set(strict): %v", err)
	}
	gate.open.Store(false)
	gate.calls.Store(0)
	err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyOperatorAccess)
	var change *IsolationPolicyChangeError
	if !errors.As(err, &change) {
		t.Fatalf("Set(operator-access) after strict with the gate closed = %v, want *IsolationPolicyChangeError", err)
	}
	if n := gate.calls.Load(); n != 0 {
		t.Fatalf("the gate was consulted %d times for a loosening, want 0", n)
	}
	requireFloor(t, svc, ClusterIsolationPolicyStrict)
}
