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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// floorSetter is the floor surface both tenant services implement.
type floorSetter interface {
	tenant.ClusterIsolationPolicyReader
	SetClusterIsolationPolicy(context.Context, tenant.ClusterIsolationPolicy) error
}

// requireFloorGated asserts that svc refuses a change of the floor with the
// first inactive feature of lifecycle.IsolationFloorFeatures and stores
// nothing.
func requireFloorGated(t *testing.T, svc tenant.TenantServicer) {
	t.Helper()
	floors, ok := svc.(floorSetter)
	if !ok {
		t.Fatalf("tenant service %T cannot set the cluster isolation floor", svc)
	}
	ctx := context.Background()
	err := floors.SetClusterIsolationPolicy(ctx, tenant.ClusterIsolationPolicyStrict)
	var notActive *feature.NotActiveError
	if !errors.As(err, &notActive) || notActive.Feature != lifecycle.IsolationFloorFeatures()[0] {
		t.Fatalf("SetClusterIsolationPolicy(strict) before activation = %v, want NotActiveError(%s)",
			err, lifecycle.IsolationFloorFeatures()[0])
	}
	if got, err := floors.ClusterIsolationPolicy(ctx); err != nil || got != tenant.ClusterIsolationPolicyOperatorAccess {
		t.Fatalf("floor after a gated refusal = (%q, %v), want the unset default operator-access", got, err)
	}
}

// Seal on: the barrier-backed tenant service takes its options from
// buildTenantServiceOpts, which wires the isolation-floor gate.
func TestBuildTenantServiceOpts_WiresTheIsolationFloorGate(t *testing.T) {
	host := unactivatedHost{LocalBackend: newLocalHost()}
	t.Cleanup(func() { _ = host.Close() })
	node, _ := buildRoutedIAMNodeOn(t, host)
	requireFloorGated(t, node.Tenant)
}

// Seal off: BuildServices wires the gate on the KV-backed tenant service it
// builds without options.
func TestBuildServices_KVTenantServiceWiresTheIsolationFloorGate(t *testing.T) {
	host := unactivatedHost{LocalBackend: newLocalHost()}
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:     host,
		WatchHub: hub,
		DataDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	requireFloorGated(t, node.Tenant)
}

// A standalone node, seal on, is its whole cluster: the floor tightens at
// once.
func TestBuildServices_StandaloneFloorIsNotGated(t *testing.T) {
	node, _ := buildRoutedIAMNode(t)
	floors, ok := node.Tenant.(floorSetter)
	if !ok {
		t.Fatalf("tenant service %T cannot set the cluster isolation floor", node.Tenant)
	}
	if err := floors.SetClusterIsolationPolicy(context.Background(), tenant.ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicy(strict) on a standalone node: %v", err)
	}
}
