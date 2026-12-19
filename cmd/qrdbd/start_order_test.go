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

package main

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// floorTenant is the part of the real tenant service the start order uses.
type floorTenant interface {
	tenant.TenantServicer
	tenant.ClusterIsolationPolicyReader
	SetClusterIsolationPolicy(ctx context.Context, next tenant.ClusterIsolationPolicy) error
}

// recordingTenant is the real KV tenant service, recording each floor write
// and whether the gate had activated the isolation-floor features at it.
type recordingTenant struct {
	floorTenant
	gate *featuregate.Gate

	mu   sync.Mutex
	sets []floorSet
}

type floorSet struct {
	to        tenant.ClusterIsolationPolicy
	activated bool
}

func newRecordingTenant(t *testing.T, gate *featuregate.Gate) *recordingTenant {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstoretest.NewGuardedMemoryStore(), slog.Default())
	require.NoError(t, err)
	ft, ok := svc.(floorTenant)
	require.True(t, ok, "the KV tenant service sets the cluster floor")
	return &recordingTenant{floorTenant: ft, gate: gate}
}

func (r *recordingTenant) SetClusterIsolationPolicy(ctx context.Context, next tenant.ClusterIsolationPolicy) error {
	activated := r.gate != nil
	for _, f := range lifecycle.IsolationFloorFeatures() {
		activated = activated && r.gate.Activated(f)
	}
	r.mu.Lock()
	r.sets = append(r.sets, floorSet{to: next, activated: activated})
	r.mu.Unlock()
	return r.floorTenant.SetClusterIsolationPolicy(ctx, next)
}

func (r *recordingTenant) recorded() []floorSet {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]floorSet(nil), r.sets...)
}

func (r *recordingTenant) floor(t *testing.T) tenant.ClusterIsolationPolicy {
	t.Helper()
	got, err := r.ClusterIsolationPolicy(context.Background())
	require.NoError(t, err)
	return got
}

// refreshingGate is a real gate that re-reads activations every 10ms.
func refreshingGate(t *testing.T) *featuregate.Gate {
	t.Helper()
	g, err := featuregate.New(featuregate.Config{
		Self:            featuregate.Self{ReplicaID: 1},
		SystemShardID:   shard.ShardKV,
		Members:         soloMembers{},
		RefreshInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// runOrder runs o under a 30s test bound and returns its duration and error.
func runOrder(t *testing.T, o preBootOrder) (time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	start := time.Now()
	err := o.run(ctx)
	return time.Since(start), err
}

func TestPreBootOrder_WaitsForActivationThenSetsTheFloor(t *testing.T) {
	g := refreshingGate(t)
	rec := newRecordingTenant(t, g)

	started := make(chan error, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		_, _, err := startFeatureGate(context.Background(), g, gateServices(map[string][]byte{}), nil, nil)
		started <- err
	}()

	_, err := runOrder(t, preBootOrder{gate: g, advertising: true, tenant: rec, configuredFloor: "strict", wait: 10 * time.Second})
	require.NoError(t, err)
	select {
	case err := <-started:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the feature gate did not start")
	}

	require.Equal(t, tenant.ClusterIsolationPolicyStrict, rec.floor(t))
	sets := rec.recorded()
	require.NotEmpty(t, sets)
	require.True(t, sets[0].activated, "the floor was written before the features activated")
}

func TestPreBootOrder_NoGateSetsTheFloorAtOnce(t *testing.T) {
	rec := newRecordingTenant(t, nil)

	took, err := runOrder(t, preBootOrder{tenant: rec, configuredFloor: "strict", wait: 10 * time.Second})
	require.NoError(t, err)
	require.Less(t, took, 5*time.Second)
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, rec.floor(t))
	require.Len(t, rec.recorded(), 1)
}

func TestPreBootOrder_FloorAlreadyAtTheWantedValueDoesNotWait(t *testing.T) {
	g := refreshingGate(t) // never started: a wait would run the full bound
	rec := newRecordingTenant(t, g)
	require.NoError(t, rec.floorTenant.SetClusterIsolationPolicy(context.Background(), tenant.ClusterIsolationPolicyStrict))

	took, err := runOrder(t, preBootOrder{gate: g, advertising: true, tenant: rec, fips: true, wait: 10 * time.Second})
	require.NoError(t, err)
	require.Less(t, took, 5*time.Second, "the start waited for a floor already in place")
	require.Empty(t, rec.recorded())
}

func TestPreBootOrder_NothingWantedDoesNothing(t *testing.T) {
	g := refreshingGate(t)
	rec := newRecordingTenant(t, g)
	before := rec.floor(t)

	took, err := runOrder(t, preBootOrder{gate: g, advertising: true, tenant: rec, wait: 10 * time.Second})
	require.NoError(t, err)
	require.Less(t, took, 5*time.Second)
	require.Empty(t, rec.recorded())
	require.Equal(t, before, rec.floor(t))

	// No tenant service is nothing to do either.
	_, err = runOrder(t, preBootOrder{gate: g, advertising: true, fips: true, wait: 10 * time.Second})
	require.NoError(t, err)
}

func TestPreBootOrder_FIPSActivationTimeoutIsUnconfirmed(t *testing.T) {
	g := refreshingGate(t) // never started: the features never activate
	rec := newRecordingTenant(t, g)

	took, err := runOrder(t, preBootOrder{gate: g, advertising: true, tenant: rec, fips: true, wait: 200 * time.Millisecond})
	require.Less(t, took, 5*time.Second, "the wait was not bounded")

	var unconfirmed *lifecycle.IsolationFloorUnconfirmedError
	require.ErrorAs(t, err, &unconfirmed)
	require.Equal(t, "strict", unconfirmed.Want)
	var notActivated *featuregate.NotActivatedError
	require.ErrorAs(t, err, &notActivated)
	require.Contains(t, notActivated.Missing, featuregate.GuardedWrites)
	require.Empty(t, rec.recorded(), "the floor was written before the features activated")
	require.NotEqual(t, tenant.ClusterIsolationPolicyStrict, rec.floor(t))
}

func TestPreBootOrder_FIPSOverridesOperatorAccess(t *testing.T) {
	logs := captureDefaultLog(t)
	rec := newRecordingTenant(t, nil)

	_, err := runOrder(t, preBootOrder{tenant: rec, fips: true, configuredFloor: "operator-access", wait: 10 * time.Second})
	require.NoError(t, err)
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, rec.floor(t))
	for _, s := range rec.recorded() {
		require.Equal(t, tenant.ClusterIsolationPolicyStrict, s.to, "a FIPS node wrote a floor other than strict")
	}
	require.True(t, strings.Contains(logs.String(), "overridden"), "the override was not logged: %s", logs.String())
}

func TestPreBootOrder_NonFIPSActivationTimeoutContinues(t *testing.T) {
	g := refreshingGate(t) // never started within the wait
	rec := newRecordingTenant(t, g)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := time.Now()
	err := preBootOrder{gate: g, advertising: true, tenant: rec, configuredFloor: "strict", wait: 200 * time.Millisecond}.run(ctx)
	require.NoError(t, err, "a node outside FIPS starts without the floor confirmed")
	require.Less(t, time.Since(start), 5*time.Second, "the wait was not bounded")

	require.Eventually(t, func() bool {
		return rec.floor(t) == tenant.ClusterIsolationPolicyStrict
	}, 10*time.Second, 10*time.Millisecond, "the floor write did not go on after the start")
}

func TestPreBootOrder_NodeThatDoesNotAdvertiseSkipsTheWait(t *testing.T) {
	g := refreshingGate(t) // never started: a wait would run the full bound
	rec := newRecordingTenant(t, g)

	took, err := runOrder(t, preBootOrder{gate: g, advertising: false, tenant: rec, fips: true, wait: 10 * time.Second})
	require.NoError(t, err)
	require.Less(t, took, 5*time.Second, "a node that does not advertise waited for activation")
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, rec.floor(t))
}

func TestPreBootOrder_UnsupportedFeatureAbortsStart(t *testing.T) {
	g := refreshingGate(t)
	svc := gateServices(map[string][]byte{})
	closer, advertising, err := startFeatureGate(context.Background(), g, svc, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = closer.Close() })
	require.True(t, advertising)
	// Another member activates a feature this binary lacks; the gate's
	// refresh finds it and refuses.
	require.NoError(t, svc.KV.Put(context.Background(), featuregate.ActivationPrefix+"future-opcode", []byte(`{}`)))
	require.Eventually(t, func() bool { return g.Refusal() != nil }, 10*time.Second, 10*time.Millisecond)

	rec := newRecordingTenant(t, g)
	took, err := runOrder(t, preBootOrder{gate: g, advertising: true, tenant: rec, configuredFloor: "strict", wait: 10 * time.Second})
	require.Less(t, took, 5*time.Second)
	var unsupported *featuregate.UnsupportedFeatureError
	require.ErrorAs(t, err, &unsupported)
	require.Empty(t, rec.recorded())
}

// gateHost is a clustered host whose feature gate is a real featuregate.Gate:
// not the standalone *backend.LocalBackend, so the services built on it gate
// the isolation floor on the cluster's activations.
type gateHost struct {
	*backend.LocalBackend
	gate *featuregate.Gate
}

func (h gateHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	return h.gate.Enabled(shardID, f)
}

// outcomeTenant records each floor write's result and whether the
// isolation-floor features were active at it.
type outcomeTenant struct {
	floorTenant
	gate *featuregate.Gate

	mu       sync.Mutex
	outcomes []floorOutcome
}

type floorOutcome struct {
	activated bool
	err       error
}

func (o *outcomeTenant) SetClusterIsolationPolicy(ctx context.Context, next tenant.ClusterIsolationPolicy) error {
	activated := true
	for _, f := range lifecycle.IsolationFloorFeatures() {
		activated = activated && o.gate.Activated(f)
	}
	err := o.floorTenant.SetClusterIsolationPolicy(ctx, next)
	o.mu.Lock()
	o.outcomes = append(o.outcomes, floorOutcome{activated: activated, err: err})
	o.mu.Unlock()
	return err
}

func (o *outcomeTenant) recorded() []floorOutcome {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]floorOutcome(nil), o.outcomes...)
}

// The tenant service lifecycle.BuildServices builds on a clustered host
// carries the real isolation-floor gate: the FIPS floor write is refused
// with *feature.NotActiveError while guarded-writes is inactive, retried, and
// lands once the gate, started late, activates it. The node does not
// advertise, so the start order does not wait on the gate first: the
// setter's own gate is what holds the write.
func TestPreBootOrder_FIPSFloorRefusedUntilActivation(t *testing.T) {
	ctx := context.Background()
	g := refreshingGate(t)
	local := backend.NewLocalBackend(engine.NewKVEngine(memory.NewStorage()))
	t.Cleanup(func() { _ = local.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{
		Host:     gateHost{LocalBackend: local, gate: g},
		WatchHub: hub,
		DataDir:  t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	ft, ok := node.Tenant.(floorTenant)
	require.True(t, ok, "the built tenant service %T sets the cluster floor", node.Tenant)
	rec := &outcomeTenant{floorTenant: ft, gate: g}

	started := make(chan error, 1)
	go func() {
		time.Sleep(600 * time.Millisecond)
		_, _, err := startFeatureGate(context.Background(), g, gateServices(map[string][]byte{}), nil, nil)
		started <- err
	}()

	_, err = runOrder(t, preBootOrder{gate: g, advertising: false, tenant: rec, fips: true, wait: 10 * time.Second})
	require.NoError(t, err)
	select {
	case err := <-started:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the feature gate did not start")
	}
	got, err := rec.ClusterIsolationPolicy(ctx)
	require.NoError(t, err)
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, got)

	outcomes := rec.recorded()
	require.GreaterOrEqual(t, len(outcomes), 2, "the write was not refused before activation")
	first := outcomes[0]
	require.False(t, first.activated)
	var notActive *feature.NotActiveError
	require.ErrorAs(t, first.err, &notActive)
	require.Equal(t, featuregate.GuardedWrites, notActive.Feature)
	for _, o := range outcomes {
		if o.err == nil {
			require.True(t, o.activated, "the floor was written before the features activated")
		}
	}
	require.NoError(t, outcomes[len(outcomes)-1].err)
}
