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

//go:build !integration

package raft

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// groups is a MembershipSource over fixed groups.
type groups map[uint64]featuregate.GroupMembership

func (g groups) GroupMembership(shardID uint64) (featuregate.GroupMembership, error) {
	return g[shardID], nil
}

func gateOver(t *testing.T, members groups) *featuregate.Gate {
	t.Helper()
	g, err := featuregate.New(featuregate.Config{Self: featuregate.Self{ReplicaID: 1}, SystemShardID: 1, Members: members})
	require.NoError(t, err)
	return g
}

// guardedWritesActivatedKV is an ActivationKV listing guarded-writes as
// already activated -- the state Gate.CheckActivated reads to mark a
// feature enabled without needing Start or any membership at all.
type guardedWritesActivatedKV struct{}

func (guardedWritesActivatedKV) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, nil
}

func (guardedWritesActivatedKV) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}

func (guardedWritesActivatedKV) ListAll(context.Context, string) ([]string, error) {
	return []string{featuregate.ActivationPrefix + string(featuregate.GuardedWrites)}, nil
}

func (k guardedWritesActivatedKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return k.ListAll(ctx, prefix)
}

func (guardedWritesActivatedKV) Delete(context.Context, string) error { return nil }
func (guardedWritesActivatedKV) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("key not found")
}

var _ featuregate.ActivationKV = guardedWritesActivatedKV{}

// With a gate, the adapter answers from it: Enabled is Activated and nothing
// else (go-qrdb#482). Before anything is activated, neither group is
// enabled, regardless of what either group's current members support --
// gate.Start is never called in this test, so nothing is. Once the cluster
// records guarded-writes as activated, CheckActivated adopts that record
// (the same read Start itself does at startup) and both groups become
// enabled, because activation is cluster-wide, not per-group: a constant
// False FeatureEnabled would never show this.
func TestHostAdapter_FeatureEnabledAsksTheGate(t *testing.T) {
	gate := gateOver(t, groups{
		1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1", 2: "n2"}},
		7: {ConfigChangeID: 1, Replicas: map[uint64]string{9: "n1"}},
	})
	a := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(a)
	assert.False(t, a.FeatureEnabled(1, featuregate.GuardedWrites), "node 2 advertises nothing")
	assert.False(t, a.FeatureEnabled(7, featuregate.GuardedWrites), "nothing is activated cluster-wide yet")

	require.NoError(t, gate.CheckActivated(context.Background(), guardedWritesActivatedKV{}))
	assert.True(t, a.FeatureEnabled(1, featuregate.GuardedWrites), "guarded-writes is now activated cluster-wide")
	assert.True(t, a.FeatureEnabled(7, featuregate.GuardedWrites), "activation enables every group, not just one")
}

// With no gate and no host -- a test adapter -- every replica is this
// process.
func TestHostAdapter_FeatureEnabledWithoutAGateOrHost(t *testing.T) {
	a := NewWithInner(nil, &mockQuicraftHost{})
	assert.True(t, a.FeatureEnabled(1, featuregate.GuardedWrites))
}

// AwaitFeature waits on the gate; an adapter without one answers at once.
func TestHostAdapter_AwaitFeature(t *testing.T) {
	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1", 2: "n2"}}})
	gated := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(gated)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	active, err := gated.AwaitFeature(ctx, featuregate.GuardedWrites)
	require.ErrorIs(t, err, context.Canceled, "nothing is known of node 2: the activation is pending")
	assert.False(t, active)

	require.NoError(t, gate.CheckActivated(context.Background(), guardedWritesActivatedKV{}))
	active, err = gated.AwaitFeature(ctx, featuregate.GuardedWrites)
	require.NoError(t, err)
	assert.True(t, active)

	active, err = NewWithInner(nil, &mockQuicraftHost{}).AwaitFeature(ctx, featuregate.GuardedWrites)
	require.NoError(t, err)
	assert.True(t, active)
}

// A host with no transport needs no gate: NewFeatureGate returns none and
// the adapter over it enables every feature.
func TestNewFeatureGate_TransportlessHostNeedsNone(t *testing.T) {
	root := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(root, "wal"),
		NodeHostDir:   filepath.Join(root, "nodehost"),
		RaftAddress:   "127.0.0.1:63999",
		ListenAddress: "127.0.0.1:63999",
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	require.NoError(t, err)
	t.Cleanup(func() { _ = host.Close() })

	gate, err := NewFeatureGate(host, 1, 1, t.TempDir(), nil)
	require.NoError(t, err)
	assert.Nil(t, gate)
	a := New(host, WithFeatureGate(gate))
	assert.True(t, a.FeatureEnabled(1, featuregate.GuardedWrites))
}

// activatedKV lists one activated feature this binary does not implement.
type activatedKV struct{}

func (activatedKV) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, nil }

func (activatedKV) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}

func (activatedKV) ListAll(context.Context, string) ([]string, error) {
	return []string{featuregate.ActivationPrefix + "future-opcode"}, nil
}

func (k activatedKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return k.ListAll(ctx, prefix)
}

func (activatedKV) Delete(context.Context, string) error { return nil }
func (activatedKV) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("key not found")
}

var _ featuregate.ActivationKV = activatedKV{}

// A node whose binary lacks a feature the cluster activated reports itself
// degraded on its health check, the one surface every transport serves.
func TestHostAdapter_HealthIsDegradedUnderARefusal(t *testing.T) {
	root := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(root, "wal"),
		NodeHostDir:   filepath.Join(root, "nodehost"),
		RaftAddress:   "127.0.0.1:63998",
		ListenAddress: "127.0.0.1:63998",
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	require.NoError(t, err)
	t.Cleanup(func() { _ = host.Close() })

	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1"}}})
	a := New(host, WithFeatureGate(gate))
	ok := &quicraft.HealthStatus{Status: "ok", DiskOK: true}
	assert.Same(t, ok, a.withGateVerdict(ok), "no refusal, no change")
	assert.Equal(t, host.HealthCheck().Status, a.HealthCheck().Status)

	require.Error(t, gate.CheckActivated(context.Background(), activatedKV{}))
	got := a.withGateVerdict(ok)
	assert.Equal(t, "degraded", got.Status)
	assert.True(t, got.DiskOK, "the rest of the report is kept")
	assert.Equal(t, "ok", ok.Status, "the host's own report is not mutated")
	unhealthy := &quicraft.HealthStatus{Status: "unhealthy"}
	assert.Equal(t, "unhealthy", a.withGateVerdict(unhealthy).Status, "a worse verdict is never masked")
	assert.Equal(t, host.HealthCheck().Status, a.HealthCheck().Status, "a host that is not ok stays as it is")
	assert.Same(t, ok, New(host).withGateVerdict(ok), "an ungated adapter is unaffected")
}

// lastRanKV holds only the release member 1 last recorded.
type lastRanKV struct{ rel string }

func (lastRanKV) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, nil }

func (lastRanKV) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}

func (k lastRanKV) ListAll(_ context.Context, prefix string) ([]string, error) {
	if prefix != featuregate.ReleasePrefix {
		return nil, nil
	}
	return []string{featuregate.ReleasePrefix + "1/" + k.rel}, nil
}

func (k lastRanKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return k.ListAll(ctx, prefix)
}

func (lastRanKV) Delete(context.Context, string) error { return nil }
func (lastRanKV) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("key not found")
}

// noAdverts is a membership store no member advertises in.
type noAdverts struct{}

func (noAdverts) PutMember(context.Context, uint64, []byte, time.Duration) error { return nil }
func (noAdverts) DeleteMember(context.Context, uint64) error                     { return nil }
func (noAdverts) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return nil, errors.New("watch unavailable")
}
func (noAdverts) ListMembers(context.Context) ([]cluster.Member, error) { return nil, nil }

// TestHostAdapter_HealthIsDegradedAfterARestartReleaseGap: a member that
// last ran 0.58 restarted on 0.60 is refused by the gate's start, and the
// adapter's health reports the refusal rather than an ok node.
func TestHostAdapter_HealthIsDegradedAfterARestartReleaseGap(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1"}}})
	var gap *release.GapError
	require.ErrorAs(t, gate.Start(context.Background(), lastRanKV{rel: "0.58.0-alpha"}, noAdverts{}), &gap)

	a := New(nil, WithFeatureGate(gate))
	got := a.withGateVerdict(&quicraft.HealthStatus{Status: "ok", DiskOK: true})
	assert.Equal(t, "degraded", got.Status)
}

// The adapter admits a replica only where its gate does; without a gate no
// feature is ever enabled, so every node is admitted.
func TestHostAdapter_AdmitReplica(t *testing.T) {
	ungated := NewWithInner(nil, &mockQuicraftHost{})
	assert.NoError(t, ungated.AdmitReplica(7, "old:1"))

	gate := gateOver(t, groups{
		1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1", 2: "old:2"}},
		7: {ConfigChangeID: 1, Replicas: map[uint64]string{9: "n1"}},
	})
	a := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(a)

	// A non-member that announces no release is refused before its
	// features are judged.
	var unannounced *featuregate.UnannouncedCandidateError
	require.ErrorAs(t, a.AdmitReplica(7, "old:1"), &unannounced)
	assert.Equal(t, featuregate.UnannouncedCandidateError{ShardID: 7, Address: "old:1"}, *unannounced)

	// A committed system-shard member with nothing live is judged by
	// features alone, and refused for one the group uses.
	var refused *featuregate.UnsupportedReplicaError
	require.ErrorAs(t, a.AdmitReplica(7, "old:2"), &refused)
	assert.Equal(t, "old:2", refused.Address)
	assert.NoError(t, a.AdmitReplica(7, "n1"))
}

func TestHostAdapter_AdmitReplicaAt(t *testing.T) {
	ungated := NewWithInner(nil, &mockQuicraftHost{})
	id, err := ungated.AdmitReplicaAt(context.Background(), 7, "old:1")
	require.NoError(t, err)
	assert.Zero(t, id)

	gate := gateOver(t, groups{
		1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1", 2: "old:2"}},
		7: {ConfigChangeID: 1, Replicas: map[uint64]string{9: "n1"}},
	})
	a := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(a)

	for _, shard := range []uint64{1, 7} {
		wantID, wantErr := gate.AdmitReplicaAt(context.Background(), shard, "n1")
		require.NoError(t, wantErr)
		id, err = a.AdmitReplicaAt(context.Background(), shard, "n1")
		require.NoError(t, err)
		assert.Equal(t, wantID, id, "shard %d", shard)
	}

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	id, err = a.AdmitReplicaAt(ended, 7, "n1")
	require.ErrorIs(t, err, context.Canceled, "the adapter passes its caller's context")
	assert.Zero(t, id)

	var unannounced *featuregate.UnannouncedCandidateError
	id, err = a.AdmitReplicaAt(context.Background(), 7, "old:1")
	require.ErrorAs(t, err, &unannounced)
	assert.Equal(t, "old:1", unannounced.Address)
	assert.Zero(t, id)

	var refused *featuregate.UnsupportedReplicaError
	id, err = a.AdmitReplicaAt(context.Background(), 7, "old:2")
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "old:2", refused.Address)
	assert.Zero(t, id)

	// CheckConfigBinding delegates to the gate; an ungated adapter binds
	// nothing.
	stale := featuregate.ConfigBinding{ConfigChangeID: 0, Required: true}
	require.NoError(t, ungated.CheckConfigBinding(1, stale))
	var staleErr *featuregate.StaleConfigurationError
	require.ErrorAs(t, a.CheckConfigBinding(1, stale), &staleErr)
	require.NoError(t, a.CheckConfigBinding(1, featuregate.ConfigBinding{ConfigChangeID: 1, Required: true}))
}

// ProposeBound runs propose directly on an ungated adapter, returning its
// error, and on a gated adapter delegates to the gate: a matching binding
// runs propose, a stale one is refused before propose runs.
func TestHostAdapter_ProposeBound(t *testing.T) {
	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1"}}})
	gated := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(gated)
	ungated := NewWithInner(nil, &mockQuicraftHost{})

	proposeErr := errors.New("propose failed")
	current := featuregate.ConfigBinding{ConfigChangeID: 1, Required: true}
	stale := featuregate.ConfigBinding{ConfigChangeID: 0, Required: true}

	tests := []struct {
		name    string
		adapter *HostAdapter
		binding featuregate.ConfigBinding
		result  error
		ran     bool
		wantErr func(t *testing.T, err error)
	}{
		{"ungated zero binding runs", ungated, featuregate.ConfigBinding{}, nil, true,
			func(t *testing.T, err error) { require.NoError(t, err) }},
		{"ungated stale binding still runs", ungated, stale, nil, true,
			func(t *testing.T, err error) { require.NoError(t, err) }},
		{"ungated returns propose error", ungated, featuregate.ConfigBinding{}, proposeErr, true,
			func(t *testing.T, err error) { require.ErrorIs(t, err, proposeErr) }},
		{"gated current binding runs", gated, current, nil, true,
			func(t *testing.T, err error) { require.NoError(t, err) }},
		{"gated returns propose error", gated, current, proposeErr, true,
			func(t *testing.T, err error) { require.ErrorIs(t, err, proposeErr) }},
		{"gated stale binding refused", gated, stale, nil, false,
			func(t *testing.T, err error) {
				var staleErr *featuregate.StaleConfigurationError
				require.ErrorAs(t, err, &staleErr)
			}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ran := false
			err := tc.adapter.ProposeBound(context.Background(), 1, tc.binding, func(<-chan struct{}) (<-chan struct{}, error) {
				ran = true
				return nil, tc.result
			})
			tc.wantErr(t, err)
			assert.Equal(t, tc.ran, ran)
		})
	}
}

// TestHostAdapter_ProposeBound_CancelledContext: an add whose context has
// ended proposes nothing, gated (the gate's lock wait observes it) or
// ungated (standalone: no lock, the context is only forwarded).
func TestHostAdapter_ProposeBound_CancelledContext(t *testing.T) {
	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1"}}})
	gated := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(gated)
	ungated := NewWithInner(nil, &mockQuicraftHost{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tc := range []struct {
		name    string
		adapter *HostAdapter
		binding featuregate.ConfigBinding
	}{
		{"ungated", ungated, featuregate.ConfigBinding{}},
		{"ungated required", ungated, featuregate.ConfigBinding{ConfigChangeID: 1, Required: true}},
		{"gated required", gated, featuregate.ConfigBinding{ConfigChangeID: 1, Required: true}},
		{"gated unbound", gated, featuregate.ConfigBinding{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ran := false
			err := tc.adapter.ProposeBound(ctx, 1, tc.binding, func(<-chan struct{}) (<-chan struct{}, error) {
				ran = true
				return nil, nil
			})
			require.ErrorIs(t, err, context.Canceled)
			assert.False(t, ran, "an add whose context ended was proposed")
		})
	}
}

// mapKV is an in-memory ActivationKV a started gate can write decisions to.
type mapKV struct {
	mu   sync.Mutex
	data map[string][]byte
}

func (k *mapKV) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, ok := k.data[key]; ok {
		return false, nil
	}
	k.data[key] = value
	return true, nil
}

func (k *mapKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if current, ok := k.data[key]; !ok || !bytes.Equal(current, expected) {
		return false, nil
	}
	k.data[key] = next
	return true, nil
}

func (k *mapKV) ListAll(_ context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	var keys []string
	for key := range k.data {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (k *mapKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return k.ListAll(ctx, prefix)
}

func (k *mapKV) Delete(_ context.Context, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.data, key)
	return nil
}

func (k *mapKV) Get(_ context.Context, key string) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	value, ok := k.data[key]
	if !ok {
		return nil, errors.New("key not found")
	}
	return value, nil
}

var _ featuregate.ActivationKV = (*mapKV)(nil)

// A host with no gate has no activation to withdraw: WithdrawFeature
// refuses with *featuregate.UngatedError and an empty record, and writes
// nothing.
func TestHostAdapter_WithdrawFeatureWithoutAGate(t *testing.T) {
	a := NewWithInner(nil, &mockQuicraftHost{})
	rec, err := a.WithdrawFeature(context.Background(), featuregate.GuardedWrites)
	var ungated *featuregate.UngatedError
	require.ErrorAs(t, err, &ungated)
	assert.Contains(t, err.Error(), "no feature gate")
	assert.Equal(t, featuregate.DecisionRecord{}, rec)
}

// A gated host delegates to Gate.WithdrawDecision: it returns the decision
// record that stands -- withdrawn, naming this member -- and the gate's
// refusals as they are.
func TestHostAdapter_WithdrawFeatureAsksTheGate(t *testing.T) {
	ctx := context.Background()
	f := featuregate.GuardedWrites

	// An unstarted gate has no store: its refusal comes back unchanged.
	unstarted := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1", 2: "n2"}}}))(unstarted)
	rec, err := unstarted.WithdrawFeature(ctx, f)
	var storeErr *featuregate.StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.Equal(t, featuregate.DecisionRecord{}, rec)

	// Member 2 never records the feature, so nothing activates it and
	// member 1 may withdraw it.
	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1", 2: "n2"}}})
	t.Cleanup(func() { _ = gate.Close() })
	kv := &mapKV{data: map[string][]byte{}}
	require.NoError(t, gate.Start(ctx, kv, noAdverts{}))
	a := New(nil, WithFeatureGate(gate))

	rec, err = a.WithdrawFeature(ctx, f)
	require.NoError(t, err)
	assert.Equal(t, featuregate.DecisionRecord{Feature: f, State: featuregate.DecisionWithdrawn, ReplicaID: 1, WithdrawnBy: []uint64{1}}, rec)
	assert.False(t, a.FeatureEnabled(1, f), "a withdrawn feature is not enabled")

	rec, err = a.WithdrawFeature(ctx, "no_such_feature")
	var unknown *featuregate.UnknownFeatureError
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, featuregate.DecisionRecord{}, rec)
}
