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

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/shardstart"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

type openGate struct{}

func (openGate) PauseShards(context.Context) (uint64, error) { return 0, nil }
func (openGate) AbortPause(context.Context, uint64)          {}

// init registers openGate's start gate, which admits every start, the way
// pkg/server registers *server.ShardPauser's.
func init() {
	shardstart.Register(func(pauser any) (shardstart.Gate, bool) {
		if _, ok := pauser.(openGate); !ok {
			return nil, false
		}
		return func() (func(), error) { return func() {}, nil }, true
	})
}

// hashingHost is an AdminHost that hashes its state machines and admits
// replicas, the optional interfaces the admin service reads off its host.
type hashingHost struct {
	service.AdminHost
}

var errRefusedAddr = errors.New("refused")

func (hashingHost) StateMachineHash(uint64) (uint64, uint64, bool, error) { return 42, 7, true, nil }
func (hashingHost) AdmitReplica(uint64, string) error                     { return errRefusedAddr }

// TestSealGatedAdminHost_KeepsTheHostsOptionalInterfaces wraps a host that
// hashes and admits: the gated host still does both, so ReplicaStates and
// a replica add see the same host the admin service saw unwrapped.
func TestSealGatedAdminHost_KeepsTheHostsOptionalInterfaces(t *testing.T) {
	got := sealGatedAdminHost(hashingHost{}, openGate{})
	if _, ok := got.(*gatedHashingAdminHost); !ok {
		t.Fatalf("sealGatedAdminHost = %T, want the gated hashing host", got)
	}
	hasher, ok := got.(service.StateMachineHasher)
	if !ok {
		t.Fatal("the gated host lost the StateMachineHasher")
	}
	if hash, applied, supported, err := hasher.StateMachineHash(1); hash != 42 || applied != 7 || !supported || err != nil {
		t.Fatalf("StateMachineHash = %d, %d, %v, %v", hash, applied, supported, err)
	}
	admitter, ok := got.(service.ReplicaAdmitter)
	if !ok || !errors.Is(admitter.AdmitReplica(1, "x"), errRefusedAddr) {
		t.Fatal("the gated host does not forward AdmitReplica")
	}
}

// withdrawingHost is a hashingHost whose feature gate withdraws features:
// the raft HostAdapter's service.FeatureWithdrawHost.
type withdrawingHost struct {
	hashingHost
	got *feature.Feature
}

func (h withdrawingHost) WithdrawFeature(_ context.Context, f feature.Feature) (featuregate.DecisionRecord, error) {
	*h.got = f
	return featuregate.DecisionRecord{Feature: f, State: featuregate.DecisionWithdrawn, WithdrawnBy: []uint64{3}}, nil
}

// TestSealGatedAdminHost_ForwardsWithdrawFeature (go-qrdb#2124): the gated
// host withdraws a feature through the wrapped host's gate, so a clustered
// node's admin service reaches the raft host's feature gate; a wrapped host
// with no gate refuses with *featuregate.UngatedError.
func TestSealGatedAdminHost_ForwardsWithdrawFeature(t *testing.T) {
	var got feature.Feature
	for _, pauser := range []service.ShardPauser{openGate{}, pauseOnlyPauser{}} {
		got = ""
		w, ok := sealGatedAdminHost(withdrawingHost{got: &got}, pauser).(service.FeatureWithdrawHost)
		if !ok {
			t.Fatalf("%T: the gated host lost the FeatureWithdrawHost", pauser)
		}
		rec, err := w.WithdrawFeature(context.Background(), "upgrade-probe")
		if err != nil {
			t.Fatalf("%T: WithdrawFeature: %v", pauser, err)
		}
		if got != "upgrade-probe" || rec.State != featuregate.DecisionWithdrawn || len(rec.WithdrawnBy) != 1 || rec.WithdrawnBy[0] != 3 {
			t.Fatalf("%T: WithdrawFeature forwarded %q and returned %+v", pauser, got, rec)
		}
	}

	w, ok := sealGatedAdminHost(hashingHost{}, openGate{}).(service.FeatureWithdrawHost)
	if !ok {
		t.Fatal("the gated host has no WithdrawFeature")
	}
	_, err := w.WithdrawFeature(context.Background(), "upgrade-probe")
	if _, ungated := errors.AsType[*featuregate.UngatedError](err); !ungated {
		t.Fatalf("WithdrawFeature over a host with no gate = %v, want *featuregate.UngatedError", err)
	}
}

// TestSealGatedAdminHost_NoGateKeepsTheHost leaves a host without a seal
// gate (a standalone node) unwrapped.
func TestSealGatedAdminHost_NoGateKeepsTheHost(t *testing.T) {
	host := hashingHost{}
	if got := sealGatedAdminHost(host, nil); got != service.AdminHost(host) {
		t.Fatalf("sealGatedAdminHost without a gate = %T, want the host itself", got)
	}
}

// pauseOnlyPauser is a service.ShardPauser with no start gate.
type pauseOnlyPauser struct{}

func (pauseOnlyPauser) PauseShards(context.Context) (uint64, error) { return 0, nil }
func (pauseOnlyPauser) AbortPause(context.Context, uint64)          {}

// startRecordingHost is a hashingHost that records its StartShard calls.
type startRecordingHost struct {
	hashingHost
	starts *int
}

func (h startRecordingHost) StartShard(map[uint64]string, bool, sm.CreateFunc, config.Config) error {
	*h.starts++
	return nil
}

// TestSealGatedAdminHost_PauserWithoutGateRefusesStarts: a configured
// pauser that cannot order a start against its seal fails closed -- every
// admin start is refused before it reaches the host -- while the host's
// optional interfaces stay visible.
func TestSealGatedAdminHost_PauserWithoutGateRefusesStarts(t *testing.T) {
	var starts int
	got := sealGatedAdminHost(startRecordingHost{starts: &starts}, pauseOnlyPauser{})
	err := got.StartShard(map[uint64]string{1: "a"}, false, nil, config.Config{})
	if !errors.Is(err, errAdminShardStartUngated) {
		t.Fatalf("StartShard = %v, want errAdminShardStartUngated", err)
	}
	if starts != 0 {
		t.Fatalf("host StartShard called %d times, want 0", starts)
	}
	hasher, ok := got.(service.StateMachineHasher)
	if !ok {
		t.Fatal("the refusing host lost the StateMachineHasher")
	}
	if hash, applied, supported, err := hasher.StateMachineHash(1); hash != 42 || applied != 7 || !supported || err != nil {
		t.Fatalf("StateMachineHash = %d, %d, %v, %v", hash, applied, supported, err)
	}
	if a, ok := got.(service.ReplicaAdmitter); !ok || !errors.Is(a.AdmitReplica(1, "x"), errRefusedAddr) {
		t.Fatal("the refusing host does not forward AdmitReplica")
	}
}

// TestSealGatedAdminHost_TypedNilPauserWithoutGateRefusesStarts: a typed
// nil pauser is a configured (non-nil) interface, not a standalone node.
func TestSealGatedAdminHost_TypedNilPauserWithoutGateRefusesStarts(t *testing.T) {
	var starts int
	var p *pauseOnlyPauser
	got := sealGatedAdminHost(startRecordingHost{starts: &starts}, p)
	if err := got.StartShard(nil, false, nil, config.Config{}); !errors.Is(err, errAdminShardStartUngated) || starts != 0 {
		t.Fatalf("StartShard = %v with %d host starts, want errAdminShardStartUngated and 0", err, starts)
	}
}

// TestSealGatedAdminHost_ServerShardPauserGatesStarts proves pkg/server hands
// lifecycle a *server.ShardPauser's start gate through shardstart: a nil
// pauser, which pauses nothing, admits the start instead of the ungated
// refusal.
func TestSealGatedAdminHost_ServerShardPauserGatesStarts(t *testing.T) {
	var starts int
	var p *server.ShardPauser
	got := sealGatedAdminHost(startRecordingHost{starts: &starts}, p)
	if err := got.StartShard(nil, false, nil, config.Config{}); err != nil || starts != 1 {
		t.Fatalf("StartShard = %v with %d host starts, want nil and 1", err, starts)
	}
}
