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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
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

// featureGates is a service.FeatureGatedHost that enables the features in it.
type featureGates map[feature.Feature]bool

func (g featureGates) FeatureEnabled(_ uint64, f feature.Feature) bool { return g[f] }

// gatedOnlyHost gates features and hashes nothing.
type gatedOnlyHost struct {
	service.AdminHost
	featureGates
}

// gatedHashingHost gates features and hashes, as the raft host does.
type gatedHashingHost struct {
	hashingHost
	featureGates
}

// plainHost has none of the optional interfaces.
type plainHost struct{ service.AdminHost }

// reportedFeatures is the capability report's active features for host.
func reportedFeatures(t *testing.T, host service.AdminHost) []string {
	t.Helper()
	caps, err := service.NewAdminService(host).Capabilities(context.Background())
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	return caps.ActiveFeatures
}

// TestSealGatedAdminHost_ReportsAFeatureOnceActive (go-qrdb#3307): behind the
// seal gate the capability report lists a gated feature only once the
// wrapped host enables it.
func TestSealGatedAdminHost_ReportsAFeatureOnceActive(t *testing.T) {
	const f = featuregate.PendingUserTTL
	for name, build := range map[string]func(featureGates) service.AdminHost{
		"gated":             func(g featureGates) service.AdminHost { return gatedOnlyHost{featureGates: g} },
		"gated and hashing": func(g featureGates) service.AdminHost { return gatedHashingHost{featureGates: g} },
	} {
		for _, pauser := range []service.ShardPauser{openGate{}, pauseOnlyPauser{}} {
			gates := featureGates{}
			host := build(gates)
			wrapped := sealGatedAdminHost(host, pauser)
			if got := reportedFeatures(t, wrapped); len(got) != 0 {
				t.Fatalf("%s, %T: nothing active: reported %v, want none", name, pauser, got)
			}
			gates[f] = true
			if got := reportedFeatures(t, wrapped); !slices.Equal(got, []string{string(f)}) {
				t.Fatalf("%s, %T: %s active: reported %v", name, pauser, f, got)
			}
			_, hashes := host.(service.StateMachineHasher)
			if _, ok := wrapped.(service.StateMachineHasher); ok != hashes {
				t.Fatalf("%s, %T: wrapped host hashes = %v, want %v", name, pauser, ok, hashes)
			}
		}
	}
}

// TestSealGatedAdminHost_UngatedHostReportsTheSame: a host with no feature
// gate reports every feature of the build, with and without the wrapper.
func TestSealGatedAdminHost_UngatedHostReportsTheSame(t *testing.T) {
	for _, host := range []service.AdminHost{plainHost{}, hashingHost{}} {
		wrapped := sealGatedAdminHost(host, openGate{})
		if _, ok := wrapped.(service.FeatureGatedHost); ok {
			t.Fatalf("%T: the wrapper claims a feature gate the host does not have", host)
		}
		bare, got := reportedFeatures(t, host), reportedFeatures(t, wrapped)
		if len(bare) == 0 || !slices.Equal(got, bare) {
			t.Fatalf("%T: wrapped host reports %v, bare host %v", host, got, bare)
		}
	}
}

// bindingHost is a hashingHost that binds a member add to a configuration.
type bindingHost struct {
	hashingHost
	proposed *featuregate.ConfigBinding
}

var errStaleBinding = errors.New("stale binding")

func (bindingHost) AdmitReplicaAt(ctx context.Context, shardID uint64, _ string) (featuregate.ConfigBinding, error) {
	if err := ctx.Err(); err != nil {
		return featuregate.ConfigBinding{}, err
	}
	return featuregate.ConfigBinding{ConfigChangeID: shardID, Required: true}, nil
}

func (bindingHost) CheckConfigBinding(uint64, featuregate.ConfigBinding) error {
	return errStaleBinding
}

func (h bindingHost) ProposeBound(_ context.Context, _ uint64, b featuregate.ConfigBinding, _ func(<-chan struct{}) (<-chan struct{}, error)) error {
	*h.proposed = b
	return errStaleBinding
}

// TestSealGatedAdminHost_ForwardsTheConfigBinding: behind the seal gate a
// member add is still bound to the configuration its admission checked; a
// host that binds nothing admits and proposes as it does unwrapped.
func TestSealGatedAdminHost_ForwardsTheConfigBinding(t *testing.T) {
	ctx := context.Background()
	var proposed featuregate.ConfigBinding
	h, ok := sealGatedAdminHost(bindingHost{proposed: &proposed}, openGate{}).(configBoundHost)
	if !ok {
		t.Fatal("the gated host lost the config binding")
	}
	b, err := h.AdmitReplicaAt(ctx, 9, "x")
	if err != nil || !b.Required || b.ConfigChangeID != 9 {
		t.Fatalf("AdmitReplicaAt = %+v, %v, want the host's binding", b, err)
	}
	if err := h.CheckConfigBinding(9, b); !errors.Is(err, errStaleBinding) {
		t.Fatalf("CheckConfigBinding = %v, want the host's refusal", err)
	}
	if err := h.ProposeBound(ctx, 9, b, nil); !errors.Is(err, errStaleBinding) || proposed.ConfigChangeID != 9 {
		t.Fatalf("ProposeBound = %v with binding %+v, want the host's refusal of the admitted binding", err, proposed)
	}

	unbound := sealGatedAdminHost(hashingHost{}, openGate{}).(configBoundHost)
	if b, err := unbound.AdmitReplicaAt(ctx, 9, "x"); b.Required || !errors.Is(err, errRefusedAddr) {
		t.Fatalf("AdmitReplicaAt over a host that binds nothing = %+v, %v, want AdmitReplica's refusal", b, err)
	}
	if err := unbound.CheckConfigBinding(9, b); err != nil {
		t.Fatalf("CheckConfigBinding over a host that binds nothing = %v", err)
	}
	runs := 0
	propose := func(stop <-chan struct{}) (<-chan struct{}, error) {
		runs++
		<-stop // closed: nothing fences the add
		return nil, errRefusedAddr
	}
	if err := unbound.ProposeBound(ctx, 9, b, propose); !errors.Is(err, errRefusedAddr) || runs != 1 {
		t.Fatalf("ProposeBound over a host that binds nothing = %v after %d runs, want propose's error after 1", err, runs)
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if b, err := h.AdmitReplicaAt(ended, 9, "x"); b.Required || !errors.Is(err, context.Canceled) {
		t.Fatalf("AdmitReplicaAt with an ended context = %+v, %v, want the host's context.Canceled", b, err)
	}
	if err := unbound.ProposeBound(ended, 9, b, propose); !errors.Is(err, context.Canceled) || runs != 1 {
		t.Fatalf("ProposeBound with an ended context = %v after %d runs, want context.Canceled and no run", err, runs)
	}
}

// TestSealGatedAdminHost_KeepsTheRaftHostsInterfaces: the wrapper over the
// raft host a clustered node runs has every optional interface it has.
func TestSealGatedAdminHost_KeepsTheRaftHostsInterfaces(t *testing.T) {
	var host service.AdminHost = &raftbackend.HostAdapter{}
	wrapped := sealGatedAdminHost(host, openGate{})
	for name, has := range map[string]func(any) bool{
		"StateMachineHasher":  func(h any) bool { _, ok := h.(service.StateMachineHasher); return ok },
		"FeatureGatedHost":    func(h any) bool { _, ok := h.(service.FeatureGatedHost); return ok },
		"FeatureWithdrawHost": func(h any) bool { _, ok := h.(service.FeatureWithdrawHost); return ok },
		"ReplicaAdmitter":     func(h any) bool { _, ok := h.(service.ReplicaAdmitter); return ok },
		"configBoundHost":     func(h any) bool { _, ok := h.(configBoundHost); return ok },
	} {
		if !has(host) || !has(wrapped) {
			t.Errorf("%s: raft host %v, wrapped %v, want both", name, has(host), has(wrapped))
		}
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
