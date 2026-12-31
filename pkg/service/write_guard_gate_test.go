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

package service

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// gatedHost is a Host whose groups can hold other binaries: it answers the
// feature gate with enabled, per shard, and records what it is asked.
type gatedHost struct {
	*mockHost
	enabled map[uint64]bool
	asked   []feature.Feature
}

var _ AdminHost = (*gatedHost)(nil)

func (h *gatedHost) FeatureEnabled(shardID uint64, feature feature.Feature) bool {
	h.asked = append(h.asked, feature)
	return h.enabled[shardID]
}

var _ FeatureGatedHost = (*gatedHost)(nil)

// In a group whose replicas do not all run a binary that applies OpGuarded,
// no write is ever proposed guarded -- on either proposal path -- and each
// is the exact command an older binary applies.
func TestPropose_MixedGroupNeverReceivesOpGuarded(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: false}}
	svc := NewKVService(host, 1)
	ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))

	if err := svc.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := svc.PutWithMode(ctx, "k", []byte("v"), writemode.Sync); err != nil {
		t.Fatalf("PutWithMode: %v", err)
	}
	want, _ := kv.EncodePut([]byte("k"), []byte("v"))
	if len(*cmds) != 2 {
		t.Fatalf("proposed %d commands, want 2", len(*cmds))
	}
	for i, cmd := range *cmds {
		if cmd[0] == protocol.OpGuarded || !bytes.Equal(cmd, want) {
			t.Fatalf("command %d = %x: a mixed group was sent OpGuarded", i, cmd)
		}
	}
	if len(host.asked) != 2 || host.asked[0] != featuregate.GuardedWrites {
		t.Fatalf("gate asked %v, want guarded-writes per proposal", host.asked)
	}
}

// Once every replica of the group advertises the feature, the same writes
// are proposed guarded.
func TestPropose_EnabledGroupReceivesOpGuarded(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	inner.syncReadFn = guardsHold(t, mustDropFenceGuard(t, "acme", "orders"))
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}
	svc := NewKVService(host, 1)
	ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))

	if err := svc.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpGuarded {
		t.Fatalf("proposed %x, want one OpGuarded command", *cmds)
	}
}

// A Host that does not gate features runs this binary on every replica, so
// its writes always carry their guard.
func TestKVService_GuardsEnforced_UngatedHost(t *testing.T) {
	inner, _ := recordingHost(sm.Result{})
	if !NewKVService(inner, 1).(*KVService).GuardsEnforced() {
		t.Fatal("GuardsEnforced = false on a host that gates nothing")
	}
}

// A gated Host carries the guard only for a group whose gate has enabled
// guarded writes; for any other group guardCommand drops a drop fence and
// refuses every other guard, and GuardsEnforced has to say so.
func TestKVService_GuardsEnforced_FollowsTheGroupGate(t *testing.T) {
	inner, _ := recordingHost(sm.Result{})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}
	if !NewKVService(host, 1).(*KVService).GuardsEnforced() {
		t.Fatal("GuardsEnforced = false for a group with guarded writes enabled")
	}
	if NewKVService(host, 2).(*KVService).GuardsEnforced() {
		t.Fatal("GuardsEnforced = true for a group whose gate does not enable guarded writes")
	}
}

// A write with no guard never consults the gate.
func TestPropose_UnguardedWriteDoesNotConsultTheGate(t *testing.T) {
	inner, _ := recordingHost(sm.Result{})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{}}
	if err := NewKVService(host, 1).Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(host.asked) != 0 {
		t.Fatalf("gate asked %v for an unguarded write", host.asked)
	}
}

// staticMembership is a featuregate.MembershipSource that answers the same
// GroupMembership forever. That is everything this test needs: the point of
// it is that a real Gate's Enabled, before cluster-wide activation, never
// even has a reason to read it (see featuregate.Gate.Enabled).
type staticMembership map[uint64]featuregate.GroupMembership

func (m staticMembership) GroupMembership(shardID uint64) (featuregate.GroupMembership, error) {
	return m[shardID], nil
}

// gateBackedHost answers FeatureEnabled through a real featuregate.Gate,
// unlike gatedHost above, whose enabled map is a test fixture standing in
// for one. It is what proves what the gate itself decides, not just that
// guardCommand asks and obeys whatever it is told.
type gateBackedHost struct {
	*mockHost
	gate *featuregate.Gate
}

var _ AdminHost = (*gateBackedHost)(nil)

func (h *gateBackedHost) FeatureEnabled(shardID uint64, feature feature.Feature) bool {
	return h.gate.Enabled(shardID, feature)
}

var _ FeatureGatedHost = (*gateBackedHost)(nil)

// TestPropose_FullySupportingGroupStillWithholdsOpGuardedBeforeActivation is
// the etcd cluster-version ruling go-qrdb#482 landed: a group whose only
// current replica is this node itself -- the one case the gate's per-group
// count (decide) always calls fully supporting, with no advertisement
// needed -- still must not receive OpGuarded while the feature has not been
// activated cluster-wide. Gate.Start is deliberately never called here, so
// nothing is activated -- the one fact Gate.Enabled now consults. The old
// behavior trusted decide on its own and would have proposed OpGuarded on
// membership alone; a later membership change that added a replica running
// an older binary would then have diverged it the moment go-quicraft
// replayed the group's committed log onto it.
func TestPropose_FullySupportingGroupStillWithholdsOpGuardedBeforeActivation(t *testing.T) {
	const shardID = 70
	members := staticMembership{
		shardID: {Replicas: map[uint64]string{1: "n1:7000"}},
	}
	gate, err := featuregate.New(featuregate.Config{
		Self:          featuregate.Self{ReplicaID: 1, Address: "n1:7000"},
		SystemShardID: shardID,
		Members:       members,
	})
	if err != nil {
		t.Fatalf("featuregate.New: %v", err)
	}
	t.Cleanup(func() { _ = gate.Close() })

	inner, cmds := recordingHost(sm.Result{})
	host := &gateBackedHost{mockHost: inner, gate: gate}
	svc := NewKVService(host, shardID)
	ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))

	if err := svc.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(*cmds) != 1 || (*cmds)[0][0] == protocol.OpGuarded {
		t.Fatalf("proposed %x, want the unguarded command: nothing is activated cluster-wide yet", *cmds)
	}
}

// guardedCheck returns a guarded write check that answers guard and err, and
// the number of times it ran.
func guardedCheck(guard WriteGuard, err error) (func(context.Context) (WriteGuard, error), *int) {
	runs := new(int)
	return func(context.Context) (WriteGuard, error) {
		*runs++
		return guard, err
	}, runs
}

// While the feature is off a guarded write check still runs, and the guard it
// returns is left off the command, alone and beside a drop fence.
func TestPropose_FeatureOffLeavesACheckedGuardOff(t *testing.T) {
	want, _ := kv.EncodePut([]byte("k"), []byte("v"))
	for name, base := range map[string]context.Context{
		"alone":             context.Background(),
		"beside drop fence": WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders")),
	} {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{})
			host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{}}
			check, runs := guardedCheck(mustConditionGuard(t, "epoch", "1"), nil)
			if err := NewKVService(host, 1).Put(WithGuardedWriteCheck(base, check), "k", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if *runs != 1 {
				t.Errorf("check ran %d times, want 1", *runs)
			}
			if len(*cmds) != 1 || !bytes.Equal((*cmds)[0], want) {
				t.Fatalf("proposed %x, want the unguarded put %x", *cmds, want)
			}
		})
	}
}

// A check that refuses stops the write whether or not the feature is on.
func TestPropose_CheckRefusalStopsTheWriteInAnyGroup(t *testing.T) {
	for name, enabled := range map[string]bool{"feature off": false, "feature on": true} {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{})
			host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: enabled}}
			refusal := errors.New("isolation tightening in progress")
			check, _ := guardedCheck(WriteGuard{}, refusal)
			err := NewKVService(host, 1).Put(WithGuardedWriteCheck(context.Background(), check), "k", []byte("v"))
			if !errors.Is(err, refusal) {
				t.Fatalf("Put = %v, want %v", err, refusal)
			}
			if len(*cmds) != 0 {
				t.Fatalf("proposed %x after the check refused", *cmds)
			}
		})
	}
}

// A check beside a condition does not weaken the condition: the write is
// still refused while the feature is off.
func TestPropose_FeatureOffRefusesAConditionBesideACheck(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{}}
	check, _ := guardedCheck(mustConditionGuard(t, "epoch", "1"), nil)
	ctx := WithGuardedWriteCheck(WithWriteGuard(context.Background(), mustConditionGuard(t, "writer", "1")), check)
	err := NewKVService(host, 1).Put(ctx, "k", []byte("v"))
	var inactive *featuregate.NotActivatedError
	if !errors.As(err, &inactive) {
		t.Fatalf("Put = %v (%T), want *featuregate.NotActivatedError", err, err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("proposed %x, want nothing", *cmds)
	}
}

// Once the feature is on, the command carries the guard a check returned.
func TestPropose_FeatureOnCarriesACheckedGuard(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	epoch := mustConditionGuard(t, "epoch", "1")
	inner.syncReadFn = guardsHold(t, epoch)
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}
	check, _ := guardedCheck(epoch, nil)
	if err := NewKVService(host, 1).Put(WithGuardedWriteCheck(context.Background(), check), "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpGuarded {
		t.Fatalf("proposed %x, want one OpGuarded command", *cmds)
	}
}
