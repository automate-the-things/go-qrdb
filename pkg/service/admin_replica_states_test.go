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
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// The Raft host serves the read; the standalone backend must not, or a
// standalone node would answer with hashes it never computed.
var _ StateMachineHasher = (*raft.HostAdapter)(nil)

// hashingHost is a mockHost that can hash its state machines.
type hashingHost struct {
	*mockHost
	hashFn func(shardID uint64) (hash, appliedIndex uint64, ok bool, err error)
}

var _ AdminHost = (*hashingHost)(nil)

func (h *hashingHost) StateMachineHash(shardID uint64) (uint64, uint64, bool, error) {
	return h.hashFn(shardID)
}

var _ StateMachineHasher = (*hashingHost)(nil)

// replicaReader is the AdminService over host, as the transports reach it.
func replicaReader(host AdminHost) ReplicaStateReader {
	return NewAdminService(host).(ReplicaStateReader)
}

// replicaHost lists shards and hashes each from states, keyed by shard.
func replicaHost(shards []quicraft.ShardInfo, states map[uint64]ReplicaState, errs map[uint64]error) *hashingHost {
	return &hashingHost{
		mockHost: &mockHost{
			idFn: func() string { return "node-2" },
			getNodeHostInfoFn: func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
				return &quicraft.NodeHostInfo{ShardInfoList: shards}
			},
		},
		hashFn: func(shardID uint64) (uint64, uint64, bool, error) {
			if err := errs[shardID]; err != nil {
				return 0, 0, false, err
			}
			st, ok := states[shardID]
			if !ok {
				return 0, 0, false, nil
			}
			return st.Hash, st.AppliedIndex, true, nil
		},
	}
}

func TestAdminService_ReplicaStates_AllReplicasOrderedByShard(t *testing.T) {
	host := replicaHost(
		[]quicraft.ShardInfo{{ShardID: 7, ReplicaID: 3}, {ShardID: 1, ReplicaID: 2}},
		map[uint64]ReplicaState{1: {AppliedIndex: 48211, Hash: 11}, 7: {AppliedIndex: 9, Hash: 22}},
		nil,
	)
	got, err := replicaReader(host).ReplicaStates(context.Background(), 0)
	if err != nil {
		t.Fatalf("ReplicaStates: %v", err)
	}
	want := &ReplicaStatesResponse{NodeID: "node-2", Replicas: []ReplicaState{
		{ShardID: 1, ReplicaID: 2, AppliedIndex: 48211, Hash: 11},
		{ShardID: 7, ReplicaID: 3, AppliedIndex: 9, Hash: 22},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ReplicaStates = %+v, want %+v", got, want)
	}
}

func TestAdminService_ReplicaStates_FilterReturnsOneShard(t *testing.T) {
	host := replicaHost(
		[]quicraft.ShardInfo{{ShardID: 1, ReplicaID: 2}, {ShardID: 7, ReplicaID: 3}},
		map[uint64]ReplicaState{1: {AppliedIndex: 5, Hash: 11}, 7: {AppliedIndex: 9, Hash: 22}},
		nil,
	)
	got, err := replicaReader(host).ReplicaStates(context.Background(), 7)
	if err != nil {
		t.Fatalf("ReplicaStates: %v", err)
	}
	if want := []ReplicaState{{ShardID: 7, ReplicaID: 3, AppliedIndex: 9, Hash: 22}}; !reflect.DeepEqual(got.Replicas, want) {
		t.Fatalf("Replicas = %+v, want %+v", got.Replicas, want)
	}
}

func TestAdminService_ReplicaStates_EmptyNodeListsNothing(t *testing.T) {
	got, err := replicaReader(replicaHost(nil, nil, nil)).ReplicaStates(context.Background(), 0)
	if err != nil {
		t.Fatalf("ReplicaStates: %v", err)
	}
	if got.Replicas == nil || len(got.Replicas) != 0 {
		t.Fatalf("Replicas = %#v, want empty and non-nil", got.Replicas)
	}
	data, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if want := `{"node_id":"node-2","replicas":[]}`; string(data) != want {
		t.Fatalf("JSON = %s, want %s", data, want)
	}
}

func TestAdminService_ReplicaStates_WitnessNeverAsked(t *testing.T) {
	host := replicaHost(
		[]quicraft.ShardInfo{{ShardID: 1, ReplicaID: 2}, {ShardID: 4, ReplicaID: 5, IsWitness: true}},
		map[uint64]ReplicaState{1: {AppliedIndex: 5, Hash: 11}},
		map[uint64]error{4: errors.New("a witness was asked for its hash")},
	)
	got, err := replicaReader(host).ReplicaStates(context.Background(), 0)
	if err != nil {
		t.Fatalf("ReplicaStates: %v", err)
	}
	if len(got.Replicas) != 1 || got.Replicas[0].ShardID != 1 {
		t.Fatalf("Replicas = %+v, want shard 1 only", got.Replicas)
	}
}

func TestAdminService_ReplicaStates_WitnessFilteredIsNotHosted(t *testing.T) {
	host := replicaHost([]quicraft.ShardInfo{{ShardID: 4, ReplicaID: 5, IsWitness: true}}, nil, nil)
	_, err := replicaReader(host).ReplicaStates(context.Background(), 4)
	var nh *ReplicaNotHostedError
	if !errors.As(err, &nh) || nh.ShardID != 4 {
		t.Fatalf("err = %v, want *ReplicaNotHostedError for shard 4", err)
	}
}

func TestAdminService_ReplicaStates_UnknownShardIsNotHosted(t *testing.T) {
	host := replicaHost([]quicraft.ShardInfo{{ShardID: 1, ReplicaID: 2}}, map[uint64]ReplicaState{1: {}}, nil)
	_, err := replicaReader(host).ReplicaStates(context.Background(), 9)
	var nh *ReplicaNotHostedError
	if !errors.As(err, &nh) || nh.ShardID != 9 {
		t.Fatalf("err = %v, want *ReplicaNotHostedError for shard 9", err)
	}
	if !strings.Contains(err.Error(), "shard 9 is not hosted") {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestAdminService_ReplicaStates_StoppedShardLeftOutUnfiltered(t *testing.T) {
	host := replicaHost(
		[]quicraft.ShardInfo{{ShardID: 1, ReplicaID: 2}, {ShardID: 3, ReplicaID: 1}},
		map[uint64]ReplicaState{1: {AppliedIndex: 5, Hash: 11}},
		map[uint64]error{3: quicraft.ErrShardNotFound},
	)
	got, err := replicaReader(host).ReplicaStates(context.Background(), 0)
	if err != nil {
		t.Fatalf("ReplicaStates: %v", err)
	}
	if len(got.Replicas) != 1 || got.Replicas[0].ShardID != 1 {
		t.Fatalf("Replicas = %+v, want shard 1 only", got.Replicas)
	}
}

func TestAdminService_ReplicaStates_StoppedShardFilteredIsNotHosted(t *testing.T) {
	host := replicaHost([]quicraft.ShardInfo{{ShardID: 3, ReplicaID: 1}}, nil,
		map[uint64]error{3: quicraft.ErrShardNotFound})
	_, err := replicaReader(host).ReplicaStates(context.Background(), 3)
	var nh *ReplicaNotHostedError
	if !errors.As(err, &nh) || nh.ShardID != 3 {
		t.Fatalf("err = %v, want *ReplicaNotHostedError for shard 3", err)
	}
}

func TestAdminService_ReplicaStates_UnhashableStateMachineRefuses(t *testing.T) {
	host := replicaHost([]quicraft.ShardInfo{{ShardID: 1, ReplicaID: 2}, {ShardID: 6, ReplicaID: 1}},
		map[uint64]ReplicaState{1: {AppliedIndex: 5, Hash: 11}}, nil)
	got, err := replicaReader(host).ReplicaStates(context.Background(), 0)
	var uh *StateMachineHashUnsupportedError
	if !errors.As(err, &uh) || uh.ShardID != 6 {
		t.Fatalf("err = %v, want *StateMachineHashUnsupportedError for shard 6", err)
	}
	if got != nil {
		t.Fatalf("response = %+v, want none: a partial answer would hide the unhashable shard", got)
	}
	if !strings.Contains(err.Error(), "shard 6 does not support hashing") {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestAdminService_ReplicaStates_HostErrorWrapped(t *testing.T) {
	cause := quicraft.ErrClosed
	host := replicaHost([]quicraft.ShardInfo{{ShardID: 2, ReplicaID: 1}}, nil, map[uint64]error{2: cause})
	_, err := replicaReader(host).ReplicaStates(context.Background(), 0)
	var rs *ReplicaStateError
	if !errors.As(err, &rs) || rs.ShardID != 2 {
		t.Fatalf("err = %v, want *ReplicaStateError for shard 2", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("err = %v does not wrap %v", err, cause)
	}
	if !strings.Contains(err.Error(), "shard 2") || !strings.Contains(err.Error(), cause.Error()) {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestAdminService_ReplicaStates_StandaloneRefuses(t *testing.T) {
	_, err := replicaReader(&mockHost{}).ReplicaStates(context.Background(), 0)
	var un *ReplicaStateUnsupportedError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v, want *ReplicaStateUnsupportedError", err)
	}
	if !strings.Contains(err.Error(), "requires mode: raft") {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestAdminService_ReplicaStates_LocalBackendCannotHash(t *testing.T) {
	var h any = (*backend.LocalBackend)(nil)
	if _, ok := h.(StateMachineHasher); ok {
		t.Fatal("the standalone backend satisfies StateMachineHasher; a standalone node would report hashes")
	}
}

func TestAdminService_ReplicaStates_CancelledContext(t *testing.T) {
	host := replicaHost([]quicraft.ShardInfo{{ShardID: 1, ReplicaID: 2}}, map[uint64]ReplicaState{1: {}}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := replicaReader(host).ReplicaStates(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestReplicaStateReadUnsupportedError_Message(t *testing.T) {
	if got := (&ReplicaStateReadUnsupportedError{}).Error(); !strings.Contains(got, "replica states") {
		t.Fatalf("message = %q", got)
	}
	var err error = &ReplicaStateReadUnsupportedError{}
	var target *ReplicaStateReadUnsupportedError
	if !errors.As(err, &target) {
		t.Fatal("errors.As failed")
	}
}

// User-range shard IDs are issued by the cluster to databases; an admin
// start of one would run a group the claimer may hand to another database.
// StartShard refuses one before touching the host. Below the user range it
// starts as before.
func TestAdminService_StartShard_RefusesUserRangeIDs(t *testing.T) {
	for _, id := range []uint64{shard.UserMin, shard.UserMin + 7} {
		host := &mockHost{}
		started := false
		host.startShardFn = func(map[uint64]string, bool, sm.CreateFunc, config.Config) error {
			started = true
			return nil
		}
		svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))
		err := svc.StartShard(context.Background(), &StartShardRequest{ShardID: id, ReplicaID: 1})
		var userRange *UserRangeShardError
		if !errors.As(err, &userRange) || userRange.ShardID != id {
			t.Fatalf("StartShard(%d) = %v, want *UserRangeShardError", id, err)
		}
		if userRange.Error() == "" {
			t.Fatal("empty error text")
		}
		if started {
			t.Fatalf("StartShard(%d) reached the host", id)
		}
	}

	host := &mockHost{}
	host.startShardFn = func(map[uint64]string, bool, sm.CreateFunc, config.Config) error { return nil }
	svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))
	if err := svc.StartShard(context.Background(), &StartShardRequest{ShardID: shard.UserMin - 1, ReplicaID: 1}); err != nil {
		t.Fatalf("StartShard below the user range: %v", err)
	}
}

// transferLeadership type-asserts svc's LeaderTransferrer capability, which
// NewAdminService's AdminServicer return type does not expose directly, and
// calls it -- mirroring how every transport binding reaches it.
func transferLeadership(t *testing.T, svc AdminServicer, shardID, targetReplicaID uint64) error {
	t.Helper()
	lt, ok := svc.(LeaderTransferrer)
	if !ok {
		t.Fatalf("%T does not implement LeaderTransferrer", svc)
	}
	return lt.TransferLeadership(context.Background(), shardID, targetReplicaID)
}

// newTransferHost returns a mockHost whose shard 1 is led by replica 1 until
// RequestLeaderTransfer is called, and by whatever lead returns after that.
func newTransferHost(lead func(target uint64) (uint64, bool, error)) *mockHost {
	var target atomic.Uint64
	return &mockHost{
		getLeaderIDFn: func(uint64) (uint64, bool, error) {
			if to := target.Load(); to != 0 {
				return lead(to)
			}
			return 1, true, nil
		},
		requestLeaderTransferFn: func(_ context.Context, _, to uint64) error {
			target.Store(to)
			return nil
		},
	}
}

func TestAdminService_TransferLeadership_Success(t *testing.T) {
	var gotShard, gotTarget uint64
	host := newTransferHost(func(to uint64) (uint64, bool, error) { return to, true, nil })
	request := host.requestLeaderTransferFn
	host.requestLeaderTransferFn = func(ctx context.Context, shardID, to uint64) error {
		gotShard, gotTarget = shardID, to
		return request(ctx, shardID, to)
	}

	if err := transferLeadership(t, NewAdminService(host), 1, 2); err != nil {
		t.Fatalf("TransferLeadership: %v", err)
	}
	if gotShard != 1 || gotTarget != 2 {
		t.Fatalf("RequestLeaderTransfer(%d, %d), want (1, 2)", gotShard, gotTarget)
	}
}

func TestAdminService_TransferLeadership_WaitsThroughElection(t *testing.T) {
	var polls atomic.Int32
	host := newTransferHost(func(to uint64) (uint64, bool, error) {
		// Leaderless, then a failed read, then the target: the wait must
		// treat the first two as readings to poll past, not answers.
		switch polls.Add(1) {
		case 1:
			return 0, false, nil
		case 2:
			return 0, false, quicraft.ErrShardNotReady
		}
		return to, true, nil
	})

	if err := transferLeadership(t, NewAdminService(host), 1, 3); err != nil {
		t.Fatalf("TransferLeadership: %v", err)
	}
	if got := polls.Load(); got < 3 {
		t.Fatalf("polled the leader %d times, want at least 3", got)
	}
}

// TestAdminService_TransferLeadership_AsksAgainAfterARefusedTransfer has the
// target ignore the first request, as in its post-restart vote hold-down, and
// the leader refuse another until its first transfer has lapsed, one tick late.
func TestAdminService_TransferLeadership_AsksAgainAfterARefusedTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tick = 200 * time.Millisecond
		var requests atomic.Int32
		var leader atomic.Uint64
		leader.Store(1)
		start := time.Now()
		host := &mockHost{
			getLeaderIDFn: func(uint64) (uint64, bool, error) { return leader.Load(), true, nil },
			requestLeaderTransferFn: func(_ context.Context, shardID, to uint64) error {
				if shardID != 1 || to != 2 {
					t.Errorf("RequestLeaderTransfer(%d, %d), want (1, 2)", shardID, to)
				}
				if requests.Add(1) > 1 && time.Since(start) >= 11*tick {
					leader.Store(to)
				}
				return nil
			},
		}

		if err := transferLeadership(t, &AdminService{host: host}, 1, 2); err != nil {
			t.Fatalf("TransferLeadership: %v", err)
		}
		if got := requests.Load(); got != 2 {
			t.Fatalf("RequestLeaderTransfer called %d times, want 2", got)
		}
	})
}

// TestAdminService_TransferLeadership_RepeatWaitsForTheFirstToLapse has the
// first transfer lapse later than the repeat is due. Raft drops a request made
// before that and reports nothing, so the one repeat must wait for the lapse.
func TestAdminService_TransferLeadership_RepeatWaitsForTheFirstToLapse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &repeatedTransfer{leader: 1, lapse: 3250 * time.Millisecond}
		if err := transferLeadership(t, &AdminService{host: r.host()}, 1, 2); err != nil {
			t.Fatalf("TransferLeadership: %v", err)
		}
		if len(r.accepted) != 2 || r.dropped != 0 {
			t.Fatalf("%d requests accepted and %d sent into an active transfer, want 2 and 0", len(r.accepted), r.dropped)
		}
		if len(r.checkpoints) != 0 {
			t.Errorf("%d lease checkpoints, want none", len(r.checkpoints))
		}
	})
}

// TestAdminService_TransferLeadership_UnansweredReadHoldsTheRepeat has the
// leader never answer whether its first transfer has lapsed. The repeat is not
// sent, and the read does not outlast the wait.
func TestAdminService_TransferLeadership_UnansweredReadHoldsTheRepeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &repeatedTransfer{leader: 1}
		host := r.host()
		host.syncReadFn = func(ctx context.Context, _ uint64, _ any) (any, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		start := time.Now()
		err := transferLeadership(t, &AdminService{host: host}, 1, 2)
		var lte *LeaderTransferTimeoutError
		if !errors.As(err, &lte) {
			t.Fatalf("got %T (%v), want *LeaderTransferTimeoutError", err, err)
		}
		if took := time.Since(start); took > defaultLeaderTransferWaitTimeout+defaultLeaderTransferWaitInterval {
			t.Errorf("the wait took %v, want it within its bound", took)
		}
		if len(r.accepted) != 1 {
			t.Errorf("%d requests accepted, want only the first", len(r.accepted))
		}
	})
}

// TestAdminService_TransferLeadership_AsksAgainOnlyOnce has the host refuse the
// repeat twice and the target never take over: a refused repeat does not count,
// an accepted one is the last, and the wait ends in the timeout, not in the
// refusal.
func TestAdminService_TransferLeadership_AsksAgainOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests, accepted atomic.Int32
		host := &mockHost{
			getLeaderIDFn: func(uint64) (uint64, bool, error) { return 1, true, nil },
			requestLeaderTransferFn: func(context.Context, uint64, uint64) error {
				if n := requests.Add(1); n == 2 || n == 3 {
					return quicraft.ErrSystemBusy
				}
				accepted.Add(1)
				return nil
			},
		}
		svc := &AdminService{host: host, leaderTransferTimeout: time.Minute}

		err := svc.TransferLeadership(context.Background(), 1, 2)
		var lte *LeaderTransferTimeoutError
		if !errors.As(err, &lte) {
			t.Fatalf("got %T (%v), want *LeaderTransferTimeoutError", err, err)
		}
		if got, took := requests.Load(), accepted.Load(); got != 4 || took != 2 {
			t.Fatalf("RequestLeaderTransfer called %d times and accepted %d, want 4 and 2", got, took)
		}
	})
}

// TestAdminService_TransferLeadership_AsksAgainAfterARefusedRepeat has the host
// refuse the first repeat: the next one completes the transfer.
func TestAdminService_TransferLeadership_AsksAgainAfterARefusedRepeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int32
		var leader atomic.Uint64
		leader.Store(1)
		host := &mockHost{
			getLeaderIDFn: func(uint64) (uint64, bool, error) { return leader.Load(), true, nil },
			requestLeaderTransferFn: func(_ context.Context, _, to uint64) error {
				switch requests.Add(1) {
				case 1:
					return nil // the target ignores it
				case 2:
					return quicraft.ErrTransferInProgress
				}
				leader.Store(to)
				return nil
			},
		}
		if err := transferLeadership(t, &AdminService{host: host}, 1, 2); err != nil {
			t.Fatalf("TransferLeadership: %v", err)
		}
		if got := requests.Load(); got != 3 {
			t.Fatalf("RequestLeaderTransfer called %d times, want 3", got)
		}
	})
}

// TestAdminService_TransferLeadership_AsksNoOtherLeader has a third replica
// take over: this node no longer leads, so it does not repeat the request.
func TestAdminService_TransferLeadership_AsksNoOtherLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int32
		host := newTransferHost(func(uint64) (uint64, bool, error) { return 3, true, nil })
		request := host.requestLeaderTransferFn
		host.requestLeaderTransferFn = func(ctx context.Context, shardID, to uint64) error {
			requests.Add(1)
			return request(ctx, shardID, to)
		}
		err := transferLeadership(t, &AdminService{host: host}, 1, 2)
		var lte *LeaderTransferTimeoutError
		if !errors.As(err, &lte) {
			t.Fatalf("got %T (%v), want *LeaderTransferTimeoutError", err, err)
		}
		if got := requests.Load(); got != 1 {
			t.Fatalf("RequestLeaderTransfer called %d times, want 1", got)
		}
	})
}

func TestAdminService_TransferLeadership_ToCurrentLeader(t *testing.T) {
	// The host treats a transfer to itself as done; the first poll agrees.
	host := newTransferHost(func(uint64) (uint64, bool, error) { return 1, true, nil })
	if err := transferLeadership(t, NewAdminService(host), 1, 1); err != nil {
		t.Fatalf("TransferLeadership to the leader: %v", err)
	}
}

func TestAdminService_TransferLeadership_Timeout(t *testing.T) {
	// The target never takes over, as when it is stopped.
	host := newTransferHost(func(uint64) (uint64, bool, error) { return 1, true, nil })
	svc := &AdminService{host: host, leaderTransferTimeout: 50 * time.Millisecond}

	err := svc.TransferLeadership(context.Background(), 1, 3)
	var lte *LeaderTransferTimeoutError
	if !errors.As(err, &lte) {
		t.Fatalf("got %T (%v), want *LeaderTransferTimeoutError", err, err)
	}
	want := LeaderTransferTimeoutError{ShardID: 1, FromReplicaID: 1, ToReplicaID: 3, Timeout: 50 * time.Millisecond}
	if *lte != want {
		t.Fatalf("got %+v, want %+v", *lte, want)
	}
}

func TestAdminService_TransferLeadership_DefaultTimeout(t *testing.T) {
	// The bound is the shared default when none is set; a ctx that ends
	// first returns its own error rather than waiting it out.
	host := newTransferHost(func(uint64) (uint64, bool, error) { return 1, true, nil })
	svc := &AdminService{host: host}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	err := svc.TransferLeadership(ctx, 1, 3)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
}

func TestAdminService_TransferLeadership_ZeroTarget(t *testing.T) {
	called := false
	host := &mockHost{requestLeaderTransferFn: func(context.Context, uint64, uint64) error {
		called = true
		return nil
	}}

	err := transferLeadership(t, NewAdminService(host), 7, 0)
	var ure *UnknownReplicaError
	if !errors.As(err, &ure) || ure.ShardID != 7 || ure.ReplicaID != 0 {
		t.Fatalf("got %T (%v), want *UnknownReplicaError{ShardID: 7}", err, err)
	}
	if called {
		t.Fatal("RequestLeaderTransfer was called for replica 0")
	}
}

func TestAdminService_TransferLeadership_LeaderLookupFails(t *testing.T) {
	host := &mockHost{getLeaderIDFn: func(uint64) (uint64, bool, error) {
		return 0, false, quicraft.ErrShardNotFound
	}}

	err := transferLeadership(t, NewAdminService(host), 9, 2)
	var use *UnknownShardError
	if !errors.As(err, &use) || use.ShardID != 9 {
		t.Fatalf("got %T (%v), want *UnknownShardError{ShardID: 9}", err, err)
	}
}

func TestAdminService_TransferLeadership_RequestRefused(t *testing.T) {
	other := errors.New("engine busy")
	tests := []struct {
		name  string
		err   error
		check func(t *testing.T, err error)
	}{
		{
			name: "not leader",
			err:  &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "10.0.0.2:9100"},
			check: func(t *testing.T, err error) {
				var nle *NotLeaderError
				if !errors.As(err, &nle) || nle.LeaderID != 2 || nle.LeaderAddress != "10.0.0.2:9100" {
					t.Fatalf("got %T (%v), want *NotLeaderError naming replica 2", err, err)
				}
			},
		},
		{
			name: "unknown shard",
			err:  quicraft.ErrShardNotFound,
			check: func(t *testing.T, err error) {
				var use *UnknownShardError
				if !errors.As(err, &use) || use.ShardID != 1 {
					t.Fatalf("got %T (%v), want *UnknownShardError{ShardID: 1}", err, err)
				}
			},
		},
		{
			name: "unknown replica",
			err:  &quicraft.ReplicaNotFoundError{ShardID: 1, ReplicaID: 9},
			check: func(t *testing.T, err error) {
				var ure *UnknownReplicaError
				if !errors.As(err, &ure) || ure.ShardID != 1 || ure.ReplicaID != 9 {
					t.Fatalf("got %T (%v), want *UnknownReplicaError{1, 9}", err, err)
				}
			},
		},
		{
			name: "observer target",
			err:  &quicraft.InvalidMemberError{ShardID: 1, ReplicaID: 4, Reason: "leader transfer target is a non-voting observer"},
			check: func(t *testing.T, err error) {
				var lte *LeaderTransferTargetError
				if !errors.As(err, &lte) || lte.ReplicaID != 4 || !strings.Contains(lte.Reason, "observer") {
					t.Fatalf("got %T (%v), want *LeaderTransferTargetError for replica 4", err, err)
				}
			},
		},
		{
			name: "anything else",
			err:  other,
			check: func(t *testing.T, err error) {
				var me *MembershipError
				if !errors.As(err, &me) || me.Op != "transfer-leadership" || !errors.Is(err, other) {
					t.Fatalf("got %T (%v), want *MembershipError wrapping the cause", err, err)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			host := &mockHost{requestLeaderTransferFn: func(context.Context, uint64, uint64) error {
				return tc.err
			}}
			tc.check(t, transferLeadership(t, NewAdminService(host), 1, 2))
		})
	}
}

func TestTranslateLeaderTransferError_WrappedCauses(t *testing.T) {
	// The host's refusals arrive wrapped by the backend; the typed answer
	// must survive that.
	wrapped := &MembershipError{Op: "inner", Err: &quicraft.ReplicaNotFoundError{ShardID: 3, ReplicaID: 8}}
	var ure *UnknownReplicaError
	if err := translateLeaderTransferError(3, wrapped); !errors.As(err, &ure) || ure.ReplicaID != 8 {
		t.Fatalf("got %T (%v), want *UnknownReplicaError for replica 8", err, err)
	}

	wrapped = &MembershipError{Op: "inner", Err: quicraft.ErrShardNotFound}
	var use *UnknownShardError
	if err := translateLeaderTransferError(5, wrapped); !errors.As(err, &use) || use.ShardID != 5 {
		t.Fatalf("got %T (%v), want *UnknownShardError{ShardID: 5}", err, err)
	}
}

func TestTranslateLeaderTransferError_NotLeaderIsNotMembership(t *testing.T) {
	err := translateLeaderTransferError(1, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 3})
	var me *MembershipError
	if errors.As(err, &me) {
		t.Fatalf("NotLeaderError was wrapped as MembershipError: %v", err)
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.ShardID != 1 || nle.LeaderID != 3 {
		t.Fatalf("got %T (%v), want *NotLeaderError{1, 3}", err, err)
	}
}

func TestAwaitLeaderTransfer_SettlesOnFirstPoll(t *testing.T) {
	timeoutErr := &LeaderTransferTimeoutError{Timeout: time.Hour}
	err := awaitLeaderTransfer(context.Background(),
		func() (uint64, bool, error) { return 2, true, nil },
		func(id uint64) bool { return id == 2 },
		nil, nil,
		timeoutErr)
	if err != nil {
		t.Fatalf("awaitLeaderTransfer: %v", err)
	}
}

func TestAwaitLeaderTransfer_ReturnsTheGivenTimeoutError(t *testing.T) {
	timeoutErr := &LeaderTransferTimeoutError{ShardID: 4, FromReplicaID: 1, Timeout: 20 * time.Millisecond}
	err := awaitLeaderTransfer(context.Background(),
		func() (uint64, bool, error) { return 1, true, nil },
		func(id uint64) bool { return id != 1 },
		nil, nil,
		timeoutErr)
	if err != timeoutErr {
		t.Fatalf("got %v, want the timeout error it was given", err)
	}
}

func TestAwaitLeaderTransfer_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := awaitLeaderTransfer(ctx,
		func() (uint64, bool, error) { return 0, false, errors.New("no leader") },
		func(uint64) bool { return true },
		nil, nil,
		&LeaderTransferTimeoutError{Timeout: time.Hour})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestLeaderTransferErrors_Messages(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{
			&LeaderTransferTimeoutError{ShardID: 5, FromReplicaID: 1, Timeout: 5 * time.Second},
			"service: shard 5: leadership transfer away from replica 1 did not complete after 5s",
		},
		{
			&LeaderTransferTimeoutError{ShardID: 5, FromReplicaID: 1, ToReplicaID: 3, Timeout: 5 * time.Second},
			"service: shard 5: leadership transfer away from replica 1 to replica 3 did not complete after 5s",
		},
		{&UnknownShardError{ShardID: 9}, "service: shard 9 is not loaded on this host"},
		{&UnknownReplicaError{ShardID: 1, ReplicaID: 9}, "service: shard 1 has no replica 9"},
		{
			&LeaderTransferTargetError{ShardID: 1, ReplicaID: 4, Reason: "it is a witness"},
			"service: shard 1: replica 4 cannot take leadership: it is a witness",
		},
		{&LeaderTransferUnsupportedError{}, "service: this admin service does not support leadership transfer"},
	}
	for _, tc := range tests {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%T.Error() = %q, want %q", tc.err, got, tc.want)
		}
	}
}
