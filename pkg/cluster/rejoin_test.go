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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// fakeRejoinHost records the calls RejoinFromGroup makes, in order, and
// fails the step a test names.
type fakeRejoinHost struct {
	calls     []string
	stopErr   error
	removeErr map[uint64]error
	startErr  error
	clearErr  error

	startMembers map[uint64]string
	startJoin    bool
	startCfg     quicraftconfig.Config

	// running is the replica the host runs for each loaded shard, and
	// durable the shard/replica pairs whose Raft record its LogDB holds; a
	// successful StartShard sets both, a SyncRemoveData clears the record.
	running map[uint64]uint64
	durable map[[2]uint64]bool
	infoErr error
}

func (f *fakeRejoinHost) ShardInfo(shardID uint64) (*quicraft.ShardInfo, error) {
	if f.infoErr != nil {
		return nil, f.infoErr
	}
	id, ok := f.running[shardID]
	if !ok {
		return nil, quicraft.ErrShardNotFound
	}
	return &quicraft.ShardInfo{ShardID: shardID, ReplicaID: id}, nil
}

func (f *fakeRejoinHost) HasNodeInfo(shardID, replicaID uint64) bool {
	return f.durable[[2]uint64{shardID, replicaID}]
}

func (f *fakeRejoinHost) StopShard(shardID uint64) error {
	f.calls = append(f.calls, fmt.Sprintf("stop %d", shardID))
	if f.stopErr == nil {
		delete(f.running, shardID)
	}
	return f.stopErr
}

func (f *fakeRejoinHost) SyncRemoveData(_ context.Context, shardID, replicaID uint64) error {
	f.calls = append(f.calls, fmt.Sprintf("remove %d/%d", shardID, replicaID))
	if err := f.removeErr[replicaID]; err != nil {
		return err
	}
	delete(f.durable, [2]uint64{shardID, replicaID})
	return nil
}

func (f *fakeRejoinHost) StartShard(members map[uint64]string, join bool, _ sm.CreateFunc, cfg quicraftconfig.Config) error {
	f.calls = append(f.calls, fmt.Sprintf("start %d/%d", cfg.ShardID, cfg.ReplicaID))
	f.startMembers = members
	f.startJoin = join
	f.startCfg = cfg
	if f.startErr != nil {
		return f.startErr
	}
	if f.running == nil {
		f.running = map[uint64]uint64{}
		f.durable = map[[2]uint64]bool{}
	}
	f.running[cfg.ShardID] = cfg.ReplicaID
	f.durable[[2]uint64{cfg.ShardID, cfg.ReplicaID}] = true
	return nil
}

// clearApp is the RejoinClearAppStore the tests pass; it records its call in
// the same sequence as the host's.
func (f *fakeRejoinHost) clearApp(_ context.Context, shardID uint64) error {
	f.calls = append(f.calls, fmt.Sprintf("clear-app %d", shardID))
	return f.clearErr
}

// rejoinIdentity is a well-formed member identity (ValidateMemberIdentity)
// distinct per seed.
func rejoinIdentity(seed byte) string {
	return "spki:" + strings.Repeat(fmt.Sprintf("%02x", seed), 32)
}

func rejoinConfig() quicraftconfig.Config {
	return quicraftconfig.Config{
		ShardID:          7,
		ReplicaID:        12,
		MemberIdentities: map[uint64]string{1: rejoinIdentity(0xa1), 2: rejoinIdentity(0xb2), 12: rejoinIdentity(0xc3)},
	}
}

func TestRejoinFromGroupRefusesBeforeTouchingTheHost(t *testing.T) {
	noIdentities := rejoinConfig()
	noIdentities.MemberIdentities = nil
	selfOnly := rejoinConfig()
	selfOnly.MemberIdentities = map[uint64]string{12: rejoinIdentity(0xc3)}
	othersUnnamed := rejoinConfig()
	othersUnnamed.MemberIdentities = map[uint64]string{1: "", 12: rejoinIdentity(0xc3)}
	zeroAnchor := rejoinConfig()
	zeroAnchor.MemberIdentities = map[uint64]string{0: rejoinIdentity(0xa1), 12: rejoinIdentity(0xc3)}
	malformedAnchor := rejoinConfig()
	malformedAnchor.MemberIdentities = map[uint64]string{1: "node-a", 2: "spki:abcd", 12: rejoinIdentity(0xc3)}
	discardedAnchor := rejoinConfig()
	discardedAnchor.ReplicaID = 5
	discardedAnchor.MemberIdentities = map[uint64]string{4: rejoinIdentity(0xd4)}

	cases := []struct {
		name    string
		discard []uint64
		cfg     quicraftconfig.Config
		want    error
	}{
		{name: "nothing discarded", discard: nil, cfg: rejoinConfig(), want: ErrRejoinNothingDiscarded},
		{name: "empty discard list", discard: []uint64{}, cfg: rejoinConfig(), want: ErrRejoinNothingDiscarded},
		{name: "no member identities", discard: []uint64{3}, cfg: noIdentities, want: ErrRejoinNoMemberIdentities},
		{name: "identities name only the rejoining replica", discard: []uint64{3}, cfg: selfOnly, want: ErrRejoinSelfOnlyIdentities},
		{name: "identities name no other member's identity", discard: []uint64{3}, cfg: othersUnnamed, want: ErrRejoinSelfOnlyIdentities},
		{name: "the only other member is replica ID 0", discard: []uint64{3}, cfg: zeroAnchor, want: ErrRejoinSelfOnlyIdentities},
		{name: "the other members' identities are malformed", discard: []uint64{3}, cfg: malformedAnchor, want: ErrRejoinSelfOnlyIdentities},
		{name: "the only other member is a discarded replica", discard: []uint64{4}, cfg: discardedAnchor, want: ErrRejoinSelfOnlyIdentities},
		{name: "discard names the new replica", discard: []uint64{3, 12}, cfg: rejoinConfig(), want: ErrRejoinSameReplicaID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &fakeRejoinHost{}
			err := RejoinFromGroup(context.Background(), h, tc.discard, h.clearApp, nil, tc.cfg)
			if !errors.Is(err, tc.want) {
				t.Fatalf("RejoinFromGroup error = %v, want %v", err, tc.want)
			}
			if len(h.calls) != 0 {
				t.Fatalf("a refused rejoin touched the host: %v", h.calls)
			}
		})
	}
}

// TestRejoinFromGroupRefusesWithoutAppStoreClear: a rejoin that cannot clear
// the application's store is refused before the host is touched, so no
// rolled-back store survives a rejoin.
func TestRejoinFromGroupRefusesWithoutAppStoreClear(t *testing.T) {
	h := &fakeRejoinHost{}
	err := RejoinFromGroup(context.Background(), h, []uint64{3}, nil, nil, rejoinConfig())
	if !errors.Is(err, ErrRejoinNoAppStoreClear) {
		t.Fatalf("RejoinFromGroup error = %v, want %v", err, ErrRejoinNoAppStoreClear)
	}
	if len(h.calls) != 0 {
		t.Fatalf("a refused rejoin touched the host: %v", h.calls)
	}
}

func TestRejoinFromGroupStopsDiscardsThenJoins(t *testing.T) {
	cases := []struct {
		name    string
		stopErr error
	}{
		{name: "shard running", stopErr: nil},
		{name: "shard not loaded", stopErr: fmt.Errorf("wrapped: %w", quicraft.ErrShardNotFound)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &fakeRejoinHost{stopErr: tc.stopErr}
			cfg := rejoinConfig()
			if err := RejoinFromGroup(context.Background(), h, []uint64{3, 4}, h.clearApp, nil, cfg); err != nil {
				t.Fatalf("RejoinFromGroup: %v", err)
			}
			want := []string{"stop 7", "remove 7/3", "remove 7/4", "clear-app 7", "start 7/12"}
			if !reflect.DeepEqual(h.calls, want) {
				t.Fatalf("host calls = %v, want %v", h.calls, want)
			}
			if !h.startJoin || h.startMembers != nil {
				t.Fatalf("StartShard(members=%v, join=%v), want a join with no initial members", h.startMembers, h.startJoin)
			}
			if !reflect.DeepEqual(h.startCfg.MemberIdentities, cfg.MemberIdentities) {
				t.Fatalf("StartShard identities = %v, want %v", h.startCfg.MemberIdentities, cfg.MemberIdentities)
			}
		})
	}
}

// TestRejoinFromGroupRetryAfterSuccessIsNoOp: a second call with the same
// arguments, after one that succeeded, finds the new replica running (or its
// durable record) and leaves the host untouched, so a retry cannot wipe the
// state the group streamed to the rejoined replica.
func TestRejoinFromGroupRetryAfterSuccessIsNoOp(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(h *fakeRejoinHost)
		want    error
	}{
		{name: "the new replica runs", prepare: func(*fakeRejoinHost) {}},
		// After a restart the record alone is not a finished rejoin: the
		// caller is told to request a fresh admission.
		{name: "the new replica is stopped but its record is durable", prepare: func(h *fakeRejoinHost) { delete(h.running, 7) }, want: ErrRejoinNeedsAdmission},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &fakeRejoinHost{}
			cfg := rejoinConfig()
			if err := RejoinFromGroup(context.Background(), h, []uint64{3, 4}, h.clearApp, nil, cfg); err != nil {
				t.Fatalf("first RejoinFromGroup: %v", err)
			}
			tc.prepare(h)
			h.calls = nil
			if err := RejoinFromGroup(context.Background(), h, []uint64{3, 4}, h.clearApp, nil, cfg); !errors.Is(err, tc.want) {
				t.Fatalf("retried RejoinFromGroup = %v, want %v", err, tc.want)
			}
			if len(h.calls) != 0 {
				t.Fatalf("a retried rejoin touched the host: %v", h.calls)
			}
		})
	}

	// A host that runs the shard as another replica still rejoins.
	h := &fakeRejoinHost{running: map[uint64]uint64{7: 3}, durable: map[[2]uint64]bool{{7, 3}: true}}
	if err := RejoinFromGroup(context.Background(), h, []uint64{3}, h.clearApp, nil, rejoinConfig()); err != nil {
		t.Fatalf("RejoinFromGroup over replica 3: %v", err)
	}
	if want := []string{"stop 7", "remove 7/3", "clear-app 7", "start 7/12"}; !reflect.DeepEqual(h.calls, want) {
		t.Fatalf("host calls = %v, want %v", h.calls, want)
	}

	// A ShardInfo failure other than an unloaded shard is returned untouched.
	readFail := errors.New("host closed")
	h = &fakeRejoinHost{infoErr: readFail}
	if err := RejoinFromGroup(context.Background(), h, []uint64{3}, h.clearApp, nil, rejoinConfig()); !errors.Is(err, readFail) {
		t.Fatalf("RejoinFromGroup error = %v, want %v", err, readFail)
	}
	if len(h.calls) != 0 {
		t.Fatalf("a failed read touched the host: %v", h.calls)
	}
}

// A host running the group as a replica that is neither the rejoining one
// nor named in discard (a newer replacement a delayed retry reaches) is
// refused before anything is stopped, discarded or cleared.
func TestRejoinFromGroupRefusesARunningReplicaNotDiscarded(t *testing.T) {
	h := &fakeRejoinHost{running: map[uint64]uint64{7: 9}, durable: map[[2]uint64]bool{{7, 9}: true}}
	err := RejoinFromGroup(context.Background(), h, []uint64{4}, h.clearApp, nil, rejoinConfig())
	if !errors.Is(err, ErrRejoinRunningNotDiscarded) {
		t.Fatalf("RejoinFromGroup error = %v, want ErrRejoinRunningNotDiscarded", err)
	}
	if len(h.calls) != 0 {
		t.Fatalf("a refused rejoin touched the host: %v", h.calls)
	}
	if h.running[7] != 9 || !h.durable[[2]uint64{7, 9}] {
		t.Fatal("the running replica was changed")
	}
}

// Concurrent rejoins of one group on one host run the stop, discard and
// start sequence once; the others find the new replica running.
func TestRejoinFromGroupConcurrentCallsRunOnce(t *testing.T) {
	h := &fakeRejoinHost{running: map[uint64]uint64{7: 3}, durable: map[[2]uint64]bool{{7, 3}: true}}
	const callers = 8
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- RejoinFromGroup(context.Background(), h, []uint64{3}, h.clearApp, nil, rejoinConfig())
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("RejoinFromGroup: %v", err)
		}
	}
	if want := []string{"stop 7", "remove 7/3", "clear-app 7", "start 7/12"}; !reflect.DeepEqual(h.calls, want) {
		t.Fatalf("host calls = %v, want exactly one sequence %v", h.calls, want)
	}
}

// A discarded replica named in the identities beside a valid surviving peer
// is not handed to StartShard as a bootstrap anchor.
func TestRejoinFromGroupDropsDiscardedAnchors(t *testing.T) {
	h := &fakeRejoinHost{}
	cfg := rejoinConfig()
	cfg.MemberIdentities = map[uint64]string{4: rejoinIdentity(0xd4), 2: rejoinIdentity(0xb2), 12: rejoinIdentity(0xc3)}
	if err := RejoinFromGroup(context.Background(), h, []uint64{4}, h.clearApp, nil, cfg); err != nil {
		t.Fatalf("RejoinFromGroup: %v", err)
	}
	want := map[uint64]string{2: rejoinIdentity(0xb2), 12: rejoinIdentity(0xc3)}
	if !reflect.DeepEqual(h.startCfg.MemberIdentities, want) {
		t.Fatalf("StartShard identities = %v, want %v", h.startCfg.MemberIdentities, want)
	}
	if _, ok := cfg.MemberIdentities[4]; !ok {
		t.Fatal("RejoinFromGroup changed the caller's identities map")
	}
}

// A startup configuration quicraft refuses is refused before the local
// state is discarded.
func TestRejoinFromGroupValidatesConfigBeforeDiscarding(t *testing.T) {
	h := &fakeRejoinHost{running: map[uint64]uint64{7: 3}, durable: map[[2]uint64]bool{{7, 3}: true}}
	cfg := rejoinConfig()
	cfg.DataDir = "relative/dir"
	if err := RejoinFromGroup(context.Background(), h, []uint64{3}, h.clearApp, nil, cfg); err == nil {
		t.Fatal("RejoinFromGroup accepted a relative DataDir")
	}
	if len(h.calls) != 0 {
		t.Fatalf("an invalid config touched the host: %v", h.calls)
	}
}

func TestRejoinFromGroupStopsAtTheFailedStep(t *testing.T) {
	stopFail := errors.New("stop failed")
	removeFail := errors.New("remove failed")
	startFail := errors.New("start failed")
	clearFail := errors.New("clear failed")

	cases := []struct {
		name      string
		host      *fakeRejoinHost
		want      error
		wantCalls []string
	}{
		{
			name:      "stop fails",
			host:      &fakeRejoinHost{stopErr: stopFail},
			want:      stopFail,
			wantCalls: []string{"stop 7"},
		},
		{
			name:      "second discard fails",
			host:      &fakeRejoinHost{removeErr: map[uint64]error{4: removeFail}},
			want:      removeFail,
			wantCalls: []string{"stop 7", "remove 7/3", "remove 7/4"},
		},
		{
			name:      "clearing the application store fails",
			host:      &fakeRejoinHost{clearErr: clearFail},
			want:      clearFail,
			wantCalls: []string{"stop 7", "remove 7/3", "remove 7/4", "clear-app 7"},
		},
		{
			name:      "join fails",
			host:      &fakeRejoinHost{startErr: startFail},
			want:      startFail,
			wantCalls: []string{"stop 7", "remove 7/3", "remove 7/4", "clear-app 7", "start 7/12"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := RejoinFromGroup(context.Background(), tc.host, []uint64{3, 4}, tc.host.clearApp, nil, rejoinConfig())
			if !errors.Is(err, tc.want) {
				t.Fatalf("RejoinFromGroup error = %v, want %v", err, tc.want)
			}
			if !reflect.DeepEqual(tc.host.calls, tc.wantCalls) {
				t.Fatalf("host calls = %v, want %v", tc.host.calls, tc.wantCalls)
			}
		})
	}
}
