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
	"errors"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
)

const (
	followerAddLeaderID   = 2
	followerAddLeaderAddr = "10.0.0.2:9100"
)

// slowGateHost is replica 1 of shard 1. Its gate's reads and its release
// claim, which go to the store under the gate's own timers and not the
// request's, last until the request's context has ended: the worst a slow
// store does to a member add.
type slowGateHost struct {
	*mockHost
	ctx      context.Context
	admitted int
	claimed  int
}

var _ configBoundAdmitter = (*slowGateHost)(nil)

func (h *slowGateHost) AdmitReplicaAt(uint64, string) (featuregate.ConfigBinding, error) {
	h.admitted++
	return featuregate.ConfigBinding{ConfigChangeID: 1, Required: true}, nil
}

func (h *slowGateHost) CheckConfigBinding(uint64, featuregate.ConfigBinding) error { return nil }

func (h *slowGateHost) ProposeBound(_ context.Context, _ uint64, _ featuregate.ConfigBinding, propose func(<-chan struct{}) (<-chan struct{}, error)) error {
	h.claimed++
	<-h.ctx.Done()
	_, err := propose(featuregate.Unfenced)
	return err
}

// followerAddInfo reports this host as replica 1 of shard 1, with nodes as
// the addresses of the shard's members.
func followerAddInfo(nodes map[uint64]string) func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	return func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
		return &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{{ShardID: 1, ReplicaID: 1, Nodes: nodes}}}
	}
}

// memberAddOps are the membership changes that add a replica, the ones that
// pass the release gate.
func memberAddOps(t *testing.T) []membershipOp {
	t.Helper()
	var adds []membershipOp
	for _, op := range membershipOps() {
		if op.name == "add" || op.name == "add-observer" {
			adds = append(adds, op)
		}
	}
	if len(adds) != 2 {
		t.Fatalf("found %d member add operations, want 2", len(adds))
	}
	return adds
}

// TestAdminService_FollowerAddNamesTheLeader: a member add sent to a follower
// is answered with a *NotLeaderError naming the leader, which every transport
// forwards, before the gate spends the request's time on it. go-quicraft
// answers a request whose context has ended with a timeout, not with its
// leader, so an add that reached it late was never forwarded and was lost
// (go-qrdb#3796).
func TestAdminService_FollowerAddNamesTheLeader(t *testing.T) {
	for _, op := range memberAddOps(t) {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			host := &slowGateHost{ctx: ctx, mockHost: &mockHost{
				getLeaderIDFn:     func(uint64) (uint64, bool, error) { return followerAddLeaderID, true, nil },
				getNodeHostInfoFn: followerAddInfo(map[uint64]string{1: "10.0.0.1:9100", followerAddLeaderID: followerAddLeaderAddr}),
			}}
			proposals := 0
			// The order go-quicraft's requestConfigChange checks in.
			op.wire(host.mockHost, func() (*quicraft.RequestState, error) {
				proposals++
				if ctx.Err() != nil {
					return nil, quicraft.ErrTimeout
				}
				return nil, &quicraft.NotLeaderError{ShardID: 1, LeaderID: followerAddLeaderID, LeaderAddress: followerAddLeaderAddr}
			})

			err := op.call(ctx, NewAdminService(host).(*AdminService))
			var nle *NotLeaderError
			if !errors.As(err, &nle) {
				t.Fatalf("%s on a follower: want *NotLeaderError, got %T: %v", op.name, err, err)
			}
			want := NotLeaderError{ShardID: 1, LeaderID: followerAddLeaderID, LeaderAddress: followerAddLeaderAddr}
			if *nle != want {
				t.Fatalf("%s refusal = %+v, want %+v", op.name, *nle, want)
			}
			if host.admitted != 0 || host.claimed != 0 || proposals != 0 {
				t.Fatalf("%s on a follower admitted %d, claimed %d and proposed %d times, want none",
					op.name, host.admitted, host.claimed, proposals)
			}
		})
	}
}

// TestAdminService_AddProposesWhereTheLeaderIsNotElsewhere: the early refusal
// answers only for a leader it can name. The leader itself proposes, and a
// leader with no known address is left to go-quicraft's own refusal.
func TestAdminService_AddProposesWhereTheLeaderIsNotElsewhere(t *testing.T) {
	cases := []struct {
		name     string
		leaderID uint64
		info     func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo
	}{
		{"this node leads", 1, followerAddInfo(map[uint64]string{1: "10.0.0.1:9100"})},
		{"leader address unknown", followerAddLeaderID, followerAddInfo(nil)},
		{"shard not reported", followerAddLeaderID, func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{}
		}},
		{"no host info", followerAddLeaderID, func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo { return nil }},
	}
	for _, op := range memberAddOps(t) {
		for _, tc := range cases {
			t.Run(op.name+"/"+tc.name, func(t *testing.T) {
				host := &mockHost{
					getLeaderIDFn:     func(uint64) (uint64, bool, error) { return tc.leaderID, true, nil },
					getNodeHostInfoFn: tc.info,
				}
				proposals := 0
				op.wire(host, func() (*quicraft.RequestState, error) {
					proposals++
					return newCompletedRequestState(quicraft.RequestResult{}), nil
				})
				if err := op.call(context.Background(), withSystemNodes(t, NewAdminService(host), leaderWaitTestNodes()...)); err != nil {
					t.Fatalf("%s: %v", op.name, err)
				}
				if proposals != 1 {
					t.Fatalf("%s proposed %d times, want 1", op.name, proposals)
				}
			})
		}
	}
}
