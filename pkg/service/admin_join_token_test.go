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
	"math"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

func TestAdminService_MintJoinToken_NotConfigured(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	_, _, err := svc.(*AdminService).MintJoinToken(context.Background(), "node-1", time.Hour, false)
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("MintJoinToken with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

func TestAdminService_MintJoinToken_WithStateOption(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	token, expiresAt, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour, false)
	if err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	if token == "" {
		t.Fatal("MintJoinToken returned an empty token")
	}
	if !expiresAt.After(time.Now()) {
		t.Fatalf("expiresAt = %v, want a future time", expiresAt)
	}

	// The token is single-use: a second presentation is refused.
	boundURI, err := clusterenroll.ConsumeJoinToken(context.Background(), store, "test.cluster", token)
	if err != nil {
		t.Fatalf("ConsumeJoinToken (first use): %v", err)
	}
	if boundURI == "" {
		t.Fatal("ConsumeJoinToken returned an empty bound identity")
	}
	if _, err := clusterenroll.ConsumeJoinToken(context.Background(), store, "test.cluster", token); err == nil {
		t.Fatal("ConsumeJoinToken (second use) succeeded, want refusal")
	}
}

func TestAdminService_MintJoinToken_SetAfterConstruction(t *testing.T) {
	// Mirrors cmd/qrdbd's actual call pattern: AdminService is constructed
	// before the replicated KV store exists, and SetClusterJoinTokenStore
	// binds the store once it does.
	svc := NewAdminService(&mockHost{})
	admin := svc.(*AdminService)
	if _, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour, false); err == nil {
		t.Fatal("MintJoinToken before SetClusterJoinTokenStore succeeded, want *ClusterJoinTokenNotConfiguredError")
	}

	store := kvstore.NewMemoryKVStore()
	admin.SetClusterJoinTokenStore(store, "test.cluster")
	if _, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour, false); err != nil {
		t.Fatalf("MintJoinToken after SetClusterJoinTokenStore: %v", err)
	}
}

func TestAdminService_MintJoinToken_InvalidTTLSurfacesTypedError(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	_, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Millisecond, false)
	var ttlErr *clusterenroll.JoinTokenTTLError
	if !errors.As(err, &ttlErr) {
		t.Fatalf("MintJoinToken with a too-short TTL = %v, want *clusterenroll.JoinTokenTTLError", err)
	}
}

// TestParseJoinTokenTTLSeconds covers every transport's conversion of a
// wire-supplied ttl_seconds int64 to a time.Duration: the ordinary range,
// the zero "use the default" convention, a negative value (converted,
// NOT collapsed to the default -- clusterenroll.MintJoinToken is what
// refuses it, identically for every transport that calls through here),
// exactly at the overflow boundary on both sides, and just past it.
func TestParseJoinTokenTTLSeconds(t *testing.T) {
	cases := []struct {
		name       string
		ttlSeconds int64
		want       time.Duration
		wantErr    bool
	}{
		{name: "ordinary value", ttlSeconds: 3600, want: time.Hour},
		{name: "zero means use the default", ttlSeconds: 0, want: 0},
		{name: "negative converts, does not default", ttlSeconds: -1, want: -time.Second},
		{name: "exactly at the overflow boundary", ttlSeconds: MaxJoinTokenTTLSeconds, want: time.Duration(MaxJoinTokenTTLSeconds) * time.Second},
		{name: "one second past the boundary overflows", ttlSeconds: MaxJoinTokenTTLSeconds + 1, wantErr: true},
		{name: "math.MaxInt64 overflows", ttlSeconds: math.MaxInt64, wantErr: true},
		{name: "exactly at the negative overflow boundary", ttlSeconds: -MaxJoinTokenTTLSeconds, want: -time.Duration(MaxJoinTokenTTLSeconds) * time.Second},
		{name: "one second past the negative boundary overflows", ttlSeconds: -MaxJoinTokenTTLSeconds - 1, wantErr: true},
		{name: "math.MinInt64 overflows", ttlSeconds: math.MinInt64, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseJoinTokenTTLSeconds(tc.ttlSeconds)
			if tc.wantErr {
				var overflow *JoinTokenTTLOverflowError
				if !errors.As(err, &overflow) {
					t.Fatalf("ParseJoinTokenTTLSeconds(%d) = %v, want *JoinTokenTTLOverflowError", tc.ttlSeconds, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseJoinTokenTTLSeconds(%d): %v", tc.ttlSeconds, err)
			}
			if got != tc.want {
				t.Fatalf("ParseJoinTokenTTLSeconds(%d) = %v, want %v", tc.ttlSeconds, got, tc.want)
			}
		})
	}
}

// TestAdminService_MintJoinToken_NegativeTTLSecondsRefusedEndToEnd proves
// every transport -- which all convert ttl_seconds through
// ParseJoinTokenTTLSeconds before calling AdminService.MintJoinToken --
// sees the IDENTICAL refusal for a negative ttl_seconds: ParseJoinTokenTTLSeconds
// converts rather than defaults it, and clusterenroll.MintJoinToken is what
// actually refuses the resulting negative duration.
func TestAdminService_MintJoinToken_NegativeTTLSecondsRefusedEndToEnd(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	ttl, err := ParseJoinTokenTTLSeconds(-5)
	if err != nil {
		t.Fatalf("ParseJoinTokenTTLSeconds(-5): %v", err)
	}
	if ttl != -5*time.Second {
		t.Fatalf("ParseJoinTokenTTLSeconds(-5) = %v, want -5s", ttl)
	}

	_, _, err = admin.MintJoinToken(context.Background(), "node-1", ttl, false)
	var ttlErr *clusterenroll.JoinTokenTTLError
	if !errors.As(err, &ttlErr) {
		t.Fatalf("MintJoinToken with a negative ttl_seconds = %v, want *clusterenroll.JoinTokenTTLError", err)
	}
}

// TestParseJoinTokenTTLSeconds_NeverWrapsNegative proves the specific
// failure mode this guards against cannot happen: every ttlSeconds this
// function accepts (does not refuse) converts to a NON-NEGATIVE duration,
// never a value that silently wrapped around int64.
func TestParseJoinTokenTTLSeconds_NeverWrapsNegative(t *testing.T) {
	for _, ttlSeconds := range []int64{0, 1, time.Hour.Nanoseconds() / int64(time.Second), MaxJoinTokenTTLSeconds} {
		got, err := ParseJoinTokenTTLSeconds(ttlSeconds)
		if err != nil {
			t.Fatalf("ParseJoinTokenTTLSeconds(%d): %v", ttlSeconds, err)
		}
		if got < 0 {
			t.Fatalf("ParseJoinTokenTTLSeconds(%d) = %v, a wrapped negative duration", ttlSeconds, got)
		}
	}
}

func TestAdminService_RetireJoinIdentity_NotConfigured(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	err := svc.(*AdminService).RetireJoinIdentity(context.Background(), "node-1", "")
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("RetireJoinIdentity with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

func TestAdminService_RetireJoinIdentity_WithStateOption(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	if err := admin.RetireJoinIdentity(context.Background(), "node-1", "compromised key"); err != nil {
		t.Fatalf("RetireJoinIdentity: %v", err)
	}

	// The SAME join-identity ledger MintJoinToken consults now refuses it.
	_, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour, false)
	var retired *clusterenroll.RetiredJoinIdentityError
	if !errors.As(err, &retired) {
		t.Fatalf("MintJoinToken for a retired identity = %v, want *clusterenroll.RetiredJoinIdentityError", err)
	}
}

func TestAdminService_RetireJoinIdentity_SetAfterConstruction(t *testing.T) {
	// Mirrors cmd/qrdbd's actual call pattern: AdminService is constructed
	// before the replicated KV store exists, and SetClusterJoinTokenStore
	// binds the store once it does -- the SAME call MintJoinToken uses, so
	// RetireJoinIdentity needs no separate wiring.
	svc := NewAdminService(&mockHost{})
	admin := svc.(*AdminService)
	if err := admin.RetireJoinIdentity(context.Background(), "node-1", ""); err == nil {
		t.Fatal("RetireJoinIdentity before SetClusterJoinTokenStore succeeded, want *ClusterJoinTokenNotConfiguredError")
	}

	store := kvstore.NewMemoryKVStore()
	admin.SetClusterJoinTokenStore(store, "test.cluster")
	if err := admin.RetireJoinIdentity(context.Background(), "node-1", ""); err != nil {
		t.Fatalf("RetireJoinIdentity after SetClusterJoinTokenStore: %v", err)
	}
}

func TestAdminService_RetireJoinIdentity_InvalidIdentitySurfacesTypedError(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	err := admin.RetireJoinIdentity(context.Background(), "", "")
	var invalid *clusterenroll.InvalidJoinIdentityError
	if !errors.As(err, &invalid) {
		t.Fatalf("RetireJoinIdentity with an empty node id = %v, want *clusterenroll.InvalidJoinIdentityError", err)
	}
}

var _ JoinIdentityRetirer = (*AdminService)(nil)

func TestAdminService_ListPendingJoinRequests_NotConfiguredIsEmpty(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	reviewer := svc.(JoinRequestReviewer)
	pending, err := reviewer.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests with no store configured = %v, want no error", err)
	}
	if pending == nil || len(pending) != 0 {
		t.Fatalf("ListPendingJoinRequests with no store configured = %#v, want an empty non-nil list", pending)
	}
	// Approve still needs a store: the typed not-configured error stays.
	err = reviewer.ApproveJoinRequest(context.Background(), "some-id", "node-1", false)
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("ApproveJoinRequest with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

func TestAdminService_JoinRequestReviewer_ApproveThenList(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	reviewer := svc.(JoinRequestReviewer)

	rec, err := clusterenroll.SubmitPendingJoinRequest(context.Background(), store, &clusterenroll.JoinRequest{CSRDER: []byte("csr-bytes")}, 0)
	if err != nil {
		t.Fatalf("SubmitPendingJoinRequest: %v", err)
	}

	pending, err := reviewer.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests: %v", err)
	}
	if len(pending) != 1 || pending[0].ID != rec.ID {
		t.Fatalf("ListPendingJoinRequests = %+v, want exactly one entry with ID %q", pending, rec.ID)
	}

	if err := reviewer.ApproveJoinRequest(context.Background(), rec.ID, "node-7", false); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}

	// Approved: no longer in the pending list (the list is "awaiting a
	// decision", not a full history).
	pending, err = reviewer.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests after approval: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("ListPendingJoinRequests after approval = %+v, want none", pending)
	}
}

func TestAdminService_JoinRequestReviewer_Reject(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	reviewer := svc.(JoinRequestReviewer)

	rec, err := clusterenroll.SubmitPendingJoinRequest(context.Background(), store, &clusterenroll.JoinRequest{CSRDER: []byte("csr-bytes-2")}, 0)
	if err != nil {
		t.Fatalf("SubmitPendingJoinRequest: %v", err)
	}

	if err := reviewer.RejectJoinRequest(context.Background(), rec.ID, "unrecognized source"); err != nil {
		t.Fatalf("RejectJoinRequest: %v", err)
	}

	// A second decision on the same (now-decided) request is refused.
	err = reviewer.RejectJoinRequest(context.Background(), rec.ID, "again")
	var notFound *clusterenroll.PendingJoinRequestNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("RejectJoinRequest on an already-decided entry = %v, want *clusterenroll.PendingJoinRequestNotFoundError", err)
	}
}

func TestAdminService_ApproveJoinRequest_NotConfigured(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	reviewer := svc.(JoinRequestReviewer)
	err := reviewer.ApproveJoinRequest(context.Background(), "some-id", "node-1", false)
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("ApproveJoinRequest with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

// electingLeader is a leader resolver for a shard in the middle of an
// election: it reports no leader for the first unknownFor lookups and
// replica 2 from then on.
type electingLeader struct {
	unknownFor int
	calls      int
}

func (e *electingLeader) LeaderID(uint64) (uint64, bool, error) {
	e.calls++
	if e.calls <= e.unknownFor {
		return 0, false, nil
	}
	return 2, true, nil
}

func (e *electingLeader) known() bool { return e.calls > e.unknownFor }

// membershipOp is one AdminService membership change, with the mockHost
// hook it proposes through.
type membershipOp struct {
	name string
	// wire installs propose as the host hook this op proposes through.
	wire func(h *mockHost, propose func() (*quicraft.RequestState, error))
	call func(ctx context.Context, svc *AdminService) error
}

const leaderWaitTestIdentity = "spki:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// leaderWaitTestNodes are the nodes membershipOps give a vote.
func leaderWaitTestNodes() []systemNodeRecord {
	return []systemNodeRecord{{4, "10.0.0.4:9100", leaderWaitTestIdentity}, {3, "10.0.0.3:9100", testIdentity(3)}}
}

func membershipOps() []membershipOp {
	return []membershipOp{
		{
			name: "add",
			wire: func(h *mockHost, propose func() (*quicraft.RequestState, error)) {
				h.requestAddNodeFn = func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) { return propose() }
			},
			call: func(ctx context.Context, svc *AdminService) error {
				return svc.AddMember(ctx, 1, 4, "10.0.0.4:9100", leaderWaitTestIdentity)
			},
		},
		{
			name: "add-observer",
			wire: func(h *mockHost, propose func() (*quicraft.RequestState, error)) {
				h.requestAddObserverFn = func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) { return propose() }
			},
			call: func(ctx context.Context, svc *AdminService) error {
				return svc.AddObserverMember(ctx, 1, 4, "10.0.0.4:9100", leaderWaitTestIdentity)
			},
		},
		{
			name: "remove",
			wire: func(h *mockHost, propose func() (*quicraft.RequestState, error)) {
				h.requestRemoveNodeFn = func(context.Context, uint64, uint64) (*quicraft.RequestState, error) { return propose() }
			},
			call: func(ctx context.Context, svc *AdminService) error {
				return svc.RemoveMember(ctx, 1, 3)
			},
		},
		{
			name: "promote",
			wire: func(h *mockHost, propose func() (*quicraft.RequestState, error)) {
				h.memberships = map[uint64]*quicraft.Membership{1: {
					Observers:  map[uint64]string{3: "10.0.0.3:9100"},
					Identities: map[uint64]string{3: testIdentity(3)},
				}}
				h.requestAddNodeFn = func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) { return propose() }
			},
			call: func(ctx context.Context, svc *AdminService) error {
				return svc.PromoteMember(ctx, 1, 3)
			},
		},
	}
}

// newLeaderWaitAdmin returns an AdminService over host whose leader wait
// polls every millisecond for at most timeout.
func newLeaderWaitAdmin(t *testing.T, host *mockHost, timeout time.Duration) *AdminService {
	t.Helper()
	svc := withSystemNodes(t, NewAdminService(host), leaderWaitTestNodes()...)
	svc.leaderWaitTimeout = timeout
	svc.leaderWaitInterval = time.Millisecond
	return svc
}

// TestAdminService_MembershipWaitsForKnownLeader is Q13 option A: a
// membership change that arrives while shard 1 is electing waits for the
// election instead of proposing into it, then proposes exactly once.
func TestAdminService_MembershipWaitsForKnownLeader(t *testing.T) {
	for _, op := range membershipOps() {
		t.Run(op.name, func(t *testing.T) {
			leader := &electingLeader{unknownFor: 3}
			host := &mockHost{getLeaderIDFn: leader.LeaderID}
			proposals := 0
			op.wire(host, func() (*quicraft.RequestState, error) {
				proposals++
				if !leader.known() {
					return nil, &quicraft.NotLeaderError{ShardID: 1}
				}
				return newCompletedRequestState(quicraft.RequestResult{}), nil
			})

			svc := newLeaderWaitAdmin(t, host, 10*time.Second)
			if err := op.call(context.Background(), svc); err != nil {
				t.Fatalf("%s while electing: %v", op.name, err)
			}
			if proposals != 1 {
				t.Fatalf("%s proposed %d times, want exactly 1", op.name, proposals)
			}
		})
	}
}

// TestAdminService_MembershipLeaderWaitTimesOut proves the wait is bounded
// and fails closed: no leader within the bound is a *ShardLeaderTimeoutError
// (Unavailable, so 503) and nothing is proposed.
func TestAdminService_MembershipLeaderWaitTimesOut(t *testing.T) {
	for _, op := range membershipOps() {
		t.Run(op.name, func(t *testing.T) {
			host := &mockHost{getLeaderIDFn: func(uint64) (uint64, bool, error) { return 0, false, nil }}
			proposals := 0
			op.wire(host, func() (*quicraft.RequestState, error) {
				proposals++
				return newCompletedRequestState(quicraft.RequestResult{}), nil
			})

			svc := newLeaderWaitAdmin(t, host, 20*time.Millisecond)
			err := op.call(context.Background(), svc)
			var timeout *ShardLeaderTimeoutError
			if !errors.As(err, &timeout) {
				t.Fatalf("%s with no leader: want *ShardLeaderTimeoutError, got %T: %v", op.name, err, err)
			}
			if timeout.ShardID != 1 {
				t.Fatalf("ShardLeaderTimeoutError.ShardID = %d, want 1", timeout.ShardID)
			}
			if proposals != 0 {
				t.Fatalf("%s proposed %d times without a leader, want 0", op.name, proposals)
			}
		})
	}
}

// TestAdminService_MembershipLeaderLookupErrorIsFinal: a shard this node
// does not host never grows a leader by waiting, so the change fails at once
// with the lookup error rather than after the full bound.
func TestAdminService_MembershipLeaderLookupErrorIsFinal(t *testing.T) {
	for _, op := range membershipOps() {
		t.Run(op.name, func(t *testing.T) {
			host := &mockHost{getLeaderIDFn: func(uint64) (uint64, bool, error) {
				return 0, false, quicraft.ErrShardNotFound
			}}
			op.wire(host, func() (*quicraft.RequestState, error) {
				t.Fatalf("%s proposed for a shard this node does not host", op.name)
				return nil, nil
			})

			svc := newLeaderWaitAdmin(t, host, time.Hour)
			err := op.call(context.Background(), svc)
			if !errors.Is(err, quicraft.ErrShardNotFound) {
				t.Fatalf("%s: want ErrShardNotFound, got %T: %v", op.name, err, err)
			}
			var me *MembershipError
			if !errors.As(err, &me) || me.Op != op.name {
				t.Fatalf("%s: want *MembershipError{Op: %q}, got %T: %v", op.name, op.name, err, err)
			}
		})
	}
}

// TestAdminService_MembershipLeaderWaitHonoursContext: a caller that gives
// up while the shard is electing gets its own context error, not a timeout
// of the service's choosing, and nothing is proposed.
func TestAdminService_MembershipLeaderWaitHonoursContext(t *testing.T) {
	for _, op := range membershipOps() {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			host := &mockHost{getLeaderIDFn: func(uint64) (uint64, bool, error) {
				cancel()
				return 0, false, nil
			}}
			op.wire(host, func() (*quicraft.RequestState, error) {
				t.Fatalf("%s proposed after its caller gave up", op.name)
				return nil, nil
			})

			svc := newLeaderWaitAdmin(t, host, time.Hour)
			if err := op.call(ctx, svc); !errors.Is(err, context.Canceled) {
				t.Fatalf("%s: want context.Canceled, got %T: %v", op.name, err, err)
			}
		})
	}
}
