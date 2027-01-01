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
	"maps"
	"slices"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

var (
	identityOne     = "spki:" + strings.Repeat("11", 32)
	identityTwo     = "spki:" + strings.Repeat("22", 32)
	identityNewNode = "spki:" + strings.Repeat("44", 32)
)

// clusteredMockHost is a host WITH a transport whose system shard has
// committed replicas 1 and 2 with identities one and two.
func clusteredMockHost() *mockHost {
	return &mockHost{
		nodeIdentity: identityOne,
		memberships: map[uint64]*quicraft.Membership{
			shard.ShardKV: {
				Nodes:      map[uint64]string{1: "one.example:1", 2: "two.example:1"},
				Identities: map[uint64]string{1: identityOne, 2: identityTwo},
			},
		},
	}
}

func TestAdminService_AddMember_Identity(t *testing.T) {
	tests := []struct {
		name     string
		host     func() *mockHost
		replica  uint64
		addr     string
		override string
		want     string
		refusal  *MemberIdentityRefusal
	}{
		{name: "committed identity of a known replica", host: clusteredMockHost, replica: 2, addr: "two.example:1", want: identityTwo},
		{name: "override for a brand-new node", host: clusteredMockHost, replica: 4, addr: "four.example:1", override: identityNewNode, want: identityNewNode},
		{name: "override matching the committed identity", host: clusteredMockHost, replica: 2, addr: "two.example:1", override: identityTwo, want: identityTwo},
		{name: "override contradicting the committed identity", host: clusteredMockHost, replica: 2, addr: "two.example:1", override: identityNewNode, refusal: refusalPtr(IdentityConflict)},
		{name: "malformed override", host: clusteredMockHost, replica: 4, addr: "four.example:1", override: "spki:short", refusal: refusalPtr(IdentityInvalid)},
		{name: "brand-new node without override", host: clusteredMockHost, replica: 4, addr: "four.example:1", refusal: refusalPtr(IdentityUnknown)},
		{name: "membership unreadable", host: func() *mockHost {
			h := clusteredMockHost()
			h.membershipErr = errors.New("no leader")
			return h
		}, replica: 4, addr: "four.example:1", refusal: refusalPtr(IdentityMembershipUnavailable)},
		{name: "address committed with two identities", host: func() *mockHost {
			h := clusteredMockHost()
			h.memberships[shard.ShardKV].Observers = map[uint64]string{3: "two.example:1"}
			h.memberships[shard.ShardKV].Identities[3] = identityNewNode
			return h
		}, replica: 4, addr: "two.example:1", refusal: refusalPtr(IdentityConflict)},
		{name: "replica committed at another address", host: clusteredMockHost, replica: 2, addr: "one.example:1", refusal: refusalPtr(IdentityConflict)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			host := tc.host()
			// The proposal itself is not under test: stop it with a sentinel
			// once the identity it was given has been recorded.
			host.requestAddNodeFn = func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
				return nil, errProposalStopped
			}
			svc := NewAdminService(host)
			if tc.refusal == nil {
				withSystemNodes(t, svc, systemNodeRecord{tc.replica, tc.addr, tc.want})
			}
			err := svc.AddMember(context.Background(), shard.ShardKV, tc.replica, tc.addr, tc.override)
			if tc.refusal != nil {
				var mie *MemberIdentityError
				if !errors.As(err, &mie) || mie.Refusal() != *tc.refusal || mie.ReplicaID != tc.replica {
					t.Fatalf("AddMember = %v, want *MemberIdentityError with refusal %d", err, *tc.refusal)
				}
				if len(host.addedIdentities) != 0 {
					t.Fatalf("a refused add must propose nothing, proposed %v", host.addedIdentities)
				}
				return
			}
			if !errors.Is(err, errProposalStopped) {
				t.Fatalf("AddMember = %v, want the add to reach the proposal", err)
			}
			if len(host.addedIdentities) != 1 || host.addedIdentities[0] != tc.want {
				t.Fatalf("proposed identities %v, want [%q]", host.addedIdentities, tc.want)
			}
		})
	}
}

// ledgerAdmin is an admin service over clusteredMockHost whose adds commit,
// with a join ledger bound to store.
func ledgerAdmin(store kvstore.AtomicKVStore) (*AdminService, *mockHost) {
	host := clusteredMockHost()
	commit := func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
		return newCompletedRequestState(quicraft.RequestResult{}), nil
	}
	host.requestAddNodeFn, host.requestAddObserverFn = commit, commit
	svc := NewAdminService(host).(*AdminService)
	BindMemberLedger(svc, clusterenroll.NewMemberLedger(store, "test.cluster"))
	return svc, host
}

// A node the join ledger vouches for is added without an identity, as a voter
// and as an observer; a node it does not know still needs one.
func TestAdminService_AddMember_ReadsTheJoinLedger(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	recordSystemNodes(t, clusterenroll.NewMemberLedger(store, "test.cluster"), nil, systemNodeRecord{4, "four.example:1", identityNewNode})
	svc, host := ledgerAdmin(store)

	if err := svc.AddMember(ctx, shard.ShardKV, 4, "four.example:1", ""); err != nil {
		t.Fatalf("AddMember of an admitted node = %v", err)
	}
	if err := svc.AddObserverMember(ctx, shard.ShardKV, 4, "four.example:1", ""); err != nil {
		t.Fatalf("AddObserverMember of an admitted node = %v", err)
	}
	want := []string{identityNewNode}
	if !slices.Equal(host.addedIdentities, want) || !slices.Equal(host.addedObserverIdentities, want) {
		t.Fatalf("proposed %v and %v, want %v each", host.addedIdentities, host.addedObserverIdentities, want)
	}

	var mie *MemberIdentityError
	if err := svc.AddMember(ctx, shard.ShardKV, 5, "five.example:1", ""); !errors.As(err, &mie) || mie.Refusal() != IdentityUnknown {
		t.Fatalf("AddMember of an unknown node = %v, want a refusal for the missing identity", err)
	}
	if err := svc.AddMember(ctx, shard.ShardKV, 4, "four.example:1", identityTwo); !errors.As(err, &mie) || mie.Refusal() != IdentityConflict {
		t.Fatalf("AddMember with another identity than the recorded one = %v, want a conflict", err)
	}
	if len(host.addedIdentities) != 1 {
		t.Fatalf("a refused add must propose nothing, proposed %v", host.addedIdentities)
	}
}

// An add with an identity is recorded once it is committed: the number and the
// key are then taken, and the same node is added elsewhere without one. An add
// that fails, or one to another shard, records nothing.
func TestAdminService_AddMember_RecordsTheAddedNode(t *testing.T) {
	ctx := context.Background()
	for name, add := range map[string]func(*AdminService, uint64, uint64, string, string) error{
		"voter": func(s *AdminService, shardID, replicaID uint64, addr, identity string) error {
			return s.AddMember(ctx, shardID, replicaID, addr, identity)
		},
		"observer": func(s *AdminService, shardID, replicaID uint64, addr, identity string) error {
			return s.AddObserverMember(ctx, shardID, replicaID, addr, identity)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			svc, host := ledgerAdmin(store)
			ledger := clusterenroll.NewMemberLedger(store, "test.cluster")
			if name == "voter" {
				// A vote needs the system tenant's record before the add, so
				// the add finds the node recorded.
				recordSystemNodes(t, ledger, nil, systemNodeRecord{4, "four.example:1", identityNewNode})
			}
			before := map[string]string{"voter": identityNewNode}[name]
			recorded := func() string {
				t.Helper()
				identity, err := ledger.AdmittedIdentity(ctx, shard.ShardKV, 4, "four.example:1", "", nil)
				if err != nil {
					t.Fatalf("AdmittedIdentity: %v", err)
				}
				return identity
			}

			if err := add(svc, 77, 1, "four.example:1", identityNewNode); err != nil {
				t.Fatalf("add to another shard = %v", err)
			}
			if got := recorded(); got != before {
				t.Fatalf("an add to another shard recorded %q", got)
			}

			commitVoter, commitObserver := host.requestAddNodeFn, host.requestAddObserverFn
			refuse := func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
				return nil, errProposalStopped
			}
			host.requestAddNodeFn, host.requestAddObserverFn = refuse, refuse
			if err := add(svc, shard.ShardKV, 4, "four.example:1", identityNewNode); !errors.Is(err, errProposalStopped) {
				t.Fatalf("refused add = %v, want the refusal", err)
			}
			if got := recorded(); got != before {
				t.Fatalf("a refused add recorded %q", got)
			}

			host.requestAddNodeFn, host.requestAddObserverFn = commitVoter, commitObserver
			if err := add(svc, shard.ShardKV, 4, "four.example:1", identityNewNode); err != nil {
				t.Fatalf("add = %v", err)
			}
			if got := recorded(); got != identityNewNode {
				t.Fatalf("recorded identity %q, want %q", got, identityNewNode)
			}
			var mismatch *cluster.MemberAddressMismatchError
			if err := add(svc, shard.ShardKV, 4, "five.example:1", identityTwo); !errors.As(err, &mismatch) {
				t.Fatalf("add of another node under the recorded number = %v, want *cluster.MemberAddressMismatchError", err)
			}
		})
	}
}

// failingLedgerStore refuses every write.
type failingLedgerStore struct{ kvstore.AtomicKVStore }

func (failingLedgerStore) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, errProposalStopped
}

// The add is committed before it is recorded, so a ledger that cannot be
// written does not turn it into a failure.
func TestAdminService_AddObserverMember_LedgerWriteFailureKeepsTheAdd(t *testing.T) {
	svc, host := ledgerAdmin(failingLedgerStore{kvstore.NewMemoryKVStore()})
	if err := svc.AddObserverMember(context.Background(), shard.ShardKV, 4, "four.example:1", identityNewNode); err != nil {
		t.Fatalf("AddObserverMember = %v, want the committed add to stand", err)
	}
	if !slices.Equal(host.addedObserverIdentities, []string{identityNewNode}) {
		t.Fatalf("proposed %v", host.addedObserverIdentities)
	}
}

// A transport-less host commits no identity. The ledger vouches for a node by
// its key, so such a node joins the system shard as an observer only.
func TestAdminService_AddMember_TransportlessHost(t *testing.T) {
	stop := func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
		return nil, errProposalStopped
	}
	host := &mockHost{requestAddNodeFn: stop, requestAddObserverFn: stop}
	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{4, "four.example:1", identityNewNode})
	if err := svc.AddObserverMember(context.Background(), shard.ShardKV, 4, "four.example:1", ""); !errors.Is(err, errProposalStopped) {
		t.Fatalf("AddObserverMember = %v, want the add to reach the proposal", err)
	}
	if !slices.Equal(host.addedObserverIdentities, []string{""}) {
		t.Fatalf("proposed identities %q, want one empty", host.addedObserverIdentities)
	}
	var refusal *NotSystemNodeError
	if err := svc.AddMember(context.Background(), shard.ShardKV, 4, "four.example:1", ""); !errors.As(err, &refusal) {
		t.Fatalf("AddMember = %v, want *NotSystemNodeError", err)
	}
	if len(host.addedIdentities) != 0 {
		t.Fatalf("a refused add proposed %q", host.addedIdentities)
	}
}

func TestCommittedMembers_ReadsTheHost(t *testing.T) {
	svc, host := ledgerAdmin(kvstore.NewMemoryKVStore())
	m, err := CommittedMembers(svc).SyncGetShardMembership(context.Background(), shard.ShardKV)
	if err != nil || m != host.memberships[shard.ShardKV] {
		t.Fatalf("SyncGetShardMembership = %v, %v; want the host's membership", m, err)
	}
	if r := CommittedMembers(nil); r != nil {
		t.Fatalf("CommittedMembers without an admin service = %v, want none", r)
	}
	BindMemberLedger(nil, nil) // nothing to bind to
}

func TestMemberIdentityError_Error(t *testing.T) {
	_, err := ResolveMemberIdentity(context.Background(), clusteredMockHost(), shard.ShardKV, 4, "four.example:1", "")
	if err == nil || !strings.HasPrefix(err.Error(), "service: member identity: ") ||
		!strings.Contains(err.Error(), "qrdbd node-identity --cert") {
		t.Fatalf("err = %v, want the refusal to say how to get the identity", err)
	}
}

var errProposalStopped = errors.New("proposal stopped by the test")

func refusalPtr(r MemberIdentityRefusal) *MemberIdentityRefusal { return &r }

// TestAdminService_StartShard_MemberIdentities pins that StartShard builds
// Config.MemberIdentities the way the dedicated-shard factory does: the local
// replica's is the host's own, every other member's is its host's committed
// identity, a founder refuses a member it cannot resolve, a joiner keeps only
// the anchors it can, and a transport-less host states none.
func TestAdminService_StartShard_MemberIdentities(t *testing.T) {
	founders := map[uint64]string{1: "one.example:1", 2: "two.example:1"}
	withStranger := map[uint64]string{1: "one.example:1", 2: "two.example:1", 3: "four.example:1"}
	tests := []struct {
		name    string
		host    func() *mockHost
		members map[uint64]string
		join    bool
		want    map[uint64]string
		refusal *MemberIdentityRefusal
	}{
		{name: "founder with committed peers", host: clusteredMockHost, members: founders,
			want: map[uint64]string{1: identityOne, 2: identityTwo}},
		{name: "founder with a peer no membership names", host: clusteredMockHost, members: withStranger,
			refusal: refusalPtr(IdentityUnknown)},
		{name: "joiner keeps the anchors it can resolve", host: clusteredMockHost, members: withStranger, join: true,
			want: map[uint64]string{1: identityOne, 2: identityTwo}},
		{name: "transport-less host states none", host: func() *mockHost { return &mockHost{} }, members: founders},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			host := tc.host()
			var started *config.Config
			host.startShardFn = func(_ map[uint64]string, _ bool, _ sm.CreateFunc, cfg config.Config) error {
				started = &cfg
				return nil
			}
			svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))
			err := svc.StartShard(context.Background(), &StartShardRequest{
				ShardID: 100, ReplicaID: 1, Members: tc.members, Join: tc.join,
			})
			if tc.refusal != nil {
				var mie *MemberIdentityError
				if !errors.As(err, &mie) || mie.Refusal() != *tc.refusal {
					t.Fatalf("StartShard = %v, want *MemberIdentityError with refusal %d", err, *tc.refusal)
				}
				if started != nil {
					t.Fatal("a refused start must not start the shard")
				}
				return
			}
			if err != nil || started == nil {
				t.Fatalf("StartShard = %v, want the shard started", err)
			}
			if !maps.Equal(started.MemberIdentities, tc.want) {
				t.Fatalf("MemberIdentities = %v, want %v", started.MemberIdentities, tc.want)
			}
		})
	}
}

func TestClusterMemberIdentities(t *testing.T) {
	ctx := context.Background()

	got, err := ClusterMemberIdentities(ctx, clusteredMockHost())
	if err != nil {
		t.Fatalf("ClusterMemberIdentities = %v", err)
	}
	slices.Sort(got)
	if want := []string{identityOne, identityTwo}; !slices.Equal(got, want) {
		t.Fatalf("ClusterMemberIdentities = %v, want %v", got, want)
	}

	// An observer holds data and counts; a witness holds none and a member
	// with no committed identity carries none, so neither counts.
	h := clusteredMockHost()
	h.memberships[shard.ShardKV] = &quicraft.Membership{
		Nodes:      map[uint64]string{1: "one.example:1", 3: "three.example:1"},
		Observers:  map[uint64]string{2: "two.example:1"},
		Witnesses:  map[uint64]string{4: "four.example:1"},
		Identities: map[uint64]string{1: identityOne, 2: identityTwo, 4: identityNewNode},
	}
	got, err = ClusterMemberIdentities(ctx, h)
	if err != nil {
		t.Fatalf("ClusterMemberIdentities = %v", err)
	}
	slices.Sort(got)
	if want := []string{identityOne, identityTwo}; !slices.Equal(got, want) {
		t.Fatalf("ClusterMemberIdentities = %v, want %v", got, want)
	}

	// A host without a transport commits no identities.
	h = clusteredMockHost()
	h.nodeIdentity = ""
	if got, err = ClusterMemberIdentities(ctx, h); err != nil || len(got) != 0 {
		t.Fatalf("ClusterMemberIdentities without a transport = %v, %v; want none", got, err)
	}
}
