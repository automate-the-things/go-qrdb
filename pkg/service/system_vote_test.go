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
	"fmt"
	"slices"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// systemNodeRecord is a node the join ledger records as the system tenant's.
type systemNodeRecord struct {
	replicaID      uint64
	addr, identity string
}

// testIdentity is a well-formed member identity, one per number.
func testIdentity(n uint64) string { return fmt.Sprintf("spki:%064x", n) }

// recordSystemNodes records nodes in the ledger as the system tenant's.
// members is the system shard's committed membership, nil for none.
func recordSystemNodes(t testing.TB, ledger *clusterenroll.MemberLedger, members *quicraft.Membership, nodes ...systemNodeRecord) {
	t.Helper()
	for _, n := range nodes {
		if err := ledger.RecordAdded(context.Background(), n.replicaID, n.addr, n.identity, cluster.MembersOf(members)); err != nil {
			t.Fatalf("RecordAdded(%d): %v", n.replicaID, err)
		}
		if _, recorded, err := ledger.SetSystemNode(context.Background(), n.replicaID, true, cluster.MembersOf(members)); err != nil || !recorded {
			t.Fatalf("SetSystemNode(%d) = %v, %v; want it recorded", n.replicaID, recorded, err)
		}
	}
}

// withSystemNodes binds a join ledger to admin that records nodes as the
// system tenant's, so that they may have a vote in the system shard.
func withSystemNodes(t testing.TB, admin AdminServicer, nodes ...systemNodeRecord) *AdminService {
	t.Helper()
	svc, ok := admin.(*AdminService)
	if !ok {
		t.Fatalf("admin is %T, want *AdminService", admin)
	}
	ledger := clusterenroll.NewMemberLedger(kvstore.NewMemoryKVStore(), "test.cluster")
	recordSystemNodes(t, ledger, nil, nodes...)
	BindMemberLedger(svc, ledger)
	return svc
}

const (
	otherNodeReplica = 3
	otherNodeAddr    = "three.example:1"
)

// unreadableLedgerStore fails every read.
type unreadableLedgerStore struct{ kvstore.AtomicKVStore }

var errLedgerUnreadable = errors.New("ledger store is down")

func (unreadableLedgerStore) Get(context.Context, string) ([]byte, error) {
	return nil, errLedgerUnreadable
}

// votelessLedgers are the states of the join ledger in which the node at
// otherNodeAddr, holding testIdentity(otherNodeReplica), is no system node.
// A nil ledger is a service none is bound to.
func votelessLedgers(t *testing.T) map[string]*clusterenroll.MemberLedger {
	t.Helper()
	newLedger := func() *clusterenroll.MemberLedger {
		return clusterenroll.NewMemberLedger(kvstore.NewMemoryKVStore(), "test.cluster")
	}
	admitted := newLedger()
	if err := admitted.RecordAdded(context.Background(), otherNodeReplica, otherNodeAddr, testIdentity(otherNodeReplica), nil); err != nil {
		t.Fatalf("RecordAdded: %v", err)
	}
	otherKey, otherNumber := newLedger(), newLedger()
	recordSystemNodes(t, otherKey, nil, systemNodeRecord{otherNodeReplica, otherNodeAddr, testIdentity(9)})
	recordSystemNodes(t, otherNumber, nil, systemNodeRecord{9, otherNodeAddr, testIdentity(otherNodeReplica)})
	return map[string]*clusterenroll.MemberLedger{
		"admitted without the mark":  admitted,
		"no record":                  newLedger(),
		"mark of another key":        otherKey,
		"mark under another replica": otherNumber,
		"no ledger":                  nil,
	}
}

// requireNoVote asserts the refusal of a vote, and that host proposed none.
func requireNoVote(t *testing.T, host *mockHost, err error) {
	t.Helper()
	var refusal *NotSystemNodeError
	if !errors.As(err, &refusal) || refusal.ShardID != shard.ShardKV || refusal.ReplicaID != otherNodeReplica {
		t.Fatalf("err = %v, want *NotSystemNodeError for replica %d", err, otherNodeReplica)
	}
	if !strings.Contains(err.Error(), "member add-observer") {
		t.Fatalf("the refusal %q does not name member add-observer", err)
	}
	if len(host.addedIdentities) != 0 {
		t.Fatalf("a refused vote was proposed for %v", host.addedIdentities)
	}
}

// observerHost is a transport-less host on which otherNodeAddr observes the
// system shard and shard 77. Without a transport the identity resolver leaves
// the ledger alone, so the vote check alone decides.
func observerHost() *mockHost {
	commit := func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
		return newCompletedRequestState(quicraft.RequestResult{}), nil
	}
	observed := func() *quicraft.Membership {
		return &quicraft.Membership{
			Observers:  map[uint64]string{otherNodeReplica: otherNodeAddr},
			Identities: map[uint64]string{otherNodeReplica: testIdentity(otherNodeReplica)},
		}
	}
	return &mockHost{
		memberships:          map[uint64]*quicraft.Membership{shard.ShardKV: observed(), 77: observed()},
		requestAddNodeFn:     commit,
		requestAddObserverFn: commit,
	}
}

func TestAddMember_SystemShardRefusesOtherNode(t *testing.T) {
	for name, ledger := range votelessLedgers(t) {
		t.Run(name, func(t *testing.T) {
			host := observerHost()
			svc := NewAdminService(host).(*AdminService)
			BindMemberLedger(svc, ledger)
			requireNoVote(t, host, svc.AddMember(context.Background(), shard.ShardKV, otherNodeReplica, otherNodeAddr, testIdentity(otherNodeReplica)))
		})
	}

	t.Run("a system node gets it", func(t *testing.T) {
		host := observerHost()
		svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{otherNodeReplica, otherNodeAddr, testIdentity(otherNodeReplica)})
		if err := svc.AddMember(context.Background(), shard.ShardKV, otherNodeReplica, otherNodeAddr, testIdentity(otherNodeReplica)); err != nil {
			t.Fatalf("AddMember of a system node = %v", err)
		}
		if !slices.Equal(host.addedIdentities, []string{testIdentity(otherNodeReplica)}) {
			t.Fatalf("proposed %v, want the system node once", host.addedIdentities)
		}
	})
}

func TestPromoteMember_SystemShardRefusesOtherNode(t *testing.T) {
	for name, ledger := range votelessLedgers(t) {
		t.Run(name, func(t *testing.T) {
			host := observerHost()
			svc := NewAdminService(host).(*AdminService)
			BindMemberLedger(svc, ledger)
			requireNoVote(t, host, svc.PromoteMember(context.Background(), shard.ShardKV, otherNodeReplica))
		})
	}
}

// A ledger that cannot be read vouches for no node.
func TestSystemVote_UnreadableLedgerGivesNoVote(t *testing.T) {
	host := observerHost()
	svc := NewAdminService(host).(*AdminService)
	BindMemberLedger(svc, clusterenroll.NewMemberLedger(unreadableLedgerStore{kvstore.NewMemoryKVStore()}, "test.cluster"))
	for name, err := range map[string]error{
		"add":     svc.AddMember(context.Background(), shard.ShardKV, otherNodeReplica, otherNodeAddr, testIdentity(otherNodeReplica)),
		"promote": svc.PromoteMember(context.Background(), shard.ShardKV, otherNodeReplica),
	} {
		if !errors.Is(err, errLedgerUnreadable) {
			t.Errorf("%s = %v, want the ledger's own error", name, err)
		}
	}
	if len(host.addedIdentities) != 0 {
		t.Fatalf("a vote was proposed for %v without the ledger", host.addedIdentities)
	}
}

// Valid evidence says what a node runs, not that it is the system tenant's.
func TestPromoteMemberAttested_EvidenceGivesNoVote(t *testing.T) {
	admittedOnly := func(t *testing.T) *gatedPromoteFixture {
		t.Helper()
		f := newGatedPromoteFixture(t)
		ledger := clusterenroll.NewMemberLedger(kvstore.NewMemoryKVStore(), "test.cluster")
		if err := ledger.RecordAdded(context.Background(), 3, gatedObserverAddr, gatedObserverID, nil); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		BindMemberLedger(f.svc, ledger)
		return f
	}

	t.Run("promote", func(t *testing.T) {
		f := admittedOnly(t)
		requireNoVote(t, f.host, f.svc.PromoteMemberAttested(context.Background(), shard.ShardKV, 3, f.attest(t)))
	})
	t.Run("add", func(t *testing.T) {
		f := admittedOnly(t)
		f.host.memberships[shard.ShardKV] = &quicraft.Membership{Identities: map[uint64]string{}}
		ctx := context.Background()
		admitted, err := f.svc.admitJoin(ctx, shard.ShardKV, 3, gatedObserverAddr, gatedObserverID, f.attest(t))
		if err != nil {
			t.Fatalf("admitJoin: %v", err)
		}
		_, err = f.svc.requestAdd(admitted, nil, shard.ShardKV, 3, gatedObserverAddr, gatedObserverID, 0)
		requireNoVote(t, f.host, err)
	})
}

func TestAddObserverMember_AdmitsAnyAdmittedNode(t *testing.T) {
	host := observerHost()
	host.nodeIdentity = identityOne
	host.memberships = nil
	svc := NewAdminService(host).(*AdminService)
	BindMemberLedger(svc, votelessLedgers(t)["admitted without the mark"])
	if err := svc.AddObserverMember(context.Background(), shard.ShardKV, otherNodeReplica, otherNodeAddr, ""); err != nil {
		t.Fatalf("AddObserverMember of an admitted node = %v", err)
	}
	if want := []string{testIdentity(otherNodeReplica)}; !slices.Equal(host.addedObserverIdentities, want) {
		t.Fatalf("proposed observers %v, want %v", host.addedObserverIdentities, want)
	}
}

func TestPromoteMember_OtherShardsUnchanged(t *testing.T) {
	for name, ledger := range votelessLedgers(t) {
		t.Run(name, func(t *testing.T) {
			host := observerHost()
			svc := NewAdminService(host).(*AdminService)
			BindMemberLedger(svc, ledger)
			if err := svc.PromoteMember(context.Background(), 77, otherNodeReplica); err != nil {
				t.Fatalf("PromoteMember in another shard = %v", err)
			}
			if err := svc.AddMember(context.Background(), 77, 4, otherNodeAddr, testIdentity(otherNodeReplica)); err != nil {
				t.Fatalf("AddMember in another shard = %v", err)
			}
			if want := []uint64{otherNodeReplica, 4}; !slices.Equal(host.addedReplicaIDs, want) {
				t.Fatalf("proposed replicas %v, want %v", host.addedReplicaIDs, want)
			}
		})
	}
}
