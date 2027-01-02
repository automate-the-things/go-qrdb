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

package joinadvertise_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

const (
	joinerKey  = featuregate.AdvertisementPrefix + "4"
	joinerAddr = "10.0.0.4:63001"
)

// memberRecord is what node 4 writes for itself once it runs: the same node,
// address, features and release its introductions name.
func memberRecord(t *testing.T) []byte {
	t.Helper()
	data, err := json.Marshal(cluster.Member{NodeID: 4, Address: joinerAddr, Features: featuregate.SupportedNames(), ReleaseVersion: "0.59.0-alpha"})
	if err != nil {
		t.Fatalf("marshal the member's record: %v", err)
	}
	return data
}

func advertiseNode4(a *joinadvertise.Advertiser) error {
	return a.AdvertiseJoiner(context.Background(), 4, joinerAddr, featuregate.SupportedNames(), "0.59.0-alpha")
}

// TestAdvertiseJoiner_WritesAMembersRecordWithTheMark: the record is, byte for
// byte, a cluster.Member with the provisional mark after it, so every reader
// of advertisements decodes it and a stored one is recognized.
func TestAdvertiseJoiner_WritesAMembersRecordWithTheMark(t *testing.T) {
	for name, features := range map[string][]string{"features": featuregate.SupportedNames(), "no features": nil} {
		want, err := json.Marshal(struct {
			cluster.Member
			Provisional bool `json:"provisional"`
		}{cluster.Member{NodeID: 4, Address: joinerAddr, Features: features, ReleaseVersion: "0.59.0-alpha"}, true})
		if err != nil {
			t.Fatalf("marshal the record: %v", err)
		}
		kv := mapKV{}
		if err := newAdvertiser(nil, nil, kv).AdvertiseJoiner(context.Background(), 4, joinerAddr, features, "0.59.0-alpha"); err != nil {
			t.Fatalf("%s: AdvertiseJoiner: %v", name, err)
		}
		if got := kv[joinerKey]; !bytes.Equal(got, want) {
			t.Errorf("%s: record = %s, want %s", name, got, want)
		}
	}
}

// startingNode is node 4 on a test store: start adds it to the membership and
// writes its own record under its own lease, once.
type startingNode struct {
	t       *testing.T
	lease   service.LeaseServicer
	mvcc    service.MVCCKVServicer
	leaseID int64
}

func (n *startingNode) start() {
	n.t.Helper()
	if n.leaseID != 0 {
		return
	}
	granted, err := n.lease.Grant(context.Background(), 600)
	if err != nil {
		n.t.Fatalf("grant the member's lease: %v", err)
	}
	if _, err := n.mvcc.PutWithLease(context.Background(), joinerKey, memberRecord(n.t), granted.ID); err != nil {
		n.t.Fatalf("write the member's record: %v", err)
	}
	n.leaseID = granted.ID
}

// SyncGetShardMembership names node 4 once it has started.
func (n *startingNode) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	m := &quicraft.Membership{Nodes: map[uint64]string{1: "one:1"}}
	if n.leaseID != 0 {
		m.Nodes[4] = joinerAddr
	}
	return m, nil
}

// startsAfterGrant starts the node between the lease of an advertisement and
// its first write.
type startsAfterGrant struct {
	service.LeaseServicer
	node *startingNode
}

func (s startsAfterGrant) Grant(ctx context.Context, ttl int64) (*lease.Lease, error) {
	granted, err := s.LeaseServicer.Grant(ctx, ttl)
	s.node.start()
	return granted, err
}

// startsAfterGet starts the node between the read of its record and the write
// that replaces it.
type startsAfterGet struct {
	service.MVCCKVServicer
	node *startingNode
}

func (s startsAfterGet) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.MVCCKVServicer.Get(ctx, key)
	s.node.start()
	return data, err
}

// TestAdvertiseJoiner_KeepsTheRecordOfANodeThatStarts: a node that is added
// and starts while an advertisement for it is being written keeps its own
// record and the lease that record is attached to, wherever its start falls.
func TestAdvertiseJoiner_KeepsTheRecordOfANodeThatStarts(t *testing.T) {
	for _, tc := range []struct {
		name string
		// introduced writes a provisional record first.
		introduced bool
		advertiser func(n *startingNode, txn service.TransactionServicer) *joinadvertise.Advertiser
	}{
		{"before the call", false, func(n *startingNode, txn service.TransactionServicer) *joinadvertise.Advertiser {
			n.start()
			return newAdvertiser(n.lease, n.mvcc, nil, txn)
		}},
		{"before the first write", false, func(n *startingNode, txn service.TransactionServicer) *joinadvertise.Advertiser {
			return newAdvertiser(startsAfterGrant{n.lease, n}, n.mvcc, nil, txn)
		}},
		{"before its provisional record is replaced", true, func(n *startingNode, txn service.TransactionServicer) *joinadvertise.Advertiser {
			return newAdvertiser(n.lease, startsAfterGet{n.mvcc, n}, nil, txn)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			host := newTestHost(t)
			txn := service.NewTransactionService(host, shard.ShardKV)
			node := &startingNode{t: t, lease: service.NewLeaseService(host, shard.ShardKV), mvcc: service.NewMVCCKVService(host, shard.ShardKV)}
			want := 1
			if tc.introduced {
				if err := advertiseNode4(newAdvertiser(node.lease, node.mvcc, nil, txn).WithMembers(systemMembers(node))); err != nil {
					t.Fatalf("first AdvertiseJoiner: %v", err)
				}
				want++
			}
			if err := advertiseNode4(tc.advertiser(node, txn).WithMembers(systemMembers(node))); err != nil {
				t.Fatalf("AdvertiseJoiner: %v", err)
			}
			kv, err := node.mvcc.GetRevision(ctx, joinerKey)
			if err != nil {
				t.Fatalf("GetRevision: %v", err)
			}
			if kv.LeaseID != node.leaseID || !bytes.Equal(kv.Value, memberRecord(t)) {
				t.Fatalf("record %s under lease %d, want the member's own under lease %d", kv.Value, kv.LeaseID, node.leaseID)
			}
			leases, err := node.lease.Leases(ctx)
			if err != nil {
				t.Fatalf("Leases: %v", err)
			}
			if len(leases) != want {
				t.Errorf("%d leases, want %d: the lease of a record that was not written is revoked", len(leases), want)
			}
		})
	}
}

// TestAdvertiseJoiner_ReplacesTheRecordOfNoMember: a record a removed member
// left behind does not keep the node that takes its number from being
// advertised.
func TestAdvertiseJoiner_ReplacesTheRecordOfNoMember(t *testing.T) {
	ctx := context.Background()
	host := newTestHost(t)
	leaseSvc, mvccSvc := service.NewLeaseService(host, shard.ShardKV), service.NewMVCCKVService(host, shard.ShardKV)
	if err := mvccSvc.Put(ctx, joinerKey, memberRecord(t)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	a := newAdvertiser(leaseSvc, mvccSvc, nil, service.NewTransactionService(host, shard.ShardKV)).
		WithMembers(systemMembers(fixedMembers{m: &quicraft.Membership{Nodes: map[uint64]string{1: "one:1"}}}))
	if err := advertiseNode4(a); err != nil {
		t.Fatalf("AdvertiseJoiner: %v", err)
	}
	kv, err := mvccSvc.GetRevision(ctx, joinerKey)
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	if kv.LeaseID == 0 {
		t.Fatalf("record %s without a lease, want the provisional one", kv.Value)
	}
}

// TestAdvertiseJoiner_UnreadMembershipWritesNothing: whether a record is a
// running member's is not decided without the membership.
func TestAdvertiseJoiner_UnreadMembershipWritesNothing(t *testing.T) {
	ctx := context.Background()
	host := newTestHost(t)
	leaseSvc, mvccSvc := service.NewLeaseService(host, shard.ShardKV), service.NewMVCCKVService(host, shard.ShardKV)
	if err := mvccSvc.Put(ctx, joinerKey, memberRecord(t)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	unread := errors.New("no leader")
	a := newAdvertiser(leaseSvc, mvccSvc, nil, service.NewTransactionService(host, shard.ShardKV)).WithMembers(systemMembers(fixedMembers{err: unread}))
	var writeErr *joinadvertise.WriteError
	if err := advertiseNode4(a); !errors.As(err, &writeErr) || !errors.Is(err, unread) {
		t.Fatalf("AdvertiseJoiner = %v, want a *joinadvertise.WriteError with the reader's error", err)
	}
	if got, err := mvccSvc.Get(ctx, joinerKey); err != nil || !bytes.Equal(got, memberRecord(t)) {
		t.Fatalf("record = %s, %v; want it unchanged", got, err)
	}
}

// TestAdvertiseJoiner_UnleasedKeepsAMembersRecord: on a store without leases
// the plain write is conditional as well, and renews a provisional record.
func TestAdvertiseJoiner_UnleasedKeepsAMembersRecord(t *testing.T) {
	ctx := context.Background()
	kv := servicetest.NewKVService()
	a := newAdvertiser(nil, nil, kv).WithMembers(systemMembers(fixedMembers{m: &quicraft.Membership{Nodes: map[uint64]string{4: joinerAddr}}}))
	for _, release := range []string{"0.59.0-alpha", "0.60.0-alpha"} {
		if err := a.AdvertiseJoiner(ctx, 4, joinerAddr, nil, release); err != nil {
			t.Fatalf("AdvertiseJoiner: %v", err)
		}
		var member cluster.Member
		if data, err := kv.Get(ctx, joinerKey); err != nil || json.Unmarshal(data, &member) != nil || member.ReleaseVersion != release {
			t.Fatalf("record = %+v, %v; want the one of release %s", member, err, release)
		}
	}
	if err := kv.Put(ctx, joinerKey, memberRecord(t)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := advertiseNode4(a); err != nil {
		t.Fatalf("AdvertiseJoiner: %v", err)
	}
	if got, err := kv.Get(ctx, joinerKey); err != nil || !bytes.Equal(got, memberRecord(t)) {
		t.Fatalf("record = %s, %v; want the member's own", got, err)
	}
}
