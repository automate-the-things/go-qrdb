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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/joinattest"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// joinTestMaxAge is how old evidence may be for a joinAttestor's gate.
const joinTestMaxAge = time.Minute

// errNoAttestation is a joinAttestor's answer about a node it knows nothing of.
var errNoAttestation = errors.New("no attestation on record")

// joinAttestor is a join gate and the verifier it asks: the evidence on record
// for each Raft address.
type joinAttestor struct {
	gate *joinattest.Gate

	mu       sync.Mutex
	evidence map[string]joinattest.Evidence
}

func newJoinAttestor(t *testing.T) *joinAttestor {
	t.Helper()
	a := &joinAttestor{evidence: map[string]joinattest.Evidence{}}
	gate, err := joinattest.New(a, joinTestMaxAge)
	if err != nil {
		t.Fatalf("joinattest.New: %v", err)
	}
	a.gate = gate
	return a
}

func (a *joinAttestor) VerifyJoin(_ context.Context, c joinattest.Candidate) (*joinattest.Evidence, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	ev, ok := a.evidence[c.RaftAddr]
	if !ok {
		return nil, errNoAttestation
	}
	return &ev, nil
}

// AdmitReplica asks the gate, as a node's host does (ReplicaAdmitter).
func (a *joinAttestor) AdmitReplica(shardID uint64, raftAddr string) error {
	return a.gate.Admit(context.Background(), joinattest.Candidate{ShardID: shardID, RaftAddr: raftAddr})
}

// answer records ev as the verdict about raftAddr.
func (a *joinAttestor) answer(raftAddr string, ev joinattest.Evidence) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.evidence[raftAddr] = ev
}

// attestAt records a passing verdict about raftAddr collected at the given time.
func (a *joinAttestor) attestAt(raftAddr string, collected time.Time) {
	a.answer(raftAddr, joinattest.Evidence{RaftAddr: raftAddr, CollectedAt: collected, Passed: true})
}

func (a *joinAttestor) attest(raftAddrs ...string) {
	for _, addr := range raftAddrs {
		a.attestAt(addr, time.Now())
	}
}

// expire makes the evidence about raftAddr too old.
func (a *joinAttestor) expire(raftAddr string) {
	a.attestAt(raftAddr, time.Now().Add(-2*joinTestMaxAge))
}

// attestedHost is an AdminHost with a join gate.
type attestedHost struct {
	*mockHost
	joins *joinAttestor
}

func (h *attestedHost) AdmitReplica(shardID uint64, raftAddr string) error {
	return h.joins.AdmitReplica(shardID, raftAddr)
}

// attestedRaftHost is a RaftHost with a join gate, which it asks before it
// adds a follower, as the daemon's does.
type attestedRaftHost struct {
	*fakeRaftHost
	joins *joinAttestor
}

func (h *attestedRaftHost) AdmitReplica(shardID uint64, raftAddr string) error {
	return h.joins.AdmitReplica(shardID, raftAddr)
}

func (h *attestedRaftHost) AddFollowerNode(ctx context.Context, shardID, replicaID uint64, raftAddr string) error {
	if err := h.AdmitReplica(shardID, raftAddr); err != nil {
		return err
	}
	return h.fakeRaftHost.AddFollowerNode(ctx, shardID, replicaID, raftAddr)
}

var (
	_ ReplicaAdmitter = (*attestedHost)(nil)
	_ ReplicaAdmitter = (*attestedRaftHost)(nil)
)

// requireJoinRefused fails unless err is the join gate's refusal of raftAddr
// for reason.
func requireJoinRefused(t *testing.T, err error, raftAddr, reason string) {
	t.Helper()
	var refused *joinattest.RefusedError
	if !errors.Is(err, joinattest.ErrRefused) || !errors.As(err, &refused) {
		t.Fatalf("err = %v; want a joinattest refusal", err)
	}
	if refused.Candidate.RaftAddr != raftAddr || !strings.Contains(refused.Error(), reason) {
		t.Fatalf("refusal = %v; want one of %s for %q", refused, raftAddr, reason)
	}
}

// TestCreateForTenant_JoinGateRefusesMultiReplica verifies that with a join
// gate behind the scheduler's filter, as the daemon wires it, a dedicated-raft
// create whose other replicas have no attestation is refused before any
// placement is written or any key is distributed, so no reconciler finds a
// placement to found a group from, while a one-replica create still succeeds.
func TestCreateForTenant_JoinGateRefusesMultiReplica(t *testing.T) {
	t.Parallel()

	nodes := healthyNodes("node1", "node2", "node3")
	dist := &captureDistributor{}
	lookup := &fakeTenantBarrierLookup{tb: newTestTenantBarrier(t, "rt")}
	raftInfo := &tenant.TenantInfo{ID: "rt", IsolationType: tenant.IsolationRaft}
	svc, store := newDistributorDatabaseService(t, raftInfo, dist, lookup, "node1:63001", nodes)
	ds, ok := svc.(*DatabaseService)
	if !ok {
		t.Fatalf("service is %T, want *DatabaseService", svc)
	}
	joins := newJoinAttestor(t)
	joins.attest(nodes[0].RaftAddr)
	scheduler, err := placement.NewScheduler(&staticTopology{nodes: nodes},
		placement.WithReplicaFilter(func(_ string, shardID uint64, raftAddr string) error {
			return joins.AdmitReplica(shardID, raftAddr)
		}))
	if err != nil {
		t.Fatalf("placement.NewScheduler: %v", err)
	}
	ds.placementScheduler = scheduler

	ctx := tenant.WithTenantID(context.Background(), "rt")
	cfg := testDBConfig("payments")
	cfg.Replicas = 3
	_, err = svc.CreateForTenant(ctx, cfg)
	// All three nodes are healthy: the two the gate refuses are the missing ones.
	var short *placement.InsufficientNodesError
	if !errors.As(err, &short) || short.Have != 1 || short.Need != 3 {
		t.Fatalf("3-replica create = %v, want *placement.InsufficientNodesError with 1 of 3 nodes", err)
	}
	if len(dist.calls) != 0 {
		t.Errorf("DistributeTenantKey called %d times on a refused create, want 0", len(dist.calls))
	}
	placed, err := store.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(placed) != 0 {
		t.Fatalf("refused create wrote %d placements, want 0", len(placed))
	}

	single := testDBConfig("ledger")
	single.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, single); err != nil {
		t.Fatalf("1-replica create under the gate: %v", err)
	}
	if placed, err = store.List(context.Background()); err != nil || len(placed) != 1 {
		t.Fatalf("after the 1-replica create List = %d placements, %v; want 1", len(placed), err)
	}
}
