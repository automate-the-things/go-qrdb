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

package featuregate_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/joinattest"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	joinShard  = 70
	joinTenant = "acme"
	joinDB     = "orders"

	nodeOne   = "n1:7000"
	nodeTwo   = "n2:7000"
	nodeThree = "n3:7000" // the joiner; a member the gate otherwise admits
)

// errProposed ends a path at its first membership proposal.
var errProposed = errors.New("membership change proposed")

// joinVerdict answers every join with the same evidence.
type joinVerdict struct {
	evidence func(c joinattest.Candidate) *joinattest.Evidence

	mu    sync.Mutex
	asked []joinattest.Candidate
}

func (v *joinVerdict) VerifyJoin(_ context.Context, c joinattest.Candidate) (*joinattest.Evidence, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.asked = append(v.asked, c)
	return v.evidence(c), nil
}

// joinHost is the Raft host of replica 1, the leader of joinShard, with the
// join gate in front of it. It records every membership change proposed to it
// and answers errProposed.
type joinHost struct {
	service.AdminHost
	gate       *featuregate.Gate
	membership *quicraft.Membership
	proposed   []string
}

func (h *joinHost) propose(change string) error {
	h.proposed = append(h.proposed, change)
	return errProposed
}

func (h *joinHost) AdmitReplica(shardID uint64, addr string) error {
	return h.gate.AdmitReplica(shardID, addr)
}

func (h *joinHost) AdmitReplicaAt(shardID uint64, addr string) (featuregate.ConfigBinding, error) {
	return h.gate.AdmitReplicaAt(shardID, addr)
}

func (h *joinHost) CheckConfigBinding(shardID uint64, b featuregate.ConfigBinding) error {
	return h.gate.CheckConfigBinding(shardID, b)
}

func (h *joinHost) ProposeBound(ctx context.Context, shardID uint64, b featuregate.ConfigBinding, propose func(stop <-chan struct{}) (<-chan struct{}, error)) error {
	return h.gate.ProposeBound(ctx, shardID, b, propose)
}

func (h *joinHost) NodeIdentity() string { return "" }

func (h *joinHost) LeaderID(uint64) (uint64, bool, error) { return 1, true, nil }

func (h *joinHost) LeaderReplicaID(context.Context, uint64) (uint64, bool, error) {
	return 1, true, nil
}

func (h *joinHost) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	return h.membership, nil
}

func (h *joinHost) NodeHostInfo(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	return &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{{ShardID: joinShard, ReplicaID: 1}}}
}

func (h *joinHost) RequestAddNodeWithIdentity(context.Context, uint64, uint64, string, string, uint64, ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	return nil, h.propose("add voter")
}

func (h *joinHost) RequestAddObserverWithIdentity(context.Context, uint64, uint64, string, string, uint64, ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	return nil, h.propose("add observer")
}

func (h *joinHost) RequestRemoveNode(context.Context, uint64, uint64, uint64) (*quicraft.RequestState, error) {
	return nil, h.propose("remove")
}

func (h *joinHost) RequestLeaderTransfer(context.Context, uint64, uint64) error {
	return h.propose("transfer")
}

func (h *joinHost) AddFollowerNode(context.Context, uint64, uint64, string) error {
	return h.propose("add voter")
}

func (h *joinHost) AddObserver(context.Context, uint64, uint64, string) error {
	return h.propose("add observer")
}

func (h *joinHost) RemoveFollowerNode(context.Context, uint64, uint64) error {
	return h.propose("remove")
}

func (h *joinHost) PromoteObserver(context.Context, uint64, uint64, string) error {
	return h.propose("promote")
}

// joinKV is an in-memory placement KV.
type joinKV struct{ entries map[string][]byte }

func (kv *joinKV) Put(_ context.Context, key string, value []byte) error {
	kv.entries[key] = value
	return nil
}

func (kv *joinKV) Get(_ context.Context, key string) ([]byte, error) { return kv.entries[key], nil }

func (kv *joinKV) Delete(_ context.Context, key string) error {
	delete(kv.entries, key)
	return nil
}

func (kv *joinKV) Scan(_ context.Context, prefix string, fn func(string, []byte) error) error {
	for key, value := range kv.entries {
		if strings.HasPrefix(key, prefix) {
			if err := fn(key, value); err != nil {
				return err
			}
		}
	}
	return nil
}

func (kv *joinKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	if !bytes.Equal(kv.entries[key], expected) {
		return false, nil
	}
	kv.entries[key] = next
	return true, nil
}

func (kv *joinKV) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	if _, ok := kv.entries[key]; ok {
		return false, nil
	}
	kv.entries[key] = value
	return true, nil
}

// joinTopology lists the nodes a scale-up may use.
type joinTopology struct{}

func (joinTopology) Nodes() []placement.NodeLoad {
	var nodes []placement.NodeLoad
	for _, addr := range []string{nodeOne, nodeTwo, nodeThree} {
		nodes = append(nodes, placement.NodeLoad{NodeID: addr, RaftAddr: addr, Healthy: true})
	}
	return nodes
}

// runningShards is a ShardLifecycle whose shards all run already.
type runningShards struct{}

func (runningShards) Attach(context.Context, string, string) error { return nil }
func (runningShards) Close(string, string) error                   { return nil }
func (runningShards) CloseAndPurge(string, string) error           { return nil }
func (runningShards) ListStarted() []server.StartedShard           { return nil }
func (runningShards) StartedAsObserver(string, string) bool        { return false }

// loggedErrors collects the errors a component logs instead of returning.
type loggedErrors struct {
	slog.Handler
	errs *[]error
}

func newLoggedErrors() loggedErrors {
	return loggedErrors{Handler: slog.DiscardHandler, errs: new([]error)}
}

func (l loggedErrors) Enabled(context.Context, slog.Level) bool { return true }

func (l loggedErrors) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok {
			*l.errs = append(*l.errs, err)
		}
		return true
	})
	return nil
}

func (l loggedErrors) err() error { return errors.Join(*l.errs...) }

func joinPlacement(replicas ...placement.Replica) *placement.Placement {
	return &placement.Placement{
		TenantID: joinTenant, Database: joinDB, ShardID: joinShard,
		RF: len(replicas), LeaderReplicaID: 1, Replicas: replicas,
	}
}

func joinReplica(id uint64, addr string, state placement.ReplicaState) placement.Replica {
	return placement.Replica{ReplicaID: id, NodeID: addr, RaftAddr: addr, State: state}
}

// joinPaths are the paths that make a node a member of a running group, each
// joining nodeThree and returning the error it was refused with.
var joinPaths = []struct {
	name       string
	membership quicraft.Membership
	placement  *placement.Placement
	run        func(t *testing.T, h *joinHost, store *placement.Store) error
}{
	{
		name:       "admin add",
		membership: quicraft.Membership{Nodes: map[uint64]string{1: nodeOne, 2: nodeTwo}},
		run: func(t *testing.T, h *joinHost, _ *placement.Store) error {
			return service.NewAdminService(h).AddMember(t.Context(), joinShard, 3, nodeThree, "")
		},
	},
	{
		name:       "observer add",
		membership: quicraft.Membership{Nodes: map[uint64]string{1: nodeOne, 2: nodeTwo}},
		run: func(t *testing.T, h *joinHost, _ *placement.Store) error {
			adder, ok := service.NewAdminService(h).(service.ObserverMemberAdder)
			if !ok {
				t.Fatal("the admin service adds no observers")
			}
			return adder.AddObserverMember(t.Context(), joinShard, 3, nodeThree, "")
		},
	},
	{
		name: "promotion",
		membership: quicraft.Membership{
			Nodes:     map[uint64]string{1: nodeOne, 2: nodeTwo},
			Observers: map[uint64]string{3: nodeThree},
		},
		run: func(t *testing.T, h *joinHost, _ *placement.Store) error {
			promoter, ok := service.NewAdminService(h).(service.MemberPromoter)
			if !ok {
				t.Fatal("the admin service promotes no observers")
			}
			return promoter.PromoteMember(t.Context(), joinShard, 3)
		},
	},
	{
		name: "scale-up",
		placement: joinPlacement(
			joinReplica(1, nodeOne, placement.ReplicaStateActive),
			joinReplica(2, nodeTwo, placement.ReplicaStateActive)),
		run: func(t *testing.T, h *joinHost, store *placement.Store) error {
			scheduler, err := placement.NewScheduler(joinTopology{})
			if err != nil {
				t.Fatal(err)
			}
			svc := service.NewDatabaseService(databasetest.NewManager(slog.New(slog.DiscardHandler), t.TempDir()),
				service.WithRaftHost(h), service.WithPlacementStore(store),
				service.WithPlacementScheduler(scheduler), service.WithLocalNodeID(nodeOne))
			_, err = svc.ScaleForTenant(tenant.WithTenantID(t.Context(), joinTenant), joinDB, 3)
			return err
		},
	},
	{
		name:       "rebalance of a shared shard",
		membership: quicraft.Membership{Nodes: map[uint64]string{1: nodeOne, 2: nodeTwo}},
		run: func(t *testing.T, h *joinHost, _ *placement.Store) error {
			return rebalanceToNodeThree(t, h)
		},
	},
	{
		name: "rebalance of a tenant's shard",
		placement: joinPlacement(
			joinReplica(1, nodeOne, placement.ReplicaStateActive),
			joinReplica(2, nodeTwo, placement.ReplicaStateActive)),
		run: func(t *testing.T, h *joinHost, store *placement.Store) error {
			return rebalanceToNodeThree(t, h, service.WithRebalanceRaftHost(h),
				service.WithRebalancePlacementStore(store), service.WithRebalanceSelfNodeID(nodeOne))
		},
	},
	{
		name: "reconciler",
		placement: joinPlacement(
			joinReplica(1, nodeOne, placement.ReplicaStateActive),
			joinReplica(3, nodeThree, placement.ReplicaStateObserverReady)),
		run: func(t *testing.T, h *joinHost, store *placement.Store) error {
			logged := newLoggedErrors()
			r := server.NewTenantShardReconciler(store, runningShards{}, nodeOne, slog.New(logged), server.WithPromoter(h))
			r.ReconcileOnce(t.Context())
			return logged.err()
		},
	},
}

// rebalanceToNodeThree moves joinShard from nodeTwo to nodeThree and returns
// the failure of the move, which the rebalancer logs to the default logger.
func rebalanceToNodeThree(t *testing.T, h *joinHost, opts ...service.RebalanceServiceOption) error {
	t.Helper()
	logged := newLoggedErrors()
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	slog.SetDefault(slog.New(logged))
	svc := service.NewRebalanceService(h, opts...)
	res, err := svc.ExecuteRebalance(t.Context(), &service.RebalancePlanResult{
		Moves: []service.RebalanceMovePlan{{ShardID: joinShard, FromNode: nodeTwo, ToNode: nodeThree}},
	})
	if err != nil {
		t.Fatalf("ExecuteRebalance: %v", err)
	}
	if res.MovesFailed != 1 {
		t.Fatalf("ExecuteRebalance failed %d moves, want 1", res.MovesFailed)
	}
	return logged.err()
}

// SPEC row ephemeral-replica-join: every path that makes a node a member of a
// group asks the one join gate, and a refusal leaves the membership and the
// placement as they were. The fresh case shows that each path reaches its
// proposal, so a refusal is the gate's.
func TestAdmitReplica_EveryPathAsksTheJoinGate(t *testing.T) {
	const maxAge = time.Minute
	verdicts := []struct {
		name     string
		admitted bool
		evidence func(c joinattest.Candidate) *joinattest.Evidence
	}{
		{"fresh", true, func(c joinattest.Candidate) *joinattest.Evidence {
			return &joinattest.Evidence{RaftAddr: c.RaftAddr, CollectedAt: time.Now(), Passed: true}
		}},
		{"stale", false, func(c joinattest.Candidate) *joinattest.Evidence {
			return &joinattest.Evidence{RaftAddr: c.RaftAddr, CollectedAt: time.Now().Add(-2 * maxAge), Passed: true}
		}},
		{"missing", false, func(joinattest.Candidate) *joinattest.Evidence { return nil }},
		{"about another node", false, func(joinattest.Candidate) *joinattest.Evidence {
			return &joinattest.Evidence{RaftAddr: nodeTwo, CollectedAt: time.Now(), Passed: true}
		}},
	}
	for _, path := range joinPaths {
		for _, verdict := range verdicts {
			t.Run(path.name+"/"+verdict.name, func(t *testing.T) {
				v := &joinVerdict{evidence: verdict.evidence}
				h := &joinHost{gate: featuregate.NewAttestingTestGate(t, v, maxAge), membership: &path.membership}
				store, err := placement.NewStore(&joinKV{entries: map[string][]byte{}})
				if err != nil {
					t.Fatal(err)
				}
				if path.placement != nil {
					if err := store.Put(t.Context(), path.placement); err != nil {
						t.Fatal(err)
					}
				}

				err = path.run(t, h, store)

				want := joinattest.Candidate{ShardID: joinShard, RaftAddr: nodeThree}
				if len(v.asked) == 0 || slices.ContainsFunc(v.asked, func(c joinattest.Candidate) bool { return c != want }) {
					t.Errorf("verifier asked about %+v, want only %+v", v.asked, want)
				}
				if verdict.admitted {
					if errors.Is(err, joinattest.ErrRefused) || len(h.proposed) != 1 {
						t.Fatalf("admitted joiner: err = %v, proposed %q, want one proposal", err, h.proposed)
					}
					return
				}
				if !errors.Is(err, joinattest.ErrRefused) {
					t.Errorf("err = %v, want joinattest.ErrRefused", err)
				}
				if len(h.proposed) != 0 {
					t.Errorf("a refused joiner had %q proposed", h.proposed)
				}
				if path.placement == nil {
					return
				}
				got, err := store.Get(t.Context(), joinTenant, joinDB)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got.Replicas, path.placement.Replicas) {
					t.Errorf("placement after the refusal = %+v, want %+v", got.Replicas, path.placement.Replicas)
				}
			})
		}
	}
}
