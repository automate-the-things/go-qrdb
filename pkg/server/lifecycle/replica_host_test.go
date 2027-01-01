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

//go:build !integration

package lifecycle

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// dedicatedAdderShard is the dedicated shard these tests found on host 0.
const dedicatedAdderShard = uint64(1000)

// newAdderCluster forms a two-host system shard and founds a one-replica
// dedicated shard on host 0, so replicas can be added to it on host 1 — a
// host whose identity only the system shard has committed.
func newAdderCluster(t *testing.T) (*raftharness.Cluster, *replicaHost) {
	t.Helper()
	c := raftharness.NewCluster(t, 2)
	if err := c.Hosts[0].StartShard(map[uint64]string{1: c.Addrs[0]}, false, c.CreateFn(), quicraftconfig.Config{
		ShardID: dedicatedAdderShard, ReplicaID: 1, MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(dedicated): %v", err)
	}
	c.WaitReadable(t, dedicatedAdderShard, c.Hosts[0])
	return c, &replicaHost{host: c.Hosts[0]}
}

// TestReplicaHost_AddsCommitTheHostIdentity pins both add paths on a
// host with a transport: the replica placed on host 1 is committed with the
// identity the system shard committed for host 1, found by its address.
func TestReplicaHost_AddsCommitTheHostIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		add      func(a *replicaHost, ctx context.Context, addr string) error
		observer bool
	}{
		{name: "AddFollowerNode", add: func(a *replicaHost, ctx context.Context, addr string) error {
			return a.AddFollowerNode(ctx, dedicatedAdderShard, 2, addr)
		}},
		{name: "AddObserver", observer: true, add: func(a *replicaHost, ctx context.Context, addr string) error {
			return a.AddObserver(ctx, dedicatedAdderShard, 2, addr)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, adder := newAdderCluster(t)
			ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
			defer cancel()
			if err := tc.add(adder, ctx, c.Addrs[1]); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			// The leader has applied the change once the add returns; the
			// local view is read because a linearizable read would need the
			// new voter, which is never started here.
			m, err := c.Hosts[0].ShardMembership(dedicatedAdderShard)
			if err != nil {
				t.Fatalf("ShardMembership: %v", err)
			}
			roster := m.Nodes
			if tc.observer {
				roster = m.Observers
			}
			if roster[2] != c.Addrs[1] {
				t.Fatalf("replica 2 not added: nodes %v, observers %v", m.Nodes, m.Observers)
			}
			if m.Identities[2] != c.Identities[2] {
				t.Fatalf("replica 2 committed %q, want host 1's identity %q", m.Identities[2], c.Identities[2])
			}
		})
	}
}

// TestReplicaHost_RefusesAnUnknownHost pins the refusal branch of both
// add paths: an address no committed membership names has no identity the
// cluster can vouch for, so nothing is proposed.
func TestReplicaHost_RefusesAnUnknownHost(t *testing.T) {
	c, adder := newAdderCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	for name, add := range map[string]func() error{
		"AddFollowerNode": func() error { return adder.AddFollowerNode(ctx, dedicatedAdderShard, 3, "127.0.0.1:9") },
		"AddObserver":     func() error { return adder.AddObserver(ctx, dedicatedAdderShard, 3, "127.0.0.1:9") },
	} {
		err := add()
		var mie *service.MemberIdentityError
		var unknown *cluster.MemberIdentityUnknownError
		if !errors.As(err, &mie) || !errors.As(err, &unknown) || unknown.ReplicaID != 3 {
			t.Fatalf("%s = %v, want a *service.MemberIdentityError naming replica 3", name, err)
		}
	}
	m, err := c.Hosts[0].ShardMembership(dedicatedAdderShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if len(m.Nodes)+len(m.Observers) != 1 {
		t.Fatalf("a refused add must propose nothing: nodes %v, observers %v", m.Nodes, m.Observers)
	}
}

// The rest of the replica host: a nil gate admits every replica, an added
// replica is removed, the leader is reported, and a leader transfer to a
// replica the group does not hold is refused by the host.
func TestReplicaHost_RemoveLeaderAndTransfer(t *testing.T) {
	c, adder := newAdderCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	if err := adder.AdmitReplica(dedicatedAdderShard, c.Addrs[1]); err != nil {
		t.Fatalf("AdmitReplica with no gate = %v; want admitted", err)
	}
	leader, ok, err := adder.LeaderReplicaID(ctx, dedicatedAdderShard)
	if err != nil || !ok || leader != 1 {
		t.Fatalf("LeaderReplicaID = %d, %v, %v; want replica 1", leader, ok, err)
	}
	if err := adder.AddObserver(ctx, dedicatedAdderShard, 2, c.Addrs[1]); err != nil {
		t.Fatalf("AddObserver: %v", err)
	}
	if err := adder.RemoveFollowerNode(ctx, dedicatedAdderShard, 2); err != nil {
		t.Fatalf("RemoveFollowerNode: %v", err)
	}
	m, err := c.Hosts[0].ShardMembership(dedicatedAdderShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if _, still := m.Observers[2]; still {
		t.Fatalf("replica 2 still a member after removal: %v", m.Observers)
	}
	if err := adder.RequestLeaderTransfer(ctx, dedicatedAdderShard, 9); err == nil {
		t.Fatal("a leader transfer to a replica the group does not hold was accepted")
	}
}

// refusingHost is a Raft host that answers its first requests with refusals,
// in order, and counts every request. It stands in for the moment right after
// an election in which the host names this replica the leader and still
// refuses its requests. info, when set, replaces the host's own ShardInfo.
type refusingHost struct {
	*quicraft.Host
	refusals []error
	requests int
	info     func() (*quicraft.ShardInfo, error)
}

// refuse counts a request and returns the refusal it meets, if any is left.
func (h *refusingHost) refuse() error {
	h.requests++
	if h.requests <= len(h.refusals) {
		return h.refusals[h.requests-1]
	}
	return nil
}

func (h *refusingHost) ShardInfo(shardID uint64) (*quicraft.ShardInfo, error) {
	if h.info != nil {
		return h.info()
	}
	return h.Host.ShardInfo(shardID)
}

func (h *refusingHost) RequestAddNodeWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, index uint64, opts ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	if err := h.refuse(); err != nil {
		return nil, err
	}
	return h.Host.RequestAddNodeWithIdentity(ctx, shardID, replicaID, addr, identity, index, opts...)
}

func (h *refusingHost) RequestAddObserverWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, index uint64, opts ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	if err := h.refuse(); err != nil {
		return nil, err
	}
	return h.Host.RequestAddObserverWithIdentity(ctx, shardID, replicaID, addr, identity, index, opts...)
}

func (h *refusingHost) RequestRemoveNode(ctx context.Context, shardID, replicaID, index uint64) (*quicraft.RequestState, error) {
	if err := h.refuse(); err != nil {
		return nil, err
	}
	return h.Host.RequestRemoveNode(ctx, shardID, replicaID, index)
}

func (h *refusingHost) RequestLeaderTransfer(ctx context.Context, shardID, target uint64) error {
	if err := h.refuse(); err != nil {
		return err
	}
	return h.Host.RequestLeaderTransfer(ctx, shardID, target)
}

// TestReplicaHost_RefusedRightAfterElection pins every request made in the
// moment after an election in which the host refuses the leader itself as "not
// leader": it is made once more, and its change commits.
func TestReplicaHost_RefusedRightAfterElection(t *testing.T) {
	// step is one request and what the group's membership holds after it.
	type step struct {
		name    string
		request func(ctx context.Context, a *replicaHost, addr string) error
		holds   func(m *quicraft.Membership, addr string) bool
	}
	// The steps of a group run in order. The voter has a group of its own: a
	// group never takes back the node of a replica it removed.
	for name, steps := range map[string][]step{
		"voter": {{
			name: "AddFollowerNode",
			request: func(ctx context.Context, a *replicaHost, addr string) error {
				return a.AddFollowerNode(ctx, dedicatedAdderShard, 2, addr)
			},
			holds: func(m *quicraft.Membership, addr string) bool { return m.Nodes[2] == addr },
		}},
		"observer": {{
			name: "AddObserver",
			request: func(ctx context.Context, a *replicaHost, addr string) error {
				return a.AddObserver(ctx, dedicatedAdderShard, 2, addr)
			},
			holds: func(m *quicraft.Membership, addr string) bool { return m.Observers[2] == addr },
		}, {
			name: "RemoveFollowerNode",
			request: func(ctx context.Context, a *replicaHost, _ string) error {
				return a.RemoveFollowerNode(ctx, dedicatedAdderShard, 2)
			},
			holds: func(m *quicraft.Membership, _ string) bool { return len(m.Observers) == 0 && len(m.Nodes) == 1 },
		}, {
			// A transfer to the replica that leads already changes nothing.
			name: "RequestLeaderTransfer",
			request: func(ctx context.Context, a *replicaHost, _ string) error {
				return a.RequestLeaderTransfer(ctx, dedicatedAdderShard, 1)
			},
			holds: func(m *quicraft.Membership, _ string) bool { return len(m.Nodes) == 1 },
		}},
	} {
		t.Run(name, func(t *testing.T) {
			c, adder := newAdderCluster(t)
			ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
			defer cancel()
			for _, step := range steps {
				host := &refusingHost{Host: c.Hosts[0], refusals: []error{
					&quicraft.NotLeaderError{ShardID: dedicatedAdderShard, LeaderID: 1},
				}}
				adder.host = host
				if err := step.request(ctx, adder, c.Addrs[1]); err != nil {
					t.Fatalf("%s refused once right after the election = %v, want it made again", step.name, err)
				}
				if host.requests != 2 {
					t.Fatalf("%s made %d requests, want 2", step.name, host.requests)
				}
				m, err := c.Hosts[0].ShardMembership(dedicatedAdderShard)
				if err != nil {
					t.Fatalf("%s: ShardMembership: %v", step.name, err)
				}
				if !step.holds(m, c.Addrs[1]) {
					t.Fatalf("%s is not in the membership: nodes %v, observers %v", step.name, m.Nodes, m.Observers)
				}
			}
		})
	}
}

// TestReplicaHost_RefusalReturned pins the refusals that are not made again: a
// replica that does not lead, a leadership that cannot be read, a change that
// may have been applied, another error, and a second refusal. Each is returned
// as the host gave it, and nothing is proposed.
func TestReplicaHost_RefusalReturned(t *testing.T) {
	c, adder := newAdderCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	self := &quicraft.NotLeaderError{ShardID: dedicatedAdderShard, LeaderID: 1}
	other := &quicraft.NotLeaderError{ShardID: dedicatedAdderShard, LeaderID: 2}
	second := &quicraft.NotLeaderError{ShardID: dedicatedAdderShard}
	maybe := &quicraft.MaybeAppliedError{Err: self}
	for _, tc := range []struct {
		name     string
		refusals []error
		info     func() (*quicraft.ShardInfo, error)
		want     error
		requests int
	}{
		{name: "another replica leads", refusals: []error{other}, want: other, requests: 1,
			info: func() (*quicraft.ShardInfo, error) { return &quicraft.ShardInfo{LeaderID: 2}, nil }},
		{name: "leadership unreadable", refusals: []error{self}, want: self, requests: 1,
			info: func() (*quicraft.ShardInfo, error) { return nil, quicraft.ErrClosed }},
		{name: "maybe applied", refusals: []error{maybe}, want: maybe, requests: 1},
		{name: "another error", refusals: []error{quicraft.ErrSystemBusy}, want: quicraft.ErrSystemBusy, requests: 1},
		{name: "refused twice", refusals: []error{self, second}, want: second, requests: 2},
	} {
		for name, request := range map[string]func() error{
			"AddFollowerNode":       func() error { return adder.AddFollowerNode(ctx, dedicatedAdderShard, 2, c.Addrs[1]) },
			"AddObserver":           func() error { return adder.AddObserver(ctx, dedicatedAdderShard, 2, c.Addrs[1]) },
			"RemoveFollowerNode":    func() error { return adder.RemoveFollowerNode(ctx, dedicatedAdderShard, 2) },
			"RequestLeaderTransfer": func() error { return adder.RequestLeaderTransfer(ctx, dedicatedAdderShard, 1) },
		} {
			host := &refusingHost{Host: c.Hosts[0], refusals: tc.refusals, info: tc.info}
			adder.host = host
			// The very error, not one that only matches it: every
			// *quicraft.NotLeaderError is the same to errors.Is.
			if err := request(); err != tc.want { //nolint:errorlint // identity is what is pinned
				t.Fatalf("%s, %s = %v, want %v", name, tc.name, err, tc.want)
			}
			if host.requests != tc.requests {
				t.Fatalf("%s, %s made %d requests, want %d", name, tc.name, host.requests, tc.requests)
			}
		}
	}
	m, err := c.Hosts[0].ShardMembership(dedicatedAdderShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if len(m.Nodes)+len(m.Observers) != 1 {
		t.Fatalf("a refused change must propose nothing: nodes %v, observers %v", m.Nodes, m.Observers)
	}
}

// A cancelled context ends a membership change at once.
func TestReplicaHost_CancelledContext(t *testing.T) {
	_, adder := newAdderCluster(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := adder.RemoveFollowerNode(ctx, dedicatedAdderShard, 2); err == nil {
		t.Fatal("RemoveFollowerNode with a cancelled context succeeded")
	}
}

// A change to a group the host does not run is refused by the host, never
// waited on.
func TestReplicaHost_UnknownGroupRefused(t *testing.T) {
	c, adder := newAdderCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	const unknownShard = 4242
	if err := adder.RemoveFollowerNode(ctx, unknownShard, 2); err == nil {
		t.Fatal("RemoveFollowerNode on a group the host does not run succeeded")
	}
	if _, _, err := adder.LeaderReplicaID(ctx, unknownShard); err == nil {
		t.Fatal("LeaderReplicaID of a group the host does not run succeeded")
	}
	if err := adder.AddObserver(ctx, unknownShard, 2, c.Addrs[1]); err == nil {
		t.Fatal("AddObserver on a group the host does not run succeeded")
	}
	if err := adder.AddFollowerNode(ctx, unknownShard, 2, c.Addrs[1]); err == nil {
		t.Fatal("AddFollowerNode on a group the host does not run succeeded")
	}
}

// gateGroups is a featuregate.MembershipSource holding fixed memberships.
type gateGroups map[uint64]featuregate.GroupMembership

func (g gateGroups) GroupMembership(shardID uint64) (featuregate.GroupMembership, error) {
	m, ok := g[shardID]
	if !ok {
		return featuregate.GroupMembership{}, errors.New("shard not ready")
	}
	return m, nil
}

// gateAdverts is a cluster.MembershipStore holding fixed live advertisements.
type gateAdverts []cluster.Member

func (gateAdverts) PutMember(context.Context, uint64, []byte, time.Duration) error { return nil }
func (gateAdverts) DeleteMember(context.Context, uint64) error                     { return nil }
func (gateAdverts) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return nil, errors.New("no watch")
}
func (a gateAdverts) ListMembers(context.Context) ([]cluster.Member, error) { return a, nil }

// gateNoActivations is a system store with no activated feature.
type gateNoActivations struct{}

func (gateNoActivations) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, nil
}
func (gateNoActivations) ListAll(context.Context, string) ([]string, error)   { return nil, nil }
func (gateNoActivations) ListStale(context.Context, string) ([]string, error) { return nil, nil }
func (gateNoActivations) Delete(context.Context, string) error                { return nil }
func (gateNoActivations) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}
func (gateNoActivations) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("key not found")
}

// TestReplicaHost_GateRefusesAnUnsupportingNode pins the admission branch of
// a gated host: the dedicated group's replicas advertise every feature, so a
// replica on a node that advertises none is refused by the feature gate, and
// neither add path proposes anything.
func TestReplicaHost_GateRefusesAnUnsupportingNode(t *testing.T) {
	c, adder := newAdderCluster(t)
	gate, err := featuregate.New(featuregate.Config{
		Self:          featuregate.Self{ReplicaID: 1},
		SystemShardID: 1,
		Members: gateGroups{
			1:                   {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1:1", 2: "n2:1", 3: "n3:1"}},
			dedicatedAdderShard: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1:1", 2: "n2:1"}},
		},
	})
	if err != nil {
		t.Fatalf("featuregate.New: %v", err)
	}
	t.Cleanup(func() { _ = gate.Close() })
	if err := gate.Start(context.Background(), gateNoActivations{}, gateAdverts{
		{NodeID: 2, Address: "n2:1", Features: featuregate.SupportedNames()},
		{NodeID: 3, Address: "n3:1"},
	}); err != nil {
		t.Fatalf("gate.Start: %v", err)
	}
	adder.gate = gate
	if err := adder.AdmitReplica(dedicatedAdderShard, "n2:1"); err != nil {
		t.Fatalf("AdmitReplica(n2) = %v, want admitted: it advertises every feature", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	for name, add := range map[string]func() error{
		"AdmitReplica":    func() error { return adder.AdmitReplica(dedicatedAdderShard, "n3:1") },
		"AddFollowerNode": func() error { return adder.AddFollowerNode(ctx, dedicatedAdderShard, 3, "n3:1") },
		"AddObserver":     func() error { return adder.AddObserver(ctx, dedicatedAdderShard, 3, "n3:1") },
	} {
		var refused *featuregate.UnsupportedReplicaError
		if err := add(); !errors.As(err, &refused) || refused.Address != "n3:1" || refused.ShardID != dedicatedAdderShard {
			t.Fatalf("%s = %v, want *featuregate.UnsupportedReplicaError for n3:1", name, err)
		}
	}
	m, err := c.Hosts[0].ShardMembership(dedicatedAdderShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if len(m.Nodes)+len(m.Observers) != 1 {
		t.Fatalf("a refused add must propose nothing: nodes %v, observers %v", m.Nodes, m.Observers)
	}
}

// stalledShard is a dedicated shard founded with check-quorum off.
const stalledShard = uint64(1001)

// newStalledGroup founds a one-replica shard with check-quorum off on a
// transport-less host and adds replica 2, a voter that never starts, so the
// leader keeps leading a group that can commit nothing further: every later
// config change is accepted and then waits on its context. A transport-less
// host binds no member identity, so an add reads nothing from the group and
// reaches its proposal. The harness cluster lends its state machine.
func newStalledGroup(t *testing.T) *replicaHost {
	t.Helper()
	c := raftharness.NewCluster(t, 1)
	root := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(root, "wal"),
		NodeHostDir:   filepath.Join(root, "nodehost"),
		RaftAddress:   "127.0.0.1:63997",
		ListenAddress: "127.0.0.1:63997",
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost(transport-less): %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	if err := host.StartShard(map[uint64]string{1: "127.0.0.1:63997"}, false, c.CreateFn(), quicraftconfig.Config{
		ShardID: stalledShard, ReplicaID: 1, CheckQuorum: quicraftconfig.BoolPtr(false),
	}); err != nil {
		t.Fatalf("StartShard(stalled): %v", err)
	}
	c.WaitReadable(t, stalledShard, host)
	adder := &replicaHost{host: host}
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	if err := adder.AddFollowerNode(ctx, stalledShard, 2, "127.0.0.1:2"); err != nil {
		t.Fatalf("AddFollowerNode(2): %v", err)
	}
	return adder
}

// TestReplicaHost_ContextEndsAnUncommittedChange pins the wait of every
// membership change: a change the group cannot commit ends with its
// context's error once the context's deadline passes.
func TestReplicaHost_ContextEndsAnUncommittedChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(a *replicaHost, ctx context.Context) error
	}{
		{name: "RemoveFollowerNode", change: func(a *replicaHost, ctx context.Context) error {
			return a.RemoveFollowerNode(ctx, stalledShard, 2)
		}},
		{name: "AddFollowerNode", change: func(a *replicaHost, ctx context.Context) error {
			return a.AddFollowerNode(ctx, stalledShard, 3, "127.0.0.1:3")
		}},
		{name: "AddObserver", change: func(a *replicaHost, ctx context.Context) error {
			return a.AddObserver(ctx, stalledShard, 3, "127.0.0.1:3")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adder := newStalledGroup(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := tc.change(adder, ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s on a group that cannot commit = %v, want %v", tc.name, err, context.DeadlineExceeded)
			}
		})
	}
}
