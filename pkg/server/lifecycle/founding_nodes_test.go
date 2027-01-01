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

package lifecycle_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// nodeIdentity is a member identity made of one hex digit.
func nodeIdentity(digit string) string { return "spki:" + strings.Repeat(digit, 64) }

// foundedHost is a local host that answers as a member of a cluster with the
// membership members, or fails to read it with err.
type foundedHost struct {
	*backend.LocalBackend
	members quicraft.Membership
	err     error
}

func (h *foundedHost) NodeIdentity() string { return h.members.Identities[1] }

func (h *foundedHost) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	if h.err != nil {
		return nil, h.err
	}
	return &h.members, nil
}

// newFoundedHost has the voters 1, 2, 3 and 5 and the observer 4.
func newFoundedHost() *foundedHost {
	return &foundedHost{LocalBackend: newLocalHost(), members: quicraft.Membership{
		Nodes:     map[uint64]string{1: "one.example:1", 2: "two.example:1", 3: "three.example:1", 5: "five.example:1"},
		Observers: map[uint64]string{4: "four.example:1"},
		Identities: map[uint64]string{
			1: nodeIdentity("1"), 2: nodeIdentity("2"), 3: nodeIdentity("3"), 4: nodeIdentity("4"), 5: nodeIdentity("5"),
		},
	}}
}

const ledgerKey = "__sys:cluster_join_identities/"

// ledgerRecord is the join ledger's record of the node at addr, as stored.
func ledgerRecord(t *testing.T, n *lifecycle.Node, addr string) string {
	t.Helper()
	data, err := n.KV.Get(context.Background(), ledgerKey+spiffe.NodeURI("qrdb.cluster", addr))
	var absent *service.KeyNotFoundError
	if err != nil && !errors.As(err, &absent) {
		t.Fatalf("Get %s: %v", addr, err)
	}
	return string(data)
}

// A node that founds the cluster records itself and the founding nodes its
// configuration names, and nobody else, as the system tenant's.
func TestStartClusterJoin_RecordsTheFoundersAsSystemNodes(t *testing.T) {
	n := joinNodeOver(t, newFoundedHost())
	n.ClusterCAProv = nil
	cfg := joinConfig(t, false)
	cfg.FoundingIdentities = map[uint64]string{
		1: nodeIdentity("1"),
		2: nodeIdentity("2"),
		3: nodeIdentity("a"), // another key than the committed one
		4: nodeIdentity("4"), // an observer
		6: nodeIdentity("6"), // no member
	}
	start := func() map[string]string {
		t.Helper()
		if _, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); err != nil {
			t.Fatalf("StartClusterJoin: %v", err)
		}
		got := map[string]string{}
		for _, addr := range []string{"one", "two", "three", "four", "five", "six"} {
			got[addr] = ledgerRecord(t, n, addr+".example:1")
		}
		return got
	}

	first := start()
	for addr, want := range map[string]struct {
		replicaID uint64
		identity  string
	}{"one": {1, nodeIdentity("1")}, "two": {2, nodeIdentity("2")}} {
		var rec struct {
			ReplicaID  uint64 `json:"replica_id"`
			Identity   string `json:"identity"`
			SystemNode bool   `json:"system_node"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(first[addr], "admitted:")), &rec); err != nil {
			t.Fatalf("record of %s: %q: %v", addr, first[addr], err)
		}
		if !rec.SystemNode || rec.ReplicaID != want.replicaID || rec.Identity != want.identity {
			t.Errorf("record of %s = %+v, want system node %d with %s", addr, rec, want.replicaID, want.identity)
		}
	}
	for _, addr := range []string{"three", "four", "five", "six"} {
		if first[addr] != "" {
			t.Errorf("record of %s = %q, want none", addr, first[addr])
		}
	}

	for addr, record := range start() {
		if record != first[addr] {
			t.Errorf("a restart changed the record of %s from %q to %q", addr, first[addr], record)
		}
	}
}

// gatedFoundedHost is a foundedHost that negotiates features.
type gatedFoundedHost struct {
	*foundedHost
	active atomic.Bool
}

func (h *gatedFoundedHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	return shardID == shard.ShardKV && f == featuregate.SystemNodeRecord && h.active.Load()
}

// A cluster being founded has activated no feature yet. Its founders start and
// are recorded without the mark, and get it once every member knows it.
func TestStartClusterJoin_FoundersAreMarkedOnceEveryMemberKnowsTheMark(t *testing.T) {
	host := &gatedFoundedHost{foundedHost: newFoundedHost()}
	n := joinNodeOver(t, host)
	n.ClusterCAProv = nil
	cfg := joinConfig(t, false)
	cfg.FoundingIdentities = map[uint64]string{1: nodeIdentity("1"), 2: nodeIdentity("2")}
	if _, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); err != nil {
		t.Fatalf("StartClusterJoin before the activation: %v", err)
	}
	founders := map[string]string{"one.example:1": nodeIdentity("1"), "two.example:1": nodeIdentity("2")}
	// Long enough for the node to have looked at the feature more than once.
	time.Sleep(600 * time.Millisecond)
	for addr, identity := range founders {
		record := ledgerRecord(t, n, addr)
		if !strings.Contains(record, identity) || strings.Contains(record, "system_node") {
			t.Errorf("before the activation, record of %s = %q, want its identity and no mark", addr, record)
		}
	}

	host.active.Store(true)
	for addr, identity := range founders {
		record := ""
		for deadline := time.Now().Add(10 * time.Second); !strings.Contains(record, `"system_node":true`); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("after the activation, record of %s = %q, want the mark", addr, record)
			}
			record = ledgerRecord(t, n, addr)
		}
		if !strings.Contains(record, identity) {
			t.Errorf("the mark changed the record of %s to %q", addr, record)
		}
	}
}

// A founder that stops before the activation stops waiting for it, and marks
// nothing afterwards.
func TestStartClusterJoin_WaitForTheMarkEndsWithTheNode(t *testing.T) {
	host := &gatedFoundedHost{foundedHost: newFoundedHost()}
	n := joinNodeOver(t, host)
	n.ClusterCAProv = nil
	cfg := joinConfig(t, false)
	cfg.FoundingIdentities = map[uint64]string{1: nodeIdentity("1")}
	if _, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); err != nil {
		t.Fatalf("StartClusterJoin: %v", err)
	}
	n.StopWork()
	host.active.Store(true)
	time.Sleep(600 * time.Millisecond)
	if record := ledgerRecord(t, n, "one.example:1"); strings.Contains(record, "system_node") {
		t.Errorf("record = %q after the node's work ended, want no mark", record)
	}
}

// A node that joins names no founding nodes, and records none.
func TestStartClusterJoin_AJoinerRecordsNoSystemNode(t *testing.T) {
	n := joinNodeOver(t, newFoundedHost())
	n.ClusterCAProv = nil
	if _, err := lifecycle.StartClusterJoin(context.Background(), n, joinConfig(t, false)); err != nil {
		t.Fatalf("StartClusterJoin: %v", err)
	}
	for _, addr := range []string{"one", "two", "three", "four", "five"} {
		if record := ledgerRecord(t, n, addr+".example:1"); record != "" {
			t.Errorf("record of %s = %q, want none", addr, record)
		}
	}
}

// A record that names another key for a founder stands, and does not keep the
// node from starting.
func TestStartClusterJoin_AContradictingRecordStands(t *testing.T) {
	n := joinNodeOver(t, newFoundedHost())
	n.ClusterCAProv = nil
	record := `admitted:{"admitted_at":"2026-01-02T03:04:05Z","not_after":"0001-01-01T00:00:00Z","replica_id":1,"identity":"` +
		nodeIdentity("b") + `","added":true}`
	if err := n.KV.Put(context.Background(), ledgerKey+spiffe.NodeURI("qrdb.cluster", "one.example:1"), []byte(record)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	cfg := joinConfig(t, false)
	cfg.FoundingIdentities = map[uint64]string{1: nodeIdentity("1")}
	if _, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); err != nil {
		t.Fatalf("StartClusterJoin: %v", err)
	}
	if got := ledgerRecord(t, n, "one.example:1"); got != record {
		t.Errorf("record = %q, want it unchanged", got)
	}
}

// errLedgerDown is the store error of failingKV.
var errLedgerDown = errors.New("the store is down")

// failingKV refuses every conditional write.
type failingKV struct{ service.KVServicer }

func (failingKV) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, errLedgerDown
}

// A founder that cannot be recorded fails the start with the reason.
func TestStartClusterJoin_FoundersNotRecordedFailsTheStart(t *testing.T) {
	cfg := joinConfig(t, false)
	cfg.FoundingIdentities = map[uint64]string{1: nodeIdentity("1")}
	var recordErr *lifecycle.JoinIdentityRecordError

	host := newFoundedHost()
	n := joinNodeOver(t, host)
	n.ClusterCAProv = nil
	kv := n.KV
	n.KV = failingKV{kv}
	if _, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); !errors.As(err, &recordErr) || !errors.Is(err, errLedgerDown) {
		t.Errorf("with a store that is down = %v, want *lifecycle.JoinIdentityRecordError over its error", err)
	}

	n.KV = kv
	host.err = errors.New("no leader")
	var readErr *cluster.MembershipReadError
	if _, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); !errors.As(err, &recordErr) || !errors.As(err, &readErr) {
		t.Errorf("with an unreadable membership = %v, want *lifecycle.JoinIdentityRecordError over *cluster.MembershipReadError", err)
	}
}
