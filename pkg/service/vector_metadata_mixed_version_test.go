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

package service_test

import (
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// mvGroups reports one fixed membership for every shard: the test's group
// is also the gate's system shard.
type mvGroups struct{ replicas map[uint64]string }

func (g mvGroups) GroupMembership(uint64) (featuregate.GroupMembership, error) {
	return featuregate.GroupMembership{ConfigChangeID: 1, Replicas: maps.Clone(g.replicas)}, nil
}

// mvAdverts is the advertisement store every gate reads. The watch is
// unavailable, so the gates learn changes on their refresh tick.
type mvAdverts struct {
	mu      sync.Mutex
	members map[uint64]cluster.Member
}

func (a *mvAdverts) set(m cluster.Member) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.members[m.NodeID] = m
}

func (a *mvAdverts) PutMember(context.Context, uint64, []byte, time.Duration) error { return nil }
func (a *mvAdverts) DeleteMember(context.Context, uint64) error                     { return nil }
func (a *mvAdverts) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return nil, errors.New("mixed-version test: no advertisement watch")
}

func (a *mvAdverts) ListMembers(context.Context) ([]cluster.Member, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Collect(maps.Values(a.members)), nil
}

// mvActivations is the replicated activation record, shared by every gate.
type mvActivations struct {
	mu   sync.Mutex
	keys map[string][]byte
}

func (k *mvActivations) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, ok := k.keys[key]; ok {
		return false, nil
	}
	k.keys[key] = value
	return true, nil
}

func (k *mvActivations) ListAll(_ context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []string
	for key := range k.keys {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	return out, nil
}

func (k *mvActivations) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return k.ListAll(ctx, prefix)
}

// mvHost is one replica's apply host. A replica with no gate stands for a
// binary from before vector-metadata-merge: it runs no gate of its own (a
// gate always counts its own node as supporting every feature it knows) and
// reports nothing enabled. Every proposal is counted.
type mvHost struct {
	*raftbackend.HostAdapter
	gate      atomic.Pointer[featuregate.Gate]
	proposals atomic.Int64
}

func (h *mvHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	g := h.gate.Load()
	return g != nil && g.Enabled(shardID, f)
}

func (h *mvHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	h.proposals.Add(1)
	return h.HostAdapter.SyncPropose(ctx, shardID, cmd)
}

func (h *mvHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	h.proposals.Add(1)
	return h.HostAdapter.ProposeWithMode(ctx, shardID, cmd, mode)
}

// mvStorage is the host vector storage with the two merge-layout writes.
type mvStorage interface {
	vectorstorage.Storage
	UpdateVectorMetadata(ctx context.Context, namespace string, id uint64, metadata map[string]string, merge bool, deleteKeys []string, updatedAt int64) error
	PatchNamespace(ctx context.Context, namespace string, indexConfig, metadata map[string]string, updatedAt int64) error
}

// decodePreMergeVectorUpdateMetadata transcribes the OpVectorUpdateMetadata
// decoder of the release before vector-metadata-merge: the metadata block
// follows the timestamp, there is no flags byte, the update always
// replaces, and trailing bytes are ignored.
func decodePreMergeVectorUpdateMetadata(payload []byte) (string, map[string]string, error) {
	const reason = "vector update metadata"
	if len(payload) < 2 {
		return "", nil, &protocol.InvalidCommandError{Reason: reason + ": truncated name"}
	}
	nameLen := int(binary.LittleEndian.Uint16(payload))
	off := 2 + nameLen
	if off+16 > len(payload) {
		return "", nil, &protocol.InvalidCommandError{Reason: reason + ": truncated id/timestamp"}
	}
	name := string(payload[2:off])
	off += 16
	metadata, _, err := protocol.ReadParamBlock(payload, off, reason)
	if err != nil {
		return "", nil, err
	}
	return name, metadata, nil
}

// TestVectorMetadata_MixedVersionGroupHoldsMergeUntilEveryReplicaUpgrades
// runs a three-replica Raft group in which replica 3 is still on the
// release before vector-metadata-merge (it does not advertise the feature
// and runs no gate). A merging metadata update and a namespace patch are
// refused with *feature.NotActiveError before anything is proposed, because
// they travel on opcodes (OpVectorMergeMetadata, OpVectorIndexPatch) the old
// release does not dispatch. A replace keeps OpVectorUpdateMetadata in the
// old layout, which the old decoder reads to the same update, so it is
// proposed and applied while the group is mixed. Once replica 3 upgrades the
// gate opens on every replica, the held writes apply, and every replica
// reads the same result.
func TestVectorMetadata_MixedVersionGroupHoldsMergeUntilEveryReplicaUpgrades(t *testing.T) {
	const shardID = 4343
	ctx := context.Background()
	c := raftharness.NewCluster(t, 3)
	members := map[uint64]string{1: c.Addrs[0], 2: c.Addrs[1], 3: c.Addrs[2]}
	for i, host := range c.Hosts {
		if err := host.StartShard(members, false, store.NewMVCCCreateFunc(store.WithMemFS()), quicraftconfig.Config{
			ShardID: shardID, ReplicaID: uint64(i + 1), MemberIdentities: c.Identities,
		}); err != nil {
			t.Fatalf("StartShard(host %d): %v", i, err)
		}
	}
	c.WaitReadable(t, shardID, c.Hosts...)

	var oldFeatures []string
	for _, name := range featuregate.SupportedNames() {
		if name != string(featuregate.VectorMetadataMerge) {
			oldFeatures = append(oldFeatures, name)
		}
	}
	if len(oldFeatures) == len(featuregate.SupportedNames()) {
		t.Fatalf("%s is not a supported feature", featuregate.VectorMetadataMerge)
	}
	adverts := &mvAdverts{members: map[uint64]cluster.Member{}}
	for id, addr := range members {
		adverts.set(cluster.Member{NodeID: id, Address: addr, Features: featuregate.SupportedNames()})
	}
	adverts.set(cluster.Member{NodeID: 3, Address: members[3], Features: oldFeatures})
	activations := &mvActivations{keys: map[string][]byte{}}

	hosts := make([]*mvHost, len(c.Hosts))
	stores := make([]mvStorage, len(c.Hosts))
	for i := range c.Hosts {
		hosts[i] = &mvHost{HostAdapter: raftbackend.New(c.Hosts[i])}
		stg, ok := service.NewHostVectorStorage(hosts[i], shardID).(mvStorage)
		if !ok {
			t.Fatal("host vector storage has no UpdateVectorMetadata or PatchNamespace")
		}
		stores[i] = stg
	}
	startGate := func(i int) {
		t.Helper()
		g, err := featuregate.New(featuregate.Config{
			Self:            featuregate.Self{ReplicaID: uint64(i + 1), Address: members[uint64(i+1)]},
			SystemShardID:   shardID,
			Members:         mvGroups{replicas: members},
			RefreshInterval: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("featuregate.New(replica %d): %v", i+1, err)
		}
		if err := g.Start(ctx, activations, adverts); err != nil {
			t.Fatalf("gate Start(replica %d): %v", i+1, err)
		}
		t.Cleanup(func() { _ = g.Close() })
		hosts[i].gate.Store(g)
	}
	waitEnabled := func(f feature.Feature, replicas ...int) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for _, i := range replicas {
			for !hosts[i].FeatureEnabled(shardID, f) {
				if time.Now().After(deadline) {
					t.Fatalf("%s not enabled on replica %d", f, i+1)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
	// Replicas 1 and 2 run the new binary; replica 3 runs none.
	startGate(0)
	startGate(1)
	waitEnabled(featuregate.VectorEngine, 0, 1)

	if err := stores[0].CreateNamespace(ctx, &vectorstorage.NamespaceInfo{Name: "ns", Dimension: 2}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if err := stores[0].UpsertVector(ctx, "ns", &vectorstorage.VectorValue{
		ID: 1, Embedding: []float32{1, 0}, Metadata: map[string]string{"a": "1", "b": "1"},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	// Mixed versions: replica 3 lacks the feature, so no gate activates it.
	// Give the gates several refresh ticks to (wrongly) activate it.
	time.Sleep(200 * time.Millisecond)
	for i := range hosts {
		if hosts[i].FeatureEnabled(shardID, featuregate.VectorMetadataMerge) {
			t.Fatalf("%s enabled on replica %d while replica 3 does not advertise it", featuregate.VectorMetadataMerge, i+1)
		}
	}
	before := make([]int64, len(hosts))
	for i := range hosts {
		before[i] = hosts[i].proposals.Load()
	}
	refused := map[string]func() error{
		"merge update": func() error {
			return stores[0].UpdateVectorMetadata(ctx, "ns", 1, map[string]string{"b": "2"}, true, []string{"a"}, 2)
		},
		"namespace patch": func() error {
			return stores[0].PatchNamespace(ctx, "ns", nil, map[string]string{"owner": "x"}, 2)
		},
	}
	for name, call := range refused {
		var notActive *feature.NotActiveError
		if err := call(); !errors.As(err, &notActive) || notActive.Feature != featuregate.VectorMetadataMerge {
			t.Fatalf("%s on a mixed-version group: err = %v, want *feature.NotActiveError for %s", name, err, featuregate.VectorMetadataMerge)
		}
	}
	for i := range hosts {
		if got := hosts[i].proposals.Load(); got != before[i] {
			t.Fatalf("replica %d proposed %d entries while %s was inactive", i+1, got-before[i], featuregate.VectorMetadataMerge)
		}
	}

	// Why the gate holds: a merge or patch entry carries an opcode replica
	// 3's release has no handler for, while a replace entry is the bytes that
	// release writes and its decoder reads them to the same update.
	for _, p := range []protocol.VectorUpdateMetadataParams{
		{Name: "ns", ID: 1, TimestampUnixNano: 2, Metadata: map[string]string{"b": "2"}, Merge: true, DeleteKeys: []string{"a"}},
		{Name: "ns", ID: 1, TimestampUnixNano: 2, Metadata: map[string]string{"b": "2"}, Merge: true},
	} {
		cmd, err := protocol.EncodeVectorUpdateMetadata(p)
		if err != nil {
			t.Fatalf("EncodeVectorUpdateMetadata(%+v): %v", p, err)
		}
		if cmd[0] != protocol.OpVectorMergeMetadata {
			t.Fatalf("merge entry %+v has opcode %d, want OpVectorMergeMetadata", p, cmd[0])
		}
	}
	patch, err := protocol.EncodeVectorIndexReconfigure(protocol.VectorIndexReconfigureParams{Name: "ns", Patch: true})
	if err != nil {
		t.Fatalf("EncodeVectorIndexReconfigure: %v", err)
	}
	if patch[0] != protocol.OpVectorIndexPatch {
		t.Fatalf("patch entry has opcode %d, want OpVectorIndexPatch", patch[0])
	}
	replace := protocol.VectorUpdateMetadataParams{Name: "ns", ID: 1, TimestampUnixNano: 2, Metadata: map[string]string{"c": "3"}}
	cmd, err := protocol.EncodeVectorUpdateMetadata(replace)
	if err != nil {
		t.Fatalf("EncodeVectorUpdateMetadata(replace): %v", err)
	}
	if name, metadata, err := decodePreMergeVectorUpdateMetadata(cmd[1:]); cmd[0] != protocol.OpVectorUpdateMetadata || err != nil || name != "ns" || !maps.Equal(metadata, replace.Metadata) {
		t.Fatalf("the pre-merge decoder reads the replace entry as op %d %q %v %v; want op 76 ns %v", cmd[0], name, metadata, err, replace.Metadata)
	}

	// A replace is not held: it applies on every replica of the mixed group.
	if err := stores[1].UpdateVectorMetadata(ctx, "ns", 1, map[string]string{"c": "3"}, false, nil, 2); err != nil {
		t.Fatalf("replace update on a mixed-version group: %v", err)
	}
	for i, stg := range stores {
		got, err := stg.GetVector(ctx, "ns", 1)
		if err != nil {
			t.Fatalf("GetVector on replica %d: %v", i+1, err)
		}
		if want := map[string]string{"c": "3"}; !maps.Equal(got.Metadata, want) {
			t.Fatalf("replica %d metadata after the replace = %v, want %v", i+1, got.Metadata, want)
		}
	}

	// Replica 3 upgrades: it advertises the feature and runs the new
	// binary's gate. The gate opens on every replica.
	adverts.set(cluster.Member{NodeID: 3, Address: members[3], Features: featuregate.SupportedNames()})
	startGate(2)
	waitEnabled(featuregate.VectorMetadataMerge, 0, 1, 2)

	if err := stores[2].UpdateVectorMetadata(ctx, "ns", 1, map[string]string{"b": "2"}, true, []string{"a"}, 3); err != nil {
		t.Fatalf("merge update through replica 3 after the upgrade: %v", err)
	}
	if err := stores[1].PatchNamespace(ctx, "ns", nil, map[string]string{"owner": "x"}, 3); err != nil {
		t.Fatalf("namespace patch through replica 2 after the upgrade: %v", err)
	}
	wantMeta := map[string]string{"b": "2", "c": "3"}
	for i, stg := range stores {
		got, err := stg.GetVector(ctx, "ns", 1)
		if err != nil {
			t.Fatalf("GetVector on replica %d: %v", i+1, err)
		}
		if !maps.Equal(got.Metadata, wantMeta) || !slices.Equal(got.Embedding, []float32{1, 0}) {
			t.Fatalf("replica %d vector = %v %v, want %v [1 0]", i+1, got.Metadata, got.Embedding, wantMeta)
		}
		info, err := stg.GetNamespaceInfo(ctx, "ns")
		if err != nil {
			t.Fatalf("GetNamespaceInfo on replica %d: %v", i+1, err)
		}
		if info.Name != "ns" || info.Dimension != 2 || info.Metadata["owner"] != "x" {
			t.Fatalf("replica %d namespace = %+v, want name ns, dimension 2, owner=x", i+1, info)
		}
	}
}
