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

package server

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

const (
	replicaKeyTenant  = "acme"
	replicaKeyDB      = "app"
	replicaKeyShardID = uint64(2500)
)

// replicaNode is one simulated serving node of replicaKeyTenant: its own
// barrier registry, Raft host and shard factory.
type replicaNode struct {
	host        *quicraft.Host
	mux         *database.MultiplexLogDB
	src         *fakeRaftInfoSource
	factory     *RaftBackendFactory
	dataRoot    string
	fingerprint string
}

// newReplicaNode builds a node and initializes the tenant's barrier on it
// under passphrase. The node generates the tenant key itself, as every
// replica does.
func newReplicaNode(t *testing.T, passphrase string) *replicaNode {
	t.Helper()
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	allocVal, ok := testVolumeAllocators.Load(reg)
	if !ok {
		t.Fatal("the registry has no volume allocator")
	}
	sealtest.ReserveVolumeTenant(t, allocVal.(volume.Allocator), replicaKeyTenant)
	dataRoot, tb, err := reg.RegisterVolumeTenant(ctx, replicaKeyTenant, false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, replicaKeyTenant, seal.MustCredentials(ctx, []byte(passphrase))); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	fingerprint, err := tb.Barrier().KeyFingerprint(ctx)
	if err != nil {
		t.Fatalf("KeyFingerprint: %v", err)
	}
	host, mux := newSharedTestHostWithMux(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	return &replicaNode{host: host, mux: mux, src: src, factory: f, dataRoot: dataRoot, fingerprint: fingerprint}
}

// twoReplicasOfOneTenant returns two nodes that initialized one tenant with
// one passphrase and hold different keys for it. Both resolve the tenant's
// database to the first node's directory, so a start on the second runs over
// the files the first one wrote.
func twoReplicasOfOneTenant(t *testing.T, dedicatedWAL bool) (writer, other *replicaNode) {
	t.Helper()
	const passphrase = "one-passphrase-for-every-replica"
	writer, other = newReplicaNode(t, passphrase), newReplicaNode(t, passphrase)
	if writer.fingerprint == "" || writer.fingerprint == other.fingerprint {
		t.Fatalf("key fingerprints %q and %q: each replica must hold a key of its own", writer.fingerprint, other.fingerprint)
	}
	for _, n := range []*replicaNode{writer, other} {
		n.src.add(replicaKeyTenant, replicaKeyDB, replicaKeyShardID, writer.dataRoot)
		if dedicatedWAL {
			n.src.setDedicated(replicaKeyTenant, replicaKeyDB)
		}
	}
	return writer, other
}

// writeAndStop writes a value through the node's shard and stops the shard,
// which releases the locks on its files.
func (n *replicaNode) writeAndStop(ctx context.Context, t *testing.T, value string) {
	t.Helper()
	svcs, err := n.factory.Services(ctx, replicaKeyTenant, replicaKeyDB)
	if err != nil {
		t.Fatalf("Services on the writing replica: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte(value)); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	if err := n.factory.Close(replicaKeyTenant, replicaKeyDB); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// requireNoShard fails if the node runs the tenant's shard, or still routes
// its log to a dedicated WAL.
func (n *replicaNode) requireNoShard(t *testing.T) {
	t.Helper()
	if started := n.factory.ListOnHost(); len(started) != 0 {
		t.Fatalf("shards on the host after the refusal: %v; want none", started)
	}
	if info, err := n.host.ShardInfo(replicaKeyShardID); err == nil {
		t.Fatalf("the host runs shard %d after the refusal: %+v", replicaKeyShardID, info)
	}
	if n.mux.IsDedicated(replicaKeyShardID) {
		t.Fatal("the refused shard left its dedicated WAL registered")
	}
}

// requireReads starts the node's shard again and reads value back: the files
// were whole and the refused start changed none of them, so the key alone
// decided the refusal.
func (n *replicaNode) requireReads(ctx context.Context, t *testing.T, value string) {
	t.Helper()
	svcs, err := n.factory.Services(ctx, replicaKeyTenant, replicaKeyDB)
	if err != nil {
		t.Fatalf("Services under the key that wrote the files: %v", err)
	}
	got, err := getWhenReadable(ctx, t, svcs.KV.Get, "k")
	if err != nil || string(got) != value {
		t.Fatalf("KV.Get = %q, %v; want %q", got, err, value)
	}
}

// TestDedicatedWAL_AnotherReplicasKey_Refused proves a dedicated WAL written
// under one replica's tenant key does not open under another replica's key
// for the same tenant, though both were initialized with one passphrase: the
// shard does not start, and the refusal is a TenantWALUnavailableError.
func TestDedicatedWAL_AnotherReplicasKey_Refused(t *testing.T) {
	ctx := context.Background()
	writer, other := twoReplicasOfOneTenant(t, true)
	const value = "written-under-the-first-replicas-key"
	writer.writeAndStop(ctx, t, value)

	svcs, err := other.factory.Services(ctx, replicaKeyTenant, replicaKeyDB)
	var unavailable *database.TenantWALUnavailableError
	if svcs != nil || !errors.As(err, &unavailable) {
		t.Fatalf("Services over another replica's WAL = %v, %v; want no services and a TenantWALUnavailableError", svcs, err)
	}
	if unavailable.TenantID != replicaKeyTenant || unavailable.ShardID != replicaKeyShardID {
		t.Fatalf("the refusal names %s/%d; want %s/%d", unavailable.TenantID, unavailable.ShardID, replicaKeyTenant, replicaKeyShardID)
	}
	if !errors.Is(err, quicraftseal.ErrDecryptionFailed) {
		t.Fatalf("Services = %v; want the cause ErrDecryptionFailed", err)
	}
	other.requireNoShard(t)
	writer.requireReads(ctx, t, value)
}

// TestTenantStore_AnotherReplicasKey_Refused proves the same for the
// state-machine store. The shard has no dedicated WAL, so the second node
// brings an empty log of its own and the store is the only file set of the
// first replica that it opens. No WAL is at fault, so the refusal is the
// factory's RaftBackendError and not a TenantWALUnavailableError.
func TestTenantStore_AnotherReplicasKey_Refused(t *testing.T) {
	ctx := context.Background()
	writer, other := twoReplicasOfOneTenant(t, false)
	const value = "written-under-the-first-replicas-key"
	writer.writeAndStop(ctx, t, value)

	svcs, err := other.factory.Services(ctx, replicaKeyTenant, replicaKeyDB)
	var refused *RaftBackendError
	if svcs != nil || !errors.As(err, &refused) {
		t.Fatalf("Services over another replica's store = %v, %v; want no services and a RaftBackendError", svcs, err)
	}
	if !errors.Is(err, quicraftseal.ErrDecryptionFailed) {
		t.Fatalf("Services = %v; want the cause ErrDecryptionFailed", err)
	}
	other.requireNoShard(t)
	writer.requireReads(ctx, t, value)
}
