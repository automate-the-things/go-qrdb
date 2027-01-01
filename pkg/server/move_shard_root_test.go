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
	"os"
	"path/filepath"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// TestMoveStoreCloser_ReopenFollowsRootMove: go-quicraft pins a replica's
// DataDir in its bootstrap record and refuses a start under any other. A
// volume move copies the tenant's tree, the WAL holding that record included,
// onto another root and restarts the shards there. Through the move's reopen
// the record follows the files onto the destination; a start under a root
// the move did not name is still refused, and once the reopen is done the
// factory forgets the move.
func TestMoveStoreCloser_ReopenFollowsRootMove(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tenant    string
		shardID   uint64
		dedicated bool
	}{
		{name: "dedicated WAL", tenant: "mvd", shardID: 2400, dedicated: true},
		{name: "shared WAL", tenant: "mvs", shardID: 2401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, mux := newSharedTestHostWithMux(t)
			reg := newVolumePooledRegistry(t)
			src := newFakeRaftInfoSource()
			f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
				volTestLogger(), WithMultiplexLogDB(mux))
			t.Cleanup(func() { _ = f.CloseAll() })
			ctx := context.Background()

			rootA, _ := registerVolumeTenant(t, reg, tc.tenant)
			src.add(tc.tenant, "app", tc.shardID, rootA)
			if tc.dedicated {
				src.setDedicated(tc.tenant, "app")
			}
			if err := f.Attach(ctx, tc.tenant, "app"); err != nil {
				t.Fatalf("start under the source root: %v", err)
			}
			if err := f.Close(tc.tenant, "app"); err != nil {
				t.Fatalf("stop: %v", err)
			}

			// The move's copy: the whole tenant tree onto two other roots.
			pools := t.TempDir()
			rootB := filepath.Join(pools, "b", tc.tenant)
			rootC := filepath.Join(pools, "c", tc.tenant)
			for _, root := range []string{rootB, rootC} {
				if err := os.CopyFS(root, os.DirFS(rootA)); err != nil {
					t.Fatalf("copy the tenant tree to %s: %v", root, err)
				}
			}
			dirOf := func(root string) string { return filepath.Join(root, "databases", "app") }

			// The move closed the tenant's stores (its barrier stays open in
			// this test) and its settle reopens them under the destination.
			newCloser := func() *MoveStoreCloser {
				return &MoveStoreCloser{shards: f,
					closed:      map[string][]string{tc.tenant: {"app"}},
					barrierOpen: map[string]bool{tc.tenant: true}}
			}
			closer := newCloser()
			if err := closer.ExpectTenantRootMove(ctx, tc.tenant, rootA, rootB); err != nil {
				t.Fatalf("ExpectTenantRootMove: %v", err)
			}
			noFactoryMove := func(when string) {
				t.Helper()
				f.mu.Lock()
				n := len(f.rootMoves)
				f.mu.Unlock()
				if n != 0 {
					t.Fatalf("%s: the factory still holds %d shard root moves", when, n)
				}
			}
			recordDir := func() string {
				t.Helper()
				rec, found, err := mux.GetBootstrap(tc.shardID, sharedHostReplicaID)
				if err != nil || !found {
					t.Fatalf("GetBootstrap = %v, found %v; want the record", err, found)
				}
				return rec.DataDir
			}

			// A root the move did not name keeps go-quicraft's refusal, the
			// reopen stays pending, and nothing of the move stays with the
			// factory or in the record.
			src.add(tc.tenant, "app", tc.shardID, rootC)
			if err := closer.OpenTenantStores(ctx, tc.tenant); !errors.Is(err, quicraft.ErrInvalidOperation) {
				t.Fatalf("reopen under an unrelated root = %v; want quicraft.ErrInvalidOperation", err)
			}
			noFactoryMove("after the refused reopen")
			// (A dedicated WAL is detached again with the refused start, so
			// only the shared WAL's record is readable here.)
			if !tc.dedicated {
				if got := recordDir(); got != dirOf(rootA) {
					t.Fatalf("bootstrap record DataDir after the refused reopen = %q; want %q", got, dirOf(rootA))
				}
			}

			// A start outside the move's reopen gets no override, even under
			// the destination the move named.
			src.add(tc.tenant, "app", tc.shardID, rootB)
			if err := f.Attach(ctx, tc.tenant, "app"); !errors.Is(err, quicraft.ErrInvalidOperation) {
				t.Fatalf("start outside the reopen = %v; want quicraft.ErrInvalidOperation", err)
			}

			// The reopen's retry under the destination starts the shard, and
			// its record names the destination.
			if err := closer.RetryReopen(ctx, tc.tenant); err != nil {
				t.Fatalf("reopen under the move's destination: %v", err)
			}
			if got := recordDir(); got != dirOf(rootB) {
				t.Fatalf("bootstrap record DataDir = %q; want %q", got, dirOf(rootB))
			}
			noFactoryMove("after the reopen")
			closer.mu.Lock()
			_, kept := closer.rootMoves[tc.tenant]
			closer.mu.Unlock()
			if kept {
				t.Fatal("the move's roots outlive the finished reopen")
			}
		})
	}
}

// TestFollowRootMove_RestoreUndoesTheRewrite: the record a move rewrote for
// a start goes back to the directory it named when that start fails, so a
// failed start leaves go-quicraft's DataDir check as it found it.
func TestFollowRootMove_RestoreUndoesTheRewrite(t *testing.T) {
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	ctx := context.Background()
	const tenant, shardID = "mvr", uint64(2402)

	rootA, _ := registerVolumeTenant(t, reg, tenant)
	src.add(tenant, "app", shardID, rootA)
	if err := f.Attach(ctx, tenant, "app"); err != nil {
		t.Fatalf("start under the source root: %v", err)
	}
	if err := f.Close(tenant, "app"); err != nil {
		t.Fatalf("stop: %v", err)
	}
	rootB := filepath.Join(t.TempDir(), "b", tenant)
	dirA := filepath.Join(rootA, "databases", "app")
	dirB := filepath.Join(rootB, "databases", "app")

	// Another shard of the tenant is not covered by the move.
	if err := f.SetShardRootMove(tenant, "other", rootA, rootB); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	restore, err := f.followRootMoveLocked(tenant, "app", shardID, sharedHostReplicaID, dirB)
	f.mu.Unlock()
	if err != nil {
		t.Fatalf("followRootMoveLocked for an uncovered shard: %v", err)
	}
	if rec, _, _ := mux.GetBootstrap(shardID, sharedHostReplicaID); rec.DataDir != dirA {
		t.Fatalf("an uncovered shard's record = %q; want %q", rec.DataDir, dirA)
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}

	if err := f.SetShardRootMove(tenant, "app", rootA, rootB); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	restore, err = f.followRootMoveLocked(tenant, "app", shardID, sharedHostReplicaID, dirB)
	f.mu.Unlock()
	if err != nil {
		t.Fatalf("followRootMoveLocked: %v", err)
	}
	if rec, _, _ := mux.GetBootstrap(shardID, sharedHostReplicaID); rec.DataDir != dirB {
		t.Fatalf("rewritten record = %q; want %q", rec.DataDir, dirB)
	}
	if err := restore(); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if rec, _, _ := mux.GetBootstrap(shardID, sharedHostReplicaID); rec.DataDir != dirA {
		t.Fatalf("restored record = %q; want %q", rec.DataDir, dirA)
	}
}
