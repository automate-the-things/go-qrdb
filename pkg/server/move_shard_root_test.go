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

			closer := &MoveStoreCloser{shards: f}
			if err := closer.ExpectTenantRootMove(ctx, tc.tenant, rootA, rootB); err != nil {
				t.Fatalf("ExpectTenantRootMove: %v", err)
			}

			// A root the move did not name keeps go-quicraft's refusal.
			src.add(tc.tenant, "app", tc.shardID, rootC)
			if err := f.Attach(ctx, tc.tenant, "app"); !errors.Is(err, quicraft.ErrInvalidOperation) {
				t.Fatalf("start under an unrelated root = %v; want quicraft.ErrInvalidOperation", err)
			}

			// The destination the move named starts, and its record names it.
			src.add(tc.tenant, "app", tc.shardID, rootB)
			if err := f.Attach(ctx, tc.tenant, "app"); err != nil {
				t.Fatalf("start under the move's destination: %v", err)
			}
			rec, found, err := mux.GetBootstrap(tc.shardID, sharedHostReplicaID)
			if err != nil || !found {
				t.Fatalf("GetBootstrap = %v, found %v; want the record", err, found)
			}
			if rec.DataDir != dirOf(rootB) {
				t.Fatalf("bootstrap record DataDir = %q; want %q", rec.DataDir, dirOf(rootB))
			}
			closer.finishReopen(tc.tenant)
			f.mu.Lock()
			_, pending := f.rootMoves[tc.tenant]
			f.mu.Unlock()
			if pending {
				t.Fatal("the move's roots outlive the finished reopen")
			}
		})
	}
}
