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

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

const (
	purgeTenant = "pg"
	purgeKeys   = 8

	purgeShardA   = uint64(3101)
	purgeShardB   = uint64(3102)
	purgeShardC   = uint64(3103)
	purgeShardNew = uint64(3104) // b created again under its old name
)

// purgeFixture is one tenant's three databases a, b and c on a shared host,
// all of whose disk state lies under root, so a test can purge b, take the
// state a crash would leave and start the node again on it. The tenant's
// barrier store lies outside root: no test here cuts a write to it.
type purgeFixture struct {
	dedicated bool
	root      string
	reg       *seal.BarrierRegistry
	src       *fakeRaftInfoSource
	sys       *seal.StorageBarrier

	host *quicraft.Host
	mux  *database.MultiplexLogDB
	f    *RaftBackendFactory
}

// newPurgeFixture writes purgeKeys keys to each database and stops the node.
func newPurgeFixture(t *testing.T, dedicated bool) *purgeFixture {
	t.Helper()
	p := &purgeFixture{dedicated: dedicated, reg: newVolumePooledRegistry(t), src: newFakeRaftInfoSource(), sys: newTestSystemBarrier(t)}
	registerVolumeTenant(t, p.reg, purgeTenant)
	pools, err := p.reg.PoolBasePaths(context.Background())
	if err != nil || len(pools) != 1 {
		t.Fatalf("PoolBasePaths = %v, %v; want one pool", pools, err)
	}
	p.root = filepath.Join(pools[0], "node")
	p.place("a", purgeShardA)
	p.place("b", purgeShardB)
	p.place("c", purgeShardC)
	p.open(t)
	p.start(t, "a", "b", "c")
	for _, db := range []string{"a", "b", "c"} {
		p.write(t, db)
	}
	p.shut(t)
	return p
}

func (p *purgeFixture) place(db string, shardID uint64) {
	p.src.add(purgeTenant, db, shardID, filepath.Join(p.root, purgeTenant))
	if p.dedicated {
		p.src.setDedicated(purgeTenant, db)
	}
}

// open starts the host and a factory that has started nothing.
func (p *purgeFixture) open(t *testing.T) {
	t.Helper()
	p.host, p.mux = newSharedTestHostRTT(t, filepath.Join(p.root, "host"), p.sys, 20)
	p.f = NewRaftBackendFactory(p.host, sharedHostReplicaID, sharedHostRaftAddr, p.reg, p.src,
		volTestLogger(), WithMultiplexLogDB(p.mux))
	f := p.f
	t.Cleanup(func() { _ = f.CloseAll() })
}

// shut stops the node and readies its barriers for the next open: closing a
// host seals the epoch barriers it was given.
func (p *purgeFixture) shut(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := p.f.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if err := p.host.Close(); err != nil {
		t.Fatalf("close the host: %v", err)
	}
	if err := p.sys.Seal(); err != nil {
		t.Fatalf("Seal system barrier: %v", err)
	}
	if err := p.sys.Unseal(ctx, seal.MustCredentials(ctx, []byte("mux-shared-wal-test"))); err != nil {
		t.Fatalf("Unseal system barrier: %v", err)
	}
	if err := p.reg.SealTenant(purgeTenant); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := p.reg.UnsealTenant(ctx, purgeTenant, seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
}

// start starts the databases side by side: each start waits for an election.
func (p *purgeFixture) start(t *testing.T, dbs ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	started := make([]<-chan servicesResult, len(dbs))
	for i, db := range dbs {
		started[i] = resolveAsync(ctx, p.f, purgeTenant, db)
	}
	for i, db := range dbs {
		if res := <-started[i]; res.err != nil {
			t.Fatalf("start %s: %v", db, res.err)
		}
	}
}

func (p *purgeFixture) services(t *testing.T, db string) *DatabaseServices {
	t.Helper()
	svcs, err := p.f.Services(context.Background(), purgeTenant, db)
	if err != nil {
		t.Fatalf("Services(%s): %v", db, err)
	}
	return svcs
}

func purgeValue(db string, i int) string { return fmt.Sprintf("%s-value-%d", db, i) }

func (p *purgeFixture) write(t *testing.T, db string) {
	t.Helper()
	svcs := p.services(t, db)
	for i := range purgeKeys {
		if err := svcs.KV.Put(context.Background(), fmt.Sprintf("k%d", i), []byte(purgeValue(db, i))); err != nil {
			t.Fatalf("Put(%s, k%d): %v", db, i, err)
		}
	}
}

// requireWhole asserts db serves every key it acknowledged.
func (p *purgeFixture) requireWhole(t *testing.T, db string) {
	t.Helper()
	svcs := p.services(t, db)
	for i := range purgeKeys {
		got, err := getWhenReadable(context.Background(), t, svcs.KV.Get, fmt.Sprintf("k%d", i))
		if err != nil || string(got) != purgeValue(db, i) {
			t.Fatalf("Get(%s, k%d) = %q, %v; want %q", db, i, got, err, purgeValue(db, i))
		}
	}
}

func (p *purgeFixture) dir(db string) string {
	return filepath.Join(p.root, purgeTenant, "databases", db)
}

// marked lists the purged shards still on disk under a purge mark.
func (p *purgeFixture) marked(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(p.dir("b")))
	if err != nil {
		t.Fatalf("list the tenant's databases: %v", err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			out = append(out, e.Name())
		}
	}
	return out
}

func pathExists(t *testing.T, path string) bool {
	t.Helper()
	_, err := os.Stat(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s: %v", path, err)
	}
	return err == nil
}

// requirePurgeHeld opens the node on what the crash left and asserts W2: b is
// whole under its own name, or it is out of reach and the next start finishes
// its purge, b created again starting empty; a and c lost nothing. gone says
// the purge had passed the point where b may still be whole.
func (p *purgeFixture) requirePurgeHeld(t *testing.T, gone bool) {
	t.Helper()
	p.open(t)
	defer p.shut(t)
	if pathExists(t, p.dir("b")) {
		if gone {
			t.Fatal("the purged database is back under its own name")
		}
		if left := p.marked(t); len(left) != 0 {
			t.Fatalf("b is both live and marked purged: %v", left)
		}
		p.start(t, "a", "b", "c")
		p.requireWhole(t, "b")
	} else {
		p.place("b", purgeShardNew)
		defer p.place("b", purgeShardB)
		p.start(t, "a", "b", "c")
		p.requireRecreatedEmpty(t)
	}
	p.requireWhole(t, "a")
	p.requireWhole(t, "c")
}

// requireRecreatedEmpty asserts that b, created again as purgeShardNew, starts
// empty and takes a write, and that its start left nothing of the purged shard.
func (p *purgeFixture) requireRecreatedEmpty(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	svcs := p.services(t, "b")
	if left := p.marked(t); len(left) != 0 {
		t.Fatalf("the start left %v; want the interrupted purge finished", left)
	}
	if p.f.HasReplicaRecord(purgeShardB, sharedHostReplicaID) {
		t.Fatal("the host's log still holds the purged shard")
	}
	if first, last, err := p.mux.EntryRange(purgeShardB, sharedHostReplicaID); err == nil && last != 0 {
		t.Fatalf("the shared WAL still holds entries %d to %d of the purged shard", first, last)
	}
	var keys []string
	if err := retryWhileReadIndexNotReady(func() (err error) {
		keys, err = svcs.KV.List(ctx, "")
		return err
	}); err != nil || len(keys) != 0 {
		t.Fatalf("b created again lists %v, %v; want it empty", keys, err)
	}
	if err := svcs.KV.Put(ctx, "k0", []byte("second life")); err != nil {
		t.Fatalf("Put to b created again: %v", err)
	}
	got, err := getWhenReadable(ctx, t, svcs.KV.Get, "k0")
	if err != nil || string(got) != "second life" {
		t.Fatalf("Get of b created again = %q, %v", got, err)
	}
}

// eachWALMode runs fn for shards on the shared WAL and on dedicated ones.
func eachWALMode(t *testing.T, fn func(t *testing.T, dedicated bool)) {
	t.Helper()
	t.Run("shared WAL", func(t *testing.T) { fn(t, false) })
	t.Run("dedicated WAL", func(t *testing.T) { fn(t, true) })
}

// TestRaftBackendFactory_CloseAndPurge_OtherShardsSurviveRestart: a purge
// that ran to its end took b, its log included, and nothing of a and c.
func TestRaftBackendFactory_CloseAndPurge_OtherShardsSurviveRestart(t *testing.T) {
	eachWALMode(t, func(t *testing.T, dedicated bool) {
		p := newPurgeFixture(t, dedicated)
		p.open(t)
		p.start(t, "a", "b")
		if err := p.f.CloseAndPurge(purgeTenant, "b"); err != nil {
			t.Fatalf("CloseAndPurge: %v", err)
		}
		if p.f.HasReplicaRecord(purgeShardB, sharedHostReplicaID) {
			t.Fatal("the purge left the shard's log on the host")
		}
		p.shut(t)
		p.requirePurgeHeld(t, true)
	})
}

// TestRaftBackendFactory_CloseAndPurge_PowerLoss_OtherStoresWhole cuts the
// power after sync boundaries of the purge and once it has returned, and
// starts the node on both states a kernel may leave for each cut.
func TestRaftBackendFactory_CloseAndPurge_PowerLoss_OtherStoresWhole(t *testing.T) {
	images := map[string]powerloss.Image{
		"unsynced dropped":       powerloss.DropUnsynced,
		"unsynced removals kept": powerloss.DropUnsyncedKeepRemoves,
	}
	eachWALMode(t, func(t *testing.T, dedicated bool) {
		p := newPurgeFixture(t, dedicated)
		populated := t.TempDir()
		if err := os.CopyFS(populated, os.DirFS(p.root)); err != nil {
			t.Fatalf("save the populated node: %v", err)
		}
		// run purges b with the power cut after boundary cut of the purge
		// (0: only once the purge has returned) and reports the boundaries
		// the purge crossed.
		run := func(t *testing.T, cut int) int {
			if err := os.RemoveAll(p.root); err != nil {
				t.Fatalf("clear the node: %v", err)
			}
			if err := os.CopyFS(p.root, os.DirFS(populated)); err != nil {
				t.Fatalf("restore the populated node: %v", err)
			}
			imageDir := t.TempDir()
			rec := powerloss.New(t, p.root, imageDir)
			restoreWALFS := database.SetDefaultWALFSForTest(rec.WALFS())
			t.Cleanup(restoreWALFS)
			p.open(t)
			p.start(t, "a", "b", "c")
			before := rec.Syncs()
			if cut > 0 {
				rec.CutAfter(before+cut, nil)
			}
			if err := p.f.CloseAndPurge(purgeTenant, "b"); err != nil {
				t.Fatalf("CloseAndPurge: %v", err)
			}
			crossed := rec.Syncs() - before
			returned := !rec.Cut()
			if returned {
				// The state right after the purge returned, before the
				// clean stop below makes more of it durable.
				rec.CutAfter(rec.Syncs()+1, nil)
			}
			p.shut(t)
			for name, img := range images {
				if img == powerloss.DropUnsyncedKeepRemoves && (cut == 1 || cut == 2) {
					continue // nothing is removed yet: both images are one
				}
				t.Run(name, func(t *testing.T) {
					powerloss.RestoreImage(t, p.root, imageDir, img)
					p.requirePurgeHeld(t, returned)
				})
			}
			return crossed
		}
		var total int
		if !t.Run("after the purge", func(t *testing.T) { total = run(t, 0) }) {
			return
		}
		if total < 3 {
			t.Fatalf("the purge crossed %d sync boundaries; want the rename, the log and the removal each made durable", total)
		}
		t.Logf("the purge crossed %d sync boundaries", total)
		// Boundary 1 is the rename, 2 the log's removal; the rest are
		// single removals and the final sync, of which the first, one in
		// the middle and the last stand for all: a cut takes seconds.
		for _, n := range slices.Compact([]int{1, 2, 3, max(3, total/2), total}) {
			t.Run(fmt.Sprintf("boundary %d", n), func(t *testing.T) { run(t, n) })
		}
	})
}

var errPurgeFault = errors.New("injected fault")

// closedMultiplex returns a multiplex whose WAL is closed, so that removing a
// shard's log through it fails.
func closedMultiplex(t *testing.T, sys *seal.StorageBarrier) *database.MultiplexLogDB {
	t.Helper()
	wal, err := database.NewRaftWAL(database.RaftWALConfig{Dir: t.TempDir(), SystemBarrier: sys.EpochBarrier()})
	if err != nil {
		t.Fatalf("NewRaftWAL: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close the WAL: %v", err)
	}
	return wal.Multiplex
}

// failRemovals makes every fsync.RemoveAll removal after the first n fail,
// and returns the undo.
func failRemovals(n int64) func() {
	var seen atomic.Int64
	return fsync.SetRemoveForTest(func(path string) error {
		if seen.Add(1) > n {
			return errPurgeFault
		}
		return os.Remove(path)
	})
}

// TestRaftBackendFactory_CloseAndPurge_FailedStepIsFinishedByTheNextStart
// fails the purge at each step: it reports the step, b is out of reach and
// marked, and a start in the same process, or after a restart, finishes it.
func TestRaftBackendFactory_CloseAndPurge_FailedStepIsFinishedByTheNextStart(t *testing.T) {
	steps := map[string]struct {
		op     string
		inject func(t *testing.T, p *purgeFixture) (undo func())
	}{
		"sync of the rename": {"purge-data-dir", func(_ *testing.T, p *purgeFixture) func() {
			return fsync.SetForTest(func(dir string) error {
				if dir == filepath.Dir(p.dir("b")) {
					return errPurgeFault
				}
				return nil
			})
		}},
		"log": {"purge-log", func(t *testing.T, p *purgeFixture) func() {
			mux := p.f.walMux
			p.f.walMux = closedMultiplex(t, p.sys)
			return func() { p.f.walMux = mux }
		}},
		"first removal": {"purge-data-dir", func(*testing.T, *purgeFixture) func() { return failRemovals(0) }},
		"later removal": {"purge-data-dir", func(*testing.T, *purgeFixture) func() { return failRemovals(2) }},
	}
	for name, step := range steps {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, restart %t", name, restart), func(t *testing.T) {
				p := newPurgeFixture(t, false)
				p.open(t)
				p.start(t, "a", "b")
				undo := step.inject(t, p)
				err := p.f.CloseAndPurge(purgeTenant, "b")
				undo()
				var rbe *RaftBackendError
				if !errors.As(err, &rbe) || rbe.Op != step.op || rbe.Database != "b" {
					t.Fatalf("CloseAndPurge = %v; want a RaftBackendError of b at %q", err, step.op)
				}
				if pathExists(t, p.dir("b")) {
					t.Fatal("the purge failed with b still under its own name")
				}
				if left := p.marked(t); len(left) != 1 || left[0] != purgeTombstoneName(purgeShardB, sharedHostReplicaID) {
					t.Fatalf("marked for purge: %v; want b's shard alone", left)
				}
				if restart {
					p.shut(t)
					p.requirePurgeHeld(t, true)
					return
				}
				p.place("b", purgeShardNew)
				p.start(t, "b", "c")
				p.requireRecreatedEmpty(t)
				p.requireWhole(t, "a")
				p.requireWhole(t, "c")
			})
		}
	}
}

// TestRaftBackendFactory_CloseAndPurge_FailedRenameTouchesNothing: a purge
// that cannot mark the shard removes neither its directory nor its log.
func TestRaftBackendFactory_CloseAndPurge_FailedRenameTouchesNothing(t *testing.T) {
	p := newPurgeFixture(t, false)
	p.open(t)
	p.start(t, "b")
	// A directory that is not empty cannot be renamed over.
	blocker := filepath.Join(filepath.Dir(p.dir("b")), purgeTombstoneName(purgeShardB, sharedHostReplicaID))
	if err := os.MkdirAll(filepath.Join(blocker, "x"), 0o700); err != nil {
		t.Fatalf("block the rename: %v", err)
	}
	err := p.f.CloseAndPurge(purgeTenant, "b")
	var rbe *RaftBackendError
	if !errors.As(err, &rbe) || rbe.Op != "purge-data-dir" {
		t.Fatalf("CloseAndPurge = %v; want a RaftBackendError at purge-data-dir", err)
	}
	if err := os.RemoveAll(blocker); err != nil {
		t.Fatalf("unblock: %v", err)
	}
	p.start(t, "b")
	p.requireWhole(t, "b")
}

// TestRaftBackendFactory_UnfinishedPurge_RefusesItsOwnShardAlone: while a
// marked purge cannot be finished, its own shard does not start and replay
// the purged log, and the tenant's other shards do start.
func TestRaftBackendFactory_UnfinishedPurge_RefusesItsOwnShardAlone(t *testing.T) {
	p := newPurgeFixture(t, false)
	p.open(t)
	p.start(t, "b")
	undo := failRemovals(0)
	defer undo()
	if err := p.f.CloseAndPurge(purgeTenant, "b"); !errors.Is(err, errPurgeFault) {
		t.Fatalf("CloseAndPurge = %v; want the injected fault", err)
	}
	_, err := p.f.Services(context.Background(), purgeTenant, "b")
	var rbe *RaftBackendError
	if !errors.As(err, &rbe) || rbe.Op != "finish-purge" || !errors.Is(err, errPurgeFault) {
		t.Fatalf("start of the purged shard = %v; want it refused at finish-purge", err)
	}
	p.requireWhole(t, "c")
	if left := p.marked(t); len(left) != 1 {
		t.Fatalf("marked for purge: %v; want b's shard still marked", left)
	}
}

// TestRaftBackendFactory_FinishPurge_Refusals: a mark outside this node's
// pools is not followed, and databases that cannot be listed stop the start.
func TestRaftBackendFactory_FinishPurge_Refusals(t *testing.T) {
	p := newPurgeFixture(t, false)
	p.open(t)
	foreign := filepath.Join(t.TempDir(), purgeTombstoneName(purgeShardB, sharedHostReplicaID))
	if err := os.MkdirAll(foreign, 0o700); err != nil {
		t.Fatalf("make the foreign directory: %v", err)
	}
	if err := p.f.finishPurge(foreign, purgeShardB, sharedHostReplicaID); err == nil {
		t.Fatal("finishPurge followed a mark outside the local pools")
	}
	if !pathExists(t, foreign) {
		t.Fatal("a directory outside the local pools was removed")
	}
	if !p.f.HasReplicaRecord(purgeShardB, sharedHostReplicaID) {
		t.Fatal("a mark outside the local pools removed a shard's log")
	}

	mark := filepath.Join(filepath.Dir(p.dir("b")), purgeTombstoneName(purgeShardB, sharedHostReplicaID))
	if err := os.Rename(p.dir("b"), mark); err != nil {
		t.Fatalf("mark b for purge: %v", err)
	}
	undo := fsync.SetForTest(func(string) error { return errPurgeFault })
	err := p.f.finishPurge(mark, purgeShardB, sharedHostReplicaID)
	undo()
	if !errors.Is(err, errPurgeFault) {
		t.Fatalf("finishPurge with a mark it could not sync = %v; want the injected fault", err)
	}
	if !p.f.HasReplicaRecord(purgeShardB, sharedHostReplicaID) {
		t.Fatal("the log was removed before the mark was durable")
	}
	mux := p.f.walMux
	p.f.walMux = closedMultiplex(t, p.sys)
	err = p.f.finishPurge(mark, purgeShardB, sharedHostReplicaID)
	p.f.walMux = mux
	if err == nil {
		t.Fatal("finishPurge passed a log it could not remove")
	}
	if !pathExists(t, mark) {
		t.Fatal("the mark was removed before the log")
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatalf("write %s: %v", file, err)
	}
	p.f.mu.Lock()
	defer p.f.mu.Unlock()
	if err := p.f.finishPurgesLocked(file, purgeShardA); err == nil {
		t.Fatal("finishPurgesLocked passed a directory it could not list")
	}
	if err := p.f.finishPurgesLocked(filepath.Join(file+"-absent", "databases"), purgeShardA); err != nil {
		t.Fatalf("finishPurgesLocked with no databases yet = %v, want nil", err)
	}
}

// TestRaftBackendFactory_PurgeInFlight_StartsWaitOrPassBy holds a purge in
// its last step: b created again waits for it, or gives up with its caller,
// and c starts at once and leaves the purge to its own caller.
func TestRaftBackendFactory_PurgeInFlight_StartsWaitOrPassBy(t *testing.T) {
	p := newPurgeFixture(t, false)
	p.open(t)
	p.start(t, "b")
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer fsync.SetRemoveForTest(func(path string) error {
		once.Do(func() { close(reached); <-release })
		return os.Remove(path)
	})()
	purged := make(chan error, 1)
	go func() { purged <- p.f.CloseAndPurge(purgeTenant, "b") }()
	select {
	case <-reached:
	case err := <-purged:
		t.Fatalf("CloseAndPurge returned %v without removing a file", err)
	}

	p.place("b", purgeShardNew)
	p.start(t, "c")
	if left := p.marked(t); len(left) != 1 {
		t.Errorf("marked for purge: %v; want the purge in flight left alone", left)
	}
	canceled, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	res := <-resolveAsync(canceled, p.f, purgeTenant, "b")
	var rbe *RaftBackendError
	if !errors.As(res.err, &rbe) || rbe.Op != "await-purge" || !errors.Is(res.err, context.DeadlineExceeded) {
		t.Errorf("start of b during its purge = %v; want it to wait until its context ends", res.err)
	}
	waiting := resolveAsync(context.Background(), p.f, purgeTenant, "b")
	select {
	case res := <-waiting:
		t.Errorf("b started during its purge (error %v)", res.err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-purged; err != nil {
		t.Fatalf("CloseAndPurge: %v", err)
	}
	if res := <-waiting; res.err != nil {
		t.Fatalf("start of b after its purge: %v", res.err)
	}
	p.requireRecreatedEmpty(t)
}

// TestRaftBackendFactory_CloseAndPurge_HostWithoutMultiplex: on a host whose
// WAL is its own, the purge takes the shard's log through the host.
func TestRaftBackendFactory_CloseAndPurge_HostWithoutMultiplex(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	dataRoot, _ := registerVolumeTenant(t, reg, purgeTenant)
	src := newFakeRaftInfoSource()
	src.add(purgeTenant, "b", purgeShardB, dataRoot)
	host, _ := newSharedTestHost(t)
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src, volTestLogger())
	t.Cleanup(func() { _ = f.CloseAll() })
	if _, err := f.Services(context.Background(), purgeTenant, "b"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	if !f.HasReplicaRecord(purgeShardB, sharedHostReplicaID) {
		t.Fatal("a started shard has no record on the host")
	}
	if err := f.CloseAndPurge(purgeTenant, "b"); err != nil {
		t.Fatalf("CloseAndPurge: %v", err)
	}
	if f.HasReplicaRecord(purgeShardB, sharedHostReplicaID) {
		t.Fatal("the purge left the shard's log on the host")
	}
}

func TestParsePurgeTombstone(t *testing.T) {
	const top = ^uint64(0)
	if shard, replica, ok := parsePurgeTombstone(purgeTombstoneName(top, 7)); !ok || shard != top || replica != 7 {
		t.Fatalf("round trip = %d, %d, %t", shard, replica, ok)
	}
	for _, name := range []string{
		"", "b", "3102-1", ".purge-", ".purge-3102", ".purge-3102-", ".purge--1", ".purge-3102-1-1", ".purge-03102-1",
		".purge-+3102-1", ".purge-3102-1 ", ".purge-18446744073709551616-1", ".purge-x-1", "a.purge-3102-1",
	} {
		if _, _, ok := parsePurgeTombstone(name); ok {
			t.Errorf("parsePurgeTombstone(%q) accepted", name)
		}
	}
}
