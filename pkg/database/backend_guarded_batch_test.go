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

package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

var _ GuardedBatchBackend = (*StandaloneBackend)(nil)

// noBatchBackend is a Backend without a guarded batch: the embedded interface
// promotes only Backend's methods.
type noBatchBackend struct{ Backend }

func mustGet(t *testing.T, a *BackendStorageAdapter, key string) []byte {
	t.Helper()
	v, err := a.Get(context.Background(), key)
	if err != nil && !errors.Is(err, seal.ErrSecretNotFound) {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return v
}

// TestBackendStorageAdapter_PutAllIfAllUnchanged_AllOrNothing: the batch
// applies every write when every guard holds, and a broken guard leaves
// nothing written, not even the writes before it.
func TestBackendStorageAdapter_PutAllIfAllUnchanged_AllOrNothing(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()
	if !a.HasGuardedBatch() {
		t.Fatal("adapter over a standalone memory backend must report a guarded batch")
	}

	applied, err := a.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "meta"}},
		[]kvstore.KV{{Key: "meta", Value: []byte("m1")}, {Key: "cur", Value: []byte("v1")}})
	if err != nil || !applied {
		t.Fatalf("first batch = (%v, %v), want (true, nil)", applied, err)
	}

	// meta holds m1, not m0: the guard breaks and neither write lands.
	applied, err = a.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "cur", Value: []byte("v1")}, {Key: "meta", Value: []byte("m0")}},
		[]kvstore.KV{{Key: "cur", Value: []byte("v2")}, {Key: "prev", Value: []byte("v1")}, {Key: "meta", Delete: true}})
	if err != nil || applied {
		t.Fatalf("broken-guard batch = (%v, %v), want (false, nil)", applied, err)
	}
	if got := string(mustGet(t, a, "cur")); got != "v1" {
		t.Fatalf("cur = %q after a refused batch, want v1", got)
	}
	if got := mustGet(t, a, "prev"); got != nil {
		t.Fatalf("prev = %q after a refused batch, want absent", got)
	}
	if got := string(mustGet(t, a, "meta")); got != "m1" {
		t.Fatalf("meta = %q after a refused batch, want m1", got)
	}

	applied, err = a.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "meta", Value: []byte("m1")}},
		[]kvstore.KV{{Key: "cur", Value: []byte("v2")}, {Key: "meta", Delete: true}})
	if err != nil || !applied {
		t.Fatalf("guarded batch = (%v, %v), want (true, nil)", applied, err)
	}
	if got := string(mustGet(t, a, "cur")); got != "v2" {
		t.Fatalf("cur = %q, want v2", got)
	}
	if got := mustGet(t, a, "meta"); got != nil {
		t.Fatalf("meta = %q after its delete, want absent", got)
	}
}

// TestBackendStorageAdapter_PutAllIfAllUnchanged_NoBatchRefused: over a
// backend without a guarded batch the adapter reports it has none and
// refuses the batch without writing anything one key at a time.
func TestBackendStorageAdapter_PutAllIfAllUnchanged_NoBatchRefused(t *testing.T) {
	_, inner := newTestAdapter(t)
	a := NewBackendStorageAdapter(noBatchBackend{inner})
	if a.HasGuardedBatch() {
		t.Fatal("adapter over a backend without a guarded batch must report none")
	}
	_, err := a.PutAllIfAllUnchanged(context.Background(), nil, []kvstore.KV{{Key: "k", Value: []byte("v")}})
	var unsupported *kvstore.GuardedBatchUnsupportedError
	if !errors.As(err, &unsupported) || !errors.Is(err, seal.ErrGuardedBatchUnsupported) {
		t.Fatalf("err = %v, want GuardedBatchUnsupportedError wrapping ErrGuardedBatchUnsupported", err)
	}
	if got := mustGet(t, a, "k"); got != nil {
		t.Fatalf("k = %q after a refused batch, want absent", got)
	}
}

// TestStandaloneBackend_GuardedBatch_SharedStoreRefused: a store shared
// between processes (the file engine) cannot run a batch under its
// cross-process lock, so the backend reports no guarded batch and refuses.
func TestStandaloneBackend_GuardedBatch_SharedStoreRefused(t *testing.T) {
	store, err := file.New(t.TempDir())
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	b := NewStandaloneBackend(store)
	if b.HasGuardedBatch() {
		t.Fatal("standalone backend over the file engine must report no guarded batch")
	}
	if seal.HasGuardedBatch(NewBackendStorageAdapter(b)) {
		t.Fatal("adapter must forward the file engine's report")
	}
	_, err = b.PutAllIfAllUnchanged(context.Background(), nil, []kvstore.KV{{Key: "k", Value: []byte("v")}})
	if !errors.Is(err, seal.ErrGuardedBatchUnsupported) {
		t.Fatalf("err = %v, want ErrGuardedBatchUnsupported", err)
	}
}

// settlerStore is a memory store with one pending write, as the object-store
// engine has after a failed batch: SettlePending applies it (or fails and
// leaves it pending), and the store records every SettlePending and Get.
type settlerStore struct {
	*memory.MemoryStorage
	pendingKey, pendingValue []byte
	settleErr                error
	calls                    []string
}

var _ storage.PendingSettler = (*settlerStore)(nil)

func (s *settlerStore) SettlePending() error {
	s.calls = append(s.calls, "settle")
	if s.settleErr != nil {
		return s.settleErr
	}
	if s.pendingKey != nil {
		if err := s.MemoryStorage.Set(s.pendingKey, s.pendingValue); err != nil {
			return err
		}
		s.pendingKey, s.pendingValue = nil, nil
	}
	return nil
}

func (s *settlerStore) Get(key []byte) ([]byte, error) {
	s.calls = append(s.calls, "get:"+string(key))
	return s.MemoryStorage.Get(key)
}

func newSettlerStore(t *testing.T) *settlerStore {
	t.Helper()
	s := &settlerStore{MemoryStorage: memory.NewStorage()}
	t.Cleanup(func() { _ = s.MemoryStorage.Close() })
	if err := s.MemoryStorage.Set([]byte("k"), []byte("old")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	s.pendingKey, s.pendingValue = []byte("k"), []byte("pending")
	return s
}

// The standalone guarded batch settles the store's pending commit before it
// reads its first guard, and refuses with the settle error when it cannot.
func TestStandaloneBackend_GuardedBatch_SettlesPendingBeforeGuards(t *testing.T) {
	ctx := context.Background()
	guards := []kvstore.Guard{{Key: "k", Value: []byte("old")}}
	writes := []kvstore.KV{{Key: "k", Value: []byte("new")}}

	t.Run("settled first", func(t *testing.T) {
		s := newSettlerStore(t)
		applied, err := NewStandaloneBackend(s).PutAllIfAllUnchanged(ctx, guards, writes)
		if err != nil || applied {
			t.Fatalf("PutAllIfAllUnchanged = %v, %v; want false, nil (the guard no longer holds)", applied, err)
		}
		if len(s.calls) < 2 || s.calls[0] != "settle" || s.calls[1] != "get:k" {
			t.Fatalf("calls = %v, want settle before the first guard read", s.calls)
		}
		if v, _ := s.MemoryStorage.Get([]byte("k")); string(v) != "pending" {
			t.Fatalf("k = %q, want the settled commit", v)
		}
	})
	t.Run("settle error refuses", func(t *testing.T) {
		s := newSettlerStore(t)
		s.settleErr = errors.New("journal unreachable")
		applied, err := NewStandaloneBackend(s).PutAllIfAllUnchanged(ctx, guards, writes)
		if !errors.Is(err, s.settleErr) || applied {
			t.Fatalf("PutAllIfAllUnchanged = %v, %v; want false, the settle error", applied, err)
		}
		if len(s.calls) != 1 {
			t.Fatalf("calls = %v, want no guard read after a failed settle", s.calls)
		}
		if v, _ := s.MemoryStorage.Get([]byte("k")); string(v) != "old" {
			t.Fatalf("k = %q, want it untouched", v)
		}
	})
}

// crashBatch is the guarded batch the crash tests commit, and the state the
// store holds before it. The batch updates its guard key, deletes a key and
// adds keys whose values together span several 4 KiB filesystem blocks, so a
// crash can leave its log record torn across blocks.
func crashBatch() (guards []kvstore.Guard, writes []kvstore.KV, prior map[string][]byte) {
	prior = map[string][]byte{"meta": []byte("m0"), "old": []byte("o0")}
	guards = []kvstore.Guard{{Key: "meta", Value: []byte("m0")}}
	writes = []kvstore.KV{{Key: "meta", Value: []byte("m1")}, {Key: "old", Delete: true}}
	for i := range 8 {
		writes = append(writes, kvstore.KV{
			Key:   fmt.Sprintf("k%d", i),
			Value: bytes.Repeat([]byte{byte('a' + i)}, 6<<10),
		})
	}
	return guards, writes, prior
}

// batchApplied reads every key of writes from b and reports whether the store
// holds the whole batch (true) or none of it (false). A store that holds part
// of the batch, or a value that is neither the batch's nor the prior one,
// fails the test.
func batchApplied(t *testing.T, label string, b Backend, writes []kvstore.KV, prior map[string][]byte) bool {
	t.Helper()
	var applied, unapplied []string
	for _, w := range writes {
		got, err := b.Get(context.Background(), []byte(w.Key))
		if err != nil {
			t.Fatalf("%s: Get(%q): %v", label, w.Key, err)
		}
		want := w.Value
		if w.Delete {
			want = nil
		}
		switch {
		case (got == nil) == (want == nil) && bytes.Equal(got, want):
			applied = append(applied, w.Key)
		case (got == nil) == (prior[w.Key] == nil) && bytes.Equal(got, prior[w.Key]):
			unapplied = append(unapplied, w.Key)
		default:
			t.Fatalf("%s: %s holds %d bytes that are neither the batch's value nor the prior one", label, w.Key, len(got))
		}
	}
	if len(applied) > 0 && len(unapplied) > 0 {
		t.Fatalf("%s: a partial batch survived the crash: applied %v, not applied %v", label, applied, unapplied)
	}
	return len(applied) > 0
}

// crashAtWALSyncFS is a crashable in-memory filesystem for a Pebble store.
// Once armed, the first sync of a WAL file takes crash clones of the whole
// filesystem before the sync runs: the batch's log record has been written to
// the WAL but is not yet durable, which is a process stopping inside the
// commit. Each clone keeps a different random share of the unsynced 4 KiB
// blocks, from none to all, so some hold a torn record.
type crashAtWALSyncFS struct {
	*vfs.MemFS
	armed  atomic.Bool
	clones atomic.Pointer[[]*vfs.MemFS]
}

func (f *crashAtWALSyncFS) wrap(name string, file vfs.File, err error) (vfs.File, error) {
	if err != nil || !strings.HasSuffix(name, ".log") {
		return file, err
	}
	return &crashAtSyncFile{File: file, fs: f}, nil
}

func (f *crashAtWALSyncFS) Create(name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.MemFS.Create(name, c)
	return f.wrap(name, file, err)
}

func (f *crashAtWALSyncFS) OpenReadWrite(name string, c vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := f.MemFS.OpenReadWrite(name, c, opts...)
	return f.wrap(name, file, err)
}

func (f *crashAtWALSyncFS) ReuseForWrite(oldname, newname string, c vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.MemFS.ReuseForWrite(oldname, newname, c)
	return f.wrap(newname, file, err)
}

// crashPoint takes the clones once, at the first WAL sync after arming.
func (f *crashAtWALSyncFS) crashPoint() {
	if !f.armed.CompareAndSwap(true, false) {
		return
	}
	var clones []*vfs.MemFS
	for _, pct := range []int{0, 10, 25, 50, 75, 90, 100} {
		for seed := uint64(1); seed <= 3; seed++ {
			clones = append(clones, f.CrashClone(vfs.CrashCloneCfg{
				UnsyncedDataPercent: pct,
				RNG:                 rand.New(rand.NewPCG(seed, uint64(pct))), // #nosec G404 -- a test's crash sample, not a secret
			}))
		}
	}
	f.clones.Store(&clones)
}

type crashAtSyncFile struct {
	vfs.File
	fs *crashAtWALSyncFS
}

func (f *crashAtSyncFile) Sync() error {
	f.fs.crashPoint()
	return f.File.Sync()
}

func (f *crashAtSyncFile) SyncData() error {
	f.fs.crashPoint()
	return f.File.SyncData()
}

func (f *crashAtSyncFile) SyncTo(length int64) (bool, error) {
	f.fs.crashPoint()
	return f.File.SyncTo(length)
}

// openPebbleOnFS opens the production Pebble store (DefaultConfig: every write
// synced before it is acknowledged) on fs and returns the StandaloneBackend
// over it, as EmbeddedBackendFactory does for a pebble database.
func openPebbleOnFS(t *testing.T, fs vfs.FS) *StandaloneBackend {
	t.Helper()
	cfg := pebble.DefaultConfig("/db")
	cfg.FS = fs
	store, err := pebble.New(cfg)
	if err != nil {
		t.Fatalf("pebble.New: %v", err)
	}
	return NewStandaloneBackend(store)
}

// TestPutAllIfAllUnchanged_CrashMidBatchIsAllOrNothing_Standalone: a process
// that stops while PutAllIfAllUnchanged commits its batch on a standalone
// Pebble database leaves a store that, reopened on the same directory, holds
// the whole batch or none of it, whatever share of the unsynced WAL write
// reached the disk. A crash after the call returned keeps the whole batch.
func TestPutAllIfAllUnchanged_CrashMidBatchIsAllOrNothing_Standalone(t *testing.T) {
	ctx := context.Background()
	fs := &crashAtWALSyncFS{MemFS: vfs.NewCrashableMem()}
	b := openPebbleOnFS(t, fs)
	if !b.HasGuardedBatch() {
		t.Fatal("a standalone Pebble backend must report a guarded batch")
	}
	guards, writes, prior := crashBatch()
	for k, v := range prior {
		if err := b.Put(ctx, []byte(k), v); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
	}

	fs.armed.Store(true)
	applied, err := NewBackendStorageAdapter(b).PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil || !applied {
		t.Fatalf("PutAllIfAllUnchanged = (%v, %v), want (true, nil)", applied, err)
	}
	midCommit := fs.clones.Load()
	if midCommit == nil {
		t.Fatal("the batch's commit synced no WAL file, so no crash inside it was taken")
	}
	acked := fs.CrashClone(vfs.CrashCloneCfg{})
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var sawAll, sawNone bool
	for i, clone := range *midCommit {
		reopened := openPebbleOnFS(t, clone)
		if batchApplied(t, fmt.Sprintf("crash %d inside the commit", i), reopened, writes, prior) {
			sawAll = true
		} else {
			sawNone = true
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close after crash %d: %v", i, err)
		}
	}
	// A crash that kept none of the unsynced WAL write must lose the batch,
	// and one that kept all of it must keep the batch: both prove the crash
	// point sat inside the commit, between the WAL write and its sync.
	if !sawNone {
		t.Fatal("no crash inside the commit lost the batch: the crash point was not inside the commit")
	}
	if !sawAll {
		t.Fatal("no crash inside the commit kept the batch: the crash point was not inside the commit")
	}

	reopened := openPebbleOnFS(t, acked)
	defer func() { _ = reopened.Close() }()
	if !batchApplied(t, "crash after the call returned", reopened, writes, prior) {
		t.Fatal("a batch PutAllIfAllUnchanged acknowledged was lost by a crash after the call returned")
	}
}

// TestPutAllIfAllUnchanged_CrashMidBatchIsAllOrNothing_Raft: a raft node keeps
// its database barrier's key material in the backend
// Manager.openBarrierMetaBackend opens on the node, a StandaloneBackend over
// the file engine; the raft log does not carry it. The file engine can be
// shared between processes (storage.Exclusive), so that backend has no guarded
// batch: it reports none, which is what makes credentials.NewKVStore refuse a
// store over it with ErrStoreNotAtomic, and it refuses the batch with the
// typed error before anything reaches the engine. A crash then has no partial
// batch to expose: abandoning the backend without Close and reopening the
// same directory shows the store as it was.
func TestPutAllIfAllUnchanged_CrashMidBatchIsAllOrNothing_Raft(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	t.Cleanup(func() { _ = mgr.Close() })
	dbDir := filepath.Join(t.TempDir(), "raftdb")

	meta, err := mgr.openBarrierMetaBackend(dbDir, "raftdb")
	if err != nil {
		t.Fatalf("openBarrierMetaBackend: %v", err)
	}
	t.Cleanup(func() { _ = meta.Close() })
	guards, writes, prior := crashBatch()
	for k, v := range prior {
		if err := meta.Put(ctx, []byte(k), v); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
	}

	a := NewBackendStorageAdapter(meta)
	if seal.HasGuardedBatch(a) {
		t.Fatal("the barrier meta backend over the file engine must report no guarded batch")
	}
	_, err = a.PutAllIfAllUnchanged(ctx, guards, writes)
	var unsupported *kvstore.GuardedBatchUnsupportedError
	if !errors.As(err, &unsupported) || !errors.Is(err, seal.ErrGuardedBatchUnsupported) {
		t.Fatalf("PutAllIfAllUnchanged err = %v, want GuardedBatchUnsupportedError wrapping ErrGuardedBatchUnsupported", err)
	}

	// The crash: the node stops with meta never closed, and restarts on the
	// same directory.
	reopened, err := mgr.openBarrierMetaBackend(dbDir, "raftdb")
	if err != nil {
		t.Fatalf("openBarrierMetaBackend after the crash: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if batchApplied(t, "restart after the refused batch", reopened, writes, prior) {
		t.Fatal("a refused batch was written")
	}
}
