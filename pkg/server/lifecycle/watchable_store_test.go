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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// storeWatchDeadline bounds every wait for a watch in this file.
const storeWatchDeadline = 30 * time.Second

// watchStore opens a watch on prefix of store, live when from is 0.
func watchStore(t *testing.T, store kvstore.KVStore, prefix string, from int64) watch.Watcher {
	t.Helper()
	watchable, ok := store.(kvstore.WatchableKVStore)
	if !ok {
		t.Fatalf("%T is not a kvstore.WatchableKVStore", store)
	}
	w, err := watchable.WatchPrefix(context.Background(), prefix, from)
	if err != nil {
		t.Fatalf("WatchPrefix(%q, %d): %v", prefix, from, err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// storeChange is one change a watch delivered.
type storeChange struct {
	kind       watch.EventType
	key, value string
}

// wantChanges fails unless the watch's next changes are want, in order. It
// returns the revision of each.
func wantChanges(t *testing.T, w watch.Watcher, want ...storeChange) []int64 {
	t.Helper()
	deadline := time.After(storeWatchDeadline)
	var got []storeChange
	var revs []int64
	for len(got) < len(want) {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				t.Fatalf("the watch ended with %v after %v; want %v", w.Err(), got, want)
			}
			for _, ev := range resp.Events {
				c := storeChange{kind: ev.Type, key: string(ev.Kv.Key)}
				if ev.Type == watch.EventPut {
					c.value = string(ev.Kv.Value)
				}
				got = append(got, c)
				revs = append(revs, ev.Kv.ModRevision)
			}
		case <-deadline:
			t.Fatalf("the watch delivered %v; want %v", got, want)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the watch delivered %v; want %v", got, want)
	}
	return revs
}

// watchEnd waits for the watch to end and returns its reason.
func watchEnd(t *testing.T, w watch.Watcher) error {
	t.Helper()
	deadline := time.After(storeWatchDeadline)
	for {
		select {
		case _, ok := <-w.Events():
			if !ok {
				return w.Err()
			}
		case <-deadline:
			t.Fatal("the watch did not end")
		}
	}
}

// writeEveryWay changes store by a put, a compare-and-swap, a guarded batch
// and a delete, and returns the changes a watch on "job/" owes for them.
func writeEveryWay(t *testing.T, store tenant.HomeKVStore) []storeChange {
	t.Helper()
	ctx := context.Background()
	if err := store.Put(ctx, "job/1", []byte("a")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := store.Put(ctx, "other/1", []byte("x")); err != nil {
		t.Fatalf("Put(other/1): %v", err)
	}
	if ok, err := store.CompareAndSwap(ctx, "job/1", []byte("a"), []byte("b")); err != nil || !ok {
		t.Fatalf("CompareAndSwap = %v, %v; want applied", ok, err)
	}
	if ok, err := store.PutAllIfUnchanged(ctx, "job/1", []byte("b"),
		[]kvstore.KV{{Key: "job/2", Value: []byte("c")}}); err != nil || !ok {
		t.Fatalf("PutAllIfUnchanged = %v, %v; want applied", ok, err)
	}
	if err := store.Delete(ctx, "job/1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	return []storeChange{
		{watch.EventPut, "job/1", "a"},
		{watch.EventPut, "job/1", "b"},
		{watch.EventPut, "job/2", "c"},
		{watch.EventDelete, "job/1", ""},
	}
}

// A home store's watch delivers every kind of write in commit order, live
// and again from the first of their revisions.
func TestHomeStoreWatch_DeliversEveryWriteInOrderLiveAndFromARevision(t *testing.T) {
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()

	live := watchStore(t, store, "job/", 0)
	want := writeEveryWay(t, store)
	revs := wantChanges(t, live, want...)
	if !slices.IsSorted(revs) {
		t.Fatalf("revisions %v are out of order", revs)
	}

	wantChanges(t, watchStore(t, store, "job/", revs[0]), want...)
	wantChanges(t, watchStore(t, store, "job/", revs[1]), want[1:]...)
}

// A seal of the tenant ends its home's watch with tenant.ErrTenantSealed.
func TestHomeStoreWatch_SealEndsItWithTheTypedError(t *testing.T) {
	f := encryptedHomeFixture(t)
	w := watchStore(t, openHome(t, f.homes, f.addTenant(t, "acme")).Store(), "", 0)

	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := watchEnd(t, w); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the watch ended with %v; want tenant.ErrTenantSealed", err)
	}
}

// The watch ends when the seal begins, not once the home's operations have
// drained: an operation still running holds back neither.
func TestHomeStoreWatch_SealDoesNotWaitForAnOperationToEndIt(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	store, release, err := f.homes.OpenHome(context.Background(), tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	w := watchStore(t, store, "", 0)

	sealed := make(chan error, 1)
	go func() { sealed <- f.reg.SealTenant("acme") }()
	if err := watchEnd(t, w); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Errorf("the watch ended with %v; want tenant.ErrTenantSealed", err)
	}
	release()
	if err := <-sealed; err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
}

// A home closed without a seal ends its watch with *watch.HubClosedError, so
// its consumer does not take the tenant for sealed.
func TestHomeStoreWatch_ClosedHomeIsNotReportedSealed(t *testing.T) {
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()
	w := watchStore(t, store, "", 0)

	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	err := watchEnd(t, w)
	var closed *watch.HubClosedError
	if !errors.As(err, &closed) || errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the watch ended with %v; want *watch.HubClosedError", err)
	}
	if _, err := store.(kvstore.WatchableKVStore).WatchPrefix(context.Background(), "", 0); !errors.As(err, &closed) {
		t.Fatalf("WatchPrefix on a closed home = %v; want *watch.HubClosedError", err)
	}
}

// A home that was already closing when its tenant is sealed ends its watch
// with the seal too.
func TestHomeStoreWatch_SealEndsTheWatchOfAHomeAlreadyClosing(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	h := openHome(t, f.homes, tb)
	release, err := h.lease()
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	w := watchStore(t, h.Store(), "", 0)

	f.homes.mu.Lock()
	f.homes.detachLocked(h)
	f.homes.mu.Unlock()
	closed := make(chan error, 1)
	go func() { closed <- f.homes.closeDetached(h, nil) }()

	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := watchEnd(t, w); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Errorf("the watch ended with %v; want tenant.ErrTenantSealed", err)
	}
	release()
	if err := <-closed; err != nil {
		t.Fatalf("closeDetached: %v", err)
	}
}

// A raft home's store watches through its group's own services.
func TestTenantHomes_HomeStoreWatchesTheGroupsHub(t *testing.T) {
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	homes := NewTenantHomes(&fakeHomeServices{svcs: &server.DatabaseServices{
		KV: &mockKVServicer{}, Transaction: newEvaluatingTxService(), Watch: service.NewWatchService(hub),
	}}, &fakeHomeProvisioner{})
	store, err := homes.HomeStore(context.Background(), "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}

	w := watchStore(t, store, "job/", 0)
	publishPut(hub, "job/1", 4)
	wantChanges(t, w, storeChange{watch.EventPut, "job/1", "v"})

	// The hub keeps no history: the revision reaches it and is refused, not
	// dropped for a live watch that would miss the changes since.
	_, err = store.(kvstore.WatchableKVStore).WatchPrefix(context.Background(), "job/", 2)
	if !errors.Is(err, watch.ErrStartRevisionUnsupported) {
		t.Fatalf("WatchPrefix from a revision = %v; want watch.ErrStartRevisionUnsupported", err)
	}
}

func TestNewWatchableKVStoreAdapter_NeedsATransactionService(t *testing.T) {
	_, err := newWatchableKVStoreAdapter(&mockKVServicer{}, nil, nil, nil, nil)
	if !errors.Is(err, ErrTransactionServiceRequired) {
		t.Fatalf("err = %v; want ErrTransactionServiceRequired", err)
	}
}

// publishPut commits a put of key at rev to hub.
func publishPut(hub *watch.Hub, key string, rev int64) {
	hub.Publish(rev, []watch.Change{{Type: watch.EventPut, Key: []byte(key),
		KV: &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev}}})
}

// gatedStore is the shared store of a node under a system barrier.
type gatedStore struct {
	hub     *watch.Hub
	barrier *seal.StorageBarrier
	store   *watchableKVStoreAdapter
}

// newSystemBarrier returns an unsealed barrier.
func newSystemBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("watch-gate-test"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

func newGatedStore(t *testing.T, infra Infra) *gatedStore {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	store, err := newWatchableKVStoreAdapter(&mockKVServicer{}, nil, newEvaluatingTxService(),
		service.NewWatchService(hub), newWatchSealGate(infra))
	if err != nil {
		t.Fatalf("newWatchableKVStoreAdapter: %v", err)
	}
	return &gatedStore{hub: hub, barrier: infra.SealBarrier, store: store}
}

// A seal of the system barrier ends the shared store's watch, which its
// still-open hub would not, refuses new ones, and an unseal admits them.
func TestSharedStoreWatch_SealEndsAndRefusesUntilUnsealed(t *testing.T) {
	ctx := context.Background()
	s := newGatedStore(t, Infra{SealBarrier: newSystemBarrier(t)})
	w := watchStore(t, s.store, "", 0)
	if err := w.Err(); err != nil {
		t.Fatalf("Err of an open watch = %v", err)
	}

	if err := s.barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := watchEnd(t, w); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the watch ended with %v; want tenant.ErrTenantSealed", err)
	}
	if _, err := s.store.WatchPrefix(ctx, "", 0); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("WatchPrefix while sealed = %v; want tenant.ErrTenantSealed", err)
	}

	if err := s.barrier.Unseal(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	again := watchStore(t, s.store, "", 0)
	publishPut(s.hub, "k", 1)
	wantChanges(t, again, storeChange{watch.EventPut, "k", "v"})
}

// The seal's observers run while the barrier still reports itself unsealed: a
// watch asked for between them and the wipe is refused.
func TestSharedStoreWatch_RefusedWhileTheSealIsRunning(t *testing.T) {
	s := newGatedStore(t, Infra{SealBarrier: newSystemBarrier(t)})
	var during error
	// Observers run in the order they were added, so this one runs once the
	// gate's own has passed.
	s.barrier.OnSealing(func(ctx context.Context) error {
		_, during = s.store.WatchPrefix(ctx, "", 0)
		return nil
	})
	if err := s.barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !errors.Is(during, tenant.ErrTenantSealed) {
		t.Fatalf("WatchPrefix during the seal = %v; want tenant.ErrTenantSealed", during)
	}
}

// A watch whose open a whole seal and unseal ran across is refused: that seal
// did not see it, so it would have stayed open past its end.
func TestSharedStoreWatch_RefusedWhenASealRanAcrossItsOpen(t *testing.T) {
	ctx := context.Background()
	s := newGatedStore(t, Infra{SealBarrier: newSystemBarrier(t)})
	var inner watch.Watcher
	_, err := s.store.gate.open(ctx, func() (watch.Watcher, error) {
		w, err := s.hub.WatchPrefix(ctx, "")
		inner = w
		return w, errors.Join(err, s.barrier.Seal(), s.barrier.Unseal(ctx, seal.Credentials{}))
	})
	if !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("open across a seal = %v; want tenant.ErrTenantSealed", err)
	}
	if err := watchEnd(t, inner); err != nil {
		t.Fatalf("the refused watch ended with %v; want it closed", err)
	}
	if n := s.hub.WatchCount(); n != 0 {
		t.Fatalf("%d watches left on the hub", n)
	}
}

// An encryption migration replaces the system barrier: the gate follows it,
// and a seal of the new one ends the watch.
func TestSharedStoreWatch_FollowsAReplacedSystemBarrier(t *testing.T) {
	f := encryptedHomeFixture(t)
	s := newGatedStore(t, Infra{SealBarrier: f.reg.SystemBarrier(), BarrierRegistry: f.reg})
	replacement := newSystemBarrier(t)
	f.reg.SetSystemBarrier(replacement)

	w := watchStore(t, s.store, "", 0)
	if err := replacement.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := watchEnd(t, w); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the watch ended with %v; want tenant.ErrTenantSealed", err)
	}
	if _, err := s.store.WatchPrefix(context.Background(), "", 0); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("WatchPrefix = %v; want tenant.ErrTenantSealed", err)
	}
}

// A watch its consumer ended, by Close or by its context, is not kept for the
// next seal, and reports no seal it was not ended by.
func TestSharedStoreWatch_AnEndedWatchIsForgotten(t *testing.T) {
	s := newGatedStore(t, Infra{SealBarrier: newSystemBarrier(t)})
	ctx, cancel := context.WithCancel(context.Background())
	byContext, err := s.store.WatchPrefix(ctx, "", 0)
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	byClose := watchStore(t, s.store, "", 0)

	cancel()
	if err := byClose.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, w := range []watch.Watcher{byContext, byClose} {
		if err := watchEnd(t, w); errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("an ended watch reports a seal: %v", err)
		}
	}
	waitFor(t, "the gate to forget both watches", func() bool {
		s.store.gate.mu.Lock()
		defer s.store.gate.mu.Unlock()
		return len(s.store.gate.watches) == 0
	})
}

// An open the hub refuses returns the hub's error.
func TestSharedStoreWatch_OpenErrorIsReturned(t *testing.T) {
	s := newGatedStore(t, Infra{SealBarrier: newSystemBarrier(t)})
	if _, err := s.store.WatchPrefix(context.Background(), "", 9); !errors.Is(err, watch.ErrStartRevisionUnsupported) {
		t.Fatalf("WatchPrefix from a revision = %v; want watch.ErrStartRevisionUnsupported", err)
	}
}

// The gate hides neither the progress nor the created revision of the watch
// it wraps, nor the reason the hub ended it for.
func TestSharedStoreWatch_ForwardsTheWatchersCapabilitiesAndReason(t *testing.T) {
	s := newGatedStore(t, Infra{SealBarrier: newSystemBarrier(t)})
	publishPut(s.hub, "k", 7)
	w := watchStore(t, s.store, "", 0)
	if rev, ok := watch.CreatedRevision(w); !ok || rev != 7 {
		t.Fatalf("CreatedRevision = %d, %v; want 7", rev, ok)
	}
	if !watch.AnswersProgress(w) {
		t.Fatal("AnswersProgress = false over a hub's watch")
	}
	watch.RequestProgress(w)
	select {
	case resp := <-w.Events():
		if len(resp.Events) != 0 || resp.Revision != 7 {
			t.Fatalf("progress response = %+v; want no events at revision 7", resp)
		}
	case <-time.After(storeWatchDeadline):
		t.Fatal("no progress response arrived")
	}

	inner := &reasonWatcher{Watcher: w, err: watch.ErrWatcherOverflow}
	if err := (&sealableWatcher{Watcher: inner, gate: s.store.gate}).Err(); !errors.Is(err, watch.ErrWatcherOverflow) {
		t.Fatalf("Err = %v; want the watch's own reason", err)
	}
}

// reasonWatcher is a watch that ended with err.
type reasonWatcher struct {
	watch.Watcher
	err error
}

func (w *reasonWatcher) Err() error { return w.err }

// A node without a barrier has nothing to seal: its watches are not gated.
func TestSharedStoreWatch_WithoutABarrier(t *testing.T) {
	s := newGatedStore(t, Infra{})
	if s.store.gate != nil {
		t.Fatal("a node without a barrier was given a seal gate")
	}
	w := watchStore(t, s.store, "", 0)
	publishPut(s.hub, "k", 1)
	wantChanges(t, w, storeChange{watch.EventPut, "k", "v"})
}
