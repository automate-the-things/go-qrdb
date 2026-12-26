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

package replica

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// sourceStore is the source database as its writers see it: a write commits
// a revision to the memSource, so it is shipped.
type sourceStore struct {
	kvstore.KVStore
	src *memSource
}

func (s *sourceStore) Put(_ context.Context, key string, value []byte) error {
	s.src.put(key, string(value))
	return nil
}

func (s *sourceStore) Delete(_ context.Context, key string) error {
	s.src.commit(op{key, nil})
	return nil
}

// blockingStore blocks the first Put of key until release is closed,
// signalling entered when it gets there.
type blockingStore struct {
	kvstore.KVStore
	key     string
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newBlockingStore(key string) *blockingStore {
	return &blockingStore{KVStore: kvstore.NewMemoryKVStore(), key: key, entered: make(chan struct{}), release: make(chan struct{})}
}

func (b *blockingStore) Put(ctx context.Context, key string, value []byte) error {
	if key == b.key {
		b.once.Do(func() {
			close(b.entered)
			<-b.release
		})
	}
	return b.KVStore.Put(ctx, key, value)
}

func shipCfg(src *memSource, store kvstore.KVStore, epoch int64) Config {
	return Config{Source: HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}, Store: store,
		SourcePrefix: srcPrefix, TargetPrefix: srcPrefix, Epoch: epoch,
		PollInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond}
}

// waitFenced waits until sh's Run has stopped on the fence.
func waitFenced(t *testing.T, sh *Shipper) {
	t.Helper()
	waitFor(t, sh, 2*time.Second, "shipping stopped by the fence", func() bool {
		st := sh.Status()
		return !st.Streaming && contains(st.LastError, "fenced")
	})
}

func TestPromoteAfterNShippedChangesHoldsExactlyThoseAndIsWritable(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	sh, stop := startShipper(t, shipCfg(src, store, 1))
	const n = 7
	for i := 0; i < n; i++ {
		src.put(fmt.Sprintf("%sk%d", srcPrefix, i), fmt.Sprintf("v%d", i))
	}
	waitFor(t, sh, 2*time.Second, "n changes applied", func() bool { return sh.Status().AppliedRevision == n })
	want := src.snapshot(srcPrefix)

	p, err := sh.Promote(ctx, 2)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if p.Epoch != 2 || p.AppliedRevision != n {
		t.Fatalf("promotion = %+v, want epoch 2 at revision %d", p, n)
	}
	waitFenced(t, sh)
	if err := stop(); !errors.Is(err, ErrFenced) {
		t.Fatalf("Run after promote = %v, want ErrFenced", err)
	}
	src.put(srcPrefix+"late", "after promote")
	if got := replicaSnapshot(t, store); !equalMaps(got, want) {
		t.Fatalf("promoted replica = %v, want exactly the %d shipped changes %v", got, n, want)
	}
	if st := sh.Status(); !st.Promoted || st.Epoch != 2 || st.ResumeRevision != n {
		t.Fatalf("status after promote = %+v", st)
	}

	r := sh.Replica()
	if err := r.Put(ctx, srcPrefix+"new", []byte("local")); err != nil {
		t.Fatalf("Put on promoted replica: %v", err)
	}
	if err := r.Delete(ctx, srcPrefix+"k0"); err != nil {
		t.Fatalf("Delete on promoted replica: %v", err)
	}
	if v, _ := store.Get(ctx, srcPrefix+"new"); string(v) != "local" {
		t.Fatalf("write to promoted replica not stored: %q", v)
	}
	if err := NewReplica(store).Put(ctx, srcPrefix+"x", []byte("y")); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("NewReplica view after promote = %v, want ErrReadOnlyReplica", err)
	}
}

func TestShipperReplicaIsReadOnlyBeforePromote(t *testing.T) {
	src := newMemSource()
	sh, err := NewShipper(context.Background(), shipCfg(src, kvstore.NewMemoryKVStore(), 0))
	if err != nil {
		t.Fatal(err)
	}
	r := sh.Replica()
	if err := r.Put(context.Background(), srcPrefix+"k", []byte("v")); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("Put before promote = %v", err)
	}
	if err := r.Delete(context.Background(), srcPrefix+"k"); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("Delete before promote = %v", err)
	}
}

func TestStaleEpochWriteIsRefusedAndReplicaUnchanged(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	srcFence, err := OpenFence(ctx, kvstore.NewMemoryKVStore(), "")
	if err != nil {
		t.Fatal(err)
	}
	oldWriter := srcFence.Writer(&sourceStore{KVStore: kvstore.NewMemoryKVStore(), src: src}, 1)
	store := kvstore.NewMemoryKVStore()
	cfg := shipCfg(src, store, 1)
	sh, stop := startShipper(t, cfg)

	if err := oldWriter.Put(ctx, srcPrefix+"a", []byte("1")); err != nil {
		t.Fatalf("write before promote: %v", err)
	}
	waitFor(t, sh, 2*time.Second, "shipped", func() bool { v, _ := store.Get(ctx, srcPrefix+"a"); return string(v) == "1" })
	if _, err := sh.Promote(ctx, 2); err != nil {
		t.Fatal(err)
	}
	waitFenced(t, sh)
	_ = stop()
	if err := srcFence.Raise(ctx, 2); err != nil {
		t.Fatalf("raise source fence: %v", err)
	}
	wantReplica, wantSource := replicaSnapshot(t, store), src.snapshot(srcPrefix)

	err = oldWriter.Put(ctx, srcPrefix+"b", []byte("stale"))
	var fe *FenceError
	if !errors.As(err, &fe) || !errors.Is(err, ErrFenced) || fe.Epoch != 1 || fe.Current != 2 || fe.Op != "put" {
		t.Fatalf("stale-epoch Put = %v, want FenceError epoch 1 current 2", err)
	}
	if err := oldWriter.Delete(ctx, srcPrefix+"a"); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale-epoch Delete = %v, want ErrFenced", err)
	}
	if err := srcFence.Check(1); !errors.Is(err, ErrFenced) {
		t.Fatalf("Check(1) = %v", err)
	}
	if err := srcFence.Check(2); err != nil {
		t.Fatalf("Check(2) = %v", err)
	}
	if v, err := oldWriter.Get(ctx, srcPrefix+"b"); err != nil || v != nil {
		t.Fatalf("read through the fenced writer = %q, %v", v, err)
	}

	// A change at the old epoch that reached the source anyway is not shipped:
	// a shipper resumed against the promoted replica stops and applies nothing.
	src.put(srcPrefix+"c", "escaped the fence")
	sh2, err := NewShipper(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sh2.Run(runCtx); !errors.As(err, &fe) || fe.Op != "ship" || fe.Epoch != 1 || fe.Current != 2 {
		t.Fatalf("Run against the promoted replica = %v, want ship FenceError", err)
	}
	if got := replicaSnapshot(t, store); !equalMaps(got, wantReplica) {
		t.Fatalf("replica after stale writes = %v, want unchanged %v", got, wantReplica)
	}
	wantSource[srcPrefix+"c"] = "escaped the fence"
	if got := src.snapshot(srcPrefix); !equalMaps(got, wantSource) {
		t.Fatalf("source changed by refused writes: %v", got)
	}
}

// TestFenceRaiseReachesOnlyWritersOfThatInstance is why the guide says to
// raise the fence the source writers share (docs/async-replica/README.md,
// "Fencing the old source"): a Fence opened afresh on the same store stores
// the new epoch, but a writer built from another instance keeps writing until
// that instance is raised.
func TestFenceRaiseReachesOnlyWritersOfThatInstance(t *testing.T) {
	ctx := context.Background()
	fenceStore := kvstore.NewMemoryKVStore()
	shared, err := OpenFence(ctx, fenceStore, "")
	if err != nil {
		t.Fatal(err)
	}
	writer := shared.Writer(kvstore.NewMemoryKVStore(), 1)
	if err := writer.Put(ctx, "k", []byte("before")); err != nil {
		t.Fatalf("write at the current epoch: %v", err)
	}

	other, err := OpenFence(ctx, fenceStore, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Raise(ctx, 2); err != nil {
		t.Fatalf("raise a fresh fence: %v", err)
	}
	if reopened, err := OpenFence(ctx, fenceStore, ""); err != nil || reopened.Epoch() != 2 {
		t.Fatalf("stored epoch = %v, %v; want 2", reopened, err)
	}
	if err := writer.Put(ctx, "k", []byte("still")); err != nil {
		t.Fatalf("writer of another fence instance after a fresh fence's raise = %v; want accepted", err)
	}

	if err := shared.Raise(ctx, 2); err != nil {
		t.Fatalf("raise the shared fence: %v", err)
	}
	if err := writer.Put(ctx, "k", []byte("stale")); !errors.Is(err, ErrFenced) {
		t.Fatalf("writer after its own fence's raise = %v; want ErrFenced", err)
	}
	if err := writer.Delete(ctx, "k"); !errors.Is(err, ErrFenced) {
		t.Fatalf("delete after its own fence's raise = %v; want ErrFenced", err)
	}
}

func TestPromoteEpochSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	cfg := shipCfg(src, store, 0)
	sh, stop := startShipper(t, cfg)
	for i := 0; i < 3; i++ {
		src.put(fmt.Sprintf("%sk%d", srcPrefix, i), "v")
	}
	waitFor(t, sh, 2*time.Second, "applied", func() bool { return sh.Status().AppliedRevision == 3 })
	if _, err := sh.Promote(ctx, 5); err != nil {
		t.Fatal(err)
	}
	_ = stop()
	want := replicaSnapshot(t, store)

	sh2, err := NewShipper(ctx, cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if st := sh2.Status(); st.Epoch != 5 || !st.Promoted || st.AppliedRevision != 3 {
		t.Fatalf("status after restart = %+v, want epoch 5 promoted at 3", st)
	}
	for _, e := range []int64{5, 4} {
		if _, err := sh2.Promote(ctx, e); !errors.Is(err, ErrFenced) {
			t.Fatalf("second promote at epoch %d = %v, want ErrFenced", e, err)
		}
	}
	if err := sh2.Replica().Put(ctx, srcPrefix+"w", []byte("x")); err != nil {
		t.Fatalf("write after restart: %v", err)
	}
	want[srcPrefix+"w"] = "x"
	src.put(srcPrefix+"k9", "late")
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sh2.Run(runCtx); !errors.Is(err, ErrFenced) {
		t.Fatalf("Run after restart = %v, want ErrFenced", err)
	}
	if got := replicaSnapshot(t, store); !equalMaps(got, want) {
		t.Fatalf("replica after restart = %v, want %v", got, want)
	}
	if p, err := sh2.Promote(ctx, 6); err != nil || p.Epoch != 6 {
		t.Fatalf("promote to a newer epoch = %+v, %v", p, err)
	}
	if f, err := OpenFence(ctx, store, ""); err != nil || f.Epoch() != 6 {
		t.Fatalf("stored epoch = %v, %v, want 6", f, err)
	}
}

func TestPromoteRefusesEpochNotAboveSource(t *testing.T) {
	src := newMemSource()
	sh, err := NewShipper(context.Background(), shipCfg(src, kvstore.NewMemoryKVStore(), 3))
	if err != nil {
		t.Fatal(err)
	}
	var fe *FenceError
	if _, err := sh.Promote(context.Background(), 3); !errors.As(err, &fe) || fe.Op != "promote" || fe.Current != 3 {
		t.Fatalf("promote at the source epoch = %v", err)
	}
	if sh.Status().Promoted {
		t.Fatal("refused promote left the replica promoted")
	}
}

func TestPromoteRacingAnInFlightBatchAppliesAllOfIt(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	// One revision of three keys, committed while no shipper runs: the
	// replay delivers it as one batch.
	rev := src.commit(op{srcPrefix + "a", []byte("1")}, op{srcPrefix + "b", []byte("2")}, op{srcPrefix + "c", []byte("3")})
	store := newBlockingStore(srcPrefix + "b")
	sh, stop := startShipper(t, shipCfg(src, store, 0))
	defer func() { _ = stop() }()
	<-store.entered // the batch is half applied

	done := make(chan Promotion, 1)
	errc := make(chan error, 1)
	go func() {
		p, err := sh.Promote(ctx, 1)
		errc <- err
		done <- p
	}()
	select {
	case <-errc:
		t.Fatal("Promote returned while a batch was half applied")
	case <-time.After(50 * time.Millisecond):
	}
	close(store.release)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if p := <-done; p.AppliedRevision != rev {
		t.Fatalf("promoted at %d, want the whole batch at %d", p.AppliedRevision, rev)
	}
	if got := replicaSnapshot(t, store); !equalMaps(got, map[string]string{srcPrefix + "a": "1", srcPrefix + "b": "2", srcPrefix + "c": "3"}) {
		t.Fatalf("replica = %v, want the whole batch", got)
	}
}

func TestPromoteRacingAnArrivingBatchAppliesNoneOfIt(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	store := newBlockingStore(DefaultEpochKey)
	sh, stop := startShipper(t, shipCfg(src, store, 0))
	defer func() { _ = stop() }()
	src.put(srcPrefix+"a", "1")
	waitFor(t, sh, 2*time.Second, "applied", func() bool { return sh.Status().AppliedRevision == 1 })

	errc := make(chan error, 1)
	go func() { _, err := sh.Promote(ctx, 1); errc <- err }()
	<-store.entered // Promote holds the fence, storing the epoch
	src.commit(op{srcPrefix + "b", []byte("2")}, op{srcPrefix + "c", []byte("3")})
	waitFor(t, sh, 2*time.Second, "batch arrived", func() bool { return sh.Status().SourceRevision == 2 })
	close(store.release)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	waitFenced(t, sh)
	if got := replicaSnapshot(t, store); !equalMaps(got, map[string]string{srcPrefix + "a": "1"}) {
		t.Fatalf("replica = %v, want none of the batch that arrived during promote", got)
	}
}

// TestPlannedCutoverKeepsTheLastLiveTransactionWhole is the guide's planned
// cutover (docs/async-replica/README.md): with the source quiesced after a
// live multi-key transaction at revision R, waiting for ResumeRevision to
// reach R -- not AppliedRevision -- means every key of R is applied before
// Promote, so the promoted replica holds the whole transaction.
func TestPlannedCutoverKeepsTheLastLiveTransactionWhole(t *testing.T) {
	ctx := context.Background()
	// The idle source's progress watermark persists the final revision.
	src := newMemSource(watch.WithProgressInterval(20 * time.Millisecond))
	store := kvstore.NewMemoryKVStore()
	sh, stop := startShipper(t, shipCfg(src, store, 1))
	defer func() { _ = stop() }()
	src.put(srcPrefix+"a", "1")
	waitFor(t, sh, 2*time.Second, "first write applied", func() bool { return sh.Status().AppliedRevision == 1 })

	// The source's last transaction, live: several keys at one revision.
	final := src.commit(op{srcPrefix + "b", []byte("2")}, op{srcPrefix + "c", []byte("3")}, op{srcPrefix + "d", []byte("4")})
	waitFor(t, sh, 2*time.Second, "position persisted at the final revision", func() bool {
		return sh.Status().ResumeRevision >= final
	})
	p, err := sh.Promote(ctx, 2)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if p.AppliedRevision != final {
		t.Fatalf("promoted at %d, want the final revision %d", p.AppliedRevision, final)
	}
	want := map[string]string{srcPrefix + "a": "1", srcPrefix + "b": "2", srcPrefix + "c": "3", srcPrefix + "d": "4"}
	if got := replicaSnapshot(t, store); !equalMaps(got, want) {
		t.Fatalf("promoted replica = %v, want the whole last transaction %v", got, want)
	}
}

func TestPromoteStoreFailureLeavesReplicaUnpromoted(t *testing.T) {
	for _, key := range []string{DefaultPositionKey, DefaultEpochKey} {
		t.Run(key[1:], func(t *testing.T) {
			ctx := context.Background()
			src := newMemSource()
			store := &faultyStore{KVStore: kvstore.NewMemoryKVStore()}
			src.put(srcPrefix+"a", "1")
			src.put(srcPrefix+"b", "2")
			// Replayed, then persisted by the replay's Progress watermark.
			sh, stop := startShipper(t, shipCfg(src, store, 0))
			defer func() { _ = stop() }()
			waitFor(t, sh, 2*time.Second, "persisted", func() bool { return sh.Status().ResumeRevision == 2 })
			// A live change is applied before its revision is persisted, so
			// Promote has a position to write.
			src.put(srcPrefix+"c", "3")
			waitFor(t, sh, 2*time.Second, "applied", func() bool { return sh.Status().AppliedRevision == 3 })
			store.mu.Lock()
			store.failPutKey = func(k string) bool { return k == key }
			store.mu.Unlock()
			if _, err := sh.Promote(ctx, 1); err == nil || errors.Is(err, ErrFenced) {
				t.Fatalf("Promote with a failing store = %v, want the store error", err)
			}
			if st := sh.Status(); st.Promoted {
				t.Fatalf("failed promote left status %+v", st)
			}
			store.heal()
			if _, err := sh.Promote(ctx, 1); err != nil {
				t.Fatalf("Promote after the store recovers: %v", err)
			}
		})
	}
}

func TestFenceOpenAndRaise(t *testing.T) {
	ctx := context.Background()
	if _, err := OpenFence(ctx, nil, ""); err == nil {
		t.Fatal("OpenFence without a store succeeded")
	}
	bad := kvstore.NewMemoryKVStore()
	_ = bad.Put(ctx, "fence", []byte("-1"))
	if _, err := OpenFence(ctx, bad, "fence"); err == nil {
		t.Fatal("OpenFence on a corrupt epoch succeeded")
	}
	unreadable := &faultyStore{KVStore: kvstore.NewMemoryKVStore(), getErr: errors.New("io error")}
	if _, err := OpenFence(ctx, unreadable, ""); !errors.Is(err, unreadable.getErr) {
		t.Fatalf("OpenFence on an unreadable store = %v", err)
	}

	store := &faultyStore{KVStore: kvstore.NewMemoryKVStore()}
	f, err := OpenFence(ctx, store, "")
	if err != nil || f.Epoch() != 0 {
		t.Fatalf("fresh fence = %v, %v", f, err)
	}
	if err := f.Raise(ctx, 0); !errors.Is(err, ErrFenced) {
		t.Fatalf("Raise(0) on a fresh fence = %v", err)
	}
	store.failPutKey = func(string) bool { return true }
	if err := f.Raise(ctx, 3); err == nil || f.Epoch() != 0 {
		t.Fatalf("Raise with a failing store = %v, epoch %d", err, f.Epoch())
	}
	store.heal()
	if err := f.Raise(ctx, 3); err != nil {
		t.Fatal(err)
	}
	var fe *FenceError
	if err := f.Raise(ctx, 2); !errors.As(err, &fe) || fe.Op != "raise" || fe.Current != 3 || fe.Error() == "" {
		t.Fatalf("Raise to a lower epoch = %v", err)
	}
	if g, err := OpenFence(ctx, store, ""); err != nil || g.Epoch() != 3 {
		t.Fatalf("reopened fence = %v, %v, want epoch 3", g, err)
	}
}

func TestShipperEpochConfigValidation(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	hs := HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}
	if _, err := NewShipper(ctx, Config{Source: hs, Store: kvstore.NewMemoryKVStore(), PositionKey: "k", EpochKey: "k"}); err == nil {
		t.Fatal("NewShipper with epoch key = position key succeeded")
	}
	if _, err := NewShipper(ctx, Config{Source: hs, Store: kvstore.NewMemoryKVStore(), TargetPrefix: "/r/", PositionKey: "p", EpochKey: "/r/e"}); err == nil {
		t.Fatal("NewShipper with epoch key under target prefix succeeded")
	}
	bad := kvstore.NewMemoryKVStore()
	_ = bad.Put(ctx, DefaultEpochKey, []byte("x"))
	if _, err := NewShipper(ctx, Config{Source: hs, Store: bad}); err == nil {
		t.Fatal("NewShipper with corrupt epoch succeeded")
	}
}

// teeStore is a node's own store that is also the change stream another
// node replicates: every write lands in the store and is committed to src.
type teeStore struct {
	kvstore.KVStore
	src *memSource
}

func (s *teeStore) Put(ctx context.Context, key string, value []byte) error {
	if err := s.KVStore.Put(ctx, key, value); err != nil {
		return err
	}
	s.src.put(key, string(value))
	return nil
}

func (s *teeStore) Delete(ctx context.Context, key string) error {
	if err := s.KVStore.Delete(ctx, key); err != nil {
		return err
	}
	s.src.commit(op{key, nil})
	return nil
}

// Failback with default prefixes and keys: B, promoted at epoch 2, now feeds
// the old primary A. B's own state keys (its epoch and position, both under
// StateKeyPrefix) are in B's stream; A must not take them as its own, or a
// restarted A reads epoch 2 and accepts writes as a second primary.
func TestFailbackDoesNotShipPromotedEpochIntoOldPrimary(t *testing.T) {
	ctx := context.Background()
	srcA := newMemSource() // A's change stream
	srcB := newMemSource() // B's change stream
	storeA := kvstore.NewMemoryKVStore()
	storeB := &teeStore{KVStore: kvstore.NewMemoryKVStore(), src: srcB}
	fast := func(c Config) Config {
		c.PollInterval, c.RetryInterval = 5*time.Millisecond, 5*time.Millisecond
		return c
	}

	// A ships to B.
	toB := fast(Config{Source: HubSource{Hub: srcA.hub, History: srcA}, Store: storeB, Epoch: 1})
	shB, stopB := startShipper(t, toB)
	srcA.put(srcPrefix+"a", "1")
	waitFor(t, shB, 2*time.Second, "B applied A", func() bool { return shB.Status().AppliedRevision == 1 })
	if _, err := shB.Promote(ctx, 2); err != nil {
		t.Fatalf("promote B: %v", err)
	}
	_ = stopB()
	if err := shB.Replica().Put(ctx, srcPrefix+"b", []byte("2")); err != nil {
		t.Fatalf("write to promoted B: %v", err)
	}

	// A restarts as a replica of B, default prefixes and keys.
	toA := fast(Config{Source: HubSource{Hub: srcB.hub, History: srcB}, Store: storeA, Epoch: 2})
	shA, stopA := startShipper(t, toA)
	waitFor(t, shA, 2*time.Second, "A caught up with B", func() bool {
		v, err := storeA.Get(ctx, srcPrefix+"b")
		return err == nil && string(v) == "2" && shA.Status().AppliedRevision == srcB.CurrentRevision()
	})
	_ = stopA()

	// A restarts again: its fence and position come from its own store.
	f, err := OpenFence(ctx, storeA, "")
	if err != nil {
		t.Fatalf("reopen A's fence: %v", err)
	}
	if f.Epoch() != 0 {
		t.Fatalf("A's epoch after failback = %d, want 0 (its own): B's epoch was shipped into A", f.Epoch())
	}
	shA2, err := NewShipper(ctx, toA)
	if err != nil {
		t.Fatalf("reopen A: %v", err)
	}
	if st := shA2.Status(); st.Promoted || st.Epoch != 0 {
		t.Fatalf("A after restart = %+v, want not promoted at epoch 0", st)
	}
	if err := shA2.Replica().Put(ctx, srcPrefix+"w", []byte("x")); err == nil {
		t.Fatal("client write to A after failback was accepted; want refused (A is a replica)")
	}
	if v, err := storeA.Get(ctx, srcPrefix+"b"); err != nil || string(v) != "2" {
		t.Fatalf("B's user key on A = %q, %v, want \"2\"", v, err)
	}
}
