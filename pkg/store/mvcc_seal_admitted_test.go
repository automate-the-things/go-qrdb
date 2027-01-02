package store

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// openSealedMVCC opens an MVCC state machine over the encrypted filesystem
// of a real barrier and applies k=v1 at index 1.
func openSealedMVCC(t *testing.T) (*MVCCStateMachine, *seal.StorageBarrier) {
	t.Helper()
	b := newStoreSealBarrier(t)
	s := NewMVCCStateMachine(&pebble.Options{FS: pebbleStorage.WrapVFS(vfs.NewMem(), atrest.New(b).Wrap)})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	applyPut(t, s, 1, "v1")
	return s, b
}

func applyPut(t *testing.T, s *MVCCStateMachine, index uint64, value string) {
	t.Helper()
	if err := s.Update(context.Background(), []sm.Entry{mvccPutEntry(index, []byte("k"), []byte(value), 0)}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update %d: %v", index, err)
	}
}

// startSeal begins b's seal and returns once its gate has closed; the seal's
// result arrives on the returned channel.
func startSeal(b *seal.StorageBarrier) <-chan error {
	sealed := make(chan error, 1)
	go func() { sealed <- b.Seal() }()
	for !b.Quiesce().Closed() {
		runtime.Gosched()
	}
	return sealed
}

// A vector search is served from an index in memory, which holds decrypted
// vectors: once the barrier is sealed it is refused like a read of the store.
func TestMVCCLookup_RealSealRefusesVectorSearch(t *testing.T) {
	s, b := openSealedMVCC(t)
	ctx := context.Background()
	create, err := protocol.EncodeVectorNamespaceCreate(protocol.VectorNamespaceCreateParams{Name: "ns", Dimension: 1})
	if err != nil {
		t.Fatal(err)
	}
	upsert, err := protocol.EncodeVectorUpsert("ns", 0, protocol.VectorUpsertParams{Embedding: []float32{1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(ctx, []sm.Entry{{Index: 2, Cmd: create}, {Index: 3, Cmd: upsert}}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	search := service.VectorSearchQuery{Namespace: "ns", Query: []float32{1}, K: 1}
	res, err := s.Lookup(ctx, search)
	if hits, ok := res.([]service.VectorSearchHit); err != nil || !ok || len(hits) != 1 {
		t.Fatalf("search before the seal = %v, %v; want one hit", res, err)
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	var refused *pebbleStorage.SealedError
	if res, err := s.Lookup(ctx, search); !errors.As(err, &refused) {
		t.Fatalf("search under the seal = %v, %v; want a *SealedError", res, err)
	}
}

// A put admitted before a real seal's gate closes reads the key's previous
// revision through its batch after the close: the batch reads through the
// Update's admission, so the put applies and publishes, and the seal
// completes after it.
func TestMVCCUpdate_RealSealAfterAdmissionCompletesThePut(t *testing.T) {
	s, b := openSealedMVCC(t)

	var sealed <-chan error
	t.Cleanup(func() { mvccUpdateAdmittedHook = nil })
	mvccUpdateAdmittedHook = func() {
		mvccUpdateAdmittedHook = nil
		sealed = startSeal(b)
	}
	if err := s.Update(context.Background(), []sm.Entry{mvccPutEntry(2, []byte("k"), []byte("v2"), 0)}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update admitted before the seal = %v; want the put to apply", err)
	}
	if sealed == nil {
		t.Fatal("the admitted hook did not run")
	}
	if v := s.view.Load(); v == nil || v.rev != s.engine.Store().CurrentRevision() {
		t.Fatalf("published view = %+v; want the put's revision %d", v, s.engine.Store().CurrentRevision())
	}
	if err := <-sealed; err != nil {
		t.Fatalf("Seal = %v", err)
	}
}

// A Lookup queued on s.mu behind a shared-lock Update's publication, after a
// real seal's gate has closed, is refused: the Update ends its admission
// before it releases s.mu, so the view it published reads with the store's
// public check.
func TestMVCCUpdate_RealSealLookupQueuedBehindPublicationIsRefused(t *testing.T) {
	s, b := openSealedMVCC(t)

	var sealed <-chan error
	hooked := make(chan struct{})
	t.Cleanup(func() { updateCommittedHook = nil })
	updateCommittedHook = func() {
		updateCommittedHook = nil
		sealed = startSeal(b)
		// Held across the Update's RUnlock, this read lock keeps its
		// exclusive Lock pending, so the test sees it queued.
		s.mu.RLock()
		close(hooked)
	}
	updated := make(chan error, 1)
	go func() {
		updated <- s.Update(context.Background(), []sm.Entry{mvccPutEntry(2, []byte("k"), []byte("v2"), 0)}, make([]sm.Result, 1))
	}()
	<-hooked
	for s.mu.TryRLock() {
		s.mu.RUnlock()
		runtime.Gosched()
	}

	queued := make(chan struct{}, 1)
	s.rlockQueued = func() {
		select {
		case queued <- struct{}{}:
		default:
		}
	}
	looked := make(chan error, 1)
	go func() {
		_, err := s.Lookup(context.Background(), kv.ListQuery{})
		looked <- err
	}()
	<-queued
	s.mu.RUnlock()

	if err := <-updated; err != nil {
		t.Fatalf("Update across the seal = %v", err)
	}
	var refused *pebbleStorage.SealedError
	if err := <-looked; !errors.As(err, &refused) {
		t.Fatalf("Lookup queued behind the publication = %v; want a *SealedError", err)
	}
	if err := <-sealed; err != nil {
		t.Fatalf("Seal = %v", err)
	}
}
