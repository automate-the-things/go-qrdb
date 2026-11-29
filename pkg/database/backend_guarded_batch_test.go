package database

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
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
