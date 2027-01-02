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
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// newTestAdapter creates a BackendStorageAdapter backed by in-memory storage
// for use in tests.
func newTestAdapter(t *testing.T) (*BackendStorageAdapter, *StandaloneBackend) {
	t.Helper()
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)
	return NewBackendStorageAdapter(inner), inner
}

func TestBackendStorageAdapter_PutGet(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	if err := a.Put(ctx, "greeting", []byte("hello")); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}

	got, err := a.Get(ctx, "greeting")
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != "hello" {
		t.Errorf("Get: got %q, want %q", got, "hello")
	}
}

func TestBackendStorageAdapter_Get_NonExistent(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	got, err := a.Get(ctx, "missing")
	if err != nil {
		t.Fatalf("Get non-existent: unexpected error: %v", err)
	}
	if got != nil {
		t.Errorf("Get non-existent: got %q, want nil", got)
	}
}

func TestBackendStorageAdapter_Delete(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	if err := a.Put(ctx, "todelete", []byte("val")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if err := a.Delete(ctx, "todelete"); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}

	got, err := a.Get(ctx, "todelete")
	if err != nil {
		t.Fatalf("Get after delete: %v", err)
	}
	if got != nil {
		t.Errorf("Get after delete: got %q, want nil", got)
	}
}

func TestBackendStorageAdapter_DeleteRange(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	for _, k := range []string{"r1", "r2", "r3"} {
		if err := a.Put(ctx, k, []byte("val")); err != nil {
			t.Fatalf("Put %q: %v", k, err)
		}
	}

	if err := a.DeleteRange(ctx, []byte("r1"), []byte("r3")); err != nil {
		t.Fatalf("DeleteRange: unexpected error: %v", err)
	}

	want := map[string]bool{"r1": false, "r2": false, "r3": true}
	for k, present := range want {
		got, err := a.Get(ctx, k)
		if err != nil {
			t.Fatalf("Get %q after DeleteRange: %v", k, err)
		}
		if (got != nil) != present {
			t.Errorf("Get %q after DeleteRange: present = %v, want %v", k, got != nil, present)
		}
	}
}

func TestBackendStorageAdapter_List(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	keys := []string{"ns/a", "ns/b", "other/c"}
	for _, k := range keys {
		if err := a.Put(ctx, k, []byte("v")); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	got, err := a.List(ctx, "ns/")
	if err != nil {
		t.Fatalf("List: unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("List: got %d keys, want 2", len(got))
	}
}

func TestBackendStorageAdapter_List_Empty(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	got, err := a.List(ctx, "nonexistent/")
	if err != nil {
		t.Fatalf("List empty: unexpected error: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("List empty: got %d keys, want 0", len(got))
	}
}

func TestBackendStorageAdapter_Scan(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	data := map[string]string{
		"scan/x": "xval",
		"scan/y": "yval",
		"other":  "zval",
	}
	for k, v := range data {
		if err := a.Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	got := make(map[string][]byte)
	if err := a.Scan(ctx, "scan/", func(key string, value []byte) error {
		got[key] = value
		return nil
	}); err != nil {
		t.Fatalf("Scan: unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("Scan: got %d entries, want 2", len(got))
	}
	if string(got["scan/x"]) != "xval" {
		t.Errorf("Scan[scan/x] = %q, want %q", got["scan/x"], "xval")
	}
	if string(got["scan/y"]) != "yval" {
		t.Errorf("Scan[scan/y] = %q, want %q", got["scan/y"], "yval")
	}
}

func TestBackendStorageAdapter_Scan_Empty(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	got := make(map[string][]byte)
	if err := a.Scan(ctx, "empty/", func(key string, value []byte) error {
		got[key] = value
		return nil
	}); err != nil {
		t.Fatalf("Scan empty: unexpected error: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("Scan empty: got %d entries, want 0", len(got))
	}
}

func TestBackendStorageAdapter_Exists(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	if err := a.Put(ctx, "exists-key", []byte("val")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	exists, err := a.Exists(ctx, "exists-key")
	if err != nil {
		t.Fatalf("Exists: unexpected error: %v", err)
	}
	if !exists {
		t.Error("Exists: got false, want true")
	}
}

func TestBackendStorageAdapter_Exists_Missing(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	exists, err := a.Exists(ctx, "no-such-key")
	if err != nil {
		t.Fatalf("Exists missing: unexpected error: %v", err)
	}
	if exists {
		t.Error("Exists missing: got true, want false")
	}
}

func TestBackendStorageAdapter_Close(t *testing.T) {
	a, _ := newTestAdapter(t)
	if err := a.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
}

func TestBackendStorageAdapter_Scan_ListError(t *testing.T) {
	// Use a mock inner backend that returns an error from List.
	listErr := &NotFoundError{Name: "scan-list-fail"}
	mock := &mockStorageAdapterBackend{
		listErr: listErr,
	}
	a := NewBackendStorageAdapter(mock)
	ctx := context.Background()

	err := a.Scan(ctx, "prefix/", func(_ string, _ []byte) error { return nil })
	if err == nil {
		t.Fatal("Scan: expected error from List, got nil")
	}
	if err != listErr {
		t.Errorf("Scan: got error %v, want %v", err, listErr)
	}
}

func TestBackendStorageAdapter_Scan_CallbackError(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()

	if err := a.Put(ctx, "cb/key1", []byte("v1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := a.Put(ctx, "cb/key2", []byte("v2")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	cbErr := errors.New("callback error")
	err := a.Scan(ctx, "cb/", func(_ string, _ []byte) error {
		return cbErr
	})
	if !errors.Is(err, cbErr) {
		t.Errorf("Scan: expected callback error, got %v", err)
	}
}

func TestBackendStorageAdapter_Exists_GetError(t *testing.T) {
	// Use a mock inner backend that returns an error from Get.
	getErr := &NotFoundError{Name: "exists-get-fail"}
	mock := &mockStorageAdapterBackend{
		getErr: getErr,
	}
	a := NewBackendStorageAdapter(mock)
	ctx := context.Background()

	exists, err := a.Exists(ctx, "some-key")
	if err == nil {
		t.Fatal("Exists: expected error from Get, got nil")
	}
	if err != getErr {
		t.Errorf("Exists: got error %v, want %v", err, getErr)
	}
	if exists {
		t.Error("Exists: got true, want false on error")
	}
}

// TestBackendStorageAdapter_GuardedOps_InnerErrors drives each guarded write
// through an inner backend fault: a failed read, and a failed write once the
// comparison has passed. Every case must report not-applied with the inner
// error, never a silent success.
func TestBackendStorageAdapter_GuardedOps_InnerErrors(t *testing.T) {
	getErr := errors.New("inner get failed")
	putErr := errors.New("inner put failed")
	deleteErr := errors.New("inner delete failed")
	ctx := context.Background()
	current := []byte("cur")

	tests := []struct {
		name    string
		mock    *mockStorageAdapterBackend
		op      func(*BackendStorageAdapter) (bool, error)
		wantErr error
	}{
		{
			name: "PutIfAbsent get error",
			mock: &mockStorageAdapterBackend{getErr: getErr},
			op: func(a *BackendStorageAdapter) (bool, error) {
				return a.PutIfAbsent(ctx, "k", []byte("v"))
			},
			wantErr: getErr,
		},
		{
			name: "PutIfAbsent put error",
			mock: &mockStorageAdapterBackend{putErr: putErr},
			op: func(a *BackendStorageAdapter) (bool, error) {
				return a.PutIfAbsent(ctx, "k", []byte("v"))
			},
			wantErr: putErr,
		},
		{
			name: "CompareAndDelete get error",
			mock: &mockStorageAdapterBackend{getErr: getErr},
			op: func(a *BackendStorageAdapter) (bool, error) {
				return a.CompareAndDelete(ctx, "k", current)
			},
			wantErr: getErr,
		},
		{
			name: "CompareAndDelete delete error",
			mock: &mockStorageAdapterBackend{getVal: current, deleteErr: deleteErr},
			op: func(a *BackendStorageAdapter) (bool, error) {
				return a.CompareAndDelete(ctx, "k", current)
			},
			wantErr: deleteErr,
		},
		{
			name: "CompareAndSwap get error",
			mock: &mockStorageAdapterBackend{getErr: getErr},
			op: func(a *BackendStorageAdapter) (bool, error) {
				return a.CompareAndSwap(ctx, "k", current, []byte("next"))
			},
			wantErr: getErr,
		},
		{
			name: "CompareAndSwap put error",
			mock: &mockStorageAdapterBackend{getVal: current, putErr: putErr},
			op: func(a *BackendStorageAdapter) (bool, error) {
				return a.CompareAndSwap(ctx, "k", current, []byte("next"))
			},
			wantErr: putErr,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			applied, err := tt.op(NewBackendStorageAdapter(tt.mock))
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if applied {
				t.Error("applied = true on an inner error, want false")
			}
		})
	}
}

// mockStorageAdapterBackend is a minimal Backend mock for adapter error tests.
type mockStorageAdapterBackend struct {
	getVal    []byte
	getErr    error
	listVal   []string
	listErr   error
	putErr    error
	deleteErr error
}

func (m *mockStorageAdapterBackend) Get(_ context.Context, _ []byte) ([]byte, error) {
	return m.getVal, m.getErr
}
func (m *mockStorageAdapterBackend) Put(_ context.Context, _, _ []byte) error { return m.putErr }
func (m *mockStorageAdapterBackend) Delete(_ context.Context, _ []byte) error { return m.deleteErr }

func (m *mockStorageAdapterBackend) DeleteRange(_ context.Context, _, _ []byte) error { return nil }
func (m *mockStorageAdapterBackend) List(_ context.Context, _ string) ([]string, error) {
	return m.listVal, m.listErr
}
func (m *mockStorageAdapterBackend) Range(_ context.Context, _, _ []byte, _ int) ([]KeyValue, error) {
	return nil, nil
}
func (m *mockStorageAdapterBackend) Batch(_ context.Context, _ []BatchOp) error { return nil }
func (m *mockStorageAdapterBackend) Close() error                               { return nil }

func TestBackendStorageAdapter_KeyConversion(t *testing.T) {
	a, inner := newTestAdapter(t)
	ctx := context.Background()

	// Write through adapter with string key, verify inner backend
	// received it as []byte.
	if err := a.Put(ctx, "strkey", []byte("data")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Read from inner backend using []byte key.
	got, err := inner.Get(ctx, []byte("strkey"))
	if err != nil {
		t.Fatalf("inner.Get: %v", err)
	}
	if string(got) != "data" {
		t.Errorf("inner.Get: got %q, want %q", got, "data")
	}
}

// afterGetBackend runs a hook immediately after the inner Get returns, which
// is the exact instant a guarded operation has read the value and not yet
// acted on it. It makes the interleaving deterministic instead of hoping a
// 200-iteration race lands in a window a few instructions wide.
type afterGetBackend struct {
	Backend
	afterGet func()
}

func (b *afterGetBackend) Get(ctx context.Context, key []byte) ([]byte, error) {
	v, err := b.Backend.Get(ctx, key)
	if b.afterGet != nil {
		hook := b.afterGet
		b.afterGet = nil
		hook()
	}
	return v, err
}

// A guarded operation is only guarded if ordinary writes cannot land inside
// it. writeMu used to cover PutIfAbsent's check-then-write but NOT Put or
// Delete, so a Put landing between CompareAndDelete's comparison and its
// delete would be removed by a guard that never compared against it — while
// the call reported success. Every AtomicBackend consumer over this adapter
// received a false guarantee.
//
// The hook replaces the writer's Put at precisely that instant. With Put
// outside the mutex it proceeds and its value is destroyed; with Put inside
// it, the writer blocks until the guarded operation completes, so the value
// it writes survives.
func TestBackendStorageAdapter_GuardedOpsExcludeConcurrentWrites(t *testing.T) {
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := &afterGetBackend{Backend: NewStandaloneBackend(store)}
	adapter := NewBackendStorageAdapter(inner)
	ctx := context.Background()

	const key = "claim"
	if err := adapter.Put(ctx, key, []byte("acme")); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// The competing writer runs in its own goroutine because a Put that
	// correctly takes the mutex must BLOCK here rather than deadlock the test.
	done := make(chan struct{})
	inner.afterGet = func() {
		go func() {
			defer close(done)
			if perr := adapter.Put(ctx, key, []byte("globex")); perr != nil {
				t.Errorf("competing Put: %v", perr)
			}
		}()
		// Give the writer a chance to land if nothing is stopping it.
		for i := 0; i < 1000; i++ {
			runtime.Gosched()
		}
	}

	deleted, err := adapter.CompareAndDelete(ctx, key, []byte("acme"))
	if err != nil {
		t.Fatalf("CompareAndDelete: %v", err)
	}
	<-done

	current, err := adapter.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(current) != "globex" {
		t.Fatalf("stored value = %q, want %q — the guarded delete removed a "+
			"value it never compared against (deleted=%v)", current, "globex", deleted)
	}
}

// TestBackendStorageAdapter_CompareAndSwap covers the adapter's guarded swap,
// which had no test at all. Every arm matters to a caller: the swap that wins,
// the one that declines because the value moved, and the one that declines
// because the key is absent.
//
// The absent case is the one worth naming. CompareAndSwap leaves an absent key
// ABSENT rather than creating it with next, even when expected is nil or
// empty (go-qrdb#56). A swap that created the key would make this verb a
// second PutIfAbsent with no way to express "replace only what is already
// there", and a caller using it to fence a rotation would install a value over
// a key another writer had just reclaimed.
func TestBackendStorageAdapter_CompareAndSwap(t *testing.T) {
	ctx := context.Background()

	t.Run("swaps when the value still matches", func(t *testing.T) {
		a, _ := newTestAdapter(t)
		if err := a.Put(ctx, "k", []byte("v1")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		ok, err := a.CompareAndSwap(ctx, "k", []byte("v1"), []byte("v2"))
		if err != nil {
			t.Fatalf("CompareAndSwap: %v", err)
		}
		if !ok {
			t.Fatal("CompareAndSwap declined a matching value")
		}
		got, err := a.Get(ctx, "k")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if string(got) != "v2" {
			t.Errorf("value = %q, want %q", got, "v2")
		}
	})

	t.Run("declines when the value moved, leaving it untouched", func(t *testing.T) {
		a, _ := newTestAdapter(t)
		if err := a.Put(ctx, "k", []byte("actual")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		ok, err := a.CompareAndSwap(ctx, "k", []byte("stale"), []byte("next"))
		if err != nil {
			t.Fatalf("CompareAndSwap: %v", err)
		}
		if ok {
			t.Fatal("CompareAndSwap swapped on a stale expected value")
		}
		got, err := a.Get(ctx, "k")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if string(got) != "actual" {
			t.Errorf("a declined swap must not write: value = %q, want %q", got, "actual")
		}
	})

	t.Run("leaves an absent key absent", func(t *testing.T) {
		for _, expected := range [][]byte{nil, {}, []byte("anything")} {
			a, _ := newTestAdapter(t)
			ok, err := a.CompareAndSwap(ctx, "missing", expected, []byte("next"))
			if err != nil {
				t.Fatalf("CompareAndSwap: %v", err)
			}
			if ok {
				t.Fatalf("CompareAndSwap reported a swap on an absent key (expected=%q)", expected)
			}
			got, err := a.Get(ctx, "missing")
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if got != nil {
				t.Errorf("CompareAndSwap created an absent key (expected=%q): got %q", expected, got)
			}
		}
	})
}
