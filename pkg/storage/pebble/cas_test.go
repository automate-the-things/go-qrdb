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

package pebble_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// casEngine is a backend that is both a Storage and a GuardedStorage.
type casEngine interface {
	storage.Storage
	storage.GuardedStorage
}

func casStore(t *testing.T) casEngine {
	t.Helper()
	s, err := pebble.New(&pebble.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCompareAndSwap_Success(t *testing.T) {
	s := casStore(t)
	if err := s.Set([]byte("k"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	swapped, err := s.CompareAndSwap(context.Background(), []byte("k"), []byte("a"), []byte("b"))
	if err != nil || !swapped {
		t.Fatalf("CompareAndSwap = %v, %v; want true, nil", swapped, err)
	}
	got, err := s.Get([]byte("k"))
	if err != nil || string(got) != "b" {
		t.Fatalf("Get = %q, %v; want b", got, err)
	}
}

func TestCompareAndSwap_MismatchLeavesValue(t *testing.T) {
	s := casStore(t)
	if err := s.Set([]byte("k"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	swapped, err := s.CompareAndSwap(context.Background(), []byte("k"), []byte("x"), []byte("b"))
	if err != nil || swapped {
		t.Fatalf("CompareAndSwap = %v, %v; want false, nil", swapped, err)
	}
	if got, _ := s.Get([]byte("k")); string(got) != "a" {
		t.Fatalf("value = %q, want a", got)
	}
}

func TestCompareAndSwap_AbsentKeyIsNotCreated(t *testing.T) {
	s := casStore(t)
	swapped, err := s.CompareAndSwap(context.Background(), []byte("k"), nil, []byte("b"))
	if err != nil || swapped {
		t.Fatalf("CompareAndSwap = %v, %v; want false, nil", swapped, err)
	}
	if got, _ := s.Get([]byte("k")); got != nil {
		t.Fatalf("absent key was created: %q", got)
	}
}

func TestCompareAndSwap_ArgumentErrors(t *testing.T) {
	s := casStore(t)
	if _, err := s.CompareAndSwap(context.Background(), nil, nil, nil); !errors.Is(err, storage.ErrEmptyKey) {
		t.Errorf("empty key = %v, want ErrEmptyKey", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.CompareAndSwap(ctx, []byte("k"), nil, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ctx = %v, want context.Canceled", err)
	}
}

func TestCompareAndSwap_ClosedStore(t *testing.T) {
	s := casStore(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompareAndSwap(context.Background(), []byte("k"), nil, nil); !errors.Is(err, storage.ErrStorageClosed) {
		t.Errorf("closed store = %v, want ErrStorageClosed", err)
	}
}

// With SyncWrites on, a winning swap is written with a sync and still lands.
func TestCompareAndSwap_SyncWrites(t *testing.T) {
	s, err := pebble.New(&pebble.Config{DataDir: t.TempDir(), SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set([]byte("k"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	swapped, err := s.CompareAndSwap(context.Background(), []byte("k"), []byte("a"), []byte("b"))
	if err != nil || !swapped {
		t.Fatalf("CompareAndSwap = %v, %v; want true, nil", swapped, err)
	}
	if got, _ := s.Get([]byte("k")); string(got) != "b" {
		t.Fatalf("value = %q, want b", got)
	}
}

// A swap that loses to a concurrent Set, Delete or batch commit sees the new
// value, never overwrites it blindly.
func TestCompareAndSwap_AfterDelete(t *testing.T) {
	s := casStore(t)
	if err := s.Set([]byte("k"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	swapped, err := s.CompareAndSwap(context.Background(), []byte("k"), []byte("a"), []byte("b"))
	if err != nil || swapped {
		t.Fatalf("CompareAndSwap = %v, %v; want false, nil", swapped, err)
	}
}

// Compact and Flush refuse on a closed store.
func TestCompactAndFlush_Closed(t *testing.T) {
	s, err := pebble.New(&pebble.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(nil, nil); !errors.Is(err, storage.ErrStorageClosed) {
		t.Errorf("Compact = %v, want ErrStorageClosed", err)
	}
	if err := s.Flush(); !errors.Is(err, storage.ErrStorageClosed) {
		t.Errorf("Flush = %v, want ErrStorageClosed", err)
	}
}
