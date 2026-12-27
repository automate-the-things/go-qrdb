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

package memory_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// casEngine is a backend that is both a Storage and a GuardedStorage.
type casEngine interface {
	storage.Storage
	storage.GuardedStorage
}

func casStore(t *testing.T) casEngine {
	t.Helper()
	return memory.NewStorage()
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

// A batch committed after its store closed refuses with the closed error.
func TestBatchCommit_AfterClose(t *testing.T) {
	s := memory.NewStorage()
	b := s.Batch()
	if err := b.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); !errors.Is(err, storage.ErrStorageClosed) {
		t.Fatalf("Commit = %v, want ErrStorageClosed", err)
	}
}
