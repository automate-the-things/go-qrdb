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

package pebble

import (
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TestPebbleStorage_SSTablesListsTheFlushedTables pins that an unsealed
// store lists the table a flush wrote.
func TestPebbleStorage_SSTablesListsTheFlushedTables(t *testing.T) {
	s := openTestStorage(t)
	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	levels, err := s.SSTables()
	if err != nil {
		t.Fatalf("SSTables: %v", err)
	}
	n := 0
	for _, level := range levels {
		n += len(level)
	}
	if n == 0 {
		t.Fatal("SSTables after a flush lists no table")
	}
}

// TestPebbleStorage_SSTablesRefusesASealedBarrier pins that the store's
// table listing refuses with a *SealedError while the barrier is sealed,
// and serves again once it is unsealed.
func TestPebbleStorage_SSTablesRefusesASealedBarrier(t *testing.T) {
	fs := &probedFS{FS: vfs.NewMem()}
	cfg := TestConfig("db")
	cfg.FS = fs
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s.Close() }()
	fs.sealed.Store(true)
	var sealed *SealedError
	if levels, err := s.SSTables(); !errors.As(err, &sealed) || levels != nil {
		t.Fatalf("SSTables under a sealed barrier = %v, %v; want nil and a *SealedError", levels, err)
	}
	fs.sealed.Store(false)
	if _, err := s.SSTables(); err != nil {
		t.Fatalf("SSTables after unseal: %v", err)
	}
}

// TestPebbleStorage_SSTablesRefusesWhileSealing pins that the listing
// refuses once the barrier's quiesce gate closes, before the key is gone.
func TestPebbleStorage_SSTablesRefusesWhileSealing(t *testing.T) {
	var gate quiesce.Gate
	cfg := TestConfig("db")
	cfg.FS = quiesceFS{FS: vfs.NewMem(), gate: &gate}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	gate.Close()
	var sealed *SealedError
	if _, err := s.SSTables(); !errors.As(err, &sealed) {
		t.Fatalf("SSTables while sealing = %v; want a *SealedError", err)
	}
	gate.Reopen()
	if _, err := s.SSTables(); err != nil {
		t.Fatalf("SSTables after reopen = %v", err)
	}
	if got := heldBy(&gate); len(got) != 0 {
		t.Fatalf("held = %v after the listings returned", got)
	}
}

// TestPebbleStorage_SSTablesOnAClosedStore pins the closed-store error.
func TestPebbleStorage_SSTablesOnAClosedStore(t *testing.T) {
	cfg := TestConfig("db")
	cfg.FS = vfs.NewMem()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var closed *storage.ClosedError
	if _, err := s.SSTables(); !errors.As(err, &closed) {
		t.Fatalf("SSTables on a closed store = %v; want a *storage.ClosedError", err)
	}
}
