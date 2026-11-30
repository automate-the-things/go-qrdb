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

package sealretire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// barrierFS reports a barrier state the test sets, the way an encrypting
// filesystem reports its at-rest barrier's.
type barrierFS struct {
	vfs.FS
	sealed atomic.Bool
}

func (f *barrierFS) BarrierSealed() bool { return f.sealed.Load() }

// openSealedStore opens a store with data on fs's barrier and a Retirer
// over the same directory, then seals the barrier.
func openSealedStore(t *testing.T) (*pebblestore.PebbleStorage, *Retirer) {
	t.Helper()
	mem := vfs.NewMem()
	const dir = "seal"
	if err := mem.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fs := &barrierFS{FS: mem}
	cfg := pebblestore.TestConfig(dir)
	cfg.FS = fs
	store, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Set([]byte("k"), []byte("plaintext")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := store.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	fs.sealed.Store(true)
	r := &Retirer{store: store, fs: pebblestore.NewNoRecycleFS(pebblestore.FromVFS(mem)), dir: dir}
	return store, r
}

// TestCompactor_SealedStoreRefuses pins that the retirement's compaction
// reads nothing from a sealed store: it fails with a *SealedError.
func TestCompactor_SealedStoreRefuses(t *testing.T) {
	store, _ := openSealedStore(t)
	var sealed *pebblestore.SealedError
	if err := Compactor(store)(); !errors.As(err, &sealed) {
		t.Fatalf("Compactor on a sealed store = %v; want a *SealedError", err)
	}
	if _, err := store.SSTables(); !errors.As(err, &sealed) {
		t.Fatalf("SSTables on a sealed store = %v; want a *SealedError", err)
	}
}

// TestRetirer_SealedStoreRefuses pins that a retirement, compaction and WAL
// rotation alike, refuses a sealed store with a *SealedError.
func TestRetirer_SealedStoreRefuses(t *testing.T) {
	_, r := openSealedStore(t)
	var sealed *pebblestore.SealedError
	if err := r.Retire(context.Background()); !errors.As(err, &sealed) {
		t.Fatalf("Retire on a sealed store = %v; want a *SealedError", err)
	}
	if err := r.retireFiles(context.Background()); !errors.As(err, &sealed) {
		t.Fatalf("retireFiles on a sealed store = %v; want a *SealedError", err)
	}
}
