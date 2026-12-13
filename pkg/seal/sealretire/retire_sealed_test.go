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

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// barrierFS reports a barrier state the test sets, the way an encrypting
// filesystem reports its at-rest barrier's.
type barrierFS struct {
	vfs.FS
	sealed atomic.Bool
}

func (f *barrierFS) BarrierSealed() bool { return f.sealed.Load() }

// openSealableStore opens a store with data on a barrier the test seals and
// a Retirer over the same directory. The barrier is left unsealed.
func openSealableStore(t *testing.T) (*pebblestore.PebbleStorage, *Retirer, *barrierFS) {
	t.Helper()
	mem := vfs.NewMem()
	const dir = "seal"
	if err := mem.MkdirAll(dir, 0o750); err != nil {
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
	r := &Retirer{store: store, fs: pebblestore.NewNoRecycleFS(pebblestore.FromVFS(mem)), dir: dir}
	return store, r, fs
}

// sealAtSSTables seals fs at the nth call to sstablesHook (1-based): after
// every flush and write before that SSTables call has succeeded, so only the
// store's SSTables gate stands between the sealed barrier and the read.
func sealAtSSTables(t *testing.T, fs *barrierFS, nth int) {
	t.Helper()
	calls := 0
	sstablesHook = func() {
		calls++
		if calls == nth {
			fs.sealed.Store(true)
		}
	}
	t.Cleanup(func() { sstablesHook = nil })
}

// refusedAtSSTables reports whether err is a *SealedError refused by the
// store's table listing itself, not by a later compaction or write.
func refusedAtSSTables(err error) bool {
	var sealed *pebblestore.SealedError
	var op *storage.OpError
	return errors.As(err, &sealed) && errors.As(err, &op) && op.Op == "sstables"
}

// TestCompactor_SealedStoreRefuses pins that the retirement's compaction
// reads nothing from a sealed store: a barrier that seals after its flush
// fails it with a *SealedError at the table listing.
func TestCompactor_SealedStoreRefuses(t *testing.T) {
	store, _, fs := openSealableStore(t)
	sealAtSSTables(t, fs, 1)
	if err := Compactor(store)(); !refusedAtSSTables(err) {
		t.Fatalf("Compactor on a store sealed after its flush = %v; want a *SealedError from the sstables listing", err)
	}
	var sealed *pebblestore.SealedError
	if _, err := store.SSTables(); !errors.As(err, &sealed) {
		t.Fatalf("SSTables on a sealed store = %v; want a *SealedError", err)
	}
}

// TestRetirer_SealedStoreRefuses pins that a retirement refuses a sealed
// store with a *SealedError: a barrier that seals after the compaction and
// the WAL rotations fails retireFiles' own table listing, through Retire and
// retireFiles alike.
func TestRetirer_SealedStoreRefuses(t *testing.T) {
	for name, run := range map[string]func(*Retirer) error{
		"Retire":      func(r *Retirer) error { return r.Retire(context.Background()) },
		"retireFiles": func(r *Retirer) error { return r.retireFiles(context.Background()) },
	} {
		t.Run(name, func(t *testing.T) {
			_, r, fs := openSealableStore(t)
			// Call 1 is the compaction's listing; call 2 is retireFiles' own,
			// after the rotations.
			sealAtSSTables(t, fs, 2)
			if err := run(r); !refusedAtSSTables(err) {
				t.Fatalf("%s on a store sealed after its rotations = %v; want a *SealedError from the sstables listing", name, err)
			}
			if !fs.sealed.Load() {
				t.Fatalf("%s never reached retireFiles' table listing", name)
			}
		})
	}
}
