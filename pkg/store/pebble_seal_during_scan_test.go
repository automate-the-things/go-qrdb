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

package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/importstage"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statedigest"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// sealOnReadFS is a gated filesystem whose barrier seals while a scan is in
// flight: once armed, the next read of the sstable the test names returns
// its bytes and then seals the barrier, as when a seal's bounded drain
// expires under an admitted lookup and the key leaves memory while the
// lookup still reads.
type sealOnReadFS struct {
	vfs.FS
	gate   quiesce.Gate
	sealed atomic.Bool

	mu     sync.Mutex
	tables []string // base names of the sstables, in the order created
	armed  bool
	target string // the sstable whose next read seals
	fired  bool
	// failRead makes the armed read fail after it seals, as when the key
	// leaves memory mid-read and the sstable can no longer be decrypted.
	failRead bool
}

// errSSTableRead is the read error an armed failRead read returns.
var errSSTableRead = errors.New("sstable read failed under the seal")

// sealOnReadOptions opens the store over fs with automatic compactions
// off, so the two flushed sstables stay as the test laid them out. A
// background L0 compaction otherwise merges them once the second flush
// lands: if it finishes before armLastTable, the armed "last" table is the
// compaction output, which the read never opens; if it runs during the
// test, the compaction's own read of the armed table seals the barrier
// instead of the read under test.
func sealOnReadOptions(fs *sealOnReadFS) *pebble.Options {
	return &pebble.Options{FS: fs, DisableAutomaticCompactions: true}
}

func (fs *sealOnReadFS) Quiesce() *quiesce.Gate { return &fs.gate }
func (fs *sealOnReadFS) BarrierSealed() bool    { return fs.sealed.Load() }

func (fs *sealOnReadFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	f, err := fs.FS.Create(name, category)
	if err == nil && strings.HasSuffix(name, ".sst") {
		fs.mu.Lock()
		fs.tables = append(fs.tables, filepath.Base(name))
		fs.mu.Unlock()
	}
	return f, err
}

func (fs *sealOnReadFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := fs.FS.Open(name, opts...)
	if err != nil || !strings.HasSuffix(name, ".sst") {
		return f, err
	}
	return &sealOnReadFile{File: f, fs: fs, name: filepath.Base(name)}, nil
}

// armLastTable makes the next read of the newest sstable seal the barrier.
func (fs *sealOnReadFS) armLastTable(t *testing.T) {
	t.Helper()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if len(fs.tables) < 2 {
		t.Fatalf("%d sstables created, want 2 (%v)", len(fs.tables), fs.tables)
	}
	fs.armed, fs.target, fs.fired = true, fs.tables[len(fs.tables)-1], false
}

// didFire reports whether an armed read sealed the barrier.
func (fs *sealOnReadFS) didFire() bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.fired
}

// read seals the barrier if name is the armed sstable, and reports
// whether the read must then fail.
func (fs *sealOnReadFS) read(name string) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if !fs.armed || fs.target != name {
		return false
	}
	fs.armed, fs.fired = false, true
	fs.sealed.Store(true)
	return fs.failRead
}

type sealOnReadFile struct {
	vfs.File
	fs   *sealOnReadFS
	name string
}

func (f *sealOnReadFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	if f.fs.read(f.name) {
		return 0, errSSTableRead
	}
	return n, err
}

// TestPebbleStore_PrefixAndListQueryRefusedAfterSealGateClose checks the
// List, Prefix, open-import-sessions and state-digest lookups scan through
// the lookup's admitted reader: a barrier that seals in the middle of the
// scan (the lookup admitted, its bounded drain expired) refuses the query,
// and none of what the scan read is returned (Codex round 10 finding 2,
// #1804).
//
// Each store holds its keys in two sstables, flushed one after the other,
// and the barrier seals as the scan reads the second, so the seal lands
// after the scan has begun.
func TestPebbleStore_PrefixAndListQueryRefusedAfterSealGateClose(t *testing.T) {
	plainKeys := func(i int) []byte { return []byte(fmt.Sprintf("p/%02d", i)) }
	sessionKeys := func(i int) []byte { return importstage.TenantIndexKey("t", fmt.Sprintf("s%02d", i)) }
	cases := []struct {
		name  string
		key   func(i int) []byte
		query interface{}
	}{
		{"List", plainKeys, kv.ListQuery{Prefix: "p/"}},
		{"Prefix", plainKeys, &statemachine.PrefixQuery{Prefix: []byte("p/")}},
		{"OpenSessions", sessionKeys, service.ImportStageOpenSessionsQuery{TenantID: "t"}},
		{"StateDigest", plainKeys, statedigest.Query{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fs := &sealOnReadFS{FS: vfs.NewMem()}
			s := NewPebbleStateMachine(sealOnReadOptions(fs))
			if _, err := s.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()
			for half := 0; half < 2; half++ {
				for i := half * 5; i < half*5+5; i++ {
					if err := s.db.Set(c.key(i), []byte("plaintext"), pebble.Sync); err != nil {
						t.Fatalf("Set: %v", err)
					}
				}
				if err := s.Sync(); err != nil {
					t.Fatalf("Sync: %v", err)
				}
			}

			lookupAdmittedHook = func() { fs.armLastTable(t) }
			defer func() { lookupAdmittedHook = nil }()
			got, err := s.Lookup(context.Background(), c.query)
			if !fs.didFire() {
				t.Fatalf("the scan never read the second sstable, so the barrier did not seal during it (got %v, %v)", got, err)
			}
			var sealed *pebbleStorage.SealedError
			if !errors.As(err, &sealed) {
				t.Fatalf("Lookup across the seal = %v, %v; want a *SealedError", got, err)
			}
			if !emptyQueryResult(got) {
				t.Fatalf("Lookup across the seal returned %v with its refusal", got)
			}
		})
	}
}

// TestPebbleStore_IndexReadsRefusedWhenSealedDuringRead checks a direct
// Get, Scan and GetAll on a store-created index re-check the seal while
// they iterate: a barrier that seals during an sstable read the call makes
// refuses the call with a *SealedError and none of the keys it read
// (#1821). The index holds its entries in two sstables, and the barrier
// seals as the call reads the second. In the failed-read cases that read
// then fails too, and the call still reports the seal, not the read error.
func TestPebbleStore_IndexReadsRefusedWhenSealedDuringRead(t *testing.T) {
	cases := []struct {
		name string
		call func(index.Index) (int, error)
	}{
		{"Get", func(idx index.Index) (int, error) {
			keys, err := idx.Get([]byte("red"))
			return len(keys), err
		}},
		{"Scan", func(idx index.Index) (int, error) {
			m, err := idx.Scan(nil, nil)
			return len(m), err
		}},
		{"GetAll", func(idx index.Index) (int, error) {
			keys, err := idx.GetAll()
			return len(keys), err
		}},
	}
	for _, failRead := range []bool{false, true} {
		for _, c := range cases {
			name := c.name
			if failRead {
				name += "/failed-read"
			}
			t.Run(name, func(t *testing.T) {
				fs := &sealOnReadFS{FS: vfs.NewMem(), failRead: failRead}
				s := NewPebbleStateMachine(sealOnReadOptions(fs))
				if _, err := s.Open(context.Background(), "sm", nil); err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer func() { _ = s.Close(context.Background()) }()
				create, err := protocol.EncodeIndexCreateOpts("by_team", "team", protocol.IndexCreateOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: create}}, make([]sm.Result, 1)); err != nil {
					t.Fatalf("Update index create: %v", err)
				}
				idx := s.indexes["by_team"]
				for half := 0; half < 2; half++ {
					for i := half * 5; i < half*5+5; i++ {
						if err := idx.Put([]byte(fmt.Sprintf("member/%02d", i)), []byte("red")); err != nil {
							t.Fatalf("index Put: %v", err)
						}
					}
					if err := s.Sync(); err != nil {
						t.Fatalf("Sync: %v", err)
					}
				}

				fs.armLastTable(t)
				got, err := c.call(idx)
				if !fs.didFire() {
					t.Fatalf("the read never reached the second sstable, so the barrier did not seal during it (got %d, %v)", got, err)
				}
				var sealed *pebbleStorage.SealedError
				if !errors.As(err, &sealed) {
					t.Fatalf("index %s across the seal = %d keys, %v; want a *SealedError", c.name, got, err)
				}
				if got != 0 {
					t.Fatalf("index %s across the seal returned %d keys with its refusal", c.name, got)
				}
			})
		}
	}
}

// emptyQueryResult reports whether a refused query's result carries nothing
// the scan read.
func emptyQueryResult(got interface{}) bool {
	switch v := got.(type) {
	case nil:
		return true
	case []string:
		return len(v) == 0
	case map[string][]byte:
		return len(v) == 0
	case int:
		return v == 0
	case statedigest.Digest:
		return v == statedigest.Digest{}
	default:
		return false
	}
}
