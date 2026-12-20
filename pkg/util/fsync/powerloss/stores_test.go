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

//go:build linux

package powerloss_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// storeWrites is how many acknowledged writes each store run makes.
const storeWrites = 12

// workload runs one store workload under r and returns how many writes it
// made and how many of them were acknowledged before the cut.
type workload func(t *testing.T, r *powerloss.Recorder, root string) (written, acked int)

// cutAtEveryBoundary runs w once to count its sync boundaries, then once per
// boundary n with the power cut right after n, and checks each restored
// image with check.
func cutAtEveryBoundary(t *testing.T, w workload, check func(t *testing.T, root string, written, acked int)) {
	t.Helper()
	root, image := dirs(t)
	r := powerloss.New(t, root, image)
	written, acked := w(t, r, root)
	total := r.Syncs()
	if total == 0 || acked != storeWrites || written != storeWrites {
		t.Fatalf("count run: %d boundaries, %d/%d writes acked; want boundaries and every write acked", total, acked, written)
	}
	powerloss.Restore(t, root, image)
	check(t, root, written, acked)

	for n := 1; n <= total; n++ {
		t.Run(fmt.Sprintf("cut-%d", n), func(t *testing.T) {
			root, image := dirs(t)
			r := powerloss.New(t, root, image)
			r.CutAfter(n, func() {})
			written, acked := w(t, r, root)
			if !r.Cut() {
				t.Fatalf("no cut at boundary %d of %d", n, total)
			}
			powerloss.Restore(t, root, image)
			check(t, root, written, acked)
		})
	}
}

func pebbleKey(i int) []byte   { return fmt.Appendf(nil, "key-%03d", i) }
func pebbleValue(i int) []byte { return fmt.Appendf(nil, "value-%03d", i) }

// TestPebbleSurvivesACutAtEverySyncBoundary opens a real pebble store with no
// FS of its own, so it runs on the default-VFS seam New installs, and cuts
// the power at every sync it makes.
func TestPebbleSurvivesACutAtEverySyncBoundary(t *testing.T) {
	open := func(t *testing.T, root string) *pebblestore.PebbleStorage {
		t.Helper()
		cfg := pebblestore.TestConfig(root)
		cfg.SyncWrites = true
		s, err := pebblestore.New(cfg)
		if err != nil {
			t.Fatalf("open pebble: %v", err)
		}
		return s
	}
	w := func(t *testing.T, r *powerloss.Recorder, root string) (written, acked int) {
		s := open(t, root)
		for i := range storeWrites {
			if err := s.Set(pebbleKey(i), pebbleValue(i)); err != nil {
				t.Fatalf("set %d: %v", i, err)
			}
			written++
			if !r.Cut() {
				acked++
			}
		}
		if err := s.Close(); err != nil {
			t.Fatalf("close pebble: %v", err)
		}
		return written, acked
	}
	check := func(t *testing.T, root string, written, acked int) {
		t.Helper()
		s := open(t, root)
		defer func() {
			if err := s.Close(); err != nil {
				t.Errorf("close reopened pebble: %v", err)
			}
		}()
		for i := range storeWrites + 1 {
			v, err := s.Get(pebbleKey(i))
			switch {
			case err != nil:
				t.Fatalf("get %d: %v", i, err)
			case i < acked && !bytes.Equal(v, pebbleValue(i)):
				t.Errorf("acknowledged key %d = %q after the cut, want %q", i, v, pebbleValue(i))
			case i >= written && v != nil:
				t.Errorf("key %d was never written but reads %q", i, v)
			case v != nil && !bytes.Equal(v, pebbleValue(i)):
				t.Errorf("key %d = %q, want %q or absent", i, v, pebbleValue(i))
			}
		}
	}
	cutAtEveryBoundary(t, w, check)
}

// openFileStore opens the file store at root. file.New takes
// filesys.Default, which powerloss.New replaced with the recorder's file
// system, so every file and directory sync the store makes is a boundary.
func openFileStore(t *testing.T, root string) *filestore.Engine {
	t.Helper()
	e, err := filestore.New(root)
	if err != nil {
		t.Fatalf("open file store: %v", err)
	}
	return e
}

// TestFileStoreSurvivesACutAtEverySyncBoundary is the Pebble test above on
// the file store: every acknowledged Set survives a cut at every boundary,
// and a key never written never appears.
func TestFileStoreSurvivesACutAtEverySyncBoundary(t *testing.T) {
	w := func(t *testing.T, r *powerloss.Recorder, root string) (written, acked int) {
		e := openFileStore(t, root)
		for i := range storeWrites {
			if err := e.Set(pebbleKey(i), pebbleValue(i)); err != nil {
				t.Fatalf("set %d: %v", i, err)
			}
			written++
			if !r.Cut() {
				acked++
			}
		}
		if err := e.Close(); err != nil {
			t.Fatalf("close file store: %v", err)
		}
		return written, acked
	}
	check := func(t *testing.T, root string, written, acked int) {
		t.Helper()
		e := openFileStore(t, root)
		defer func() {
			if err := e.Close(); err != nil {
				t.Errorf("close reopened file store: %v", err)
			}
		}()
		for i := range storeWrites + 1 {
			v, err := e.Get(pebbleKey(i))
			switch {
			case err != nil:
				t.Fatalf("get %d: %v", i, err)
			case i < acked && !bytes.Equal(v, pebbleValue(i)):
				t.Errorf("acknowledged key %d = %q after the cut, want %q", i, v, pebbleValue(i))
			case i >= written && v != nil:
				t.Errorf("key %d was never written but reads %q", i, v)
			case v != nil && !bytes.Equal(v, pebbleValue(i)):
				t.Errorf("key %d = %q, want %q or absent", i, v, pebbleValue(i))
			}
		}
	}
	cutAtEveryBoundary(t, w, check)
}

// TestFileStore_SyncedSetSurvivesUnsyncedSetIsDropped cuts the power at the
// first sync of the second Set: its record file is written and even synced,
// but not yet renamed into place and its directory not synced. The first,
// acknowledged Set survives; the second is dropped.
func TestFileStore_SyncedSetSurvivesUnsyncedSetIsDropped(t *testing.T) {
	root, image := dirs(t)
	r := powerloss.New(t, root, image)
	e := openFileStore(t, root)
	if err := e.Set([]byte("synced"), []byte("v1")); err != nil {
		t.Fatalf("set synced: %v", err)
	}
	r.CutAfter(r.Syncs()+1, func() {})
	if err := e.Set([]byte("unsynced"), []byte("v2")); err != nil {
		t.Fatalf("set unsynced: %v", err)
	}
	if !r.Cut() {
		t.Fatal("the second Set crossed no boundary")
	}
	if err := e.Close(); err != nil {
		t.Fatalf("close file store: %v", err)
	}

	powerloss.Restore(t, root, image)
	e = openFileStore(t, root)
	defer func() {
		if err := e.Close(); err != nil {
			t.Errorf("close reopened file store: %v", err)
		}
	}()
	if v, err := e.Get([]byte("synced")); err != nil || string(v) != "v1" {
		t.Fatalf("synced = %q, %v after the cut; want v1", v, err)
	}
	if v, err := e.Get([]byte("unsynced")); err != nil || v != nil {
		t.Fatalf("unsynced = %q, %v after the cut; want absent", v, err)
	}
}

const walShard, walReplica = 1, 1

func walCmd(i uint64) []byte { return fmt.Appendf(nil, "cmd-%03d", i) }

// TestWALDBSurvivesACutAtEverySyncBoundary runs go-quicraft's WAL on its
// production file system through Recorder.WALFS and cuts the power at every
// sync it makes.
func TestWALDBSurvivesACutAtEverySyncBoundary(t *testing.T) {
	w := func(t *testing.T, r *powerloss.Recorder, root string) (written, acked int) {
		db, err := waldb.Open(root, waldb.WithFS(r.WALFS()))
		if err != nil {
			t.Fatalf("open waldb: %v", err)
		}
		for i := uint64(1); i <= storeWrites; i++ {
			err := db.SaveState([]logdb.Update{{
				ShardID:   walShard,
				ReplicaID: walReplica,
				State:     logdb.State{Term: 1, Commit: i},
				Entries:   []logdb.Entry{{Index: i, Term: 1, Cmd: walCmd(i)}},
			}})
			if err != nil {
				t.Fatalf("save entry %d: %v", i, err)
			}
			written++
			if !r.Cut() {
				acked++
			}
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close waldb: %v", err)
		}
		return written, acked
	}
	check := func(t *testing.T, root string, written, acked int) {
		t.Helper()
		db, err := waldb.Open(root)
		if err != nil {
			t.Fatalf("reopen waldb: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("close reopened waldb: %v", err)
			}
		}()
		got, err := db.GetEntries(walShard, walReplica, 1, storeWrites+2, math.MaxUint64)
		if err != nil {
			t.Fatalf("get entries: %v", err)
		}
		if len(got) < acked || len(got) > written {
			t.Fatalf("%d entries after the cut, want between the %d acknowledged and the %d written", len(got), acked, written)
		}
		for k, e := range got {
			i := uint64(k) + 1
			if e.Index != i || e.Term != 1 || !bytes.Equal(e.Cmd, walCmd(i)) {
				t.Errorf("entry %d = {Index %d, Term %d, Cmd %q}, want {%d, 1, %q}", k, e.Index, e.Term, e.Cmd, i, walCmd(i))
			}
		}
	}
	cutAtEveryBoundary(t, w, check)
}

// newSystemBarrier returns an initialized system barrier, as qrdbd and the
// SDK node unseal before they open the raft WAL. It lives in memory, so the
// reopen after a cut reads the WAL through the same one.
func newSystemBarrier(t *testing.T) *seal.EpochBarrier {
	t.Helper()
	b, err := seal.NewEpochBarrier(seal.DefaultEpochBarrierConfig(1))
	if err != nil {
		t.Fatalf("new epoch barrier: %v", err)
	}
	if err := b.Initialize(context.Background(), seal.NewNoneStrategy(), seal.Credentials{}); err != nil {
		t.Fatalf("initialize epoch barrier: %v", err)
	}
	return b
}

// TestRaftWALSurvivesACutAtEverySyncBoundary opens the raft WAL the way the
// node does, through database.NewRaftWAL with a system barrier, so the
// shared WAL under the multiplex is the one go-qrdb opens itself. Its syncs
// reach the recorder only through the WAL file-system seam powerloss.New
// installs (database.SetDefaultWALFSForTest); without it the recorder never
// sees the WAL and a power loss takes every acknowledged entry with it.
func TestRaftWALSurvivesACutAtEverySyncBoundary(t *testing.T) {
	barrier := newSystemBarrier(t)
	open := func(t *testing.T, root string) *database.RaftWAL {
		t.Helper()
		rw, err := database.NewRaftWAL(database.RaftWALConfig{Dir: filepath.Join(root, "wal"), SystemBarrier: barrier})
		if err != nil {
			t.Fatalf("NewRaftWAL: %v", err)
		}
		if rw.Multiplex == nil {
			t.Fatal("NewRaftWAL with a system barrier returned no multiplex LogDB")
		}
		return rw
	}
	w := func(t *testing.T, r *powerloss.Recorder, root string) (written, acked int) {
		rw := open(t, root)
		for i := uint64(1); i <= storeWrites; i++ {
			err := rw.Multiplex.SaveState([]logdb.Update{{
				ShardID:   walShard,
				ReplicaID: walReplica,
				State:     logdb.State{Term: 1, Commit: i},
				Entries:   []logdb.Entry{{Index: i, Term: 1, Cmd: walCmd(i)}},
			}})
			if err != nil {
				t.Fatalf("save entry %d: %v", i, err)
			}
			written++
			if !r.Cut() {
				acked++
			}
		}
		if err := rw.Close(); err != nil {
			t.Fatalf("close raft WAL: %v", err)
		}
		return written, acked
	}
	check := func(t *testing.T, root string, written, acked int) {
		t.Helper()
		rw := open(t, root)
		defer func() {
			if err := rw.Close(); err != nil {
				t.Errorf("close reopened raft WAL: %v", err)
			}
		}()
		got, _, err := rw.Multiplex.IterateEntries(nil, 0, walShard, walReplica, 1, storeWrites+1, math.MaxUint64)
		if err != nil && acked > 0 {
			t.Fatalf("iterate entries: %v", err)
		}
		if len(got) < acked || len(got) > written {
			t.Fatalf("%d entries after the cut, want between the %d acknowledged and the %d written", len(got), acked, written)
		}
		for k, e := range got {
			i := uint64(k) + 1
			if e.Index != i || e.Term != 1 || !bytes.Equal(e.Cmd, walCmd(i)) {
				t.Errorf("entry %d = {Index %d, Term %d, Cmd %q}, want {%d, 1, %q}", k, e.Index, e.Term, e.Cmd, i, walCmd(i))
			}
		}
	}
	cutAtEveryBoundary(t, w, check)
}
