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
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// barrierStore opens a store sealed by its barrier, with a hook that seals
// it the moment a read finishes.
func barrierStore(t *testing.T) (*PebbleStorage, *bool) {
	t.Helper()
	var sealed atomic.Bool
	s := sealReadsStore(t, &sealed)
	hit := new(bool)
	s.readHooks = &readHooks{done: func() {
		*hit = true
		sealed.Store(true)
	}}
	return s, hit
}

func rawGet(t *testing.T, s *PebbleStorage, key string) []byte {
	t.Helper()
	v, closer, err := s.db.Get([]byte(key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		t.Fatalf("raw Get(%s): %v", key, err)
	}
	defer func() { _ = closer.Close() }()
	return append([]byte(nil), v...)
}

// A compare-and-swap whose read the barrier seals under writes nothing and
// does not say how the compare came out.
func TestPebbleStorage_CompareAndSwapSealedAfterItsReadWritesNothing(t *testing.T) {
	s, hit := barrierStore(t)
	ok, err := s.CompareAndSwap(context.Background(), []byte("k/1"), []byte("marker"), []byte("next"))
	if !*hit {
		t.Fatal("CompareAndSwap did not reach the done hook")
	}
	if ok {
		t.Error("CompareAndSwap sealed after its read reported a swap")
	}
	wantSealed(t, "CompareAndSwap sealed after its read", err)
	if v := rawGet(t, s, "k/1"); string(v) != "marker" {
		t.Errorf("k/1 = %q after a refused swap; want marker", v)
	}
}

// An unbounded range delete whose bound read the barrier seals under writes
// no tombstone.
func TestPebbleStorage_UnboundedDeleteRangeSealedAfterItsReadWritesNothing(t *testing.T) {
	s, hit := barrierStore(t)
	err := s.DeleteRange([]byte("k/"), nil)
	if !*hit {
		t.Fatal("DeleteRange did not reach the done hook")
	}
	wantSealed(t, "DeleteRange sealed after its bound read", err)
	if v := rawGet(t, s, "k/1"); string(v) != "marker" {
		t.Errorf("k/1 = %q after a refused range delete; want marker", v)
	}
}

// TestPebbleStorage_EmptyUnboundedDeleteRangeSealedAfterItsReadRefuses: an
// unbounded range delete over an empty range rechecks the seal after its
// bounding read, on the store and through a batch, rather than report
// success past the seal.
func TestPebbleStorage_EmptyUnboundedDeleteRangeSealedAfterItsReadRefuses(t *testing.T) {
	s, hit := barrierStore(t)
	err := s.DeleteRange([]byte("z/"), nil)
	if !*hit {
		t.Fatal("DeleteRange did not reach the done hook")
	}
	wantSealed(t, "store DeleteRange over an empty range sealed after its bound read", err)

	b, bhit := barrierStore(t)
	batch := b.Batch()
	defer func() { _ = batch.Close() }()
	err = batch.DeleteRange([]byte("z/"), nil)
	if !*bhit {
		t.Fatal("batch DeleteRange did not reach the done hook")
	}
	wantSealed(t, "batch DeleteRange over an empty range sealed after its bound read", err)
}

// Admitted with no admission, or another store's, on an admitted view gives
// the public view: its reads are refused once the gate closes.
func TestPebbleStorage_AdmittedOfAnAdmittedViewWithoutItsAdmissionIsPublic(t *testing.T) {
	s, gate := gatedSealReadsStore(t, new(atomic.Bool))
	other, _ := gatedSealReadsStore(t, new(atomic.Bool))
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	foreign, err := other.seals.Admit()
	if err != nil {
		t.Fatalf("Admit on the other store: %v", err)
	}
	defer foreign.Done()
	view := s.Admitted(adm)
	gate.Close()
	defer gate.Reopen()
	if _, err := view.Get([]byte("k/1")); err != nil {
		t.Fatalf("the admitted view's Get in the drain: %v", err)
	}
	for name, a := range map[string]*Admission{"nil": nil, "foreign": foreign} {
		_, err := view.Admitted(a).Get([]byte("k/1"))
		wantSealed(t, "Admitted("+name+") of an admitted view in the drain", err)
	}
}

// unsealedGateFS reports an unsealed barrier with a quiesce gate.
type unsealedGateFS struct {
	vfs.FS
	gate *quiesce.Gate
}

func (f unsealedGateFS) Quiesce() *quiesce.Gate { return f.gate }
func (unsealedGateFS) BarrierSealed() bool      { return false }

// A watch attached to a gated filesystem but holding no lease on its gate
// admits nothing: the gate's drain would not wait for the work.
func TestSealWatch_AttachedWithoutALeaseAdmitsNothing(t *testing.T) {
	w := NewSealWatch(&recordingLogger{}, nil)
	w.Attach(&pebble.Options{FS: unsealedGateFS{FS: vfs.NewMem(), gate: &quiesce.Gate{}}})
	adm, err := w.Admit()
	if adm != nil {
		adm.Done()
	}
	wantSealed(t, "Admit with no lease on the gate", err)
}

// Each iterator move that lands on an entry while the barrier seals reports
// the seal, not a valid position.
func TestPebbleIterator_MoveSealedUnderItRevealsNothing(t *testing.T) {
	moves := map[string]func(storage.Iterator) bool{
		"SeekToFirst": func(it storage.Iterator) bool { return it.SeekToFirst() },
		"SeekToLast":  func(it storage.Iterator) bool { return it.SeekToLast() },
		"Seek":        func(it storage.Iterator) bool { return it.Seek([]byte("k/")) },
		"Next":        func(it storage.Iterator) bool { return it.Next() },
		"Prev":        func(it storage.Iterator) bool { return it.Prev() },
	}
	for name, move := range moves {
		t.Run(name, func(t *testing.T) {
			s, hit := barrierStore(t)
			hooks := s.readHooks
			s.readHooks = nil
			if err := s.Set([]byte("k/2"), []byte("v")); err != nil {
				t.Fatalf("Set: %v", err)
			}
			it := s.NewIterator(nil)
			defer func() { _ = it.Close() }()
			switch name {
			case "Next":
				if !it.SeekToFirst() {
					t.Fatalf("SeekToFirst: %v", it.Error())
				}
			case "Prev":
				if !it.SeekToLast() {
					t.Fatalf("SeekToLast: %v", it.Error())
				}
			}
			s.readHooks = hooks
			if move(it) {
				t.Errorf("%s sealed under it reported a valid position", name)
			}
			if !*hit {
				t.Fatalf("%s did not reach the done hook", name)
			}
			wantSealed(t, name+" sealed under it", it.Error())
		})
	}
}

// blockingLogger blocks Errorf until released.
type blockingLogger struct {
	recordingLogger
	entered, release chan struct{}
}

func (l *blockingLogger) Errorf(format string, args ...interface{}) {
	close(l.entered)
	<-l.release
	l.recordingLogger.Errorf(format, args...)
}

// A sealed episode's cause is published before the log line: a read refuses
// while a slow logger still blocks.
func TestSealWatch_CausePublishedBeforeABlockingLogger(t *testing.T) {
	l := &blockingLogger{entered: make(chan struct{}), release: make(chan struct{})}
	w := NewSealWatch(l, func(error) bool { return true })
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.observe(errors.New("sealed background error"))
	}()
	<-l.entered
	err := w.Readable()
	close(l.release)
	<-done
	var sealedErr *SealedError
	if !errors.As(err, &sealedErr) {
		t.Fatalf("Readable while the logger blocks = %v; want the episode's *SealedError", err)
	}
}
