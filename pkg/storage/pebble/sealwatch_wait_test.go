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

package pebble

import (
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// sealer seals a store one way: through the barrier's sealed state, or by
// closing the quiesce gate with no admitted work in flight.
type sealer struct {
	name string
	open func(t *testing.T) (*PebbleStorage, func())
}

var sealers = []sealer{
	{"barrier", func(t *testing.T) (*PebbleStorage, func()) {
		var sealed atomic.Bool
		s := sealReadsStore(t, &sealed)
		return s, func() { sealed.Store(true) }
	}},
	{"gate", func(t *testing.T) (*PebbleStorage, func()) {
		s, gate := gatedSealReadsStore(t, new(atomic.Bool))
		return s, gate.Close
	}},
}

// readRoute is one read entry point; it returns what it read (nil for
// none) and its error.
type readRoute struct {
	name string
	// batch routes wait on the batch's mutex; the others on readSem.
	batch bool
	read  func(s *PebbleStorage, b *pebbleBatch) ([]byte, error)
}

var waitingReadRoutes = []readRoute{
	{"Get", false, func(s *PebbleStorage, _ *pebbleBatch) ([]byte, error) {
		return s.Get([]byte("k/1"))
	}},
	{"List", false, func(s *PebbleStorage, _ *pebbleBatch) ([]byte, error) {
		keys, err := s.List([]byte("k/"))
		if len(keys) > 0 {
			return keys[0], err
		}
		return nil, err
	}},
	{"Exists", false, func(s *PebbleStorage, _ *pebbleBatch) ([]byte, error) {
		ok, err := s.Exists([]byte("k/1"))
		if ok {
			return []byte("exists"), err
		}
		return nil, err
	}},
	{"Exists(missing)", false, func(s *PebbleStorage, _ *pebbleBatch) ([]byte, error) {
		ok, err := s.Exists([]byte("k/missing"))
		if ok {
			return []byte("exists"), err
		}
		return nil, err
	}},
	{"Batch.Get", true, func(_ *PebbleStorage, b *pebbleBatch) ([]byte, error) {
		return b.Get([]byte("k/1"))
	}},
	{"Batch.NewIterator", true, func(_ *PebbleStorage, b *pebbleBatch) ([]byte, error) {
		it := b.NewIterator(nil)
		defer func() { _ = it.Close() }()
		if it.SeekToFirst() {
			return it.Value(), it.Error()
		}
		return nil, it.Error()
	}},
}

func newTestBatch(t *testing.T, s *PebbleStorage) *pebbleBatch {
	t.Helper()
	b, ok := s.Batch().(*pebbleBatch)
	if !ok {
		t.Fatalf("Batch() is not a *pebbleBatch")
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// A read that passes its seal check, then waits for its slot while the
// seal closes, is refused once it has the slot: it returns the
// *SealedError, as a read made after the seal does.
func TestPebbleStorage_ReadQueuedAcrossASealIsRefused(t *testing.T) {
	for _, sl := range sealers {
		for _, route := range waitingReadRoutes {
			t.Run(sl.name+"/"+route.name, func(t *testing.T) {
				s, seal := sl.open(t)
				b := newTestBatch(t, s)

				// Hold the only slot the read can take.
				var release func()
				if route.batch {
					b.mu.Lock()
					release = b.mu.Unlock
				} else {
					s.readSem = make(chan struct{}, 1)
					s.readSem <- struct{}{}
					release = func() { <-s.readSem }
				}
				waiting := make(chan struct{})
				s.readHooks = &readHooks{wait: func() { close(waiting) }}

				type result struct {
					v   []byte
					err error
				}
				out := make(chan result, 1)
				go func() {
					v, err := route.read(s, b)
					out <- result{v, err}
				}()

				// The read has passed its first check and is about to wait.
				<-waiting
				seal()
				release()

				r := <-out
				if r.v != nil {
					t.Errorf("%s queued across the seal served %q", route.name, r.v)
				}
				wantSealed(t, route.name+" queued across the seal", r.err)
			})
		}
	}
}

// straddleRoutes are the reads that run the done hook between their read
// and their last seal check.
var straddleRoutes = []readRoute{
	waitingReadRoutes[0], waitingReadRoutes[1], waitingReadRoutes[2],
	waitingReadRoutes[3], waitingReadRoutes[4],
	{"Snapshot.Get", false, nil},
	{"Snapshot.Get(missing)", false, nil},
}

// A read that the seal closes under, after it read and before it returns,
// returns the *SealedError and nothing it read.
func TestPebbleStorage_ReadStraddlingASealReturnsNothing(t *testing.T) {
	for _, sl := range sealers {
		for _, route := range straddleRoutes {
			t.Run(sl.name+"/"+route.name, func(t *testing.T) {
				s, seal := sl.open(t)
				b := newTestBatch(t, s)

				read := route.read
				if read == nil {
					// Take the snapshot before the seal; read through it.
					snap, err := s.Snapshot()
					if err != nil {
						t.Fatalf("snapshot: %v", err)
					}
					t.Cleanup(func() { _ = snap.Close() })
					key := []byte("k/1")
					if route.name == "Snapshot.Get(missing)" {
						key = []byte("k/missing")
					}
					read = func(*PebbleStorage, *pebbleBatch) ([]byte, error) {
						return snap.Get(key)
					}
				}

				var sealed bool
				s.readHooks = &readHooks{done: func() {
					sealed = true
					seal()
				}}

				v, err := read(s, b)
				if !sealed {
					t.Fatalf("%s did not reach the done hook", route.name)
				}
				if v != nil {
					t.Errorf("%s straddling the seal served %q", route.name, v)
				}
				wantSealed(t, route.name+" straddling the seal", err)
			})
		}
	}
}

// TestPebbleStorage_IteratorReadStraddlingASealReturnsNothing: an iterator
// opened before the seal whose Key or Value copy straddles the seal serves
// nothing, records the sealed error and is no longer valid.
func TestPebbleStorage_IteratorReadStraddlingASealReturnsNothing(t *testing.T) {
	routes := []struct {
		name string
		read func(storage.Iterator) []byte
	}{
		{"Iterator.Key", func(it storage.Iterator) []byte { return it.Key() }},
		{"Iterator.Value", func(it storage.Iterator) []byte { return it.Value() }},
	}
	for _, sl := range sealers {
		for _, route := range routes {
			t.Run(sl.name+"/"+route.name, func(t *testing.T) {
				s, seal := sl.open(t)
				_ = newTestBatch(t, s)

				it := s.NewIterator(nil)
				t.Cleanup(func() { _ = it.Close() })
				it.SeekToFirst()
				if !it.Valid() {
					t.Fatalf("iterator before the seal is not valid: %v", it.Error())
				}

				var sealed bool
				s.readHooks = &readHooks{done: func() {
					sealed = true
					seal()
				}}

				v := route.read(it)
				if !sealed {
					t.Fatalf("%s did not reach the done hook", route.name)
				}
				if v != nil {
					t.Errorf("%s straddling the seal served %q", route.name, v)
				}
				wantSealed(t, route.name+" straddling the seal", it.Error())
				if it.Valid() {
					t.Errorf("%s: iterator still valid after a read straddled the seal", route.name)
				}
			})
		}
	}
}

// The re-checks do not refuse a read on an unsealed store, and a value
// read with no seal is served whole.
func TestPebbleStorage_ReadRechecksServeAnUnsealedStore(t *testing.T) {
	s, _ := sealers[0].open(t)
	b := newTestBatch(t, s)
	for _, route := range waitingReadRoutes {
		v, err := route.read(s, b)
		if err != nil {
			t.Errorf("%s unsealed: %v", route.name, err)
		}
		want := "marker"
		switch route.name {
		case "List":
			want = "k/1"
		case "Exists":
			want = "exists"
		case "Exists(missing)":
			want = ""
		}
		if string(v) != want {
			t.Errorf("%s unsealed = %q, want %q", route.name, v, want)
		}
	}
}

// A List the seal closes under between two of its steps stops there: it
// returns the *SealedError and none of the keys it had read.
func TestPebbleStorage_ListCrossingASealReturnsNoKeys(t *testing.T) {
	for _, sl := range sealers {
		t.Run(sl.name, func(t *testing.T) {
			s, seal := sl.open(t)
			for _, k := range []string{"k/2", "k/3"} {
				if err := s.Set([]byte(k), []byte("v")); err != nil {
					t.Fatalf("seed %s: %v", k, err)
				}
			}
			steps := 0
			s.readHooks = &readHooks{step: func() {
				steps++
				if steps == 2 {
					seal()
				}
			}}
			keys, err := s.List([]byte("k/"))
			if steps != 2 {
				t.Fatalf("List took %d steps after the seal; want it to stop at the second", steps)
			}
			if len(keys) != 0 {
				t.Errorf("a List crossing the seal returned %q", keys)
			}
			wantSealed(t, "List crossing the seal", err)
		})
	}
}

// Work admitted before the gate closes lists through its own view while the
// public List is refused.
func TestPebbleStorage_AdmittedListServedWhilePublicListRefused(t *testing.T) {
	var gate quiesce.Gate
	s := sealReadsStore(t, new(atomic.Bool))
	s.seals.gate = &gate
	s.seals.lease = gate.Register("reads")
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	view := s.Admitted(adm)
	gate.Close()
	keys, err := view.List([]byte("k/"))
	if err != nil || len(keys) != 1 {
		t.Errorf("admitted List with the gate closed = %q, %v", keys, err)
	}
	keys, err = s.List([]byte("k/"))
	if len(keys) != 0 {
		t.Errorf("public List with the gate closed returned %q", keys)
	}
	wantSealed(t, "public List with the gate closed", err)
	adm.Done()
	if err := gate.Drain(-1); err != nil {
		t.Fatalf("Drain after Done = %v", err)
	}
	_, err = view.List([]byte("k/"))
	wantSealed(t, "admitted List after Done", err)
}
