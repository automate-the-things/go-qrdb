package pebble

import (
	"sync/atomic"
	"testing"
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
