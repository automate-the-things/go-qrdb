package pebble

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// iterSource opens an iterator on s, before any seal, by one of the
// store's iterator routes.
type iterSource struct {
	name string
	open func(t *testing.T, s *PebbleStorage) storage.Iterator
}

var iterSources = []iterSource{
	{"store", func(t *testing.T, s *PebbleStorage) storage.Iterator {
		return s.NewIterator(nil)
	}},
	{"snapshot", func(t *testing.T, s *PebbleStorage) storage.Iterator {
		snap, err := s.Snapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		t.Cleanup(func() { _ = snap.Close() })
		return snap.NewIterator(nil)
	}},
	{"batch", func(t *testing.T, s *PebbleStorage) storage.Iterator {
		return newTestBatch(t, s).NewIterator(nil)
	}},
}

// iterRead is one iterator read: position places the iterator before the
// read (nil leaves it unpositioned), and read performs the read, returning
// whether it moved to an entry and the bytes it served.
type iterRead struct {
	name     string
	position func(storage.Iterator) bool
	read     func(storage.Iterator) (bool, []byte)
}

func move(f func(storage.Iterator) bool) func(storage.Iterator) (bool, []byte) {
	return func(it storage.Iterator) (bool, []byte) { return f(it), nil }
}

var iterReads = []iterRead{
	{"SeekToFirst", nil, move(storage.Iterator.SeekToFirst)},
	{"SeekToLast", nil, move(storage.Iterator.SeekToLast)},
	{"Seek(present)", nil, move(func(it storage.Iterator) bool { return it.Seek([]byte("k/2")) })},
	{"Seek(absent)", nil, move(func(it storage.Iterator) bool { return it.Seek([]byte("z/")) })},
	{"Next", storage.Iterator.SeekToFirst, move(storage.Iterator.Next)},
	{"Next(past end)", storage.Iterator.SeekToLast, move(storage.Iterator.Next)},
	{"Prev", storage.Iterator.SeekToLast, move(storage.Iterator.Prev)},
	{"Prev(past start)", storage.Iterator.SeekToFirst, move(storage.Iterator.Prev)},
	{"Key", storage.Iterator.SeekToFirst, func(it storage.Iterator) (bool, []byte) {
		k := it.Key()
		return k != nil, k
	}},
	{"Value", storage.Iterator.SeekToFirst, func(it storage.Iterator) (bool, []byte) {
		v := it.Value()
		return v != nil, v
	}},
}

// sealIterStore opens a store holding k/1 and k/2 whose done read hook
// runs onDone once armed is set.
func sealIterStore(t *testing.T, sl sealer, armed *bool, onDone func(seal func())) *PebbleStorage {
	t.Helper()
	s, seal := sl.open(t)
	if err := s.db.Set([]byte("k/2"), []byte("marker"), pebble.NoSync); err != nil {
		t.Fatalf("seed: %v", err)
	}
	s.readHooks = &readHooks{done: func() {
		if *armed {
			*armed = false
			onDone(seal)
		}
	}}
	return s
}

// A seal that closes while an iterator moves or copies a key or value
// leaves the move's result unserved: the move reports false whether or
// not it found an entry, Key and Value return nil, and Error returns the
// barrier's *SealedError, for every iterator route and both seal causes.
func TestPebbleIterator_SealDuringReadServesNothing(t *testing.T) {
	for _, sl := range sealers {
		for _, src := range iterSources {
			for _, rd := range iterReads {
				t.Run(sl.name+"/"+src.name+"/"+rd.name, func(t *testing.T) {
					var armed, reached bool
					s := sealIterStore(t, sl, &armed, func(seal func()) {
						reached = true
						seal()
					})
					it := src.open(t, s)
					t.Cleanup(func() { _ = it.Close() })
					if rd.position != nil && !rd.position(it) {
						t.Fatalf("position before %s: %v", rd.name, it.Error())
					}

					armed = true
					ok, got := rd.read(it)
					if !reached {
						t.Fatalf("%s did not reach the done hook", rd.name)
					}
					if ok || got != nil {
						t.Errorf("%s across the seal served ok=%v %q", rd.name, ok, got)
					}
					if it.Valid() || it.Key() != nil || it.Value() != nil {
						t.Errorf("%s: the iterator stayed usable after the seal", rd.name)
					}
					wantSealed(t, rd.name+" Error", it.Error())
				})
			}
		}
	}
}

// The post-read checks serve an unsealed store unchanged.
func TestPebbleIterator_ReadRechecksServeAnUnsealedStore(t *testing.T) {
	want := map[string]bool{
		"Seek(absent)": false, "Next(past end)": false, "Prev(past start)": false,
	}
	for _, src := range iterSources {
		for _, rd := range iterReads {
			t.Run(src.name+"/"+rd.name, func(t *testing.T) {
				var armed, reached bool
				s := sealIterStore(t, sealers[0], &armed, func(func()) { reached = true })
				it := src.open(t, s)
				t.Cleanup(func() { _ = it.Close() })
				if rd.position != nil && !rd.position(it) {
					t.Fatalf("position before %s: %v", rd.name, it.Error())
				}

				armed = true
				ok, _ := rd.read(it)
				wantOK, listed := want[rd.name]
				if !listed {
					wantOK = true
				}
				if !reached {
					t.Fatalf("%s did not reach the done hook", rd.name)
				}
				if ok != wantOK {
					t.Errorf("%s = %v, want %v", rd.name, ok, wantOK)
				}
				if err := it.Error(); err != nil {
					t.Errorf("%s Error = %v", rd.name, err)
				}
			})
		}
	}
}
