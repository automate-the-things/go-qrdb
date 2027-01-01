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

package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// watermarkFaultStorage fails every read: Get, and the iterator.
type watermarkFaultStorage struct{ storage.Storage }

func (watermarkFaultStorage) Get([]byte) ([]byte, error) { return nil, errReadFault }

func (s watermarkFaultStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return watermarkFaultIterator{s.Storage.NewIterator(opts)}
}

type watermarkFaultIterator struct{ storage.Iterator }

func (watermarkFaultIterator) Valid() bool  { return false }
func (watermarkFaultIterator) Error() error { return errReadFault }

// watermarkFaultBatch fails the operations its fields name.
type watermarkFaultBatch struct {
	storage.Batch
	getErr, setErr error
}

func (b watermarkFaultBatch) Get(key []byte) ([]byte, error) {
	if b.getErr != nil {
		return nil, b.getErr
	}
	return b.Batch.Get(key)
}

func (b watermarkFaultBatch) Set(key, value []byte) error {
	if b.setErr != nil {
		return b.setErr
	}
	return b.Batch.Set(key, value)
}

func newWatermarkStorage(t *testing.T) storage.Storage {
	t.Helper()
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func newWatermarkBatch(t *testing.T, st storage.Storage) storage.Batch {
	t.Helper()
	b := st.Batch()
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func mustSet(t *testing.T, st storage.Storage, key, value []byte) {
	t.Helper()
	if err := st.Set(key, value); err != nil {
		t.Fatal(err)
	}
}

// heldRevision returns the revision r holds under key.
func heldRevision(t *testing.T, r storage.Reader, key []byte) int64 {
	t.Helper()
	v, err := r.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	rev, err := DecodeRevision(v)
	if err != nil {
		t.Fatalf("revision under %q: %v", key, err)
	}
	return rev
}

// wantEncodingFault asserts err is a *StoreError wrapping an *EncodingError.
func wantEncodingFault(t *testing.T, what string, err error) {
	t.Helper()
	var se *StoreError
	var ee *EncodingError
	if !errors.As(err, &se) || !errors.As(err, &ee) {
		t.Fatalf("%s: err = %v, want *StoreError wrapping *EncodingError", what, err)
	}
}

// wantReadFault asserts err is a *StoreError wrapping errReadFault.
func wantReadFault(t *testing.T, what string, err error) {
	t.Helper()
	var se *StoreError
	if !errors.As(err, &se) || !errors.Is(err, errReadFault) {
		t.Fatalf("%s: err = %v, want *StoreError wrapping the read fault", what, err)
	}
}

func TestStoredRevision(t *testing.T) {
	for name, tc := range map[string]struct {
		key, value []byte
		rev        int64
		carries    bool
	}{
		"data key":      {key: EncodeDataKey([]byte("ns/a"), 7), rev: 7, carries: true},
		"rev index key": {key: EncodeRevIndexKey(9, []byte("ns/a")), rev: 9, carries: true},
		"revision key":  {key: RevisionKey(), value: EncodeRevision(11), rev: 11, carries: true},
		"floor key":     {key: CompactionFloorKey([]byte("ns/")), value: EncodeRevision(3), rev: 3, carries: true},
		"node floor":    {key: NodeCompactionFloorKey(), value: EncodeRevision(5), rev: 5, carries: true},
		"meta key":      {key: EncodeMetaKey([]byte("ns/a")), value: EncodeRevision(5)},
		"raw key":       {key: []byte("ts:ns/cpu"), value: EncodeRevision(5)},
		"empty key":     {},
	} {
		t.Run(name, func(t *testing.T) {
			rev, carries, err := StoredRevision(tc.key, tc.value)
			if err != nil || carries != tc.carries || rev != tc.rev {
				t.Fatalf("StoredRevision = %d, %v, %v; want %d, %v", rev, carries, err, tc.rev, tc.carries)
			}
		})
	}
	for name, tc := range map[string]struct{ key, value []byte }{
		"short data key":      {key: []byte{prefixData, 0}},
		"short rev index key": {key: []byte{prefixRevIndex, 0}},
		"negative data key":   {key: EncodeDataKey([]byte("ns/a"), -1)},
		"bad revision":        {key: RevisionKey(), value: []byte("x")},
		"negative revision":   {key: RevisionKey(), value: EncodeRevision(-1)},
		"bad floor":           {key: CompactionFloorKey([]byte("ns/")), value: []byte("x")},
		"bad node floor":      {key: NodeCompactionFloorKey(), value: []byte("x")},
	} {
		t.Run(name, func(t *testing.T) {
			_, carries, err := StoredRevision(tc.key, tc.value)
			if carries {
				t.Fatal("an unreadable revision was reported as carried")
			}
			wantEncodingFault(t, name, err)
		})
	}
}

func TestStageRevisionWatermark_KeepsTheHigherRevision(t *testing.T) {
	st := newWatermarkStorage(t)
	for _, tc := range []struct{ highest, want int64 }{{5, 5}, {3, 5}, {8, 8}} {
		b := newWatermarkBatch(t, st)
		if err := StageRevisionWatermark(st, b, tc.highest); err != nil {
			t.Fatalf("StageRevisionWatermark(%d): %v", tc.highest, err)
		}
		if err := b.Commit(); err != nil {
			t.Fatal(err)
		}
		if got := heldRevision(t, st, RevisionKey()); got != tc.want {
			t.Fatalf("revision after watermark %d = %d, want %d", tc.highest, got, tc.want)
		}
	}

	// The counter the batch itself carries counts as well, and so does the
	// persisted one when the batch clears it first.
	b := newWatermarkBatch(t, st)
	if err := b.Set(RevisionKey(), EncodeRevision(20)); err != nil {
		t.Fatal(err)
	}
	if err := StageRevisionWatermark(st, b, 9); err != nil {
		t.Fatal(err)
	}
	if got := heldRevision(t, b, RevisionKey()); got != 20 {
		t.Fatalf("watermark lowered the batch's own counter to %d, want 20", got)
	}
	b = newWatermarkBatch(t, st)
	if err := b.Delete(RevisionKey()); err != nil {
		t.Fatal(err)
	}
	if err := StageRevisionWatermark(st, b, 2); err != nil {
		t.Fatal(err)
	}
	if got := heldRevision(t, b, RevisionKey()); got != 8 {
		t.Fatalf("watermark after a cleared counter = %d, want the persisted 8", got)
	}
}

func TestStageRevisionWatermark_Refusals(t *testing.T) {
	st := newWatermarkStorage(t)
	b := newWatermarkBatch(t, st)
	wantEncodingFault(t, "negative watermark", StageRevisionWatermark(st, b, -1))
	wantReadFault(t, "store read", StageRevisionWatermark(watermarkFaultStorage{st}, b, 9))
	wantReadFault(t, "batch read", StageRevisionWatermark(st, watermarkFaultBatch{Batch: b, getErr: errReadFault}, 9))
	wantReadFault(t, "batch write", StageRevisionWatermark(st, watermarkFaultBatch{Batch: b, setErr: errReadFault}, 9))
	for name, held := range map[string][]byte{"short": []byte("x"), "negative": EncodeRevision(-4)} {
		mustSet(t, st, RevisionKey(), held)
		wantEncodingFault(t, name+" persisted counter", StageRevisionWatermark(st, newWatermarkBatch(t, st), 9))
	}
}

func TestReloadRevision_TakesUpThePersistedRevision(t *testing.T) {
	st := newWatermarkStorage(t)
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadRevision(); err != nil || s.CurrentRevision() != 0 {
		t.Fatalf("ReloadRevision with no revision: %d, %v", s.CurrentRevision(), err)
	}
	mustSet(t, st, RevisionKey(), EncodeRevision(42))
	if err := s.ReloadRevision(); err != nil {
		t.Fatalf("ReloadRevision: %v", err)
	}
	if cur, com := s.CurrentRevision(), s.CommittedRevision(); cur != 42 || com != 42 {
		t.Fatalf("current, committed = %d, %d; want 42, 42", cur, com)
	}
	mustSet(t, st, RevisionKey(), EncodeRevision(10))
	if err := s.ReloadRevision(); err != nil {
		t.Fatal(err)
	}
	if cur, com := s.CurrentRevision(), s.CommittedRevision(); cur != 42 || com != 42 {
		t.Fatalf("a lower persisted revision moved the store back to %d, %d", cur, com)
	}
	for name, held := range map[string][]byte{"short": []byte("x"), "negative": EncodeRevision(-4)} {
		mustSet(t, st, RevisionKey(), held)
		wantEncodingFault(t, name+" counter", s.ReloadRevision())
	}
	s.storage = watermarkFaultStorage{st}
	wantReadFault(t, "store read", s.ReloadRevision())
}

// collectFloors returns what SelectionFloors emits, by prefix and in order.
func collectFloors(t *testing.T, r storage.Reader, prefixes ...string) (floors map[string]int64, order []string) {
	t.Helper()
	sel := make([][]byte, 0, len(prefixes))
	for _, p := range prefixes {
		sel = append(sel, []byte(p))
	}
	floors = map[string]int64{}
	err := SelectionFloors(r, sel, func(key, value []byte) {
		p, err := DecodeCompactionFloorKey(key)
		if err != nil {
			t.Fatalf("emitted key %q: %v", key, err)
		}
		rev, err := DecodeRevision(value)
		if err != nil {
			t.Fatal(err)
		}
		floors[string(p)] = rev
		order = append(order, string(p))
	})
	if err != nil {
		t.Fatalf("SelectionFloors: %v", err)
	}
	return floors, order
}

func TestSelectionFloors_EmitsTheFloorsOverTheSelection(t *testing.T) {
	st := newWatermarkStorage(t)
	for p, rev := range map[string]int64{"t/db1/": 5, "t/db1/sub/": 9, "t/db2/": 7, "t/": 3} {
		mustSet(t, st, CompactionFloorKey([]byte(p)), EncodeRevision(rev))
	}
	mustSet(t, st, NodeCompactionFloorKey(), EncodeRevision(50))

	floors, order := collectFloors(t, st, "t/db1/")
	if !slices.Equal(order, []string{"t/db1/", "t/db1/sub/"}) || floors["t/db1/"] != 5 || floors["t/db1/sub/"] != 9 {
		t.Fatalf("floors = %v in order %v; want t/db1/ at 5, t/db1/sub/ at 9", floors, order)
	}
	// A database never compacted itself takes the floor of the shorter
	// prefix that covers it; another tenant's takes none.
	if floors, order = collectFloors(t, st, "t/db3/"); !slices.Equal(order, []string{"t/db3/"}) || floors["t/db3/"] != 3 {
		t.Fatalf("floors over t/db3/ = %v, want t/db3/ at 3", floors)
	}
	if floors, _ = collectFloors(t, st, "u/db1/"); len(floors) != 0 {
		t.Fatalf("floors over u/db1/ = %v, want none", floors)
	}
	// The highest covering floor wins over the prefix's own lower one.
	mustSet(t, st, CompactionFloorKey(nil), EncodeRevision(6))
	if floors, _ = collectFloors(t, st, "t/db1/"); floors["t/db1/"] != 6 {
		t.Fatalf("floors = %v, want t/db1/ raised to the store floor 6", floors)
	}

	noEmit := func(key, _ []byte) { t.Errorf("emitted %q beside an error", key) }
	sel := [][]byte{[]byte("t/db1/")}
	wantReadFault(t, "iterator", SelectionFloors(watermarkFaultStorage{st}, sel, noEmit))
	for name, held := range map[string][]byte{"short": []byte("x"), "negative": EncodeRevision(-4)} {
		mustSet(t, st, CompactionFloorKey([]byte("z/")), held)
		wantEncodingFault(t, name+" floor", SelectionFloors(st, sel, noEmit))
	}
}

func TestStageCompactionFloor_KeepsTheHigherFloor(t *testing.T) {
	for name, key := range map[string][]byte{
		"prefix floor": CompactionFloorKey([]byte("t/db1/")),
		"store floor":  CompactionFloorKey(nil),
		"node floor":   NodeCompactionFloorKey(),
	} {
		t.Run(name, func(t *testing.T) {
			st := newWatermarkStorage(t)
			stage := func(b storage.Batch, rev int64) {
				t.Helper()
				if handled, err := StageCompactionFloor(st, b, key, EncodeRevision(rev)); !handled || err != nil {
					t.Fatalf("StageCompactionFloor(%d) = %v, %v", rev, handled, err)
				}
			}
			for _, tc := range []struct{ rev, want int64 }{{6, 6}, {2, 6}, {8, 8}} {
				b := newWatermarkBatch(t, st)
				stage(b, tc.rev)
				if err := b.Commit(); err != nil {
					t.Fatal(err)
				}
				if got := heldRevision(t, st, key); got != tc.want {
					t.Fatalf("floor after staging %d = %d, want %d", tc.rev, got, tc.want)
				}
			}
			// Two floors for one key in one batch: the higher stays.
			b := newWatermarkBatch(t, st)
			stage(b, 12)
			stage(b, 10)
			if got := heldRevision(t, b, key); got != 12 {
				t.Fatalf("a lower floor staged second replaced the higher: %d, want 12", got)
			}

			handled, err := StageCompactionFloor(st, b, key, []byte("x"))
			if !handled {
				t.Fatal("a floor record with an unreadable value was handed back")
			}
			wantEncodingFault(t, "corrupt floor value", err)
			_, err = StageCompactionFloor(watermarkFaultStorage{st}, b, key, EncodeRevision(9))
			wantReadFault(t, "store read", err)
			mustSet(t, st, key, []byte("x"))
			_, err = StageCompactionFloor(st, newWatermarkBatch(t, st), key, EncodeRevision(9))
			wantEncodingFault(t, "corrupt persisted floor", err)
		})
	}

	st := newWatermarkStorage(t)
	for _, key := range [][]byte{EncodeDataKey([]byte("t/db1/a"), 1), RevisionKey(), []byte("raw"), nil} {
		b := newWatermarkBatch(t, st)
		handled, err := StageCompactionFloor(st, b, key, EncodeRevision(1))
		if handled || err != nil {
			t.Fatalf("key %q handled as a floor: %v, %v", key, handled, err)
		}
		if v, err := b.Get(key); len(key) > 0 && (err != nil || v != nil) {
			t.Fatalf("key %q written: %x, %v", key, v, err)
		}
	}
}

func TestReloadFloors_TakesUpThePersistedFloors(t *testing.T) {
	st := newWatermarkStorage(t)
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadFloors(); err != nil {
		t.Fatalf("ReloadFloors with no floors: %v", err)
	}
	db1, db2 := []byte("t/db1/"), []byte("t/db2/")
	s.publishFloor(db2, 20) // published, not yet in storage
	mustSet(t, st, CompactionFloorKey(db1), EncodeRevision(12))
	mustSet(t, st, NodeCompactionFloorKey(), EncodeRevision(4))
	check := func(when string) {
		t.Helper()
		if a, b, n := s.CompactionFloor(db1), s.CompactionFloor(db2), s.NodeCompactionFloor(); a != 12 || b != 20 || n != 4 {
			t.Fatalf("%s: floors db1, db2, node = %d, %d, %d; want 12, 20, 4", when, a, b, n)
		}
	}
	if err := s.ReloadFloors(); err != nil {
		t.Fatalf("ReloadFloors: %v", err)
	}
	check("after the reload")
	mustSet(t, st, CompactionFloorKey(db1), EncodeRevision(3))
	mustSet(t, st, NodeCompactionFloorKey(), EncodeRevision(1))
	if err := s.ReloadFloors(); err != nil {
		t.Fatal(err)
	}
	check("after lower persisted floors")

	mustSet(t, st, CompactionFloorKey(db2), []byte("x"))
	wantEncodingFault(t, "corrupt floor", s.ReloadFloors())
	s.storage = watermarkFaultStorage{st}
	wantReadFault(t, "store read", s.ReloadFloors())
	check("after refused reloads")
}

// TestReloadFloors_TakesUpThePersistedKeyFloors: after an import into an open
// store of a key whose history was erased, a read below the key's floor is
// refused as compacted, by the open store and by the same store opened again.
// Every floor that rises in one reload is taken up. A higher floor in memory
// stays, and a second reload changes nothing.
func TestReloadFloors_TakesUpThePersistedKeyFloors(t *testing.T) {
	st := newWatermarkStorage(t)
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	key, second, held := []byte("t/db1/k"), []byte("t/db1/second"), []byte("t/db1/held")
	s.publishFloors(func(cur *compactionFloors) *compactionFloors { return cur.withKey(held, 6) })

	mustSet(t, st, EncodeDataKey(key, 9), EncodeValue([]byte("v")))
	mustSet(t, st, EncodeMetaKey(key), EncodeMeta(&KeyMeta{CreateRevision: 2, ModRevision: 9, Version: 3}))
	mustSet(t, st, keyFloorKey(key), EncodeRevision(8))
	mustSet(t, st, keyFloorKey(second), EncodeRevision(7))
	mustSet(t, st, keyFloorKey(held), EncodeRevision(5))
	mustSet(t, st, RevisionKey(), EncodeRevision(9))
	if err := errors.Join(s.ReloadRevision(), s.ReloadFloors()); err != nil {
		t.Fatalf("reload: %v", err)
	}
	reopened, err := New(st)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	for name, got := range map[string]*Store{"open": s, "reopened": reopened} {
		var compacted *RevisionCompactedError
		if _, err := got.GetAtRevision(key, 4); !errors.As(err, &compacted) {
			t.Errorf("%s store: read below the key's floor = %v, want *RevisionCompactedError", name, err)
		}
		if _, _, _, err := got.Range(key, []byte("t/db1/l"), service.WithRevision(4)); !errors.As(err, &compacted) {
			t.Errorf("%s store: range over the key below its floor = %v, want *RevisionCompactedError", name, err)
		}
		if kv, err := got.GetAtRevision(key, 9); err != nil || string(kv.Value) != "v" {
			t.Errorf("%s store: read above the key's floor = %v, %v", name, kv, err)
		}
		if a, b := got.CompactedRevisionForKey(key), got.CompactedRevisionForKey(second); a != 8 || b != 7 {
			t.Errorf("%s store: floors of the two keys = %d, %d, want 8, 7", name, a, b)
		}
		if floor := got.CompactedRevisionForKey([]byte("t/db1/k2")); floor != 0 {
			t.Errorf("%s store: floor of a longer key = %d, want 0", name, floor)
		}
	}
	if floor := s.CompactedRevisionForKey(held); floor != 6 {
		t.Errorf("floor held in memory = %d, want 6", floor)
	}

	before := s.floors.Load()
	if err := s.ReloadFloors(); err != nil {
		t.Fatal(err)
	}
	if s.floors.Load() != before {
		t.Error("a second reload of the same floors published a new snapshot")
	}
	mustSet(t, st, keyFloorKey(key), EncodeRevision(3))
	if err := s.ReloadFloors(); err != nil {
		t.Fatal(err)
	}
	if floor := s.CompactedRevisionForKey(key); floor != 8 {
		t.Errorf("floor after a lower persisted one = %d, want 8", floor)
	}
}

// TestCompactPrefix_AfterAReloadedFloorOfTheKeySpelledLikeThePrefix: the floor
// of one key neither refuses a compaction of the prefix spelled like it nor
// spares what the compaction removes of a longer key, and it stays.
func TestCompactPrefix_AfterAReloadedFloorOfTheKeySpelledLikeThePrefix(t *testing.T) {
	key, longer := []byte("t/db1/k"), []byte("t/db1/k2")
	for _, revision := range []int64{7, 9} {
		t.Run(fmt.Sprintf("to %d", revision), func(t *testing.T) {
			st := newWatermarkStorage(t)
			s, err := New(st)
			if err != nil {
				t.Fatal(err)
			}
			// The longer key has the entries 1 to 8, the key its entry 9 alone.
			putAll(t, s, string(longer), "1", "2", "3", "4", "5", "6", "7", "8")
			putAll(t, s, string(key), "v")
			mustSet(t, st, keyFloorKey(key), EncodeRevision(8))
			if err := s.ReloadFloors(); err != nil {
				t.Fatal(err)
			}
			if floor := s.CompactionFloor(key); floor != 0 {
				t.Errorf("floor of the prefix before its compaction = %d, want 0", floor)
			}
			if err := s.CompactPrefix(key, revision); err != nil {
				t.Fatalf("CompactPrefix(%q, %d) = %v", key, revision, err)
			}

			live := min(revision, 8) // the longer key's entry live at revision
			for rev := int64(1); rev <= 8; rev++ {
				data, err := st.Get(EncodeDataKey(longer, rev))
				if err != nil {
					t.Fatal(err)
				}
				if kept := data != nil; kept != (rev >= live) {
					t.Errorf("entry %d of the longer key kept = %v, want %v", rev, kept, rev >= live)
				}
				change, err := st.Get(EncodeRevIndexKey(rev, longer))
				if err != nil {
					t.Fatal(err)
				}
				// The live entry keeps its own, marked as no change to replay.
				want := rev > revision || rev == live
				if kept := change != nil; kept != want {
					t.Errorf("change-log entry %d of the longer key kept = %v, want %v", rev, kept, want)
				}
				if change == nil {
					continue
				}
				rec, err := DecodeChangeRecord(change)
				if err != nil {
					t.Fatal(err)
				}
				if retained := rec.EventType == changeRetained; retained != (rev == live) {
					t.Errorf("change-log entry %d of the longer key marked retained = %v, want %v", rev, retained, rev == live)
				}
			}
			if floor := s.CompactedRevisionForKey(longer); floor != revision {
				t.Errorf("floor of the longer key = %d, want %d", floor, revision)
			}
			if floor := s.floors.Load().byKey[string(key)]; floor != 8 {
				t.Errorf("the key's own floor = %d, want 8", floor)
			}
			if floor := s.CompactedRevisionForKey(key); floor != max(revision, 8) {
				t.Errorf("floor of a read of the key = %d, want %d", floor, max(revision, 8))
			}
			if held, err := st.Get(keyFloorKey(key)); err != nil || !bytes.Equal(held, EncodeRevision(8)) {
				t.Errorf("the key's persisted floor = %x, %v, want 8", held, err)
			}
			if kv, err := s.Get(key); err != nil || string(kv.Value) != "v" {
				t.Errorf("current value of the key = %v, %v", kv, err)
			}
		})
	}
}

// TestCompactionFloors_ForPrefix: only the floors of prefixes cover a prefix.
func TestCompactionFloors_ForPrefix(t *testing.T) {
	f := emptyFloors.with([]byte("t/"), 3).withKey([]byte("t/k"), 8).withNode(9)
	for prefix, want := range map[string]int64{"t/": 3, "t/k": 3, "t": 0, "": 0} {
		if got := f.forPrefix([]byte(prefix)); got != want {
			t.Errorf("forPrefix(%q) = %d, want %d", prefix, got, want)
		}
	}
}

// TestCompactionFloors_RaisedTo: every floor that is higher in the loaded
// snapshot is raised, the others stay, and neither snapshot changes. With
// nothing to raise the same snapshot is returned.
func TestCompactionFloors_RaisedTo(t *testing.T) {
	held := func() *compactionFloors {
		return emptyFloors.with([]byte("t/a/"), 5).withKey([]byte("t/k"), 6).withNode(4)
	}
	loaded := func() *compactionFloors {
		return emptyFloors.with([]byte("t/a/"), 3).with([]byte("t/bb/"), 8).with([]byte("u/"), 9).
			withKey([]byte("t/k"), 2).withKey([]byte("t/l"), 7).withKey([]byte("t/m"), 10).withNode(1)
	}
	want := emptyFloors.with([]byte("t/a/"), 5).with([]byte("t/bb/"), 8).with([]byte("u/"), 9).
		withKey([]byte("t/k"), 6).withKey([]byte("t/l"), 7).withKey([]byte("t/m"), 10).withNode(4)

	f, l := held(), loaded()
	got := f.raisedTo(l)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("raised floors = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(f, held()) || !reflect.DeepEqual(l, loaded()) {
		t.Errorf("a snapshot changed: held %+v, loaded %+v", f, l)
	}
	if again := got.raisedTo(l); again != got {
		t.Error("a new snapshot although nothing rises")
	}
	if node := f.raisedTo(emptyFloors.withNode(5)); node.node != 5 || node.forKey([]byte("t/a/x")) != 5 {
		t.Errorf("raised node floor = %+v", node)
	}
	if len(emptyFloors.byPrefix) != 0 || emptyFloors.byKey != nil {
		t.Error("emptyFloors was changed")
	}
}

// TestReload_ConcurrentWithPublishedCounters: reloads that race revisions
// issued and floors published by the running store lose none of them.
func TestReload_ConcurrentWithPublishedCounters(t *testing.T) {
	st := newWatermarkStorage(t)
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	mustSet(t, st, RevisionKey(), EncodeRevision(1000))
	mustSet(t, st, CompactionFloorKey([]byte("t/restored/")), EncodeRevision(900))

	const n = 200
	var wg sync.WaitGroup
	issued := make([]int64, n)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range n {
			issued[i] = s.nextRevision()
			s.publishFloor(fmt.Appendf(nil, "t/db%d/", i), int64(i+1))
		}
	}()
	go func() {
		defer wg.Done()
		for range n {
			if err := errors.Join(s.ReloadRevision(), s.ReloadFloors()); err != nil {
				t.Errorf("reload: %v", err)
			}
		}
	}()
	wg.Wait()

	for i := 1; i < n; i++ {
		if issued[i] <= issued[i-1] {
			t.Fatalf("revision %d issued after %d", issued[i], issued[i-1])
		}
	}
	if got := s.CurrentRevision(); got < 1000 || got < issued[n-1] {
		t.Fatalf("CurrentRevision = %d, want at least 1000 and %d", got, issued[n-1])
	}
	for i := range n {
		if got := s.floors.Load().byPrefix[fmt.Sprintf("t/db%d/", i)]; got != int64(i+1) {
			t.Fatalf("floor %d published during a reload = %d, want %d", i, got, i+1)
		}
	}
	if got := s.CompactionFloor([]byte("t/restored/")); got != 900 {
		t.Fatalf("restored floor = %d, want 900", got)
	}
}

// TestDatabaseOnlyRestore_NextWriteAboveRestoredFloor drives the restore's
// watermark steps the way a database-only selection does: the records carry
// the database's data and its compaction floor but not the revision counter.
// The floor is above the target's revision, so the counter must rise past it
// or the next write lands below a floor that already compacted it away.
func TestDatabaseOnlyRestore_NextWriteAboveRestoredFloor(t *testing.T) {
	st := newWatermarkStorage(t)
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	b := newWatermarkBatch(t, st)
	var highest int64
	for _, rec := range []struct{ key, value []byte }{
		{EncodeDataKey([]byte("t/db1/a"), 4), EncodeValue([]byte("v"))},
		{EncodeMetaKey([]byte("t/db1/a")), EncodeMeta(&KeyMeta{CreateRevision: 4, ModRevision: 4, Version: 1})},
		{CompactionFloorKey([]byte("t/db1/")), EncodeRevision(30)},
	} {
		rev, _, err := StoredRevision(rec.key, rec.value)
		if err != nil {
			t.Fatal(err)
		}
		highest = max(highest, rev)
		handled, err := StageCompactionFloor(st, b, rec.key, rec.value)
		if err != nil {
			t.Fatal(err)
		}
		if !handled {
			if err := b.Set(rec.key, rec.value); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := StageRevisionWatermark(st, b, highest); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(s.ReloadRevision(), s.ReloadFloors()); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Put([]byte("t/db1/b"), []byte("w"), 0); err != nil {
		t.Fatal(err)
	}
	rev := s.CurrentRevision()
	if rev != 31 {
		t.Fatalf("next write at revision %d, want 31", rev)
	}
	if kv, err := s.GetAtRevision([]byte("t/db1/b"), rev); err != nil || string(kv.Value) != "w" {
		t.Fatalf("the write after the restore reads back as %v, %v", kv, err)
	}
	var compacted *RevisionCompactedError
	if _, err := s.GetAtRevision([]byte("t/db1/a"), 4); !errors.As(err, &compacted) {
		t.Fatalf("a read below the restored floor: err = %v, want *RevisionCompactedError", err)
	}
}
