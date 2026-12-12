package mvcc

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func TestStoredRevision(t *testing.T) {
	for name, tc := range map[string]struct {
		key, value []byte
		rev        int64
		ok         bool
	}{
		"data key":      {key: EncodeDataKey([]byte("ns/a"), 7), rev: 7, ok: true},
		"rev index key": {key: EncodeRevIndexKey(9, []byte("ns/a")), rev: 9, ok: true},
		"revision key":  {key: RevisionKey(), value: EncodeRevision(11), rev: 11, ok: true},
		"bad revision":  {key: RevisionKey(), value: []byte("x")},
		"floor key":     {key: CompactionFloorKey([]byte("ns/")), value: EncodeRevision(3), rev: 3, ok: true},
		"node floor":    {key: NodeCompactionFloorKey(), value: EncodeRevision(5), rev: 5, ok: true},
		"bad floor":     {key: CompactionFloorKey([]byte("ns/")), value: []byte("x")},
		"empty key":     {},
	} {
		t.Run(name, func(t *testing.T) {
			rev, ok := StoredRevision(tc.key, tc.value)
			if ok != tc.ok || (ok && rev != tc.rev) {
				t.Fatalf("StoredRevision = %d, %v; want %d, %v", rev, ok, tc.rev, tc.ok)
			}
		})
	}
}

func TestStageRevisionWatermark_KeepsTheHigherRevision(t *testing.T) {
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	stage := func(highest int64) int64 {
		t.Helper()
		b := st.Batch()
		if err := StageRevisionWatermark(st, b, highest); err != nil {
			t.Fatalf("StageRevisionWatermark(%d): %v", highest, err)
		}
		if err := b.Commit(); err != nil {
			t.Fatal(err)
		}
		v, _ := st.Get(RevisionKey())
		rev, err := DecodeRevision(v)
		if err != nil {
			t.Fatal(err)
		}
		return rev
	}
	if got := stage(5); got != 5 {
		t.Fatalf("first watermark = %d, want 5", got)
	}
	if got := stage(3); got != 5 {
		t.Fatalf("lower watermark lowered the revision to %d", got)
	}
	if got := stage(8); got != 8 {
		t.Fatalf("higher watermark = %d, want 8", got)
	}
	if err := st.Set(RevisionKey(), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := StageRevisionWatermark(st, st.Batch(), 9); err == nil {
		t.Fatal("staged over a corrupt persisted revision")
	}
}

func TestReloadRevision_TakesUpThePersistedRevision(t *testing.T) {
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadRevision(); err != nil {
		t.Fatalf("ReloadRevision with no revision: %v", err)
	}
	if err := st.Set(RevisionKey(), EncodeRevision(42)); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadRevision(); err != nil {
		t.Fatalf("ReloadRevision: %v", err)
	}
	if got := s.CurrentRevision(); got != 42 {
		t.Fatalf("CurrentRevision = %d, want 42", got)
	}
	if got := s.CommittedRevision(); got != 42 {
		t.Fatalf("CommittedRevision = %d, want 42", got)
	}
	if err := st.Set(RevisionKey(), EncodeRevision(10)); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadRevision(); err != nil || s.CurrentRevision() != 42 {
		t.Fatalf("a lower persisted revision moved the store back: %d, %v", s.CurrentRevision(), err)
	}
	if err := st.Set(RevisionKey(), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadRevision(); err == nil {
		t.Fatal("ReloadRevision accepted a corrupt revision")
	}
}

func TestSelectionFloors_EmitsTheFloorsOverTheSelection(t *testing.T) {
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	for p, rev := range map[string]int64{"db1/": 5, "db1/sub/": 9, "db2/": 7, "d": 3} {
		if err := st.Set(CompactionFloorKey([]byte(p)), EncodeRevision(rev)); err != nil {
			t.Fatal(err)
		}
	}
	got := map[string]int64{}
	var order []string
	err := SelectionFloors(st, [][]byte{[]byte("db1/")}, func(key, value []byte) {
		p, err := DecodeCompactionFloorKey(key)
		if err != nil {
			t.Fatalf("emitted key %q: %v", key, err)
		}
		rev, err := DecodeRevision(value)
		if err != nil {
			t.Fatal(err)
		}
		got[string(p)] = rev
		order = append(order, string(p))
	})
	if err != nil {
		t.Fatalf("SelectionFloors: %v", err)
	}
	want := map[string]int64{"db1/": 5, "db1/sub/": 9}
	if len(got) != len(want) || got["db1/"] != 5 || got["db1/sub/"] != 9 {
		t.Fatalf("floors = %v, want %v", got, want)
	}
	if order[0] != "db1/" || order[1] != "db1/sub/" {
		t.Fatalf("floors emitted out of order: %v", order)
	}

	if err := st.Set(CompactionFloorKey([]byte("db3/")), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := SelectionFloors(st, nil, func(_, _ []byte) {}); err == nil {
		t.Fatal("SelectionFloors read a corrupt floor")
	}
}

func TestStageCompactionFloor_KeepsTheHigherFloor(t *testing.T) {
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	key := CompactionFloorKey([]byte("db1/"))
	stage := func(rev int64) int64 {
		t.Helper()
		b := st.Batch()
		handled, err := StageCompactionFloor(st, b, key, EncodeRevision(rev))
		if !handled || err != nil {
			t.Fatalf("StageCompactionFloor(%d) = %v, %v", rev, handled, err)
		}
		if err := b.Commit(); err != nil {
			t.Fatal(err)
		}
		v, _ := st.Get(key)
		got, err := DecodeRevision(v)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := stage(6); got != 6 {
		t.Fatalf("first floor = %d, want 6", got)
	}
	if got := stage(2); got != 6 {
		t.Fatalf("lower floor lowered it to %d", got)
	}
	if got := stage(8); got != 8 {
		t.Fatalf("higher floor = %d, want 8", got)
	}
	if handled, err := StageCompactionFloor(st, st.Batch(), EncodeDataKey([]byte("db1/a"), 1), nil); handled || err != nil {
		t.Fatalf("a data key was handled as a floor: %v, %v", handled, err)
	}
	if handled, err := StageCompactionFloor(st, st.Batch(), key, []byte("x")); !handled || err == nil {
		t.Fatalf("a corrupt floor value staged: %v, %v", handled, err)
	}
	if err := st.Set(key, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if handled, err := StageCompactionFloor(st, st.Batch(), key, EncodeRevision(9)); !handled || err == nil {
		t.Fatalf("staged over a corrupt persisted floor: %v, %v", handled, err)
	}
}

func TestReloadFloors_TakesUpThePersistedFloors(t *testing.T) {
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadFloors(); err != nil {
		t.Fatalf("ReloadFloors with no floors: %v", err)
	}
	if err := st.Set(CompactionFloorKey([]byte("db1/")), EncodeRevision(12)); err != nil {
		t.Fatal(err)
	}
	if err := st.Set(NodeCompactionFloorKey(), EncodeRevision(4)); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadFloors(); err != nil {
		t.Fatalf("ReloadFloors: %v", err)
	}
	if got := s.CompactionFloor([]byte("db1/")); got != 12 {
		t.Fatalf("CompactionFloor(db1/) = %d, want 12", got)
	}
	if got := s.NodeCompactionFloor(); got != 4 {
		t.Fatalf("NodeCompactionFloor = %d, want 4", got)
	}
	if err := st.Set(CompactionFloorKey([]byte("db1/")), EncodeRevision(3)); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadFloors(); err != nil || s.CompactionFloor([]byte("db1/")) != 12 {
		t.Fatalf("a lower persisted floor moved the store back: %d, %v", s.CompactionFloor([]byte("db1/")), err)
	}
	if err := st.Set(CompactionFloorKey([]byte("db2/")), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadFloors(); err == nil {
		t.Fatal("ReloadFloors accepted a corrupt floor")
	}
}

// TestDatabaseOnlyRestore_NextWriteAboveRestoredFloor drives the restore's
// watermark steps the way a database-only selection does: the records carry
// the database's data and its compaction floor but not the revision counter.
// The floor is above the target's revision, so the counter must rise past it
// or the next write lands below a floor that already compacted it away.
func TestDatabaseOnlyRestore_NextWriteAboveRestoredFloor(t *testing.T) {
	st := memory.NewStorage()
	t.Cleanup(func() { _ = st.Close() })
	s, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("other/k"), []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	const floor = 20
	records := []struct{ key, value []byte }{
		{EncodeDataKey([]byte("db1/a"), 4), []byte("x")},
		{CompactionFloorKey([]byte("db1/")), EncodeRevision(floor)},
	}
	var highest int64
	b := st.Batch()
	for _, r := range records {
		if rev, ok := StoredRevision(r.key, r.value); ok && rev > highest {
			highest = rev
		}
		handled, err := StageCompactionFloor(st, b, r.key, r.value)
		if err != nil {
			t.Fatalf("StageCompactionFloor: %v", err)
		}
		if !handled {
			if err := b.Set(r.key, r.value); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := StageRevisionWatermark(st, b, highest); err != nil {
		t.Fatalf("StageRevisionWatermark: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := s.ReloadRevision(); err != nil {
		t.Fatalf("ReloadRevision: %v", err)
	}
	if err := s.ReloadFloors(); err != nil {
		t.Fatalf("ReloadFloors: %v", err)
	}
	if _, err := s.Put([]byte("db1/b"), []byte("y"), 0); err != nil {
		t.Fatalf("Put after restore: %v", err)
	}
	if got := s.CurrentRevision(); got <= floor {
		t.Fatalf("next write revision = %d, want above the restored floor %d", got, floor)
	}
}
