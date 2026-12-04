package lease

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestSelectRecords_WholeTableKeepsTheSelectionsLeases checks that a whole
// unit's lease table, restored as a database selection, keeps only the
// selected keys' bindings and the records of the leases they name: the
// sequence and other keys' leases are left out, so StageSelected accepts it.
func TestSelectRecords_WholeTableKeepsTheSelectionsLeases(t *testing.T) {
	whole := []Record{
		{Key: bindingKey([]byte("db1/a")), Value: encodeInt64(1)},
		{Key: bindingKey([]byte("db2/b")), Value: encodeInt64(2)},
		{Key: leaseRecordKey(1), Value: encodeInt64(60)},
		{Key: leaseRecordKey(2), Value: encodeInt64(60)},
		{Key: checkpointRecordKey(1), Value: encodeInt64(30)},
		{Key: checkpointRecordKey(2), Value: encodeInt64(30)},
		{Key: renewalRecordKey(2), Value: encodeIndex(7)},
		{Key: []byte(sequenceKey), Value: encodeInt64(2)},
	}
	selects := func(key []byte) bool { return bytes.HasPrefix(key, []byte("db1/")) }

	got := SelectRecords(whole, selects)
	want := [][]byte{bindingKey([]byte("db1/a")), leaseRecordKey(1), checkpointRecordKey(1)}
	if len(got) != len(want) {
		t.Fatalf("SelectRecords kept %d records, want %d: %q", len(got), len(want), got)
	}
	for i, k := range want {
		if !bytes.Equal(got[i].Key, k) {
			t.Fatalf("record %d = %q, want %q", i, got[i].Key, k)
		}
	}
	if err := StageSelected(memory.NewStorage(), nopWriter{}, whole); err == nil {
		t.Fatal("StageSelected accepted the whole table; the test does not exercise the filter")
	}
	if err := StageSelected(memory.NewStorage(), nopWriter{}, got); err != nil {
		t.Fatalf("StageSelected(selected) = %v", err)
	}
}

func TestSelectedRecords_StagedUnderFreshIDs(t *testing.T) {
	src := memory.NewStorage()
	lr, a, _ := persistedLessor(t, src)
	if err := checkpointNow(lr, src, []Checkpoint{{ID: a, RemainingTTL: 20}}); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	selects := func(key []byte) bool { return bytes.HasPrefix(key, []byte("a")) }
	got, err := SelectedRecords(src, selects)
	if err != nil {
		t.Fatalf("SelectedRecords: %v", err)
	}
	want := [][]byte{bindingKey([]byte("a1")), bindingKey([]byte("a2")), leaseRecordKey(a), checkpointRecordKey(a)}
	if len(got) != len(want) {
		t.Fatalf("SelectedRecords kept %d records, want %d: %q", len(got), len(want), got)
	}
	for i, k := range want {
		if !bytes.Equal(got[i].Key, k) {
			t.Fatalf("record %d = %q, want %q", i, got[i].Key, k)
		}
	}

	dst := memory.NewStorage()
	if _, err := NewLessor().Grant(dst, 90); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := StageSelected(dst, dst, got); err != nil {
		t.Fatalf("StageSelected: %v", err)
	}
	for k, v := range map[string]int64{
		string(bindingKey([]byte("a1"))): 2,
		string(bindingKey([]byte("a2"))): 2,
		string(leaseRecordKey(2)):        30,
		string(checkpointRecordKey(2)):   20,
		sequenceKey:                      2,
	} {
		raw, _ := dst.Get([]byte(k))
		if n, ok := decodeInt64(raw); !ok || n != v {
			t.Fatalf("%q = %d (%v), want %d", k, n, ok, v)
		}
	}
	restored := NewLessor()
	if err := restored.Restore(dst); err != nil {
		t.Fatalf("Restore of the staged table: %v", err)
	}
	if err := StageSelected(dst, dst, nil); err != nil {
		t.Fatalf("StageSelected(nil) = %v", err)
	}
}

func TestSelectedRecords_CorruptTable(t *testing.T) {
	st := memory.NewStorage()
	persistedLessor(t, st)
	if err := st.Set(leaseRecordKey(1), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := SelectedRecords(st, func([]byte) bool { return true }); err == nil {
		t.Fatal("SelectedRecords read a corrupt table")
	}
	sel := []Record{{Key: leaseRecordKey(1), Value: encodeInt64(30)}}
	if err := StageSelected(st, nopWriter{}, sel); err == nil {
		t.Fatal("StageSelected staged onto a corrupt table")
	}
}

func TestStageSelected_RefusesMalformedSelections(t *testing.T) {
	lease := Record{Key: leaseRecordKey(1), Value: encodeInt64(30)}
	for name, recs := range map[string][]Record{
		"binding value":        {{Key: bindingKey([]byte("k")), Value: []byte("x")}, lease},
		"lease value":          {{Key: leaseRecordKey(1), Value: []byte("x")}},
		"lease ttl":            {{Key: leaseRecordKey(1), Value: encodeInt64(0)}},
		"checkpoint value":     {lease, {Key: checkpointRecordKey(1), Value: []byte("x")}},
		"renewal value":        {lease, {Key: renewalRecordKey(1), Value: []byte("x")}},
		"foreign key":          {lease, {Key: []byte("other"), Value: encodeInt64(1)}},
		"binding w/o lease":    {{Key: bindingKey([]byte("k")), Value: encodeInt64(2)}, lease},
		"checkpoint past ttl":  {lease, {Key: checkpointRecordKey(1), Value: encodeInt64(31)}},
		"checkpoint w/o lease": {lease, {Key: checkpointRecordKey(2), Value: encodeInt64(5)}},
	} {
		t.Run(name, func(t *testing.T) {
			err := StageSelected(memory.NewStorage(), nopWriter{}, recs)
			var ce *CorruptTableError
			if !errors.As(err, &ce) {
				t.Fatalf("StageSelected = %v, want a CorruptTableError", err)
			}
		})
	}
	ok := []Record{lease, {Key: renewalRecordKey(1), Value: encodeIndex(7)}}
	if err := StageSelected(memory.NewStorage(), nopWriter{}, ok); err != nil {
		t.Fatalf("StageSelected with a renewal record = %v", err)
	}
}

// TestRebind_UnrestoredLeaseBecomesNoLease: a staged lease's id maps to its
// new id; any other id maps to NoLease, never to itself.
func TestRebind_UnrestoredLeaseBecomesNoLease(t *testing.T) {
	rebind := Rebind(map[int64]int64{1: 7})
	for _, tc := range []struct{ old, want int64 }{{1, 7}, {2, NoLease}, {NoLease, NoLease}} {
		if got := rebind(tc.old); got != tc.want {
			t.Fatalf("Rebind(%d) = %d, want %d", tc.old, got, tc.want)
		}
	}
	if got := Rebind(nil)(3); got != NoLease {
		t.Fatalf("Rebind(nil)(3) = %d, want NoLease", got)
	}
}
