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

package lease

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// wantRecordKeys fails the test unless got holds exactly the keys in want, in
// order.
func wantRecordKeys(t *testing.T, got []Record, want ...[]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d: %q", len(got), len(want), got)
	}
	for i, k := range want {
		if !bytes.Equal(got[i].Key, k) {
			t.Fatalf("record %d = %q, want %q", i, got[i].Key, k)
		}
	}
}

// wantTableInts fails the test unless st holds every integer record in want.
func wantTableInts(t *testing.T, st *memory.MemoryStorage, want map[string]int64) {
	t.Helper()
	for k, v := range want {
		raw, err := st.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if n, ok := decodeInt64(raw); !ok || n != v {
			t.Fatalf("%q = %d (%v), want %d", k, n, ok, v)
		}
	}
}

// A whole unit's lease table, restored as a database selection, keeps only
// the selected keys' bindings and the records of the leases they name: the
// sequence, the renewal marker and other keys' leases are left out, so
// StageSelectedIDs accepts it.
func TestSelectRecords_WholeTableKeepsTheSelectionsLeases(t *testing.T) {
	whole := []Record{
		BindingRecord([]byte("db1/a"), 1),
		BindingRecord([]byte("db2/b"), 2),
		{Key: leaseRecordKey(1), Value: encodeInt64(60)},
		{Key: leaseRecordKey(2), Value: encodeInt64(60)},
		{Key: checkpointRecordKey(1), Value: encodeInt64(30)},
		{Key: checkpointRecordKey(2), Value: encodeInt64(30)},
		{Key: renewalRecordKey(1), Value: encodeIndex(6)},
		{Key: renewalRecordKey(2), Value: encodeIndex(7)},
		{Key: []byte(sequenceKey), Value: encodeInt64(2)},
		{Key: []byte(recordFromKey), Value: encodeIndex(5)},
	}
	selects := func(key []byte) bool { return bytes.HasPrefix(key, []byte("db1/")) }

	got := SelectRecords(whole, selects)
	wantRecordKeys(t, got, bindingKey([]byte("db1/a")), leaseRecordKey(1), checkpointRecordKey(1), renewalRecordKey(1))
	if _, err := StageSelectedIDs(memory.NewStorage(), nopWriter{}, whole); err == nil {
		t.Fatal("StageSelectedIDs accepted the whole table; the test does not exercise the filter")
	}
	if _, err := StageSelectedIDs(memory.NewStorage(), nopWriter{}, got); err != nil {
		t.Fatalf("StageSelectedIDs(selected) = %v", err)
	}
}

// A record SelectRecords cannot place reaches StageSelectedIDs, which refuses
// it: filtering a damaged dump must not hide the damage.
func TestSelectRecords_UnreadableRecordIsRefusedNotDropped(t *testing.T) {
	good := []Record{BindingRecord([]byte("k"), 1), {Key: leaseRecordKey(1), Value: encodeInt64(60)}}
	for name, bad := range map[string]Record{
		"short lease id":      {Key: []byte(leaseRecordPrefix + "x"), Value: encodeInt64(60)},
		"short checkpoint id": {Key: []byte(checkpointRecordPrefix + "x"), Value: encodeInt64(5)},
		"short renewal id":    {Key: []byte(renewalRecordPrefix + "x"), Value: encodeIndex(5)},
		"unknown family":      {Key: []byte(TablePrefix + "z/1"), Value: encodeInt64(1)},
		"binding value":       {Key: bindingKey([]byte("k2")), Value: []byte("x")},
	} {
		t.Run(name, func(t *testing.T) {
			got := SelectRecords(append(good[:len(good):len(good)], bad), func([]byte) bool { return true })
			_, err := StageSelectedIDs(memory.NewStorage(), nopWriter{}, got)
			var ce *CorruptTableError
			if !errors.As(err, &ce) || ce.Key != string(bad.Key) {
				t.Fatalf("StageSelectedIDs = %v, want a CorruptTableError at %q", err, bad.Key)
			}
		})
	}
}

func TestSelectedRecords_StagedUnderFreshIDs(t *testing.T) {
	src := memory.NewStorage()
	lr, a, _ := persistedLessor(t, src)
	if err := checkpointNow(lr, src, []Checkpoint{{ID: a, RemainingTTL: 20}}); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	got, err := SelectedRecords(src, func(key []byte) bool { return bytes.HasPrefix(key, []byte("a")) })
	if err != nil {
		t.Fatalf("SelectedRecords: %v", err)
	}
	wantRecordKeys(t, got, bindingKey([]byte("a1")), bindingKey([]byte("a2")), leaseRecordKey(a), checkpointRecordKey(a))

	dst := memory.NewStorage()
	if _, err := NewLessor().Grant(dst, 90); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := StageSelectedIDs(dst, dst, got); err != nil {
		t.Fatalf("StageSelectedIDs: %v", err)
	}
	staged := map[string]int64{
		string(leaseRecordKey(1)):        90, // the target's own lease
		string(bindingKey([]byte("a1"))): 2,
		string(bindingKey([]byte("a2"))): 2,
		string(leaseRecordKey(2)):        30,
		string(checkpointRecordKey(2)):   20,
		sequenceKey:                      2,
	}
	wantTableInts(t, dst, staged)
	if err := NewLessor().Restore(dst); err != nil {
		t.Fatalf("Restore of the staged table: %v", err)
	}

	remap, err := StageSelectedIDs(dst, faultWriter{}, nil)
	if err != nil || remap != nil {
		t.Fatalf("StageSelectedIDs(nil) = %v, %v, want nothing staged", remap, err)
	}
}

func TestSelectedRecords_CorruptTable(t *testing.T) {
	st := memory.NewStorage()
	persistedLessor(t, st)
	if err := st.Set(leaseRecordKey(1), []byte("x")); err != nil {
		t.Fatal(err)
	}
	var ce *CorruptTableError
	if _, err := SelectedRecords(st, func([]byte) bool { return true }); !errors.As(err, &ce) {
		t.Fatalf("SelectedRecords of a corrupt table = %v, want *CorruptTableError", err)
	}
	sel := []Record{{Key: leaseRecordKey(1), Value: encodeInt64(30)}}
	if _, err := StageSelectedIDs(st, nopWriter{}, sel); !errors.As(err, &ce) {
		t.Fatalf("StageSelectedIDs onto a corrupt table = %v, want *CorruptTableError", err)
	}
}

func TestStageSelected_RefusesMalformedSelections(t *testing.T) {
	held := Record{Key: leaseRecordKey(1), Value: encodeInt64(30)}
	for name, recs := range map[string][]Record{
		"binding value":        {{Key: bindingKey([]byte("k")), Value: []byte("x")}, held},
		"lease value":          {{Key: leaseRecordKey(1), Value: []byte("x")}},
		"lease ttl":            {{Key: leaseRecordKey(1), Value: encodeInt64(0)}},
		"lease id":             {{Key: leaseRecordKey(0), Value: encodeInt64(30)}},
		"checkpoint value":     {held, {Key: checkpointRecordKey(1), Value: []byte("x")}},
		"checkpoint of zero":   {held, {Key: checkpointRecordKey(1), Value: encodeInt64(0)}},
		"renewal value":        {held, {Key: renewalRecordKey(1), Value: []byte("x")}},
		"foreign key":          {held, {Key: []byte("other"), Value: encodeInt64(1)}},
		"binding w/o lease":    {BindingRecord([]byte("k"), 2), held},
		"checkpoint past ttl":  {held, {Key: checkpointRecordKey(1), Value: encodeInt64(31)}},
		"checkpoint w/o lease": {held, {Key: checkpointRecordKey(2), Value: encodeInt64(5)}},
		"renewal w/o lease":    {held, {Key: renewalRecordKey(2), Value: encodeIndex(5)}},
	} {
		t.Run(name, func(t *testing.T) {
			w := &countingWriter{}
			_, err := StageSelectedIDs(memory.NewStorage(), w, recs)
			var ce *CorruptTableError
			if !errors.As(err, &ce) {
				t.Fatalf("StageSelectedIDs = %v, want a CorruptTableError", err)
			}
			if w.writes != 0 {
				t.Fatalf("StageSelectedIDs staged %d records of a selection it refused", w.writes)
			}
		})
	}
}

// A table key a selection repeats is refused, whichever record it carries and
// whether or not the values agree: neither copy can be told to be the right
// one.
func TestStageSelected_RefusesRepeatedKeys(t *testing.T) {
	base := []Record{
		{Key: leaseRecordKey(1), Value: encodeInt64(30)},
		{Key: leaseRecordKey(2), Value: encodeInt64(40)},
		{Key: checkpointRecordKey(1), Value: encodeInt64(20)},
		{Key: renewalRecordKey(1), Value: encodeIndex(7)},
		BindingRecord([]byte("k"), 1),
	}
	if _, err := StageSelectedIDs(memory.NewStorage(), nopWriter{}, base); err != nil {
		t.Fatalf("StageSelectedIDs without a repeated key = %v", err)
	}
	for name, repeat := range map[string]Record{
		"binding, equal":        BindingRecord([]byte("k"), 1),
		"binding, different":    BindingRecord([]byte("k"), 2),
		"lease, equal":          {Key: leaseRecordKey(1), Value: encodeInt64(30)},
		"lease, different":      {Key: leaseRecordKey(1), Value: encodeInt64(50)},
		"checkpoint, equal":     {Key: checkpointRecordKey(1), Value: encodeInt64(20)},
		"checkpoint, different": {Key: checkpointRecordKey(1), Value: encodeInt64(10)},
		"renewal, equal":        {Key: renewalRecordKey(1), Value: encodeIndex(7)},
		"renewal, different":    {Key: renewalRecordKey(1), Value: encodeIndex(8)},
	} {
		t.Run(name, func(t *testing.T) {
			w := &countingWriter{}
			recs := append(base[:len(base):len(base)], repeat)
			remap, err := StageSelectedIDs(memory.NewStorage(), w, recs)
			var ce *CorruptTableError
			if !errors.As(err, &ce) || ce.Key != string(repeat.Key) {
				t.Fatalf("StageSelectedIDs = %v, want a CorruptTableError at %q", err, repeat.Key)
			}
			if remap != nil || w.writes != 0 {
				t.Fatalf("StageSelectedIDs returned %v and staged %d records of a selection it refused", remap, w.writes)
			}
		})
	}
}

// A stored sequence the selection's ids cannot follow is refused before
// anything is staged: a negative one would issue NoLease or a negative id, and
// one too near the largest int64 would wrap.
func TestStageSelected_RefusesSequenceWithoutRoom(t *testing.T) {
	sel := []Record{
		{Key: leaseRecordKey(1), Value: encodeInt64(30)},
		{Key: leaseRecordKey(2), Value: encodeInt64(40)},
		BindingRecord([]byte("k"), 2),
	}
	for name, seq := range map[string]int64{
		"negative":          -1,
		"most negative":     math.MinInt64,
		"largest":           math.MaxInt64,
		"room for one only": math.MaxInt64 - 1,
	} {
		t.Run(name, func(t *testing.T) {
			st := memory.NewStorage()
			if err := st.Set([]byte(sequenceKey), encodeInt64(seq)); err != nil {
				t.Fatal(err)
			}
			w := &countingWriter{}
			remap, err := StageSelectedIDs(st, w, sel)
			var ce *CorruptTableError
			if !errors.As(err, &ce) || ce.Key != sequenceKey {
				t.Fatalf("StageSelectedIDs = %v, want a CorruptTableError at the sequence", err)
			}
			if remap != nil || w.writes != 0 {
				t.Fatalf("StageSelectedIDs returned %v and staged %d records of a selection it refused", remap, w.writes)
			}
			wantTableInts(t, st, map[string]int64{sequenceKey: seq})
		})
	}
}

// A selection that takes exactly the ids left is staged up to the largest one.
func TestStageSelected_FillsTheIDsLeft(t *testing.T) {
	st := memory.NewStorage()
	if err := st.Set([]byte(sequenceKey), encodeInt64(math.MaxInt64-2)); err != nil {
		t.Fatal(err)
	}
	remap, err := StageSelectedIDs(st, st, []Record{
		{Key: leaseRecordKey(1), Value: encodeInt64(30)},
		{Key: leaseRecordKey(2), Value: encodeInt64(40)},
	})
	if err != nil {
		t.Fatalf("StageSelectedIDs: %v", err)
	}
	if len(remap) != 2 || remap[1] != math.MaxInt64-1 || remap[2] != math.MaxInt64 {
		t.Fatalf("remap = %v, want the last two ids", remap)
	}
	wantTableInts(t, st, map[string]int64{
		string(leaseRecordKey(math.MaxInt64 - 1)): 30,
		string(leaseRecordKey(math.MaxInt64)):     40,
		sequenceKey:                               math.MaxInt64,
	})
}

// A staged lease's id maps to its new id; any other id maps to NoLease, never
// to itself.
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
