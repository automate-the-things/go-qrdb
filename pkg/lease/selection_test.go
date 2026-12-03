package lease

import (
	"bytes"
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
