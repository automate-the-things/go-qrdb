package lease

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// recordingTable writes a two-lease table that records renewals: leases 1
// and 2 bound to a1 and a2, a renewal index on lease 1 and the renewal
// marker set.
func recordingTable(t *testing.T) *memory.MemoryStorage {
	t.Helper()
	st := memory.NewStorage()
	for k, v := range map[string][]byte{
		string(leaseRecordKey(1)):        encodeInt64(30),
		string(leaseRecordKey(2)):        encodeInt64(40),
		string(bindingKey([]byte("a1"))): encodeInt64(1),
		string(bindingKey([]byte("a2"))): encodeInt64(2),
		string(renewalRecordKey(1)):      encodeIndex(7),
		recordFromKey:                    encodeIndex(5),
		sequenceKey:                      encodeInt64(2),
	} {
		if err := st.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}
	return st
}

func TestSelectedRecords_KeepsRenewalsInLeaseOrder(t *testing.T) {
	src := recordingTable(t)
	got, err := SelectedRecords(src, func([]byte) bool { return true })
	if err != nil {
		t.Fatalf("SelectedRecords: %v", err)
	}
	want := [][]byte{
		bindingKey([]byte("a1")), bindingKey([]byte("a2")),
		leaseRecordKey(1), renewalRecordKey(1),
		leaseRecordKey(2),
	}
	if len(got) != len(want) {
		t.Fatalf("SelectedRecords kept %d records, want %d: %q", len(got), len(want), got)
	}
	for i, k := range want {
		if !bytes.Equal(got[i].Key, k) {
			t.Fatalf("record %d = %q, want %q", i, got[i].Key, k)
		}
	}

	// A destination that records renewals keeps the renewal under the
	// remapped id; ids are assigned in old-id order after its sequence.
	dst := memory.NewStorage()
	if err := dst.Set([]byte(recordFromKey), encodeIndex(3)); err != nil {
		t.Fatal(err)
	}
	if err := dst.Set([]byte(sequenceKey), encodeInt64(10)); err != nil {
		t.Fatal(err)
	}
	remap, err := StageSelectedIDs(dst, dst, got)
	if err != nil {
		t.Fatalf("StageSelectedIDs: %v", err)
	}
	if remap[1] != 11 || remap[2] != 12 {
		t.Fatalf("remap = %v, want 1->11 2->12", remap)
	}
	raw, _ := dst.Get(renewalRecordKey(11))
	if idx, ok := decodeIndex(raw); !ok || idx != 7 {
		t.Fatalf("renewal of lease 11 = %d (%v), want 7", idx, ok)
	}
	if raw, _ := dst.Get(renewalRecordKey(12)); raw != nil {
		t.Fatalf("lease 12 gained a renewal record %q", raw)
	}
	for k, v := range map[string]int64{
		string(bindingKey([]byte("a1"))): 11,
		string(bindingKey([]byte("a2"))): 12,
		sequenceKey:                      12,
	} {
		raw, _ := dst.Get([]byte(k))
		if n, ok := decodeInt64(raw); !ok || n != v {
			t.Fatalf("%q = %d (%v), want %d", k, n, ok, v)
		}
	}
	if err := NewLessor().Restore(dst); err != nil {
		t.Fatalf("Restore of the staged table: %v", err)
	}
}

func TestStageSelectedIDs_ReportsWriteFaults(t *testing.T) {
	sel := []Record{{Key: leaseRecordKey(1), Value: encodeInt64(30)}}
	remap, err := StageSelectedIDs(memory.NewStorage(), faultWriter{}, sel)
	if !errors.Is(err, errWriteFault) {
		t.Fatalf("StageSelectedIDs = %v, want the write fault", err)
	}
	if remap != nil {
		t.Fatalf("StageSelectedIDs returned a remap %v on a write fault", remap)
	}
}

func TestBoundKey(t *testing.T) {
	k, ok := BoundKey(bindingKey([]byte("a1")))
	if !ok || string(k) != "a1" {
		t.Fatalf("BoundKey(binding a1) = %q, %v", k, ok)
	}
	if k, ok := BoundKey(leaseRecordKey(1)); ok || k != nil {
		t.Fatalf("BoundKey(lease record) = %q, %v, want nil, false", k, ok)
	}
}

func TestExpiredError_NamesTheLease(t *testing.T) {
	if got, want := (&ExpiredError{ID: 7}).Error(), "lease renewal: lease 7 has expired"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
