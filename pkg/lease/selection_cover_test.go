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

// A selection carries its leases' renewals beside them. Staging assigns ids
// in old-id order after the target's sequence, and leaves the renewal out: its
// index counts the source's log, so on a target whose log is shorter it would
// reject the target's own checkpoints of the restored lease.
func TestSelectedRecords_KeepsRenewalsInLeaseOrder(t *testing.T) {
	got, err := SelectedRecords(recordingTable(t), func([]byte) bool { return true })
	if err != nil {
		t.Fatalf("SelectedRecords: %v", err)
	}
	wantRecordKeys(t, got,
		bindingKey([]byte("a1")), bindingKey([]byte("a2")),
		leaseRecordKey(1), renewalRecordKey(1),
		leaseRecordKey(2))

	dst := memory.NewStorage()
	if err := errors.Join(
		dst.Set([]byte(recordFromKey), encodeIndex(3)),
		dst.Set([]byte(sequenceKey), encodeInt64(10)),
	); err != nil {
		t.Fatal(err)
	}
	remap, err := StageSelectedIDs(dst, dst, got)
	if err != nil {
		t.Fatalf("StageSelectedIDs: %v", err)
	}
	if len(remap) != 2 || remap[1] != 11 || remap[2] != 12 {
		t.Fatalf("remap = %v, want 1->11 2->12", remap)
	}
	wantTableInts(t, dst, map[string]int64{
		string(leaseRecordKey(11)):       30,
		string(leaseRecordKey(12)):       40,
		string(bindingKey([]byte("a1"))): 11,
		string(bindingKey([]byte("a2"))): 12,
		sequenceKey:                      12,
	})

	lr := NewLessor()
	if err := lr.Restore(dst); err != nil {
		t.Fatalf("Restore of the staged table: %v", err)
	}
	lr.Applying(5) // past the target's marker, below the source's renewal index
	if err := lr.ApplyCheckpoints(dst, 0, 4, []Checkpoint{{ID: 11, RemainingTTL: 20}}); err != nil {
		t.Fatalf("ApplyCheckpoints: %v", err)
	}
	if got := checkpointTTLOf(t, lr, 11); got != 20 {
		t.Fatalf("checkpoint of the restored lease = %d, want 20: the source's renewal index rejected it", got)
	}
}

// limitedWriter accepts left writes, then fails.
type limitedWriter struct{ left int }

func (w *limitedWriter) Set(_, _ []byte) error {
	if w.left == 0 {
		return errWriteFault
	}
	w.left--
	return nil
}

func (w *limitedWriter) Delete(_ []byte) error { return errWriteFault }

// Every write StageSelectedIDs makes reports its fault, and no remap comes
// back with one.
func TestStageSelectedIDs_ReportsWriteFaults(t *testing.T) {
	sel := []Record{
		{Key: leaseRecordKey(1), Value: encodeInt64(30)},
		{Key: checkpointRecordKey(1), Value: encodeInt64(20)},
		BindingRecord([]byte("k"), 1),
	}
	const writes = 4 // lease, checkpoint, binding, sequence
	for n := range writes {
		remap, err := StageSelectedIDs(memory.NewStorage(), &limitedWriter{left: n}, sel)
		var we *TableWriteError
		if !errors.As(err, &we) || !errors.Is(err, errWriteFault) {
			t.Fatalf("StageSelectedIDs failing write %d = %v, want a TableWriteError of the fault", n, err)
		}
		if remap != nil {
			t.Fatalf("StageSelectedIDs returned a remap %v on a write fault", remap)
		}
	}
	if _, err := StageSelectedIDs(memory.NewStorage(), &limitedWriter{left: writes}, sel); err != nil {
		t.Fatalf("StageSelectedIDs with %d writes allowed = %v", writes, err)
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
