// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_FailedUpdateRebuildsTheLessor checks an Update
// whose batch does not commit leaves no lessor change behind: a grant
// staged into the discarded batch is not held in memory, and the update's
// retry grants the same lease ID a replica whose first attempt committed
// grants (finding 9).
func TestPebbleStateMachine_FailedUpdateRebuildsTheLessor(t *testing.T) {
	lr := lease.NewLessor()
	s := NewPebbleStateMachine(nil)
	s.SetLessor(lr)
	if _, err := s.Open(context.Background(), filepath.Join(t.TempDir(), "db"), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	grant, err := protocol.EncodeLeaseGrant(60)
	if err != nil {
		t.Fatalf("EncodeLeaseGrant: %v", err)
	}
	apply := func(index uint64) (sm.Result, error) {
		results := make([]sm.Result, 1)
		err := s.Update(context.Background(), []sm.Entry{{Index: index, Cmd: grant}}, results)
		return results[0], err
	}
	first, err := apply(1)
	if err != nil {
		t.Fatalf("first grant: %v", err)
	}

	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	_, err = apply(2)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if n := lr.Count(); n != 1 {
		t.Errorf("lessor after the failed grant holds %d leases; want 1", n)
	}
	if lr.Has(int64(first.Value) + 1) {
		t.Errorf("the failed grant's lease %d is still held", first.Value+1)
	}

	retry, err := apply(2)
	if err != nil {
		t.Fatalf("retried grant: %v", err)
	}
	if want := first.Value + 1; retry.Value != want {
		t.Errorf("retried grant got lease %d; want %d, the ID the committed attempt grants", retry.Value, want)
	}
}
