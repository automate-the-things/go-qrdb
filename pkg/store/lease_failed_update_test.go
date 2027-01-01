// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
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

// TestPebbleStateMachine_FailedUpdateKeepsUnrelatedLeaseDeadlines checks
// that rolling back a failed Update does not re-measure the deadline of a
// lease the update did not touch: a lease granted 50s into its 60s TTL
// still has at most 10s left after an unrelated put fails to commit.
func TestPebbleStateMachine_FailedUpdateKeepsUnrelatedLeaseDeadlines(t *testing.T) {
	clk := clocktest.New()
	lr := lease.NewLessor(lease.WithClock(clk))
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
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grant}}, results); err != nil {
		t.Fatalf("grant: %v", err)
	}
	id := int64(results[0].Value)
	clk.Advance(50 * time.Second)

	put, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatalf("EncodeMVCCPut: %v", err)
	}
	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	err = s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: put}}, results)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	got, err := lr.TimeToLive(id)
	if err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	if got.RemainingTTL > 10 {
		t.Errorf("lease remaining TTL after an unrelated failed update = %ds; want <= 10s", got.RemainingTTL)
	}
}

// TestPebbleStateMachine_FailedKeepAliveKeepsTheOldDeadline renews a nearly
// expired lease, before any checkpoint, in an Update whose commit fails: the
// renewal changes none of the lease's stored fields, and the rollback must
// still give back the deadline the lease had before it, not the full TTL
// the failed renewal granted.
func TestPebbleStateMachine_FailedKeepAliveKeepsTheOldDeadline(t *testing.T) {
	clk := clocktest.New()
	lr := lease.NewLessor(lease.WithClock(clk))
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
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grant}}, results); err != nil {
		t.Fatalf("grant: %v", err)
	}
	id := int64(results[0].Value)
	clk.Advance(55 * time.Second)

	keepAlive, err := protocol.EncodeLeaseKeepAlive(id)
	if err != nil {
		t.Fatalf("EncodeLeaseKeepAlive: %v", err)
	}
	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	err = s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: keepAlive}}, results)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	got, err := lr.TimeToLive(id)
	if err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	if got.RemainingTTL > 5 {
		t.Errorf("lease remaining TTL after a failed keep-alive = %ds; want <= 5s, the deadline before it", got.RemainingTTL)
	}

	// A keep-alive that commits renews the lease; a later unrelated failed
	// Update keeps that renewal.
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: keepAlive}}, results); err != nil {
		t.Fatalf("keep-alive: %v", err)
	}
	put, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatalf("EncodeMVCCPut: %v", err)
	}
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	err = s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: put}}, results)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if got, err = lr.TimeToLive(id); err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	if got.RemainingTTL < 55 {
		t.Errorf("lease remaining TTL after a committed keep-alive and an unrelated failed update = %ds; want >= 55s", got.RemainingTTL)
	}
}
