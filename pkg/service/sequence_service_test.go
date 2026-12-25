// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestSequenceService returns a SequenceService and the fakeCatalogStore
// backing it (see table_service_test.go for fakeCatalogStore).
func newTestSequenceService() (*SequenceService, *fakeCatalogStore) {
	store := newFakeCatalogStore()
	return NewSequenceService(store, store), store
}

func TestSequenceService_Allocate_StartsAtOne(t *testing.T) {
	svc, _ := newTestSequenceService()
	first, _, err := svc.Allocate(context.Background(), "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first)
}

func TestSequenceService_Allocate_Sequential(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	first, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	second, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	third, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)

	assert.Equal(t, []uint64{1, 2, 3}, []uint64{first, second, third})
}

func TestSequenceService_Allocate_ContiguousBlockForNGreaterThanOne(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	first, _, err := svc.Allocate(ctx, "db", "seq", 5)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first)

	peek, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(5), peek, "a block of 5 must advance the counter by exactly 5")

	next, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(6), next, "the next allocation must not overlap the previous block")
}

func TestSequenceService_Allocate_DistinctSequencesIndependent(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	a, _, err := svc.Allocate(ctx, "db", "seq_a", 1)
	require.NoError(t, err)
	b, _, err := svc.Allocate(ctx, "db", "seq_b", 1)
	require.NoError(t, err)

	assert.Equal(t, uint64(1), a)
	assert.Equal(t, uint64(1), b)
}

func TestSequenceService_Allocate_InvalidCount(t *testing.T) {
	svc, _ := newTestSequenceService()
	_, _, err := svc.Allocate(context.Background(), "db", "seq", 0)
	var e *SequenceInvalidCountError
	require.ErrorAs(t, err, &e)
}

func TestSequenceService_Allocate_Validation(t *testing.T) {
	svc, _ := newTestSequenceService()

	_, _, err := svc.Allocate(context.Background(), "", "seq", 1)
	var emptyDB *SequenceEmptyDatabaseError
	assert.ErrorAs(t, err, &emptyDB)

	_, _, err = svc.Allocate(context.Background(), "db", "", 1)
	var emptyName *SequenceEmptyNameError
	assert.ErrorAs(t, err, &emptyName)
}

// TestSequenceService_Allocate_AbsentKeyCreateRace exercises "modRev == 0
// means absent" on a brand-new sequence: a forced conflict on the very
// first attempt simulates a concurrent allocator winning the race to
// create the counter key. The retry must re-read (observe the winner's
// committed value) and compute a fresh, non-overlapping block rather than
// retrying its stale candidate -- so no two Allocate calls ever return
// overlapping ranges even when the underlying key started out absent.
func TestSequenceService_Allocate_AbsentKeyCreateRace(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	store.forceConflicts = 1
	first, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first)

	second, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), second)
	assert.NotEqual(t, first, second, "a losing race on an absent key must never produce a duplicate allocation")
}

func TestSequenceService_Allocate_RetryThenSucceed(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	store.forceConflicts = 3
	first, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first)
	assert.Equal(t, 4, store.executeCallsSnapshot())
}

func TestSequenceService_Allocate_RetryExhausted(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	store.forceConflicts = 1000
	_, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.Error(t, err)

	var conflict *SequenceConflictError
	require.ErrorAs(t, err, &conflict)
	assert.Equal(t, "db", conflict.Database)
	assert.Equal(t, "seq", conflict.Name)
	assert.Equal(t, catalogCASMaxAttempts, store.executeCallsSnapshot())
}

func TestSequenceService_Allocate_ReadError(t *testing.T) {
	svc, store := newTestSequenceService()
	store.injectGetRevisionErr = &ReadError{Err: errors.New("boom")}

	_, _, err := svc.Allocate(context.Background(), "db", "seq", 1)
	require.Error(t, err)
	assert.Equal(t, 0, store.executeCallsSnapshot(), "a non-conflict read error must not be retried")
}

func TestSequenceService_Allocate_ExecuteError(t *testing.T) {
	svc, store := newTestSequenceService()
	store.injectExecuteErr = errors.New("propose failed")

	_, _, err := svc.Allocate(context.Background(), "db", "seq", 1)
	require.Error(t, err)
	assert.Equal(t, 1, store.executeCallsSnapshot(), "a non-conflict execute error must not be retried")
}

func TestSequenceService_Peek_FreshSequenceIsZero(t *testing.T) {
	svc, _ := newTestSequenceService()
	v, err := svc.Peek(context.Background(), "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), v)
}

func TestSequenceService_Peek_ReflectsAllocations(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 3)
	require.NoError(t, err)

	v, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), v)
}

func TestSequenceService_Peek_ReadError(t *testing.T) {
	svc, store := newTestSequenceService()
	store.injectGetRevisionErr = &ReadError{Err: errors.New("boom")}

	_, err := svc.Peek(context.Background(), "db", "seq")
	require.Error(t, err)
}

func TestSequenceService_Peek_Validation(t *testing.T) {
	svc, _ := newTestSequenceService()
	_, err := svc.Peek(context.Background(), "", "seq")
	var e *SequenceEmptyDatabaseError
	assert.ErrorAs(t, err, &e)
}

func TestSequenceService_Advance_RaisesFromZero(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	require.NoError(t, svc.Advance(ctx, "db", "seq", 100))
	v, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(100), v)
}

func TestSequenceService_Advance_Monotonic(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	require.NoError(t, svc.Advance(ctx, "db", "seq", 10))
	require.NoError(t, svc.Advance(ctx, "db", "seq", 50))
	v, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(50), v)
}

func TestSequenceService_Advance_NoOpWhenAlreadyAhead(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	require.NoError(t, svc.Advance(ctx, "db", "seq", 50))
	before := store.executeCallsSnapshot()

	require.NoError(t, svc.Advance(ctx, "db", "seq", 10))
	assert.Equal(t, before, store.executeCallsSnapshot(), "advancing to a value already reached must not propose anything")

	v, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(50), v, "advancing backward must never lower the counter")
}

func TestSequenceService_Advance_ThenAllocateContinuesFromAdvancedValue(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	require.NoError(t, svc.Advance(ctx, "db", "seq", 100))
	next, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(101), next)
}

func TestSequenceService_Advance_Validation(t *testing.T) {
	svc, _ := newTestSequenceService()
	err := svc.Advance(context.Background(), "db", "", 1)
	var e *SequenceEmptyNameError
	assert.ErrorAs(t, err, &e)
}

func TestSequenceService_Advance_RetryExhausted(t *testing.T) {
	svc, store := newTestSequenceService()
	store.forceConflicts = 1000
	err := svc.Advance(context.Background(), "db", "seq", 5)
	var conflict *SequenceConflictError
	require.ErrorAs(t, err, &conflict)
}

func TestSequenceService_Reset_ReturnsToZero(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 5)
	require.NoError(t, err)

	require.NoError(t, svc.Reset(ctx, "db", "seq"))
	v, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), v)
}

func TestSequenceService_Reset_NoOpWhenAlreadyZero(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	before := store.executeCallsSnapshot()
	require.NoError(t, svc.Reset(ctx, "db", "seq"))
	assert.Equal(t, before, store.executeCallsSnapshot(), "resetting an already-zero (never allocated) sequence must not propose anything")
}

func TestSequenceService_Reset_ThenAllocateStartsOverAtOne(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 10)
	require.NoError(t, err)
	require.NoError(t, svc.Reset(ctx, "db", "seq"))

	first, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first)
}

func TestSequenceService_Reset_Validation(t *testing.T) {
	svc, _ := newTestSequenceService()
	err := svc.Reset(context.Background(), "", "seq")
	var e *SequenceEmptyDatabaseError
	assert.ErrorAs(t, err, &e)
}

func TestSequenceService_Reset_RetryExhausted(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()
	_, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)

	store.forceConflicts = 1000
	err = svc.Reset(ctx, "db", "seq")
	var conflict *SequenceConflictError
	require.ErrorAs(t, err, &conflict)
}

// ---------------------------------------------------------------------------
// Delete -- the teardown verb (go-qrdb#411)
// ---------------------------------------------------------------------------

// TestSequenceService_Delete_ReclaimsTheCounterKey is the distinction that
// justifies Delete existing at all: Reset writes a zero counter and leaves
// the key in the store forever, Delete removes it. Both leave the same
// observable sequence state, so the key itself is what has to be asserted.
func TestSequenceService_Delete_ReclaimsTheCounterKey(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()
	key := tableSequenceKey("db", "seq")

	_, _, err := svc.Allocate(ctx, "db", "seq", 5)
	require.NoError(t, err)
	_, err = store.Get(ctx, key)
	require.NoError(t, err, "allocating must have created the counter key")

	require.NoError(t, svc.Delete(ctx, "db", "seq"))

	_, err = store.Get(ctx, key)
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound, "Delete must remove the counter key, not zero it")
}

// TestSequenceService_Reset_LeavesTheCounterKeyBehind is the control for the
// test above, and the measured reason DropCollection could not have been
// fixed by calling Reset.
func TestSequenceService_Reset_LeavesTheCounterKeyBehind(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()
	key := tableSequenceKey("db", "seq")

	_, _, err := svc.Allocate(ctx, "db", "seq", 5)
	require.NoError(t, err)
	require.NoError(t, svc.Reset(ctx, "db", "seq"))

	raw, err := store.Get(ctx, key)
	require.NoError(t, err, "Reset is defined to zero the counter, not reclaim it")
	assert.Equal(t, uint64(0), decodeSequenceCounter(raw))
}

func TestSequenceService_Delete_ThenAllocateStartsOverAtOne(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 10)
	require.NoError(t, err)
	require.NoError(t, svc.Delete(ctx, "db", "seq"))

	first, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first, "a deleted sequence materializes fresh on next use")

	peek, err := svc.Peek(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), peek)
}

// TestSequenceService_Delete_AbsentSequenceIsSuccess pins the contract half
// of the doc comment: not-found is success. A teardown interrupted partway
// through is completed by re-issuing it, and the re-issue necessarily
// re-deletes what the first attempt removed -- so an error here would wedge
// every retry short of the step that follows it.
func TestSequenceService_Delete_AbsentSequenceIsSuccess(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	before := store.executeCallsSnapshot()
	require.NoError(t, svc.Delete(ctx, "db", "never-allocated"))
	assert.Equal(t, before, store.executeCallsSnapshot(), "an absent sequence is already the replicated state; deleting one must propose nothing")
}

func TestSequenceService_Delete_IsIdempotent(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 3)
	require.NoError(t, err)

	require.NoError(t, svc.Delete(ctx, "db", "seq"))
	require.NoError(t, svc.Delete(ctx, "db", "seq"), "a re-issued teardown must succeed over an already-deleted sequence")
	require.NoError(t, svc.Delete(ctx, "db", "seq"))
}

func TestSequenceService_Delete_DistinctSequencesUnaffected(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq_a", 4)
	require.NoError(t, err)
	_, _, err = svc.Allocate(ctx, "db", "seq_b", 7)
	require.NoError(t, err)
	_, _, err = svc.Allocate(ctx, "other", "seq_a", 9)
	require.NoError(t, err)

	require.NoError(t, svc.Delete(ctx, "db", "seq_a"))

	b, err := svc.Peek(ctx, "db", "seq_b")
	require.NoError(t, err)
	assert.Equal(t, uint64(7), b, "deleting one sequence must not disturb a sibling in the same database")

	otherA, err := svc.Peek(ctx, "other", "seq_a")
	require.NoError(t, err)
	assert.Equal(t, uint64(9), otherA, "sequence names are scoped per database")
}

func TestSequenceService_Delete_Validation(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	var emptyDB *SequenceEmptyDatabaseError
	assert.ErrorAs(t, svc.Delete(ctx, "", "seq"), &emptyDB)

	var emptyName *SequenceEmptyNameError
	assert.ErrorAs(t, svc.Delete(ctx, "db", ""), &emptyName)
}

// TestSequenceService_Delete_RetryThenSucceed shows the delete carries the
// same compare-and-swap guard every other mutation does: a lost race is
// retried against a freshly read ModRevision rather than blindly reapplied.
func TestSequenceService_Delete_RetryThenSucceed(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)

	store.forceConflicts = 2
	require.NoError(t, svc.Delete(ctx, "db", "seq"))

	_, err = store.Get(ctx, tableSequenceKey("db", "seq"))
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound)
}

func TestSequenceService_Delete_RetryExhausted(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)

	store.forceConflicts = 1000
	var conflict *SequenceConflictError
	require.ErrorAs(t, svc.Delete(ctx, "db", "seq"), &conflict)
}

func TestSequenceService_Delete_ReadError(t *testing.T) {
	svc, store := newTestSequenceService()
	sentinel := errors.New("boom")
	store.injectGetRevisionErr = sentinel

	require.ErrorIs(t, svc.Delete(context.Background(), "db", "seq"), sentinel)
}

func TestSequenceService_Delete_ExecuteError(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)

	sentinel := errors.New("boom")
	store.injectExecuteErr = sentinel
	require.ErrorIs(t, svc.Delete(ctx, "db", "seq"), sentinel)
}

func TestEncodeDecodeSequenceCounter(t *testing.T) {
	assert.Equal(t, uint64(0), decodeSequenceCounter(nil))
	assert.Equal(t, uint64(0), decodeSequenceCounter([]byte{1, 2, 3}))
	assert.Equal(t, uint64(42), decodeSequenceCounter(encodeSequenceCounter(42)))
}

// TestValueSequenceService_ConcurrentAllocateIsUnique: over a dedicated
// store (value compare-and-swap, no transaction layer) concurrent Allocate
// calls hand out each value once, and Delete then Allocate restarts at 1.
func TestValueSequenceService_ConcurrentAllocateIsUnique(t *testing.T) {
	ctx := context.Background()
	seq := NewValueSequenceService(newDedicatedStoreKV(t))

	const n = 64
	got := make([]uint64, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for {
				got[i], _, errs[i] = seq.Allocate(ctx, "db", "s", 1)
				if _, conflict := errs[i].(*SequenceConflictError); !conflict {
					return
				}
			}
		}(i)
	}
	wg.Wait()

	seen := make(map[uint64]bool, n)
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("Allocate %d: %v", i, errs[i])
		}
		if seen[got[i]] {
			t.Fatalf("value %d allocated twice", got[i])
		}
		seen[got[i]] = true
	}
	if peek, err := seq.Peek(ctx, "db", "s"); err != nil || peek != n {
		t.Fatalf("Peek = %d, %v; want %d", peek, err, n)
	}

	if err := seq.Delete(ctx, "db", "s"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := seq.Delete(ctx, "db", "s"); err != nil {
		t.Fatalf("Delete of an absent sequence: %v", err)
	}
	if first, _, err := seq.Allocate(ctx, "db", "s", 1); err != nil || first != 1 {
		t.Fatalf("Allocate after Delete = %d, %v; want 1", first, err)
	}
}

// ---------------------------------------------------------------------------
// Epoch fencing (go-qrdb#547)
//
// SequenceServicer.Reset advances an epoch in the same compare-and-swap that
// zeroes the counter; Allocate reports the epoch a block was reserved under
// and Epoch reads the current one, so a caller caching a block can tell it
// has gone stale. See the SequenceServicer doc comment.
// ---------------------------------------------------------------------------

func TestSequenceService_Allocate_FreshSequenceIsEpochZero(t *testing.T) {
	svc, _ := newTestSequenceService()
	first, epoch, err := svc.Allocate(context.Background(), "db", "seq", 4)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first)
	assert.Equal(t, uint64(0), epoch)
}

func TestSequenceService_Reset_AdvancesEpoch(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, before, err := svc.Allocate(ctx, "db", "seq", 4)
	require.NoError(t, err)
	require.NoError(t, svc.Reset(ctx, "db", "seq"))

	epoch, err := svc.Epoch(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, before+1, epoch)

	first, after, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first, "the counter restarts")
	assert.Equal(t, epoch, after, "a post-reset block is reserved under the advanced epoch")
}

func TestSequenceService_Reset_EveryResetAdvancesEpoch(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	for want := uint64(1); want <= 3; want++ {
		_, _, err := svc.Allocate(ctx, "db", "seq", 2)
		require.NoError(t, err)
		require.NoError(t, svc.Reset(ctx, "db", "seq"))
		epoch, err := svc.Epoch(ctx, "db", "seq")
		require.NoError(t, err)
		assert.Equal(t, want, epoch)
	}
}

func TestSequenceService_Reset_ZeroCounterKeepsEpoch(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 2)
	require.NoError(t, err)
	require.NoError(t, svc.Reset(ctx, "db", "seq"))
	calls := store.executeCallsSnapshot()

	require.NoError(t, svc.Reset(ctx, "db", "seq"))
	assert.Equal(t, calls, store.executeCallsSnapshot(), "resetting a zero counter proposes nothing")
	epoch, err := svc.Epoch(ctx, "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), epoch, "nothing was reserved since the last reset, so there is nothing to fence")
}

func TestSequenceService_Advance_KeepsEpoch(t *testing.T) {
	svc, _ := newTestSequenceService()
	ctx := context.Background()

	_, _, err := svc.Allocate(ctx, "db", "seq", 2)
	require.NoError(t, err)
	require.NoError(t, svc.Reset(ctx, "db", "seq"))
	require.NoError(t, svc.Advance(ctx, "db", "seq", 100))

	first, epoch, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(101), first)
	assert.Equal(t, uint64(1), epoch, "Advance raises the counter without fencing anything")
}

func TestSequenceService_Epoch_FreshSequenceIsZero(t *testing.T) {
	svc, _ := newTestSequenceService()
	epoch, err := svc.Epoch(context.Background(), "db", "seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), epoch)
}

func TestSequenceService_Epoch_ReadError(t *testing.T) {
	svc, store := newTestSequenceService()
	store.injectGetRevisionErr = &ReadError{Err: errors.New("boom")}

	_, err := svc.Epoch(context.Background(), "db", "seq")
	var readErr *ReadError
	assert.ErrorAs(t, err, &readErr)
}

func TestSequenceService_Epoch_Validation(t *testing.T) {
	svc, _ := newTestSequenceService()

	_, err := svc.Epoch(context.Background(), "", "seq")
	var dbErr *SequenceEmptyDatabaseError
	assert.ErrorAs(t, err, &dbErr)

	_, err = svc.Epoch(context.Background(), "db", "")
	var nameErr *SequenceEmptyNameError
	assert.ErrorAs(t, err, &nameErr)
}

// TestSequenceService_CounterOnlyValueKeepsCounting pins the read of the
// 8-byte counter-only value earlier releases wrote: it is that counter at
// epoch 0, so allocation continues past it instead of restarting at 1 and
// handing out values -- table IDs among them -- a second time.
func TestSequenceService_CounterOnlyValueKeepsCounting(t *testing.T) {
	svc, store := newTestSequenceService()
	ctx := context.Background()
	store.put(tableSequenceKey("db", "seq"), encodeSequenceCounter(41))

	first, epoch, err := svc.Allocate(ctx, "db", "seq", 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), first)
	assert.Equal(t, uint64(0), epoch)

	data, err := store.Get(ctx, tableSequenceKey("db", "seq"))
	require.NoError(t, err)
	assert.Len(t, data, sequenceStateSize, "the next write stores the full state")
}

func TestSequenceState_EncodeDecodeRoundTrip(t *testing.T) {
	for _, s := range []sequenceState{{}, {counter: 7}, {epoch: 3}, {counter: 1 << 60, epoch: 1<<63 + 5}} {
		assert.Equal(t, s, decodeSequenceState(s.encode()))
	}
}

func TestSequenceState_EncodeLeadsWithTheCounter(t *testing.T) {
	enc := sequenceState{counter: 9, epoch: 4}.encode()
	assert.Equal(t, uint64(9), decodeSequenceCounter(enc),
		"a reader of the counter-only format sees the counter, not the epoch")
}

func TestDecodeSequenceState_ShortValues(t *testing.T) {
	assert.Equal(t, sequenceState{}, decodeSequenceState(nil))
	assert.Equal(t, sequenceState{}, decodeSequenceState([]byte{1, 2, 3}))
	assert.Equal(t, sequenceState{counter: 12}, decodeSequenceState(append(encodeSequenceCounter(12), 0xff)))
}

func TestSequenceState_Reset(t *testing.T) {
	next, changed := sequenceState{counter: 5, epoch: 2}.reset()
	assert.True(t, changed)
	assert.Equal(t, sequenceState{counter: 0, epoch: 3}, next)

	next, changed = sequenceState{counter: 0, epoch: 2}.reset()
	assert.False(t, changed)
	assert.Equal(t, sequenceState{counter: 0, epoch: 2}, next)
}
