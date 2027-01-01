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

package backupschedule

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// newStore returns a store over the production MVCC KV service on an
// in-memory engine, and that service.
func newStore(t *testing.T) (*Store, service.MVCCKVServicer) {
	t.Helper()
	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	require.NoError(t, err)
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	kvs := service.NewMVCCKVService(host, 1)
	store, err := NewStore(kvs)
	require.NoError(t, err)
	return store, kvs
}

// running returns the record a member creates for a slot.
func running(schedule string, due time.Time, member string, token int64) Run {
	return Run{Schedule: schedule, Due: due, Member: member, FencingToken: token, State: StateRunning}
}

// mustCreate creates the records of slots that have none.
func mustCreate(t *testing.T, store *Store, runs ...Run) {
	t.Helper()
	for _, run := range runs {
		created, err := store.Create(t.Context(), run)
		require.NoError(t, err)
		require.True(t, created)
	}
}

func TestStore_CreateOnce(t *testing.T) {
	store, _ := newStore(t)
	due := at(t, "2026-12-27T02:30:00Z")

	const members = 8
	var (
		wg      sync.WaitGroup
		created [members]bool
		errs    [members]error
	)
	for i := range members {
		wg.Go(func() {
			created[i], errs[i] = store.Create(t.Context(), running("nightly", due, strconv.Itoa(i), int64(i+1)))
		})
	}
	wg.Wait()

	winner := -1
	for i := range members {
		require.NoError(t, errs[i])
		if created[i] {
			require.Equal(t, -1, winner, "two members created one slot's record")
			winner = i
		}
	}
	require.NotEqual(t, -1, winner, "no member created the slot's record")

	got, found, err := store.Get(t.Context(), "nightly", due)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, running("nightly", due, strconv.Itoa(winner), int64(winner+1)), got)
}

func TestStore_RoundTrip(t *testing.T) {
	store, kvs := newStore(t)
	due := at(t, "2026-12-27T02:30:00Z")

	_, found, err := store.Get(t.Context(), "nightly", due)
	require.NoError(t, err)
	require.False(t, found)

	first := running("nightly", due, "7", 41)
	mustCreate(t, store, first)
	_, err = kvs.Get(t.Context(), "__sys:backup_runs/nightly/2026-12-27T02:30:00Z")
	require.NoError(t, err, "the record is not at the planned key")

	done := first
	done.State = StateDone
	done.BackupID = "b-1"
	done.Checksum = "sha256:00ff"
	done.Verified = true
	done.VerifiedAt = at(t, "2026-12-27T02:31:07.123456789Z")
	done.Reason = "none"
	updated, err := store.Update(t.Context(), first, done)
	require.NoError(t, err)
	require.True(t, updated)

	// The slot is the same instant in any zone.
	got, found, err := store.Get(t.Context(), "nightly", due.In(time.FixedZone("", -5*3600)))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, done, got)

	// A record read back is accepted as the one to replace.
	deleted := got
	deleted.State = StateDeleted
	updated, err = store.Update(t.Context(), got, deleted)
	require.NoError(t, err)
	require.True(t, updated)
}

// TestStore_UpdateRefusesAStaleRecord is the member that lost its lock: the
// record it read is not the stored one any more, so its result is not written
// over its successor's.
func TestStore_UpdateRefusesAStaleRecord(t *testing.T) {
	store, _ := newStore(t)
	due := at(t, "2026-12-27T02:30:00Z")
	first := running("nightly", due, "1", 10)
	mustCreate(t, store, first)

	taken := running("nightly", due, "2", 20)
	updated, err := store.Update(t.Context(), first, taken)
	require.NoError(t, err)
	require.True(t, updated)

	late := first
	late.State = StateDone
	updated, err = store.Update(t.Context(), first, late)
	require.NoError(t, err)
	require.False(t, updated)

	got, _, err := store.Get(t.Context(), "nightly", due)
	require.NoError(t, err)
	require.Equal(t, taken, got)

	// An update is not a create.
	absent := running("nightly", due.Add(time.Hour), "1", 10)
	updated, err = store.Update(t.Context(), absent, absent)
	require.NoError(t, err)
	require.False(t, updated)
}

func TestStore_ListNewestFirst(t *testing.T) {
	store, _ := newStore(t)
	due := at(t, "2026-12-27T00:00:00Z")
	oldest := running("nightly", due.Add(-24*time.Hour), "1", 1)
	middle := running("nightly", due, "2", 2)
	newest := running("nightly", due.Add(24*time.Hour), "3", 3)
	mustCreate(t, store, middle, newest, oldest,
		// Neighbours in key order, which belong to other schedules.
		running("night", due, "4", 4), running("nightly-2", due, "4", 5), running("nightly0", due, "4", 6))

	for _, tc := range []struct {
		limit int
		want  []Run
	}{
		{0, []Run{newest, middle, oldest}},
		{-1, []Run{newest, middle, oldest}},
		{2, []Run{newest, middle}},
		{9, []Run{newest, middle, oldest}},
	} {
		got, err := store.List(t.Context(), "nightly", tc.limit)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "limit %d", tc.limit)
	}

	got, err := store.List(t.Context(), "weekly", 0)
	require.NoError(t, err)
	require.Empty(t, got)
}

// TestStore_InvalidRunRefused writes nothing for a run no key can hold or
// that no member could have.
func TestStore_InvalidRunRefused(t *testing.T) {
	store, kvs := newStore(t)
	due := at(t, "2026-12-27T02:30:00Z")
	valid := running("nightly", due, "1", 1)

	for _, tc := range []struct {
		name  string
		run   Run
		field string
	}{
		{"no schedule", running("", due, "1", 1), "schedule"},
		{"a schedule among another's records", running("nightly/x", due, "1", 1), "schedule"},
		{"no due time", running("nightly", time.Time{}, "1", 1), "due"},
		{"no state", Run{Schedule: "nightly", Due: due}, "state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, createErr := store.Create(t.Context(), tc.run)
			_, prevErr := store.Update(t.Context(), tc.run, valid)
			_, nextErr := store.Update(t.Context(), valid, tc.run)
			for _, err := range []error{createErr, prevErr, nextErr} {
				var refused *runError
				require.ErrorAs(t, err, &refused)
				require.Equal(t, tc.field, refused.field)
				require.ErrorContains(t, err, "invalid "+tc.field)
			}
		})
	}

	_, err := store.Update(t.Context(), valid, running("nightly", due.Add(time.Hour), "1", 1))
	require.ErrorContains(t, err, "invalid key", "an update moved a record to another slot")
	_, _, err = store.Get(t.Context(), "", due)
	require.ErrorContains(t, err, "invalid schedule")
	_, err = store.List(t.Context(), "", 0)
	require.ErrorContains(t, err, "invalid schedule")

	keys, err := kvs.List(t.Context(), runKeyPrefix)
	require.NoError(t, err)
	require.Empty(t, keys)
}

// TestStore_UnreadableRecordFails reports a record it cannot trust instead of
// leaving it out.
func TestStore_UnreadableRecordFails(t *testing.T) {
	due := at(t, "2026-12-27T02:30:00Z")
	const key = "__sys:backup_runs/nightly/2026-12-27T02:30:00Z"
	for name, value := range map[string]string{
		"not a record":     `{`,
		"unknown state":    `{"schedule":"nightly","due":"2026-12-27T02:30:00Z","state":"paused"}`,
		"another schedule": `{"schedule":"weekly","due":"2026-12-27T02:30:00Z","state":"done"}`,
		"another slot":     `{"schedule":"nightly","due":"2026-12-26T02:30:00Z","state":"done"}`,
	} {
		t.Run(name, func(t *testing.T) {
			store, kvs := newStore(t)
			mustCreate(t, store, running("nightly", due.Add(24*time.Hour), "1", 1))
			require.NoError(t, kvs.Put(t.Context(), key, []byte(value)))

			_, found, err := store.Get(t.Context(), "nightly", due)
			require.Error(t, err)
			require.False(t, found)
			runs, err := store.List(t.Context(), "nightly", 0)
			require.Error(t, err)
			require.Nil(t, runs)
		})
	}
}

// failingKV answers every call with err.
type failingKV struct{ err error }

func (f failingKV) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, f.err }

func (f failingKV) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, f.err
}

func (f failingKV) Range(context.Context, []byte, []byte, ...lock.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return nil, 0, 0, f.err
}

// TestStore_NoGuardedWriteRefused is a store that cannot write conditionally:
// the caller gets the typed refusal, which also says nothing was written.
func TestStore_NoGuardedWriteRefused(t *testing.T) {
	run := running("nightly", at(t, "2026-12-27T02:30:00Z"), "1", 1)
	_, openErr := NewStore(nil)

	store, err := NewStore(failingKV{err: kvstore.ErrAtomicWriteUnsupported})
	require.NoError(t, err)
	created, createErr := store.Create(t.Context(), run)
	require.False(t, created)
	updated, updateErr := store.Update(t.Context(), run, run)
	require.False(t, updated)

	for _, err := range []error{openErr, createErr, updateErr} {
		var refused *storeError
		require.ErrorAs(t, err, &refused)
		require.ErrorIs(t, err, kvstore.ErrAtomicWriteUnsupported)
		require.ErrorIs(t, err, kvstore.ErrNotApplied)
	}
}

// TestStore_ReadErrorIsNotAbsence keeps a failed read apart from a slot with
// no record.
func TestStore_ReadErrorIsNotAbsence(t *testing.T) {
	cause := errors.New("no leader")
	store, err := NewStore(failingKV{err: cause})
	require.NoError(t, err)

	_, _, err = store.Get(t.Context(), "nightly", at(t, "2026-12-27T02:30:00Z"))
	require.ErrorIs(t, err, cause)
	require.ErrorContains(t, err, "read a run record: no leader")
	_, err = store.List(t.Context(), "nightly", 0)
	require.ErrorIs(t, err, cause)
}
