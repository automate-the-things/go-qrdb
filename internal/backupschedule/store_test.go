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
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

const nightly = "nightly"

func mustPut(t *testing.T, s *runStore, c *claim, r run) {
	t.Helper()
	if err := s.put(t.Context(), c, &r); err != nil {
		t.Fatalf("put %s %s %s: %v", r.Schedule, r.Kind, r.Due, err)
	}
}

// mustSeed writes runs under c, many in one batch.
func mustSeed(t *testing.T, c *claim, runs []run) {
	t.Helper()
	writes := make([]kvstore.KV, 0, len(runs))
	for i := range runs {
		key, err := runKey(runs[i].Schedule, runs[i].Kind, runs[i].Due)
		if err != nil {
			t.Fatalf("runKey: %v", err)
		}
		value, err := encodeRun(&runs[i])
		if err != nil {
			t.Fatalf("encodeRun: %v", err)
		}
		writes = append(writes, kvstore.KV{Key: key, Value: value})
	}
	for batch := range slices.Chunk(writes, removeBatch) {
		if err := c.write(t.Context(), batch); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
}

func mustList(t *testing.T, s *runStore, schedule string, kind runKind) []run {
	t.Helper()
	runs, err := s.list(t.Context(), schedule, kind)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	return runs
}

// A member that lost its claim and does not know it yet writes and removes no
// record.
func TestStore_WriteAfterLostClaimChangesNothing(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)
		lost := takeCapture(t, s, "a")
		alsoLost := &claim{ // the same holding, as a second write in flight sees it
			kv: lost.kv, clk: lost.clk, name: lost.name, rec: lost.rec, stored: lost.stored,
		}
		mustPut(t, s, lost, run{Schedule: nightly, Kind: runCapture, Due: slot(0), State: runRunning, Attempts: 1})

		holder := takeOver(t, s, "b")
		mustPut(t, s, holder, run{Schedule: nightly, Kind: runCapture, Due: slot(0), State: runDone, Attempts: 2})
		want := mustList(t, s, nightly, runCapture)

		late := run{Schedule: nightly, Kind: runCapture, Due: slot(0), State: runFailed}
		wantLost(t, s.put(t.Context(), lost, &late), "b")
		key, err := runKey(nightly, runCapture, slot(0))
		if err != nil {
			t.Fatalf("runKey: %v", err)
		}
		wantLost(t, alsoLost.write(t.Context(), []kvstore.KV{{Key: key, Delete: true}}), "b")

		if got := mustList(t, s, nightly, runCapture); !reflect.DeepEqual(got, want) {
			t.Fatalf("records = %+v, want %+v", got, want)
		}
		if err := holder.beat(t.Context()); err != nil {
			t.Fatalf("the holder's beat: %v", err)
		}
	})
}

func TestStore_RoundTripNewestFirst(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)
		c := takeCapture(t, s, "a")
		full := func(n int) run {
			return run{
				Schedule: nightly, Kind: runCapture, Due: slot(n), State: runFailed,
				Shards: []runShard{{ID: 1, Kind: shardSystem}, {ID: 1001, Kind: shardDatabase}},
				Captures: []capture{{
					BackupID: "backup-1", Member: "a", Shards: []uint64{1}, Checksum: "ab12",
					Started: slot(n), Ended: slot(n).Add(1500 * time.Millisecond), State: captureVerified,
				}, {
					BackupID: "backup-2", Member: "b", Shards: []uint64{1001}, State: captureWriting,
				}},
				Reason: "capture", Attempts: 3, Missed: 2,
			}
		}
		// Written out of order, over a change of year.
		order := []int{1, 60 * 24 * 40, 0, 60}
		for _, n := range order {
			mustPut(t, s, c, full(n))
		}
		// Neighbours that the list must not mix in.
		mustPut(t, s, c, run{Schedule: nightly + "-2", Kind: runCapture, Due: slot(5), State: runDone})
		mustPut(t, s, c, run{Schedule: nightly, Kind: runVerify, Due: slot(5), State: runDone})

		got := mustList(t, s, nightly, runCapture)
		slices.SortFunc(order, func(a, b int) int { return b - a })
		want := make([]run, 0, len(order))
		for _, n := range order {
			want = append(want, full(n))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("list = %+v, want %+v", got, want)
		}

		// The same slot named in another zone is the same record, and a second
		// write replaces it.
		changed := full(60)
		changed.State, changed.Reason = runDone, ""
		zoned := changed
		zoned.Due = changed.Due.In(time.FixedZone("east", 2*60*60))
		mustPut(t, s, c, zoned)
		one, found, err := s.get(t.Context(), nightly, runCapture, zoned.Due)
		if err != nil || !found {
			t.Fatalf("get = %t, %v, want the record", found, err)
		}
		if !reflect.DeepEqual(one, changed) {
			t.Fatalf("get = %+v, want %+v", one, changed)
		}
		if n := len(mustList(t, s, nightly, runCapture)); n != len(order) {
			t.Fatalf("%d records after a replacement, want %d", n, len(order))
		}
		if _, found, err := s.get(t.Context(), nightly, runCapture, slot(2)); err != nil || found {
			t.Fatalf("get of an absent record = %t, %v", found, err)
		}
	})
}

func TestStore_OldRecordsRemoved(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)
		c := takeCapture(t, s, "a")

		// The oldest slots: one per capture state, all but the deleted one
		// possibly at the destination still.
		atDestination := []captureState{captureWriting, captureWritten, captureVerified, captureAltered, captureDeleting}
		var seed []run
		add := func(n int, captures ...capture) {
			seed = append(seed, run{Schedule: nightly, Kind: runCapture, Due: slot(n), State: runDone, Captures: captures})
		}
		next := 0
		for _, state := range atDestination {
			add(next, capture{BackupID: "gone", State: captureDeleted}, capture{BackupID: "kept", State: state})
			next++
		}
		const tooMany = removeBatch + 20
		firstFinished := next
		add(next, capture{BackupID: "gone", State: captureDeleted})
		for next++; next < firstFinished+maxFinishedRuns+tooMany; next++ {
			add(next)
		}
		mustSeed(t, c, seed)
		mustPut(t, s, c, run{Schedule: nightly, Kind: runVerify, Due: slot(0), State: runDone})

		removed, err := s.removeOld(t.Context(), c, nightly, runCapture)
		if err != nil || removed != tooMany {
			t.Fatalf("removeOld = %d, %v, want %d", removed, err, tooMany)
		}
		got := mustList(t, s, nightly, runCapture)
		if len(got) != maxFinishedRuns+len(atDestination) {
			t.Fatalf("%d records are left, want %d", len(got), maxFinishedRuns+len(atDestination))
		}
		for i := range maxFinishedRuns {
			if want := slot(next - 1 - i); !got[i].Due.Equal(want) {
				t.Fatalf("record %d is of slot %s, want %s", i, got[i].Due, want)
			}
		}
		for i, r := range got[maxFinishedRuns:] {
			if want := slot(len(atDestination) - 1 - i); !r.Due.Equal(want) || !r.holdsCapture() {
				t.Fatalf("an old record is left that holds no capture: %+v", r)
			}
		}
		if n := len(mustList(t, s, nightly, runVerify)); n != 1 {
			t.Fatalf("%d records of the other kind, want 1", n)
		}
		if removed, err := s.removeOld(t.Context(), c, nightly, runCapture); err != nil || removed != 0 {
			t.Fatalf("second removeOld = %d, %v, want 0", removed, err)
		}

		// A member that lost the claim removes nothing.
		mustPut(t, s, c, run{Schedule: nightly, Kind: runCapture, Due: slot(next), State: runDone})
		takeOver(t, s, "b")
		if removed, err := s.removeOld(t.Context(), c, nightly, runCapture); removed != 0 {
			t.Fatalf("removeOld without the claim = %d, %v", removed, err)
		} else {
			wantLost(t, err, "b")
		}
		if n := len(mustList(t, s, nightly, runCapture)); n != len(got)+1 {
			t.Fatalf("%d records, want %d", n, len(got)+1)
		}
	})
}

// scanHookStore calls afterScan after each scan, before the scan's caller acts
// on what it read.
type scanHookStore struct {
	guardedStore
	afterScan func()
}

func (*scanHookStore) HasGuardedBatch() bool { return true }

func (h *scanHookStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if err := h.guardedStore.Scan(ctx, prefix, fn); err != nil {
		return err
	}
	if h.afterScan != nil {
		h.afterScan()
	}
	return nil
}

// finishedRuns returns n runs of consecutive slots that hold no capture.
func finishedRuns(n int) []run {
	runs := make([]run, n)
	for i := range runs {
		runs[i] = run{Schedule: nightly, Kind: runCapture, Due: slot(i), State: runDone}
	}
	return runs
}

// A run picked for removal that gains a capture before the delete is kept, and
// the other old runs are still removed.
func TestStore_RunThatGainsACaptureIsKept(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		hooked := &scanHookStore{guardedStore: mustStore(t, kv).kv}
		s := mustStore(t, hooked)
		c := takeCapture(t, s, "a")
		// Two batches of old runs; the run that changes is in the second.
		const old = removeBatch + 20
		mustSeed(t, c, finishedRuns(maxFinishedRuns+old))

		gained := run{
			Schedule: nightly, Kind: runCapture, Due: slot(0), State: runRunning,
			Captures: []capture{{BackupID: "late", State: captureWriting}},
		}
		hooked.afterScan = func() {
			hooked.afterScan = nil
			mustPut(t, s, c, gained)
		}
		removed, err := s.removeOld(t.Context(), c, nightly, runCapture)
		if err != nil || removed != old-1 {
			t.Fatalf("removeOld = %d, %v, want %d", removed, err, old-1)
		}
		got, found, err := s.get(t.Context(), nightly, runCapture, gained.Due)
		if err != nil || !found {
			t.Fatalf("the run that gained a capture: found %t, %v, want it kept", found, err)
		}
		if !reflect.DeepEqual(got, gained) {
			t.Fatalf("the run that gained a capture = %+v, want %+v", got, gained)
		}
		if n := len(mustList(t, s, nightly, runCapture)); n != maxFinishedRuns+1 {
			t.Fatalf("%d records are left, want %d", n, maxFinishedRuns+1)
		}
	})
}

// A removal whose picked record changes after every scan gives up, says that
// nothing was removed, and leaves every record.
func TestStore_RemovalOfAChangingRunGivesUp(t *testing.T) {
	hooked := &scanHookStore{guardedStore: newFaultyStore()}
	s := mustStore(t, hooked)
	c := takeCapture(t, s, "a")
	runs := finishedRuns(maxFinishedRuns + 1)
	mustSeed(t, c, runs)

	scans := 0
	changing := runs[0]
	hooked.afterScan = func() {
		scans++
		changing.Attempts = scans
		mustPut(t, s, c, changing)
	}
	removed, err := s.removeOld(t.Context(), c, nightly, runCapture)
	hooked.afterScan = nil
	if removed != 0 || !errors.Is(err, kvstore.ErrNotApplied) {
		t.Fatalf("removeOld = %d, %v, want 0 and %v", removed, err, kvstore.ErrNotApplied)
	}
	if scans != maxRemoveScans {
		t.Fatalf("%d scans, want %d", scans, maxRemoveScans)
	}
	if n := len(mustList(t, s, nightly, runCapture)); n != len(runs) {
		t.Fatalf("%d records are left, want %d", n, len(runs))
	}
	// The claim is still held, and the next removal does the work.
	if removed, err := s.removeOld(t.Context(), c, nightly, runCapture); err != nil || removed != 1 {
		t.Fatalf("next removeOld = %d, %v, want 1", removed, err)
	}
}

// silentStore offers every method and cannot say that the batch is atomic.
type silentStore struct{ guardedStore }

// denyingStore says that the store under it has no guarded batch.
type denyingStore struct{ guardedStore }

func (denyingStore) HasGuardedBatch() bool { return false }

func TestStore_WithoutGuardedBatchRefused(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		full := mustStore(t, kv).kv
		for name, refused := range map[string]kvstore.KVStore{
			"no store":             nil,
			"no guarded batch":     struct{ kvstore.KVStore }{kv},
			"does not report it":   silentStore{full},
			"reports it as absent": denyingStore{full},
			"memory":               kvstore.NewMemoryKVStore(),
		} {
			s, err := newRunStore(refused)
			var unsupported *kvstore.GuardedBatchUnsupportedError
			if s != nil || !errors.As(err, &unsupported) {
				t.Errorf("%s: newRunStore = %v, %v, want a *kvstore.GuardedBatchUnsupportedError", name, s, err)
			}
		}

		// What the store relies on: a guard that does not hold is an answer,
		// not an error, and nothing of the batch is written.
		applied, err := full.PutAllIfAllUnchanged(t.Context(),
			[]kvstore.Guard{{Key: claimCapture.key(), Value: []byte("nobody")}},
			[]kvstore.KV{{Key: runPrefix + "a", Value: []byte("1")}, {Key: runPrefix + "b", Value: []byte("2")}})
		if applied || err != nil {
			t.Fatalf("a batch whose guard does not hold = %t, %v, want false and no error", applied, err)
		}
		if err := full.Scan(t.Context(), runPrefix, func(key string, _ []byte) error {
			t.Errorf("%s was written", key)
			return nil
		}); err != nil {
			t.Fatalf("Scan: %v", err)
		}
	})
}

func TestStore_InvalidRecordsRefused(t *testing.T) {
	s := mustStore(t, newFaultyStore())
	c := takeCapture(t, s, "a")
	valid := func() run {
		return run{Schedule: nightly, Kind: runCapture, Due: slot(0), State: runDone}
	}
	for name, change := range map[string]func(r *run){
		"no schedule":           func(r *run) { r.Schedule = "" },
		"slash in the schedule": func(r *run) { r.Schedule = "a/capture" },
		"unknown kind":          func(r *run) { r.Kind = "other" },
		"kind of other claim":   func(r *run) { r.Kind = runRestoreTest },
		"no due time":           func(r *run) { r.Due = time.Time{} },
		"part of a second":      func(r *run) { r.Due = r.Due.Add(time.Millisecond) },
		"five-digit year":       func(r *run) { r.Due = r.Due.AddDate(9000, 0, 0) },
		"unknown state":         func(r *run) { r.State = "" },
		"unknown shard kind":    func(r *run) { r.Shards = []runShard{{ID: 1}} },
		"unknown capture state": func(r *run) { r.Captures = []capture{{BackupID: "b"}} },
		"capture without an ID": func(r *run) { r.Captures = []capture{{State: captureWriting}} },
	} {
		r := valid()
		change(&r)
		var refused *recordError
		if err := s.put(t.Context(), c, &r); !errors.As(err, &refused) {
			t.Errorf("%s: put = %v, want a *recordError", name, err)
		} else if !strings.Contains(err.Error(), refused.field) {
			t.Errorf("%s: %q does not name the field", name, err)
		}
	}
	for _, kind := range []runKind{"other", runRestoreTest} {
		var refused *recordError
		if _, err := s.removeOld(t.Context(), c, nightly, kind); !errors.As(err, &refused) {
			t.Errorf("removeOld of kind %q = %v, want a *recordError", kind, err)
		}
		if _, _, err := s.get(t.Context(), "", kind, slot(0)); !errors.As(err, &refused) {
			t.Errorf("get without a schedule = %v, want a *recordError", err)
		}
	}
	if _, err := s.removeOld(t.Context(), c, "", runCapture); err == nil {
		t.Error("removeOld without a schedule gives no error")
	}
	if runs := mustList(t, s, nightly, runCapture); len(runs) != 0 {
		t.Fatalf("refused records were written: %+v", runs)
	}

	mustPut(t, s, mustTake(t, s.claimer(claimRestoreTest, "a", clock.Real())),
		run{Schedule: nightly, Kind: runRestoreTest, Due: slot(0), State: runDone})
}

// A stored record that cannot be read is an error, never an absent run.
func TestStore_UnreadableRecord(t *testing.T) {
	for name, stored := range map[string]struct{ due, value string }{
		"no JSON":       {slot(0).Format(time.RFC3339), "{"},
		"unknown state": {slot(0).Format(time.RFC3339), `{"state":"paused"}`},
		"no due time":   {"soon", `{"state":"done"}`},
	} {
		t.Run(name, func(t *testing.T) {
			kv := newFaultyStore()
			s := mustStore(t, kv)
			prefix, err := runsPrefix(nightly, runCapture)
			if err != nil {
				t.Fatalf("runsPrefix: %v", err)
			}
			if err := kv.Put(t.Context(), prefix+stored.due, []byte(stored.value)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			var failed *storeError
			if _, err := s.list(t.Context(), nightly, runCapture); !errors.As(err, &failed) {
				t.Fatalf("list = %v, want a *storeError", err)
			}
			if _, err := s.removeOld(t.Context(), takeCapture(t, s, "a"), nightly, runCapture); !errors.As(err, &failed) {
				t.Fatalf("removeOld = %v, want a *storeError", err)
			}
			_, found, err := s.get(t.Context(), nightly, runCapture, slot(0))
			if found || (stored.due != "soon" && !errors.As(err, &failed)) {
				t.Fatalf("get = %t, %v, want a *storeError", found, err)
			}
		})
	}
}

func TestStore_FailedAnswers(t *testing.T) {
	kv := newFaultyStore()
	s := mustStore(t, kv)
	c := takeCapture(t, s, "a")
	kv.before["PutAllIfAllUnchanged"] = true
	r := run{Schedule: nightly, Kind: runCapture, Due: slot(0), State: runDone}
	err := s.put(t.Context(), c, &r)
	if !errors.Is(err, errStore) || !strings.Contains(err.Error(), errStore.Error()) {
		t.Fatalf("put = %v, want the store's error", err)
	}
	mustPut(t, s, c, r)
	kv.before["Get"] = true
	if _, _, err := s.get(t.Context(), nightly, runCapture, slot(0)); !errors.Is(err, errStore) {
		t.Fatalf("get = %v, want the store's error", err)
	}
}

func TestClaimLostError_NamesTheHolder(t *testing.T) {
	if got := (&claimLostError{claim: claimCapture, holder: "b"}).Error(); !strings.Contains(got, `"b"`) {
		t.Fatalf("%q does not name the holder", got)
	}
	if got := (&claimLostError{claim: claimRestoreTest}).Error(); !strings.Contains(got, "restore-test") {
		t.Fatalf("%q does not name the claim", got)
	}
}
