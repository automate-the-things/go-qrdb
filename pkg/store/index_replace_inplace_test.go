// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// replaceSetup opens a store holding records members and the string index
// by_color over them, and returns it with its barrier, the index's keys
// and the replica hash.
func replaceSetup(t *testing.T, records int) (*PebbleStateMachine, *sealableBarrierFS, []string, uint64) {
	t.Helper()
	s, fs := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, colorPuts(records)...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	if _, err := applyAll(t, s, 20, colorString); err != nil {
		t.Fatalf("create: %v", err)
	}
	keys := storedIndexKeys(t, s, "by_color")
	if len(keys) != records {
		t.Fatalf("by_color holds %d keys; want %d", len(keys), records)
	}
	return s, fs, keys, mustHash(t, s)
}

// assertNoReplaceLeftovers fails when s still holds the backup of a
// replacement of by_color or the marker of its build.
func assertNoReplaceLeftovers(t *testing.T, s *PebbleStateMachine) {
	t.Helper()
	bs, be := indexBackupRange("by_color")
	if got := rawKeys(t, s, bs, be); len(got) != 0 {
		t.Errorf("the backup of by_color holds %d keys; want none", len(got))
	}
	if _, closer, err := s.db.Get(indexBuildMarkerKey("by_color")); err == nil {
		_ = closer.Close()
		t.Error("by_color still has a build marker")
	}
}

// TestPebbleStateMachine_ReplaceWritesBoundedChunks replaces a string
// index of more records than one chunk holds by a numeric one: the
// replacement's entries are committed in chunks of at most
// backfillChunkKeys while the update batch holds none of them, and storage
// then holds the entries and the hash a fresh numeric create reaches, with
// no backup or marker left.
func TestPebbleStateMachine_ReplaceWritesBoundedChunks(t *testing.T) {
	const chunkKeys, records = 2, 9
	withChunkKeys(t, chunkKeys)
	s, _, stringKeys, _ := replaceSetup(t, records)

	chunks, updateMax := 0, 0
	backfillChunkHook = func(chunk, update *pebble.Batch) {
		chunks++
		if n := int(chunk.Count()); n > chunkKeys {
			t.Errorf("chunk %d holds %d entries; want at most %d", chunks, n, chunkKeys)
		}
		updateMax = max(updateMax, int(update.Count()))
	}
	defer func() { backfillChunkHook = nil }()
	if _, err := applyAll(t, s, 30, colorNumeric); err != nil {
		t.Fatalf("replace: %v", err)
	}
	backfillChunkHook = nil
	if want := (records + chunkKeys - 1) / chunkKeys; chunks != want {
		t.Fatalf("the replacement committed %d chunks; want %d", chunks, want)
	}
	if updateMax != 0 {
		t.Errorf("the update batch held %d entries during the replacement's backfill; want none", updateMax)
	}
	assertNoReplaceLeftovers(t, s)

	fresh, _ := openIndexedSealable(t)
	if _, err := applyAll(t, fresh, 2, colorPuts(records)...); err != nil {
		t.Fatalf("fresh puts: %v", err)
	}
	if _, err := applyAll(t, fresh, 30, colorNumeric); err != nil {
		t.Fatalf("fresh create: %v", err)
	}
	got, want := storedIndexKeys(t, s, "by_color"), storedIndexKeys(t, fresh, "by_color")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("by_color keys after the replace = %q; want %q, a fresh numeric create's", got, want)
	}
	if reflect.DeepEqual(got, stringKeys) {
		t.Error("the replace left the string index's keys")
	}
	if h, fh := mustHash(t, s), mustHash(t, fresh); h != fh {
		t.Errorf("hash after the replace = %x; want %x, a fresh numeric create's", h, fh)
	}
}

// TestPebbleStateMachine_ReplaceAfterIndexedPutWritesBoundedChunks applies
// a put the replaced index maintains and then a replacement of more records
// than one chunk holds, in one update: the put's index writes, which the
// replacement's clear erases anyway, leave the batch, and the replacement
// commits its entries in bounded chunks while the update batch holds only
// the put's record, rather than staging the whole backfill in the batch.
func TestPebbleStateMachine_ReplaceAfterIndexedPutWritesBoundedChunks(t *testing.T) {
	const chunkKeys, records = 2, 9
	withChunkKeys(t, chunkKeys)
	s, _, _, _ := replaceSetup(t, records)

	chunks, updateMax := 0, 0
	backfillChunkHook = func(_, update *pebble.Batch) {
		chunks++
		updateMax = max(updateMax, int(update.Count()))
	}
	defer func() { backfillChunkHook = nil }()
	if _, err := applyAll(t, s, 30, putCmd("member/10", `{"color":"7"}`), colorNumeric); err != nil {
		t.Fatalf("put and replace: %v", err)
	}
	backfillChunkHook = nil
	if want := (records + chunkKeys - 1) / chunkKeys; chunks != want {
		t.Fatalf("the replacement after an indexed put committed %d chunks; want %d", chunks, want)
	}
	if updateMax > 1 {
		t.Errorf("the update batch held %d entries during the replacement's backfill; want at most 1, the put's record", updateMax)
	}
	if v, err := s.BytesLookup([]byte("member/10")); err != nil || string(v) != `{"color":"7"}` {
		t.Errorf("member/10 after the update = %q, %v; want the put's value", v, err)
	}
	if got := storedIndexKeys(t, s, "by_color"); len(got) != records {
		t.Errorf("by_color holds %d keys after the replace; want %d", len(got), records)
	}
	assertNoReplaceLeftovers(t, s)
}

// TestPebbleStateMachine_FailedReplacePutsReplacedEntriesBack fails a
// replacement spanning several chunks three ways (its update's commit, a
// seal during its backfill, a seal during its backfill then a reopen): the
// replaced index's entries are back in storage, the hash is the one before
// the replacement, and no backup or marker is left.
func TestPebbleStateMachine_FailedReplacePutsReplacedEntriesBack(t *testing.T) {
	const records = 2 * backfillSealStride
	sealAfter := func(fs *sealableBarrierFS, n int) func(_, _ *pebble.Batch) {
		chunks := 0
		return func(_, _ *pebble.Batch) {
			if chunks++; chunks == n {
				fs.sealed.Store(true)
			}
		}
	}
	cases := []struct {
		name string
		fail func(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS) *PebbleStateMachine
	}{
		{"commit", func(t *testing.T, s *PebbleStateMachine, _ *sealableBarrierFS) *PebbleStateMachine {
			commit := commitPebbleBatch
			commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
			defer func() { commitPebbleBatch = commit }()
			if _, err := applyAll(t, s, 30, colorNumeric); err == nil {
				t.Fatal("Update with a failing commit succeeded")
			}
			return s
		}},
		{"seal", func(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS) *PebbleStateMachine {
			backfillChunkHook = sealAfter(fs, 2)
			defer func() { backfillChunkHook = nil }()
			_, err := applyAll(t, s, 30, colorNumeric)
			fs.sealed.Store(false)
			if err == nil {
				t.Fatal("replace on a barrier sealed during its backfill succeeded")
			}
			if len(s.abandonedBuilds) == 0 {
				t.Fatal("the refused replace recorded no abandoned build")
			}
			return s
		}},
		{"seal then reopen", func(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS) *PebbleStateMachine {
			backfillChunkHook = sealAfter(fs, 2)
			_, err := applyAll(t, s, 30, colorNumeric)
			backfillChunkHook = nil
			if err == nil {
				t.Fatal("replace on a barrier sealed during its backfill succeeded")
			}
			_ = s.Close(context.Background())
			fs.sealed.Store(false)
			r := NewPebbleStateMachine(&pebble.Options{FS: fs})
			if _, err := r.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("reopen: %v", err)
			}
			t.Cleanup(func() { _ = r.Close(context.Background()) })
			return r
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withChunkKeys(t, 2)
			s, fs, keys, before := replaceSetup(t, records)
			s = tc.fail(t, s, fs)
			if after := mustHash(t, s); after != before {
				t.Errorf("hash after the failed replace = %x; want %x, the hash before it", after, before)
			}
			if got := storedIndexKeys(t, s, "by_color"); !reflect.DeepEqual(got, keys) {
				t.Errorf("by_color keys after the failed replace = %d keys; want the %d replaced", len(got), len(keys))
			}
			assertNoReplaceLeftovers(t, s)
		})
	}
}

// TestPebbleStateMachine_ReplaceAfterStagedDeleteIsGroupingIndependent
// applies a put that drops a record's indexed field but keeps a second
// field of the same value, then a rescope of the index onto that second
// field, which rebuilds the entry the put deleted under the same key. The
// put's deletion is a tombstone alone in the update batch: a replacement
// building in place would commit the rebuilt entry ahead of the batch and
// the tombstone would erase it at commit. Applied in one update or in two,
// the index must hold the entry.
func TestPebbleStateMachine_ReplaceAfterStagedDeleteIsGroupingIndependent(t *testing.T) {
	put := putCmd("member/10", `{"hue":"1"}`)
	rescope := createCmd("by_color", "hue", protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "member/"})
	run := func(t *testing.T, grouped bool) []string {
		t.Helper()
		s, _ := openIndexedSealable(t)
		if _, err := applyAll(t, s, 2, putCmd("member/10", `{"color":"1","hue":"1"}`)); err != nil {
			t.Fatalf("setup put: %v", err)
		}
		if _, err := applyAll(t, s, 3, colorString); err != nil {
			t.Fatalf("setup create: %v", err)
		}
		before := storedIndexKeys(t, s, "by_color")
		if len(before) != 1 {
			t.Fatalf("by_color holds %d keys before the update; want 1", len(before))
		}
		if grouped {
			res, err := applyAll(t, s, 10, put, rescope)
			if err != nil {
				t.Fatalf("Update: %v", err)
			}
			if res[1].Value != 1 {
				t.Fatalf("rescope = %+v; want Value 1", res[1])
			}
		} else {
			if _, err := applyAll(t, s, 10, put); err != nil {
				t.Fatalf("put: %v", err)
			}
			if _, err := applyAll(t, s, 20, rescope); err != nil {
				t.Fatalf("rescope: %v", err)
			}
		}
		if got := s.indexFields["by_color"]; got != "hue" {
			t.Fatalf("by_color field after the rescope = %q; want hue", got)
		}
		assertNoReplaceLeftovers(t, s)
		return storedIndexKeys(t, s, "by_color")
	}
	separate, grouped := run(t, false), run(t, true)
	if len(separate) != 1 {
		t.Fatalf("by_color after the put and the rescope in separate updates holds %d keys; want 1", len(separate))
	}
	if !reflect.DeepEqual(grouped, separate) {
		t.Errorf("by_color after the put and the rescope in one update = %q; separate updates = %q", grouped, separate)
	}
}


// TestPebbleStateMachine_ReplaceAfterStagedRecordDeleteIsGroupingIndependent
// deletes an indexed record and rescopes its index over the record's
// prefix with a key-order create in one Update, and wants the index to end
// as it does when the two apply in separate Updates: without the deleted
// record's entry. The key-order create backfills from the apply batch, so
// it sees the staged deletion that committed storage does not hold yet.
// A create without KeyOrder reads committed storage, as the release before
// does (docs/SPEC.md index-key-order), in place or staged alike.
func TestPebbleStateMachine_ReplaceAfterStagedRecordDeleteIsGroupingIndependent(t *testing.T) {
	del := mustEncode(kv.EncodeDelete([]byte("member/10")))
	rescope := createCmd("by_color", "hue", protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "member/", KeyOrder: true})
	run := func(t *testing.T, grouped bool) []string {
		t.Helper()
		s, _ := openIndexedSealable(t)
		if _, err := applyAll(t, s, 2, putCmd("member/10", `{"color":"1","hue":"1"}`), putCmd("member/11", `{"color":"2","hue":"2"}`)); err != nil {
			t.Fatalf("setup puts: %v", err)
		}
		if _, err := applyAll(t, s, 4, colorString); err != nil {
			t.Fatalf("setup create: %v", err)
		}
		if before := storedIndexKeys(t, s, "by_color"); len(before) != 2 {
			t.Fatalf("by_color holds %d keys before the update; want 2", len(before))
		}
		if grouped {
			res, err := applyAll(t, s, 10, del, rescope)
			if err != nil {
				t.Fatalf("Update: %v", err)
			}
			if res[1].Value != 1 {
				t.Fatalf("rescope = %+v; want Value 1", res[1])
			}
		} else {
			if _, err := applyAll(t, s, 10, del); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if _, err := applyAll(t, s, 20, rescope); err != nil {
				t.Fatalf("rescope: %v", err)
			}
		}
		if got := s.indexFields["by_color"]; got != "hue" {
			t.Fatalf("by_color field after the rescope = %q; want hue", got)
		}
		assertNoReplaceLeftovers(t, s)
		return storedIndexKeys(t, s, "by_color")
	}
	separate, grouped := run(t, false), run(t, true)
	if len(separate) != 1 {
		t.Fatalf("by_color after the delete and the rescope in separate updates holds %d keys; want 1", len(separate))
	}
	if !reflect.DeepEqual(grouped, separate) {
		t.Errorf("by_color after the delete and the rescope in one update = %q; separate updates = %q", grouped, separate)
	}
}
