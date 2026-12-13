// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// rawKeys returns every key s's database holds in [start, end).
func rawKeys(t *testing.T, s *PebbleStateMachine, start, end []byte) []string {
	t.Helper()
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		t.Fatalf("NewIter: %v", err)
	}
	defer func() { _ = iter.Close() }()
	var keys []string
	for iter.First(); iter.Valid(); iter.Next() {
		keys = append(keys, string(iter.Key()))
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("iter: %v", err)
	}
	return keys
}

// generationKeys returns the keys of generation gen of the index named name.
func generationKeys(t *testing.T, s *PebbleStateMachine, name string, gen uint64) []string {
	t.Helper()
	start, end := pebbleindex.GenerationRange(name, gen)
	return rawKeys(t, s, start, end)
}

// publishedGeneration returns the generation of the published index name.
func publishedGeneration(t *testing.T, s *PebbleStateMachine, name string) uint64 {
	t.Helper()
	p, ok := s.indexes[name].(*pebbleindex.Index)
	if !ok {
		t.Fatalf("%s is not a published *pebbleindex.Index: %T", name, s.indexes[name])
	}
	return p.Generation()
}

// withChunkKeys sets backfillChunkKeys to n for the test.
func withChunkKeys(t *testing.T, n int) {
	t.Helper()
	prev := backfillChunkKeys
	backfillChunkKeys = n
	t.Cleanup(func() { backfillChunkKeys = prev })
}

// TestPebbleStateMachine_BatchBackfillCommitsBoundedChunks checks a
// BatchBackfill create over many records commits its entries in chunks of
// at most backfillChunkKeys, each outside the update batch, which gains no
// backfill entry, and publishes them all as a new generation.
func TestPebbleStateMachine_BatchBackfillCommitsBoundedChunks(t *testing.T) {
	const chunkKeys, records = 2, 9
	withChunkKeys(t, chunkKeys)
	s, _ := openIndexedSealable(t)
	cmds := make([][]byte, 0, records)
	for i := 0; i < records; i++ {
		cmds = append(cmds, putCmd(fmt.Sprintf("member/%d", i+10), fmt.Sprintf(`{"color":"c%d"}`, i)))
	}
	if _, err := applyAll(t, s, 2, cmds...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}

	chunks, updateCount := 0, -1
	backfillChunkHook = func(chunk, update *pebble.Batch) {
		chunks++
		if n := int(chunk.Count()); n > chunkKeys {
			t.Errorf("chunk %d holds %d entries; want at most %d", chunks, n, chunkKeys)
		}
		if updateCount == -1 {
			updateCount = int(update.Count())
		} else if n := int(update.Count()); n != updateCount {
			t.Errorf("update batch grew from %d to %d entries during the backfill", updateCount, n)
		}
	}
	defer func() { backfillChunkHook = nil }()
	if _, err := applyAll(t, s, 20, createCmd("by_color", "color", protocol.IndexCreateOptions{Unique: true, BatchBackfill: true})); err != nil {
		t.Fatalf("create: %v", err)
	}
	backfillChunkHook = nil

	if want := (records + chunkKeys - 1) / chunkKeys; chunks != want || chunks <= 3 {
		t.Fatalf("the backfill committed %d chunks; want %d (> 3)", chunks, want)
	}
	if updateCount != 0 {
		t.Errorf("update batch held %d entries while the chunks committed; want none of the backfill's", updateCount)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 1 {
		t.Fatalf("by_color published at generation %d; want 1", gen)
	}
	if got := generationKeys(t, s, "by_color", 1); len(got) != records {
		t.Errorf("generation 1 of by_color holds %d keys; want %d", len(got), records)
	}
	if got := generationKeys(t, s, "by_color", 0); len(got) != 0 {
		t.Errorf("generation 0 of by_color holds %q; want nothing", got)
	}
	for i := 0; i < records; i++ {
		if got := indexKeys(t, s.indexes["by_color"], fmt.Sprintf("c%d", i)); !reflect.DeepEqual(got, []string{fmt.Sprintf("member/%d", i+10)}) {
			t.Errorf("by_color c%d = %q; want [member/%d]", i, got, i+10)
		}
	}
}

// TestPebbleStateMachine_BatchBackfillReplaceSwapsGenerations checks a
// BatchBackfill replace of a generation-0 index publishes generation 1 and
// deletes generation 0 in the same update, and a second replace publishes
// generation 2 and deletes generation 1.
func TestPebbleStateMachine_BatchBackfillReplaceSwapsGenerations(t *testing.T) {
	withChunkKeys(t, 1)
	s, _ := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, putCmd("member/2", `{"team":"7"}`), putCmd("member/3", `{"team":"8"}`)); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	if got := generationKeys(t, s, "by_team", 0); len(got) != 3 {
		t.Fatalf("generation 0 of by_team holds %q; want the raw red entry and the two members", got)
	}
	for i, vt := range []protocol.IndexCreateOptions{{Numeric: true, BatchBackfill: true}, {BatchBackfill: true}} {
		want := uint64(i + 1)
		if _, err := applyAll(t, s, uint64(10+i), createCmd("by_team", "team", vt)); err != nil {
			t.Fatalf("replace %d: %v", want, err)
		}
		if gen := publishedGeneration(t, s, "by_team"); gen != want {
			t.Fatalf("replace %d published generation %d", want, gen)
		}
		if got := generationKeys(t, s, "by_team", want); len(got) != 2 {
			t.Errorf("generation %d of by_team holds %d keys; want 2", want, len(got))
		}
		if got := generationKeys(t, s, "by_team", want-1); len(got) != 0 {
			t.Errorf("replaced generation %d of by_team still holds %q", want-1, got)
		}
		if got := indexKeys(t, s.indexes["by_team"], "8"); !reflect.DeepEqual(got, []string{"member/3"}) {
			t.Errorf("by_team 8 after replace %d = %q; want [member/3]", want, got)
		}
	}
}

// TestPebbleStateMachine_BatchBackfillCreateReplayIsIdempotent checks a
// BatchBackfill create applied again leaves the same index keys: as a
// duplicate proposal while the index is published, after the in-memory
// definition is lost, and after a crash left a partly built next
// generation behind.
func TestPebbleStateMachine_BatchBackfillCreateReplayIsIdempotent(t *testing.T) {
	withChunkKeys(t, 2)
	s, _ := openIndexedSealable(t)
	cmds := [][]byte{}
	for i := 0; i < 5; i++ {
		cmds = append(cmds, putCmd(fmt.Sprintf("member/%d", i+10), fmt.Sprintf(`{"color":"c%d"}`, i%3)))
	}
	create := createCmd("by_color", "color", protocol.IndexCreateOptions{BatchBackfill: true})
	if _, err := applyAll(t, s, 2, append(cmds, create)...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	all, allEnd := pebbleindex.GenerationsRange("by_color")
	zero, zeroEnd := pebbleindex.GenerationRange("by_color", 0)
	snapshot := func() []string {
		return append(rawKeys(t, s, zero, zeroEnd), rawKeys(t, s, all, allEnd)...)
	}
	want := snapshot()
	if len(want) != 5 {
		t.Fatalf("by_color holds %d keys after the create; want 5", len(want))
	}

	idx := s.indexes["by_color"]
	if res, err := applyAll(t, s, 20, create); err != nil || res[0].Value != 1 {
		t.Fatalf("duplicate create = %+v, %v; want success", res, err)
	}
	if s.indexes["by_color"] != idx {
		t.Error("duplicate create replaced the published index")
	}
	if got := snapshot(); !reflect.DeepEqual(got, want) {
		t.Errorf("keys after the duplicate create = %q; want %q", got, want)
	}

	s.forgetIndex("by_color")
	if _, err := applyAll(t, s, 21, create); err != nil {
		t.Fatalf("create after the definition was lost: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 1 {
		t.Errorf("create after the definition was lost published generation %d; want 1, rebuilt in place", gen)
	}
	if got := snapshot(); !reflect.DeepEqual(got, want) {
		t.Errorf("keys after the create applied again = %q; want %q", got, want)
	}

	// A crash mid-backfill of a replace left one chunk of generation 2.
	p2, err := pebbleindex.NewWithConfig(s.db, "by_color", index.IndexConfig{ValueType: index.IndexValueTypeString, CaseSensitive: true}, pebbleindex.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := p2.Put([]byte("member/10"), []byte("c0")); err != nil {
		t.Fatalf("stale generation 2 Put: %v", err)
	}
	s.forgetIndex("by_color")
	if _, err := applyAll(t, s, 22, create); err != nil {
		t.Fatalf("create applied again over a partial generation: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 2 {
		t.Fatalf("create over a partial generation 2 published generation %d; want 2", gen)
	}
	if got := generationKeys(t, s, "by_color", 2); len(got) != 5 {
		t.Errorf("generation 2 holds %d keys after the rebuild; want 5", len(got))
	}
	if got := generationKeys(t, s, "by_color", 1); len(got) != 0 {
		t.Errorf("generation 1 still holds %q after generation 2 was published", got)
	}
}

// TestPebbleStateMachine_BatchBackfillReplaceSealedDropsTheNewGeneration
// checks a BatchBackfill replace sealed after some of its chunks committed
// leaves the old generation published and whole, and deletes the chunks it
// committed; its retry publishes the next generation.
func TestPebbleStateMachine_BatchBackfillReplaceSealedDropsTheNewGeneration(t *testing.T) {
	withChunkKeys(t, 1)
	s, fs := openIndexedSealable(t)
	const members = 5
	cmds := [][]byte{}
	for i := 0; i < members; i++ {
		cmds = append(cmds, putCmd(fmt.Sprintf("member/%d", i+10), fmt.Sprintf(`{"badge":"%d"}`, i+1)))
	}
	cmds = append(cmds, createCmd("by_badge", "badge", protocol.IndexCreateOptions{Unique: true, BatchBackfill: true}))
	if _, err := applyAll(t, s, 2, cmds...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	old := s.indexes["by_badge"]
	replace := createCmd("by_badge", "badge", protocol.IndexCreateOptions{Unique: true, Numeric: true, BatchBackfill: true})

	committed := 0
	backfillChunkHook = func(_, _ *pebble.Batch) {
		if committed++; committed == 3 {
			fs.sealed.Store(true)
		}
	}
	defer func() { backfillChunkHook = nil }()
	_, err := applyAll(t, s, 20, replace)
	backfillChunkHook = nil
	fs.sealed.Store(false)
	if committed < 3 {
		t.Fatalf("the backfill reached %d chunk commits; the seal never landed during it", committed)
	}
	wantSealedErr(t, "batch-backfill replace sealed mid-backfill", err)
	if s.indexes["by_badge"] != old || s.indexValueTypes["by_badge"] != index.IndexValueTypeString {
		t.Fatal("the sealed replace published its index; want the old one")
	}
	if all, err := old.GetAll(); err != nil || len(all) != members {
		t.Fatalf("old by_badge after the sealed replace = %q, %v; want all %d members", all, err, members)
	}
	if got := generationKeys(t, s, "by_badge", 2); len(got) != 0 {
		t.Fatalf("the sealed replace left %d keys of its generation 2", len(got))
	}

	if _, err := applyAll(t, s, 21, replace); err != nil {
		t.Fatalf("replace retried after the unseal: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_badge"); gen != 2 || s.indexValueTypes["by_badge"] != index.IndexValueTypeNumeric {
		t.Fatalf("retried replace published generation %d of type %v; want generation 2, numeric", gen, s.indexValueTypes["by_badge"])
	}
	if got := generationKeys(t, s, "by_badge", 1); len(got) != 0 {
		t.Errorf("generation 1 still holds %d keys after the retry published generation 2", len(got))
	}
	if all, err := s.indexes["by_badge"].GetAll(); err != nil || len(all) != members {
		t.Fatalf("by_badge after the retry = %q, %v; want all %d members", all, err, members)
	}
}

// TestPebbleStateMachine_BatchBackfillFailedCommitDropsTheNewGeneration
// checks an update whose commit fails after a BatchBackfill replace was
// published unwinds to the old index and deletes the new generation the
// replace committed in chunks.
func TestPebbleStateMachine_BatchBackfillFailedCommitDropsTheNewGeneration(t *testing.T) {
	withChunkKeys(t, 1)
	s, _ := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, putCmd("member/2", `{"team":"blue"}`)); err != nil {
		t.Fatalf("setup put: %v", err)
	}
	old := s.indexes["by_team"]
	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return fmt.Errorf("injected commit failure") }
	_, err := applyAll(t, s, 10, createCmd("by_team", "team", protocol.IndexCreateOptions{Numeric: true, BatchBackfill: true}))
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if s.indexes["by_team"] != old {
		t.Fatal("the failed update left its replacement published")
	}
	if got := generationKeys(t, s, "by_team", 1); len(got) != 0 {
		t.Errorf("the failed update left %d keys of its generation 1", len(got))
	}
	if got := indexKeys(t, old, "red"); !reflect.DeepEqual(got, []string{"member/1"}) {
		t.Errorf("by_team red after the unwind = %q; want [member/1]", got)
	}
}
