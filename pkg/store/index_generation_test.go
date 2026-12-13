// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"bytes"
	"context"
	"errors"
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

	// The in-memory definition is lost, as on a restart: the create picks
	// its generation from the persisted state record, which publishes
	// generation 1, exactly as a replica that kept the definition does.
	s.forgetIndex("by_color")
	if _, err := applyAll(t, s, 21, create); err != nil {
		t.Fatalf("create after the definition was lost: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 2 {
		t.Errorf("create after the definition was lost published generation %d; want 2, from the state record", gen)
	}
	if got := generationKeys(t, s, "by_color", 2); len(got) != 5 {
		t.Errorf("generation 2 holds %d keys after the create applied again; want 5", len(got))
	}
	if got := generationKeys(t, s, "by_color", 1); len(got) != 0 {
		t.Errorf("generation 1 still holds %q after generation 2 was published", got)
	}

	// A crash mid-backfill of a replace left one chunk of generation 3, the
	// next generation the state record names; the replay rebuilds it in
	// place.
	p3, err := pebbleindex.NewWithConfig(s.db, "by_color", index.IndexConfig{ValueType: index.IndexValueTypeString, CaseSensitive: true}, pebbleindex.WithGeneration(3))
	if err != nil {
		t.Fatal(err)
	}
	if err := p3.Put([]byte("member/99"), []byte("c0")); err != nil {
		t.Fatalf("stale generation 3 Put: %v", err)
	}
	s.forgetIndex("by_color")
	if _, err := applyAll(t, s, 22, create); err != nil {
		t.Fatalf("create applied again over a partial generation: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 3 {
		t.Fatalf("create over a partial generation 3 published generation %d; want 3", gen)
	}
	if got := generationKeys(t, s, "by_color", 3); len(got) != 5 {
		t.Errorf("generation 3 holds %d keys after the rebuild; want 5 (the stale chunk cleared)", len(got))
	}
	if got := generationKeys(t, s, "by_color", 2); len(got) != 0 {
		t.Errorf("generation 2 still holds %q after generation 3 was published", got)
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
	// The seal refuses writes, the cleanup's too: generation 2 stays on
	// disk, unpublished, and is recorded for the next admitted create.
	if got := generationKeys(t, s, "by_badge", 2); len(got) == 0 {
		t.Fatal("the sealed replace's cleanup deleted generation 2 while the barrier refused writes")
	}
	if want := []abandonedGeneration{{name: "by_badge", gen: 2}}; !reflect.DeepEqual(s.abandonedGenerations, want) {
		t.Fatalf("abandoned generations after the sealed replace = %+v; want %+v", s.abandonedGenerations, want)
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
	if len(s.abandonedGenerations) != 0 {
		t.Errorf("abandoned generations after the retry = %+v; want none", s.abandonedGenerations)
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


// colorPuts returns puts of n members, member/10 on, whose color field
// holds a small number, so a string and a numeric index both hold them.
func colorPuts(n int) [][]byte {
	cmds := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		cmds = append(cmds, putCmd(fmt.Sprintf("member/%d", i+10), fmt.Sprintf(`{"color":"%d"}`, i%3)))
	}
	return cmds
}

// cmdsThen returns cmds followed by more, in a new slice.
func cmdsThen(cmds [][]byte, more ...[]byte) [][]byte {
	return append(append([][]byte{}, cmds...), more...)
}

// indexFootprint returns every key name's index holds in storage, in
// generation 0 and every generation >= 1, and its state record's value.
func indexFootprint(t *testing.T, s *PebbleStateMachine, name string) []string {
	t.Helper()
	zero, zeroEnd := pebbleindex.GenerationRange(name, 0)
	all, allEnd := pebbleindex.GenerationsRange(name)
	keys := append(rawKeys(t, s, zero, zeroEnd), rawKeys(t, s, all, allEnd)...)
	st, ok, err := pebbleindex.ReadGenerationState(s.db, name)
	if err != nil {
		t.Fatalf("ReadGenerationState(%s): %v", name, err)
	}
	return append(keys, fmt.Sprintf("state %v %+v", ok, st))
}

// mustHash returns s's replica hash.
func mustHash(t *testing.T, s *PebbleStateMachine) uint64 {
	t.Helper()
	h, err := s.GetHash()
	if err != nil {
		t.Fatalf("GetHash: %v", err)
	}
	return h
}

// reopenSealable closes s and opens its database again in a fresh state
// machine, as a restarted replica does: its index maps start empty.
func reopenSealable(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS) *PebbleStateMachine {
	t.Helper()
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	re := NewPebbleStateMachine(&pebble.Options{FS: fs})
	if _, err := re.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = re.Close(context.Background()) })
	return re
}

var (
	colorString  = createCmd("by_color", "color", protocol.IndexCreateOptions{BatchBackfill: true})
	colorNumeric = createCmd("by_color", "color", protocol.IndexCreateOptions{Numeric: true, BatchBackfill: true})
)

// TestPebbleStateMachine_BatchBackfillTwoCreatesOneUpdateMatchTwoUpdates
// applies two type-changing creates of one name in one update on one
// replica and in two updates on another: both publish generation 2 with
// every entry, and hold the same keys and the same hash.
func TestPebbleStateMachine_BatchBackfillTwoCreatesOneUpdateMatchTwoUpdates(t *testing.T) {
	withChunkKeys(t, 2)
	one, _ := openIndexedSealable(t)
	two, _ := openIndexedSealable(t)
	puts := colorPuts(5)
	if _, err := applyAll(t, one, 2, cmdsThen(puts, colorString, colorNumeric)...); err != nil {
		t.Fatalf("one update: %v", err)
	}
	if _, err := applyAll(t, two, 2, cmdsThen(puts, colorString)...); err != nil {
		t.Fatalf("first of two updates: %v", err)
	}
	if _, err := applyAll(t, two, uint64(2+len(puts)+1), colorNumeric); err != nil {
		t.Fatalf("second of two updates: %v", err)
	}
	for name, s := range map[string]*PebbleStateMachine{"one update": one, "two updates": two} {
		if gen := publishedGeneration(t, s, "by_color"); gen != 2 {
			t.Errorf("%s: by_color published generation %d; want 2", name, gen)
		}
		if got := generationKeys(t, s, "by_color", 2); len(got) != len(puts) {
			t.Errorf("%s: generation 2 holds %d keys; want %d", name, len(got), len(puts))
		}
	}
	if a, b := indexFootprint(t, one, "by_color"), indexFootprint(t, two, "by_color"); !reflect.DeepEqual(a, b) {
		t.Errorf("by_color keys after one update = %q; after two = %q", a, b)
	}
	if a, b := mustHash(t, one), mustHash(t, two); a != b {
		t.Errorf("GetHash after one update = %x; after two = %x", a, b)
	}
}

// TestPebbleStateMachine_BatchBackfillDropThenCreateInOneUpdate drops a
// published generation-1 index and creates it again in one update. When
// the update's commit fails the old index reads back whole; when it
// commits the new index, in a generation of its own, holds every entry.
func TestPebbleStateMachine_BatchBackfillDropThenCreateInOneUpdate(t *testing.T) {
	withChunkKeys(t, 2)
	s, _ := openIndexedSealable(t)
	puts := colorPuts(5)
	if _, err := applyAll(t, s, 2, cmdsThen(puts, colorString)...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	old := s.indexes["by_color"]
	drop := mustEncode(protocol.EncodeIndexDrop("by_color"))

	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	_, err := applyAll(t, s, 20, drop, colorString)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if s.indexes["by_color"] != old {
		t.Fatal("the failed drop+create left by_color other than the original")
	}
	if all, err := old.GetAll(); err != nil || len(all) != len(puts) {
		t.Errorf("by_color after the failed drop+create = %q, %v; want all %d members", all, err, len(puts))
	}

	if _, err := applyAll(t, s, 20, drop, colorString); err != nil {
		t.Fatalf("drop+create: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 2 {
		t.Errorf("drop+create published generation %d; want 2", gen)
	}
	if all, err := s.indexes["by_color"].GetAll(); err != nil || len(all) != len(puts) {
		t.Errorf("by_color after the drop+create = %q, %v; want all %d members", all, err, len(puts))
	}
	if got := generationKeys(t, s, "by_color", 1); len(got) != 0 {
		t.Errorf("the dropped generation 1 still holds %q", got)
	}
}

// TestPebbleStateMachine_BatchBackfillRestartPicksTheSameGeneration
// restarts one replica between two type-changing creates: it picks the
// generation a replica that kept running picks, and both hold the same
// keys and the same hash.
func TestPebbleStateMachine_BatchBackfillRestartPicksTheSameGeneration(t *testing.T) {
	withChunkKeys(t, 2)
	steady, _ := openIndexedSealable(t)
	restarted, fs := openIndexedSealable(t)
	puts := colorPuts(5)
	for _, s := range []*PebbleStateMachine{steady, restarted} {
		if _, err := applyAll(t, s, 2, cmdsThen(puts, colorString)...); err != nil {
			t.Fatalf("first create: %v", err)
		}
	}
	restarted = reopenSealable(t, restarted, fs)
	next := uint64(2 + len(puts) + 1)
	for _, s := range []*PebbleStateMachine{steady, restarted} {
		if _, err := applyAll(t, s, next, colorNumeric); err != nil {
			t.Fatalf("second create: %v", err)
		}
	}
	if a, b := publishedGeneration(t, steady, "by_color"), publishedGeneration(t, restarted, "by_color"); a != 2 || b != 2 {
		t.Errorf("published generation steady = %d, restarted = %d; want 2 and 2", a, b)
	}
	if a, b := indexFootprint(t, steady, "by_color"), indexFootprint(t, restarted, "by_color"); !reflect.DeepEqual(a, b) {
		t.Errorf("by_color keys steady = %q; restarted = %q", a, b)
	}
	if a, b := mustHash(t, steady), mustHash(t, restarted); a != b {
		t.Errorf("GetHash steady = %x; restarted = %x", a, b)
	}
}

// TestPebbleStateMachine_SnapshotRecoveryMovesIndexesToTheSnapshotGeneration
// installs a snapshot of a replica at generation 3 on one at generation 1:
// the snapshot carries generation 3 and its state record, the recovered
// replica's hash matches the source's, and its lookups and a later put use
// generation 3.
func TestPebbleStateMachine_SnapshotRecoveryMovesIndexesToTheSnapshotGeneration(t *testing.T) {
	withChunkKeys(t, 2)
	src, _ := openIndexedSealable(t)
	dst, _ := openIndexedSealable(t)
	puts := colorPuts(5)
	if _, err := applyAll(t, src, 2, cmdsThen(puts, colorString, colorNumeric, colorString)...); err != nil {
		t.Fatalf("source creates: %v", err)
	}
	if _, err := applyAll(t, dst, 2, cmdsThen(puts, colorString)...); err != nil {
		t.Fatalf("destination create: %v", err)
	}
	if gen := publishedGeneration(t, src, "by_color"); gen != 3 {
		t.Fatalf("source published generation %d; want 3", gen)
	}

	ctx := context.Background()
	snap, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(ctx, snap, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := dst.RecoverFromSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	if a, b := mustHash(t, src), mustHash(t, dst); a != b {
		t.Errorf("GetHash source = %x; recovered = %x", a, b)
	}
	if gen := publishedGeneration(t, dst, "by_color"); gen != 3 {
		t.Errorf("recovered by_color handle is on generation %d; want 3", gen)
	}
	if got := indexKeys(t, dst.indexes["by_color"], "1"); !reflect.DeepEqual(got, []string{"member/11", "member/14"}) {
		t.Errorf("recovered by_color 1 = %q; want [member/11 member/14]", got)
	}
	if _, err := applyAll(t, dst, 30, putCmd("member/50", `{"color":"1"}`)); err != nil {
		t.Fatalf("put after the recovery: %v", err)
	}
	if got := indexKeys(t, dst.indexes["by_color"], "1"); !reflect.DeepEqual(got, []string{"member/11", "member/14", "member/50"}) {
		t.Errorf("by_color 1 after a put = %q; want member/50 added", got)
	}
	if got := generationKeys(t, dst, "by_color", 3); len(got) != len(puts)+1 {
		t.Errorf("generation 3 holds %d keys after the put; want %d", len(got), len(puts)+1)
	}
	if got := generationKeys(t, dst, "by_color", 1); len(got) != 0 {
		t.Errorf("generation 1 holds %q after the recovery; want nothing", got)
	}
}

// TestPebbleStateMachine_BatchBackfillSealedCommitLeavesCleanupToOpen seals
// the barrier after a replace's backfill, so the update's commit is
// refused: the old index stays published, the cleanup of the new
// generation writes nothing while the barrier refuses writes, and the next
// Open deletes that generation.
func TestPebbleStateMachine_BatchBackfillSealedCommitLeavesCleanupToOpen(t *testing.T) {
	withChunkKeys(t, 1)
	s, fs := openIndexedSealable(t)
	puts := colorPuts(5)
	if _, err := applyAll(t, s, 2, cmdsThen(puts, colorString)...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	old := s.indexes["by_color"]
	beforeCommitHook = func() { fs.sealed.Store(true) }
	_, err := applyAll(t, s, 20, colorNumeric)
	beforeCommitHook = nil
	fs.sealed.Store(false)
	wantSealedErr(t, "replace whose commit the seal refused", err)
	if s.indexes["by_color"] != old {
		t.Fatal("the refused replace published its index; want the old one")
	}
	if all, err := old.GetAll(); err != nil || len(all) != len(puts) {
		t.Errorf("old by_color after the refused replace = %q, %v; want all %d members", all, err, len(puts))
	}
	if got := generationKeys(t, s, "by_color", 2); len(got) == 0 {
		t.Error("the refused replace's cleanup deleted generation 2 while the barrier refused writes")
	}
	if want := []abandonedGeneration{{name: "by_color", gen: 2}}; !reflect.DeepEqual(s.abandonedGenerations, want) {
		t.Errorf("abandoned generations = %+v; want %+v", s.abandonedGenerations, want)
	}

	s = reopenSealable(t, s, fs)
	if got := generationKeys(t, s, "by_color", 2); len(got) != 0 {
		t.Errorf("generation 2 holds %d keys after the reopen; want none", len(got))
	}
	if got := generationKeys(t, s, "by_color", 1); len(got) != len(puts) {
		t.Errorf("the published generation 1 holds %d keys after the reopen; want %d", len(got), len(puts))
	}
}

// TestPebbleStateMachine_BatchBackfillReadFailureFailsTheCreate fails a
// value read partway through a replace's backfill: the create fails with
// the read's error, the old index stays published and whole, no key of the
// new generation stays, and lastApplied does not advance.
func TestPebbleStateMachine_BatchBackfillReadFailureFailsTheCreate(t *testing.T) {
	withChunkKeys(t, 1)
	s, _ := openIndexedSealable(t)
	puts := colorPuts(5)
	if _, err := applyAll(t, s, 2, cmdsThen(puts, colorString)...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	old := s.indexes["by_color"]
	applied, err := s.readLastApplied()
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("injected value read failure")
	backfillValueHook = func(iter *pebble.Iterator) ([]byte, error) {
		if string(iter.Key()) == "member/12" {
			return nil, boom
		}
		return iter.ValueAndErr()
	}
	defer func() { backfillValueHook = nil }()
	_, err = applyAll(t, s, 20, colorNumeric)
	backfillValueHook = nil
	if !errors.Is(err, boom) {
		t.Fatalf("replace with a failing value read = %v; want the read's error", err)
	}
	if s.indexes["by_color"] != old {
		t.Fatal("the failed replace published its index; want the old one")
	}
	if all, err := old.GetAll(); err != nil || len(all) != len(puts) {
		t.Errorf("old by_color after the failed replace = %q, %v; want all %d members", all, err, len(puts))
	}
	if got := generationKeys(t, s, "by_color", 2); len(got) != 0 {
		t.Errorf("the failed replace left %d keys of its generation 2", len(got))
	}
	if now, err := s.readLastApplied(); err != nil || now != applied {
		t.Errorf("lastApplied after the failed replace = %d, %v; want %d", now, err, applied)
	}
}

// TestPebbleStateMachine_UnflaggedCreateWritesBoundedChunksInGenerationZero
// creates an index without BatchBackfill over more records than one chunk
// holds: its entries are committed in chunks of at most backfillChunkKeys
// while the update batch holds none of them, all in generation 0, with no
// generation key and no state record.
func TestPebbleStateMachine_UnflaggedCreateWritesBoundedChunksInGenerationZero(t *testing.T) {
	const chunkKeys, records = 2, 9
	withChunkKeys(t, chunkKeys)
	s, _ := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, colorPuts(records)...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	chunks, updateMax := 0, 0
	backfillChunkHook = func(chunk, update *pebble.Batch) {
		chunks++
		if n := int(chunk.Count()); n > chunkKeys {
			t.Errorf("chunk %d holds %d entries; want at most %d", chunks, n, chunkKeys)
		}
		updateMax = max(updateMax, int(update.Count()))
	}
	defer func() { backfillChunkHook = nil }()
	if _, err := applyAll(t, s, 20, createCmd("by_color", "color", protocol.IndexCreateOptions{})); err != nil {
		t.Fatalf("create: %v", err)
	}
	backfillChunkHook = nil
	if want := (records + chunkKeys - 1) / chunkKeys; chunks != want {
		t.Fatalf("the unflagged backfill committed %d chunks; want %d", chunks, want)
	}
	if updateMax != 0 {
		t.Errorf("the update batch held %d entries during the backfill; want none", updateMax)
	}
	if got := generationKeys(t, s, "by_color", 0); len(got) != records {
		t.Errorf("generation 0 of by_color holds %d keys; want %d", len(got), records)
	}
	if got := indexFootprint(t, s, "by_color"); got[len(got)-1] != "state false {Published:0 High:0}" || len(got) != records+1 {
		t.Errorf("by_color footprint = %q; want generation 0 keys only and no state record", got)
	}
}

// TestPebbleStateMachine_GenerationCleanupKeepsUserKeys stores user keys
// spelled as the generation keys of by_color would be outside the reserved
// namespace: neither a failed build's cleanup nor the retire of a
// replaced generation deletes them.
func TestPebbleStateMachine_GenerationCleanupKeepsUserKeys(t *testing.T) {
	withChunkKeys(t, 1)
	s, _ := openIndexedSealable(t)
	userKey := func(gen uint64) string {
		b := append([]byte("idxg:"), 0, 0, 0, byte(len("by_color")))
		b = append(b, "by_color"...)
		for shift := 56; shift >= 0; shift -= 8 {
			b = append(b, byte(gen>>uint(shift)))
		}
		return string(append(b, ":user"...))
	}
	keys := []string{userKey(1), userKey(2)}
	if _, err := applyAll(t, s, 2, cmdsThen(colorPuts(3), putCmd(keys[0], "v"), putCmd(keys[1], "v"), colorString)...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	_, err := applyAll(t, s, 20, colorNumeric)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if _, err := applyAll(t, s, 20, colorNumeric); err != nil {
		t.Fatalf("replace: %v", err)
	}
	if gen := publishedGeneration(t, s, "by_color"); gen != 2 {
		t.Fatalf("replace published generation %d; want 2", gen)
	}
	for _, k := range keys {
		v, closer, err := s.db.Get([]byte(k))
		if err != nil {
			t.Errorf("user key %q after a failed build and a retire: %v; want it kept", k, err)
			continue
		}
		if string(v) != "v" {
			t.Errorf("user key %q = %q; want v", k, v)
		}
		_ = closer.Close()
	}
}
