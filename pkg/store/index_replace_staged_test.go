// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statedigest"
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

// storedIndexKeys returns every key the index named name holds in storage.
func storedIndexKeys(t *testing.T, s *PebbleStateMachine, name string) []string {
	t.Helper()
	start, end := pebbleindex.KeyRange(name)
	return rawKeys(t, s, start, end)
}

// withChunkKeys sets backfillChunkKeys to n for the test.
func withChunkKeys(t *testing.T, n int) {
	t.Helper()
	prev := backfillChunkKeys
	backfillChunkKeys = n
	t.Cleanup(func() { backfillChunkKeys = prev })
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

// mustHash returns s's replica hash.
func mustHash(t *testing.T, s *PebbleStateMachine) uint64 {
	t.Helper()
	h, err := s.GetHash()
	if err != nil {
		t.Fatalf("GetHash: %v", err)
	}
	return h
}

var (
	colorString  = createCmd("by_color", "color", protocol.IndexCreateOptions{})
	colorNumeric = createCmd("by_color", "color", protocol.IndexCreateOptions{Numeric: true})
	colorDrop    = mustEncode(protocol.EncodeIndexDrop("by_color"))
)

// TestPebbleStateMachine_CreateWritesBoundedChunks creates an index over
// more records than one chunk holds: its entries are committed in chunks of
// at most backfillChunkKeys while the update batch holds none of them, and
// storage then holds every entry under the index's own key range.
func TestPebbleStateMachine_CreateWritesBoundedChunks(t *testing.T) {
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
	if _, err := applyAll(t, s, 20, colorString); err != nil {
		t.Fatalf("create: %v", err)
	}
	backfillChunkHook = nil
	if want := (records + chunkKeys - 1) / chunkKeys; chunks != want {
		t.Fatalf("the backfill committed %d chunks; want %d", chunks, want)
	}
	if updateMax != 0 {
		t.Errorf("the update batch held %d entries during the backfill; want none", updateMax)
	}
	if got := storedIndexKeys(t, s, "by_color"); len(got) != records {
		t.Errorf("by_color holds %d keys in storage; want %d", len(got), records)
	}
}

// TestPebbleStateMachine_RefusedCreateLeavesNoChunks seals the barrier
// after a fresh create's first backfill chunk has committed: the create is
// refused, and once the barrier reopens the replica's hash is the one it
// had before the create and storage holds none of the refused build's
// entries, so no hash or snapshot at the same applied index carries them.
func TestPebbleStateMachine_RefusedCreateLeavesNoChunks(t *testing.T) {
	withChunkKeys(t, 2)
	s, fs := openIndexedSealable(t)
	// More records than backfillSealStride, so the backfill re-checks its
	// admission after the seal.
	if _, err := applyAll(t, s, 2, colorPuts(2*backfillSealStride)...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	before := mustHash(t, s)
	chunks := 0
	backfillChunkHook = func(_, _ *pebble.Batch) {
		chunks++
		if chunks == 2 {
			fs.sealed.Store(true)
		}
	}
	defer func() { backfillChunkHook = nil }()
	_, err := applyAll(t, s, 20, colorString)
	backfillChunkHook = nil
	if err == nil {
		t.Fatal("create on a barrier sealed during its backfill succeeded")
	}
	if chunks < 2 {
		t.Fatalf("the backfill committed %d chunks before the seal; want at least 2", chunks)
	}
	fs.sealed.Store(false)
	if after := mustHash(t, s); after != before {
		t.Errorf("hash after the refused create = %x; want %x, the hash before it", after, before)
	}
	if got := storedIndexKeys(t, s, "by_color"); len(got) != 0 {
		t.Errorf("by_color holds %d keys in storage after the refused create; want none", len(got))
	}
	if _, ok := s.indexes["by_color"]; ok {
		t.Error("the refused create installed by_color")
	}
}

// TestPebbleStateMachine_ReopenClearsAbandonedChunks closes the store while
// the barrier that refused a fresh create mid-backfill is still sealed, so
// the create's committed chunks could not be cleared, and reopens it: the
// reopened store must hold no entry of the unpublished index and hash as
// before the create. The chunks' only record is then the build's marker.
func TestPebbleStateMachine_ReopenClearsAbandonedChunks(t *testing.T) {
	withChunkKeys(t, 2)
	s, fs := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, colorPuts(2*backfillSealStride)...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	before := mustHash(t, s)
	chunks := 0
	backfillChunkHook = func(_, _ *pebble.Batch) {
		chunks++
		if chunks == 2 {
			fs.sealed.Store(true)
		}
	}
	defer func() { backfillChunkHook = nil }()
	_, err := applyAll(t, s, 20, colorString)
	backfillChunkHook = nil
	if err == nil {
		t.Fatal("create on a barrier sealed during its backfill succeeded")
	}
	if chunks < 2 {
		t.Fatalf("the backfill committed %d chunks before the seal; want at least 2", chunks)
	}
	_ = s.Close(context.Background())
	fs.sealed.Store(false)

	r := NewPebbleStateMachine(&pebble.Options{FS: fs})
	if _, err := r.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	if got := storedIndexKeys(t, r, "by_color"); len(got) != 0 {
		t.Errorf("by_color holds %d keys in storage after the reopen; want none", len(got))
	}
	if after := mustHash(t, r); after != before {
		t.Errorf("hash after the reopen = %x; want %x, the hash before the create", after, before)
	}
}

// abandonCreate runs a fresh create of by_color whose barrier seals after
// its second backfill chunk commits, so the create is refused and its
// chunks stay recorded as an abandoned build, and reopens the barrier.
func abandonCreate(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS, index uint64) {
	t.Helper()
	chunks := 0
	backfillChunkHook = func(_, _ *pebble.Batch) {
		chunks++
		if chunks == 2 {
			fs.sealed.Store(true)
		}
	}
	defer func() { backfillChunkHook = nil }()
	_, err := applyAll(t, s, index, colorString)
	backfillChunkHook = nil
	fs.sealed.Store(false)
	if err == nil {
		t.Fatal("create on a barrier sealed during its backfill succeeded")
	}
	if len(s.abandonedBuilds) == 0 {
		t.Fatal("the refused create recorded no abandoned build")
	}
}

// TestPebbleStateMachine_AbandonedChunksNeverReachAReader checks the state
// digest, asked before any hash, excludes an abandoned build's chunks, and
// that a build abandoned between a reader's cleanup and its read lock is
// cleared before the hash, the snapshot or the digest reads storage.
func TestPebbleStateMachine_AbandonedChunksNeverReachAReader(t *testing.T) {
	withChunkKeys(t, 2)
	setup := func(t *testing.T) (*PebbleStateMachine, *sealableBarrierFS, any) {
		t.Helper()
		s, fs := openIndexedSealable(t)
		if _, err := applyAll(t, s, 2, colorPuts(2*backfillSealStride)...); err != nil {
			t.Fatalf("setup puts: %v", err)
		}
		digest, err := s.Lookup(context.Background(), statedigest.Query{})
		if err != nil {
			t.Fatalf("digest: %v", err)
		}
		return s, fs, digest
	}

	t.Run("digest first", func(t *testing.T) {
		s, fs, before := setup(t)
		abandonCreate(t, s, fs, 20)
		after, err := s.Lookup(context.Background(), statedigest.Query{})
		if err != nil {
			t.Fatalf("digest: %v", err)
		}
		if !reflect.DeepEqual(after, before) {
			t.Errorf("digest after the refused create = %v; want %v, the digest before it", after, before)
		}
	})

	readers := map[string]func(*PebbleStateMachine) (any, error){
		"hash": func(s *PebbleStateMachine) (any, error) { return s.GetHash() },
		"digest": func(s *PebbleStateMachine) (any, error) {
			return s.Lookup(context.Background(), statedigest.Query{})
		},
		"snapshot": func(s *PebbleStateMachine) (any, error) {
			snap, err := s.PrepareSnapshot()
			if err != nil {
				return nil, err
			}
			ps := snap.(*sealedSnapshot).snap
			defer func() { _ = ps.Close() }()
			start, end := pebbleindex.KeyRange("by_color")
			iter, err := ps.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
			if err != nil {
				return nil, err
			}
			defer func() { _ = iter.Close() }()
			n := 0
			for iter.First(); iter.Valid(); iter.Next() {
				n++
			}
			return n, iter.Error()
		},
	}
	for name, read := range readers {
		t.Run("abandoned during "+name, func(t *testing.T) {
			s, fs, _ := setup(t)
			want, err := read(s)
			if err != nil {
				t.Fatalf("%s before: %v", name, err)
			}
			fired := false
			settledHook = func() {
				if !fired {
					fired = true
					abandonCreate(t, s, fs, 20)
				}
			}
			defer func() { settledHook = nil }()
			got, err := read(s)
			settledHook = nil
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if !fired {
				t.Fatal("the reader never settled")
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s with a build abandoned after its cleanup = %v; want %v", name, got, want)
			}
		})
	}
}

// TestPebbleStateMachine_FailedRecreateKeepsUncataloguedEntries reopens a
// store holding the entries of an index no catalog record names, so the
// reopened store does not serve it, and re-creates it in an update whose
// commit fails: the entries committed before stay in storage and the hash
// is the one before the re-create.
func TestPebbleStateMachine_FailedRecreateKeepsUncataloguedEntries(t *testing.T) {
	withChunkKeys(t, 2)
	s, fs := openIndexedSealable(t)
	const records = 5
	if _, err := applyAll(t, s, 2, colorPuts(records)...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	if _, err := applyAll(t, s, 10, colorString); err != nil {
		t.Fatalf("create: %v", err)
	}
	// A create without KeyOrder records no catalog entry, so a reopen
	// does not restore the index and its entries outlive it.
	_ = s.Close(context.Background())
	r := NewPebbleStateMachine(&pebble.Options{FS: fs})
	if _, err := r.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	if _, ok := r.indexes["by_color"]; ok {
		t.Fatal("the reopened store serves by_color without a catalog record")
	}
	before, keys := mustHash(t, r), storedIndexKeys(t, r, "by_color")
	if len(keys) != records {
		t.Fatalf("by_color holds %d keys after the reopen; want %d", len(keys), records)
	}

	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	_, err := applyAll(t, r, 20, colorString)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if got := storedIndexKeys(t, r, "by_color"); !reflect.DeepEqual(got, keys) {
		t.Errorf("by_color keys after the failed re-create = %q; want %q", got, keys)
	}
	if after := mustHash(t, r); after != before {
		t.Errorf("hash after the failed re-create = %x; want %x", after, before)
	}
}

// TestPebbleStateMachine_IndexCreateKeepsUserKeys stores user keys spelled
// as index keys of by_color are not (another name sharing its prefix, the
// retired generation namespace) and checks neither a fresh create, a
// replace whose commit fails, nor its retry deletes them (finding 1).
func TestPebbleStateMachine_IndexCreateKeepsUserKeys(t *testing.T) {
	withChunkKeys(t, 1)
	s, _ := openIndexedSealable(t)
	gen := append([]byte("idxg:"), 0, 0, 0, byte(len("by_color")))
	gen = append(gen, "by_color"...)
	gen = append(gen, 0, 0, 0, 0, 0, 0, 0, 1)
	keys := []string{"idx:by_colors:x", "idx:by_color", string(gen) + ":user", "by_color"}
	cmds := colorPuts(3)
	for _, k := range keys {
		cmds = append(cmds, putCmd(k, "v"))
	}
	if _, err := applyAll(t, s, 2, cmds...); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if _, err := applyAll(t, s, 10, colorString); err != nil {
		t.Fatalf("create: %v", err)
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
	for _, k := range keys {
		v, closer, err := s.db.Get([]byte(k))
		if err != nil {
			t.Errorf("user key %q after a create, a failed replace and its retry: %v; want it kept", k, err)
			continue
		}
		if string(v) != "v" {
			t.Errorf("user key %q = %q; want v", k, v)
		}
		_ = closer.Close()
	}
}

// TestPebbleStateMachine_DropThenCreateInOneUpdate drops a populated index
// and creates it again, without any feature flag, in one update on one
// replica and in two updates on another (finding 3). A failed commit of the
// one update leaves the old index whole; once committed both replicas hold
// every entry, the same index keys and the same hash.
func TestPebbleStateMachine_DropThenCreateInOneUpdate(t *testing.T) {
	withChunkKeys(t, 2)
	one, _ := openIndexedSealable(t)
	two, _ := openIndexedSealable(t)
	puts := colorPuts(5)
	for name, s := range map[string]*PebbleStateMachine{"one update": one, "two updates": two} {
		if _, err := applyAll(t, s, 2, puts...); err != nil {
			t.Fatalf("%s: setup puts: %v", name, err)
		}
		if _, err := applyAll(t, s, 10, colorString); err != nil {
			t.Fatalf("%s: setup create: %v", name, err)
		}
	}
	old := one.indexes["by_color"]

	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	_, err := applyAll(t, one, 20, colorDrop, colorString)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if one.indexes["by_color"] != old {
		t.Fatal("the failed drop+create left by_color other than the original")
	}
	if all, err := old.GetAll(); err != nil || len(all) != len(puts) {
		t.Errorf("by_color after the failed drop+create = %q, %v; want all %d members", all, err, len(puts))
	}

	if _, err := applyAll(t, one, 20, colorDrop, colorString); err != nil {
		t.Fatalf("drop+create in one update: %v", err)
	}
	if _, err := applyAll(t, two, 20, colorDrop); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := applyAll(t, two, 21, colorString); err != nil {
		t.Fatalf("create: %v", err)
	}
	for name, s := range map[string]*PebbleStateMachine{"one update": one, "two updates": two} {
		if all, err := s.indexes["by_color"].GetAll(); err != nil || len(all) != len(puts) {
			t.Errorf("%s: by_color after the drop and create = %q, %v; want all %d members", name, all, err, len(puts))
		}
	}
	if a, b := storedIndexKeys(t, one, "by_color"), storedIndexKeys(t, two, "by_color"); !reflect.DeepEqual(a, b) || len(a) != len(puts) {
		t.Errorf("by_color keys after one update = %q; after two = %q; want the same %d", a, b, len(puts))
	}
	if a, b := mustHash(t, one), mustHash(t, two); a != b {
		t.Errorf("GetHash after one update = %x; after two = %x", a, b)
	}
}
