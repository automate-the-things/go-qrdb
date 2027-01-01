// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
)

// applyAll applies cmds as one Update at indexes first, first+1, ... and
// returns the results.
func applyAll(t *testing.T, s *PebbleStateMachine, first uint64, cmds ...[]byte) ([]sm.Result, error) {
	t.Helper()
	entries := make([]sm.Entry, len(cmds))
	for i, c := range cmds {
		entries[i] = sm.Entry{Index: first + uint64(i), Cmd: c}
	}
	results := make([]sm.Result, len(cmds))
	return results, s.Update(context.Background(), entries, results)
}

func putCmd(key, value string) []byte {
	return mustEncode(kv.EncodePut([]byte(key), []byte(value)))
}

func createCmd(name, field string, opts protocol.IndexCreateOptions) []byte {
	return mustEncode(protocol.EncodeIndexCreateOpts(name, field, opts))
}

// indexKeys returns what idx holds under value, as strings.
func indexKeys(t *testing.T, idx index.Index, value string) []string {
	t.Helper()
	keys, err := idx.Get([]byte(value))
	if err != nil {
		t.Fatalf("Get %q: %v", value, err)
	}
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = string(k)
	}
	return out
}

// TestPebbleStateMachine_RescopeReadsTheUpdateBatch checks a unique rescope
// of a value-ordered create checks the records the backfill indexes: a
// duplicate put earlier in the same update refuses it, and a duplicate
// deleted earlier in the same update no longer does, the rebuilt index
// holding every remaining record.
func TestPebbleStateMachine_RescopeReadsTheUpdateBatch(t *testing.T) {
	rescope := protocol.IndexCreateOptions{Unique: true, KeyPrefix: "member/", Rescope: true, KeyOrder: true, KeyOrderRecord: true}
	setup := func(t *testing.T, records ...string) *PebbleStateMachine {
		t.Helper()
		s, _ := openIndexedSealable(t)
		cmds := [][]byte{createCmd("by_email", "email", protocol.IndexCreateOptions{Unique: true, KeyPrefix: "other/", Rescope: true, KeyOrder: true, KeyOrderRecord: true})}
		for i := 0; i+1 < len(records); i += 2 {
			cmds = append(cmds, putCmd(records[i], records[i+1]))
		}
		if _, err := applyAll(t, s, 2, cmds...); err != nil {
			t.Fatalf("setup Update: %v", err)
		}
		return s
	}

	t.Run("duplicate put in the update refuses", func(t *testing.T) {
		s := setup(t, "member/1", `{"email":"a"}`)
		scope := string(s.indexScopes["by_email"])
		res, err := applyAll(t, s, 10, putCmd("member/2", `{"email":"a"}`), createCmd("by_email", "email", rescope))
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if want := engine.RescopeConflictResult("by_email"); !reflect.DeepEqual(res[1], want) {
			t.Fatalf("rescope over a duplicate put in the same update = %+v; want the rescope conflict %+v", res[1], want)
		}
		if got := string(s.indexScopes["by_email"]); got != scope {
			t.Fatalf("refused rescope changed the scope from %q to %q", scope, got)
		}
	})

	// A key-order rescope without KeyOrderRecord checks committed storage,
	// as the merge base does (docs/SPEC.md: a command form keeps its rules
	// across a rolling upgrade), so a duplicate put staged earlier in the
	// same Update does not refuse it.
	t.Run("legacy key-order rescope checks committed storage", func(t *testing.T) {
		s, _ := openIndexedSealable(t)
		legacy := rescope
		legacy.KeyOrderRecord = false
		created := legacy
		created.KeyPrefix = "other/"
		if _, err := applyAll(t, s, 2, createCmd("by_email", "email", created), putCmd("member/1", `{"email":"a"}`)); err != nil {
			t.Fatalf("setup Update: %v", err)
		}
		res, err := applyAll(t, s, 10, putCmd("member/2", `{"email":"a"}`), createCmd("by_email", "email", legacy))
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if res[1].Value != 1 || len(res[1].Data) != 0 {
			t.Fatalf("legacy rescope over a duplicate put in the same update = %+v; want success, as on the merge base", res[1])
		}
		if got := string(s.indexScopes["by_email"]); got != "member/" {
			t.Fatalf("legacy rescope scope = %q; want member/", got)
		}
	})

	t.Run("duplicate deleted in the update succeeds", func(t *testing.T) {
		s := setup(t, "member/1", `{"email":"a"}`, "member/2", `{"email":"a"}`, "member/3", `{"email":"b"}`)
		del := mustEncode(kv.EncodeDelete([]byte("member/2")))
		res, err := applyAll(t, s, 10, del, createCmd("by_email", "email", rescope))
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if res[1].Value != 1 || len(res[1].Data) != 0 {
			t.Fatalf("rescope after the duplicate's delete = %+v; want success", res[1])
		}
		idx := s.indexes["by_email"]
		if got := indexKeys(t, idx, "a"); !reflect.DeepEqual(got, []string{"member/1"}) {
			t.Errorf("by_email a = %q; want [member/1]", got)
		}
		if got := indexKeys(t, idx, "b"); !reflect.DeepEqual(got, []string{"member/3"}) {
			t.Errorf("by_email b = %q; want [member/3]", got)
		}
	})
}

// TestPebbleStateMachine_CreateSourceFollowsKeyOrder checks a fresh unique
// create applied after a put in the same update indexes the pending record
// only when it carries KeyOrder; without it the create reads committed
// storage, as a replica that predates the flag does.
func TestPebbleStateMachine_CreateSourceFollowsKeyOrder(t *testing.T) {
	for _, flagged := range []bool{true, false} {
		s, _ := openIndexedSealable(t)
		opts := protocol.IndexCreateOptions{Unique: true, KeyOrder: flagged}
		if _, err := applyAll(t, s, 2, putCmd("member/9", `{"email":"z"}`), createCmd("by_email", "email", opts)); err != nil {
			t.Fatalf("flagged %v: Update: %v", flagged, err)
		}
		got := indexKeys(t, s.indexes["by_email"], "z")
		if flagged && !reflect.DeepEqual(got, []string{"member/9"}) {
			t.Errorf("flagged create = %q; want the pending member/9", got)
		}
		if !flagged && len(got) != 0 {
			t.Errorf("unflagged create = %q; want nothing (committed storage only)", got)
		}
	}
}

// TestPebbleStateMachine_CreateFormDecidesWhatItReads applies two puts and a
// unique create at their key scope in one Update, for each form of the
// create. One put repeats a value the scope holds, the other brings a new
// one: a create whose duplicate check reads the update's batch is refused,
// and one whose refill reads it indexes the new value. Every other create
// answers and indexes as committed storage has it.
func TestPebbleStateMachine_CreateFormDecidesWhatItReads(t *testing.T) {
	rescope := protocol.IndexCreateOptions{Unique: true, KeyPrefix: "member/", Rescope: true}
	with := func(opts protocol.IndexCreateOptions, set func(*protocol.IndexCreateOptions)) protocol.IndexCreateOptions {
		set(&opts)
		return opts
	}
	at := func(opts protocol.IndexCreateOptions) protocol.IndexCreateOptions {
		opts.KeyPrefix = "other/"
		return opts
	}
	keyOrder := with(rescope, func(o *protocol.IndexCreateOptions) { o.KeyOrder = true })
	revised := with(keyOrder, func(o *protocol.IndexCreateOptions) { o.KeyOrderRecord = true })
	numeric := with(rescope, func(o *protocol.IndexCreateOptions) { o.Numeric = true })
	numericKeyOrder := with(keyOrder, func(o *protocol.IndexCreateOptions) { o.Numeric = true })
	for _, tc := range []struct {
		name string
		// had is the index at other/ the create replaces.
		had  protocol.IndexCreateOptions
		opts protocol.IndexCreateOptions
		// ahead are commands between the puts and the create.
		ahead [][]byte
		// refused has the create answer the rescope conflict.
		refused bool
		// pending has the index hold the new value.
		pending bool
	}{
		{name: "no flag", had: at(rescope), opts: rescope},
		{name: "KeyOrder", had: at(keyOrder), opts: keyOrder, pending: true},
		{name: "KeyOrder and KeyOrderRecord", had: at(revised), opts: revised, refused: true},
		{name: "no flag over an ordered index", had: at(keyOrder), opts: rescope, pending: true},
		{name: "numeric", had: at(numeric), opts: numeric},
		{name: "numeric, KeyOrder", had: at(numericKeyOrder), opts: numericKeyOrder, pending: true},
		{name: "type and scope change without a flag", had: at(rescope),
			opts: protocol.IndexCreateOptions{Unique: true, Numeric: true, KeyPrefix: "member/"}},
		{name: "type and scope change, KeyOrder and KeyOrderRecord", had: at(rescope), refused: true,
			opts: protocol.IndexCreateOptions{Unique: true, Numeric: true, KeyPrefix: "member/", KeyOrder: true, KeyOrderRecord: true}},
		{name: "no flag, after a revised create and a drop of the name", had: at(rescope), opts: rescope, pending: true,
			ahead: [][]byte{createCmd("by_email", "email", at(revised)), mustEncode(protocol.EncodeIndexDrop("by_email"))}},
		{name: "no flag, after a revised and a numeric create of the name", had: at(rescope), opts: rescope, refused: true,
			ahead: [][]byte{createCmd("by_email", "email", at(revised)), createCmd("by_email", "email", at(numeric))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := openIndexedSealable(t)
			if _, err := applyAll(t, s, 2, putCmd("member/1", `{"email":"1"}`), createCmd("by_email", "email", tc.had)); err != nil {
				t.Fatalf("setup Update: %v", err)
			}
			cmds := append([][]byte{putCmd("member/2", `{"email":"1"}`), putCmd("member/3", `{"email":"3"}`)}, tc.ahead...)
			all, err := applyAll(t, s, 10, append(cmds, createCmd("by_email", "email", tc.opts))...)
			if err != nil {
				t.Fatalf("Update: %v", err)
			}
			res := all[len(all)-1]
			if tc.refused {
				if want := engine.RescopeConflictResult("by_email"); !reflect.DeepEqual(res, want) {
					t.Errorf("create = %+v; want the rescope conflict %+v", res, want)
				}
				if got := string(s.indexScopes["by_email"]); got != "other/" {
					t.Errorf("scope after the refused create = %q; want other/", got)
				}
				return
			}
			if res.Value != 1 || len(res.Data) != 0 {
				t.Fatalf("create = %+v; want success", res)
			}
			if got := indexKeys(t, s.indexes["by_email"], "1"); !reflect.DeepEqual(got, []string{"member/1"}) {
				t.Errorf("by_email 1 = %q; want [member/1]", got)
			}
			want := []string{}
			if tc.pending {
				want = append(want, "member/3")
			}
			if got := indexKeys(t, s.indexes["by_email"], "3"); !reflect.DeepEqual(got, want) {
				t.Errorf("by_email 3 = %q; want %q", got, want)
			}
		})
	}
}

// episodeFS is a sealable barrier that also refuses sstables while sealed,
// so a flush during the seal fails and begins a sealed episode, and the
// retry after the unseal ends it.
type episodeFS struct {
	*sealableBarrierFS
}

func (fs episodeFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	if fs.sealed.Load() && strings.HasSuffix(name, ".sst") {
		return nil, errors.New("test barrier sealed")
	}
	return fs.sealableBarrierFS.Create(name, category)
}

// runSealEpisode begins a sealed episode on s, with a flush the sealed
// barrier refuses, and ends it with the flush's retry once unsealed.
func runSealEpisode(t *testing.T, s *PebbleStateMachine, fs episodeFS) {
	t.Helper()
	waitFor := func(what string, cond func() bool) {
		for deadline := time.Now().Add(30 * time.Second); !cond(); {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}
	fs.sealed.Store(true)
	if err := s.db.Set([]byte("episode/flush"), []byte("x"), pebble.NoSync); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := s.db.AsyncFlush(); err != nil {
		t.Fatalf("AsyncFlush: %v", err)
	}
	waitFor("the episode to begin", func() bool { return s.seals.Err() != nil })
	fs.sealed.Store(false)
	waitFor("the episode to end", func() bool { return s.seals.Err() == nil })
}

func lastAppliedOf(t *testing.T, s *PebbleStateMachine) uint64 {
	t.Helper()
	v, closer, err := s.db.Get([]byte(metaKeyLastApplied))
	if err != nil {
		t.Fatalf("lastApplied: %v", err)
	}
	defer func() { _ = closer.Close() }()
	return binary.LittleEndian.Uint64(v)
}

// TestPebbleStateMachine_UpdateRefusedByEpisodeBeforeCommit checks a sealed
// episode that begins and ends between an update's last staged index write
// and its commit refuses the update: the barrier sealed under it, so
// neither the record, its index entry nor lastApplied may become durable.
func TestPebbleStateMachine_UpdateRefusedByEpisodeBeforeCommit(t *testing.T) {
	var gate quiesce.Gate
	fs := episodeFS{&sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}}
	s := NewPebbleStateMachine(&pebble.Options{FS: fs})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	if _, err := applyAll(t, s, 1, createCmd("by_team", "team", protocol.IndexCreateOptions{})); err != nil {
		t.Fatalf("create: %v", err)
	}

	ran := false
	beforeCommitHook = func() {
		ran = true
		runSealEpisode(t, s, fs)
	}
	defer func() { beforeCommitHook = nil }()
	_, err := applyAll(t, s, 2, putCmd("member/2", `{"team":"blue"}`))
	beforeCommitHook = nil
	if !ran {
		t.Fatal("the update never reached its commit")
	}
	wantSealedErr(t, "Update with an episode between its index writes and its commit", err)

	if _, closer, err := s.db.Get([]byte("member/2")); !errors.Is(err, pebble.ErrNotFound) {
		if err == nil {
			_ = closer.Close()
		}
		t.Errorf("record of the refused update: Get err = %v; want not found", err)
	}
	if got := indexKeys(t, s.indexes["by_team"], "blue"); len(got) != 0 {
		t.Errorf("index entry of the refused update = %q; want none", got)
	}
	if got := lastAppliedOf(t, s); got != 1 {
		t.Errorf("lastApplied after the refused update = %d; want 1", got)
	}
}

// TestPebbleStateMachine_FailedCommitUnwindsIndexChanges checks a commit
// failure after a create, a replacement and two drops have staged their
// index-map changes runs every undo in reverse order: the new index is
// gone, and the replaced-then-dropped and the dropped index are back with
// their original definitions, entries and open handles.
func TestPebbleStateMachine_FailedCommitUnwindsIndexChanges(t *testing.T) {
	s, _ := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, putCmd("member/7", `{"badge":"gold"}`)); err != nil {
		t.Fatalf("setup put: %v", err)
	}
	if _, err := applyAll(t, s, 3, createCmd("by_badge", "badge", protocol.IndexCreateOptions{Unique: true})); err != nil {
		t.Fatalf("setup create: %v", err)
	}
	team, badge := s.indexes["by_team"], s.indexes["by_badge"]
	teamType := s.indexValueTypes["by_team"]

	commit := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return errors.New("injected commit failure") }
	defer func() { commitPebbleBatch = commit }()
	// The replacement of by_team builds in place and the failed commit
	// records it abandoned: the settle every read path runs first
	// (rlockSettled) puts its original entries back from their backup.
	_, err := applyAll(t, s, 10,
		createCmd("by_new", "team", protocol.IndexCreateOptions{}),
		createCmd("by_team", "team", protocol.IndexCreateOptions{Numeric: true}),
		mustEncode(protocol.EncodeIndexDrop("by_team")),
		mustEncode(protocol.EncodeIndexDrop("by_badge")),
	)
	commitPebbleBatch = commit
	if err == nil {
		t.Fatal("Update with a failing commit succeeded")
	}
	if err := s.settleAbandonedBuilds(); err != nil {
		t.Fatalf("settle after the failed update: %v", err)
	}

	if _, ok := s.indexes["by_new"]; ok {
		t.Error("the failed update's new index by_new is still published")
	}
	if s.indexes["by_team"] != team || s.indexValueTypes["by_team"] != teamType || s.indexFields["by_team"] != "team" {
		t.Errorf("by_team after the unwind = %p (type %v, field %q); want the original %p (type %v)",
			s.indexes["by_team"], s.indexValueTypes["by_team"], s.indexFields["by_team"], team, teamType)
	}
	if s.indexes["by_badge"] != badge || s.indexFields["by_badge"] != "badge" {
		t.Errorf("by_badge after the unwind = %p; want the original %p", s.indexes["by_badge"], badge)
	}
	if got := indexKeys(t, team, "red"); !reflect.DeepEqual(got, []string{"member/1"}) {
		t.Errorf("by_team red after the unwind = %q; want [member/1]", got)
	}
	if got := indexKeys(t, badge, "gold"); !reflect.DeepEqual(got, []string{"member/7"}) {
		t.Errorf("by_badge gold after the unwind = %q; want [member/7]", got)
	}
	// The restored unique index still enforces its uniqueness.
	if err := badge.Put([]byte("member/8"), []byte("gold")); err == nil {
		t.Error("restored unique by_badge accepted a duplicate")
	}
}

// TestPebbleStateMachine_RescopeNotScannedAfterSealAtAdmission checks the
// create handler's own seal check: a barrier sealed after the update was
// admitted refuses a unique rescope before its duplicate scan is entered.
func TestPebbleStateMachine_RescopeNotScannedAfterSealAtAdmission(t *testing.T) {
	s, fs := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2,
		createCmd("by_email", "email", protocol.IndexCreateOptions{Unique: true, KeyPrefix: "other/", Rescope: true}),
		putCmd("member/1", `{"email":"a"}`),
	); err != nil {
		t.Fatalf("setup Update: %v", err)
	}
	existing := s.indexes["by_email"]
	scanned := false
	rescopeScanHook = func() { scanned = true }
	updateAdmittedHook = func() { fs.sealed.Store(true) }
	defer func() { rescopeScanHook, updateAdmittedHook = nil, nil }()
	_, err := applyAll(t, s, 10, createCmd("by_email", "email", protocol.IndexCreateOptions{Unique: true, KeyPrefix: "member/", Rescope: true}))
	rescopeScanHook, updateAdmittedHook = nil, nil
	fs.sealed.Store(false)
	wantSealedErr(t, "Update unique rescope admitted before the seal", err)
	if scanned {
		t.Error("the rescope's duplicate scan ran after the barrier sealed")
	}
	if s.indexes["by_email"] != existing {
		t.Error("the refused rescope replaced by_email")
	}
}
