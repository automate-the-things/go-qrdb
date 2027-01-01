// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// openIndexedSealable opens a PebbleStateMachine over a barrier the test
// seals, with index "by_team" on field team and one entity indexed under
// "red".
func openIndexedSealable(t *testing.T) (*PebbleStateMachine, *sealableBarrierFS) {
	t.Helper()
	var gate quiesce.Gate
	fs := &sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}
	s := NewPebbleStateMachine(&pebble.Options{FS: fs})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	create, err := protocol.EncodeIndexCreateOpts("by_team", "team", protocol.IndexCreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: create}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := s.indexes["by_team"].Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("index Put before the seal: %v", err)
	}
	if keys, err := s.indexes["by_team"].Get([]byte("red")); err != nil || len(keys) != 1 {
		t.Fatalf("index Get before the seal = %q, %v; want member/1", keys, err)
	}
	return s, fs
}

func wantSealedErr(t *testing.T, what string, err error) {
	t.Helper()
	var sealed *pebbleStorage.SealedError
	if !errors.As(err, &sealed) {
		t.Errorf("%s on a sealed barrier = %v; want a *SealedError", what, err)
	}
}

// TestPebbleStateMachine_SealedBarrierGatesIndexDirectly checks the index a
// store creates is gated on the store's seal watch itself: called directly,
// past every store entry point, each of its key-touching methods refuses a
// sealed barrier with a *SealedError rather than reading or writing the raw
// database (#1821).
func TestPebbleStateMachine_SealedBarrierGatesIndexDirectly(t *testing.T) {
	s, fs := openIndexedSealable(t)
	idx := s.indexes["by_team"]
	fs.sealed.Store(true)

	keys, err := idx.Get([]byte("red"))
	wantSealedErr(t, "index Get", err)
	if len(keys) != 0 {
		t.Errorf("index Get on a sealed barrier answered %q", keys)
	}
	_, err = idx.Scan(nil, nil)
	wantSealedErr(t, "index Scan", err)
	_, err = idx.GetAll()
	wantSealedErr(t, "index GetAll", err)
	wantSealedErr(t, "index Put", idx.Put([]byte("member/2"), []byte("blue")))
	wantSealedErr(t, "index Delete", idx.Delete([]byte("member/1"), []byte("red")))
	wantSealedErr(t, "index Clear", idx.Clear())

	// Unsealed again, the refused writes changed nothing.
	fs.sealed.Store(false)
	all, err := idx.GetAll()
	if err != nil || len(all) != 1 || string(all[0]) != "member/1" {
		t.Errorf("index after the refused writes = %q, %v; want only member/1", all, err)
	}
}

// TestPebbleStateMachine_IndexLookupsRefuseABarrierSealedAfterAdmission checks
// the index lookups answered from memory refuse, as an index scan does, once
// the barrier seals after the lookup's admission, so a sealed store confirms
// neither an index name nor its owner.
func TestPebbleStateMachine_IndexLookupsRefuseABarrierSealedAfterAdmission(t *testing.T) {
	for name, query := range map[string]interface{}{
		"definition":            index.IndexDefinitionRequest{IndexName: "by_team"},
		"definition of no name": index.IndexDefinitionRequest{IndexName: "absent"},
		"list":                  index.IndexListRequest{},
	} {
		t.Run(name, func(t *testing.T) {
			s, fs := openIndexedSealable(t)
			lookupAdmittedHook = func() { fs.sealed.Store(true) }
			defer func() { lookupAdmittedHook = nil }()
			res, err := s.Lookup(context.Background(), query)
			wantSealedErr(t, "Lookup "+name, err)
			if res != nil {
				t.Errorf("Lookup %s on a sealed barrier answered %v", name, res)
			}
		})
	}
}

// TestPebbleStateMachine_SealedBarrierGatesRestoredIndex checks an index
// reopened from the catalog (restoreIndexes) is gated on the store's seal
// watch as a created one is: on a sealed barrier the restored handle's Get
// refuses with a *SealedError and no keys.
func TestPebbleStateMachine_SealedBarrierGatesRestoredIndex(t *testing.T) {
	var gate quiesce.Gate
	fs := &sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}
	open := func() *PebbleStateMachine {
		s := NewPebbleStateMachine(&pebble.Options{FS: fs})
		if _, err := s.Open(context.Background(), "sm", nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	s := open()
	create, err := protocol.EncodeIndexCreateOpts("by_team", "team", protocol.IndexCreateOptions{Catalog: true, KeyOrder: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: create}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := s.indexes["by_team"].Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("index Put: %v", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := open()
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	idx, ok := reopened.indexes["by_team"]
	if !ok {
		t.Fatal("by_team was not restored from the catalog")
	}
	if keys, err := idx.Get([]byte("red")); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Fatalf("restored index Get before the seal = %q, %v; want member/1", keys, err)
	}
	fs.sealed.Store(true)
	keys, err := idx.Get([]byte("red"))
	wantSealedErr(t, "restored index Get", err)
	if len(keys) != 0 {
		t.Errorf("restored index Get on a sealed barrier answered %q", keys)
	}
}

// TestPebbleStateMachine_IndexCreateRefusesBarrierSealedAfterAdmission
// checks an index create whose Update was admitted before the barrier sealed
// refuses at its own seal admission, before it closes, clears or backfills
// anything: a fresh index is not installed, and a re-create of an existing
// index at another value type leaves the existing index open and intact.
// Update itself refuses a barrier sealed before admission, so the seal lands
// after it (#1821).
func TestPebbleStateMachine_IndexCreateRefusesBarrierSealedAfterAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts protocol.IndexCreateOptions
	}{
		{"fresh", protocol.IndexCreateOptions{}},
		{"by_team", protocol.IndexCreateOptions{Numeric: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fs := openIndexedSealable(t)
			existing := s.indexes["by_team"]
			create, err := protocol.EncodeIndexCreateOpts(tc.name, "team", tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			updateAdmittedHook = func() { fs.sealed.Store(true) }
			defer func() { updateAdmittedHook = nil }()
			err = s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: create}}, make([]sm.Result, 1))
			wantSealedErr(t, "Update index create admitted before the seal", err)

			updateAdmittedHook = nil
			fs.sealed.Store(false)
			if tc.name == "fresh" {
				if _, ok := s.indexes[tc.name]; ok {
					t.Errorf("refused create installed index %q", tc.name)
				}
				return
			}
			if s.indexes["by_team"] != existing || s.indexValueTypes["by_team"] == index.IndexValueTypeNumeric {
				t.Errorf("refused re-create replaced index by_team")
			}
			if keys, err := existing.Get([]byte("red")); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
				t.Errorf("existing index after the refused re-create: Get = %q, %v; want member/1", keys, err)
			}
		})
	}
}

// TestPebbleStateMachine_IndexCreateCommitsWhenOnlyGateClosesAfterAdmission
// checks an index create inside an Update admitted before the quiesce gate
// closed reuses the update's admission: a gate close alone (the seal's drain
// waiting for the update) does not refuse it, and the create commits, a
// fresh index and a re-create at another value type alike (#1821).
func TestPebbleStateMachine_IndexCreateCommitsWhenOnlyGateClosesAfterAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts protocol.IndexCreateOptions
	}{
		{"fresh", protocol.IndexCreateOptions{}},
		{"by_team", protocol.IndexCreateOptions{Numeric: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fs := openIndexedSealable(t)
			create, err := protocol.EncodeIndexCreateOpts(tc.name, "team", tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			updateAdmittedHook = func() { fs.gate.Close() }
			defer func() { updateAdmittedHook = nil }()
			err = s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: create}}, make([]sm.Result, 1))
			updateAdmittedHook = nil
			fs.gate.Reopen()
			if err != nil {
				t.Fatalf("Update index create admitted before the gate closed = %v; want it committed", err)
			}
			if _, ok := s.indexes[tc.name]; !ok {
				t.Fatalf("create admitted before the gate closed did not install index %q", tc.name)
			}
			if tc.name == "by_team" && s.indexValueTypes["by_team"] != index.IndexValueTypeNumeric {
				t.Errorf("re-create admitted before the gate closed kept the old value type")
			}
		})
	}
}

// TestPebbleStateMachine_DirectIndexCallRefusedAfterGateClose checks a
// direct call to a store-created index takes an admission of its own: once
// the quiesce gate has closed, before the barrier reports sealed, the call
// is refused with a *SealedError, and it is served again once the gate
// reopens (#1821).
func TestPebbleStateMachine_DirectIndexCallRefusedAfterGateClose(t *testing.T) {
	s, fs := openIndexedSealable(t)
	idx := s.indexes["by_team"]
	fs.gate.Close()
	keys, err := idx.Get([]byte("red"))
	wantSealedErr(t, "index Get after the gate closed", err)
	if len(keys) != 0 {
		t.Errorf("index Get after the gate closed answered %q", keys)
	}
	_, err = idx.Scan(nil, nil)
	wantSealedErr(t, "index Scan after the gate closed", err)
	wantSealedErr(t, "index Put after the gate closed", idx.Put([]byte("member/2"), []byte("blue")))

	fs.gate.Reopen()
	if keys, err := idx.Get([]byte("red")); err != nil || len(keys) != 1 {
		t.Errorf("index Get after the gate reopened = %q, %v; want member/1", keys, err)
	}
}

// TestPebbleStateMachine_AdmittedIndexCallCompletesDuringDrain checks a
// direct index call admitted before the quiesce gate closed holds the
// store's lease for its whole database access: the seal's drain waits for
// it, and the call completes with its answer rather than being refused
// mid-read (#1821).
func TestPebbleStateMachine_AdmittedIndexCallCompletesDuringDrain(t *testing.T) {
	s, fs := openIndexedSealable(t)
	idx := s.indexes["by_team"]
	drained := make(chan error, 1)
	waited := false
	indexAdmittedHook = func() {
		indexAdmittedHook = nil
		fs.gate.Close()
		go func() { drained <- fs.gate.Drain(10 * time.Second) }()
		select {
		case err := <-drained:
			t.Errorf("drain returned %v while an admitted index call was in flight", err)
		case <-time.After(100 * time.Millisecond):
			waited = true
		}
	}
	defer func() { indexAdmittedHook = nil }()

	keys, err := idx.Get([]byte("red"))
	if err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Fatalf("index Get admitted before the gate closed = %q, %v; want member/1", keys, err)
	}
	if !waited {
		t.Fatalf("the admitted call never ran with the gate closed")
	}
	if err := <-drained; err != nil {
		t.Fatalf("drain after the admitted call finished = %v; want nil", err)
	}
	fs.gate.Reopen()
}

// TestPebbleStateMachine_IndexCreateBackfillRefusedBySeal checks a seal that
// lands while an index create backfills existing keys fails the create
// rather than publishing an index missing the entries the seal cut off: no
// definition is installed, and the create's retry after the barrier unseals
// builds every entry, so the unique index then refuses a duplicate (#1821).
func TestPebbleStateMachine_IndexCreateBackfillRefusedBySeal(t *testing.T) {
	s, fs := openIndexedSealable(t)
	const members = 5
	entries := make([]sm.Entry, 0, members)
	for i := 0; i < members; i++ {
		put := mustEncode(kv.EncodePut([]byte(fmt.Sprintf("member/%d", i+10)), []byte(fmt.Sprintf(`{"badge":"b%d"}`, i))))
		entries = append(entries, sm.Entry{Index: uint64(2 + i), Cmd: put})
	}
	if err := s.Update(context.Background(), entries, make([]sm.Result, len(entries))); err != nil {
		t.Fatalf("Update puts: %v", err)
	}
	create, err := protocol.EncodeIndexCreateOpts("by_badge", "badge", protocol.IndexCreateOptions{Unique: true})
	if err != nil {
		t.Fatal(err)
	}

	inserted := 0
	backfillEntryHook = func() {
		if inserted++; inserted == 3 {
			fs.sealed.Store(true)
		}
	}
	defer func() { backfillEntryHook = nil }()
	err = s.Update(context.Background(), []sm.Entry{{Index: 10, Cmd: create}}, make([]sm.Result, 1))
	backfillEntryHook = nil
	fs.sealed.Store(false)
	if inserted < 3 {
		t.Fatalf("the backfill inserted %d entries; the seal never landed during it", inserted)
	}
	wantSealedErr(t, "index create sealed mid-backfill", err)
	if _, ok := s.indexes["by_badge"]; ok {
		t.Fatalf("index create sealed mid-backfill published by_badge")
	}

	if err := s.Update(context.Background(), []sm.Entry{{Index: 11, Cmd: create}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("index create retried after the unseal: %v", err)
	}
	idx, ok := s.indexes["by_badge"]
	if !ok {
		t.Fatalf("retried create did not publish by_badge")
	}
	all, err := idx.GetAll()
	if err != nil || len(all) != members {
		t.Fatalf("by_badge after the retry = %q, %v; want all %d members", all, err, members)
	}
	var dup *index.UniqueViolationError
	if err := idx.Put([]byte("member/99"), []byte("b4")); !errors.As(err, &dup) {
		t.Fatalf("unique by_badge Put of a duplicate = %v; want *index.UniqueViolationError", err)
	}
}

// TestPebbleStateMachine_IndexReplaceSealedMidBackfillKeepsOldIndex checks
// a create that replaces a populated unique index stages the clear and the
// rebuild with its update: a seal landing mid-backfill refuses the update
// and leaves the old index published, open, holding every entry and
// refusing a duplicate, and the create's retry after the unseal builds the
// new index whole and retires the old one (#1821).
func TestPebbleStateMachine_IndexReplaceSealedMidBackfillKeepsOldIndex(t *testing.T) {
	s, fs := openIndexedSealable(t)
	const members = 5
	entries := make([]sm.Entry, 0, members)
	for i := 0; i < members; i++ {
		put := mustEncode(kv.EncodePut([]byte(fmt.Sprintf("member/%d", i+10)), []byte(fmt.Sprintf(`{"badge":"%d"}`, i+1))))
		entries = append(entries, sm.Entry{Index: uint64(2 + i), Cmd: put})
	}
	if err := s.Update(context.Background(), entries, make([]sm.Result, len(entries))); err != nil {
		t.Fatalf("Update puts: %v", err)
	}
	// Neither the create nor the replace carries a feature flag: the
	// replace is the generation-0 rebuild every replica applies.
	create, err := protocol.EncodeIndexCreateOpts("by_badge", "badge", protocol.IndexCreateOptions{Unique: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(context.Background(), []sm.Entry{{Index: uint64(2 + members), Cmd: create}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update create: %v", err)
	}
	old := s.indexes["by_badge"]
	if all, err := old.GetAll(); err != nil || len(all) != members {
		t.Fatalf("by_badge before the replace = %q, %v; want all %d members", all, err, members)
	}

	replace, err := protocol.EncodeIndexCreateOpts("by_badge", "badge", protocol.IndexCreateOptions{Unique: true, Numeric: true})
	if err != nil {
		t.Fatal(err)
	}
	inserted := 0
	// A direct call to the old handle while the replacement is in flight,
	// its range emptied and partly rebuilt, is refused.
	var inFlightErr error
	backfillEntryHook = func() {
		if inserted++; inserted == 2 {
			_, inFlightErr = old.GetAll()
		}
		if inserted == 3 {
			fs.sealed.Store(true)
		}
	}
	defer func() { backfillEntryHook = nil }()
	err = s.Update(context.Background(), []sm.Entry{{Index: 20, Cmd: replace}}, make([]sm.Result, 1))
	if inserted >= 2 {
		var inFlight *indexReplacingError
		if !errors.As(inFlightErr, &inFlight) {
			t.Fatalf("old by_badge GetAll during the replacement = %v; want *indexReplacingError", inFlightErr)
		}
	}
	backfillEntryHook = nil
	fs.sealed.Store(false)
	if inserted < 3 {
		t.Fatalf("the backfill inserted %d entries; the seal never landed during it", inserted)
	}
	wantSealedErr(t, "index replace sealed mid-backfill", err)

	if got := s.indexes["by_badge"]; got != old {
		t.Fatalf("index replace sealed mid-backfill published %v; want the old index", got)
	}
	if s.indexValueTypes["by_badge"] != index.IndexValueTypeString {
		t.Fatalf("by_badge value type after the refused replace = %v; want the old string type", s.indexValueTypes["by_badge"])
	}
	// The replace built in place and left the range partly rebuilt. A
	// direct call to the old handle right after the unseal never reads or
	// writes it: when the store cannot put the replaced entries back first
	// (here a reader holds s.mu), the call refuses.
	var replacing *indexReplacingError
	s.mu.RLock()
	_, getErr := old.GetAll()
	putErr := old.Put([]byte("member/99"), []byte("3"))
	s.mu.RUnlock()
	if !errors.As(getErr, &replacing) {
		t.Fatalf("old by_badge GetAll before the undo = %v; want *indexReplacingError", getErr)
	}
	if !errors.As(putErr, &replacing) {
		t.Fatalf("old unique by_badge Put of a duplicate before the undo = %v; want *indexReplacingError", putErr)
	}
	// Otherwise the call itself puts them back from their backup first, as
	// every read path does (rlockSettled).
	all, err := old.GetAll()
	if err != nil || len(all) != members {
		t.Fatalf("old by_badge after the refused replace = %q, %v; want all %d members", all, err, members)
	}
	var dup *index.UniqueViolationError
	if err := old.Put([]byte("member/99"), []byte("3")); !errors.As(err, &dup) {
		t.Fatalf("old unique by_badge Put of a duplicate = %v; want *index.UniqueViolationError", err)
	}

	if err := s.Update(context.Background(), []sm.Entry{{Index: 21, Cmd: replace}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("index replace retried after the unseal: %v", err)
	}
	idx := s.indexes["by_badge"]
	if idx == old || s.indexValueTypes["by_badge"] != index.IndexValueTypeNumeric {
		t.Fatalf("retried replace did not publish the numeric by_badge")
	}
	if all, err := idx.GetAll(); err != nil || len(all) != members {
		t.Fatalf("by_badge after the retry = %q, %v; want all %d members", all, err, members)
	}
	if err := idx.Put([]byte("member/99"), []byte("3")); !errors.As(err, &dup) {
		t.Fatalf("new unique by_badge Put of a duplicate = %v; want *index.UniqueViolationError", err)
	}
	var closed *index.ClosedError
	if _, err := old.Get([]byte("3")); !errors.As(err, &closed) {
		t.Fatalf("replaced by_badge Get after the commit = %v; want *index.ClosedError", err)
	}
}

// TestPebbleStateMachine_IndexedOverwriteSealedAfterDeleteKeepsOldEntry
// checks an indexed overwrite stages its index Delete and Put with the
// record: a seal landing after the Delete of the old entry was staged
// refuses the Put and the update, and after the unseal the record keeps
// its old value and a lookup of the old value still finds it (#1821).
func TestPebbleStateMachine_IndexedOverwriteSealedAfterDeleteKeepsOldEntry(t *testing.T) {
	s, fs := openIndexedSealable(t)
	put := mustEncode(kv.EncodePut([]byte("member/20"), []byte(`{"team":"red"}`)))
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: put}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update put: %v", err)
	}
	overwrite := mustEncode(kv.EncodePut([]byte("member/20"), []byte(`{"team":"blue"}`)))
	staged := false
	indexDeleteStagedHook = func() {
		staged = true
		fs.sealed.Store(true)
	}
	defer func() { indexDeleteStagedHook = nil }()
	err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: overwrite}}, make([]sm.Result, 1))
	indexDeleteStagedHook = nil
	fs.sealed.Store(false)
	if !staged {
		t.Fatalf("the overwrite never staged its index Delete")
	}
	wantSealedErr(t, "indexed overwrite sealed after its index Delete", err)

	idx := s.indexes["by_team"]
	red, err := idx.Get([]byte("red"))
	if err != nil {
		t.Fatalf("Get red after the refused overwrite: %v", err)
	}
	found := false
	for _, k := range red {
		found = found || string(k) == "member/20"
	}
	if !found {
		t.Fatalf("Get red after the refused overwrite = %q; want member/20 still indexed", red)
	}
	if blue, err := idx.Get([]byte("blue")); err != nil || len(blue) != 0 {
		t.Fatalf("Get blue after the refused overwrite = %q, %v; want none", blue, err)
	}
	got, err := s.Lookup(context.Background(), []byte("member/20"))
	if err != nil {
		t.Fatalf("Lookup member/20: %v", err)
	}
	if v, ok := got.([]byte); !ok || string(v) != `{"team":"red"}` {
		t.Fatalf("member/20 after the refused overwrite = %v; want the red record", got)
	}
}
