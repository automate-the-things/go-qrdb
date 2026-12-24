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

package store

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// sealUnderAdmission takes an admission of s's watch and then seals the
// barrier, as a seal landing while an index build runs under it. The
// barrier unseals again before s closes.
func sealUnderAdmission(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS) *pebbleStorage.Admission {
	t.Helper()
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	fs.sealed.Store(true)
	t.Cleanup(func() {
		fs.sealed.Store(false)
		adm.Done()
	})
	return adm
}

// wantKey fails t unless committed storage holds key with value want.
func wantKey(t *testing.T, db *pebble.DB, key, want []byte) {
	t.Helper()
	v, closer, err := db.Get(key)
	if err != nil {
		t.Fatalf("Get %q: %v; want it kept", key, err)
	}
	defer func() { _ = closer.Close() }()
	if !bytes.Equal(v, want) {
		t.Fatalf("Get %q = %q; want %q", key, v, want)
	}
}

// TestIndexBuildHelpers_RefuseSealedAdmission checks every step of an index
// build or its undo refuses a barrier sealed under the create's admission
// with a *SealedError before it writes, so committed storage keeps the
// entries and the marker it held.
func TestIndexBuildHelpers_RefuseSealedAdmission(t *testing.T) {
	s, fs := openIndexedSealable(t)
	start, end := pebbleindex.KeyRange("by_team")
	entry := append(bytes.Clone(start), "red/member"...)
	marker := indexBuildMarkerKey("by_team")
	if err := s.db.Set(entry, nil, pebble.Sync); err != nil {
		t.Fatalf("Set entry: %v", err)
	}
	if err := s.db.Set(marker, markerReplaced, pebble.Sync); err != nil {
		t.Fatalf("Set marker: %v", err)
	}
	adm := sealUnderAdmission(t, s, fs)

	written := []byte("written-under-a-seal")
	err := commitIndexBuildBatch(s.db, adm, pebble.Sync, func(b *pebble.Batch) error {
		return b.Set(written, nil, nil)
	})
	wantSealedErr(t, "commitIndexBuildBatch", err)
	if _, closer, err := s.db.Get(written); err == nil {
		_ = closer.Close()
		t.Errorf("commitIndexBuildBatch committed its batch under a sealed admission")
	}
	_, err = committedRangeHeld(s.db, adm, "by_team")
	wantSealedErr(t, "committedRangeHeld", err)
	_, err = replacesInPlace(s.db, s.db.NewIndexedBatch(), adm, "by_team", nil)
	wantSealedErr(t, "replacesInPlace", err)
	wantSealedErr(t, "copyRangeChunked", copyRangeChunked(s.db, adm, start, end, func(k []byte) []byte { return append([]byte("copy/"), k...) }))
	begun, err := beginIndexReplace(s.db, adm, "other", nil)
	wantSealedErr(t, "beginIndexReplace", err)
	if begun {
		t.Errorf("beginIndexReplace refused before its marker reports begun")
	}
	wantSealedErr(t, "clearIndexBuild", clearIndexBuild(s.db, adm, "by_team"))

	wantKey(t, s.db, entry, nil)
	wantKey(t, s.db, marker, markerReplaced)
}

// TestCommitIndexBuildBatch_FillErrorCommitsNothing checks a fill failure
// is returned unchanged and nothing of the batch commits.
func TestCommitIndexBuildBatch_FillErrorCommitsNothing(t *testing.T) {
	s, _ := openIndexedSealable(t)
	errFill := errors.New("fill failed")
	key := []byte("staged-before-the-failure")
	err := commitIndexBuildBatch(s.db, nil, pebble.NoSync, func(b *pebble.Batch) error {
		if err := b.Set(key, nil, nil); err != nil {
			return err
		}
		return errFill
	})
	if !errors.Is(err, errFill) {
		t.Fatalf("commitIndexBuildBatch = %v; want the fill's error", err)
	}
	if _, closer, err := s.db.Get(key); err == nil {
		_ = closer.Close()
		t.Fatalf("commitIndexBuildBatch committed a batch whose fill failed")
	}
}

// TestPebbleStateMachine_SealedOutsideUpdateRefusesAdmission checks the
// admissions s takes outside an update of its own refuse a sealed barrier:
// an index handler's (indexAdmission), the last-applied read's and the
// abandoned-build recovery's.
func TestPebbleStateMachine_SealedOutsideUpdateRefusesAdmission(t *testing.T) {
	s, fs := openIndexedSealable(t)
	adm, release, err := s.indexAdmission()
	if err != nil || adm == nil || !adm.LiveOf(s.seals) {
		t.Fatalf("indexAdmission on an unsealed barrier = %v, %v; want a live admission of s's watch", adm, err)
	}
	release()
	if adm.LiveOf(s.seals) {
		t.Fatalf("indexAdmission's release left its admission live")
	}

	fs.sealed.Store(true)
	defer fs.sealed.Store(false)
	adm, release, err = s.indexAdmission()
	wantSealedErr(t, "indexAdmission", err)
	if adm != nil || release != nil {
		t.Errorf("indexAdmission on a sealed barrier returned an admission")
	}
	_, err = s.readLastApplied()
	wantSealedErr(t, "readLastApplied", err)
	wantSealedErr(t, "recoverAbandonedBuilds", s.recoverAbandonedBuilds())
}

// failingReader is a pebble.Reader whose iterator cannot open.
type failingReader struct {
	pebble.Reader
	err error
}

func (r failingReader) NewIter(*pebble.IterOptions) (*pebble.Iterator, error) {
	return nil, r.err
}

// TestBackfillEntries_ScanOpenFailure checks a backfill whose scan cannot
// open: a sealed admission refuses with the seal, a strict backfill fails
// with a *ReadError carrying the cause, and any other leaves the index
// without a backfill rather than failing the create. None puts an entry.
func TestBackfillEntries_ScanOpenFailure(t *testing.T) {
	s, fs := openIndexedSealable(t)
	errScan := errors.New("scan failed")
	src := failingReader{err: errScan}
	put := func(key, _ []byte) error {
		t.Errorf("backfill put %q from a scan that never opened", key)
		return nil
	}

	err := s.backfillEntries(src, put, "team", nil, nil, true, false)
	var readErr *ReadError
	if !errors.As(err, &readErr) || !errors.Is(err, errScan) {
		t.Errorf("strict backfill = %v; want a *ReadError wrapping the scan's error", err)
	}
	if err := s.backfillEntries(src, put, "team", nil, nil, false, false); err != nil {
		t.Errorf("backfill = %v; want nil, the create left without its backfill", err)
	}

	adm := sealUnderAdmission(t, s, fs)
	for _, strict := range []bool{true, false} {
		err := s.backfillEntries(src, put, "team", nil, adm, strict, false)
		wantSealedErr(t, "backfillEntries", err)
		if errors.Is(err, errScan) {
			t.Errorf("strict=%v backfill under a seal = %v; want the seal, not the scan's error", strict, err)
		}
	}
}

// TestTSFailure_ApplyFaultIsAnApplyError checks a time-series apply fault
// fails the update with a *WriteError carrying its cause, while any other
// failure is the refusal result.
func TestTSFailure_ApplyFaultIsAnApplyError(t *testing.T) {
	cause := errors.New("disk gone")
	res, notes, err := tsRefusalResult(&tsApplyFaultError{Err: cause})
	var writeErr *WriteError
	if !errors.As(err, &writeErr) || !errors.Is(err, cause) || !reflect.DeepEqual(res, sm.Result{}) || notes != nil {
		t.Errorf("tsRefusalResult(apply fault) = %+v, %v, %v; want a *WriteError wrapping the cause and no result", res, notes, err)
	}
	refused := errors.New("refused on its merits")
	res, _, err = tsRefusalResult(refused)
	if err != nil || !reflect.DeepEqual(res, statemachine.RefusalResult(refused)) {
		t.Errorf("tsRefusalResult(refusal) = %+v, %v; want the refusal result", res, err)
	}
}

// TestIndexBuildErrors_NameTheirCause checks each index build and time-series
// apply error names what failed and unwraps to its cause.
func TestIndexBuildErrors_NameTheirCause(t *testing.T) {
	cause := errors.New("disk gone")
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{&tsApplyFaultError{Err: cause}, []string{"time-series apply", "disk gone"}},
		{&abandonedBuildClearError{Name: "by_team", Err: cause}, []string{"clear abandoned build", `"by_team"`, "disk gone"}},
		{&backfillChunkError{Err: cause}, []string{"backfill chunk", "disk gone"}},
	} {
		for _, w := range tc.want {
			if !strings.Contains(tc.err.Error(), w) {
				t.Errorf("%T message %q does not name %q", tc.err, tc.err.Error(), w)
			}
		}
		if !errors.Is(tc.err, cause) {
			t.Errorf("%T does not unwrap to its cause", tc.err)
		}
	}
}

// TestPebbleStateMachine_BytesLookupSettlesAbandonedBuild checks BytesLookup
// reads under no abandoned build: a sealed barrier refuses it with the
// seal, leaving the build's entries and marker for a later read to clear;
// unsealed, it clears them first and answers the key.
func TestPebbleStateMachine_BytesLookupSettlesAbandonedBuild(t *testing.T) {
	s, fs := openIndexedSealable(t)
	record := []byte("member/9")
	if err := s.db.Set(record, []byte(`{"team":"red"}`), pebble.Sync); err != nil {
		t.Fatalf("Set record: %v", err)
	}
	start, end := pebbleindex.KeyRange("stale")
	if err := beginIndexBuild(s.db, "stale", start, end); err != nil {
		t.Fatalf("beginIndexBuild: %v", err)
	}
	chunk := append(bytes.Clone(start), "red/member"...)
	if err := s.db.Set(chunk, nil, pebble.Sync); err != nil {
		t.Fatalf("Set chunk: %v", err)
	}
	s.mu.Lock()
	s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: "stale"})
	s.mu.Unlock()

	fs.sealed.Store(true)
	v, err := s.BytesLookup(record)
	fs.sealed.Store(false)
	wantSealedErr(t, "BytesLookup", err)
	if v != nil {
		t.Errorf("BytesLookup on a sealed barrier answered %q", v)
	}
	wantKey(t, s.db, chunk, nil)

	v, err = s.BytesLookup(record)
	if err != nil || string(v) != `{"team":"red"}` {
		t.Fatalf("BytesLookup = %q, %v; want the record", v, err)
	}
	s.mu.RLock()
	left := len(s.abandonedBuilds)
	s.mu.RUnlock()
	if left != 0 {
		t.Errorf("%d abandoned builds left after BytesLookup; want none", left)
	}
	for _, k := range [][]byte{chunk, indexBuildMarkerKey("stale")} {
		if _, closer, err := s.db.Get(k); err == nil {
			_ = closer.Close()
			t.Errorf("abandoned build key %q left after BytesLookup", k)
		}
	}
}

// TestPebbleStateMachine_IndexChangeOutsideUpdateIsFinal checks an index
// change made outside an update runs its committed step at once and records
// no undo, and a catalog record delete without a batch stages nothing.
func TestPebbleStateMachine_IndexChangeOutsideUpdateIsFinal(t *testing.T) {
	s, _ := openIndexedSealable(t)
	committed, undone := 0, 0
	s.stageIndexChange(func() { undone++ }, func() { committed++ })
	s.stageIndexChange(func() { undone++ }, nil)
	if committed != 1 || undone != 0 || len(s.applyingUndo) != 0 {
		t.Errorf("outside an update: committed %d, undone %d, undo steps %d; want 1, 0, 0", committed, undone, len(s.applyingUndo))
	}
	if err := deleteCatalogRecord(nil, "by_team"); err != nil {
		t.Errorf("deleteCatalogRecord without a batch = %v; want nil", err)
	}
}
