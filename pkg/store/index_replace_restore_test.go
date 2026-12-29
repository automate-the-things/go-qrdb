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

package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// restoreRecorded is the definition of by_k, the index of the restore tests
// the catalog records.
var restoreRecorded = protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true, KeyPrefix: "doc/"}

// openRestoreReceiver opens a store with records, the unrecorded index by_n
// over all of them and the recorded index by_k over those under doc/.
func openRestoreReceiver(t *testing.T) *PebbleStateMachine {
	t.Helper()
	s := openReplaceStore(t, vfs.NewMem())
	setUpReplaceStore(t, s, &protocol.IndexCreateOptions{})
	mustApply(t, s, 11, createCmd("by_k", "n", restoreRecorded))
	return s
}

// openRestoreSender opens a store with other records than the receiver's and
// by_k alone.
func openRestoreSender(t *testing.T) *PebbleStateMachine {
	t.Helper()
	s := openReplaceStore(t, vfs.NewMem())
	setUpReplaceStore(t, s, nil)
	mustApply(t, s, 10, createCmd("by_k", "n", restoreRecorded), replacePut("doc/5"), mustEncode(kv.EncodeDelete([]byte("doc/2"))))
	return s
}

// firstSnapshotEntry returns snap cut after its first key and value.
func firstSnapshotEntry(t *testing.T, snap []byte) []byte {
	t.Helper()
	at := 4 // the count of entries
	for range 2 {
		at += 4 + int(binary.LittleEndian.Uint32(snap[at:]))
	}
	if at >= len(snap) {
		t.Fatalf("the snapshot of %d bytes holds no entry after its first", len(snap))
	}
	return snap[:at]
}

// storeState is what a store holds and answers.
type storeState struct {
	stored     [][2]string
	byN, byK   any
	heldAnswer any
}

func stateOf(t *testing.T, s *PebbleStateMachine, held index.Index) storeState {
	t.Helper()
	var st storeState
	iter, err := s.db.NewIter(nil)
	if err != nil {
		t.Fatalf("NewIter: %v", err)
	}
	defer func() { _ = iter.Close() }()
	for iter.First(); iter.Valid(); iter.Next() {
		st.stored = append(st.stored, [2]string{string(iter.Key()), string(iter.Value())})
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("iter: %v", err)
	}
	if st.byN, err = s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"}); err != nil {
		t.Fatalf("scan of by_n: %v", err)
	}
	if st.byK, err = s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_k"}); err != nil {
		t.Fatalf("scan of by_k: %v", err)
	}
	if st.heldAnswer, err = held.GetAll(); err != nil {
		t.Fatalf("GetAll on the held handle: %v", err)
	}
	return st
}

// assertRestored recovers s from snap and fails unless it then serves the
// sender's records with both indexes complete.
func assertRestored(t *testing.T, s *PebbleStateMachine, snap []byte) {
	t.Helper()
	if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(snap), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if live, want := liveRecords(t, s, ""), []string{"doc/1", "doc/3", "doc/4", "doc/5", "other/1"}; !slices.Equal(live, want) {
		t.Fatalf("records after the restore = %q; want %q", live, want)
	}
	assertNamedIndexHolds(t, s, "by_n", liveRecords(t, s, ""))
	assertNamedIndexHolds(t, s, "by_k", liveRecords(t, s, "doc/"))
}

// TestIndexReplace_FailedRestoreOldHandle recovers a store from a snapshot
// that fails, with a handle of an unrecorded index held from before. A
// failure before the commit changes nothing: the records, the raw entries
// and every answer, the held handle's included, are those from before. A
// failure of the commit, or after it, leaves the held handle closed, so it
// writes no entry, and index reads and Updates refused with the cause. A
// good restore then publishes the snapshot's indexes, complete.
func TestIndexReplace_FailedRestoreOldHandle(t *testing.T) {
	good := snapshotOf(t, openRestoreSender(t))

	stopped := make(chan struct{})
	close(stopped)
	refillErr := errors.New("injected entry failure")
	for _, tc := range []struct {
		name    string
		snap    []byte
		stopper chan struct{}
		putErr  error
		want    error
	}{
		{name: "cut after the first key", snap: firstSnapshotEntry(t, good), want: io.EOF},
		{name: "stopped", snap: good, stopper: stopped, want: context.Canceled},
		{name: "refill failure", snap: good, putErr: refillErr, want: refillErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openRestoreReceiver(t)
			held := s.indexes["by_n"]
			before := stateOf(t, s, held)
			if tc.putErr != nil {
				backfillPutHook = func([]byte) error { return tc.putErr }
				defer func() { backfillPutHook = nil }()
			}
			err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(tc.snap), tc.stopper)
			backfillPutHook = nil
			if !errors.Is(err, tc.want) {
				t.Fatalf("RecoverFromSnapshot = %v; want %v", err, tc.want)
			}
			if after := stateOf(t, s, held); !reflect.DeepEqual(after, before) {
				t.Errorf("state after the failed restore = %q; want %q", after, before)
			}
			if s.indexes["by_n"] != held {
				t.Error("by_n is served by another handle after the failed restore")
			}
			mustApply(t, s, 20, replacePut("doc/5"))
			assertIndexHolds(t, s, replaceRecords)
			assertRestored(t, s, good)
		})
	}

	corrupt := openRestoreSender(t)
	if err := corrupt.db.Set(index.CatalogKey("by_z"), []byte{0xFF}, pebble.Sync); err != nil {
		t.Fatalf("Set: %v", err)
	}
	commitErr := errors.New("injected commit failure")
	for _, tc := range []struct {
		name   string
		snap   []byte
		commit func(*pebble.Batch) error
		// failed reports whether err is the failure the case causes.
		failed func(err error) bool
	}{
		{"commit refused", good, func(*pebble.Batch) error { return commitErr },
			func(err error) bool { return errors.Is(err, commitErr) }},
		{"undecodable catalog record", snapshotOf(t, corrupt), nil, func(err error) bool {
			var record *indexRecordError
			return errors.As(err, &record) && record.Name == "by_z" && strings.Contains(err.Error(), `"by_z"`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openRestoreReceiver(t)
			held := s.indexes["by_n"]
			if tc.commit != nil {
				real := commitPebbleBatch
				commitPebbleBatch = tc.commit
				defer func() { commitPebbleBatch = real }()
				err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(tc.snap), nil)
				commitPebbleBatch = real
				if !tc.failed(err) {
					t.Fatalf("RecoverFromSnapshot = %v; want the injected failure", err)
				}
			} else if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(tc.snap), nil); !tc.failed(err) {
				t.Fatalf("RecoverFromSnapshot = %v; want the record refused", err)
			}

			entries := rawIndexEntries(t, s, "by_n")
			var closed *index.ClosedError
			if _, err := held.Get([]byte("1")); !errors.As(err, &closed) {
				t.Errorf("Get on the held handle = %v; want index.ClosedError", err)
			}
			if err := held.Put([]byte("doc/9"), []byte("9")); !errors.As(err, &closed) {
				t.Errorf("Put on the held handle = %v; want index.ClosedError", err)
			}
			if got := rawIndexEntries(t, s, "by_n"); !slices.Equal(got, entries) {
				t.Errorf("raw entries after the held handle's Put = %q; want %q", got, entries)
			}
			for _, query := range []any{
				index.IndexScanRequest{IndexName: "by_n"},
				index.IndexQueryRequest{IndexName: "by_k", Value: []byte("1")},
				index.IndexListRequest{},
			} {
				if got, err := s.Lookup(context.Background(), query); !tc.failed(err) {
					t.Errorf("Lookup(%T) after the failed restore = %v, %v; want its failure", query, got, err)
				}
			}
			if _, err := applyAll(t, s, 20, replacePut("doc/2")); !tc.failed(err) {
				t.Errorf("Update after the failed restore = %v; want its failure", err)
			}
			assertRestored(t, s, good)
		})
	}
}

// TestIndexReplace_RestoreOverRescopedSender recovers a store that holds an
// unrecorded index from the snapshot of one that held it otherwise. The
// restore refills it at the definition held, so no later delete leaves an
// entry behind.
func TestIndexReplace_RestoreOverRescopedSender(t *testing.T) {
	t.Run("another scope", func(t *testing.T) {
		sender, s := openReplaceStore(t, vfs.NewMem()), openReplaceStore(t, vfs.NewMem())
		for _, r := range []*PebbleStateMachine{sender, s} {
			setUpReplaceStore(t, r, &protocol.IndexCreateOptions{KeyPrefix: "doc/"})
		}
		mustApply(t, sender, 20, replacePut("doc/5"), replaceCreate(protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "other/"}))
		assertIndexHolds(t, sender, []string{"other/1"})

		snapshotInto(t, sender, s)
		if got := string(s.indexScopes["by_n"]); got != "doc/" {
			t.Errorf("scope after the restore = %q; want doc/", got)
		}
		assertIndexHolds(t, s, []string{"doc/1", "doc/2", "doc/3", "doc/4", "doc/5"})
		mustApply(t, s, 30, mustEncode(kv.EncodeDelete([]byte("other/1"))), mustEncode(kv.EncodeDelete([]byte("doc/2"))))
		assertIndexHolds(t, s, []string{"doc/1", "doc/3", "doc/4", "doc/5"})
	})

	// The key range of by_n holds that of by_n:k: refilling the one the
	// receiver holds must leave the one the snapshot records complete, at the
	// definition it records.
	t.Run("a recorded index in the range", func(t *testing.T) {
		held := replaceCreate(protocol.IndexCreateOptions{KeyPrefix: "doc/"})
		recorded := createCmd("by_n:k", "n", restoreRecorded)
		sender, s := openReplaceStore(t, vfs.NewMem()), openReplaceStore(t, vfs.NewMem())
		want := openReplaceStore(t, vfs.NewMem())
		for _, r := range []*PebbleStateMachine{sender, s, want} {
			setUpReplaceStore(t, r, nil)
		}
		mustApply(t, s, 10, held, createCmd("by_n:k", "n", protocol.IndexCreateOptions{Numeric: true, KeyPrefix: "other/"}))
		mustApply(t, sender, 10, replacePut("doc/5"), recorded)
		mustApply(t, want, 10, replacePut("doc/5"), recorded, held)

		snapshotInto(t, sender, s)
		if got, whole := rawIndexEntries(t, s, "by_n"), rawIndexEntries(t, want, "by_n"); !slices.Equal(got, whole) {
			t.Errorf("raw entries after the restore = %q; want %q", got, whole)
		}
		assertNamedIndexHolds(t, s, "by_n:k", []string{"doc/1", "doc/2", "doc/3", "doc/4", "doc/5"})
		if got := s.indexValueTypes["by_n:k"]; got == index.IndexValueTypeNumeric {
			t.Error("by_n:k is numeric after the restore; want the recorded definition")
		}
	})
}
