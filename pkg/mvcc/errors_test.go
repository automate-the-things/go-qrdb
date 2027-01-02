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

package mvcc

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// KeyNotFoundError
// ---------------------------------------------------------------------------

func TestKeyNotFoundError_Error_ContainsKey(t *testing.T) {
	e := &KeyNotFoundError{Key: "mykey"}
	got := e.Error()
	if !strings.Contains(got, "mykey") {
		t.Errorf("Error: expected key in message, got %q", got)
	}
	if !strings.Contains(got, "mvcc: key not found") {
		t.Errorf("Error: expected prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// RevisionCompactedError
// ---------------------------------------------------------------------------

func TestRevisionCompactedError_Error_ContainsRevisions(t *testing.T) {
	e := &RevisionCompactedError{Requested: 5, Compacted: 10}
	got := e.Error()
	if !strings.Contains(got, "5") {
		t.Errorf("Error: expected requested revision, got %q", got)
	}
	if !strings.Contains(got, "10") {
		t.Errorf("Error: expected compacted revision, got %q", got)
	}
	if !strings.Contains(got, "compacted") {
		t.Errorf("Error: expected 'compacted' in message, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// RevisionNotFoundError
// ---------------------------------------------------------------------------

func TestRevisionNotFoundError_Error_ContainsFields(t *testing.T) {
	e := &RevisionNotFoundError{Key: "foo", Revision: 42}
	got := e.Error()
	if !strings.Contains(got, "foo") {
		t.Errorf("Error: expected key, got %q", got)
	}
	if !strings.Contains(got, "42") {
		t.Errorf("Error: expected revision, got %q", got)
	}
	if !strings.Contains(got, "not found") {
		t.Errorf("Error: expected 'not found', got %q", got)
	}
}

// ---------------------------------------------------------------------------
// StoreError
// ---------------------------------------------------------------------------

func TestStoreError_Error_ContainsOpAndErr(t *testing.T) {
	inner := errors.New("disk full")
	e := &StoreError{Op: "put data", Err: inner}
	got := e.Error()
	if !strings.Contains(got, "put data") {
		t.Errorf("Error: expected op, got %q", got)
	}
	if !strings.Contains(got, "disk full") {
		t.Errorf("Error: expected inner error, got %q", got)
	}
	if !strings.Contains(got, "failed") {
		t.Errorf("Error: expected 'failed', got %q", got)
	}
}

func TestStoreError_Unwrap_ReturnsInnerError(t *testing.T) {
	inner := io.ErrUnexpectedEOF
	e := &StoreError{Op: "load revision", Err: inner}
	if !errors.Is(e, io.ErrUnexpectedEOF) {
		t.Error("Unwrap: errors.Is failed for inner error")
	}
}

// ---------------------------------------------------------------------------
// EncodingError
// ---------------------------------------------------------------------------

func TestEncodingError_Error_ContainsReason(t *testing.T) {
	e := &EncodingError{Reason: "data key too short"}
	got := e.Error()
	if !strings.Contains(got, "data key too short") {
		t.Errorf("Error: expected reason, got %q", got)
	}
	if !strings.Contains(got, "encoding error") {
		t.Errorf("Error: expected prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// CompactionError
// ---------------------------------------------------------------------------

func TestCompactionError_Error_ContainsInnerErr(t *testing.T) {
	inner := errors.New("batch too large")
	e := &CompactionError{Err: inner}
	got := e.Error()
	if !strings.Contains(got, "batch too large") {
		t.Errorf("Error: expected inner error, got %q", got)
	}
	if !strings.Contains(got, "compaction failed") {
		t.Errorf("Error: expected prefix, got %q", got)
	}
}

func TestCompactionError_Unwrap_ReturnsInnerError(t *testing.T) {
	inner := io.EOF
	e := &CompactionError{Err: inner}
	if !errors.Is(e, io.EOF) {
		t.Error("Unwrap: errors.Is failed for inner error")
	}
}

// ---------------------------------------------------------------------------
// Cross-package error interface methods
// ---------------------------------------------------------------------------

func TestKeyNotFoundError_KeyNotFound_ReturnsKey(t *testing.T) {
	e := &KeyNotFoundError{Key: "missing-key"}
	if got := e.KeyNotFound(); got != "missing-key" {
		t.Errorf("KeyNotFound: got %q, want %q", got, "missing-key")
	}
}

func TestRevisionCompactedError_RevisionCompacted_ReturnsFields(t *testing.T) {
	e := &RevisionCompactedError{Requested: 3, Compacted: 10}
	requested, compacted := e.RevisionCompacted()
	if requested != 3 {
		t.Errorf("RevisionCompacted: requested got %d, want 3", requested)
	}
	if compacted != 10 {
		t.Errorf("RevisionCompacted: compacted got %d, want 10", compacted)
	}
}

func TestRevisionNotFoundError_RevisionNotFound_ReturnsFields(t *testing.T) {
	e := &RevisionNotFoundError{Key: "mykey", Revision: 42}
	key, revision := e.RevisionNotFound()
	if key != "mykey" {
		t.Errorf("RevisionNotFound: key got %q, want %q", key, "mykey")
	}
	if revision != 42 {
		t.Errorf("RevisionNotFound: revision got %d, want 42", revision)
	}
}

func TestCompactRevisionInvalidError_Error(t *testing.T) {
	for rev, want := range map[int64]string{
		0:  "mvcc: compaction revision 0 is invalid (must be at least 1)",
		-3: "mvcc: compaction revision -3 is invalid (must be at least 1)",
	} {
		if got := (&CompactRevisionInvalidError{Revision: rev}).Error(); got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	}
}

func TestCompactRevisionInvalidError_ReturnedForRevisionZero(t *testing.T) {
	s := newTestStore(t)
	err := s.CompactPrefix(nil, 0)
	var invalid *CompactRevisionInvalidError
	if !errors.As(err, &invalid) || invalid.Revision != 0 {
		t.Fatalf("CompactPrefix(0) err = %v, want *CompactRevisionInvalidError{Revision: 0}", err)
	}
	if !strings.Contains(err.Error(), "revision 0 is invalid") {
		t.Errorf("Error = %q, want it to name revision 0", err.Error())
	}
}

func TestCompactRevisionFutureError_Error(t *testing.T) {
	cases := []struct {
		e    *CompactRevisionFutureError
		want string
	}{
		{&CompactRevisionFutureError{Requested: 9, Current: 3}, "mvcc: compaction revision 9 is a future revision (current: 3)"},
		{&CompactRevisionFutureError{Requested: 1, Current: 0}, "mvcc: compaction revision 1 is a future revision (current: 0)"},
	}
	for _, tc := range cases {
		if got := tc.e.Error(); got != tc.want {
			t.Errorf("Error() = %q, want %q", got, tc.want)
		}
	}
}

func TestCompactRevisionFutureError_ReturnedPastCurrent(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put([]byte("k"), []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	batch := s.Storage().Batch()
	defer func() { _ = batch.Close() }()
	err := s.CompactPrefixInBatch(batch, nil, 9, true)
	var future *CompactRevisionFutureError
	if !errors.As(err, &future) || future.Requested != 9 || future.Current != 1 {
		t.Fatalf("CompactPrefixInBatch(9) err = %v, want *CompactRevisionFutureError{Requested: 9, Current: 1}", err)
	}
	if !strings.Contains(err.Error(), "(current: 1)") {
		t.Errorf("Error = %q, want it to name the current revision", err.Error())
	}
}

func TestUnsupportedSortTargetError_Error(t *testing.T) {
	for target, want := range map[service.SortTarget]string{
		0:   "mvcc: unsupported sort target: 0",
		99:  "mvcc: unsupported sort target: 99",
		255: "mvcc: unsupported sort target: 255",
	} {
		if got := (&UnsupportedSortTargetError{Target: target}).Error(); got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	}
}
