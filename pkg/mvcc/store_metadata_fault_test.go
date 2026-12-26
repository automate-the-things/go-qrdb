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
	"testing"
)

func TestFindAtRevisionFrom_CorruptMetadataIsAnError(t *testing.T) {
	s, mem := newCorruptibleStore(t)
	b := mem.Batch()
	if err := b.Set(EncodeMetaKey([]byte("b")), []byte{0xff}); err != nil {
		t.Fatalf("corrupt the metadata entry: %v", err)
	}
	// A historical entry's metadata is its revision-index record.
	for rev := int64(1); rev <= s.CurrentRevision(); rev++ {
		if err := b.Set(EncodeRevIndexKey(rev, []byte("b")), []byte{0xff}); err != nil {
			t.Fatalf("corrupt the change record: %v", err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	_ = b.Close()

	kv, err := s.findAtRevisionFrom(mem, []byte("b"), s.CurrentRevision())
	var nf *KeyNotFoundError
	if err == nil || errors.As(err, &nf) {
		t.Fatalf("findAtRevisionFrom = (%+v, %v), want a metadata fault that is not KeyNotFoundError", kv, err)
	}
	if _, _, _, err := s.RangeFrom(mem, s.CurrentRevision(), []byte("a"), []byte("z")); err == nil || errors.As(err, &nf) {
		t.Fatalf("RangeFrom = %v, want the metadata fault to fail the range", err)
	}
}

func TestFindAtRevisionFrom_AbsentKeyIsAbsent(t *testing.T) {
	s, mem := newCorruptibleStore(t)
	if _, err := s.findAtRevisionFrom(mem, []byte("missing"), s.CurrentRevision()); !absentAtRevision(err) {
		t.Fatalf("findAtRevisionFrom(missing) = %v, want an absence, not a fault", err)
	}
}
