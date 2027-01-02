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

package memory

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TestSeekToLast_WithUpperBound_BeyondAllKeys exercises the branch where
// Seek goes past the end, so Last() is used for the candidate.
func TestSeekToLast_WithUpperBound_BeyondAllKeys(t *testing.T) {
	s := openTestStorage(t)

	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set([]byte(k), []byte(k)); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}

	// UpperBound "z" is beyond all keys, so SeekToLast should return "c".
	iter := s.NewIterator(&storage.IteratorOptions{
		UpperBound: []byte("z"),
	})
	defer func() { _ = iter.Close() }()

	if !iter.SeekToLast() {
		t.Fatal("SeekToLast returned false")
	}
	if string(iter.Key()) != "c" {
		t.Errorf("SeekToLast key = %q, want %q", iter.Key(), "c")
	}
}

// TestSeekToLast_BelowLowerBound exercises the path where the candidate
// from SeekToLast falls below the LowerBound.
func TestSeekToLast_BelowLowerBound(t *testing.T) {
	s := openTestStorage(t)

	for _, k := range []string{"a", "b"} {
		if err := s.Set([]byte(k), []byte(k)); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}

	// LowerBound "z" is beyond all keys — no valid result.
	iter := s.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte("z"),
	})
	defer func() { _ = iter.Close() }()

	if iter.SeekToLast() {
		t.Error("SeekToLast should return false when last key is below LowerBound")
	}
}

// TestSeekToLast_UpperBoundBeforeAllKeys exercises the case where UpperBound
// is before all keys so the candidate from Last() is also above UpperBound.
func TestSeekToLast_UpperBoundBeforeAllKeys(t *testing.T) {
	s := openTestStorage(t)

	for _, k := range []string{"m", "n", "o"} {
		if err := s.Set([]byte(k), []byte(k)); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}

	// UpperBound "a" is before all keys.
	iter := s.NewIterator(&storage.IteratorOptions{
		UpperBound: []byte("a"),
	})
	defer func() { _ = iter.Close() }()

	if iter.SeekToLast() {
		t.Error("SeekToLast should return false when UpperBound is before all keys")
	}
}
