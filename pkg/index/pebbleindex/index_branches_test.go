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

package pebbleindex

import (
	"encoding/binary"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// ---------------------------------------------------------------------------
// extractEntityKey / parseKey error branches
// ---------------------------------------------------------------------------

// TestExtractEntityKey_LengthLargerThanKey verifies that extractEntityKey
// returns KeyTooShortError when the encoded keyLen says more bytes exist than
// the key actually contains.
func TestExtractEntityKey_LengthLargerThanKey(t *testing.T) {
	// Build a key whose last 4 bytes claim keyLen=100 but there aren't 100
	// bytes before the length suffix.
	key := make([]byte, 8)                   // total 8 bytes
	binary.BigEndian.PutUint32(key[4:], 100) // claim entity key is 100 bytes
	_, err := extractEntityKey(key)
	if err == nil {
		t.Fatal("expected KeyTooShortError, got nil")
	}
	if _, ok := err.(*index.KeyTooShortError); !ok {
		t.Fatalf("expected *index.KeyTooShortError, got %T: %v", err, err)
	}
}

// TestParseKey_PrefixMismatch verifies that parseKey returns KeyPrefixMismatchError
// when the key does not begin with the expected index prefix.
func TestParseKey_PrefixMismatch(t *testing.T) {
	idx, _ := newPebbleIdx(t, "myindex", false)
	// Feed a key that starts with wrong bytes.
	badKey := []byte("WRONGPREFIX:myindex:value:entitykey\x00\x00\x00\x08")
	_, _, err := idx.parseKey(badKey)
	if err == nil {
		t.Fatal("expected KeyPrefixMismatchError, got nil")
	}
	if _, ok := err.(*index.KeyPrefixMismatchError); !ok {
		t.Fatalf("expected *index.KeyPrefixMismatchError, got %T: %v", err, err)
	}
}

// TestParseKey_KeyTooShortAfterPrefix verifies that parseKey returns
// KeyTooShortError when the portion after the index prefix is too short.
func TestParseKey_KeyTooShortAfterPrefix(t *testing.T) {
	idx, _ := newPebbleIdx(t, "myindex", false)

	// Build a key that has the correct prefix but is too short afterwards.
	prefix := idx.buildIndexPrefix()
	// Append only 3 bytes after the prefix — not enough for separator + 4-byte length.
	shortKey := append(prefix, 'a', 'b', 'c')
	_, _, err := idx.parseKey(shortKey)
	if err == nil {
		t.Fatal("expected KeyTooShortError from parseKey, got nil")
	}
}

// TestParseKey_SepIdxNegative verifies the sepIdx < 0 branch in parseKey.
// This occurs when the entity key length consumes all bytes after the prefix
// with no room left for a field-value separator.
func TestParseKey_SepIdxNegative(t *testing.T) {
	idx, _ := newPebbleIdx(t, "myindex", false)
	prefix := idx.buildIndexPrefix()

	// Craft rest = entityKey(5 bytes) + length(4) where ekStart == 0, so
	// sepIdx = ekStart - len(indexkey.Separator) < 0.
	entityKeyBytes := []byte("hello")
	ekLen := uint32(len(entityKeyBytes))

	rest := make([]byte, int(ekLen)+entityKeyLenSize)
	copy(rest[:ekLen], entityKeyBytes)
	binary.BigEndian.PutUint32(rest[ekLen:], ekLen)

	key := append(prefix, rest...)
	_, _, err := idx.parseKey(key)
	if err == nil {
		t.Fatal("expected error from parseKey with no room for separator, got nil")
	}
}

// ---------------------------------------------------------------------------
// Closed-index and unique-idempotent paths
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Corrupt stored keys
// ---------------------------------------------------------------------------

// setCorruptKey writes, under fieldValue's prefix, a key whose length suffix
// claims more entity-key bytes than the key holds.
func setCorruptKey(t *testing.T, idx *Index, db *pebble.DB, fieldValue []byte) {
	t.Helper()
	key := append(idx.buildValuePrefix(fieldValue), 'x', 0, 0, 0, 200)
	if err := db.Set(key, nil, pebble.Sync); err != nil {
		t.Fatalf("Set: %v", err)
	}
}

// TestIndex_CorruptKey_ReadsFail verifies every read path surfaces a stored
// key it cannot parse as an error rather than skipping it.
func TestIndex_CorruptKey_ReadsFail(t *testing.T) {
	idx, db := newPebbleIdx(t, "corrupt", true)
	setCorruptKey(t, idx, db, []byte("fv"))

	if _, err := idx.Get([]byte("fv")); err == nil {
		t.Error("Get over a corrupt key: expected error, got nil")
	}
	if err := idx.Put([]byte("ek"), []byte("fv")); err == nil {
		t.Error("unique Put over a corrupt key: expected error, got nil")
	}
	if _, err := idx.GetAll(); err == nil {
		t.Error("GetAll over a corrupt key: expected error, got nil")
	}
	if _, err := idx.Scan(nil, nil); err == nil {
		t.Error("Scan over a corrupt key: expected error, got nil")
	}
	// Clear does not parse keys, so it removes the corrupt one.
	if err := idx.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if keys, err := idx.GetAll(); err != nil || len(keys) != 0 {
		t.Errorf("GetAll after Clear = %d keys, %v; want 0, nil", len(keys), err)
	}
}

// TestIndex_Numeric_UndecodableValueScansRaw verifies a stored numeric value
// that does not decode is reported verbatim rather than dropped.
func TestIndex_Numeric_UndecodableValueScansRaw(t *testing.T) {
	db := openPebble(t)
	idx, err := New(db, "n", false, index.IndexValueTypeNumeric)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := db.Set(idx.buildKey([]byte("abc"), []byte("ek")), nil, pebble.Sync); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, err := idx.Scan(nil, nil)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if keys := got["abc"]; len(keys) != 1 || string(keys[0]) != "ek" {
		t.Errorf("Scan = %v; want abc -> [ek]", got)
	}
}

// TestIndex_Numeric_DeleteNonNumericIsNoop verifies Delete of a value a
// numeric index could never have stored succeeds without touching the index.
func TestIndex_Numeric_DeleteNonNumericIsNoop(t *testing.T) {
	idx, err := New(openPebble(t), "n", false, index.IndexValueTypeNumeric)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := idx.Put([]byte("ek"), []byte("5")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := idx.Delete([]byte("ek"), []byte("five")); err != nil {
		t.Fatalf("Delete(non-numeric): %v", err)
	}
	if keys, err := idx.Get([]byte("5")); err != nil || len(keys) != 1 {
		t.Errorf("Get(5) after a non-numeric Delete = %d keys, %v; want 1, nil", len(keys), err)
	}
}
