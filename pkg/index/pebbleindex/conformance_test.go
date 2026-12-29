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
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/indextest"
	"github.com/jeremyhahn/go-qrdb/pkg/index/internal/indexkey"
)

// newConfigured is the indextest.Factory for this package's Index.
func newConfigured(t *testing.T, cfg index.IndexConfig) index.Index {
	t.Helper()
	idx, err := NewWithConfig(openPebble(t), cfg.Name, cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	return idx
}

func TestIndex_NumericScan(t *testing.T) {
	indextest.NumericScan(t, newConfigured)
}

func TestIndex_NumericExactness(t *testing.T) {
	indextest.NumericExactness(t, newConfigured)
}

// TestNewWithConfig_RefusesStaleEncoding: a numeric index recorded at another
// encoding version is never constructed, so it cannot be served.
func TestNewWithConfig_RefusesStaleEncoding(t *testing.T) {
	stale := index.IndexConfig{Name: "n", ValueType: index.IndexValueTypeNumeric}
	var se *index.StaleEncodingError
	if _, err := NewWithConfig(openPebble(t), "n", stale); !errors.As(err, &se) {
		t.Errorf("NewWithConfig = %v, want *index.StaleEncodingError", err)
	}
}

func TestIndex_StringScan(t *testing.T) {
	indextest.StringScan(t, newConfigured)
}

func TestIndex_TextKeyOrder(t *testing.T) {
	indextest.TextKeyOrder(t, newConfigured)
}

func TestIndex_TextEncodingRecorded(t *testing.T) {
	indextest.TextEncodingRecorded(t, newConfigured)
}

// TestNew_IsLegacyText: the constructor that takes no config builds an index
// at text encoding 0, the encoding of every index recorded before
// index.TextEncodingVersion.
func TestNew_IsLegacyText(t *testing.T) {
	idx, _ := newPebbleIdx(t, "by_name", false)
	if got := index.TextEncodingOf(idx); got != 0 {
		t.Errorf("TextEncodingOf = %d, want 0", got)
	}
}

func TestIndex_CaseFolding(t *testing.T) {
	indextest.CaseFolding(t, newConfigured)
}

// TestNew_IsCaseSensitive is the polarity guard for the constructor that
// takes no config.
func TestNew_IsCaseSensitive(t *testing.T) {
	idx, _ := newPebbleIdx(t, "by_name", false)
	indextest.IsCaseSensitive(t, idx)
}

// TestNewWithConfig_NumericIgnoresCaseSensitivity pins the one interaction
// between the two encodings. A numeric index parses its values as numbers and
// encodes them to binary terms in which case has no meaning; folding a term
// would rewrite its bytes and break its order.
func TestNewWithConfig_NumericIgnoresCaseSensitivity(t *testing.T) {
	idx, err := NewWithConfig(openPebble(t), "by_age", index.IndexConfig{
		Name:            "by_age",
		ValueType:       index.IndexValueTypeNumeric,
		EncodingVersion: index.NumericEncodingVersion,
		// Deliberately the folding polarity.
		CaseSensitive: false,
	})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	if idx.caseInsensitive {
		t.Error("a numeric index was built case-insensitive; folding has no meaning " +
			"over numeric terms and would corrupt them")
	}

	if err := idx.Put([]byte("user:1"), []byte("-42")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	keys, err := idx.Get([]byte("-42"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(keys) != 1 {
		t.Errorf("Get(-42) = %d keys; want 1", len(keys))
	}
}

// TestIndex_ResolveScanBound_NonNumericPassesThrough: a string index takes
// its bound bytes, exclusivity marker included, verbatim.
func TestIndex_ResolveScanBound_NonNumericPassesThrough(t *testing.T) {
	idx, _ := newPebbleIdx(t, "s", false)
	got, err := idx.resolveScanBound([]byte("hello\x00"), "scan start")
	if err != nil {
		t.Fatalf("resolveScanBound: unexpected error: %v", err)
	}
	if string(got) != "hello\x00" {
		t.Fatalf("resolveScanBound: got %q, want %q", got, "hello\x00")
	}
}

// TestIndex_ResolveScanBound_NumericSuccessor: a numeric index resolves an
// exclusive bound to the successor of the encoded value.
func TestIndex_ResolveScanBound_NumericSuccessor(t *testing.T) {
	idx, err := New(openPebble(t), "n", false, index.IndexValueTypeNumeric)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	base, err := index.EncodeNumericValue("5")
	if err != nil {
		t.Fatalf("EncodeNumericValue: %v", err)
	}
	want := indexkey.Successor(base)

	got, err := idx.resolveScanBound(indextest.AppendExclusiveSuffix([]byte("5")), "scan start")
	if err != nil {
		t.Fatalf("resolveScanBound: unexpected error: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("resolveScanBound: got % x, want % x (successor of encoded 5)", got, want)
	}
}
