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

package indexdef

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

func openIndex(t *testing.T, textEncoding int) index.Index {
	t.Helper()
	db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	idx, err := pebbleindex.NewWithConfig(db, "by_n", index.IndexConfig{Name: "by_n", ValueType: index.IndexValueTypeString, TextEncoding: textEncoding})
	if err != nil {
		t.Fatalf("index: %v", err)
	}
	return idx
}

func TestTextEncodingUpgrade(t *testing.T) {
	raw, ordered := openIndex(t, 0), openIndex(t, index.TextEncodingVersion)
	flagged := protocol.IndexCreateOptions{KeyOrder: true}
	cases := []struct {
		name     string
		existing index.Index
		known    bool
		opts     protocol.IndexCreateOptions
		want     bool
	}{
		{"flagged over raw", raw, true, flagged, true},
		{"flagged over ordered", ordered, true, flagged, false},
		{"unflagged over raw", raw, true, protocol.IndexCreateOptions{}, false},
		{"numeric", raw, true, protocol.IndexCreateOptions{KeyOrder: true, Numeric: true}, false},
		{"definition unknown", raw, false, flagged, false},
	}
	for _, c := range cases {
		if got := TextEncodingUpgrade(c.existing, c.known, c.opts); got != c.want {
			t.Errorf("%s: TextEncodingUpgrade = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestRebuildOptionsKeepsDefinition(t *testing.T) {
	cfg := index.IndexConfig{Unique: true, CaseSensitive: false, KeyPrefix: "user/", ValueType: index.IndexValueTypeString}
	got := RebuildOptions(cfg, protocol.IndexCreateOptions{Owner: "o", MaxIndexes: 3, Catalog: true, KeyOrder: true})
	want := protocol.IndexCreateOptions{Unique: true, CaseInsensitive: true, KeyPrefix: "user/", Owner: "o", MaxIndexes: 3, Catalog: true, KeyOrder: true}
	if got != want {
		t.Errorf("RebuildOptions = %+v, want %+v", got, want)
	}
}

func TestRecordDecodesToTheDefinition(t *testing.T) {
	opts := protocol.IndexCreateOptions{Unique: true, Catalog: true, KeyOrder: true}
	rec, err := Record("by_n", "n", opts)
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	name, field, got, err := protocol.DecodeIndexCreateOpts(rec)
	if err != nil || name != "by_n" || field != "n" || got != opts {
		t.Errorf("decode = %q %q %+v %v, want by_n n %+v", name, field, got, err, opts)
	}
}

func TestKeepTextEncoding(t *testing.T) {
	raw, ordered := openIndex(t, 0), openIndex(t, index.TextEncodingVersion)
	if !KeepTextEncoding(ordered, true, protocol.IndexCreateOptions{}).KeyOrder {
		t.Error("a rebuild of an ordered index dropped the key-order flag")
	}
	if KeepTextEncoding(raw, true, protocol.IndexCreateOptions{}).KeyOrder {
		t.Error("a rebuild of a raw index gained the key-order flag")
	}
	if KeepTextEncoding(ordered, false, protocol.IndexCreateOptions{}).KeyOrder {
		t.Error("a new index took the key-order flag from an absent one")
	}
}
