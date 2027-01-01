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

package file

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
)

// TestBatch_RefusedNameKeyLeavesNoJournal commits a batch under a record-name
// key file without a header. The refused batch publishes no journal, so the
// store takes writes and opens again once the key file is back, and nothing of
// the batch appears in it.
func TestBatch_RefusedNameKeyLeavesNoJournal(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	if err := e.Set([]byte("kept"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stored := readNameKey(t, dir)
	writeNameKey(t, dir, stored[len(stored)-nameKeyLen:])

	e = openIdentityEncrypted(t, dir)
	err := commitBatch(e, func(b storage.Batch) error { return b.Set([]byte("refused"), []byte("v")) })
	if _, ok := errors.AsType[*algparams.MissingHeaderError](err); !ok {
		if _, ok := errors.AsType[*algparams.MalformedHeaderError](err); !ok {
			t.Errorf("Commit = %v, want the refusal of the key file's header", err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, journalFileName)); !os.IsNotExist(err) {
		t.Errorf("the refused batch left a journal: stat err = %v", err)
	}

	writeNameKey(t, dir, stored)
	if err := e.Set([]byte("later"), []byte("v")); err != nil {
		t.Errorf("Set after the refused batch: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	e = openIdentityEncrypted(t, dir)
	defer e.Close()
	for key, want := range map[string]string{"kept": "v", "later": "v", "refused": ""} {
		if got, err := e.Get([]byte(key)); err != nil || string(got) != want {
			t.Errorf("Get(%q) = %q, %v; want %q", key, got, err, want)
		}
	}
}
