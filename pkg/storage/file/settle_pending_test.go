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

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
)

// SettlePending finishes a commit whose apply failed after its journal was
// published (commitBufferedOps keeps the journal), so a reader that settles
// first sees the state the next write would land on (go-qrdb#2702).
func TestEngine_SettlePending(t *testing.T) {
	dir := memdir.TempDir(t)
	e, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	if err := e.SettlePending(); err != nil {
		t.Fatalf("SettlePending with nothing pending = %v", err)
	}

	if err := e.Set([]byte("gone"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	ops := []storage.BufferedOp{
		{Key: []byte("r1"), Value: []byte("v1")},
		{Key: []byte("gone"), Deleted: true},
	}
	if err := os.WriteFile(filepath.Join(dir, journalFileName), encodeJournal(ops), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := e.SettlePending(); err != nil {
		t.Fatalf("SettlePending = %v", err)
	}
	if got, err := e.Get([]byte("r1")); err != nil || string(got) != "v1" {
		t.Fatalf("Get(r1) after settle = %q, %v; want v1", got, err)
	}
	if got, err := e.Get([]byte("gone")); err != nil || got != nil {
		t.Fatalf("Get(gone) after settle = %q, %v; want absent", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, journalFileName)); !os.IsNotExist(err) {
		t.Fatal("journal not cleared by SettlePending")
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	var closed *storage.ClosedError
	if err := e.SettlePending(); !errors.As(err, &closed) {
		t.Fatalf("SettlePending on a closed engine = %v, want *storage.ClosedError", err)
	}
}
