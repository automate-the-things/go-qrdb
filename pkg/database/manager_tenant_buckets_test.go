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

package database

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// A directory that cannot be read may be a bucket: its commit-journal sibling
// stays with it and the error is returned, while the rest is removed.
func TestRemoveDirKeepingBuckets_UnreadableDirectoryKeepsItsJournal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "blobs")
	for _, sub := range []string{"bucket", "bucket" + objstoreJournalSuffix, "other"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, sub, "file"), []byte("v"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	lockDir(t, filepath.Join(dir, "bucket"), 0)

	if _, err := removeDirKeepingBuckets(dir); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("removeDirKeepingBuckets = %v, want the read error", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "bucket"+objstoreJournalSuffix, "file")); err != nil {
		t.Fatalf("the journal beside the unreadable directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "other")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the directory that holds no bucket: %v, want it gone", err)
	}
}
