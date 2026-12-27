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

package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Every store directory is checked, and one that is there but cannot be
// listed refuses the restore: it never counts as empty.
func TestCheckBootRestoreTarget_UnreadableStoreDir(t *testing.T) {
	for _, name := range []string{"pebble", "file", "objstore", "objstore-lsm", "objstore-lsm-cache", "vector", "tenant-homes", "tenants"} {
		if !slices.Contains(bootRestoreStoreDirs, name) {
			t.Errorf("%s is not checked", name)
		}
	}
	for _, name := range bootRestoreStoreDirs {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, name)
			if err := checkBootRestoreTarget(dir); err != nil {
				t.Fatalf("no store: %v", err)
			}

			refused := func(state string) {
				t.Helper()
				var dde *DataDirError
				if err := checkBootRestoreTarget(dir); !errors.As(err, &dde) || dde.Path != p {
					t.Fatalf("%s: %v; want *DataDirError for %s", state, err, p)
				}
				if err := os.Remove(p); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			refused("a file")
			if err := os.Symlink(filepath.Join(dir, "unmounted"), p); err != nil {
				t.Fatal(err)
			}
			refused("a link to a missing directory")

			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := checkBootRestoreTarget(dir); err != nil {
				t.Fatalf("an empty store directory: %v", err)
			}
			if err := os.WriteFile(filepath.Join(p, "data"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			var notEmpty *service.RestoreTargetNotEmptyError
			if err := checkBootRestoreTarget(dir); !errors.As(err, &notEmpty) || notEmpty.Unit != p {
				t.Fatalf("a store: %v; want *RestoreTargetNotEmptyError for %s", err, p)
			}
		})
	}

	// A data directory that cannot be examined refuses too.
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var dde *DataDirError
	if err := checkBootRestoreTarget(notDir); !errors.As(err, &dde) {
		t.Fatalf("a data directory that is a file: %v; want *DataDirError", err)
	}
}
