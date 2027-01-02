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

package standalone

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// dirNames returns the sorted names of the entries in dir.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// A raft-marked data directory is refused before the server writes under it:
// no storage, seal store or audit trail appears (#658).
func TestNewServer_RunModeRefusesARaftDirectory(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	if err := lifecycle.ClaimRunMode(dataDir, capabilities.ModeRaft); err != nil {
		t.Fatal(err)
	}
	before := dirNames(t, dataDir)
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir, AuditTrail: audit.DefaultTrailFile})
	var mm *lifecycle.RunModeMismatchError
	if !errors.As(err, &mm) {
		if srv != nil {
			_ = srv.Shutdown(ctx)
		}
		t.Fatalf("NewServer on a raft directory = %v (%T), want *lifecycle.RunModeMismatchError", err, err)
	}
	if after := dirNames(t, dataDir); !slices.Equal(before, after) {
		t.Fatalf("the refused start wrote under the data directory: before %v, after %v", before, after)
	}
}

// A fresh data directory is marked standalone, so a later raft start on it
// is refused (#658).
func TestNewServer_RunModeMarksAFreshDirectory(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	var mm *lifecycle.RunModeMismatchError
	if err := lifecycle.ClaimRunMode(dataDir, capabilities.ModeRaft); !errors.As(err, &mm) {
		t.Fatalf("raft claim after a standalone server = %v (%T), want *lifecycle.RunModeMismatchError", err, err)
	}
}
