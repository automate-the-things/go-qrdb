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
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// A relative trail is confined to DataDir: a symbolic link in it, at the
// trail's name or at a directory on its path, that resolves outside fails
// NewServer with *AuditTrailError, and nothing is written where it points.
// A name that climbs out of DataDir is refused the same way.
func TestNewServer_AuditTrailStaysInTheDataDir(t *testing.T) {
	ctx := context.Background()
	outside := t.TempDir()
	victim := filepath.Join(outside, "victim.ndjson")
	if err := os.WriteFile(victim, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, setup := range map[string]func(dataDir string) string{
		"the trail's name": func(dataDir string) string {
			if err := os.Symlink(victim, filepath.Join(dataDir, audit.DefaultTrailFile)); err != nil {
				t.Fatal(err)
			}
			return audit.DefaultTrailFile
		},
		"a directory on its path": func(dataDir string) string {
			if err := os.Symlink(outside, filepath.Join(dataDir, "audit")); err != nil {
				t.Fatal(err)
			}
			return filepath.Join("audit", "trail.ndjson")
		},
		"a name climbing out": func(string) string {
			return filepath.Join("..", filepath.Base(outside), "climb.ndjson")
		},
	} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendMemory, DataDir: dataDir, AuditTrail: setup(dataDir)})
			var trailErr *AuditTrailError
			if !errors.As(err, &trailErr) {
				if srv != nil {
					_ = srv.Shutdown(ctx)
				}
				t.Fatalf("a trail leaving DataDir = %v (%T), want AuditTrailError", err, err)
			}
			entries, err := os.ReadDir(outside)
			if err != nil {
				t.Fatal(err)
			}
			if info, err := os.Stat(victim); len(entries) != 1 || err != nil || info.Size() != 0 {
				t.Fatalf("the trail reached outside DataDir: %v, %v, %v", entries, info, err)
			}
		})
	}
}
