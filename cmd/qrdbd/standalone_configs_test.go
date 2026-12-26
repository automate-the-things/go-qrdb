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
	"path/filepath"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestStandaloneConfigs_StoreFollowsStorageBackend pins invariant C1 of
// row 923: each shipped standalone configuration names its node store in
// storage.backend, and a node started from it through runStart serves the
// store of that backend (the one the file name says), whatever its
// databases[] entries name.
func TestStandaloneConfigs_StoreFollowsStorageBackend(t *testing.T) {
	tests := []struct {
		file     string
		backend  string
		wantRoot string // "" = no persistent store
	}{
		{file: "qrdb-standalone-file.yaml", backend: "file", wantRoot: "file"},
		{file: "qrdb-standalone-memory.yaml", backend: "memory", wantRoot: ""},
		{file: "qrdb-standalone-pebble.yaml", backend: "pebble", wantRoot: "pebble"},
	}
	for _, tt := range tests {
		t.Run(tt.file, func(t *testing.T) {
			cfg, err := qrdbconfig.Load(filepath.Join("..", "..", "configs", tt.file))
			if err != nil {
				t.Fatalf("config.Load(%s): %v", tt.file, err)
			}
			if cfg.Mode != capabilities.ModeStandalone {
				t.Fatalf("%s: mode = %q, want %q", tt.file, cfg.Mode, capabilities.ModeStandalone)
			}
			if cfg.Storage.Backend != tt.backend {
				t.Fatalf("%s: storage.backend = %q, want %q", tt.file, cfg.Storage.Backend, tt.backend)
			}

			var dataDir string
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				// The test's own listeners, TLS material and a temporary
				// data directory; the store selection comes from the
				// shipped file, as applyConfigToFlags carries it.
				f := standaloneStartFlags(t.TempDir(), p, "")
				f.mode = cfg.Mode
				f.storageConfig = cfg.Storage
				f.databases = cfg.Databases
				dataDir = f.dataDir
				return runStartLaunch(t, f, hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)

			held := nodeStoreRootsHeld(t, dataDir)
			want := map[string]bool{}
			if tt.wantRoot != "" {
				want[tt.wantRoot] = true
			}
			if len(held) != len(want) || (tt.wantRoot != "" && !held[tt.wantRoot]) {
				t.Fatalf("%s: node store roots held = %v, want %v", tt.file, held, want)
			}
		})
	}
}
