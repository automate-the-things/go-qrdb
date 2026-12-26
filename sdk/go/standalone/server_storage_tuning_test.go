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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestNewServer_PebbleTakesTheStorageTuning pins that ServerConfig's
// CacheSize, WALDir and MaxOpenFiles reach Pebble: its OPTIONS file records
// them and the write-ahead log is in WALDir, not under DataDir.
func TestNewServer_PebbleTakesTheStorageTuning(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walDir := filepath.Join(t.TempDir(), "wal")
	srv, err := NewServer(ctx, &ServerConfig{
		Backend:      database.BackendPebble,
		DataDir:      dataDir,
		CacheSize:    32 << 20,
		WALDir:       walDir,
		MaxOpenFiles: 123,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(ctx) })

	pebbleDir := filepath.Join(dataDir, "pebble")
	options := readPebbleOptions(t, pebbleDir)
	for _, want := range []string{"cache_size=33554432", "max_open_files=123", "wal_dir=" + walDir} {
		if !strings.Contains(options, want) {
			t.Errorf("pebble OPTIONS lacks %q", want)
		}
	}
	if len(globWAL(t, walDir)) == 0 {
		t.Errorf("no WAL file in WALDir %s", walDir)
	}
	if got := globWAL(t, pebbleDir); len(got) != 0 {
		t.Errorf("WAL files %v under DataDir, want them only in WALDir", got)
	}
}

// TestCreateServerStorage_ZeroTuningKeepsTheWALUnderDataDir pins that an
// unset WALDir leaves the write-ahead log beside the data.
func TestCreateServerStorage_ZeroTuningKeepsTheWALUnderDataDir(t *testing.T) {
	dataDir := t.TempDir()
	stg, err := createServerStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("createServerStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	pebbleDir := filepath.Join(dataDir, "pebble")
	if len(globWAL(t, pebbleDir)) == 0 {
		t.Error("no WAL file under DataDir with WALDir unset")
	}
	want := fmt.Sprintf("max_open_files=%d", pebbleStorage.DefaultConfig(pebbleDir).MaxOpenFiles)
	if !strings.Contains(readPebbleOptions(t, pebbleDir), want) {
		t.Errorf("pebble OPTIONS lacks the default %q", want)
	}
}

// readPebbleOptions returns the newest OPTIONS file Pebble wrote in dir.
func readPebbleOptions(t *testing.T, dir string) string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "OPTIONS-*"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("no pebble OPTIONS file in %s (err %v)", dir, err)
	}
	data, err := os.ReadFile(matches[len(matches)-1])
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	return string(data)
}

// globWAL returns the Pebble write-ahead log files in dir.
func globWAL(t *testing.T, dir string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	return matches
}
