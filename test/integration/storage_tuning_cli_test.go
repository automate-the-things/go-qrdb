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

//go:build integration

package integration_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// TestStorageTuning_CLI_WALDirTakesTheWAL boots a standalone qrdbd on the
// pebble backend with storage.wal_dir, storage.cache_size and
// storage.max_open_files set, writes and reads a key over every transport,
// and shows the configuration took effect: Pebble's write-ahead log is in
// wal_dir and none is under the data directory.
func TestStorageTuning_CLI_WALDirTakesTheWAL(t *testing.T) {
	walDir := filepath.Join(t.TempDir(), "wal")
	extra := fmt.Sprintf("storage:\n  wal_dir: %q\n  cache_size: 33554432\n  max_open_files: 256\n", walDir)
	node := startStandaloneModeNodeWithConfig(t, "pebble", extra)

	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			key := "wal-dir-" + proto.name
			if out, err := runCLIProto(t, node, proto, "kv", "put", key, "v-"+proto.name); err != nil {
				t.Fatalf("kv put: %v\n%s", err, out)
			}
			out, err := runCLIProto(t, node, proto, "kv", "get", key)
			if err != nil {
				t.Fatalf("kv get: %v\n%s", err, out)
			}
			if !strings.Contains(out, "v-"+proto.name) {
				t.Fatalf("kv get output %q does not contain the stored value", out)
			}
		})
	}

	inWALDir, err := filepath.Glob(filepath.Join(walDir, "*.log"))
	if err != nil || len(inWALDir) == 0 {
		t.Fatalf("no Pebble WAL file in storage.wal_dir %s (err %v)", walDir, err)
	}
	underData, err := filepath.Glob(filepath.Join(node.dataDir, "pebble", "*.log"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(underData) != 0 {
		t.Fatalf("Pebble WAL files %v under the data directory; storage.wal_dir was not honoured", underData)
	}
}
