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

package conformance

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
)

// TestFileCells_RunOnTmpfs: every directory a file-engine cell writes to is
// on tmpfs, so the cell's deadlines measure the protocol and not the runner's
// disk (see cell.dataDir).
func TestFileCells_RunOnTmpfs(t *testing.T) {
	checked := 0
	for _, c := range append(matrix(), coordinationCells()...) {
		if c.backend != database.BackendFile {
			continue
		}
		cfg := c.config(t)
		dirs := []string{cfg.Raft.DataDir}
		for _, pool := range cfg.Storage.VolumePools {
			dirs = append(dirs, pool.Path)
		}
		for _, dir := range dirs {
			mem, err := memdir.IsMemory(dir)
			if err != nil {
				t.Fatalf("%s/%s/%s: IsMemory(%s): %v", c.backend, c.mode, c.transport, dir, err)
			}
			if !mem {
				t.Fatalf("%s/%s/%s writes to %s, which is not tmpfs", c.backend, c.mode, c.transport, dir)
			}
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("no file-engine cell in the matrix: this check covers nothing")
	}
}
