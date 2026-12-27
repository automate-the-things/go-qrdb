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

//go:build !qrdb_testonly

package node

import "testing"

// TestNoSyncWAL_IgnoredInProductionBuild: outside test builds the Raft WAL
// is always synced, whatever QRDB_NOSYNC_WRITES says (#1618).
func TestNoSyncWAL_IgnoredInProductionBuild(t *testing.T) {
	t.Setenv("QRDB_NOSYNC_WRITES", "1")
	if noSyncWAL() {
		t.Fatal("noSyncWAL() = true in a production build with QRDB_NOSYNC_WRITES=1, want false")
	}
}
