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

//go:build qrdb_testonly

package node

import "os"

// noSyncWAL reports whether the Raft WAL skips fdatasync. Only a build with
// the qrdb_testonly tag honours QRDB_NOSYNC_WRITES=1, for test stacks on
// filesystems where fsync is slow; a production build never does.
func noSyncWAL() bool {
	return os.Getenv("QRDB_NOSYNC_WRITES") == "1"
}
