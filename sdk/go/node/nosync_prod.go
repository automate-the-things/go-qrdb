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

import (
	"log/slog"
	"os"
	"sync"
)

var noSyncIgnoredOnce sync.Once

// noSyncWAL reports whether the Raft WAL skips fdatasync. A production build
// always syncs it: QRDB_NOSYNC_WRITES is honoured only with the qrdb_testonly
// build tag, and setting it here logs one warning that it is ignored.
func noSyncWAL() bool {
	if _, set := os.LookupEnv("QRDB_NOSYNC_WRITES"); set {
		noSyncIgnoredOnce.Do(func() {
			slog.Default().Warn("node: QRDB_NOSYNC_WRITES is ignored outside test builds; the Raft WAL is synced")
		})
	}
	return false
}
