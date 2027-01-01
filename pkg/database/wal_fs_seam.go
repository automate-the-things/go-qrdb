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

package database

import (
	"sync/atomic"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// testDefaultWALFS is the file system every raft WAL go-qrdb opens itself
// (the shared WAL under the multiplex, a dedicated per-database WAL and a
// tenant host's WAL) is opened on while a test has set one. Unset, which is
// always the case in production, each opens on waldb.DefaultFS().
var testDefaultWALFS atomic.Pointer[waldb.FS]

// SetDefaultWALFSForTest makes every raft WAL go-qrdb opens itself use fs
// until the returned restore func runs; a nil fs clears it. It exists so a
// test harness (pkg/util/fsync/powerloss) can watch the WAL's syncs the
// production code already makes. It never adds or removes one: the file
// system it is given wraps waldb.DefaultFS() and only reports each sync.
//
// A WAL go-quicraft opens on its own (a Host with no WithLogDB, the plaintext
// route NewRaftWAL takes when there is no system barrier) is not reached.
func SetDefaultWALFSForTest(fs waldb.FS) (restore func()) {
	var p *waldb.FS
	if fs != nil {
		p = &fs
	}
	prev := testDefaultWALFS.Swap(p)
	return func() { testDefaultWALFS.Store(prev) }
}

// OpenWAL is waldb.Open for every raft WAL go-qrdb opens itself. It adds
// waldb.WithFS with the test file system when SetDefaultWALFSForTest set one,
// and nothing otherwise, so production opens on waldb.DefaultFS().
func OpenWAL(dir string, opts ...waldb.Option) (*waldb.DB, error) {
	if fs := defaultWALFS(); fs != nil {
		opts = append(opts[:len(opts):len(opts)], waldb.WithFS(fs))
	}
	return waldb.Open(dir, opts...)
}

// defaultWALFS returns the file system SetDefaultWALFSForTest set, or nil.
func defaultWALFS() waldb.FS {
	if p := testDefaultWALFS.Load(); p != nil {
		return *p
	}
	return nil
}
