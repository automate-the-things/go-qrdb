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

package pebble

import (
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2/vfs"
)

// testDefaultVFS is the file system a Config with no FS opens on, when a test
// has set one; nil in production, where Pebble's own vfs.Default is used.
var testDefaultVFS atomic.Pointer[vfs.FS]

// SetDefaultVFSForTest makes fs the file system Config.ToPebbleOptions hands
// Pebble when Config.FS is nil, and returns a function restoring the previous
// default. A nil fs restores Pebble's vfs.Default.
//
// It exists for the power-loss harness (pkg/util/fsync/powerloss): a store
// opened deep inside the code under test, with no FS of the test's choosing,
// still has to report each of its syncs to the harness. A Config that names
// its own FS is untouched.
//
// It lives in a non-test file because the packages that use it are not this
// one.
func SetDefaultVFSForTest(fs vfs.FS) (restore func()) {
	var p *vfs.FS
	if fs != nil {
		p = &fs
	}
	prev := testDefaultVFS.Swap(p)
	return func() { testDefaultVFS.Store(prev) }
}

// defaultVFS returns the file system set by SetDefaultVFSForTest, or nil when
// none is, which leaves Pebble on vfs.Default.
func defaultVFS() vfs.FS {
	if p := testDefaultVFS.Load(); p != nil {
		return *p
	}
	return nil
}
