// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
