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

package memdir

import (
	"testing"

	"golang.org/x/sys/unix"
)

// memRoot is the tmpfs mount every Linux host and container carries.
const memRoot = "/dev/shm"

// TempDir returns a new directory on tmpfs, removed when tb and its
// subtests finish. A host without a tmpfs /dev/shm fails tb.
func TempDir(tb testing.TB) string {
	tb.Helper()
	return tempDirIn(tb, memRoot)
}

// IsMemory reports whether path is on tmpfs.
func IsMemory(path string) (bool, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return false, err
	}
	return st.Type == unix.TMPFS_MAGIC, nil
}
