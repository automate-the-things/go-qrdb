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

//go:build windows

package filelock

import (
	"os"

	"golang.org/x/sys/windows"
)

// lockedRegionBytes is the length of the byte range LockFileEx locks. The
// range may lie beyond the end of the (empty) lock file; the lock is on the
// range, not on data.
const lockedRegionBytes = 1

// lockFile takes an exclusive LockFileEx lock on the first byte of f, blocking
// until it is granted.
func lockFile(f *os.File) error {
	ol := new(windows.Overlapped)
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, lockedRegionBytes, 0, ol)
}

// tryLockFile takes an exclusive LockFileEx lock on the first byte of f
// without waiting. It reports false, with a nil error, when another handle
// holds the lock.
func tryLockFile(f *os.File) (bool, error) {
	ol := new(windows.Overlapped)
	err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, lockedRegionBytes, 0, ol)
	if err == windows.ERROR_LOCK_VIOLATION {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// unlockFile releases the LockFileEx lock on the first byte of f.
func unlockFile(f *os.File) error {
	ol := new(windows.Overlapped)
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, lockedRegionBytes, 0, ol)
}
