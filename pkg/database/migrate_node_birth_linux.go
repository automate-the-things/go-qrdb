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

//go:build linux

package database

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// birthTime returns the creation time, in nanoseconds since the epoch, of
// the file f holds, read with statx. A file system that records none is
// refused (birthFromStatx): device and inode alone do not tell a reused
// inode from the directory a journal identified.
func birthTime(f *os.File) (int64, error) {
	var stx unix.Statx_t
	if err := unix.Statx(int(f.Fd()), "", unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BTIME, &stx); err != nil {
		return 0, fmt.Errorf("statx: %w", err)
	}
	return birthFromStatx(&stx)
}

// birthFromStatx returns the creation time stx reports, or an error wrapping
// errDirIdentityUnsupported when the file system did not report one.
func birthFromStatx(stx *unix.Statx_t) (int64, error) {
	if stx.Mask&unix.STATX_BTIME == 0 {
		return 0, fmt.Errorf("%w: the file system records no creation time, so a reused inode cannot be told from the directory it identified", errDirIdentityUnsupported)
	}
	return stx.Btime.Sec*1e9 + int64(stx.Btime.Nsec), nil
}
