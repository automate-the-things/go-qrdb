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

//go:build darwin || freebsd || netbsd

package database

import (
	"fmt"
	"os"
	"syscall"
)

// birthTime returns the creation time, in nanoseconds since the epoch, of
// the file f holds. A file system that records none is refused: device and
// inode alone do not tell a reused inode from the directory a journal
// identified.
func birthTime(f *os.File) (int64, error) {
	fi, err := f.Stat()
	if err != nil {
		return 0, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, errDirIdentityUnsupported
	}
	return birthFromTimespec(st.Birthtimespec)
}

// birthFromTimespec returns the creation time ts reports, or an error
// wrapping errDirIdentityUnsupported when it is unset (zero, or the -1 a
// file system without creation times reports).
func birthFromTimespec(ts syscall.Timespec) (int64, error) {
	if ts.Sec < 0 || (ts.Sec == 0 && ts.Nsec == 0) {
		return 0, fmt.Errorf("%w: the file system records no creation time, so a reused inode cannot be told from the directory it identified", errDirIdentityUnsupported)
	}
	return ts.Nano(), nil
}
