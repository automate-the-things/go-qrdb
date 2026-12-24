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
