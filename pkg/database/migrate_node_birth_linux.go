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

//go:build linux

package database

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// birthTime returns the creation time, in nanoseconds since the epoch, of
// the file f holds, read with statx; 0 when the file system records none.
func birthTime(f *os.File) (int64, error) {
	var stx unix.Statx_t
	if err := unix.Statx(int(f.Fd()), "", unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BTIME, &stx); err != nil {
		return 0, fmt.Errorf("statx: %w", err)
	}
	if stx.Mask&unix.STATX_BTIME == 0 {
		return 0, nil
	}
	return stx.Btime.Sec*1e9 + int64(stx.Btime.Nsec), nil
}
