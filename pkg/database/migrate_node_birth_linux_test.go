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
	"errors"
	"testing"

	"golang.org/x/sys/unix"
)

// A file system that reports no creation time gives no identity: device and
// inode alone cannot tell a reused inode from the directory a journal
// identified.
func TestBirthFromStatx_RefusesMissingBirthTime(t *testing.T) {
	if _, err := birthFromStatx(&unix.Statx_t{Mask: unix.STATX_INO}); !errors.Is(err, errDirIdentityUnsupported) {
		t.Fatalf("birthFromStatx without STATX_BTIME = %v, want errDirIdentityUnsupported", err)
	}
	stx := &unix.Statx_t{Mask: unix.STATX_BTIME, Btime: unix.StatxTimestamp{Sec: 2, Nsec: 3}}
	if got, err := birthFromStatx(stx); err != nil || got != 2_000_000_003 {
		t.Fatalf("birthFromStatx = %d, %v; want 2000000003", got, err)
	}
}
