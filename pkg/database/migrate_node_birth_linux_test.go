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
