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

//go:build unix

package database

import (
	"os"
	"syscall"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ownerOpenFlags open a staging owner entry without following a symbolic
// link and without blocking on a FIFO or device that replaced it after its
// Lstat.
const ownerOpenFlags = syscall.O_NOFOLLOW | syscall.O_NONBLOCK

// handleIdentity returns the device, inode and birth time of the directory f
// holds. It refuses where the platform or file system records no birth
// time (birthTime): device and inode alone can name a reused inode.
func handleIdentity(f *os.File) (seal.DirIdentity, error) {
	fi, err := f.Stat()
	if err != nil {
		return seal.DirIdentity{}, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return seal.DirIdentity{}, errDirIdentityUnsupported
	}
	birth, err := birthTime(f)
	if err != nil {
		return seal.DirIdentity{}, err
	}
	return seal.DirIdentity{Dev: widen(st.Dev), Ino: widen(st.Ino), Birth: birth}, nil
}

// widen converts a Stat_t field, whose integer type differs by platform, to
// uint64.
func widen[T ~int32 | ~uint32 | ~int64 | ~uint64](v T) uint64 { return uint64(v) }
